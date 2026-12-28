# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""ElastiCache IAM authentication token verification and AUTH-checking proxy.

With ``AUTH=true``, IAM users on a serverless Valkey/Redis cache must not get
``nopass`` on the engine: callers authenticate with a SigV4-presigned URL of the
form ``<cache>/?Action=connect&User=<user>&ResourceType=ServerlessCache&...``.
This module mirrors ``ministack.core.rds_iam`` for token verification and
provides a lightweight RESP2/RESP3 proxy that checks ``AUTH`` commands for IAM
users before relaying traffic to the upstream cache engine.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import math
import re
import select
import socket
import ssl
import threading
import time
from dataclasses import dataclass
from typing import Callable
from urllib.parse import parse_qsl, urlsplit

from ministack.core.iam_evaluator import CredentialResolutionError, resolve_credential
from ministack.core.sigv4 import (
    build_canonical_request,
    build_string_to_sign,
    calculate_signature,
    signatures_match,
)

WRONGPASS_ERROR = b"-WRONGPASS invalid username-password pair or user is disabled.\r\n"

_MAX_TOKEN_LENGTH = 65536
_MAX_FUTURE_SKEW_SECONDS = 300
_MAX_COMMAND_BYTES = 131072
_REQUIRED_PARAMS = frozenset({
    "Action",
    "User",
    "ResourceType",
    "X-Amz-Algorithm",
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Signature",
})
_OPTIONAL_PARAMS = frozenset({"X-Amz-Security-Token"})
_EMPTY_PAYLOAD_HASH = hashlib.sha256(b"").hexdigest()


@dataclass(frozen=True)
class ElastiCacheIamTokenError:
    """A bounded reason code; never includes the token, signature, or secret."""

    code: str


@dataclass(frozen=True)
class VerifiedElastiCacheToken:
    """Verified ElastiCache IAM auth token identity. Contains no secrets."""

    access_key_id: str
    account_id: str
    principal_arn: str
    principal_type: str
    principal_name: str
    user_name: str
    expires_at: float


def verify_elasticache_iam_token(
    token: str,
    *,
    cache_name: str,
    user_name: str,
    region: str,
    account_id: str,
    resource_type: str = "ServerlessCache",
) -> VerifiedElastiCacheToken | ElastiCacheIamTokenError:
    """Verify an ElastiCache IAM auth token against a trusted target.

    Expects the scheme-less presigned URL format sent over ``AUTH <user> <token>``
    (``<cache>/?Action=connect&User=<user>&ResourceType=ServerlessCache&...``).
    """
    invalid = ElastiCacheIamTokenError("InvalidToken")
    if (
        not isinstance(token, str) or not token or len(token) > _MAX_TOKEN_LENGTH
        or not token.isascii() or any(ord(c) <= 32 or ord(c) == 127 for c in token)
        or re.search(r"%(?![0-9a-fA-F]{2})", token)
    ):
        return invalid
    if (
        not isinstance(cache_name, str) or not cache_name
        or not isinstance(user_name, str) or not user_name
        or not isinstance(region, str) or not region
        or not isinstance(account_id, str) or not re.fullmatch(r"[0-9]{12}", account_id)
        or not isinstance(resource_type, str) or not resource_type
    ):
        return ElastiCacheIamTokenError("InvalidTarget")
    try:
        parsed = urlsplit("//" + token)
        if (
            parsed.path not in ("", "/") or parsed.fragment or "#" in token
            or parsed.netloc.lower() != cache_name.lower()
        ):
            return invalid
        pairs = parse_qsl(
            parsed.query, keep_blank_values=True, strict_parsing=True,
            encoding="utf-8", errors="strict", max_num_fields=16,
        )
    except (ValueError, UnicodeError):
        return invalid
    params = dict(pairs)
    if (
        len(params) != len(pairs) or not _REQUIRED_PARAMS.issubset(params)
        or params.keys() - _REQUIRED_PARAMS - _OPTIONAL_PARAMS
        or any(not value for value in params.values())
    ):
        return invalid
    if (
        params["Action"] != "connect"
        or params["User"] != user_name
        or params["ResourceType"] != resource_type
        or params["X-Amz-Algorithm"] != "AWS4-HMAC-SHA256"
        or params["X-Amz-SignedHeaders"] != "host"
        or not re.fullmatch(r"[0-9a-f]{64}", params["X-Amz-Signature"])
    ):
        return invalid
    scope = params["X-Amz-Credential"].split("/")
    amz_date = params["X-Amz-Date"]
    if (
        len(scope) != 5 or not scope[0] or scope[1] != amz_date[:8]
        or scope[2:] != [region, "elasticache", "aws4_request"]
        or not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z", amz_date)
        or not re.fullmatch(r"[0-9]{1,4}", params["X-Amz-Expires"])
    ):
        return invalid
    try:
        signed_at = dt.datetime.strptime(amz_date, "%Y%m%dT%H%M%SZ").replace(
            tzinfo=dt.timezone.utc,
        ).timestamp()
    except ValueError:
        return invalid
    lifetime = int(params["X-Amz-Expires"])
    if not 1 <= lifetime <= 900:
        return invalid
    now = time.time()
    expires_at = signed_at + lifetime
    if signed_at > now + _MAX_FUTURE_SKEW_SECONDS:
        return ElastiCacheIamTokenError("TokenNotYetValid")
    if now >= expires_at:
        return ElastiCacheIamTokenError("ExpiredToken")

    credential = resolve_credential(scope[0], account_id, params.get("X-Amz-Security-Token", ""))
    if isinstance(credential, CredentialResolutionError):
        return ElastiCacheIamTokenError("InvalidCredentials")
    from ministack.services import sts as sts_svc

    if scope[0] in sts_svc._sessions:
        if (
            not credential.session_token or credential.expiration is None
            or not math.isfinite(credential.expiration) or now >= credential.expiration
        ):
            return ElastiCacheIamTokenError("InvalidCredentials")
        expires_at = min(expires_at, credential.expiration)

    hosts = [parsed.netloc, parsed.netloc.lower()]
    matched = False
    for host in dict.fromkeys(hosts):
        canonical = build_canonical_request(
            "GET", "/", {"host": host}, params, "host",
            payload_hash=_EMPTY_PAYLOAD_HASH,
        )
        string_to_sign = build_string_to_sign(amz_date, scope[1], region, "elasticache", canonical)
        signature = calculate_signature(
            credential.secret_access_key, scope[1], region, "elasticache", string_to_sign,
        )
        matched |= signatures_match(signature, params["X-Amz-Signature"])
    if not matched:
        return ElastiCacheIamTokenError("SignatureDoesNotMatch")
    return VerifiedElastiCacheToken(
        access_key_id=credential.access_key_id,
        account_id=credential.account_id,
        principal_arn=credential.principal_arn,
        principal_type=credential.principal_type,
        principal_name=credential.principal_name,
        user_name=user_name,
        expires_at=expires_at,
    )


def _encode_resp_array(parts: list[bytes]) -> bytes:
    out = bytearray(f"*{len(parts)}\r\n".encode("ascii"))
    for part in parts:
        out.extend(f"${len(part)}\r\n".encode("ascii"))
        out.extend(part)
        out.extend(b"\r\n")
    return bytes(out)


def _try_parse_resp_array(buf: bytearray) -> tuple[list[bytes] | None, bytes | None]:
    """Parse one RESP array from ``buf``.

    Returns ``(parts, raw)`` when a complete array is present (consuming it from
    ``buf``), ``(None, None)`` when more bytes are needed, or raises ``ValueError``
    when the prefix is not a RESP array.
    """
    if not buf:
        return None, None
    if buf[0:1] != b"*":
        raise ValueError("not a RESP array")
    crlf = buf.find(b"\r\n")
    if crlf < 0:
        return None, None
    count = int(buf[1:crlf])
    if count < 0 or count > 64:
        raise ValueError("unsupported RESP array length")
    pos = crlf + 2
    parts: list[bytes] = []
    for _ in range(count):
        if pos >= len(buf) or buf[pos:pos + 1] != b"$":
            if pos >= len(buf):
                return None, None
            raise ValueError("expected bulk string")
        end = buf.find(b"\r\n", pos)
        if end < 0:
            return None, None
        length = int(buf[pos + 1:end])
        if length < 0 or length > _MAX_COMMAND_BYTES:
            raise ValueError("invalid bulk string length")
        start = end + 2
        stop = start + length
        if stop + 2 > len(buf):
            return None, None
        if buf[stop:stop + 2] != b"\r\n":
            raise ValueError("missing bulk string terminator")
        parts.append(bytes(buf[start:stop]))
        pos = stop + 2
    raw = bytes(buf[:pos])
    del buf[:pos]
    return parts, raw


def _relay_bidirectional(client: socket.socket, upstream: socket.socket, stop_event: threading.Event) -> None:
    sockets = [client, upstream]
    try:
        while not stop_event.is_set():
            readable, _, _ = select.select(sockets, [], [], 0.5)
            if not readable:
                continue
            for sock in readable:
                data = sock.recv(65536)
                if not data:
                    return
                peer = upstream if sock is client else client
                peer.sendall(data)
    except OSError:
        return


class ElastiCacheIamAuthProxy:
    """TCP (optionally TLS-terminated) proxy enforcing IAM tokens on ``AUTH``."""

    def __init__(
        self,
        *,
        upstream_host: str,
        upstream_port: int,
        cache_name: str,
        region: str,
        account_id: str,
        iam_users: Callable[[], set[str]],
        iam_password: str,
        server_ssl_context: ssl.SSLContext | None = None,
        upstream_ssl_context: ssl.SSLContext | None = None,
        bind_host: str = "127.0.0.1",
        bind_port: int = 0,
    ) -> None:
        self._upstream_host = upstream_host
        self._upstream_port = upstream_port
        self._cache_name = cache_name
        self._region = region
        self._account_id = account_id
        self._iam_users = iam_users
        self._iam_password = iam_password
        self._server_ssl_context = server_ssl_context
        self._upstream_ssl_context = upstream_ssl_context
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((bind_host, bind_port))
        self._sock.listen(64)
        self._sock.settimeout(0.5)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def start(self) -> int:
        self._thread.start()
        return self.port

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2)

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                raw_client, _addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            t = threading.Thread(target=self._handle_client, args=(raw_client,), daemon=True)
            t.start()

    def _rewrite_auth_command(self, parts: list[bytes]) -> tuple[bytes | None, bytes | None]:
        """Validate ``AUTH`` / ``HELLO ... AUTH`` for IAM users.

        Returns ``(forward_bytes, error_reply)``. Exactly one is non-``None``.
        """
        cmd = parts[0].upper() if parts else b""
        if cmd == b"AUTH" and len(parts) == 3:
            user = parts[1].decode("utf-8", errors="replace")
            if user in self._iam_users():
                token = parts[2].decode("utf-8", errors="replace")
                result = verify_elasticache_iam_token(
                    token,
                    cache_name=self._cache_name,
                    user_name=user,
                    region=self._region,
                    account_id=self._account_id,
                )
                if isinstance(result, ElastiCacheIamTokenError):
                    return None, WRONGPASS_ERROR
                return _encode_resp_array([b"AUTH", parts[1], self._iam_password.encode("utf-8")]), None
        if cmd == b"HELLO" and len(parts) >= 5:
            upper_parts = [p.upper() for p in parts]
            for idx in range(2, len(upper_parts) - 2):
                if upper_parts[idx] == b"AUTH":
                    user = parts[idx + 1].decode("utf-8", errors="replace")
                    if user in self._iam_users():
                        token = parts[idx + 2].decode("utf-8", errors="replace")
                        result = verify_elasticache_iam_token(
                            token,
                            cache_name=self._cache_name,
                            user_name=user,
                            region=self._region,
                            account_id=self._account_id,
                        )
                        if isinstance(result, ElastiCacheIamTokenError):
                            return None, WRONGPASS_ERROR
                        rewritten = list(parts)
                        rewritten[idx + 2] = self._iam_password.encode("utf-8")
                        return _encode_resp_array(rewritten), None
        return _encode_resp_array(parts), None

    def _handle_client(self, raw_client: socket.socket) -> None:
        client: socket.socket = raw_client
        upstream: socket.socket | None = None
        try:
            if self._server_ssl_context is not None:
                client = self._server_ssl_context.wrap_socket(raw_client, server_side=True)
            client.settimeout(10)
            raw_upstream = socket.create_connection((self._upstream_host, self._upstream_port), timeout=10)
            if self._upstream_ssl_context is not None:
                upstream = self._upstream_ssl_context.wrap_socket(
                    raw_upstream, server_hostname=self._upstream_host,
                )
            else:
                upstream = raw_upstream
            upstream.settimeout(10)

            buf = bytearray()
            while not self._stop.is_set():
                try:
                    parts, raw = _try_parse_resp_array(buf)
                except ValueError:
                    if buf:
                        upstream.sendall(bytes(buf))
                        buf.clear()
                    _relay_bidirectional(client, upstream, self._stop)
                    return
                if parts is None:
                    chunk = client.recv(65536)
                    if not chunk:
                        return
                    buf.extend(chunk)
                    if len(buf) > _MAX_COMMAND_BYTES:
                        client.sendall(WRONGPASS_ERROR)
                        return
                    continue
                forward, error = self._rewrite_auth_command(parts)
                if error is not None:
                    client.sendall(error)
                    continue
                upstream.sendall(forward if forward is not None else (raw or b""))
                reply = upstream.recv(65536)
                if not reply:
                    return
                client.sendall(reply)
                if parts[0].upper() in (b"AUTH", b"HELLO") and reply.startswith((b"+OK", b"%")):
                    if buf:
                        upstream.sendall(bytes(buf))
                        buf.clear()
                    _relay_bidirectional(client, upstream, self._stop)
                    return
        except OSError:
            return
        finally:
            for sock in (client, upstream):
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass
