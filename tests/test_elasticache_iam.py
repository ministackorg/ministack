# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""Tests for ElastiCache IAM authentication enforcement with AUTH=true (#3042)."""

import datetime as dt
import hashlib
import socket
import threading
import time
from unittest.mock import patch

import pytest
from botocore.auth import SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from ministack.core.elasticache_iam import (
    WRONGPASS_ERROR,
    ElastiCacheIamAuthProxy,
    ElastiCacheIamTokenError,
    VerifiedElastiCacheToken,
    _encode_resp_array,
    _try_parse_resp_array,
    verify_elasticache_iam_token,
)
from ministack.core.iam_evaluator import ResolvedCredential
from ministack.services import elasticache

_ACCOUNT = "000000000000"
_REGION = "us-east-2"
_ACCESS_KEY = "test"
_SECRET_KEY = "test"


def _presign(cache: str, user: str, *, expires: int = 900, when: dt.datetime | None = None) -> str:
    creds = Credentials(_ACCESS_KEY, _SECRET_KEY)
    request = AWSRequest(
        method="GET",
        url=f"https://{cache}/?Action=connect&User={user}&ResourceType=ServerlessCache",
    )
    auth = SigV4QueryAuth(creds, "elasticache", _REGION, expires=expires)
    if when is not None:
        with patch("botocore.auth.get_current_datetime", return_value=when):
            auth.add_auth(request)
    else:
        auth.add_auth(request)
    return request.url.removeprefix("https://")


def _fake_resolve(access_key_id: str, account_id: str, security_token: str = ""):
    return ResolvedCredential(
        access_key_id=_ACCESS_KEY,
        secret_access_key=_SECRET_KEY,
        session_token="",
        account_id=_ACCOUNT,
        principal_arn=f"arn:aws:iam::{_ACCOUNT}:root",
        principal_type="root",
        principal_name="root",
        principal_id=_ACCOUNT,
        expiration=None,
    )


def _send_resp(sock: socket.socket, *parts: str) -> bytes:
    sock.sendall(_encode_resp_array([p.encode("utf-8") for p in parts]))
    return sock.recv(4096)


@pytest.fixture
def resolved_creds():
    with patch("ministack.core.elasticache_iam.resolve_credential", side_effect=_fake_resolve):
        yield


class TestAclSetUserIam:
    def test_auth_true_iam_without_proxy_password_fails_closed(self):
        user = {
            "UserId": "app-user",
            "UserName": "app-user",
            "AccessString": "on ~* +@all",
            "Authentication": {"Type": "iam"},
        }
        cmd = elasticache._acl_setuser(user, auth_enabled=True)
        assert "nopass" not in cmd
        assert "resetpass" in cmd

    def test_auth_true_iam_with_proxy_password_uses_sha256_hash(self):
        user = {
            "UserId": "app-user",
            "UserName": "app-user",
            "AccessString": "on ~* +@all",
            "Authentication": {"Type": "iam"},
        }
        pw = "internal-proxy-secret"
        cmd = elasticache._acl_setuser(user, auth_enabled=True, iam_password=pw)
        assert "nopass" not in cmd
        assert f"#{hashlib.sha256(pw.encode()).hexdigest()}" in cmd

    def test_auth_false_iam_keeps_nopass(self):
        user = {
            "UserId": "app-user",
            "UserName": "app-user",
            "AccessString": "on ~* +@all",
            "Authentication": {"Type": "iam"},
        }
        cmd = elasticache._acl_setuser(user, auth_enabled=False)
        assert "nopass" in cmd

    def test_password_user_keeps_hash(self):
        h = hashlib.sha256(b"s3cret").hexdigest()
        user = {
            "UserId": "pw-user",
            "UserName": "pw-user",
            "AccessString": "on ~* +@all",
            "Authentication": {"Type": "password"},
            "_PasswordHashes": [h],
        }
        cmd = elasticache._acl_setuser(user, auth_enabled=True)
        assert "nopass" not in cmd
        assert f"#{h}" in cmd


class TestVerifyElastiCacheIamToken:
    def test_valid_own_token(self, resolved_creds):
        token = _presign("app-cache", "app-user")
        res = verify_elasticache_iam_token(
            token, cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert isinstance(res, VerifiedElastiCacheToken)
        assert res.user_name == "app-user"
        assert res.account_id == _ACCOUNT

    def test_token_for_other_user_rejected(self, resolved_creds):
        token = _presign("app-cache", "other-user")
        res = verify_elasticache_iam_token(
            token, cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert isinstance(res, ElastiCacheIamTokenError)

    def test_token_for_other_cache_rejected(self, resolved_creds):
        token = _presign("other-cache", "app-user")
        res = verify_elasticache_iam_token(
            token, cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert isinstance(res, ElastiCacheIamTokenError)

    def test_expired_token_rejected(self, resolved_creds):
        twenty_min_ago = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=20)
        token = _presign("app-cache", "app-user", expires=900, when=twenty_min_ago)
        res = verify_elasticache_iam_token(
            token, cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert res == ElastiCacheIamTokenError("ExpiredToken")

    def test_expires_over_900_rejected(self, resolved_creds):
        token = _presign("app-cache", "app-user", expires=3600)
        res = verify_elasticache_iam_token(
            token, cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert isinstance(res, ElastiCacheIamTokenError)

    def test_tampered_signature_rejected(self, resolved_creds):
        token = _presign("app-cache", "app-user")
        tampered = token[:-1] + ("0" if token[-1] != "0" else "1")
        res = verify_elasticache_iam_token(
            tampered, cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert res == ElastiCacheIamTokenError("SignatureDoesNotMatch")

    def test_non_token_string_rejected(self, resolved_creds):
        res = verify_elasticache_iam_token(
            "not-a-token-at-all", cache_name="app-cache", user_name="app-user", region=_REGION, account_id=_ACCOUNT,
        )
        assert isinstance(res, ElastiCacheIamTokenError)


class TestElastiCacheIamAuthProxy:
    def test_proxy_enforces_iam_tokens_and_relays_valid_sessions(self, resolved_creds):
        received_auths: list[tuple[str, str]] = []
        internal_pw = "internal-only-password"
        stop = threading.Event()

        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", 0))
        server.listen(16)
        server.settimeout(0.5)
        upstream_port = server.getsockname()[1]

        def fake_upstream():
            while not stop.is_set():
                try:
                    conn, _ = server.accept()
                except socket.timeout:
                    continue
                except OSError:
                    return
                threading.Thread(target=handle, args=(conn,), daemon=True).start()

        def handle(conn: socket.socket):
            buf = bytearray()
            try:
                while True:
                    parts, _ = _try_parse_resp_array(buf)
                    if parts is None:
                        chunk = conn.recv(4096)
                        if not chunk:
                            return
                        buf.extend(chunk)
                        continue
                    cmd = parts[0].upper()
                    if cmd == b"AUTH" and len(parts) == 3:
                        u, p = parts[1].decode(), parts[2].decode()
                        received_auths.append((u, p))
                        if (u == "app-user" and p == internal_pw) or (u == "pw-user" and p == "pw-secret"):
                            conn.sendall(b"+OK\r\n")
                        else:
                            conn.sendall(WRONGPASS_ERROR)
                    elif cmd == b"PING":
                        conn.sendall(b"+PONG\r\n")
                    else:
                        conn.sendall(b"-ERR unknown\r\n")
            finally:
                conn.close()

        t = threading.Thread(target=fake_upstream, daemon=True)
        t.start()
        proxy = ElastiCacheIamAuthProxy(
            upstream_host="127.0.0.1",
            upstream_port=upstream_port,
            cache_name="app-cache",
            region=_REGION,
            account_id=_ACCOUNT,
            iam_users=lambda: {"app-user", "other-user"},
            iam_password=internal_pw,
        )
        proxy_port = proxy.start()
        try:
            with socket.create_connection(("127.0.0.1", proxy_port), timeout=5) as c:
                # Reject bad / wrong-user / expired / other-cache / tampered tokens.
                assert _send_resp(c, "AUTH", "app-user", _presign("app-cache", "other-user")) == WRONGPASS_ERROR
                assert _send_resp(c, "AUTH", "app-user", "not-a-token-at-all") == WRONGPASS_ERROR
                expired = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=20)
                assert _send_resp(c, "AUTH", "app-user", _presign("app-cache", "app-user", when=expired)) == WRONGPASS_ERROR
                assert _send_resp(c, "AUTH", "app-user", _presign("other-cache", "app-user")) == WRONGPASS_ERROR
                good = _presign("app-cache", "app-user")
                tampered = good[:-1] + ("0" if good[-1] != "0" else "1")
                assert _send_resp(c, "AUTH", "app-user", tampered) == WRONGPASS_ERROR
                assert received_auths == []

                # Accept valid own token, authenticate upstream with internal password, relay PING.
                assert _send_resp(c, "AUTH", "app-user", good) == b"+OK\r\n"
                assert received_auths == [("app-user", internal_pw)]
                assert _send_resp(c, "PING") == b"+PONG\r\n"

            # Non-IAM password users pass straight through to upstream.
            with socket.create_connection(("127.0.0.1", proxy_port), timeout=5) as c:
                assert _send_resp(c, "AUTH", "pw-user", "pw-secret") == b"+OK\r\n"
                assert ("pw-user", "pw-secret") in received_auths
        finally:
            proxy.close()
            stop.set()
            server.close()
            t.join(timeout=2)
