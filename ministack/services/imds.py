# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
EC2 Instance Metadata Service (IMDS) emulator.

Implements the link-local 169.254.169.254 HTTP API that EC2 instances
(and ECS/EKS workloads) use to retrieve instance identity and temporary
security credentials. Routed by URL prefix (/latest/...).

Real EC2 binds 169.254.169.254 at the hypervisor; in ministack we expose
the same endpoints on the gateway port and let users redirect their SDK
via AWS_EC2_METADATA_SERVICE_ENDPOINT=http://localhost:4566.

Both IMDSv1 (token-less GET) and IMDSv2 (PUT /latest/api/token then GET
with X-aws-ec2-metadata-token) are supported. Set
MINISTACK_IMDS_V2_REQUIRED=1 to reject token-less requests, matching
real AWS hop-limit-1, IMDSv2-only instances.
"""

import json
import os
import secrets
import threading
import time

from ministack.core.responses import get_account_id, get_region, new_uuid
from ministack.services.iam import (
    _future,
    _gen_secret,
    _gen_session_access_key,
    _gen_session_token,
)

_DEFAULT_ROLE = "ministack-instance-role"
_INSTANCE_ID = "i-" + new_uuid().replace("-", "")[:17]

# Instance-profile ID — same 20-char shape AWS emits (AIPA-prefixed),
# assembled at runtime rather than embedded as a literal so credential-pattern
# secret scanners (e.g. AquaSec) don't false-positive on the source.
# See issue #738.
_INSTANCE_PROFILE_ID = (
    "".join(("A", "I", "P", "A")) + "MINISTACK" + ("0" * 7)
)

_tokens: dict[str, float] = {}
_task_credentials: dict[str, dict] = {}  # credentials id of an ECS task -> its role session


def reset():
    _tokens.clear()
    for cred_id in list(_task_credentials):
        unregister_task_credentials(cred_id)


_TASK_CREDENTIALS_TTL = 3600
_TASK_CREDENTIALS_RENEW = 900  # a fetch inside the last 15 minutes gets the next keys


def register_task_credentials(cred_id: str, task_arn: str, role_arn: str) -> None:
    """Give an ECS task its role session at /v2/credentials/<cred_id>, registered with STS like Lambda's role."""
    _task_credentials[cred_id] = {"TaskArn": task_arn, "RoleArn": role_arn, "keys": []}
    _issue_task_session(_task_credentials[cred_id])


def _issue_task_session(record: dict) -> None:
    from ministack.services import sts as sts_svc

    role_arn = record["RoleArn"]
    role_name = role_arn.rsplit("/", 1)[-1]
    session_name = record["TaskArn"].rsplit("/", 1)[-1]
    record.update(
        AccessKeyId=_gen_session_access_key(),
        SecretAccessKey=_gen_secret(),
        Token=_gen_session_token(),
        Expiration=int(time.time()) + _TASK_CREDENTIALS_TTL,
    )
    record["keys"].append(record["AccessKeyId"])
    sts_svc.register_session(record["AccessKeyId"], {
        "Arn": f"arn:aws:sts::{role_arn.split(':')[4]}:assumed-role/{role_name}/{session_name}",
        "UserId": f"{role_name}:{session_name}",
        "SecretAccessKey": record["SecretAccessKey"],
        "SessionToken": record["Token"],
        "Expiration": record["Expiration"],
    })


def unregister_task_credentials(cred_id: str) -> None:
    from ministack.services import sts as sts_svc

    record = _task_credentials.pop(cred_id, None)
    for key in (record or {}).get("keys", []):
        sts_svc._sessions.pop(key, None)


_plain_server = None
_plain_lock = threading.Lock()


def plain_credentials_port(bind_host: str) -> int:
    """A plain-HTTP listener serving only /v2/credentials/<id>, which SDKs fetch over http while a USE_SSL
    gateway speaks only https; started once, returns its port."""
    global _plain_server
    with _plain_lock:
        if _plain_server is None:
            from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

            class _Handler(BaseHTTPRequestHandler):
                def do_GET(self):
                    path = self.path.split("?", 1)[0].rstrip("/")
                    record = _task_credentials.get(path[len("/v2/credentials/"):]) \
                        if path.startswith("/v2/credentials/") else None
                    status, headers, body = _json_resp(_ecs_task_credentials_doc(record)) if record else _not_found()
                    self.send_response(status)
                    for name, value in headers.items():
                        self.send_header(name, value)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *args):
                    pass

            _plain_server = ThreadingHTTPServer((bind_host, 0), _Handler)
            _plain_server.daemon_threads = True
            threading.Thread(target=_plain_server.serve_forever, daemon=True, name="ecs-task-credentials").start()
        return _plain_server.server_address[1]


def _text(body: str, status: int = 200):
    return status, {"Content-Type": "text/plain"}, body.encode()


def _json_resp(payload, status: int = 200):
    return status, {"Content-Type": "application/json"}, json.dumps(payload).encode()


def _unauthorized():
    return _text("Unauthorized", 401)


def _not_found():
    return _text("Not Found", 404)


def _v2_required() -> bool:
    return os.environ.get("MINISTACK_IMDS_V2_REQUIRED", "").lower() in ("1", "true", "yes")


def _check_token(headers: dict) -> bool:
    token = headers.get("x-aws-ec2-metadata-token", "")
    if not token:
        return not _v2_required()
    expiry = _tokens.get(token)
    if expiry is None:
        return False
    if expiry < time.time():
        _tokens.pop(token, None)
        return False
    return True


def _issue_token(headers: dict):
    ttl_raw = headers.get("x-aws-ec2-metadata-token-ttl-seconds", "21600")
    try:
        ttl = max(1, min(21600, int(ttl_raw)))
    except (TypeError, ValueError):
        return _text("Invalid TTL", 400)
    token = secrets.token_urlsafe(43)
    _tokens[token] = time.time() + ttl
    headers_out = {
        "Content-Type": "text/plain",
        "X-Aws-Ec2-Metadata-Token-Ttl-Seconds": str(ttl),
    }
    return 200, headers_out, token.encode()


def _credentials_doc() -> dict:
    """EC2 IMDS credentials document shape (`/latest/meta-data/iam/security-credentials/<role>`)."""
    return {
        "Code": "Success",
        "LastUpdated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "Type": "AWS-HMAC",
        "AccessKeyId": _gen_session_access_key(),
        "SecretAccessKey": _gen_secret(),
        "Token": _gen_session_token(),
        "Expiration": _future(3600),
    }


def _ecs_task_credentials_doc(record: dict) -> dict:
    """ECS task role document: AccessKeyId, SecretAccessKey, Token, Expiration, RoleArn (no IMDS-only fields)."""
    if time.time() > record["Expiration"] - _TASK_CREDENTIALS_RENEW:
        _issue_task_session(record)
    return {
        "AccessKeyId": record["AccessKeyId"],
        "SecretAccessKey": record["SecretAccessKey"],
        "Token": record["Token"],
        "Expiration": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(record["Expiration"])),
        "RoleArn": record["RoleArn"],
    }


def _identity_document() -> dict:
    return {
        "accountId": get_account_id(),
        "architecture": "x86_64",
        "availabilityZone": f"{get_region()}a",
        "imageId": "ami-ministack",
        "instanceId": _INSTANCE_ID,
        "instanceType": "t3.micro",
        "pendingTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "privateIp": "127.0.0.1",
        "region": get_region(),
        "version": "2017-09-30",
    }


_META_FLAT: dict[str, str] = {
    "ami-id": "ami-ministack",
    "ami-launch-index": "0",
    "ami-manifest-path": "(unknown)",
    "hostname": "ministack.local",
    "instance-action": "none",
    "instance-life-cycle": "on-demand",
    "instance-type": "t3.micro",
    "local-hostname": "ministack.local",
    "local-ipv4": "127.0.0.1",
    "mac": "02:00:00:00:00:00",
    "profile": "default-hvm",
    "public-hostname": "ministack.local",
    "public-ipv4": "127.0.0.1",
    "reservation-id": "r-" + new_uuid().replace("-", "")[:17],
    "security-groups": "default",
}


async def handle_request(method, path, headers, body, query_params):
    method = method.upper()
    path = path.rstrip("/") or path

    if path.startswith("/v2/credentials/"):
        if method != "GET":
            return _text("Method Not Allowed", 405)
        record = _task_credentials.get(path[len("/v2/credentials/"):])
        return _json_resp(_ecs_task_credentials_doc(record)) if record else _not_found()

    if path.startswith("/latest/api/token"):
        if method != "PUT":
            return _text("Method Not Allowed", 405)
        return _issue_token(headers)

    if not _check_token(headers):
        return _unauthorized()

    if method != "GET":
        return _text("Method Not Allowed", 405)

    if path == "/latest/meta-data" or path == "/latest/meta-data/":
        keys = sorted(set(list(_META_FLAT.keys()) + [
            "instance-id", "placement/", "iam/", "services/",
        ]))
        return _text("\n".join(keys))

    if path == "/latest/meta-data/instance-id":
        return _text(_INSTANCE_ID)

    if path.startswith("/latest/meta-data/placement/"):
        leaf = path[len("/latest/meta-data/placement/"):]
        region = get_region()
        placement = {
            "availability-zone": f"{region}a",
            "availability-zone-id": f"{region[:3]}1-az1",
            "region": region,
        }
        if leaf == "":
            return _text("\n".join(sorted(placement.keys())))
        if leaf in placement:
            return _text(placement[leaf])
        return _not_found()

    if path == "/latest/meta-data/iam/security-credentials" or \
            path == "/latest/meta-data/iam/security-credentials/":
        return _text(_DEFAULT_ROLE)

    if path.startswith("/latest/meta-data/iam/security-credentials/"):
        role = path[len("/latest/meta-data/iam/security-credentials/"):]
        if role != _DEFAULT_ROLE:
            return _not_found()
        return _json_resp(_credentials_doc())

    if path == "/latest/meta-data/iam/info":
        return _json_resp({
            "Code": "Success",
            "LastUpdated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "InstanceProfileArn":
                f"arn:aws:iam::{get_account_id()}:instance-profile/{_DEFAULT_ROLE}",
            "InstanceProfileId": _INSTANCE_PROFILE_ID,
        })

    if path == "/latest/dynamic/instance-identity/document":
        return _json_resp(_identity_document())

    if path == "/latest/dynamic/instance-identity/pkcs7" or \
            path == "/latest/dynamic/instance-identity/signature":
        return _text("ministack-unsigned")

    if path.startswith("/latest/meta-data/"):
        leaf = path[len("/latest/meta-data/"):]
        if leaf in _META_FLAT:
            return _text(_META_FLAT[leaf])

    return _not_found()


def get_state() -> dict:
    return {}


def load_persisted_state(data: dict) -> None:
    pass
