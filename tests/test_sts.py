import contextlib
import json
import os
import re

import pytest
from botocore.exceptions import ClientError


def test_sts_get_caller_identity(sts):
    resp = sts.get_caller_identity()
    assert resp["Account"] == "000000000000"

def test_sts_assume_role_returns_credentials(sts):
    resp = sts.assume_role(
        RoleArn="arn:aws:iam::000000000000:role/test-role",
        RoleSessionName="intg-session",
    )
    creds = resp["Credentials"]
    assert "AccessKeyId" in creds
    assert "SecretAccessKey" in creds
    assert "SessionToken" in creds
    assert "Expiration" in creds
    assert resp["AssumedRoleUser"]["Arn"]

@pytest.mark.parametrize("key_id, account", [
    ("AKIAZZZZZZZZZZZZZZZZ", "673894223475"), ("ASIAZZZZZZZZZZZZZZZZ", "673894223475"),
    ("AKIA2222222222222222", "744830457525"), ("AKIAQAAAAAABAAAAAAAA", "000000000002"),
    ("AKIA7777777777777777", "1099511627775"), ("AKIAZZZZZZZ0ZZZZZZZZ", "673894223425"),
    ("AKIAQAAAAAAAAAAA", "000000000000"), ("AKIAQAAAAAAAAAAAAAAAAAAAB", "000000000000"),
])
def test_sts_get_access_key_info(sts, key_id, account):
    """An unknown AKIA or ASIA key id answers the account encoded in the id."""
    assert sts.get_access_key_info(AccessKeyId=key_id)["Account"] == account


@pytest.mark.parametrize("key_id, message", [
    ("AKIAIOSFODNN7EXAMPLE", "Access key ID is not valid."),
    ("AKIA0123456789ABCDEF", "Access key ID is not valid."),
    ("ABIAZZZZZZZZZZZZZZZZ", "Access key ID is not valid."),
    ("AKIAQAAAAAAAAAAAAAAAAAAABB", "Access key ID is not valid."),
    ("AKIAPAAAAAAAAAAAAAAA", "Access key ID is not valid."),
    ("A" * 128, "Access key ID is not valid."),
    (None, "1 validation error detected: Value null at 'accessKeyId' failed to satisfy constraint: "
           "Member must not be null"),
    ("abc", "1 validation error detected: Value 'abc' at 'accessKeyId' failed to satisfy constraint: "
            "Member must have length greater than or equal to 16"),
    ("a-b", "2 validation errors detected: Value 'a-b' at 'accessKeyId' failed to satisfy constraint: "
            "Member must satisfy regular expression pattern: [\\w]*; Value 'a-b' at 'accessKeyId' failed to "
            "satisfy constraint: Member must have length greater than or equal to 16"),
    ("A" * 129, f"1 validation error detected: Value '{'A' * 129}' at 'accessKeyId' failed to satisfy "
                "constraint: Member must have length less than or equal to 128"),
])
def test_sts_get_access_key_info_rejects_invalid_key_id(key_id, message):
    """A malformed key id, or one that encodes no account, is a ValidationError."""
    from conftest import make_client

    client = make_client("sts", {"parameter_validation": False})
    with pytest.raises(ClientError) as exc:
        client.get_access_key_info(**({} if key_id is None else {"AccessKeyId": key_id}))
    assert exc.value.response["Error"]["Code"] == "ValidationError"
    assert exc.value.response["Error"]["Message"] == message


def test_sts_get_access_key_info_returns_owning_account(sts):
    """A key the emulator issued answers the account that owns it, not the caller's."""
    import boto3

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    other = {"endpoint_url": endpoint, "region_name": "us-east-1",
             "aws_access_key_id": "111111111111", "aws_secret_access_key": "test"}
    iam_other = boto3.client("iam", **other)
    iam_other.create_user(UserName="key-info-owner")
    user_key = iam_other.create_access_key(UserName="key-info-owner")["AccessKey"]["AccessKeyId"]
    try:
        session_key = boto3.client("sts", **other).get_session_token()["Credentials"]["AccessKeyId"]
        assert sts.get_access_key_info(AccessKeyId=user_key)["Account"] == "111111111111"
        assert sts.get_access_key_info(AccessKeyId=session_key)["Account"] == "111111111111"
    finally:
        iam_other.delete_access_key(UserName="key-info-owner", AccessKeyId=user_key)
        iam_other.delete_user(UserName="key-info-owner")


def test_sts_get_access_key_info_configured_root_key(monkeypatch):
    """The configured root key answers the emulator's account, not an account decoded from the id."""
    import asyncio

    from ministack.services import sts as sts_svc

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAROOTCONFIGURED1")
    monkeypatch.setenv("MINISTACK_ACCOUNT_ID", "123456789012")
    status, _, payload = asyncio.run(sts_svc.handle_request(
        "POST", "/", {"content-type": "application/x-www-form-urlencoded"},
        b"Action=GetAccessKeyInfo&Version=2011-06-15&AccessKeyId=AKIAROOTCONFIGURED1", {},
    ))
    assert status == 200
    assert b"<Account>123456789012</Account>" in payload

def test_sts_get_caller_identity_full(sts):
    resp = sts.get_caller_identity()
    assert resp["Account"] == "000000000000"
    assert "Arn" in resp
    assert "UserId" in resp

def test_sts_assume_role(sts):
    resp = sts.assume_role(
        RoleArn="arn:aws:iam::000000000000:role/iam-test-role",
        RoleSessionName="test-session",
        DurationSeconds=900,
    )
    creds = resp["Credentials"]
    assert creds["AccessKeyId"].startswith("ASIA")
    assert len(creds["SecretAccessKey"]) > 0
    assert len(creds["SessionToken"]) > 0
    assert "Expiration" in creds

    assumed = resp["AssumedRoleUser"]
    assert "test-session" in assumed["Arn"]
    assert "AssumedRoleId" in assumed


@pytest.mark.parametrize("auth, status", [(True, 400), (False, 200)])
def test_sts_assume_role_refuses_session_tag_keys_differing_in_case_under_auth(monkeypatch, auth, status):
    import asyncio

    import ministack.app as app_mod
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_mod

    monkeypatch.setattr(app_mod, "AUTH", auth)
    role = f"tag-case-{os.urandom(4).hex()}"
    trust = {"Statement": [{"Effect": "Allow", "Principal": {"AWS": "000000000000"},
                            "Action": ["sts:AssumeRole", "sts:TagSession"]}]}
    iam_svc._roles[role] = {"RoleName": role, "Arn": f"arn:aws:iam::000000000000:role/{role}", "Tags": [],
                            "AssumeRolePolicyDocument": json.dumps(trust)}
    body = (f"Action=AssumeRole&Version=2011-06-15&RoleSessionName=tags&RoleArn=arn:aws:iam::000000000000:role/{role}"
            "&Tags.member.1.Key=team&Tags.member.1.Value=blue&Tags.member.2.Key=TEAM&Tags.member.2.Value=red").encode()
    headers = {"content-type": "application/x-www-form-urlencoded",
               "authorization": "AWS4-HMAC-SHA256 Credential=test/20260930/us-east-1/sts/aws4_request"}
    try:
        got, _headers, payload = asyncio.run(sts_mod.handle_request("POST", "/", headers, body, {}))
    finally:
        iam_svc._roles.pop(role, None)
    assert got == status
    if auth:
        assert b"<Code>InvalidParameterValue</Code>" in payload
        assert b"Tag keys are case insensitive" in payload


def test_sts_assumed_role_arn_uses_sts_service(sts):
    """Real AWS returns AssumeRole's AssumedRoleUser.Arn under the sts
    service, not iam — e.g. arn:aws:sts::123456789012:assumed-role/demo/Sess.
    Pinning this against future regressions."""
    resp = sts.assume_role(
        RoleArn="arn:aws:iam::000000000000:role/demo",
        RoleSessionName="TestAR",
    )
    arn = resp["AssumedRoleUser"]["Arn"]
    assert arn == "arn:aws:sts::000000000000:assumed-role/demo/TestAR", arn

    resp_wi = sts.assume_role_with_web_identity(
        RoleArn="arn:aws:iam::000000000000:role/demo",
        RoleSessionName="WebSess",
        WebIdentityToken="dummy.jwt.token",
    )
    arn_wi = resp_wi["AssumedRoleUser"]["Arn"]
    assert arn_wi == "arn:aws:sts::000000000000:assumed-role/demo/WebSess", arn_wi


def test_sts_assume_role_allows_colon_in_role_path(sts):
    resp = sts.assume_role(
        RoleArn="arn:aws:iam::000000000000:role/team:dev/demo",
        RoleSessionName="PathSess",
    )

    assert resp["AssumedRoleUser"]["Arn"] == (
        "arn:aws:sts::000000000000:assumed-role/demo/PathSess"
    )


@pytest.mark.parametrize(
    "role_arn",
    [
        "not-an-arn-but-long-enough",
        "arn:aws:lambda:us-east-1:000000000000:function:demo",
        "arn:aws:iam::000000000000:user/demo",
        "arn:aws:iam:us-east-1:000000000000:role/demo",
        "arn:aws:iam::not-an-account:role/demo",
        "arn:aws:iam::000000000000:role/demo:bad",
        "arn:aws:iam::000000000000:role/",
    ],
)
def test_sts_assume_role_rejects_invalid_role_arns(sts, role_arn):
    with pytest.raises(ClientError) as exc:
        sts.assume_role(RoleArn=role_arn, RoleSessionName="BadRoleArn")

    assert exc.value.response["Error"]["Code"] == "ValidationError"


@pytest.mark.parametrize(
    "role_arn",
    [
        "not-an-arn-but-long-enough",
        "arn:aws:sts::000000000000:assumed-role/demo/session",
        "arn:aws:iam::not-an-account:role/demo",
        "arn:aws:iam::000000000000:role/demo:bad",
        "arn:aws:iam::000000000000:policy/demo",
    ],
)
def test_sts_assume_role_with_web_identity_rejects_invalid_role_arns(sts, role_arn):
    with pytest.raises(ClientError) as exc:
        sts.assume_role_with_web_identity(
            RoleArn=role_arn,
            RoleSessionName="BadRoleArnWebIdentity",
            WebIdentityToken="dummy.jwt.token",
        )

    assert exc.value.response["Error"]["Code"] == "ValidationError"


def test_sts_get_session_token(sts):
    resp = sts.get_session_token(DurationSeconds=900)
    creds = resp["Credentials"]
    assert "AccessKeyId" in creds
    assert "SecretAccessKey" in creds
    assert "SessionToken" in creds
    assert "Expiration" in creds


def test_sts_get_session_token_retains_iam_user_identity(iam):
    import boto3

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    user_name = "session-token-user"
    iam.create_user(UserName=user_name)
    source = iam.create_access_key(UserName=user_name)["AccessKey"]
    try:
        source_sts = boto3.client(
            "sts",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id=source["AccessKeyId"],
            aws_secret_access_key=source["SecretAccessKey"],
        )
        session = source_sts.get_session_token(DurationSeconds=900)["Credentials"]
        session_sts = boto3.client(
            "sts",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id=session["AccessKeyId"],
            aws_secret_access_key=session["SecretAccessKey"],
            aws_session_token=session["SessionToken"],
        )

        identity = session_sts.get_caller_identity()

        assert identity["Arn"] == f"arn:aws:iam::000000000000:user/{user_name}"
        assert identity["UserId"]
    finally:
        iam.delete_access_key(
            UserName=user_name,
            AccessKeyId=source["AccessKeyId"],
        )
        iam.delete_user(UserName=user_name)


def test_sts_get_session_token_rejects_unknown_caller_when_auth_enabled(monkeypatch):
    import asyncio

    import ministack.app as app_mod
    from ministack.services import sts as sts_mod

    issued_key = "test-rejected-session-key"
    monkeypatch.setattr(app_mod, "AUTH", True)
    monkeypatch.setattr(sts_mod, "_gen_session_access_key", lambda: issued_key)
    body = b"Action=GetSessionToken&Version=2011-06-15&DurationSeconds=900"
    headers = {
        "authorization": (
            "AWS4-HMAC-SHA256 "
            "Credential=unknown-caller/20260908/us-east-1/sts/aws4_request"
        ),
        "content-type": "application/x-www-form-urlencoded",
    }

    status, _headers, payload = asyncio.run(
        sts_mod.handle_request("POST", "/", headers, body, {})
    )

    assert status == 403
    assert b"InvalidClientTokenId" in payload
    assert issued_key not in sts_mod._sessions


def test_sts_get_session_token_resolves_query_signed_iam_caller(monkeypatch):
    import asyncio

    import ministack.app as app_mod
    from ministack.core.responses import get_account_id, set_request_account_id
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_mod

    account_id = "123456789012"
    user_name = "query-user"
    source_key = "test-query-user-key"
    issued_key = "test-issued-session-key"
    original_account = get_account_id()
    monkeypatch.setattr(app_mod, "AUTH", True)
    monkeypatch.setattr(sts_mod, "_gen_session_access_key", lambda: issued_key)
    set_request_account_id(account_id)
    iam_svc._users.set_scoped(account_id, None, user_name, {
        "UserName": user_name,
        "UserId": "test-query-user-id",
        "Arn": f"arn:aws:iam::{account_id}:user/team/{user_name}",
        "Path": "/team/",
        "AttachedPolicies": [],
    })
    iam_svc._access_keys.set_scoped(account_id, None, source_key, {
        "AccessKeyId": source_key,
        "SecretAccessKey": "test-query-user-secret",
        "Status": "Active",
        "UserName": user_name,
    })
    query = {
        "Action": ["GetSessionToken"],
        "DurationSeconds": ["900"],
        "X-Amz-Credential": [
            f"{source_key}/20260908/us-east-1/sts/aws4_request"
        ],
    }
    try:
        status, _headers, _payload = asyncio.run(
            sts_mod.handle_request("GET", "/", {}, b"", query)
        )

        assert status == 200
        assert sts_mod._sessions[issued_key]["Arn"] == (
            f"arn:aws:iam::{account_id}:user/team/{user_name}"
        )
        assert sts_mod._sessions[issued_key]["PrincipalType"] == "User"
        assert sts_mod._sessions[issued_key]["PrincipalName"] == user_name
        assert sts_mod._sessions[issued_key]["SourceAccessKeyId"] == source_key
    finally:
        sts_mod._sessions.pop(issued_key, None)
        iam_svc._access_keys.pop_scoped(account_id, None, source_key, None)
        iam_svc._users.pop_scoped(account_id, None, user_name, None)
        set_request_account_id(original_account)




@pytest.mark.parametrize("auth_enabled", [False, True])
def test_sts_get_caller_identity_rejects_expired_session(monkeypatch, auth_enabled):
    import asyncio
    import time

    import ministack.app as app_mod
    from ministack.core.responses import get_account_id
    from ministack.services import sts as sts_mod

    account_id = get_account_id()
    access_key = "test-expired-identity-session"
    monkeypatch.setattr(app_mod, "AUTH", auth_enabled)
    sts_mod._sessions[access_key] = {
        "Arn": f"arn:aws:iam::{account_id}:user/expired-user",
        "UserId": "test-expired-user-id",
        "SecretAccessKey": "test-expired-secret",
        "SessionToken": "test-expired-token",
        "Expiration": time.time() - 1,
        "AccountId": account_id,
        "PrincipalType": "User",
        "PrincipalName": "expired-user",
    }
    query = {"Action": ["GetCallerIdentity"]}
    headers = {
        "authorization": (
            "AWS4-HMAC-SHA256 "
            f"Credential={access_key}/20260908/us-east-1/sts/aws4_request"
        )
    }
    try:
        status, _headers, payload = asyncio.run(
            sts_mod.handle_request("GET", "/", headers, b"", query)
        )

        assert status == 403
        assert b"<Code>ExpiredToken</Code>" in payload
    finally:
        sts_mod._sessions.pop(access_key, None)


def test_sts_get_session_token_rejects_temporary_caller_when_auth_enabled(monkeypatch):
    import asyncio
    import time

    import ministack.app as app_mod
    from ministack.core.responses import get_account_id
    from ministack.services import sts as sts_mod

    account_id = get_account_id()
    source_key = "test-temporary-source-key"
    issued_key = "test-renewed-session-key"
    monkeypatch.setattr(app_mod, "AUTH", True)
    monkeypatch.setattr(sts_mod, "_gen_session_access_key", lambda: issued_key)
    sts_mod._sessions[source_key] = {
        "Arn": f"arn:aws:iam::{account_id}:user/session-user",
        "UserId": "test-session-user-id",
        "SecretAccessKey": "test-temporary-secret",
        "SessionToken": "test-temporary-token",
        "Expiration": time.time() + 900,
        "AccountId": account_id,
        "PrincipalType": "User",
    }
    body = b"Action=GetSessionToken&Version=2011-06-15&DurationSeconds=900"
    headers = {
        "authorization": (
            "AWS4-HMAC-SHA256 "
            f"Credential={source_key}/20260908/us-east-1/sts/aws4_request"
        ),
        "content-type": "application/x-www-form-urlencoded",
    }
    try:
        status, _headers, payload = asyncio.run(
            sts_mod.handle_request("POST", "/", headers, body, {})
        )

        assert status == 403
        assert b"AccessDenied" in payload
        assert issued_key not in sts_mod._sessions
    finally:
        sts_mod._sessions.pop(source_key, None)


def test_sts_get_federation_token_names_the_federated_user(sts):
    policy = json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "sqs:ListQueues", "Resource": "*"}]})
    resp = sts.get_federation_token(Name="fed", Policy=policy)
    assert resp["FederatedUser"] == {
        "FederatedUserId": "000000000000:fed",
        "Arn": "arn:aws:sts::000000000000:federated-user/fed",
    }
    creds = resp["Credentials"]
    import boto3
    fed = boto3.client("sts", endpoint_url=sts.meta.endpoint_url, region_name="us-east-1",
                       aws_access_key_id=creds["AccessKeyId"],
                       aws_secret_access_key=creds["SecretAccessKey"],
                       aws_session_token=creds["SessionToken"])
    assert fed.get_caller_identity()["Arn"] == "arn:aws:sts::000000000000:federated-user/fed"


_SESSION_POLICY_ERRORS = [
    ({"Policy": '{"Statement":'}, "MalformedPolicyDocument"),
    ({"Policy": json.dumps({"Statement": [{"Effect": "Maybe", "Action": "*", "Resource": "*"}]})},
     "MalformedPolicyDocument"),
    ({"Policy": json.dumps({"Statement": [{"Effect": "Allow", "Action": f"sqs:A{i}", "Resource": "<&>"}
                                          for i in range(60)]})}, "ValidationError"),
    ({"PolicyArns": [{"arn": "arn:aws:iam::000000000000:policy/no-such-session-policy"}]}, "ValidationError"),
    ({"PolicyArns": [{"arn": "arn:aws:iam::aws:policy/NoSuchManagedSessionPolicy"}]}, "ValidationError"),
]


@pytest.mark.parametrize("params, code", _SESSION_POLICY_ERRORS)
def test_sts_get_federation_token_validates_session_policies(sts, params, code):
    with pytest.raises(ClientError) as exc:
        sts.get_federation_token(Name="fed", **params)
    assert exc.value.response["Error"]["Code"] == code


@pytest.mark.parametrize("auth", [True, False])
@pytest.mark.parametrize("params, code", _SESSION_POLICY_ERRORS)
def test_sts_assume_role_validates_session_policies_under_auth(monkeypatch, auth, params, code):
    import asyncio
    from urllib.parse import urlencode

    import ministack.app as app_mod
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_mod

    monkeypatch.setattr(app_mod, "AUTH", auth)
    role = f"session-policy-{os.urandom(4).hex()}"
    trust = {"Statement": [{"Effect": "Allow", "Principal": {"AWS": "000000000000"}, "Action": "sts:AssumeRole"}]}
    iam_svc._roles[role] = {"RoleName": role, "Arn": f"arn:aws:iam::000000000000:role/{role}", "Tags": [],
                            "AssumeRolePolicyDocument": json.dumps(trust)}
    query = {"Action": "AssumeRole", "Version": "2011-06-15", "RoleSessionName": "s1",
             "RoleArn": f"arn:aws:iam::000000000000:role/{role}"}
    if "Policy" in params:
        query["Policy"] = params["Policy"]
    for n, entry in enumerate(params.get("PolicyArns", []), 1):
        query[f"PolicyArns.member.{n}.arn"] = entry["arn"]
    headers = {"content-type": "application/x-www-form-urlencoded",
               "authorization": "AWS4-HMAC-SHA256 Credential=test/20260930/us-east-1/sts/aws4_request"}
    try:
        status, _headers, payload = asyncio.run(sts_mod.handle_request(
            "POST", "/", headers, urlencode(query).encode(), {}))
    finally:
        iam_svc._roles.pop(role, None)
    if auth:
        assert (status, f"<Code>{code}</Code>".encode() in payload) == (400, True)
    else:
        assert status == 200


@pytest.mark.parametrize("name, value, constraint", [
    (None, "null", "Member must not be null"),
    ("f", "'f'", "Member must have length greater than or equal to 2"),
    ("x" * 33, f"'{'x' * 33}'", "Member must have length less than or equal to 32"),
    ("fed <&>", "'fed <&>'", "Member must satisfy regular expression pattern: [\\w+=,.@-]*"),
])
def test_sts_get_federation_token_validates_the_name(sts, name, value, constraint):
    import boto3
    from botocore.config import Config

    unchecked = boto3.client("sts", endpoint_url=sts.meta.endpoint_url, region_name="us-east-1",
                             aws_access_key_id="test", aws_secret_access_key="test",
                             config=Config(parameter_validation=False))
    with pytest.raises(ClientError) as exc:
        unchecked.get_federation_token(**({} if name is None else {"Name": name}))
    assert exc.value.response["Error"]["Message"] == (
        f"1 validation error detected: Value {value} at 'name' failed to satisfy constraint: {constraint}")


def test_sts_session_policy_arns_are_looked_up_in_the_role_account(sts):
    import uuid

    import boto3

    role_account = "222233334444"
    iam = boto3.client("iam", endpoint_url=sts.meta.endpoint_url, region_name="us-east-1",
                       aws_access_key_id=role_account, aws_secret_access_key="test")
    name = f"session-{uuid.uuid4().hex[:8]}"
    arn = iam.create_policy(PolicyName=name, PolicyDocument=json.dumps(
        {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "sqs:*", "Resource": "*"}]}),
    )["Policy"]["Arn"]
    iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps({"Statement": [
        {"Effect": "Allow", "Principal": {"AWS": "000000000000"}, "Action": "sts:AssumeRole"}]}))
    try:
        resp = sts.assume_role(RoleArn=f"arn:aws:iam::{role_account}:role/{name}", RoleSessionName="s1",
                               PolicyArns=[{"arn": arn}])
        assert resp["AssumedRoleUser"]["Arn"] == f"arn:aws:sts::{role_account}:assumed-role/{name}/s1"
    finally:
        iam.delete_role(RoleName=name)
        iam.delete_policy(PolicyArn=arn)


def test_sts_get_federation_token_refuses_session_credentials(monkeypatch):
    import asyncio
    import time

    import ministack.app as app_mod
    from ministack.core.responses import get_account_id
    from ministack.services import sts as sts_mod

    account_id = get_account_id()
    source_key = "test-federation-source-key"
    monkeypatch.setattr(app_mod, "AUTH", True)
    sts_mod._sessions[source_key] = {
        "Arn": f"arn:aws:sts::{account_id}:assumed-role/role/session",
        "UserId": "AROA123:session", "SecretAccessKey": "secret",
        "SessionToken": "token", "Expiration": time.time() + 900,
        "AccountId": account_id, "PrincipalType": "AssumedRole",
    }
    headers = {
        "authorization": f"AWS4-HMAC-SHA256 Credential={source_key}/20260930/us-east-1/sts/aws4_request",
        "content-type": "application/x-www-form-urlencoded",
        "x-amz-security-token": "token",
    }
    try:
        status, _headers, payload = asyncio.run(sts_mod.handle_request(
            "POST", "/", headers, b"Action=GetFederationToken&Version=2011-06-15&Name=fed", {}))
    finally:
        sts_mod._sessions.pop(source_key, None)
    assert status == 403
    assert b"Cannot call GetFederationToken with session credentials" in payload


@pytest.mark.parametrize("auth_enabled", [False, True])
@pytest.mark.parametrize("action", ["GetSessionToken", "AssumeRole"])
@pytest.mark.parametrize("credential_kind", ["unknown", "inactive", "expired"])
def test_sts_credential_rejections_require_auth(monkeypatch, auth_enabled, action, credential_kind):
    import asyncio
    import time

    from ministack import app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_svc

    key = "test-sts-mode-key"
    account = "000000000000"
    monkeypatch.setattr(app_mod, "AUTH", auth_enabled)
    if credential_kind == "inactive":
        iam_svc._access_keys.set_scoped(account, None, key, {
            "UserName": "alice", "Status": "Inactive", "SecretAccessKey": "secret",
        })
    if credential_kind == "expired":
        sts_svc._sessions[key] = {
            "Arn": f"arn:aws:sts::{account}:assumed-role/role/session",
            "UserId": "role:session", "SecretAccessKey": "secret",
            "Expiration": time.time() - 60,
        }
    previous = set(sts_svc._sessions)
    try:
        with request_scope(account, "us-east-1"):
            status, _, _ = asyncio.run(sts_svc.handle_request(
                "GET", "/", {
                    "authorization": f"AWS4-HMAC-SHA256 Credential={key}/20260911/us-east-1/sts/aws4_request",
                }, b"", {
                    "Action": [action], "RoleArn": [f"arn:aws:iam::{account}:role/role"],
                    "RoleSessionName": ["session"],
                },
            ))
        assert status == (403 if auth_enabled else 200)
    finally:
        iam_svc._access_keys.pop_scoped(account, None, key, None)
        for created in set(sts_svc._sessions) - previous:
            sts_svc._sessions.pop(created, None)
        sts_svc._sessions.pop(key, None)


@pytest.mark.parametrize("auth_enabled", [False, True])
@pytest.mark.parametrize("action", ["GetCallerIdentity", "GetSessionToken", "GetAccessKeyInfo"])
@pytest.mark.parametrize("statement", [
    None,
    {"Effect": "Deny", "Action": "*", "Resource": "*"},
    {"Effect": "Allow", "Action": "sts:GetAccessKeyInfo", "Resource": "*"},
])
def test_sts_policies_reach_only_get_access_key_info(monkeypatch, auth_enabled, action, statement):
    """Under AUTH GetAccessKeyInfo needs an Allow; GetCallerIdentity and GetSessionToken always succeed."""
    import asyncio

    from ministack import app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_svc

    account = "000000000000"
    user_name = "sts-deny-all-user"
    key = "AKIASTSDENYALLACTIVE"
    monkeypatch.setattr(app_mod, "AUTH", auth_enabled)
    previous = set(sts_svc._sessions)
    with request_scope(account, "us-east-1"):
        iam_svc._users.set_scoped(account, None, user_name, {
            "UserName": user_name, "UserId": "AIDASTSDENYALLUSER", "Path": "/",
            "Arn": f"arn:aws:iam::{account}:user/{user_name}", "AttachedPolicies": [],
        })
        if statement:
            iam_svc._user_inline_policies[user_name] = {"p": {"Statement": [statement]}}
        iam_svc._access_keys.set_scoped(account, None, key, {
            "AccessKeyId": key, "SecretAccessKey": "secret", "Status": "Active", "UserName": user_name,
        })
        try:
            status, _, payload = asyncio.run(app_mod._dispatch_service_request(
                "POST", "/", {
                    "host": "sts.localhost",
                    "authorization": f"AWS4-HMAC-SHA256 Credential={key}/20260929/us-east-1/sts/aws4_request",
                    "content-type": "application/x-www-form-urlencoded",
                }, f"Action={action}&Version=2011-06-15&AccessKeyId={key}".encode(), {}, "req-1",
            ))
        finally:
            iam_svc._access_keys.pop_scoped(account, None, key, None)
            iam_svc._user_inline_policies.pop(user_name, None)
            iam_svc._users.pop_scoped(account, None, user_name, None)
            for created in set(sts_svc._sessions) - previous:
                sts_svc._sessions.pop(created, None)
    if auth_enabled and action == "GetAccessKeyInfo" and statement is None:
        assert status == 403
        assert (b"is not authorized to perform: sts:GetAccessKeyInfo because no identity-based policy "
                b"allows the sts:GetAccessKeyInfo action") in payload
    elif auth_enabled and action == "GetAccessKeyInfo" and statement["Effect"] == "Deny":
        assert status == 403
        assert b"AccessDenied" in payload
    else:
        assert status == 200


def test_sts_assume_role_with_web_identity(sts, iam):
    iam.create_role(
        RoleName="test-oidc-role",
        AssumeRolePolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Action": "sts:AssumeRoleWithWebIdentity",
            "Principal": {"Federated": "arn:aws:iam::000000000000:oidc-provider/oidc.example.com"}}]}),
    )
    role_arn = "arn:aws:iam::000000000000:role/test-oidc-role"
    resp = sts.assume_role_with_web_identity(
        RoleArn=role_arn,
        RoleSessionName="ci-session",
        WebIdentityToken=_web_token({"iss": "https://oidc.example.com", "aud": "ci", "sub": "ci-user"}),
    )
    creds = resp["Credentials"]
    assert "AccessKeyId" in creds
    assert "SecretAccessKey" in creds
    assert "SessionToken" in creds
    assert "Expiration" in creds


def _web_token(claims):
    import base64

    def b64(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()
    return f"{b64({'alg': 'RS256'})}.{b64(claims)}.sig"


@pytest.mark.parametrize("role,status", [
    ("trust-web", 200), ("trust-web-aud", 403), ("trust-web-aws", 403),
])
def test_sts_assume_role_with_web_identity_checks_trust(monkeypatch, role, status):
    import asyncio
    from urllib.parse import urlencode

    from ministack import app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_svc

    account, host = "000000000000", "issuer.example.com/pool"
    provider = f"arn:aws:iam::{account}:oidc-provider/{host}"

    def federated(aud):
        return [{"Effect": "Allow", "Action": "sts:AssumeRoleWithWebIdentity", "Principal": {"Federated": provider},
                 "Condition": {"StringEquals": {f"{host}:aud": aud}}}]
    trust = {"trust-web": federated("client-a"), "trust-web-aud": federated("client-b"),
             "trust-web-aws": [{"Effect": "Allow", "Action": "sts:AssumeRoleWithWebIdentity",
                                "Principal": {"AWS": account}}]}[role]
    monkeypatch.setattr(app_mod, "AUTH", True)
    iam_svc._roles.set_scoped(account, None, role, {
        "RoleName": role, "Arn": f"arn:aws:iam::{account}:role/{role}", "Tags": [],
        "AssumeRolePolicyDocument": json.dumps({"Version": "2012-10-17", "Statement": trust})})
    body = urlencode({"Action": "AssumeRoleWithWebIdentity", "RoleSessionName": "trust",
                      "RoleArn": f"arn:aws:iam::{account}:role/{role}",
                      "WebIdentityToken": _web_token({"iss": f"https://{host}", "aud": "client-a", "sub": "u-1"})})
    try:
        with request_scope(account, "us-east-1"):
            got, _, payload = asyncio.run(sts_svc.handle_request(
                "POST", "/", {"content-type": "application/x-www-form-urlencoded"}, body.encode(), {}))
    finally:
        iam_svc._roles.pop_scoped(account, None, role, None)
    assert got == status
    if status == 403:
        assert b"Not authorized to perform sts:AssumeRoleWithWebIdentity" in payload


def _gwit_post(data: bytes):
    """POST raw form-encoded body to STS GetWebIdentityToken (boto3 has no client method)."""
    import urllib.error
    import urllib.request
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    req = urllib.request.Request(
        endpoint,
        data=data,
        method="POST",
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Authorization": "AWS4-HMAC-SHA256 Credential=test/20240101/us-east-1/sts/aws4_request, SignedHeaders=host, Signature=fake",
        },
    )
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def _b64url_pad(s):
    return s + "=" * (-len(s) % 4)


def test_sts_get_web_identity_token():
    """GetWebIdentityToken returns a JWT with AWS-spec claims (XML protocol)."""
    import base64
    import re
    status, body = _gwit_post(
        b"Action=GetWebIdentityToken&Audience=my-service&SigningAlgorithm=RS256&DurationSeconds=300"
    )
    assert status == 200
    assert "<WebIdentityToken>" in body
    token = re.search(r"<WebIdentityToken>(.+?)</WebIdentityToken>", body).group(1)
    parts = token.split(".")
    assert len(parts) == 3

    header = json.loads(base64.urlsafe_b64decode(_b64url_pad(parts[0])))
    payload = json.loads(base64.urlsafe_b64decode(_b64url_pad(parts[1])))

    assert header["typ"] == "JWT"
    # Header alg honestly reports HS256 (the actual signature algorithm used by
    # the emulator); SigningAlgorithm in the request is validated separately.
    assert header["alg"] == "HS256"
    assert payload["aud"] == "my-service"
    assert payload["iss"] == "https://sts.amazonaws.com"
    assert "sub" in payload
    assert "exp" in payload
    assert payload["exp"] - payload["iat"] == 300


def test_sts_get_web_identity_token_json_protocol():
    """JSON protocol returns int-epoch Expiration per ministack convention."""
    import urllib.error
    import urllib.request
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    req = urllib.request.Request(
        endpoint,
        data=json.dumps({"Audience": "x", "SigningAlgorithm": "RS256"}).encode(),
        method="POST",
        headers={
            "Content-Type": "application/x-amz-json-1.1",
            "X-Amz-Target": "AWSSecurityTokenServiceV20110615.GetWebIdentityToken",
            "Authorization": "AWS4-HMAC-SHA256 Credential=test/20240101/us-east-1/sts/aws4_request, SignedHeaders=host, Signature=fake",
        },
    )
    with urllib.request.urlopen(req) as r:
        assert r.status == 200
        data = json.loads(r.read())
    assert "WebIdentityToken" in data
    assert isinstance(data["Expiration"], int)


def test_sts_get_web_identity_token_es384():
    """ES384 is also a valid SigningAlgorithm value."""
    status, body = _gwit_post(b"Action=GetWebIdentityToken&Audience=x&SigningAlgorithm=ES384")
    assert status == 200


def test_sts_get_web_identity_token_multiple_audiences():
    """Audience.member.N produces aud as a list when multiple."""
    import base64
    import re
    status, body = _gwit_post(
        b"Action=GetWebIdentityToken&SigningAlgorithm=RS256"
        b"&Audience.member.1=alpha&Audience.member.2=beta"
    )
    assert status == 200
    token = re.search(r"<WebIdentityToken>(.+?)</WebIdentityToken>", body).group(1)
    payload = json.loads(base64.urlsafe_b64decode(_b64url_pad(token.split(".")[1])))
    assert payload["aud"] == ["alpha", "beta"]


def test_sts_get_web_identity_token_missing_signing_algorithm():
    status, body = _gwit_post(b"Action=GetWebIdentityToken&Audience=x")
    assert status == 400
    assert "MissingParameter" in body
    assert "SigningAlgorithm" in body


def test_sts_get_web_identity_token_invalid_signing_algorithm():
    status, body = _gwit_post(b"Action=GetWebIdentityToken&Audience=x&SigningAlgorithm=HS256")
    assert status == 400
    assert "ValidationError" in body


def test_sts_get_web_identity_token_missing_audience():
    status, body = _gwit_post(b"Action=GetWebIdentityToken&SigningAlgorithm=RS256")
    assert status == 400
    assert "MissingParameter" in body
    assert "Audience" in body


def test_sts_get_web_identity_token_too_many_audiences():
    audiences = "&".join(f"Audience.member.{i}=a{i}" for i in range(1, 12))
    data = f"Action=GetWebIdentityToken&SigningAlgorithm=RS256&{audiences}".encode()
    status, body = _gwit_post(data)
    assert status == 400
    assert "ValidationError" in body


def test_sts_get_web_identity_token_duration_too_short():
    status, body = _gwit_post(
        b"Action=GetWebIdentityToken&Audience=x&SigningAlgorithm=RS256&DurationSeconds=10"
    )
    assert status == 400
    assert "ValidationError" in body


def test_sts_get_web_identity_token_duration_too_long():
    status, body = _gwit_post(
        b"Action=GetWebIdentityToken&Audience=x&SigningAlgorithm=RS256&DurationSeconds=99999"
    )
    assert status == 400
    assert "ValidationError" in body
def test_get_caller_identity_reflects_assumed_role(sts_as_role):
    """GetCallerIdentity called with assumed-role creds must return the role ARN, not root."""
    identity = sts_as_role("arn:aws:iam::000000000000:role/MyTestRole", "caller-identity-session").get_caller_identity()

    assert identity["Account"] == "000000000000"
    assert "MyTestRole" in identity["Arn"]
    assert "caller-identity-session" in identity["Arn"]
    assert ":assumed-role/" in identity["Arn"]


def test_get_caller_identity_without_assume_role_returns_root(sts):
    """GetCallerIdentity with root/plain creds must still return root ARN."""
    identity = sts.get_caller_identity()
    assert identity["Arn"] == "arn:aws:iam::000000000000:root"


def test_get_caller_identity_different_roles_return_different_arns(sts_as_role):
    """Two distinct assumed roles must produce distinct caller identities."""
    arn_a = sts_as_role("arn:aws:iam::000000000000:role/RoleA", "session-a").get_caller_identity()["Arn"]
    arn_b = sts_as_role("arn:aws:iam::000000000000:role/RoleB", "session-b").get_caller_identity()["Arn"]

    assert "RoleA" in arn_a
    assert "RoleB" in arn_b
    assert arn_a != arn_b


def test_sts_cross_account_assumed_session_runs_in_role_account():
    """An assumed session's ASIA key resolves to the account of the role it
    assumed, so the session operates in that tenant — not the default one."""
    import boto3

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    caller = boto3.client(
        "sts", endpoint_url=endpoint, region_name="us-east-1",
        aws_access_key_id="111111111111", aws_secret_access_key="test",
    )
    resp = caller.assume_role(
        RoleArn="arn:aws:iam::999888777666:role/CrossReader",
        RoleSessionName="xacct",
    )
    assert resp["AssumedRoleUser"]["Arn"].startswith(
        "arn:aws:sts::999888777666:assumed-role/CrossReader/")
    creds = resp["Credentials"]
    session_sts = boto3.client(
        "sts", endpoint_url=endpoint, region_name="us-east-1",
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )
    assert session_sts.get_caller_identity()["Account"] == "999888777666"


def test_sts_assume_role_foreign_arn_never_falls_back_to_caller(monkeypatch):
    """Under AUTH, a role ARN naming another account resolves ONLY there: a
    miss is the same AccessDenied a denial produces (AWS never resolves the
    caller's same-named role, and never discloses role existence)."""
    import asyncio

    import ministack.app as app_mod
    from ministack.core.responses import set_request_account_id
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_mod

    monkeypatch.setattr(app_mod, "AUTH", True)
    set_request_account_id("111111111111")
    # The caller's own account HAS a role with the same name — the trap the
    # fallback used to fall into.
    iam_svc._roles.set_scoped("111111111111", None, "Trap", {
        "RoleName": "Trap",
        "Arn": "arn:aws:iam::111111111111:role/Trap",
        "AssumeRolePolicyDocument": "{}",
    })
    body = (
        "Action=AssumeRole&Version=2011-06-15"
        "&RoleArn=arn%3Aaws%3Aiam%3A%3A999999999999%3Arole%2FTrap"
        "&RoleSessionName=probe"
    ).encode()
    status, _headers, payload = asyncio.run(sts_mod.handle_request(
        "POST", "/", {"content-type": "application/x-www-form-urlencoded"},
        body, {},
    ))
    assert status == 403
    assert b"AccessDenied" in payload
    iam_svc._roles.pop_scoped("111111111111", None, "Trap", None)


@contextlib.contextmanager
def _iam_user_key(iam, user_name):
    """Create a user + access key, delete both on exit."""
    user = iam.create_user(UserName=user_name)["User"]
    key = iam.create_access_key(UserName=user_name)["AccessKey"]
    try:
        yield user, key
    finally:
        iam.delete_access_key(UserName=user_name, AccessKeyId=key["AccessKeyId"])
        iam.delete_user(UserName=user_name)


def test_sts_get_caller_identity_resolves_iam_user(iam):
    """GetCallerIdentity with an IAM-user key returns the user ARN, not root."""
    import boto3

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    with _iam_user_key(iam, "caller-identity-user") as (created, source):
        user_sts = boto3.client(
            "sts",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id=source["AccessKeyId"],
            aws_secret_access_key=source["SecretAccessKey"],
        )
        identity = user_sts.get_caller_identity()

        assert identity["Arn"] == "arn:aws:iam::000000000000:user/caller-identity-user"
        assert identity["UserId"] == created["UserId"]
        assert identity["Account"] == "000000000000"


def test_sts_get_caller_identity_json_protocol_resolves_iam_user(iam):
    """JSON protocol renders the resolved IAM-user identity, not root."""
    import urllib.request

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    with _iam_user_key(iam, "caller-identity-json-user") as (_, source):
        signed = AWSRequest(method="POST", url=endpoint, data=json.dumps({}).encode(), headers={
            "Content-Type": "application/x-amz-json-1.1",
            "X-Amz-Target": "AWSSecurityTokenServiceV20110615.GetCallerIdentity",
        })
        SigV4Auth(Credentials(source["AccessKeyId"], source["SecretAccessKey"]), "sts", "us-east-1").add_auth(signed)
        req = urllib.request.Request(endpoint, data=signed.body, method="POST", headers=dict(signed.headers))
        with urllib.request.urlopen(req) as r:
            assert r.status == 200
            data = json.loads(r.read())

        assert data["Arn"] == "arn:aws:iam::000000000000:user/caller-identity-json-user"
        assert data["Account"] == "000000000000"
        assert data["UserId"]


def _strip_credential(request, **_):
    """Send the signed Authorization header without its Credential part."""
    algorithm, _, fields = request.headers["Authorization"].partition(b" ")
    request.headers["Authorization"] = algorithm + b" " + fields.partition(b", ")[2]


def _empty_credential_key(request, **_):
    """Send the signed Authorization header with the access key cut out of its Credential."""
    algorithm, _, fields = request.headers["Authorization"].partition(b" ")
    request.headers["Authorization"] = algorithm + b" Credential=/" + fields.split(b"/", 1)[1]


@pytest.mark.auth_contract
@pytest.mark.parametrize("edit, code, status, message", [
    (_strip_credential, "IncompleteSignature", 400,
     "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) "),
    (_empty_credential_key, "InvalidClientTokenId", 403, "The security token included in the request is invalid."),
], ids=["no-credential", "empty-key"])
def test_sts_header_signature_without_access_key_contract(auth_enabled, iam_user, edit, code, status, message):
    """Under AUTH=true a header signature that names no access key is refused, not served as the root."""
    user = iam_user()
    client = user.client("sts")
    assert client.get_caller_identity()["Arn"] == user.arn
    client.meta.events.register_first("before-send", edit)
    if auth_enabled:
        with pytest.raises(ClientError) as exc:
            client.get_caller_identity()
        response = exc.value.response
        assert (response["Error"]["Code"], response["ResponseMetadata"]["HTTPStatusCode"]) == (code, status)
        assert response["Error"]["Message"].startswith(message)
    else:
        assert client.get_caller_identity()["Arn"].endswith(":root")


@pytest.mark.auth_contract
def test_sts_presigned_url_without_credential_contract(auth_enabled, iam_user):
    """Under AUTH=true a presigned URL without X-Amz-Credential answers IncompleteSignature."""
    import html
    import urllib.error
    import urllib.request

    def post(url):
        # botocore presigns a Query API call as a POST, as AWS checks it.
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=b"", method="POST"), timeout=10) as response:
                return response.status, response.read().decode()
        except urllib.error.HTTPError as err:
            return err.code, err.read().decode()

    url = iam_user().client("sts").generate_presigned_url("get_caller_identity", ExpiresIn=300)
    assert post(url)[0] == 200
    status, body = post(re.sub(r"X-Amz-Credential=[^&]*&", "", url))
    if auth_enabled:
        assert status == 400
        assert "<Code>IncompleteSignature</Code>" in body
        assert ("AWS query-string parameters must include 'X-Amz-Credential'. "
                "Re-examine the query-string parameters.") in html.unescape(body)
    else:
        assert status == 200
        assert ":root</Arn>" in body


@pytest.mark.parametrize("auth_enabled", [False, True])
@pytest.mark.parametrize("credential_kind", ["unknown", "inactive"])
def test_sts_get_caller_identity_credential_rejections_require_auth(
    monkeypatch, auth_enabled, credential_kind
):
    import asyncio

    from ministack import app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_svc

    key = "test-gci-mode-key"
    account = "000000000000"
    monkeypatch.setattr(app_mod, "AUTH", auth_enabled)
    if credential_kind == "inactive":
        iam_svc._access_keys.set_scoped(account, None, key, {
            "UserName": "alice", "Status": "Inactive", "SecretAccessKey": "secret",
        })
    try:
        with request_scope(account, "us-east-1"):
            status, _, payload = asyncio.run(sts_svc.handle_request(
                "GET", "/", {
                    "authorization": f"AWS4-HMAC-SHA256 Credential={key}/20260911/us-east-1/sts/aws4_request",
                }, b"", {"Action": ["GetCallerIdentity"]},
            ))
        assert status == (403 if auth_enabled else 200)
        if not auth_enabled and credential_kind == "unknown":
            assert b":root</Arn>" in payload
        if auth_enabled:
            assert b"InvalidClientTokenId" in payload
    finally:
        iam_svc._access_keys.pop_scoped(account, None, key, None)


@pytest.mark.parametrize("signed_via", ["header", "query"])
def test_sts_get_caller_identity_resolves_auth_iam_user(monkeypatch, signed_via):
    """Under AUTH, an active IAM key resolves via header or query credentials."""
    import asyncio

    from ministack import app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import iam as iam_svc
    from ministack.services import sts as sts_svc

    account = "000000000000"
    user_name = "gci-auth-user"
    key = "test-gci-auth-key"
    monkeypatch.setattr(app_mod, "AUTH", True)
    iam_svc._users.set_scoped(account, None, user_name, {
        "UserName": user_name,
        "UserId": "test-gci-auth-user-id",
        "Arn": f"arn:aws:iam::{account}:user/{user_name}",
        "Path": "/",
        "AttachedPolicies": [],
    })
    iam_svc._access_keys.set_scoped(account, None, key, {
        "AccessKeyId": key,
        "SecretAccessKey": "test-gci-auth-secret",
        "Status": "Active",
        "UserName": user_name,
    })
    if signed_via == "header":
        headers = {
            "authorization": f"AWS4-HMAC-SHA256 Credential={key}/20260911/us-east-1/sts/aws4_request",
        }
        query = {"Action": ["GetCallerIdentity"]}
    else:
        headers = {}
        query = {
            "Action": ["GetCallerIdentity"],
            "X-Amz-Credential": [f"{key}/20260911/us-east-1/sts/aws4_request"],
        }
    try:
        with request_scope(account, "us-east-1"):
            status, _, payload = asyncio.run(
                sts_svc.handle_request("GET", "/", headers, b"", query)
            )

        assert status == 200
        assert f"arn:aws:iam::{account}:user/{user_name}".encode() in payload
        assert b"test-gci-auth-user-id" in payload
    finally:
        iam_svc._access_keys.pop_scoped(account, None, key, None)
        iam_svc._users.pop_scoped(account, None, user_name, None)


def _query_call(service, version, params, accept):
    import urllib.error
    import urllib.parse
    import urllib.request

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566") + "/"
    body = urllib.parse.urlencode({"Version": version, **params})
    headers = {"Content-Type": "application/x-www-form-urlencoded; charset=utf-8"}
    if accept is not None:
        headers["Accept"] = accept
    req = AWSRequest(method="POST", url=endpoint, data=body, headers=headers)
    SigV4Auth(Credentials("test", "test"), service, "us-east-1").add_auth(req)
    try:
        resp = urllib.request.urlopen(urllib.request.Request(endpoint, data=body.encode(), headers=dict(req.headers)))
        return resp.status, resp.headers.get("Content-Type"), resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type"), e.read().decode()


@pytest.mark.parametrize("accept, as_json", [
    ("application/json", True), ("application/json, text/plain, */*", True), ("APPLICATION/JSON", True),
    ("text/json", True), ("application/xml, application/json", True), ("application/json;q=0.9", True),
    ("application/xml", False), ("*/*", False), ("application/*", False), ("application/x-amz-json-1.0", False),
    (None, False),
])
def test_sts_query_answers_json_when_accept_asks(accept, as_json):
    status, content_type, body = _query_call("sts", "2011-06-15", {"Action": "GetCallerIdentity"}, accept)
    assert status == 200
    if as_json:
        assert content_type == "application/json"
        data = json.loads(body)["GetCallerIdentityResponse"]
        assert list(data) == ["GetCallerIdentityResult", "ResponseMetadata"]
        assert list(data["GetCallerIdentityResult"]) == ["Account", "Arn", "UserId"]
        assert data["ResponseMetadata"]["RequestId"]
    else:
        assert content_type == "text/xml" and "<GetCallerIdentityResponse" in body


def test_query_json_shapes_follow_the_output_model(iam):
    accept = "application/json"
    name = f"qj-{os.urandom(4).hex()}"
    status, _, body = _query_call("sns", "2010-03-31", {
        "Action": "CreateTopic", "Name": name, "Tags.member.1.Key": "k", "Tags.member.1.Value": "v"}, accept)
    topic = json.loads(body)["CreateTopicResponse"]["CreateTopicResult"]["TopicArn"]
    try:
        _, _, body = _query_call("sns", "2010-03-31", {"Action": "GetTopicAttributes", "TopicArn": topic}, accept)
        attrs = json.loads(body)["GetTopicAttributesResponse"]["GetTopicAttributesResult"]["Attributes"]
        assert attrs["TopicArn"] == topic and list(attrs) == sorted(attrs)
        _, _, body = _query_call("sns", "2010-03-31", {"Action": "ListTagsForResource", "ResourceArn": topic}, accept)
        assert json.loads(body)["ListTagsForResourceResponse"]["ListTagsForResourceResult"] == {
            "Tags": [{"Key": "k", "Value": "v"}]}
        _, _, body = _query_call("sns", "2010-03-31", {"Action": "Publish", "TopicArn": topic, "Message": "m"}, accept)
        assert json.loads(body)["PublishResponse"]["PublishResult"]["SequenceNumber"] is None
    finally:
        status, content_type, body = _query_call("sns", "2010-03-31", {"Action": "DeleteTopic", "TopicArn": topic},
                                                 accept)
    assert (status, content_type) == (200, "application/json")
    assert list(json.loads(body)["DeleteTopicResponse"]) == ["ResponseMetadata"]

    status, content_type, body = _query_call("sns", "2010-03-31", {"Action": "GetTopicAttributes",
                                                                   "TopicArn": topic}, accept)
    error = json.loads(body)
    assert (status, content_type) == (404, "application/json")
    assert list(error) == ["Error", "RequestId"] and error["Error"]["Code"] == "NotFound"
    assert error["Error"]["Type"] == "Sender"

    iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": []}))
    try:
        _, _, body = _query_call("iam", "2010-05-08", {"Action": "GetRole", "RoleName": name}, accept)
        role = json.loads(body)["GetRoleResponse"]["GetRoleResult"]["Role"]
        assert re.fullmatch(r'"CreateDate":[1-9]\.[0-9]+E9', re.search(r'"CreateDate":[^,]+', body).group())
        assert role["PermissionsBoundary"] is None and role["RoleLastUsed"] is None
        assert isinstance(role["MaxSessionDuration"], int)
    finally:
        iam.delete_role(RoleName=name)
