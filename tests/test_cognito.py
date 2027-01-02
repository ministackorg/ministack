"""Cognito tests — user pools, identity pools, OAuth2/OIDC flows, auth-code persistence."""

import asyncio
import base64
import contextlib
import datetime
import hashlib
import hmac
import html
import importlib
import io
import json
import os
import re
import secrets
import struct
import time
import urllib.error
import urllib.request
import uuid as _uuid_mod
import zipfile
import zlib
from unittest.mock import ANY, Mock
from urllib.parse import parse_qs as _parse_qs
from urllib.parse import urlencode as _urlencode
from urllib.parse import urlparse

import cbor2
import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa

from ministack.core import persistence

ENDPOINT = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")


def _advertised_endpoint():
    # Predict the server-side advertised port. Under the matched-port protocol,
    # MINISTACK_ENDPOINT alone implies a direct connection (endpoint port == server port);
    # split-port topologies must export GATEWAY_PORT/EDGE_PORT into the test env.
    host = os.environ.get("MINISTACK_HOST", "localhost")
    port = os.environ.get("GATEWAY_PORT") or os.environ.get("EDGE_PORT") or (
        urlparse(ENDPOINT).port or 4566
    )
    return f"http://{host}:{port}"

# ========== from test_cognito.py ==========


def _identity_pool_arn(identity_pool_id, region="us-east-1", account="000000000000"):
    return f"arn:aws:cognito-identity:{region}:{account}:identitypool/{identity_pool_id}"


def _user_pool_arn(user_pool_id, region="us-east-1", account="000000000000"):
    return f"arn:aws:cognito-idp:{region}:{account}:userpool/{user_pool_id}"


def test_cognito_create_and_describe_user_pool(cognito_idp):
    resp = cognito_idp.create_user_pool(PoolName="TestPool")
    pool = resp["UserPool"]
    pid = pool["Id"]
    assert pool["Name"] == "TestPool"
    assert pid.startswith("us-east-1_")

    desc = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert desc["Id"] == pid
    assert desc["Name"] == "TestPool"

def test_cognito_list_user_pools(cognito_idp):
    cognito_idp.create_user_pool(PoolName="ListPoolA")
    cognito_idp.create_user_pool(PoolName="ListPoolB")
    resp = cognito_idp.list_user_pools(MaxResults=60)
    names = [p["Name"] for p in resp["UserPools"]]
    assert "ListPoolA" in names
    assert "ListPoolB" in names

def test_cognito_update_user_pool(cognito_idp):
    resp = cognito_idp.create_user_pool(PoolName="UpdatePool")
    pid = resp["UserPool"]["Id"]
    cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTags={"env": "test"})
    desc = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert desc["UserPoolTags"].get("env") == "test"

def test_cognito_user_pool_tier(cognito_idp):
    """UserPoolTier defaults to ESSENTIALS (PLUS with threat protection on), is kept when an update omits it."""
    def tier(pid):
        return cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]["UserPoolTier"]

    created = cognito_idp.create_user_pool(PoolName="TierDefault")["UserPool"]
    assert created["UserPoolTier"] == "ESSENTIALS"
    assert tier(created["Id"]) == "ESSENTIALS"
    audit = cognito_idp.create_user_pool(
        PoolName="TierAudit", UserPoolAddOns={"AdvancedSecurityMode": "AUDIT"})["UserPool"]
    assert audit["UserPoolTier"] == "PLUS"
    off = cognito_idp.create_user_pool(
        PoolName="TierOff", UserPoolAddOns={"AdvancedSecurityMode": "OFF"})["UserPool"]
    assert off["UserPoolTier"] == "ESSENTIALS"

    pid = cognito_idp.create_user_pool(PoolName="TierLite", UserPoolTier="LITE")["UserPool"]["Id"]
    assert tier(pid) == "LITE"
    for target in ("PLUS", "LITE", "ESSENTIALS"):
        cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTier=target)
        assert tier(pid) == target
    cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTags={"k": "v"})
    assert tier(pid) == "ESSENTIALS"

    for value in ("BASIC", "lite", ""):
        with pytest.raises(ClientError) as exc:
            cognito_idp.create_user_pool(PoolName="TierBad", UserPoolTier=value)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
        assert exc.value.response["Error"]["Message"] == (
            f"1 validation error detected: Value '{value}' at 'userPoolTier' failed to satisfy "
            "constraint: Member must satisfy enum value set: [ESSENTIALS, LITE, PLUS]")
    with pytest.raises(ClientError) as exc:
        cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTier="BASIC")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert tier(pid) == "ESSENTIALS"

def test_cognito_user_pool_tier_features(cognito_idp):
    """Threat protection needs a tier other than ESSENTIALS and password history one other than LITE."""
    audit = {"AdvancedSecurityMode": "AUDIT"}
    history = {"PasswordPolicy": {"MinimumLength": 8, "PasswordHistorySize": 3}}

    def refused(code, tier, feature, call, **kwargs):
        with pytest.raises(ClientError) as exc:
            call(**kwargs)
        assert exc.value.response["Error"]["Code"] == code
        assert exc.value.response["Error"]["Message"] == (
            f"The following features need to be disabled for the {tier} pricing tier configured: {feature}")

    refused("FeatureUnavailableInTierException", "ESSENTIALS", "Threat Protection",
            cognito_idp.create_user_pool, PoolName="TierEssAudit", UserPoolTier="ESSENTIALS",
            UserPoolAddOns={"AdvancedSecurityMode": "ENFORCED"})
    refused("FeatureUnavailableInTierException", "LITE", "Password History",
            cognito_idp.create_user_pool, PoolName="TierLiteHistory", UserPoolTier="LITE", Policies=history)
    # LITE keeps threat protection; a zero history size is no history.
    cognito_idp.create_user_pool(PoolName="TierLiteAudit", UserPoolTier="LITE", UserPoolAddOns=audit)
    cognito_idp.create_user_pool(
        PoolName="TierLiteNoHistory", UserPoolTier="LITE",
        Policies={"PasswordPolicy": {"MinimumLength": 8, "PasswordHistorySize": 0}})

    pid = cognito_idp.create_user_pool(PoolName="TierUpdate", UserPoolTier="ESSENTIALS")["UserPool"]["Id"]
    refused("FeatureUnavailableInTierException", "ESSENTIALS", "Threat Protection",
            cognito_idp.update_user_pool, UserPoolId=pid, UserPoolAddOns=audit)
    cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTier="PLUS", UserPoolAddOns=audit)
    refused("TierChangeNotAllowedException", "ESSENTIALS", "Threat Protection",
            cognito_idp.update_user_pool, UserPoolId=pid, UserPoolTier="ESSENTIALS", UserPoolAddOns=audit)
    assert cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]["UserPoolTier"] == "PLUS"
    # Nothing in this request needs PLUS once UserPoolAddOns is omitted, so the downgrade goes through.
    cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTier="ESSENTIALS")

    pid = cognito_idp.create_user_pool(PoolName="TierHistory", Policies=history)["UserPool"]["Id"]
    refused("TierChangeNotAllowedException", "LITE", "Password History",
            cognito_idp.update_user_pool, UserPoolId=pid, UserPoolTier="LITE")
    pid = cognito_idp.create_user_pool(PoolName="TierLiteUpdate", UserPoolTier="LITE")["UserPool"]["Id"]
    refused("FeatureUnavailableInTierException", "LITE", "Password History",
            cognito_idp.update_user_pool, UserPoolId=pid, Policies=history)
    cognito_idp.update_user_pool(UserPoolId=pid, UserPoolTier="ESSENTIALS", Policies=history)
    assert cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]["UserPoolTier"] == "ESSENTIALS"

def test_cognito_delete_user_pool(cognito_idp):
    resp = cognito_idp.create_user_pool(PoolName="DeletePool")
    pid = resp["UserPool"]["Id"]
    cognito_idp.delete_user_pool(UserPoolId=pid)
    pools = cognito_idp.list_user_pools(MaxResults=60)["UserPools"]
    assert not any(p["Id"] == pid for p in pools)

def test_cognito_create_and_describe_user_pool_client(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ClientPool")["UserPool"]["Id"]
    client_resp = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="MyApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )
    client = client_resp["UserPoolClient"]
    cid = client["ClientId"]
    assert client["ClientName"] == "MyApp"

    desc = cognito_idp.describe_user_pool_client(UserPoolId=pid, ClientId=cid)["UserPoolClient"]
    assert desc["ClientId"] == cid
    assert desc["ClientName"] == "MyApp"

def test_cognito_list_user_pool_clients(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="MultiClientPool")["UserPool"]["Id"]
    cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="App1")
    cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="App2")
    clients = cognito_idp.list_user_pool_clients(UserPoolId=pid, MaxResults=60)["UserPoolClients"]
    names = [c["ClientName"] for c in clients]
    assert "App1" in names
    assert "App2" in names

def test_cognito_ui_customization(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="UiPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="App")["UserPoolClient"]["ClientId"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.set_ui_customization(UserPoolId=pid, CSS=".banner-customizable {}")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"

    cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=f"ui-{pid.split('_')[1].lower()}")
    assert cognito_idp.get_ui_customization(UserPoolId=pid)["UICustomization"] == {}
    assert cognito_idp.get_ui_customization(UserPoolId=pid, ClientId=cid)["UICustomization"] == {}
    pool_ui = cognito_idp.set_ui_customization(UserPoolId=pid, CSS=".banner-customizable {}")["UICustomization"]
    assert pool_ui["ClientId"] == "ALL" and pool_ui["CSS"] == ".banner-customizable {}" and pool_ui["CSSVersion"]
    assert cognito_idp.get_ui_customization(UserPoolId=pid, ClientId=cid)["UICustomization"]["CSS"] == pool_ui["CSS"]

    ui = cognito_idp.set_ui_customization(UserPoolId=pid, ClientId=cid, CSS=".label-customizable {}", ImageFile=b"\x89PNG")
    assert ui["UICustomization"]["ClientId"] == cid
    got = cognito_idp.get_ui_customization(UserPoolId=pid, ClientId=cid)["UICustomization"]
    assert got["CSS"] == ".label-customizable {}"
    assert cognito_idp.get_ui_customization(UserPoolId=pid)["UICustomization"]["CSS"] == pool_ui["CSS"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.set_ui_customization(UserPoolId=pid, ClientId="missing", CSS="")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_cognito_create_and_describe_resource_server(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResourceServerPool")["UserPool"]["Id"]
    resp = cognito_idp.create_resource_server(
        UserPoolId=pid,
        Identifier="API",
        Name="API",
        Scopes=[{"ScopeName": "resource.get", "ScopeDescription": "Read access"}],
    )
    server = resp["ResourceServer"]
    assert server["Identifier"] == "API"
    assert server["Scopes"] == [{"ScopeName": "resource.get", "ScopeDescription": "Read access"}]

    desc = cognito_idp.describe_resource_server(UserPoolId=pid, Identifier="API")["ResourceServer"]
    assert desc["Identifier"] == "API"
    assert desc["Name"] == "API"

def test_cognito_create_resource_server_duplicate_identifier_error(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResourceServerDupPool")["UserPool"]["Id"]
    cognito_idp.create_resource_server(UserPoolId=pid, Identifier="API", Name="API")
    with pytest.raises(ClientError) as exc:
        cognito_idp.create_resource_server(UserPoolId=pid, Identifier="API", Name="API")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"

def test_cognito_list_resource_servers(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResourceServerListPool")["UserPool"]["Id"]
    cognito_idp.create_resource_server(UserPoolId=pid, Identifier="API1", Name="API1")
    cognito_idp.create_resource_server(UserPoolId=pid, Identifier="API2", Name="API2")
    identifiers = [
        s["Identifier"]
        for s in cognito_idp.list_resource_servers(UserPoolId=pid, MaxResults=50)["ResourceServers"]
    ]
    assert "API1" in identifiers
    assert "API2" in identifiers

def test_cognito_update_resource_server(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResourceServerUpdatePool")["UserPool"]["Id"]
    cognito_idp.create_resource_server(UserPoolId=pid, Identifier="API", Name="Old Name")
    updated = cognito_idp.update_resource_server(
        UserPoolId=pid,
        Identifier="API",
        Name="New Name",
        Scopes=[{"ScopeName": "resource.put", "ScopeDescription": "Write access"}],
    )["ResourceServer"]
    assert updated["Name"] == "New Name"
    assert updated["Scopes"] == [{"ScopeName": "resource.put", "ScopeDescription": "Write access"}]

def test_cognito_delete_resource_server(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResourceServerDeletePool")["UserPool"]["Id"]
    cognito_idp.create_resource_server(UserPoolId=pid, Identifier="API", Name="API")
    cognito_idp.delete_resource_server(UserPoolId=pid, Identifier="API")
    identifiers = [
        s["Identifier"]
        for s in cognito_idp.list_resource_servers(UserPoolId=pid, MaxResults=50)["ResourceServers"]
    ]
    assert "API" not in identifiers

def test_cognito_resource_server_not_found_errors(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResourceServerNotFoundPool")["UserPool"]["Id"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.describe_resource_server(UserPoolId=pid, Identifier="Missing")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as exc:
        cognito_idp.update_resource_server(UserPoolId=pid, Identifier="Missing", Name="x")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as exc:
        cognito_idp.delete_resource_server(UserPoolId=pid, Identifier="Missing")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_cognito_admin_create_and_get_user(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="AdminUserPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="alice",
        UserAttributes=[{"Name": "email", "Value": "alice@example.com"}],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="alice")
    assert user["Username"] == "alice"
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs["email"] == "alice@example.com"

def test_cognito_list_users(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ListUsersPool")["UserPool"]["Id"]
    for name in ["user1", "user2", "user3"]:
        cognito_idp.admin_create_user(UserPoolId=pid, Username=name)
    users = cognito_idp.list_users(UserPoolId=pid)["Users"]
    usernames = [u["Username"] for u in users]
    assert "user1" in usernames
    assert "user2" in usernames
    assert "user3" in usernames

def test_cognito_list_users_filter(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="FilterUsersPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="bob",
        UserAttributes=[{"Name": "email", "Value": "bob@example.com"}],
    )
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="charlie",
        UserAttributes=[{"Name": "email", "Value": "charlie@example.com"}],
    )
    resp = cognito_idp.list_users(UserPoolId=pid, Filter='username = "bob"')
    users = resp["Users"]
    assert len(users) == 1
    assert users[0]["Username"] == "bob"

def test_cognito_list_users_filter_quoted_attribute_name(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="QuotedFilterUsersPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="bob",
        UserAttributes=[{"Name": "email", "Value": "bob@example.com"}],
    )
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="charlie",
        UserAttributes=[{"Name": "email", "Value": "charlie@example.com"}],
    )
    resp = cognito_idp.list_users(UserPoolId=pid, Filter='"email" = "bob@example.com"')
    users = resp["Users"]
    assert len(users) == 1
    assert users[0]["Username"] == "bob"

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='"email" = "nonexistent@example.com"')
    assert resp["Users"] == []

def test_cognito_list_users_filter_case_sensitivity(cognito_idp):
    """The ListUsers API reference documents "username" and "status" as
    case-sensitive; other searchable attributes match case-insensitively."""
    pid = cognito_idp.create_user_pool(PoolName="CaseFilterUsersPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="Alpha",
        UserAttributes=[
            {"Name": "email", "Value": "Alpha@Example.com"},
            {"Name": "family_name", "Value": "Reddy"},
        ],
    )
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="beta",
        UserAttributes=[{"Name": "email", "Value": "beta@example.com"}],
    )

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='username = "alpha"')
    assert resp["Users"] == []
    resp = cognito_idp.list_users(UserPoolId=pid, Filter='username = "Alpha"')
    assert [u["Username"] for u in resp["Users"]] == ["Alpha"]

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='"email" = "alpha@example.com"')
    assert [u["Username"] for u in resp["Users"]] == ["Alpha"]

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='family_name ^= "redd"')
    assert [u["Username"] for u in resp["Users"]] == ["Alpha"]

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='status = "enabled"')
    assert resp["Users"] == []
    resp = cognito_idp.list_users(UserPoolId=pid, Filter='status = "Enabled"')
    assert sorted(u["Username"] for u in resp["Users"]) == ["Alpha", "beta"]

def test_cognito_list_users_filter_status(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="StatusFilterUsersPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="active-user")
    cognito_idp.admin_create_user(UserPoolId=pid, Username="disabled-user")
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="disabled-user")

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='status = "Enabled"')
    usernames = [u["Username"] for u in resp["Users"]]
    assert usernames == ["active-user"]

    resp = cognito_idp.list_users(UserPoolId=pid, Filter='status = "Disabled"')
    usernames = [u["Username"] for u in resp["Users"]]
    assert usernames == ["disabled-user"]

def test_cognito_admin_set_user_password(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="PwdPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="PwdApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="dave")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="dave", Password="NewPass123!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "dave", "PASSWORD": "NewPass123!"},
    )
    assert "AuthenticationResult" in auth

def test_cognito_admin_initiate_auth_wrong_password(cognito_idp):
    import botocore.exceptions

    pid = cognito_idp.create_user_pool(PoolName="AuthFailPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="AuthFailApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="eve")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="eve", Password="Correct1!", Permanent=True)
    with pytest.raises(botocore.exceptions.ClientError) as exc_info:
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid,
            ClientId=cid,
            AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "eve", "PASSWORD": "Wrong1!"},
        )
    assert exc_info.value.response["Error"]["Code"] == "NotAuthorizedException"

def test_cognito_initiate_auth_user_password(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="InitiateAuthPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="InitiateApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="frank")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="frank", Password="FrankPass1!", Permanent=True)
    auth = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "frank", "PASSWORD": "FrankPass1!"},
    )
    assert "AuthenticationResult" in auth
    result = auth["AuthenticationResult"]
    assert "AccessToken" in result
    assert "IdToken" in result
    assert "RefreshToken" in result

@pytest.mark.parametrize("admin", [False, True], ids=["user-password-auth", "admin-user-password-auth"])
@pytest.mark.parametrize("password", ["GinaPass1!", "Wrong1!"], ids=["right-password", "wrong-password"])
def test_cognito_password_auth_unconfirmed_user_is_refused(cognito_idp, admin, password):
    """An unconfirmed user is refused before the password is checked."""
    pid = cognito_idp.create_user_pool(PoolName="UnconfirmedPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="UnconfirmedApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.sign_up(ClientId=cid, Username="gina", Password="GinaPass1!")
    params = {"USERNAME": "gina", "PASSWORD": password}
    with pytest.raises(ClientError) as exc:
        if admin:
            cognito_idp.admin_initiate_auth(UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                                            AuthParameters=params)
        else:
            cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters=params)
    assert exc.value.response["Error"]["Code"] == "UserNotConfirmedException"
    assert exc.value.response["Error"]["Message"] == "User is not confirmed."

@pytest.mark.parametrize("admin", [False, True], ids=["user-password-auth", "admin-user-password-auth"])
def test_cognito_password_auth_reset_required_user_is_refused_until_reset(cognito_idp, admin):
    """After AdminResetUserPassword, password sign-in is refused until ConfirmForgotPassword."""
    pid = cognito_idp.create_user_pool(PoolName="ResetRequiredPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="ResetRequiredApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    # AWS resets only a user with a verified email or phone number.
    cognito_idp.admin_create_user(UserPoolId=pid, Username="ivy", UserAttributes=[{"Name": "email", "Value": "ivy@example.com"}, {"Name": "email_verified", "Value": "true"}])
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="ivy", Password="IvyPass1!", Permanent=True)
    cognito_idp.admin_reset_user_password(UserPoolId=pid, Username="ivy")

    def sign_in(password):
        params = {"USERNAME": "ivy", "PASSWORD": password}
        if admin:
            return cognito_idp.admin_initiate_auth(UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                                                   AuthParameters=params)
        return cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters=params)

    # A wrong password is refused as wrong; only the right one learns a reset is required.
    with pytest.raises(ClientError) as exc:
        sign_in("Wrong1!")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    with pytest.raises(ClientError) as exc:
        sign_in("IvyPass1!")
    assert exc.value.response["Error"]["Code"] == "PasswordResetRequiredException"
    assert exc.value.response["Error"]["Message"] == "Password reset required for the user"

    cognito_idp.confirm_forgot_password(ClientId=cid, Username="ivy", ConfirmationCode="654321", Password="IvyPass2!")
    assert cognito_idp.admin_get_user(UserPoolId=pid, Username="ivy")["UserStatus"] == "CONFIRMED"
    assert "AccessToken" in sign_in("IvyPass2!")["AuthenticationResult"]

def test_cognito_signup_and_confirm(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="SignupPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="SignupApp")["UserPoolClient"]["ClientId"]

    resp = cognito_idp.sign_up(
        ClientId=cid,
        Username="grace",
        Password="GracePass1!",
        UserAttributes=[{"Name": "email", "Value": "grace@example.com"}],
    )
    assert resp["UserSub"]

    cognito_idp.confirm_sign_up(
        ClientId=cid,
        Username="grace",
        ConfirmationCode="123456",
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="grace")
    assert user["UserStatus"] == "CONFIRMED"

def test_cognito_forgot_password_and_confirm(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ForgotPwdPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="ForgotApp")["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="henry", UserAttributes=[
        {"Name": "email", "Value": "henry@example.com"}, {"Name": "email_verified", "Value": "true"}])
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="henry", Password="OldPass1!", Permanent=True)

    cognito_idp.forgot_password(ClientId=cid, Username="henry")

    cognito_idp.confirm_forgot_password(
        ClientId=cid,
        Username="henry",
        ConfirmationCode="654321",
        Password="NewPass2!",
    )
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="henry", Password="NewPass2!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "henry", "PASSWORD": "NewPass2!"},
    )
    assert "AuthenticationResult" in auth


def test_cognito_confirmation_codes_checked_under_auth(monkeypatch):
    _, call = _idp_in_process(monkeypatch, auth=True)
    pid, cid, _ = _password_client_with_users(call, "alice", "bob")
    mismatch = ("CodeMismatchException", "Invalid verification code provided, please try again.")
    expired = ("ExpiredCodeException", "Invalid code provided, please request a code again.")
    call("UpdateUserPool", UserPoolId=pid, AutoVerifiedAttributes=["email"])
    call("AdminUpdateUserAttributes", UserPoolId=pid, Username="bob", UserAttributes=[
        {"Name": "email", "Value": "bob@example.com"}, {"Name": "email_verified", "Value": "true"}])

    call("SignUp", ClientId=cid, Username="carol", Password="Passw0rd!", UserAttributes=[{"Name": "email", "Value": "carol@example.com"}])
    assert call("ConfirmSignUp", ClientId=cid, Username="carol", ConfirmationCode="000000") == mismatch
    assert call("AdminGetUser", UserPoolId=pid, Username="carol")["UserStatus"] == "UNCONFIRMED"
    assert call("ConfirmSignUp", ClientId=cid, Username="carol", ConfirmationCode="123456") == {}
    call("AdminCreateUser", UserPoolId=pid, Username="dave", TemporaryPassword="Passw0rd!", MessageAction="SUPPRESS")
    for name, status in (("carol", "CONFIRMED"), ("alice", "CONFIRMED"), ("dave", "FORCE_CHANGE_PASSWORD")):
        assert call("ConfirmSignUp", ClientId=cid, Username=name, ConfirmationCode="123456") == (
            "NotAuthorizedException", f"User cannot be confirmed. Current status is {status}")

    def reset(name, code, password="Passw0rd!2"):
        return call("ConfirmForgotPassword", ClientId=cid, Username=name, ConfirmationCode=code, Password=password)

    def sign_in(name, password):
        return call("InitiateAuth", ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                    AuthParameters={"USERNAME": name, "PASSWORD": password})

    assert reset("alice", "654321") == expired
    assert "AuthenticationResult" in sign_in("alice", "Passw0rd!")
    call("ForgotPassword", ClientId=cid, Username="bob")
    assert reset("bob", "000000") == mismatch
    assert reset("bob", "000000", password="weak") == mismatch
    assert "AuthenticationResult" in sign_in("bob", "Passw0rd!")
    assert reset("bob", "654321") == {}
    assert "AuthenticationResult" in sign_in("bob", "Passw0rd!2")
    assert reset("bob", "654321") == expired


def test_cognito_confirmation_codes_not_checked_without_auth(monkeypatch):
    _, call = _idp_in_process(monkeypatch, auth=False)
    pid, cid, _ = _password_client_with_users(call, "alice")
    call("SignUp", ClientId=cid, Username="carol", Password="Passw0rd!")
    assert call("ConfirmSignUp", ClientId=cid, Username="carol", ConfirmationCode="000000") == {}
    assert call("AdminGetUser", UserPoolId=pid, Username="carol")["UserStatus"] == "CONFIRMED"
    assert call("ConfirmForgotPassword", ClientId=cid, Username="alice", ConfirmationCode="000000",
                Password="Passw0rd!2") == {}


def test_cognito_admin_update_user_attributes(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="UpdateAttrPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="irene",
        UserAttributes=[{"Name": "email", "Value": "irene@example.com"}],
    )
    cognito_idp.admin_update_user_attributes(
        UserPoolId=pid,
        Username="irene",
        UserAttributes=[{"Name": "email", "Value": "irene@updated.com"}],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="irene")
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs["email"] == "irene@updated.com"

def test_cognito_admin_disable_enable_user(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="DisablePool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="jack")

    cognito_idp.admin_disable_user(UserPoolId=pid, Username="jack")
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="jack")
    assert user["Enabled"] is False

    cognito_idp.admin_enable_user(UserPoolId=pid, Username="jack")
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="jack")
    assert user["Enabled"] is True

def test_cognito_admin_delete_user(cognito_idp):
    import botocore.exceptions

    pid = cognito_idp.create_user_pool(PoolName="DeleteUserPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="kate")
    cognito_idp.admin_delete_user(UserPoolId=pid, Username="kate")
    with pytest.raises(botocore.exceptions.ClientError) as exc_info:
        cognito_idp.admin_get_user(UserPoolId=pid, Username="kate")
    assert exc_info.value.response["Error"]["Code"] == "UserNotFoundException"

def test_cognito_groups_crud(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="GroupPool")["UserPool"]["Id"]

    resp = cognito_idp.create_group(UserPoolId=pid, GroupName="admins", Description="Admins")
    assert resp["Group"]["GroupName"] == "admins"

    group = cognito_idp.get_group(UserPoolId=pid, GroupName="admins")["Group"]
    assert group["Description"] == "Admins"

    groups = cognito_idp.list_groups(UserPoolId=pid)["Groups"]
    assert any(g["GroupName"] == "admins" for g in groups)

    cognito_idp.delete_group(UserPoolId=pid, GroupName="admins")
    groups = cognito_idp.list_groups(UserPoolId=pid)["Groups"]
    assert not any(g["GroupName"] == "admins" for g in groups)

def test_cognito_admin_add_remove_user_from_group(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="GroupMemberPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="liam")
    cognito_idp.create_group(UserPoolId=pid, GroupName="editors")

    cognito_idp.admin_add_user_to_group(UserPoolId=pid, Username="liam", GroupName="editors")
    members = cognito_idp.list_users_in_group(UserPoolId=pid, GroupName="editors")["Users"]
    assert any(u["Username"] == "liam" for u in members)

    groups_for_user = cognito_idp.admin_list_groups_for_user(UserPoolId=pid, Username="liam")["Groups"]
    assert any(g["GroupName"] == "editors" for g in groups_for_user)

    cognito_idp.admin_remove_user_from_group(UserPoolId=pid, Username="liam", GroupName="editors")
    members = cognito_idp.list_users_in_group(UserPoolId=pid, GroupName="editors")["Users"]
    assert not any(u["Username"] == "liam" for u in members)

def test_cognito_admin_list_user_auth_events_requires_addons(cognito_idp):
    addon_msg = (
        "This is an add on feature. Please update AdvancedSecurityMode"
        " for your user pool to access this API."
    )

    pid = cognito_idp.create_user_pool(PoolName="AuthEventsPlainPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="mona")
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="mona")
    assert exc.value.response["Error"]["Code"] == "UserPoolAddOnNotEnabledException"
    assert exc.value.response["Error"]["Message"] == addon_msg

    # The add-on gate fires before user resolution: an unknown user in a pool
    # without add-ons still gets the add-on error, not UserNotFound.
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="ghost")
    assert exc.value.response["Error"]["Code"] == "UserPoolAddOnNotEnabledException"

    pid = cognito_idp.create_user_pool(
        PoolName="AuthEventsOffPool",
        UserPoolAddOns={"AdvancedSecurityMode": "OFF"},
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="olga")
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="olga")
    assert exc.value.response["Error"]["Code"] == "UserPoolAddOnNotEnabledException"

    pid = cognito_idp.create_user_pool(
        PoolName="AuthEventsAuditPool",
        UserPoolAddOns={"AdvancedSecurityMode": "AUDIT"},
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="axel")
    resp = cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="axel")
    assert resp["AuthEvents"] == []

    pid = cognito_idp.create_user_pool(
        PoolName="AuthEventsAddonsPool",
        UserPoolAddOns={"AdvancedSecurityMode": "ENFORCED"},
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="nils")
    resp = cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="nils")
    assert resp["AuthEvents"] == []

    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="ghost")
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"
    assert exc.value.response["Error"]["Message"] == "User does not exist."


def _auth_events_pool(cognito_idp, name, mode="AUDIT"):
    """A pool with threat protection in `mode`, a client for every password flow and user 'eve'."""
    pid = cognito_idp.create_user_pool(
        PoolName=name, UserPoolAddOns={"AdvancedSecurityMode": mode},
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="events",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH",
                           "ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="eve", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="eve", Password="Correct1!", Permanent=True)
    return pid, cid


def _auth_event_summary(event):
    return (event["EventType"], event["EventResponse"],
            [(c["ChallengeName"], c["ChallengeResponse"]) for c in event["ChallengeResponses"]])


@pytest.mark.parametrize("mode", ["AUDIT", "ENFORCED"])
def test_cognito_auth_events_record_sign_ins(cognito_idp, mode):
    """Password, admin and SRP sign-ins are logged newest first; a refresh and an unknown user are not."""
    pid, cid = _auth_events_pool(cognito_idp, f"AuthEventsSignIn{mode}", mode)
    password_auth = {"ClientId": cid, "AuthFlow": "USER_PASSWORD_AUTH"}
    tokens = cognito_idp.initiate_auth(
        **password_auth, AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"})["AuthenticationResult"]
    with pytest.raises(ClientError):
        cognito_idp.initiate_auth(**password_auth, AuthParameters={"USERNAME": "eve", "PASSWORD": "Wrong1!x"})
    cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"},
        ContextData={"IpAddress": "203.0.113.10", "ServerName": "app.example.com", "ServerPath": "/login",
                     "HttpHeaders": [{"headerName": "User-Agent", "headerValue": "test"}]})
    with pytest.raises(ClientError):
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "eve", "PASSWORD": "Wrong1!x"})
    assert "AuthenticationResult" in _srp_sign_in(cognito_idp, pid, cid, "eve", "Correct1!")[1]
    with pytest.raises(ClientError):
        _srp_sign_in(cognito_idp, pid, cid, "eve", "Wrong1!x")
    cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                              AuthParameters={"REFRESH_TOKEN": tokens["RefreshToken"]})
    with pytest.raises(ClientError):
        cognito_idp.initiate_auth(**password_auth, AuthParameters={"USERNAME": "nobody", "PASSWORD": "Correct1!"})

    events = cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="eve")["AuthEvents"]
    passed, failed = [("Password", "Success")], [("Password", "Failure")]
    assert [_auth_event_summary(e) for e in events] == [
        ("SignIn", "Fail", failed), ("SignIn", "Pass", passed),
        ("SignIn", "Fail", failed), ("SignIn", "Pass", passed),
        ("SignIn", "Fail", failed), ("SignIn", "Pass", passed),
    ]
    assert [e["CreationDate"] for e in events] == sorted((e["CreationDate"] for e in events), reverse=True)
    for event in events:
        assert str(_uuid_mod.UUID(event["EventId"])) == event["EventId"]
        assert event["EventRisk"] == {"RiskDecision": "NoRisk", "CompromisedCredentialsDetected": False}
        assert event["EventContextData"]["City"] == event["EventContextData"]["Country"] == "null"
        assert "EventFeedback" not in event
    ips = [e["EventContextData"]["IpAddress"] for e in events]
    assert ips[3] == "203.0.113.10"
    assert ips[0] and ips[0] != "203.0.113.10" and len(set(ips[:3] + ips[4:])) == 1

    # The events belong to the user record: a user created again under the name has none.
    cognito_idp.admin_delete_user(UserPoolId=pid, Username="eve")
    cognito_idp.admin_create_user(UserPoolId=pid, Username="eve", MessageAction="SUPPRESS")
    assert cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="eve")["AuthEvents"] == []


def test_cognito_auth_events_mfa_and_password_changes(cognito_idp):
    """An MFA sign-in is InProgress until answered; new and changed passwords log PasswordChange."""
    pid, cid = _auth_events_pool(cognito_idp, "AuthEventsMfa")

    def summaries(username):
        events = cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username=username)["AuthEvents"]
        return [_auth_event_summary(e) for e in events]

    cognito_idp.admin_create_user(UserPoolId=pid, Username="temp", MessageAction="SUPPRESS",
                                  TemporaryPassword="Temporary1!")
    started = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                        AuthParameters={"USERNAME": "temp", "PASSWORD": "Temporary1!"})
    assert started["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    tokens = cognito_idp.respond_to_auth_challenge(
        ClientId=cid, ChallengeName="NEW_PASSWORD_REQUIRED", Session=started["Session"],
        ChallengeResponses={"USERNAME": "temp", "NEW_PASSWORD": "Changed1!"})["AuthenticationResult"]
    cognito_idp.change_password(AccessToken=tokens["AccessToken"], PreviousPassword="Changed1!",
                                ProposedPassword="Changed2!")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="temp", Password="Changed3!", Permanent=True)
    assert summaries("temp") == [("PasswordChange", "Pass", []), ("PasswordChange", "Pass", []),
                                 ("SignIn", "Pass", [("Password", "Success")])]

    cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, SoftwareTokenMfaConfiguration={"Enabled": True},
                                         MfaConfiguration="OPTIONAL")
    access = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                       AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"},
                                       )["AuthenticationResult"]["AccessToken"]
    secret = cognito_idp.associate_software_token(AccessToken=access)["SecretCode"]
    cognito_idp.verify_software_token(AccessToken=access, UserCode=_totp_code(secret))
    cognito_idp.admin_set_user_mfa_preference(UserPoolId=pid, Username="eve",
                                              SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})

    def mfa_started():
        started = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                            AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"})
        assert started["ChallengeName"] == "SOFTWARE_TOKEN_MFA"
        assert summaries("eve")[0] == ("SignIn", "InProgress", [("Password", "Success")])
        return started["Session"]

    def answer(session, code):
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid, ChallengeName="SOFTWARE_TOKEN_MFA", Session=session,
            ChallengeResponses={"USERNAME": "eve", "SOFTWARE_TOKEN_MFA_CODE": code})

    # Two sign-ins wait on MFA at once: each answer closes its own session's event.
    first, second = mfa_started(), mfa_started()
    answer(first, _totp_code(secret))
    assert summaries("eve")[:2] == [
        ("SignIn", "InProgress", [("Password", "Success")]),
        ("SignIn", "Pass", [("Password", "Success"), ("Mfa", "Success")]),
    ]
    with pytest.raises(ClientError) as exc:
        answer(second, "000000" if _totp_code(secret) != "000000" else "111111")
    assert exc.value.response["Error"]["Code"] == "CodeMismatchException"
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="eve")
    with pytest.raises(ClientError):
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                  AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"})
    assert summaries("eve") == [
        ("SignIn", "Fail", [("Password", "Success"), ("Mfa", "Failure")]),
        ("SignIn", "Pass", [("Password", "Success"), ("Mfa", "Success")]),
        ("SignIn", "Pass", [("Password", "Success")]),
    ]


def test_cognito_auth_events_paging(cognito_idp):
    """MaxResults pages (0 or absent means 60, outside 0-60 is refused); an unknown NextToken starts over."""
    pid, cid = _auth_events_pool(cognito_idp, "AuthEventsPaging")
    for _ in range(5):
        cognito_idp.admin_initiate_auth(UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                                        AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"})
    every = cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="eve")
    assert len(every["AuthEvents"]) == 5 and "NextToken" not in every
    assert cognito_idp.admin_list_user_auth_events(
        UserPoolId=pid, Username="eve", MaxResults=0)["AuthEvents"] == every["AuthEvents"]

    pages, token = [], None
    while True:
        page = cognito_idp.admin_list_user_auth_events(
            UserPoolId=pid, Username="eve", MaxResults=2, **({"NextToken": token} if token else {}))
        pages.append([e["EventId"] for e in page["AuthEvents"]])
        token = page.get("NextToken")
        if not token:
            break
        assert token.startswith(page["AuthEvents"][-1]["EventId"] + "#") and token.endswith("Z")
    assert pages == [[e["EventId"] for e in every["AuthEvents"][i:i + 2]] for i in (0, 2, 4)]
    assert cognito_idp.admin_list_user_auth_events(
        UserPoolId=pid, Username="eve", NextToken="not-a-token")["AuthEvents"] == every["AuthEvents"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_list_user_auth_events(UserPoolId=pid, Username="eve", MaxResults=61)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == (
        "1 validation error detected: Value '61' at 'maxResults' failed to satisfy constraint:"
        " Member must have value less than or equal to 60")

    def raw_list(max_results):
        """Sent raw and signed: botocore refuses these values client-side."""
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials

        body = json.dumps({"UserPoolId": pid, "Username": "eve", "MaxResults": max_results})
        signed = AWSRequest(method="POST", url=ENDPOINT, data=body, headers={
            "Content-Type": "application/x-amz-json-1.1",
            "X-Amz-Target": "AWSCognitoIdentityProviderService.AdminListUserAuthEvents"})
        SigV4Auth(Credentials("test", "test"), "cognito-idp", "us-east-1").add_auth(signed)
        request = urllib.request.Request(ENDPOINT, data=body.encode(), headers=dict(signed.headers), method="POST")
        try:
            with urllib.request.urlopen(request, timeout=10) as resp:
                return resp.status, len(json.loads(resp.read())["AuthEvents"])
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read())

    assert raw_list(-1) == (400, {
        "__type": "InvalidParameterException",
        "message": "1 validation error detected: Value '-1' at 'maxResults' failed to satisfy constraint:"
                   " Member must have value greater than or equal to 0"})
    assert raw_list(61.5)[1]["message"].startswith("1 validation error detected: Value '61' at")
    assert raw_list(2.5) == (200, 2)
    for value, message in (("5", "STRING_VALUE can not be converted to an Integer"),
                           (True, "TRUE_VALUE can not be converted to an Integer"),
                           ([], "Start of list found where not expected")):
        status, error = raw_list(value)
        assert (status, error["__type"], error["Message"]) == (
            400, "SerializationException", message)


def test_cognito_auth_event_feedback(cognito_idp):
    """AdminUpdateAuthEventFeedback sets EventFeedback; UpdateAuthEventFeedback has no valid token here."""
    pid, cid = _auth_events_pool(cognito_idp, "AuthEventsFeedback")
    cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                              AuthParameters={"USERNAME": "eve", "PASSWORD": "Correct1!"})
    event_id = cognito_idp.admin_list_user_auth_events(
        UserPoolId=pid, Username="eve")["AuthEvents"][0]["EventId"]

    for value in ("Valid", "Invalid"):
        cognito_idp.admin_update_auth_event_feedback(
            UserPoolId=pid, Username="eve", EventId=event_id, FeedbackValue=value)
        feedback = cognito_idp.admin_list_user_auth_events(
            UserPoolId=pid, Username="eve")["AuthEvents"][0]["EventFeedback"]
        assert (feedback["FeedbackValue"], feedback["Provider"]) == (value, "Admin")
        assert isinstance(feedback["FeedbackDate"], datetime.datetime)

    def refused(call, **kwargs):
        with pytest.raises(ClientError) as exc:
            call(**{"UserPoolId": pid, "Username": "eve", "EventId": event_id, "FeedbackValue": "Valid",
                    **kwargs})
        return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

    admin = cognito_idp.admin_update_auth_event_feedback
    assert refused(admin, FeedbackValue="valid") == (
        "InvalidParameterException",
        "1 validation error detected: Value 'valid' at 'feedbackValue' failed to satisfy constraint:"
        " Member must satisfy enum value set: [Invalid, Valid]")
    assert refused(admin, EventId="not an id") == (
        "InvalidParameterException",
        "1 validation error detected: Value 'not an id' at 'eventId' failed to satisfy constraint:"
        " Member must satisfy regular expression pattern: [\\w+-]+")
    assert refused(admin, EventId=str(_uuid_mod.uuid4())) == ("InvalidParameterException", "EventId is invalid")
    assert refused(admin, Username="nobody") == ("NotAuthorizedException", "Incorrect username or password.")
    user = cognito_idp.update_auth_event_feedback
    assert refused(user, FeedbackToken="made-up") == ("NotAuthorizedException", "Invalid session provided")

    off = cognito_idp.create_user_pool(PoolName="AuthEventsFeedbackOff")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=off, Username="eve", MessageAction="SUPPRESS")
    for call, extra in ((admin, {}), (user, {"FeedbackToken": "made-up"})):
        assert refused(call, UserPoolId=off, **extra)[0] == "UserPoolAddOnNotEnabledException"


def test_cognito_auth_events_survive_restore(_enable_persistence):
    """Events live on the user record, so they survive a warm boot through load_persisted_state."""
    mod = _cognito_module()
    try:
        mod.reset()
        _, _, body = mod._create_user_pool({"PoolName": "AuthEventsRestore",
                                            "UserPoolAddOns": {"AdvancedSecurityMode": "AUDIT"}})
        pid = json.loads(body)["UserPool"]["Id"]
        _, _, body = mod._create_user_pool_client({"UserPoolId": pid, "ClientName": "c",
                                                   "ExplicitAuthFlows": ["ALLOW_ADMIN_USER_PASSWORD_AUTH"]})
        cid = json.loads(body)["UserPoolClient"]["ClientId"]
        mod._admin_create_user({"UserPoolId": pid, "Username": "eve", "MessageAction": "SUPPRESS"})
        mod._admin_set_user_password({"UserPoolId": pid, "Username": "eve", "Password": "Correct1!",
                                      "Permanent": True})
        mod._admin_initiate_auth({"UserPoolId": pid, "ClientId": cid, "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
                                  "AuthParameters": {"USERNAME": "eve", "PASSWORD": "Correct1!"}})
        listing = {"UserPoolId": pid, "Username": "eve"}
        event_id = json.loads(mod._admin_list_user_auth_events(listing)[2])["AuthEvents"][0]["EventId"]
        mod._admin_update_auth_event_feedback({**listing, "EventId": event_id, "FeedbackValue": "Valid"})
        before = json.loads(mod._admin_list_user_auth_events(listing)[2])

        _cognito_round_trip(mod)

        assert json.loads(mod._admin_list_user_auth_events(listing)[2]) == before
        assert before["AuthEvents"][0]["EventFeedback"]["FeedbackValue"] == "Valid"
    finally:
        mod.reset()

def test_cognito_domain_crud(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="DomainPool")["UserPool"]["Id"]
    resp = cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain="my-test-domain")
    # Prefix domain: AWS returns a null CloudFrontDomain (no alias target).
    assert "CloudFrontDomain" not in resp

    desc = cognito_idp.describe_user_pool_domain(Domain="my-test-domain")
    assert desc["DomainDescription"]["UserPoolId"] == pid
    assert desc["DomainDescription"]["Status"] == "ACTIVE"

    cognito_idp.delete_user_pool_domain(UserPoolId=pid, Domain="my-test-domain")
    desc2 = cognito_idp.describe_user_pool_domain(Domain="my-test-domain")
    assert desc2["DomainDescription"] == {}

def test_cognito_update_user_pool_domain_managed_login_version(cognito_idp):
    """ManagedLoginVersion defaults to 1; a value other than 1 or 2, or none, keeps the current one."""
    pid = cognito_idp.create_user_pool(PoolName="DomainVersionPool")["UserPool"]["Id"]
    domain = f"mlv-{pid.split('_', 1)[1].lower()}"

    def version():
        return cognito_idp.describe_user_pool_domain(
            Domain=domain)["DomainDescription"]["ManagedLoginVersion"]

    def update(**kwargs):
        resp = cognito_idp.update_user_pool_domain(UserPoolId=pid, Domain=domain, **kwargs)
        assert "CloudFrontDomain" not in resp
        return resp["ManagedLoginVersion"]

    created = cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=domain)
    assert created["ManagedLoginVersion"] == 1
    assert version() == 1
    assert update(ManagedLoginVersion=2) == 2
    assert version() == 2
    assert update() == 2
    assert update(ManagedLoginVersion=3) == 2
    assert update(ManagedLoginVersion=0) == 2
    assert version() == 2
    assert update(ManagedLoginVersion=1) == 1
    assert version() == 1

    for requested, expected in ((2, 2), (3, 1)):
        other = cognito_idp.create_user_pool(PoolName="DomainVersionPool")["UserPool"]["Id"]
        other_domain = f"mlv-{other.split('_', 1)[1].lower()}"
        created = cognito_idp.create_user_pool_domain(
            UserPoolId=other, Domain=other_domain, ManagedLoginVersion=requested)
        assert created["ManagedLoginVersion"] == expected
        assert cognito_idp.describe_user_pool_domain(
            Domain=other_domain)["DomainDescription"]["ManagedLoginVersion"] == expected


def test_cognito_update_user_pool_domain_refusals(cognito_idp):
    """UpdateUserPoolDomain refuses these requests and changes nothing."""
    pid = cognito_idp.create_user_pool(PoolName="DomainRefusalPool")["UserPool"]["Id"]
    other = cognito_idp.create_user_pool(PoolName="DomainRefusalPool")["UserPool"]["Id"]
    domain = f"refuse-{pid.split('_', 1)[1].lower()}"
    cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=domain)

    def refused(**kwargs):
        with pytest.raises(ClientError) as exc:
            cognito_idp.update_user_pool_domain(**{"UserPoolId": pid, "Domain": domain, **kwargs})
        return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

    def failover(region):
        return {"Failover": {"SecondaryRegion": region,
                             "PrimaryRoute53HealthCheckId": "00000000-0000-0000-0000-000000000000"}}

    assert refused(Domain=f"{domain}-none", ManagedLoginVersion=2) == (
        "ResourceNotFoundException", "User pool domain was not found.")
    assert refused(UserPoolId=other, ManagedLoginVersion=2) == (
        "InvalidParameterException", "The domain is not configured for this user pool.")
    assert refused(CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN}) == (
        "InvalidParameterException", "Cannot convert prefix domain to custom domain.")
    assert refused(Routing=failover("eu-west-1")) == (
        "InvalidParameterException", "Routing field is not supported for Hosted UI (classic)")
    assert refused(ManagedLoginVersion=2, Routing=failover("eu-west-1")) == (
        "InvalidParameterException", "Region eu-west-1 is not active for the user pool")
    assert refused(ManagedLoginVersion=2, Routing=failover(pid.split("_", 1)[0])) == (
        "InvalidParameterException",
        "Routing field can only be configured when replica status is one of: "
        "ACTIVE, CREATING, INACTIVE. Current status: null")

    dd = cognito_idp.describe_user_pool_domain(Domain=domain)["DomainDescription"]
    assert dd["ManagedLoginVersion"] == 1
    assert dd["CustomDomainConfig"] == {}


def test_cognito_managed_login_version_survives_warm_boot(_enable_persistence):
    """The domain's ManagedLoginVersion lives on the pool record and survives a restart."""
    mod = _cognito_module()
    mod.reset()
    _, _, body = mod._create_user_pool({"PoolName": "MlvPersistPool"})
    pid = json.loads(body)["UserPool"]["Id"]
    mod._create_user_pool_domain({"UserPoolId": pid, "Domain": "mlv-persist", "ManagedLoginVersion": 2})

    _cognito_round_trip(mod)

    _, _, body = mod._describe_user_pool_domain({"Domain": "mlv-persist"})
    assert json.loads(body)["DomainDescription"]["ManagedLoginVersion"] == 2
    mod.reset()

def test_cognito_mfa_config(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="MfaPool")["UserPool"]["Id"]
    resp = cognito_idp.get_user_pool_mfa_config(UserPoolId=pid)
    assert resp["MfaConfiguration"] == "OFF"
    # An unconfigured pool reports no MFA blocks at all; inventing a disabled
    # SoftwareTokenMfaConfiguration reads as drift to a config-diffing client.
    assert "SoftwareTokenMfaConfiguration" not in resp
    assert "SmsMfaConfiguration" not in resp

    cognito_idp.set_user_pool_mfa_config(
        UserPoolId=pid,
        SoftwareTokenMfaConfiguration={"Enabled": True},
        MfaConfiguration="OPTIONAL",
    )
    resp = cognito_idp.get_user_pool_mfa_config(UserPoolId=pid)
    assert resp["MfaConfiguration"] == "OPTIONAL"
    assert resp["SoftwareTokenMfaConfiguration"]["Enabled"] is True

def test_cognito_user_pool_returns_standard_schema_attributes(cognito_idp):
    pool = cognito_idp.create_user_pool(PoolName="SchemaStandardPool")["UserPool"]
    attrs = {a["Name"]: a for a in pool["SchemaAttributes"]}
    # AWS always returns the full standard OIDC attribute set.
    for name in ("sub", "name", "given_name", "family_name", "email",
                 "email_verified", "phone_number", "address", "updated_at"):
        assert name in attrs
    assert attrs["sub"] == {
        "Name": "sub",
        "AttributeDataType": "String",
        "DeveloperOnlyAttribute": False,
        "Mutable": False,
        "Required": True,
        "StringAttributeConstraints": {"MinLength": "1", "MaxLength": "2048"},
    }
    assert attrs["email_verified"]["AttributeDataType"] == "Boolean"
    assert "StringAttributeConstraints" not in attrs["email_verified"]
    assert attrs["updated_at"]["NumberAttributeConstraints"] == {"MinValue": "0"}
    assert attrs["birthdate"]["StringAttributeConstraints"] == {
        "MinLength": "10", "MaxLength": "10"}


def test_cognito_user_pool_schema_request_is_echoed_by_describe(cognito_idp):
    pool = cognito_idp.create_user_pool(
        PoolName="SchemaEchoPool",
        Schema=[
            {"Name": "email", "AttributeDataType": "String", "Mutable": True,
             "Required": True,
             "StringAttributeConstraints": {"MinLength": "1", "MaxLength": "256"}},
            {"Name": "tenant", "AttributeDataType": "String", "Mutable": True,
             "StringAttributeConstraints": {"MinLength": "1", "MaxLength": "32"}},
        ],
    )["UserPool"]
    described = cognito_idp.describe_user_pool(
        UserPoolId=pool["Id"])["UserPool"]["SchemaAttributes"]
    assert described == pool["SchemaAttributes"]
    attrs = {a["Name"]: a for a in described}
    # A standard attribute the request redefines keeps the caller's values ...
    assert attrs["email"]["Required"] is True
    assert attrs["email"]["StringAttributeConstraints"] == {
        "MinLength": "1", "MaxLength": "256"}
    # ... and a new attribute is stored under its custom: prefix.
    assert "tenant" not in attrs
    assert attrs["custom:tenant"]["Mutable"] is True
    assert attrs["custom:tenant"]["Required"] is False
    assert attrs["custom:tenant"]["DeveloperOnlyAttribute"] is False


def test_cognito_user_pool_developer_only_attribute_gets_dev_prefix(cognito_idp):
    pool = cognito_idp.create_user_pool(
        PoolName="SchemaDevPool",
        Schema=[{"Name": "internal", "AttributeDataType": "String",
                 "DeveloperOnlyAttribute": True}],
    )["UserPool"]
    names = [a["Name"] for a in pool["SchemaAttributes"]]
    assert "dev:internal" in names


def test_cognito_add_custom_attributes(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="AddCustomAttrPool")["UserPool"]["Id"]
    cognito_idp.add_custom_attributes(
        UserPoolId=pid,
        CustomAttributes=[
            {"Name": "deliverables", "AttributeDataType": "String", "Mutable": True,
             "StringAttributeConstraints": {"MinLength": "1", "MaxLength": "255"}},
            {"Name": "seats", "AttributeDataType": "Number",
             "NumberAttributeConstraints": {"MinValue": "1"}},
        ],
    )
    attrs = {a["Name"]: a for a in
             cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]["SchemaAttributes"]}
    assert attrs["custom:deliverables"]["StringAttributeConstraints"] == {
        "MinLength": "1", "MaxLength": "255"}
    assert attrs["custom:seats"]["AttributeDataType"] == "Number"
    assert attrs["custom:seats"]["NumberAttributeConstraints"] == {"MinValue": "1"}


def test_cognito_add_custom_attributes_rejects_duplicate(cognito_idp):
    pid = cognito_idp.create_user_pool(
        PoolName="AddCustomAttrDupPool",
        Schema=[{"Name": "tenant", "AttributeDataType": "String"}],
    )["UserPool"]["Id"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.add_custom_attributes(
            UserPoolId=pid,
            CustomAttributes=[{"Name": "tenant", "AttributeDataType": "String"}],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_cognito_add_custom_attributes_rejects_standard_attribute(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="AddCustomAttrStdPool")["UserPool"]["Id"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.add_custom_attributes(
            UserPoolId=pid,
            CustomAttributes=[{"Name": "email", "AttributeDataType": "String"}],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_cognito_add_custom_attributes_unknown_pool(cognito_idp):
    with pytest.raises(ClientError) as exc:
        cognito_idp.add_custom_attributes(
            UserPoolId="us-east-1_missingpool",
            CustomAttributes=[{"Name": "tenant", "AttributeDataType": "String"}],
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_cognito_email_configuration_defaults_to_cognito_default(cognito_idp):
    empty_pool = cognito_idp.create_user_pool(PoolName="EmailCfgEmptyPool")["UserPool"]
    assert empty_pool["EmailConfiguration"]["EmailSendingAccount"] == "COGNITO_DEFAULT"

    pool = cognito_idp.create_user_pool(
        PoolName="EmailCfgPool",
        EmailConfiguration={"ReplyToEmailAddress": "reply@example.com"},
    )["UserPool"]
    assert pool["EmailConfiguration"]["EmailSendingAccount"] == "COGNITO_DEFAULT"
    described = cognito_idp.describe_user_pool(UserPoolId=pool["Id"])["UserPool"]
    assert described["EmailConfiguration"]["EmailSendingAccount"] == "COGNITO_DEFAULT"


def test_cognito_tags(cognito_idp):
    resp = cognito_idp.create_user_pool(PoolName="TagPool")
    pid = resp["UserPool"]["Id"]
    arn = resp["UserPool"]["Arn"]

    cognito_idp.tag_resource(ResourceArn=arn, Tags={"project": "ministack"})
    tags = cognito_idp.list_tags_for_resource(ResourceArn=arn)["Tags"]
    assert tags["project"] == "ministack"

    cognito_idp.untag_resource(ResourceArn=arn, TagKeys=["project"])
    tags = cognito_idp.list_tags_for_resource(ResourceArn=arn)["Tags"]
    assert "project" not in tags


def test_cognito_user_pool_tag_apis_reject_invalid_arns(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="InvalidIdpArnTagPool")["UserPool"]["Id"]
    valid_arn = _user_pool_arn(pid)
    invalid_cases = [
        ("not-an-arn-but-long-enough", "InvalidParameterException"),
        ("arn:aws:cognito-idp:us-east-1", "InvalidParameterException"),
        (f"arn:aws:cognito-identity:us-east-1:000000000000:userpool/{pid}", "InvalidParameterException"),
        (f"arn:aws:cognito-idp:us-east-1:000000000000:identitypool/{pid}", "InvalidParameterException"),
        (_user_pool_arn(pid, region="us-west-2"), "ResourceNotFoundException"),
        (_user_pool_arn(pid, account="111111111111"), "ResourceNotFoundException"),
    ]

    for bad_arn, expected_code in invalid_cases:
        with pytest.raises(ClientError) as exc:
            cognito_idp.tag_resource(ResourceArn=bad_arn, Tags={"bad": "value"})
        assert exc.value.response["Error"]["Code"] == expected_code

    assert cognito_idp.list_tags_for_resource(ResourceArn=valid_arn)["Tags"] == {}


def test_cognito_user_pool_list_and_untag_reject_invalid_arns(cognito_idp):
    for operation, kwargs in [
        (cognito_idp.list_tags_for_resource, {}),
        (cognito_idp.untag_resource, {"TagKeys": ["missing"]}),
    ]:
        with pytest.raises(ClientError) as exc:
            operation(ResourceArn="arn:aws:sqs:us-east-1:000000000000:userpool/not-a-pool", **kwargs)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_cognito_get_user_from_token(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="GetUserPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="GetUserApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="maya",
        UserAttributes=[{"Name": "email", "Value": "maya@example.com"}],
    )
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="maya", Password="MayaPass1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "maya", "PASSWORD": "MayaPass1!"},
    )
    access_token = auth["AuthenticationResult"]["AccessToken"]
    user = cognito_idp.get_user(AccessToken=access_token)
    assert user["Username"] == "maya"

def test_cognito_global_sign_out(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="SignOutPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="SignOutApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="noah")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="noah", Password="NoahPass1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "noah", "PASSWORD": "NoahPass1!"},
    )
    access_token = auth["AuthenticationResult"]["AccessToken"]
    refresh_token = auth["AuthenticationResult"]["RefreshToken"]
    time.sleep(1.1)  # sign-out invalidates tokens issued before now (1s granularity)
    cognito_idp.global_sign_out(AccessToken=access_token)
    # every refresh token issued before the sign-out must be invalidated (#1395)
    with pytest.raises(cognito_idp.exceptions.NotAuthorizedException):
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
            AuthParameters={"REFRESH_TOKEN": refresh_token},
        )


def test_cognito_get_tokens_from_refresh_token(cognito_idp):
    """aws-amplify v6.15+ refreshes sessions only via GetTokensFromRefreshToken;
    it returns the same AuthenticationResult shape as REFRESH_TOKEN_AUTH."""
    pid = cognito_idp.create_user_pool(PoolName="GTFRTPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="GTFRTApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="ada")
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="ada", Password="AdaPass1!", Permanent=True)
    auth = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "ada", "PASSWORD": "AdaPass1!"},
    )["AuthenticationResult"]

    result = cognito_idp.get_tokens_from_refresh_token(
        ClientId=cid, RefreshToken=auth["RefreshToken"],
    )["AuthenticationResult"]
    assert result["AccessToken"]
    assert result["IdToken"]
    assert result["TokenType"] == "Bearer"
    assert result["ExpiresIn"] > 0
    # With rotation disabled (the pool default) AWS returns no new refresh token.
    assert "RefreshToken" not in result
    # The refreshed access token is usable.
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "ada"


def test_cognito_get_tokens_from_refresh_token_unknown_client(cognito_idp):
    with pytest.raises(cognito_idp.exceptions.ResourceNotFoundException):
        cognito_idp.get_tokens_from_refresh_token(ClientId="nonexistent", RefreshToken="dummy")


def test_cognito_get_tokens_from_refresh_token_revoked(cognito_idp):
    """A globally-signed-out refresh token is rejected, matching REFRESH_TOKEN_AUTH."""
    pid = cognito_idp.create_user_pool(PoolName="GTFRTRevokePool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="GTFRTRevokeApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="grace")
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="grace", Password="GracePass1!", Permanent=True)
    auth = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "grace", "PASSWORD": "GracePass1!"},
    )["AuthenticationResult"]
    time.sleep(1.1)
    cognito_idp.global_sign_out(AccessToken=auth["AccessToken"])
    with pytest.raises(cognito_idp.exceptions.NotAuthorizedException):
        cognito_idp.get_tokens_from_refresh_token(
            ClientId=cid, RefreshToken=auth["RefreshToken"])


def test_cognito_admin_confirm_signup(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="AdminConfirmPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="AdminConfirmApp")["UserPoolClient"][
        "ClientId"
    ]
    cognito_idp.sign_up(
        ClientId=cid,
        Username="olivia",
        Password="OliviaPass1!",
    )
    cognito_idp.admin_confirm_sign_up(UserPoolId=pid, Username="olivia")
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="olivia")
    assert user["UserStatus"] == "CONFIRMED"

def test_cognito_identity_pool_crud(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="TestIdPool",
        AllowUnauthenticatedIdentities=False,
    )
    iid = resp["IdentityPoolId"]
    assert resp["IdentityPoolName"] == "TestIdPool"
    assert iid.startswith("us-east-1:")

    desc = cognito_identity.describe_identity_pool(IdentityPoolId=iid)
    assert desc["IdentityPoolId"] == iid
    assert desc["IdentityPoolName"] == "TestIdPool"

    pools = cognito_identity.list_identity_pools(MaxResults=60)["IdentityPools"]
    assert any(p["IdentityPoolId"] == iid for p in pools)

    cognito_identity.update_identity_pool(
        IdentityPoolId=iid,
        IdentityPoolName="TestIdPool",
        AllowUnauthenticatedIdentities=True,
    )
    desc2 = cognito_identity.describe_identity_pool(IdentityPoolId=iid)
    assert desc2["AllowUnauthenticatedIdentities"] is True

    cognito_identity.delete_identity_pool(IdentityPoolId=iid)
    pools2 = cognito_identity.list_identity_pools(MaxResults=60)["IdentityPools"]
    assert not any(p["IdentityPoolId"] == iid for p in pools2)


def test_cognito_identity_pool_tags(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="IdentityTagPool",
        AllowUnauthenticatedIdentities=True,
    )
    arn = _identity_pool_arn(resp["IdentityPoolId"])

    cognito_identity.tag_resource(ResourceArn=arn, Tags={"project": "ministack"})
    tags = cognito_identity.list_tags_for_resource(ResourceArn=arn)["Tags"]
    assert tags["project"] == "ministack"

    cognito_identity.untag_resource(ResourceArn=arn, TagKeys=["project"])
    tags = cognito_identity.list_tags_for_resource(ResourceArn=arn)["Tags"]
    assert "project" not in tags


def test_cognito_identity_pool_tag_apis_reject_invalid_arns(cognito_identity):
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="IdentityInvalidArnTagPool",
        AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    valid_arn = _identity_pool_arn(iid)
    invalid_cases = [
        ("not-an-arn-but-long-enough", "InvalidParameterException"),
        ("arn:aws:cognito-identity:us-east-1", "InvalidParameterException"),
        (f"arn:aws:cognito-idp:us-east-1:000000000000:identitypool/{iid}", "InvalidParameterException"),
        (f"arn:aws:cognito-identity:us-east-1:000000000000:identity/{iid}", "InvalidParameterException"),
        (_identity_pool_arn(iid, region="us-west-2"), "ResourceNotFoundException"),
        (_identity_pool_arn(iid, account="111111111111"), "ResourceNotFoundException"),
    ]

    for bad_arn, expected_code in invalid_cases:
        with pytest.raises(ClientError) as exc:
            cognito_identity.tag_resource(ResourceArn=bad_arn, Tags={"bad": "value"})
        assert exc.value.response["Error"]["Code"] == expected_code

    assert cognito_identity.list_tags_for_resource(ResourceArn=valid_arn)["Tags"] == {}


def test_cognito_identity_pool_list_and_untag_reject_invalid_arns(cognito_identity):
    for operation, kwargs in [
        (cognito_identity.list_tags_for_resource, {}),
        (cognito_identity.untag_resource, {"TagKeys": ["missing"]}),
    ]:
        with pytest.raises(ClientError) as exc:
            operation(ResourceArn="arn:aws:sqs:us-east-1:000000000000:identitypool/not-a-pool", **kwargs)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_cognito_get_id_and_credentials(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="CredsPool",
        AllowUnauthenticatedIdentities=True,
    )
    iid = resp["IdentityPoolId"]

    id_resp = cognito_identity.get_id(IdentityPoolId=iid, AccountId="000000000000")
    identity_id = id_resp["IdentityId"]
    assert identity_id

    creds = cognito_identity.get_credentials_for_identity(IdentityId=identity_id)
    assert creds["IdentityId"] == identity_id
    assert "AccessKeyId" in creds["Credentials"]
    assert creds["Credentials"]["AccessKeyId"].startswith("ASIA")
    assert "SecretKey" in creds["Credentials"]
    assert "SessionToken" in creds["Credentials"]

def test_cognito_identity_pool_roles(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="RolesPool",
        AllowUnauthenticatedIdentities=True,
    )
    iid = resp["IdentityPoolId"]

    cognito_identity.set_identity_pool_roles(
        IdentityPoolId=iid,
        Roles={
            "authenticated": "arn:aws:iam::000000000000:role/AuthRole",
            "unauthenticated": "arn:aws:iam::000000000000:role/UnauthRole",
        },
    )
    roles = cognito_identity.get_identity_pool_roles(IdentityPoolId=iid)
    assert roles["Roles"]["authenticated"] == "arn:aws:iam::000000000000:role/AuthRole"
    assert roles["Roles"]["unauthenticated"] == "arn:aws:iam::000000000000:role/UnauthRole"

def test_cognito_identity_pool_role_mappings_round_trip(cognito_identity):
    """SetIdentityPoolRoles keeps the RoleMappings it is given and
    GetIdentityPoolRoles serves them back; a later call without RoleMappings
    clears them, since the call sets the whole configuration."""
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="RoleMappingsPool",
        AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    provider = "cognito-idp.us-east-1.amazonaws.com/us-east-1_example:client"
    mapping = {"Type": "Token", "AmbiguousRoleResolution": "AuthenticatedRole"}

    cognito_identity.set_identity_pool_roles(
        IdentityPoolId=iid,
        Roles={"authenticated": "arn:aws:iam::000000000000:role/AuthRole"},
        RoleMappings={provider: mapping},
    )
    roles = cognito_identity.get_identity_pool_roles(IdentityPoolId=iid)
    assert roles["Roles"] == {"authenticated": "arn:aws:iam::000000000000:role/AuthRole"}
    assert roles["RoleMappings"] == {provider: mapping}

    cognito_identity.set_identity_pool_roles(
        IdentityPoolId=iid,
        Roles={"authenticated": "arn:aws:iam::000000000000:role/AuthRole"},
    )
    roles = cognito_identity.get_identity_pool_roles(IdentityPoolId=iid)
    assert roles["Roles"] == {"authenticated": "arn:aws:iam::000000000000:role/AuthRole"}
    assert roles.get("RoleMappings", {}) == {}


def test_cognito_identity_pool_principal_tags(cognito_identity):
    """SetPrincipalTagAttributeMap stores a provider's attribute mapping and
    GetPrincipalTagAttributeMap reports it back."""
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="PrincipalTagPool",
        AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    provider = "cognito-idp.us-east-1.amazonaws.com/us-east-1_example"

    resp = cognito_identity.set_principal_tag_attribute_map(
        IdentityPoolId=iid,
        IdentityProviderName=provider,
        UseDefaults=False,
        PrincipalTags={"tenant": "custom:tenant"},
    )
    assert resp["IdentityPoolId"] == iid
    assert resp["IdentityProviderName"] == provider
    assert resp["UseDefaults"] is False
    assert resp["PrincipalTags"] == {"tenant": "custom:tenant"}

    got = cognito_identity.get_principal_tag_attribute_map(
        IdentityPoolId=iid, IdentityProviderName=provider)
    assert got["UseDefaults"] is False
    assert got["PrincipalTags"] == {"tenant": "custom:tenant"}

    # A second provider on the same pool keeps its own mapping.
    other = "cognito-idp.us-east-1.amazonaws.com/us-east-1_other"
    cognito_identity.set_principal_tag_attribute_map(
        IdentityPoolId=iid, IdentityProviderName=other,
        UseDefaults=False, PrincipalTags={"email": "email"})
    assert cognito_identity.get_principal_tag_attribute_map(
        IdentityPoolId=iid, IdentityProviderName=provider,
    )["PrincipalTags"] == {"tenant": "custom:tenant"}


def test_cognito_identity_pool_principal_tags_unconfigured_provider(cognito_identity):
    """A provider nobody has configured is not readable, and UseDefaults
    round-trips without materializing a tag map."""
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="PrincipalTagDefaultsPool",
        AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    provider = "cognito-idp.us-east-1.amazonaws.com/us-east-1_example"

    with pytest.raises(ClientError) as exc:
        cognito_identity.get_principal_tag_attribute_map(
            IdentityPoolId=iid, IdentityProviderName=provider)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    assert exc.value.response["Error"]["Message"] == (
        f"No Principal Tags configured for Provider {provider}")

    # UseDefaults selects the mapping AWS applies when it vends credentials; it
    # does not populate PrincipalTags. terraform-provider-aws sends both
    # members together like this on destroy.
    cognito_identity.set_principal_tag_attribute_map(
        IdentityPoolId=iid, IdentityProviderName=provider,
        UseDefaults=True, PrincipalTags={})
    defaulted = cognito_identity.get_principal_tag_attribute_map(
        IdentityPoolId=iid, IdentityProviderName=provider)
    assert defaulted["UseDefaults"] is True
    assert defaulted["PrincipalTags"] == {}


def test_cognito_identity_pool_principal_tags_unknown_pool(cognito_identity):
    with pytest.raises(ClientError) as exc:
        cognito_identity.get_principal_tag_attribute_map(
            IdentityPoolId="us-east-1:00000000-0000-0000-0000-000000000000",
            IdentityProviderName="cognito-idp.us-east-1.amazonaws.com/us-east-1_example")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_cognito_list_identities(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="ListIdPool",
        AllowUnauthenticatedIdentities=True,
    )
    iid = resp["IdentityPoolId"]

    id1 = cognito_identity.get_id(IdentityPoolId=iid, AccountId="000000000000")["IdentityId"]
    id2 = cognito_identity.get_id(IdentityPoolId=iid, AccountId="000000000000")["IdentityId"]

    identities = cognito_identity.list_identities(IdentityPoolId=iid, MaxResults=60)["Identities"]
    ids = [i["IdentityId"] for i in identities]
    assert id1 in ids
    assert id2 in ids

def test_cognito_get_open_id_token(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="OidcPool",
        AllowUnauthenticatedIdentities=True,
    )
    iid = resp["IdentityPoolId"]
    identity_id = cognito_identity.get_id(IdentityPoolId=iid, AccountId="000000000000")["IdentityId"]

    token_resp = cognito_identity.get_open_id_token(IdentityId=identity_id)
    assert token_resp["IdentityId"] == identity_id
    token = token_resp["Token"]
    # Verify stub JWT structure: header.payload.sig
    parts = token.split(".")
    assert len(parts) == 3
    claims = _decode_jwt_claims(token)
    assert claims["iss"] == "https://cognito-identity.amazonaws.com"
    assert claims["aud"] == iid
    assert claims["sub"] == identity_id
    assert claims["amr"] == ["unauthenticated"]
    assert claims["exp"] - claims["iat"] == 600
    assert claims["https://cognito-identity.amazonaws.com/identity-pool-arn"] == _identity_pool_arn(iid)


def test_cognito_get_open_id_token_with_user_pool_login(cognito_idp, cognito_identity):
    pool_id = cognito_idp.create_user_pool(PoolName="OidcLoginPool")["UserPool"]["Id"]
    client_id = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName="oidc-login", ExplicitAuthFlows=["ALLOW_ADMIN_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    user = cognito_idp.admin_create_user(UserPoolId=pool_id, Username="oidc-user", MessageAction="SUPPRESS")["User"]
    sub = next(a["Value"] for a in user["Attributes"] if a["Name"] == "sub")
    cognito_idp.admin_set_user_password(
        UserPoolId=pool_id, Username="oidc-user", Password="OidcPass1!", Permanent=True,
    )
    id_token = cognito_idp.admin_initiate_auth(
        UserPoolId=pool_id, ClientId=client_id, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "oidc-user", "PASSWORD": "OidcPass1!"},
    )["AuthenticationResult"]["IdToken"]
    provider = f"cognito-idp.us-east-1.amazonaws.com/{pool_id}"
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="OidcLoginIdentityPool", AllowUnauthenticatedIdentities=False,
        CognitoIdentityProviders=[{"ProviderName": provider, "ClientId": client_id}],
    )["IdentityPoolId"]
    identity_id = cognito_identity.get_id(IdentityPoolId=iid, Logins={provider: id_token})["IdentityId"]

    token = cognito_identity.get_open_id_token(IdentityId=identity_id, Logins={provider: id_token})["Token"]
    claims = _decode_jwt_claims(token)
    assert claims["iss"] == "https://cognito-identity.amazonaws.com"
    assert claims["aud"] == iid
    assert claims["sub"] == identity_id
    assert claims["amr"] == ["authenticated", provider, f"{provider}:CognitoSignIn:{sub}"]


def test_cognito_get_open_id_token_unknown_identity(cognito_identity):
    unknown = "us-east-1:00000000-0000-4000-8000-000000000000"
    with pytest.raises(ClientError) as exc:
        cognito_identity.get_open_id_token(IdentityId=unknown)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    assert exc.value.response["Error"]["Message"] == f"Identity '{unknown}' not found."


def _identity_logins(cognito_idp, cognito_identity):
    """User pools A and B, an identity pool trusting A's first client, its identities and the users' tokens."""
    from types import SimpleNamespace

    def pool_with_users(*usernames):
        pid = cognito_idp.create_user_pool(PoolName="IdentityLogins")["UserPool"]["Id"]
        cid = cognito_idp.create_user_pool_client(
            UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
            IdTokenValidity=5, TokenValidityUnits={"IdToken": "minutes"})["UserPoolClient"]["ClientId"]
        for name in usernames:
            cognito_idp.admin_create_user(UserPoolId=pid, Username=name, MessageAction="SUPPRESS")
            cognito_idp.admin_set_user_password(UserPoolId=pid, Username=name, Password="Passw0rd!", Permanent=True)
        return pid, cid

    def sign_in(cid, name):
        return cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
            "USERNAME": name, "PASSWORD": "Passw0rd!"})["AuthenticationResult"]

    pid, cid = pool_with_users("u1", "u2", "u3", "u4", "u5")
    other_cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="other", ExplicitAuthFlows=[
        "ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    pid_b, cid_b = pool_with_users("u4", "u5", "u6")
    u1 = sign_in(cid, "u1")
    tokens = {
        "u1": u1["IdToken"], "u1 access": u1["AccessToken"], "u2": sign_in(cid, "u2")["IdToken"],
        "u3": sign_in(cid, "u3")["IdToken"], "u4": sign_in(cid, "u4")["IdToken"], "u5": sign_in(cid, "u5")["IdToken"],
        "b": sign_in(cid_b, "u4")["IdToken"], "b5": sign_in(cid_b, "u5")["IdToken"],
        "b6": sign_in(cid_b, "u6")["IdToken"],
        "u1 other client": sign_in(other_cid, "u1")["IdToken"],
    }
    provider = f"cognito-idp.us-east-1.amazonaws.com/{pid}"
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="IdentityLogins", AllowUnauthenticatedIdentities=True,
        CognitoIdentityProviders=[{"ProviderName": provider, "ClientId": cid}],
        SupportedLoginProviders={"accounts.google.com": "app.apps.googleusercontent.com"})["IdentityPoolId"]

    def call(action, **data):
        """The result of a cognito-identity call, or its (code, message)."""
        try:
            return getattr(cognito_identity, action)(**data)
        except ClientError as e:
            return e.response["Error"]["Code"], e.response["Error"]["Message"]

    return SimpleNamespace(
        call=call, tokens=tokens, provider=provider, provider_b=f"cognito-idp.us-east-1.amazonaws.com/{pid_b}",
        client=cid, client_b=cid_b, pool=iid,
        unauth=cognito_identity.get_id(IdentityPoolId=iid)["IdentityId"],
        u1=cognito_identity.get_id(IdentityPoolId=iid, Logins={provider: tokens["u1"]})["IdentityId"],
    )


@pytest.mark.auth_contract
def test_cognito_get_open_id_token_checks_logins(auth_enabled, cognito_idp, cognito_identity):
    ctx = _identity_logins(cognito_idp, cognito_identity)
    provider, tokens = ctx.provider, ctx.tokens
    head, payload, sig = tokens["u1"].split(".")
    unsupported = "Token is not from a supported provider of this identity pool."
    mismatch = "Logins don't match. Please include at least one valid login for this identity or identity pool."
    for logins, message in [
        (None, f"Access to Identity '{ctx.u1}' is forbidden."),
        ({provider: tokens["u3"]}, mismatch),
        ({provider: tokens["u2"]}, mismatch),
        ({provider: tokens["u1 other client"]}, unsupported),
        ({provider: tokens["b"]}, "Invalid login token. Issuer doesn't match providerName"),
        ({ctx.provider_b: tokens["b"]}, unsupported),
        ({provider: tokens["u1 access"]}, "Invalid login token. Missing a required claim: aud"),
        ({provider: f"{head}.{payload}.{sig[::-1]}"}, "Invalid login token. Token signature invalid."),
        ({provider: "not-a-token"}, "Invalid login token. Not a valid OpenId Connect identity token."),
    ]:
        result = ctx.call("get_open_id_token", IdentityId=ctx.u1, **({"Logins": logins} if logins else {}))
        if auth_enabled:
            assert result == ("NotAuthorizedException", message)
        else:
            assert result["IdentityId"] == ctx.u1

    def amr(**data):
        return _decode_jwt_claims(ctx.call("get_open_id_token", **data)["Token"])["amr"]

    assert amr(IdentityId=ctx.unauth) == ["unauthenticated"]
    assert amr(IdentityId=ctx.u1, Logins={provider: tokens["u1"]})[:2] == ["authenticated", provider]
    # An identity without a login takes one.
    assert amr(IdentityId=ctx.unauth, Logins={provider: tokens["u2"]})[:2] == ["authenticated", provider]


@pytest.mark.auth_contract
def test_cognito_get_credentials_for_identity_checks_logins(auth_enabled, cognito_idp, cognito_identity):
    ctx = _identity_logins(cognito_idp, cognito_identity)
    provider, tokens = ctx.provider, ctx.tokens
    head, payload, sig = tokens["u1"].split(".")
    unsupported = "Token is not from a supported provider of this identity pool."
    mismatch = "Logins don't match. Please include at least one valid login for this identity or identity pool."
    not_oidc = "Invalid login token. Not a valid OpenId Connect identity token."
    for logins, message in [
        (None, f"Access to Identity '{ctx.u1}' is forbidden."),
        ({provider: tokens["u3"]}, mismatch),
        ({provider: tokens["u2"]}, mismatch),
        ({provider: tokens["u1 other client"]}, unsupported),
        ({provider: tokens["b"]}, "Invalid login token. Issuer doesn't match providerName"),
        ({ctx.provider_b: tokens["b"]}, unsupported),
        ({provider: tokens["u1 access"]}, "Invalid login token. Missing a required claim: aud"),
        ({provider: f"{head}.{payload}.{sig[::-1]}"}, "Invalid login token. Token signature invalid."),
        ({provider: "not-a-token"}, not_oidc),
        ({"accounts.google.com": "not-a-token"}, not_oidc),
    ]:
        result = ctx.call("get_credentials_for_identity", IdentityId=ctx.u1, **({"Logins": logins} if logins else {}))
        if auth_enabled:
            assert result == ("NotAuthorizedException", message)
        else:
            assert result["IdentityId"] == ctx.u1
    google = ctx.call("get_open_id_token", IdentityId=ctx.u1, Logins={"accounts.google.com": "not-a-token"})
    assert google == ("NotAuthorizedException", not_oidc) if auth_enabled else "Token" in google
    matching = ctx.call("get_credentials_for_identity", IdentityId=ctx.u1, Logins={provider: tokens["u1"]})
    assert matching["IdentityId"] == ctx.u1


@pytest.mark.auth_contract
def test_cognito_get_id_checks_logins(auth_enabled, cognito_idp, cognito_identity):
    ctx = _identity_logins(cognito_idp, cognito_identity)
    provider, tokens = ctx.provider, ctx.tokens
    not_oidc = "Invalid login token. Not a valid OpenId Connect identity token."
    for logins, message in [
        ({provider: "not-a-token"}, not_oidc),
        ({provider: tokens["u1 access"]}, "Invalid login token. Missing a required claim: aud"),
        ({provider: tokens["u1 other client"]}, "Token is not from a supported provider of this identity pool."),
        ({"accounts.google.com": "not-a-token"}, not_oidc),
    ]:
        result = ctx.call("get_id", IdentityPoolId=ctx.pool, Logins=logins)
        assert result == ("NotAuthorizedException", message) if auth_enabled else "IdentityId" in result
    # A login that has an identity gets that identity back.
    assert ctx.call("get_id", IdentityPoolId=ctx.pool, Logins={provider: tokens["u1"]})["IdentityId"] == ctx.u1


@pytest.mark.auth_contract
def test_cognito_identity_without_login_takes_one(auth_enabled, cognito_idp, cognito_identity):
    ctx = _identity_logins(cognito_idp, cognito_identity)
    provider, tokens = ctx.provider, ctx.tokens
    for action, user in (("get_credentials_for_identity", "u4"), ("get_open_id_token", "u5")):
        identity_id = ctx.call("get_id", IdentityPoolId=ctx.pool)["IdentityId"]
        assert ctx.call(action, IdentityId=identity_id, Logins={provider: tokens[user]})["IdentityId"] == identity_id
        logins = ctx.call("describe_identity", IdentityId=identity_id).get("Logins", [])
        found = ctx.call("get_id", IdentityPoolId=ctx.pool, Logins={provider: tokens[user]})["IdentityId"]
        without_logins = ctx.call("get_credentials_for_identity", IdentityId=identity_id)
        assert (logins, found) == ([provider], identity_id)
        if auth_enabled:
            assert without_logins == ("NotAuthorizedException", f"Access to Identity '{identity_id}' is forbidden.")
        else:
            assert without_logins["IdentityId"] == identity_id


@pytest.mark.auth_contract
def test_cognito_identity_without_login_merges_into_the_logins_identity(auth_enabled, cognito_idp, cognito_identity):
    ctx = _identity_logins(cognito_idp, cognito_identity)
    provider, tokens = ctx.provider, ctx.tokens
    mismatch = "Logins don't match. Please include at least one valid login for this identity or identity pool."
    for action, user in (("get_credentials_for_identity", "u3"), ("get_open_id_token", "u4")):
        holder = ctx.call("get_id", IdentityPoolId=ctx.pool, Logins={provider: tokens[user]})["IdentityId"]
        identity_id = ctx.call("get_id", IdentityPoolId=ctx.pool)["IdentityId"]
        result = ctx.call(action, IdentityId=identity_id, Logins={provider: tokens[user]})
        logins = ctx.call("describe_identity", IdentityId=identity_id)["Logins"]
        # The call answers for the identity that holds the login and disables the caller's.
        assert (result["IdentityId"], logins) == (holder, ["DISABLED", "us-east-1"])
        if action == "get_open_id_token":
            assert _decode_jwt_claims(result["Token"])["sub"] == holder
        assert ctx.call(action, IdentityId=identity_id, Logins={provider: tokens[user]})["IdentityId"] == holder
        if auth_enabled:
            assert ctx.call(action, IdentityId=identity_id) == (
                "NotAuthorizedException", f"Access to Identity '{identity_id}' is forbidden.")
            assert ctx.call(action, IdentityId=identity_id, Logins={provider: tokens["u2"]}) == (
                "NotAuthorizedException", mismatch)
        listed = {hide: [i["IdentityId"] for i in ctx.call(
            "list_identities", IdentityPoolId=ctx.pool, MaxResults=60, HideDisabled=hide)["Identities"]]
            for hide in (False, True)}
        assert (identity_id in listed[False], identity_id in listed[True]) == (True, False)


@pytest.mark.auth_contract
def test_cognito_identity_merges_the_identities_holding_its_logins(auth_enabled, cognito_idp, cognito_identity):
    ctx = _identity_logins(cognito_idp, cognito_identity)
    provider, provider_b, tokens = ctx.provider, ctx.provider_b, ctx.tokens
    cognito_identity.update_identity_pool(
        IdentityPoolId=ctx.pool, IdentityPoolName="IdentityLogins", AllowUnauthenticatedIdentities=True,
        CognitoIdentityProviders=[{"ProviderName": provider, "ClientId": ctx.client},
                                  {"ProviderName": provider_b, "ClientId": ctx.client_b}])

    def get_id(logins):
        return ctx.call("get_id", IdentityPoolId=ctx.pool, Logins=logins)["IdentityId"]

    def logins_of(identity_id):
        return sorted(ctx.call("describe_identity", IdentityId=identity_id)["Logins"])

    held_b = get_id({provider_b: tokens["b"]})
    result = ctx.call("get_credentials_for_identity", IdentityId=ctx.u1,
                      Logins={provider: tokens["u1"], provider_b: tokens["b"]})
    assert result["IdentityId"] == ctx.u1
    u3 = get_id({provider: tokens["u3"]})
    only_new_login = ctx.call("get_credentials_for_identity", IdentityId=u3, Logins={provider_b: tokens["b5"]})
    u5, b6 = get_id({provider: tokens["u5"]}), get_id({provider_b: tokens["b6"]})
    both_held = get_id({provider: tokens["u5"], provider_b: tokens["b6"]})
    # The caller keeps its identity, takes the other identity's logins and disables it.
    assert (logins_of(ctx.u1), logins_of(held_b)) == (sorted([provider, provider_b]), ["DISABLED", "us-east-1"])
    assert get_id({provider_b: tokens["b"]}) == ctx.u1
    assert ctx.call("get_credentials_for_identity", IdentityId=held_b,
                    Logins={provider_b: tokens["b"]})["IdentityId"] == ctx.u1
    # Under AUTH an identity with a login needs one of its own; a new login next to it is linked.
    if auth_enabled:
        assert only_new_login == (
            "NotAuthorizedException",
            "Logins don't match. Please include at least one valid login for this identity or identity pool.")
    else:
        assert only_new_login["IdentityId"] == u3
    result = ctx.call("get_credentials_for_identity", IdentityId=u3,
                      Logins={provider: tokens["u3"], provider_b: tokens["b5"]})
    assert (result["IdentityId"], logins_of(u3)) == (u3, sorted([provider, provider_b]))
    # GetId keeps one of two identities holding its logins and disables the other.
    assert both_held in (u5, b6)
    other = b6 if both_held == u5 else u5
    assert (logins_of(both_held), logins_of(other)) == (sorted([provider, provider_b]), ["DISABLED", "us-east-1"])


def test_cognito_get_open_id_token_expired_login_under_auth(monkeypatch):
    from ministack.core.responses import AccountRegionScopedDict

    mod, call = _idp_in_process(monkeypatch, auth=True)
    monkeypatch.setattr(mod, "_identity_pools", AccountRegionScopedDict())

    def identity(action, **data):
        status, _, body = asyncio.run(mod._dispatch_identity(action, data))
        result = json.loads(body) if body else {}
        return (result["__type"].split("#")[-1], result["message"]) if status != 200 else result

    pid, cid, sign_in = _password_client_with_users(
        call, "u1", IdTokenValidity=5, TokenValidityUnits={"IdToken": "minutes"})
    provider = f"cognito-idp.us-east-1.amazonaws.com/{pid}"
    iid = identity("CreateIdentityPool", IdentityPoolName="ExpiredLogins", AllowUnauthenticatedIdentities=True,
                   CognitoIdentityProviders=[{"ProviderName": provider, "ClientId": cid}])["IdentityPoolId"]
    u1 = identity("GetId", IdentityPoolId=iid, Logins={provider: sign_in("u1")["IdToken"]})["IdentityId"]
    now = int(time.time())
    with monkeypatch.context() as m:
        # ID tokens of this client live 300 s; AWS accepts them for 300 s more.
        m.setattr(mod.time, "time", lambda: now - 599)
        late = sign_in("u1")["IdToken"]
        m.setattr(mod.time, "time", lambda: now - 600)
        expired = sign_in("u1")["IdToken"]
        m.setattr(mod.time, "time", lambda: now)
        assert "Token" in identity("GetOpenIdToken", IdentityId=u1, Logins={provider: late})
        for action in ("GetOpenIdToken", "GetCredentialsForIdentity"):
            assert identity(action, IdentityId=u1, Logins={provider: expired}) == (
                "NotAuthorizedException", f"Invalid login token. Token expired: {now - 300} >= {now - 300}")


def test_cognito_signup_always_unconfirmed(cognito_idp):
    """SignUp always returns UNCONFIRMED regardless of AutoVerifiedAttributes."""
    # Pool with AutoVerifiedAttributes — user still starts UNCONFIRMED
    pid = cognito_idp.create_user_pool(
        PoolName="AutoVerifyPool",
        AutoVerifiedAttributes=["email"],
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="AutoVerifyApp")["UserPoolClient"]["ClientId"]
    resp = cognito_idp.sign_up(
        ClientId=cid,
        Username="testuser",
        Password="TestPass1!",
        UserAttributes=[{"Name": "email", "Value": "test@example.com"}],
    )
    assert resp["UserConfirmed"] is False
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="testuser")
    assert user["UserStatus"] == "UNCONFIRMED"

    # Pool with NO AutoVerifiedAttributes — user also starts UNCONFIRMED
    pid2 = cognito_idp.create_user_pool(PoolName="NoAutoVerifyPool")["UserPool"]["Id"]
    cid2 = cognito_idp.create_user_pool_client(UserPoolId=pid2, ClientName="NoAutoVerifyApp")["UserPoolClient"][
        "ClientId"
    ]
    resp2 = cognito_idp.sign_up(ClientId=cid2, Username="testuser2", Password="TestPass1!")
    assert resp2["UserConfirmed"] is False
    user2 = cognito_idp.admin_get_user(UserPoolId=pid2, Username="testuser2")
    assert user2["UserStatus"] == "UNCONFIRMED"

def test_cognito_change_password(cognito_idp):
    """ChangePassword decodes the access token and updates the stored password."""
    pid = cognito_idp.create_user_pool(PoolName="ChangePwdPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="ChangePwdApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="pwduser")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="pwduser", Password="OldPass1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "pwduser", "PASSWORD": "OldPass1!"},
    )
    access_token = auth["AuthenticationResult"]["AccessToken"]

    cognito_idp.change_password(
        AccessToken=access_token,
        PreviousPassword="OldPass1!",
        ProposedPassword="NewPass2!",
    )

    # New password must work
    auth2 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "pwduser", "PASSWORD": "NewPass2!"},
    )
    assert "AuthenticationResult" in auth2

    # Old password must fail
    import botocore.exceptions

    with pytest.raises(botocore.exceptions.ClientError) as exc_info:
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid,
            ClientId=cid,
            AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "pwduser", "PASSWORD": "OldPass1!"},
        )
    assert exc_info.value.response["Error"]["Code"] == "NotAuthorizedException"

def test_cognito_refresh_token_auth_correct_user(cognito_idp):
    """REFRESH_TOKEN_AUTH returns tokens for the correct user, not the first user in the pool."""
    pid = cognito_idp.create_user_pool(PoolName="RefreshPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="RefreshApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]

    for name, pw in [("first", "FirstPass1!"), ("second", "SecondPass1!")]:
        cognito_idp.admin_create_user(UserPoolId=pid, Username=name)
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username=name, Password=pw, Permanent=True)

    # Auth as "second" user and refresh
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "second", "PASSWORD": "SecondPass1!"},
    )
    refresh_token = auth["AuthenticationResult"]["RefreshToken"]

    refresh = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": refresh_token},
    )
    assert "AuthenticationResult" in refresh
    # New access token should resolve back to "second" via GetUser
    new_access = refresh["AuthenticationResult"]["AccessToken"]
    user = cognito_idp.get_user(AccessToken=new_access)
    assert user["Username"] == "second"

def test_cognito_refresh_token_alias(cognito_idp):
    """REFRESH_TOKEN (without _AUTH suffix) is accepted as an alias."""
    pid = cognito_idp.create_user_pool(PoolName="RefreshAliasPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="RefreshAliasApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="aliasuser")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="aliasuser", Password="AliasPass1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "aliasuser", "PASSWORD": "AliasPass1!"},
    )
    refresh_token = auth["AuthenticationResult"]["RefreshToken"]
    refresh = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="REFRESH_TOKEN",
        AuthParameters={"REFRESH_TOKEN": refresh_token},
    )
    assert "AuthenticationResult" in refresh
    assert "AccessToken" in refresh["AuthenticationResult"]
    assert "RefreshToken" not in refresh["AuthenticationResult"]

@pytest.mark.parametrize("case", ["garbage", "access_token", "other_pool", "other_client", "deleted_user"])
@pytest.mark.parametrize("api", ["initiate_auth", "admin_initiate_auth", "get_tokens_from_refresh_token"])
def test_cognito_refresh_token_not_issued_to_client_refused(cognito_idp, api, case):
    """A refresh token this pool and client did not issue mints no tokens for another user."""
    flows = ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    pid, other_pid = (cognito_idp.create_user_pool(PoolName=f"RefreshRefused{n}")["UserPool"]["Id"] for n in "AB")
    cid, cid2, other_cid = (
        cognito_idp.create_user_pool_client(UserPoolId=p, ClientName="app", ExplicitAuthFlows=flows)
        ["UserPoolClient"]["ClientId"] for p in (pid, pid, other_pid)
    )
    for p, name in [(pid, "first"), (pid, "second"), (other_pid, "other")]:
        cognito_idp.admin_create_user(UserPoolId=p, Username=name)
        cognito_idp.admin_set_user_password(UserPoolId=p, Username=name, Password="RefreshPass1!", Permanent=True)

    def login(client_id, username):
        return cognito_idp.initiate_auth(
            ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": username, "PASSWORD": "RefreshPass1!"},
        )["AuthenticationResult"]

    tokens = login(cid, "second")
    client_id, token = {
        "garbage": (cid, "not-a-refresh-token"),
        "access_token": (cid, tokens["AccessToken"]),
        "other_pool": (cid, login(other_cid, "other")["RefreshToken"]),
        "other_client": (cid2, tokens["RefreshToken"]),
        "deleted_user": (cid, tokens["RefreshToken"]),
    }[case]
    if case == "deleted_user":
        cognito_idp.admin_delete_user(UserPoolId=pid, Username="second")
    calls = {
        "initiate_auth": lambda: cognito_idp.initiate_auth(
            ClientId=client_id, AuthFlow="REFRESH_TOKEN_AUTH", AuthParameters={"REFRESH_TOKEN": token}),
        "admin_initiate_auth": lambda: cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=client_id, AuthFlow="REFRESH_TOKEN_AUTH",
            AuthParameters={"REFRESH_TOKEN": token}),
        "get_tokens_from_refresh_token": lambda: cognito_idp.get_tokens_from_refresh_token(
            ClientId=client_id, RefreshToken=token),
    }
    with pytest.raises(ClientError) as exc:
        calls[api]()
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    assert exc.value.response["Error"]["Message"] == {
        "other_client": "Refresh Token has different Client",
        "deleted_user": "The user has been deleted for the associated refresh token",
    }.get(case, "Invalid Refresh Token")

def test_cognito_respond_to_auth_challenge_new_password(cognito_idp):
    """RespondToAuthChallenge with NEW_PASSWORD_REQUIRED confirms the user."""
    pid = cognito_idp.create_user_pool(PoolName="ChallengePool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="ChallengeApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="newpwduser")
    # Set a temp password — Permanent=False keeps FORCE_CHANGE_PASSWORD status
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="newpwduser", Password="TempPass1!", Permanent=False)
    # Initiate auth — FORCE_CHANGE_PASSWORD triggers NEW_PASSWORD_REQUIRED challenge
    auth = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "newpwduser", "PASSWORD": "TempPass1!"},
    )
    assert auth.get("ChallengeName") == "NEW_PASSWORD_REQUIRED"
    session = auth["Session"]
    result = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="NEW_PASSWORD_REQUIRED",
        Session=session,
        ChallengeResponses={"USERNAME": "newpwduser", "NEW_PASSWORD": "FinalPass1!"},
    )
    assert "AuthenticationResult" in result
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="newpwduser")
    assert user["UserStatus"] == "CONFIRMED"

def test_cognito_update_user_attributes_via_token(cognito_idp):
    """UpdateUserAttributes (self-service) updates attributes using access token."""
    pid = cognito_idp.create_user_pool(PoolName="UpdateAttrTokenPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="UpdateAttrApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="attrupdate",
        UserAttributes=[{"Name": "email", "Value": "old@example.com"}],
    )
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="attrupdate", Password="AttrPass1!", Permanent=True)
    access_token = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "attrupdate", "PASSWORD": "AttrPass1!"},
    )["AuthenticationResult"]["AccessToken"]

    cognito_idp.update_user_attributes(
        AccessToken=access_token,
        UserAttributes=[{"Name": "email", "Value": "new@example.com"}],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="attrupdate")
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs["email"] == "new@example.com"

def test_cognito_delete_user_via_token(cognito_idp):
    """DeleteUser (self-service) removes the user using access token."""
    import botocore.exceptions

    pid = cognito_idp.create_user_pool(PoolName="DeleteSelfPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="DeleteSelfApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="selfdelete")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="selfdelete", Password="DelPass1!", Permanent=True)
    access_token = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "selfdelete", "PASSWORD": "DelPass1!"},
    )["AuthenticationResult"]["AccessToken"]

    cognito_idp.delete_user(AccessToken=access_token)

    with pytest.raises(botocore.exceptions.ClientError) as exc_info:
        cognito_idp.admin_get_user(UserPoolId=pid, Username="selfdelete")
    assert exc_info.value.response["Error"]["Code"] == "UserNotFoundException"

def test_cognito_update_user_pool_client(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="UpdateClientPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="OriginalName")["UserPoolClient"]["ClientId"]
    updated = cognito_idp.update_user_pool_client(
        UserPoolId=pid,
        ClientId=cid,
        ClientName="UpdatedName",
        RefreshTokenValidity=14,
    )["UserPoolClient"]
    assert updated["ClientName"] == "UpdatedName"
    assert updated["RefreshTokenValidity"] == 14
    # Verify persisted
    desc = cognito_idp.describe_user_pool_client(UserPoolId=pid, ClientId=cid)["UserPoolClient"]
    assert desc["ClientName"] == "UpdatedName"


def test_cognito_user_pool_client_supported_identity_providers_must_exist(cognito_idp):
    """A client can only name COGNITO or an identity provider the pool has; the match is case-sensitive."""
    pid = cognito_idp.create_user_pool(PoolName="ClientIdpPool")["UserPool"]["Id"]

    with pytest.raises(ClientError) as exc_info:
        cognito_idp.create_user_pool_client(
            UserPoolId=pid, ClientName="early", SupportedIdentityProviders=["NoSuchProvider"])
    error = exc_info.value.response["Error"]
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert error["Code"] == "InvalidParameterException"
    assert error["Message"] == f"The provider NoSuchProvider does not exist for User Pool {pid}."
    assert cognito_idp.list_user_pool_clients(UserPoolId=pid, MaxResults=10)["UserPoolClients"] == []

    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
    with pytest.raises(ClientError) as exc_info:
        cognito_idp.update_user_pool_client(
            UserPoolId=pid, ClientId=cid, SupportedIdentityProviders=["COGNITO", "NoSuchProvider"])
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc_info.value.response["Error"]["Message"] == (
        f"The provider NoSuchProvider does not exist for User Pool {pid}.")
    assert cognito_idp.describe_user_pool_client(
        UserPoolId=pid, ClientId=cid)["UserPoolClient"].get("SupportedIdentityProviders", []) == []

    # With several missing names, the first one in list order is named.
    with pytest.raises(ClientError) as exc_info:
        cognito_idp.update_user_pool_client(
            UserPoolId=pid, ClientId=cid, SupportedIdentityProviders=["OtherMissing", "NoSuchProvider"])
    assert "The provider OtherMissing does not exist" in exc_info.value.response["Error"]["Message"]

    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="my-oidc", ProviderType="OIDC",
        ProviderDetails={
            "oidc_issuer": "https://idp.example.com",
            "authorize_url": "https://idp.example.com/authorize",
            "token_url": "https://idp.example.com/token",
            "client_id": "oidc-client-id",
            "client_secret": "oidc-client-secret",
            "authorize_scopes": "openid",
        },
    )
    for wrong_case in ("MY-OIDC", "cognito"):
        with pytest.raises(ClientError) as exc_info:
            cognito_idp.update_user_pool_client(
                UserPoolId=pid, ClientId=cid, SupportedIdentityProviders=[wrong_case])
        assert exc_info.value.response["Error"]["Message"] == (
            f"The provider {wrong_case} does not exist for User Pool {pid}.")

    updated = cognito_idp.update_user_pool_client(
        UserPoolId=pid, ClientId=cid, SupportedIdentityProviders=["COGNITO", "my-oidc"])["UserPoolClient"]
    assert updated["SupportedIdentityProviders"] == ["COGNITO", "my-oidc"]
    assert cognito_idp.describe_user_pool_client(
        UserPoolId=pid, ClientId=cid)["UserPoolClient"]["SupportedIdentityProviders"] == ["COGNITO", "my-oidc"]
    created = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="late", SupportedIdentityProviders=["my-oidc"])["UserPoolClient"]
    assert created["SupportedIdentityProviders"] == ["my-oidc"]


def test_cognito_admin_reset_user_password(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResetPwdPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="resetuser", UserAttributes=[{"Name": "email", "Value": "resetuser@example.com"}, {"Name": "email_verified", "Value": "true"}])
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="resetuser", Password="PassWord1!", Permanent=True)
    cognito_idp.admin_reset_user_password(UserPoolId=pid, Username="resetuser")
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="resetuser")
    assert user["UserStatus"] == "RESET_REQUIRED"

def test_cognito_admin_user_global_sign_out(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="GlobalSignOutAdminPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="AdminSignOutApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="signoutuser")
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="signoutuser", Password="SignOut1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "signoutuser", "PASSWORD": "SignOut1!"},
    )
    refresh_token = auth["AuthenticationResult"]["RefreshToken"]
    time.sleep(1.1)  # sign-out invalidates tokens issued before now (1s granularity)
    cognito_idp.admin_user_global_sign_out(UserPoolId=pid, Username="signoutuser")
    # the user's refresh tokens must be invalidated (#1395)
    with pytest.raises(cognito_idp.exceptions.NotAuthorizedException):
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
            AuthParameters={"REFRESH_TOKEN": refresh_token},
        )

def test_cognito_revoke_token(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="RevokePool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="RevokeApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="revokeuser")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="revokeuser", Password="RevokePass1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "revokeuser", "PASSWORD": "RevokePass1!"},
    )
    refresh_token = auth["AuthenticationResult"]["RefreshToken"]
    # baseline: the refresh token authenticates before revocation
    cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": refresh_token},
    )
    cognito_idp.revoke_token(Token=refresh_token, ClientId=cid)
    # after RevokeToken it must no longer mint new tokens (#1395)
    with pytest.raises(cognito_idp.exceptions.NotAuthorizedException):
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
            AuthParameters={"REFRESH_TOKEN": refresh_token},
        )


def _idp_in_process(monkeypatch, auth):
    """Run IDP actions through the dispatcher on empty stores, with the AUTH switch set."""
    import ministack.app as app_mod
    from ministack.core.responses import AccountRegionScopedDict

    mod = _cognito_module()
    monkeypatch.setattr(app_mod, "AUTH", auth)
    monkeypatch.setattr(mod, "_user_pools", AccountRegionScopedDict())
    monkeypatch.setattr(mod, "_refresh_tokens", {})
    monkeypatch.setattr(mod, "_revoked_tokens", set())

    def call(action, **data):
        status, _, body = asyncio.run(mod._dispatch_idp(action, data))
        result = json.loads(body) if body else {}
        if status != 200:
            return result["__type"].split("#")[-1], result.get("message") or result["Message"]
        return result

    return mod, call


def _password_client_with_users(call, *usernames, **client_options):
    """A pool, a USER_PASSWORD_AUTH client and confirmed users; returns (pool id, client id, sign-in)."""
    pid = call("CreateUserPool", PoolName="AccessTokenPool")["UserPool"]["Id"]
    client_options.setdefault("ExplicitAuthFlows", ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="app", **client_options)["UserPoolClient"]["ClientId"]
    for name in usernames:
        call("AdminCreateUser", UserPoolId=pid, Username=name, MessageAction="SUPPRESS")
        call("AdminSetUserPassword", UserPoolId=pid, Username=name, Password="Passw0rd!", Permanent=True)

    def sign_in(name):
        return call("InitiateAuth", ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                    AuthParameters={"USERNAME": name, "PASSWORD": "Passw0rd!"})["AuthenticationResult"]

    return pid, cid, sign_in


def test_cognito_access_token_must_be_a_signed_access_token_under_auth(monkeypatch):
    _, call = _idp_in_process(monkeypatch, auth=True)
    _, _, sign_in = _password_client_with_users(call, "alice", "bob")
    alice, bob = sign_in("alice"), sign_in("bob")
    header, _, signature = alice["AccessToken"].split(".")
    for token, message in [
        ("not-a-token", "Invalid Access Token"),
        (alice["IdToken"], "Invalid Access Token"),
        (alice["RefreshToken"], "Invalid Access Token"),
        (f"{header}.{bob['AccessToken'].split('.')[1]}.{signature}", "Could not verify signature for Access Token"),
        (f"{header}.{alice['IdToken'].split('.')[1]}.{signature}", "Invalid Access Token"),
    ]:
        assert call("GetUser", AccessToken=token) == ("NotAuthorizedException", message)
    assert call("GetUser", AccessToken=alice["AccessToken"])["Username"] == "alice"


def test_cognito_access_token_without_the_admin_scope_is_refused_under_auth(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=True)
    pid, cid, sign_in = _password_client_with_users(call, "alice")
    sub = _decode_jwt_claims(sign_in("alice")["AccessToken"])["sub"]
    scoped = mod._fake_token(sub, pid, cid, "access", username="alice", scope="openid email")
    assert call("GetUser", AccessToken=scoped) == (
        "NotAuthorizedException", "Access Token does not have required scopes")
    admin = mod._fake_token(sub, pid, cid, "access", username="alice", scope="openid aws.cognito.signin.user.admin")
    assert call("GetUser", AccessToken=admin)["Username"] == "alice"


def test_cognito_sign_out_and_revoke_token_revoke_access_tokens_under_auth(monkeypatch):
    _, call = _idp_in_process(monkeypatch, auth=True)
    pid, cid, sign_in = _password_client_with_users(call, "alice", "bob")
    revoked = ("NotAuthorizedException", "Access Token has been revoked")
    a, b, other = sign_in("alice"), sign_in("alice"), sign_in("bob")
    refreshed = call("InitiateAuth", ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                     AuthParameters={"REFRESH_TOKEN": b["RefreshToken"]})["AuthenticationResult"]["AccessToken"]
    assert _decode_jwt_claims(refreshed)["origin_jti"] == _decode_jwt_claims(b["AccessToken"])["origin_jti"]
    assert _decode_jwt_claims(a["IdToken"])["origin_jti"] == _decode_jwt_claims(a["AccessToken"])["origin_jti"]

    # RevokeToken revokes the access tokens of that refresh token's session only.
    call("RevokeToken", ClientId=cid, Token=a["RefreshToken"])
    assert call("GetUser", AccessToken=a["AccessToken"]) == revoked
    assert call("GetUser", AccessToken=b["AccessToken"])["Username"] == "alice"
    assert call("GetUser", AccessToken=refreshed)["Username"] == "alice"
    call("RevokeToken", ClientId=cid, Token=b["RefreshToken"])
    assert call("GetUser", AccessToken=refreshed) == revoked

    # GlobalSignOut revokes every session of the user, for every access-token call.
    c = sign_in("alice")["AccessToken"]
    call("GlobalSignOut", AccessToken=c)
    for action, kwargs in [
        ("GetUser", {}),
        ("UpdateUserAttributes", {"UserAttributes": [{"Name": "name", "Value": "x"}]}),
        ("ChangePassword", {"PreviousPassword": "Passw0rd!", "ProposedPassword": "Passw0rd!2"}),
        ("AssociateSoftwareToken", {}),
        ("GlobalSignOut", {}),
        ("DeleteUser", {}),
    ]:
        assert call(action, AccessToken=c, **kwargs) == revoked

    d = sign_in("alice")["AccessToken"]
    assert call("GetUser", AccessToken=d)["Username"] == "alice"
    call("AdminUserGlobalSignOut", UserPoolId=pid, Username="alice")
    assert call("GetUser", AccessToken=d) == revoked
    assert call("GetUser", AccessToken=other["AccessToken"])["Username"] == "bob"


def _disable_user_pool(cognito_idp):
    """testuser and erin in a pool with a public client; returns (pool id, client id, sign-in, GetUser, refresh)."""
    client = _scoped_code_client(cognito_idp, ["openid", "aws.cognito.signin.user.admin"])
    pid, cid = client["UserPoolId"], client["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="erin", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="erin", Password="TestPass1!", Permanent=True)

    def outcome(call, **kwargs):
        try:
            return call(**kwargs)
        except ClientError as e:
            return e.response["Error"]["Code"], e.response["Error"]["Message"]

    def sign_in(username):
        return cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": username, "PASSWORD": "TestPass1!"})["AuthenticationResult"]

    def get_user(token):
        result = outcome(cognito_idp.get_user, AccessToken=token)
        return result["Username"] if isinstance(result, dict) else result

    def refresh(token):
        """REFRESH_TOKEN_AUTH, GetTokensFromRefreshToken and the token endpoint's refresh grant: "OK" or the error."""
        outcomes = [outcome(cognito_idp.initiate_auth, ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                            AuthParameters={"REFRESH_TOKEN": token}),
                    outcome(cognito_idp.get_tokens_from_refresh_token, ClientId=cid, RefreshToken=token)]
        status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
            "grant_type": "refresh_token", "client_id": cid, "refresh_token": token})
        return ["OK" if isinstance(o, dict) else o for o in outcomes] + [
            "OK" if status == 200 else json.loads(body)["error"]]

    return pid, cid, sign_in, get_user, refresh


@pytest.mark.auth_contract
def test_cognito_disable_user_revokes_tokens(auth_enabled, cognito_idp):
    pid, cid, sign_in, get_user, refresh = _disable_user_pool(cognito_idp)
    bob, erin = sign_in("testuser"), sign_in("erin")
    hosted = _code_grant_tokens(cognito_idp, cid, "openid aws.cognito.signin.user.admin")
    refreshed = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH", AuthParameters={
        "REFRESH_TOKEN": bob["RefreshToken"]})["AuthenticationResult"]["AccessToken"]
    access_tokens = (bob["AccessToken"], refreshed, hosted["access_token"])
    refresh_tokens = (bob["RefreshToken"], hosted["refresh_token"])
    assert refresh(hosted["refresh_token"]) == ["OK"] * 3

    # While disabled every token of the user is refused as disabled, refresh tokens too.
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="testuser")
    disabled = ("NotAuthorizedException", "User is disabled.")
    for token in access_tokens:
        assert get_user(token) == (disabled if auth_enabled else "testuser")
    update = {"AccessToken": bob["AccessToken"], "UserAttributes": [{"Name": "name", "Value": "Bob"}]}
    if auth_enabled:
        with pytest.raises(ClientError) as exc:
            cognito_idp.update_user_attributes(**update)
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == disabled
    else:
        cognito_idp.update_user_attributes(**update)
    for token in refresh_tokens:
        assert refresh(token) == ([disabled, disabled, "invalid_grant"] if auth_enabled else ["OK"] * 3)
    assert get_user(erin["AccessToken"]) == "erin"

    # AdminEnableUser lets the user sign in again; the sessions from before stay revoked.
    cognito_idp.admin_enable_user(UserPoolId=pid, Username="testuser")
    revoked = ("NotAuthorizedException", "Access Token has been revoked")
    for token in access_tokens:
        assert get_user(token) == (revoked if auth_enabled else "testuser")
    refresh_revoked = ("NotAuthorizedException", "Refresh Token has been revoked")
    for token in refresh_tokens:
        assert refresh(token) == ([refresh_revoked, refresh_revoked, "invalid_grant"] if auth_enabled else ["OK"] * 3)
    later = sign_in("testuser")
    assert get_user(later["AccessToken"]) == "testuser"
    assert refresh(later["RefreshToken"]) == ["OK"] * 3


@pytest.mark.auth_contract
def test_cognito_deleted_user_access_token(auth_enabled, cognito_idp):
    pid, _, sign_in, get_user, _ = _disable_user_pool(cognito_idp)
    old = sign_in("erin")["AccessToken"]
    cognito_idp.admin_delete_user(UserPoolId=pid, Username="erin")
    invalid = ("NotAuthorizedException", "Invalid access token.")
    assert get_user(old) == (("UserNotFoundException", "User does not exist.") if auth_enabled else invalid)
    cognito_idp.admin_create_user(UserPoolId=pid, Username="erin", MessageAction="SUPPRESS")
    # The same username belongs to another user now.
    assert get_user(old) == invalid


def test_cognito_expired_access_token_refused_under_auth(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=True)
    _, cid, sign_in = _password_client_with_users(
        call, "alice", AccessTokenValidity=5, TokenValidityUnits={"AccessToken": "minutes"})
    issued = time.time() - 301
    with monkeypatch.context() as m:
        m.setattr(mod.time, "time", lambda: issued)
        expired, revoked = sign_in("alice"), sign_in("alice")
    call("RevokeToken", ClientId=cid, Token=revoked["RefreshToken"])
    message = ("NotAuthorizedException", "Access Token has expired")
    assert call("GetUser", AccessToken=expired["AccessToken"]) == message
    assert call("GlobalSignOut", AccessToken=expired["AccessToken"]) == message
    assert call("GetUser", AccessToken=revoked["AccessToken"]) == message
    refreshed = call("InitiateAuth", ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                     AuthParameters={"REFRESH_TOKEN": expired["RefreshToken"]})["AuthenticationResult"]
    assert call("GetUser", AccessToken=refreshed["AccessToken"])["Username"] == "alice"


def test_cognito_access_tokens_not_checked_without_auth(monkeypatch):
    _, call = _idp_in_process(monkeypatch, auth=False)
    _, cid, sign_in = _password_client_with_users(call, "alice", "bob")
    alice, bob = sign_in("alice"), sign_in("bob")
    header, _, signature = alice["AccessToken"].split(".")
    call("RevokeToken", ClientId=cid, Token=alice["RefreshToken"])
    for token in (alice["AccessToken"], alice["IdToken"], f"{header}.{bob['AccessToken'].split('.')[1]}.{signature}"):
        assert "Username" in call("GetUser", AccessToken=token)


def test_cognito_token_lifetimes_follow_client_validity(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="TokenValidityPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="alice", Password="Passw0rd!", Permanent=True)
    flows = ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    for settings, access, id_token in [
        ({}, 3600, 3600),
        ({"AccessTokenValidity": 2, "IdTokenValidity": 3}, 7200, 10800),
        ({"AccessTokenValidity": 5, "IdTokenValidity": 90,
          "TokenValidityUnits": {"AccessToken": "minutes", "IdToken": "minutes"}}, 300, 5400),
        ({"AccessTokenValidity": 1, "IdTokenValidity": 3600,
          "TokenValidityUnits": {"AccessToken": "days", "IdToken": "seconds"}}, 86400, 3600),
    ]:
        client = cognito_idp.create_user_pool_client(
            UserPoolId=pid, ClientName="app", ExplicitAuthFlows=flows, **settings)["UserPoolClient"]
        described = cognito_idp.describe_user_pool_client(
            UserPoolId=pid, ClientId=client["ClientId"])["UserPoolClient"]
        assert described.get("AccessTokenValidity") == settings.get("AccessTokenValidity")
        assert described.get("IdTokenValidity") == settings.get("IdTokenValidity")
        result = cognito_idp.initiate_auth(
            ClientId=client["ClientId"], AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "alice", "PASSWORD": "Passw0rd!"})["AuthenticationResult"]
        refreshed = cognito_idp.initiate_auth(
            ClientId=client["ClientId"], AuthFlow="REFRESH_TOKEN_AUTH",
            AuthParameters={"REFRESH_TOKEN": result["RefreshToken"]})["AuthenticationResult"]
        for tokens in (result, refreshed):
            access_claims = _decode_jwt_claims(tokens["AccessToken"])
            id_claims = _decode_jwt_claims(tokens["IdToken"])
            assert tokens["ExpiresIn"] == access_claims["exp"] - access_claims["iat"] == access
            assert id_claims["exp"] - id_claims["iat"] == id_token
        refresh_claims = _decode_jwt_claims(result["RefreshToken"])
        assert refresh_claims["exp"] - refresh_claims["iat"] == 30 * 86400


def test_cognito_restore_drops_the_old_default_token_validity():
    """State saved before validities were honoured stored 60 for unset ones; a 60 with a unit stays."""
    from ministack.core.responses import AccountRegionScopedDict

    mod = _cognito_module()
    account, region, pid = "111111111111", "eu-central-1", "eu-central-1_old"
    clients = {
        "unset": {"AccessTokenValidity": 60, "IdTokenValidity": 60, "TokenValidityUnits": {}},
        "minutes": {"AccessTokenValidity": 60, "IdTokenValidity": 60,
                    "TokenValidityUnits": {"AccessToken": "minutes", "IdToken": "minutes"}},
        "set": {"AccessTokenValidity": 2, "IdTokenValidity": 3, "TokenValidityUnits": {}},
    }
    saved = AccountRegionScopedDict()
    saved.set_scoped(account, region, pid, {"Id": pid, "_clients": clients})
    try:
        mod.reset()
        mod.load_persisted_state({"user_pools": saved})
        restored = mod._user_pools.get_scoped(account, region, pid)["_clients"]
        assert {cid: (c["AccessTokenValidity"], c["IdTokenValidity"]) for cid, c in restored.items()} == {
            "unset": (None, None), "minutes": (60, 60), "set": (2, 3)}
    finally:
        mod.reset()


def test_cognito_user_pool_tier_survives_restore():
    """A stored tier round-trips; a pool saved before UserPoolTier describes the CreateUserPool default."""
    from ministack.core.responses import AccountRegionScopedDict

    mod = _cognito_module()
    account, region = "111111111111", "eu-central-1"
    saved = AccountRegionScopedDict()
    saved.set_scoped(account, region, f"{region}_lite", {"Id": f"{region}_lite", "UserPoolTier": "LITE"})
    saved.set_scoped(account, region, f"{region}_old", {"Id": f"{region}_old"})
    saved.set_scoped(account, region, f"{region}_oldaudit",
                     {"Id": f"{region}_oldaudit", "UserPoolAddOns": {"AdvancedSecurityMode": "AUDIT"}})
    try:
        mod.reset()
        mod.load_persisted_state({"user_pools": saved})
        state = mod.get_state()
        mod.reset()
        mod.load_persisted_state(state)
        assert {
            pid: mod._pool_out(mod._user_pools.get_scoped(account, region, f"{region}_{pid}"))["UserPoolTier"]
            for pid in ("lite", "old", "oldaudit")
        } == {"lite": "LITE", "old": "ESSENTIALS", "oldaudit": "PLUS"}
    finally:
        mod.reset()


def test_cognito_describe_identity(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="DescribeIdPool",
        AllowUnauthenticatedIdentities=True,
    )
    iid = resp["IdentityPoolId"]
    identity_id = cognito_identity.get_id(IdentityPoolId=iid, AccountId="000000000000")["IdentityId"]
    desc = cognito_identity.describe_identity(IdentityId=identity_id)
    assert desc["IdentityId"] == identity_id

def test_cognito_merge_developer_identities(cognito_identity):
    resp = cognito_identity.create_identity_pool(
        IdentityPoolName="MergePool",
        AllowUnauthenticatedIdentities=True,
        DeveloperProviderName="login.myapp",
    )
    iid = resp["IdentityPoolId"]
    result = cognito_identity.merge_developer_identities(
        SourceUserIdentifier="user-a",
        DestinationUserIdentifier="user-b",
        DeveloperProviderName="login.myapp",
        IdentityPoolId=iid,
    )
    assert "IdentityId" in result

def test_cognito_credentials_secret_access_key(cognito_identity):
    """GetCredentialsForIdentity must return SecretKey (boto3 wire name)."""
    iid = cognito_identity.create_identity_pool(
        IdentityPoolName="qa-creds-pool",
        AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    identity_id = cognito_identity.get_id(IdentityPoolId=iid, AccountId="000000000000")["IdentityId"]
    creds = cognito_identity.get_credentials_for_identity(IdentityId=identity_id)
    c = creds["Credentials"]
    assert "SecretKey" in c
    assert c["AccessKeyId"].startswith("ASIA")
    assert "SessionToken" in c
    assert c["Expiration"] is not None

def test_cognito_change_password_actually_changes(cognito_idp):
    """ChangePassword must update the stored password so old one stops working."""
    pid = cognito_idp.create_user_pool(PoolName="qa-changepwd")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-changepwd-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="qa-cpwd-user")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="qa-cpwd-user", Password="OldPwd1!", Permanent=True)
    token = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "qa-cpwd-user", "PASSWORD": "OldPwd1!"},
    )["AuthenticationResult"]["AccessToken"]
    cognito_idp.change_password(AccessToken=token, PreviousPassword="OldPwd1!", ProposedPassword="NewPwd2!")
    auth2 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "qa-cpwd-user", "PASSWORD": "NewPwd2!"},
    )
    assert "AuthenticationResult" in auth2
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid,
            ClientId=cid,
            AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "qa-cpwd-user", "PASSWORD": "OldPwd1!"},
        )
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

def test_cognito_change_password_rejects_wrong_previous_password(cognito_idp):
    """ChangePassword with a wrong or missing PreviousPassword fails and keeps the old password."""
    pid = cognito_idp.create_user_pool(PoolName="qa-changepwd-wrong")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-changepwd-wrong-app",
        ExplicitAuthFlows=["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="qa-wrong-user", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="qa-wrong-user", Password="OldPwd1!", Permanent=True)

    def sign_in(password):
        return cognito_idp.admin_initiate_auth(
            UserPoolId=pid,
            ClientId=cid,
            AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "qa-wrong-user", "PASSWORD": password},
        )

    token = sign_in("OldPwd1!")["AuthenticationResult"]["AccessToken"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.change_password(AccessToken=token, PreviousPassword="WrongPwd1!", ProposedPassword="NewPwd2!")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    assert exc.value.response["Error"]["Message"] == "Incorrect username or password."

    # The wrong PreviousPassword is reported before a ProposedPassword that breaks the policy.
    with pytest.raises(ClientError) as exc:
        cognito_idp.change_password(AccessToken=token, PreviousPassword="WrongPwd1!", ProposedPassword="short")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

    with pytest.raises(ClientError) as exc:
        cognito_idp.change_password(AccessToken=token, ProposedPassword="NewPwd2!")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "Missing required parameter OldPassword"

    assert "AuthenticationResult" in sign_in("OldPwd1!")
    with pytest.raises(ClientError) as exc:
        sign_in("NewPwd2!")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

def test_cognito_refresh_token_returns_correct_user(cognito_idp):
    """REFRESH_TOKEN_AUTH must return tokens for the refreshing user, not users[0]."""
    pid = cognito_idp.create_user_pool(PoolName="qa-refresh-pool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-refresh-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    for name, pw in [("qa-first", "FirstPass1!"), ("qa-second", "SecondPass1!")]:
        cognito_idp.admin_create_user(UserPoolId=pid, Username=name)
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username=name, Password=pw, Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "qa-second", "PASSWORD": "SecondPass1!"},
    )
    refresh_token = auth["AuthenticationResult"]["RefreshToken"]
    refresh = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": refresh_token},
    )
    new_token = refresh["AuthenticationResult"]["AccessToken"]
    user = cognito_idp.get_user(AccessToken=new_token)
    assert user["Username"] == "qa-second", "Refresh must return tokens for qa-second not qa-first"

def test_cognito_signup_unconfirmed_with_auto_verify(cognito_idp):
    """SignUp with AutoVerifiedAttributes must return UserConfirmed=False."""
    pid = cognito_idp.create_user_pool(PoolName="qa-autoverify", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="qa-autoverify-app")["UserPoolClient"][
        "ClientId"
    ]
    resp = cognito_idp.sign_up(
        ClientId=cid,
        Username="qa-signup-user",
        Password="SignUp1!",
        UserAttributes=[{"Name": "email", "Value": "qa@example.com"}],
    )
    assert resp["UserConfirmed"] is False
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="qa-signup-user")
    assert user["UserStatus"] == "UNCONFIRMED"

def test_cognito_disabled_user_auth_fails(cognito_idp):
    """Disabled user must get NotAuthorizedException."""
    pid = cognito_idp.create_user_pool(PoolName="qa-disabled-pool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-disabled-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="qa-disabled")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="qa-disabled", Password="DisableP1!", Permanent=True)
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="qa-disabled")
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_initiate_auth(
            UserPoolId=pid,
            ClientId=cid,
            AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "qa-disabled", "PASSWORD": "DisableP1!"},
        )
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

def test_cognito_list_users_in_group(cognito_idp):
    """ListUsersInGroup must return members added via AdminAddUserToGroup."""
    pid = cognito_idp.create_user_pool(PoolName="qa-group-members")["UserPool"]["Id"]
    cognito_idp.create_group(UserPoolId=pid, GroupName="qa-grp")
    for u in ["qa-u1", "qa-u2", "qa-u3"]:
        cognito_idp.admin_create_user(UserPoolId=pid, Username=u)
        cognito_idp.admin_add_user_to_group(UserPoolId=pid, Username=u, GroupName="qa-grp")
    members = cognito_idp.list_users_in_group(UserPoolId=pid, GroupName="qa-grp")["Users"]
    names = {u["Username"] for u in members}
    assert {"qa-u1", "qa-u2", "qa-u3"} == names

def test_cognito_duplicate_username_error(cognito_idp):
    """AdminCreateUser with duplicate username must raise UsernameExistsException."""
    pid = cognito_idp.create_user_pool(PoolName="qa-dup-user")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="qa-dup")
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_create_user(UserPoolId=pid, Username="qa-dup")
    assert exc.value.response["Error"]["Code"] == "UsernameExistsException"

def test_cognito_client_secret_generated(cognito_idp):
    """CreateUserPoolClient with GenerateSecret=True must return a ClientSecret."""
    pid = cognito_idp.create_user_pool(PoolName="qa-secret-client")["UserPool"]["Id"]
    client = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="qa-secret-app", GenerateSecret=True)[
        "UserPoolClient"
    ]
    assert "ClientSecret" in client
    assert len(client["ClientSecret"]) > 20

def test_cognito_force_change_password_challenge(cognito_idp):
    """AdminCreateUser with TemporaryPassword triggers NEW_PASSWORD_REQUIRED challenge."""
    pid = cognito_idp.create_user_pool(PoolName="qa-force-change")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-force-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="qa-force-user",
        TemporaryPassword="TempPwd1!",
    )
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "qa-force-user", "PASSWORD": "TempPwd1!"},
    )
    assert auth.get("ChallengeName") == "NEW_PASSWORD_REQUIRED"
    assert "Session" in auth

def _totp_code(secret_b32: str) -> str:
    """RFC 6238 code for the secret AssociateSoftwareToken returned —
    HMAC-SHA1, 30-second step, 6 digits."""
    import hashlib
    import hmac
    import struct

    key = base64.b32decode(secret_b32 + "=" * (-len(secret_b32) % 8), casefold=True)
    mac = hmac.new(key, struct.pack(">Q", int(time.time() // 30)), hashlib.sha1).digest()
    offset = mac[-1] & 0x0F
    return f"{(struct.unpack('>I', mac[offset:offset + 4])[0] & 0x7FFFFFFF) % 10**6:06d}"


def test_cognito_totp_full_flow(cognito_idp):
    """Full TOTP MFA flow: SetUserPoolMfaConfig ON → InitiateAuth returns MFA_SETUP →
    AssociateSoftwareToken / VerifySoftwareToken on its session → SOFTWARE_TOKEN_MFA challenge →
    RespondToAuthChallenge with any code returns tokens."""
    pid = cognito_idp.create_user_pool(PoolName="qa-totp-full")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-totp-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]

    # Enable TOTP MFA on the pool
    cognito_idp.set_user_pool_mfa_config(
        UserPoolId=pid,
        SoftwareTokenMfaConfiguration={"Enabled": True},
        MfaConfiguration="ON",
    )
    cfg = cognito_idp.get_user_pool_mfa_config(UserPoolId=pid)
    assert cfg["MfaConfiguration"] == "ON"
    assert cfg["SoftwareTokenMfaConfiguration"]["Enabled"] is True

    # Create and confirm user
    cognito_idp.admin_create_user(UserPoolId=pid, Username="totp-user", TemporaryPassword="TmpPass1!")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="totp-user", Password="PermPass1!", Permanent=True)

    # Pool ON with no enrolment: AWS answers MFA_SETUP, and enrolment runs on its session (no access token yet).
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "totp-user", "PASSWORD": "PermPass1!"},
    )
    assert auth["ChallengeName"] == "MFA_SETUP" and "AuthenticationResult" not in auth
    assert auth["ChallengeParameters"]["MFAS_CAN_SETUP"] == '["SOFTWARE_TOKEN_MFA"]'

    # Answering MFA_SETUP before enrolling gives no tokens.
    again = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid, ChallengeName="MFA_SETUP", Session=auth["Session"],
        ChallengeResponses={"USERNAME": "totp-user"})
    assert again["ChallengeName"] == "MFA_SETUP" and "AuthenticationResult" not in again

    assoc = cognito_idp.associate_software_token(Session=again["Session"])
    assert "SecretCode" in assoc
    assert len(assoc["SecretCode"]) > 0

    # A wrong code is refused — that refusal is what an MFA test exists for.
    with pytest.raises(ClientError) as exc:
        cognito_idp.verify_software_token(Session=assoc["Session"], UserCode="000000")
    assert exc.value.response["Error"]["Code"] == "EnableSoftwareTokenMFAException"

    verify = cognito_idp.verify_software_token(
        Session=assoc["Session"], UserCode=_totp_code(assoc["SecretCode"]))
    assert verify["Status"] == "SUCCESS"

    # MFA_SETUP answered with VerifySoftwareToken's session: AWS then asks for a code.
    setup = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid, ChallengeName="MFA_SETUP", Session=verify["Session"],
        ChallengeResponses={"USERNAME": "totp-user", "SESSION": verify["Session"]})
    assert setup["ChallengeName"] == "SOFTWARE_TOKEN_MFA"

    # Now auth should return SOFTWARE_TOKEN_MFA challenge
    auth2 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "totp-user", "PASSWORD": "PermPass1!"},
    )
    assert auth2.get("ChallengeName") == "SOFTWARE_TOKEN_MFA"
    assert "Session" in auth2

    # A wrong challenge code is refused with CodeMismatchException.
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_respond_to_auth_challenge(
            UserPoolId=pid,
            ClientId=cid,
            ChallengeName="SOFTWARE_TOKEN_MFA",
            ChallengeResponses={"USERNAME": "totp-user", "SOFTWARE_TOKEN_MFA_CODE": "000000"},
        )
    assert exc.value.response["Error"]["Code"] == "CodeMismatchException"

    # The correct code, derived from the enrolled secret, gets tokens.
    result = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid,
        ClientId=cid,
        ChallengeName="SOFTWARE_TOKEN_MFA",
        ChallengeResponses={"USERNAME": "totp-user",
                            "SOFTWARE_TOKEN_MFA_CODE": _totp_code(assoc["SecretCode"])},
    )
    assert "AuthenticationResult" in result
    assert "AccessToken" in result["AuthenticationResult"]

def test_cognito_totp_optional_mfa(cognito_idp):
    """OPTIONAL MFA: users without TOTP enrolled go straight to tokens;
    users with TOTP enrolled get the challenge."""
    pid = cognito_idp.create_user_pool(PoolName="qa-totp-optional")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-totp-opt-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]

    cognito_idp.set_user_pool_mfa_config(
        UserPoolId=pid,
        SoftwareTokenMfaConfiguration={"Enabled": True},
        MfaConfiguration="OPTIONAL",
    )

    # User without MFA enrolled
    cognito_idp.admin_create_user(UserPoolId=pid, Username="no-mfa-user", TemporaryPassword="TmpPass1!")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="no-mfa-user", Password="PermPass1!", Permanent=True)
    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "no-mfa-user", "PASSWORD": "PermPass1!"},
    )
    assert "AuthenticationResult" in auth  # no challenge — not enrolled

    # User with MFA enrolled via AdminSetUserMFAPreference
    cognito_idp.admin_create_user(UserPoolId=pid, Username="mfa-user", TemporaryPassword="TmpPass1!")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="mfa-user", Password="PermPass1!", Permanent=True)
    cognito_idp.admin_set_user_mfa_preference(
        UserPoolId=pid,
        Username="mfa-user",
        SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True},
    )
    auth2 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "mfa-user", "PASSWORD": "PermPass1!"},
    )
    assert auth2.get("ChallengeName") == "SOFTWARE_TOKEN_MFA"

def test_cognito_admin_get_user_mfa_fields(cognito_idp):
    """AdminGetUser returns correct UserMFASettingList and PreferredMfaSetting."""
    pid = cognito_idp.create_user_pool(PoolName="qa-totp-getuser")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="mfa-check-user", TemporaryPassword="TmpPass1!")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="mfa-check-user", Password="PermPass1!", Permanent=True)

    # Before enrollment
    u = cognito_idp.admin_get_user(UserPoolId=pid, Username="mfa-check-user")
    assert u["UserMFASettingList"] == []
    assert u["PreferredMfaSetting"] == ""

    # After enrollment
    cognito_idp.admin_set_user_mfa_preference(
        UserPoolId=pid,
        Username="mfa-check-user",
        SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True},
    )
    u2 = cognito_idp.admin_get_user(UserPoolId=pid, Username="mfa-check-user")
    assert "SOFTWARE_TOKEN_MFA" in u2["UserMFASettingList"]
    assert u2["PreferredMfaSetting"] == "SOFTWARE_TOKEN_MFA"

def test_cognito_set_user_mfa_preference_via_token(cognito_idp):
    """SetUserMFAPreference (public, uses AccessToken) enrolls TOTP on the user."""
    pid = cognito_idp.create_user_pool(PoolName="qa-totp-selfenroll")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="qa-totp-self-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="self-enroll", TemporaryPassword="TmpPass1!")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="self-enroll", Password="PermPass1!", Permanent=True)

    auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pid,
        ClientId=cid,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "self-enroll", "PASSWORD": "PermPass1!"},
    )
    access_token = auth["AuthenticationResult"]["AccessToken"]

    cognito_idp.set_user_mfa_preference(
        AccessToken=access_token,
        SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True},
    )

    u = cognito_idp.admin_get_user(UserPoolId=pid, Username="self-enroll")
    assert "SOFTWARE_TOKEN_MFA" in u["UserMFASettingList"]
    assert u["PreferredMfaSetting"] == "SOFTWARE_TOKEN_MFA"

def test_cognito_jwks_endpoint():
    """/.well-known/jwks.json returns valid JWK set."""
    import json as _json
    import urllib.request

    from conftest import make_client
    cognito = make_client("cognito-idp")
    pool = cognito.create_user_pool(PoolName="jwks-pool")["UserPool"]
    pool_id = pool["Id"]
    req = urllib.request.Request(
        f"{ENDPOINT}/{pool_id}/.well-known/jwks.json",
    )
    with urllib.request.urlopen(req) as r:
        data = _json.loads(r.read())
    assert "keys" in data
    assert len(data["keys"]) >= 1
    assert data["keys"][0]["kty"] == "RSA"
    assert data["keys"][0]["alg"] == "RS256"


def _cognito_key_fingerprint_loader(state_dir, *, block_fcntl=False):
    import subprocess
    import sys
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["STATE_DIR"] = str(state_dir)
    env["PYTHONPATH"] = (
        f"{repo_root}{os.pathsep}{env['PYTHONPATH']}"
        if env.get("PYTHONPATH")
        else str(repo_root)
    )
    fcntl_blocker = (
        "import importlib.abc\n"
        "import sys\n"
        "sys.modules.pop('fcntl', None)\n"
        "class _BlockFcntl(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, fullname, path=None, target=None):\n"
        "        if fullname == 'fcntl':\n"
        "            raise ImportError('blocked fcntl')\n"
        "        return None\n"
        "sys.meta_path.insert(0, _BlockFcntl())\n"
    ) if block_fcntl else ""
    script = (
        fcntl_blocker +
        "import hashlib; "
        "from cryptography.hazmat.primitives import serialization; "
        "import ministack.services.cognito as c; "
        "pem = c._RSA_PRIVATE_KEY.private_bytes("
        "encoding=serialization.Encoding.PEM, "
        "format=serialization.PrivateFormat.PKCS8, "
        "encryption_algorithm=serialization.NoEncryption()); "
        "print(hashlib.sha256(pem).hexdigest())"
    )

    def _load_key_fingerprint(_idx):
        return subprocess.check_output(
            [sys.executable, "-c", script],
            env=env,
            text=True,
            timeout=10,
        ).strip()

    return _load_key_fingerprint


def _load_concurrent_cognito_key_fingerprints(state_dir, workers=8):
    import concurrent.futures

    _load_key_fingerprint = _cognito_key_fingerprint_loader(state_dir)
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        return list(executor.map(_load_key_fingerprint, range(workers)))


def test_cognito_rsa_key_creation_is_process_safe(tmp_path):
    """Concurrent server/test-worker imports must converge on one JWKS key."""
    fingerprints = _load_concurrent_cognito_key_fingerprints(tmp_path)

    assert len(set(fingerprints)) == 1
    assert (tmp_path / "cognito-rsa-key.pem").exists()


def test_cognito_rsa_key_corruption_repair_is_process_safe(tmp_path):
    """Concurrent imports must converge after replacing an unreadable JWKS key."""
    from cryptography.hazmat.primitives import serialization

    key_path = tmp_path / "cognito-rsa-key.pem"
    key_path.write_text("not a private key")

    fingerprints = _load_concurrent_cognito_key_fingerprints(tmp_path)

    assert len(set(fingerprints)) == 1
    serialization.load_pem_private_key(key_path.read_bytes(), password=None)


def test_cognito_rsa_key_stale_repair_lock_is_recovered(tmp_path):
    """A crashed repairer must not permanently block shared JWKS key recovery."""
    from cryptography.hazmat.primitives import serialization

    key_path = tmp_path / "cognito-rsa-key.pem"
    lock_path = tmp_path / "cognito-rsa-key.pem.lock"
    key_path.write_text("not a private key")
    lock_path.mkdir()

    fingerprints = _load_concurrent_cognito_key_fingerprints(tmp_path)

    assert len(set(fingerprints)) == 1
    assert lock_path.is_file()
    serialization.load_pem_private_key(key_path.read_bytes(), password=None)


def test_cognito_rsa_key_repair_waits_for_live_file_lock(tmp_path):
    """Concurrent importers must wait for a live repair lock, not steal it."""
    import concurrent.futures
    import fcntl

    from cryptography.hazmat.primitives import serialization

    key_path = tmp_path / "cognito-rsa-key.pem"
    lock_path = tmp_path / "cognito-rsa-key.pem.lock"
    key_path.write_text("not a private key")
    lock_path.touch()
    _load_key_fingerprint = _cognito_key_fingerprint_loader(tmp_path)

    with open(lock_path, "a") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            futures = [executor.submit(_load_key_fingerprint, idx) for idx in range(8)]
            time.sleep(0.1)
            assert not any(future.done() for future in futures)
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
            fingerprints = [future.result(timeout=10) for future in futures]

    assert len(set(fingerprints)) == 1
    serialization.load_pem_private_key(key_path.read_bytes(), password=None)


def test_cognito_rsa_key_persists_when_fcntl_is_unavailable(tmp_path):
    """Missing fcntl must not disable RSA signing or shared key persistence."""
    loader = _cognito_key_fingerprint_loader(tmp_path, block_fcntl=True)

    first_fingerprint = loader(0)
    second_fingerprint = loader(1)

    assert first_fingerprint == second_fingerprint
    assert (tmp_path / "cognito-rsa-key.pem").exists()


def test_cognito_openid_configuration():
    """/.well-known/openid-configuration returns valid discovery document."""
    import json as _json
    import urllib.request

    from conftest import make_client
    cognito = make_client("cognito-idp")
    pool = cognito.create_user_pool(PoolName="oidc-pool")["UserPool"]
    pool_id = pool["Id"]
    req = urllib.request.Request(
        f"{ENDPOINT}/{pool_id}/.well-known/openid-configuration",
    )
    with urllib.request.urlopen(req) as r:
        data = _json.loads(r.read())
    assert "issuer" in data
    assert pool_id in data["issuer"]
    assert "jwks_uri" in data
    assert "token_endpoint" in data
    # AWS Cognito advertises both code and token grants
    assert "code" in data["response_types_supported"]
    assert "token" in data["response_types_supported"]


def test_cognito_browser_endpoints_send_cors_headers():
    """Cognito's OAuth2/OIDC endpoints must send `Access-Control-Allow-Origin`
    so browser-based OIDC clients can fetch them. Regression for the bug
    where the dispatcher in app.py returned raw response tuples for
    /.well-known/*, /oauth2/*, /login and /logout, bypassing the
    `_with_data_plane_headers` wrapper that every other data-plane response
    goes through."""
    import urllib.request

    from conftest import make_client
    cognito = make_client("cognito-idp")
    pool_id = cognito.create_user_pool(PoolName="cors-pool")["UserPool"]["Id"]

    # Public well-known endpoints — fetched cross-origin during OIDC discovery.
    for path in (
        f"/{pool_id}/.well-known/openid-configuration",
        f"/{pool_id}/.well-known/jwks.json",
    ):
        with urllib.request.urlopen(f"{ENDPOINT}{path}") as r:
            assert r.headers.get("Access-Control-Allow-Origin") == "*", (
                f"missing CORS header on {path}"
            )

    # Token endpoint — POSTed cross-origin by the OIDC client. We don't care
    # about the body (an empty form yields a 4xx) — only that the CORS header
    # is present on the response.
    req = urllib.request.Request(
        f"{ENDPOINT}/oauth2/token",
        data=b"grant_type=authorization_code",
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        resp = urllib.request.urlopen(req)
    except urllib.error.HTTPError as e:
        resp = e
    assert resp.headers.get("Access-Control-Allow-Origin") == "*", (
        "missing CORS header on /oauth2/token"
    )


# ===========================================================================
# Identity Provider CRUD
# ===========================================================================

def test_cognito_create_and_describe_identity_provider(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpCrudPool")["UserPool"]["Id"]
    resp = cognito_idp.create_identity_provider(
        UserPoolId=pid,
        ProviderName="MySAML",
        ProviderType="SAML",
        ProviderDetails={"MetadataURL": "https://idp.example.com/metadata"},
        AttributeMapping={"email": "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress"},
        IdpIdentifiers=["my-saml"],
    )
    provider = resp["IdentityProvider"]
    assert provider["ProviderName"] == "MySAML"
    assert provider["ProviderType"] == "SAML"
    assert provider["ProviderDetails"]["MetadataURL"] == "https://idp.example.com/metadata"
    assert provider["IdpIdentifiers"] == ["my-saml"]
    assert "CreationDate" in provider
    assert "LastModifiedDate" in provider

    desc = cognito_idp.describe_identity_provider(UserPoolId=pid, ProviderName="MySAML")
    assert desc["IdentityProvider"]["ProviderName"] == "MySAML"
    assert desc["IdentityProvider"]["UserPoolId"] == pid


def test_cognito_create_identity_provider_duplicate(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpDupPool")["UserPool"]["Id"]
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="Dup", ProviderType="OIDC",
        ProviderDetails={"client_id": "abc", "authorize_scopes": "openid"},
    )
    with pytest.raises(ClientError) as exc:
        cognito_idp.create_identity_provider(
            UserPoolId=pid, ProviderName="Dup", ProviderType="OIDC",
            ProviderDetails={"client_id": "abc", "authorize_scopes": "openid"},
        )
    assert "DuplicateProviderException" in str(exc.value)


def test_cognito_update_identity_provider(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpUpdatePool")["UserPool"]["Id"]
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="UpdateMe", ProviderType="SAML",
        ProviderDetails={"MetadataURL": "https://old.example.com/metadata"},
        AttributeMapping={"email": "old-claim"},
    )
    resp = cognito_idp.update_identity_provider(
        UserPoolId=pid, ProviderName="UpdateMe",
        ProviderDetails={"MetadataURL": "https://new.example.com/metadata"},
        AttributeMapping={"email": "new-claim", "name": "name-claim"},
        IdpIdentifiers=["updated-id"],
    )
    updated = resp["IdentityProvider"]
    assert updated["ProviderDetails"]["MetadataURL"] == "https://new.example.com/metadata"
    assert updated["AttributeMapping"]["email"] == "new-claim"
    assert updated["AttributeMapping"]["name"] == "name-claim"
    assert updated["IdpIdentifiers"] == ["updated-id"]


def test_cognito_delete_identity_provider(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpDeletePool")["UserPool"]["Id"]
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="DeleteMe", ProviderType="OIDC",
        ProviderDetails={"client_id": "x", "authorize_scopes": "openid"},
    )
    cognito_idp.delete_identity_provider(UserPoolId=pid, ProviderName="DeleteMe")

    with pytest.raises(ClientError) as exc:
        cognito_idp.describe_identity_provider(UserPoolId=pid, ProviderName="DeleteMe")
    assert "ResourceNotFoundException" in str(exc.value)


def test_cognito_list_identity_providers(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpListPool")["UserPool"]["Id"]
    for i in range(3):
        cognito_idp.create_identity_provider(
            UserPoolId=pid, ProviderName=f"Idp{i}", ProviderType="SAML",
            ProviderDetails={"MetadataURL": f"https://idp{i}.example.com/metadata"},
        )
    resp = cognito_idp.list_identity_providers(UserPoolId=pid, MaxResults=60)
    names = [p["ProviderName"] for p in resp["Providers"]]
    assert "Idp0" in names
    assert "Idp1" in names
    assert "Idp2" in names
    # Each entry should have the summary fields
    for p in resp["Providers"]:
        assert "ProviderType" in p
        assert "CreationDate" in p
        assert "LastModifiedDate" in p


def test_cognito_list_identity_providers_pagination(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpPagePool")["UserPool"]["Id"]
    for i in range(5):
        cognito_idp.create_identity_provider(
            UserPoolId=pid, ProviderName=f"Page{i}", ProviderType="SAML",
            ProviderDetails={"MetadataURL": f"https://page{i}.example.com/metadata"},
        )
    resp = cognito_idp.list_identity_providers(UserPoolId=pid, MaxResults=2)
    assert len(resp["Providers"]) == 2
    assert "NextToken" in resp
    resp2 = cognito_idp.list_identity_providers(UserPoolId=pid, MaxResults=2, NextToken=resp["NextToken"])
    assert len(resp2["Providers"]) == 2
    all_names = [p["ProviderName"] for p in resp["Providers"] + resp2["Providers"]]
    assert len(set(all_names)) == 4  # no duplicates across pages


def test_cognito_get_identity_provider_by_identifier(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpByIdPool")["UserPool"]["Id"]
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="ByIdProvider", ProviderType="SAML",
        ProviderDetails={"MetadataURL": "https://byid.example.com/metadata"},
        IdpIdentifiers=["find-me"],
    )
    resp = cognito_idp.get_identity_provider_by_identifier(UserPoolId=pid, IdpIdentifier="find-me")
    assert resp["IdentityProvider"]["ProviderName"] == "ByIdProvider"

    with pytest.raises(ClientError) as exc:
        cognito_idp.get_identity_provider_by_identifier(UserPoolId=pid, IdpIdentifier="not-exist")
    assert "ResourceNotFoundException" in str(exc.value)


def test_cognito_describe_nonexistent_identity_provider(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="IdpNotFoundPool")["UserPool"]["Id"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.describe_identity_provider(UserPoolId=pid, ProviderName="Ghost")
    assert "ResourceNotFoundException" in str(exc.value)


# ===========================================================================
# Federated SAML / OAuth2 flow
# ===========================================================================

class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Capture 302 redirects without following them."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, msg, headers, fp)


_no_redirect_opener = urllib.request.build_opener(_NoRedirectHandler)


def _setup_saml_pool(cognito_idp, lambda_config=None):
    """Helper: create a pool + client + SAML provider for federated tests."""
    pid = cognito_idp.create_user_pool(
        PoolName="FedPool", **({"LambdaConfig": lambda_config} if lambda_config else {}),
    )["UserPool"]["Id"]
    # A client can only name a provider the pool already has.
    cognito_idp.create_identity_provider(
        UserPoolId=pid,
        ProviderName="TestSAML",
        ProviderType="SAML",
        ProviderDetails={"IDPSSOEndpoint": "https://idp.example.com/saml/sso"},
        AttributeMapping={
            "email": "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress",
            "name": "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name",
        },
    )
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="FedApp",
        CallbackURLs=["http://localhost:3000/callback"],
        AllowedOAuthFlows=["code"],
        AllowedOAuthScopes=["openid", "email"],
        SupportedIdentityProviders=["TestSAML"],
    )["UserPoolClient"]
    return pid, client["ClientId"]


def _build_mock_saml_response(name_id, attributes=None):
    """Build a minimal SAML Response XML for testing, return base64-encoded."""
    attrs_xml = ""
    if attributes:
        attr_statements = []
        for name, value in attributes.items():
            attr_statements.append(
                f'<saml:Attribute Name="{name}">'
                f'<saml:AttributeValue>{value}</saml:AttributeValue>'
                f'</saml:Attribute>'
            )
        attrs_xml = '<saml:AttributeStatement>' + ''.join(attr_statements) + '</saml:AttributeStatement>'

    xml = (
        '<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"'
        ' xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion">'
        '<saml:Assertion>'
        '<saml:Subject>'
        f'<saml:NameID>{name_id}</saml:NameID>'
        '</saml:Subject>'
        f'{attrs_xml}'
        '</saml:Assertion>'
        '</samlp:Response>'
    )
    return base64.b64encode(xml.encode("utf-8")).decode()


def test_cognito_oauth2_authorize_saml_redirect(cognito_idp):
    """GET /oauth2/authorize should 302 to the SAML IdP with SAMLRequest."""
    pid, cid = _setup_saml_pool(cognito_idp)
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=xyz123&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect, got 200"
    except urllib.error.HTTPError as e:
        assert e.code == 302, f"Expected 302, got {e.code}"
        location = e.headers.get("Location", "")
        assert "idp.example.com" in location
        assert "SAMLRequest=" in location
        assert "RelayState=" in location


def test_cognito_oauth2_authorize_saml_metadata_file(cognito_idp):
    """MetadataFile only: SSO URL resolves from SingleSignOnService, preferring HTTP-Redirect."""
    pid, cid = _setup_saml_pool(cognito_idp)
    metadata = (
        '<?xml version="1.0"?>'
        '<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID="https://idp.example.com/e">'
        '<IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">'
        '<SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"'
        ' Location="https://post.example.com/sso"/>'
        '<SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect"'
        ' Location="https://redirect.example.com/sso"/>'
        '</IDPSSODescriptor></EntityDescriptor>'
    )
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="MetaSAML", ProviderType="SAML",
        ProviderDetails={"MetadataFile": metadata},
    )
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=MetaSAML&state=xyz123&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect, got 200"
    except urllib.error.HTTPError as e:
        assert e.code == 302, f"Expected 302, got {e.code}"
        location = e.headers.get("Location", "")
        assert location.startswith("https://redirect.example.com/sso?")
        assert "SAMLRequest=" in location


def test_cognito_oauth2_authorize_saml_metadata_file_without_redirect_binding(cognito_idp):
    pid, cid = _setup_saml_pool(cognito_idp)
    metadata = (
        '<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID="https://idp.example.com/e">'
        '<IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">'
        '<SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"'
        ' Location="https://post.example.com/sso"/>'
        '</IDPSSODescriptor></EntityDescriptor>'
    )
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="PostOnlySAML", ProviderType="SAML",
        ProviderDetails={"MetadataFile": metadata},
    )
    with pytest.raises(urllib.error.HTTPError) as exc:
        _no_redirect_opener.open(
            f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback&identity_provider=PostOnlySAML&scope=openid")
    assert exc.value.code == 400
    assert "HTTP-Redirect SingleSignOnService" in exc.value.read().decode()


def test_cognito_oauth2_authorize_invalid_client(cognito_idp):
    """GET /oauth2/authorize with unknown client_id returns 400."""
    url = f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id=nonexistent&redirect_uri=http://x&identity_provider=X"
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected error"
    except urllib.error.HTTPError as e:
        assert e.code == 400
        body = json.loads(e.read())
        assert "ResourceNotFoundException" in body.get("__type", "")


def test_cognito_saml_full_flow(cognito_idp):
    """Full SAML flow: authorize → SAML response → token exchange → user created."""
    pid, cid = _setup_saml_pool(cognito_idp)
    cognito_idp.admin_create_user(UserPoolId=pid, Username="local-first", MessageAction="SUPPRESS")

    # Step 1: GET /oauth2/authorize → extract RelayState from redirect Location
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=mystate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location", "")
    parsed_loc = urlparse(location)
    relay_state = _parse_qs(parsed_loc.query).get("RelayState", [""])[0]
    assert relay_state, "RelayState should be in redirect URL"

    # Step 2: POST /saml2/idpresponse with mock SAML assertion
    saml_resp = _build_mock_saml_response(
        name_id="john@example.com",
        attributes={
            "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress": "john@example.com",
            "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name": "John Doe",
        },
    )
    form_data = _urlencode({"SAMLResponse": saml_resp, "RelayState": relay_state}).encode()
    req2 = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse",
        data=form_data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req2)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e2:
        callback_location = e2.headers.get("Location", "")
    assert "localhost:3000/callback" in callback_location
    assert "code=" in callback_location
    assert "state=mystate" in callback_location

    # Extract authorization code
    parsed_cb = urlparse(callback_location)
    auth_code = _parse_qs(parsed_cb.query).get("code", [""])[0]
    assert auth_code, "Authorization code should be in callback URL"

    # Step 3: POST /oauth2/token with authorization_code grant
    token_data = (
        f"grant_type=authorization_code&code={auth_code}"
        f"&client_id={cid}&redirect_uri=http://localhost:3000/callback"
    ).encode()
    req3 = urllib.request.Request(
        f"{ENDPOINT}/oauth2/token",
        data=token_data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(req3) as resp:
        tokens = json.loads(resp.read())
    assert "access_token" in tokens
    assert "id_token" in tokens
    assert "refresh_token" in tokens
    assert tokens["token_type"] == "Bearer"

    # Step 3b: Verify id_token contains email claim
    id_payload_b64 = tokens["id_token"].split(".")[1]
    id_payload_b64 += "=" * (4 - len(id_payload_b64) % 4)
    id_claims = json.loads(base64.urlsafe_b64decode(id_payload_b64))
    assert id_claims.get("email") == "john@example.com", f"Missing email in id_token: {id_claims}"
    assert id_claims.get("token_use") == "id"
    assert "cognito:username" in id_claims

    # Step 4: Verify user was created via AdminGetUser
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_john@example.com")
    assert user["Username"] == "TestSAML_john@example.com"
    assert user["UserStatus"] == "EXTERNAL_PROVIDER"
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs.get("email") == "john@example.com"
    assert attrs.get("name") == "John Doe"

    # Step 5: the federated refresh token refreshes the federated user's session
    refreshed = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH", AuthParameters={"REFRESH_TOKEN": tokens["refresh_token"]},
    )["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=refreshed["AccessToken"])["Username"] == "TestSAML_john@example.com"


def test_cognito_saml_presignup_lambda_rejects_unauthorized_user(cognito_idp, lam):
    """PreSignUp_ExternalProvider trigger fails closed: an uninvited federated
    user is rejected and never persisted."""
    handler = "def handler(event, ctx):\n    raise Exception('not invited')\n"
    fn_name = "ministack-presignup-reject"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"PreSignUp": fn_arn})

    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=mystate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location", "")
    relay_state = _parse_qs(urlparse(location).query).get("RelayState", [""])[0]

    saml_resp = _build_mock_saml_response(name_id="uninvited@example.com")
    form_data = _urlencode({"SAMLResponse": saml_resp, "RelayState": relay_state}).encode()
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse", data=form_data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        assert False, "Expected 400"
    except urllib.error.HTTPError as e:
        assert e.code == 400
        body = json.loads(e.read())
        assert "UserLambdaValidationException" in body.get("__type", "")
        assert body.get("message") == "PreSignUp failed with error not invited."

    with pytest.raises(ClientError):
        cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_uninvited@example.com")


def test_cognito_saml_presignup_lambda_autoconfirms_invited_user(cognito_idp, lam):
    """PreSignUp_ExternalProvider trigger's `autoConfirmUser`/`autoVerifyEmail`
    overrides are reflected on the persisted federated user."""
    handler = (
        "def handler(event, ctx):\n"
        "    event['response']['autoConfirmUser'] = True\n"
        "    event['response']['autoVerifyEmail'] = True\n"
        "    return event\n"
    )
    fn_name = "ministack-presignup-autoconfirm"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"PreSignUp": fn_arn})

    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=mystate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location", "")
    relay_state = _parse_qs(urlparse(location).query).get("RelayState", [""])[0]

    saml_resp = _build_mock_saml_response(
        name_id="invited@example.com",
        attributes={
            "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress": "invited@example.com",
        },
    )
    form_data = _urlencode({"SAMLResponse": saml_resp, "RelayState": relay_state}).encode()
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse", data=form_data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        assert False, "Expected redirect"
    except urllib.error.HTTPError:
        pass

    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_invited@example.com")
    # A federated (external-IdP) user is always EXTERNAL_PROVIDER — autoConfirmUser
    # does not flip that status. autoVerifyEmail, however, still applies.
    assert user["UserStatus"] == "EXTERNAL_PROVIDER"
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs.get("email_verified") == "true"


def test_cognito_saml_presignup_lambda_reentrant_callback_does_not_deadlock(cognito_idp, lam):
    """A PreSignUp trigger that calls back into ministack's own Cognito Admin
    API (e.g. to look up the user as part of a federation-linking flow) must
    run off the event loop thread, so the nested HTTP callback can be served
    without queuing behind the trigger's own execution and hitting the Lambda
    timeout.
    """
    handler = (
        "import json, os, urllib.request\n"
        "def handler(event, ctx):\n"
        "    req = urllib.request.Request(\n"
        "        os.environ['AWS_ENDPOINT_URL'],\n"
        "        data=json.dumps({\n"
        "            'UserPoolId': event['userPoolId'],\n"
        "            'Username': 'marker-user',\n"
        "        }).encode(),\n"
        "        headers={\n"
        "            'Content-Type': 'application/x-amz-json-1.1',\n"
        "            'X-Amz-Target': 'AWSCognitoIdentityProviderService.AdminGetUser',\n"
        "        },\n"
        "        method='POST',\n"
        "    )\n"
        "    with urllib.request.urlopen(req, timeout=6) as resp:\n"
        "        json.loads(resp.read())\n"
        "    return event\n"
    )
    fn_name = "ministack-presignup-reentrant-callback"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
        Timeout=8,
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"PreSignUp": fn_arn})
    cognito_idp.admin_create_user(UserPoolId=pid, Username="marker-user", MessageAction="SUPPRESS")

    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=mystate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location", "")
    relay_state = _parse_qs(urlparse(location).query).get("RelayState", [""])[0]

    saml_resp = _build_mock_saml_response(name_id="reentrant@example.com")
    form_data = _urlencode({"SAMLResponse": saml_resp, "RelayState": relay_state}).encode()
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse", data=form_data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        assert e.code == 302, f"PreSignUp Lambda's own callback deadlocked or timed out: got {e.code}"

    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_reentrant@example.com")
    assert user["UserStatus"] == "EXTERNAL_PROVIDER"


# ---------------------------------------------------------------------------
# OIDC federation (external OIDC IdP — e.g. Keycloak in front of Cognito)
# ---------------------------------------------------------------------------

def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unsigned_id_token(claims: dict) -> str:
    """Build a JWS-Compact id_token with header.payload.signature.
    Signature is a dummy `notsigned` string — MiniStack doesn't verify."""
    header = _b64url(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
    payload = _b64url(json.dumps(claims).encode())
    return f"{header}.{payload}.notsigned"


def _start_fake_oidc_idp(claims):
    """Spin up a local HTTP server acting as an OIDC IdP's token endpoint.

    Returns (token_url, recorded_request, stop_fn). recorded_request is mutated
    in place when the IdP receives the token exchange POST so tests can assert
    on what MiniStack actually sent on the wire.
    """
    import http.server
    import threading

    recorded = {}

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body_bytes = self.rfile.read(length)
            recorded["path"] = self.path
            recorded["headers"] = dict(self.headers)
            recorded["body"] = body_bytes.decode("utf-8")
            recorded["form"] = {
                k: v[0] for k, v in _parse_qs(recorded["body"]).items()
            }
            payload = json.dumps({
                "access_token": "fake-access-token",
                "id_token": _unsigned_id_token(claims),
                "token_type": "Bearer",
                "expires_in": 3600,
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            # Discovery document advertising endpoints off the issuer's root,
            # as Google's does.
            if self.path != "/.well-known/openid-configuration":
                self.send_response(404)
                self.end_headers()
                return
            issuer = f"http://127.0.0.1:{self.server.server_address[1]}"
            payload = json.dumps({
                "issuer": issuer,
                "authorization_endpoint": f"{issuer}/o/oauth2/v2/auth",
                "token_endpoint": f"{issuer}/oauth2/v4/token",
                "jwks_uri": f"{issuer}/oauth2/v3/certs",
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args, **kwargs):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    token_url = f"http://127.0.0.1:{port}/token"

    def stop():
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=2)

    return token_url, recorded, stop


def _setup_oidc_pool(cognito_idp, token_url, lambda_config=None, attribute_mapping=None,
                     provider_details=None):
    pid = cognito_idp.create_user_pool(
        PoolName="OIDCFedPool", **({"LambdaConfig": lambda_config} if lambda_config else {}),
    )["UserPool"]["Id"]
    # A client can only name a provider the pool already has.
    cognito_idp.create_identity_provider(
        UserPoolId=pid,
        ProviderName="TestOIDC",
        ProviderType="OIDC",
        ProviderDetails=provider_details or {
            "oidc_issuer": "https://idp.example.com",
            "authorize_url": "https://idp.example.com/authorize",
            "token_url": token_url,
            "client_id": "oidc-client-id",
            "client_secret": "oidc-client-secret",
            "authorize_scopes": "openid email profile",
        },
        AttributeMapping=attribute_mapping or {"email": "email", "name": "name"},
    )
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="OIDCApp",
        CallbackURLs=["http://localhost:3000/callback"],
        AllowedOAuthFlows=["code"],
        AllowedOAuthScopes=["openid", "email"],
        SupportedIdentityProviders=["TestOIDC"],
    )["UserPoolClient"]
    return pid, client["ClientId"]


def _oidc_federation_redirect(client_id):
    """The response to an /oauth2/authorize request federated to TestOIDC."""
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={client_id}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestOIDC&state=appstate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
    except urllib.error.HTTPError as e:
        return e
    assert False, "Expected an HTTP error status"


def test_cognito_oidc_endpoints_from_issuer_discovery(cognito_idp):
    """With only oidc_issuer, the IdP redirect and the token exchange use the
    endpoints of the issuer's discovery document, not paths guessed from it."""
    token_url, recorded, stop = _start_fake_oidc_idp({"sub": "user-9002"})
    issuer = token_url.rsplit("/", 1)[0]
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, provider_details={
            "oidc_issuer": issuer,
            "client_id": "oidc-client-id",
            "client_secret": "oidc-client-secret",
            "authorize_scopes": "openid email profile",
        })
        redirect = _oidc_federation_redirect(cid)
        assert redirect.code == 302
        location = redirect.headers.get("Location", "")
        assert location.startswith(f"{issuer}/o/oauth2/v2/auth?")
        relay_state = _parse_qs(urlparse(location).query)["state"][0]

        try:
            _no_redirect_opener.open(
                f"{ENDPOINT}/oauth2/idpresponse?code=idp-issued-code&state={relay_state}")
            assert False, "Expected 302 back to the app"
        except urllib.error.HTTPError as e:
            assert e.code == 302
        assert recorded.get("path") == "/oauth2/v4/token"
        cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_user-9002")
    finally:
        stop()


def test_cognito_oidc_discovery_issuer_mismatch(cognito_idp):
    """A discovery document naming another issuer is refused (OpenID Connect
    Discovery 1.0 §4.3), so no redirect reaches the endpoints it advertises."""
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "ignored"})
    port = urlparse(token_url).port
    try:
        _pid, cid = _setup_oidc_pool(cognito_idp, token_url, provider_details={
            "oidc_issuer": f"http://localhost:{port}",
            "client_id": "oidc-client-id",
            "authorize_scopes": "openid email profile",
        })
        redirect = _oidc_federation_redirect(cid)
        assert redirect.code == 400
        assert "InvalidParameterException" in json.loads(redirect.read()).get("__type", "")
    finally:
        stop()


def test_cognito_oauth2_authorize_oidc_redirect(cognito_idp):
    """GET /oauth2/authorize with an OIDC identity_provider 302s to the IdP
    with redirect_uri pointing at MiniStack's /oauth2/idpresponse."""
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "ignored"})
    try:
        _pid, cid = _setup_oidc_pool(cognito_idp, token_url)
        url = (
            f"{ENDPOINT}/oauth2/authorize?"
            f"response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestOIDC&state=mystate&scope=openid"
        )
        try:
            _no_redirect_opener.open(url)
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            assert e.code == 302
            location = e.headers.get("Location", "")
        assert "idp.example.com/authorize" in location
        qs = _parse_qs(urlparse(location).query)
        assert qs["client_id"] == ["oidc-client-id"]
        # The redirect_uri MS hands to the IdP must point at MS's OIDC
        # callback, not the SAML one (regression guard for the original bug).
        assert qs["redirect_uri"] == [f"{_advertised_endpoint()}/oauth2/idpresponse"]
        assert qs["state"]  # relay key present
    finally:
        stop()


def test_cognito_oauth2_authorize_oidc_invalid_scope_redirects_to_the_callback(cognito_idp):
    """A scope the client does not allow is refused before the IdP redirect."""
    _pid, cid = _setup_oidc_pool(cognito_idp, "https://idp.example.com/token")
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestOIDC&state=mystate&scope=openid+profile"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected 302"
    except urllib.error.HTTPError as e:
        assert e.code == 302
        location = e.headers.get("Location", "")
    assert location.startswith("http://localhost:3000/callback?")
    assert _parse_qs(urlparse(location).query) == {
        "error": ["invalid_request"], "error_description": ["invalid_scope"], "state": ["mystate"],
    }


def test_cognito_oidc_full_flow(cognito_idp):
    """End-to-end OIDC federation: authorize → IdP callback → token exchange
    against fake IdP → user provisioned → app redirect with MS auth code."""
    claims = {
        "sub": "user-9001",
        "email": "alice@example.com",
        "name": "Alice External",
    }
    token_url, recorded, stop = _start_fake_oidc_idp(claims)
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url)

        # Step 1: kick off authorize, grab the relay state from the IdP redirect.
        authorize_url = (
            f"{ENDPOINT}/oauth2/authorize?"
            f"response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestOIDC&state=appstate&scope=openid"
        )
        try:
            _no_redirect_opener.open(authorize_url)
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            idp_redirect = e.headers.get("Location", "")
        relay_state = _parse_qs(urlparse(idp_redirect).query)["state"][0]

        # Step 2: simulate the OIDC IdP calling back with code+state.
        cb_url = (
            f"{ENDPOINT}/oauth2/idpresponse?"
            f"code=idp-issued-code&state={relay_state}"
        )
        try:
            _no_redirect_opener.open(cb_url)
            assert False, "Expected 302 back to the app"
        except urllib.error.HTTPError as e:
            callback_location = e.headers.get("Location", "")

        # Step 3: MS must have called the IdP's token endpoint with the right
        # grant_type / code / redirect_uri / client credentials.
        assert recorded.get("path") == "/token"
        form = recorded["form"]
        assert form["grant_type"] == "authorization_code"
        assert form["code"] == "idp-issued-code"
        assert form["redirect_uri"] == f"{_advertised_endpoint()}/oauth2/idpresponse"
        assert form["client_id"] == "oidc-client-id"
        assert form["client_secret"] == "oidc-client-secret"

        # Step 4: MS must redirect to the app callback with a MS-issued code
        # and the original app state.
        assert "localhost:3000/callback" in callback_location
        cb_qs = _parse_qs(urlparse(callback_location).query)
        assert cb_qs["state"] == ["appstate"]
        ms_code = cb_qs["code"][0]
        assert ms_code

        # Step 5: the federated user was provisioned under the OIDC provider
        # namespace, with the id_token claims mapped through AttributeMapping.
        federated_username = "TestOIDC_user-9001"
        user = cognito_idp.admin_get_user(UserPoolId=pid, Username=federated_username)
        assert user["UserStatus"] == "EXTERNAL_PROVIDER"
        attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
        assert attrs["email"] == "alice@example.com"
        assert attrs["name"] == "Alice External"
    finally:
        stop()


def test_cognito_oidc_presignup_lambda_rejects_unauthorized_user(cognito_idp, lam):
    """`/oauth2/idpresponse` also honours the PreSignUp_ExternalProvider
    trigger: a rejected federated user is never persisted."""
    handler = "def handler(event, ctx):\n    raise Exception('not invited')\n"
    fn_name = "ministack-presignup-oidc-reject"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]

    claims = {"sub": "user-uninvited", "email": "uninvited@example.com"}
    token_url, _recorded, stop = _start_fake_oidc_idp(claims)
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, lambda_config={"PreSignUp": fn_arn})

        authorize_url = (
            f"{ENDPOINT}/oauth2/authorize?"
            f"response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestOIDC&state=appstate&scope=openid"
        )
        try:
            _no_redirect_opener.open(authorize_url)
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            idp_redirect = e.headers.get("Location", "")
        relay_state = _parse_qs(urlparse(idp_redirect).query)["state"][0]

        cb_url = f"{ENDPOINT}/oauth2/idpresponse?code=idp-issued-code&state={relay_state}"
        try:
            _no_redirect_opener.open(cb_url)
            assert False, "Expected 400"
        except urllib.error.HTTPError as e:
            assert e.code == 400
            body = json.loads(e.read())
            assert "UserLambdaValidationException" in body.get("__type", "")

        with pytest.raises(ClientError):
            cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_user-uninvited")
    finally:
        stop()


def test_cognito_oidc_callback_invalid_state(cognito_idp):
    """`/oauth2/idpresponse` with an unknown state returns 400 — relay codes
    are single-use, expired, and tied to a prior /oauth2/authorize call."""
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "ignored"})
    try:
        _setup_oidc_pool(cognito_idp, token_url)
        cb_url = f"{ENDPOINT}/oauth2/idpresponse?code=x&state=nonexistent"
        try:
            _no_redirect_opener.open(cb_url)
            assert False, "Expected 400"
        except urllib.error.HTTPError as e:
            assert e.code == 400
            body = json.loads(e.read())
            assert "InvalidParameterException" in body.get("__type", "")
    finally:
        stop()


def test_cognito_oauth2_token_invalid_code():
    """POST /oauth2/token with invalid code returns 400."""
    data = b"grant_type=authorization_code&code=invalid_code&client_id=x"
    req = urllib.request.Request(
        f"{ENDPOINT}/oauth2/token",
        data=data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        urllib.request.urlopen(req)
        assert False, "Expected error"
    except urllib.error.HTTPError as e:
        assert e.code == 400
        body = json.loads(e.read())
        assert body.get("error") == "invalid_grant"


def test_cognito_federated_user_idempotent(cognito_idp):
    """Running SAML flow twice with same NameID updates user, doesn't duplicate."""
    pid, cid = _setup_saml_pool(cognito_idp)

    def _do_saml_flow(name_value):
        # Authorize
        url = (
            f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestSAML&state=s&scope=openid"
        )
        try:
            _no_redirect_opener.open(url)
        except urllib.error.HTTPError as e:
            location = e.headers.get("Location", "")
        relay = _parse_qs(urlparse(location).query).get("RelayState", [""])[0]

        # SAML response
        saml = _build_mock_saml_response(
            name_id="repeat@example.com",
            attributes={
                "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name": name_value,
            },
        )
        form = _urlencode({"SAMLResponse": saml, "RelayState": relay}).encode()
        try:
            _no_redirect_opener.open(urllib.request.Request(
                f"{ENDPOINT}/saml2/idpresponse", data=form,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            ))
        except urllib.error.HTTPError:
            pass

    _do_saml_flow("First Name")
    _do_saml_flow("Updated Name")

    # Should be one user, not two
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_repeat@example.com")
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs.get("name") == "Updated Name"

    # Count users with this username pattern
    all_users = cognito_idp.list_users(UserPoolId=pid)["Users"]
    repeat_users = [u for u in all_users if u["Username"] == "TestSAML_repeat@example.com"]
    assert len(repeat_users) == 1


def test_cognito_groups_in_auth_tokens(cognito_idp):
    """cognito:groups claim must appear in both access and ID tokens."""
    pid = cognito_idp.create_user_pool(PoolName="GroupTokenPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="GroupTokenApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]

    cognito_idp.create_group(UserPoolId=pid, GroupName="admin")
    cognito_idp.create_group(UserPoolId=pid, GroupName="readers")
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="groupuser",
        TemporaryPassword="Temp1234!", MessageAction="SUPPRESS",
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="groupuser", Password="Group1234!", Permanent=True,
    )
    cognito_idp.admin_add_user_to_group(UserPoolId=pid, Username="groupuser", GroupName="admin")
    cognito_idp.admin_add_user_to_group(UserPoolId=pid, Username="groupuser", GroupName="readers")

    auth = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "groupuser", "PASSWORD": "Group1234!"},
    )
    result = auth["AuthenticationResult"]

    def _decode_jwt_payload(token):
        payload = token.split(".")[1]
        payload += "=" * (4 - len(payload) % 4)
        return json.loads(base64.urlsafe_b64decode(payload))

    access_claims = _decode_jwt_payload(result["AccessToken"])
    assert "cognito:groups" in access_claims, "cognito:groups missing from access token"
    assert sorted(access_claims["cognito:groups"]) == ["admin", "readers"]
    assert "scope" in access_claims, "scope missing from access token"
    assert access_claims["scope"] == "aws.cognito.signin.user.admin"

    id_claims = _decode_jwt_payload(result["IdToken"])
    assert "cognito:groups" in id_claims, "cognito:groups missing from id token"
    assert sorted(id_claims["cognito:groups"]) == ["admin", "readers"]


def test_cognito_access_token_scope_no_groups(cognito_idp):
    """AccessToken includes scope claim even when user has no groups."""
    import base64
    pid = cognito_idp.create_user_pool(PoolName="ScopePool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="scope-app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="scopeuser",
        TemporaryPassword="Temp1234!", MessageAction="SUPPRESS",
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="scopeuser", Password="Scope1234!", Permanent=True,
    )
    auth = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "scopeuser", "PASSWORD": "Scope1234!"},
    )
    payload = auth["AuthenticationResult"]["AccessToken"].split(".")[1]
    payload += "=" * (4 - len(payload) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload))
    assert claims["scope"] == "aws.cognito.signin.user.admin"
    assert "cognito:groups" not in claims  # no groups = no claim


def test_cognito_admin_set_password_by_sub(cognito_idp):
    """AdminSetUserPassword works with sub UUID, not just username."""
    pid = cognito_idp.create_user_pool(PoolName="SubPassPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="subpassuser",
        UserAttributes=[{"Name": "email", "Value": "subpass@test.com"}],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="subpassuser")
    sub = next(a["Value"] for a in user["UserAttributes"] if a["Name"] == "sub")
    # Set password using sub UUID
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username=sub, Password="NewPass1234!", Permanent=True,
    )
    # Verify user still accessible
    user2 = cognito_idp.admin_get_user(UserPoolId=pid, Username=sub)
    assert user2["Username"] == "subpassuser"


def test_cognito_admin_disable_by_sub(cognito_idp):
    """AdminDisableUser works with sub UUID."""
    pid = cognito_idp.create_user_pool(PoolName="SubDisPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="subdisuser",
        UserAttributes=[{"Name": "email", "Value": "subdis@test.com"}],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="subdisuser")
    sub = next(a["Value"] for a in user["UserAttributes"] if a["Name"] == "sub")
    cognito_idp.admin_disable_user(UserPoolId=pid, Username=sub)
    user2 = cognito_idp.admin_get_user(UserPoolId=pid, Username=sub)
    assert user2["Enabled"] is False

# ========== from test_cognito_oauth2.py ==========

"""
Integration tests for Cognito OAuth2/OIDC IdP endpoints.

Tests the full OAuth2 authorization code flow including:
  /oauth2/authorize, /login, /oauth2/token, /oauth2/userInfo, /logout
"""
import base64
import hashlib
import json
import os
import secrets
import urllib.error
import urllib.parse
import urllib.request

from conftest import ENDPOINT as _CONFTEST_ENDPOINT
from conftest import make_client

ENDPOINT = _CONFTEST_ENDPOINT.rstrip("/")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _setup_pool_with_user(
    cognito_idp,
    generate_secret=True,
    force_change_password=False,
    lambda_config=None,
    explicit_auth_flows=None,
    mfa_configuration=None,
    allowed_first_auth_factors=None,
    user_email='test@example.com',
):
    """Create a user pool with a confirmed (or FORCE_CHANGE_PASSWORD) user and an
    OAuth-enabled client."""
    policies = None
    if allowed_first_auth_factors is not None:
        # Passing Policies replaces it wholesale, so keep the default
        # PasswordPolicy alongside the SignInPolicy override.
        policies = {
            "PasswordPolicy": {
                "MinimumLength": 8,
                "RequireUppercase": True,
                "RequireLowercase": True,
                "RequireNumbers": True,
                "RequireSymbols": True,
                "TemporaryPasswordValidityDays": 7,
            },
            "SignInPolicy": {"AllowedFirstAuthFactors": allowed_first_auth_factors},
        }

    pool = cognito_idp.create_user_pool(
        PoolName='OAuth2TestPool',
        **({"LambdaConfig": lambda_config} if lambda_config else {}),
        **({"MfaConfiguration": mfa_configuration} if mfa_configuration else {}),
        **({"Policies": policies} if policies else {}),
    )
    pool_id = pool['UserPool']['Id']

    client_kwargs = {
        'UserPoolId': pool_id,
        'ClientName': 'oauth2-test-client',
        'GenerateSecret': generate_secret,
        'AllowedOAuthFlows': ['code'],
        'AllowedOAuthScopes': ['openid', 'email', 'profile'],
        'AllowedOAuthFlowsUserPoolClient': True,
        'CallbackURLs': ['http://localhost:3000/callback'],
        'LogoutURLs': ['http://localhost:3000/logout'],
        'DefaultRedirectURI': 'http://localhost:3000/callback',
        'ExplicitAuthFlows': explicit_auth_flows or ['ALLOW_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
    }
    client_resp = cognito_idp.create_user_pool_client(**client_kwargs)
    client = client_resp['UserPoolClient']

    cognito_idp.admin_create_user(
        UserPoolId=pool_id,
        Username='testuser',
        TemporaryPassword='TempPass1!',
        UserAttributes=[
            {'Name': 'email', 'Value': user_email},
            {'Name': 'email_verified', 'Value': 'true'},
            {'Name': 'name', 'Value': 'Test User'},
        ],
    )
    if not force_change_password:
        cognito_idp.admin_set_user_password(
            UserPoolId=pool_id, Username='testuser', Password='TestPass1!', Permanent=True,
        )

    return pool_id, client


def _lower_headers(h):
    """Return a plain dict with all header names lowercased."""
    return {k.lower(): v for k, v in h.items()}


def _extract_np_token(html):
    """Pull the `np_token` hidden-field value out of the new-password form HTML."""
    marker = 'name="np_token" value="'
    start = html.index(marker) + len(marker)
    end = html.index('"', start)
    return html[start:end]


def _extract_ua_token(html):
    """Pull the `ua_token` hidden-field value out of a choice-based sign-in form HTML."""
    marker = 'name="ua_token" value="'
    start = html.index(marker) + len(marker)
    end = html.index('"', start)
    return html[start:end]


def _get(url, follow_redirects=True):
    """GET request, optionally not following redirects."""
    req = urllib.request.Request(url, method='GET')
    if not follow_redirects:
        opener = urllib.request.build_opener(_NoRedirectHandler)
    else:
        opener = urllib.request.build_opener()
    try:
        resp = opener.open(req, timeout=10)
        return resp.status, _lower_headers(resp.headers), resp.read()
    except urllib.error.HTTPError as e:
        return e.code, _lower_headers(e.headers), e.read()


def _post_form(url, data, headers=None, follow_redirects=True):
    """POST form-encoded data."""
    body = urllib.parse.urlencode(data).encode()
    req = urllib.request.Request(url, data=body, method='POST')
    req.add_header('Content-Type', 'application/x-www-form-urlencoded')
    if headers:
        for k, v in headers.items():
            req.add_header(k, v)
    if not follow_redirects:
        opener = urllib.request.build_opener(_NoRedirectHandler)
    else:
        opener = urllib.request.build_opener()
    try:
        resp = opener.open(req, timeout=10)
        return resp.status, _lower_headers(resp.headers), resp.read()
    except urllib.error.HTTPError as e:
        return e.code, _lower_headers(e.headers), e.read()


# ---------------------------------------------------------------------------
# Tests — /oauth2/authorize
# ---------------------------------------------------------------------------

def test_oauth2_authorize_shows_login_form():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    url = (f'{ENDPOINT}/oauth2/authorize?response_type=code'
           f'&client_id={client_id}'
           f'&redirect_uri=http://localhost:3000/callback'
           f'&scope=openid+email'
           f'&state=abc123')
    status, headers, body = _get(url)
    html = body.decode('utf-8')

    assert status == 200
    assert 'text/html' in headers.get('content-type', '')
    assert '<form' in html
    assert 'username' in html
    assert 'password' in html
    assert client_id in html


def test_oauth2_authorize_identity_provider_cognito_shows_login_form():
    # identity_provider=COGNITO names the pool's own sign-in, as Amplify signInWithRedirect sends it.
    cognito_idp = make_client('cognito-idp')
    _pool_id, client = _setup_pool_with_user(cognito_idp)
    status, _headers, body = _get(f'{ENDPOINT}/oauth2/authorize?response_type=code'
                                  f'&client_id={client["ClientId"]}'
                                  f'&redirect_uri=http://localhost:3000/callback'
                                  f'&scope=openid&identity_provider=COGNITO')
    assert status == 200
    assert '<form' in body.decode('utf-8')


def test_oauth2_authorize_invalid_client():
    url = (f'{ENDPOINT}/oauth2/authorize?response_type=code'
           f'&client_id=nonexistent'
           f'&redirect_uri=http://localhost:3000/callback')
    status, headers, body = _get(url)
    resp = json.loads(body)

    assert status == 400
    assert resp['error'] == 'invalid_client'


def test_oauth2_authorize_invalid_redirect_uri():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    url = (f'{ENDPOINT}/oauth2/authorize?response_type=code'
           f'&client_id={client_id}'
           f'&redirect_uri=http://evil.com/callback')
    status, headers, body = _get(url)
    resp = json.loads(body)

    assert status == 400
    assert resp['error'] == 'invalid_request'


def test_oauth2_authorize_unsupported_response_type():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    url = (f'{ENDPOINT}/oauth2/authorize?response_type=token'
           f'&client_id={client_id}'
           f'&redirect_uri=http://localhost:3000/callback')
    status, headers, body = _get(url)
    resp = json.loads(body)

    assert status == 400
    assert resp['error'] == 'unsupported_response_type'


# ---------------------------------------------------------------------------
# Tests — /login
# ---------------------------------------------------------------------------

def test_oauth2_login_success_redirects_with_code():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'TestPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid email',
            'state': 'mystate',
            'response_type': 'code',
        },
        follow_redirects=False,
    )

    assert status == 302
    location = headers.get('location', '')
    assert location.startswith('http://localhost:3000/callback')
    parsed = urllib.parse.urlparse(location)
    qs = urllib.parse.parse_qs(parsed.query)
    assert 'code' in qs
    assert qs['state'] == ['mystate']


def test_oauth2_login_failure_shows_error():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'WrongPass!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid',
            'state': 'xyz',
            'response_type': 'code',
        },
    )

    assert status == 200
    html = body.decode('utf-8')
    assert 'Incorrect username or password' in html


def test_oauth2_login_force_change_password_shows_new_password_form():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, force_change_password=True)
    client_id = client['ClientId']

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'TempPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid email',
            'state': 'mystate',
            'response_type': 'code',
        },
    )

    assert status == 200
    html = body.decode('utf-8')
    assert '<form' in html
    assert 'new_password' in html
    assert 'confirm_password' in html
    assert 'np_token' in html


def test_oauth2_new_password_submit_success_redirects_with_code():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, force_change_password=True)
    client_id = client['ClientId']

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'TempPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid email',
            'state': 'mystate',
            'response_type': 'code',
        },
    )
    np_token = _extract_np_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'np_token': np_token,
            'new_password': 'NewPass1!',
            'confirm_password': 'NewPass1!',
        },
        follow_redirects=False,
    )

    assert status == 302
    location = headers.get('location', '')
    assert location.startswith('http://localhost:3000/callback')
    parsed = urllib.parse.urlparse(location)
    qs = urllib.parse.parse_qs(parsed.query)
    assert 'code' in qs
    assert qs['state'] == ['mystate']

    user = cognito_idp.admin_get_user(UserPoolId=pool_id, Username='testuser')
    assert user['UserStatus'] == 'CONFIRMED'


def test_oauth2_new_password_submit_mismatch_shows_error():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, force_change_password=True)
    client_id = client['ClientId']

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'TempPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid',
            'state': 'xyz',
            'response_type': 'code',
        },
    )
    np_token = _extract_np_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'np_token': np_token,
            'new_password': 'NewPass1!',
            'confirm_password': 'Different1!',
        },
    )

    assert status == 200
    html = body.decode('utf-8')
    assert 'Passwords do not match' in html


def test_oauth2_new_password_submit_policy_violation_shows_error():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, force_change_password=True)
    client_id = client['ClientId']

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'TempPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid',
            'state': 'xyz',
            'response_type': 'code',
        },
    )
    np_token = _extract_np_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'np_token': np_token,
            'new_password': 'short',
            'confirm_password': 'short',
        },
    )

    assert status == 200
    html = body.decode('utf-8')
    assert 'did not conform with policy' in html


def test_oauth2_new_password_submit_invalid_token():
    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'np_token': 'nonexistent-token',
            'new_password': 'NewPass1!',
            'confirm_password': 'NewPass1!',
        },
    )
    resp = json.loads(body)

    assert status == 400
    assert resp['error'] == 'invalid_request'


# ---------------------------------------------------------------------------
# Tests — /login (choice-based sign-in, ALLOW_USER_AUTH)
# ---------------------------------------------------------------------------

def _authorize_url(client_id):
    return (f'{ENDPOINT}/oauth2/authorize?response_type=code'
            f'&client_id={client_id}'
            f'&redirect_uri=http://localhost:3000/callback'
            f'&scope=openid+email'
            f'&state=abc123')


def test_oauth2_authorize_without_allow_user_auth_shows_single_page_form():
    """Regression: clients that do NOT opt into ALLOW_USER_AUTH keep the
    existing single-page username+password form."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    status, headers, body = _get(_authorize_url(client_id))
    html = body.decode('utf-8')

    assert status == 200
    assert 'name="username"' in html
    assert 'name="password"' in html
    assert 'auth_flow' not in html


def test_oauth2_authorize_with_allow_user_auth_shows_username_only_form():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
    )
    client_id = client['ClientId']

    status, headers, body = _get(_authorize_url(client_id))
    html = body.decode('utf-8')

    assert status == 200
    assert 'name="username"' in html
    assert 'name="password"' not in html
    assert 'value="USER_AUTH"' in html


def test_user_auth_two_step_flow_with_mfa_off_redirects_with_code():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        mfa_configuration='OFF',
    )
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')

    # Step 1: username only.
    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid email',
        'state': 'mystate',
        'response_type': 'code',
    })
    assert status == 200
    html = body.decode('utf-8')
    # MfaConfiguration=OFF skips the challenge-selection step.
    assert 'name="challenge"' not in html
    assert 'name="password"' in html
    ua_token = _extract_ua_token(html)

    # Step 2: password.
    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {'ua_token': ua_token, 'password': 'TestPass1!'},
        follow_redirects=False,
    )
    assert status == 302
    location = headers.get('location', '')
    assert location.startswith('http://localhost:3000/callback')
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
    assert 'code' in qs
    assert qs['state'] == ['mystate']

    status, headers, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': qs['code'][0],
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status == 200
    resp = json.loads(body)
    assert 'access_token' in resp


def test_user_auth_three_step_flow_with_multiple_factors_shows_challenge_selection():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid email',
        'state': 'mystate',
        'response_type': 'code',
    })
    assert status == 200
    html = body.decode('utf-8')
    assert 'name="challenge"' in html
    assert 'value="PASSWORD"' in html
    ua_token = _extract_ua_token(html)

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'challenge': 'PASSWORD'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'name="password"' in html


def test_user_auth_unknown_username_does_not_reveal_at_step_one():
    """Step 1 must succeed regardless of whether the username exists, to avoid
    user enumeration (matches real Cognito USER_AUTH behavior)."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        mfa_configuration='OFF',
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'no-such-user',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    assert status == 200
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'password': 'whatever'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'Incorrect username or password' in html


def test_user_auth_wrong_password_shows_error_and_allows_retry():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        mfa_configuration='OFF',
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'password': 'WrongPass!'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'Incorrect username or password' in html
    retry_ua_token = _extract_ua_token(html)
    assert retry_ua_token == ua_token

    # Same ua_token can be retried with the correct password.
    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {'ua_token': ua_token, 'password': 'TestPass1!'},
        follow_redirects=False,
    )
    assert status == 302
    assert 'code' in urllib.parse.parse_qs(
        urllib.parse.urlparse(headers.get('location', '')).query)


def test_user_auth_invalid_challenge_is_rejected():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'challenge': 'WEB_AUTHN'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'Invalid authentication method' in html
    assert 'name="password"' not in html


def test_user_auth_expired_session_returns_error():
    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': 'nonexistent-token', 'password': 'x'},
    )
    resp = json.loads(body)

    assert status == 400
    assert resp['error'] == 'invalid_request'


def test_user_auth_force_change_password_reaches_new_password_form():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        force_change_password=True,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        mfa_configuration='OFF',
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'password': 'TempPass1!'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'name="new_password"' in html
    assert 'name="confirm_password"' in html
    assert 'np_token' in html


def test_user_auth_multiple_factors_shows_both_challenge_options():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    assert status == 200
    html = body.decode('utf-8')
    assert 'value="PASSWORD"' in html
    assert 'value="EMAIL_OTP"' in html


def test_user_auth_email_otp_flow_sends_email_and_signs_in():
    cognito_idp = make_client('cognito-idp')
    email = f'otp-{_uuid_mod.uuid4().hex[:8]}@example.com'
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
        user_email=email,
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid email',
        'state': 'mystate',
        'response_type': 'code',
    })
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'challenge': 'EMAIL_OTP'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'name="code"' in html
    ua_token = _extract_ua_token(html)

    msgs = _messages_to(email, 'CognitoEmailOtpMessage')
    assert len(msgs) == 1, f'expected 1 OTP email, got {len(msgs)}'

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {'ua_token': ua_token, 'code': '123456'},
        follow_redirects=False,
    )
    assert status == 302
    location = headers.get('location', '')
    assert location.startswith('http://localhost:3000/callback')
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
    assert 'code' in qs
    assert qs['state'] == ['mystate']


def test_user_auth_email_otp_wrong_code_shows_error_and_allows_retry():
    cognito_idp = make_client('cognito-idp')
    email = f'otp-{_uuid_mod.uuid4().hex[:8]}@example.com'
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
        user_email=email,
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'challenge': 'EMAIL_OTP'},
    )
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'code': '000000'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'Incorrect code' in html
    retry_ua_token = _extract_ua_token(html)
    assert retry_ua_token == ua_token

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {'ua_token': ua_token, 'code': '123456'},
        follow_redirects=False,
    )
    assert status == 302
    assert 'code' in urllib.parse.parse_qs(
        urllib.parse.urlparse(headers.get('location', '')).query)


def test_user_auth_email_otp_unknown_username_shows_same_page_but_never_succeeds():
    """EMAIL_OTP must not reveal whether the username exists: the code-entry
    page renders identically, but no code can ever succeed for it."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'no-such-user',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    ua_token = _extract_ua_token(body.decode('utf-8'))

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'challenge': 'EMAIL_OTP'},
    )
    assert status == 200
    html = body.decode('utf-8')
    assert 'name="code"' in html
    ua_token = _extract_ua_token(html)

    status, headers, body = _post_form(
        f'{ENDPOINT}/login', {'ua_token': ua_token, 'code': '123456'},
    )
    assert status == 200
    assert 'Incorrect code' in body.decode('utf-8')


def test_user_auth_mfa_on_excludes_email_otp_from_choices():
    """MfaConfiguration is the second-factor setting and is independent of
    AllowedFirstAuthFactors, except that AWS forbids OTP first factors when
    MFA is required — so EMAIL_OTP drops out and only PASSWORD remains."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        mfa_configuration='ON',
        allowed_first_auth_factors=['PASSWORD', 'EMAIL_OTP'],
    )
    client_id = client['ClientId']

    status, headers, body = _post_form(f'{ENDPOINT}/login', {
        'auth_flow': 'USER_AUTH',
        'username': 'testuser',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid',
        'state': 'xyz',
        'response_type': 'code',
    })
    assert status == 200
    html = body.decode('utf-8')
    assert 'name="challenge"' not in html
    assert 'name="password"' in html


# ---------------------------------------------------------------------------
# Tests — /oauth2/token
# ---------------------------------------------------------------------------

def _do_login_and_get_code(cognito_idp, client_id, extra_form=None):
    """Helper: submit login form, return the authorization code."""
    form = {
        'username': 'testuser',
        'password': 'TestPass1!',
        'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback',
        'scope': 'openid email',
        'state': 'test',
        'response_type': 'code',
    }
    if extra_form:
        form.update(extra_form)
    status, headers, body = _post_form(f'{ENDPOINT}/login', form, follow_redirects=False)
    assert status == 302
    location = headers.get('location', '')
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
    return qs['code'][0]


def test_oauth2_token_authorization_code():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')
    code = _do_login_and_get_code(cognito_idp, client_id)

    status, headers, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })

    assert status == 200
    resp = json.loads(body)
    assert 'access_token' in resp
    assert 'id_token' in resp
    assert 'refresh_token' in resp
    assert resp['token_type'] == 'Bearer'
    assert resp['expires_in'] == 3600


def test_oauth2_token_failed_client_auth_does_not_consume_code():
    """A token request that fails client authentication must NOT consume the
    single-use authorization code (#932). AWS rejects bad client auth without
    invalidating the code, so a client that retries — HTTP Basic first, then
    client_secret_post, as Vault/Go's oauth2 does — succeeds on the retry.
    Consuming the code on the failed first attempt turned the retry into
    invalid_grant 'Invalid or expired authorization code'."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client['ClientSecret']
    code = _do_login_and_get_code(cognito_idp, client_id)

    # First exchange fails client auth (wrong secret) -> invalid_client.
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': 'wrong-secret',
    })
    assert status == 400, body
    assert json.loads(body)['error'] == 'invalid_client'

    # The code must survive the failed attempt: retry with the correct secret
    # on the SAME code succeeds (would be invalid_grant before the fix).
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status == 200, body
    assert 'access_token' in json.loads(body)


def test_oauth2_basic_auth_does_not_url_decode_client_secret():
    """AWS Cognito compares the HTTP Basic client_id/client_secret EXACTLY as
    sent — it does NOT url-decode them. Real clients (incl. Go/Vault) base64 the
    raw "id:secret" without form-urlencoding, so a secret containing '+' or '/'
    must be matched verbatim. Decoding here would corrupt any secret containing
    '+' (→ space) and break valid client_secret_basic auth (#932)."""
    import base64 as _b64

    from ministack.services.cognito import _authenticate_client

    cid = "VxSsBWVIKMZK29W0IN6TKJN8EF"
    for secret in ("ab/cd+ef/gh", "no-specials-here"):
        basic = _b64.b64encode(f"{cid}:{secret}".encode()).decode()
        got_cid, got_secret = _authenticate_client({"authorization": f"Basic {basic}"}, {})
        assert got_cid == cid
        assert got_secret == secret, f"Basic auth must NOT decode; expected {secret!r}, got {got_secret!r}"


def test_oauth2_id_token_echoes_nonce():
    """OIDC requires the id_token to echo the nonce from the authorize request
    so clients can mitigate replay. Strict OIDC clients (oidc-client-ts,
    Auth0/MS libs) silently discard tokens that omit an expected nonce.
    Regression for the bug where the nonce was stored on the auth code but
    never propagated into the id_token."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')

    expected_nonce = 'a-nonce-the-client-sent-' + secrets.token_hex(8)
    code = _do_login_and_get_code(cognito_idp, client_id, {'nonce': expected_nonce})

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status == 200
    id_token = json.loads(body)['id_token']
    payload_b64 = id_token.split('.')[1]
    payload_b64 += '=' * (-len(payload_b64) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload_b64))
    assert claims.get('nonce') == expected_nonce


def test_oauth2_token_authorization_code_with_pkce():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    client_id = client['ClientId']

    # Generate PKCE pair
    code_verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(code_verifier.encode('ascii')).digest()
    code_challenge = base64.urlsafe_b64encode(digest).rstrip(b'=').decode('ascii')

    code = _do_login_and_get_code(cognito_idp, client_id, {
        'code_challenge': code_challenge,
        'code_challenge_method': 'S256',
    })

    status, headers, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'code_verifier': code_verifier,
    })

    assert status == 200
    resp = json.loads(body)
    assert 'access_token' in resp
    assert 'id_token' in resp


def test_oauth2_token_invalid_pkce_verifier():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    client_id = client['ClientId']

    code_verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(code_verifier.encode('ascii')).digest()
    code_challenge = base64.urlsafe_b64encode(digest).rstrip(b'=').decode('ascii')

    code = _do_login_and_get_code(cognito_idp, client_id, {
        'code_challenge': code_challenge,
        'code_challenge_method': 'S256',
    })

    status, headers, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'code_verifier': 'wrong-verifier',
    })

    assert status == 400
    resp = json.loads(body)
    assert resp['error'] == 'invalid_grant'


def test_oauth2_token_code_reuse():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')
    code = _do_login_and_get_code(cognito_idp, client_id)

    # First use — should succeed
    status1, _, body1 = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status1 == 200

    # Second use — should fail
    status2, _, body2 = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status2 == 400
    resp2 = json.loads(body2)
    assert resp2['error'] == 'invalid_grant'


def test_oauth2_token_concurrent_code_redemption_is_single_use(monkeypatch):
    """/oauth2/token runs off the event loop (run_reentrant), so two
    concurrent requests for the same authorization code can race on the
    check-then-delete of `_authorization_codes` instead of the interpreter
    serialising them for free. Exactly one may pass the consume gate; the
    other must get a clean invalid_grant — never a KeyError from an
    unguarded double-delete.

    Exercised as a direct, in-process unit test (not over HTTP): the actual
    race window between validating a code and consuming it is a handful of
    bytecodes, far too narrow to reproduce reliably by racing HTTP clients
    against the live server. A barrier inserted at `_find_pool_by_client_id`
    — the call site that immediately precedes the consume line — forces both
    threads into that window at the same instant instead of hoping.
    """
    import threading

    from ministack.services import cognito as _cognito_mod

    code = "race-test-code-" + secrets.token_hex(8)
    entry = {
        "client_id": "race-client",
        "pool_id": "nonexistent-pool",  # never resolves — only the consume gate is under test
        "redirect_uri": "",
        "scope": "",
        "username": "u",
        "nonce": "",
        "expires_at": time.time() + 300,
        "code_challenge": None,
    }
    _cognito_mod._authorization_codes[code] = entry

    barrier = threading.Barrier(2)
    original_lookup = _cognito_mod._find_pool_by_client_id

    def _synced_lookup(client_id):
        barrier.wait(timeout=5)
        return original_lookup(client_id)

    monkeypatch.setattr(_cognito_mod, "_find_pool_by_client_id", _synced_lookup)

    form = {"grant_type": "authorization_code", "code": code, "redirect_uri": "", "client_id": "race-client"}
    raw_body = _urlencode(form).encode()
    results = [None, None]

    def _redeem(i):
        try:
            results[i] = _cognito_mod._oauth2_token({}, {}, raw_body, {})
        except Exception as e:  # noqa: BLE001 — surfaced by the assertion below, not swallowed
            results[i] = e

    threads = [threading.Thread(target=_redeem, args=(i,)) for i in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert not any(isinstance(r, Exception) for r in results), (
        f"consume gate must reject the loser cleanly, never crash: {results}"
    )
    statuses = sorted(status for status, _, _ in results)
    # One thread's pop() wins and proceeds (past this test's fake pool, so it
    # surfaces as the pool-not-found path); the other must see the code
    # already gone and get a clean invalid_grant. Never two winners, never an
    # unhandled exception propagating as something other than these two.
    assert statuses == [400, 400], f"expected two clean 400s (winner + loser), got {results}"
    bodies = [json.loads(body)["error"] for _, _, body in results]
    assert sorted(bodies) == ["invalid_grant", "server_error"], (
        f"expected exactly one consumer (server_error past the gate) and one rejected "
        f"replay (invalid_grant), got {bodies}"
    )


def test_oauth2_token_refresh_token():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')
    code = _do_login_and_get_code(cognito_idp, client_id)

    # Get initial tokens
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status == 200
    tokens = json.loads(body)
    refresh_token = tokens['refresh_token']

    # Refresh
    status2, _, body2 = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'refresh_token',
        'refresh_token': refresh_token,
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status2 == 200
    resp2 = json.loads(body2)
    assert 'access_token' in resp2
    assert 'id_token' in resp2



def test_oauth2_token_refresh_token_expires_with_the_client():
    cognito_idp = make_client('cognito-idp')
    pool_id, _ = _setup_pool_with_user(cognito_idp)
    client_id = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='long-lived',
        ExplicitAuthFlows=['ALLOW_ADMIN_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        AccessTokenValidity=12, TokenValidityUnits={'AccessToken': 'hours'},
    )['UserPoolClient']['ClientId']
    refresh_token = cognito_idp.admin_initiate_auth(
        UserPoolId=pool_id, ClientId=client_id, AuthFlow='ADMIN_USER_PASSWORD_AUTH',
        AuthParameters={'USERNAME': 'testuser', 'PASSWORD': 'TestPass1!'},
    )['AuthenticationResult']['RefreshToken']

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'refresh_token', 'refresh_token': refresh_token, 'client_id': client_id})

    assert status == 200
    resp = json.loads(body)
    claims = _decode_jwt_claims(resp['access_token'])
    assert resp['expires_in'] == claims['exp'] - claims['iat'] == 43200


_RESOURCE = 'https://api.example.com/api/mcp/plugin'


def _resource_code(client_id, resource):
    """The authorization code a sign-in started with ?resource= gets, through the fields the sign-in page carries."""
    _, _, page = _get(_authorize_url(client_id) + '&' + urllib.parse.urlencode({'resource': resource}))
    carried = re.search(r'name="resource" value="([^"]*)"', page.decode('utf-8')).group(1)
    return carried, _do_login_and_get_code(None, client_id, {'resource': html.unescape(carried)})


def _resource_tokens(client_id, code, **extra):
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code', 'code': code, 'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback', **extra})
    return status, json.loads(body)


def test_oauth2_resource_binds_the_access_token_audience_on_managed_login():
    """Managed login (version 2) binds a registered RFC 8707 resource, sent to /authorize, to the access token's aud."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    client_id = client['ClientId']
    try:
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=f'res-{pool_id[-8:].lower()}', ManagedLoginVersion=2)
        cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier=_RESOURCE, Name='mcp')

        carried, code = _resource_code(client_id, _RESOURCE)
        assert carried == _RESOURCE
        status, tokens = _resource_tokens(client_id, code, resource='https://other.example.com/')
        assert status == 200
        assert _decode_jwt_claims(tokens['access_token'])['aud'] == _RESOURCE
        assert _decode_jwt_claims(tokens['id_token'])['aud'] == client_id

        status, refreshed = _post_form(f'{ENDPOINT}/oauth2/token', {
            'grant_type': 'refresh_token', 'refresh_token': tokens['refresh_token'], 'client_id': client_id})[::2]
        assert _decode_jwt_claims(json.loads(refreshed)['access_token'])['aud'] == _RESOURCE
        api = cognito_idp.get_tokens_from_refresh_token(ClientId=client_id, RefreshToken=tokens['refresh_token'])
        assert _decode_jwt_claims(api['AuthenticationResult']['AccessToken'])['aud'] == _RESOURCE

        status, tokens = _resource_tokens(client_id, _do_login_and_get_code(None, client_id), resource=_RESOURCE)
        assert 'aud' not in _decode_jwt_claims(tokens['access_token']), "a resource sent only to /oauth2/token is ignored"
        status, refreshed = _post_form(f'{ENDPOINT}/oauth2/token', {
            'grant_type': 'refresh_token', 'refresh_token': tokens['refresh_token'], 'client_id': client_id,
            'resource': _RESOURCE})[::2]
        assert 'aud' not in _decode_jwt_claims(json.loads(refreshed)['access_token'])

        for unregistered in ('https://unregistered.example.com/x', _RESOURCE + '/'):
            _, code = _resource_code(client_id, unregistered)
            assert _resource_tokens(client_id, code) == (400, {'error': 'invalid_grant'})
    finally:
        cognito_idp.delete_user_pool_domain(UserPoolId=pool_id, Domain=f'res-{pool_id[-8:].lower()}')
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_resource_follows_the_domain_the_request_names(cognito_idp):
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    client_id = client['ClientId']
    prefix = f'dom-{pool_id[-8:].lower()}'
    custom = f'{prefix}.example.com'
    try:
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=prefix, ManagedLoginVersion=1)
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=custom, ManagedLoginVersion=2,
                                            CustomDomainConfig={'CertificateArn': 'arn:aws:acm:us-east-1:000000000000:certificate/x'})
        cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier=_RESOURCE, Name='mcp')
        for host, bound in ((custom, True), (f'{prefix}.auth.us-east-1.amazoncognito.com', False)):
            req = urllib.request.Request(
                _authorize_url(client_id) + '&' + urllib.parse.urlencode({'resource': _RESOURCE}), headers={'Host': host})
            page = urllib.request.urlopen(req).read().decode('utf-8')
            carried = re.search(r'name="resource" value="([^"]*)"', page).group(1)
            assert carried == (_RESOURCE if bound else ''), host
    finally:
        for domain in (prefix, custom):
            cognito_idp.delete_user_pool_domain(UserPoolId=pool_id, Domain=domain)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_resource_through_choice_based_sign_in(cognito_idp):
    pool_id, client = _setup_pool_with_user(
        cognito_idp, generate_secret=False, explicit_auth_flows=['ALLOW_USER_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'])
    client_id = client['ClientId']
    domain = f'cb-{pool_id[-8:].lower()}'
    try:
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=domain, ManagedLoginVersion=2)
        cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier=_RESOURCE, Name='mcp')
        _, _, page = _get(_authorize_url(client_id) + '&' + urllib.parse.urlencode({'resource': _RESOURCE}))
        fields = dict(re.findall(r'<input type="hidden" name="([^"]+)" value="([^"]*)"', page.decode('utf-8')))
        assert fields['resource'] == _RESOURCE
        status, _, body = _post_form(f'{ENDPOINT}/login', {**{k: html.unescape(v) for k, v in fields.items()},
                                                          'username': 'testuser'})
        ua_token = _extract_ua_token(body.decode('utf-8'))
        status, headers, _ = _post_form(f'{ENDPOINT}/login', {'ua_token': ua_token, 'challenge': 'PASSWORD',
                                                              'password': 'TestPass1!'}, follow_redirects=False)
        code = urllib.parse.parse_qs(urllib.parse.urlparse(headers['location']).query)['code'][0]
        assert _decode_jwt_claims(_resource_tokens(client_id, code)[1]['access_token'])['aud'] == _RESOURCE
    finally:
        cognito_idp.delete_user_pool_domain(UserPoolId=pool_id, Domain=domain)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_resource_survives_the_hosted_totp_challenge(cognito_idp):
    pool_id, client_id = _totp_pool(cognito_idp)
    domain = f'mfa-{pool_id[-8:].lower()}'
    try:
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=domain, ManagedLoginVersion=2)
        cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier=_RESOURCE, Name='mcp')
        secret = _enrol_totp_by_api(cognito_idp, client_id)
        status, _, body = _post_form(f'{ENDPOINT}/login', {
            **_hosted_oauth(client_id), 'resource': _RESOURCE, 'username': 'testuser', 'password': 'TestPass1!'},
            follow_redirects=False)
        mfa_token = _hidden(body.decode(), 'mfa_token')
        status, headers, _ = _hosted_mfa(mfa_token, client_id, authentication_code=_totp_code(secret))
        code = urllib.parse.parse_qs(urllib.parse.urlparse(headers['location']).query)['code'][0]
        assert _decode_jwt_claims(_resource_tokens(client_id, code)[1]['access_token'])['aud'] == _RESOURCE
    finally:
        cognito_idp.delete_user_pool_domain(UserPoolId=pool_id, Domain=domain)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_resource_is_ignored_by_the_classic_hosted_ui():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    client_id = client['ClientId']
    try:
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=f'cls-{pool_id[-8:].lower()}', ManagedLoginVersion=1)
        cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier=_RESOURCE, Name='mcp')
        for resource in (_RESOURCE, 'https://unregistered.example.com/x'):
            carried, code = _resource_code(client_id, resource)
            assert carried == ''
            status, tokens = _resource_tokens(client_id, code)
            assert status == 200
            assert 'aud' not in _decode_jwt_claims(tokens['access_token'])
            posted = _do_login_and_get_code(None, client_id, {'resource': resource})
            assert 'aud' not in _decode_jwt_claims(_resource_tokens(client_id, posted)[1]['access_token'])
    finally:
        cognito_idp.delete_user_pool_domain(UserPoolId=pool_id, Domain=f'cls-{pool_id[-8:].lower()}')
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def _scoped_code_client(cognito_idp, scopes):
    """A pool with testuser and a code-flow client allowing *scopes* (resource servers api and zeta)."""
    pool_id, _ = _setup_pool_with_user(cognito_idp, generate_secret=False)
    for identifier, names in (('api', ('read', 'write', 'admin', *(f's{i}' for i in range(1, 9)))), ('zeta', ('x',))):
        cognito_idp.create_resource_server(
            UserPoolId=pool_id, Identifier=identifier, Name=identifier,
            Scopes=[{'ScopeName': n, 'ScopeDescription': n} for n in names],
        )
    return cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='scoped', AllowedOAuthFlows=['code'], AllowedOAuthScopes=scopes,
        AllowedOAuthFlowsUserPoolClient=True, CallbackURLs=['http://localhost:3000/callback'],
        ExplicitAuthFlows=['ALLOW_ADMIN_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
    )['UserPoolClient']


def _code_grant_tokens(cognito_idp, client_id, scope):
    code = _do_login_and_get_code(cognito_idp, client_id, {'scope': scope})
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code', 'code': code,
        'redirect_uri': 'http://localhost:3000/callback', 'client_id': client_id,
    })
    assert status == 200, body
    return json.loads(body)


_SCOPED_CLIENT_SCOPES = ['profile', 'api/read', 'openid', 'email', 'aws.cognito.signin.user.admin', 'phone',
                         'api/write']


@pytest.mark.parametrize('requested,scope', [
    ('openid email profile aws.cognito.signin.user.admin', 'aws.cognito.signin.user.admin openid profile email'),
    ('email openid', 'openid email'),
    ('phone api/write openid api/read', 'phone openid api/write api/read'),
    ('openid openid email', 'openid email'),
    ('api/read', 'api/read'),
    # No scope parameter: every scope the client allows
    ('', 'aws.cognito.signin.user.admin phone openid profile api/write email api/read'),
])
def test_oauth2_token_authorization_code_carries_granted_scopes(requested, scope):
    """The access token lists the granted scopes in AWS's order."""
    cognito_idp = make_client('cognito-idp')
    client = _scoped_code_client(cognito_idp, _SCOPED_CLIENT_SCOPES)
    tokens = _code_grant_tokens(cognito_idp, client['ClientId'], requested)
    assert _decode_jwt_claims(tokens['access_token'])['scope'] == scope


_TWELVE_SCOPES = 'openid email phone profile ' + ' '.join(f'api/s{i}' for i in range(1, 9))


@pytest.mark.parametrize('requested,scope', [
    # Scopes of one hash bucket keep the order of the request
    ('phone zeta/x api/s3', 'phone zeta/x api/s3'),
    ('api/s3 zeta/x phone', 'api/s3 zeta/x phone'),
    (_TWELVE_SCOPES, 'openid profile api/s1 api/s2 phone api/s3 api/s4 api/s5 api/s6 api/s7 api/s8 email'),
    (_TWELVE_SCOPES + ' aws.cognito.signin.user.admin',
     'aws.cognito.signin.user.admin openid profile api/s1 api/s2 phone api/s3 api/s4 api/s5 api/s6 api/s7 '
     'api/s8 email'),
    ('', 'aws.cognito.signin.user.admin openid profile api/read api/s1 api/s2 api/s3 phone zeta/x api/s4 api/s5 '
         'api/s6 api/s7 api/s8 api/write email'),
])
def test_oauth2_token_scope_order_with_many_scopes(requested, scope):
    """Many granted scopes keep AWS's order."""
    cognito_idp = make_client('cognito-idp')
    client = _scoped_code_client(cognito_idp, ['zeta/x', *(f'api/s{i}' for i in range(8, 0, -1)), 'phone', 'openid',
                                               'email', 'profile', 'aws.cognito.signin.user.admin', 'api/read',
                                               'api/write'])
    tokens = _code_grant_tokens(cognito_idp, client['ClientId'], requested)
    assert _decode_jwt_claims(tokens['access_token'])['scope'] == scope


def test_oauth2_token_authorization_code_drops_scopes_the_client_does_not_allow():
    """A scope the client does not allow is left out of the token; AWS refuses it at /oauth2/authorize."""
    cognito_idp = make_client('cognito-idp')
    client = _scoped_code_client(cognito_idp, ['email', 'openid'])
    tokens = _code_grant_tokens(cognito_idp, client['ClientId'], 'openid email profile api/read')
    assert _decode_jwt_claims(tokens['access_token'])['scope'] == 'openid email'


@pytest.mark.parametrize('scope', ['openid api/admin', 'openid bogus'])
def test_oauth2_authorize_refuses_a_scope_the_client_does_not_allow(scope):
    """AWS redirects to the callback with invalid_scope instead of showing the login page."""
    cognito_idp = make_client('cognito-idp')
    client = _scoped_code_client(cognito_idp, _SCOPED_CLIENT_SCOPES)
    query = urllib.parse.urlencode({'response_type': 'code', 'client_id': client['ClientId'],
                                    'redirect_uri': 'http://localhost:3000/callback', 'scope': scope})
    status, headers, _ = _get(f'{ENDPOINT}/oauth2/authorize?{query}', follow_redirects=False)
    assert status == 302
    location = urllib.parse.urlparse(headers['location'])
    assert location._replace(query='').geturl() == 'http://localhost:3000/callback'
    assert urllib.parse.parse_qs(location.query) == {'error': ['invalid_request'],
                                                      'error_description': ['invalid_scope']}


def test_oauth2_refreshed_tokens_keep_the_granted_scopes():
    """Both refresh paths keep the code grant's scopes; API sign-ins keep the admin scope."""
    cognito_idp = make_client('cognito-idp')
    client = _scoped_code_client(cognito_idp, _SCOPED_CLIENT_SCOPES)
    client_id = client['ClientId']
    tokens = _code_grant_tokens(cognito_idp, client_id, 'phone api/write openid api/read')

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'refresh_token', 'refresh_token': tokens['refresh_token'], 'client_id': client_id,
    })
    assert status == 200, body
    assert _decode_jwt_claims(json.loads(body)['access_token'])['scope'] == 'phone openid api/write api/read'
    refreshed = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow='REFRESH_TOKEN_AUTH',
        AuthParameters={'REFRESH_TOKEN': tokens['refresh_token']},
    )['AuthenticationResult']
    assert _decode_jwt_claims(refreshed['AccessToken'])['scope'] == 'phone openid api/write api/read'

    admin = cognito_idp.admin_initiate_auth(
        UserPoolId=client['UserPoolId'], ClientId=client_id, AuthFlow='ADMIN_USER_PASSWORD_AUTH',
        AuthParameters={'USERNAME': 'testuser', 'PASSWORD': 'TestPass1!'},
    )['AuthenticationResult']
    assert _decode_jwt_claims(admin['AccessToken'])['scope'] == 'aws.cognito.signin.user.admin'
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'refresh_token', 'refresh_token': admin['RefreshToken'], 'client_id': client_id,
    })
    assert status == 200, body
    assert _decode_jwt_claims(json.loads(body)['access_token'])['scope'] == 'aws.cognito.signin.user.admin'


def test_oauth2_token_issues_no_id_token_without_openid():
    """The token endpoint returns no id_token when openid was not granted."""
    cognito_idp = make_client('cognito-idp')
    client = _scoped_code_client(cognito_idp, _SCOPED_CLIENT_SCOPES)
    tokens = _code_grant_tokens(cognito_idp, client['ClientId'], 'api/read')
    assert sorted(tokens) == ['access_token', 'expires_in', 'refresh_token', 'token_type']

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'refresh_token', 'refresh_token': tokens['refresh_token'], 'client_id': client['ClientId'],
    })

    assert status == 200, body
    assert sorted(json.loads(body)) == ['access_token', 'expires_in', 'token_type']


def _client_credentials_client(cognito_idp, allowed_scopes=None, identifier='api'):
    pool_id = cognito_idp.create_user_pool(PoolName=f'm2m-{_uuid_mod.uuid4().hex[:8]}')['UserPool']['Id']
    cognito_idp.create_resource_server(
        UserPoolId=pool_id, Identifier=identifier, Name='api',
        Scopes=[{'ScopeName': name, 'ScopeDescription': name} for name in ('read', 'write', 'admin')],
    )
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='m2m', GenerateSecret=True,
        AllowedOAuthFlowsUserPoolClient=True, AllowedOAuthFlows=['client_credentials'],
        AllowedOAuthScopes=allowed_scopes if allowed_scopes is not None else [f'{identifier}/read'],
    )['UserPoolClient']
    return pool_id, client


def test_oauth2_token_client_credentials():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _client_credentials_client(cognito_idp)
    client_id = client['ClientId']
    client_secret = client['ClientSecret']

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'client_credentials',
        'client_id': client_id,
        'client_secret': client_secret,
        'scope': 'api/read',
    })

    assert status == 200
    resp = json.loads(body)
    assert 'access_token' in resp
    assert resp['token_type'] == 'Bearer'
    # client_credentials should NOT return id_token or refresh_token
    assert 'id_token' not in resp
    assert 'refresh_token' not in resp


def test_oauth2_token_client_credentials_expires_with_the_client():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _client_credentials_client(cognito_idp)
    cognito_idp.update_user_pool_client(
        UserPoolId=pool_id, ClientId=client['ClientId'],
        AccessTokenValidity=5, TokenValidityUnits={'AccessToken': 'minutes'},
    )

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'client_credentials',
        'client_id': client['ClientId'],
        'client_secret': client['ClientSecret'],
        'scope': 'api/read',
    })

    assert status == 200
    resp = json.loads(body)
    claims = _decode_jwt_claims(resp['access_token'])
    assert resp['expires_in'] == claims['exp'] - claims['iat'] == 300


@pytest.mark.parametrize('requested,scope', [
    (None, 'zeta/x api/write api/read'),
    ('', 'zeta/x api/write api/read'),
    ('api/read', 'api/read'),
    ('api/read api/write zeta/x', 'zeta/x api/write api/read'),
    ('api/read api/read', 'api/read'),
    ('api/read bogus/x', 'api/read'),
    ('api/read api/bogus', 'api/read'),
])
def test_oauth2_token_client_credentials_carries_granted_scopes(requested, scope):
    """No scope parameter grants every scope the client allows."""
    cognito_idp = make_client('cognito-idp')
    pool_id, _ = _setup_pool_with_user(cognito_idp)
    for identifier, names in (('api', ('read', 'write', 'admin')), ('zeta', ('x',))):
        cognito_idp.create_resource_server(
            UserPoolId=pool_id, Identifier=identifier, Name=identifier,
            Scopes=[{'ScopeName': n, 'ScopeDescription': n} for n in names],
        )
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='m2m', GenerateSecret=True, AllowedOAuthFlows=['client_credentials'],
        AllowedOAuthScopes=['zeta/x', 'api/write', 'api/read'], AllowedOAuthFlowsUserPoolClient=True,
    )['UserPoolClient']
    form = {'grant_type': 'client_credentials', 'client_id': client['ClientId'],
            'client_secret': client['ClientSecret']}
    if requested is not None:
        form['scope'] = requested

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', form)

    assert status == 200, body
    assert _decode_jwt_claims(json.loads(body)['access_token'])['scope'] == scope


@pytest.mark.parametrize('requested,error', [('api/admin', 'invalid_grant'), ('openid', 'invalid_scope')])
def test_oauth2_token_client_credentials_refuses_scopes_it_cannot_grant(requested, error):
    """A resource-server scope the client lacks is invalid_grant; a non-custom scope is invalid_scope."""
    cognito_idp = make_client('cognito-idp')
    pool_id, _ = _setup_pool_with_user(cognito_idp)
    cognito_idp.create_resource_server(
        UserPoolId=pool_id, Identifier='api', Name='api',
        Scopes=[{'ScopeName': n, 'ScopeDescription': n} for n in ('read', 'admin')],
    )
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='m2m', GenerateSecret=True, AllowedOAuthFlows=['client_credentials'],
        AllowedOAuthScopes=['api/read'], AllowedOAuthFlowsUserPoolClient=True,
    )['UserPoolClient']
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'client_credentials', 'client_id': client['ClientId'],
        'client_secret': client['ClientSecret'], 'scope': requested,
    })
    assert status == 400, body
    response = json.loads(body)
    assert response['error'] == error
    assert 'access_token' not in response


@pytest.mark.parametrize('flows,secret,requested,error', [
    (['code'], True, None, 'invalid_grant'),
    (['code'], True, 'api/read', 'invalid_grant'),
    (['code'], True, 'openid', 'invalid_grant'),
    (['code'], True, 'email', 'invalid_grant'),
    (['code'], True, 'api/read bogus/x', 'invalid_grant'),
    (['code'], True, 'bogus', 'invalid_scope'),
    (['implicit'], True, 'api/read', 'invalid_grant'),
    (['code'], False, None, 'invalid_grant'),
    ([], True, None, 'invalid_scope'),
])
def test_oauth2_token_client_credentials_needs_the_flow(flows, secret, requested, error):
    """A client without client_credentials in AllowedOAuthFlows gets no token; unknown scopes fail first."""
    cognito_idp = make_client('cognito-idp')
    pool_id, _ = _client_credentials_client(cognito_idp)
    oauth = {'AllowedOAuthFlows': flows, 'AllowedOAuthScopes': ['openid', 'api/read'],
             'AllowedOAuthFlowsUserPoolClient': True, 'CallbackURLs': ['https://example.com/cb']}
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='web', GenerateSecret=secret, **(oauth if flows else {}),
    )['UserPoolClient']
    form = {'grant_type': 'client_credentials', 'client_id': client['ClientId']}
    if secret:
        form['client_secret'] = client['ClientSecret']
    if requested is not None:
        form['scope'] = requested
    try:
        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', form)
        assert status == 400, body
        assert json.loads(body) == {'error': error}
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


@pytest.mark.parametrize('basic', [False, True])
@pytest.mark.parametrize('requested,error', [
    ('api/admin', 'invalid_grant'),
    ('api/missing', 'invalid_scope'),
    ('missing/read', 'invalid_scope'),
    ('api/read api/admin', 'invalid_grant'),
    ('api/admin missing/read', 'invalid_grant'),
    ('openid', 'invalid_scope'),
    ('   ', 'invalid_scope'),
])
def test_oauth2_token_client_credentials_rejects_invalid_scopes(requested, error, basic):
    """Official token endpoint docs: reject the entire invalid scope request."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _client_credentials_client(cognito_idp)
    try:
        form = {'grant_type': 'client_credentials', 'scope': requested}
        headers = {}
        if basic:
            credentials = base64.b64encode(f"{client['ClientId']}:{client['ClientSecret']}".encode()).decode()
            headers['Authorization'] = f'Basic {credentials}'
        else:
            form.update(client_id=client['ClientId'], client_secret=client['ClientSecret'])
        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', form, headers=headers)
        response = json.loads(body)
        assert status == 400, body
        assert response == {'error': error}
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_token_client_credentials_rejects_scope_with_no_client_permissions():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _client_credentials_client(cognito_idp, allowed_scopes=[])
    try:
        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
            'grant_type': 'client_credentials', 'client_id': client['ClientId'],
            'client_secret': client['ClientSecret'], 'scope': 'api/read',
        })
        assert status == 400, body
        assert json.loads(body)['error'] == 'invalid_grant'
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


@pytest.mark.parametrize('requested', [None, ''])
def test_oauth2_token_client_credentials_empty_permissions_never_grant_user_scope(requested):
    """M2M cannot inherit a user sign-in scope from an empty configuration.

    AWS does not document whether this configuration is rejected or gets a
    scopeless token, so check the permission invariant without fixing a status.
    """
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _client_credentials_client(cognito_idp, allowed_scopes=[])
    try:
        form = {'grant_type': 'client_credentials', 'client_id': client['ClientId'],
                'client_secret': client['ClientSecret']}
        if requested is not None:
            form['scope'] = requested
        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', form)
        response = json.loads(body)
        assert status in (200, 400), body
        if status == 200:
            assert _decode_jwt_claims(response['access_token']).get('scope', '') == ''
        else:
            assert 'error' in response
            assert 'access_token' not in response
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_token_client_credentials_scope_definition_is_pool_scoped():
    cognito_idp = make_client('cognito-idp')
    other_pool, _ = _client_credentials_client(cognito_idp, identifier='other')
    pool_id, client = _client_credentials_client(cognito_idp)
    try:
        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
            'grant_type': 'client_credentials', 'client_id': client['ClientId'],
            'client_secret': client['ClientSecret'], 'scope': 'other/read',
        })
        assert status == 400, body
        assert json.loads(body)['error'] == 'invalid_scope'
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)
        cognito_idp.delete_user_pool(UserPoolId=other_pool)


def test_oauth2_token_client_credentials_accepts_url_resource_server_identifier():
    cognito_idp = make_client('cognito-idp')
    identifier = 'https://example.test/api/v1'
    pool_id, client = _client_credentials_client(cognito_idp, identifier=identifier)
    try:
        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
            'grant_type': 'client_credentials', 'client_id': client['ClientId'],
            'client_secret': client['ClientSecret'], 'scope': f'{identifier}/read',
        })
        assert status == 200, body
        assert _decode_jwt_claims(json.loads(body)['access_token'])['scope'] == f'{identifier}/read'
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_oauth2_token_client_auth_basic():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _client_credentials_client(cognito_idp)
    client_id = client['ClientId']
    client_secret = client['ClientSecret']

    basic = base64.b64encode(f'{client_id}:{client_secret}'.encode()).decode()

    status, _, body = _post_form(
        f'{ENDPOINT}/oauth2/token',
        {
            'grant_type': 'client_credentials',
            'scope': 'api/read',
        },
        headers={'Authorization': f'Basic {basic}'},
    )

    assert status == 200
    resp = json.loads(body)
    assert 'access_token' in resp


def test_oauth2_login_username_attributes_email_alias_completes_token_exchange():
    """With UsernameAttributes=["email"], logging in via the Hosted UI with
    an email alias that differs from the real Username must still complete
    the authorization code exchange. Logging in with the real Username must
    also keep working."""
    cognito_idp = make_client('cognito-idp')
    pool = cognito_idp.create_user_pool(
        PoolName='UsernameAttrsOAuthPool',
        UsernameAttributes=['email'],
    )
    pool_id = pool['UserPool']['Id']

    client_resp = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id,
        ClientName='oauth2-test-client',
        GenerateSecret=True,
        AllowedOAuthFlows=['code'],
        AllowedOAuthScopes=['openid', 'email', 'profile'],
        AllowedOAuthFlowsUserPoolClient=True,
        CallbackURLs=['http://localhost:3000/callback'],
        LogoutURLs=['http://localhost:3000/logout'],
        DefaultRedirectURI='http://localhost:3000/callback',
        ExplicitAuthFlows=['ALLOW_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
    )
    client = client_resp['UserPoolClient']
    client_id = client['ClientId']
    client_secret = client['ClientSecret']

    create_resp = cognito_idp.admin_create_user(
        UserPoolId=pool_id,
        Username='alice@example.com',
    )
    real_username = create_resp['User']['Username']
    assert real_username != 'alice@example.com'
    cognito_idp.admin_set_user_password(
        UserPoolId=pool_id, Username=real_username, Password='TestPass1!', Permanent=True,
    )

    def _login_and_exchange(username, state):
        status, headers, body = _post_form(
            f'{ENDPOINT}/login',
            {
                'username': username,
                'password': 'TestPass1!',
                'client_id': client_id,
                'redirect_uri': 'http://localhost:3000/callback',
                'scope': 'openid email',
                'state': state,
                'response_type': 'code',
            },
            follow_redirects=False,
        )
        assert status == 302
        location = headers.get('location', '')
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
        code = qs['code'][0]

        status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
            'grant_type': 'authorization_code',
            'code': code,
            'redirect_uri': 'http://localhost:3000/callback',
            'client_id': client_id,
            'client_secret': client_secret,
        })
        assert status == 200
        resp = json.loads(body)
        assert 'access_token' in resp

    # Login via the email alias (differs from the real Username).
    _login_and_exchange('alice@example.com', 'alias-state')
    # Login via the real Username.
    _login_and_exchange(real_username, 'real-state')


def test_oauth2_login_after_email_change_completes_token_exchange():
    """Regression for #006 + #007 combined: with UsernameAttributes=["email"],
    the real Username is an immutable UUID and email is just a mutable alias.
    After AdminUpdateUserAttributes changes the email, logging in via the
    Hosted UI with the *new* email must still complete the authorization
    code exchange, and the old email must no longer resolve."""
    cognito_idp = make_client('cognito-idp')
    pool = cognito_idp.create_user_pool(
        PoolName='UsernameAttrsEmailChangePool',
        UsernameAttributes=['email'],
    )
    pool_id = pool['UserPool']['Id']

    client_resp = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id,
        ClientName='oauth2-test-client',
        GenerateSecret=True,
        AllowedOAuthFlows=['code'],
        AllowedOAuthScopes=['openid', 'email', 'profile'],
        AllowedOAuthFlowsUserPoolClient=True,
        CallbackURLs=['http://localhost:3000/callback'],
        LogoutURLs=['http://localhost:3000/logout'],
        DefaultRedirectURI='http://localhost:3000/callback',
        ExplicitAuthFlows=['ALLOW_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
    )
    client = client_resp['UserPoolClient']
    client_id = client['ClientId']
    client_secret = client['ClientSecret']

    create_resp = cognito_idp.admin_create_user(
        UserPoolId=pool_id,
        Username='test@example.com',
    )
    real_username = create_resp['User']['Username']
    assert _uuid_mod.UUID(real_username)
    cognito_idp.admin_set_user_password(
        UserPoolId=pool_id, Username=real_username, Password='TestPass1!', Permanent=True,
    )

    # Changing the email must not change the real Username (it stays UUID).
    cognito_idp.admin_update_user_attributes(
        UserPoolId=pool_id,
        Username=real_username,
        UserAttributes=[{'Name': 'email', 'Value': 'alice@example.com'}],
    )
    unchanged = cognito_idp.admin_get_user(UserPoolId=pool_id, Username=real_username)
    assert unchanged['Username'] == real_username

    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'alice@example.com',
            'password': 'TestPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid email',
            'state': 'new-email-state',
            'response_type': 'code',
        },
        follow_redirects=False,
    )
    assert status == 302
    location = headers.get('location', '')
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
    code = qs['code'][0]

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status == 200
    resp = json.loads(body)
    assert 'access_token' in resp

    # The old email must no longer resolve to the user.
    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'test@example.com',
            'password': 'TestPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid email',
            'state': 'old-email-state',
            'response_type': 'code',
        },
        follow_redirects=False,
    )
    assert status == 200
    assert b'Incorrect username or password' in body


# ---------------------------------------------------------------------------
# Tests — /oauth2/userInfo
# ---------------------------------------------------------------------------

def test_oauth2_userinfo():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')
    code = _do_login_and_get_code(cognito_idp, client_id)

    # Get tokens
    _, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    tokens = json.loads(body)
    access_token = tokens['access_token']

    # Call userInfo
    req = urllib.request.Request(
        f'{ENDPOINT}/oauth2/userInfo',
        headers={'Authorization': f'Bearer {access_token}'},
    )
    resp = urllib.request.urlopen(req, timeout=10)
    assert resp.status == 200
    claims = json.loads(resp.read())

    assert 'sub' in claims
    assert claims.get('email') == 'test@example.com'
    assert claims.get('username') == 'testuser'
    assert claims.get('cognito:username') == 'testuser'
    assert claims.get('name') == 'Test User'


def test_oauth2_userinfo_returns_custom_attributes():
    """Custom attributes are part of the userInfo response, as on real Cognito."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')
    cognito_idp.admin_update_user_attributes(
        UserPoolId=pool_id,
        Username='testuser',
        UserAttributes=[
            {'Name': 'custom:tenant_id', 'Value': 'tenant-42'},
            {'Name': 'custom:employee_guid', 'Value': 'a1000033-0000-0000-0000-000000000033'},
        ],
    )
    code = _do_login_and_get_code(cognito_idp, client_id)

    _, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    access_token = json.loads(body)['access_token']

    req = urllib.request.Request(
        f'{ENDPOINT}/oauth2/userInfo',
        headers={'Authorization': f'Bearer {access_token}'},
    )
    resp = urllib.request.urlopen(req, timeout=10)
    assert resp.status == 200
    claims = json.loads(resp.read())

    assert claims.get('custom:tenant_id') == 'tenant-42'
    assert claims.get('custom:employee_guid') == 'a1000033-0000-0000-0000-000000000033'
    # Standard claims still come back alongside them
    assert claims.get('email') == 'test@example.com'


def test_oauth2_userinfo_invalid_token():
    req = urllib.request.Request(
        f'{ENDPOINT}/oauth2/userInfo',
        headers={'Authorization': 'Bearer invalid-token'},
    )
    try:
        urllib.request.urlopen(req, timeout=10)
        assert False, 'Expected 401'
    except urllib.error.HTTPError as e:
        assert e.code == 401
        resp = json.loads(e.read())
        assert resp['error'] == 'invalid_token'


def test_oauth2_userinfo_missing_token():
    req = urllib.request.Request(f'{ENDPOINT}/oauth2/userInfo')
    try:
        urllib.request.urlopen(req, timeout=10)
        assert False, 'Expected 401'
    except urllib.error.HTTPError as e:
        assert e.code == 401


def _userinfo(token):
    """(status, WWW-Authenticate, body) of GET /oauth2/userInfo with *token*."""
    req = urllib.request.Request(f"{ENDPOINT}/oauth2/userInfo", headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.headers.get("WWW-Authenticate"), json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("WWW-Authenticate"), json.loads(e.read())


def _userinfo_pool(cognito_idp, *usernames):
    """A pool with testuser, *usernames* and a public code client; returns (pool id, client id, Hosted UI sign-in)."""
    pid, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    for name in usernames:
        cognito_idp.admin_create_user(UserPoolId=pid, Username=name, MessageAction="SUPPRESS")
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username=name, Password="TestPass1!", Permanent=True)

    def sign_in(username, scope="openid email"):
        code = _do_login_and_get_code(cognito_idp, client["ClientId"], {"username": username, "scope": scope})
        status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
            "grant_type": "authorization_code", "code": code, "client_id": client["ClientId"],
            "redirect_uri": "http://localhost:3000/callback"})
        assert status == 200, body
        return json.loads(body)

    return pid, client["ClientId"], sign_in


@pytest.mark.auth_contract
def test_oauth2_userinfo_verifies_the_access_token(auth_enabled, cognito_idp):
    pid, _, sign_in = _userinfo_pool(cognito_idp, "bob")
    alice, bob = sign_in("testuser"), sign_in("bob")
    header, _, signature = alice["access_token"].split(".")

    def own_signature(**changes):
        claims = {**_decode_jwt_claims(alice["access_token"]), **changes}
        claims = {k: v for k, v in claims.items() if v is not None}
        return f"{header}.{base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip('=')}.{signature}"

    cognito_idp.create_resource_server(UserPoolId=pid, Identifier="api", Name="api",
                                       Scopes=[{"ScopeName": "read", "ScopeDescription": "read"}])
    machine = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="m2m", GenerateSecret=True, AllowedOAuthFlows=["client_credentials"],
        AllowedOAuthScopes=["api/read"], AllowedOAuthFlowsUserPoolClient=True)["UserPoolClient"]
    _, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
        "grant_type": "client_credentials", "client_id": machine["ClientId"], "client_secret": machine["ClientSecret"]})
    realm = f"Bearer realm=https://cognito-idp.us-east-1.amazonaws.com/{pid}, error=INVALID_TOKEN"
    expired = "Access token is expired or user has globally signed out, disabled, or been deleted"
    # (token, WWW-Authenticate, error_description with AUTH, status without AUTH)
    for token, challenge, message, permissive in [
        ("not-a-token", "Bearer error=INVALID_TOKEN", "Access token format is not valid", 401),
        (alice["refresh_token"], realm, "Access token format is not valid", 200),
        (alice["id_token"], realm, "Value of client_id in token claims must be a String", 200),
        (own_signature(client_id=None), realm, "Value of client_id in token claims must be a String", 200),
        (own_signature(token_use="id"), realm, "Access token format is not valid", 200),
        (own_signature(username=None), realm, expired, 200),
        (f"{header}.{bob['access_token'].split('.')[1]}.{signature}", realm, expired, 200),
        (json.loads(body)["access_token"], realm, "Value of username in token claims must be a String", 401),
    ]:
        if auth_enabled:
            assert _userinfo(token) == (401, challenge, {"error": "invalid_token", "error_description": message})
        else:
            assert _userinfo(token)[0] == permissive
    status, _, claims = _userinfo(alice["access_token"])
    assert (status, claims["username"]) == (200, "testuser")


@pytest.mark.auth_contract
def test_oauth2_userinfo_refuses_revoked_tokens_and_disabled_users(auth_enabled, cognito_idp):
    pid, cid, sign_in = _userinfo_pool(cognito_idp, "bob", "carol", "dave")
    revoked, kept = sign_in("testuser"), sign_in("testuser")
    cognito_idp.revoke_token(ClientId=cid, Token=revoked["refresh_token"])
    assert _userinfo(kept["access_token"])[0] == 200
    signed_out, disabled, deleted = (sign_in(name)["access_token"] for name in ("carol", "bob", "dave"))
    cognito_idp.admin_user_global_sign_out(UserPoolId=pid, Username="carol")
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="bob")
    cognito_idp.admin_delete_user(UserPoolId=pid, Username="dave")
    generic = "Access token is expired or user has globally signed out, disabled, or been deleted"
    for token, permissive in ((revoked["access_token"], 200), (signed_out, 200), (disabled, 200), (deleted, 401)):
        if auth_enabled:
            assert _userinfo(token)[::2] == (401, {"error": "invalid_token", "error_description": generic})
        else:
            assert _userinfo(token)[0] == permissive
    assert _userinfo(kept["access_token"])[0] == 200


@pytest.mark.auth_contract
def test_oauth2_userinfo_requires_the_openid_scope(auth_enabled, cognito_idp):
    pid, cid, sign_in = _userinfo_pool(cognito_idp, "bob")

    def api_token(username):
        return cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
            "USERNAME": username, "PASSWORD": "TestPass1!"})["AuthenticationResult"]["AccessToken"]

    disabled = api_token("bob")
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="bob")
    # A disabled user's token gets the generic answer before the scope is looked at.
    for token, message in [
        (sign_in("testuser", scope="email")["access_token"], "Access token does not contain the 'openid' scope"),
        (api_token("testuser"), "Access token does not contain the 'openid' scope"),
        (disabled, "Access token is expired or user has globally signed out, disabled, or been deleted"),
    ]:
        if auth_enabled:
            assert _userinfo(token)[::2] == (401, {"error": "invalid_token", "error_description": message})
        else:
            assert _userinfo(token)[0] == 200
    assert _userinfo(sign_in("testuser", scope="openid")["access_token"])[0] == 200


def _userinfo_in_process(mod, token):
    """(status, WWW-Authenticate, body) of /oauth2/userInfo called in process."""
    status, headers, body = mod.handle_oauth2_userinfo(
        "GET", "/oauth2/userInfo", {"authorization": f"Bearer {token}"}, b"", {})
    return status, headers.get("WWW-Authenticate"), json.loads(body)


def test_oauth2_userinfo_refuses_an_expired_token_under_auth(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=True)
    _, _, sign_in = _password_client_with_users(
        call, "carol", AccessTokenValidity=5, TokenValidityUnits={"AccessToken": "minutes"})
    issued = time.time() - 301
    with monkeypatch.context() as m:
        m.setattr(mod.time, "time", lambda: issued)
        expired = sign_in("carol")["AccessToken"]
    # API tokens lack the openid scope; expiry is checked first.
    assert _userinfo_in_process(mod, sign_in("carol")["AccessToken"])[2] == {
        "error": "invalid_token", "error_description": "Access token does not contain the 'openid' scope"}
    assert _userinfo_in_process(mod, expired)[2] == {
        "error": "invalid_token",
        "error_description": "Access token is expired or user has globally signed out, disabled, or been deleted",
    }


# ---------------------------------------------------------------------------
# Tests — /logout
# ---------------------------------------------------------------------------

def test_oauth2_logout_redirects():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    url = (f'{ENDPOINT}/logout'
           f'?client_id={client_id}'
           f'&logout_uri=http://localhost:3000/logout')
    status, headers, body = _get(url, follow_redirects=False)

    assert status == 302
    assert headers.get('location', '') == 'http://localhost:3000/logout'


def test_oauth2_logout_invalid_uri():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']

    url = (f'{ENDPOINT}/logout'
           f'?client_id={client_id}'
           f'&logout_uri=http://evil.com/logout')
    status, headers, body = _get(url, follow_redirects=False)

    assert status == 400
    resp = json.loads(body)
    assert resp['error'] == 'invalid_request'


# ---------------------------------------------------------------------------
# Tests — E2E flow
# ---------------------------------------------------------------------------

def test_oauth2_full_flow():
    """End-to-end: authorize -> login -> token -> userInfo."""
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp)
    client_id = client['ClientId']
    client_secret = client.get('ClientSecret', '')

    # 1. GET /oauth2/authorize — get login form
    url = (f'{ENDPOINT}/oauth2/authorize?response_type=code'
           f'&client_id={client_id}'
           f'&redirect_uri=http://localhost:3000/callback'
           f'&scope=openid+email'
           f'&state=e2e-state')
    status, headers, body = _get(url)
    assert status == 200
    assert '<form' in body.decode('utf-8')

    # 2. POST /login — submit credentials
    status, headers, body = _post_form(
        f'{ENDPOINT}/login',
        {
            'username': 'testuser',
            'password': 'TestPass1!',
            'client_id': client_id,
            'redirect_uri': 'http://localhost:3000/callback',
            'scope': 'openid email',
            'state': 'e2e-state',
            'response_type': 'code',
        },
        follow_redirects=False,
    )
    assert status == 302
    location = headers.get('location', '')
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
    code = qs['code'][0]
    assert qs['state'] == ['e2e-state']

    # 3. POST /oauth2/token — exchange code for tokens
    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {
        'grant_type': 'authorization_code',
        'code': code,
        'redirect_uri': 'http://localhost:3000/callback',
        'client_id': client_id,
        'client_secret': client_secret,
    })
    assert status == 200
    tokens = json.loads(body)
    assert 'access_token' in tokens
    assert 'id_token' in tokens
    assert 'refresh_token' in tokens

    # 4. GET /oauth2/userInfo — verify user claims
    req = urllib.request.Request(
        f'{ENDPOINT}/oauth2/userInfo',
        headers={'Authorization': f'Bearer {tokens["access_token"]}'},
    )
    resp = urllib.request.urlopen(req, timeout=10)
    claims = json.loads(resp.read())
    assert claims['email'] == 'test@example.com'
    assert claims['cognito:username'] == 'testuser'

    # 5. GET /logout — redirect to logout URI
    logout_url = (f'{ENDPOINT}/logout'
                  f'?client_id={client_id}'
                  f'&logout_uri=http://localhost:3000/logout')
    status, headers, _ = _get(logout_url, follow_redirects=False)
    assert status == 302
    assert headers.get('location', '') == 'http://localhost:3000/logout'


def test_oauth2_full_flow_for_non_boot_region_pool():
    """Public discovery and hosted UI remain unscoped for regional pools."""
    cognito_idp = _regional_cognito_client("cognito-idp", "eu-central-1")
    lam = _regional_cognito_client("lambda", "eu-central-1")
    function_name = f"regional-hosted-pretoken-{_uuid_mod.uuid4().hex[:10]}"
    handler = (
        "def handler(event, ctx):\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "        'accessTokenGeneration': {\n"
        "            'claimsToAddOrOverride': {'hosted_region': 'eu-central-1'},\n"
        "        },\n"
        "    }\n"
        "    return event\n"
    )
    lam.create_function(
        FunctionName=function_name,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    function_arn = lam.get_function(FunctionName=function_name)["Configuration"][
        "FunctionArn"
    ]
    pool_id, client = _setup_pool_with_user(
        cognito_idp,
        lambda_config={
            "PreTokenGenerationConfig": {
                "LambdaArn": function_arn,
                "LambdaVersion": "V2_0",
            }
        },
    )
    client_id = client["ClientId"]

    with urllib.request.urlopen(
        f"{ENDPOINT}/{pool_id}/.well-known/jwks.json", timeout=10
    ) as response:
        assert json.loads(response.read())["keys"]
    with urllib.request.urlopen(
        f"{ENDPOINT}/{pool_id}/.well-known/openid-configuration", timeout=10
    ) as response:
        discovery = json.loads(response.read())
    assert discovery["issuer"] == (
        f"https://cognito-idp.eu-central-1.amazonaws.com/{pool_id}"
    )

    authorize_url = (
        f"{ENDPOINT}/oauth2/authorize?response_type=code"
        f"&client_id={client_id}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&scope=openid+email&state=regional-state"
    )
    status, _, body = _get(authorize_url)
    assert status == 200
    assert "<form" in body.decode("utf-8")

    status, headers, _ = _post_form(
        f"{ENDPOINT}/login",
        {
            "username": "testuser",
            "password": "TestPass1!",
            "client_id": client_id,
            "redirect_uri": "http://localhost:3000/callback",
            "scope": "openid email",
            "state": "regional-state",
            "response_type": "code",
        },
        follow_redirects=False,
    )
    assert status == 302
    code = urllib.parse.parse_qs(
        urllib.parse.urlparse(headers["location"]).query
    )["code"][0]

    status, _, body = _post_form(
        f"{ENDPOINT}/oauth2/token",
        {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": "http://localhost:3000/callback",
            "client_id": client_id,
            "client_secret": client["ClientSecret"],
        },
    )
    assert status == 200
    tokens = json.loads(body)
    claims = _decode_jwt_claims(tokens["access_token"])
    assert claims["iss"] == f"https://cognito-idp.eu-central-1.amazonaws.com/{pool_id}"
    assert claims["hosted_region"] == "eu-central-1"

    request = urllib.request.Request(
        f"{ENDPOINT}/oauth2/userInfo",
        headers={"Authorization": f"Bearer {tokens['access_token']}"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        user_info = json.loads(response.read())
    assert user_info["cognito:username"] == "testuser"


# ========== from test_cognito_auth_codes_persistence.py ==========
# Two distinct OAuth2 code stores exist in services/cognito.py:
#   - _authorization_codes — managed-login PKCE flow (already persisted)
#   - _auth_codes — hosted-UI / SAML-OIDC federation relay flow (5-minute TTL)
# Both must survive warm-boot. Both stay PLAIN dicts (not AccountScopedDict)
# because the OAuth2 token endpoint has no AWS auth context — lookup is by
# random unguessable token, so wrapping them in AccountScopedDict would
# silently break the flow under any non-default tenant.


def _cognito_module():
    return importlib.import_module("ministack.services.cognito")


def _decode_jwt_claims(jwt: str) -> dict:
    p = jwt.split(".")[1]
    p += "=" * (-len(p) % 4)
    return json.loads(base64.urlsafe_b64decode(p))


def _make_pretoken_lambda_zip(handler_body: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", handler_body)
    return buf.getvalue()


def test_cognito_user_pool_lambda_config_round_trip(cognito_idp):
    """LambdaConfig.PreTokenGenerationConfig persists on Create/Update (#533)."""
    pid = cognito_idp.create_user_pool(
        PoolName="lc-rt",
        LambdaConfig={
            "PreTokenGenerationConfig": {
                "LambdaArn": "arn:aws:lambda:us-east-1:000000000000:function:none",
                "LambdaVersion": "V2_0",
            }
        },
    )["UserPool"]["Id"]
    desc = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    cfg = desc["LambdaConfig"]["PreTokenGenerationConfig"]
    assert cfg["LambdaArn"].endswith(":function:none")
    assert cfg["LambdaVersion"] == "V2_0"

    cognito_idp.update_user_pool(
        UserPoolId=pid,
        LambdaConfig={"PreTokenGenerationConfig": {
            "LambdaArn": "arn:aws:lambda:us-east-1:000000000000:function:other",
            "LambdaVersion": "V2_0",
        }},
    )
    desc2 = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert desc2["LambdaConfig"]["PreTokenGenerationConfig"]["LambdaArn"].endswith(":function:other")


def test_cognito_pretoken_v2_adds_custom_claim_to_access_token(cognito_idp, lam):
    """V2_0 PreTokenGeneration trigger injects custom claims into the access token (#533)."""
    handler = (
        "import json\n"
        "def handler(event, ctx):\n"
        "    attrs = event['request']['userAttributes']\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "        'accessTokenGeneration': {\n"
        "            'claimsToAddOrOverride': {\n"
        "                'userIDs': attrs.get('custom:userIDs', ''),\n"
        "                'tier': 'platinum',\n"
        "            },\n"
        "            'claimsToSuppress': ['origin_jti'],\n"
        "        }\n"
        "    }\n"
        "    return event\n"
    )
    fn_name = "ministack-pretoken-v2"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]

    pid = cognito_idp.create_user_pool(
        PoolName="pretoken-v2",
        LambdaConfig={"PreTokenGenerationConfig": {
            "LambdaArn": fn_arn, "LambdaVersion": "V2_0",
        }},
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="u",
        UserAttributes=[{"Name": "custom:userIDs", "Value": "abc,def"}],
        TemporaryPassword="Temp1234!", MessageAction="SUPPRESS",
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="u", Password="Pwd1234!", Permanent=True,
    )
    tok = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
    )["AuthenticationResult"]
    access = _decode_jwt_claims(tok["AccessToken"])
    assert access.get("userIDs") == "abc,def"
    assert access.get("tier") == "platinum"
    assert "origin_jti" not in access


def test_cognito_pretoken_v2_id_token_section(cognito_idp, lam):
    """V2_0 idTokenGeneration / accessTokenGeneration sections target their own token (#533)."""
    handler = (
        "def handler(event, ctx):\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "        'idTokenGeneration': {'claimsToAddOrOverride': {'id_only_marker': 'yes'}},\n"
        "        'accessTokenGeneration': {'claimsToAddOrOverride': {'access_only_marker': 'yes'}},\n"
        "    }\n"
        "    return event\n"
    )
    fn_name = "ministack-pretoken-v2-split"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]

    pid = cognito_idp.create_user_pool(
        PoolName="pretoken-split",
        LambdaConfig={"PreTokenGenerationConfig": {
            "LambdaArn": fn_arn, "LambdaVersion": "V2_0",
        }},
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="u",
        TemporaryPassword="Temp1234!", MessageAction="SUPPRESS",
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="u", Password="Pwd1234!", Permanent=True,
    )
    tok = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
    )["AuthenticationResult"]
    access = _decode_jwt_claims(tok["AccessToken"])
    id_tok = _decode_jwt_claims(tok["IdToken"])
    assert access.get("access_only_marker") == "yes"
    assert "id_only_marker" not in access
    assert id_tok.get("id_only_marker") == "yes"
    assert "access_only_marker" not in id_tok


def _pretoken_lambda_config(fn_arn: str, version: str = "V2_0") -> dict:
    if version == "legacy":
        return {"PreTokenGeneration": fn_arn}
    return {"PreTokenGenerationConfig": {"LambdaArn": fn_arn, "LambdaVersion": version}}


def _pretoken_password_pool(cognito_idp, pool_name: str, fn_arn: str, version: str = "V2_0"):
    pid = cognito_idp.create_user_pool(
        PoolName=pool_name, LambdaConfig=_pretoken_lambda_config(fn_arn, version),
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="u",
        TemporaryPassword="Temp1234!", MessageAction="SUPPRESS",
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="u", Password="Pwd1234!", Permanent=True,
    )
    return pid, cid


def _pretoken_lambda(lam, fn_name: str, handler: str) -> str:
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    return lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]


@pytest.mark.parametrize("version,trigger_name", [
    ("V2_0", "PreTokenGenerationV2_0"),
    ("V3_0", "PreTokenGenerationV3_0"),
    ("legacy", "PreTokenGeneration"),
])
def test_cognito_pretoken_lambda_error_fails_closed(cognito_idp, lam, version, trigger_name):
    """A PreTokenGeneration Lambda that throws fails sign-in with UserLambdaValidationException, as on AWS."""
    fn_arn = _pretoken_lambda(lam, f"ministack-pretoken-broken-{version}",
                              "def handler(event, ctx):\n    raise RuntimeError('boom')\n")
    _, cid = _pretoken_password_pool(cognito_idp, f"pretoken-broken-{version}", fn_arn, version)

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
    assert exc.value.response["Error"]["Message"] == f"{trigger_name} failed with error boom."


def test_cognito_pretoken_lambda_timeout_fails_closed(cognito_idp, lam):
    """A PreTokenGeneration Lambda that runs past its own timeout fails sign-in like any other function error."""
    lam.create_function(
        FunctionName="ministack-pretoken-timeout", Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Timeout=1,
        Code={"ZipFile": _make_pretoken_lambda_zip(
            "import time\ndef handler(event, ctx):\n    time.sleep(3)\n    return event\n")},
    )
    fn_arn = lam.get_function(FunctionName="ministack-pretoken-timeout")["Configuration"]["FunctionArn"]
    _, cid = _pretoken_password_pool(cognito_idp, "pretoken-timeout", fn_arn)

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
        )
    assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
    assert exc.value.response["Error"]["Message"].startswith("PreTokenGenerationV2_0 failed with error ")
    assert "Task timed out after 1.00 seconds" in exc.value.response["Error"]["Message"]


def test_cognito_pretoken_lambda_error_fails_refresh(cognito_idp, lam):
    """Refreshing tokens fails the same way when the PreTokenGeneration Lambda throws."""
    allow_arn = _pretoken_lambda(lam, "ministack-pretoken-refresh-allow", "def handler(event, ctx):\n    return event\n")
    reject_arn = _pretoken_lambda(lam, "ministack-pretoken-refresh-reject",
                                  "def handler(event, ctx):\n    raise RuntimeError('boom')\n")
    pid, cid = _pretoken_password_pool(cognito_idp, "pretoken-refresh", allow_arn)
    refresh_token = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
    )["AuthenticationResult"]["RefreshToken"]
    cognito_idp.update_user_pool(UserPoolId=pid, LambdaConfig=_pretoken_lambda_config(reject_arn))

    for refresh in (
        lambda: cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                                          AuthParameters={"REFRESH_TOKEN": refresh_token}),
        lambda: cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=refresh_token),
    ):
        with pytest.raises(ClientError) as exc:
            refresh()
        assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
        assert exc.value.response["Error"]["Message"] == "PreTokenGenerationV2_0 failed with error boom."


def test_cognito_pretoken_missing_lambda_fails_closed(cognito_idp):
    """A PreTokenGeneration Lambda that cannot be invoked fails the request, as on AWS."""
    _, cid = _pretoken_password_pool(
        cognito_idp, "pretoken-missing", "arn:aws:lambda:us-east-1:000000000000:function:ministack-pretoken-missing")
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"]["Code"] == "UnexpectedLambdaException"
    assert exc.value.response["Error"]["Message"] == \
        "PreTokenGenerationV2_0 invocation failed due to error AccessDeniedException."


def test_cognito_pretoken_lambda_error_fails_client_credentials_grant(cognito_idp, lam):
    """/oauth2/token answers Cognito's internal exception as the error text when a V3_0 PreTokenGeneration Lambda throws."""
    fn_arn = _pretoken_lambda(lam, "ministack-pretoken-broken-client-credentials",
                              "def handler(event, ctx):\n    raise RuntimeError('boom')\n")
    pool_id, client = _client_credentials_client(cognito_idp)
    cognito_idp.update_user_pool(UserPoolId=pool_id, LambdaConfig=_pretoken_lambda_config(fn_arn, "V3_0"))

    status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
        "grant_type": "client_credentials", "client_id": client["ClientId"],
        "client_secret": client["ClientSecret"], "scope": "api/read",
    })

    assert status == 400, body
    error = json.loads(body)["error"]
    assert error.startswith(
        "PreTokenGenerationV3_0 failed with error boom. (Service: AWSCognitoIdentityProviderInternalService; "
        "Status Code: 400; Error Code: UserLambdaValidationException; Request ID: "
    )
    assert error.endswith("; Proxy: null)")


@pytest.mark.parametrize("version", ["V1_0", "V2_0", "V3_0"])
def test_cognito_pretoken_event_names_its_version(cognito_idp, lam, version):
    """The event carries the trigger's major version, the new-password source and the M2M user name."""
    handler = (
        "def handler(event, ctx):\n"
        "    seen = {'ev_version': event['version'], 'ev_source': event['triggerSource'],\n"
        "            'ev_user': event['userName']}\n"
        "    if 'scopes' in event['request']:\n"
        "        event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "            'idTokenGeneration': {'claimsToAddOrOverride': seen},\n"
        "            'accessTokenGeneration': {'claimsToAddOrOverride': seen}}\n"
        "    else:\n"
        "        event['response']['claimsOverrideDetails'] = {'claimsToAddOrOverride': seen}\n"
        "    return event\n"
    )
    fn_name = f"ministack-pretoken-event-version-{version}"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]
    pool_id, client = _setup_pool_with_user(
        cognito_idp, generate_secret=False, explicit_auth_flows=["ALLOW_ADMIN_USER_PASSWORD_AUTH"])
    config = ({"PreTokenGeneration": fn_arn} if version == "V1_0"
              else {"PreTokenGenerationConfig": {"LambdaArn": fn_arn, "LambdaVersion": version}})
    cognito_idp.update_user_pool(UserPoolId=pool_id, LambdaConfig=config)

    def admin_sign_in(username, password):
        return cognito_idp.admin_initiate_auth(
            UserPoolId=pool_id, ClientId=client["ClientId"], AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": username, "PASSWORD": password})

    signed_in = _decode_jwt_claims(admin_sign_in("testuser", "TestPass1!")["AuthenticationResult"]["IdToken"])
    assert (signed_in["ev_version"], signed_in["ev_source"]) == (version[1], "TokenGeneration_Authentication")

    cognito_idp.admin_create_user(UserPoolId=pool_id, Username="newcomer", TemporaryPassword="TempPass1!",
                                  MessageAction="SUPPRESS")
    challenge = admin_sign_in("newcomer", "TempPass1!")
    answered = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pool_id, ClientId=client["ClientId"], ChallengeName="NEW_PASSWORD_REQUIRED",
        Session=challenge["Session"], ChallengeResponses={"USERNAME": "newcomer", "NEW_PASSWORD": "FinalPass1!"},
    )["AuthenticationResult"]
    changed = _decode_jwt_claims(answered["IdToken"])
    assert (changed["ev_source"], changed["ev_user"]) == ("TokenGeneration_NewPasswordChallenge", "newcomer")

    if version == "V3_0":
        cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier="api", Name="api",
                                           Scopes=[{"ScopeName": "read", "ScopeDescription": "read"}])
        machine = cognito_idp.create_user_pool_client(
            UserPoolId=pool_id, ClientName="m2m", GenerateSecret=True, AllowedOAuthFlows=["client_credentials"],
            AllowedOAuthScopes=["api/read"], AllowedOAuthFlowsUserPoolClient=True)["UserPoolClient"]
        status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
            "grant_type": "client_credentials", "client_id": machine["ClientId"],
            "client_secret": machine["ClientSecret"]})
        assert status == 200, body
        m2m = _decode_jwt_claims(json.loads(body)["access_token"])
        assert (m2m["ev_version"], m2m["ev_user"]) == ("3", "ClientCredentials")


def test_cognito_pretoken_trigger_source_by_auth_flow(cognito_idp, lam):
    """PreTokenGeneration's triggerSource should differ by call path, matching
    real AWS: InitiateAuth(USER_PASSWORD_AUTH) -> TokenGeneration_Authentication,
    REFRESH_TOKEN_AUTH/refresh_token grant -> TokenGeneration_RefreshTokens,
    Hosted UI authorization_code grant -> TokenGeneration_HostedAuth. Before the
    fix, every path fell through to _fake_token()'s default
    TokenGeneration_Authentication (#003)."""
    handler = (
        "def handler(event, ctx):\n"
        "    src = event['triggerSource']\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "        'accessTokenGeneration': {'claimsToAddOrOverride': {'seen_trigger_source': src}},\n"
        "    }\n"
        "    return event\n"
    )
    fn_name = "ministack-pretoken-trigger-source"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]

    pool_id, client = _setup_pool_with_user(cognito_idp)
    cognito_idp.update_user_pool(
        UserPoolId=pool_id,
        LambdaConfig={"PreTokenGenerationConfig": {
            "LambdaArn": fn_arn, "LambdaVersion": "V2_0",
        }},
    )
    client_id = client["ClientId"]
    client_secret = client.get("ClientSecret", "")

    # InitiateAuth (USER_PASSWORD_AUTH) -> TokenGeneration_Authentication
    auth = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "testuser", "PASSWORD": "TestPass1!",
                        "SECRET_HASH": _cognito_secret_hash(client, "testuser")},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(auth["AccessToken"])["seen_trigger_source"] == "TokenGeneration_Authentication"

    # REFRESH_TOKEN_AUTH (InitiateAuth) -> TokenGeneration_RefreshTokens
    refreshed = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": auth["RefreshToken"],
                        "SECRET_HASH": _cognito_secret_hash(client, "testuser")},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(refreshed["AccessToken"])["seen_trigger_source"] == "TokenGeneration_RefreshTokens"

    # Hosted UI (/login -> /oauth2/token authorization_code grant) -> TokenGeneration_HostedAuth
    code = _do_login_and_get_code(cognito_idp, client_id)
    status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": "http://localhost:3000/callback",
        "client_id": client_id,
        "client_secret": client_secret,
    })
    assert status == 200, body
    tokens = json.loads(body)
    assert _decode_jwt_claims(tokens["access_token"])["seen_trigger_source"] == "TokenGeneration_HostedAuth"

    # /oauth2/token refresh_token grant -> TokenGeneration_RefreshTokens
    status2, _, body2 = _post_form(f"{ENDPOINT}/oauth2/token", {
        "grant_type": "refresh_token",
        "refresh_token": tokens["refresh_token"],
        "client_id": client_id,
        "client_secret": client_secret,
    })
    assert status2 == 200, body2
    resp2 = json.loads(body2)
    assert _decode_jwt_claims(resp2["access_token"])["seen_trigger_source"] == "TokenGeneration_RefreshTokens"


@pytest.mark.parametrize("version,fires", [("V2_0", False), ("V3_0", True)])
def test_cognito_pretoken_client_credentials_fires_only_v3(cognito_idp, lam, version, fires):
    """A client_credentials grant invokes the pre token generation trigger only with LambdaVersion V3_0."""
    handler = (
        "def handler(event, ctx):\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {'accessTokenGeneration': {\n"
        "        'claimsToAddOrOverride': {'seen_trigger_source': event['triggerSource']}}}\n"
        "    return event\n"
    )
    fn_name = f"ministack-pretoken-client-credentials-{version}"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]
    pool_id, client = _client_credentials_client(cognito_idp)
    cognito_idp.update_user_pool(
        UserPoolId=pool_id,
        LambdaConfig={"PreTokenGenerationConfig": {"LambdaArn": fn_arn, "LambdaVersion": version}},
    )

    status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
        "grant_type": "client_credentials", "client_id": client["ClientId"],
        "client_secret": client["ClientSecret"], "scope": "api/read",
    })

    assert status == 200, body
    claims = _decode_jwt_claims(json.loads(body)["access_token"])
    assert claims.get("seen_trigger_source") == ("TokenGeneration_ClientCredentials" if fires else None)


def test_cognito_pretoken_v2_event_carries_the_granted_scopes(cognito_idp, lam):
    """request.scopes holds the access token's scopes."""
    handler = (
        "def handler(event, ctx):\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {'accessTokenGeneration': {\n"
        "        'claimsToAddOrOverride': {'event_scopes': ' '.join(event['request']['scopes'])}}}\n"
        "    return event\n"
    )
    fn_name = "ministack-pretoken-scopes"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]
    client = _scoped_code_client(cognito_idp, _SCOPED_CLIENT_SCOPES)
    cognito_idp.update_user_pool(
        UserPoolId=client["UserPoolId"],
        LambdaConfig={"PreTokenGenerationConfig": {"LambdaArn": fn_arn, "LambdaVersion": "V2_0"}},
    )

    access = _decode_jwt_claims(_code_grant_tokens(cognito_idp, client["ClientId"], "email openid")["access_token"])
    cognito_idp.update_user_pool_client(
        UserPoolId=client["UserPoolId"], ClientId=client["ClientId"], AllowedOAuthFlows=["code"],
        AllowedOAuthScopes=["openid", "email", "phone", "profile", *(f"api/s{i}" for i in range(1, 9))],
        AllowedOAuthFlowsUserPoolClient=True, CallbackURLs=["http://localhost:3000/callback"],
        ExplicitAuthFlows=["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )
    twelve = _decode_jwt_claims(_code_grant_tokens(cognito_idp, client["ClientId"], _TWELVE_SCOPES)["access_token"])
    admin = cognito_idp.admin_initiate_auth(
        UserPoolId=client["UserPoolId"], ClientId=client["ClientId"], AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "testuser", "PASSWORD": "TestPass1!"},
    )["AuthenticationResult"]

    assert access["event_scopes"] == access["scope"] == "openid email"
    # Twelve scopes fill the event's set without growing it, while the token's is sized larger
    assert twelve["event_scopes"] == (
        "api/s1 api/s2 phone api/s3 openid api/s4 profile api/s5 api/s6 api/s7 api/s8 email")
    assert _decode_jwt_claims(admin["AccessToken"])["event_scopes"] == "aws.cognito.signin.user.admin"


def test_cognito_pretoken_receives_client_metadata(cognito_idp, lam):
    """PreTokenGeneration's event.request.clientMetadata should carry
    ClientMetadata from RespondToAuthChallenge / AdminRespondToAuthChallenge,
    and aws_client_metadata from the M2M client_credentials grant — matching
    real AWS's documented behavior
    (https://docs.aws.amazon.com/cognito/latest/developerguide/user-pool-lambda-pre-token-generation.html):
    "Amazon Cognito doesn't include data from the ClientMetadata parameter in
    AdminInitiateAuth and InitiateAuth API operations in the request that it
    passes to the pre token generation function." That exclusion covers
    REFRESH_TOKEN_AUTH (both InitiateAuth and AdminInitiateAuth) and
    GetTokensFromRefreshToken too, since none of those are
    RespondToAuthChallenge. Before this fix, _build_pretoken_event never
    included the key for any operation; an earlier version of this fix
    forwarded it from exactly the operations real AWS excludes, and dropped
    it from the ones that actually carry it."""
    handler = (
        "def handler(event, ctx):\n"
        "    cm = event['request'].get('clientMetadata') or {}\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "        'accessTokenGeneration': {'claimsToAddOrOverride': {'seen_org_id': cm.get('orgId', '')}},\n"
        "    }\n"
        "    return event\n"
    )
    fn_name = "ministack-pretoken-client-metadata"
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]

    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=True)
    cognito_idp.update_user_pool(
        UserPoolId=pool_id,
        LambdaConfig={"PreTokenGenerationConfig": {
            "LambdaArn": fn_arn, "LambdaVersion": "V2_0",
        }},
    )
    client_id = client["ClientId"]

    # InitiateAuth(USER_PASSWORD_AUTH) — real AWS never forwards ClientMetadata
    # here, so the trigger must see none, even though the caller passed one.
    auth = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "testuser", "PASSWORD": "TestPass1!",
                        "SECRET_HASH": _cognito_secret_hash(client, "testuser")},
        ClientMetadata={"orgId": "org-password"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(auth["AccessToken"])["seen_org_id"] == ""

    # InitiateAuth(REFRESH_TOKEN_AUTH) — same exclusion.
    refreshed = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": auth["RefreshToken"],
                        "SECRET_HASH": _cognito_secret_hash(client, "testuser")},
        ClientMetadata={"orgId": "org-refresh"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(refreshed["AccessToken"])["seen_org_id"] == ""

    # AdminInitiateAuth(ADMIN_USER_PASSWORD_AUTH) — same exclusion.
    admin_auth = cognito_idp.admin_initiate_auth(
        UserPoolId=pool_id, ClientId=client_id, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "testuser", "PASSWORD": "TestPass1!",
                        "SECRET_HASH": _cognito_secret_hash(client, "testuser")},
        ClientMetadata={"orgId": "org-admin-password"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(admin_auth["AccessToken"])["seen_org_id"] == ""

    # AdminInitiateAuth(REFRESH_TOKEN_AUTH) — same exclusion.
    admin_refreshed = cognito_idp.admin_initiate_auth(
        UserPoolId=pool_id, ClientId=client_id, AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": auth["RefreshToken"],
                        "SECRET_HASH": _cognito_secret_hash(client, "testuser")},
        ClientMetadata={"orgId": "org-admin-refresh"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(admin_refreshed["AccessToken"])["seen_org_id"] == ""

    # GetTokensFromRefreshToken — same exclusion.
    gtfrt = cognito_idp.get_tokens_from_refresh_token(
        ClientId=client_id, RefreshToken=auth["RefreshToken"],
        ClientMetadata={"orgId": "org-gtfrt"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(gtfrt["AccessToken"])["seen_org_id"] == ""

    # RespondToAuthChallenge(NEW_PASSWORD_REQUIRED) — one of the two operations
    # real AWS's docs say actually carries ClientMetadata to this trigger.
    cognito_idp.admin_create_user(UserPoolId=pool_id, Username="newpwduser")
    cognito_idp.admin_set_user_password(
        UserPoolId=pool_id, Username="newpwduser", Password="TempPass1!", Permanent=False)
    challenge = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "newpwduser", "PASSWORD": "TempPass1!",
                            "SECRET_HASH": _cognito_secret_hash(client, "newpwduser")},
    )
    assert challenge["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    respond_result = cognito_idp.respond_to_auth_challenge(
        ClientId=client_id, ChallengeName="NEW_PASSWORD_REQUIRED", Session=challenge["Session"],
        ChallengeResponses={"USERNAME": "newpwduser", "NEW_PASSWORD": "FinalPass1!",
                            "SECRET_HASH": _cognito_secret_hash(client, "newpwduser")},
        ClientMetadata={"orgId": "org-new-password"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(respond_result["AccessToken"])["seen_org_id"] == "org-new-password"

    # AdminRespondToAuthChallenge(NEW_PASSWORD_REQUIRED) — the admin counterpart.
    cognito_idp.admin_create_user(UserPoolId=pool_id, Username="adminnewpwduser")
    cognito_idp.admin_set_user_password(
        UserPoolId=pool_id, Username="adminnewpwduser", Password="TempPass1!", Permanent=False)
    admin_challenge = cognito_idp.admin_initiate_auth(
        UserPoolId=pool_id, ClientId=client_id, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "adminnewpwduser", "PASSWORD": "TempPass1!",
                            "SECRET_HASH": _cognito_secret_hash(client, "adminnewpwduser")},
    )
    assert admin_challenge["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    admin_respond_result = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pool_id, ClientId=client_id, ChallengeName="NEW_PASSWORD_REQUIRED",
        Session=admin_challenge["Session"],
        ChallengeResponses={"USERNAME": "adminnewpwduser", "NEW_PASSWORD": "FinalPass1!",
                            "SECRET_HASH": _cognito_secret_hash(client, "adminnewpwduser")},
        ClientMetadata={"orgId": "org-admin-new-password"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(admin_respond_result["AccessToken"])["seen_org_id"] == "org-admin-new-password"

    # M2M client_credentials — carries client metadata via the separate
    # aws_client_metadata POST field, not a ClientMetadata request parameter.
    # Only a V3_0 trigger runs for this grant.
    cognito_idp.update_user_pool(
        UserPoolId=pool_id,
        LambdaConfig={"PreTokenGenerationConfig": {"LambdaArn": fn_arn, "LambdaVersion": "V3_0"}},
    )
    cognito_idp.create_resource_server(UserPoolId=pool_id, Identifier="api", Name="api",
                                       Scopes=[{"ScopeName": "read", "ScopeDescription": "read"}])
    machine = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName="m2m", GenerateSecret=True, AllowedOAuthFlows=["client_credentials"],
        AllowedOAuthScopes=["api/read"], AllowedOAuthFlowsUserPoolClient=True)["UserPoolClient"]
    status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
        "grant_type": "client_credentials",
        "client_id": machine["ClientId"],
        "client_secret": machine["ClientSecret"],
        "aws_client_metadata": json.dumps({"orgId": "org-m2m"}),
    })
    assert status == 200
    m2m_token = json.loads(body)["access_token"]
    assert _decode_jwt_claims(m2m_token)["seen_org_id"] == "org-m2m"


@pytest.fixture
def _enable_persistence(monkeypatch, tmp_path):
    """Force PERSIST_STATE on and point STATE_DIR at a tmp dir so
    save_state / load_state actually write and read JSON files."""
    monkeypatch.setattr(persistence, "PERSIST_STATE", True)
    monkeypatch.setattr(persistence, "STATE_DIR", str(tmp_path))


def _cognito_round_trip(mod, svc_key="cognito"):
    """Simulate a full warm-boot via the on-disk JSON path."""
    persistence.save_state(svc_key, mod.get_state())
    mod.reset()
    loaded = persistence.load_state(svc_key)
    assert loaded is not None, "load_state returned None — get_state may be wrong"
    mod.load_persisted_state(loaded)


def test_auth_codes_survive_warm_boot(_enable_persistence):
    """`_auth_codes` populated by the hosted-UI / federation flow must
    survive a warm-boot through the on-disk JSON path. Without the fix
    `_auth_codes` was missing from get_state/restore_state, so any
    in-flight hosted-UI sign-in within the 5-minute code TTL was
    silently invalidated by a restart."""
    mod = _cognito_module()
    mod.reset()

    relay_state = "test-relay-12345"
    mod._auth_codes[relay_state] = {
        "type": "code",
        "pool_id": "us-east-1_TestPool",
        "client_id": "client-id-abc",
        "username": "user@example.com",
        "sub": "user-sub-12345",
        "redirect_uri": "https://app.example.com/callback",
        "scopes": "openid email",
        "created_at": 1700000000.0,
    }

    _cognito_round_trip(mod)

    assert relay_state in mod._auth_codes, (
        "Hosted-UI relay code lost across warm-boot — _auth_codes must "
        "be in both get_state() and restore_state()."
    )
    assert mod._auth_codes[relay_state]["pool_id"] == "us-east-1_TestPool"
    assert mod._auth_codes[relay_state]["client_id"] == "client-id-abc"
    mod.reset()


def test_cognito_alias_attributes_lookup_by_email(cognito_idp):
    """AliasAttributes=['email'] lets users be looked up by email as Username."""
    pid = cognito_idp.create_user_pool(
        PoolName="AliasEmailPool",
        AliasAttributes=["email"],
        AutoVerifiedAttributes=["email"],
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="alias-email-user",
        UserAttributes=[
            {"Name": "email", "Value": "alice@example.com"},
            {"Name": "email_verified", "Value": "true"},
        ],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="alice@example.com")
    assert user["Username"] == "alias-email-user"


def test_cognito_alias_attributes_lookup_by_preferred_username(cognito_idp):
    """preferred_username alias doesn't require verification."""
    pid = cognito_idp.create_user_pool(
        PoolName="AliasPreferredPool",
        AliasAttributes=["preferred_username"],
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="alias-pref-user",
        UserAttributes=[{"Name": "preferred_username", "Value": "alice_pref"}],
    )
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="alice_pref")
    assert user["Username"] == "alias-pref-user"


def test_cognito_alias_attributes_unverified_email_not_found(cognito_idp):
    """Unverified email aliases should NOT resolve when email_verified=false."""
    pid = cognito_idp.create_user_pool(
        PoolName="AliasUnverifiedPool",
        AliasAttributes=["email"],
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="alias-unverified",
        UserAttributes=[
            {"Name": "email", "Value": "bob@example.com"},
            {"Name": "email_verified", "Value": "false"},
        ],
    )
    with pytest.raises(ClientError) as ex:
        cognito_idp.admin_get_user(UserPoolId=pid, Username="bob@example.com")
    assert ex.value.response["Error"]["Code"] == "UserNotFoundException"


def test_cognito_alias_attributes_email_without_verified_flag_not_found(cognito_idp):
    """Absent email_verified means alias is not resolvable (matches Cognito docs)."""
    pid = cognito_idp.create_user_pool(
        PoolName="AliasMissingVerifiedPool",
        AliasAttributes=["email"],
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="alias-missing-verified",
        UserAttributes=[{"Name": "email", "Value": "noverify@example.com"}],
    )
    with pytest.raises(ClientError) as ex:
        cognito_idp.admin_get_user(UserPoolId=pid, Username="noverify@example.com")
    assert ex.value.response["Error"]["Code"] == "UserNotFoundException"


def test_cognito_alias_attributes_auth_with_email(cognito_idp):
    """InitiateAuth USER_PASSWORD_AUTH accepts the email alias as USERNAME."""
    pid = cognito_idp.create_user_pool(
        PoolName="AliasAuthPool",
        AliasAttributes=["email"],
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="AliasAuthClient",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="alias-auth-user",
        UserAttributes=[
            {"Name": "email", "Value": "carol@example.com"},
            {"Name": "email_verified", "Value": "true"},
        ],
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="alias-auth-user",
        Password="StrongPass1!", Permanent=True,
    )
    resp = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "carol@example.com", "PASSWORD": "StrongPass1!"},
    )
    assert "AuthenticationResult" in resp


def test_cognito_username_attributes_lookup_by_email(cognito_idp):
    """UsernameAttributes also enables email-based lookup. Real Cognito
    never uses the supplied value as the actual Username in this mode: it
    auto-generates a UUID Username and stores the value as the email
    attribute instead."""
    pid = cognito_idp.create_user_pool(
        PoolName="UsernameAttrsPool",
        UsernameAttributes=["email"],
    )["UserPool"]["Id"]
    create_resp = cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="dave@example.com",
    )
    real_username = create_resp["User"]["Username"]
    assert real_username != "dave@example.com"
    assert _uuid_mod.UUID(real_username)

    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="dave@example.com")
    assert user["Username"] == real_username


@pytest.mark.parametrize("alias, value", [
    ("email", "sub-user@example.com"),
    ("phone_number", "+15555550123"),
])
def test_cognito_username_attributes_admin_create_user_username_is_sub(cognito_idp, alias, value):
    """In a UsernameAttributes pool the generated Username is the user's sub."""
    pid = cognito_idp.create_user_pool(
        PoolName=f"UsernameIsSub-{alias}", UsernameAttributes=[alias],
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    user = cognito_idp.admin_create_user(
        UserPoolId=pid, Username=value, MessageAction="SUPPRESS",
    )["User"]
    attrs = {a["Name"]: a["Value"] for a in user["Attributes"]}
    sub = attrs["sub"]
    assert user["Username"] == sub
    assert attrs[alias] == value
    for lookup in (value, sub):
        assert cognito_idp.admin_get_user(UserPoolId=pid, Username=lookup)["Username"] == sub
    listed = cognito_idp.list_users(UserPoolId=pid, Filter=f'username = "{sub}"')["Users"]
    assert [u["Username"] for u in listed] == [sub]
    assert cognito_idp.list_users(UserPoolId=pid, Filter=f'username = "{value}"')["Users"] == []

    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username=value, Password="StrongPass1!", Permanent=True,
    )
    tokens = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": value, "PASSWORD": "StrongPass1!"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(tokens["IdToken"])["cognito:username"] == sub
    assert _decode_jwt_claims(tokens["AccessToken"])["username"] == sub
    assert cognito_idp.get_user(AccessToken=tokens["AccessToken"])["Username"] == sub


def test_cognito_id_token_verified_flags_are_booleans(cognito_idp):
    """email_verified and phone_number_verified are JSON booleans in the ID token, as on AWS (#2294)."""
    pid = cognito_idp.create_user_pool(PoolName="IdTokenVerifiedFlagsPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="verified", MessageAction="SUPPRESS",
        UserAttributes=[
            {"Name": "email", "Value": "verified@example.com"},
            {"Name": "email_verified", "Value": "true"},
            {"Name": "phone_number", "Value": "+15555550100"},
            {"Name": "phone_number_verified", "Value": "false"},
        ],
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="verified", Password="StrongPass1!", Permanent=True,
    )
    tokens = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "verified", "PASSWORD": "StrongPass1!"},
    )["AuthenticationResult"]
    claims = _decode_jwt_claims(tokens["IdToken"])
    assert claims["email_verified"] is True
    assert claims["phone_number_verified"] is False


def test_cognito_username_attributes_sign_up_username_is_sub(cognito_idp):
    """SignUp in a UsernameAttributes pool stores the email as an alias and the sub as Username."""
    pid = cognito_idp.create_user_pool(
        PoolName="SignUpUsernameIsSub", UsernameAttributes=["email"], AutoVerifiedAttributes=["email"],
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
    )["UserPoolClient"]["ClientId"]
    email = "signup-sub@example.com"
    sub = cognito_idp.sign_up(ClientId=cid, Username=email, Password="StrongPass1!")["UserSub"]

    user = cognito_idp.admin_get_user(UserPoolId=pid, Username=email)
    assert user["Username"] == sub
    assert {a["Name"]: a["Value"] for a in user["UserAttributes"]}["email"] == email
    with pytest.raises(ClientError) as exc:
        cognito_idp.sign_up(ClientId=cid, Username=email, Password="StrongPass1!")
    assert exc.value.response["Error"]["Code"] == "UsernameExistsException"
    resent = cognito_idp.resend_confirmation_code(ClientId=cid, Username=email)
    assert resent["CodeDeliveryDetails"]["AttributeName"] == "email"

    cognito_idp.confirm_sign_up(ClientId=cid, Username=email, ConfirmationCode="123456")
    tokens = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": email, "PASSWORD": "StrongPass1!"},
    )["AuthenticationResult"]
    assert _decode_jwt_claims(tokens["IdToken"])["cognito:username"] == sub
    assert cognito_idp.forgot_password(ClientId=cid, Username=email)["CodeDeliveryDetails"]


@pytest.mark.parametrize("attributes, refused, accepted, message", [
    (["email"], ["plain-name", "a@", "a@@b", "+15555550123", "a@b\n"], ["a@b"], "Username should be an email."),
    (["phone_number"], ["plain-name", "+12", "+1234x", "+1234567890123456789"], ["+123", "+123456789012345678"],
     "Username should be a phone number."),
    (["email", "phone_number"], ["plain-name", "@example.com", "+12"], ["a@b", "+123"],
     "Username should be either an email or a phone number."),
], ids=["email", "phone", "both"])
def test_cognito_username_attributes_refuse_other_usernames(cognito_idp, attributes, refused, accepted, message):
    """A UsernameAttributes pool refuses a Username that is not one of its sign-in attributes."""
    pid = cognito_idp.create_user_pool(
        PoolName=f"UsernameFormat-{len(attributes)}", UsernameAttributes=attributes,
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="c")["UserPoolClient"]["ClientId"]
    for username in refused:
        for call in (
            lambda: cognito_idp.admin_create_user(UserPoolId=pid, Username=username, MessageAction="SUPPRESS"),
            lambda: cognito_idp.sign_up(ClientId=cid, Username=username, Password="StrongPass1!"),
        ):
            with pytest.raises(ClientError) as exc:
                call()
            assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
            assert exc.value.response["Error"]["Message"] == message
    for username in accepted:
        user = cognito_idp.admin_create_user(UserPoolId=pid, Username=username, MessageAction="SUPPRESS")["User"]
        # RESEND names the user by its sign-in attribute; the generated Username is refused.
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(UserPoolId=pid, Username=user["Username"], MessageAction="RESEND")
        assert exc.value.response["Error"]["Message"] == message
    assert len(cognito_idp.list_users(UserPoolId=pid)["Users"]) == len(accepted)


def test_cognito_admin_create_user_and_sign_up_refuse_a_sub_attribute(cognito_idp):
    """sub is not writable: AdminCreateUser and SignUp refuse it in every kind of pool."""
    for options, username in (
        ({"UsernameAttributes": ["email"]}, "subattr@example.com"),
        ({"AliasAttributes": ["email"]}, "subattr-alias"),
        ({}, "subattr-plain"),
    ):
        pid = cognito_idp.create_user_pool(PoolName="SubAttributePool", **options)["UserPool"]["Id"]
        cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="c")["UserPoolClient"]["ClientId"]
        supplied = [{"Name": "sub", "Value": str(_uuid_mod.uuid4())}]
        for call in (
            lambda: cognito_idp.admin_create_user(
                UserPoolId=pid, Username=username, MessageAction="SUPPRESS", UserAttributes=supplied),
            lambda: cognito_idp.sign_up(
                ClientId=cid, Username=username, Password="StrongPass1!", UserAttributes=supplied),
        ):
            with pytest.raises(ClientError) as exc:
                call()
            assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
            assert exc.value.response["Error"]["Message"] == "Cannot modify the non-mutable attribute sub"
        assert cognito_idp.list_users(UserPoolId=pid)["Users"] == []


@pytest.mark.parametrize("attributes, username, name, value, message", [
    (["email"], "m1@example.com", "email", "M1@example.com",
     "User email should be empty or same as username, since username attribute is email."),
    (["phone_number"], "+15555550101", "phone_number", "+15555550102",
     "User phone number should be empty or same as username, since username attribute is phone_number."),
    (["email", "phone_number"], "m4@example.com", "email", "m5@example.com",
     "User email should be empty or same as username, since username attribute is email."),
    (["email", "phone_number"], "m6@example.com", "phone_number", "+15555550103", None),
    (["email", "phone_number"], "+15555550104", "email", "m7@example.com", None),
], ids=["email", "phone", "both-email", "both-email-with-phone", "both-phone-with-email"])
def test_cognito_username_attributes_alias_attribute_must_match_username(
    cognito_idp, attributes, username, name, value, message,
):
    """The attribute a UsernameAttributes Username registers as may be omitted or equal it, nothing else."""
    pid = cognito_idp.create_user_pool(
        PoolName=f"AliasMatch-{len(attributes)}", UsernameAttributes=attributes,
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="c")["UserPoolClient"]["ClientId"]
    given = [{"Name": name, "Value": value}]
    for call in (
        lambda: cognito_idp.admin_create_user(
            UserPoolId=pid, Username=username, MessageAction="SUPPRESS", UserAttributes=given),
        lambda: cognito_idp.sign_up(
            ClientId=cid, Username=username.replace("m", "s", 1).replace("+1555", "+1556"),
            Password="StrongPass1!", UserAttributes=given),
    ):
        if message is None:
            call()
            continue
        with pytest.raises(ClientError) as exc:
            call()
        assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
        assert exc.value.response["Error"]["Message"] == message
    assert len(cognito_idp.list_users(UserPoolId=pid)["Users"]) == (2 if message is None else 0)


def test_cognito_username_attributes_persisted_legacy_username_still_resolves(_enable_persistence):
    """A persisted UsernameAttributes user whose Username is not its sub keeps resolving."""
    mod = _cognito_module()
    mod.reset()
    try:
        pid = json.loads(mod._create_user_pool(
            {"PoolName": "LegacyUsernamePool", "UsernameAttributes": ["email"]})[2])["UserPool"]["Id"]
        user = json.loads(mod._admin_create_user(
            {"UserPoolId": pid, "Username": "legacy@example.com", "MessageAction": "SUPPRESS"})[2])["User"]
        sub = {a["Name"]: a["Value"] for a in user["Attributes"]}["sub"]
        legacy = str(_uuid_mod.uuid4())
        users = mod._user_pools[pid]["_users"]
        users[legacy] = users.pop(user["Username"])
        users[legacy]["Username"] = legacy

        _cognito_round_trip(mod)

        for lookup in ("legacy@example.com", sub, legacy):
            body = mod._admin_get_user({"UserPoolId": pid, "Username": lookup})[2]
            assert json.loads(body)["Username"] == legacy
    finally:
        mod.reset()


def test_cognito_admin_delete_user_by_email_alias(cognito_idp):
    """AdminDeleteUser must delete the user that the alias resolves to. In a
    UsernameAttributes pool the "_users" key is a generated UUID, so a delete
    keyed on the caller-supplied email raised KeyError and the user survived.
    A delete-then-create seed then failed with UsernameExistsException."""
    pid = cognito_idp.create_user_pool(
        PoolName="DeleteAliasPool",
        UsernameAttributes=["email"],
    )["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="erin@example.com")

    cognito_idp.admin_delete_user(UserPoolId=pid, Username="erin@example.com")

    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_get_user(UserPoolId=pid, Username="erin@example.com")
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"
    assert cognito_idp.list_users(UserPoolId=pid)["Users"] == []

    # The pool accepts the same email again.
    cognito_idp.admin_create_user(UserPoolId=pid, Username="erin@example.com")


def test_cognito_admin_group_membership_by_email_alias(cognito_idp):
    """Group membership must record the resolved Username. Storing the
    caller-supplied alias made ListUsersInGroup drop the member, because it
    looks members up as "_users" keys."""
    pid = cognito_idp.create_user_pool(
        PoolName="GroupAliasPool",
        UsernameAttributes=["email"],
    )["UserPool"]["Id"]
    real_username = cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="frank@example.com",
    )["User"]["Username"]
    cognito_idp.create_group(UserPoolId=pid, GroupName="admins")

    cognito_idp.admin_add_user_to_group(
        UserPoolId=pid, Username="frank@example.com", GroupName="admins",
    )
    members = cognito_idp.list_users_in_group(UserPoolId=pid, GroupName="admins")["Users"]
    assert [u["Username"] for u in members] == [real_username]

    cognito_idp.admin_remove_user_from_group(
        UserPoolId=pid, Username="frank@example.com", GroupName="admins",
    )
    assert cognito_idp.list_users_in_group(UserPoolId=pid, GroupName="admins")["Users"] == []


def test_auth_codes_dict_types_are_plain_builtin_dict():
    """`_auth_codes` and `_authorization_codes` must remain plain `dict`
    instances. They're looked up by random unguessable token from a public
    OAuth2 callback with no AWS auth context — wrapping in AccountScopedDict
    would make the lookup happen under a default account, invisible to codes
    issued under any other tenant."""
    mod = _cognito_module()
    assert type(mod._auth_codes) is dict
    assert type(mod._authorization_codes) is dict


# ---------------------------------------------------------------------------
# Invitation / verification email delivery via SES
# ---------------------------------------------------------------------------

def _fetch_ses_messages():
    """Pull SES outbox via the public inspection endpoint (account 000000000000)."""
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    url = f"{endpoint}/_ministack/ses/messages"
    with urllib.request.urlopen(urllib.request.Request(url, method="GET"), timeout=5) as r:
        data = json.loads(r.read().decode())
    return data.get("messages", {}).get("000000000000", [])


def _messages_to(addr: str, type_name: str | None = None):
    msgs = _fetch_ses_messages()
    return [
        m for m in msgs
        if addr in (m.get("To") or [])
        and (type_name is None or m.get("Type") == type_name)
    ]


def test_cognito_admin_create_user_sends_invitation_email(cognito_idp):
    pid = cognito_idp.create_user_pool(
        PoolName="InvitePool",
        AdminCreateUserConfig={
            "AllowAdminCreateUserOnly": True,
            "InviteMessageTemplate": {
                "EmailSubject": "Welcome {username}!",
                "EmailMessage": "Hi {username}, your temp password is {####}.",
            },
        },
    )["UserPool"]["Id"]

    email = f"invite-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="invitee",
        UserAttributes=[{"Name": "email", "Value": email}],
        TemporaryPassword="TempPw1!aa",
        DesiredDeliveryMediums=["EMAIL"],
    )

    msgs = _messages_to(email, "CognitoInvitationMessage")
    assert len(msgs) == 1, f"expected 1 invitation message, got {len(msgs)}"
    msg = msgs[0]
    assert msg["Subject"] == "Welcome invitee!"
    body = msg["BodyText"] or msg["BodyHtml"]
    assert "TempPw1!aa" in body
    assert "invitee" in body
    # Default sender when EmailConfiguration is unset matches AWS's COGNITO_DEFAULT.
    assert msg["Source"] == "no-reply@verificationemail.com"


def _custom_message_pool(cognito_idp, lam, handler_code, **pool_kwargs):
    fname = f"custommsg-{_uuid_mod.uuid4().hex[:8]}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", handler_code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )
    fn_arn = f"arn:aws:lambda:us-east-1:000000000000:function:{fname}"
    pid = cognito_idp.create_user_pool(
        PoolName=f"pool-{fname}", LambdaConfig={"CustomMessage": fn_arn},
        **pool_kwargs,
    )["UserPool"]["Id"]
    return pid, fname


_CUSTOM_MESSAGE_HANDLER = (
    "def handler(event, context):\n"
    "    assert event['triggerSource'] == 'CustomMessage_AdminCreateUser'\n"
    "    kind = event['request']['clientMetadata'].get('notification_type', 'none')\n"
    "    if kind == 'boom':\n"
    "        raise Exception('custom message failed')\n"
    "    p = event['request']\n"
    "    event['response']['emailSubject'] = 'Hello ' + kind\n"
    "    event['response']['emailMessage'] = (\n"
    "        kind + ' ' + p['usernameParameter'] + ' ' + p['codeParameter'])\n"
    "    return event\n"
)


def test_cognito_custom_message_replaces_invitation_email(cognito_idp, lam):
    """CustomMessage_AdminCreateUser: the Lambda's emailSubject/emailMessage
    replace the template, placeholders are expanded, ClientMetadata reaches
    the event, and RESEND invokes it too."""
    pid, fname = _custom_message_pool(cognito_idp, lam, _CUSTOM_MESSAGE_HANDLER)
    try:
        email = f"cm-{_uuid_mod.uuid4().hex[:8]}@example.com"
        cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee",
            UserAttributes=[{"Name": "email", "Value": email}],
            TemporaryPassword="TempPw1!aa",
            ClientMetadata={"notification_type": "invite"},
        )
        msgs = _messages_to(email, "CognitoInvitationMessage")
        assert len(msgs) == 1
        assert msgs[0]["Subject"] == "Hello invite"
        assert (msgs[0]["BodyText"] or msgs[0]["BodyHtml"]) == "invite invitee TempPw1!aa"

        cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee", MessageAction="RESEND",
            ClientMetadata={"notification_type": "resend"},
        )
        msgs = _messages_to(email, "CognitoInvitationMessage")
        assert [m["Subject"] for m in msgs] == ["Hello invite", "Hello resend"]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_custom_message_username_is_email_in_username_attributes_pool(cognito_idp, lam):
    """The {username} left in the Lambda's emailMessage expands to the email,
    while the event's userName stays the internal Username."""
    handler = (
        "def handler(event, context):\n"
        "    p = event['request']\n"
        "    event['response']['emailSubject'] = 'Hello'\n"
        "    event['response']['emailMessage'] = (\n"
        "        'name=' + p['usernameParameter'] + ' ' + p['codeParameter']\n"
        "        + ' event=' + event['userName'])\n"
        "    return event\n"
    )
    pid, fname = _custom_message_pool(
        cognito_idp, lam, handler, UsernameAttributes=["email"],
    )
    try:
        email = f"cmun-{_uuid_mod.uuid4().hex[:8]}@example.com"
        user = cognito_idp.admin_create_user(
            UserPoolId=pid, Username=email, TemporaryPassword="TempPw1!aa",
        )["User"]
        assert user["Username"] != email
        msgs = _messages_to(email, "CognitoInvitationMessage")
        assert len(msgs) == 1
        body = msgs[0]["BodyText"] or msgs[0]["BodyHtml"]
        assert body == f"name={email} TempPw1!aa event={user['Username']}"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_custom_message_failure_fails_admin_create_user(cognito_idp, lam):
    """A throwing CustomMessage Lambda fails AdminCreateUser with
    UserLambdaValidationException and leaves no user behind."""
    pid, fname = _custom_message_pool(cognito_idp, lam, _CUSTOM_MESSAGE_HANDLER)
    try:
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(
                UserPoolId=pid, Username="invitee",
                UserAttributes=[{"Name": "email", "Value": "boom@example.com"}],
                ClientMetadata={"notification_type": "boom"},
            )
        assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
        assert exc.value.response["Error"]["Message"].startswith("CustomMessage failed with error ")
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_get_user(UserPoolId=pid, Username="invitee")
        assert exc.value.response["Error"]["Code"] == "UserNotFoundException"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_custom_message_without_required_placeholders_is_rejected(cognito_idp, lam):
    """An emailMessage missing {username} or {####} fails AdminCreateUser with
    InvalidLambdaResponseException and leaves no user behind."""
    handler = (
        "def handler(event, context):\n"
        "    event['response']['emailSubject'] = 'Hello'\n"
        "    event['response']['emailMessage'] = 'no placeholders'\n"
        "    return event\n"
    )
    pid, fname = _custom_message_pool(cognito_idp, lam, handler)
    try:
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(
                UserPoolId=pid, Username="invitee",
                UserAttributes=[{"Name": "email", "Value": "ph@example.com"}],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidLambdaResponseException"
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_get_user(UserPoolId=pid, Username="invitee")
        assert exc.value.response["Error"]["Code"] == "UserNotFoundException"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_custom_message_resend_failure_keeps_last_modified_date(cognito_idp, lam):
    """A RESEND that the Lambda rejects must not touch UserLastModifiedDate."""
    pid, fname = _custom_message_pool(cognito_idp, lam, _CUSTOM_MESSAGE_HANDLER)
    try:
        cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee",
            UserAttributes=[{"Name": "email", "Value": "resend@example.com"}],
            ClientMetadata={"notification_type": "invite"},
        )
        before = cognito_idp.admin_get_user(
            UserPoolId=pid, Username="invitee")["UserLastModifiedDate"]
        time.sleep(1.1)
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(
                UserPoolId=pid, Username="invitee", MessageAction="RESEND",
                ClientMetadata={"notification_type": "boom"},
            )
        assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
        after = cognito_idp.admin_get_user(
            UserPoolId=pid, Username="invitee")["UserLastModifiedDate"]
        assert after == before
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_custom_message_suppress_does_not_invoke_lambda(cognito_idp, lam):
    """MessageAction=SUPPRESS skips the Lambda: the handler would raise for
    'boom', so a successful call proves it was not invoked."""
    pid, fname = _custom_message_pool(cognito_idp, lam, _CUSTOM_MESSAGE_HANDLER)
    try:
        email = f"cmsup-{_uuid_mod.uuid4().hex[:8]}@example.com"
        cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee",
            UserAttributes=[{"Name": "email", "Value": email}],
            TemporaryPassword="TempPw1!aa",
            MessageAction="SUPPRESS",
            ClientMetadata={"notification_type": "boom"},
        )
        assert _messages_to(email) == []
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_custom_message_partial_response_falls_back_to_template(cognito_idp, lam):
    """A Lambda returning only emailSubject keeps the pool template body."""
    handler = (
        "def handler(event, context):\n"
        "    event['response']['emailSubject'] = 'Only subject'\n"
        "    return event\n"
    )
    pid, fname = _custom_message_pool(cognito_idp, lam, handler)
    try:
        email = f"cmpart-{_uuid_mod.uuid4().hex[:8]}@example.com"
        cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee",
            UserAttributes=[{"Name": "email", "Value": email}],
            TemporaryPassword="TempPw1!aa",
        )
        msgs = _messages_to(email, "CognitoInvitationMessage")
        assert len(msgs) == 1
        assert msgs[0]["Subject"] == "Only subject"
        body = msgs[0]["BodyText"] or msgs[0]["BodyHtml"]
        assert "invitee" in body and "TempPw1!aa" in body
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=fname)


def test_cognito_without_custom_message_uses_default_invitation(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="NoCustomMsgPool")["UserPool"]["Id"]
    try:
        email = f"nocm-{_uuid_mod.uuid4().hex[:8]}@example.com"
        cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee",
            UserAttributes=[{"Name": "email", "Value": email}],
            TemporaryPassword="TempPw1!aa",
        )
        msgs = _messages_to(email, "CognitoInvitationMessage")
        assert len(msgs) == 1
        assert "invitee" in (msgs[0]["BodyText"] or msgs[0]["BodyHtml"])
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_cognito_invitation_username_is_email_in_username_attributes_pool(cognito_idp):
    pid = cognito_idp.create_user_pool(
        PoolName="InviteEmailUsernamePool",
        UsernameAttributes=["email"],
        AdminCreateUserConfig={
            "InviteMessageTemplate": {
                "EmailSubject": "Welcome",
                "EmailMessage": "Your username is {username}, password {####}.",
            },
        },
    )["UserPool"]["Id"]

    email = f"uname-{_uuid_mod.uuid4().hex[:8]}@example.com"
    user = cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username=email,
        TemporaryPassword="TempPw1!aa",
        DesiredDeliveryMediums=["EMAIL"],
    )["User"]
    assert user["Username"] != email

    msgs = _messages_to(email, "CognitoInvitationMessage")
    assert len(msgs) == 1
    body = msgs[0]["BodyText"] or msgs[0]["BodyHtml"]
    assert f"Your username is {email}," in body
    assert user["Username"] not in body

    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username=email,
        MessageAction="RESEND",
        DesiredDeliveryMediums=["EMAIL"],
    )
    resent = _messages_to(email, "CognitoInvitationMessage")
    assert len(resent) == 2
    assert f"Your username is {email}," in (resent[1]["BodyText"] or resent[1]["BodyHtml"])


def test_cognito_admin_create_user_suppress_skips_email(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="SuppressPool")["UserPool"]["Id"]

    email = f"suppress-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="quiet",
        UserAttributes=[{"Name": "email", "Value": email}],
        TemporaryPassword="TempPw1!bb",
        MessageAction="SUPPRESS",
        DesiredDeliveryMediums=["EMAIL"],
    )

    assert _messages_to(email) == []


def test_cognito_admin_create_user_resend_sends_again(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResendPool")["UserPool"]["Id"]

    email = f"resend-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="reinv",
        UserAttributes=[{"Name": "email", "Value": email}],
        TemporaryPassword="TempPw1!cc",
        DesiredDeliveryMediums=["EMAIL"],
    )
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="reinv",
        MessageAction="RESEND",
        DesiredDeliveryMediums=["EMAIL"],
    )

    msgs = _messages_to(email, "CognitoInvitationMessage")
    assert len(msgs) == 2


def test_cognito_admin_create_user_sms_only_no_email(cognito_idp):
    """If only SMS is requested, MiniStack must not push an EMAIL invitation."""
    pid = cognito_idp.create_user_pool(PoolName="SmsOnlyPool")["UserPool"]["Id"]

    email = f"smsonly-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="smsuser",
        UserAttributes=[
            {"Name": "email", "Value": email},
            {"Name": "phone_number", "Value": "+15555550100"},
        ],
        TemporaryPassword="TempPw1!dd",
        DesiredDeliveryMediums=["SMS"],
    )

    assert _messages_to(email) == []


def test_cognito_admin_create_user_uses_pool_email_configuration(cognito_idp):
    custom_from = f"custom-{_uuid_mod.uuid4().hex[:8]}@example.com"
    pid = cognito_idp.create_user_pool(
        PoolName="CustomFromPool",
        EmailConfiguration={
            "From": custom_from,
            "ReplyToEmailAddress": "support@example.com",
            "EmailSendingAccount": "DEVELOPER",
        },
    )["UserPool"]["Id"]

    email = f"custom-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="branded",
        UserAttributes=[{"Name": "email", "Value": email}],
        TemporaryPassword="TempPw1!ee",
        DesiredDeliveryMediums=["EMAIL"],
    )

    msgs = _messages_to(email, "CognitoInvitationMessage")
    assert len(msgs) == 1
    assert msgs[0]["Source"] == custom_from


def test_cognito_signup_sends_verification_email(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="SignupVerifyPool", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="VerifyApp",
    )["UserPoolClient"]["ClientId"]

    email = f"signup-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.sign_up(
        ClientId=cid,
        Username="signer",
        Password="Sup3rSecret!",
        UserAttributes=[{"Name": "email", "Value": email}],
    )

    msgs = _messages_to(email, "CognitoVerificationMessage")
    assert len(msgs) == 1
    assert "123456" in (msgs[0]["BodyText"] or msgs[0]["BodyHtml"])


def test_cognito_forgot_password_sends_verification_email(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ForgotVerifyPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="ForgotMailApp",
    )["UserPoolClient"]["ClientId"]
    email = f"forgot-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="forgetter",
        UserAttributes=[{"Name": "email", "Value": email}, {"Name": "email_verified", "Value": "true"}],
        TemporaryPassword="TempPw1!ff",
        MessageAction="SUPPRESS",
    )

    cognito_idp.forgot_password(ClientId=cid, Username="forgetter")

    msgs = _messages_to(email, "CognitoVerificationMessage")
    assert len(msgs) == 1
    assert "654321" in (msgs[0]["BodyText"] or msgs[0]["BodyHtml"])


def test_cognito_resend_confirmation_code_sends_email(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="ResendCodePool", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="ResendCodeApp",
    )["UserPoolClient"]["ClientId"]

    email = f"resendcode-{_uuid_mod.uuid4().hex[:8]}@example.com"
    cognito_idp.sign_up(
        ClientId=cid,
        Username="resender",
        Password="Sup3rSecret!",
        UserAttributes=[{"Name": "email", "Value": email}],
    )
    cognito_idp.resend_confirmation_code(ClientId=cid, Username="resender")

    msgs = _messages_to(email, "CognitoVerificationMessage")
    assert len(msgs) == 2


def test_cognito_iss_claim_uses_pool_region():
    """Regression test for #678: JWT iss claim must reflect the pool's region.

    Creates a user pool via a client configured with eu-central-1 and verifies
    that both IdToken and AccessToken carry eu-central-1 in their iss claim,
    not the server's default us-east-1.
    """
    import boto3

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    region = "eu-central-1"
    client = boto3.client(
        "cognito-idp",
        endpoint_url=endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region,
    )

    pid = client.create_user_pool(PoolName="IssRegionPool")["UserPool"]["Id"]
    assert pid.startswith("eu-central-1_"), f"pool_id should encode region: {pid}"

    cid = client.create_user_pool_client(
        UserPoolId=pid,
        ClientName="IssRegionApp",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]

    client.admin_create_user(UserPoolId=pid, Username="isstest")
    client.admin_set_user_password(
        UserPoolId=pid, Username="isstest", Password="IssTest1!", Permanent=True
    )

    auth = client.initiate_auth(
        ClientId=cid,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "isstest", "PASSWORD": "IssTest1!"},
    )
    result = auth["AuthenticationResult"]

    def _decode_payload(token: str) -> dict:
        payload_b64 = token.split(".")[1]
        payload_b64 += "=" * (-len(payload_b64) % 4)
        return json.loads(base64.urlsafe_b64decode(payload_b64))

    id_claims = _decode_payload(result["IdToken"])
    access_claims = _decode_payload(result["AccessToken"])

    expected_iss = f"https://cognito-idp.{region}.amazonaws.com/{pid}"
    assert id_claims["iss"] == expected_iss, (
        f"IdToken iss should be {expected_iss!r}, got {id_claims['iss']!r}"
    )
    assert access_claims["iss"] == expected_iss, (
        f"AccessToken iss should be {expected_iss!r}, got {access_claims['iss']!r}"
    )


def test_cognito_pool_region_parser_govcloud():
    """`_pool_region` must accept 4-segment GovCloud / ISO region prefixes.

    Cognito is available in GovCloud (us-gov-east-1, us-gov-west-1) and the ISO
    regions. The original `_pool_region` regex (`^[a-z]+-[a-z]+-\\d+$`) only
    matched 3-segment commercial regions, so GovCloud pools silently fell back
    to `get_region()` and reproduced the iss-claim bug there.
    """
    mod = _cognito_module()
    cases = [
        ("us-east-1_abc123def", "us-east-1"),
        ("eu-central-1_abc123def", "eu-central-1"),
        ("us-gov-east-1_abc123def", "us-gov-east-1"),
        ("us-gov-west-1_abc123def", "us-gov-west-1"),
        ("us-iso-east-1_abc123def", "us-iso-east-1"),
        ("us-isob-east-1_abc123def", "us-isob-east-1"),
        ("eu-isoe-west-1_abc123def", "eu-isoe-west-1"),
        ("cn-northwest-1_abc123def", "cn-northwest-1"),
        ("ap-southeast-4_abc123def", "ap-southeast-4"),
    ]
    for pool_id, expected in cases:
        assert mod._pool_region(pool_id) == expected, (
            f"_pool_region({pool_id!r}) should return {expected!r}, got {mod._pool_region(pool_id)!r}"
        )


def _regional_cognito_client(service: str, region: str):
    import boto3

    return boto3.client(
        service,
        endpoint_url=os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566"),
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region,
    )


def test_cognito_user_pools_and_domains_are_region_scoped():
    east = _regional_cognito_client("cognito-idp", "us-east-1")
    west = _regional_cognito_client("cognito-idp", "us-west-2")
    suffix = _uuid_mod.uuid4().hex[:10]

    east_pool = east.create_user_pool(PoolName=f"shared-{suffix}")["UserPool"]["Id"]
    west_pool = west.create_user_pool(PoolName=f"shared-{suffix}")["UserPool"]["Id"]

    east_pool_ids = {
        pool["Id"]
        for page in east.get_paginator("list_user_pools").paginate(MaxResults=60)
        for pool in page["UserPools"]
    }
    west_pool_ids = {
        pool["Id"]
        for page in west.get_paginator("list_user_pools").paginate(MaxResults=60)
        for pool in page["UserPools"]
    }
    assert east_pool in east_pool_ids
    assert west_pool not in east_pool_ids
    assert west_pool in west_pool_ids
    assert east_pool not in west_pool_ids
    with pytest.raises(ClientError) as exc:
        east.describe_user_pool(UserPoolId=west_pool)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    for operation, kwargs in (
        (east.create_user_pool_client, {"UserPoolId": west_pool, "ClientName": "wrong-region"}),
        (east.admin_create_user, {"UserPoolId": west_pool, "Username": "wrong-region"}),
        (east.create_group, {"UserPoolId": west_pool, "GroupName": "wrong-region"}),
    ):
        with pytest.raises(ClientError) as exc:
            operation(**kwargs)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    domain = f"shared-{suffix}"
    east.create_user_pool_domain(UserPoolId=east_pool, Domain=domain)
    west.create_user_pool_domain(UserPoolId=west_pool, Domain=domain)
    assert east.describe_user_pool_domain(Domain=domain)["DomainDescription"]["UserPoolId"] == east_pool
    assert west.describe_user_pool_domain(Domain=domain)["DomainDescription"]["UserPoolId"] == west_pool

    second_east_pool = east.create_user_pool(PoolName=f"duplicate-{suffix}")["UserPool"]["Id"]
    with pytest.raises(ClientError) as exc:
        east.create_user_pool_domain(UserPoolId=second_east_pool, Domain=domain)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_cognito_unsigned_user_pool_operations_pin_the_owning_region():
    west = _regional_cognito_client("cognito-idp", "eu-central-1")
    suffix = _uuid_mod.uuid4().hex[:10]
    pool_id = west.create_user_pool(PoolName=f"unsigned-{suffix}", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    client_id = west.create_user_pool_client(
        UserPoolId=pool_id,
        ClientName=f"unsigned-{suffix}",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]

    west.admin_create_user(
        UserPoolId=pool_id,
        Username="challenge-user",
        TemporaryPassword="TempPass1!",
    )
    challenge = west.initiate_auth(
        ClientId=client_id,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "challenge-user", "PASSWORD": "TempPass1!"},
    )
    assert challenge["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    west.respond_to_auth_challenge(
        ClientId=client_id,
        ChallengeName="NEW_PASSWORD_REQUIRED",
        Session=challenge["Session"],
        ChallengeResponses={"USERNAME": "challenge-user", "NEW_PASSWORD": "ChallengePass1!"},
    )

    west.sign_up(
        ClientId=client_id,
        Username="public-user",
        Password="PublicPass1!",
        UserAttributes=[{"Name": "email", "Value": f"{suffix}@example.com"}],
    )
    west.resend_confirmation_code(ClientId=client_id, Username="public-user")
    west.confirm_sign_up(ClientId=client_id, Username="public-user", ConfirmationCode="123456")
    west.forgot_password(ClientId=client_id, Username="public-user")
    west.confirm_forgot_password(
        ClientId=client_id,
        Username="public-user",
        ConfirmationCode="654321",
        Password="ResetPass1!",
    )

    auth = west.initiate_auth(
        ClientId=client_id,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "public-user", "PASSWORD": "ResetPass1!"},
    )["AuthenticationResult"]
    access_token = auth["AccessToken"]
    refresh_token = auth["RefreshToken"]

    assert west.get_user(AccessToken=access_token)["Username"] == "public-user"
    west.update_user_attributes(
        AccessToken=access_token,
        UserAttributes=[{"Name": "name", "Value": "Regional User"}],
    )
    west.change_password(
        AccessToken=access_token,
        PreviousPassword="ResetPass1!",
        ProposedPassword="ChangedPass1!",
    )
    software_token = west.associate_software_token(AccessToken=access_token)
    assert software_token["SecretCode"]
    assert west.verify_software_token(
        AccessToken=access_token,
        UserCode=_totp_code(software_token["SecretCode"]),
    )["Status"] == "SUCCESS"
    west.set_user_mfa_preference(
        AccessToken=access_token,
        SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True},
    )
    refreshed = west.get_tokens_from_refresh_token(
        ClientId=client_id,
        RefreshToken=refresh_token,
    )
    assert refreshed["AuthenticationResult"]["AccessToken"]
    west.global_sign_out(AccessToken=access_token)
    west.revoke_token(Token=refresh_token, ClientId=client_id)

    west.admin_create_user(UserPoolId=pool_id, Username="delete-user")
    west.admin_set_user_password(
        UserPoolId=pool_id,
        Username="delete-user",
        Password="DeletePass1!",
        Permanent=True,
    )
    delete_access_token = west.initiate_auth(
        ClientId=client_id,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "delete-user", "PASSWORD": "DeletePass1!"},
    )["AuthenticationResult"]["AccessToken"]
    west.delete_user(AccessToken=delete_access_token)
    with pytest.raises(ClientError) as exc:
        west.admin_get_user(UserPoolId=pool_id, Username="delete-user")
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"


def test_cognito_client_and_hosted_scans_preserve_account_boundaries():
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )

    mod = _cognito_module()
    original_account = get_account_id()
    original_region = get_region()
    owner_account = "111111111111"
    foreign_account = "222222222222"
    pool_id = "us-west-2_accountscope"
    client_id = "account-scoped-client"

    try:
        mod.reset()
        set_request_account_id(owner_account)
        set_request_region("us-west-2")
        mod._user_pools[pool_id] = {"_clients": {client_id: {}}}

        set_request_account_id(foreign_account)
        set_request_region("us-east-1")
        assert mod._pool_scope_for_client(client_id) is None

        set_request_account_id(owner_account)
        assert mod._pool_scope_for_client(client_id) == (pool_id, "us-west-2")

        set_request_account_id(foreign_account)
        set_request_region("us-east-1")
        assert mod._get_pool_unscoped(pool_id) is mod._user_pools.get_scoped(
            owner_account, "us-west-2", pool_id
        )
        assert get_account_id() == owner_account
        assert get_region() == "us-west-2"

        set_request_account_id(foreign_account)
        set_request_region("us-east-1")
        found_pool_id, found_pool, found_client = mod._find_pool_by_client_id(
            client_id
        )
        assert found_pool_id == pool_id
        assert found_pool is mod._user_pools.get_scoped(
            owner_account, "us-west-2", pool_id
        )
        assert found_client == {}
        assert get_account_id() == owner_account
        assert get_region() == "us-west-2"
    finally:
        mod.reset()
        set_request_account_id(original_account)
        set_request_region(original_region)


@pytest.mark.parametrize(
    ("action", "payload_kind"),
    (
        ("GetUser", "user_pool_id"),
        ("RespondToAuthChallenge", "session"),
        ("GetUser", "access_token"),
        ("GetTokensFromRefreshToken", "refresh_token"),
        ("RevokeToken", "token"),
        ("SignUp", "client_id"),
    ),
)
def test_cognito_unsigned_idp_operations_pin_each_payload_path(
    action, payload_kind, monkeypatch
):
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )

    mod = _cognito_module()
    monkeypatch.setattr(mod, "_access_token_error", lambda _data: None)
    original_account = get_account_id()
    original_region = get_region()
    owner_account = "111111111111"
    owner_region = "eu-central-1"
    pool_id = f"{owner_region}_unsignedpin"
    client_id = "unsigned-pin-client"
    session = "unsigned-pin-session"
    opaque_token = "unsigned-pin-opaque-token"
    header = base64.urlsafe_b64encode(b'{"alg":"none"}').rstrip(b"=").decode()
    claims = base64.urlsafe_b64encode(
        json.dumps(
            {"iss": f"https://cognito-idp.{owner_region}.amazonaws.com/{pool_id}"}
        ).encode()
    ).rstrip(b"=").decode()
    access_token = f"{header}.{claims}.signature"
    payloads = {
        "user_pool_id": {"UserPoolId": pool_id},
        "session": {"Session": session},
        "access_token": {"AccessToken": access_token},
        "refresh_token": {"RefreshToken": opaque_token},
        "token": {"Token": opaque_token},
        "client_id": {"ClientId": client_id},
    }

    try:
        mod.reset()
        set_request_account_id(owner_account)
        set_request_region(owner_region)
        mod._user_pools[pool_id] = {"_clients": {client_id: {}}}
        mod._challenge_sessions[session] = {"pool_id": pool_id}
        mod._refresh_tokens[opaque_token] = {"pool_id": pool_id}

        set_request_region("us-east-1")
        assert mod._run_idp_handler(
            lambda _data: (get_account_id(), get_region()),
            action,
            payloads[payload_kind],
        ) == (owner_account, owner_region)
    finally:
        mod.reset()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_cognito_unsigned_identity_operations_pin_the_owning_region():
    west = _regional_cognito_client("cognito-identity", "us-west-2")
    east = _regional_cognito_client("cognito-identity", "us-east-1")
    pool_id = west.create_identity_pool(
        IdentityPoolName=f"regional-{_uuid_mod.uuid4().hex[:10]}",
        AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    pool_arn = _identity_pool_arn(pool_id, region="us-west-2")
    west.tag_resource(ResourceArn=pool_arn, Tags={"scope": "west"})
    assert west.list_tags_for_resource(ResourceArn=pool_arn)["Tags"] == {
        "scope": "west"
    }
    with pytest.raises(ClientError) as exc:
        east.list_tags_for_resource(ResourceArn=pool_arn)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    identity_id = west.get_id(
        AccountId="000000000000",
        IdentityPoolId=pool_id,
    )["IdentityId"]
    assert identity_id.startswith("us-west-2:")
    assert west.get_credentials_for_identity(IdentityId=identity_id)["Credentials"]["AccessKeyId"]
    assert west.get_open_id_token(IdentityId=identity_id)["Token"]
    west.unlink_identity(IdentityId=identity_id, Logins={}, LoginsToRemove=[])

    from ministack.core.responses import get_region, set_request_region

    mod = _cognito_module()
    original_region = get_region()
    try:
        for action, data in (
            ("GetId", {"IdentityPoolId": pool_id}),
            ("GetCredentialsForIdentity", {"IdentityId": identity_id}),
            ("GetOpenIdToken", {"IdentityId": identity_id}),
            ("UnlinkIdentity", {"IdentityId": identity_id}),
        ):
            set_request_region("us-east-1")
            assert mod._run_identity_handler(
                lambda _data: get_region(), action, data
            ) == "us-west-2"
    finally:
        set_request_region(original_region)

    assert pool_id not in {
        pool["IdentityPoolId"]
        for pool in east.list_identity_pools(MaxResults=60)["IdentityPools"]
    }
    with pytest.raises(ClientError) as exc:
        east.describe_identity_pool(IdentityPoolId=pool_id)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_cognito_unsigned_token_pinning_rejects_non_object_claims():
    cognito_idp = _regional_cognito_client("cognito-idp", "us-east-1")

    def _token(payload):
        header = base64.urlsafe_b64encode(b'{"alg":"none"}').rstrip(b"=").decode()
        body = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
        return f"{header}.{body}.signature"

    for payload in ([], {"iss": 123}):
        with pytest.raises(ClientError) as exc:
            cognito_idp.get_user(AccessToken=_token(payload))
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

    for token in ([], {}, 123, True):
        request = urllib.request.Request(
            ENDPOINT,
            data=json.dumps({"AccessToken": token}).encode(),
            headers={
                "Content-Type": "application/x-amz-json-1.1",
                "X-Amz-Target": "AWSCognitoIdentityProviderService.GetUser",
            },
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(request, timeout=10)
        assert exc.value.code == 400
        assert json.loads(exc.value.read())["__type"].endswith(
            "NotAuthorizedException"
        )


def test_cognito_legacy_state_self_places_by_pool_ids():
    from ministack.core.responses import (
        AccountRegionScopedDict,
        AccountScopedDict,
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )

    mod = _cognito_module()
    original_account = get_account_id()
    original_region = get_region()
    account = "111111111111"
    user_pool_id = "us-west-2_legacy123"
    identity_pool_id = "us-west-2:00000000-0000-4000-8000-000000000001"

    legacy_user_pools = AccountScopedDict()
    legacy_user_pools._data[(account, user_pool_id)] = {"Id": user_pool_id, "Name": "legacy"}
    legacy_domains = AccountScopedDict()
    legacy_domains._data[(account, "legacy-domain")] = user_pool_id
    legacy_identity_pools = AccountScopedDict()
    legacy_identity_pools._data[(account, identity_pool_id)] = {
        "IdentityPoolId": identity_pool_id,
        "IdentityPoolName": "legacy",
    }
    legacy_identity_tags = AccountScopedDict()
    legacy_identity_tags._data[(account, identity_pool_id)] = {"env": "legacy"}

    try:
        mod.reset()
        set_request_account_id(account)
        set_request_region("us-east-1")
        mod.load_persisted_state({
            "user_pools": legacy_user_pools,
            "pool_domain_map": legacy_domains,
            "identity_pools": legacy_identity_pools,
            "identity_tags": legacy_identity_tags,
        })

        assert mod._user_pools.get_scoped(account, "us-west-2", user_pool_id)["Name"] == "legacy"
        assert mod._user_pools.get_scoped(account, "us-east-1", user_pool_id) is None
        assert mod._pool_domain_map.get_scoped(account, "us-west-2", "legacy-domain") == user_pool_id
        assert mod._identity_pools.get_scoped(account, "us-west-2", identity_pool_id)[
            "IdentityPoolName"
        ] == "legacy"
        assert mod._identity_tags.get_scoped(account, "us-west-2", identity_pool_id) == {
            "env": "legacy"
        }

        v3 = AccountRegionScopedDict()
        v3.set_scoped(account, "eu-central-1", "eu-central-1_v3", {"Name": "v3"})
        mod.reset()
        mod.load_persisted_state({"user_pools": v3})
        assert mod._user_pools.get_scoped(account, "eu-central-1", "eu-central-1_v3") == {
            "Name": "v3"
        }
    finally:
        mod.reset()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_cognito_pool_arn_uses_pool_region():
    """`_pool_arn` must encode the pool's region, not the request region.

    A pool created in eu-central-1 and described from any other request context
    must still return an ARN whose region segment is `eu-central-1` — that is
    real-AWS behavior (the pool is a regional resource) and CloudFormation /
    cross-account-trust policies depend on a stable ARN.
    """
    mod = _cognito_module()
    arn = mod._pool_arn("eu-central-1_abcdef")
    assert ":cognito-idp:eu-central-1:" in arn, arn
    arn_gov = mod._pool_arn("us-gov-east-1_abcdef")
    assert ":cognito-idp:us-gov-east-1:" in arn_gov, arn_gov


def test_cognito_openid_discovery_issuer_uses_pool_region():
    """OIDC discovery's `issuer` must match the JWT `iss` — both derived from pool region.

    OIDC clients verify `iss == discovery.issuer`. If discovery returns the
    request-scope region but the JWT carries the pool-scope region, every
    standards-compliant validator rejects the token. Regression coverage for
    the same root-cause class as #678.
    """
    mod = _cognito_module()
    pool_id = "eu-central-1_abcdef123"
    # Even if the request scope says us-east-1, discovery must return eu-central-1
    # because that's what the JWT iss will encode.
    _status, _headers, body = mod.well_known_openid_configuration(pool_id, region="us-east-1", host="localhost:4566")
    doc = json.loads(body)
    assert doc["issuer"] == f"https://cognito-idp.eu-central-1.amazonaws.com/{pool_id}", doc["issuer"]


def test_cognito_user_pool_domain_cloudfront_uses_pool_region():
    """CreateUserPoolDomain / DescribeUserPoolDomain CloudFront URL must reflect the pool's region.

    Real AWS user pool domains are regional — the hosted-UI CloudFront URL is
    `{domain}.auth.{pool-region}.amazoncognito.com`. Using the request region
    would point clients at the wrong region's domain.
    """
    import boto3

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    region = "eu-central-1"
    client = boto3.client(
        "cognito-idp",
        endpoint_url=endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region,
    )
    pid = client.create_user_pool(PoolName="DomainRegionPool")["UserPool"]["Id"]
    assert pid.startswith("eu-central-1_")

    # Pool ARN should encode eu-central-1.
    desc = client.describe_user_pool(UserPoolId=pid)
    assert ":cognito-idp:eu-central-1:" in desc["UserPool"]["Arn"], desc["UserPool"]["Arn"]

    domain = f"domain-region-{pid.split('_', 1)[1].lower()}"
    create_resp = client.create_user_pool_domain(Domain=domain, UserPoolId=pid)
    # A prefix domain has no CloudFront alias target — AWS returns a null
    # CloudFrontDomain (and an empty CloudFrontDistribution on describe).
    assert not create_resp.get("CloudFrontDomain"), create_resp.get("CloudFrontDomain")
    desc_resp = client.describe_user_pool_domain(Domain=domain)
    assert desc_resp["DomainDescription"]["CloudFrontDistribution"] == "", (
        desc_resp["DomainDescription"]["CloudFrontDistribution"]
    )


def test_cognito_email_disabled_env_skips_send(cognito_idp, monkeypatch):
    """COGNITO_EMAIL_ENABLED=false must short-circuit delivery in-process."""
    mod = _cognito_module()
    ses_mod = importlib.import_module("ministack.services.ses")
    monkeypatch.setenv("COGNITO_EMAIL_ENABLED", "false")
    before = len(ses_mod._sent_emails_list())

    pool_resp = mod._create_user_pool({"PoolName": "DisabledMailPool"})
    pid = json.loads(pool_resp[2])["UserPool"]["Id"]
    email = f"disabled-{_uuid_mod.uuid4().hex[:8]}@example.com"
    mod._admin_create_user({
        "UserPoolId": pid,
        "Username": "muted",
        "UserAttributes": [{"Name": "email", "Value": email}],
        "TemporaryPassword": "TempPw1!gg",
        "DesiredDeliveryMediums": ["EMAIL"],
    })

    assert len(ses_mod._sent_emails_list()) == before


# ---------------------------------------------------------------------------
# CUSTOM_AUTH flow (DefineAuthChallenge / CreateAuthChallenge /
# VerifyAuthChallenge). Folded from test_cognito_custom_auth.py.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def clear_challenge_sessions():
    """Reset the TEST-PROCESS _challenge_sessions after each in-process unit test.

    This only clears the test process's module instance (used by the in-process
    unit tests below). It does NOT touch the server's session store; server-side
    sessions are keyed by random tokens, so they never collide across API tests.
    """
    import ministack.services.cognito as cognito_mod
    yield
    cognito_mod._challenge_sessions.clear()


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_zip(handler_code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", handler_code)
    return buf.getvalue()


def _setup_pool(cognito_idp, pool_name, lambda_config=None):
    """Create pool + client with ALLOW_CUSTOM_AUTH + enabled user. Returns (pool_id, client_id)."""
    kwargs = {"PoolName": pool_name}
    if lambda_config:
        kwargs["LambdaConfig"] = lambda_config
    pid = cognito_idp.create_user_pool(**kwargs)["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="app",
        ExplicitAuthFlows=["ALLOW_CUSTOM_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid,
        Username="user@example.com",
        MessageAction="SUPPRESS",
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="user@example.com", Password="Pass1234!", Permanent=True
    )
    return pid, cid


def _create_lambda(lam, fn_name, handler_code):
    """Deploy a Python Lambda function and return its ARN."""
    try:
        lam.delete_function(FunctionName=fn_name)
    except Exception:
        pass
    lam.create_function(
        FunctionName=fn_name,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/service-role/lambda-role",
        Handler="index.handler",
        Code={"ZipFile": _make_zip(handler_code)},
    )
    return lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]


# ── Test 1: InitiateAuth CUSTOM_AUTH, no Lambda triggers configured ────────────

def test_custom_auth_initiate_no_trigger(cognito_idp):
    """When no CreateAuthChallenge Lambda is configured, return the default PROVIDE_AUTH_PARAMETERS challenge."""
    pid, cid = _setup_pool(cognito_idp, "NoTriggerPool")

    resp = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )

    assert resp["ChallengeName"] == "CUSTOM_CHALLENGE"
    assert "Session" in resp
    assert len(resp["Session"]) > 10  # non-empty, real-looking token
    assert resp["ChallengeParameters"].get("challenge") == "PROVIDE_AUTH_PARAMETERS"


# ── Test 2: InitiateAuth with CreateAuthChallenge Lambda ─────────────────────

def test_custom_auth_initiate_with_create_trigger(cognito_idp, lam):
    """CreateAuthChallenge Lambda is invoked; its publicChallengeParameters are returned."""
    create_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'MAGIC_LINK', 'emailIdentifier': 'A1'}\n"
        "    return event\n"
    )
    fn_arn = _create_lambda(lam, "create-auth-basic", create_handler)
    pid, cid = _setup_pool(cognito_idp, "CreateTriggerPool", {"CreateAuthChallenge": fn_arn})

    resp = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )

    assert resp["ChallengeName"] == "CUSTOM_CHALLENGE"
    assert resp["ChallengeParameters"]["challenge"] == "MAGIC_LINK"
    assert resp["ChallengeParameters"]["emailIdentifier"] == "A1"


# ── Test 3: InitiateAuth — user not found ────────────────────────────────────

def test_custom_auth_user_not_found(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="NfPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_CUSTOM_AUTH"],
    )["UserPoolClient"]["ClientId"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid,
            AuthFlow="CUSTOM_AUTH",
            AuthParameters={"USERNAME": "notfound@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"


# ── Test 4: InitiateAuth — user disabled ─────────────────────────────────────

def test_custom_auth_user_disabled(cognito_idp):
    pid, cid = _setup_pool(cognito_idp, "DisabledPool")
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="user@example.com")

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid,
            AuthFlow="CUSTOM_AUTH",
            AuthParameters={"USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"


# ── Test 5: InitiateAuth — client missing ALLOW_CUSTOM_AUTH ──────────────────

def test_custom_auth_client_missing_explicit_flow(cognito_idp):
    """Client without ALLOW_CUSTOM_AUTH in ExplicitAuthFlows is rejected."""
    pid = cognito_idp.create_user_pool(PoolName="WrongFlowPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],  # no ALLOW_CUSTOM_AUTH
    )["UserPoolClient"]["ClientId"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid,
            AuthFlow="CUSTOM_AUTH",
            AuthParameters={"USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "CUSTOM_AUTH is not enabled for the client."


@pytest.mark.parametrize("flows", [None, ["ADMIN_NO_SRP_AUTH"], ["USER_PASSWORD_AUTH"]])
def test_custom_auth_enabled_without_allow_entries(cognito_idp, flows):
    """A client without ALLOW_ entries in ExplicitAuthFlows keeps CUSTOM_AUTH enabled."""
    pid = cognito_idp.create_user_pool(PoolName="CustomAuthDefaultPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", **({"ExplicitAuthFlows": flows} if flows else {}),
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    answer = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="CUSTOM_AUTH", AuthParameters={"USERNAME": "alice"})
    assert answer["ResponseMetadata"]["HTTPStatusCode"] == 200


_FLOW_REFUSALS = {
    "USER_PASSWORD_AUTH": "USER_PASSWORD_AUTH flow not enabled for this client",
    "ADMIN_USER_PASSWORD_AUTH": "Auth flow not enabled for this client",
    "ADMIN_NO_SRP_AUTH": "Auth flow not enabled for this client",
    "CUSTOM_AUTH": "CUSTOM_AUTH is not enabled for the client.",
}


def _sign_in_with_each_flow(call, flows):
    """{auth flow: the InitiateAuth / AdminInitiateAuth answer} on a new client with these ExplicitAuthFlows."""
    pid = call("CreateUserPool", PoolName="AuthFlowsPool")["UserPool"]["Id"]
    call("AdminCreateUser", UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    call("AdminSetUserPassword", UserPoolId=pid, Username="alice", Password="Passw0rd!", Permanent=True)
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="app",
               ExplicitAuthFlows=flows)["UserPoolClient"]["ClientId"]
    password = {"USERNAME": "alice", "PASSWORD": "Passw0rd!"}
    return {flow: call("AdminInitiateAuth" if flow.startswith("ADMIN") else "InitiateAuth",
                       UserPoolId=pid, ClientId=cid, AuthFlow=flow,
                       AuthParameters={"USERNAME": "alice"} if flow == "CUSTOM_AUTH" else password)
            for flow in _FLOW_REFUSALS}


@pytest.mark.parametrize("flows, enabled", [
    (["ALLOW_REFRESH_TOKEN_AUTH"], set()),
    (["ALLOW_USER_PASSWORD_AUTH"], {"USER_PASSWORD_AUTH"}),
    (["ALLOW_ADMIN_USER_PASSWORD_AUTH"], {"ADMIN_USER_PASSWORD_AUTH", "ADMIN_NO_SRP_AUTH"}),
    (["ALLOW_CUSTOM_AUTH"], {"CUSTOM_AUTH"}),
    (["ADMIN_NO_SRP_AUTH"], {"ADMIN_USER_PASSWORD_AUTH", "ADMIN_NO_SRP_AUTH", "CUSTOM_AUTH"}),
    (["USER_PASSWORD_AUTH"], {"USER_PASSWORD_AUTH", "CUSTOM_AUTH"}),
    ([], set(_FLOW_REFUSALS)),
])
def test_cognito_explicit_auth_flows_enable_each_flow_under_auth(monkeypatch, flows, enabled):
    _, call = _idp_in_process(monkeypatch, auth=True)
    for flow, answer in _sign_in_with_each_flow(call, flows).items():
        if flow in enabled:
            assert not isinstance(answer, tuple), (flow, answer)
        else:
            assert answer == ("InvalidParameterException", _FLOW_REFUSALS[flow]), flow


def test_cognito_password_flows_not_checked_without_auth(monkeypatch):
    _, call = _idp_in_process(monkeypatch, auth=False)
    answers = _sign_in_with_each_flow(call, ["ALLOW_REFRESH_TOKEN_AUTH"])
    assert answers.pop("CUSTOM_AUTH") == ("InvalidParameterException", _FLOW_REFUSALS["CUSTOM_AUTH"])
    for answer in answers.values():
        assert "AuthenticationResult" in answer


# ── Test 6: RespondToAuthChallenge — missing Session ─────────────────────────

def test_custom_auth_respond_missing_session(cognito_idp):
    pid, cid = _setup_pool(cognito_idp, "MissingSessionPool")

    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


# ── Test 7: RespondToAuthChallenge — invalid session token ───────────────────

def test_custom_auth_respond_invalid_session(cognito_idp):
    pid, cid = _setup_pool(cognito_idp, "InvalidSessionPool")

    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session="invalid-session-token-1234567890",
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


# ── Test 8: Session expiry — in-process unit test ────────────────────────────
# Cannot be driven over HTTP: the test process can't fast-forward the server's
# session clock, and there's no API to do so. Test the helper directly.

def test_custom_auth_session_expiry_in_process():
    import ministack.services.cognito as cognito_mod

    token, session = cognito_mod._create_challenge_session(
        "us-east-1_pool", "client123", "user@example.com"
    )
    # Live session resolves cleanly.
    got, err = cognito_mod._get_challenge_session(token)
    assert got is session and err is None

    # Expire it, then confirm _get_challenge_session rejects and evicts it.
    session["expires_at"] = time.time() - 1  # in the past
    got, err = cognito_mod._get_challenge_session(token)
    assert got is None
    assert "expired" in err.lower()
    assert cognito_mod._challenge_sessions.get(token) is None


# ── Test 9: Full flow — correct answer, tokens issued ────────────────────────

def test_custom_auth_full_flow_issue_tokens(cognito_idp, lam):
    """InitiateAuth → RespondToAuthChallenge with correct answer → AuthenticationResult."""
    create_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'MAGIC_LINK'}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-full-flow", create_handler)
    verify_arn = _create_lambda(lam, "verify-full-flow", verify_handler)
    define_arn = _create_lambda(lam, "define-full-flow", define_handler)

    pid, cid = _setup_pool(cognito_idp, "FullFlowPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeName"] == "CUSTOM_CHALLENGE"
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "SECRETCODE", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step2
    result = step2["AuthenticationResult"]
    assert "AccessToken" in result
    assert "IdToken" in result
    assert "RefreshToken" in result


# ── Test 10: Wrong answer → failAuthentication, session cleared ───────────────

def test_custom_auth_wrong_answer_fail_auth(cognito_idp, lam):
    create_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'MAGIC_LINK'}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = False\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-fail-auth", create_handler)
    verify_arn = _create_lambda(lam, "verify-fail-auth", verify_handler)
    define_arn = _create_lambda(lam, "define-fail-auth", define_handler)

    pid, cid = _setup_pool(cognito_idp, "FailAuthPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step1["Session"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "WRONGCODE", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

    # Prove the session was cleared server-side: retrying with the same token
    # is now rejected as a non-existent session (verified via the API).
    with pytest.raises(ClientError) as exc2:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "STILLWRONG", "USERNAME": "user@example.com"},
        )
    assert exc2.value.response["Error"]["Code"] == "InvalidParameterException"


# ── Test 11: Multi-round — magic link then SMS OTP ────────────────────────────

def test_custom_auth_multi_round(cognito_idp, lam):
    """Three steps: InitiateAuth → Respond(magic link) → Respond(SMS OTP) → tokens."""
    create_handler = (
        "def handler(event, ctx):\n"
        "    answered_count = len([c for c in event['request']['session'] if c.get('challengeResult')])\n"
        "    if answered_count == 0:\n"
        "        event['response']['publicChallengeParameters'] = {'round': '1', 'challenge': 'MAGIC_LINK'}\n"
        "    else:\n"
        "        event['response']['publicChallengeParameters'] = {'round': str(answered_count + 1), 'challenge': 'SMS_OTP'}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    answered = [s for s in session if s.get('challengeResult') is not None]\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif len(answered) >= 2:\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-multi", create_handler)
    verify_arn = _create_lambda(lam, "verify-multi", verify_handler)
    define_arn = _create_lambda(lam, "define-multi", define_handler)

    pid, cid = _setup_pool(cognito_idp, "MultiRoundPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeParameters"]["challenge"] == "MAGIC_LINK"
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "magic-link-code", "USERNAME": "user@example.com"},
    )
    assert step2.get("ChallengeName") == "CUSTOM_CHALLENGE"
    assert step2["ChallengeParameters"]["challenge"] == "SMS_OTP"
    assert step2["Session"] == session  # SAME token — never re-generated

    step3 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "123456", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step3


# ── Test 12: Lambda not found — session preserved for retry ──────────────────

def test_custom_auth_lambda_not_found_session_preserved(cognito_idp):
    # Only VerifyAuthChallengeResponse points at a non-existent Lambda.
    pid, cid = _setup_pool(cognito_idp, "LambdaNotFoundPool", {
        "VerifyAuthChallengeResponse": "arn:aws:lambda:us-east-1:000000000000:function:does-not-exist",
    })

    resp = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = resp["Session"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidLambdaResponseException"

    # Session preserved — a retry with the same token reaches the trigger again
    with pytest.raises(ClientError) as exc2:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc2.value.response["Error"]["Code"] == "InvalidLambdaResponseException"


# ── Test 13: Lambda crashes — session preserved ───────────────────────────────

def test_custom_auth_lambda_crash_session_preserved(cognito_idp, lam):
    broken = "def handler(event, ctx):\n    raise RuntimeError('boom')\n"
    verify_arn = _create_lambda(lam, "verify-crash", broken)

    pid, cid = _setup_pool(cognito_idp, "CrashPool", {
        "VerifyAuthChallengeResponse": verify_arn,
    })

    resp = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = resp["Session"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidLambdaResponseException"

    # Session preserved — retry reaches the crashing trigger again
    with pytest.raises(ClientError) as exc2:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc2.value.response["Error"]["Code"] == "InvalidLambdaResponseException"


# ── Test 14: AdminInitiateAuth CUSTOM_AUTH ────────────────────────────────────

def test_custom_auth_admin_initiate(cognito_idp):
    pid, cid = _setup_pool(cognito_idp, "AdminInitPool")

    resp = cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert resp["ChallengeName"] == "CUSTOM_CHALLENGE"
    assert "Session" in resp


# ── Test 15: AdminRespondToAuthChallenge CUSTOM_CHALLENGE ─────────────────────

def test_custom_auth_admin_respond(cognito_idp, lam):
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    verify_arn = _create_lambda(lam, "verify-admin", verify_handler)
    define_arn = _create_lambda(lam, "define-admin", define_handler)

    pid, cid = _setup_pool(cognito_idp, "AdminRespondPool", {
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step1["Session"]

    step2 = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "code", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step2


# ── Test 16: ClientMetadata is top-level, propagated to Lambda ────────────────

def test_custom_auth_client_metadata_propagated(cognito_idp, lam):
    """ClientMetadata is a top-level InitiateAuth field, not inside AuthParameters."""
    create_handler = (
        "def handler(event, ctx):\n"
        "    meta = event['request'].get('clientMetadata', {})\n"
        "    event['response']['publicChallengeParameters'] = {'signInMethod': meta.get('signInMethod', 'unknown')}\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-meta", create_handler)
    pid, cid = _setup_pool(cognito_idp, "MetaPool", {"CreateAuthChallenge": create_arn})

    resp = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
        ClientMetadata={"signInMethod": "MAGIC_LINK"},
    )
    assert resp["ChallengeParameters"]["signInMethod"] == "MAGIC_LINK"


# ── Test 17: Session persists across get_state/restore_state — in-process ────

def test_custom_auth_session_persistence():
    import ministack.services.cognito as cognito_mod

    token, _session = cognito_mod._create_challenge_session(
        "us-east-1_pool", "client123", "user@example.com"
    )
    assert cognito_mod._challenge_sessions.get(token) is not None

    # Save, clear, restore.
    state = cognito_mod.get_state()
    cognito_mod._challenge_sessions.clear()
    assert cognito_mod._challenge_sessions.get(token) is None
    cognito_mod.load_persisted_state(state)
    assert cognito_mod._challenge_sessions.get(token) is not None


# ── Test 18: Concurrent sessions for same user ───────────────────────────────

def test_custom_auth_concurrent_sessions(cognito_idp, lam):
    """Two parallel auth flows for the same user get independent, usable tokens."""
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-concurrent", define_handler)
    verify_arn = _create_lambda(lam, "verify-concurrent", verify_handler)

    pid, cid = _setup_pool(cognito_idp, "ConcurrentPool", {
        "DefineAuthChallenge": define_arn,
        "VerifyAuthChallengeResponse": verify_arn,
    })

    s1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )["Session"]
    s2 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )["Session"]

    assert s1 != s2

    # Both tokens are live and independent — complete each to tokens
    r1 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid, ChallengeName="CUSTOM_CHALLENGE", Session=s1,
        ChallengeResponses={"ANSWER": "", "USERNAME": "user@example.com"},
    )
    r2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid, ChallengeName="CUSTOM_CHALLENGE", Session=s2,
        ChallengeResponses={"ANSWER": "", "USERNAME": "user@example.com"},
    )
    # Each session should issue tokens independently (DefineAuthChallenge sees a completed challenge)
    assert "AuthenticationResult" in r1
    assert "AuthenticationResult" in r2


# ── Test 19: LambdaConfig keys stored correctly ───────────────────────────────

def test_custom_auth_lambda_config_stored(cognito_idp):
    """Pool LambdaConfig stores DefineAuthChallenge, CreateAuthChallenge, VerifyAuthChallengeResponse."""
    define_arn = "arn:aws:lambda:us-east-1:000000000000:function:define"
    create_arn = "arn:aws:lambda:us-east-1:000000000000:function:create"
    verify_arn = "arn:aws:lambda:us-east-1:000000000000:function:verify"

    pid = cognito_idp.create_user_pool(
        PoolName="LambdaConfigPool",
        LambdaConfig={
            "DefineAuthChallenge": define_arn,
            "CreateAuthChallenge": create_arn,
            "VerifyAuthChallengeResponse": verify_arn,
        },
    )["UserPool"]["Id"]

    desc = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    cfg = desc["LambdaConfig"]
    assert cfg["DefineAuthChallenge"] == define_arn
    assert cfg["CreateAuthChallenge"] == create_arn
    assert cfg["VerifyAuthChallengeResponse"] == verify_arn


# ── Test 20: DefineAuth unexpected response — session cleared ─────────────────

def test_custom_auth_define_unexpected_response_clears_session(cognito_idp, lam):
    """DefineAuthChallenge with all-false response and no challengeName clears session."""
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    else:\n"
        "        pass\n"
        "    return event\n"
    )
    verify_arn = _create_lambda(lam, "verify-unexpected", verify_handler)
    define_arn = _create_lambda(lam, "define-unexpected", define_handler)

    pid, cid = _setup_pool(cognito_idp, "UnexpectedPool", {
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    resp = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = resp["Session"]

    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidLambdaResponseException"

    # Session cleared
    with pytest.raises(ClientError) as exc2:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc2.value.response["Error"]["Code"] == "InvalidParameterException"


# ── Test 21: Empty ANSWER is forwarded to Lambda ────────────────────────────

def test_custom_auth_empty_answer_passed_to_lambda(cognito_idp, lam):
    """Empty ANSWER must not be rejected by the emulator — Lambda handles it."""
    verify_handler = (
        "def handler(event, ctx):\n"
        "    answer = event['request'].get('challengeAnswer', '')\n"
        "    event['response']['answerCorrect'] = len(answer) == 0\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    verify_arn = _create_lambda(lam, "verify-empty-answer", verify_handler)
    define_arn = _create_lambda(lam, "define-empty-answer", define_handler)

    pid, cid = _setup_pool(cognito_idp, "EmptyAnswerPool", {
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step2


# ── Test 22: DefineAuth issues tokens at InitiateAuth (zero-round bypass) ────

def test_custom_auth_define_issues_tokens_at_initiate(cognito_idp, lam):
    """DefineAuthChallenge returning issueTokens=True at InitiateAuth bypasses the challenge."""
    define_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['issueTokens'] = True\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-bypass", define_handler)
    pid, cid = _setup_pool(cognito_idp, "BypassPool", {"DefineAuthChallenge": define_arn})

    resp = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    # Tokens issued directly from InitiateAuth
    assert "AuthenticationResult" in resp
    assert "AccessToken" in resp["AuthenticationResult"]


# ── Test 23: Session cleared after issueTokens=True ──────────────────────────

def test_custom_auth_session_cleared_after_tokens_issued(cognito_idp, lam):
    """Session is deleted after AuthenticationResult — verified via the API."""
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    verify_arn = _create_lambda(lam, "verify-cleanup", verify_handler)
    define_arn = _create_lambda(lam, "define-cleanup", define_handler)

    pid, cid = _setup_pool(cognito_idp, "CleanupPool", {
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session_token = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session_token,
        ChallengeResponses={"ANSWER": "code", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step2

    # Session cleaned up after tokens issued
    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session_token,
            ChallengeResponses={"ANSWER": "test", "USERNAME": "user@example.com"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


# ── Test 24: ClientMetadata propagated to VerifyAuthChallenge ────────────────

def test_custom_auth_client_metadata_propagated_to_verify(cognito_idp, lam):
    """ClientMetadata passed in RespondToAuthChallenge reaches VerifyAuthChallenge Lambda."""
    verify_handler = (
        "def handler(event, ctx):\n"
        "    meta = event['request'].get('clientMetadata', {})\n"
        "    if meta.get('signInMethod') == 'MAGIC_LINK':\n"
        "        event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    verify_arn = _create_lambda(lam, "verify-meta-respond", verify_handler)
    define_arn = _create_lambda(lam, "define-meta-respond", define_handler)

    pid, cid = _setup_pool(cognito_idp, "MetaRespondPool", {
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "code", "USERNAME": "user@example.com"},
        ClientMetadata={"signInMethod": "MAGIC_LINK"},
    )
    assert "AuthenticationResult" in step2




# ── Test 24b: CUSTOM_WITH_SRP — DefineAuth PASSWORD_VERIFIER is built-in ───────

def test_custom_auth_with_srp_returns_password_verifier_params(cognito_idp, lam):
    """Amplify CUSTOM_WITH_SRP: InitiateAuth+SRP_A yields PASSWORD_VERIFIER with SRP params."""
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if (len(session) == 1\n"
        "            and session[0].get('challengeName') == 'SRP_A'\n"
        "            and session[0].get('challengeResult')):\n"
        "        event['response']['challengeName'] = 'PASSWORD_VERIFIER'\n"
        "    elif (len(session) >= 2\n"
        "            and session[1].get('challengeName') == 'PASSWORD_VERIFIER'\n"
        "            and session[1].get('challengeResult')):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-custom-srp-init", define_handler)
    pid, cid = _setup_pool(cognito_idp, "CustomSrpInitPool", {
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={
            "USERNAME": "user@example.com",
            "CHALLENGE_NAME": "SRP_A",
            "SRP_A": "ab" * 128,
        },
        ClientMetadata={"deviceKeys": "[]"},
    )
    assert step1["ChallengeName"] == "PASSWORD_VERIFIER"
    params = step1["ChallengeParameters"]
    assert params.get("USER_ID_FOR_SRP") == "user@example.com"
    assert "SALT" in params and params["SALT"]
    assert "SRP_B" in params and params["SRP_B"]
    assert "SECRET_BLOCK" in params and params["SECRET_BLOCK"]


def test_custom_auth_with_srp_full_flow_issues_tokens(cognito_idp, lam):
    """CUSTOM_AUTH SRP_A → PASSWORD_VERIFIER respond → tokens (no CreateAuth in between)."""
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if (len(session) == 1\n"
        "            and session[0].get('challengeName') == 'SRP_A'\n"
        "            and session[0].get('challengeResult')):\n"
        "        event['response']['challengeName'] = 'PASSWORD_VERIFIER'\n"
        "    elif (len(session) >= 2\n"
        "            and session[1].get('challengeName') == 'PASSWORD_VERIFIER'\n"
        "            and session[1].get('challengeResult')):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-custom-srp-full", define_handler)
    pid, cid = _setup_pool(cognito_idp, "CustomSrpFullPool", {
        "DefineAuthChallenge": define_arn,
    })

    def respond(password):
        a, big_a = _srp_a()
        step1 = cognito_idp.initiate_auth(
            ClientId=cid,
            AuthFlow="CUSTOM_AUTH",
            AuthParameters={
                "USERNAME": "user@example.com",
                "CHALLENGE_NAME": "SRP_A",
                "SRP_A": format(big_a, "x"),
            },
        )
        assert step1["ChallengeName"] == "PASSWORD_VERIFIER"
        return cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="PASSWORD_VERIFIER",
            Session=step1["Session"],
            ChallengeResponses=_srp_responses(pid, step1["ChallengeParameters"], password, a, big_a),
        )

    step2 = respond("Pass1234!")
    assert "AccessToken" in step2["AuthenticationResult"]

    # The built-in step verifies the proof like USER_SRP_AUTH does.
    with pytest.raises(ClientError) as exc:
        respond("Wrong1234!")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"


@pytest.mark.parametrize("admin", [False, True], ids=["respond", "admin-respond"])
@pytest.mark.parametrize("handle", ["user-srp-secret-block", "custom-with-srp-pending-verifier"])
def test_custom_challenge_refuses_a_session_awaiting_a_password_proof(cognito_idp, lam, handle, admin):
    """CUSTOM_CHALLENGE only answers a custom challenge: a pending PASSWORD_VERIFIER,
    whether the USER_SRP_AUTH SECRET_BLOCK or a CUSTOM_WITH_SRP Session, is refused
    before any trigger runs, so the answer cannot stand in for the password proof."""
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if session and session[-1].get('challengeName') == 'SRP_A':\n"
        "        event['response']['challengeName'] = 'PASSWORD_VERIFIER'\n"
        "    elif session and session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    elif not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    pid, _ = _setup_pool(cognito_idp, "CustomSrpBypassPool", {
        "VerifyAuthChallengeResponse": _create_lambda(lam, "verify-srp-bypass", verify_handler),
        "DefineAuthChallenge": _create_lambda(lam, "define-srp-bypass", define_handler),
    })
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="srp-and-custom",
        ExplicitAuthFlows=["ALLOW_USER_SRP_AUTH", "ALLOW_CUSTOM_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    srp_a = format(_srp_a()[1], "x")
    if handle == "user-srp-secret-block":
        started = cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_SRP_AUTH",
            AuthParameters={"USERNAME": "user@example.com", "SRP_A": srp_a})
        session = started["ChallengeParameters"]["SECRET_BLOCK"]
    else:
        started = cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="CUSTOM_AUTH",
            AuthParameters={"USERNAME": "user@example.com", "CHALLENGE_NAME": "SRP_A", "SRP_A": srp_a})
        session = started["Session"]
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"

    respond = {"ClientId": cid, "ChallengeName": "CUSTOM_CHALLENGE", "Session": session,
               "ChallengeResponses": {"USERNAME": "user@example.com", "ANSWER": "anything"}}
    with pytest.raises(ClientError) as exc:
        if admin:
            cognito_idp.admin_respond_to_auth_challenge(UserPoolId=pid, **respond)
        else:
            cognito_idp.respond_to_auth_challenge(**respond)
    # No AWS measurement of this mismatch; the emulator's error for an unusable session.
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "Session does not exist"


def test_custom_auth_define_receives_client_metadata(cognito_idp, lam):
    """ClientMetadata on RespondToAuthChallenge is passed into DefineAuthChallenge."""
    create_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'OTP'}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    meta = event['request'].get('clientMetadata') or {}\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult') and meta.get('customChallengeName') == 'OTP_MFA':\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-define-meta", create_handler)
    verify_arn = _create_lambda(lam, "verify-define-meta", verify_handler)
    define_arn = _create_lambda(lam, "define-define-meta", define_handler)

    pid, cid = _setup_pool(cognito_idp, "DefineMetaPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "123456", "USERNAME": "user@example.com"},
        ClientMetadata={"customChallengeName": "OTP_MFA"},
    )
    assert "AuthenticationResult" in step2


# ── Test 25: UpdateUserPool stores CUSTOM_AUTH LambdaConfig keys ──────────────

def test_custom_auth_lambda_config_stored_via_update(cognito_idp):
    """UpdateUserPool also stores DefineAuthChallenge, CreateAuthChallenge, VerifyAuthChallengeResponse."""
    pid = cognito_idp.create_user_pool(PoolName="UpdateLambdaPool")["UserPool"]["Id"]

    define_arn = "arn:aws:lambda:us-east-1:000000000000:function:define-update"
    create_arn = "arn:aws:lambda:us-east-1:000000000000:function:create-update"
    verify_arn = "arn:aws:lambda:us-east-1:000000000000:function:verify-update"

    cognito_idp.update_user_pool(
        UserPoolId=pid,
        LambdaConfig={
            "DefineAuthChallenge": define_arn,
            "CreateAuthChallenge": create_arn,
            "VerifyAuthChallengeResponse": verify_arn,
        },
    )

    desc = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    cfg = desc["LambdaConfig"]
    assert cfg["DefineAuthChallenge"] == define_arn
    assert cfg["CreateAuthChallenge"] == create_arn
    assert cfg["VerifyAuthChallengeResponse"] == verify_arn


# ── Test 26: User with empty Attributes list ─────────────────────────────────

def test_custom_auth_user_no_attributes(cognito_idp):
    """User created with no UserAttributes still completes CUSTOM_AUTH initiate."""
    pid = cognito_idp.create_user_pool(PoolName="NoAttrsPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_CUSTOM_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="bare@example.com",
        MessageAction="SUPPRESS",
    )

    resp = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "bare@example.com"},
    )
    assert resp["ChallengeName"] == "CUSTOM_CHALLENGE"


# ── Test 27: DefineAuthChallenge present, CreateAuthChallenge absent ──────────

def test_custom_auth_define_present_create_absent(cognito_idp, lam):
    """DefineAuthChallenge configured but no CreateAuthChallenge — default challenge used."""
    define_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-no-create", define_handler)
    pid, cid = _setup_pool(cognito_idp, "DefineOnlyPool", {"DefineAuthChallenge": define_arn})

    resp = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert resp["ChallengeName"] == "CUSTOM_CHALLENGE"
    assert resp["ChallengeParameters"].get("challenge") == "PROVIDE_AUTH_PARAMETERS"


# ── Test 28: Session list grows correctly across rounds ───────────────────────

def test_custom_auth_session_list_grows_across_rounds(cognito_idp, lam):
    """Each round appends one entry to session['challenges']; DefineAuth sees the correct history.
    The first CreateAuthChallenge sees an empty session (AWS parity), so round == "0"."""
    define_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if not session:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    elif session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['failAuthentication'] = True\n"
        "    return event\n"
    )
    create_handler = (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'MAGIC_LINK', 'round': str(len(session))}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-session-growth", define_handler)
    create_arn = _create_lambda(lam, "create-session-growth", create_handler)
    verify_arn = _create_lambda(lam, "verify-session-growth", verify_handler)

    pid, cid = _setup_pool(cognito_idp, "SessionGrowthPool", {
        "DefineAuthChallenge": define_arn,
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeParameters"]["round"] == "0"
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "code", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step2


# ── Test 29: Max challenge attempts exceeded ─────────────────────────────────

def test_custom_auth_max_attempts_exceeded(cognito_idp, lam):
    """Exceeded max attempts terminates with NotAuthorizedException."""
    create_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'TEST'}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = False\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-max-attempts", create_handler)
    verify_arn = _create_lambda(lam, "verify-max-attempts", verify_handler)
    define_arn = _create_lambda(lam, "define-max-attempts", define_handler)

    pid, cid = _setup_pool(cognito_idp, "MaxAttemptsPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step1["Session"]

    # Keep answering until max attempts exceeded
    last_exc = None
    for i in range(5):
        try:
            cognito_idp.respond_to_auth_challenge(
                ClientId=cid,
                ChallengeName="CUSTOM_CHALLENGE",
                Session=session,
                ChallengeResponses={"ANSWER": f"attempt{i}", "USERNAME": "user@example.com"},
            )
        except ClientError as e:
            last_exc = e
            if e.response["Error"]["Code"] == "NotAuthorizedException":
                break

    assert last_exc is not None
    assert last_exc.response["Error"]["Code"] == "NotAuthorizedException"


# ── Test: issueTokens on cap-boundary attempt must win over MaxAttempts ──────

def test_custom_auth_issue_tokens_on_third_attempt_boundary(cognito_idp, lam):
    """A correct answer on attempt N == MAX_CHALLENGE_ATTEMPTS must issue
    tokens, not be rejected for hitting the cap.

    Regression for the order-of-checks bug: the cap is meant to prevent a
    NEXT (4th) round, not penalize success on the boundary. Define returns
    issueTokens=True only after the 3rd answer; the prior buggy ordering
    rejected with `Max authentication attempts exceeded` before reaching the
    issueTokens branch.
    """
    create_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'challenge': 'TEST'}\n"
        "    return event\n"
    )
    verify_handler = (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = True\n"
        "    return event\n"
    )
    define_handler = (
        "def handler(event, ctx):\n"
        "    answered = sum(1 for c in event['request']['session']"
        " if c.get('challengeResult') is not None)\n"
        # Issue tokens exactly on the 3rd answered attempt (cap boundary).
        "    if answered >= 3:\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-boundary", create_handler)
    verify_arn = _create_lambda(lam, "verify-boundary", verify_handler)
    define_arn = _create_lambda(lam, "define-boundary", define_handler)

    pid, cid = _setup_pool(cognito_idp, "BoundaryPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    session = step["Session"]
    # Answer 3 times — the 3rd must issue tokens, not hit the cap.
    last = None
    for i in range(3):
        last = cognito_idp.respond_to_auth_challenge(
            ClientId=cid,
            ChallengeName="CUSTOM_CHALLENGE",
            Session=session,
            ChallengeResponses={"ANSWER": f"attempt{i}", "USERNAME": "user@example.com"},
        )
        session = last.get("Session", session)
    assert "AuthenticationResult" in last, last
    assert last["AuthenticationResult"].get("AccessToken")


# ── Test 30: Issue #725 reproduction ─────────────────────────────────────────

def test_custom_auth_issue_725_repro(cognito_idp, lam):
    """Exact reproduction from ministackorg/ministack#725 — exercises session[] and private-param carry-through."""
    define = (
        "def handler(event, ctx):\n"
        "    s = event['request']['session']\n"
        "    if not s:\n"
        "        event['response'].update(challengeName='CUSTOM_CHALLENGE', issueTokens=False, failAuthentication=False)\n"
        "    elif s[-1].get('challengeResult'):\n"
        "        event['response'].update(issueTokens=True, failAuthentication=False)\n"
        "    else:\n"
        "        event['response'].update(issueTokens=False, failAuthentication=True)\n"
        "    return event\n"
    )
    create = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'type': 'MAGIC_LINK'}\n"
        "    event['response']['privateChallengeParameters'] = {'answer': 'expected-token'}\n"
        "    event['response']['challengeMetadata'] = 'MAGIC_LINK'\n"
        "    return event\n"
    )
    verify = (
        "def handler(event, ctx):\n"
        "    expected = event['request']['privateChallengeParameters']['answer']\n"
        "    event['response']['answerCorrect'] = (event['request']['challengeAnswer'] == expected)\n"
        "    return event\n"
    )
    define_arn = _create_lambda(lam, "define-725", define)
    create_arn = _create_lambda(lam, "create-725", create)
    verify_arn = _create_lambda(lam, "verify-725", verify)

    pid = cognito_idp.create_user_pool(PoolName="repro-725", LambdaConfig={
        "DefineAuthChallenge": define_arn,
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
    })["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c",
        ExplicitAuthFlows=["ALLOW_CUSTOM_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")

    r1 = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "alice"},
    )
    assert r1["ChallengeName"] == "CUSTOM_CHALLENGE"
    assert r1["ChallengeParameters"]["type"] == "MAGIC_LINK"

    r2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=r1["Session"],
        ChallengeResponses={"USERNAME": "alice", "ANSWER": "expected-token"},
    )
    assert "AccessToken" in r2["AuthenticationResult"]


def test_custom_auth_issue_725_private_params_carry_through(cognito_idp, lam):
    """Verify that privateChallengeParameters round-trip from CreateAuthChallenge to VerifyAuthChallenge."""
    create = (
        "def handler(event, ctx):\n"
        "    event['response']['publicChallengeParameters'] = {'msg': 'send this to user'}\n"
        "    event['response']['privateChallengeParameters'] = {'secret': 'only-server-knows'}\n"
        "    return event\n"
    )
    verify = (
        "def handler(event, ctx):\n"
        "    # Verify handler can read privateChallengeParameters set by create\n"
        "    secret = event['request']['privateChallengeParameters'].get('secret', '')\n"
        "    answer = event['request']['challengeAnswer']\n"
        "    event['response']['answerCorrect'] = (secret == answer)\n"
        "    return event\n"
    )
    define = (
        "def handler(event, ctx):\n"
        "    if event['request']['session'] and event['request']['session'][-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    return event\n"
    )
    create_arn = _create_lambda(lam, "create-private-params", create)
    verify_arn = _create_lambda(lam, "verify-private-params", verify)
    define_arn = _create_lambda(lam, "define-private-params", define)

    pid, cid = _setup_pool(cognito_idp, "PrivateParamsPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    r1 = cognito_idp.initiate_auth(
        ClientId=cid,
        AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert r1["ChallengeParameters"]["msg"] == "send this to user"

    r2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=r1["Session"],
        ChallengeResponses={"ANSWER": "only-server-knows", "USERNAME": "user@example.com"},
    )
    assert "AccessToken" in r2["AuthenticationResult"]


# ── Regression: verify result is merged into the round it belongs to ──────────
#
# AWS records ONE ChallengeResult per CUSTOM_AUTH round, carrying BOTH the
# challengeMetadata (set by CreateAuthChallenge) AND the challengeResult (from
# VerifyAuthChallengeResponse). The triggers below model a real consumer
# (magic-link -> SMS-OTP) that identifies the completed step by reading BOTH
# fields from the SAME session element. With the prior split-entry behaviour the
# verify result landed in a second, metadata-less record, so the magic-link
# round was never recognised as complete and the SMS-OTP step never ran.

# CreateAuthChallenge: round 1 = MAGIC_LINK, round 2+ = SMS_OTP, with the step
# name carried in challengeMetadata (not just publicChallengeParameters).
_MERGE_CREATE_HANDLER = (
    "def handler(event, ctx):\n"
    "    answered = [c for c in event['request']['session']"
    " if c.get('challengeResult') is not None]\n"
    "    step = 'MAGIC_LINK' if len(answered) == 0 else 'SMS_OTP'\n"
    "    event['response']['publicChallengeParameters'] = {'challenge': step}\n"
    "    event['response']['challengeMetadata'] = step\n"
    "    return event\n"
)
_MERGE_VERIFY_HANDLER = (
    "def handler(event, ctx):\n"
    "    event['response']['answerCorrect'] = True\n"
    "    return event\n"
)
# DefineAuthChallenge advances ONLY when a round is a single merged entry:
# challengeResult truthy AND the expected challengeMetadata on the SAME element.
# Under the split-entry bug the MAGIC_LINK round is never 'done', so this falls
# through to failAuthentication and never reaches the SMS_OTP step.
_MERGE_DEFINE_HANDLER = (
    "def handler(event, ctx):\n"
    "    session = event['request']['session']\n"
    "    def done(meta):\n"
    "        return any(c.get('challengeResult') and c.get('challengeMetadata') == meta\n"
    "                   for c in session)\n"
    "    if not session:\n"
    "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
    "    elif done('MAGIC_LINK') and done('SMS_OTP'):\n"
    "        event['response']['issueTokens'] = True\n"
    "    elif done('MAGIC_LINK'):\n"
    "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
    "    else:\n"
    "        event['response']['failAuthentication'] = True\n"
    "    return event\n"
)


def test_custom_auth_merged_result_metadata_advances_steps(cognito_idp, lam):
    """A round's metadata and result live on one session entry, so a multi-step
    magic-link -> SMS-OTP flow completes (RespondToAuthChallenge path)."""
    create_arn = _create_lambda(lam, "create-merge", _MERGE_CREATE_HANDLER)
    verify_arn = _create_lambda(lam, "verify-merge", _MERGE_VERIFY_HANDLER)
    define_arn = _create_lambda(lam, "define-merge", _MERGE_DEFINE_HANDLER)

    pid, cid = _setup_pool(cognito_idp, "MergeResultPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeParameters"]["challenge"] == "MAGIC_LINK"
    session = step1["Session"]

    # Round 1 (magic link). On the buggy split-entry shape this raises
    # NotAuthorizedException because the round is never recognised as complete.
    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "magic-link-token", "USERNAME": "user@example.com"},
    )
    assert step2.get("ChallengeName") == "CUSTOM_CHALLENGE"
    assert step2["ChallengeParameters"]["challenge"] == "SMS_OTP"

    # Round 2 (SMS OTP) -> tokens.
    step3 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "123456", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step3
    assert step3["AuthenticationResult"].get("IdToken")


def test_custom_auth_admin_merged_result_metadata_advances_steps(cognito_idp, lam):
    """Same merged-round contract on the AdminRespondToAuthChallenge path."""
    create_arn = _create_lambda(lam, "create-merge-admin", _MERGE_CREATE_HANDLER)
    verify_arn = _create_lambda(lam, "verify-merge-admin", _MERGE_VERIFY_HANDLER)
    define_arn = _create_lambda(lam, "define-merge-admin", _MERGE_DEFINE_HANDLER)

    pid, cid = _setup_pool(cognito_idp, "MergeResultAdminPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeParameters"]["challenge"] == "MAGIC_LINK"
    session = step1["Session"]

    step2 = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "magic-link-token", "USERNAME": "user@example.com"},
    )
    assert step2.get("ChallengeName") == "CUSTOM_CHALLENGE"
    assert step2["ChallengeParameters"]["challenge"] == "SMS_OTP"

    step3 = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "123456", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step3
    assert step3["AuthenticationResult"].get("IdToken")


def test_update_pending_challenge_result_merge_and_fallback():
    """Unit-pin _update_pending_challenge_result's full contract: merge the
    result into the pending round in place (True or False, without growing the
    history), and fall back to appending only when there is no pending round."""
    import ministack.services.cognito as cognito_mod

    def _pending(metadata):
        return {
            "challengeName": "CUSTOM_CHALLENGE",
            "challengeResult": None,
            "challengeMetadata": metadata,
            "publicChallengeParameters": {},
            "privateChallengeParameters": {},
            "timestamp": 0,
        }

    # Correct answer merges into the pending round — no new entry, metadata kept.
    session = {"challenges": [_pending("MAGIC_LINK")], "last_challenge_metadata": "MAGIC_LINK"}
    cognito_mod._update_pending_challenge_result(session, True)
    assert len(session["challenges"]) == 1
    assert session["challenges"][0]["challengeResult"] is True
    assert session["challenges"][0]["challengeMetadata"] == "MAGIC_LINK"

    # Wrong answer is recorded in place as False — not None, not dropped.
    session = {"challenges": [_pending("SMS_OTP")], "last_challenge_metadata": "SMS_OTP"}
    cognito_mod._update_pending_challenge_result(session, False)
    assert len(session["challenges"]) == 1
    assert session["challenges"][0]["challengeResult"] is False

    # No pending round (empty history) — fall back to appending one entry.
    session = {"challenges": [], "last_challenge_metadata": None}
    cognito_mod._update_pending_challenge_result(session, True)
    assert len(session["challenges"]) == 1
    assert session["challenges"][0]["challengeName"] == "CUSTOM_CHALLENGE"
    assert session["challenges"][0]["challengeResult"] is True
    assert session["challenges"][0]["challengeMetadata"] is None

    # Last round already resolved — append a new entry, leave the prior intact.
    resolved = dict(_pending("MAGIC_LINK"), challengeResult=True)
    session = {"challenges": [resolved], "last_challenge_metadata": "MAGIC_LINK"}
    cognito_mod._update_pending_challenge_result(session, False)
    assert len(session["challenges"]) == 2
    assert session["challenges"][0]["challengeResult"] is True
    assert session["challenges"][0]["challengeMetadata"] == "MAGIC_LINK"
    assert session["challenges"][1]["challengeResult"] is False


# ── Regression: CreateAuthChallenge sees the AWS-faithful session length ───────
#
# AWS passes an EMPTY session array to the FIRST CreateAuthChallenge (the round
# being created is not itself a session entry), then only COMPLETED rounds on
# later invocations. AWS's own trigger examples branch on session.length, so the
# observed length must match. The handler echoes the raw len it sees each round.
_LEN_CREATE_HANDLER = (
    "def handler(event, ctx):\n"
    "    n = len(event['request']['session'])\n"
    "    step = 'MAGIC_LINK' if n == 0 else 'SMS_OTP'\n"
    "    event['response']['publicChallengeParameters'] = {'challenge': step, 'rawlen': str(n)}\n"
    "    return event\n"
)
_LEN_DEFINE_HANDLER = (
    "def handler(event, ctx):\n"
    "    answered = [c for c in event['request']['session'] if c.get('challengeResult') is not None]\n"
    "    if len(answered) >= 2:\n"
    "        event['response']['issueTokens'] = True\n"
    "    else:\n"
    "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
    "    return event\n"
)


def test_custom_auth_first_create_receives_empty_session(cognito_idp, lam):
    """Round-1 CreateAuthChallenge sees an empty session (len 0); round-2 sees
    one completed round (len 1) — RespondToAuthChallenge path."""
    create_arn = _create_lambda(lam, "create-len", _LEN_CREATE_HANDLER)
    verify_arn = _create_lambda(lam, "verify-len", _MERGE_VERIFY_HANDLER)
    define_arn = _create_lambda(lam, "define-len", _LEN_DEFINE_HANDLER)

    pid, cid = _setup_pool(cognito_idp, "SessionLenPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeParameters"]["rawlen"] == "0"
    assert step1["ChallengeParameters"]["challenge"] == "MAGIC_LINK"
    session = step1["Session"]

    step2 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "magic-link-token", "USERNAME": "user@example.com"},
    )
    assert step2["ChallengeParameters"]["rawlen"] == "1"
    assert step2["ChallengeParameters"]["challenge"] == "SMS_OTP"

    step3 = cognito_idp.respond_to_auth_challenge(
        ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "123456", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step3


def test_custom_auth_admin_first_create_receives_empty_session(cognito_idp, lam):
    """Same empty-first-session contract on the AdminInitiateAuth path."""
    create_arn = _create_lambda(lam, "create-len-admin", _LEN_CREATE_HANDLER)
    verify_arn = _create_lambda(lam, "verify-len-admin", _MERGE_VERIFY_HANDLER)
    define_arn = _create_lambda(lam, "define-len-admin", _LEN_DEFINE_HANDLER)

    pid, cid = _setup_pool(cognito_idp, "SessionLenAdminPool", {
        "CreateAuthChallenge": create_arn,
        "VerifyAuthChallengeResponse": verify_arn,
        "DefineAuthChallenge": define_arn,
    })

    step1 = cognito_idp.admin_initiate_auth(
        UserPoolId=pid, ClientId=cid, AuthFlow="CUSTOM_AUTH",
        AuthParameters={"USERNAME": "user@example.com"},
    )
    assert step1["ChallengeParameters"]["rawlen"] == "0"
    assert step1["ChallengeParameters"]["challenge"] == "MAGIC_LINK"
    session = step1["Session"]

    step2 = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "magic-link-token", "USERNAME": "user@example.com"},
    )
    assert step2["ChallengeParameters"]["rawlen"] == "1"
    assert step2["ChallengeParameters"]["challenge"] == "SMS_OTP"

    step3 = cognito_idp.admin_respond_to_auth_challenge(
        UserPoolId=pid, ClientId=cid,
        ChallengeName="CUSTOM_CHALLENGE",
        Session=session,
        ChallengeResponses={"ANSWER": "123456", "USERNAME": "user@example.com"},
    )
    assert "AuthenticationResult" in step3


# ===========================================================================
# CUSTOM USER POOL DOMAINS
#
# The SAML ACS URL and the OIDC federation callback are built from the pool's
# configured domain, the way AWS does it — not from an env var and not from the
# request's Host header. A custom domain is `https://` because TLS for it is
# terminated externally (nginx, an ALB, CloudFront) and proxied to the gateway;
# MiniStack records the certificate but never serves it.
# ===========================================================================

_CUSTOM_CERT_ARN = (
    "arn:aws:acm:us-east-1:000000000000:certificate/"
    "11111111-2222-3333-4444-555555555555"
)


def _pool_unique_domain(pid, label="auth"):
    """A domain unique to this pool — _pool_domain_map outlives a single test."""
    return f"{label}.{pid.split('_', 1)[1].lower()}.example.com"


def test_cognito_custom_domain_create_and_describe(cognito_idp):
    """CustomDomainConfig marks the domain custom: served as-is, fronted by CloudFront."""
    pid = cognito_idp.create_user_pool(PoolName="CustomDomainPool")["UserPool"]["Id"]
    domain = _pool_unique_domain(pid)
    resp = cognito_idp.create_user_pool_domain(
        UserPoolId=pid, Domain=domain,
        CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN},
    )
    # A custom domain gets a CloudFront distribution, never the regional prefix host.
    assert resp["CloudFrontDomain"].endswith(".cloudfront.net"), resp["CloudFrontDomain"]
    assert ".amazoncognito.com" not in resp["CloudFrontDomain"]

    dd = cognito_idp.describe_user_pool_domain(Domain=domain)["DomainDescription"]
    assert dd["UserPoolId"] == pid
    assert dd["Status"] == "ACTIVE"
    assert dd["CustomDomainConfig"] == {"CertificateArn": _CUSTOM_CERT_ARN}
    assert dd["CloudFrontDistribution"] == resp["CloudFrontDomain"]

    # AWS surfaces a custom domain as `CustomDomain`; `Domain` stays the prefix slot.
    pool = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert pool.get("CustomDomain") == domain
    assert not pool.get("Domain")


def test_cognito_update_custom_domain_certificate(cognito_idp):
    """UpdateUserPoolDomain replaces a custom domain's certificate and answers its CloudFront target."""
    pid = cognito_idp.create_user_pool(PoolName="CustomDomainUpdatePool")["UserPool"]["Id"]
    domain = _pool_unique_domain(pid, "renew")
    created = cognito_idp.create_user_pool_domain(
        UserPoolId=pid, Domain=domain,
        CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN},
    )
    renewed = _CUSTOM_CERT_ARN.replace("555555555555", "666666666666")

    resp = cognito_idp.update_user_pool_domain(
        UserPoolId=pid, Domain=domain,
        CustomDomainConfig={"CertificateArn": renewed}, ManagedLoginVersion=2,
    )
    assert resp["CloudFrontDomain"] == created["CloudFrontDomain"]
    assert resp["ManagedLoginVersion"] == 2

    dd = cognito_idp.describe_user_pool_domain(Domain=domain)["DomainDescription"]
    assert dd["CustomDomainConfig"] == {"CertificateArn": renewed}
    assert dd["ManagedLoginVersion"] == 2
    assert cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"].get("CustomDomain") == domain


def test_cognito_update_custom_domain_without_certificate_is_refused(cognito_idp):
    """A custom domain update must carry CustomDomainConfig; without it AWS refuses the conversion."""
    pid = cognito_idp.create_user_pool(PoolName="CustomDomainNoCertPool")["UserPool"]["Id"]
    domain = _pool_unique_domain(pid, "nocert")
    cognito_idp.create_user_pool_domain(
        UserPoolId=pid, Domain=domain, CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN})
    with pytest.raises(ClientError) as exc:
        cognito_idp.update_user_pool_domain(UserPoolId=pid, Domain=domain, ManagedLoginVersion=2)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "Cannot convert custom domain to prefix domain."
    dd = cognito_idp.describe_user_pool_domain(Domain=domain)["DomainDescription"]
    assert dd["ManagedLoginVersion"] == 1
    assert dd["CustomDomainConfig"] == {"CertificateArn": _CUSTOM_CERT_ARN}


def test_cognito_prefix_domain_unchanged_by_custom_domain_support(cognito_idp):
    """Regression: no CustomDomainConfig still means a prefix domain that expands."""
    pid = cognito_idp.create_user_pool(PoolName="PrefixDomainPool")["UserPool"]["Id"]
    domain = f"prefix-{pid.split('_', 1)[1].lower()}"
    resp = cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=domain)
    # Prefix domain: AWS returns a null CloudFrontDomain (no alias target).
    assert not resp.get("CloudFrontDomain")

    dd = cognito_idp.describe_user_pool_domain(Domain=domain)["DomainDescription"]
    assert dd["CloudFrontDistribution"] == ""
    assert dd["CustomDomainConfig"] == {}

    pool = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert pool.get("Domain") == domain
    assert not pool.get("CustomDomain")


def test_cognito_custom_domain_requires_certificate_arn(cognito_idp):
    """A CustomDomainConfig carrying no CertificateArn is rejected, as on AWS.

    Sent raw: botocore enforces the member's 20-char minimum client-side, so this
    only reaches the server from a hand-rolled caller or another SDK. Rejecting it
    keeps a malformed body from being stored as a usable custom domain.
    """
    pid = cognito_idp.create_user_pool(PoolName="NoCertPool")["UserPool"]["Id"]
    for bad_config in ({}, {"CertificateArn": ""}, "not-a-struct"):
        request = urllib.request.Request(
            ENDPOINT,
            data=json.dumps({
                "UserPoolId": pid,
                "Domain": _pool_unique_domain(pid, "nocert"),
                "CustomDomainConfig": bad_config,
            }).encode(),
            headers={
                "Content-Type": "application/x-amz-json-1.1",
                "X-Amz-Target": "AWSCognitoIdentityProviderService.CreateUserPoolDomain",
            },
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(request, timeout=10)
        assert exc.value.code == 400
        assert json.loads(exc.value.read())["__type"].endswith("InvalidParameterException")

    # Nothing was registered, so the domain is still free.
    assert cognito_idp.describe_user_pool_domain(
        Domain=_pool_unique_domain(pid, "nocert"))["DomainDescription"] == {}


def test_cognito_second_prefix_domain_is_refused(cognito_idp):
    """A pool holds one prefix domain: a second one is refused and the first stays."""
    pid = cognito_idp.create_user_pool(PoolName="SecondPrefixPool")["UserPool"]["Id"]
    suffix = pid.split("_", 1)[1].lower()
    cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=f"first-{suffix}")

    with pytest.raises(ClientError) as exc:
        cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=f"second-{suffix}")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "User pool already has a domain configured."

    assert cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]["Domain"] == f"first-{suffix}"
    assert cognito_idp.describe_user_pool_domain(Domain=f"second-{suffix}")["DomainDescription"] == {}


def test_cognito_pool_holds_prefix_and_custom_domain_independently(cognito_idp):
    """A pool may have both; deleting one must not clear the other."""
    pid = cognito_idp.create_user_pool(PoolName="BothDomainsPool")["UserPool"]["Id"]
    prefix = f"both-{pid.split('_', 1)[1].lower()}"
    custom = _pool_unique_domain(pid, "both")
    cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=prefix)
    cognito_idp.create_user_pool_domain(
        UserPoolId=pid, Domain=custom,
        CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN},
    )

    cognito_idp.delete_user_pool_domain(UserPoolId=pid, Domain=custom)
    pool = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert not pool.get("CustomDomain")
    assert pool.get("Domain") == prefix, "deleting the custom domain dropped the prefix one"
    assert cognito_idp.describe_user_pool_domain(Domain=custom)["DomainDescription"] == {}
    assert cognito_idp.describe_user_pool_domain(
        Domain=prefix)["DomainDescription"]["UserPoolId"] == pid


def test_cognito_federation_urls_follow_pool_domain():
    """The ACS / OIDC-callback base is the pool's domain, with the gateway as fallback."""
    mod = _cognito_module()

    # No domain configured — unchanged behaviour, the local gateway.
    bare = {"Id": "us-east-1_abc123"}
    assert mod._acs_url(bare) == f"{_advertised_endpoint()}/saml2/idpresponse"
    assert mod._oidc_callback_url(bare) == f"{_advertised_endpoint()}/oauth2/idpresponse"

    # Prefix domain — expands to the regional host, region read from the pool id.
    prefix = {"Id": "eu-central-1_abc123", "Domain": "my-prefix"}
    assert mod._oidc_callback_url(prefix) == (
        "https://my-prefix.auth.eu-central-1.amazoncognito.com/oauth2/idpresponse")

    # Custom domain wins over the prefix, and carries no port.
    custom = {"Id": "us-east-1_abc123", "Domain": "my-prefix",
              "CustomDomain": "auth.example.com"}
    assert mod._acs_url(custom) == "https://auth.example.com/saml2/idpresponse"
    assert mod._oidc_callback_url(custom) == "https://auth.example.com/oauth2/idpresponse"


def test_cognito_oidc_authorize_redirect_uri_uses_custom_domain(cognito_idp):
    """The redirect_uri handed to an external IdP is the pool's custom domain.

    This is the flow that fails behind an external TLS terminator when the URL is
    built from the internal host: a public IdP rejects `http://localhost:4566/...`.
    """
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "ignored"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url)
        domain = _pool_unique_domain(pid, "oidc")
        cognito_idp.create_user_pool_domain(
            UserPoolId=pid, Domain=domain,
            CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN},
        )
        url = (
            f"{ENDPOINT}/oauth2/authorize?"
            f"response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestOIDC&state=mystate&scope=openid"
        )
        try:
            _no_redirect_opener.open(url)
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            assert e.code == 302
            location = e.headers.get("Location", "")
        qs = _parse_qs(urlparse(location).query)
        assert qs["redirect_uri"] == [f"https://{domain}/oauth2/idpresponse"]
    finally:
        stop()


def test_cognito_saml_authn_request_acs_uses_custom_domain(cognito_idp):
    """The AuthnRequest's AssertionConsumerServiceURL follows the custom domain."""
    pid, cid = _setup_saml_pool(cognito_idp)
    domain = _pool_unique_domain(pid, "saml")
    cognito_idp.create_user_pool_domain(
        UserPoolId=pid, Domain=domain,
        CustomDomainConfig={"CertificateArn": _CUSTOM_CERT_ARN},
    )
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=mystate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected 302"
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location", "")
    saml_request = _parse_qs(urlparse(location).query)["SAMLRequest"][0]
    # Raw deflate per the SAML HTTP-Redirect binding.
    xml = zlib.decompress(base64.b64decode(saml_request), -15).decode()
    assert f'AssertionConsumerServiceURL="https://{domain}/saml2/idpresponse"' in xml
    assert f'urn:amazon:cognito:sp:{pid}' in xml


# ---------------------------------------------------------------------------
# Linking federated users to an existing profile (#1499)
# ---------------------------------------------------------------------------

def _saml_sign_in(cid, name_id, attributes):
    """Drive /oauth2/authorize -> /saml2/idpresponse -> /oauth2/token."""
    url = (
        f"{ENDPOINT}/oauth2/authorize?"
        f"response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=mystate&scope=openid"
    )
    try:
        _no_redirect_opener.open(url)
        raise AssertionError("Expected redirect")
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location", "")
    relay_state = _parse_qs(urlparse(location).query).get("RelayState", [""])[0]

    form = _urlencode({
        "SAMLResponse": _build_mock_saml_response(name_id, attributes),
        "RelayState": relay_state,
    }).encode()
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse", data=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        raise AssertionError("Expected redirect")
    except urllib.error.HTTPError as e:
        callback = e.headers.get("Location", "")
    code = _parse_qs(urlparse(callback).query).get("code", [""])[0]

    token_req = urllib.request.Request(
        f"{ENDPOINT}/oauth2/token",
        data=(f"grant_type=authorization_code&code={code}&client_id={cid}"
              f"&redirect_uri=http://localhost:3000/callback").encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(token_req) as resp:
        tokens = json.loads(resp.read())
    payload = tokens["id_token"].split(".")[1]
    payload += "=" * (4 - len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload))


def test_cognito_admin_link_provider_writes_identities_attribute(cognito_idp):
    pid, _cid = _setup_saml_pool(cognito_idp)
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="carlos", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "msp_carlos@example.com"}],
    )

    assert cognito_idp.admin_link_provider_for_user(
        UserPoolId=pid,
        DestinationUser={"ProviderName": "Cognito", "ProviderAttributeValue": "carlos"},
        SourceUser={"ProviderName": "TestSAML", "ProviderAttributeName": "email",
                    "ProviderAttributeValue": "msp_carlos@example.com"},
    )["ResponseMetadata"]["HTTPStatusCode"] == 200

    attrs = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(
        UserPoolId=pid, Username="carlos")["UserAttributes"]}
    identities = json.loads(attrs["identities"])
    assert len(identities) == 1
    identity = identities[0]
    assert identity["userId"] == "msp_carlos@example.com"
    assert identity["providerName"] == "TestSAML"
    assert identity["providerType"] == "SAML"
    # A linked identity is never the profile's primary one.
    assert identity["primary"] is False
    assert isinstance(identity["dateCreated"], int)
    assert set(identity) == {
        "userId", "providerName", "providerType", "issuer", "primary",
        "dateCreated",
    }


def test_cognito_linked_federated_sign_in_resolves_to_the_local_profile(
    cognito_idp,
):
    """A linked user signs in to the profile they were linked to, not a new one."""
    pid, cid = _setup_saml_pool(cognito_idp)
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="carlos", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "msp_carlos@example.com"}],
    )
    native_sub = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(
        UserPoolId=pid, Username="carlos")["UserAttributes"]}["sub"]

    cognito_idp.admin_link_provider_for_user(
        UserPoolId=pid,
        DestinationUser={"ProviderName": "Cognito", "ProviderAttributeValue": "carlos"},
        SourceUser={"ProviderName": "TestSAML",
                    "ProviderAttributeName": "Cognito_Subject",
                    "ProviderAttributeValue": "msp_carlos@example.com"},
    )

    claims = _saml_sign_in(cid, "msp_carlos@example.com", {
        "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress":
            "msp_carlos@example.com",
        "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name": "Carlos",
    })

    # "After Amazon Cognito matches your federated user to a linked profile,
    # they always sign in to that profile."
    assert claims["sub"] == native_sub
    assert claims["cognito:username"] == "carlos"
    # "Your user's ID token contains all of their associated providers in the
    # identities claim."
    assert isinstance(claims["identities"], list)
    assert claims["identities"][0]["providerName"] == "TestSAML"

    # No second `{Provider}_id` profile was minted.
    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_get_user(
            UserPoolId=pid, Username="TestSAML_msp_carlos@example.com")
    assert exc_info.value.response["Error"]["Code"] == "UserNotFoundException"

    # "Your user pool then updates the linked local profile with the claims
    # mapped from their sign-in."
    attrs = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(
        UserPoolId=pid, Username="carlos")["UserAttributes"]}
    assert attrs["name"] == "Carlos"


def test_cognito_unlinked_federated_sign_in_still_creates_its_own_profile(
    cognito_idp,
):
    pid, cid = _setup_saml_pool(cognito_idp)
    claims = _saml_sign_in(cid, "stranger@example.com", {
        "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress":
            "stranger@example.com",
    })
    user = cognito_idp.admin_get_user(
        UserPoolId=pid, Username="TestSAML_stranger@example.com")
    assert user["UserStatus"] == "EXTERNAL_PROVIDER"
    assert claims["cognito:username"] == "TestSAML_stranger@example.com"


def test_cognito_admin_disable_provider_unlinks_and_restores_new_profiles(
    cognito_idp,
):
    pid, cid = _setup_saml_pool(cognito_idp)
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="carlos", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "msp_carlos@example.com"}],
    )
    source = {"ProviderName": "TestSAML",
              "ProviderAttributeName": "Cognito_Subject",
              "ProviderAttributeValue": "msp_carlos@example.com"}
    cognito_idp.admin_link_provider_for_user(
        UserPoolId=pid,
        DestinationUser={"ProviderName": "Cognito", "ProviderAttributeValue": "carlos"},
        SourceUser=source,
    )
    cognito_idp.admin_disable_provider_for_user(UserPoolId=pid, User=source)

    attrs = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(
        UserPoolId=pid, Username="carlos")["UserAttributes"]}
    assert "identities" not in attrs

    # Unlinked again, the same sign-in mints its own federated profile.
    _saml_sign_in(cid, "msp_carlos@example.com", {
        "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress":
            "msp_carlos@example.com",
    })
    assert cognito_idp.admin_get_user(
        UserPoolId=pid, Username="TestSAML_msp_carlos@example.com",
    )["UserStatus"] == "EXTERNAL_PROVIDER"

    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_disable_provider_for_user(UserPoolId=pid, User=source)
    assert exc_info.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_cognito_admin_link_provider_errors(cognito_idp):
    pid, _cid = _setup_saml_pool(cognito_idp)
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="carlos", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "msp_carlos@example.com"}],
    )
    dest = {"ProviderName": "Cognito", "ProviderAttributeValue": "carlos"}

    def source(value, provider="TestSAML", attribute="Cognito_Subject"):
        return {"ProviderName": provider, "ProviderAttributeName": attribute,
                "ProviderAttributeValue": value}

    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid,
            DestinationUser={"ProviderName": "Cognito",
                             "ProviderAttributeValue": "nobody"},
            SourceUser=source("a"))
    assert exc_info.value.response["Error"]["Code"] == "UserNotFoundException"

    # "This user must be a federated user ... not another native user."
    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid, DestinationUser=dest,
            SourceUser=source("carlos", provider="Cognito"))
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterException"

    # Relinking the same pair is a no-op; relinking to another profile is not.
    cognito_idp.admin_link_provider_for_user(
        UserPoolId=pid, DestinationUser=dest, SourceUser=source("dup"))
    cognito_idp.admin_link_provider_for_user(
        UserPoolId=pid, DestinationUser=dest, SourceUser=source("dup"))
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="other", MessageAction="SUPPRESS")
    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid,
            DestinationUser={"ProviderName": "Cognito",
                             "ProviderAttributeValue": "other"},
            SourceUser=source("dup"))
    assert exc_info.value.response["Error"]["Code"] == "AliasExistsException"

    # "You can link up to five federated users to each user profile."
    for i in range(4):
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid, DestinationUser=dest, SourceUser=source(f"extra-{i}"))
    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid, DestinationUser=dest, SourceUser=source("one-too-many"))
    assert exc_info.value.response["Error"]["Code"] == "LimitExceededException"


def test_cognito_admin_link_provider_refuses_a_provider_the_pool_does_not_have(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="LinkUnknownProviderPool")["UserPool"]["Id"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    dest = {"ProviderName": "Cognito", "ProviderAttributeValue": "alice"}
    source = {"ProviderName": "NoSuchProvider", "ProviderAttributeName": "Cognito_Subject",
              "ProviderAttributeValue": "external-123"}

    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid, DestinationUser=dest, SourceUser=source)
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc_info.value.response["Error"]["Message"] == (
        "SourceProviderName must match a Provider that is configured for the User Pool")
    attrs = {a["Name"] for a in cognito_idp.admin_get_user(
        UserPoolId=pid, Username="alice")["UserAttributes"]}
    assert "identities" not in attrs

    # With the provider in the pool, the same call links the user.
    cognito_idp.create_identity_provider(
        UserPoolId=pid, ProviderName="NoSuchProvider", ProviderType="OIDC",
        ProviderDetails={
            "oidc_issuer": "https://idp.example.com",
            "authorize_url": "https://idp.example.com/authorize",
            "token_url": "https://idp.example.com/token",
            "client_id": "oidc-client-id",
            "client_secret": "oidc-client-secret",
            "authorize_scopes": "openid",
        },
    )
    cognito_idp.admin_link_provider_for_user(
        UserPoolId=pid, DestinationUser=dest, SourceUser=source)
    attrs = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(
        UserPoolId=pid, Username="alice")["UserAttributes"]}
    assert json.loads(attrs["identities"])[0]["providerName"] == "NoSuchProvider"


def test_cognito_admin_link_provider_rejects_an_already_signed_in_user(
    cognito_idp,
):
    """"To link a federated user who has previously signed in, you must first
    delete their existing profile."""
    pid, cid = _setup_saml_pool(cognito_idp)
    _saml_sign_in(cid, "early@example.com", {
        "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress":
            "early@example.com",
    })
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="carlos", MessageAction="SUPPRESS")

    with pytest.raises(ClientError) as exc_info:
        cognito_idp.admin_link_provider_for_user(
            UserPoolId=pid,
            DestinationUser={"ProviderName": "Cognito",
                             "ProviderAttributeValue": "carlos"},
            SourceUser={"ProviderName": "TestSAML",
                        "ProviderAttributeName": "Cognito_Subject",
                        "ProviderAttributeValue": "early@example.com"})
    assert exc_info.value.response["Error"]["Code"] == "AliasExistsException"


def test_cognito_admin_disable_provider_deactivates_native_user(cognito_idp):
    """"To deactivate a local user, set ProviderName to Cognito and the
    ProviderAttributeName to Cognito_Subject. The ProviderAttributeValue must
    be user's local username." The user then cannot sign in with a password."""
    pid = cognito_idp.create_user_pool(PoolName="NativeDisablePool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_USER_SRP_AUTH",
                           "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="gina", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="gina", Password="Passw0rd!", Permanent=True)

    cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "gina", "PASSWORD": "Passw0rd!"})

    cognito_idp.admin_disable_provider_for_user(
        UserPoolId=pid,
        User={"ProviderName": "Cognito", "ProviderAttributeName": "Cognito_Subject",
              "ProviderAttributeValue": "gina"})

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "gina", "PASSWORD": "Passw0rd!"})
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"

    # SRP is password sign-in too: even a correct PASSWORD_VERIFIER must refuse.
    with pytest.raises(ClientError) as exc:
        _srp_sign_in(cognito_idp, pid, cid, "gina", "Passw0rd!")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"


def test_cognito_required_custom_attribute_is_refused(cognito_idp):
    """"You can't require that users provide a value for the attribute" — a
    Required custom attribute is refused at CreateUserPool and at
    AddCustomAttributes, as real Cognito refuses it."""
    with pytest.raises(ClientError) as exc:
        cognito_idp.create_user_pool(
            PoolName="ReqCustomPool",
            Schema=[{"Name": "tenant", "AttributeDataType": "String",
                     "Required": True}])
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"

    pid = cognito_idp.create_user_pool(PoolName="ReqCustomPool2")["UserPool"]["Id"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.add_custom_attributes(
            UserPoolId=pid,
            CustomAttributes=[{"Name": "tenant", "AttributeDataType": "String",
                               "Required": True}])
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_cognito_user_pool_keeps_mfa_and_attribute_update_settings(cognito_idp):
    """UserAttributeUpdateSettings and a false SoftwareTokenMfaConfiguration
    round-trip.

    Both are declared on aws_cognito_user_pool. The provider sends the attribute
    settings on Create and Update, and the MFA config through
    SetUserPoolMfaConfig as an empty object — `enabled = false` serialises with
    the false field omitted. Neither was reported back: the settings were never
    stored, and `{}` was treated as never-set. Terraform proposed the same two
    blocks on every plan, and applying did not settle it.
    """
    pool = cognito_idp.create_user_pool(
        PoolName="qa-pool-settings",
        MfaConfiguration="OPTIONAL",
        AutoVerifiedAttributes=["email", "phone_number"],
        SmsConfiguration={"SnsCallerArn": "arn:aws:iam::000000000000:role/qa-sms", "ExternalId": "qa"},
        UserAttributeUpdateSettings={
            "AttributesRequireVerificationBeforeUpdate": ["email", "phone_number"]
        },
    )["UserPool"]
    pid = pool["Id"]

    assert pool["UserAttributeUpdateSettings"][
        "AttributesRequireVerificationBeforeUpdate"
    ] == ["email", "phone_number"]
    described = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert described["UserAttributeUpdateSettings"][
        "AttributesRequireVerificationBeforeUpdate"
    ] == ["email", "phone_number"]

    # An update must carry the setting through, not drop it.
    cognito_idp.update_user_pool(
        UserPoolId=pid,
        MfaConfiguration="OPTIONAL",
        AutoVerifiedAttributes=["email"],
        UserAttributeUpdateSettings={
            "AttributesRequireVerificationBeforeUpdate": ["email"]
        },
    )
    described = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
    assert described["UserAttributeUpdateSettings"][
        "AttributesRequireVerificationBeforeUpdate"
    ] == ["email"]

    # The empty object the provider sends for `enabled = false` is a value that
    # was set, not an unset field, so it has to be reported as {"Enabled": false}.
    cognito_idp.set_user_pool_mfa_config(
        UserPoolId=pid,
        SoftwareTokenMfaConfiguration={},
        MfaConfiguration="OPTIONAL",
    )
    mfa = cognito_idp.get_user_pool_mfa_config(UserPoolId=pid)
    assert mfa["SoftwareTokenMfaConfiguration"] == {"Enabled": False}

    # A pool that never configured software-token MFA still reports nothing,
    # which is what keeps an unset field from reading as drift.
    other = cognito_idp.create_user_pool(PoolName="qa-pool-no-mfa")["UserPool"]["Id"]
    assert "SoftwareTokenMfaConfiguration" not in cognito_idp.get_user_pool_mfa_config(
        UserPoolId=other
    )


def _pool_with_client(cognito_idp, prevent):
    """A pool plus an app client with a given PreventUserExistenceErrors value."""
    pid = cognito_idp.create_user_pool(PoolName="ExistencePool", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid,
        ClientName="existence",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH",
                           "ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
        PreventUserExistenceErrors=prevent,
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="known@example.test", MessageAction="SUPPRESS", UserAttributes=[
            {"Name": "email", "Value": "known@example.test"}, {"Name": "email_verified", "Value": "true"}],
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="known@example.test",
        Password="Correct1!", Permanent=True,
    )
    return pid, cid


def test_cognito_prevent_user_existence_errors_masks_initiate_auth(cognito_idp):
    """An unknown username must be indistinguishable from a wrong password."""
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    def failure(username):
        with pytest.raises(ClientError) as exc:
            cognito_idp.initiate_auth(
                ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                AuthParameters={"USERNAME": username, "PASSWORD": "Wrong1!"},
            )
        err = exc.value.response["Error"]
        return err["Code"], err["Message"]

    unknown = failure("unknown@example.test")
    known = failure("known@example.test")

    assert unknown == known, "the two failures must not be distinguishable"
    assert unknown[0] == "NotAuthorizedException"
    # And the message must not name the address that was probed.
    assert "unknown@example.test" not in unknown[1]


def test_cognito_prevent_user_existence_errors_legacy_still_reports(cognito_idp):
    """LEGACY keeps the distinct error, which is what AWS does."""
    _pid, cid = _pool_with_client(cognito_idp, "LEGACY")

    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "unknown@example.test", "PASSWORD": "Wrong1!"},
        )
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"


@pytest.mark.parametrize("call,params,message", [
    ("initiate_auth", {"AuthFlow": "USER_PASSWORD_AUTH"}, "User does not exist."),
    ("admin_initiate_auth", {"AuthFlow": "ADMIN_USER_PASSWORD_AUTH"}, "User does not exist."),
    ("admin_get_user", {}, "User does not exist."),
    ("forgot_password", {}, "Username/client id combination not found."),
    ("confirm_forgot_password", {"ConfirmationCode": "000000", "Password": "Another1!"},
     "Username/client id combination not found."),
    ("resend_confirmation_code", {}, "Username/client id combination not found."),
    ("confirm_sign_up", {"ConfirmationCode": "000000"}, "Username/client id combination not found."),
])
def test_cognito_prevent_user_existence_errors_legacy_messages(cognito_idp, call, params, message):
    """LEGACY names no username: user calls say the user does not exist, code calls the client combination."""
    pid, cid = _pool_with_client(cognito_idp, "LEGACY")
    username = "unknown@example.test"
    if "AuthFlow" in params:
        params = {**params, "AuthParameters": {"USERNAME": username, "PASSWORD": "Wrong1!"}}
    else:
        params = {**params, "Username": username}
    if call.startswith("admin_"):
        params["UserPoolId"] = pid
    if call != "admin_get_user":
        params["ClientId"] = cid

    with pytest.raises(ClientError) as exc:
        getattr(cognito_idp, call)(**params)
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"
    assert exc.value.response["Error"]["Message"] == message


def test_cognito_prevent_user_existence_errors_masks_forgot_password(cognito_idp):
    """ForgotPassword answers as though a code was sent."""
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    resp = cognito_idp.forgot_password(ClientId=cid, Username="unknown@example.test")
    delivery = resp["CodeDeliveryDetails"]
    assert delivery["DeliveryMedium"] == "EMAIL"
    # The destination is masked, so it cannot be used to confirm the address.
    assert delivery["Destination"] != "unknown@example.test"
    assert "***" in delivery["Destination"]


def test_cognito_prevent_user_existence_errors_masks_resend_confirmation(cognito_idp):
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    resp = cognito_idp.resend_confirmation_code(
        ClientId=cid, Username="unknown@example.test",
    )
    assert resp["CodeDeliveryDetails"]["DeliveryMedium"] == "EMAIL"


def test_cognito_prevent_user_existence_errors_masks_confirm_forgot_password(cognito_idp):
    """An unknown username looks like a bad code."""
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    with pytest.raises(ClientError) as exc:
        cognito_idp.confirm_forgot_password(
            ClientId=cid, Username="unknown@example.test",
            ConfirmationCode="000000", Password="Another1!",
        )
    assert exc.value.response["Error"]["Code"] == "CodeMismatchException"


def test_cognito_prevent_user_existence_errors_masks_confirm_sign_up(cognito_idp):
    """ConfirmSignUp for an unknown username looks like a bad code too."""
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    with pytest.raises(ClientError) as exc:
        cognito_idp.confirm_sign_up(ClientId=cid, Username="unknown@example.test", ConfirmationCode="000000")
    assert exc.value.response["Error"]["Code"] == "CodeMismatchException"


def test_cognito_prevent_user_existence_errors_delivery_details_identical(cognito_idp):
    """The masked destination must carry no trace of whether the user exists.

    Masking only the unknown-user path would leave the oracle in place: a full
    address for a real user and a mask for an unknown one is still a yes/no
    answer. The two usernames below mask to the same string, so an identical
    response proves the field is a function of the request alone.
    """
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")
    real = "known@example.test"          # exists
    unknown = "kevin@elsewhere.test"     # does not — same mask: k***@e***

    for call in ("forgot_password", "resend_confirmation_code"):
        send = getattr(cognito_idp, call)
        a = send(ClientId=cid, Username=real)["CodeDeliveryDetails"]
        b = send(ClientId=cid, Username=unknown)["CodeDeliveryDetails"]
        assert a == b, f"{call} distinguishes the two users: {a} vs {b}"
        assert a["Destination"] == "k***@e***"
        assert real not in a["Destination"]


def test_cognito_prevent_user_existence_errors_invents_a_destination_for_other_usernames(cognito_idp):
    _pid, cid = _pool_with_client(cognito_idp, "ENABLED")
    forgot = cognito_idp.forgot_password(ClientId=cid, Username="nobody18")["CodeDeliveryDetails"]
    resent = cognito_idp.resend_confirmation_code(ClientId=cid, Username="nobody18")["CodeDeliveryDetails"]
    assert (forgot["DeliveryMedium"], forgot["AttributeName"]) == ("SMS", "phone_number")
    assert re.fullmatch(r"\+\*{7}\d{4}", forgot["Destination"])
    assert (resent["DeliveryMedium"], resent["AttributeName"]) == ("EMAIL", "email")
    assert re.fullmatch(r"n\*\*\*@[a-z]\*\*\*", resent["Destination"])
    assert cognito_idp.forgot_password(ClientId=cid, Username="nobody18")["CodeDeliveryDetails"] == forgot


def test_cognito_prevent_user_existence_errors_admin_directory_still_reports(cognito_idp):
    """The setting covers the admin auth flow, not the admin directory reads.

    AWS names ADMIN_USER_PASSWORD_AUTH among the flows it masks, so
    AdminInitiateAuth must fail the same way for an unknown user as for a wrong
    password. AdminGetUser is not an auth flow and keeps reporting the truth,
    which provisioning scripts branch on.
    """
    pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_get_user(UserPoolId=pid, Username="unknown@example.test")
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"

    def admin_failure(username):
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_initiate_auth(
                UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                AuthParameters={"USERNAME": username, "PASSWORD": "Wrong1!"},
            )
        err = exc.value.response["Error"]
        return err["Code"], err["Message"]

    assert admin_failure("unknown@example.test") == admin_failure("known@example.test")
    assert admin_failure("unknown@example.test")[0] == "NotAuthorizedException"


def test_cognito_prevent_user_existence_errors_masks_srp_challenge(cognito_idp):
    """USER_SRP_AUTH must not leak at RespondToAuthChallenge.

    This is the flow a browser SDK uses. With ENABLED, InitiateAuth answers an
    unknown user with a PASSWORD_VERIFIER challenge like a known one, so the
    refusal comes one step later, where the password proof is checked.
    """
    pid, cid = _pool_with_client(cognito_idp, "ENABLED")

    def srp_failure(username):
        with pytest.raises(ClientError) as exc:
            _srp_sign_in(cognito_idp, pid, cid, username, "Wrong1!")
        err = exc.value.response["Error"]
        return err["Code"], err["Message"]

    assert srp_failure("unknown@example.test") == srp_failure("known@example.test") == (
        "NotAuthorizedException", "Incorrect username or password.")


# ── USER_SRP_AUTH: PASSWORD_VERIFIER checks the proof ─────────────────────────

_SRP_N = int(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DD"
    "EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A637ED6B0BFF5CB6F406B7ED"
    "EE386BFB5A899FA5AE9F24117C4B1FE649286651ECE45B3DC2007CB8A163BF0598DA48361C55D39A69163FA8FD24CF5F"
    "83655D23DCA3AD961C62F356208552BB9ED529077096966D670C354E4ABC9804F1746C08CA18217C32905E462E36CE3B"
    "E39E772C180E86039B2783A2EC07A28FB5C55DF06F4C52C9DE2BCBF6955817183995497CEA956AE515D2261898FA0510"
    "15728E5A8AAAC42DAD33170D04507A33A85521ABDF1CBA64ECFB850458DBEF0A8AEA71575D060C7DB3970F85A6E1E4C7"
    "ABF5AE8CDB0933D71E8C94E04A25619DCEE3D2261AD2EE6BF12FFA06D98A0864D87602733EC86A64521F2B18177B200C"
    "BBE117577A615D6C770988C0BAD946E208E24FA074E5AB3143DB5BFCE0FD108E4B82D120A93AD2CAFFFFFFFFFFFFFFFF",
    16,
)


def _srp_pad(n):
    return n.to_bytes(n.bit_length() // 8 + 1, "big")


def _srp_hash(*parts):
    return int.from_bytes(hashlib.sha256(b"".join(parts)).digest(), "big")


def _srp_a():
    a = secrets.randbelow(_SRP_N - 2) + 1
    return a, pow(2, a, _SRP_N)


def _srp_timestamp():
    now = datetime.datetime.now(datetime.timezone.utc)
    return f"{now:%a %b} {now.day} {now:%H:%M:%S} UTC {now:%Y}"


def _srp_responses(pool_id, params, password, a, big_a, timestamp=None):
    """Client side of PASSWORD_VERIFIER, as the AWS SDKs compute it."""
    timestamp = timestamp or _srp_timestamp()
    pool_name, user_id = pool_id.split("_", 1)[1], params["USER_ID_FOR_SRP"]
    big_b, salt = int(params["SRP_B"], 16), int(params["SALT"], 16)
    k = _srp_hash(_srp_pad(_SRP_N), _srp_pad(2))
    u = _srp_hash(_srp_pad(big_a), _srp_pad(big_b))
    x = _srp_hash(_srp_pad(salt), hashlib.sha256(f"{pool_name}{user_id}:{password}".encode()).digest())
    s = pow(big_b - k * pow(2, x, _SRP_N), a + u * x, _SRP_N)
    prk = hmac.new(_srp_pad(u), _srp_pad(s), hashlib.sha256).digest()
    key = hmac.new(prk, b"Caldera Derived Key\x01", hashlib.sha256).digest()[:16]
    msg = (pool_name + user_id).encode() + base64.b64decode(params["SECRET_BLOCK"]) + timestamp.encode()
    return {
        "USERNAME": user_id,
        "TIMESTAMP": timestamp,
        "PASSWORD_CLAIM_SECRET_BLOCK": params["SECRET_BLOCK"],
        "PASSWORD_CLAIM_SIGNATURE": base64.b64encode(hmac.new(key, msg, hashlib.sha256).digest()).decode(),
    }


def _srp_answer(pid, cid, started, a, big_a, password, timestamp=None):
    """The PASSWORD_VERIFIER answer to a started SRP sign-in."""
    return {"ClientId": cid, "ChallengeName": "PASSWORD_VERIFIER",
            "ChallengeResponses": _srp_responses(pid, started["ChallengeParameters"], password, a, big_a, timestamp)}


def _srp_sign_in(cognito_idp, pid, cid, username, password, admin=False, overrides=None):
    """USER_SRP_AUTH end to end; an override of None drops that response key, a TIMESTAMP one is signed."""
    a, big_a = _srp_a()
    auth = {"AuthFlow": "USER_SRP_AUTH", "ClientId": cid,
            "AuthParameters": {"USERNAME": username, "SRP_A": format(big_a, "x")}}
    started = (cognito_idp.admin_initiate_auth(UserPoolId=pid, **auth) if admin
               else cognito_idp.initiate_auth(**auth))
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"
    assert "Session" not in started
    respond = _srp_answer(pid, cid, started, a, big_a, password, (overrides or {}).get("TIMESTAMP"))
    for key, value in (overrides or {}).items():
        if value is None:
            respond["ChallengeResponses"].pop(key)
        else:
            respond["ChallengeResponses"][key] = value
    if admin:
        return started, cognito_idp.admin_respond_to_auth_challenge(UserPoolId=pid, **respond)
    return started, cognito_idp.respond_to_auth_challenge(**respond)


def _srp_pool(cognito_idp, flows=("ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH")):
    pid = cognito_idp.create_user_pool(PoolName="SrpPool", AliasAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="srp", ExplicitAuthFlows=list(flows),
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="srp-user", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "srp@example.test"},
                        {"Name": "email_verified", "Value": "true"}],
    )
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="srp-user", Password="Correct1!", Permanent=True)
    return pid, cid


@pytest.mark.parametrize("login,admin,timestamp", [
    ("srp-user", False, None),
    ("srp-user", True, None),
    ("srp@example.test", False, None),
    # Days old and a single-digit day: no freshness check.
    ("srp-user", False, "Sat Sep 5 15:34:45 UTC 2026"),
])
def test_cognito_srp_correct_password_issues_tokens(cognito_idp, login, admin, timestamp):
    pid, cid = _srp_pool(cognito_idp)
    started, result = _srp_sign_in(cognito_idp, pid, cid, login, "Correct1!", admin=admin,
                                   overrides={"TIMESTAMP": timestamp} if timestamp else None)
    params = started["ChallengeParameters"]
    assert params["USER_ID_FOR_SRP"] == params["USERNAME"] == "srp-user"
    assert "AccessToken" in result["AuthenticationResult"]

    again = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_SRP_AUTH",
        AuthParameters={"USERNAME": login, "SRP_A": format(_srp_a()[1], "x")},
    )["ChallengeParameters"]
    assert again["SALT"] == params["SALT"]
    assert again["SRP_B"] != params["SRP_B"]


@pytest.mark.parametrize("password,overrides,code,message", [
    ("Wrong1!", {}, "NotAuthorizedException", "Incorrect username or password."),
    ("Correct1!", {"PASSWORD_CLAIM_SIGNATURE": base64.b64encode(bytes(32)).decode()},
     "NotAuthorizedException", "Incorrect username or password."),
    ("Correct1!", {"PASSWORD_CLAIM_SECRET_BLOCK": base64.b64encode(bytes(32)).decode()},
     "NotAuthorizedException", "Incorrect username or password."),
    ("Correct1!", {"PASSWORD_CLAIM_SIGNATURE": "not!base64!!"},
     "InvalidParameterException", "Invalid PASSWORD_CLAIM_SIGNATURE format. Must be a Base64 string."),
    ("Correct1!", {"TIMESTAMP": None}, "InvalidParameterException", "Missing required parameter TIMESTAMP"),
    ("Correct1!", {"PASSWORD_CLAIM_SIGNATURE": None},
     "InvalidParameterException", "Missing required parameter PASSWORD_CLAIM_SIGNATURE"),
    ("Correct1!", {"PASSWORD_CLAIM_SECRET_BLOCK": None},
     "InvalidParameterException", "Missing required parameter PASSWORD_CLAIM_SECRET_BLOCK"),
    ("Correct1!", {"USERNAME": None}, "InvalidParameterException", "Missing required parameter USERNAME"),
    ("Correct1!", {"TIMESTAMP": "not-a-timestamp"},
     "InvalidParameterException", "TIMESTAMP format should be EEE MMM d HH:mm:ss z yyyy in english."),
    ("Correct1!", {"TIMESTAMP": "Tue Sep 015 15:34:45 UTC 2026"},
     "InvalidParameterException", "TIMESTAMP format should be EEE MMM d HH:mm:ss z yyyy in english."),
    # These parse, but the proof is checked over the canonical timestamp.
    ("Correct1!", {"TIMESTAMP": "Sat Sep 05 15:34:45 UTC 2026"},
     "NotAuthorizedException", "Incorrect username or password."),
    ("Correct1!", {"TIMESTAMP": "Mon Sep 5 15:34:45 UTC 2026"},
     "NotAuthorizedException", "Incorrect username or password."),
    # AWS parses the names in any case and GMT as the zone (measured); the proof is over the canonical form.
    ("Correct1!", {"TIMESTAMP": "wed sep 16 06:04:31 UTC 2026"},
     "NotAuthorizedException", "Incorrect username or password."),
    # The zone is the one part AWS reads case-sensitively (measured): lower-casing the whole
    # stamp is a format error, while lower-casing only the names is not.
    ("Correct1!", {"TIMESTAMP": "wed sep 16 06:04:31 utc 2026"},
     "InvalidParameterException", "TIMESTAMP format should be EEE MMM d HH:mm:ss z yyyy in english."),
    ("Correct1!", {"TIMESTAMP": "Wed Sep 16 08:04:31 CEST 2026"},
     "InvalidParameterException", "TIMESTAMP format should be EEE MMM d HH:mm:ss z yyyy in english."),
    ("Correct1!", {"TIMESTAMP": "Wed Sep 16 06:04:31 Z 2026"},
     "InvalidParameterException", "TIMESTAMP format should be EEE MMM d HH:mm:ss z yyyy in english."),
    # Several keys missing: AWS names USERNAME, then TIMESTAMP, then the signature, then the block.
    ("Correct1!", {"TIMESTAMP": None, "PASSWORD_CLAIM_SIGNATURE": None},
     "InvalidParameterException", "Missing required parameter TIMESTAMP"),
    ("Correct1!", {"TIMESTAMP": None, "PASSWORD_CLAIM_SIGNATURE": None, "PASSWORD_CLAIM_SECRET_BLOCK": None},
     "InvalidParameterException", "Missing required parameter TIMESTAMP"),
    ("Correct1!", {"USERNAME": None, "TIMESTAMP": None},
     "InvalidParameterException", "Missing required parameter USERNAME"),
    ("Correct1!", {"PASSWORD_CLAIM_SECRET_BLOCK": None, "PASSWORD_CLAIM_SIGNATURE": None},
     "InvalidParameterException", "Missing required parameter PASSWORD_CLAIM_SIGNATURE"),
], ids=["wrong-password", "zeroed-signature", "wrong-secret-block", "signature-not-base64",
        "timestamp-missing", "signature-missing", "secret-block-missing", "username-missing",
        "timestamp-malformed", "timestamp-three-digit-day", "timestamp-zero-padded-day", "timestamp-wrong-weekday",
        "timestamp-lowercase-names", "timestamp-lowercase-zone", "timestamp-cest", "timestamp-z",
        "timestamp-and-signature-missing",
        "all-but-username-missing", "username-and-timestamp-missing", "signature-and-block-missing"])
def test_cognito_srp_bad_proof_is_refused(cognito_idp, password, overrides, code, message):
    pid, cid = _srp_pool(cognito_idp)
    with pytest.raises(ClientError) as exc:
        _srp_sign_in(cognito_idp, pid, cid, "srp-user", password, overrides=overrides)
    assert exc.value.response["Error"]["Code"] == code
    assert exc.value.response["Error"]["Message"] == message


def test_cognito_srp_salt_never_starts_with_a_zero_byte():
    """The JavaScript SDK pads the salt as an integer, pycognito as a string; a
    leading zero byte is the one case where they disagree, so no salt has one."""
    from ministack.services import cognito as cognito_module

    seeds = [str(n) for n in range(4000)]
    salts = [cognito_module._srp_salt(seed) for seed in seeds]
    assert all(len(salt) == 32 and not salt.startswith("00") for salt in salts)
    # The loop re-hashes at least once for some seed in this range, so it is exercised.
    plain = [hashlib.sha256(f"cognito-srp-salt:{seed}".encode()).digest()[:16].hex() for seed in seeds]
    assert any(p.startswith("00") for p in plain)
    assert len(set(salts)) == len(salts)


def test_cognito_srp_proof_refuses_a_non_hex_srp_a():
    """CUSTOM_AUTH stores SRP_A as sent; the proof check answers False instead of raising."""
    from ministack.services import cognito as cognito_module

    state = {"srp_a": "zzz-not-hex", "srp_b": "2", "b": "1", "salt": "00", "secret_block": "YQ=="}
    assert cognito_module._srp_proof_valid("eu-central-1_pool", {"Username": "u"}, state,
                                           {"PASSWORD_CLAIM_SECRET_BLOCK": "YQ==", "TIMESTAMP": "x",
                                            "PASSWORD_CLAIM_SIGNATURE": "YQ=="}) is False


@pytest.mark.parametrize("flow", ["USER_SRP_AUTH", "USER_PASSWORD_AUTH", "ADMIN_USER_PASSWORD_AUTH"])
def test_cognito_disabled_unconfirmed_user_is_refused_as_disabled(cognito_idp, flow):
    """A user that is both UNCONFIRMED and disabled is refused as disabled in every flow (measured)."""
    pid, cid = _srp_pool(cognito_idp, ["ALLOW_USER_SRP_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH"])
    cognito_idp.sign_up(ClientId=cid, Username="srp-both", Password="Correct1!")
    cognito_idp.admin_disable_user(UserPoolId=pid, Username="srp-both")
    params = {"USERNAME": "srp-both"}
    params.update({"SRP_A": format(_srp_a()[1], "x")} if flow == "USER_SRP_AUTH" else {"PASSWORD": "Correct1!"})
    with pytest.raises(ClientError) as exc:
        if flow == "ADMIN_USER_PASSWORD_AUTH":
            cognito_idp.admin_initiate_auth(UserPoolId=pid, ClientId=cid, AuthFlow=flow, AuthParameters=params)
        else:
            cognito_idp.initiate_auth(ClientId=cid, AuthFlow=flow, AuthParameters=params)
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    assert exc.value.response["Error"]["Message"] == "User is disabled."


def test_cognito_srp_empty_challenge_responses(cognito_idp):
    """No response key at all is its own message on AWS (measured)."""
    pid, cid = _srp_pool(cognito_idp)
    started = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_SRP_AUTH",
                                        AuthParameters={"USERNAME": "srp-user", "SRP_A": format(_srp_a()[1], "x")})
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"
    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(ClientId=cid, ChallengeName="PASSWORD_VERIFIER", ChallengeResponses={})
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "Missing required parameter challenge responses."


@pytest.mark.parametrize("case,code,message", [
    ("missing SRP_A", "InvalidParameterException", "Missing required parameter SRP_A"),
    ("non-hex SRP_A", "InvalidParameterException",
     "1 validation error detected: Value 'zzz-not-hex' at 'sRPA' failed to satisfy constraint: "
     "Member must satisfy regular expression pattern: ^[0-9a-fA-F]+$"),
    ("client without SRP", "InvalidParameterException", "USER_SRP_AUTH is not enabled for the client."),
    ("unknown user", "UserNotFoundException", "User does not exist."),
    ("sub as username", "UserNotFoundException", "User does not exist."),
    ("disabled", "NotAuthorizedException", "User is disabled."),
    ("unconfirmed", "UserNotConfirmedException", "User is not confirmed."),
], ids=["missing-srp-a", "non-hex-srp-a", "client-without-srp", "unknown-user", "sub-as-username", "disabled", "unconfirmed"])
def test_cognito_srp_initiate_refusals(cognito_idp, case, code, message):
    flows = ["ALLOW_USER_PASSWORD_AUTH"] if case == "client without SRP" else ["ALLOW_USER_SRP_AUTH"]
    pid, cid = _srp_pool(cognito_idp, flows)
    username, srp_a = "srp-user", format(_srp_a()[1], "x")
    if case == "missing SRP_A":
        srp_a = None
    elif case == "non-hex SRP_A":
        srp_a = "zzz-not-hex"
    elif case == "unknown user":
        username = "ghost"
    elif case == "sub as username":
        attrs = cognito_idp.admin_get_user(UserPoolId=pid, Username=username)["UserAttributes"]
        username = next(a["Value"] for a in attrs if a["Name"] == "sub")
    elif case == "disabled":
        cognito_idp.admin_disable_user(UserPoolId=pid, Username=username)
    elif case == "unconfirmed":
        username = "srp-unconfirmed"
        cognito_idp.sign_up(ClientId=cid, Username=username, Password="Correct1!")
    auth_params = {"USERNAME": username, **({"SRP_A": srp_a} if srp_a else {})}
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_SRP_AUTH", AuthParameters=auth_params)
    assert exc.value.response["Error"]["Code"] == code
    assert exc.value.response["Error"]["Message"] == message


@pytest.mark.parametrize("admin", [False, True])
def test_cognito_srp_reset_required_is_answered_after_the_proof(cognito_idp, admin):
    pid, cid = _srp_pool(cognito_idp)
    cognito_idp.admin_reset_user_password(UserPoolId=pid, Username="srp-user")
    with pytest.raises(ClientError) as exc:
        _srp_sign_in(cognito_idp, pid, cid, "srp-user", "Wrong1!", admin=admin)
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    with pytest.raises(ClientError) as exc:
        _srp_sign_in(cognito_idp, pid, cid, "srp-user", "Correct1!", admin=admin)
    assert exc.value.response["Error"]["Code"] == "PasswordResetRequiredException"
    assert exc.value.response["Error"]["Message"] == "Password reset required for the user"


def test_cognito_srp_challenge_answers_repeated_proofs(cognito_idp):
    """A wrong proof does not use up the challenge, and a correct one can be sent twice."""
    pid, cid = _srp_pool(cognito_idp)
    a, big_a = _srp_a()
    params = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_SRP_AUTH",
        AuthParameters={"USERNAME": "srp-user", "SRP_A": format(big_a, "x")},
    )["ChallengeParameters"]

    def respond(password):
        return cognito_idp.respond_to_auth_challenge(
            ClientId=cid, ChallengeName="PASSWORD_VERIFIER",
            ChallengeResponses=_srp_responses(pid, params, password, a, big_a),
        )

    with pytest.raises(ClientError) as exc:
        respond("Wrong1!")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    assert "AccessToken" in respond("Correct1!")["AuthenticationResult"]
    assert "AccessToken" in respond("Correct1!")["AuthenticationResult"]


@pytest.mark.parametrize("big_a", [0, _SRP_N], ids=["srp-a-zero", "srp-a-equals-n"])
def test_cognito_srp_degenerate_srp_a_gets_a_challenge_then_fails_the_proof(cognito_idp, big_a):
    """AWS answers SRP_A = 0 or N with a challenge and refuses the proof (measured)."""
    pid, cid = _srp_pool(cognito_idp)
    started = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_SRP_AUTH",
        AuthParameters={"USERNAME": "srp-user", "SRP_A": format(big_a, "x")},
    )
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"
    assert "Session" not in started
    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid, ChallengeName="PASSWORD_VERIFIER",
            ChallengeResponses=_srp_responses(pid, started["ChallengeParameters"], "Correct1!", 1, big_a),
        )
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    assert exc.value.response["Error"]["Message"] == "Incorrect username or password."


@pytest.mark.parametrize("sent,signed", [
    ("Wed Sep 16 06:04:31 GMT 2026", "Wed Sep 16 06:04:31 UTC 2026"),
    ("wed sep 16 06:04:31 UTC 2026", "Wed Sep 16 06:04:31 UTC 2026"),
    ("Sat Sep 05 15:34:45 UTC 2026", "Sat Sep 5 15:34:45 UTC 2026"),
], ids=["zone-gmt", "lowercase-names", "zero-padded-day"])
def test_cognito_srp_proof_over_the_canonical_timestamp_issues_tokens(cognito_idp, sent, signed):
    """The accepting half of the canonical-form rule (measured): a stamp that parses but
    differs from its canonical form is accepted when the proof is signed over that form."""
    pid, cid = _srp_pool(cognito_idp)
    a, big_a = _srp_a()
    started = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_SRP_AUTH",
        AuthParameters={"USERNAME": "srp-user", "SRP_A": format(big_a, "x")},
    )
    responses = _srp_responses(pid, started["ChallengeParameters"], "Correct1!", a, big_a, signed)
    responses["TIMESTAMP"] = sent
    result = cognito_idp.respond_to_auth_challenge(
        ClientId=cid, ChallengeName="PASSWORD_VERIFIER", ChallengeResponses=responses)
    assert "AccessToken" in result["AuthenticationResult"]


def test_cognito_srp_client_without_explicit_auth_flows_gets_the_challenge(cognito_idp):
    """A client created with no ExplicitAuthFlows allows USER_SRP_AUTH (measured)."""
    pid, _ = _srp_pool(cognito_idp)
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="no-flows")["UserPoolClient"]["ClientId"]
    started = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_SRP_AUTH",
        AuthParameters={"USERNAME": "srp-user", "SRP_A": format(_srp_a()[1], "x")},
    )
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"
    assert "Session" not in started


def test_cognito_srp_temporary_password_requires_new_password(cognito_idp):
    pid, cid = _srp_pool(cognito_idp)
    cognito_idp.admin_create_user(UserPoolId=pid, Username="srp-new", TemporaryPassword="Temp1234!",
                                  MessageAction="SUPPRESS")
    _, challenge = _srp_sign_in(cognito_idp, pid, cid, "srp-new", "Temp1234!")
    assert challenge["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    assert {"requiredAttributes", "userAttributes"} <= set(challenge["ChallengeParameters"])

    done = cognito_idp.respond_to_auth_challenge(
        ClientId=cid, ChallengeName="NEW_PASSWORD_REQUIRED", Session=challenge["Session"],
        ChallengeResponses={"USERNAME": "srp-new", "NEW_PASSWORD": "Changed1!"},
    )
    assert "AccessToken" in done["AuthenticationResult"]
    _, result = _srp_sign_in(cognito_idp, pid, cid, "srp-new", "Changed1!")
    assert "AccessToken" in result["AuthenticationResult"]


def test_cognito_identity_pool_credentials_are_sts_sessions(cognito_identity):
    """Vended identity-pool credentials compose with the rest of the emulator:
    GetCallerIdentity resolves them as the pool role assumed with the AWS
    session name CognitoIdentityCredentials (previously they were unregistered,
    so AUTH=true rejected them as an invalid security token)."""
    import boto3

    pool_id = cognito_identity.create_identity_pool(
        IdentityPoolName="SessionPool", AllowUnauthenticatedIdentities=True,
    )["IdentityPoolId"]
    cognito_identity.set_identity_pool_roles(
        IdentityPoolId=pool_id,
        Roles={"unauthenticated": "arn:aws:iam::000000000000:role/UnauthPoolRole"},
    )
    identity_id = cognito_identity.get_id(IdentityPoolId=pool_id)["IdentityId"]
    creds = cognito_identity.get_credentials_for_identity(
        IdentityId=identity_id)["Credentials"]

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    session_sts = boto3.client(
        "sts", endpoint_url=endpoint, region_name="us-east-1",
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretKey"],
        aws_session_token=creds["SessionToken"],
    )
    ident = session_sts.get_caller_identity()
    assert ident["Arn"] == (
        "arn:aws:sts::000000000000:assumed-role/UnauthPoolRole/CognitoIdentityCredentials")
    assert ident["UserId"].endswith(":CognitoIdentityCredentials")


def test_cognito_presignup_trigger_fires_on_plain_signup(cognito_idp, lam):
    """A pool's PreSignUp Lambda runs on ordinary SignUp: autoConfirmUser
    confirms the account (no code delivery), and a rejecting trigger blocks
    the sign-up with UserLambdaValidationException, as on AWS."""
    import io
    import zipfile

    fname = f"presignup-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    if event['userName'].startswith('deny'):\n"
        "        raise Exception('no room for you')\n"
        "    event['response']['autoConfirmUser'] = True\n"
        "    event['response']['autoVerifyEmail'] = True\n"
        "    return event\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )
    fn_arn = f"arn:aws:lambda:us-east-1:000000000000:function:{fname}"

    pid = cognito_idp.create_user_pool(
        PoolName=f"presignup-{fname}",
        LambdaConfig={"PreSignUp": fn_arn},
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c")["UserPoolClient"]["ClientId"]

    resp = cognito_idp.sign_up(
        ClientId=cid, Username="alice", Password="Passw0rd!x",
        UserAttributes=[{"Name": "email", "Value": "alice@example.com"}])
    assert resp["UserConfirmed"] is True
    assert "CodeDeliveryDetails" not in resp
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="alice")
    assert user["UserStatus"] == "CONFIRMED"
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs.get("email_verified") == "true"

    with pytest.raises(ClientError) as exc:
        cognito_idp.sign_up(ClientId=cid, Username="deny-bob", Password="Passw0rd!x")
    assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
    with pytest.raises(ClientError):
        cognito_idp.admin_get_user(UserPoolId=pid, Username="deny-bob")

    cognito_idp.delete_user_pool(UserPoolId=pid)
    lam.delete_function(FunctionName=fname)


def test_cognito_presignup_event_username_is_sub_in_username_attributes_pool(cognito_idp, lam):
    """The PreSignUp event's userName is the generated sub, not the email signed up with."""
    fn_arn = _create_lambda(lam, f"presignup-sub-{_uuid_mod.uuid4().hex[:8]}", (
        "def handler(event, context):\n"
        "    raise Exception('userName=' + event['userName'])\n"
    ))
    pid = cognito_idp.create_user_pool(
        PoolName="PreSignUpUsernameIsSub", UsernameAttributes=["email"],
        LambdaConfig={"PreSignUp": fn_arn},
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="c")["UserPoolClient"]["ClientId"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.sign_up(ClientId=cid, Username="presignup-sub@example.com", Password="Passw0rd!x")
    assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
    user_name = exc.value.response["Error"]["Message"].split("userName=", 1)[1][:36]
    assert str(_uuid_mod.UUID(user_name)) == user_name
    cognito_idp.delete_user_pool(UserPoolId=pid)
    lam.delete_function(FunctionName=fn_arn.rsplit(":", 1)[-1])


def test_cognito_discovery_document_is_self_consistent_at_the_issuer_host():
    """OIDC discovery requires the document's issuer to equal the URL it was
    fetched from. Routing the AWS hostname to MiniStack satisfies that, and
    behind a TLS terminator every URL has to be https or it disagrees with the
    https issuer."""
    import json as _json
    import urllib.request

    from conftest import make_client
    cognito = make_client("cognito-idp")
    pool_id = cognito.create_user_pool(PoolName="oidc-consistent")["UserPool"]["Id"]
    aws_host = "cognito-idp.us-east-1.amazonaws.com"
    endpoints = ("jwks_uri", "authorization_endpoint", "token_endpoint",
                 "userinfo_endpoint", "end_session_endpoint")

    def fetch(host, forwarded_proto=None):
        req = urllib.request.Request(
            f"{ENDPOINT}/{pool_id}/.well-known/openid-configuration")
        req.add_header("Host", host)
        if forwarded_proto:
            req.add_header("X-Forwarded-Proto", forwarded_proto)
        with urllib.request.urlopen(req) as r:
            return _json.loads(r.read())

    # The issuer keeps the AWS form, so it still matches the JWT iss claim.
    plain = fetch(aws_host)
    assert plain["issuer"] == f"https://{aws_host}/{pool_id}"
    assert all(plain[name].startswith(f"http://{aws_host}") for name in endpoints)

    secured = fetch(aws_host, "https")
    origin = f"https://{aws_host}"
    assert secured["issuer"] == f"{origin}/{pool_id}"
    for name in endpoints:
        assert secured[name].startswith(origin), name

    # The keys are really served at that host, so discovery can follow jwks_uri.
    keys = urllib.request.Request(f"{ENDPOINT}/{pool_id}/.well-known/jwks.json")
    keys.add_header("Host", aws_host)
    with urllib.request.urlopen(keys) as r:
        assert "keys" in _json.loads(r.read())


def _federation_id_claims(cid, redirect_location):
    code = _parse_qs(urlparse(redirect_location).query)["code"][0]
    token_data = (
        f"grant_type=authorization_code&code={code}"
        f"&client_id={cid}&redirect_uri=http://localhost:3000/callback"
    ).encode()
    req = urllib.request.Request(
        f"{ENDPOINT}/oauth2/token", data=token_data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(req) as resp:
        id_token = json.loads(resp.read())["id_token"]
    payload = id_token.split(".")[1]
    payload += "=" * (-len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload))


@pytest.mark.parametrize("nonce", ["n-0S6_WzA2Mj", ""])
def test_cognito_saml_federation_id_token_nonce(cognito_idp, nonce):
    """The authorize nonce reaches the ID token of a SAML federation sign-in; no nonce, no claim."""
    pid, cid = _setup_saml_pool(cognito_idp)
    nonce_qs = f"&nonce={nonce}" if nonce else ""
    url = (
        f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
        f"&redirect_uri=http://localhost:3000/callback"
        f"&identity_provider=TestSAML&state=s&scope=openid{nonce_qs}"
    )
    try:
        _no_redirect_opener.open(url)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["RelayState"][0]

    saml_resp = _build_mock_saml_response(
        name_id="nonce@example.com",
        attributes={"http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress": "nonce@example.com"},
    )
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse",
        data=_urlencode({"SAMLResponse": saml_resp, "RelayState": relay_state}).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        callback_location = e.headers.get("Location", "")

    claims = _federation_id_claims(cid, callback_location)
    assert claims.get("nonce") == (nonce or None)


@pytest.mark.parametrize("nonce", ["n-0S6_WzA2Mj", ""])
def test_cognito_oidc_federation_id_token_nonce(cognito_idp, nonce):
    """The authorize nonce reaches the ID token of an OIDC federation sign-in; no nonce, no claim."""
    token_url, _recorded, stop = _start_fake_oidc_idp(
        {"sub": "user-nonce", "email": "nonce@example.com", "name": "Nonce"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url)
        nonce_qs = f"&nonce={nonce}" if nonce else ""
        authorize_url = (
            f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestOIDC&state=s&scope=openid{nonce_qs}"
        )
        try:
            _no_redirect_opener.open(authorize_url)
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["state"][0]

        try:
            _no_redirect_opener.open(f"{ENDPOINT}/oauth2/idpresponse?code=idp-code&state={relay_state}")
            assert False, "Expected 302 back to the app"
        except urllib.error.HTTPError as e:
            callback_location = e.headers.get("Location", "")

        claims = _federation_id_claims(cid, callback_location)
        assert claims.get("nonce") == (nonce or None)
    finally:
        stop()


_LINKING_PRESIGNUP_HANDLER = (
    "import json, os, urllib.request\n"
    "def handler(event, ctx):\n"
    "    req = urllib.request.Request(\n"
    "        os.environ['AWS_ENDPOINT_URL'],\n"
    "        data=json.dumps({\n"
    "            'UserPoolId': event['userPoolId'],\n"
    "            'DestinationUser': {'ProviderName': 'Cognito',\n"
    "                                'ProviderAttributeValue': 'native-user'},\n"
    "            'SourceUser': {'ProviderName': '%(provider)s',\n"
    "                           'ProviderAttributeName': 'Cognito_Subject',\n"
    "                           'ProviderAttributeValue': '%(subject)s'},\n"
    "        }).encode(),\n"
    "        headers={\n"
    "            'Content-Type': 'application/x-amz-json-1.1',\n"
    "            'X-Amz-Target': 'AWSCognitoIdentityProviderService.AdminLinkProviderForUser',\n"
    "        },\n"
    "        method='POST',\n"
    "    )\n"
    "    urllib.request.urlopen(req, timeout=6).read()\n"
    "    return event\n"
)


def _create_presignup_linking_lambda(lam, fn_name, provider, subject):
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(
            _LINKING_PRESIGNUP_HANDLER % {"provider": provider, "subject": subject})},
        Timeout=8,
    )
    return lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]


def _linktest_token_response(cid, redirect_location):
    code = _parse_qs(urlparse(redirect_location).query)["code"][0]
    req = urllib.request.Request(
        f"{ENDPOINT}/oauth2/token",
        data=(f"grant_type=authorization_code&code={code}&client_id={cid}"
              f"&redirect_uri=http://localhost:3000/callback").encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read())


def _saml_first_sign_in_location(cid, name_id):
    try:
        _no_redirect_opener.open(
            f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestSAML&state=s&scope=openid")
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["RelayState"][0]
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse",
        data=_urlencode({"SAMLResponse": _build_mock_saml_response(name_id=name_id),
                         "RelayState": relay_state}).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        return e.headers.get("Location", "")


def _linktest_native_sub(cognito_idp, pid, username):
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username=username)
    return {a["Name"]: a["Value"] for a in user["UserAttributes"]}["sub"]


def test_cognito_saml_presignup_link_resolves_first_sign_in_to_linked_user(cognito_idp, lam):
    """AdminLinkProviderForUser called inside PreSignUp_ExternalProvider applies to the same sign-in."""
    fn_arn = _create_presignup_linking_lambda(
        lam, "ministack-presignup-saml-link", "TestSAML", "linked-saml@example.com")
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"PreSignUp": fn_arn})
    cognito_idp.admin_create_user(UserPoolId=pid, Username="native-user", MessageAction="SUPPRESS")
    native_sub = _linktest_native_sub(cognito_idp, pid, "native-user")

    location = _saml_first_sign_in_location(cid, "linked-saml@example.com")

    tokens = _linktest_token_response(cid, location)
    assert _decode_jwt_claims(tokens["id_token"])["cognito:username"] == "native-user"
    assert _decode_jwt_claims(tokens["id_token"])["sub"] == native_sub
    assert _decode_jwt_claims(tokens["access_token"])["sub"] == native_sub
    with pytest.raises(ClientError):
        cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_linked-saml@example.com")


def test_cognito_saml_presignup_without_link_still_creates_federated_user(cognito_idp, lam):
    """A PreSignUp trigger that links a different identity leaves this sign-in a new user."""
    fn_arn = _create_presignup_linking_lambda(
        lam, "ministack-presignup-saml-other-link", "TestSAML", "someone-else@example.com")
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"PreSignUp": fn_arn})
    cognito_idp.admin_create_user(UserPoolId=pid, Username="native-user", MessageAction="SUPPRESS")

    _saml_first_sign_in_location(cid, "unlinked@example.com")

    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_unlinked@example.com")
    assert user["UserStatus"] == "EXTERNAL_PROVIDER"


def test_cognito_oidc_presignup_link_resolves_first_sign_in_to_linked_user(cognito_idp, lam):
    """The OIDC callback also applies a link made inside PreSignUp_ExternalProvider."""
    fn_arn = _create_presignup_linking_lambda(
        lam, "ministack-presignup-oidc-link", "TestOIDC", "user-linked")
    token_url, _recorded, stop = _start_fake_oidc_idp(
        {"sub": "user-linked", "email": "linked-oidc@example.com"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, lambda_config={"PreSignUp": fn_arn})
        cognito_idp.admin_create_user(UserPoolId=pid, Username="native-user", MessageAction="SUPPRESS")
        native_sub = _linktest_native_sub(cognito_idp, pid, "native-user")

        try:
            _no_redirect_opener.open(
                f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
                f"&redirect_uri=http://localhost:3000/callback"
                f"&identity_provider=TestOIDC&state=s&scope=openid")
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["state"][0]
        try:
            _no_redirect_opener.open(f"{ENDPOINT}/oauth2/idpresponse?code=idp-code&state={relay_state}")
            assert False, "Expected 302 back to the app"
        except urllib.error.HTTPError as e:
            location = e.headers.get("Location", "")

        tokens = _linktest_token_response(cid, location)
        claims = _decode_jwt_claims(tokens["id_token"])
        assert claims["cognito:username"] == "native-user"
        assert claims["sub"] == native_sub
        with pytest.raises(ClientError):
            cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_user-linked")
    finally:
        stop()


def test_cognito_federation_access_token_pretoken_event_has_user_attributes(cognito_idp, lam):
    """The access-token PreTokenGeneration event of a federation /oauth2/token carries userAttributes and groups."""
    handler = (
        "def handler(event, ctx):\n"
        "    attrs = event['request'].get('userAttributes') or {}\n"
        "    groups = event['request'].get('groupConfiguration', {}).get('groupsToOverride') or []\n"
        "    event['response']['claimsAndScopeOverrideDetails'] = {\n"
        "        'accessTokenGeneration': {'claimsToAddOrOverride': {\n"
        "            'seen_sub': attrs.get('sub', 'MISSING'),\n"
        "            'seen_groups': ','.join(groups),\n"
        "        }},\n"
        "    }\n"
        "    return event\n"
    )
    lam.create_function(
        FunctionName="ministack-pretoken-federation-access", Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    fn_arn = lam.get_function(
        FunctionName="ministack-pretoken-federation-access")["Configuration"]["FunctionArn"]
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={
        "PreTokenGenerationConfig": {"LambdaArn": fn_arn, "LambdaVersion": "V2_0"}})
    cognito_idp.create_group(UserPoolId=pid, GroupName="admins")

    location = _saml_first_sign_in_location(cid, "pretoken@example.com")
    # Join the group after provisioning but before the code is redeemed.
    cognito_idp.admin_add_user_to_group(
        UserPoolId=pid, Username="TestSAML_pretoken@example.com", GroupName="admins")
    tokens = _linktest_token_response(cid, location)

    access = _decode_jwt_claims(tokens["access_token"])
    assert access["seen_sub"] == access["sub"]
    assert access["seen_groups"] == f"{pid}_TestSAML,admins"


# Secret-hash checks run under AUTH=true; server tests need a MiniStack started with it.
_requires_auth = pytest.mark.skipif(os.environ.get("AUTH", "").lower() != "true",
                                    reason="secret-hash checks need a MiniStack server with AUTH=true")
def _api_issued_tokens(cognito_idp, pool_name):
    """A pool with a confidential client and a user signed in through InitiateAuth.

    Returns (pool_id, client, AuthenticationResult).
    """
    pid = cognito_idp.create_user_pool(PoolName=pool_name)["UserPool"]["Id"]
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="bff", GenerateSecret=True,
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]
    cognito_idp.admin_create_user(
        UserPoolId=pid, Username="apirefresh", MessageAction="SUPPRESS",
        UserAttributes=[
            {"Name": "email", "Value": "apirefresh@example.com"},
            {"Name": "email_verified", "Value": "true"},
        ],
    )
    cognito_idp.admin_set_user_password(
        UserPoolId=pid, Username="apirefresh", Password="Refresh-Pass1", Permanent=True)
    tokens = cognito_idp.initiate_auth(
        ClientId=client["ClientId"], AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "apirefresh", "PASSWORD": "Refresh-Pass1",
                        "SECRET_HASH": _cognito_secret_hash(client, "apirefresh")},
    )["AuthenticationResult"]
    return pid, client, tokens


def _oauth2_refresh(client, refresh_token, client_secret=None):
    """POST a refresh_token grant to /oauth2/token, authenticating the client with HTTP Basic."""
    secret = client["ClientSecret"] if client_secret is None else client_secret
    basic = base64.b64encode(f"{client['ClientId']}:{secret}".encode()).decode()
    status, _, body = _post_form(
        f"{ENDPOINT}/oauth2/token",
        {"grant_type": "refresh_token", "client_id": client["ClientId"], "refresh_token": refresh_token},
        headers={"Authorization": f"Basic {basic}"},
    )
    return status, json.loads(body)


def test_cognito_oauth2_token_refreshes_api_issued_refresh_token(cognito_idp):
    """/oauth2/token refreshes a token issued by InitiateAuth, not only one from the Hosted UI code flow."""
    _, client, tokens = _api_issued_tokens(cognito_idp, "OAuthApiRefreshPool")

    status, body = _oauth2_refresh(client, tokens["RefreshToken"])

    assert status == 200, body
    assert set(body) >= {"access_token", "id_token", "token_type", "expires_in"}
    assert "refresh_token" not in body
    id_claims = _decode_jwt_claims(body["id_token"])
    assert id_claims["token_use"] == "id"
    assert id_claims["email"] == "apirefresh@example.com"
    assert _decode_jwt_claims(body["access_token"])["client_id"] == client["ClientId"]
    assert cognito_idp.get_user(AccessToken=body["access_token"])["Username"] == "apirefresh"


def test_cognito_oauth2_token_rejects_revoked_api_issued_refresh_token(cognito_idp):
    _, client, tokens = _api_issued_tokens(cognito_idp, "OAuthApiRefreshRevokedPool")
    assert _oauth2_refresh(client, tokens["RefreshToken"])[0] == 200

    cognito_idp.revoke_token(
        Token=tokens["RefreshToken"], ClientId=client["ClientId"], ClientSecret=client["ClientSecret"])

    status, body = _oauth2_refresh(client, tokens["RefreshToken"])
    assert status == 400
    assert body["error"] == "invalid_grant"


def test_cognito_oauth2_token_rejects_api_issued_refresh_token_of_another_client(cognito_idp):
    pid, client, tokens = _api_issued_tokens(cognito_idp, "OAuthApiRefreshOtherClientPool")
    other = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="other", GenerateSecret=True)["UserPoolClient"]
    assert _oauth2_refresh(client, tokens["RefreshToken"])[0] == 200

    status, body = _oauth2_refresh(other, tokens["RefreshToken"])
    assert status == 400
    assert body["error"] == "invalid_grant"


def test_cognito_oauth2_token_rejects_api_issued_refresh_token_with_wrong_secret(cognito_idp):
    _, client, tokens = _api_issued_tokens(cognito_idp, "OAuthApiRefreshWrongSecretPool")

    status, body = _oauth2_refresh(client, tokens["RefreshToken"], client_secret="wrong")

    assert status == 400
    assert body["error"] == "invalid_client"


def test_cognito_oauth2_token_rejects_api_issued_refresh_token_without_secret(cognito_idp):
    _, client, tokens = _api_issued_tokens(cognito_idp, "OAuthApiRefreshNoSecretPool")

    status, _, body = _post_form(
        f"{ENDPOINT}/oauth2/token",
        {"grant_type": "refresh_token", "client_id": client["ClientId"],
         "refresh_token": tokens["RefreshToken"]},
    )

    assert status == 400
    assert json.loads(body)["error"] == "invalid_client"


@pytest.mark.parametrize("case", ["garbage", "access_token", "deleted_pool"])
def test_cognito_oauth2_token_rejects_invalid_refresh_token(cognito_idp, case):
    """A string that is not a refresh token of an existing pool mints no tokens."""
    pid, client, tokens = _api_issued_tokens(cognito_idp, f"OAuthApiRefreshInvalid-{case}")
    token = {
        "garbage": "not-a-refresh-token",
        "access_token": tokens["AccessToken"],
        "deleted_pool": tokens["RefreshToken"],
    }[case]
    if case == "deleted_pool":
        assert _oauth2_refresh(client, token)[0] == 200
        cognito_idp.delete_user_pool(UserPoolId=pid)

    status, body = _oauth2_refresh(client, token)

    assert status == 400
    assert body["error"] == "invalid_grant"
# App-client secrets are independent of the stack's IAM AUTH switch.

def _cognito_secret_hash(client, username):
    digest = hmac.new(
        client["ClientSecret"].encode(),
        (username + client["ClientId"]).encode(),
        hashlib.sha256,
    ).digest()
    return base64.b64encode(digest).decode()


_SECRET_HASH_OPERATIONS = (
    "SignUp", "ConfirmSignUp", "ResendConfirmationCode", "ForgotPassword",
    "ConfirmForgotPassword", "InitiateAuth", "AdminInitiateAuth",
    "RespondToAuthChallenge", "AdminRespondToAuthChallenge",
)


@pytest.mark.parametrize("action", _SECRET_HASH_OPERATIONS)
@pytest.mark.parametrize("hash_kind", [
    "missing", "wrong", "unicode-surrogate", "no-secret-client", "no-secret-with-hash",
])
def test_cognito_secret_hash_dispatch_prevents_side_effects(monkeypatch, action, hash_kind):
    """Refusal precedes user/token changes, code delivery, and Lambda callbacks."""
    import ministack.app as app_mod
    from ministack.core.responses import AccountRegionScopedDict

    mod = _cognito_module()
    monkeypatch.setattr(app_mod, "AUTH", True)
    # These stores belong to the test process, never the running server.
    monkeypatch.setattr(mod, "_user_pools", AccountRegionScopedDict())
    monkeypatch.setattr(mod, "_refresh_tokens", {})
    monkeypatch.setattr(mod, "_challenge_sessions", {})
    monkeypatch.setattr(mod, "_revoked_tokens", set())
    pid = json.loads(mod._create_user_pool({"PoolName": "SecretHashDispatch", "AutoVerifiedAttributes": ["email"]})[2])["UserPool"]["Id"]
    client = json.loads(mod._create_user_pool_client({
        "UserPoolId": pid, "ClientName": "app", "GenerateSecret": not hash_kind.startswith("no-secret"),
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH"],
    })[2])["UserPoolClient"]
    cid = client["ClientId"]
    mod._admin_create_user({
        "UserPoolId": pid, "Username": "existing", "TemporaryPassword": "Correct1!",
        "MessageAction": "SUPPRESS", "UserAttributes": [
            {"Name": "email", "Value": "existing@example.test"}, {"Name": "email_verified", "Value": "true"}],
    })
    mod._admin_set_user_password({
        "UserPoolId": pid, "Username": "existing", "Password": "Correct1!", "Permanent": True,
    })
    payload = {"ClientId": cid}
    if action.endswith("InitiateAuth"):
        payload.update({
            "AuthFlow": "ADMIN_USER_PASSWORD_AUTH" if action.startswith("Admin") else "USER_PASSWORD_AUTH",
            "AuthParameters": {"USERNAME": "existing", "PASSWORD": "Correct1!"},
        })
        hash_container, hash_key = payload["AuthParameters"], "SECRET_HASH"
    elif action.endswith("RespondToAuthChallenge"):
        mod._user_pools[pid]["_users"]["existing"]["UserStatus"] = "FORCE_CHANGE_PASSWORD"
        payload.update({
            "ChallengeName": "NEW_PASSWORD_REQUIRED", "Session": "test-session",
            "ChallengeResponses": {"USERNAME": "existing", "NEW_PASSWORD": "Changed1!"},
        })
        hash_container, hash_key = payload["ChallengeResponses"], "SECRET_HASH"
    else:
        payload["Username"] = "new-user" if action == "SignUp" else "existing"
        if action in ("SignUp", "ConfirmForgotPassword"):
            payload["Password"] = "Changed1!"
        if action in ("ConfirmSignUp", "ConfirmForgotPassword"):
            payload["ConfirmationCode"] = "123456" if action == "ConfirmSignUp" else "654321"
            # A user the code was issued to, so only the secret decides.
            existing = mod._user_pools[pid]["_users"]["existing"]
            if action == "ConfirmSignUp":
                existing.update(UserStatus="UNCONFIRMED", _confirmation_code="123456")
            else:
                existing["_reset_code"] = "654321"
        if action == "ResendConfirmationCode":
            mod._user_pools[pid]["_users"]["existing"]["UserStatus"] = "UNCONFIRMED"
        hash_container, hash_key = payload, "SecretHash"
    if action.startswith("Admin"):
        payload["UserPoolId"] = pid
    if hash_kind == "wrong":
        # A valid base64 HMAC for a different username must still fail.
        hash_container[hash_key] = _cognito_secret_hash(client, "some-other-user")
    elif hash_kind == "unicode-surrogate":
        # json.loads accepts escaped lone surrogates on the raw API path.
        hash_container[hash_key] = "\ud800"
    elif hash_kind == "no-secret-with-hash":
        hash_container[hash_key] = "unneeded-secret-hash"
    callbacks = []
    for name in ("_send_verification_email", "_apply_presignup_trigger", "_apply_pretoken_trigger"):
        spy = Mock(wraps=getattr(mod, name))
        monkeypatch.setattr(mod, name, spy)
        callbacks.append(spy)
    def snapshot():
        return {
            key: value.to_dict() if hasattr(value, "to_dict") else value
            for key, value in mod.get_state().items()
        }

    before = snapshot()
    status, _, body = asyncio.run(mod._dispatch_idp(action, payload))
    if hash_kind == "no-secret-client" or (
        hash_kind == "no-secret-with-hash" and action.endswith("RespondToAuthChallenge")
    ):
        assert status == 200, json.loads(body)
        return
    assert snapshot() == before
    for spy in callbacks:
        spy.assert_not_called()
    assert status == 400
    error = json.loads(body)
    if hash_kind == "no-secret-with-hash":
        assert error["__type"].split("#")[-1] == "InvalidParameterException"
        assert error["message"] == f"App client {cid} is not configured for secret but secret hash was received"
        return
    assert error["__type"].split("#")[-1] == "NotAuthorizedException"
    assert error["message"] == (
        f"Client {cid} is configured with secret but SECRET_HASH was not received"
        if hash_kind == "missing" else f"Unable to verify secret hash for client {cid}"
    )


def test_cognito_secret_hash_not_checked_without_auth(monkeypatch):
    import ministack.app as app_mod
    from ministack.core.responses import AccountRegionScopedDict

    mod = _cognito_module()
    monkeypatch.setattr(app_mod, "AUTH", False)
    monkeypatch.setattr(mod, "_user_pools", AccountRegionScopedDict())
    pid = json.loads(mod._create_user_pool({"PoolName": "NoAuthSecret"})[2])["UserPool"]["Id"]
    cid = json.loads(mod._create_user_pool_client({
        "UserPoolId": pid, "ClientName": "app", "GenerateSecret": True,
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH"],
    })[2])["UserPoolClient"]["ClientId"]
    mod._admin_create_user({"UserPoolId": pid, "Username": "u", "TemporaryPassword": "Correct1!",
                            "MessageAction": "SUPPRESS"})
    mod._admin_set_user_password({"UserPoolId": pid, "Username": "u", "Password": "Correct1!", "Permanent": True})
    status, _, body = asyncio.run(mod._dispatch_idp("InitiateAuth", {
        "ClientId": cid, "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "u", "PASSWORD": "Correct1!"},
    }))
    assert status == 200, body


def _secret_hash_pool(cognito_idp, **pool_options):
    pid = cognito_idp.create_user_pool(PoolName="SecretHashPool", **pool_options)["UserPool"]["Id"]
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="secret-app", GenerateSecret=True,
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH",
                           "ALLOW_USER_SRP_AUTH", "ALLOW_CUSTOM_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]
    return pid, client


def _secret_hash_user(cognito_idp, pid, username="canonical-user", permanent=True):
    user = cognito_idp.admin_create_user(
        UserPoolId=pid, Username=username, TemporaryPassword="Correct1!", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "alias@example.test"},
                        {"Name": "email_verified", "Value": "true"}],
    )["User"]
    if permanent:
        cognito_idp.admin_set_user_password(
            UserPoolId=pid, Username=user["Username"], Password="Correct1!", Permanent=True,
        )
    return user


@_requires_auth
def test_cognito_secret_hash_self_service(cognito_idp):
    pid, client = _secret_hash_pool(cognito_idp)
    params = {"ClientId": client["ClientId"], "Username": "signup-user",
              "SecretHash": _cognito_secret_hash(client, "signup-user")}
    signup = cognito_idp.sign_up(
        **params, Password="Correct1!", UserAttributes=[{"Name": "email", "Value": "signup@example.test"}],
    )
    assert signup["UserConfirmed"] is False
    assert "CodeDeliveryDetails" in cognito_idp.resend_confirmation_code(**params)
    cognito_idp.confirm_sign_up(**params, ConfirmationCode="123456")
    assert cognito_idp.admin_get_user(UserPoolId=pid, Username="signup-user")["UserStatus"] == "CONFIRMED"
    assert "CodeDeliveryDetails" in cognito_idp.forgot_password(**params)
    cognito_idp.confirm_forgot_password(**params, ConfirmationCode="654321", Password="Changed1!")
    auth = cognito_idp.initiate_auth(
        ClientId=client["ClientId"], AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "signup-user", "PASSWORD": "Changed1!",
                        "SECRET_HASH": params["SecretHash"]},
    )
    assert cognito_idp.get_user(AccessToken=auth["AuthenticationResult"]["AccessToken"])["Username"] == "signup-user"


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize("login", ["canonical-user", "alias@example.test"])
def test_cognito_secret_hash_password_uses_submitted_alias(cognito_idp, admin, login):
    pid, client = _secret_hash_pool(cognito_idp, AliasAttributes=["email"])
    _secret_hash_user(cognito_idp, pid)
    kwargs = {
        "ClientId": client["ClientId"],
        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH" if admin else "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": login, "PASSWORD": "Correct1!",
                           "SECRET_HASH": _cognito_secret_hash(client, login)},
    }
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    if admin:
        kwargs["UserPoolId"] = pid
    result = initiate(**kwargs)["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "canonical-user"
    if login != "canonical-user":
        kwargs["AuthParameters"]["SECRET_HASH"] = _cognito_secret_hash(client, "canonical-user")
        with pytest.raises(ClientError) as exc:
            initiate(**kwargs)
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
        assert exc.value.response["Error"]["Message"] == f"Unable to verify secret hash for client {client['ClientId']}"


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
def test_cognito_secret_hash_new_password_challenge(cognito_idp, admin):
    pid, client = _secret_hash_pool(cognito_idp)
    _secret_hash_user(cognito_idp, pid, permanent=False)
    cid = client["ClientId"]
    digest = _cognito_secret_hash(client, "canonical-user")
    kwargs = {"ClientId": cid,
              "AuthFlow": "ADMIN_USER_PASSWORD_AUTH" if admin else "USER_PASSWORD_AUTH",
              "AuthParameters": {"USERNAME": "canonical-user", "PASSWORD": "Correct1!", "SECRET_HASH": digest}}
    if admin:
        kwargs["UserPoolId"] = pid
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    challenge = initiate(**kwargs)
    assert challenge["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    respond = cognito_idp.admin_respond_to_auth_challenge if admin else cognito_idp.respond_to_auth_challenge
    kwargs = {"ClientId": cid, "ChallengeName": "NEW_PASSWORD_REQUIRED", "Session": challenge["Session"],
              "ChallengeResponses": {"USERNAME": "canonical-user", "NEW_PASSWORD": "Changed1!"}}
    if admin:
        kwargs["UserPoolId"] = pid
    for invalid_hash in (None, _cognito_secret_hash(client, "someone-else")):
        if invalid_hash:
            kwargs["ChallengeResponses"]["SECRET_HASH"] = invalid_hash
        with pytest.raises(ClientError) as exc:
            respond(**kwargs)
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
        assert cognito_idp.admin_get_user(UserPoolId=pid, Username="canonical-user")["UserStatus"] == "FORCE_CHANGE_PASSWORD"
    kwargs["ChallengeResponses"]["SECRET_HASH"] = digest
    result = respond(**kwargs)["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "canonical-user"


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize("username_attributes", [False, True], ids=["username-sign-in", "email-sign-in"])
@pytest.mark.parametrize("flow", ["REFRESH_TOKEN_AUTH", "REFRESH_TOKEN"])
def test_cognito_secret_hash_refresh_uses_token_owner(cognito_idp, admin, username_attributes, flow):
    options = {"UsernameAttributes": ["email"]} if username_attributes else {"AliasAttributes": ["email"]}
    pid, client = _secret_hash_pool(cognito_idp, **options)
    user = _secret_hash_user(cognito_idp, pid, username="alias@example.test" if username_attributes else "canonical-user")
    cid = client["ClientId"]
    tokens = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "alias@example.test", "PASSWORD": "Correct1!",
                        "SECRET_HASH": _cognito_secret_hash(client, "alias@example.test")},
    )["AuthenticationResult"]
    attrs = {a["Name"]: a["Value"] for a in user["Attributes"]}
    hash_username = attrs["sub"] if username_attributes else user["Username"]
    kwargs = {"ClientId": cid, "AuthFlow": flow,
              "AuthParameters": {"REFRESH_TOKEN": tokens["RefreshToken"]}}
    if admin:
        kwargs["UserPoolId"] = pid
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    for invalid_hash in (None, _cognito_secret_hash(client, "alias@example.test")):
        if invalid_hash:
            kwargs["AuthParameters"]["SECRET_HASH"] = invalid_hash
        with pytest.raises(ClientError) as exc:
            initiate(**kwargs)
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    kwargs["AuthParameters"]["SECRET_HASH"] = _cognito_secret_hash(client, hash_username)
    # An extraneous USERNAME cannot override the owner of the refresh token.
    kwargs["AuthParameters"]["USERNAME"] = "unrelated-user"
    refreshed = initiate(**kwargs)["AuthenticationResult"]
    assert "RefreshToken" not in refreshed
    assert cognito_idp.get_user(AccessToken=refreshed["AccessToken"])["Username"] == user["Username"]


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
def test_cognito_secret_hash_srp_proof(cognito_idp, admin):
    pid, client = _secret_hash_pool(cognito_idp, AliasAttributes=["email"])
    _secret_hash_user(cognito_idp, pid)
    cid = client["ClientId"]
    a, big_a = _srp_a()
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    kwargs = {"ClientId": cid, "AuthFlow": "USER_SRP_AUTH",
              "AuthParameters": {"USERNAME": "alias@example.test", "SRP_A": format(big_a, "x"),
                                 "SECRET_HASH": _cognito_secret_hash(client, "alias@example.test")}}
    if admin:
        kwargs["UserPoolId"] = pid
    challenge = initiate(**kwargs)
    assert challenge["ChallengeName"] == "PASSWORD_VERIFIER"
    responses = _srp_responses(pid, challenge["ChallengeParameters"], "Correct1!", a, big_a)
    assert responses["USERNAME"] == "canonical-user"
    kwargs = {"ClientId": cid, "ChallengeName": "PASSWORD_VERIFIER", "ChallengeResponses": responses}
    if admin:
        kwargs["UserPoolId"] = pid
    respond = cognito_idp.admin_respond_to_auth_challenge if admin else cognito_idp.respond_to_auth_challenge
    with pytest.raises(ClientError) as exc:
        respond(**kwargs)
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    responses["SECRET_HASH"] = _cognito_secret_hash(client, "canonical-user")
    result = respond(**kwargs)["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "canonical-user"


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
def test_cognito_secret_hash_custom_challenge(cognito_idp, lam, iam, admin):
    with contextlib.suppress(iam.exceptions.EntityAlreadyExistsException):
        iam.create_role(RoleName="lambda-role", AssumeRolePolicyDocument="{}")
    pid, client = _secret_hash_pool(cognito_idp)
    _secret_hash_user(cognito_idp, pid)
    suffix = _uuid_mod.uuid4().hex[:8]
    define_arn = _create_lambda(lam, f"secret-define-{suffix}", (
        "def handler(event, ctx):\n"
        "    session = event['request']['session']\n"
        "    if session and session[-1].get('challengeResult'):\n"
        "        event['response']['issueTokens'] = True\n"
        "    else:\n"
        "        event['response']['challengeName'] = 'CUSTOM_CHALLENGE'\n"
        "    return event\n"
    ))
    verify_arn = _create_lambda(lam, f"secret-verify-{suffix}", (
        "def handler(event, ctx):\n"
        "    event['response']['answerCorrect'] = event['request']['challengeAnswer'] == 'correct-answer'\n"
        "    return event\n"
    ))
    cognito_idp.update_user_pool(UserPoolId=pid, LambdaConfig={
        "DefineAuthChallenge": define_arn, "VerifyAuthChallengeResponse": verify_arn,
    })
    cid = client["ClientId"]
    digest = _cognito_secret_hash(client, "canonical-user")
    kwargs = {"ClientId": cid, "AuthFlow": "CUSTOM_AUTH", "AuthParameters": {"USERNAME": "canonical-user"}}
    if admin:
        kwargs["UserPoolId"] = pid
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    for invalid_hash in (None, _cognito_secret_hash(client, "someone-else")):
        if invalid_hash:
            kwargs["AuthParameters"]["SECRET_HASH"] = invalid_hash
        with pytest.raises(ClientError) as exc:
            initiate(**kwargs)
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    kwargs["AuthParameters"]["SECRET_HASH"] = digest
    challenge = initiate(**kwargs)
    assert challenge["ChallengeName"] == "CUSTOM_CHALLENGE"
    kwargs = {"ClientId": cid, "ChallengeName": "CUSTOM_CHALLENGE", "Session": challenge["Session"],
              "ChallengeResponses": {"USERNAME": "canonical-user", "ANSWER": "correct-answer"}}
    if admin:
        kwargs["UserPoolId"] = pid
    respond = cognito_idp.admin_respond_to_auth_challenge if admin else cognito_idp.respond_to_auth_challenge
    public_client_id = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="public-custom-app", GenerateSecret=False,
        ExplicitAuthFlows=["ALLOW_CUSTOM_AUTH"],
    )["UserPoolClient"]["ClientId"]
    mismatches = [(public_client_id, None), (public_client_id, "public-client-dummy-hash")]
    if admin:
        mismatches.append(("unknownclient123456789", None))
    for other_client_id, other_hash in mismatches:
        other_responses = dict(kwargs["ChallengeResponses"])
        if other_hash:
            other_responses["SECRET_HASH"] = other_hash
        other_request = {**kwargs, "ClientId": other_client_id, "ChallengeResponses": other_responses}
        with pytest.raises(ClientError) as exc:
            respond(**other_request)
        expected_error = (
            {"Code": "ResourceNotFoundException", "Message": f"Client {other_client_id} not found."}
            if other_client_id != public_client_id else
            {"Code": "NotAuthorizedException", "Message": "Invalid session for the user."}
        )
        assert exc.value.response["Error"] == expected_error
    for invalid_hash in (None, _cognito_secret_hash(client, "someone-else")):
        if invalid_hash:
            kwargs["ChallengeResponses"]["SECRET_HASH"] = invalid_hash
        with pytest.raises(ClientError) as exc:
            respond(**kwargs)
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    kwargs["ChallengeResponses"]["SECRET_HASH"] = digest
    result = respond(**kwargs)["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "canonical-user"


@_requires_auth
def test_cognito_secret_hash_admin_sms_challenge(cognito_idp):
    """Existing admin SMS handling must also require the app-client proof."""
    pid, client = _secret_hash_pool(cognito_idp)
    _secret_hash_user(cognito_idp, pid)
    responses = {"USERNAME": "canonical-user", "SMS_MFA_CODE": "123456"}
    kwargs = {"UserPoolId": pid, "ClientId": client["ClientId"], "ChallengeName": "SMS_MFA",
              "ChallengeResponses": responses, "Session": "local-sms-session-long-enough"}
    for invalid_hash in (None, _cognito_secret_hash(client, "someone-else")):
        if invalid_hash:
            responses["SECRET_HASH"] = invalid_hash
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_respond_to_auth_challenge(**kwargs)
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    responses["SECRET_HASH"] = _cognito_secret_hash(client, "canonical-user")
    result = cognito_idp.admin_respond_to_auth_challenge(**kwargs)["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "canonical-user"


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize("include_hash", [False, True], ids=["missing-hash", "wrong-hash"])
def test_cognito_secret_hash_invalid_refresh_preserves_token_error(cognito_idp, admin, include_hash):
    """Malformed refresh tokens retain their error before app-client verification."""
    pid, client = _secret_hash_pool(cognito_idp)
    _secret_hash_user(cognito_idp, pid)
    kwargs = {"ClientId": client["ClientId"], "AuthFlow": "REFRESH_TOKEN_AUTH",
              "AuthParameters": {"REFRESH_TOKEN": "not-a-refresh-token"}}
    if include_hash:
        kwargs["AuthParameters"]["SECRET_HASH"] = _cognito_secret_hash(client, "someone-else")
    if admin:
        kwargs["UserPoolId"] = pid
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    with pytest.raises(ClientError) as exc:
        initiate(**kwargs)
    assert exc.value.response["Error"] == {
        "Code": "NotAuthorizedException", "Message": "Invalid Refresh Token",
    }


@_requires_auth
@pytest.mark.parametrize("admin", [False, True])
def test_cognito_secret_hash_no_secret_refresh_ignores_supplied_hash(cognito_idp, admin):
    pid = cognito_idp.create_user_pool(PoolName="PublicRefreshHashPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="public-refresh-app", GenerateSecret=False,
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    _secret_hash_user(cognito_idp, pid)
    tokens = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "canonical-user", "PASSWORD": "Correct1!"},
    )["AuthenticationResult"]
    kwargs = {"ClientId": cid, "AuthFlow": "REFRESH_TOKEN_AUTH",
              "AuthParameters": {"REFRESH_TOKEN": tokens["RefreshToken"], "SECRET_HASH": "ignored-wrong-hash"}}
    if admin:
        kwargs["UserPoolId"] = pid
    initiate = cognito_idp.admin_initiate_auth if admin else cognito_idp.initiate_auth
    result = initiate(**kwargs)["AuthenticationResult"]
    assert cognito_idp.get_user(AccessToken=result["AccessToken"])["Username"] == "canonical-user"


_INBOUND_EMAIL_CLAIM = "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress"


def _create_inbound_federation_lambda(lam, fn_name, handler):
    lam.create_function(
        FunctionName=fn_name, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": _make_pretoken_lambda_zip(handler)},
    )
    return lam.get_function(FunctionName=fn_name)["Configuration"]["FunctionArn"]


def _saml_idpresponse(cid, saml_resp):
    """Run the SAML authorize + idpresponse legs; return (status, Location or body)."""
    try:
        _no_redirect_opener.open(
            f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestSAML&state=s&scope=openid")
        assert False, "Expected redirect"
    except urllib.error.HTTPError as e:
        relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["RelayState"][0]
    req = urllib.request.Request(
        f"{ENDPOINT}/saml2/idpresponse",
        data=_urlencode({"SAMLResponse": saml_resp, "RelayState": relay_state}).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        _no_redirect_opener.open(req)
        assert False, "Expected redirect or 400"
    except urllib.error.HTTPError as e:
        return e.code, (e.headers.get("Location", "") if e.code == 302 else e.read())


def test_cognito_inbound_federation_trigger_feeds_attribute_mapping(cognito_idp, lam):
    """userAttributesToMap supplies the AttributeMapping input the IdP did not send under that name."""
    handler = (
        "def handler(event, ctx):\n"
        "    assert event['triggerSource'] == 'InboundFederation_ExternalProvider'\n"
        "    assert event['userName'] == 'opaque-name-id'\n"
        "    assert event['request']['providerType'] == 'SAML'\n"
        "    assert event['request']['providerName'] == 'TestSAML'\n"
        f"    assert event['request']['attributes']['samlResponse'] == {{'{_INBOUND_EMAIL_CLAIM}': 'raw@example.com'}}\n"
        f"    event['response']['userAttributesToMap'] = {{'{_INBOUND_EMAIL_CLAIM}': 'mapped@example.com'}}\n"
        "    return event\n"
    )
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-map", handler)
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}})
    assert cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]["LambdaConfig"]["InboundFederation"]["LambdaArn"] == fn_arn

    status, _ = _saml_idpresponse(
        cid, _build_mock_saml_response(name_id="opaque-name-id", attributes={_INBOUND_EMAIL_CLAIM: "raw@example.com"}))
    assert status == 302

    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_opaque-name-id")
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs["email"] == "mapped@example.com"


def test_cognito_inbound_federation_trigger_failure_fails_saml_sign_in(cognito_idp, lam):
    handler = "def handler(event, ctx):\n    raise Exception('bad claims')\n"
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-reject", handler)
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}})

    status, body = _saml_idpresponse(cid, _build_mock_saml_response(name_id="blocked@example.com"))
    assert status == 400
    assert "UserLambdaValidationException" in json.loads(body).get("__type", "")
    with pytest.raises(ClientError):
        cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_blocked@example.com")


def test_cognito_inbound_federation_trigger_feeds_oidc_attribute_mapping(cognito_idp, lam):
    handler = (
        "def handler(event, ctx):\n"
        "    assert event['userName'] == 'oidc-sub', event['userName']\n"
        "    assert event['request']['providerType'] == 'OIDC'\n"
        "    assert event['request']['attributes']['idToken']['sub'] == 'oidc-sub'\n"
        "    event['response']['userAttributesToMap'] = {'auth_time': '1700000000', 'email': 'oidc-mapped@example.com'}\n"
        "    return event\n"
    )
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-oidc", handler)
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "oidc-sub"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}},
                                  attribute_mapping={"email": "email", "updated_at": "auth_time"})
        status, _ = _oidc_idpresponse(cid)
        assert status == 302
        user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_oidc-sub")
        attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
        assert attrs["email"] == "oidc-mapped@example.com"
        assert attrs["updated_at"] == "1700000000"
        assert "auth_time" not in attrs
    finally:
        stop()


def test_cognito_inbound_federation_trigger_registered_claims_do_not_override_id_token(cognito_idp, lam):
    handler = (
        "def handler(event, ctx):\n"
        "    event['response']['userAttributesToMap'] = {\n"
        "        k: str(v) for k, v in event['request']['attributes']['idToken'].items()}\n"
        "    return event\n"
    )
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-oidc-reserved", handler)
    token_url, _recorded, stop = _start_fake_oidc_idp({
        "sub": "oidc-sub", "email": "r@example.com", "iss": "https://idp.example.com",
        "aud": "oidc-client-id", "exp": 1791852598, "iat": 1791852298, "jti": "idp-jti"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}})
        status, location = _oidc_idpresponse(cid)
        assert status == 302
        code = _parse_qs(urlparse(location).query)["code"][0]
        req = urllib.request.Request(
            f"{ENDPOINT}/oauth2/token",
            data=(f"grant_type=authorization_code&code={code}&client_id={cid}"
                  f"&redirect_uri=http://localhost:3000/callback").encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        with urllib.request.urlopen(req) as resp:
            claims = _decode_jwt_claims(json.loads(resp.read())["id_token"])
        assert isinstance(claims["exp"], int) and isinstance(claims["iat"], int)
        assert claims["iss"].startswith("https://cognito-idp.")
        assert claims["aud"] == cid
        assert claims["jti"] != "idp-jti"
        assert claims["email"] == "r@example.com"
    finally:
        stop()


def _oidc_idpresponse(cid):
    """Run the OIDC authorize + idpresponse legs; return (status, Location or body)."""
    try:
        _no_redirect_opener.open(
            f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
            f"&redirect_uri=http://localhost:3000/callback"
            f"&identity_provider=TestOIDC&state=s&scope=openid")
        assert False, "Expected 302"
    except urllib.error.HTTPError as e:
        relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["state"][0]
    try:
        _no_redirect_opener.open(f"{ENDPOINT}/oauth2/idpresponse?code=idp-code&state={relay_state}")
        assert False, "Expected redirect or 400"
    except urllib.error.HTTPError as e:
        return e.code, (e.headers.get("Location", "") if e.code == 302 else e.read())


def test_cognito_oidc_federation_mapped_claim_values(cognito_idp):
    """Mapped claim values as captured from Cognito: compact JSON, or "[a, b]" with escapes when an element needs them."""
    expected = {
        "roles": (["FOO_BAR", "Document.Read", "a b", "c~d", "e/f", "g+h", "x,y", "[z]", "ü", "a*b", "1-2", "%"],
                  "[FOO_BAR, Document.Read, a b, c%7Ed, e%2Ff, g%2Bh, x%2Cy, %5Bz%5D, %C3%BC, a*b, 1-2, %25]"),
        "mixed": (["a", 1, None, {"k": "v"}, ["n"]], "[a, 1, null, %7B%22k%22%3A%22v%22%7D, %5B%22n%22%5D]"),
        "nested": ([["x", "y"], "a"], "[%5B%22x%22%2C%22y%22%5D, a]"),
        "objone": ([{"k": "v"}], "[%7B%22k%22%3A%22v%22%7D]"),
        "plain": (["a", 1, 2.5, True, False], '["a",1,2.5,true,false]'),
        "nums": ([1.0, 2], "[1.0,2]"),
        "spaced": (["a", " b "], '["a"," b "]'),
        "withnull": ([None, "a"], '[null,"a"]'),
        "one": (["solo"], '["solo"]'),
        "blank": ([""], '[""]'),
        "empty": ([], "[]"),
        "single": ("a b/c~d", "a b/c~d"),
        "flag": (True, "true"),
        "count": (42, "42"),
        "ratio": (2.5, "2.5"),
        "obj": ({"k": "v"}, '{"k":"v"}'),
    }
    claims = {"sub": "oidc-flat", "gone": None, "amr": ["pwd", "mfa"], **{k: v for k, (v, _) in expected.items()}}
    token_url, _recorded, stop = _start_fake_oidc_idp(claims)
    try:
        mapping = {f"custom:{k}": k for k in [*expected, "gone"]}
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, attribute_mapping=mapping)
        status, _ = _oidc_idpresponse(cid)
        assert status == 302
        user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_oidc-flat")
        attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
        assert {k[7:]: v for k, v in attrs.items() if k.startswith("custom:")} == {k: s for k, (_, s) in expected.items()}
        assert "amr" not in attrs
    finally:
        stop()


def test_cognito_inbound_federation_trigger_failure_fails_oidc_sign_in(cognito_idp, lam):
    handler = "def handler(event, ctx):\n    raise Exception('bad claims')\n"
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-oidc-reject", handler)
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "oidc-blocked"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}})
        status, body = _oidc_idpresponse(cid)
        assert status == 400
        assert "UserLambdaValidationException" in json.loads(body).get("__type", "")
        with pytest.raises(ClientError):
            cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_oidc-blocked")
    finally:
        stop()


def test_cognito_inbound_federation_trigger_missing_function_fails_sign_in(cognito_idp):
    missing_arn = "arn:aws:lambda:us-east-1:000000000000:function:ministack-inbound-fed-missing"
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": missing_arn}})

    status, body = _saml_idpresponse(cid, _build_mock_saml_response(name_id="missing-fn@example.com"))
    assert status == 400
    assert "UserLambdaValidationException" in json.loads(body).get("__type", "")
    with pytest.raises(ClientError):
        cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_missing-fn@example.com")


def test_cognito_inbound_federation_trigger_map_replaces_idp_attributes(cognito_idp, lam):
    handler = (
        "def handler(event, ctx):\n"
        "    assert event['userName'] == 'replace-name-id', event['userName']\n"
        "    event['response']['userAttributesToMap'] = {'given_name': 'Kept'}\n"
        "    return event\n"
    )
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-replace", handler)
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}})
    status, _ = _saml_idpresponse(cid, _build_mock_saml_response(
        name_id="replace-name-id", attributes={_INBOUND_EMAIL_CLAIM: "raw@example.com", "family_name": "Dropped"}))
    assert status == 302
    attrs = {a["Name"]: a["Value"] for a in
             cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_replace-name-id")["UserAttributes"]}
    assert attrs["given_name"] == "Kept"
    assert "family_name" not in attrs
    assert attrs.get("email", "") != "raw@example.com"


def test_cognito_inbound_federation_trigger_empty_map_keeps_idp_attributes(cognito_idp, lam):
    handler = "def handler(event, ctx):\n    return event\n"
    fn_arn = _create_inbound_federation_lambda(lam, "ministack-inbound-fed-noop", handler)
    pid, cid = _setup_saml_pool(cognito_idp, lambda_config={"InboundFederation": {"LambdaVersion": "V1_0", "LambdaArn": fn_arn}})
    status, _ = _saml_idpresponse(cid, _build_mock_saml_response(
        name_id="noop-name-id", attributes={_INBOUND_EMAIL_CLAIM: "raw@example.com", "family_name": "Kept"}))
    assert status == 302
    attrs = {a["Name"]: a["Value"] for a in
             cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_noop-name-id")["UserAttributes"]}
    assert attrs["email"] == "raw@example.com"
    assert attrs["family_name"] == "Kept"


def test_cognito_inbound_federation_trigger_unconfigured_pool_keeps_idp_attributes(cognito_idp):
    pid, cid = _setup_saml_pool(cognito_idp)

    status, _ = _saml_idpresponse(
        cid, _build_mock_saml_response(name_id="plain-name-id", attributes={_INBOUND_EMAIL_CLAIM: "raw@example.com"}))
    assert status == 302
    user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestSAML_plain-name-id")
    attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
    assert attrs["email"] == "raw@example.com"


@pytest.mark.auth_contract
def test_cognito_unsupported_login_and_forged_refresh_token_contract(auth_enabled, cognito_idp, cognito_identity):
    """A linked identity answers to no unsupported provider, and a refresh token's signature is checked."""
    ctx = _identity_logins(cognito_idp, cognito_identity)
    result = ctx.call("get_credentials_for_identity", IdentityId=ctx.u1, Logins={"made.up": "x"})
    if auth_enabled:
        assert result == ("NotAuthorizedException", "Token is not from a supported provider of this identity pool.")
    else:
        assert result["IdentityId"] == ctx.u1

    pid = cognito_idp.create_user_pool(PoolName="ForgedRefresh")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app", ExplicitAuthFlows=[
        "ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="victim", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="victim", Password="Passw0rd!", Permanent=True)
    refresh = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
        "USERNAME": "victim", "PASSWORD": "Passw0rd!"})["AuthenticationResult"]["RefreshToken"]
    header, payload, _signature = refresh.split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=="))
    forged_payload = base64.urlsafe_b64encode(json.dumps({**claims, "origin_jti": "forged"}).encode()).decode().rstrip("=")
    forged = f"{header}.{forged_payload}.AAAA"
    if auth_enabled:
        with pytest.raises(ClientError) as exc:
            cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH", AuthParameters={"REFRESH_TOKEN": forged})
        assert exc.value.response["Error"]["Message"] == "Invalid Refresh Token"
    assert cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH", AuthParameters={
        "REFRESH_TOKEN": refresh})["AuthenticationResult"]["AccessToken"]


def test_cognito_pools_sign_with_their_own_keys(cognito_idp):
    """Each pool publishes two keys of its own, and its tokens carry their kids."""
    published, kids = [], []
    for name in ("own-keys-one", "own-keys-two"):
        pid = cognito_idp.create_user_pool(PoolName=name)["UserPool"]["Id"]
        cid = cognito_idp.create_user_pool_client(
            UserPoolId=pid, ClientName="c", ExplicitAuthFlows=["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
        )["UserPoolClient"]["ClientId"]
        cognito_idp.admin_create_user(UserPoolId=pid, Username="u", MessageAction="SUPPRESS")
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="u", Password="Example-Password-1", Permanent=True)
        result = cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "u", "PASSWORD": "Example-Password-1"},
        )["AuthenticationResult"]
        with urllib.request.urlopen(f"{ENDPOINT}/{pid}/.well-known/jwks.json") as r:
            keys = json.loads(r.read())["keys"]
        assert len(keys) == 2
        heads = [json.loads(base64.urlsafe_b64decode(h + "=" * (-len(h) % 4)))
                 for h in (result["IdToken"].split(".")[0], result["AccessToken"].split(".")[0])]
        assert heads[0]["kid"] != heads[1]["kid"]
        assert {h["kid"] for h in heads} == {k["kid"] for k in keys}
        cognito_idp.get_user(AccessToken=result["AccessToken"])
        published.append({k["n"] for k in keys})
        kids.append(heads[0]["kid"])
    assert not published[0] & published[1]
    assert kids[0] != kids[1]


def test_oauth2_refuses_plain_pkce_unregistered_redirect_and_unknown_grant():
    cognito_idp = make_client('cognito-idp')
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    client_id = client['ClientId']
    authorize = (f'{ENDPOINT}/oauth2/authorize?response_type=code&client_id={client_id}'
                 f'&redirect_uri=http://localhost:3000/callback&state=s&scope=openid')
    for pkce in ('&code_challenge=v&code_challenge_method=plain', '&code_challenge=v'):
        try:
            _no_redirect_opener.open(authorize + pkce)
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            assert e.code == 302
            assert e.headers['Location'] == 'http://localhost:3000/callback?error=invalid_request&state=s'
    status, headers, _ = _post_form(f'{ENDPOINT}/login', {
        'username': 'testuser', 'password': 'TestPass1!', 'client_id': client_id,
        'redirect_uri': 'http://localhost:3000/callback', 'response_type': 'code',
        'code_challenge': 'v', 'code_challenge_method': 'plain',
    }, follow_redirects=False)
    assert status == 302 and 'code=' not in headers['location']

    bare = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName='bare', AllowedOAuthFlows=['code'], AllowedOAuthScopes=['openid'],
        AllowedOAuthFlowsUserPoolClient=True, SupportedIdentityProviders=['COGNITO'],
    )['UserPoolClient']['ClientId']
    try:
        _no_redirect_opener.open(f'{ENDPOINT}/oauth2/authorize?response_type=code&client_id={bare}'
                                 f'&redirect_uri=https://elsewhere.example.org/cb&scope=openid')
        assert False, "Expected 400"
    except urllib.error.HTTPError as e:
        assert e.code == 400
    status, _, _ = _post_form(f'{ENDPOINT}/login', {
        'username': 'testuser', 'password': 'TestPass1!', 'client_id': bare,
        'redirect_uri': 'https://elsewhere.example.org/cb', 'response_type': 'code',
    }, follow_redirects=False)
    assert status == 400

    status, _, body = _post_form(f'{ENDPOINT}/oauth2/token', {'grant_type': 'example', 'client_id': client_id})
    assert status == 400
    assert json.loads(body) == {'error': 'unsupported_grant_type'}


def test_cognito_oidc_federated_user_has_identities_and_provider_group(cognito_idp):
    """A new IdP profile joins `<pool id>_<IdP name>` and its ID token carries identities."""
    token_url, _recorded, stop = _start_fake_oidc_idp({"sub": "fed-sub", "email": "fed@example.com"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url)
        group = f"{pid}_TestOIDC"
        assert [g["GroupName"] for g in cognito_idp.list_groups(UserPoolId=pid)["Groups"]] == [group]
        try:
            _no_redirect_opener.open(
                f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
                f"&redirect_uri=http://localhost:3000/callback&identity_provider=TestOIDC&state=s&scope=openid")
            assert False, "Expected 302"
        except urllib.error.HTTPError as e:
            relay_state = _parse_qs(urlparse(e.headers.get("Location", "")).query)["state"][0]
        try:
            _no_redirect_opener.open(f"{ENDPOINT}/oauth2/idpresponse?code=idp-code&state={relay_state}")
            assert False, "Expected 302 back to the app"
        except urllib.error.HTTPError as e:
            claims = _federation_id_claims(cid, e.headers.get("Location", ""))
        assert claims["cognito:groups"] == [group]
        [identity] = claims["identities"]
        assert {k: identity[k] for k in ("userId", "providerName", "providerType", "issuer", "primary")} == {
            "userId": "fed-sub", "providerName": "TestOIDC", "providerType": "OIDC", "issuer": None, "primary": "true"}
        assert identity["dateCreated"].isdigit()
        users = cognito_idp.list_users_in_group(UserPoolId=pid, GroupName=group)["Users"]
        assert [u["Username"] for u in users] == ["TestOIDC_fed-sub"]
    finally:
        stop()


# ---------------------------------------------------------------------------
# Managed login branding (answers measured on AWS in eu-west-2, 2026-11-04)
# ---------------------------------------------------------------------------

_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
_BRANDING_ID_PATTERN = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[4][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"
_BRANDING_VALUES = "useCognitoProvidedValues or settings should be specified (but not both)"


def _branding_pool(cognito_idp, clients=1):
    pid = cognito_idp.create_user_pool(PoolName=f"brand-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    cids = [cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName=f"c{i}")["UserPoolClient"]["ClientId"]
            for i in range(clients)]
    return pid, cids


def _asset(category, mode="LIGHT", extension="PNG", data=_PNG, resource_id=None):
    asset = {"Category": category, "ColorMode": mode, "Extension": extension, "Bytes": data}
    if resource_id:
        asset["ResourceId"] = resource_id
    return asset


def _svg(name):
    return f"<svg xmlns='http://www.w3.org/2000/svg' id='{name}'/>".encode()


def _error(call, **kwargs):
    with pytest.raises(ClientError) as exc:
        call(**kwargs)
    return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]


def test_managed_login_branding_lifecycle(cognito_idp):
    """Create, describe by id and by client, update and delete, on a pool without a domain."""
    pid, (cid,) = _branding_pool(cognito_idp)
    try:
        created = cognito_idp.create_managed_login_branding(
            UserPoolId=pid, ClientId=cid, Settings={"components": {"form": {"borderRadius": 4.0}}},
            Assets=[_asset("FORM_LOGO")],
        )["ManagedLoginBranding"]
        bid = created["ManagedLoginBrandingId"]
        assert _uuid_mod.UUID(bid).version == 4
        assert created["UserPoolId"] == pid
        assert created["UseCognitoProvidedValues"] is False
        assert created["Settings"] == {"components": {"form": {"borderRadius": 4.0}}}
        assert created["Assets"] == [_asset("FORM_LOGO")]
        assert created["CreationDate"] == created["LastModifiedDate"]
        assert cognito_idp.describe_managed_login_branding_by_client(UserPoolId=pid, ClientId=cid)["ManagedLoginBranding"] == created

        updated = cognito_idp.update_managed_login_branding(
            UserPoolId=pid, ManagedLoginBrandingId=bid, UseCognitoProvidedValues=True)["ManagedLoginBranding"]
        assert updated["UseCognitoProvidedValues"] is True
        assert "Settings" not in updated
        assert updated["Assets"] == created["Assets"]

        cognito_idp.delete_managed_login_branding(UserPoolId=pid, ManagedLoginBrandingId=bid)
        for call in (cognito_idp.describe_managed_login_branding, cognito_idp.delete_managed_login_branding):
            assert _error(call, UserPoolId=pid, ManagedLoginBrandingId=bid) == (
                "ResourceNotFoundException", "ManagedLoginBranding does not exist.")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_needs_cognito_values_or_settings_but_not_both(cognito_idp):
    pid, (cid,) = _branding_pool(cognito_idp)
    try:
        for kwargs in ({}, {"UseCognitoProvidedValues": False},
                       {"UseCognitoProvidedValues": True, "Settings": {"components": {}}},
                       {"Assets": [_asset("FORM_LOGO"), _asset("FORM_LOGO")]}):
            assert _error(cognito_idp.create_managed_login_branding, UserPoolId=pid, ClientId=cid, **kwargs) == (
                "InvalidParameterException", _BRANDING_VALUES)
        bid = cognito_idp.create_managed_login_branding(
            UserPoolId=pid, ClientId=cid, Settings={})["ManagedLoginBranding"]["ManagedLoginBrandingId"]
        for kwargs in ({}, {"Assets": []}, {"UseCognitoProvidedValues": False}):
            assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid, ManagedLoginBrandingId=bid,
                          **kwargs)[1] == _BRANDING_VALUES
        assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid,
                      ManagedLoginBrandingId=str(_uuid_mod.uuid4()))[1] == _BRANDING_VALUES
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_one_per_client_checked_last(cognito_idp):
    pid, (cid,) = _branding_pool(cognito_idp)
    try:
        cognito_idp.create_managed_login_branding(UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True)
        assert _error(cognito_idp.create_managed_login_branding, UserPoolId=pid, ClientId=cid,
                      UseCognitoProvidedValues=True) == (
            "ManagedLoginBrandingExistsException", f"A ManagedLoginBranding already exists for client {cid}")
        assert _error(cognito_idp.create_managed_login_branding, UserPoolId=pid, ClientId=cid,
                      UseCognitoProvidedValues=True, Assets=[_asset("FORM_LOGO"), _asset("FORM_LOGO")])[1] == (
            "Multiple instances of assets: [light-form_logo]")
        assert _error(cognito_idp.create_managed_login_branding, UserPoolId=pid, ClientId=cid,
                      Settings={"notAThing": 1})[1] == (
            "Invalid settings provided. Validation errors: [{property: $.notAThing, errorType: UnknownProperty}]")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_not_found_answers(cognito_idp):
    pid, (cid, other) = _branding_pool(cognito_idp, clients=2)
    missing_pool, missing_client = "us-east-1_AAAAAAAAA", "1234567890abcdefghijklmnop"
    try:
        create = cognito_idp.create_managed_login_branding
        assert _error(create, UserPoolId=missing_pool, ClientId=cid) == (
            "ResourceNotFoundException", f"User pool client {cid} does not exist in user pool {missing_pool}.")
        assert _error(create, UserPoolId=pid, ClientId=missing_client) == (
            "ResourceNotFoundException", f"User pool client {missing_client} does not exist.")
        assert _error(create, UserPoolId=pid, ClientId=missing_client, UseCognitoProvidedValues=True,
                      Assets=[_asset("FAVICON_ICO")])[1] == f"User pool client {missing_client} does not exist."
        assert _error(cognito_idp.describe_managed_login_branding_by_client, UserPoolId=pid, ClientId=other) == (
            "ResourceNotFoundException", f"ManagedLoginBranding for client {other} does not exist.")
        assert _error(cognito_idp.describe_managed_login_branding_by_client, UserPoolId=missing_pool, ClientId=cid)[1] == (
            f"User pool client {cid} does not exist in user pool {missing_pool}.")

        bid = create(UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True)["ManagedLoginBranding"]["ManagedLoginBrandingId"]
        bad_id = ("InvalidParameterException",
                  "1 validation error detected: Value 'nope' at 'managedLoginBrandingId' failed to satisfy constraint: "
                  f"Member must satisfy regular expression pattern: {_BRANDING_ID_PATTERN}")
        for call in (cognito_idp.describe_managed_login_branding, cognito_idp.update_managed_login_branding,
                     cognito_idp.delete_managed_login_branding):
            assert _error(call, UserPoolId=missing_pool, ManagedLoginBrandingId="nope") == bad_id
            assert _error(call, UserPoolId=missing_pool, ManagedLoginBrandingId=bid) == (
                "ResourceNotFoundException", f"User pool {missing_pool} does not exist")
        assert _error(cognito_idp.update_managed_login_branding, ManagedLoginBrandingId=bid,
                      UseCognitoProvidedValues=True) == ("InvalidParameterException", "UserPoolId must not be null")
        assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid, UseCognitoProvidedValues=True) == (
            "InvalidParameterException", "1 validation error detected: Value null at 'managedLoginBrandingId' "
            "failed to satisfy constraint: Member must not be null")
        unknown = str(_uuid_mod.uuid4())
        assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid, ManagedLoginBrandingId=unknown,
                      UseCognitoProvidedValues=True, Assets=[_asset("FORM_LOGO"), _asset("FORM_LOGO")])[1] == (
            "Multiple instances of assets: [light-form_logo]")
        assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid, ManagedLoginBrandingId=unknown,
                      Settings={"notAThing": 1})[1] == (
            "Invalid settings provided. Validation errors: [{property: $.notAThing, errorType: UnknownProperty}]")
        assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid,
                      ManagedLoginBrandingId=str(_uuid_mod.uuid4()), UseCognitoProvidedValues=True) == (
            "ResourceNotFoundException", "ManagedLoginBranding does not exist.")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_outlives_its_client(cognito_idp):
    pid, (cid,) = _branding_pool(cognito_idp)
    try:
        bid = cognito_idp.create_managed_login_branding(
            UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True)["ManagedLoginBranding"]["ManagedLoginBrandingId"]
        cognito_idp.delete_user_pool_client(UserPoolId=pid, ClientId=cid)
        assert cognito_idp.describe_managed_login_branding(
            UserPoolId=pid, ManagedLoginBrandingId=bid)["ManagedLoginBranding"]["ManagedLoginBrandingId"] == bid
        assert _error(cognito_idp.describe_managed_login_branding_by_client, UserPoolId=pid, ClientId=cid) == (
            "ResourceNotFoundException", f"User pool client {cid} does not exist.")
        cognito_idp.delete_managed_login_branding(UserPoolId=pid, ManagedLoginBrandingId=bid)
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_update_upserts_assets_and_replaces_settings(cognito_idp):
    """An asset replaces the one with its category, color mode and resource id and goes last; an
    update never removes one. Settings are replaced whole, a whole number coming back as a float."""
    pid, (cid,) = _branding_pool(cognito_idp)
    try:
        bid = cognito_idp.create_managed_login_branding(
            UserPoolId=pid, ClientId=cid,
            Settings={"components": {"form": {"borderRadius": 4.0, "lightMode": {"backgroundColor": "123456ff"}}}},
            Assets=[_asset("FORM_LOGO"), _asset("PAGE_HEADER_LOGO", "DARK", "SVG", _svg("h"))],
        )["ManagedLoginBranding"]["ManagedLoginBrandingId"]

        def update(**kwargs):
            return cognito_idp.update_managed_login_branding(
                UserPoolId=pid, ManagedLoginBrandingId=bid, **kwargs)["ManagedLoginBranding"]

        out = update(Settings={"components": {"form": {"borderRadius": 2}}},
                     Assets=[_asset("FORM_LOGO", extension="SVG", data=_svg("replaced"))])
        assert out["Settings"] == {"components": {"form": {"borderRadius": 2.0}}}
        assert isinstance(out["Settings"]["components"]["form"]["borderRadius"], float)
        assert [(a["Category"], a["Bytes"]) for a in out["Assets"]] == [
            ("PAGE_HEADER_LOGO", _svg("h")), ("FORM_LOGO", _svg("replaced"))]
        assert [a["Category"] for a in update(Settings={}, Assets=[])["Assets"]] == ["PAGE_HEADER_LOGO", "FORM_LOGO"]
        assert [(a["Category"], a["ColorMode"]) for a in update(
            UseCognitoProvidedValues=True, Assets=[_asset("FORM_LOGO", "DYNAMIC")])["Assets"]] == [
            ("PAGE_HEADER_LOGO", "DARK"), ("FORM_LOGO", "LIGHT"), ("FORM_LOGO", "DYNAMIC")]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_asset_validation(cognito_idp):
    pid, (cid,) = _branding_pool(cognito_idp)
    create = cognito_idp.create_managed_login_branding
    categories = ("PAGE_FOOTER_BACKGROUND, SMS_GRAPHIC, PASSWORD_GRAPHIC, EMAIL_GRAPHIC, FORM_LOGO, FORM_BACKGROUND, "
                  "FAVICON_ICO, PAGE_HEADER_LOGO, PAGE_HEADER_BACKGROUND, AUTH_APP_GRAPHIC, PASSKEY_GRAPHIC, "
                  "FAVICON_SVG, IDP_BUTTON_ICON, PAGE_BACKGROUND, PAGE_FOOTER_LOGO")
    try:
        assert _error(create, UserPoolId=pid, ClientId=cid, Settings={}, Assets=[_asset("FORM_LOGO", extension="GIF")]) == (
            "InvalidParameterException",
            "1 validation error detected: Value 'GIF' at 'assets.1.member.extension' failed to satisfy constraint: "
            "Member must satisfy enum value set: [SVG, JPEG, PNG, ICO, WEBP]")
        assert _error(create, UserPoolId=pid, ClientId=cid, Settings={},
                      Assets=[_asset("NOPE", "BOTH", "GIF"), _asset("ALSO_NOPE")])[1] == (
            "4 validation errors detected: "
            "Value 'GIF' at 'assets.1.member.extension' failed to satisfy constraint: Member must satisfy enum value set: "
            "[SVG, JPEG, PNG, ICO, WEBP]; "
            "Value 'BOTH' at 'assets.1.member.colorMode' failed to satisfy constraint: Member must satisfy enum value "
            "set: [DARK, LIGHT, DYNAMIC]; "
            f"Value 'NOPE' at 'assets.1.member.category' failed to satisfy constraint: Member must satisfy enum value set: [{categories}]; "
            f"Value 'ALSO_NOPE' at 'assets.2.member.category' failed to satisfy constraint: Member must satisfy enum value set: [{categories}]")
        assert _error(create, UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True, Assets=[
            _asset("FORM_LOGO"), _asset("PAGE_HEADER_LOGO", "DARK"), _asset("FORM_LOGO"), _asset("PAGE_HEADER_LOGO", "DARK"),
        ])[1] == "Multiple instances of assets: [light-form_logo, dark-page_header_logo]"
        assert _error(create, UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True, Assets=[
            _asset("IDP_BUTTON_ICON", extension="SVG", resource_id="Google"),
            _asset("IDP_BUTTON_ICON", extension="SVG", resource_id="Google"),
        ])[1] == "Multiple instances of assets: [light-idp_button_icon-Google]"
        assert _error(create, UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True, Assets=[
            _asset("FAVICON_ICO", "DARK", "SVG"), _asset("FAVICON_SVG"),
        ])[1] == (
            'Invalid assets provided. Validation errors: [{category: FAVICON_ICO, extension: SVG, colorMode: DARK, '
            'errorMessage: "FAVICON_ICO extension type must be one of [ICO]."},{category: FAVICON_SVG, extension: PNG, '
            'colorMode: LIGHT, errorMessage: "FAVICON_SVG extension type must be one of [SVG]."}]')
        assert _error(create, UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True,
                      Assets=[_asset("FORM_LOGO", resource_id="Google")])[1] == (
            'Invalid assets provided. Validation errors: [{category: FORM_LOGO, extension: PNG, colorMode: LIGHT, '
            "resourceId: Google, errorMessage: \"Resource Id is not supported for asset category 'FORM_LOGO'\"}]")
        assert _error(create, UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True,
                      Assets=[_asset("IDP_BUTTON_ICON", extension="SVG", resource_id="Google")])[1] == (
            'Invalid assets provided. Validation errors: [{category: IDP_BUTTON_ICON, extension: SVG, colorMode: LIGHT, '
            "resourceId: Google, errorMessage: \"Resource Id 'Google' for asset category 'IDP_BUTTON_ICON' not found\"}]")

        cognito_idp.create_identity_provider(
            UserPoolId=pid, ProviderName="Google", ProviderType="Google",
            ProviderDetails={"client_id": "id", "client_secret": "secret", "authorize_scopes": "openid"})
        assets = create(UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=True, Assets=[
            _asset("IDP_BUTTON_ICON", extension="SVG", resource_id="Google"), _asset("IDP_BUTTON_ICON", extension="SVG"),
        ])["ManagedLoginBranding"]["Assets"]
        assert [a.get("ResourceId") for a in assets] == ["Google", None]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_settings_validation(cognito_idp):
    pid, (cid,) = _branding_pool(cognito_idp)
    try:
        for settings, problem in (({"notAThing": {"x": 1}}, "{property: $.notAThing, errorType: UnknownProperty}"),
                                  ({"components": {"form": {"borderRadius": "round"}}},
                                   "{property: $.components.form.borderRadius, errorType: InvalidDataType}"),
                                  ({"components": {"form": {"borderRadius": "4.0"}}},
                                   "{property: $.components.form.borderRadius, errorType: InvalidDataType}"),
                                  ({"components": {"form": {"logo": {"enabled": "true"}}}},
                                   "{property: $.components.form.logo.enabled, errorType: InvalidDataType}"),
                                  ({"components": {"idpButton": {"custom": {"foo": 1}}}},
                                   "{property: $.components.idpButton.custom.foo, errorType: InvalidDataType}")):
            assert _error(cognito_idp.create_managed_login_branding, UserPoolId=pid, ClientId=cid, Settings=settings) == (
                "InvalidParameterException", f"Invalid settings provided. Validation errors: [{problem}]")
        bid = cognito_idp.create_managed_login_branding(
            UserPoolId=pid, ClientId=cid, UseCognitoProvidedValues=False,
            Settings={"components": {"favicon": {"enabledTypes": ["SVG"]}}})["ManagedLoginBranding"]["ManagedLoginBrandingId"]
        assert _error(cognito_idp.update_managed_login_branding, UserPoolId=pid, ManagedLoginBrandingId=bid,
                      Settings={"notAThing": 1})[1] == (
            "Invalid settings provided. Validation errors: [{property: $.notAThing, errorType: UnknownProperty}]")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_managed_login_branding_merged_settings(cognito_idp):
    """ReturnMergedResources merges a branding's settings over Cognito's own, object by object;
    a list replaces the default list."""
    from ministack.services.cognito import DEFAULT_SETTINGS

    pid, (cid, other) = _branding_pool(cognito_idp, clients=2)
    try:
        bid = cognito_idp.create_managed_login_branding(
            UserPoolId=pid, ClientId=cid,
            Settings={"components": {"form": {"lightMode": {"backgroundColor": "123456ff"}},
                                     "favicon": {"enabledTypes": ["SVG"]}}},
        )["ManagedLoginBranding"]["ManagedLoginBrandingId"]
        merged = cognito_idp.describe_managed_login_branding(
            UserPoolId=pid, ManagedLoginBrandingId=bid, ReturnMergedResources=True)["ManagedLoginBranding"]["Settings"]
        assert merged["components"]["form"]["lightMode"] == {"backgroundColor": "123456ff", "borderColor": "c6c6cdff"}
        assert merged["components"]["form"]["borderRadius"] == 8.0
        assert merged["components"]["favicon"]["enabledTypes"] == ["SVG"]
        assert merged["componentClasses"] == DEFAULT_SETTINGS["componentClasses"]

        cognito_idp.create_managed_login_branding(UserPoolId=pid, ClientId=other, UseCognitoProvidedValues=True)
        defaults = cognito_idp.describe_managed_login_branding_by_client(
            UserPoolId=pid, ClientId=other, ReturnMergedResources=True)["ManagedLoginBranding"]
        assert defaults["UseCognitoProvidedValues"] is True
        assert defaults["Settings"] == DEFAULT_SETTINGS
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


# ---------------------------------------------------------------------------
# Custom email sender (events and ciphertext as AWS sent them in eu-west-2, 2026-11-04; the codes
# themselves are MiniStack's fixed ones)
# ---------------------------------------------------------------------------

_FORWARD_TO_QUEUE = (
    "import json, os, urllib.request\n"
    "def handler(event, ctx):\n"
    "    if os.environ.get('FAIL') == '1':\n"
    "        raise Exception('the sender failed')\n"
    "    body = json.dumps({'QueueUrl': os.environ['QUEUE'], 'MessageBody': json.dumps(event)}).encode()\n"
    "    req = urllib.request.Request(os.environ['AWS_ENDPOINT_URL'], data=body, method='POST', headers={\n"
    "        'Content-Type': 'application/x-amz-json-1.0', 'X-Amz-Target': 'AmazonSQS.SendMessage'})\n"
    "    urllib.request.urlopen(req, timeout=5).read()\n"
)


def _custom_email_sender(lam, sqs, kms_client, fail=False):
    """A sender Lambda forwarding every event to a queue, and the pool's LambdaConfig for it.
    _drop_custom_email_sender removes all three."""
    name = f"custom-sender-{_uuid_mod.uuid4().hex[:8]}"
    queue_url = sqs.create_queue(QueueName=name)["QueueUrl"]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", _FORWARD_TO_QUEUE)
    fn_arn = lam.create_function(
        FunctionName=name, Runtime="python3.12", Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()}, Timeout=10,
        Environment={"Variables": {"QUEUE": queue_url, "FAIL": "1" if fail else "0"}},
    )["FunctionArn"]
    key_arn = kms_client.create_key()["KeyMetadata"]["Arn"]
    config = {"KMSKeyID": key_arn, "CustomEmailSender": {"LambdaArn": fn_arn, "LambdaVersion": "V1_0"}}
    return name, queue_url, key_arn, config


def _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn):
    if pid:
        cognito_idp.delete_user_pool(UserPoolId=pid)
    lam.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue_url)
    kms_client.schedule_key_deletion(KeyId=key_arn, PendingWindowInDays=7)


def _sender_events(sqs, queue_url, expect=1, wait=20):
    events, deadline = [], time.time() + wait
    while len(events) < expect and time.time() < deadline:
        for m in sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", []):
            events.append(json.loads(m["Body"]))
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
    return events


def _decrypt_sender_code(kms_client, code):
    """Open the code as any AWS Encryption SDK would: KMS for the data key, then
    the header tag, the final frame and the ECDSA P-384 signature."""
    import struct

    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    data = base64.b64decode(code)
    pos = 0

    def take(n):
        nonlocal pos
        pos += n
        return data[pos - n:pos]

    def field():
        return take(struct.unpack(">H", take(2))[0])

    assert take(1) == b"\x01" and take(1) == b"\x80"
    assert take(2) == b"\x03\x78", "AES_256_GCM_IV12_TAG16_HKDF_SHA384_ECDSA_P384"
    message_id = take(16)
    aad = io.BytesIO(field())
    context = {}
    for _ in range(struct.unpack(">H", aad.read(2))[0] if aad.getbuffer().nbytes else 0):
        key = aad.read(struct.unpack(">H", aad.read(2))[0]).decode()
        context[key] = aad.read(struct.unpack(">H", aad.read(2))[0]).decode()
    assert struct.unpack(">H", take(2))[0] == 1
    provider, key_arn, encrypted_key = field(), field().decode(), field()
    assert provider == b"aws-kms"
    assert take(1) == b"\x02" and take(4) == b"\x00" * 4 and take(1) == b"\x0c"
    assert struct.unpack(">I", take(4))[0] == 4096
    header = data[:pos]
    data_key = kms_client.decrypt(CiphertextBlob=encrypted_key, EncryptionContext=context, KeyId=key_arn)["Plaintext"]
    aes = AESGCM(HKDF(algorithm=hashes.SHA384(), length=32, salt=None, info=b"\x03\x78" + message_id).derive(data_key))
    header_iv = take(12)
    aes.decrypt(header_iv, take(16), header)
    assert take(4) == b"\xff\xff\xff\xff"
    sequence = take(4)
    frame_iv = take(12)
    length = struct.unpack(">I", take(4))[0]
    sealed = take(length + 16)
    plaintext = aes.decrypt(frame_iv, sealed, message_id + b"AWSKMSEncryptionClient Final Frame" + sequence
                            + struct.pack(">Q", length))
    signed = data[:pos]
    signature = field()
    assert pos == len(data)
    ec.EllipticCurvePublicKey.from_encoded_point(
        ec.SECP384R1(), base64.b64decode(context["aws-crypto-public-key"])
    ).verify(signature, signed, ec.ECDSA(hashes.SHA384()))
    return plaintext.decode(), context, key_arn


def test_custom_email_sender_gets_the_invitation_instead_of_cognito(cognito_idp, lam, sqs, kms_client):
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pid = cognito_idp.create_user_pool(
        PoolName=name, UsernameAttributes=["email"], LambdaConfig=config,
        Schema=[{"Name": "org_id", "AttributeDataType": "String", "Mutable": False}],
    )["UserPool"]["Id"]
    try:
        email = f"{name}@example.com"
        user = cognito_idp.admin_create_user(
            UserPoolId=pid, Username=email, TemporaryPassword="Temp-Passw0rd!", ClientMetadata={"why": "invite"},
            UserAttributes=[{"Name": "email", "Value": email}, {"Name": "custom:org_id", "Value": "org-1"}],
        )["User"]
        (event,) = _sender_events(sqs, queue_url)
        sub = {a["Name"]: a["Value"] for a in user["Attributes"]}["sub"]
        assert {k: event[k] for k in ("version", "triggerSource", "region", "userPoolId", "userName", "callerContext")} == {
            "version": "1", "triggerSource": "CustomEmailSender_AdminCreateUser", "region": "us-east-1",
            "userPoolId": pid, "userName": email,
            "callerContext": {"awsSdkVersion": "aws-sdk-unknown-unknown", "clientId": "CLIENT_ID_NOT_APPLICABLE"},
        }
        assert "response" not in event
        request = event["request"]
        assert request["type"] == "customEmailSenderRequestV1"
        assert request["clientMetadata"] == {"why": "invite"}
        assert request["userAttributes"] == {
            "sub": sub, "email": email, "custom:org_id": "org-1", "cognito:user_status": "FORCE_CHANGE_PASSWORD"}
        code, context, encrypted_under = _decrypt_sender_code(kms_client, request["code"])
        assert code == "Temp-Passw0rd!"
        assert context["userpool-id"] == pid
        assert sorted(context) == ["aws-crypto-public-key", "userpool-id"]
        assert encrypted_under == key_arn
        assert _messages_to(email) == []

        cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="RESEND", ClientMetadata={"why": "resend"})
        (resent,) = _sender_events(sqs, queue_url)
        assert resent["triggerSource"] == "CustomEmailSender_AdminCreateUser"
        assert resent["userName"] == email
        assert resent["request"]["clientMetadata"] == {"why": "resend"}
        assert _decrypt_sender_code(kms_client, resent["request"]["code"])[0] != "Temp-Passw0rd!"

        cognito_idp.admin_create_user(UserPoolId=pid, Username=f"quiet-{email}", MessageAction="SUPPRESS")
        cognito_idp.admin_create_user(UserPoolId=pid, Username=f"quiet-{email}", MessageAction="RESEND")
        assert [e["userName"] for e in _sender_events(sqs, queue_url, expect=2, wait=5)] == [f"quiet-{email}"]
    finally:
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_custom_email_sender_gets_codes_with_their_trigger_source(cognito_idp, lam, sqs, kms_client):
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pid = cognito_idp.create_user_pool(
        PoolName=name, UsernameAttributes=["email"], AutoVerifiedAttributes=["email"], LambdaConfig=config,
    )["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
    try:
        email = f"{name}@example.com"
        events = []
        sub = cognito_idp.sign_up(
            ClientId=cid, Username=email, Password="Probe-Passw0rd!", UserAttributes=[{"Name": "email", "Value": email}],
            ClientMetadata={"why": "signup"},
        )["UserSub"]
        events += _sender_events(sqs, queue_url)
        assert events[0]["request"]["userAttributes"] == {
            "sub": sub, "email": email, "email_verified": "false", "cognito:user_status": "UNCONFIRMED"}
        cognito_idp.resend_confirmation_code(ClientId=cid, Username=email, ClientMetadata={"why": "resendcode"})
        events += _sender_events(sqs, queue_url)
        cognito_idp.admin_confirm_sign_up(UserPoolId=pid, Username=email)
        cognito_idp.admin_update_user_attributes(
            UserPoolId=pid, Username=email, UserAttributes=[{"Name": "email_verified", "Value": "true"}])
        cognito_idp.forgot_password(ClientId=cid, Username=email, ClientMetadata={"why": "forgot"})
        events += _sender_events(sqs, queue_url)
        cognito_idp.admin_reset_user_password(UserPoolId=pid, Username=email)
        events += _sender_events(sqs, queue_url)
        seen = [(e["triggerSource"], e["userName"], e["callerContext"]["clientId"],
                 e["request"]["userAttributes"]["cognito:user_status"], e["request"]["clientMetadata"],
                 _decrypt_sender_code(kms_client, e["request"]["code"])[0]) for e in events]
        assert seen == [
            ("CustomEmailSender_SignUp", sub, cid, "UNCONFIRMED", {"why": "signup"}, "123456"),
            ("CustomEmailSender_ResendCode", sub, cid, "UNCONFIRMED", {"why": "resendcode"}, "123456"),
            ("CustomEmailSender_ForgotPassword", sub, cid, "CONFIRMED", {"why": "forgot"}, "654321"),
            ("CustomEmailSender_ForgotPassword", sub, None, "CONFIRMED", None, "654321"),
        ]
        assert _messages_to(email) == []
    finally:
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_custom_email_sender_gets_the_email_otp(lam, sqs, kms_client):
    cognito_idp = make_client("cognito-idp")
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pool_id, client = _setup_pool_with_user(
        cognito_idp, lambda_config=config, user_email=f"{name}@example.com",
        explicit_auth_flows=["ALLOW_USER_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"], allowed_first_auth_factors=["PASSWORD", "EMAIL_OTP"],
    )
    try:
        status, _headers, body = _post_form(f"{ENDPOINT}/login", {
            "auth_flow": "USER_AUTH", "username": "testuser", "client_id": client["ClientId"],
            "redirect_uri": "http://localhost:3000/callback", "scope": "openid", "state": "xyz", "response_type": "code",
        })
        assert status == 200
        status, _headers, _body = _post_form(f"{ENDPOINT}/login", {
            "ua_token": _extract_ua_token(body.decode()), "challenge": "EMAIL_OTP"})
        assert status == 200
        (event,) = [e for e in _sender_events(sqs, queue_url, expect=2)
                    if e["triggerSource"] != "CustomEmailSender_AdminCreateUser"]
        assert event["triggerSource"] == "CustomEmailSender_Authentication"
        assert event["userName"] == "testuser"
        assert event["callerContext"]["clientId"] == client["ClientId"]
        assert event["request"]["clientMetadata"] is None
        assert _decrypt_sender_code(kms_client, event["request"]["code"])[0] == "123456"
        assert _messages_to(f"{name}@example.com") == []
    finally:
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pool_id, name, queue_url, key_arn)


def test_custom_email_sender_failure_does_not_fail_the_call(cognito_idp, lam, sqs, kms_client):
    """AWS invokes the sender asynchronously: AdminCreateUser succeeded while the sender threw,
    and the event was retried. Here it then reaches the function's OnFailure destination."""
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client, fail=True)
    failures = sqs.create_queue(QueueName=f"{name}-failed")["QueueUrl"]
    pid = None
    try:
        failures_arn = sqs.get_queue_attributes(QueueUrl=failures, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        lam.put_function_event_invoke_config(FunctionName=name, DestinationConfig={"OnFailure": {"Destination": failures_arn}})
        pid = cognito_idp.create_user_pool(PoolName=name, LambdaConfig=config)["UserPool"]["Id"]
        user = cognito_idp.admin_create_user(
            UserPoolId=pid, Username="invitee", UserAttributes=[{"Name": "email", "Value": f"{name}@example.com"}])
        assert user["User"]["UserStatus"] == "FORCE_CHANGE_PASSWORD"
        (failed,) = _sender_events(sqs, failures, wait=15)
        assert failed["requestPayload"]["triggerSource"] == "CustomEmailSender_AdminCreateUser"
        assert failed["requestContext"]["approximateInvokeCount"] == 3
    finally:
        sqs.delete_queue(QueueUrl=failures)
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_custom_email_sender_needs_a_kms_key(cognito_idp, lam, sqs, kms_client):
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    missing = key_arn.rsplit("/", 1)[0] + "/00000000-0000-0000-0000-000000000000"
    try:
        for lambda_config, message in (
            ({"CustomEmailSender": config["CustomEmailSender"]},
             "KMSKeyId parameter is required when Custom SMS/Email Lambda trigger is used."),
            ({**config, "KMSKeyID": missing},
             f"Encountered error when CreateGrant was attempted on the input KMS key - Key '{missing}' does not exist"),
        ):
            with pytest.raises(ClientError) as exc:
                cognito_idp.create_user_pool(PoolName=name, LambdaConfig=lambda_config)
            assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
            assert exc.value.response["Error"]["Message"] == message
    finally:
        lam.delete_function(FunctionName=name)
        sqs.delete_queue(QueueUrl=queue_url)
        kms_client.schedule_key_deletion(KeyId=key_arn, PendingWindowInDays=7)


def test_generated_temporary_passwords_meet_a_long_minimum_length(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName=f"long-{_uuid_mod.uuid4().hex[:8]}", Policies={"PasswordPolicy": {
        "MinimumLength": 20, "RequireUppercase": True, "RequireLowercase": True, "RequireNumbers": True, "RequireSymbols": True}})["UserPool"]["Id"]
    try:
        cognito_idp.admin_create_user(UserPoolId=pid, Username="invited", MessageAction="SUPPRESS")
        assert cognito_idp.admin_create_user(UserPoolId=pid, Username="invited", MessageAction="RESEND")["User"]["Username"] == "invited"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_resent_invitation_has_a_new_temporary_password(cognito_idp, lam, sqs, kms_client):
    """RESEND replaces the temporary password, given or generated; the code carries it HTML-encoded."""
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pid = cognito_idp.create_user_pool(PoolName=name, UsernameAttributes=["email"], LambdaConfig=config)["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]

    def sign_in(password):
        return cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={"USERNAME": email, "PASSWORD": password})

    try:
        email = f"{name}@example.com"
        user = cognito_idp.admin_create_user(
            UserPoolId=pid, Username=email, TemporaryPassword="Given&Passw0rd!",
            UserAttributes=[{"Name": "email", "Value": email}])["User"]
        (invited,) = _sender_events(sqs, queue_url)
        assert _decrypt_sender_code(kms_client, invited["request"]["code"])[0] == "Given&amp;Passw0rd!"

        cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="RESEND")
        (resent,) = _sender_events(sqs, queue_url)
        new_password = html.unescape(_decrypt_sender_code(kms_client, resent["request"]["code"])[0])
        with pytest.raises(ClientError) as exc:
            sign_in("Given&Passw0rd!")
        assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
        assert sign_in(new_password)["ChallengeName"] == "NEW_PASSWORD_REQUIRED"

        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(UserPoolId=pid, Username=user["Username"], MessageAction="RESEND")
        assert exc.value.response["Error"]["Message"] == "Username should be an email."
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username=email, Password="Probe-Passw0rd!", Permanent=True)
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="RESEND")
        assert exc.value.response["Error"]["Code"] == "UnsupportedUserStateException"
        assert exc.value.response["Error"]["Message"] == (
            f"Resend not possible. {user['Username']} status is not FORCE_CHANGE_PASSWORD")
    finally:
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_sign_up_sends_a_code_only_when_the_pool_verifies_email(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName=f"noverify-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
    try:
        email = f"noverify-{_uuid_mod.uuid4().hex[:8]}@example.com"
        response = cognito_idp.sign_up(
            ClientId=cid, Username="noverify", Password="Probe-Passw0rd!", UserAttributes=[{"Name": "email", "Value": email}])
        assert "CodeDeliveryDetails" not in response
        assert _messages_to(email) == []
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_a_sign_up_code_goes_to_the_phone_number_when_the_pool_verifies_it(cognito_idp):
    sms = {"SnsCallerArn": "arn:aws:iam::000000000000:role/sms", "ExternalId": "sms"}
    pids = []
    try:
        for verified, attributes, delivery, verified_after in (
            (["phone_number"], {"email": "pe@example.com"}, None, {"email_verified": "false"}),
            (["phone_number"], {"email": "pb@example.com", "phone_number": "+447700900501"},
             {"Destination": "+********0501", "DeliveryMedium": "SMS", "AttributeName": "phone_number"},
             {"email_verified": "false", "phone_number_verified": "true"}),
            (["email", "phone_number"], {"email": "bb@example.com", "phone_number": "+447700900601"},
             {"Destination": "+********0601", "DeliveryMedium": "SMS", "AttributeName": "phone_number"},
             {"email_verified": "false", "phone_number_verified": "true"}),
            (["email", "phone_number"], {"email": "be@example.com"},
             {"Destination": "b***@e***", "DeliveryMedium": "EMAIL", "AttributeName": "email"}, {"email_verified": "true"}),
        ):
            pid = cognito_idp.create_user_pool(PoolName=f"smsup-{_uuid_mod.uuid4().hex[:8]}", AutoVerifiedAttributes=verified,
                                               SmsConfiguration=sms)["UserPool"]["Id"]
            pids.append(pid)
            cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
            signed_up = cognito_idp.sign_up(ClientId=cid, Username="signer", Password="Probe-Passw0rd!",
                                            UserAttributes=[{"Name": k, "Value": v} for k, v in attributes.items()])
            assert signed_up.get("CodeDeliveryDetails") == delivery
            if delivery is None:
                with pytest.raises(ClientError) as exc:
                    cognito_idp.resend_confirmation_code(ClientId=cid, Username="signer")
                assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                    "InvalidParameterException", "Cannot send code to either phone_number or email")
            else:
                assert cognito_idp.resend_confirmation_code(ClientId=cid, Username="signer")["CodeDeliveryDetails"] == delivery
                cognito_idp.confirm_sign_up(ClientId=cid, Username="signer", ConfirmationCode="123456")
            got = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(UserPoolId=pid, Username="signer")["UserAttributes"]}
            assert {k: got.get(k) for k in verified_after} == verified_after
    finally:
        for pid in pids:
            cognito_idp.delete_user_pool(UserPoolId=pid)


def test_password_policy_answers_name_the_first_rule_broken(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName=f"policy-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
    try:
        cognito_idp.admin_create_user(UserPoolId=pid, Username="existing", MessageAction="SUPPRESS")
        for call, prefix in (
            (lambda pw: cognito_idp.admin_create_user(UserPoolId=pid, Username=f"new-{len(pw)}", TemporaryPassword=pw,
                                                      MessageAction="SUPPRESS"), "Password did not conform with password policy"),
            (lambda pw: cognito_idp.sign_up(ClientId=cid, Username=f"signer-{len(pw)}", Password=pw),
             "Password did not conform with policy"),
            (lambda pw: cognito_idp.admin_set_user_password(UserPoolId=pid, Username="existing", Password=pw, Permanent=True),
             "Password does not conform to policy"),
        ):
            for password, rule in (("abcdefgh", "Password must have uppercase characters"), ("abc", "Password not long enough")):
                with pytest.raises(ClientError) as exc:
                    call(password)
                assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                    "InvalidPasswordException", f"{prefix}: {rule}")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_resend_and_reset_answers_by_client_and_user(cognito_idp):
    sms = {"SnsCallerArn": "arn:aws:iam::000000000000:role/sms", "ExternalId": "sms"}
    plain = cognito_idp.create_user_pool(PoolName=f"rr-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    verifying = cognito_idp.create_user_pool(PoolName=f"rr-{_uuid_mod.uuid4().hex[:8]}", AutoVerifiedAttributes=["email", "phone_number"],
                                             SmsConfiguration=sms)["UserPool"]["Id"]
    try:
        def client(pid, prevent):
            return cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app",
                                                       PreventUserExistenceErrors=prevent)["UserPoolClient"]["ClientId"]

        def error(call, **kwargs):
            with pytest.raises(ClientError) as exc:
                call(**kwargs)
            return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

        hidden = client(plain, "ENABLED")
        assert error(cognito_idp.forgot_password, ClientId=hidden, Username="nobody") == (
            "InvalidParameterException", "Cannot reset password for the user as there is no registered/verified email or phone_number")
        assert error(cognito_idp.resend_confirmation_code, ClientId=hidden, Username="nobody") == (
            "NotAuthorizedException", "Cannot resend codes. Auto verification not turned on.")

        for name, attrs in (("mailed", [{"Name": "email", "Value": "mailed@example.com"}, {"Name": "email_verified", "Value": "True"}]),
                            ("phoned", [{"Name": "phone_number", "Value": "+447700900182"},
                                        {"Name": "phone_number_verified", "Value": "true"}])):
            cognito_idp.admin_create_user(UserPoolId=verifying, Username=name, MessageAction="SUPPRESS", UserAttributes=attrs)
            cognito_idp.admin_set_user_password(UserPoolId=verifying, Username=name, Password="Probe-Passw0rd!", Permanent=True)
        legacy, enabled = client(verifying, "LEGACY"), client(verifying, "ENABLED")
        assert cognito_idp.forgot_password(ClientId=legacy, Username="mailed")["CodeDeliveryDetails"] == {
            "Destination": "m***@e***", "DeliveryMedium": "EMAIL", "AttributeName": "email"}
        assert cognito_idp.forgot_password(ClientId=legacy, Username="phoned")["CodeDeliveryDetails"] == {
            "Destination": "+********0182", "DeliveryMedium": "SMS", "AttributeName": "phone_number"}
        assert error(cognito_idp.resend_confirmation_code, ClientId=legacy, Username="mailed") == (
            "InvalidParameterException", "User is already confirmed.")
        assert cognito_idp.resend_confirmation_code(ClientId=enabled, Username="mailed")["CodeDeliveryDetails"][
            "DeliveryMedium"] == "EMAIL"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=plain)
        cognito_idp.delete_user_pool(UserPoolId=verifying)


def test_a_reset_by_phone_emails_nobody_and_confirm_verifies_where_the_code_went(cognito_idp):
    sms = {"SnsCallerArn": "arn:aws:iam::000000000000:role/sms", "ExternalId": "sms"}
    pid = cognito_idp.create_user_pool(PoolName=f"where-{_uuid_mod.uuid4().hex[:8]}", AutoVerifiedAttributes=["email", "phone_number"],
                                       SmsConfiguration=sms)["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
    try:
        email = f"phone-reset-{_uuid_mod.uuid4().hex[:8]}@example.com"
        cognito_idp.admin_create_user(UserPoolId=pid, Username="phoned", MessageAction="SUPPRESS", UserAttributes=[
            {"Name": "email", "Value": email}, {"Name": "phone_number", "Value": "+447700900182"},
            {"Name": "phone_number_verified", "Value": "true"}])
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="phoned", Password="Probe-Passw0rd!", Permanent=True)
        cognito_idp.admin_reset_user_password(UserPoolId=pid, Username="phoned")
        assert _messages_to(email) == []

        signer = f"signer-{_uuid_mod.uuid4().hex[:8]}@example.com"
        cognito_idp.sign_up(ClientId=cid, Username="signer", Password="Probe-Passw0rd!", UserAttributes=[{"Name": "email", "Value": signer}])
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username="signer", UserAttributes=[
            {"Name": "phone_number", "Value": "+447700900183"}])
        cognito_idp.confirm_sign_up(ClientId=cid, Username="signer", ConfirmationCode="123456")
        got = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(UserPoolId=pid, Username="signer")["UserAttributes"]}
        assert got["email_verified"] == "true" and got.get("phone_number_verified") != "true"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_password_resets_need_a_verified_address(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName=f"reset-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    try:
        cognito_idp.admin_create_user(UserPoolId=pid, Username="unverified", MessageAction="SUPPRESS",
                                      UserAttributes=[{"Name": "email", "Value": "unverified@example.com"}])
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="unverified", Password="Probe-Passw0rd!", Permanent=True)
        cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
        for reset in (lambda: cognito_idp.admin_reset_user_password(UserPoolId=pid, Username="unverified"),
                      lambda: cognito_idp.forgot_password(ClientId=cid, Username="unverified")):
            with pytest.raises(ClientError) as exc:
                reset()
            assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
            assert exc.value.response["Error"]["Message"] == (
                "Cannot reset password for the user as there is no registered/verified email or phone_number")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_custom_email_sender_code_is_html_encoded_and_resend_takes_a_given_password(cognito_idp, lam, sqs, kms_client):
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pid = None
    try:
        pid = cognito_idp.create_user_pool(PoolName=name, UsernameAttributes=["email"], LambdaConfig=config)["UserPool"]["Id"]
        email = f"{name}@example.com"
        cognito_idp.admin_create_user(UserPoolId=pid, Username=email, TemporaryPassword="A&<>\"'1a",
                                      UserAttributes=[{"Name": "email", "Value": email}])
        (invited,) = _sender_events(sqs, queue_url)
        assert _decrypt_sender_code(kms_client, invited["request"]["code"])[0] == "A&amp;&lt;&gt;&quot;&#39;1a"
        cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="RESEND", TemporaryPassword="Resend-Passw0rd!")
        (resent,) = _sender_events(sqs, queue_url)
        assert _decrypt_sender_code(kms_client, resent["request"]["code"])[0] == "Resend-Passw0rd!"
        for password in ("x", "Resend-Passw0rd!\n"):
            with pytest.raises(ClientError) as exc:
                cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="RESEND", TemporaryPassword=password)
            assert exc.value.response["Error"]["Message"] == (
                "1 validation error detected: Value at 'temporaryPassword' failed to satisfy constraint: "
                "Member must satisfy regular expression pattern: ^[\\S]+.*[\\S]+$")
        with pytest.raises(ClientError) as exc:
            cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="RESEND", TemporaryPassword="abcdefgh")
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "InvalidPasswordException", "Password does not conform to policy: Password must have uppercase characters")
        assert _sender_events(sqs, queue_url, wait=3) == []
    finally:
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_custom_email_sender_key_must_be_an_arn_not_pending_deletion(cognito_idp, lam, sqs, kms_client):
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pending = kms_client.create_key()["KeyMetadata"]["Arn"]
    kms_client.schedule_key_deletion(KeyId=pending, PendingWindowInDays=7)
    bare = key_arn.rsplit("/", 1)[1]
    kms_client.create_alias(AliasName=f"alias/{name}", TargetKeyId=key_arn)
    alias_arn = f"{key_arn.rsplit(':', 1)[0]}:alias/{name}"
    pid = cognito_idp.create_user_pool(PoolName=f"{name}-update")["UserPool"]["Id"]
    try:
        for key, message in (
            (bare, f"1 validation error detected: Value '{bare}' at 'lambdaConfig.kMSKeyID' failed to satisfy constraint: "
                   "Member must satisfy regular expression pattern: "
                   "arn:[\\w+=/,.@-]+:[\\w+=/,.@-]+:([\\w+=/,.@-]*)?:[0-9]+:[\\w+=/,.@-]+(:[\\w+=/,.@-]+)?(:[\\w+=/,.@-]+)?"),
            (pending, f"Encountered error when CreateGrant was attempted on the input KMS key - {pending} is pending deletion."),
            (alias_arn, "Encountered error when CreateGrant was attempted on the input KMS key - "
                        "Key Aliases are not supported for this operation."),
        ):
            for call in (lambda c: cognito_idp.create_user_pool(PoolName=name, LambdaConfig=c),
                         lambda c: cognito_idp.update_user_pool(UserPoolId=pid, LambdaConfig=c)):
                with pytest.raises(ClientError) as exc:
                    call({**config, "KMSKeyID": key})
                assert exc.value.response["Error"]["Message"] == message
    finally:
        kms_client.delete_alias(AliasName=f"alias/{name}")
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_phone_number_auto_verification_needs_sms_configuration(cognito_idp):
    name = f"sms-{_uuid_mod.uuid4().hex[:8]}"
    message = "SMS configuration is required when phone_number is selected for auto verification"
    with pytest.raises(ClientError) as exc:
        cognito_idp.create_user_pool(PoolName=name, AutoVerifiedAttributes=["email", "phone_number"])
    assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == ("InvalidParameterException", message)
    pid = cognito_idp.create_user_pool(PoolName=name, AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    try:
        with pytest.raises(ClientError) as exc:
            cognito_idp.update_user_pool(UserPoolId=pid, AutoVerifiedAttributes=["phone_number"])
        assert exc.value.response["Error"]["Message"] == message
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_confirm_sign_up_verifies_the_email_and_resend_needs_auto_verification(auth_enabled, cognito_idp):
    verifying = cognito_idp.create_user_pool(PoolName=f"confirm-{_uuid_mod.uuid4().hex[:8]}", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    plain = cognito_idp.create_user_pool(PoolName=f"plain-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    try:
        for pid, verified_after in ((verifying, "true"), (plain, "false")):
            cid = cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
            email = f"confirm-{_uuid_mod.uuid4().hex[:8]}@example.com"
            signed_up = cognito_idp.sign_up(ClientId=cid, Username="signer", Password="Probe-Passw0rd!",
                                            UserAttributes=[{"Name": "email", "Value": email}])
            attrs = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(UserPoolId=pid, Username="signer")["UserAttributes"]}
            assert attrs["email_verified"] == "false"
            if pid == plain:
                assert "CodeDeliveryDetails" not in signed_up
                with pytest.raises(ClientError) as exc:
                    cognito_idp.resend_confirmation_code(ClientId=cid, Username="signer")
                assert exc.value.response["Error"] == {**exc.value.response["Error"], "Code": "NotAuthorizedException",
                                                       "Message": "Cannot resend codes. Auto verification not turned on."}
                if auth_enabled:
                    with pytest.raises(ClientError) as exc:
                        cognito_idp.confirm_sign_up(ClientId=cid, Username="signer", ConfirmationCode="123456")
                    assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                        "ExpiredCodeException", "Invalid code provided, please request a code again.")
                    continue
            else:
                assert signed_up["CodeDeliveryDetails"]["Destination"] == "c***@e***"
            cognito_idp.confirm_sign_up(ClientId=cid, Username="signer", ConfirmationCode="123456")
            attrs = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(UserPoolId=pid, Username="signer")["UserAttributes"]}
            assert attrs["email_verified"] == verified_after
    finally:
        cognito_idp.delete_user_pool(UserPoolId=verifying)
        cognito_idp.delete_user_pool(UserPoolId=plain)


# ---------------------------------------------------------------------------
# Refresh token rotation (answers measured on AWS in eu-west-2, 2026-11-04)
# ---------------------------------------------------------------------------

_ROTATION_PASSWORD = "Probe-Passw0rd!"


def _rotation_pool(cognito_idp, grace=30, **client_kwargs):
    pid = cognito_idp.create_user_pool(PoolName=f"rotation-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="rotating", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
        RefreshTokenRotation={"Feature": "ENABLED", "RetryGracePeriodSeconds": grace}, **client_kwargs,
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="rotator", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="rotator", Password=_ROTATION_PASSWORD, Permanent=True)
    return pid, cid


def _signed_in_refresh_token(cognito_idp, cid):
    return cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "rotator", "PASSWORD": _ROTATION_PASSWORD},
    )["AuthenticationResult"]["RefreshToken"]


def _refreshed(cognito_idp, cid, token):
    return cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=token)["AuthenticationResult"]


def _refresh_error(cognito_idp, cid, token):
    with pytest.raises(ClientError) as exc:
        cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=token)
    return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]


def _jwt_claims(token):
    return json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))


def test_refresh_token_rotation_only_the_newest_token_refreshes(cognito_idp):
    """Each refresh returns a new token; the one it replaced can be retried within the
    grace period, minting a newer one each time, and any other token is refused."""
    pid, cid = _rotation_pool(cognito_idp)
    try:
        first = _signed_in_refresh_token(cognito_idp, cid)
        second = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        retried = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        assert len({first, second, retried}) == 3
        assert _refresh_error(cognito_idp, cid, second) == ("RefreshTokenReuseException", "Refresh token reuse detected")
        newest = _refreshed(cognito_idp, cid, retried)["RefreshToken"]
        assert _refreshed(cognito_idp, cid, newest)["RefreshToken"] not in (newest, retried)
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_grace_period_runs_from_the_first_refresh(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    monkeypatch.setattr(mod, "_refresh_token_families", {})
    _, cid, sign_in = _password_client_with_users(
        call, "rotator", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
        RefreshTokenRotation={"Feature": "ENABLED", "RetryGracePeriodSeconds": 2},
    )

    def refresh(token):
        return call("GetTokensFromRefreshToken", ClientId=cid, RefreshToken=token)

    first = sign_in("rotator")["RefreshToken"]
    now = mod._now_epoch()
    monkeypatch.setattr(mod, "_now_epoch", lambda: now)
    assert refresh(first)["AuthenticationResult"]["RefreshToken"]
    now += 1.25
    retried = refresh(first)["AuthenticationResult"]["RefreshToken"]
    now += 1  # Outside the original grace period, but still within two seconds of the retry.
    assert refresh(first) == ("RefreshTokenReuseException", "Refresh token reuse detected")
    assert refresh(retried)["AuthenticationResult"]["RefreshToken"]


def test_refresh_token_rotation_grace_period(cognito_idp):
    pid, cid = _rotation_pool(cognito_idp, grace=1)
    no_grace_cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="no-grace", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
        RefreshTokenRotation={"Feature": "ENABLED", "RetryGracePeriodSeconds": 0},
    )["UserPoolClient"]["ClientId"]
    try:
        first = _signed_in_refresh_token(cognito_idp, cid)
        latest = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        time.sleep(1.2)
        assert _refresh_error(cognito_idp, cid, first) == ("RefreshTokenReuseException", "Refresh token reuse detected")
        assert _refreshed(cognito_idp, cid, latest)["RefreshToken"]

        first = _signed_in_refresh_token(cognito_idp, no_grace_cid)
        latest = _refreshed(cognito_idp, no_grace_cid, first)["RefreshToken"]
        assert _refresh_error(cognito_idp, no_grace_cid, first)[0] == "RefreshTokenReuseException"
        assert _refreshed(cognito_idp, no_grace_cid, latest)["RefreshToken"], "a refused reuse leaves the family alone"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_revoking_one_token_revokes_the_family(cognito_idp):
    pid, cid = _rotation_pool(cognito_idp, grace=0)
    try:
        first = _signed_in_refresh_token(cognito_idp, cid)
        latest = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        cognito_idp.revoke_token(ClientId=cid, Token=first)
        assert _refresh_error(cognito_idp, cid, latest) == ("NotAuthorizedException", "")

        first = _signed_in_refresh_token(cognito_idp, cid)
        latest = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        cognito_idp.revoke_token(ClientId=cid, Token=latest)
        assert _refresh_error(cognito_idp, cid, latest) == ("NotAuthorizedException", "")
        assert _refresh_error(cognito_idp, cid, first) == ("NotAuthorizedException", "")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_refuses_refresh_token_auth(cognito_idp):
    pid, cid = _rotation_pool(cognito_idp)
    try:
        token = _signed_in_refresh_token(cognito_idp, cid)
        for call in (
            lambda flow: cognito_idp.initiate_auth(ClientId=cid, AuthFlow=flow, AuthParameters={"REFRESH_TOKEN": token}),
            lambda flow: cognito_idp.admin_initiate_auth(
                UserPoolId=pid, ClientId=cid, AuthFlow=flow, AuthParameters={"REFRESH_TOKEN": token}),
        ):
            for flow in ("REFRESH_TOKEN_AUTH", "REFRESH_TOKEN"):
                with pytest.raises(ClientError) as exc:
                    call(flow)
                assert exc.value.response["Error"]["Code"] == "UnsupportedOperationException"
                assert exc.value.response["Error"]["Message"] == "This API does not support refresh token rotation"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_at_the_token_endpoint(cognito_idp):
    pid, cid = _rotation_pool(cognito_idp, grace=0)

    def refresh(token):
        req = urllib.request.Request(
            f"{ENDPOINT}/oauth2/token", method="POST",
            data=_urlencode({"grant_type": "refresh_token", "client_id": cid, "refresh_token": token}).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded"})
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    try:
        first = _signed_in_refresh_token(cognito_idp, cid)
        status, body = refresh(first)
        assert status == 200
        assert body["refresh_token"] != first
        assert refresh(first) == (400, {"error": "invalid_grant"})
        assert refresh(body["refresh_token"])[0] == 200

        revoked = _signed_in_refresh_token(cognito_idp, cid)
        cognito_idp.revoke_token(ClientId=cid, Token=revoked)
        assert refresh(revoked) == (400, {"error": "invalid_grant"})
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_keeps_the_sign_in_lifetime(cognito_idp):
    """A rotated token expires when the sign-in's first token does, and an expired one no longer refreshes."""
    pid, cid = _rotation_pool(cognito_idp, RefreshTokenValidity=4, TokenValidityUnits={"RefreshToken": "seconds"})
    try:
        first = _signed_in_refresh_token(cognito_idp, cid)
        expires = _jwt_claims(first)["exp"]
        time.sleep(max(0, expires - 2 - time.time()))
        rotated = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        assert _jwt_claims(rotated)["exp"] == expires
        time.sleep(max(0, expires + 0.5 - time.time()))
        assert _refresh_error(cognito_idp, cid, rotated) == ("NotAuthorizedException", "Refresh Token has expired")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_client_settings(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName=f"rotation-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    try:
        def create(**kwargs):
            return cognito_idp.create_user_pool_client(UserPoolId=pid, ClientName="c", **kwargs)["UserPoolClient"]

        with pytest.raises(ClientError) as exc:
            create(ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
                   RefreshTokenRotation={"Feature": "ENABLED", "RetryGracePeriodSeconds": 10})
        assert exc.value.response["Error"]["Message"] == (
            "ALLOW_REFRESH_TOKEN_AUTH is not a permitted ExplicitAuthFlow when refresh token rotation is enabled.")
        with pytest.raises(ClientError) as exc:
            create(RefreshTokenRotation={"Feature": "ENABLED", "RetryGracePeriodSeconds": 61})
        assert exc.value.response["Error"]["Message"] == (
            "1 validation error detected: Value '61' at 'refreshTokenRotation.retryGracePeriodSeconds' failed to "
            "satisfy constraint: Member must have value less than or equal to 60")
        assert "RefreshTokenRotation" not in create()
        assert create(RefreshTokenRotation={"Feature": "DISABLED", "RetryGracePeriodSeconds": 20})[
            "RefreshTokenRotation"] == {"Feature": "DISABLED", "RetryGracePeriodSeconds": 0}

        client = create(ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"], RefreshTokenRotation={"Feature": "ENABLED"})
        cid = client["ClientId"]
        assert client["RefreshTokenRotation"] == {"Feature": "ENABLED", "RetryGracePeriodSeconds": 0}
        with pytest.raises(ClientError) as exc:
            cognito_idp.update_user_pool_client(
                UserPoolId=pid, ClientId=cid, ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])
        assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
        updated = cognito_idp.update_user_pool_client(
            UserPoolId=pid, ClientId=cid, ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]
        assert updated["RefreshTokenRotation"] == {"Feature": "ENABLED", "RetryGracePeriodSeconds": 0}
        disabled = cognito_idp.update_user_pool_client(
            UserPoolId=pid, ClientId=cid, ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
            RefreshTokenRotation={"Feature": "DISABLED"})["UserPoolClient"]
        assert disabled["RefreshTokenRotation"] == {"Feature": "DISABLED", "RetryGracePeriodSeconds": 0}

        from conftest import make_client
        unvalidated = make_client("cognito-idp", {"parameter_validation": False})
        for rotation, error in (
            ({"Feature": "ENABLED", "RetryGracePeriodSeconds": -1}, ("InvalidParameterException",
             "1 validation error detected: Value '-1' at 'refreshTokenRotation.retryGracePeriodSeconds' failed to "
             "satisfy constraint: Member must have value greater than or equal to 0")),
            ({"Feature": "BOGUS"}, ("InvalidParameterException",
             "1 validation error detected: Value 'BOGUS' at 'refreshTokenRotation.feature' failed to satisfy "
             "constraint: Member must satisfy enum value set: [ENABLED, DISABLED]")),
            ({"RetryGracePeriodSeconds": 10}, ("InvalidParameterException",
             "1 validation error detected: Value null at 'refreshTokenRotation.feature' failed to satisfy "
             "constraint: Member must not be null")),
            ({}, ("InvalidParameterException",
             "1 validation error detected: Value null at 'refreshTokenRotation.feature' failed to satisfy "
             "constraint: Member must not be null")),
            ({"Feature": "ENABLED", "RetryGracePeriodSeconds": True}, ("SerializationException",
             "TRUE_VALUE can not be converted to an Integer")),
            ({"Feature": "BOGUS", "RetryGracePeriodSeconds": 61}, ("InvalidParameterException",
             "2 validation errors detected: Value 'BOGUS' at 'refreshTokenRotation.feature' failed to satisfy constraint: "
             "Member must satisfy enum value set: [ENABLED, DISABLED]; Value '61' at "
             "'refreshTokenRotation.retryGracePeriodSeconds' failed to satisfy constraint: Member must have value less "
             "than or equal to 60")),
            ({"Feature": "ENABLED", "RetryGracePeriodSeconds": "abc"}, ("SerializationException",
             "STRING_VALUE can not be converted to an Integer")),
        ):
            with pytest.raises(ClientError) as exc:
                unvalidated.create_user_pool_client(UserPoolId=pid, ClientName="c", RefreshTokenRotation=rotation)
            assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == error
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_turned_off_keeps_replaced_tokens_refused(cognito_idp):
    pid, cid = _rotation_pool(cognito_idp, grace=0)
    try:
        first = _signed_in_refresh_token(cognito_idp, cid)
        latest = _refreshed(cognito_idp, cid, first)["RefreshToken"]
        cognito_idp.update_user_pool_client(
            UserPoolId=pid, ClientId=cid, ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
            RefreshTokenRotation={"Feature": "DISABLED"})
        assert _refresh_error(cognito_idp, cid, first) == ("NotAuthorizedException", "Refresh Token has been revoked")
        assert "RefreshToken" not in _refreshed(cognito_idp, cid, latest)
        assert cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                                         AuthParameters={"REFRESH_TOKEN": latest})["AuthenticationResult"]["AccessToken"]
        req = urllib.request.Request(
            f"{ENDPOINT}/oauth2/token", method="POST",
            data=_urlencode({"grant_type": "refresh_token", "client_id": cid, "refresh_token": first}).encode(),
            headers={"Content-Type": "application/x-www-form-urlencoded"})
        with pytest.raises(urllib.error.HTTPError) as http:
            urllib.request.urlopen(req)
        assert json.loads(http.value.read()) == {"error": "invalid_grant"}
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_refresh_token_rotation_and_a_disabled_user(cognito_idp, auth_enabled):
    pid, cid = _rotation_pool(cognito_idp, grace=0)
    try:
        token = _signed_in_refresh_token(cognito_idp, cid)
        cognito_idp.admin_disable_user(UserPoolId=pid, Username="rotator")
        if auth_enabled:
            assert _refresh_error(cognito_idp, cid, token) == ("NotAuthorizedException", "User is disabled.")
        cognito_idp.admin_enable_user(UserPoolId=pid, Username="rotator")
        if auth_enabled:
            assert _refresh_error(cognito_idp, cid, token) == ("NotAuthorizedException", "Refresh Token has been revoked")
        assert _refreshed(cognito_idp, cid, _signed_in_refresh_token(cognito_idp, cid))["RefreshToken"]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_get_tokens_from_refresh_token_needs_a_confidential_clients_secret(cognito_idp, auth_enabled):
    pid = cognito_idp.create_user_pool(PoolName=f"secret-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    try:
        client = cognito_idp.create_user_pool_client(
            UserPoolId=pid, ClientName="c", GenerateSecret=True,
            ExplicitAuthFlows=["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])["UserPoolClient"]
        cid, secret = client["ClientId"], client["ClientSecret"]
        cognito_idp.admin_create_user(UserPoolId=pid, Username="u", MessageAction="SUPPRESS")
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="u", Password=_ROTATION_PASSWORD, Permanent=True)
        secret_hash = base64.b64encode(hmac.new(secret.encode(), f"u{cid}".encode(), hashlib.sha256).digest()).decode()
        token = cognito_idp.admin_initiate_auth(
            UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "u", "PASSWORD": _ROTATION_PASSWORD, "SECRET_HASH": secret_hash},
        )["AuthenticationResult"]["RefreshToken"]
        if auth_enabled:
            for refresh, kwargs, message in (
                ("garbage", {}, "Invalid Refresh Token"),
                (token, {}, f"Client {cid} is configured for secret but secret was not received"),
                (token, {"ClientSecret": "w" * 32}, f"Unable to verify secret hash for client {cid}"),
            ):
                with pytest.raises(ClientError) as exc:
                    cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=refresh, **kwargs)
                assert exc.value.response["Error"]["Message"] == message
        assert "RefreshToken" not in cognito_idp.get_tokens_from_refresh_token(
            ClientId=cid, RefreshToken=token, ClientSecret=secret)["AuthenticationResult"]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_global_sign_out_revokes_the_family(cognito_idp):
    pid, cid = _rotation_pool(cognito_idp, grace=0)
    try:
        signed_in = cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "rotator", "PASSWORD": _ROTATION_PASSWORD})["AuthenticationResult"]
        latest = _refreshed(cognito_idp, cid, signed_in["RefreshToken"])["RefreshToken"]
        cognito_idp.global_sign_out(AccessToken=signed_in["AccessToken"])
        assert _refresh_error(cognito_idp, cid, latest) == ("NotAuthorizedException", "Refresh Token has been revoked")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_refresh_token_rotation_client_secrets(auth_enabled, cognito_idp):
    """A confidential rotating client must send its secret to GetTokensFromRefreshToken, and a public
    one is refused REFRESH_TOKEN_AUTH before its token is read."""
    pid, cid = _rotation_pool(cognito_idp, GenerateSecret=True)
    try:
        client = cognito_idp.describe_user_pool_client(UserPoolId=pid, ClientId=cid)["UserPoolClient"]
        secret_hash = base64.b64encode(hmac.new(
            client["ClientSecret"].encode(), f"rotator{cid}".encode(), hashlib.sha256).digest()).decode()
        token = cognito_idp.initiate_auth(
            ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "rotator", "PASSWORD": _ROTATION_PASSWORD, "SECRET_HASH": secret_hash},
        )["AuthenticationResult"]["RefreshToken"]
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken="garbage")
            assert exc.value.response["Error"]["Message"] == "Invalid Refresh Token", "the token is checked before the secret"
        for secret, message in ((None, f"Client {cid} is configured for secret but secret was not received"),
                                ("w" * 32, f"Unable to verify secret hash for client {cid}")):
            kwargs = {"ClientSecret": secret} if secret else {}
            if auth_enabled:
                with pytest.raises(ClientError) as exc:
                    cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=token, **kwargs)
                assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                    "NotAuthorizedException", message)
        refreshed = cognito_idp.get_tokens_from_refresh_token(
            ClientId=cid, RefreshToken=token, ClientSecret=client["ClientSecret"])["AuthenticationResult"]
        assert refreshed["RefreshToken"] != token
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)

    pid, cid = _rotation_pool(cognito_idp)
    try:
        with pytest.raises(ClientError) as exc:
            cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH", AuthParameters={"REFRESH_TOKEN": "garbage"})
        assert exc.value.response["Error"]["Code"] == "UnsupportedOperationException"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_refresh_token_rotation_concurrent_refreshes_rotate_once(cognito_idp):
    """With no grace period, only one of several refreshes of the same token succeeds."""
    from concurrent.futures import ThreadPoolExecutor

    pid, cid = _rotation_pool(cognito_idp, grace=0)
    try:
        token = _signed_in_refresh_token(cognito_idp, cid)

        def attempt(_):
            try:
                return bool(_refreshed(cognito_idp, cid, token)["RefreshToken"])
            except ClientError:
                return False

        with ThreadPoolExecutor(8) as pool:
            assert sum(pool.map(attempt, range(8))) == 1
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


# ---------------------------------------------------------------------------
# Attribute verification (answers measured on AWS in eu-west-2, 2026-11-04)
# ---------------------------------------------------------------------------

def _verifying_pool(cognito_idp, **pool_kwargs):
    pid = cognito_idp.create_user_pool(
        PoolName=f"verify-{_uuid_mod.uuid4().hex[:8]}", UsernameAttributes=["email"], AutoVerifiedAttributes=["email"],
        **pool_kwargs)["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    return pid, cid


def _verifying_user(cognito_idp, pid, cid, email, verified="false"):
    cognito_idp.admin_create_user(UserPoolId=pid, Username=email, MessageAction="SUPPRESS", UserAttributes=[
        {"Name": "email", "Value": email}, {"Name": "email_verified", "Value": verified}])
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username=email, Password="Probe-Passw0rd!", Permanent=True)
    return _sign_in_as(cognito_idp, cid, email)


def _sign_in_as(cognito_idp, cid, email):
    return cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={"USERNAME": email, "PASSWORD": "Probe-Passw0rd!"},
    )["AuthenticationResult"]["AccessToken"]


def _attrs_of(cognito_idp, token):
    return {a["Name"]: a["Value"] for a in cognito_idp.get_user(AccessToken=token)["UserAttributes"]}


@pytest.mark.auth_contract
def test_get_user_attribute_verification_code_and_verify(cognito_idp, auth_enabled):
    pid, cid = _verifying_pool(cognito_idp)
    try:
        email = f"verify-{_uuid_mod.uuid4().hex[:8]}@example.com"
        token = _verifying_user(cognito_idp, pid, cid, email)
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
            assert exc.value.response["Error"]["Code"] == "ExpiredCodeException"
        delivery = cognito_idp.get_user_attribute_verification_code(AccessToken=token, AttributeName="email")
        assert delivery["CodeDeliveryDetails"]["DeliveryMedium"] == "EMAIL"
        assert delivery["CodeDeliveryDetails"]["AttributeName"] == "email"
        assert len(_messages_to(email, "CognitoVerificationMessage")) == 1
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="000000")
            assert exc.value.response["Error"]["Message"] == "Invalid verification code provided, please try again."
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        assert _attrs_of(cognito_idp, token)["email_verified"] == "true"

        for call, kwargs, message in (
            (cognito_idp.get_user_attribute_verification_code, {"AttributeName": "phone_number"},
             "User does not have a valid registered phone number"),
            (cognito_idp.get_user_attribute_verification_code, {"AttributeName": "custom:nothing"},
             "Invalid attribute name. Only phone_number and email can be verified."),
            (cognito_idp.verify_user_attribute, {"AttributeName": "phone_number", "Code": "123456"},
             "Unable to verify attribute: phone_number no value set to verify"),
            (cognito_idp.verify_user_attribute, {"AttributeName": "sub", "Code": "123456"},
             "Invalid attribute name. Only phone_number and email can be verified."),
            (cognito_idp.update_user_attributes, {"UserAttributes": [{"Name": "email_verified", "Value": "true"}]},
             "Cannot modify the non-mutable attribute email_verified"),
            (cognito_idp.update_user_attributes, {"UserAttributes": [{"Name": "phone_number_verified", "Value": "true"}]},
             "Cannot modify the non-mutable attribute phone_number_verified"),
        ):
            with pytest.raises(ClientError) as exc:
                call(AccessToken=token, **kwargs)
            assert exc.value.response["Error"] == {"Code": "InvalidParameterException", "Message": message} | {
                k: v for k, v in exc.value.response["Error"].items() if k not in ("Code", "Message")}
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_changing_email_sends_a_code_and_unverifies_the_new_address(cognito_idp):
    pid, cid = _verifying_pool(cognito_idp)
    try:
        old, new = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("old", "new"))
        token = _verifying_user(cognito_idp, pid, cid, old, verified="true")
        sent = cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": new}])
        assert [d["AttributeName"] for d in sent["CodeDeliveryDetailsList"]] == ["email"]
        assert len(_messages_to(new, "CognitoVerificationMessage")) == 1
        assert {k: v for k, v in _attrs_of(cognito_idp, token).items() if k.startswith("email")} == {
            "email": new, "email_verified": "false"}
        assert _sign_in_as(cognito_idp, cid, new)
        with pytest.raises(ClientError):
            _sign_in_as(cognito_idp, cid, old)
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        assert _attrs_of(cognito_idp, token)["email_verified"] == "true"

        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username=new, UserAttributes=[{"Name": "email", "Value": old}])
        assert len(_messages_to(old, "CognitoVerificationMessage")) == 1
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username=old, UserAttributes=[
            {"Name": "email", "Value": new}, {"Name": "email_verified", "Value": "true"}])
        assert len(_messages_to(new, "CognitoVerificationMessage")) == 1
        got = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(UserPoolId=pid, Username=new)["UserAttributes"]}
        assert (got["email"], got["email_verified"]) == (new, "true")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_email_change_kept_pending_until_verified(cognito_idp):
    """With AttributesRequireVerificationBeforeUpdate, the old address stays, and signs in, until the new one is verified."""
    pid, cid = _verifying_pool(
        cognito_idp, UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": ["email"]})
    try:
        old, new = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("old", "new"))
        token = _verifying_user(cognito_idp, pid, cid, old, verified="true")
        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": new}])
        assert len(_messages_to(new, "CognitoVerificationMessage")) == 1
        assert {k: v for k, v in _attrs_of(cognito_idp, token).items() if k.startswith("email")} == {
            "email": old, "email_verified": "true"}
        assert _sign_in_as(cognito_idp, cid, old)
        with pytest.raises(ClientError):
            _sign_in_as(cognito_idp, cid, new)
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        assert _attrs_of(cognito_idp, token)["email"] == new
        assert _sign_in_as(cognito_idp, cid, new)
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_custom_email_sender_gets_attribute_codes(cognito_idp, lam, sqs, kms_client):
    name, queue_url, key_arn, config = _custom_email_sender(lam, sqs, kms_client)
    pid, cid = _verifying_pool(cognito_idp, LambdaConfig=config)
    try:
        old, new = (f"{n}-{name}@example.com" for n in ("old", "new"))
        token = _verifying_user(cognito_idp, pid, cid, old)
        cognito_idp.get_user_attribute_verification_code(AccessToken=token, AttributeName="email", ClientMetadata={"why": "verify"})
        (verify,) = _sender_events(sqs, queue_url)
        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": new}],
                                           ClientMetadata={"why": "update"})
        (update,) = _sender_events(sqs, queue_url)
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username=new, UserAttributes=[{"Name": "email", "Value": old}])
        (admin,) = _sender_events(sqs, queue_url)
        assert [(e["triggerSource"], e["callerContext"]["clientId"], e["request"]["clientMetadata"],
                 e["request"]["userAttributes"]["email"], e["request"]["userAttributes"].get("email_verified"))
                for e in (verify, update, admin)] == [
            ("CustomEmailSender_VerifyUserAttribute", cid, {"why": "verify"}, old, "false"),
            ("CustomEmailSender_UpdateUserAttribute", cid, {"why": "update"}, new, "false"),
            ("CustomEmailSender_UpdateUserAttribute", None, None, old, "false"),
        ]
        assert _decrypt_sender_code(kms_client, update["request"]["code"])[0] == "123456"
    finally:
        _drop_custom_email_sender(cognito_idp, lam, sqs, kms_client, pid, name, queue_url, key_arn)


def test_attribute_verification_without_an_address(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName=f"noaddr-{_uuid_mod.uuid4().hex[:8]}", AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    try:
        cognito_idp.admin_create_user(UserPoolId=pid, Username="nomail", MessageAction="SUPPRESS",
                                      UserAttributes=[{"Name": "phone_number", "Value": "+447700900001"}])
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="nomail", Password="Probe-Passw0rd!", Permanent=True)
        token = _sign_in_as(cognito_idp, cid, "nomail")
        for call, kwargs, message in (
            (cognito_idp.get_user_attribute_verification_code, {"AttributeName": "email"},
             "User does not have a valid registered email"),
            (cognito_idp.verify_user_attribute, {"AttributeName": "email", "Code": "123456"},
             "Unable to verify attribute: email no value set to verify"),
            (cognito_idp.get_user_attribute_verification_code, {"AttributeName": "phone_number"},
             "Invalid phone number provided/Unable to send the message. User pool does not have SMS configuration "
             "to send messages."),
        ):
            with pytest.raises(ClientError) as exc:
                call(AccessToken=token, **kwargs)
            assert exc.value.response["Error"]["Message"] == message
        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "phone_number", "Value": "+447700900002"}])
        assert _attrs_of(cognito_idp, token)["phone_number_verified"] == "false"
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username="nomail", UserAttributes=[
            {"Name": "phone_number", "Value": "+447700900003"}, {"Name": "phone_number_verified", "Value": "true"}])
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username="nomail", UserAttributes=[
            {"Name": "phone_number", "Value": "+447700900004"}])
        assert _attrs_of(cognito_idp, token)["phone_number_verified"] == "false"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_a_changed_email_is_unverified_in_any_pool_but_coded_only_where_verified(cognito_idp, auth_enabled):
    pid = cognito_idp.create_user_pool(PoolName=f"noauto-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    try:
        old, new = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("old", "new"))
        cognito_idp.admin_create_user(UserPoolId=pid, Username="noauto", MessageAction="SUPPRESS", UserAttributes=[
            {"Name": "email", "Value": old}, {"Name": "email_verified", "Value": "true"}])
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="noauto", Password="Probe-Passw0rd!", Permanent=True)
        token = _sign_in_as(cognito_idp, cid, "noauto")
        sent = cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": new}])
        assert "CodeDeliveryDetailsList" not in sent
        assert _messages_to(new) == []
        assert _attrs_of(cognito_idp, token)["email_verified"] == "false"
        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": new}])
        assert _messages_to(new) == []
        cognito_idp.get_user_attribute_verification_code(AccessToken=token, AttributeName="email")
        assert len(_messages_to(new, "CognitoVerificationMessage")) == 1
        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": old}])
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
            assert exc.value.response["Error"]["Code"] == "ExpiredCodeException", "a change drops the code"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_changing_to_another_users_email_is_refused(cognito_idp):
    pid, cid = _verifying_pool(cognito_idp)
    try:
        taken, mine = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("taken", "mine"))
        _verifying_user(cognito_idp, pid, cid, taken, verified="true")
        token = _verifying_user(cognito_idp, pid, cid, mine, verified="true")
        for call, kwargs in ((cognito_idp.update_user_attributes, {"AccessToken": token}),
                             (cognito_idp.admin_update_user_attributes, {"UserPoolId": pid, "Username": mine})):
            with pytest.raises(ClientError) as exc:
                call(UserAttributes=[{"Name": "email", "Value": taken}], **kwargs)
            assert exc.value.response["Error"] == {
                **exc.value.response["Error"], "Code": "AliasExistsException",
                "Message": "An account with the given email already exists."}
        assert _attrs_of(cognito_idp, token)["email"] == mine
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_a_pending_email_change_outlives_a_change_back_and_an_admin_update(cognito_idp, auth_enabled):
    pid, cid = _verifying_pool(
        cognito_idp, UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": ["email"]})
    try:
        old, new, newer, admin = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("old", "new", "newer", "admin"))
        token = _verifying_user(cognito_idp, pid, cid, old, verified="true")

        def email():
            got = _attrs_of(cognito_idp, token)
            return got["email"], got.get("email_verified")

        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[
            {"Name": "email", "Value": new}, {"Name": "name", "Value": "Bee"}])
        assert _attrs_of(cognito_idp, token)["name"] == "Bee"
        assert cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": old}]) == {
            "ResponseMetadata": ANY}
        assert _messages_to(old) == []
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        assert email() == (new, "true"), "the change back left the change pending"

        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": newer}])
        cognito_idp.get_user_attribute_verification_code(AccessToken=token, AttributeName="email")
        assert len(_messages_to(new, "CognitoVerificationMessage")) == 2
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        assert email() == (new, "true"), "a code for the current address verifies it"
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
            assert exc.value.response["Error"]["Code"] == "ExpiredCodeException", "it replaced the pending address's code"

        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": newer}])
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username=new, UserAttributes=[
            {"Name": "email", "Value": admin}, {"Name": "email_verified", "Value": "true"}])
        assert email() == (admin, "true")
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        assert email() == (newer, "true"), "the admin's update left the change pending"

        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username=newer, UserAttributes=[
            {"Name": "email", "Value": admin}, {"Name": "email_verified", "Value": "false"}])
        assert email() == (newer, "false")
        assert len(_messages_to(admin, "CognitoVerificationMessage")) == 1
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_verifying_a_pending_address_another_user_took_is_refused_and_keeps_the_code(cognito_idp, auth_enabled):
    pid, cid = _verifying_pool(
        cognito_idp, UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": ["email"]})
    try:
        taken, mine = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("taken", "mine"))
        _verifying_user(cognito_idp, pid, cid, taken, verified="true")
        token = _verifying_user(cognito_idp, pid, cid, mine, verified="true")
        sent = cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": taken}])
        assert [d["AttributeName"] for d in sent["CodeDeliveryDetailsList"]] == ["email"]
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="000000")
            assert exc.value.response["Error"]["Code"] == "CodeMismatchException", "the code is checked before the address"
        for _ in range(2):
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
            assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                "AliasExistsException", "An account with the given email already exists.")
        assert _attrs_of(cognito_idp, token)["email"] == mine
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


_SMS = {"SnsCallerArn": "arn:aws:iam::000000000000:role/sms", "ExternalId": "sms"}


def _plain_pool_user(cognito_idp, attrs, **pool_kwargs):
    pid = cognito_idp.create_user_pool(PoolName=f"attr-{_uuid_mod.uuid4().hex[:8]}", **pool_kwargs)["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="someone", MessageAction="SUPPRESS",
                                  UserAttributes=[{"Name": k, "Value": v} for k, v in attrs.items()])
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="someone", Password="Probe-Passw0rd!", Permanent=True)
    return pid, _sign_in_as(cognito_idp, cid, "someone")


@pytest.mark.auth_contract
def test_a_first_email_in_a_keep_pool_waits_for_its_code_even_once_the_setting_goes(cognito_idp, auth_enabled):
    pid, token = _plain_pool_user(cognito_idp, {}, AutoVerifiedAttributes=["email"],
                                  UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": ["email"]})
    try:
        email = f"first-{_uuid_mod.uuid4().hex[:8]}@example.com"
        sent = cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": email}])
        assert sent["CodeDeliveryDetailsList"] == [{"Destination": "f***@e***", "DeliveryMedium": "EMAIL", "AttributeName": "email"}]
        assert "email" not in _attrs_of(cognito_idp, token)
        with pytest.raises(ClientError) as exc:
            cognito_idp.get_user_attribute_verification_code(AccessToken=token, AttributeName="email")
        assert exc.value.response["Error"]["Message"] == "User does not have a valid registered email"
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="000000")
            assert exc.value.response["Error"]["Code"] == "CodeMismatchException"
        cognito_idp.update_user_pool(UserPoolId=pid, AutoVerifiedAttributes=["email"],
                                     UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": []})
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="email", Code="123456")
        got = _attrs_of(cognito_idp, token)
        assert (got["email"], got["email_verified"]) == (email, "true")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


@pytest.mark.auth_contract
def test_phone_numbers_get_codes_in_a_pool_with_sms(cognito_idp, auth_enabled):
    pid, token = _plain_pool_user(cognito_idp, {"phone_number": "+447700900301"},
                                  AutoVerifiedAttributes=["email"], SmsConfiguration=_SMS)
    try:
        assert cognito_idp.get_user_attribute_verification_code(AccessToken=token, AttributeName="phone_number")[
            "CodeDeliveryDetails"] == {"Destination": "+********0301", "DeliveryMedium": "SMS", "AttributeName": "phone_number"}
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="phone_number", Code="123456")
        assert _attrs_of(cognito_idp, token)["phone_number_verified"] == "true"
        if auth_enabled:
            with pytest.raises(ClientError) as exc:
                cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="phone_number", Code="000000")
            assert exc.value.response["Error"]["Code"] == "ExpiredCodeException"
        assert cognito_idp.update_user_attributes(
            AccessToken=token, UserAttributes=[{"Name": "phone_number", "Value": "+447700900302"}]) == {"ResponseMetadata": ANY}
        assert _attrs_of(cognito_idp, token)["phone_number_verified"] == "false"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_a_phone_number_change_kept_pending_until_verified(cognito_idp):
    pid, token = _plain_pool_user(
        cognito_idp, {"phone_number": "+447700900203", "phone_number_verified": "true"},
        AutoVerifiedAttributes=["phone_number", "email"], SmsConfiguration=_SMS,
        UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": ["phone_number"]})
    try:
        def phone():
            got = _attrs_of(cognito_idp, token)
            return got["phone_number"], got["phone_number_verified"]

        sent = cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "phone_number", "Value": "+447700900204"}])
        assert sent["CodeDeliveryDetailsList"] == [
            {"Destination": "+********0204", "DeliveryMedium": "SMS", "AttributeName": "phone_number"}]
        assert phone() == ("+447700900203", "true")
        assert "CodeDeliveryDetailsList" not in cognito_idp.update_user_attributes(
            AccessToken=token, UserAttributes=[{"Name": "phone_number", "Value": "+447700900203"}])
        cognito_idp.verify_user_attribute(AccessToken=token, AttributeName="phone_number", Code="123456")
        assert phone() == ("+447700900204", "true")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_a_phone_number_or_a_differently_cased_email_another_user_signs_in_with_is_refused(cognito_idp):
    pids = []
    try:
        for kwargs, attribute, mine, theirs in (
            ({"UsernameAttributes": ["phone_number"], "AutoVerifiedAttributes": ["phone_number"], "SmsConfiguration": _SMS},
             "phone_number", "+447700900402", "+447700900401"),
            ({"UsernameAttributes": ["email"], "UsernameConfiguration": {"CaseSensitive": False}, "AutoVerifiedAttributes": ["email"]},
             "email", "mine@example.com", "THEIRS@example.com"),
        ):
            pid = cognito_idp.create_user_pool(PoolName=f"alias-{_uuid_mod.uuid4().hex[:8]}", **kwargs)["UserPool"]["Id"]
            pids.append(pid)
            cid = cognito_idp.create_user_pool_client(
                UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
            for value in (theirs.lower(), mine):
                cognito_idp.admin_create_user(UserPoolId=pid, Username=value, MessageAction="SUPPRESS", UserAttributes=[
                    {"Name": attribute, "Value": value}, {"Name": f"{attribute}_verified", "Value": "true"}])
                cognito_idp.admin_set_user_password(UserPoolId=pid, Username=value, Password="Probe-Passw0rd!", Permanent=True)
            token = _sign_in_as(cognito_idp, cid, mine)
            for call, kwargs_ in ((cognito_idp.update_user_attributes, {"AccessToken": token}),
                                  (cognito_idp.admin_update_user_attributes, {"UserPoolId": pid, "Username": mine})):
                with pytest.raises(ClientError) as exc:
                    call(UserAttributes=[{"Name": attribute, "Value": theirs}], **kwargs_)
                assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                    "AliasExistsException", f"An account with the given {attribute} already exists.")
    finally:
        for pid in pids:
            cognito_idp.delete_user_pool(UserPoolId=pid)


def test_an_email_alias_moves_to_the_user_who_verifies_it(cognito_idp):
    pid = cognito_idp.create_user_pool(
        PoolName=f"alias-{_uuid_mod.uuid4().hex[:8]}", AliasAttributes=["email"], AutoVerifiedAttributes=["email"])["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    try:
        shared = f"shared-{_uuid_mod.uuid4().hex[:8]}@example.com"

        def user(name, email, verified):
            attrs = [{"Name": "email", "Value": email}] + ([{"Name": "email_verified", "Value": "true"}] if verified else [])
            cognito_idp.admin_create_user(UserPoolId=pid, Username=name, MessageAction="SUPPRESS", UserAttributes=attrs)
            cognito_idp.admin_set_user_password(UserPoolId=pid, Username=name, Password="Probe-Passw0rd!", Permanent=True)
            return _sign_in_as(cognito_idp, cid, name)

        def attrs(name):
            got = {a["Name"]: a["Value"] for a in cognito_idp.admin_get_user(UserPoolId=pid, Username=name)["UserAttributes"]}
            return got["email"], got.get("email_verified")

        user("first", shared, verified=False)
        second = user("second", f"second-{shared}", verified=True)
        cognito_idp.update_user_attributes(AccessToken=second, UserAttributes=[{"Name": "email", "Value": shared}])
        assert attrs("second") == (shared, "false")
        cognito_idp.verify_user_attribute(AccessToken=second, AttributeName="email", Code="123456")
        assert (attrs("first"), attrs("second")) == ((shared, None), (shared, "true"))

        third = user("third", f"third-{shared}", verified=True)
        assert "CodeDeliveryDetailsList" in cognito_idp.update_user_attributes(
            AccessToken=third, UserAttributes=[{"Name": "email", "Value": shared}])
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username="third", UserAttributes=[
            {"Name": "email", "Value": shared}, {"Name": "email_verified", "Value": "true"}])
        assert (attrs("second"), attrs("third")) == ((shared, "false"), (shared, "true"))
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_an_admin_may_mark_an_email_verified_in_any_case(cognito_idp):
    pid, cid = _verifying_pool(cognito_idp)
    try:
        old, new = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("old", "new"))
        token = _verifying_user(cognito_idp, pid, cid, old, verified="true")
        cognito_idp.admin_update_user_attributes(UserPoolId=pid, Username=old, UserAttributes=[
            {"Name": "email", "Value": new}, {"Name": "email_verified", "Value": "True"}])
        assert _messages_to(new) == []
        assert {k: v for k, v in _attrs_of(cognito_idp, token).items() if k.startswith("email")} == {
            "email": new, "email_verified": "True"}
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_attributes_kept_until_verified_must_be_auto_verified(cognito_idp):
    message = "All attributes in AttributesRequireVerificationBeforeUpdate must exist in AutoVerifiedAttributes"
    for kwargs in ({}, {"AutoVerifiedAttributes": ["email"]}):
        kept = ["email"] if not kwargs else ["phone_number"]
        with pytest.raises(ClientError) as exc:
            cognito_idp.create_user_pool(PoolName=f"keep-{_uuid_mod.uuid4().hex[:8]}", **kwargs,
                                         UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": kept})
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == ("InvalidParameterException", message)
    plain = cognito_idp.create_user_pool(PoolName=f"keep-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    verifying = cognito_idp.create_user_pool(PoolName=f"keep-{_uuid_mod.uuid4().hex[:8]}", AutoVerifiedAttributes=["email"],
                                             UserAttributeUpdateSettings={"AttributesRequireVerificationBeforeUpdate": ["email"]})["UserPool"]["Id"]
    try:
        for update in (
            {"UserPoolId": plain, "UserAttributeUpdateSettings": {"AttributesRequireVerificationBeforeUpdate": ["email"]}},
            {"UserPoolId": verifying, "UserAttributeUpdateSettings": {"AttributesRequireVerificationBeforeUpdate": ["email"]}},
            {"UserPoolId": verifying, "AutoVerifiedAttributes": []},
        ):
            with pytest.raises(ClientError) as exc:
                cognito_idp.update_user_pool(**update)
            assert exc.value.response["Error"]["Message"] == message
    finally:
        cognito_idp.delete_user_pool(UserPoolId=plain)
        cognito_idp.delete_user_pool(UserPoolId=verifying)


def test_a_link_verification_pool_sends_a_code_for_a_changed_email(cognito_idp):
    pid, cid = _verifying_pool(cognito_idp, VerificationMessageTemplate={"DefaultEmailOption": "CONFIRM_WITH_LINK"})
    try:
        old, new = (f"{n}-{_uuid_mod.uuid4().hex[:8]}@example.com" for n in ("old", "new"))
        token = _verifying_user(cognito_idp, pid, cid, old, verified="true")
        cognito_idp.update_user_attributes(AccessToken=token, UserAttributes=[{"Name": "email", "Value": new}])
        (message,) = _messages_to(new, "CognitoVerificationMessage")
        assert "123456" in (message["BodyText"] or message["BodyHtml"])
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
# Hosted UI forgot password and MFA (pages and answers as AWS's classic hosted
# UI gave them in eu-west-2, 2026-11-04)
# ---------------------------------------------------------------------------

def _hosted_oauth(client_id):
    return {"client_id": client_id, "redirect_uri": "http://localhost:3000/callback", "scope": "openid",
            "state": "st", "response_type": "code"}


def _hidden(html, name):
    import re
    match = re.search(rf'name="{name}" value="([^"]*)"', html)
    return match.group(1) if match else None


def _hosted_sign_in(client_id, password="TestPass1!", username="testuser"):
    return _post_form(f"{ENDPOINT}/login", {**_hosted_oauth(client_id), "username": username, "password": password},
                      follow_redirects=False)


def _hosted_mfa(mfa_token, client_id, **fields):
    return _post_form(f"{ENDPOINT}/login", {**_hosted_oauth(client_id), "mfa_token": mfa_token, **fields},
                      follow_redirects=False)


def _hosted_email_pool(cognito_idp, prevent_user_existence_errors="LEGACY"):
    pool_id = cognito_idp.create_user_pool(PoolName="HostedEmailPool", UsernameAttributes=["email"])["UserPool"]["Id"]
    client_id = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName="hosted", GenerateSecret=False, AllowedOAuthFlows=["code"],
        AllowedOAuthScopes=["openid", "email"], AllowedOAuthFlowsUserPoolClient=True,
        CallbackURLs=["http://localhost:3000/callback"], ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"],
        PreventUserExistenceErrors=prevent_user_existence_errors)["UserPoolClient"]["ClientId"]
    return pool_id, client_id


def _hosted_user(cognito_idp, pool_id, username, attributes, permanent=True):
    cognito_idp.admin_create_user(UserPoolId=pool_id, Username=username, MessageAction="SUPPRESS",
                                  TemporaryPassword="TempPass1!", UserAttributes=attributes)
    if permanent:
        cognito_idp.admin_set_user_password(UserPoolId=pool_id, Username=username, Password="TestPass1!", Permanent=True)


def _hosted_forgot(client_id, username):
    return _post_form(f"{ENDPOINT}/login", {**_hosted_oauth(client_id), "step": "forgot_password", "username": username})


def _hosted_confirm(client_id, username, code, password, confirm=None, destination="t****@e****", medium="EMAIL"):
    return _post_form(f"{ENDPOINT}/login", {
        **_hosted_oauth(client_id), "step": "confirm_forgot_password", "username": username, "code": code,
        "destination": destination, "deliveryMedium": medium, "password": password,
        "confirmPassword": password if confirm is None else confirm}, follow_redirects=False)


def test_hosted_ui_forgot_password(cognito_idp):
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    cid = client["ClientId"]
    oauth = _hosted_oauth(cid)
    try:
        status, _h, body = _get(f"{ENDPOINT}/oauth2/authorize?{_urlencode(oauth)}")
        assert "/forgotPassword?" in body.decode() and "Forgot your password?" in body.decode()
        status, _h, body = _get(f"{ENDPOINT}/forgotPassword?{_urlencode(oauth)}")
        page = body.decode()
        assert status == 200 and "Reset my password" in page
        assert "Enter your Username below and we will send a message to reset your password" in page

        status, _h, body = _hosted_forgot(cid, "nobody")
        assert "Could not reset password for the account, please contact support or try again" in body.decode()

        status, _h, body = _hosted_forgot(cid, "testuser")
        page = body.decode()
        destination = _hidden(page, "destination")
        assert destination.startswith("t*") and "@e*" in destination and _hidden(page, "deliveryMedium") == "EMAIL"
        assert f"We have sent a password reset code by email to {destination}. Enter it below to reset your password." in page
        assert 'type="password" id="code" name="code"' in page

        status, _h, body = _hosted_confirm(cid, "testuser", "654321", "NewPass1!", "Other1!aa", destination)
        page = body.decode()
        assert "Password does not match the confirm password." in page
        assert f"We have sent a password reset code by {destination} to EMAIL." in page
        assert (_hidden(page, "destination"), _hidden(page, "deliveryMedium")) == ("EMAIL", destination)
        for password, reason in (("Ab1!", "Password not long enough"),
                                 ("newpassw0rd!longenough", "Password must have uppercase characters")):
            status, _h, body = _hosted_confirm(cid, "testuser", "654321", password, destination=destination)
            page = body.decode()
            assert f"Password does not conform to policy: {reason}" in page
            assert f"We have sent a password reset code by email to {destination}." in page
        status, headers, _body = _hosted_confirm(cid, "testuser", "654321", "NewPass1!", destination=destination)
        assert status == 302 and headers["location"].startswith("/oauth2/authorize?client_id=")
        status, headers, _body = _hosted_sign_in(cid, "NewPass1!")
        assert status == 302 and "code=" in headers["location"]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_forgot_password_refuses_users_it_cannot_reset(cognito_idp):
    tag = _uuid_mod.uuid4().hex[:8]
    pool_id, cid = _hosted_email_pool(cognito_idp)
    username_pool_id, username_client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    refused = "Could not reset password for the account, please contact support or try again"
    try:
        disabled, force, unverified = (f"{tag}-{n}@example.com" for n in ("disabled", "force", "unverified"))
        for email in (disabled, force):
            _hosted_user(cognito_idp, pool_id, email, [{"Name": "email", "Value": email},
                                                        {"Name": "email_verified", "Value": "true"}],
                         permanent=email != force)
        _hosted_user(cognito_idp, pool_id, unverified, [{"Name": "email", "Value": unverified}])
        cognito_idp.admin_disable_user(UserPoolId=pool_id, Username=disabled)
        for email in (disabled, force, unverified, f"{tag}-unknown@example.com"):
            status, _h, body = _hosted_forgot(cid, email)
            page = body.decode()
            assert status == 200 and refused in page
            assert "Enter your Email below and we will send a message to reset your password" in page
            assert _messages_to(email, "CognitoVerificationMessage") == []

        _hosted_user(cognito_idp, username_pool_id, "noemail", [])
        status, _h, body = _hosted_forgot(username_client["ClientId"], "noemail")
        assert refused in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)
        cognito_idp.delete_user_pool(UserPoolId=username_pool_id)


def test_hosted_ui_forgot_password_hides_unknown_users_where_the_client_asks(cognito_idp):
    tag = _uuid_mod.uuid4().hex[:8]
    pool_id, cid = _hosted_email_pool(cognito_idp, "ENABLED")
    known, unknown = f"m{tag}-known@example.com", f"m{tag}-unknown@example.com"
    try:
        _hosted_user(cognito_idp, pool_id, known, [{"Name": "email", "Value": known},
                                                   {"Name": "email_verified", "Value": "true"}])
        for email in (unknown, known):
            status, _h, body = _hosted_forgot(cid, email)
            page = body.decode()
            destination = _hidden(page, "destination")
            assert destination.startswith("m*") and "@e*" in destination and _hidden(page, "deliveryMedium") == "EMAIL"
            assert f"We have sent a password reset code by email to {destination}." in page
        assert _messages_to(unknown, "CognitoVerificationMessage") == []
        assert len(_messages_to(known, "CognitoVerificationMessage")) == 1
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


@pytest.mark.auth_contract
def test_hosted_ui_forgot_password_checks_the_code_under_auth(auth_enabled, cognito_idp):
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    cid = client["ClientId"]
    invalid = "Invalid verification code provided, please try again."
    try:
        _hosted_user(cognito_idp, pool_id, "never-asked", [{"Name": "email", "Value": "never@example.com"},
                                                           {"Name": "email_verified", "Value": "true"}])
        _hosted_forgot(cid, "testuser")
        status, _h, body = _hosted_confirm(cid, "testuser", "000000", "NewPass1!", "Other1!aa")
        assert "Password does not match the confirm password." in body.decode()
        status, _h, body = _hosted_confirm(cid, "testuser", "000000", "short")
        assert (invalid if auth_enabled else "Password does not conform to policy: Password not long enough") \
            in body.decode()
        status, headers, body = _hosted_confirm(cid, "testuser", "000000", "NewPass1!")
        if auth_enabled:
            assert status == 200 and invalid in body.decode()
            assert "We have sent a password reset code by email to " in body.decode()
            status, headers, _body = _hosted_confirm(cid, "testuser", "654321", "NewPass1!")
        assert status == 302 and headers["location"].startswith("/oauth2/authorize?")
        status, headers, body = _hosted_confirm(cid, "never-asked", "654321", "NewPass1!")
        if auth_enabled:
            assert status == 200 and invalid in body.decode()
        else:
            assert status == 302
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_forgot_password_page_refuses_a_bad_request(cognito_idp):
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    oauth = _hosted_oauth(client["ClientId"])
    try:
        for params, error in (({"redirect_uri": "https://evil.example.net/cb"}, "redirect_mismatch"),
                              ({"response_type": "token"}, "unauthorized_client")):
            status, headers, body = _get(f"{ENDPOINT}/forgotPassword?{_urlencode({**oauth, **params})}")
            assert status == 400 and headers["content-type"].startswith("text/html")
            assert "An error was encountered with the requested page." in body.decode() and error in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def _enrol_totp_by_api(cognito_idp, client_id, username="testuser"):
    token = cognito_idp.initiate_auth(ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
        "USERNAME": username, "PASSWORD": "TestPass1!"})["AuthenticationResult"]["AccessToken"]
    secret = cognito_idp.associate_software_token(AccessToken=token)["SecretCode"]
    cognito_idp.verify_software_token(AccessToken=token, UserCode=_totp_code(secret))
    cognito_idp.set_user_mfa_preference(AccessToken=token, SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})
    return secret


def _totp_pool(cognito_idp, mfa="OPTIONAL"):
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False, mfa_configuration="OPTIONAL")
    cognito_idp.set_user_pool_mfa_config(UserPoolId=pool_id, MfaConfiguration=mfa,
                                         SoftwareTokenMfaConfiguration={"Enabled": True})
    return pool_id, client["ClientId"]


def test_hosted_ui_asks_an_enrolled_user_for_their_totp_code(cognito_idp):
    pool_id, cid = _totp_pool(cognito_idp)
    try:
        secret = _enrol_totp_by_api(cognito_idp, cid)
        status, _h, body = _hosted_sign_in(cid)
        page = body.decode()
        assert status == 200 and "Please enter the code from your passcode app." in page
        mfa_token = _hidden(page, "mfa_token")
        for fields in ({}, {"authentication_code": ""}):
            status, _h, body = _hosted_mfa(mfa_token, cid, **fields)
            assert "Missing required parameter SOFTWARE_TOKEN_MFA_CODE" in body.decode()
        status, _h, body = _hosted_mfa(mfa_token, cid, authentication_code="000000")
        assert "The code entered is invalid, please try again." in body.decode()
        code = _totp_code(secret)
        status, headers, _body = _hosted_mfa(mfa_token, cid, authentication_code=code)
        assert status == 302 and "code=" in headers["location"]

        status, _h, body = _hosted_sign_in(cid)
        status, _h, body = _hosted_mfa(_hidden(body.decode(), "mfa_token"), cid, authentication_code=code)
        assert status == 200 and "Your software token has already been used once." in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_locks_the_totp_challenge_after_five_wrong_codes(cognito_idp):
    pool_id, cid = _totp_pool(cognito_idp)
    try:
        secret = _enrol_totp_by_api(cognito_idp, cid)
        status, _h, body = _hosted_sign_in(cid)
        mfa_token = _hidden(body.decode(), "mfa_token")
        locked = "Too many invalid credentials attempts. User temporarily locked. Please try again after few seconds."
        for attempt in range(6):
            status, _h, body = _hosted_mfa(mfa_token, cid, authentication_code="000000")
            assert (locked if attempt == 5 else "The code entered is invalid, please try again.") in body.decode()
        status, _h, body = _hosted_mfa(mfa_token, cid, authentication_code=_totp_code(secret))
        assert status == 200 and locked in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_refuses_a_user_disabled_during_the_totp_challenge(cognito_idp):
    pool_id, cid = _totp_pool(cognito_idp)
    try:
        secret = _enrol_totp_by_api(cognito_idp, cid)
        status, _h, body = _hosted_sign_in(cid)
        mfa_token = _hidden(body.decode(), "mfa_token")
        cognito_idp.admin_disable_user(UserPoolId=pool_id, Username="testuser")
        status, _h, body = _hosted_mfa(mfa_token, cid, authentication_code=_totp_code(secret))
        assert status == 200 and "User is disabled." in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_mfa_session_lasts_the_clients_auth_session_validity(monkeypatch):
    from types import SimpleNamespace

    mod, call = _idp_in_process(monkeypatch, auth=False)
    monkeypatch.setattr(mod, "_pending_hosted_mfa", {})
    pid = call("CreateUserPool", PoolName="HostedMfaSessionPool", MfaConfiguration="OPTIONAL")["UserPool"]["Id"]
    call("SetUserPoolMfaConfig", UserPoolId=pid, MfaConfiguration="OPTIONAL",
         SoftwareTokenMfaConfiguration={"Enabled": True})
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="hosted", AllowedOAuthFlows=["code"],
               AllowedOAuthScopes=["openid"], AllowedOAuthFlowsUserPoolClient=True, AuthSessionValidity=4,
               CallbackURLs=["http://localhost:3000/callback"],
               ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    call("AdminCreateUser", UserPoolId=pid, Username="tim", MessageAction="SUPPRESS")
    call("AdminSetUserPassword", UserPoolId=pid, Username="tim", Password="TestPass1!", Permanent=True)
    token = call("InitiateAuth", ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                 AuthParameters={"USERNAME": "tim", "PASSWORD": "TestPass1!"})["AuthenticationResult"]["AccessToken"]
    secret = call("AssociateSoftwareToken", AccessToken=token)["SecretCode"]
    call("VerifySoftwareToken", AccessToken=token, UserCode=mod._totp_code(secret))
    call("AdminSetUserMFAPreference", UserPoolId=pid, Username="tim",
         SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})

    oauth = _hosted_oauth(cid)

    def submit(**form):
        return mod.handle_login_submit("POST", "/login", {}, _urlencode({**oauth, **form}).encode(), {})

    now = [time.time()]
    monkeypatch.setattr(mod, "time", SimpleNamespace(time=lambda: now[0]))
    _status, _h, body = submit(username="tim", password="TestPass1!")
    mfa_token = _hidden(body.decode(), "mfa_token")
    now[0] += 239
    _status, _h, body = submit(mfa_token=mfa_token, authentication_code="000000")
    assert "The code entered is invalid, please try again." in body.decode()
    now[0] += 2
    status, headers, _body = submit(mfa_token=mfa_token, authentication_code="000000")
    assert status == 302 and headers["Location"] == f"/oauth2/authorize?{_urlencode(oauth)}"
    status, headers, _body = submit(mfa_token="never-issued", authentication_code="000000")
    assert status == 302 and headers["Location"] == f"/oauth2/authorize?{_urlencode(oauth)}"


def test_hosted_ui_sends_sms_users_the_sms_code_page(cognito_idp):
    sms = {"SmsConfiguration": {"SnsCallerArn": "arn:aws:iam::000000000000:role/sms", "ExternalId": "x"}}
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False, mfa_configuration="OPTIONAL")
    cid = client["ClientId"]
    try:
        cognito_idp.set_user_pool_mfa_config(UserPoolId=pool_id, MfaConfiguration="ON", SmsMfaConfiguration=sms,
                                             SoftwareTokenMfaConfiguration={"Enabled": False})
        cognito_idp.admin_update_user_attributes(UserPoolId=pool_id, Username="testuser", UserAttributes=[
            {"Name": "phone_number", "Value": "+447700900100"}])
        status, _h, body = _hosted_sign_in(cid)
        page = body.decode()
        assert status == 200 and "Enter the code that was sent by sms to +********0100." in page
        assert "Set up authenticator app MFA" not in page
        status, headers, _body = _hosted_mfa(_hidden(page, "mfa_token"), cid, authentication_code="123456")
        assert status == 302 and "code=" in headers["location"]

        cognito_idp.set_user_pool_mfa_config(UserPoolId=pool_id, MfaConfiguration="ON", SmsMfaConfiguration=sms,
                                             SoftwareTokenMfaConfiguration={"Enabled": True})
        cognito_idp.admin_set_user_mfa_preference(UserPoolId=pool_id, Username="testuser",
                                                  SMSMfaSettings={"Enabled": True, "PreferredMfa": True})
        status, _h, body = _hosted_sign_in(cid)
        assert "Enter the code that was sent by sms to +********0100." in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def _enrol_on_the_hosted_page(cid, username, device_name=""):
    import re
    status, _h, body = _hosted_sign_in(cid, username=username)
    page = body.decode()
    secret = re.search(r'id="secretKey"[^>]*>([^<]+)<', page).group(1)
    status, headers, _body = _hosted_mfa(_hidden(page, "mfa_token"), cid, userCode=_totp_code(secret),
                                         friendlyDeviceName=device_name)
    assert status == 302 and "code=" in headers["location"]


def test_hosted_ui_enrols_totp_where_the_pool_requires_mfa(cognito_idp):
    import re
    pool_id, cid = _totp_pool(cognito_idp, mfa="ON")
    try:
        status, _h, body = _hosted_sign_in(cid)
        page = body.decode()
        visible = [t.strip() for t in re.sub(r"<(script|style)[^>]*>.*?</\1>", "", page, flags=re.S).split("<")
                   if ">" in t and t.split(">", 1)[1].strip()]
        texts = [t.split(">", 1)[1].strip() for t in visible]
        secret = re.search(r'id="secretKey"[^>]*>([^<]+)<', page).group(1)
        assert texts[texts.index("1"):] == [
            "1", "Install an authenticator app on your mobile device.", "2",
            "Scan this QR code with your authenticator app. Alternatively, you can manually enter a secret key in your authenticator app.",
            "Show secret key", "Hide secret key", "Secret key", secret, "3", "Enter a code from your authenticator app",
            "Enter a friendly device name - optional", "Sign in", "Back", "Powered by ministack"]
        assert re.fullmatch(r"[A-Z2-7]{52}", secret)
        mfa_token = _hidden(page, "mfa_token")
        status, _h, body = _hosted_mfa(mfa_token, cid, userCode="000000")
        assert "Invalid or expired code entered. Try again." in body.decode()
        status, headers, _body = _hosted_mfa(mfa_token, cid, userCode=_totp_code(secret), friendlyDeviceName="probe-device")
        assert status == 302 and "code=" in headers["location"]
        user = cognito_idp.admin_get_user(UserPoolId=pool_id, Username="testuser")
        assert not user.get("UserMFASettingList") and not user.get("PreferredMfaSetting")
        status, _h, body = _hosted_sign_in(cid)
        assert "Please enter the code from probe-device." in body.decode()

        _hosted_user(cognito_idp, pool_id, "nameless", [])
        _enrol_on_the_hosted_page(cid, "nameless")
        status, _h, body = _hosted_sign_in(cid, username="nameless")
        assert "Please enter the code from your passcode app." in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_asks_for_a_new_password_before_totp_enrolment(cognito_idp):
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False, force_change_password=True,
                                            mfa_configuration="OPTIONAL")
    cid = client["ClientId"]
    try:
        cognito_idp.set_user_pool_mfa_config(UserPoolId=pool_id, MfaConfiguration="ON",
                                             SoftwareTokenMfaConfiguration={"Enabled": True})
        status, _h, body = _hosted_sign_in(cid, "TempPass1!")
        np_token = _extract_np_token(body.decode())
        status, _h, body = _post_form(f"{ENDPOINT}/login", {"np_token": np_token, "new_password": "NewPass1!",
                                                            "confirm_password": "NewPass1!"})
        assert status == 200 and "Set up authenticator app MFA" in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_mfa_lockout_is_per_user_not_per_session(cognito_idp):
    """AWS locks the user, not the sign-in: a fresh sign-in after five wrong codes is still locked."""
    pool_id, cid = _totp_pool(cognito_idp)
    try:
        secret = _enrol_totp_by_api(cognito_idp, cid)
        status, _h, body = _hosted_sign_in(cid)
        mfa_token = _hidden(body.decode(), "mfa_token")
        for _ in range(5):
            _hosted_mfa(mfa_token, cid, authentication_code="000000")
        status, _h, body = _hosted_sign_in(cid)
        status, _h, body = _hosted_mfa(_hidden(body.decode(), "mfa_token"), cid, authentication_code=_totp_code(secret))
        assert status == 200 and "User temporarily locked." in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_hosted_ui_refuses_required_mfa_without_a_usable_factor(cognito_idp):
    """MFA required, TOTP off and no SMS: AWS refuses the sign-in instead of letting the user in."""
    pool_id, client = _setup_pool_with_user(cognito_idp, generate_secret=False, mfa_configuration="OPTIONAL")
    cid = client["ClientId"]
    try:
        cognito_idp.set_user_pool_mfa_config(UserPoolId=pool_id, MfaConfiguration="ON",
                                             SoftwareTokenMfaConfiguration={"Enabled": False})
        for attributes in ([], [{"Name": "phone_number", "Value": "+447700900100"}]):
            if attributes:
                cognito_idp.admin_update_user_attributes(UserPoolId=pool_id, Username="testuser",
                                                         UserAttributes=attributes)
            status, headers, _body = _hosted_sign_in(cid)
            assert status == 400 and "code=" not in headers.get("location", "")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_totp_enrolled_on_the_hosted_page_is_asked_for_by_the_api(cognito_idp):
    pool_id, cid = _totp_pool(cognito_idp, mfa="ON")
    try:
        _enrol_on_the_hosted_page(cid, "testuser")
        resp = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                         AuthParameters={"USERNAME": "testuser", "PASSWORD": "TestPass1!"})
        assert resp.get("ChallengeName") == "SOFTWARE_TOKEN_MFA" and "AuthenticationResult" not in resp
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_software_token_mfa_answer_from_a_user_who_never_enrolled_is_refused(cognito_idp):
    pool_id, cid = _totp_pool(cognito_idp, mfa="ON")
    try:
        assert cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
            "USERNAME": "testuser", "PASSWORD": "TestPass1!"})["ChallengeName"] == "MFA_SETUP"
        with pytest.raises(ClientError) as exc:
            cognito_idp.respond_to_auth_challenge(ClientId=cid, ChallengeName="SOFTWARE_TOKEN_MFA", ChallengeResponses={
                "USERNAME": "testuser", "SOFTWARE_TOKEN_MFA_CODE": "123456"})
        assert exc.value.response["Error"]["Code"] == "CodeMismatchException"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def _postauth_pool(cognito_idp, lam, name: str, handler: str | None, temporary: bool = False):
    if handler is None:
        fn_arn = f"arn:aws:lambda:us-east-1:000000000000:function:{name}-missing"
    else:
        fn_arn = _pretoken_lambda(lam, name, handler)
    pid = cognito_idp.create_user_pool(
        PoolName=name, LambdaConfig={"PostAuthentication": fn_arn})["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="u", TemporaryPassword="Temp1234!",
                                  MessageAction="SUPPRESS")
    if not temporary:
        cognito_idp.admin_set_user_password(UserPoolId=pid, Username="u", Password="Pwd1234!", Permanent=True)
    return pid, cid


_POSTAUTH_ECHO = "import json\ndef handler(event, ctx):\n    raise RuntimeError(json.dumps(event))\n"


def _postauth_event(exc):
    message = exc.value.response["Error"]["Message"]
    assert exc.value.response["Error"]["Code"] == "UserLambdaValidationException"
    assert message.startswith("PostAuthentication failed with error ") and message.endswith(".")
    return json.loads(message[len("PostAuthentication failed with error "):-1])


def test_cognito_postauth_runs_on_initiate_auth_without_client_metadata(cognito_idp, lam):
    """PostAuthentication runs after a password sign-in; InitiateAuth's ClientMetadata is not passed to it."""
    pid, cid = _postauth_pool(cognito_idp, lam, "ministack-postauth-initiate", _POSTAUTH_ECHO)
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                  AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"},
                                  ClientMetadata={"k": "v"})
    event = _postauth_event(exc)
    assert event["triggerSource"] == "PostAuthentication_Authentication"
    assert event["userPoolId"] == pid and event["userName"] == "u"
    assert event["callerContext"]["clientId"] == cid
    assert event["response"] == {}
    assert "clientMetadata" not in event["request"]
    assert event["request"]["newDeviceUsed"] is False
    assert event["request"]["userAttributes"]["cognito:user_status"] == "CONFIRMED"


def test_cognito_postauth_runs_before_new_password_required(cognito_idp, lam):
    """A temporary-password sign-in invokes PostAuthentication before AWS answers NEW_PASSWORD_REQUIRED."""
    _, cid = _postauth_pool(cognito_idp, lam, "ministack-postauth-temp", _POSTAUTH_ECHO, temporary=True)
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                  AuthParameters={"USERNAME": "u", "PASSWORD": "Temp1234!"})
    request = _postauth_event(exc)["request"]
    assert request["userAttributes"]["cognito:user_status"] == "FORCE_CHANGE_PASSWORD"
    assert request["newDeviceUsed"] is False and "clientMetadata" not in request


def test_cognito_postauth_new_password_response(cognito_idp, lam):
    """Setting the new password invokes PostAuthentication again, with newDeviceUsed and the response's ClientMetadata."""
    handler = ("import json\ndef handler(event, ctx):\n"
               "    if event['request']['userAttributes']['cognito:user_status'] == 'CONFIRMED':\n"
               "        raise RuntimeError(json.dumps(event))\n    return event\n")
    _, cid = _postauth_pool(cognito_idp, lam, "ministack-postauth-newpw", handler, temporary=True)
    session = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                        AuthParameters={"USERNAME": "u", "PASSWORD": "Temp1234!"})["Session"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.respond_to_auth_challenge(
            ClientId=cid, ChallengeName="NEW_PASSWORD_REQUIRED", Session=session,
            ChallengeResponses={"USERNAME": "u", "NEW_PASSWORD": "Pwd1234!"}, ClientMetadata={"k": "v"})
    request = _postauth_event(exc)["request"]
    assert request["newDeviceUsed"] is True
    assert request["clientMetadata"] == {"k": "v"}


def test_cognito_postauth_not_run_on_refresh(cognito_idp, lam):
    """Refreshing tokens does not invoke PostAuthentication."""
    allow = _pretoken_lambda(lam, "ministack-postauth-refresh-allow", "def handler(event, ctx):\n    return event\n")
    reject = _pretoken_lambda(lam, "ministack-postauth-refresh-reject",
                              "def handler(event, ctx):\n    raise RuntimeError('boom')\n")
    pid = cognito_idp.create_user_pool(
        PoolName="postauth-refresh", LambdaConfig={"PostAuthentication": allow})["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="u", TemporaryPassword="Temp1234!", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="u", Password="Pwd1234!", Permanent=True)
    refresh_token = cognito_idp.initiate_auth(
        ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"})["AuthenticationResult"]["RefreshToken"]
    cognito_idp.update_user_pool(UserPoolId=pid, LambdaConfig={"PostAuthentication": reject})
    assert cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                                     AuthParameters={"REFRESH_TOKEN": refresh_token})["AuthenticationResult"]
    assert cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=refresh_token)["AuthenticationResult"]


def test_cognito_postauth_runs_on_hosted_ui_sign_in(cognito_idp, lam):
    """Measured live (eu-north-1, 2026-11-20): a passing trigger lets /login issue a code, a throwing one
    issues none and shows its error on the sign-in page with 401."""
    allow = _pretoken_lambda(lam, "ministack-postauth-hosted-allow", "def handler(event, ctx):\n    return event\n")
    reject = _pretoken_lambda(lam, "ministack-postauth-hosted-reject",
                              "def handler(event, ctx):\n    raise RuntimeError('hosted refuses')\n")
    pool_id, client = _setup_pool_with_user(cognito_idp, lambda_config={"PostAuthentication": allow})
    form = {"username": "testuser", "password": "TestPass1!", "client_id": client["ClientId"],
            "redirect_uri": "http://localhost:3000/callback", "scope": "openid", "response_type": "code"}
    try:
        status, headers, _ = _post_form(f"{ENDPOINT}/login", form, follow_redirects=False)
        assert status == 302 and "code=" in headers.get("location", "")
        cognito_idp.update_user_pool(UserPoolId=pool_id, LambdaConfig={"PostAuthentication": reject})
        status, headers, body = _post_form(f"{ENDPOINT}/login", form, follow_redirects=False)
        assert status == 401
        assert "location" not in headers
        assert "PostAuthentication failed with error hosted refuses." in body.decode()
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_cognito_postauth_missing_lambda_fails_sign_in(cognito_idp, lam):
    """A PostAuthentication Lambda that cannot be invoked fails the sign-in."""
    _, cid = _postauth_pool(cognito_idp, lam, "ministack-postauth-missing", None)
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                  AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"})
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"]["Code"] == "UnexpectedLambdaException"
    assert exc.value.response["Error"]["Message"] == \
        "PostAuthentication invocation failed due to error AccessDeniedException."


def test_cognito_postauth_not_returning_the_event_fails_sign_in(cognito_idp, lam):
    """A PostAuthentication Lambda that does not return the event fails the sign-in."""
    _, cid = _postauth_pool(cognito_idp, lam, "ministack-postauth-null", "def handler(event, ctx):\n    return None\n")
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                  AuthParameters={"USERNAME": "u", "PASSWORD": "Pwd1234!"})
    assert exc.value.response["Error"]["Code"] == "InvalidLambdaResponseException"


# -- Behaviour recorded on AWS (eu-north-1, 2026-11-18) ----------------------

_OIDC_DETAILS = {"client_id": "abc", "client_secret": "def", "authorize_scopes": "openid email",
                 "attributes_request_method": "GET", "oidc_issuer": "https://idp.example.com",
                 "authorize_url": "https://idp.example.com/authorize", "token_url": "https://idp.example.com/token",
                 "attributes_url": "https://idp.example.com/userinfo", "jwks_uri": "https://idp.example.com/jwks"}


def test_cognito_oidc_endpoint_with_a_query_is_refused(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="oidc-query")["UserPool"]["Id"]
    for key in ("authorize_url", "token_url", "attributes_url", "jwks_uri", "oidc_issuer"):
        with pytest.raises(ClientError) as exc:
            cognito_idp.create_identity_provider(
                UserPoolId=pid, ProviderName=f"Q{key[:4]}", ProviderType="OIDC",
                ProviderDetails={**_OIDC_DETAILS, key: _OIDC_DETAILS[key] + "?prompt=login"})
        assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
        assert exc.value.response["Error"]["Message"] == "Endpoint can not contain queries"
    cognito_idp.create_identity_provider(UserPoolId=pid, ProviderName="Corp", ProviderType="OIDC",
                                         ProviderDetails=_OIDC_DETAILS)
    with pytest.raises(ClientError) as exc:
        cognito_idp.update_identity_provider(
            UserPoolId=pid, ProviderName="Corp",
            ProviderDetails={**_OIDC_DETAILS, "authorize_url": "https://idp.example.com/authorize?prompt=login"})
    assert exc.value.response["Error"]["Message"] == "Endpoint can not contain queries"


def _secret_hash(username, cid, secret):
    return base64.b64encode(hmac.new(secret.encode(), (username + cid).encode(), hashlib.sha256).digest()).decode()


def test_cognito_client_secret_rotation(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="secret-rotation")["UserPool"]["Id"]
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c", GenerateSecret=True,
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])["UserPoolClient"]
    cid, first = client["ClientId"], client["ClientSecret"]
    listed = cognito_idp.list_user_pool_client_secrets(UserPoolId=pid, ClientId=cid)["ClientSecrets"]
    assert len(listed) == 1 and listed[0]["ClientSecretId"].startswith(f"{cid}--")
    assert "ClientSecretValue" not in listed[0]

    added = cognito_idp.add_user_pool_client_secret(UserPoolId=pid, ClientId=cid)["ClientSecretDescriptor"]
    second = added["ClientSecretValue"]
    assert len(second) == 51
    with pytest.raises(ClientError) as exc:
        cognito_idp.add_user_pool_client_secret(UserPoolId=pid, ClientId=cid)
    assert exc.value.response["Error"]["Code"] == "LimitExceededException"
    assert exc.value.response["Error"]["Message"] == "Client secrets cannot exceed limit of 2 secrets."
    assert cognito_idp.describe_user_pool_client(UserPoolId=pid, ClientId=cid)["UserPoolClient"]["ClientSecret"] == first

    ids = [s["ClientSecretId"] for s in cognito_idp.list_user_pool_client_secrets(
        UserPoolId=pid, ClientId=cid)["ClientSecrets"]]
    cognito_idp.delete_user_pool_client_secret(UserPoolId=pid, ClientId=cid, ClientSecretId=ids[0])
    assert "ClientSecret" not in cognito_idp.describe_user_pool_client(UserPoolId=pid, ClientId=cid)["UserPoolClient"]
    with pytest.raises(ClientError) as exc:
        cognito_idp.delete_user_pool_client_secret(UserPoolId=pid, ClientId=cid, ClientSecretId=ids[1])
    assert exc.value.response["Error"]["Message"] == "Cannot delete the only client secret."
    with pytest.raises(ClientError) as exc:
        cognito_idp.delete_user_pool_client_secret(UserPoolId=pid, ClientId=cid, ClientSecretId=f"{cid}--1")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_cognito_authorize_goes_to_the_only_external_provider(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="sole-idp")["UserPool"]["Id"]
    cognito_idp.create_identity_provider(UserPoolId=pid, ProviderName="Corp", ProviderType="OIDC",
                                         ProviderDetails=_OIDC_DETAILS)
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c", SupportedIdentityProviders=["Corp"],
        CallbackURLs=["http://localhost:3000/callback"], AllowedOAuthFlows=["code"], AllowedOAuthScopes=["openid"],
        AllowedOAuthFlowsUserPoolClient=True)["UserPoolClient"]["ClientId"]
    with pytest.raises(urllib.error.HTTPError) as exc:
        _no_redirect_opener.open(f"{ENDPOINT}/oauth2/authorize?response_type=code&client_id={cid}"
                                 f"&redirect_uri=http://localhost:3000/callback&scope=openid&state=s1")
    assert exc.value.code == 302
    assert exc.value.headers["Location"].startswith("https://idp.example.com/authorize?")


def _revoke(data: bytes, headers: dict):
    req = urllib.request.Request(f"{ENDPOINT}/oauth2/revoke", data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def test_cognito_oauth2_revoke(cognito_idp):
    pid = cognito_idp.create_user_pool(PoolName="revoke")["UserPool"]["Id"]
    client = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c", GenerateSecret=True,
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"])["UserPoolClient"]
    cid, sec = client["ClientId"], client["ClientSecret"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="u1", MessageAction="SUPPRESS")
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="u1", Password="Passw0rd!Passw0rd", Permanent=True)
    sh = _secret_hash("u1", cid, sec)
    refresh = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
        "USERNAME": "u1", "PASSWORD": "Passw0rd!Passw0rd", "SECRET_HASH": sh})["AuthenticationResult"]["RefreshToken"]
    basic = "Basic " + base64.b64encode(f"{cid}:{sec}".encode()).decode()
    form = {"Content-Type": "application/x-www-form-urlencoded", "Authorization": basic}
    status, body = _revoke(b"", form)
    assert status == 400
    assert json.loads(body) == {"error": "invalid_request", "error_description": "Invalid parameter in request"}
    status, body = _revoke(_urlencode({"token": refresh}).encode(), {
        **form, "Authorization": "Basic " + base64.b64encode(f"{cid}:wrong".encode()).decode()})
    assert status == 401 and json.loads(body)["error"] == "invalid_client"
    assert _revoke(json.dumps({"token": refresh}).encode(), {**form, "Content-Type": "application/json"}) == (415, b"")
    assert _revoke(_urlencode({"token": refresh}).encode(), form) == (200, b"")
    assert _revoke(_urlencode({"token": refresh}).encode(), form) == (200, b"")
    with pytest.raises(ClientError) as exc:
        cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                                  AuthParameters={"REFRESH_TOKEN": refresh, "SECRET_HASH": sh})
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"


def test_cognito_oidc_token_refusal_returns_to_the_app(cognito_idp):
    import http.server
    import threading

    class _Refuse(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            payload = b'{"error":"invalid_client","error_description":"invalid_client_secret"}'
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), _Refuse)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        _pid, cid = _setup_oidc_pool(cognito_idp, f"http://127.0.0.1:{srv.server_address[1]}/token")
        status, location = _oidc_idpresponse(cid)
        assert status == 302
        query = _parse_qs(urlparse(location).query)
        assert location.startswith("http://localhost:3000/callback?")
        assert query == {"error": ["invalid_request"], "state": ["s"],
                         "error_description": ["TestOIDC Error - 400 invalid_client invalid_client_secret"]}
    finally:
        srv.shutdown()
        srv.server_close()

    _pid, cid = _setup_oidc_pool(cognito_idp, "http://token.unreachable.invalid/token")
    status, location = _oidc_idpresponse(cid)
    assert status == 302
    assert _parse_qs(urlparse(location).query)["error_description"] == ["token.unreachable.invalid"]


def test_cognito_oidc_federation_stores_only_mapped_claims(cognito_idp):
    token_url, _recorded, stop = _start_fake_oidc_idp({
        "sub": "staff-1", "email": "staff@example.com", "email_verified": True, "nickname": "nick",
        "given_name": "Given", "department": "ops"})
    try:
        pid, cid = _setup_oidc_pool(cognito_idp, token_url, attribute_mapping={"email": "email"})
        status, _ = _oidc_idpresponse(cid)
        assert status == 302
        user = cognito_idp.admin_get_user(UserPoolId=pid, Username="TestOIDC_staff-1")
        attrs = {a["Name"]: a["Value"] for a in user["UserAttributes"]}
        assert set(attrs) == {"email", "email_verified", "sub", "identities"}
        assert attrs["email"] == "staff@example.com" and attrs["email_verified"] == "false"
    finally:
        stop()


def test_cognito_secret_hash_accepts_every_active_client_secret(monkeypatch):
    import ministack.app as app_mod
    from ministack.core.responses import AccountRegionScopedDict

    mod = _cognito_module()
    monkeypatch.setattr(app_mod, "AUTH", True)
    monkeypatch.setattr(mod, "_user_pools", AccountRegionScopedDict())
    pid = json.loads(mod._create_user_pool({"PoolName": "two-secrets"})[2])["UserPool"]["Id"]
    client = json.loads(mod._create_user_pool_client({
        "UserPoolId": pid, "ClientName": "c", "GenerateSecret": True})[2])["UserPoolClient"]
    cid, first = client["ClientId"], client["ClientSecret"]
    second = json.loads(mod._add_user_pool_client_secret({"UserPoolId": pid, "ClientId": cid})[2])[
        "ClientSecretDescriptor"]["ClientSecretValue"]

    def check(secret):
        return mod._validate_client_secret_hash("SignUp", {
            "ClientId": cid, "Username": "u1", "SecretHash": _secret_hash("u1", cid, secret)})

    assert check(first) is None and check(second) is None
    ids = [s["ClientSecretId"] for s in json.loads(mod._list_user_pool_client_secrets(
        {"UserPoolId": pid, "ClientId": cid})[2])["ClientSecrets"]]
    mod._delete_user_pool_client_secret({"UserPoolId": pid, "ClientId": cid, "ClientSecretId": ids[0]})
    assert check(second) is None
    refused = check(first)
    assert refused[0] == 400 and json.loads(refused[2])["message"] == f"Unable to verify secret hash for client {cid}"


def test_cognito_token_responses_carry_empty_challenge_parameters(cognito_idp):
    """Real AWS (aws-2611 capture): ChallengeParameters {} beside AuthenticationResult, but not on GetTokensFromRefreshToken."""
    pid = cognito_idp.create_user_pool(PoolName="ChallengeParamsPool")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="app",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="ada", TemporaryPassword="TempPass1!")
    params = {"USERNAME": "ada", "PASSWORD": "TempPass1!"}
    challenge = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters=params)
    assert challenge["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
    responded = cognito_idp.respond_to_auth_challenge(
        ClientId=cid, ChallengeName="NEW_PASSWORD_REQUIRED", Session=challenge["Session"],
        ChallengeResponses={"USERNAME": "ada", "NEW_PASSWORD": "AdaPass1!"})
    params["PASSWORD"] = "AdaPass1!"
    initiated = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters=params)
    admin = cognito_idp.admin_initiate_auth(UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                                            AuthParameters=params)
    refresh = initiated["AuthenticationResult"]["RefreshToken"]
    refreshed = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="REFRESH_TOKEN_AUTH",
                                          AuthParameters={"REFRESH_TOKEN": refresh})
    for resp in (responded, initiated, admin, refreshed):
        assert resp["ChallengeParameters"] == {} and resp["AuthenticationResult"]["AccessToken"]
    assert "ChallengeParameters" not in cognito_idp.get_tokens_from_refresh_token(ClientId=cid, RefreshToken=refresh)


def _code_from(headers):
    return urllib.parse.parse_qs(urllib.parse.urlparse(headers.get("location", "")).query).get("code", [None])[0]


def _authorize_with(client_id, cookie, **extra):
    query = urllib.parse.urlencode({**_hosted_oauth(client_id), **extra})
    req = urllib.request.Request(f"{ENDPOINT}/oauth2/authorize?{query}", headers={"Cookie": cookie} if cookie else {})
    try:
        resp = urllib.request.build_opener(_NoRedirectHandler).open(req, timeout=10)
        return resp.status, _lower_headers(resp.headers)
    except urllib.error.HTTPError as e:
        return e.code, _lower_headers(e.headers)


def test_cognito_hosted_ui_session_cookie_skips_the_form(cognito_idp):
    """A hosted UI sign-in sets the `cognito` cookie (Max-Age 3600); with it the classic hosted UI answers a code for
    any client of the pool and any prompt, never for another pool, and /logout clears it (AWS capture)."""
    pid, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    cid = client["ClientId"]
    other = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="other", AllowedOAuthFlows=["code"], AllowedOAuthScopes=["openid"],
        AllowedOAuthFlowsUserPoolClient=True, CallbackURLs=["http://localhost:3000/callback"],
        SupportedIdentityProviders=["COGNITO"])["UserPoolClient"]["ClientId"]
    pid2, client2 = _setup_pool_with_user(cognito_idp, generate_secret=False)
    try:
        assert _authorize_with(cid, "")[0] == 200
        status, headers, _ = _hosted_sign_in(cid)
        assert status == 302 and _code_from(headers)
        set_cookie = headers["set-cookie"]
        assert set_cookie.startswith("cognito=") and "; Version=1; Domain=localhost; Max-Age=3600; Expires=" in set_cookie
        assert set_cookie.endswith("; Path=/; Secure; HttpOnly; SameSite=Lax")
        cookie = set_cookie.split(";", 1)[0]
        for client_id, extra in ((cid, {}), (cid, {"prompt": "login"}), (cid, {"prompt": "none"}), (other, {})):
            status, headers = _authorize_with(client_id, cookie, **extra)
            assert status == 302 and _code_from(headers), (client_id, extra)
            assert "set-cookie" not in headers
        assert _authorize_with(client2["ClientId"], cookie)[0] == 200
        req = urllib.request.Request(f"{ENDPOINT}/logout?" + urllib.parse.urlencode(
            {"client_id": cid, "logout_uri": "http://localhost:3000/logout"}), headers={"Cookie": cookie})
        try:
            resp = urllib.request.build_opener(_NoRedirectHandler).open(req, timeout=10)
            status, headers = resp.status, _lower_headers(resp.headers)
        except urllib.error.HTTPError as e:
            status, headers = e.code, _lower_headers(e.headers)
        assert status == 302 and headers["set-cookie"] == (
            'cognito=""; Domain=localhost; Expires=Thu, 01-Jan-1970 00:00:10 GMT; Path=/; Secure; HttpOnly; SameSite=Lax')
        assert _authorize_with(cid, cookie)[0] == 200
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        cognito_idp.delete_user_pool(UserPoolId=pid2)


def test_cognito_managed_login_honors_prompt(cognito_idp):
    """Captured on AWS (eu-north-1, 2026-12-22): on a ManagedLoginVersion 2 domain, prompt=login shows the sign-in
    again despite a session, and prompt=none without a session answers login_required; branding plays no part."""
    pid, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    cid = client["ClientId"]
    domain = f"ml-{_uuid_mod.uuid4().hex[:8]}"
    cognito_idp.create_user_pool_domain(UserPoolId=pid, Domain=domain, ManagedLoginVersion=2)
    try:
        status, headers = _authorize_with(cid, "", prompt="none", state="st")
        location = urllib.parse.urlparse(headers["location"])
        assert status == 302 and location.path == "/callback"
        assert urllib.parse.parse_qs(location.query) == {
            "error": ["login_required"], "error_description": ["Login required"], "state": ["st"]}
        assert _authorize_with(cid, "", prompt="login")[0] == 200

        cookie = _hosted_sign_in(cid)[1]["set-cookie"].split(";", 1)[0]
        for extra in ({}, {"prompt": "none"}):
            status, headers = _authorize_with(cid, cookie, **extra)
            assert status == 302 and _code_from(headers), extra
        assert _authorize_with(cid, cookie, prompt="login")[0] == 200
    finally:
        cognito_idp.delete_user_pool_domain(UserPoolId=pid, Domain=domain)
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_cognito_session_code_carries_the_new_request(cognito_idp):
    """A code from a session carries the new request's PKCE challenge, as a sign-in's code does."""
    import base64
    import hashlib

    pid, client = _setup_pool_with_user(cognito_idp, generate_secret=False)
    cid = client["ClientId"]
    try:
        _status, headers, _ = _hosted_sign_in(cid)
        cookie = headers["set-cookie"].split(";", 1)[0]
        verifier = "v" * 50
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        _status, headers = _authorize_with(cid, cookie, code_challenge=challenge, code_challenge_method="S256")
        status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
            "grant_type": "authorization_code", "client_id": cid, "code": _code_from(headers),
            "redirect_uri": "http://localhost:3000/callback", "code_verifier": verifier})
        assert status == 200 and "access_token" in json.loads(body)
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def test_cognito_refresh_grant_gives_the_pretoken_trigger_the_user(cognito_idp, lam):
    """On /oauth2/token refresh the V2 trigger gets the user's attributes and groups, as at sign-in (AWS capture),
    so a claim it derives from an attribute survives the refresh in both tokens."""
    arn = _pretoken_lambda(lam, f"ministack-pretoken-refresh-attrs-{_uuid_mod.uuid4().hex[:6]}", (
        "def handler(event, ctx):\n"
        "    team = event['request'].get('userAttributes', {}).get('name', '')\n"
        "    groups = event['request'].get('groupConfiguration', {}).get('groupsToOverride', [])\n"
        "    add = {'claimsToAddOrOverride': {'team': team, 'seen_groups': ','.join(groups)}}\n"
        "    event['response'] = {'claimsAndScopeOverrideDetails': {\n"
        "        'accessTokenGeneration': add, 'idTokenGeneration': add}}\n"
        "    return event\n"))
    pid, client = _setup_pool_with_user(cognito_idp, generate_secret=False, lambda_config=_pretoken_lambda_config(arn))
    cid = client["ClientId"]
    cognito_idp.create_group(UserPoolId=pid, GroupName="admins")
    cognito_idp.admin_add_user_to_group(UserPoolId=pid, Username="testuser", GroupName="admins")
    try:
        _status, headers, _ = _hosted_sign_in(cid)
        status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
            "grant_type": "authorization_code", "client_id": cid, "code": _code_from(headers),
            "redirect_uri": "http://localhost:3000/callback"})
        tokens = json.loads(body)
        status, _, body = _post_form(f"{ENDPOINT}/oauth2/token", {
            "grant_type": "refresh_token", "client_id": cid, "refresh_token": tokens["refresh_token"]})
        refreshed = json.loads(body)
        for token in (tokens["access_token"], refreshed["access_token"], refreshed["id_token"]):
            claims = _decode_jwt_claims(token)
            assert (claims["team"], claims["seen_groups"], claims["cognito:groups"]) == ("Test User", "admins", ["admins"])
    finally:
        cognito_idp.delete_user_pool(UserPoolId=pid)
        lam.delete_function(FunctionName=arn.rsplit(":", 1)[-1])


def test_cognito_user_auth_factors_and_webauthn_credentials(cognito_idp):
    import boto3

    # Unsigned calls carry no region: the pool comes from the token, so use a non-default one.
    cognito_idp = boto3.client("cognito-idp", endpoint_url=cognito_idp.meta.endpoint_url, region_name="eu-north-1",
                               aws_access_key_id="test", aws_secret_access_key="test")
    pid = cognito_idp.create_user_pool(PoolName="auth-factors")["UserPool"]["Id"]
    cid = cognito_idp.create_user_pool_client(
        UserPoolId=pid, ClientName="c", ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(UserPoolId=pid, Username="fay", MessageAction="SUPPRESS",
                                  UserAttributes=[{"Name": "email", "Value": "fay@example.com"}])
    cognito_idp.admin_create_user(UserPoolId=pid, Username="gil", MessageAction="SUPPRESS")
    gil = cognito_idp.admin_get_user_auth_factors(UserPoolId=pid, Username="gil")
    gil.pop("ResponseMetadata")
    assert gil == {"Username": "gil", "ConfiguredUserAuthFactors": ["PASSWORD"]}
    cognito_idp.admin_set_user_password(UserPoolId=pid, Username="fay", Password="Correct1!", Permanent=True)
    access = cognito_idp.initiate_auth(ClientId=cid, AuthFlow="USER_PASSWORD_AUTH",
                                       AuthParameters={"USERNAME": "fay", "PASSWORD": "Correct1!"},
                                       )["AuthenticationResult"]["AccessToken"]

    assert cognito_idp.get_user_auth_factors(AccessToken=access)["ConfiguredUserAuthFactors"] == ["PASSWORD", "EMAIL_OTP"]
    cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, SoftwareTokenMfaConfiguration={"Enabled": True},
                                         MfaConfiguration="OPTIONAL")
    secret = cognito_idp.associate_software_token(AccessToken=access)["SecretCode"]
    assert "SOFTWARE_TOKEN" not in cognito_idp.get_user_auth_factors(AccessToken=access)["ConfiguredUserAuthFactors"]
    cognito_idp.verify_software_token(AccessToken=access, UserCode=_totp_code(secret))
    for out in (cognito_idp.get_user_auth_factors(AccessToken=access),
                cognito_idp.admin_get_user_auth_factors(UserPoolId=pid, Username="fay")):
        assert out["Username"] == "fay"
        assert out["ConfiguredUserAuthFactors"] == ["PASSWORD", "EMAIL_OTP", "SOFTWARE_TOKEN"]
        assert "PreferredMfaSetting" not in out and "UserMFASettingList" not in out
    cognito_idp.admin_set_user_mfa_preference(UserPoolId=pid, Username="fay",
                                              SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})
    out = cognito_idp.admin_get_user_auth_factors(UserPoolId=pid, Username="fay")
    assert out["PreferredMfaSetting"] == "SOFTWARE_TOKEN_MFA" and out["UserMFASettingList"] == ["SOFTWARE_TOKEN_MFA"]
    assert cognito_idp.list_web_authn_credentials(AccessToken=access)["Credentials"] == []

    with pytest.raises(ClientError) as exc:
        cognito_idp.get_user_auth_factors(AccessToken="not-a-token")
    assert exc.value.response["Error"] == {"Code": "NotAuthorizedException", "Message": "Invalid Access Token"}
    with pytest.raises(ClientError) as exc:
        cognito_idp.list_web_authn_credentials(AccessToken="not-a-token")
    assert exc.value.response["Error"]["Code"] == "NotAuthorizedException"
    with pytest.raises(ClientError) as exc:
        cognito_idp.admin_get_user_auth_factors(UserPoolId=pid, Username="nobody")
    assert exc.value.response["Error"]["Code"] == "UserNotFoundException"


# ---------------------------------------------------------------------------
# Tests — client ID metadata documents (CIMD)
# ---------------------------------------------------------------------------
# Expected answers were recorded on AWS, eu-west-2, 2026-12-28.

_CIMD_RESOURCE = "https://mcp.example.com/mcp"
_CIMD_CALLBACK = "https://app.example.com/cb"


class _MetadataSite:
    """An https site on this machine that answers client metadata documents, for the made-up host docs.example.com."""

    def __init__(self, port):
        self.base = f"https://docs.example.com:{port}"
        self.answers = {}
        self.fetched = []

    def url(self, path, **changes):
        """The address of a document that is valid but for ``changes``; a member set to ... is left out."""
        address = f"{self.base}{path}"
        document = {"client_id": address, "client_name": "Test", "token_endpoint_auth_method": "none",
                    "redirect_uris": [_CIMD_CALLBACK, "http://localhost/callback", "http://127.0.0.1/callback"],
                    "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"], **changes}
        self.answer(path, json.dumps({k: v for k, v in document.items() if v is not ...}))
        return address

    def answer(self, path, body, status=200, **headers):
        self.answers[path] = (status, {"Content-Type": "application/json", **headers}, body.encode())


@pytest.fixture
def metadata_site(monkeypatch, tmp_path):
    import http.server
    import socket
    import ssl
    import threading

    from ministack.core.x509_utils import generate_ca, sign_leaf_certificate

    ca_pem, ca_key_pem = generate_ca()
    cert_pem, key_pem = sign_leaf_certificate(ca_pem, ca_key_pem, common_name="docs.example.com",
                                              san_dns=["docs.example.com"])[:2]
    ca, pem = tmp_path / "ca.pem", tmp_path / "site.pem"
    ca.write_text(ca_pem)
    pem.write_text(cert_pem + key_pem)

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            site.fetched.append(self.path)
            status, headers, body = site.answers.get(self.path, (404, {}, b""))
            pieces = int(headers.get("X-Pieces", 1))
            if pieces == 1:
                time.sleep(float(headers.get("X-Delay", 0)))
            self.send_response(status)
            for header, value in headers.items():
                self.send_header(header, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            size = len(body) // pieces + 1
            with contextlib.suppress(OSError):
                for i in range(pieces):
                    time.sleep(float(headers.get("X-Delay", 0)) if i else 0)
                    self.wfile.write(body[i * size:(i + 1) * size])

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pem)
    server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    site = _MetadataSite(server.server_port)
    real_getaddrinfo = socket.getaddrinfo

    def getaddrinfo(host, port, *args, **kwargs):
        if host == "docs.example.com":
            return real_getaddrinfo("127.0.0.1", port, *args, **kwargs)
        if str(host).endswith("example.com"):
            raise socket.gaierror(socket.EAI_NONAME, "no such host")
        return real_getaddrinfo(host, port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    monkeypatch.setenv("SSL_CERT_FILE", str(ca))
    monkeypatch.setenv("NO_PROXY", "*")
    # The opener reads the certificates to trust when it is built.
    from ministack.services import eventbridge
    monkeypatch.setattr(eventbridge, "_api_dest_opener",
                        urllib.request.build_opener(eventbridge._NoFollowRedirect()))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield site
    server.shutdown()
    server.server_close()


class _CimdPool:
    """A pool with managed login, a signed-in user and an app client, driven in process."""

    def __init__(self, monkeypatch, auth=False, **client):
        self.mod, self.call = _idp_in_process(monkeypatch, auth=auth)
        self.id = self.call("CreateUserPool", PoolName="cimd")["UserPool"]["Id"]
        self.call("CreateResourceServer", UserPoolId=self.id, Identifier=_CIMD_RESOURCE, Name="mcp",
                  Scopes=[{"ScopeName": "read", "ScopeDescription": "read"}])
        self.domain = f"cimd-{_uuid_mod.uuid4().hex[:8]}"
        self.call("CreateUserPoolDomain", UserPoolId=self.id, Domain=self.domain, ManagedLoginVersion=2)
        self.client = self.add_client(**client)
        self.call("AdminCreateUser", UserPoolId=self.id, Username="alice", MessageAction="SUPPRESS")
        self.call("AdminSetUserPassword", UserPoolId=self.id, Username="alice", Password="Passw0rd!", Permanent=True)
        self.host = f"{self.domain}.auth.us-east-1.amazoncognito.com"

    def add_client(self, **options):
        return self.call("CreateUserPoolClient", **{
            "UserPoolId": self.id, "ClientName": "app", "AllowedOAuthFlowsUserPoolClient": True,
            "AllowedOAuthFlows": ["code"], "AllowedOAuthScopes": ["openid", "email", f"{_CIMD_RESOURCE}/read"],
            "CallbackURLs": ["https://base.example.com/cb"], "SupportedIdentityProviders": ["COGNITO"],
            "ExplicitAuthFlows": ["ALLOW_USER_SRP_AUTH"],
            "RefreshTokenRotation": {"Feature": "ENABLED", "RetryGracePeriodSeconds": 0},
            "AccessTokenValidity": 5, "IdTokenValidity": 10,
            "TokenValidityUnits": {"AccessToken": "minutes", "IdToken": "minutes"}, **options,
        })["UserPoolClient"]["ClientId"]

    def policy(self, *patterns, client=None, **options):
        return self.call("CreateCIMDPolicy", UserPoolId=self.id, ClientId=client or self.client, PolicyName="p",
                         URLPatterns=list(patterns), **options)["CIMDPolicy"]["CIMDPolicyId"]

    def authorize(self, client_id, host=None, **extra):
        """(outcome, code verifier): "sign-in", "error: <the error page's text>", or the redirect's address."""
        verifier = secrets.token_urlsafe(48)
        query = {"response_type": "code", "client_id": client_id, "redirect_uri": _CIMD_CALLBACK, "scope": "openid",
                 "state": "st", "code_challenge": _b64url(hashlib.sha256(verifier.encode()).digest()),
                 "code_challenge_method": "S256", **extra}
        self.query = {k: v for k, v in query.items() if v is not None}
        status, headers, body = self.mod.handle_oauth2_authorize(
            "GET", "/oauth2/authorize", {"host": host or self.host}, self.query)
        if status == 302 and headers["Location"].startswith("/error?"):
            error_page = _parse_qs(urlparse(headers["Location"]).query)
            assert error_page["client_id"] == [client_id]
            return f"error: {error_page['error'][0]}", verifier
        if status == 302:
            return headers["Location"], verifier
        error = re.search(r'class="error">([^<]*)', body.decode())
        return (f"error: {html.unescape(error[1])}" if error else "sign-in"), verifier

    def code(self, client_id, **extra):
        """A token request for a code the user's sign-in got."""
        outcome, verifier = self.authorize(client_id, **extra)
        assert outcome == "sign-in", outcome
        status, headers, _ = self.mod.handle_login_submit("POST", "/login", {"host": self.host}, _urlencode(
            {**self.query, "username": "alice", "password": "Passw0rd!"}).encode(), {})
        assert status == 302, status
        code = _parse_qs(urlparse(headers["Location"]).query)["code"][0]
        assert headers["Location"].startswith(self.query["redirect_uri"])
        return {"grant_type": "authorization_code", "code": code, "client_id": client_id,
                "redirect_uri": self.query["redirect_uri"], "code_verifier": verifier}

    def token(self, form, **headers):
        body = _urlencode({k: v for k, v in form.items() if v is not None}).encode()
        status, _, out = self.mod._run_oauth2_token({}, {}, body, {"host": self.host, **headers})
        return status, json.loads(out)

    def refresh(self, client_id, token, **extra):
        return self.token({"grant_type": "refresh_token", "client_id": client_id, "refresh_token": token, **extra})

    def revoke(self, client_id, token, **extra):
        form = {k: v for k, v in {"client_id": client_id, "token": token, **extra}.items() if v is not None}
        status, _, _ = self.mod._oauth2_revoke("POST", {
            "host": self.host, "content-type": "application/x-www-form-urlencoded"}, _urlencode(form).encode())
        return status

    def sign_in(self, client_id, **extra):
        status, tokens = self.token(self.code(client_id, **extra))
        assert status == 200, tokens
        return tokens

    def cached(self, policy_id):
        listed = self.call("ListClientMetadataURLs", UserPoolId=self.id, CIMDPolicyId=policy_id)
        return {u["URL"]: u["ExpirationDate"] for u in listed["ClientMetadataURLs"]}


@pytest.fixture
def cimd_client():
    """boto3 without its own parameter checks, so the server's answer is what a test sees."""
    return make_client("cognito-idp", {"parameter_validation": False})


@pytest.fixture
def cimd_pool(cimd_client):
    """(pool id, app client id) on the running server, deleted afterwards."""
    pid = cimd_client.create_user_pool(PoolName=f"cimd-{_uuid_mod.uuid4().hex[:8]}")["UserPool"]["Id"]
    yield pid, cimd_client.create_user_pool_client(UserPoolId=pid, ClientName="app")["UserPoolClient"]["ClientId"]
    cimd_client.delete_user_pool(UserPoolId=pid)


def test_cimd_policy_lifecycle(cimd_client, cimd_pool):
    pid, cid = cimd_pool
    patterns = ["https://b.example.com/*", "https://a.example.com/client.json"]
    created = cimd_client.create_cimd_policy(
        UserPoolId=pid, ClientId=cid, PolicyName="p", URLPatterns=patterns)["CIMDPolicy"]
    policy_id = created["CIMDPolicyId"]
    assert re.fullmatch(r"[0-9a-f]{32}", policy_id)
    assert created["CreationDate"] == created["LastModifiedDate"]
    assert {k: created[k] for k in ("UserPoolId", "ClientId", "PolicyName", "CacheDuration")} == {
        "UserPoolId": pid, "ClientId": cid, "PolicyName": "p", "CacheDuration": 86400}
    names = {"UserPoolId": pid, "CIMDPolicyId": policy_id}
    described = cimd_client.describe_cimd_policy(**names)["CIMDPolicy"]
    assert described == {**created, "URLPatterns": sorted(patterns)}

    # An update keeps the name and cache duration it leaves out.
    cimd_client.update_cimd_policy(**names, ClientId=cid, URLPatterns=patterns, PolicyName="q", CacheDuration=100000)
    updated = cimd_client.update_cimd_policy(**names, ClientId=cid, URLPatterns=patterns[:1])["CIMDPolicy"]
    assert (updated["PolicyName"], updated["CacheDuration"], updated["URLPatterns"]) == ("q", 100000, patterns[:1])
    assert updated["CreationDate"] == created["CreationDate"]

    summary = {k: v for k, v in updated.items() if k not in ("UserPoolId", "URLPatterns")}
    assert cimd_client.list_cimd_policies(UserPoolId=pid)["CIMDPolicies"] == [summary]
    assert cimd_client.list_client_metadata_urls(**names)["ClientMetadataURLs"] == []

    # The policy outlives its app client and then has no ClientId.
    cimd_client.delete_user_pool_client(UserPoolId=pid, ClientId=cid)
    assert "ClientId" not in cimd_client.describe_cimd_policy(**names)["CIMDPolicy"]
    assert "ClientId" not in cimd_client.list_cimd_policies(UserPoolId=pid)["CIMDPolicies"][0]

    cimd_client.delete_cimd_policy(**names)
    missing = ("ResourceNotFoundException", f"CIMD policy {policy_id} does not exist in user pool {pid}.")
    for call in (cimd_client.describe_cimd_policy, cimd_client.delete_cimd_policy,
                 cimd_client.list_client_metadata_urls):
        assert _error(call, **names) == missing


def test_cimd_policies_are_listed_in_pages_and_limited_to_ten(cimd_client, cimd_pool):
    pid, cid = cimd_pool

    def create(n):
        return cimd_client.create_cimd_policy(UserPoolId=pid, ClientId=cid, PolicyName="same name",
                                              URLPatterns=[f"https://l{n}.example.com/a.json"])

    ids = sorted(create(n)["CIMDPolicy"]["CIMDPolicyId"] for n in range(10))
    assert _error(create, n=10) == ("LimitExceededException", "The limit for cimd-policies is: 10.")
    first = cimd_client.list_cimd_policies(UserPoolId=pid, MaxResults=7)
    rest = cimd_client.list_cimd_policies(UserPoolId=pid, MaxResults=7, NextToken=first["NextToken"])
    assert [p["CIMDPolicyId"] for p in first["CIMDPolicies"] + rest["CIMDPolicies"]] == ids
    assert "NextToken" not in rest
    assert _error(cimd_client.list_cimd_policies, UserPoolId=pid, NextToken="zzz") == (
        "InvalidParameterException", "Invalid pagination token provided")


def test_cimd_policy_request_validation(cimd_client, cimd_pool):
    pid, cid = cimd_pool
    good = {"UserPoolId": pid, "ClientId": cid, "PolicyName": "p", "URLPatterns": ["https://x.example.com/a.json"]}
    one = "1 validation error detected: Value "

    def refused(**changes):
        code, message = _error(cimd_client.create_cimd_policy,
                               **{k: v for k, v in {**good, **changes}.items() if v is not None})
        assert code == "InvalidParameterException"
        return message

    assert refused(UserPoolId=None, ClientId=None) == "UserPoolId must not be null"
    assert refused(ClientId=None) == f"{one}null at 'clientId' failed to satisfy constraint: Member must not be null"
    assert refused(URLPatterns=None) == (
        f"{one}null at 'uRLPatterns' failed to satisfy constraint: Member must not be null")
    assert refused(PolicyName="n" * 33) == (f"{one}'{'n' * 33}' at 'policyName' failed to satisfy constraint: "
                                            "Member must have length less than or equal to 32")
    assert refused(CacheDuration=86399) == (f"{one}'86399' at 'cacheDuration' failed to satisfy constraint: "
                                            "Member must have value greater than or equal to 86400")
    assert refused(CacheDuration=31556953) == (f"{one}'31556953' at 'cacheDuration' failed to satisfy constraint: "
                                               "Member must have value less than or equal to 31556952")
    assert refused(URLPatterns=[]) == (f"{one}'[]' at 'uRLPatterns' failed to satisfy constraint: "
                                       "Member must have length greater than or equal to 1")
    assert refused(URLPatterns=["http://x.example.com/a.json"]) == (
        f"{one}'[http://x.example.com/a.json]' at 'uRLPatterns' failed to satisfy constraint: Member must satisfy "
        "constraint: [Member must have length less than or equal to 256, Member must have length greater than or "
        r"equal to 12, Member must satisfy regular expression pattern: ^https://[!$-;=@-\[\]_a-z~]+$]")
    assert refused(ClientId="", PolicyName="", URLPatterns=[], CacheDuration=1).startswith(
        "6 validation errors detected: Value '' at 'clientId'")
    assert refused(URLPatterns=good["URLPatterns"] * 2) == (
        "Duplicate URL pattern in request: 'https://x.example.com/a.json'")

    unknown = "a" * 26
    assert _error(cimd_client.create_cimd_policy, **{**good, "ClientId": unknown}) == (
        "ResourceNotFoundException", f"User pool client {unknown} does not exist.")
    # The client is looked up before the patterns are read.
    assert _error(cimd_client.create_cimd_policy, **{
        **good, "ClientId": unknown, "URLPatterns": ["https://x.example.com/a*"]})[0] == "ResourceNotFoundException"
    confidential = cimd_client.create_user_pool_client(
        UserPoolId=pid, ClientName="secret", GenerateSecret=True)["UserPoolClient"]["ClientId"]
    assert refused(ClientId=confidential) == (
        f"User pool client {confidential} has a client secret. A CIMD policy can only be assigned to a public client.")

    cimd_client.create_cimd_policy(**good)
    assert refused(PolicyName="q", URLPatterns=["https://new.example.com/a.json", *good["URLPatterns"]]) == (
        "One or more metadata URLs are already registered to another CIMD policy for this tenant.")


def test_cimd_policy_needs_the_essentials_plan(cimd_client, cimd_pool):
    essentials, cid = cimd_pool
    pid = cimd_client.create_user_pool(PoolName="cimd-lite", UserPoolTier="LITE")["UserPool"]["Id"]
    try:
        assert _error(cimd_client.create_cimd_policy, UserPoolId=pid, ClientId="a" * 26, PolicyName="p",
                      URLPatterns=["https://x.example.com/a.json"]) == (
            "FeatureUnavailableInTierException",
            "The following feature is not available for the LITE pricing tier configured: Client ID Metadata Document")
        assert cimd_client.list_cimd_policies(UserPoolId=pid)["CIMDPolicies"] == []
    finally:
        cimd_client.delete_user_pool(UserPoolId=pid)
    cimd_client.create_cimd_policy(UserPoolId=essentials, ClientId=cid, PolicyName="p",
                                   URLPatterns=["https://x.example.com/a.json"])
    assert _error(cimd_client.update_user_pool, UserPoolId=essentials, UserPoolTier="LITE")[0] == (
        "TierChangeNotAllowedException")


@pytest.mark.parametrize("pattern, accepted", [
    ("https://*.example.com/client.json", True), ("https://x.example.com/cimd/*", True), ("https://a.bc", True),
    ("https://x.example.com/a/*/b", True), ("https://a.*.example.com/x", True), ("https://*/a.json", True),
    ("https://x.example.com:8443/a.json", True), ("https://8.8.8.8/a.json", True), ("https://x.local/a.json", True),
    ("https://localhost.example.com/a", True), ("https://x.example.com/a%20b", True), ("https://x.example.com/%5B", True),
    ("https://*.example.com/*", False), ("https://example.com/**", False), ("https://foo*.example.com/a", False),
    ("https://x.example.com/*.json", False), ("https://localhost/a.json", False), ("https://foo.localhost/a.json", False),
    ("https://127.0.0.1/a.json", False), ("https://10.0.0.1/a.json", False), ("https://169.254.169.254/a", False),
    ("https://2130706433/a", False), ("https://127.1/a.json", False), ("https://224.0.0.1/a", False),
    ("https://192.88.99.1/a", False), ("https://[::1]/a.json", False), ("https://[::ffff:8.8.8.8]/a", False),
    ("https://[64:ff9b::1]/a", False), ("https://u:p@x.example.com/a.json", False), ("https://x.example.com//a", False),
    ("https://x.example.com/a/../b", False), ("https://x.example.com/./b", False), ("https://x.example.com/a%2e", False),
    ("https://x.example.com/a%2Fb", False), ("https://x.example.com/a%25b", False), ("https://x.example.com/a%0ab", False),
    ("https://x.example.com/a[b", False), ("https://x.example.com./a", False), ("https://x.example.com:0/a", False),
    ("https://x.example.com:/a", False), ("https://x.example.com:99999/a", False),
])
def test_cimd_policy_url_patterns(cimd_client, cimd_pool, pattern, accepted):
    pid, cid = cimd_pool
    call = {"UserPoolId": pid, "ClientId": cid, "PolicyName": "p", "URLPatterns": [pattern]}
    if accepted:
        assert cimd_client.create_cimd_policy(**call)["CIMDPolicy"]["URLPatterns"] == [pattern]
    else:
        assert _error(cimd_client.create_cimd_policy, **call) == (
            "InvalidParameterException", f"'{pattern}' is not a valid CIMD policy URL pattern")


def test_cimd_in_the_discovery_document(cimd_client, cimd_pool):
    pid, cid = cimd_pool

    def discovery():
        return json.loads(_get(f"{ENDPOINT}/{pid}/.well-known/openid-configuration")[2])

    before = discovery()
    assert before["token_endpoint_auth_methods_supported"] == ["client_secret_basic", "client_secret_post", "none"]
    assert "client_id_metadata_document_supported" not in before
    policy = cimd_client.create_cimd_policy(UserPoolId=pid, ClientId=cid, PolicyName="p",
                                            URLPatterns=["https://x.example.com/a.json"])["CIMDPolicy"]
    assert discovery() == {**before, "client_id_metadata_document_supported": True}
    cimd_client.delete_cimd_policy(UserPoolId=pid, CIMDPolicyId=policy["CIMDPolicyId"])
    assert discovery() == before


def test_cimd_sign_in_refresh_and_revoke(monkeypatch, metadata_site):
    """The address is the access token's client_id and the ID token's aud, before and after a refresh; the lifetimes,
    scopes and rotation are the policy's app client's."""
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    url = metadata_site.url("/client.json")

    tokens = pool.sign_in(url, scope=f"openid {_CIMD_RESOURCE}/read", redirect_uri="http://localhost:54321/callback")
    status, refreshed = pool.refresh(url, tokens["refresh_token"])
    assert status == 200
    for answer in (tokens, refreshed):
        access, identity = (_decode_jwt_claims(answer[k]) for k in ("access_token", "id_token"))
        assert access["client_id"] == identity["aud"] == url
        assert "aud" not in access and set(access["scope"].split()) == {"openid", f"{_CIMD_RESOURCE}/read"}
        assert (answer["expires_in"], access["exp"] - access["iat"], identity["exp"] - identity["iat"]) == (300, 300, 600)
    assert refreshed["refresh_token"] != tokens["refresh_token"]
    assert pool.refresh(url, tokens["refresh_token"]) == (400, {"error": "invalid_grant"})
    assert metadata_site.fetched == ["/client.json"]

    assert pool.revoke(url, refreshed["refresh_token"]) == 200
    assert pool.refresh(url, refreshed["refresh_token"]) == (400, {"error": "invalid_grant"})

    # Only a refresh token can be revoked, and its session outlives the attempt.
    again = pool.sign_in(url)
    for token, client_id, answer in ((again["access_token"], url, 400), (again["id_token"], url, 400),
                                     (again["access_token"], pool.client, 401)):
        assert pool.revoke(client_id, token) == answer
    assert pool.refresh(url, again["refresh_token"])[0] == 200

    # Without a scope, all the app client's scopes are granted.
    every = pool.sign_in(url, scope=None)
    assert set(_decode_jwt_claims(every["access_token"])["scope"].split()) == {
        "openid", "email", f"{_CIMD_RESOURCE}/read"}


def test_cimd_resource_is_the_access_token_audience(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    url = metadata_site.url("/client.json")
    tokens = pool.sign_in(url, resource=_CIMD_RESOURCE)
    _, refreshed = pool.refresh(url, tokens["refresh_token"])
    for answer in (tokens, refreshed):
        access = _decode_jwt_claims(answer["access_token"])
        assert (access["client_id"], access["aud"]) == (url, _CIMD_RESOURCE)
        assert _decode_jwt_claims(answer["id_token"])["aud"] == url
    assert pool.token(pool.code(url, resource="https://other.example.com")) == (400, {"error": "invalid_grant"})


def test_cimd_refresh_token_is_bound_to_the_address_and_the_app_client(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    other = pool.add_client()
    policy = pool.policy(f"{metadata_site.base}/*")
    url, second = metadata_site.url("/client.json"), metadata_site.url("/second.json")
    token = pool.sign_in(url)["refresh_token"]

    for client_id, error in ((pool.client, "invalid_grant"), (other, "invalid_grant"), (second, "invalid_grant"),
                             ("https://no.example.com/a.json", "invalid_client"), (None, "invalid_client")):
        assert pool.refresh(client_id, token) == (400, {"error": error}), client_id
        assert pool.revoke(client_id, token) == 401, client_id
    assert pool.refresh(url, token, client_secret="x") == (400, {"error": "invalid_client"})
    assert pool.revoke(url, token, client_secret="x") == 401
    # The API takes neither the token nor the address.
    assert pool.call("RevokeToken", ClientId=pool.client, Token=token) == (
        "UnauthorizedException", "Invalid client or secret")
    assert pool.call("GetTokensFromRefreshToken", ClientId=pool.client, RefreshToken=token) == (
        "NotAuthorizedException", "Invalid Refresh Token")
    for action, members in (("RevokeToken", {"Token": token}), ("GetTokensFromRefreshToken", {"RefreshToken": token}),
                            ("InitiateAuth", {"AuthFlow": "REFRESH_TOKEN_AUTH",
                                              "AuthParameters": {"REFRESH_TOKEN": token}})):
        assert pool.call(action, ClientId=url, **members) == ("InvalidParameterException", (
            f"1 validation error detected: Value '{url}' at 'clientId' failed to satisfy constraint: "
            r"Member must satisfy regular expression pattern: [\w+-]+"))
    assert pool.refresh(url, "garbage") == (400, {"error": "invalid_grant"})
    assert pool.revoke(url, "garbage") == 200

    # Moving the policy to another app client ends the sessions of the first; moving it back restores them.
    def assign(client):
        pool.call("UpdateCIMDPolicy", UserPoolId=pool.id, CIMDPolicyId=policy, ClientId=client,
                  URLPatterns=[f"{metadata_site.base}/*"])

    assign(other)
    assert pool.refresh(url, token) == (400, {"error": "invalid_grant"})
    assert pool.revoke(url, token) == 401
    assign(pool.client)
    status, tokens = pool.refresh(url, token)
    assert status == 200

    pool.call("DeleteCIMDPolicy", UserPoolId=pool.id, CIMDPolicyId=policy)
    assert pool.refresh(url, tokens["refresh_token"]) == (400, {"error": "invalid_client"})
    assert pool.revoke(url, tokens["refresh_token"]) == 401
    assert pool.authorize(url)[0] == "error: invalid_request"


def test_cimd_token_request_mismatches(monkeypatch, metadata_site):
    """Another client, redirect URI or verifier spends the code; a request that names no client leaves it."""
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    url, second = metadata_site.url("/client.json"), metadata_site.url("/second.json")
    mismatch = {"error": "unauthorized_client", "error_description": "invalid_client"}
    for change, answer in (
        ({"client_id": pool.client}, mismatch), ({"client_id": second}, mismatch),
        ({"redirect_uri": "http://localhost/callback"},
         {"error": "unauthorized_client", "error_description": "invalid_redirect"}),
        ({"code_verifier": "x" * 43}, {"error": "invalid_request"}),
        ({"code_verifier": None}, {"error": "invalid_request", "error_description": "invalid_code_verifier"}),
    ):
        form = pool.code(url)
        assert pool.token({**form, **change}) == (400, answer), change
        assert pool.token(form) == (400, {"error": "invalid_grant"}), change

    form = pool.code(url)
    for change in ({"client_id": None}, {"client_id": "https://no.example.com/a.json"}, {"client_secret": "x"}):
        assert pool.token({**form, **change}) == (400, {"error": "invalid_client"}), change
    basic = base64.b64encode(f"{urllib.parse.quote(url, safe='')}:".encode()).decode()
    assert pool.token({**form, "client_id": None}, authorization=f"Basic {basic}") == (400, {"error": "invalid_client"})
    assert pool.token({**form, "redirect_uri": None}) == (
        400, {"error": "invalid_request", "error_description": "invalid_redirect"})
    assert pool.token(form)[0] == 200
    assert pool.token({"grant_type": "client_credentials", "client_id": url}) == (400, {"error": "unauthorized_client"})


def test_cimd_authorize_errors(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    no_flow = pool.add_client(AllowedOAuthFlowsUserPoolClient=False, AllowedOAuthFlows=[], AllowedOAuthScopes=[],
                              CallbackURLs=[])
    pool.policy(f"{metadata_site.base}/noflow/*", client=no_flow)
    url = metadata_site.url("/client.json")
    for extra, outcome in (
        ({}, "sign-in"), ({"code_challenge": None, "code_challenge_method": None}, "sign-in"),
        ({"redirect_uri": "http://127.0.0.1:9/callback"}, "sign-in"),
        ({"redirect_uri": "http://localhost:8765/other"}, "error: redirect_mismatch"),
        ({"redirect_uri": "https://localhost:8765/callback"}, "error: redirect_mismatch"),
        ({"redirect_uri": "https://app.example.com:8443/cb"}, "error: redirect_mismatch"),
        ({"redirect_uri": "https://base.example.com/cb"}, "error: redirect_mismatch"),
        ({"redirect_uri": None}, "error: redirect_mismatch"),
        ({"response_type": None}, "error: Required parameters missing"),
        ({"response_type": "token"}, "error: unauthorized_client"),
        ({"response_type": "zzz"}, "error: invalid_request"),
        ({"scope": "openid phone"}, f"{_CIMD_CALLBACK}?error_description=invalid_scope&state=st&error=invalid_scope"),
        ({"code_challenge_method": "plain"},
         f"{_CIMD_CALLBACK}?error_description=unsupported_code_challenge_method&state=st&error=invalid_request"),
        ({"code_challenge_method": None},
         f"{_CIMD_CALLBACK}?error_description=missing_required_code_challenge_parameter&state=st&error=invalid_request"),
    ):
        assert pool.authorize(url, **extra)[0] == outcome, extra
    assert pool.authorize(metadata_site.url("/noflow/a.json"))[0] == (
        f"{_CIMD_CALLBACK}?error_description=unauthorized_client&state=st&error=invalid_request")


def test_cimd_address_is_matched_to_a_policy_before_anything_is_fetched(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/a/*")
    for path in ("/b/client.json", "/A/client.json", "/a/", "/a//client.json", "/a/../b/client.json",
                 "/a/%63lient.json", "/a/client.json?x=1", "/a/client.json#x"):
        address = metadata_site.url(path)
        assert pool.authorize(address)[0] == "error: invalid_request", path
        assert pool.refresh(address, "x") == (400, {"error": "invalid_client"}), path
    assert pool.authorize(metadata_site.url("/a/client.json").replace("https:", "http:"))[0] == "error: invalid_request"
    assert metadata_site.fetched == []
    assert pool.authorize(metadata_site.url("/a/b/client.json"))[0] == "sign-in"


@pytest.mark.parametrize("closer, wider, path", [
    ("{site}/q/ok.json", "{site}/q/*", "/q/ok.json"),
    ("{site}/q/*", "{wild}/q/ok.json", "/q/ok.json"),
    ("{site}/q/a/*", "{site}/q/*", "/q/a/ok.json"),
    ("{site}/q/*/ok.json", "{site}/q/*", "/q/a/ok.json"),
    ("{site}/q/a/*", "{site}/q/*/b/c/ok.json", "/q/a/b/c/ok.json"),
    ("{wild}/q/ok.json", "{wider}/q/ok.json", "/q/ok.json"),
    ("{wild}/q/ok.json", "{middle}/q/ok.json", "/q/ok.json"),
])
def test_cimd_closest_policy_wins(monkeypatch, metadata_site, closer, wider, path):
    pool = _CimdPool(monkeypatch)
    port = metadata_site.base.rsplit(":", 1)[1]
    names = {"site": metadata_site.base, "wild": f"https://*.example.com:{port}", "wider": f"https://*.com:{port}",
             "middle": f"https://docs.*.com:{port}"}
    url = metadata_site.url(path)
    openid_only = pool.add_client(AllowedOAuthScopes=["openid"])
    for policies in ([(closer, pool.client), (wider, openid_only)], [(wider, openid_only), (closer, pool.client)]):
        ids = [pool.policy(pattern.format(**names), client=client) for pattern, client in policies]
        assert pool.authorize(url, scope="openid email")[0] == "sign-in"
        for policy_id in ids:
            pool.call("DeleteCIMDPolicy", UserPoolId=pool.id, CIMDPolicyId=policy_id)


@pytest.mark.parametrize("changes, outcome", [
    ({"client_name": ..., "response_types": ..., "scope": 5}, "sign-in"),
    ({"client_id": ...}, "error: invalid_request"),
    ({"client_id": "https://other.example.com/x.json"}, "error: invalid_request"),
    ({"redirect_uris": ...}, "error: invalid_request"), ({"redirect_uris": []}, "error: invalid_request"),
    ({"redirect_uris": _CIMD_CALLBACK}, "error: invalid_request"),
    ({"token_endpoint_auth_method": ...}, "error: invalid_request"),
    ({"token_endpoint_auth_method": "private_key_jwt"}, "error: invalid_request"),
    ({"client_secret": "x"}, "error: invalid_request"), ({"response_types": "code"}, "error: invalid_request"),
    ({"grant_types": "authorization_code"}, "error: invalid_request"),
    ({"grant_types": ["refresh_token"]}, "error: unauthorized_client"),
    ({"grant_types": ["implicit"]}, "error: unauthorized_client"),
])
def test_cimd_document_members(monkeypatch, metadata_site, changes, outcome):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    assert pool.authorize(metadata_site.url("/client.json", **changes))[0] == outcome


@pytest.mark.parametrize("uri, accepted", [
    ("com.example.app:/cb", True), ("com.example.app://cb", True), ("http://[::1]:3000/cb", True),
    ("http://localhost:3000/callback", True), ("https://app.example.com/cb?a=b", True), ("HTTPS://app.example.com/cb", True),
    ("http://app.example.com/cb", False), ("http://127.0.0.2/cb", False), ("http://localhost.example.com/cb", False),
    ("https://app.example.com/cb#x", False), ("https://u:p@app.example.com/cb", False), ("myapp://cb", False),
    ("javascript:a@example.com", False), ("data:text/html,x", False), ("file:///etc/x", False),
    ("vbscript://x/y", False), ("notauri", False), (5, False), (None, False),
])
def test_cimd_document_redirect_uris(monkeypatch, metadata_site, uri, accepted):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    url = metadata_site.url("/client.json", redirect_uris=[uri, _CIMD_CALLBACK])
    assert pool.authorize(url)[0] == ("sign-in" if accepted else "error: invalid_request")


@pytest.mark.parametrize("grants, refreshes", [
    (["authorization_code", "refresh_token", "urn:ietf:params:oauth:grant-type:jwt-bearer"], True),
    (["authorization_code"], False), ([], False), (..., False), (["client_credentials"], False),
])
def test_cimd_document_without_the_refresh_grant_gets_no_refresh_token(monkeypatch, metadata_site, grants, refreshes):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    assert ("refresh_token" in pool.sign_in(metadata_site.url("/client.json", grant_types=grants))) is refreshes


@pytest.mark.parametrize("answer, accepted", [
    ({"pad": 5120}, True), ({"pad": 5121}, False), ({"status": 201}, False), ({"status": 404}, False),
    ({"status": 302, "Location": "/client.json"}, False), ({"X-Delay": "1.5"}, False), ({"body": "<html>"}, False),
    ({"X-Delay": "0.3", "X-Pieces": "2"}, True), ({"X-Delay": "0.8", "X-Pieces": "3"}, False),
    ({"body": "[]"}, False), ({"Content-Type": "text/plain"}, False), ({"Content-Type": "text/json"}, False),
    ({"Content-Type": "application/json; charset=utf-8"}, True), ({"Content-Type": "image/foo+json"}, True),
])
def test_cimd_document_responses(monkeypatch, metadata_site, answer, accepted):
    pool = _CimdPool(monkeypatch)
    policy = pool.policy(f"{metadata_site.base}/*")
    metadata_site.url("/client.json")
    url = metadata_site.url("/tested.json", pad="")
    status, body = answer.pop("status", 200), metadata_site.answers["/tested.json"][2].decode()
    if "pad" in answer:
        body = body.replace('"pad": ""', f'"pad": "{"x" * (answer.pop("pad") - len(body))}"')
    metadata_site.answer("/tested.json", answer.pop("body", body), status, **answer)
    assert pool.authorize(url)[0] == ("sign-in" if accepted else "error: invalid_request")
    # One request, no redirect followed, and only a valid document is cached.
    assert metadata_site.fetched[0] == "/tested.json" and "/client.json" not in metadata_site.fetched
    assert list(pool.cached(policy)) == ([url] if accepted else [])


def test_cimd_document_cache(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    policy = pool.policy(f"{metadata_site.base}/*", CacheDuration=200000)
    now = int(time.time())
    for header, seconds in ((None, 200000), ("public, max-age=90000", 90000), ("max-age=60", 200000),
                            ("max-age=31536000", 31536000), ("max-age=31536001", 200000), ("no-store", 200000),
                            ("max-age=100000, s-maxage=300000", 100000)):
        url = metadata_site.url("/client.json")
        if header:
            metadata_site.answer("/client.json", metadata_site.answers["/client.json"][2].decode(),
                                 **{"Cache-Control": header})
        assert pool.authorize(url)[0] == "sign-in"
        assert 0 <= pool.cached(policy)[url] - now - seconds < 30, header
        state = {"UserPoolId": pool.id, "CIMDPolicyId": policy, "URL": url}
        pool.call("UpdateClientMetadataURLState", **state, Action="INVALIDATE")
        assert pool.cached(policy) == {}

    assert pool.call("UpdateClientMetadataURLState", **state, Action="REFRESH") == (
        "CachedCIMDURLDoesNotExistException", f"URL {url} is not cached for user pool {pool.id}.")
    assert pool.authorize(url)[0] == "sign-in"
    metadata_site.answer("/client.json", "", 500)
    # The cached document serves on, also after a refresh that fails.
    assert pool.call("UpdateClientMetadataURLState", **state, Action="REFRESH") == (
        "InvalidParameterException", f"Unable to retrieve a valid client metadata document from {url}")
    assert pool.authorize(url)[0] == "sign-in"
    pool.call("UpdateClientMetadataURLState", **state, Action="INVALIDATE")
    assert pool.authorize(url)[0] == "error: invalid_request"
    assert pool.call("UpdateClientMetadataURLState", **{**state, "URL": "https://zz.example.com/a.json"},
                     Action="REFRESH") == ("ResourceNotFoundException", (
                         f"CIMD policy {policy} does not exist in user pool {pool.id}, "
                         "or URL https://zz.example.com/a.json matches no CIMD policy in it."))


def test_cimd_policy_fetches_the_documents_it_names_and_survives_unreachable_ones(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    url = metadata_site.url("/client.json")
    policy = pool.policy("https://unreachable.example.com/a.json", url, f"{metadata_site.base}/other/*")
    deadline = time.time() + 10
    while not pool.cached(policy) and time.time() < deadline:
        time.sleep(0.05)
    assert list(pool.cached(policy)) == [url]
    assert pool.authorize("https://unreachable.example.com/a.json")[0] == "error: invalid_request"
    assert pool.authorize(url)[0] == "sign-in"
    assert metadata_site.fetched == ["/client.json"]


def test_cimd_pool_is_the_one_whose_domain_is_asked(monkeypatch, metadata_site):
    """Two pools may accept the same address; the domain in the request says which signs in."""
    first = _CimdPool(monkeypatch)
    url = metadata_site.url("/client.json")
    first.policy(url)
    second = _CimdPool.__new__(_CimdPool)
    second.mod, second.call = first.mod, first.call
    second.id = second.call("CreateUserPool", PoolName="second")["UserPool"]["Id"]
    second.call("CreateUserPoolDomain", UserPoolId=second.id, Domain="cimd-second", ManagedLoginVersion=2)
    second.client = second.add_client(AllowedOAuthScopes=["openid"])
    second.policy(f"{metadata_site.base}/*")
    assert first.authorize(url, scope="openid email")[0] == "sign-in"
    assert "error=invalid_scope" in first.authorize(
        url, scope="openid email", host="cimd-second.auth.us-east-1.amazoncognito.com")[0]
    assert _decode_jwt_claims(first.sign_in(url)["access_token"])["iss"].endswith(first.id)
    # The same prefix in another region names neither pool, so the closest match signs in.
    assert first.authorize(url, scope="openid email", host="cimd-second.auth.eu-west-1.amazoncognito.com")[0] == "sign-in"


def test_cimd_federated_sign_in_and_logout(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    pool.call("CreateIdentityProvider", UserPoolId=pool.id, ProviderName="Idp", ProviderType="OIDC", ProviderDetails={
        "client_id": "x", "client_secret": "y", "oidc_issuer": "https://idp.example.com", "authorize_scopes": "openid",
        "attributes_request_method": "GET", "authorize_url": "https://idp.example.com/authorize",
        "token_url": "https://idp.example.com/token", "attributes_url": "https://idp.example.com/userinfo",
        "jwks_uri": "https://idp.example.com/jwks"})
    pool.policy(f"{metadata_site.base}/*", client=pool.add_client(SupportedIdentityProviders=["Idp"]))
    url = metadata_site.url("/client.json")
    assert pool.authorize(url)[0].startswith("https://idp.example.com/authorize?")
    assert pool.authorize(url, redirect_uri="https://bad.example.com/x")[0] == "error: redirect_mismatch"

    # A logout_uri is not followed for these clients: AWS redirects to its own /login with the query as sent.
    status, headers, _ = pool.mod.handle_logout("GET", "/logout", {"host": pool.host}, {
        "client_id": url, "logout_uri": "https://base.example.com/out"})
    assert (status, headers["Location"]) == (302, f"/login?client_id={url}&logout_uri=https://base.example.com/out")
    assert "Set-Cookie" not in headers
    _, headers, _ = pool.mod.handle_logout("GET", "/logout", {"host": pool.host, "cookie": "cognito=x"}, {"client_id": url})
    assert headers["Set-Cookie"].startswith('cognito="";')


def test_cimd_logout_ends_the_session_beside_an_unparsable_cookie(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    url = metadata_site.url("/client.json")
    pool.authorize(url)
    _, headers, _ = pool.mod.handle_login_submit("POST", "/login", {"host": pool.host}, _urlencode(
        {**pool.query, "username": "alice", "password": "Passw0rd!"}).encode(), {})
    cookie = 'prefs={"a":1}; cognito=stale; ' + headers["Set-Cookie"].split(";")[0]

    def authorize():
        return pool.mod.handle_oauth2_authorize("GET", "/oauth2/authorize", {"host": pool.host, "cookie": cookie}, pool.query)[0]

    assert authorize() == 302
    _, headers, _ = pool.mod.handle_logout("GET", "/logout", {"host": pool.host, "cookie": cookie}, {"client_id": url})
    assert headers["Set-Cookie"].startswith('cognito="";')
    assert authorize() == 200


def test_cimd_code_is_bound_to_the_app_client(monkeypatch, metadata_site):
    """A code got before the policy moved to another app client is refused, also once it moved back."""
    pool = _CimdPool(monkeypatch)
    policy = pool.policy(f"{metadata_site.base}/*")
    form = pool.code(metadata_site.url("/client.json"))
    for client, answer in ((pool.add_client(), {"error": "unauthorized_client", "error_description": "invalid_client"}),
                           (pool.client, {"error": "invalid_grant"})):
        pool.call("UpdateCIMDPolicy", UserPoolId=pool.id, CIMDPolicyId=policy, ClientId=client,
                  URLPatterns=[f"{metadata_site.base}/*"])
        assert pool.token(form) == (400, answer)


def test_cimd_federated_tokens(monkeypatch, metadata_site):
    """A sign-in through an external provider keeps the PKCE challenge, and its tokens refresh in their own pool
    where another accepts the same address."""
    pool = _CimdPool(monkeypatch)
    pool.call("CreateIdentityProvider", UserPoolId=pool.id, ProviderName="Saml", ProviderType="SAML",
              ProviderDetails={"IDPSSOEndpoint": "https://idp.example.com/sso", "MetadataURL": "https://idp.example.com/m"},
              AttributeMapping={"email": "email"})
    pool.policy(f"{metadata_site.base}/*", client=pool.add_client(SupportedIdentityProviders=["Saml"]))
    url = metadata_site.url("/client.json")
    rival = pool.call("CreateUserPool", PoolName="rival")["UserPool"]["Id"]
    rival_client = pool.call("CreateUserPoolClient", UserPoolId=rival, ClientName="app")["UserPoolClient"]["ClientId"]
    pool.call("CreateCIMDPolicy", UserPoolId=rival, ClientId=rival_client, PolicyName="p", URLPatterns=[url])

    def code():
        location, verifier = pool.authorize(url)
        relay = _parse_qs(urlparse(location).query)["RelayState"][0]
        _, headers, _ = pool.mod._saml2_idp_response(_urlencode({
            "RelayState": relay, "SAMLResponse": _build_mock_saml_response("bob@example.com", {})}).encode(), {})
        return {"grant_type": "authorization_code", "client_id": url, "redirect_uri": _CIMD_CALLBACK,
                "code": _parse_qs(urlparse(headers["Location"]).query)["code"][0], "code_verifier": verifier}

    assert pool.token({**code(), "code_verifier": None}) == (
        400, {"error": "invalid_request", "error_description": "invalid_code_verifier"})
    assert pool.token({**code(), "code_verifier": "x" * 43}) == (400, {"error": "invalid_request"})
    status, tokens = pool.token(code())
    assert status == 200
    pool.host = "localhost:4566"
    for _ in range(2):
        status, tokens = pool.refresh(url, tokens["refresh_token"])
        assert (status, tokens.get("expires_in")) == (200, 300)
        assert _decode_jwt_claims(tokens["access_token"])["iss"].endswith(pool.id)


def test_cimd_pool_with_a_deleted_app_client_gives_way(monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    url = metadata_site.url("/client.json")
    orphan = pool.call("CreateUserPool", PoolName="orphan")["UserPool"]["Id"]
    gone = pool.call("CreateUserPoolClient", UserPoolId=orphan, ClientName="app")["UserPoolClient"]["ClientId"]
    pool.call("CreateCIMDPolicy", UserPoolId=orphan, ClientId=gone, PolicyName="p", URLPatterns=[url])
    pool.call("DeleteUserPoolClient", UserPoolId=orphan, ClientId=gone)
    pool.policy(f"{metadata_site.base}/*")
    assert pool.authorize(url, host="localhost:4566")[0] == "sign-in"


def test_oauth2_refresh_checks_the_secret_of_another_pools_client(monkeypatch):
    """A refresh token sent with a confidential client of another pool and a wrong secret is refused."""
    pool = _CimdPool(monkeypatch)
    token = pool.sign_in(pool.client, redirect_uri="https://base.example.com/cb")["refresh_token"]
    other = pool.call("CreateUserPool", PoolName="other")["UserPool"]["Id"]
    secret = pool.call("CreateUserPoolClient", UserPoolId=other, ClientName="app",
                       GenerateSecret=True)["UserPoolClient"]["ClientId"]
    assert pool.refresh(secret, token, client_secret="wrong")[1]["error"] == "invalid_client"


def test_cimd_user_info_refuses_the_access_token(monkeypatch, metadata_site):
    """AWS refuses the token at /oauth2/userInfo, where a plain client's is answered."""
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    token = pool.sign_in(metadata_site.url("/client.json"))["access_token"]
    status, _, body = pool.mod.handle_oauth2_userinfo("GET", "/oauth2/userInfo", {"authorization": f"Bearer {token}"}, b"", {})
    assert (status, json.loads(body)) == (
        401, {"error": "invalid_token", "error_description": "Access token format is not valid"})


@pytest.mark.parametrize("value, message", [
    ("86400", "STRING_VALUE can not be converted to an Integer"),
    (True, "TRUE_VALUE can not be converted to an Integer"),
])
def test_cimd_policy_cache_duration_of_the_wrong_type(monkeypatch, value, message):
    pool = _CimdPool(monkeypatch)
    assert pool.call("CreateCIMDPolicy", UserPoolId=pool.id, ClientId=pool.client, PolicyName="p",
                     URLPatterns=["https://x.example.com/a.json"], CacheDuration=value) == (
                         "SerializationException", message)


def test_cimd_state_survives_a_restart(_enable_persistence, monkeypatch, metadata_site):
    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    url = metadata_site.url("/client.json")
    token = pool.sign_in(url)["refresh_token"]
    _cognito_round_trip(pool.mod)
    metadata_site.answers.clear()
    assert pool.refresh(url, token)[0] == 200


def test_cimd_classic_hosted_ui_refuses_the_address(monkeypatch, metadata_site):
    """A classic hosted UI domain refuses a metadata address (eu-north-1, 2026-12-29)."""
    pool = _CimdPool(monkeypatch)
    pool.call("UpdateUserPoolDomain", UserPoolId=pool.id, Domain=pool.domain, ManagedLoginVersion=1)
    pool.policy(f"{metadata_site.base}/*")
    assert pool.authorize(metadata_site.url("/client.json"))[0] == "error: invalid_request"
    assert pool.authorize(pool.client, redirect_uri="https://base.example.com/cb")[0] == "sign-in"


def test_cimd_document_is_fetched_as_idp_config(monkeypatch, metadata_site):
    """AWS fetches the document with the User-Agent Amazon/IdPConfig (eu-north-1, 2026-12-29)."""
    agents = []
    real = urllib.request.Request

    def request(url, *args, headers=None, **kwargs):
        agents.append((headers or {}).get("User-Agent"))
        return real(url, *args, headers=headers or {}, **kwargs)

    pool = _CimdPool(monkeypatch)
    pool.policy(f"{metadata_site.base}/*")
    monkeypatch.setattr(urllib.request, "Request", request)
    assert pool.authorize(metadata_site.url("/client.json"))[0] == "sign-in"
    assert agents == ["Amazon/IdPConfig"]


def test_cimd_error_and_login_pages_on_the_server():
    """/error and /login answer on the gateway for a client_id, and stay S3 paths without one."""
    status, _, body = _get(f"{ENDPOINT}/error?error=redirect_mismatch&client_id=https%3A%2F%2Fx.example.com%2Fa.json")
    assert status == 400 and "redirect_mismatch" in body.decode()
    status, headers, _ = _get(f"{ENDPOINT}/login?client_id=https://x.example.com/a.json&response_type=code",
                              follow_redirects=False)
    assert (status, headers["location"]) == (
        302, "/error?error=invalid_request&client_id=https%3A%2F%2Fx.example.com%2Fa.json")
    assert b"An error was encountered" not in _get(f"{ENDPOINT}/error")[2]


# ---------------------------------------------------------------------------
# Tests — USER_AUTH through the user pools API (us-east-1, 2026-12-28 and 2026-12-29)
# ---------------------------------------------------------------------------

_USER_AUTH_PASSWORD = "Correct1!"


class _UserAuthPool:
    def __init__(self, cognito_idp, users=("alice",), **pool_options):
        self.idp = cognito_idp
        self.id = cognito_idp.create_user_pool(PoolName="user-auth", **pool_options)["UserPool"]["Id"]
        self.client = self.add_client()
        for name in users:
            self.add_user(name)

    def add_client(self, flows=("ALLOW_USER_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"), **options):
        return self.idp.create_user_pool_client(
            UserPoolId=self.id, ClientName="app", ExplicitAuthFlows=list(flows), **options)["UserPoolClient"]["ClientId"]

    def add_user(self, name, permanent=True):
        self.idp.admin_create_user(UserPoolId=self.id, Username=name, MessageAction="SUPPRESS", TemporaryPassword=_USER_AUTH_PASSWORD)
        if permanent:
            self.idp.admin_set_user_password(UserPoolId=self.id, Username=name, Password=_USER_AUTH_PASSWORD, Permanent=True)

    def start(self, username="alice", client=None, **params):
        return {"ClientId": client or self.client, "AuthFlow": "USER_AUTH",
                "AuthParameters": {"USERNAME": username, **params}}

    def initiate(self, *args, **params):
        return self.idp.initiate_auth(**self.start(*args, **params))

    def answer(self, session, username="alice", client=None, challenge="SELECT_CHALLENGE", **responses):
        return {"ClientId": client or self.client, "ChallengeName": challenge, "Session": session,
                "ChallengeResponses": {"USERNAME": username, **responses}}

    def respond(self, session, **kwargs):
        return self.idp.respond_to_auth_challenge(**self.answer(session, **kwargs))


@pytest.fixture
def user_auth_pool(cognito_idp):
    made = []

    def make(**kwargs):
        made.append(_UserAuthPool(cognito_idp, **kwargs))
        return made[-1]

    yield make
    for p in made:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


def test_user_auth_select_password(user_auth_pool):
    p = user_auth_pool()
    started = p.initiate()
    assert started["ChallengeName"] == "SELECT_CHALLENGE"
    assert started["ChallengeParameters"] == {}
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    assert "AccessToken" in p.respond(started["Session"], ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)["AuthenticationResult"]


def test_user_auth_admin_calls(user_auth_pool):
    p = user_auth_pool()
    started = p.idp.admin_initiate_auth(UserPoolId=p.id, **p.start())
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    done = p.idp.admin_respond_to_auth_challenge(
        UserPoolId=p.id, **p.answer(started["Session"], ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD))
    assert "AccessToken" in done["AuthenticationResult"]


def test_user_auth_preferred_password(user_auth_pool):
    p = user_auth_pool()
    assert "AccessToken" in p.initiate(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)["AuthenticationResult"]
    assert _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD") == (
        "InvalidParameterException", "Missing required parameter PASSWORD")
    assert _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD", PASSWORD="Wrong1!x") == (
        "NotAuthorizedException", "Incorrect username or password.")
    assert _error(p.initiate, PREFERRED_CHALLENGE="NOPE") == (
        "InvalidParameterException", "The preferred challenge must be one of the supported challenges. "
        "[PASSWORD, PASSWORD_SRP, SMS_OTP, EMAIL_OTP, WEB_AUTHN]")
    # A supported challenge the user cannot take falls back to the choice.
    assert p.initiate(PREFERRED_CHALLENGE="EMAIL_OTP")["ChallengeName"] == "SELECT_CHALLENGE"


@pytest.mark.parametrize("preferred,with_session", [(True, True), (True, False), (False, True)])
def test_user_auth_password_srp(user_auth_pool, preferred, with_session):
    p = user_auth_pool()
    a, big_a = _srp_a()
    srp_a = format(big_a, "x")
    if preferred:
        started = p.initiate(PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=srp_a)
    else:
        started = p.respond(p.initiate()["Session"], ANSWER="PASSWORD_SRP", SRP_A=srp_a)
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"
    request = _srp_answer(p.id, p.client, started, a, big_a, _USER_AUTH_PASSWORD)
    if with_session:
        request["Session"] = started["Session"]
    assert "AccessToken" in p.idp.respond_to_auth_challenge(**request)["AuthenticationResult"]


def test_user_auth_srp_a_is_validated(user_auth_pool):
    p = user_auth_pool()
    missing = ("InvalidParameterException", "Missing required parameter SRP_A")
    assert _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD_SRP") == missing
    assert _error(p.respond, session=p.initiate()["Session"], ANSWER="PASSWORD_SRP") == missing
    assert "Value 'zz' at 'sRPA'" in _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A="zz")[1]


def test_user_auth_session_is_spent_by_an_accepted_choice(user_auth_pool):
    p = user_auth_pool()
    session = p.initiate()["Session"]
    unavailable = ("InvalidParameterException", "The selected challenge is not available.")
    spent = ("NotAuthorizedException", "Invalid session for the user, session can only be used once.")
    assert _error(p.respond, session=session) == ("InvalidParameterException", "Missing required parameter ANSWER")
    assert _error(p.respond, session=session, ANSWER="SMS_OTP") == unavailable
    assert _error(p.respond, session=session, ANSWER="PASSWORD", PASSWORD="Wrong1!x") == (
        "NotAuthorizedException", "Incorrect username or password.")
    assert _error(p.respond, session=session, ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD) == spent


def test_user_auth_session_expires(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid, _, _ = _password_client_with_users(call, "alice")
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="choice",
               ExplicitAuthFlows=["ALLOW_USER_AUTH"])["UserPoolClient"]["ClientId"]
    session = call("InitiateAuth", ClientId=cid, AuthFlow="USER_AUTH", AuthParameters={"USERNAME": "alice"})["Session"]
    mod._challenge_sessions[session]["expires_at"] = 0
    assert call("RespondToAuthChallenge", ClientId=cid, ChallengeName="SELECT_CHALLENGE", Session=session,
                ChallengeResponses={"USERNAME": "alice", "ANSWER": "PASSWORD", "PASSWORD": "Passw0rd!"}) == (
        "NotAuthorizedException", "Invalid session for the user, session is expired.")


def test_user_auth_session_belongs_to_one_user_and_client(user_auth_pool):
    p = user_auth_pool(users=("alice", "bob"))
    mismatch = ("CodeMismatchException", "Invalid code or auth state for the user.")
    session = p.initiate()["Session"]
    choice = {"ANSWER": "PASSWORD", "PASSWORD": _USER_AUTH_PASSWORD}
    assert _error(p.respond, session=session, username="bob", **choice) == mismatch
    assert _error(p.respond, session=session, client=p.add_client(), **choice) == mismatch
    assert _error(p.respond, session="x" * 40, **choice) == ("CodeMismatchException", "Invalid code/session provided")
    request = p.answer(session, **choice)
    del request["Session"]
    assert _error(p.idp.respond_to_auth_challenge, **request) == (
        "InvalidParameterException", "Missing required parameter Session")
    # It cannot be redeemed as a custom challenge either (eu-north-1 capture).
    assert _error(p.respond, session=session, challenge="CUSTOM_CHALLENGE", ANSWER="x") == (
        "NotAuthorizedException", "Invalid session for the user.")


def test_user_auth_accepts_an_alias_and_the_username_it_resolves_to(user_auth_pool):
    p = user_auth_pool(users=(), UsernameAttributes=["email"])
    p.add_user("kim@example.com")
    username = p.idp.admin_get_user(UserPoolId=p.id, Username="kim@example.com")["Username"]
    for name in ("kim@example.com", username):
        session = p.initiate("kim@example.com")["Session"]
        assert "AuthenticationResult" in p.respond(session, username=name, ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)


def test_user_auth_request_errors(user_auth_pool):
    p = user_auth_pool(users=("alice", "off"))
    refused = ("InvalidParameterException", "USER_AUTH flow not enabled for this client")
    assert _error(p.initiate, client=p.add_client(["ALLOW_USER_PASSWORD_AUTH"])) == refused
    assert _error(p.initiate, client=p.add_client([])) == refused
    assert _error(p.idp.admin_initiate_auth, UserPoolId=p.id, **p.start(client=p.add_client([]))) == refused
    assert _error(p.idp.initiate_auth, ClientId=p.client, AuthFlow="USER_AUTH", AuthParameters={}) == (
        "InvalidParameterException", "Missing required parameter auth parameters.")
    assert _error(p.idp.initiate_auth, ClientId=p.client, AuthFlow="USER_AUTH",
                  AuthParameters={"PREFERRED_CHALLENGE": "PASSWORD"}) == (
        "InvalidParameterException", "Missing required parameter USERNAME")
    assert _error(p.initiate, username="ghost") == ("UserNotFoundException", "User does not exist.")
    session = p.initiate("off")["Session"]
    p.idp.admin_disable_user(UserPoolId=p.id, Username="off")
    disabled = ("NotAuthorizedException", "User is disabled.")
    assert _error(p.initiate, username="off") == disabled
    assert _error(p.respond, session=session, username="off", ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD) == disabled
    p.idp.sign_up(ClientId=p.client, Username="new", Password=_USER_AUTH_PASSWORD)
    unconfirmed = ("UserNotConfirmedException", "User is not confirmed.")
    assert _error(p.initiate, username="new") == unconfirmed
    # A client that hides users offers the choice, and refuses only the password (eu-north-1 capture).
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    assert p.initiate("new", client=hiding)["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    assert _error(p.initiate, username="new", client=hiding, PREFERRED_CHALLENGE="PASSWORD",
                  PASSWORD=_USER_AUTH_PASSWORD) == unconfirmed


def test_user_auth_hides_unknown_users(user_auth_pool):
    p = user_auth_pool()
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    known, unknown = p.initiate(client=hiding), p.initiate("ghost", client=hiding)
    assert unknown["ChallengeName"] == known["ChallengeName"]
    assert unknown["AvailableChallenges"] == known["AvailableChallenges"]
    wrong = ("NotAuthorizedException", "Incorrect username or password.")
    assert _error(p.respond, session=unknown["Session"], username="ghost", client=hiding,
                  ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD) == wrong
    assert _error(p.initiate, username="ghost", client=hiding, PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD) == wrong
    a, big_a = _srp_a()
    srp = p.initiate("ghost", client=hiding, PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=format(big_a, "x"))
    responses = _srp_responses(p.id, srp["ChallengeParameters"], _USER_AUTH_PASSWORD, a, big_a)
    assert _error(p.idp.respond_to_auth_challenge, ClientId=hiding, ChallengeName="PASSWORD_VERIFIER",
                  ChallengeResponses=responses) == wrong


def test_user_auth_hiding_client_and_a_disabled_user(user_auth_pool):
    """AWS offers a disabled user the choice, then says it is disabled."""
    p = user_auth_pool(users=("off@example.com",), UsernameAttributes=["email"])
    hiding = p.add_client(["ALLOW_USER_AUTH", "ALLOW_USER_SRP_AUTH"], PreventUserExistenceErrors="ENABLED")
    name, disabled = "off@example.com", ("NotAuthorizedException", "User is disabled.")
    before = p.initiate(name, client=hiding)["Session"]
    p.idp.admin_disable_user(UserPoolId=p.id, Username=name)
    started = p.initiate(name, client=hiding)
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    for session in (started["Session"], before):
        assert _error(p.respond, session=session, username=name, client=hiding, ANSWER="PASSWORD",
                      PASSWORD=_USER_AUTH_PASSWORD) == disabled
    assert _error(p.initiate, username=name, client=hiding, PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD) == disabled

    a, big_a = _srp_a()
    srp_a = format(big_a, "x")
    session = p.initiate(name, client=hiding)["Session"]
    for challenge in (p.initiate(name, client=hiding, PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=srp_a),
                      p.respond(session, username=name, client=hiding, ANSWER="PASSWORD_SRP", SRP_A=srp_a),
                      p.idp.initiate_auth(ClientId=hiding, AuthFlow="USER_SRP_AUTH",
                                          AuthParameters={"USERNAME": name, "SRP_A": srp_a})):
        assert _error(p.idp.respond_to_auth_challenge, **_srp_answer(p.id, hiding, challenge, a, big_a, "Wrong1!x")) == (
            "NotAuthorizedException", "Incorrect username or password.")
        assert _error(p.idp.respond_to_auth_challenge, **_srp_answer(p.id, hiding, challenge, a, big_a, _USER_AUTH_PASSWORD)) == disabled


def test_srp_sign_in_of_a_user_disabled_meanwhile(user_auth_pool):
    p = user_auth_pool()
    a, big_a = _srp_a()
    started = p.initiate(PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=format(big_a, "x"))
    p.idp.admin_disable_user(UserPoolId=p.id, Username="alice")
    assert _error(p.idp.respond_to_auth_challenge, **_srp_answer(p.id, p.client, started, a, big_a, _USER_AUTH_PASSWORD)) == (
        "NotAuthorizedException", "User is disabled.")


def test_user_auth_answered_for_an_unknown_or_deleted_user(user_auth_pool):
    p = user_auth_pool(users=("alice", "gone"))
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    sessions = {(client, name): p.initiate(name, client=client)["Session"]
                for client in (p.client, hiding) for name in ("alice", "gone")}
    p.idp.admin_delete_user(UserPoolId=p.id, Username="gone")
    for (client, name), session in sessions.items():
        assert _error(p.respond, session=session, client=client, username="gone" if name == "gone" else "ghost",
                      ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD) == (
            "CodeMismatchException", "Invalid code or auth state for the user.")


def test_user_auth_does_not_take_the_sub(user_auth_pool):
    p = user_auth_pool()
    sub = next(a["Value"] for a in p.idp.admin_get_user(UserPoolId=p.id, Username="alice")["UserAttributes"]
               if a["Name"] == "sub")
    unknown = ("UserNotFoundException", "User does not exist.")
    assert _error(p.initiate, username=sub) == unknown
    answer = {"username": sub, "ANSWER": "PASSWORD", "PASSWORD": _USER_AUTH_PASSWORD}
    assert _error(p.respond, session=p.initiate()["Session"], **answer) == unknown
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    assert _error(p.respond, session=p.initiate(client=hiding)["Session"], client=hiding, **answer) == (
        "NotAuthorizedException", "Incorrect username or password.")


def test_user_without_a_password_cannot_sign_in_with_one(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid, _, _ = _password_client_with_users(call, "fed")
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="all", ExplicitAuthFlows=[
        "ALLOW_USER_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_USER_SRP_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH",
    ])["UserPoolClient"]["ClientId"]
    # As a federated sign-in stores it.
    mod._user_pools[pid]["_users"]["fed"]["_password"] = ""
    password, srp = {"PASSWORD": "Anything1!"}, {"SRP_A": format(_srp_a()[1], "x")}
    refused = ("InvalidParameterException", "Invalid input given")
    for flow, params in (("USER_PASSWORD_AUTH", password), ("USER_SRP_AUTH", srp)):
        assert call("InitiateAuth", ClientId=cid, AuthFlow=flow, AuthParameters={"USERNAME": "fed", **params}) == refused
    assert call("AdminInitiateAuth", UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                AuthParameters={"USERNAME": "fed", **password}) == refused
    for params in (password, {"PREFERRED_CHALLENGE": "PASSWORD", **password}, {"PREFERRED_CHALLENGE": "PASSWORD_SRP", **srp}):
        assert call("InitiateAuth", ClientId=cid, AuthFlow="USER_AUTH", AuthParameters={"USERNAME": "fed", **params}) == refused


def test_user_auth_temporary_password_asks_for_a_new_one(user_auth_pool):
    p = user_auth_pool(users=())
    p.add_user("temp", permanent=False)
    done = p.respond(p.initiate("temp")["Session"], username="temp", ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)
    assert done["ChallengeName"] == "NEW_PASSWORD_REQUIRED"


def test_user_auth_password_goes_on_to_mfa(user_auth_pool):
    p = user_auth_pool()
    p.idp.set_user_pool_mfa_config(UserPoolId=p.id, MfaConfiguration="OPTIONAL",
                                   SoftwareTokenMfaConfiguration={"Enabled": True})
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    access = p.initiate(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)["AuthenticationResult"]["AccessToken"]
    secret = p.idp.associate_software_token(AccessToken=access)["SecretCode"]
    p.idp.verify_software_token(AccessToken=access, UserCode=_totp_code(secret))
    p.idp.set_user_mfa_preference(AccessToken=access, SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})
    started = p.initiate()
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    challenge = p.respond(started["Session"], ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)
    assert challenge["ChallengeName"] == "SOFTWARE_TOKEN_MFA"
    done = p.respond(challenge["Session"], challenge="SOFTWARE_TOKEN_MFA", SOFTWARE_TOKEN_MFA_CODE=_totp_code(secret))
    assert "AccessToken" in done["AuthenticationResult"]


@pytest.mark.auth_contract
def test_user_auth_public_calls_need_no_credentials(cognito_idp):
    # botocore sends both calls unsigned.
    p = _UserAuthPool(cognito_idp)
    try:
        started = cognito_idp.initiate_auth(**p.start())
        done = cognito_idp.respond_to_auth_challenge(
            **p.answer(started["Session"], ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD))
        assert "AccessToken" in done["AuthenticationResult"]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


def test_user_auth_email_otp_pool(user_auth_pool):
    """A pool with EMAIL_OTP offers it, starts it alone when it is the only factor (eu-north-1 capture)."""
    p = user_auth_pool(users=(), Policies={"SignInPolicy": {"AllowedFirstAuthFactors": ["PASSWORD", "EMAIL_OTP"]}})
    email = [{"Name": "email", "Value": "ann@example.com"}, {"Name": "email_verified", "Value": "true"}]
    p.idp.admin_create_user(UserPoolId=p.id, Username="ann", MessageAction="SUPPRESS", TemporaryPassword=_USER_AUTH_PASSWORD,
                            UserAttributes=email)
    p.idp.admin_set_user_password(UserPoolId=p.id, Username="ann", Password=_USER_AUTH_PASSWORD, Permanent=True)
    started = p.initiate("ann")
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD", "EMAIL_OTP"]
    otp = p.respond(started["Session"], username="ann", ANSWER="EMAIL_OTP")
    assert otp["ChallengeName"] == "EMAIL_OTP"
    assert otp["ChallengeParameters"] == {"CODE_DELIVERY_DELIVERY_MEDIUM": "EMAIL", "CODE_DELIVERY_DESTINATION": "a***@e***"}
    assert _error(p.respond, session=otp["Session"], username="ann", challenge="EMAIL_OTP", EMAIL_OTP_CODE="000000") == (
        "CodeMismatchException", "Invalid code or auth state for the user.")
    done = p.respond(otp["Session"], username="ann", challenge="EMAIL_OTP", EMAIL_OTP_CODE="123456")
    assert "AccessToken" in done["AuthenticationResult"]
    assert _error(p.respond, session=otp["Session"], username="ann", challenge="EMAIL_OTP", EMAIL_OTP_CODE="123456") == (
        "NotAuthorizedException", "Invalid session for the user, session can only be used once.")
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    ghost = p.initiate("ghost", client=hiding)
    assert (ghost["ChallengeName"], ghost["AvailableChallenges"]) == ("EMAIL_OTP", ["EMAIL_OTP"])
    assert ghost["ChallengeParameters"]["CODE_DELIVERY_DESTINATION"].startswith("g***@")
    assert _error(p.respond, session=ghost["Session"], username="ghost", client=hiding, challenge="EMAIL_OTP",
                  EMAIL_OTP_CODE="123456") == ("CodeMismatchException", "Invalid code or auth state for the user.")


# ---------------------------------------------------------------------------
# Tests — passkeys and their pool configuration (us-east-1, 2026-12-28 and 2026-12-29)
# ---------------------------------------------------------------------------

_USER_PRESENT, _USER_VERIFIED, _ATTESTED = 0x01, 0x04, 0x40


class _Authenticator:
    """A software passkey: builds what navigator.credentials returns in a browser."""

    def __init__(self, rp_id="localhost", origin="http://localhost:3000", algorithm=-7):
        self.rp_id, self.origin, self.algorithm = rp_id, origin, algorithm
        self.key = (ec.generate_private_key(ec.SECP256R1()) if algorithm == -7
                    else rsa.generate_private_key(65537, 2048))
        self.raw_id = secrets.token_bytes(32)
        self.id = _b64url(self.raw_id)
        self.user_handle = None
        self.count = 0

    def _cose_key(self):
        numbers = self.key.public_key().public_numbers()
        if self.algorithm == -7:
            return {1: 2, 3: -7, -1: 1, -2: numbers.x.to_bytes(32, "big"), -3: numbers.y.to_bytes(32, "big")}
        return {1: 3, 3: -257, -1: numbers.n.to_bytes(256, "big"), -2: numbers.e.to_bytes(3, "big")}

    def _client_data(self, options, type_, overrides):
        return json.dumps({"type": type_, "challenge": options["challenge"], "origin": self.origin,
                           "crossOrigin": False, **overrides}).encode()

    def _auth_data(self, flags, count):
        return hashlib.sha256(self.rp_id.encode()).digest() + struct.pack(">BI", flags, count)

    def _credential(self, response, attachment):
        return {"id": self.id, "rawId": self.id, "type": "public-key", "authenticatorAttachment": attachment,
                "clientExtensionResults": {}, "response": response}

    def create(self, options, flags=_USER_PRESENT | _USER_VERIFIED, aaguid="00" * 16, cose_key=None,
               transports=("internal",), attachment="platform", **client_data):
        self.user_handle = options["user"]["id"]
        auth_data = (self._auth_data(flags | _ATTESTED, self.count) + bytes.fromhex(aaguid)
                     + struct.pack(">H", len(self.raw_id)) + self.raw_id + cbor2.dumps(cose_key or self._cose_key()))
        return self._credential({
            "clientDataJSON": _b64url(self._client_data(options, "webauthn.create", client_data)),
            "attestationObject": _b64url(cbor2.dumps({"fmt": "none", "attStmt": {}, "authData": auth_data})),
            "transports": list(transports),
        }, attachment)

    def get(self, options, flags=_USER_PRESENT | _USER_VERIFIED, count=None, tamper=False, **client_data):
        """The assertion as the JSON string RespondToAuthChallenge takes."""
        if count is None:
            self.count = count = self.count + 1
        data = self._client_data(options, "webauthn.get", client_data)
        auth_data = self._auth_data(flags, count)
        signed = auth_data + hashlib.sha256(data).digest() + (b"!" if tamper else b"")
        signature = (self.key.sign(signed, ec.ECDSA(hashes.SHA256())) if self.algorithm == -7
                     else self.key.sign(signed, padding.PKCS1v15(), hashes.SHA256()))
        response = {"clientDataJSON": _b64url(data), "authenticatorData": _b64url(auth_data), "signature": _b64url(signature)}
        if self.user_handle:
            response["userHandle"] = self.user_handle
        return json.dumps(self._credential(response, "platform"))


_INVALID_PARAMETER = "InvalidParameterException"
_TOTP_ON = {"Enabled": True}
_MULTI_FACTOR = "MULTI_FACTOR_WITH_USER_VERIFICATION"


def _first_factor_policies(*factors):
    return {"PasswordPolicy": {"MinimumLength": 8}, "SignInPolicy": {"AllowedFirstAuthFactors": list(factors)}}


@pytest.fixture
def mfa_config_pool(cognito_idp):
    made = []

    def make(**options):
        made.append(cognito_idp.create_user_pool(PoolName="passkeys", **options)["UserPool"]["Id"])
        return made[-1]

    yield make
    for pid in made:
        cognito_idp.delete_user_pool(UserPoolId=pid)


def _mfa_config(response):
    return {k: v for k, v in response.items() if k != "ResponseMetadata"}


# -- Pool configuration

def test_mfa_config_is_replaced_not_merged(cognito_idp, mfa_config_pool):
    pid = mfa_config_pool()
    full = {"MfaConfiguration": "OPTIONAL", "SoftwareTokenMfaConfiguration": _TOTP_ON,
            "WebAuthnConfiguration": {"RelyingPartyId": "localhost", "UserVerification": "required",
                                      "FactorConfiguration": _MULTI_FACTOR}}
    assert _mfa_config(cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, **full)) == full
    webauthn = {"RelyingPartyId": "example.com"}
    replaced = {"MfaConfiguration": "OFF", "WebAuthnConfiguration": {**webauthn, "FactorConfiguration": "SINGLE_FACTOR"}}
    assert _mfa_config(cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, WebAuthnConfiguration=webauthn)) == replaced
    assert _mfa_config(cognito_idp.get_user_pool_mfa_config(UserPoolId=pid)) == replaced
    assert _mfa_config(cognito_idp.set_user_pool_mfa_config(UserPoolId=pid)) == {"MfaConfiguration": "OFF"}


@pytest.mark.parametrize("request_,message", [
    ({"SoftwareTokenMfaConfiguration": _TOTP_ON},
     "Invalid MFA configuration given, can't turn off MFA and configure an MFA together."),
    ({"MfaConfiguration": "OFF", "SoftwareTokenMfaConfiguration": {"Enabled": False}},
     "Invalid MFA configuration given, can't turn off MFA and configure an MFA together."),
    ({"MfaConfiguration": "ON"},
     "Invalid MFA Configuration given. SMS MFA, Email MFA, or Software Token MFA must be enabled."),
    ({"MfaConfiguration": "OPTIONAL"},
     "Invalid MFA Configuration given. SMS MFA, Email MFA, or Software Token MFA must be enabled."),
])
def test_mfa_config_refusals_leave_the_pool_alone(cognito_idp, mfa_config_pool, request_, message):
    pid = mfa_config_pool()
    assert _error(cognito_idp.set_user_pool_mfa_config, UserPoolId=pid, **request_) == (_INVALID_PARAMETER, message)
    assert _mfa_config(cognito_idp.get_user_pool_mfa_config(UserPoolId=pid)) == {"MfaConfiguration": "OFF"}


def test_mfa_methods_need_a_sender(cognito_idp, mfa_config_pool):
    pid = mfa_config_pool()
    set_config = cognito_idp.set_user_pool_mfa_config
    together = "Invalid MFA configuration given, can't turn off MFA and configure an MFA together."
    no_email = ("Cannot set EmailMfaConfiguration when user pool EmailConfiguration contains an EmailSendingAccount of "
                "COGNITO_DEFAULT. Update the value of EmailSendingAccount.")
    no_sms = "Invalid SMS MFA configuration given, external id and a valid caller arn are required."
    for mfa, email in (("OFF", together), ("OPTIONAL", no_email), ("ON", no_email)):
        for block in ({}, {"Message": "{####}", "Subject": "s"}):
            assert _error(set_config, UserPoolId=pid, MfaConfiguration=mfa, EmailMfaConfiguration=block) == (_INVALID_PARAMETER, email)
        assert _error(set_config, UserPoolId=pid, MfaConfiguration=mfa, SmsMfaConfiguration={}) == (_INVALID_PARAMETER, no_sms)
    assert _error(set_config, UserPoolId=pid, MfaConfiguration="OPTIONAL", SoftwareTokenMfaConfiguration=_TOTP_ON,
                  EmailMfaConfiguration={}) == (_INVALID_PARAMETER, no_email)
    sms = {"SmsConfiguration": {"SnsCallerArn": "arn:aws:iam::000000000000:role/sms", "ExternalId": "id"}}
    assert set_config(UserPoolId=pid, MfaConfiguration="OPTIONAL", SmsMfaConfiguration=sms)["SmsMfaConfiguration"] == sms


def test_mfa_config_reads_null_as_left_out(monkeypatch):
    # boto3 does not send null.
    _, call = _idp_in_process(monkeypatch, auth=False)
    pid = call("CreateUserPool", PoolName="null")["UserPool"]["Id"]
    webauthn = {"RelyingPartyId": "localhost"}
    expected = {"MfaConfiguration": "OFF", "WebAuthnConfiguration": {**webauthn, "FactorConfiguration": "SINGLE_FACTOR"}}
    for sent in ({"WebAuthnConfiguration": {**webauthn, "UserVerification": None}},
                 {"WebAuthnConfiguration": {**webauthn, "FactorConfiguration": None}},
                 {"WebAuthnConfiguration": webauthn, "MfaConfiguration": None, "SoftwareTokenMfaConfiguration": None}):
        assert call("SetUserPoolMfaConfig", UserPoolId=pid, **sent) == expected


def test_turning_mfa_off_with_an_update_keeps_its_blocks(cognito_idp, mfa_config_pool):
    pid = mfa_config_pool()
    cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, MfaConfiguration="OPTIONAL", SoftwareTokenMfaConfiguration=_TOTP_ON)
    cognito_idp.update_user_pool(UserPoolId=pid, MfaConfiguration="OFF")
    kept = _mfa_config(cognito_idp.get_user_pool_mfa_config(UserPoolId=pid))
    assert kept == {"MfaConfiguration": "OFF", "SoftwareTokenMfaConfiguration": _TOTP_ON}
    assert _error(cognito_idp.set_user_pool_mfa_config, UserPoolId=pid, **kept)[1].startswith("Invalid MFA configuration")


@pytest.mark.parametrize("tier,factors", [("LITE", ["PASSWORD", "EMAIL_OTP"]), ("ESSENTIALS", ["EMAIL_OTP"]), ("LITE", None)])
def test_pool_saved_before_the_sign_in_policy_was_checked(monkeypatch, tier, factors):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid = call("CreateUserPool", PoolName="old", UserPoolTier=tier)["UserPool"]["Id"]
    stored = mod._user_pools[pid]["Policies"] = {"PasswordPolicy": {"MinimumLength": 8}}
    if factors:
        stored["SignInPolicy"] = {"AllowedFirstAuthFactors": factors}

    def described():
        return call("DescribeUserPool", UserPoolId=pid)["UserPool"]["Policies"]

    assert described()["SignInPolicy"] == {"AllowedFirstAuthFactors": factors or ["PASSWORD"]}
    assert call("UpdateUserPool", UserPoolId=pid, UserPoolTags={"a": "b"}) == {}
    assert call("UpdateUserPool", UserPoolId=pid, Policies={"PasswordPolicy": {"MinimumLength": 9}}) == {}
    assert described() == {"PasswordPolicy": {"MinimumLength": 9},
                           "SignInPolicy": {"AllowedFirstAuthFactors": factors or ["PASSWORD"]}}
    if factors:
        assert isinstance(call("UpdateUserPool", UserPoolId=pid, Policies=_first_factor_policies(*factors)), tuple)


@pytest.mark.parametrize("rp_id", ["localhost", "LOCALHOST", "127.0.0.1", "sub.example.com"])
def test_relying_party_id_accepted(cognito_idp, mfa_config_pool, rp_id):
    out = cognito_idp.set_user_pool_mfa_config(UserPoolId=mfa_config_pool(), WebAuthnConfiguration={"RelyingPartyId": rp_id})
    assert out["WebAuthnConfiguration"]["RelyingPartyId"] == rp_id


@pytest.mark.parametrize("config,message", [
    ({"RelyingPartyId": "http://localhost"}, "RelyingPartyId contains invalid characters"),
    ({"RelyingPartyId": "localhost:3000"}, "RelyingPartyId contains invalid characters"),
    ({"RelyingPartyId": "a_b.com"}, "RelyingPartyId contains invalid characters"),
    ({"RelyingPartyId": "com"}, "RelyingPartyId must not be part of public-suffix-list"),
    ({"RelyingPartyId": "x" * 128},
     f"1 validation error detected: Value '{'x' * 128}' at 'webAuthnConfiguration.relyingPartyId' failed to satisfy "
     "constraint: Member must have length less than or equal to 127"),
    ({"RelyingPartyId": "localhost", "UserVerification": "discouraged"},
     "1 validation error detected: Value 'discouraged' at 'webAuthnConfiguration.userVerification' failed to satisfy "
     "constraint: Member must satisfy enum value set: [preferred, required]"),
    ({"RelyingPartyId": "localhost", "FactorConfiguration": "X"},
     "1 validation error detected: Value 'X' at 'webAuthnConfiguration.factorConfiguration' failed to satisfy "
     "constraint: Member must satisfy enum value set: [MULTI_FACTOR_WITH_USER_VERIFICATION, SINGLE_FACTOR]"),
])
def test_webauthn_configuration_refused(cognito_idp, mfa_config_pool, config, message):
    assert _error(cognito_idp.set_user_pool_mfa_config, UserPoolId=mfa_config_pool(), WebAuthnConfiguration=config) == (
        _INVALID_PARAMETER, message)


def test_required_mfa_needs_multi_factor_passkeys(cognito_idp, mfa_config_pool):
    required = {"MfaConfiguration": "ON", "SoftwareTokenMfaConfiguration": _TOTP_ON}
    single = {**required, "WebAuthnConfiguration": {"RelyingPartyId": "localhost"}}
    multi = {**required, "WebAuthnConfiguration": {"RelyingPartyId": "localhost", "FactorConfiguration": _MULTI_FACTOR}}
    allowing = mfa_config_pool(Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"))
    assert _error(cognito_idp.set_user_pool_mfa_config, UserPoolId=allowing, **single) == (
        _INVALID_PARAMETER, "Cannot set WebAuthn factor configuration to SINGLE_FACTOR if MFA is required and WebAuthn is an "
        "allowed first auth factor.")
    cognito_idp.set_user_pool_mfa_config(UserPoolId=allowing, **multi)

    assert _error(cognito_idp.set_user_pool_mfa_config, UserPoolId=mfa_config_pool(Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN")),
                  **required)[1].startswith("Cannot set WebAuthn factor configuration to SINGLE_FACTOR")
    assert _error(cognito_idp.set_user_pool_mfa_config, UserPoolId=mfa_config_pool(Policies=_first_factor_policies("PASSWORD", "EMAIL_OTP")),
                  **required) == (
        _INVALID_PARAMETER, "Only PASSWORD and WEB_AUTHN (if configured) can be enabled as an auth factor if MFA is enabled.")

    pid = mfa_config_pool()
    assert _error(cognito_idp.update_user_pool, UserPoolId=pid, MfaConfiguration="ON") == (
        _INVALID_PARAMETER, "Cannot turn MFA functionality ON, once the user pool has been created.")
    cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, **single)
    update = {"UserPoolId": pid, "MfaConfiguration": "ON"}
    for factors, message in [
        (("PASSWORD", "WEB_AUTHN"),
         "WEB_AUTHN cannot be used as an auth factor when MFA is enabled if not configured for MFA."),
        (("PASSWORD", "EMAIL_OTP"),
         "Only PASSWORD and WEB_AUTHN (if configured) can be enabled as an auth factor if MFA is enabled."),
        (("WEB_AUTHN",), "Password needs to be enabled as one of the authFactor if MFA is enabled."),
    ]:
        assert _error(cognito_idp.update_user_pool, Policies=_first_factor_policies(*factors), **update) == (_INVALID_PARAMETER, message)
    cognito_idp.set_user_pool_mfa_config(UserPoolId=pid, **multi)
    cognito_idp.update_user_pool(Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"), **update)


def test_sign_in_policy_default_and_update(cognito_idp, mfa_config_pool):
    def factors(pid):
        pool = cognito_idp.describe_user_pool(UserPoolId=pid)["UserPool"]
        return pool["Policies"]["SignInPolicy"]["AllowedFirstAuthFactors"]

    assert factors(mfa_config_pool()) == ["PASSWORD"]
    assert factors(mfa_config_pool(Policies={"PasswordPolicy": {"MinimumLength": 9}})) == ["PASSWORD"]
    pid = mfa_config_pool(Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"))
    cognito_idp.update_user_pool(UserPoolId=pid, Policies={"PasswordPolicy": {"MinimumLength": 9}})
    assert factors(pid) == ["PASSWORD", "WEB_AUTHN"]


def test_sign_in_policy_needs_the_password(cognito_idp, mfa_config_pool):
    refused = (_INVALID_PARAMETER, "Password should be configured as one of the allowed first auth factors.")
    assert _error(cognito_idp.create_user_pool, PoolName="none", Policies=_first_factor_policies("EMAIL_OTP")) == refused
    assert _error(cognito_idp.update_user_pool, UserPoolId=mfa_config_pool(), Policies=_first_factor_policies("WEB_AUTHN")) == refused


def test_lite_plan_has_no_passwordless_sign_in(cognito_idp, mfa_config_pool):
    message = "The following features need to be disabled for the LITE pricing tier configured: Passwordless Sign-In"
    policies = _first_factor_policies("PASSWORD", "WEB_AUTHN")
    feature = ("FeatureUnavailableInTierException", message)
    assert _error(cognito_idp.create_user_pool, PoolName="lite", UserPoolTier="LITE", Policies=policies) == feature
    assert _error(cognito_idp.update_user_pool, UserPoolId=mfa_config_pool(UserPoolTier="LITE"), Policies=policies) == feature
    assert _error(cognito_idp.update_user_pool, UserPoolId=mfa_config_pool(Policies=policies), UserPoolTier="LITE",
                  Policies=policies) == ("TierChangeNotAllowedException", message)


# -- Registration

class _PasskeyPool(_UserAuthPool):
    """A pool with passkeys on localhost and a signed-in alice."""

    def __init__(self, cognito_idp, webauthn=None, **options):
        super().__init__(cognito_idp, **{"Policies": _first_factor_policies("PASSWORD", "WEB_AUTHN"), **options})
        self.configure(**(webauthn or {}))
        self.token = self.sign_in()

    def configure(self, **webauthn):
        self.idp.set_user_pool_mfa_config(
            UserPoolId=self.id, WebAuthnConfiguration={"RelyingPartyId": "localhost", **webauthn})

    def sign_in(self, username="alice"):
        return self.initiate(username, PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)[
            "AuthenticationResult"]["AccessToken"]

    def options(self, token=None):
        return self.idp.start_web_authn_registration(AccessToken=token or self.token)["CredentialCreationOptions"]

    def complete(self, credential, token=None):
        return self.idp.complete_web_authn_registration(AccessToken=token or self.token, Credential=credential)

    def register(self, authenticator=None, token=None, **overrides):
        authenticator = authenticator or _Authenticator()
        self.complete(authenticator.create(self.options(token), **overrides), token)
        return authenticator

    def credentials(self, **kwargs):
        return self.idp.list_web_authn_credentials(AccessToken=self.token, **kwargs)["Credentials"]


@pytest.fixture
def passkeys(cognito_idp):
    made = []

    def make(**kwargs):
        made.append(_PasskeyPool(cognito_idp, **kwargs))
        return made[-1]

    yield make
    for p in made:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


def test_registration_options(passkeys):
    p = passkeys()
    sub = next(a["Value"] for a in p.idp.get_user(AccessToken=p.token)["UserAttributes"] if a["Name"] == "sub")
    options = p.options()
    challenge = options.pop("challenge")
    assert len(base64.urlsafe_b64decode(challenge + "==")) == 16
    assert options == {
        "rp": {"id": "localhost", "name": "localhost"},
        "user": {"id": base64.urlsafe_b64encode(sub.encode()).rstrip(b"=").decode(), "name": "alice", "displayName": "alice"},
        "pubKeyCredParams": [{"type": "public-key", "alg": -7}, {"type": "public-key", "alg": -257}],
        "timeout": 60000,
        "excludeCredentials": [],
        "authenticatorSelection": {"requireResidentKey": True, "residentKey": "required", "userVerification": "preferred"},
    }
    first, second = p.register(), p.register()
    p.configure(UserVerification="required")
    options = p.options()
    assert options["excludeCredentials"] == [{"type": "public-key", "id": a.id} for a in (second, first)]
    assert options["authenticatorSelection"]["userVerification"] == "required"


def test_registration_shows_the_sign_in_alias(cognito_idp):
    p = _UserAuthPool(cognito_idp, users=("kim@example.com",), UsernameAttributes=["email"],
              Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"))
    try:
        cognito_idp.set_user_pool_mfa_config(UserPoolId=p.id, WebAuthnConfiguration={"RelyingPartyId": "localhost"})
        token = p.initiate("kim@example.com", PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)[
            "AuthenticationResult"]["AccessToken"]
        options = cognito_idp.start_web_authn_registration(AccessToken=token)["CredentialCreationOptions"]
        assert options["user"]["name"] == options["user"]["displayName"] == "kim@example.com"
    finally:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


@pytest.mark.parametrize("options,expected", [
    ({}, {"FriendlyCredentialName": "Device-bound Passkey", "AuthenticatorAttachment": "platform"}),
    ({"attachment": "cross-platform", "transports": ["usb"]},
     {"FriendlyCredentialName": "Roaming passkey", "AuthenticatorAttachment": "cross-platform",
      "AuthenticatorTransports": ["usb"]}),
    ({"attachment": None}, {"FriendlyCredentialName": "Passkey"}),
    ({"aaguid": "fbfc3007154e4ecc8c0b6e020557d7bd", "transports": ["internal", "hybrid"]},
     {"FriendlyCredentialName": "iCloud Keychain", "AuthenticatorAttachment": "platform",
      "AuthenticatorTransports": ["hybrid", "internal"]}),
    ({"aaguid": "ea9b8d664d011d213ce4b6b48cb575d4"},
     {"FriendlyCredentialName": "Google Password Manager", "AuthenticatorAttachment": "platform"}),
])
def test_registered_passkey_is_listed(passkeys, options, expected):
    p = passkeys()
    credential = (authenticator := _Authenticator()).create(p.options(), **options)
    if credential["authenticatorAttachment"] is None:
        del credential["authenticatorAttachment"]
    p.complete(credential)
    listed, = p.credentials()
    listed.pop("CreatedAt")
    assert listed == {"CredentialId": authenticator.id, "RelyingPartyId": "localhost",
                      "AuthenticatorTransports": ["internal"], **expected}
    assert p.idp.get_user_auth_factors(AccessToken=p.token)["ConfiguredUserAuthFactors"] == ["PASSWORD", "WEB_AUTHN"]


def test_registration_accepts_rs256_and_nothing_else_new(passkeys):
    p = passkeys()
    p.register(_Authenticator(algorithm=-257))
    ed25519 = {1: 1, 3: -8, -1: 6, -2: bytes(32)}
    assert _error(p.register, cose_key=ed25519) == (_INVALID_PARAMETER, "Credential data is not valid")


@pytest.mark.parametrize("overrides,code,message", [
    ({"challenge": "eHh4eHh4eHh4eHh4eHh4eA"}, "WebAuthnChallengeNotFoundException",
     "The challenge does not exist or has expired"),
    ({"type": "webauthn.get"}, "WebAuthnCredentialNotSupportedException",
     "Client data type should be 'create' on registration"),
    ({"origin": "https://evil.com"}, "WebAuthnOriginNotAllowedException", "The origin is not allowed"),
    ({"origin": "http://127.0.0.1:3000"}, "WebAuthnOriginNotAllowedException", "The origin is not allowed"),
    ({"origin": "http://app.localhost:3000"}, "WebAuthnOriginNotAllowedException", "The origin is not allowed"),
    ({"crossOrigin": True}, "WebAuthnOriginNotAllowedException", "Cross origin is not allowed"),
    ({"flags": 0}, "WebAuthnCredentialNotSupportedException", "User presence is required"),
])
def test_registration_refused(passkeys, overrides, code, message):
    p = passkeys()
    assert _error(p.register, **overrides) == (code, message)
    assert p.credentials() == []


def test_registration_checks_relying_party_and_user_verification(passkeys):
    p = passkeys()
    assert _error(p.register, authenticator=_Authenticator(rp_id="evil.com")) == (
        "WebAuthnRelyingPartyMismatchException", "Credential's relying party id does not match with the configured value")
    p.register(flags=_USER_PRESENT)
    p.configure(UserVerification="required")
    assert _error(p.register, flags=_USER_PRESENT) == (
        "WebAuthnCredentialNotSupportedException", "User verification is required")


@pytest.mark.parametrize("origin,allowed", [
    ("https://example.com", True), ("https://app.example.com", True), ("https://example.com:8443", True),
    ("android:apk-key-hash:abc", True), ("http://example.com", False), ("https://badexample.com", False),
    ("https://com", False), ("not-an-origin", False),
])
def test_registration_origin_on_a_domain(passkeys, origin, allowed):
    p = passkeys(webauthn={"RelyingPartyId": "example.com"})
    authenticator = _Authenticator("example.com", origin)
    if allowed:
        p.register(authenticator)
    else:
        assert _error(p.register, authenticator=authenticator) == (
            "WebAuthnOriginNotAllowedException", "The origin is not allowed")


def _damage_client_data(credential, **changes):
    client_data = json.loads(base64.urlsafe_b64decode(credential["response"]["clientDataJSON"] + "=="))
    client_data = {k: v for k, v in {**client_data, **changes}.items() if v != "drop"}
    credential["response"]["clientDataJSON"] = _b64url(json.dumps(client_data).encode())


def _damage_attestation(credential, **changes):
    attestation = cbor2.loads(base64.urlsafe_b64decode(credential["response"]["attestationObject"] + "=="))
    attestation = {k: v for k, v in {**attestation, **changes}.items() if v != "drop"}
    credential["response"]["attestationObject"] = _b64url(cbor2.dumps(attestation))


@pytest.mark.parametrize("damage", [
    lambda c: c.clear(),
    lambda c: c.pop("response"),
    lambda c: c.pop("rawId"),
    lambda c: c.update(rawId=5),
    lambda c: c.update(rawId="!!"),
    lambda c: c.update(authenticatorAttachment=["platform"]),
    lambda c: c.update(authenticatorAttachment=5),
    lambda c: c["response"].pop("transports"),
    lambda c: c["response"].update(transports=[1]),
    lambda c: c["response"].update(transports=["foo"]),
    lambda c: c["response"].update(transports="internal"),
    lambda c: c["response"].update(attestationObject="AAAA"),
    lambda c: c["response"].update(attestationObject="!"),
    lambda c: c["response"].update(clientDataJSON=None),
    lambda c: c["response"].update(clientDataJSON=_b64url(b"[]")),
    lambda c: _damage_client_data(c, challenge=[]),
    lambda c: _damage_client_data(c, challenge="drop"),
    lambda c: _damage_client_data(c, origin=None),
    lambda c: _damage_client_data(c, type=[]),
    lambda c: _damage_client_data(c, crossOrigin=[]),
    lambda c: _damage_attestation(c, authData="x"),
    lambda c: _damage_attestation(c, fmt="drop"),
    lambda c: _damage_attestation(c, fmt="zzz"),
    lambda c: _damage_attestation(c, attStmt=[]),
])
def test_registration_refuses_malformed_credentials(passkeys, damage):
    p = passkeys()
    credential = _Authenticator().create(p.options())
    damage(credential)
    assert _error(p.complete, credential=credential) == (_INVALID_PARAMETER, "Credential data is not valid")


@pytest.mark.parametrize("cose_key", [[1], "key", {}])
def test_registration_refuses_a_malformed_key(passkeys, cose_key):
    p = passkeys()
    authenticator = _Authenticator()
    authenticator._cose_key = lambda: cose_key
    assert _error(p.register, authenticator=authenticator) == (_INVALID_PARAMETER, "Credential data is not valid")


def test_registration_accepts_loose_credentials(passkeys):
    p = passkeys()

    def listed(**changes):
        credential = _Authenticator().create(p.options(), attachment=changes.pop("attachment", "platform"),
                                             transports=changes.pop("transports", ("internal",)))
        credential.update(changes)
        p.complete(credential)
        found = p.credentials()[0]
        return {k: found.get(k) for k in ("CredentialId", "FriendlyCredentialName", "AuthenticatorAttachment",
                                          "AuthenticatorTransports")}

    # The ID is rawId, whatever id says.
    assert listed(rawId="AAAA", id=5)["CredentialId"] == "AAAA"
    assert listed(attachment="foo")["AuthenticatorAttachment"] == "foo"
    assert listed(attachment="")["FriendlyCredentialName"] == "Passkey"
    assert listed(transports=())["AuthenticatorTransports"] is None
    assert listed(transports=("usb", "usb"))["AuthenticatorTransports"] == ["usb"]
    for cross_origin in (None, "false"):
        credential = _Authenticator().create(p.options(), crossOrigin=cross_origin)
        p.complete(credential)
    assert _error(p.register, crossOrigin="true") == ("WebAuthnOriginNotAllowedException", "Cross origin is not allowed")


def test_registration_challenges(passkeys):
    p = passkeys()
    p.add_user("bob")
    first_options, second_options = p.options(), p.options()
    authenticator = _Authenticator()
    credential = authenticator.create(first_options)
    p.complete(credential)
    p.complete(credential)
    assert len(p.credentials()) == 1
    # The spent challenge takes no other credential, and the credential no other registration.
    assert _error(p.complete, credential=_Authenticator().create(first_options))[0] == "WebAuthnChallengeNotFoundException"
    assert _error(p.complete, credential=authenticator.create(second_options)) == (_INVALID_PARAMETER, "Credential data is not valid")
    bob = p.sign_in("bob")
    assert _error(p.register, authenticator=authenticator, token=bob) == (_INVALID_PARAMETER, "Credential data is not valid")
    # Bob cannot answer Alice's challenge.
    assert _error(p.complete, credential=_Authenticator().create(second_options), token=bob)[0] == (
        "WebAuthnChallengeNotFoundException")


def test_registration_stays_with_one_app_client(passkeys):
    p = passkeys()
    other = p.initiate(client=p.add_client(), PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)[
        "AuthenticationResult"]["AccessToken"]
    mismatch = ("WebAuthnClientMismatchException",
                "Challenge is not issued by the same client as the presented access token")
    credential = _Authenticator().create(p.options())
    assert _error(p.complete, credential=credential, token=other) == mismatch
    # Another token of the same client will do.
    p.complete(credential, p.sign_in())
    assert _error(p.complete, credential=credential, token=other) == mismatch


def test_registration_needs_the_factor_and_a_relying_party(passkeys):
    p = passkeys()
    p.idp.set_user_pool_mfa_config(UserPoolId=p.id)
    assert _error(p.options) == ("WebAuthnConfigurationMissingException",
                                 "No relying party Id or domain configured for the user pool.")
    domain = f"passkeys-{p.id.split('_')[1].lower()}"
    p.idp.create_user_pool_domain(UserPoolId=p.id, Domain=domain)
    assert p.options()["rp"]["id"] == f"{domain}.auth.us-east-1.amazoncognito.com"
    p.idp.delete_user_pool_domain(UserPoolId=p.id, Domain=domain)
    p.idp.update_user_pool(UserPoolId=p.id, Policies=_first_factor_policies("PASSWORD"))
    assert _error(p.options) == ("WebAuthnNotEnabledException", "WebAuthn not enabled for this pool.")


def test_passkeys_of_another_relying_party_are_listed_but_not_usable(passkeys):
    p = passkeys()
    p.register()
    p.configure(RelyingPartyId="example.com")
    assert [c["RelyingPartyId"] for c in p.credentials()] == ["localhost"]
    assert p.options()["excludeCredentials"] == []
    assert p.idp.get_user_auth_factors(AccessToken=p.token)["ConfiguredUserAuthFactors"] == ["PASSWORD"]


def test_passkey_limit_and_paging(passkeys):
    p = passkeys()
    ids = [p.register().id for _ in range(20)]
    assert _error(p.options) == ("LimitExceededException", "The limit for registered WebAuthn credentials is: 20.")
    first = p.idp.list_web_authn_credentials(AccessToken=p.token, MaxResults=15)
    second = p.idp.list_web_authn_credentials(AccessToken=p.token, MaxResults=15, NextToken=first["NextToken"])
    assert "NextToken" not in second
    assert [c["CredentialId"] for c in first["Credentials"] + second["Credentials"]] == ids[::-1]
    assert _error(p.credentials, MaxResults=21) == (
        _INVALID_PARAMETER, "1 validation error detected: Value '21' at 'maxResults' failed to satisfy constraint: Member must "
        "have value less than or equal to 20")
    assert _error(p.credentials, NextToken="zzz") == (_INVALID_PARAMETER, "Invalid code/session provided")


def test_passkey_page_token_outlives_its_page(passkeys):
    p = passkeys()
    p.add_user("bob")
    ids = [p.register().id for _ in range(6)][::-1]

    def page(token=None, access=p.token):
        out = p.idp.list_web_authn_credentials(AccessToken=access, MaxResults=2, **({"NextToken": token} if token else {}))
        return [c["CredentialId"] for c in out["Credentials"]], out.get("NextToken")

    def delete(*passkeys):
        for passkey in passkeys:
            p.idp.delete_web_authn_credential(AccessToken=p.token, CredentialId=passkey)

    first, token = page()
    assert first == ids[:2]
    delete(*first)
    second, token = page(token)
    assert second == ids[2:4]
    delete(ids[4])
    p.register()
    assert page(token) == ([ids[5]], None)
    assert page(token, p.sign_in("bob")) == ([], None)
    delete(*(c["CredentialId"] for c in p.credentials()))
    assert page(token) == ([], None)
    for made_up in ("zzz", _b64url(b"5"), _b64url(b"[]"), _b64url(b"{}")):
        assert _error(page, token=made_up) == (_INVALID_PARAMETER, "Invalid code/session provided")


def test_overlapping_registrations_and_deletions(monkeypatch):
    """What a request verified first is not lost to one that started before it and finished later."""
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid = call("CreateUserPool", PoolName="overlap", Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"))["UserPool"]["Id"]
    call("SetUserPoolMfaConfig", UserPoolId=pid, WebAuthnConfiguration={"RelyingPartyId": "localhost"})
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="c", ExplicitAuthFlows=[
        "ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    call("AdminCreateUser", UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    call("AdminSetUserPassword", UserPoolId=pid, Username="alice", Password=_USER_AUTH_PASSWORD, Permanent=True)
    token = call("InitiateAuth", ClientId=cid, AuthFlow="USER_PASSWORD_AUTH", AuthParameters={
        "USERNAME": "alice", "PASSWORD": _USER_AUTH_PASSWORD})["AuthenticationResult"]["AccessToken"]

    def credential(challenge=None):
        options = challenge or call("StartWebAuthnRegistration", AccessToken=token)["CredentialCreationOptions"]
        return options, _Authenticator().create(options)

    def listed():
        return {c["CredentialId"] for c in call("ListWebAuthnCredentials", AccessToken=token)["Credentials"]}

    _, old = credential()
    call("CompleteWebAuthnRegistration", AccessToken=token, Credential=old)
    _, slow = credential()
    _, fast = credential()
    real, meanwhile = mod._verify_passkey_registration, []

    def verify(*args):
        result = real(*args)
        if meanwhile:
            meanwhile.pop()()
        return result

    monkeypatch.setattr(mod, "_verify_passkey_registration", verify)

    def others_finish():
        call("CompleteWebAuthnRegistration", AccessToken=token, Credential=fast)
        call("DeleteWebAuthnCredential", AccessToken=token, CredentialId=old["id"])

    meanwhile.append(others_finish)
    assert call("CompleteWebAuthnRegistration", AccessToken=token, Credential=slow) == {}
    assert listed() == {fast["id"], slow["id"]}

    options, first = credential()
    _, second = credential(options)
    meanwhile.append(lambda: call("CompleteWebAuthnRegistration", AccessToken=token, Credential=first))
    assert call("CompleteWebAuthnRegistration", AccessToken=token, Credential=second)[0] == "WebAuthnChallengeNotFoundException"
    assert listed() == {fast["id"], slow["id"], first["id"]}


def test_delete_passkey(passkeys):
    p = passkeys()
    p.add_user("bob")
    kept, gone = p.register(), p.register()
    missing = ("ResourceNotFoundException", "The credential does not exist")
    delete = p.idp.delete_web_authn_credential
    assert _error(delete, AccessToken=p.sign_in("bob"), CredentialId=gone.id) == missing
    delete(AccessToken=p.token, CredentialId=gone.id)
    assert _error(delete, AccessToken=p.token, CredentialId=gone.id) == missing
    assert [c["CredentialId"] for c in p.credentials()] == [kept.id]


def test_passkeys_stay_out_of_user_output(passkeys):
    p = passkeys()
    p.register()
    for out in (p.idp.get_user(AccessToken=p.token), p.idp.admin_get_user(UserPoolId=p.id, Username="alice"),
                p.idp.list_users(UserPoolId=p.id)["Users"][0]):
        assert "passkey" not in str({k: v for k, v in out.items() if k != "ResponseMetadata"}).lower()


@pytest.mark.auth_contract
def test_passkey_calls_need_a_valid_access_token(cognito_idp):
    # botocore sends these calls unsigned: the access token is the only credential.
    p = _PasskeyPool(cognito_idp)
    try:
        authenticator = p.register()
        assert [c["CredentialId"] for c in p.credentials()] == [authenticator.id]
        cognito_idp.delete_web_authn_credential(AccessToken=p.token, CredentialId=authenticator.id)
        for call, kwargs in [(cognito_idp.start_web_authn_registration, {}),
                             (cognito_idp.complete_web_authn_registration, {"Credential": {}}),
                             (cognito_idp.list_web_authn_credentials, {}),
                             (cognito_idp.delete_web_authn_credential, {"CredentialId": "x"})]:
            assert _error(call, AccessToken="abc", **kwargs) == ("NotAuthorizedException", "Invalid Access Token")
    finally:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


# -- Sign-in

def _passkey_challenge(p, username="alice", client=None):
    """A WEB_AUTHN challenge as (session, options for the authenticator)."""
    started = p.initiate(username, client=client, PREFERRED_CHALLENGE="WEB_AUTHN")
    assert started["ChallengeName"] == "WEB_AUTHN"
    return started["Session"], json.loads(started["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])


def _passkey_sign_in(p, authenticator, **overrides):
    session, options = _passkey_challenge(p)
    return p.respond(session, challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options, **overrides))[
        "AuthenticationResult"]


def _amr_acr(result):
    claims = [_decode_jwt_claims(result[k]) for k in ("AccessToken", "IdToken")]
    assert claims[0]["amr"] == claims[1]["amr"] and claims[0]["acr"] == claims[1]["acr"]
    return claims[0]["amr"], claims[0]["acr"]


def test_passkey_is_offered_once_registered(passkeys):
    p = passkeys()
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    assert p.initiate(PREFERRED_CHALLENGE="WEB_AUTHN")["ChallengeName"] == "SELECT_CHALLENGE"
    assert _error(p.respond, session=p.initiate()["Session"], ANSWER="WEB_AUTHN") == (
        _INVALID_PARAMETER, "The selected challenge is not available.")
    p.register()
    offered = ["PASSWORD_SRP", "PASSWORD", "WEB_AUTHN"]
    assert p.initiate()["AvailableChallenges"] == offered
    assert p.initiate(PREFERRED_CHALLENGE="WEB_AUTHN")["AvailableChallenges"] == offered
    p.configure(RelyingPartyId="example.com")
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    p.configure()
    p.idp.update_user_pool(UserPoolId=p.id, Policies=_first_factor_policies("PASSWORD"))
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]


@pytest.mark.parametrize("algorithm", [-7, -257])
def test_passkey_sign_in_after_choosing_it(passkeys, algorithm):
    p = passkeys()
    authenticator = p.register(_Authenticator(algorithm=algorithm))
    started = p.respond(p.initiate()["Session"], ANSWER="WEB_AUTHN")
    assert started["ChallengeName"] == "WEB_AUTHN"
    assert "AvailableChallenges" not in started
    options = json.loads(started["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])
    assert {k: v for k, v in options.items() if k != "challenge"} == {
        "timeout": 180000, "rpId": "localhost", "userVerification": "preferred",
        "allowCredentials": [{"type": "public-key", "id": authenticator.id, "transports": ["internal"]}]}
    credential = authenticator.get(options)
    result = p.respond(started["Session"], challenge="WEB_AUTHN", CREDENTIAL=credential)["AuthenticationResult"]
    assert p.idp.get_user(AccessToken=result["AccessToken"])["Username"] == "alice"
    assert _error(p.respond, session=started["Session"], challenge="WEB_AUTHN", CREDENTIAL=credential) == (
        "NotAuthorizedException", "Invalid session for the user, session can only be used once.")


def test_passkey_sign_in_through_the_admin_calls(passkeys):
    p = passkeys()
    authenticator = p.register()
    started = p.idp.admin_initiate_auth(UserPoolId=p.id, **p.start(PREFERRED_CHALLENGE="WEB_AUTHN"))
    options = json.loads(started["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])
    done = p.idp.admin_respond_to_auth_challenge(UserPoolId=p.id, **p.answer(
        started["Session"], challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options)))
    assert "AccessToken" in done["AuthenticationResult"]


@pytest.mark.parametrize("overrides,code,message", [
    ({"tamper": True}, "NotAuthorizedException", "Invalid credential"),
    ({"origin": "https://evil.com"}, "NotAuthorizedException", "Origin is not allowed"),
    ({"crossOrigin": True}, "NotAuthorizedException", "Cross origin is not supported"),
    ({"challenge": "eHh4eHh4eHh4eHh4eHh4eA"}, _INVALID_PARAMETER, "Challenge does not match"),
    ({"type": "webauthn.create"}, _INVALID_PARAMETER, "Client data type should be 'get' on authentication"),
    ({"flags": 0}, "NotAuthorizedException", "User should be present"),
])
def test_refused_passkey_leaves_the_session_open(passkeys, overrides, code, message):
    p = passkeys()
    authenticator = p.register()
    session, options = _passkey_challenge(p)
    assert _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options, **overrides)) == (
        code, message)
    assert "AuthenticationResult" in p.respond(session, challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options))


def test_passkey_response_errors(passkeys):
    p = passkeys()
    p.add_user("bob")
    authenticator, stranger = p.register(), _Authenticator()
    session, options = _passkey_challenge(p)
    good = authenticator.get(options)
    stranger.user_handle = authenticator.user_handle
    unknown = ("NotAuthorizedException", "Credential does not exist")
    assert _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=stranger.get(options)) == unknown
    assert _error(p.respond, session=session, challenge="WEB_AUTHN") == (_INVALID_PARAMETER, "Missing required parameter CREDENTIAL")
    assert _error(p.respond, session=session, username="bob", challenge="WEB_AUTHN", CREDENTIAL=good) == (
        "CodeMismatchException", "Invalid code or auth state for the user.")
    assert _error(p.respond, session=p.initiate()["Session"], challenge="WEB_AUTHN", CREDENTIAL=good) == (
        "NotAuthorizedException", "Invalid session for the user")
    authenticator.rp_id = "evil.com"
    assert _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options)) == (
        "NotAuthorizedException", "RpId is not valid")
    # The password still works on a session that started with the passkey.
    assert "AuthenticationResult" in p.respond(session, ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)


@pytest.mark.parametrize("changes,response_changes,error", [
    ({"id": "drop"}, {}, None),
    ({"id": 5}, {}, None),
    ({"id": "AAAA"}, {}, None),
    ({}, {"userHandle": "drop"}, None),
    ({}, {"userHandle": None}, None),
    ({"rawId": "AAAA"}, {}, "Credential does not exist"),
    ({}, {"userHandle": "c29tZW9uZQ"}, "Credential does not exist"),
    ({}, {"userHandle": ""}, "Credential does not exist"),
    ({"rawId": "drop"}, {}, "Credential data is not valid."),
    ({"rawId": 5}, {}, "Credential data is not valid."),
    ({"response": "drop"}, {}, "Credential data is not valid."),
    ({}, {"userHandle": 5}, "Credential data is not valid."),
    ({}, {"signature": "drop"}, "Credential data is not valid."),
    ({}, {"signature": "!!"}, "Credential data is not valid."),
    ({}, {"signature": "AAAA"}, "Invalid credential"),
    ({}, {"authenticatorData": "drop"}, "Credential data is not valid."),
    ({}, {"authenticatorData": "AAAA"}, "Credential data is not valid"),
    ({}, {"clientDataJSON": "drop"}, "Credential data is not valid."),
    ({}, {"clientDataJSON": _b64url(b"[]")}, "Credential data is not valid"),
    ({}, {"clientDataJSON": _b64url(b'{"type": [], "challenge": "", "origin": ""}')}, "Credential data is not valid"),
])
def test_passkey_answer_with_a_part_changed(passkeys, changes, response_changes, error):
    p = passkeys()
    authenticator = p.register()
    session, options = _passkey_challenge(p)
    credential = json.loads(authenticator.get(options))
    for target, changed in ((credential["response"], response_changes), (credential, changes)):
        target.update(changed)
        for key in [k for k, v in target.items() if v == "drop"]:
            del target[key]
    answer = {"session": session, "challenge": "WEB_AUTHN", "CREDENTIAL": json.dumps(credential)}
    if error:
        assert _error(p.respond, **answer)[1] == error
    else:
        assert "AuthenticationResult" in p.respond(**answer)


def test_passkey_is_found_by_its_raw_id(passkeys):
    p = passkeys()
    authenticator, other = p.register(), p.register()
    for text in ("nope", "[]", "{}"):
        assert _error(p.respond, session=_passkey_challenge(p)[0], challenge="WEB_AUTHN", CREDENTIAL=text) == (
            _INVALID_PARAMETER, "Credential data is not valid.")
    session, options = _passkey_challenge(p)
    credential = json.loads(authenticator.get(options))
    assert _error(p.respond, session=session, challenge="WEB_AUTHN",
                  CREDENTIAL=json.dumps({**credential, "rawId": other.id})) == ("NotAuthorizedException", "Invalid credential")
    assert "AuthenticationResult" in p.respond(session, challenge="WEB_AUTHN",
                                               CREDENTIAL=json.dumps({**credential, "id": other.id}))


def test_passkey_user_verification(passkeys):
    p = passkeys()
    authenticator = p.register()
    _passkey_sign_in(p, authenticator, flags=_USER_PRESENT)
    p.configure(UserVerification="required")
    assert _passkey_challenge(p)[1]["userVerification"] == "required"
    assert _error(_passkey_sign_in, p=p, authenticator=authenticator, flags=_USER_PRESENT) == (
        "NotAuthorizedException", "User should be verified")


def test_passkey_signature_counter(passkeys):
    p = passkeys()
    authenticator = p.register()
    refused = ("NotAuthorizedException", "Invalid credential")
    for count, accepted in [(0, True), (0, True), (50, True), (50, False), (51, True), (49, False), (0, False)]:
        if accepted:
            _passkey_sign_in(p, authenticator, count=count)
        else:
            assert _error(_passkey_sign_in, p=p, authenticator=authenticator, count=count) == refused


def test_deleted_passkey_and_disabled_user_cannot_sign_in(passkeys):
    p = passkeys()
    deleted, kept = p.register(), p.register()
    session, options = _passkey_challenge(p)
    p.idp.delete_web_authn_credential(AccessToken=p.token, CredentialId=deleted.id)
    assert _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=deleted.get(options)) == (
        "NotAuthorizedException", "Credential does not exist")
    p.idp.admin_disable_user(UserPoolId=p.id, Username="alice")
    assert _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=kept.get(options)) == (
        "NotAuthorizedException", "User is disabled.")


def test_unknown_user_gets_a_stable_made_up_passkey(passkeys):
    p = passkeys()
    authenticator = p.register()
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED", AuthSessionValidity=5)
    assert p.initiate("ghost", client=hiding)["AvailableChallenges"] == p.initiate(client=hiding)["AvailableChallenges"]
    session, options = _passkey_challenge(p, "ghost", hiding)
    assert options["timeout"] == 300000
    assert len(options["allowCredentials"]) == 1
    assert _passkey_challenge(p, "ghost", hiding)[1]["allowCredentials"] == options["allowCredentials"]
    assert _error(p.respond, session=session, username="ghost", client=hiding, challenge="WEB_AUTHN",
                  CREDENTIAL=authenticator.get(options)) == ("NotAuthorizedException", "Failed to authenticate Passkey.")


def test_hiding_client_and_a_user_gone_or_disabled_during_the_passkey(passkeys):
    p = passkeys()
    p.add_user("bob")
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    answers = {}
    for name, token in (("alice", p.token), ("bob", p.sign_in("bob"))):
        authenticator = p.register(token=token)
        session, options = _passkey_challenge(p, name, hiding)
        answers[name] = {"session": session, "username": name, "client": hiding, "challenge": "WEB_AUTHN",
                         "CREDENTIAL": authenticator.get(options)}
    p.idp.admin_delete_user(UserPoolId=p.id, Username="alice")
    p.idp.admin_disable_user(UserPoolId=p.id, Username="bob")
    disabled = ("NotAuthorizedException", "Disabled user cannot authenticate with WebAuthn.")
    assert _error(p.respond, **answers["alice"]) == ("NotAuthorizedException", "Failed to authenticate Passkey.")
    assert _error(p.respond, **answers["bob"]) == disabled
    # AWS offers a disabled user their own passkeys, and says so only after the answer.
    session, options = _passkey_challenge(p, "bob", hiding)
    assert json.loads(answers["bob"]["CREDENTIAL"])["id"] in [c["id"] for c in options["allowCredentials"]]
    assert _error(p.respond, **{**answers["bob"], "session": session}) == disabled
    chosen = p.respond(p.initiate("bob", client=hiding)["Session"], username="bob", client=hiding, ANSWER="WEB_AUTHN")
    assert json.loads(chosen["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])["allowCredentials"] == options[
        "allowCredentials"]
    p.add_user("carol")
    p.idp.admin_disable_user(UserPoolId=p.id, Username="carol")
    assert p.initiate("carol", client=hiding, PREFERRED_CHALLENGE="WEB_AUTHN")["AvailableChallenges"] == [
        "PASSWORD_SRP", "PASSWORD"]


def test_passkey_answer_for_a_deleted_or_unknown_user(passkeys):
    p = passkeys()
    p.add_user("bob")
    authenticator = p.register()
    session, options = _passkey_challenge(p)
    answer = {"session": session, "challenge": "WEB_AUTHN", "CREDENTIAL": authenticator.get(options)}
    missing = ("UserNotFoundException", "User does not exist.")
    assert _error(p.respond, username="nobody", **answer) == missing
    p.idp.admin_delete_user(UserPoolId=p.id, Username="alice")
    assert _error(p.respond, **answer) == missing


def test_choosing_the_passkey_again_starts_a_new_challenge(passkeys):
    """AWS ignores a CREDENTIAL that comes with SELECT_CHALLENGE."""
    p = passkeys()
    authenticator = p.register()
    session, options = _passkey_challenge(p)
    credential = authenticator.get(options)
    again = p.respond(session, ANSWER="WEB_AUTHN", CREDENTIAL=credential)
    assert again["ChallengeName"] == "WEB_AUTHN"
    assert _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=credential)[1].endswith("only be used once.")


def test_passkey_sign_ins_are_auth_events(passkeys):
    p = passkeys(UserPoolTier="PLUS", UserPoolAddOns={"AdvancedSecurityMode": "AUDIT"})
    authenticator = p.register()

    def newest():
        events = p.idp.admin_list_user_auth_events(UserPoolId=p.id, Username="alice")["AuthEvents"]
        assert not any(k.startswith("_") for e in events for k in e)
        return len(events), events[0]["EventResponse"], [
            (c["ChallengeName"], c["ChallengeResponse"]) for c in events[0]["ChallengeResponses"]]

    failure, success = ("WebAuthn", "Failure"), ("WebAuthn", "Success")
    before = newest()[0]
    session, options = _passkey_challenge(p)
    assert newest() == (before + 1, "InProgress", [])
    _error(p.respond, session=session, challenge="WEB_AUTHN")
    assert newest() == (before + 1, "InProgress", [])
    for credential in (authenticator.get(options, tamper=True), authenticator.get(options, challenge="eHh4"), "nope"):
        _error(p.respond, session=session, challenge="WEB_AUTHN", CREDENTIAL=credential)
    assert newest() == (before + 1, "Fail", [failure] * 3)
    p.respond(session, challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options))
    assert newest() == (before + 1, "Pass", [failure] * 3 + [success])

    # A sign-in is one event from the start, whatever the user chooses.
    session = p.initiate()["Session"]
    assert newest() == (before + 2, "InProgress", [])
    started = p.respond(session, ANSWER="WEB_AUTHN")
    assert newest() == (before + 2, "InProgress", [])
    options = json.loads(started["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])
    p.respond(started["Session"], challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options))
    assert newest() == (before + 2, "Pass", [success])
    p.respond(_passkey_challenge(p)[0], ANSWER="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)
    assert newest() == (before + 3, "Pass", [("Password", "Success")])
    _error(p.respond, session=p.initiate()["Session"], ANSWER="PASSWORD", PASSWORD="Wrong1!x")
    assert newest() == (before + 4, "Fail", [("Password", "Failure")])
    a, big_a = _srp_a()
    started = p.respond(p.initiate()["Session"], ANSWER="PASSWORD_SRP", SRP_A=format(big_a, "x"))
    p.idp.respond_to_auth_challenge(**_srp_answer(p.id, p.client, started, a, big_a, _USER_AUTH_PASSWORD))
    assert newest() == (before + 5, "Pass", [("Password", "Success")])


def test_auth_event_of_a_finished_sign_in_stays(passkeys):
    p = passkeys(UserPoolTier="PLUS", UserPoolAddOns={"AdvancedSecurityMode": "AUDIT"},
                 Policies=_first_factor_policies("PASSWORD", "EMAIL_OTP"))
    p.idp.admin_update_user_attributes(UserPoolId=p.id, Username="alice", UserAttributes=[
        {"Name": "email", "Value": "alice@example.com"}, {"Name": "email_verified", "Value": "true"}])
    failure, success = ("Password", "Failure"), ("Password", "Success")

    def newest():
        events = p.idp.admin_list_user_auth_events(UserPoolId=p.id, Username="alice")["AuthEvents"]
        return len(events), events[0]["EventResponse"], [
            (c["ChallengeName"], c["ChallengeResponse"]) for c in events[0]["ChallengeResponses"]]

    before = newest()[0]
    a, big_a = _srp_a()
    started = p.initiate(PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=format(big_a, "x"))

    def prove(password):
        return p.idp.respond_to_auth_challenge(
            Session=started["Session"], **_srp_answer(p.id, p.client, started, a, big_a, password))

    wrong = ("NotAuthorizedException", "Incorrect username or password.")
    spent = ("NotAuthorizedException", "Invalid session for the user, session can only be used once.")
    assert _error(prove, password="Wrong1!x") == wrong
    assert newest() == (before + 1, "Fail", [failure])
    prove(_USER_AUTH_PASSWORD)
    for password in ("Wrong1!x", _USER_AUTH_PASSWORD):
        assert _error(prove, password=password) == spent
        assert newest() == (before + 1, "Pass", [failure, success])

    session = p.initiate(PREFERRED_CHALLENGE="EMAIL_OTP")["Session"]
    for _ in range(2):
        _error(p.respond, session=session, challenge="EMAIL_OTP", EMAIL_OTP_CODE="000000")
    assert newest() == (before + 2, "Fail", [("OneTimeCode", "Failure")] * 2)
    p.respond(session, challenge="EMAIL_OTP", EMAIL_OTP_CODE="123456")
    assert newest() == (before + 2, "Pass", [("OneTimeCode", "Failure")] * 2 + [("OneTimeCode", "Success")])


@pytest.mark.parametrize("answer", ["passkey", "choice"])
def test_user_auth_session_is_spent_once_by_simultaneous_answers(monkeypatch, answer):
    """The second of two answers arrives while the first is being checked."""
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid = call("CreateUserPool", PoolName="twice", Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"))["UserPool"]["Id"]
    call("SetUserPoolMfaConfig", UserPoolId=pid, WebAuthnConfiguration={"RelyingPartyId": "localhost"})
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="c", ExplicitAuthFlows=["ALLOW_USER_AUTH"])[
        "UserPoolClient"]["ClientId"]
    call("AdminCreateUser", UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    call("AdminSetUserPassword", UserPoolId=pid, Username="alice", Password=_USER_AUTH_PASSWORD, Permanent=True)

    def start(**params):
        return call("InitiateAuth", ClientId=cid, AuthFlow="USER_AUTH", AuthParameters={"USERNAME": "alice", **params})

    token = start(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)["AuthenticationResult"]["AccessToken"]
    authenticator = _Authenticator()
    call("CompleteWebAuthnRegistration", AccessToken=token, Credential=authenticator.create(
        call("StartWebAuthnRegistration", AccessToken=token)["CredentialCreationOptions"]))
    if answer == "passkey":
        started = start(PREFERRED_CHALLENGE="WEB_AUTHN")
        options = json.loads(started["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])
        request = {"ChallengeName": "WEB_AUTHN", "ChallengeResponses": {
            "USERNAME": "alice", "CREDENTIAL": authenticator.get(options, count=0)}}
    else:
        started = start()
        request = {"ChallengeName": "SELECT_CHALLENGE", "ChallengeResponses": {
            "USERNAME": "alice", "ANSWER": "PASSWORD", "PASSWORD": _USER_AUTH_PASSWORD}}
    request.update(ClientId=cid, Session=started["Session"])
    real = mod._open_user_auth_session
    opened_twice = [real(mod._user_pools[pid], cid, request) for _ in range(2)]
    assert all(err is None for _session, _user, err in opened_twice)
    monkeypatch.setattr(mod, "_open_user_auth_session", lambda *args: opened_twice.pop())
    assert "AuthenticationResult" in call("RespondToAuthChallenge", **request)
    assert call("RespondToAuthChallenge", **request) == (
        "NotAuthorizedException", "Invalid session for the user, session can only be used once.")


def test_user_auth_with_mfa_turned_on_needs_the_password(passkeys):
    p = passkeys(Policies=_first_factor_policies("PASSWORD", "EMAIL_OTP", "WEB_AUTHN"))
    p.idp.admin_update_user_attributes(UserPoolId=p.id, Username="alice", UserAttributes=[
        {"Name": "email", "Value": "alice@example.com"}, {"Name": "email_verified", "Value": "true"}])
    authenticator = p.register()
    _set_passkey_mfa(p, "OPTIONAL", "SINGLE_FACTOR")
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD", "EMAIL_OTP", "WEB_AUTHN"]
    session, options = _passkey_challenge(p)
    _enrol_passkey_totp(p)
    # AWS still takes the passkey of a sign-in that started before.
    assert "AuthenticationResult" in p.respond(session, challenge="WEB_AUTHN", CREDENTIAL=authenticator.get(options))
    started = p.initiate(PREFERRED_CHALLENGE="EMAIL_OTP")
    assert (started["ChallengeName"], started["AvailableChallenges"]) == ("SELECT_CHALLENGE", ["PASSWORD_SRP", "PASSWORD"])
    for answer in ("EMAIL_OTP", "WEB_AUTHN"):
        assert _error(p.respond, session=started["Session"], ANSWER=answer) == (
            _INVALID_PARAMETER, "Password Challenge is Required to SignIn.")


def test_user_auth_disabled_user_gets_no_email_code(user_auth_pool):
    p = user_auth_pool(users=(), Policies=_first_factor_policies("PASSWORD", "EMAIL_OTP"))
    address = f"off-{_uuid_mod.uuid4().hex[:8]}@example.com"
    p.idp.admin_create_user(UserPoolId=p.id, Username="off", MessageAction="SUPPRESS", TemporaryPassword=_USER_AUTH_PASSWORD,
                            UserAttributes=[{"Name": "email", "Value": address}, {"Name": "email_verified", "Value": "true"}])
    p.idp.admin_set_user_password(UserPoolId=p.id, Username="off", Password=_USER_AUTH_PASSWORD, Permanent=True)
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    p.initiate("off", client=hiding, PREFERRED_CHALLENGE="EMAIL_OTP")
    sent = len(_messages_to(address))
    assert sent == 1
    p.idp.admin_disable_user(UserPoolId=p.id, Username="off")
    offered = ["PASSWORD_SRP", "PASSWORD", "EMAIL_OTP"]
    preferred = p.initiate("off", client=hiding, PREFERRED_CHALLENGE="EMAIL_OTP")
    assert (preferred["ChallengeName"], preferred["AvailableChallenges"]) == ("EMAIL_OTP", offered)
    chosen = p.respond(p.initiate("off", client=hiding)["Session"], username="off", client=hiding, ANSWER="EMAIL_OTP")
    for started in (preferred, chosen):
        assert started["ChallengeParameters"]["CODE_DELIVERY_DESTINATION"] == "o***@e***"
        assert _error(p.respond, session=started["Session"], username="off", client=hiding, challenge="EMAIL_OTP",
                      EMAIL_OTP_CODE="000000") == ("CodeMismatchException", "Invalid code or auth state for the user.")
    assert len(_messages_to(address)) == sent


def _enrol_passkey_totp(p):
    secret = p.idp.associate_software_token(AccessToken=p.token)["SecretCode"]
    p.idp.verify_software_token(AccessToken=p.token, UserCode=_totp_code(secret))
    p.idp.set_user_mfa_preference(AccessToken=p.token, SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})
    return secret


def _set_passkey_mfa(p, mfa, factor_configuration):
    p.idp.set_user_pool_mfa_config(
        UserPoolId=p.id, MfaConfiguration=mfa, SoftwareTokenMfaConfiguration=_TOTP_ON,
        WebAuthnConfiguration={"RelyingPartyId": "localhost", "FactorConfiguration": factor_configuration})


@pytest.mark.parametrize("factor_configuration", ["SINGLE_FACTOR", _MULTI_FACTOR])
def test_optional_mfa_a_user_turned_on_rules_out_passkeys(passkeys, factor_configuration):
    p = passkeys()
    p.register()
    _set_passkey_mfa(p, "OPTIONAL", factor_configuration)
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD", "WEB_AUTHN"]
    _enrol_passkey_totp(p)
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]


def test_sms_mfa_a_user_turned_on_rules_out_passkeys(passkeys):
    p = passkeys()
    p.register()
    _set_passkey_mfa(p, "OPTIONAL", "SINGLE_FACTOR")
    p.idp.admin_set_user_mfa_preference(UserPoolId=p.id, Username="alice", SMSMfaSettings={"Enabled": True})
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]


def test_required_mfa_takes_a_verified_passkey_alone(passkeys):
    p = passkeys()
    authenticator = p.register()
    _set_passkey_mfa(p, "ON", _MULTI_FACTOR)
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD", "WEB_AUTHN"]
    # Verification is required whatever UserVerification says.
    assert _passkey_challenge(p)[1]["userVerification"] == "required"
    assert _error(_passkey_sign_in, p=p, authenticator=authenticator, flags=_USER_PRESENT) == (
        "NotAuthorizedException", "User should be verified")
    assert "AccessToken" in _passkey_sign_in(p, authenticator)


def test_tokens_say_how_the_user_signed_in(passkeys):
    p = passkeys()
    authenticator = p.register()
    passkey = (["swk"], "urn:cognito:loa:3")
    password = p.idp.initiate_auth(ClientId=p.client, AuthFlow="USER_PASSWORD_AUTH",
                                   AuthParameters={"USERNAME": "alice", "PASSWORD": _USER_AUTH_PASSWORD})["AuthenticationResult"]
    assert _amr_acr(password) == (["pwd"], "urn:cognito:loa:1")
    p.add_user("temp", permanent=False)
    changed = p.initiate("temp", PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)
    done = p.respond(changed["Session"], username="temp", challenge="NEW_PASSWORD_REQUIRED", NEW_PASSWORD="Changed1!")
    assert _amr_acr(done["AuthenticationResult"]) == (["pwd"], "urn:cognito:loa:1")
    result = _passkey_sign_in(p, authenticator)
    assert _amr_acr(result) == passkey
    assert _amr_acr(p.idp.initiate_auth(
        ClientId=p.client, AuthFlow="REFRESH_TOKEN_AUTH",
        AuthParameters={"REFRESH_TOKEN": result["RefreshToken"]})["AuthenticationResult"]) == passkey
    _set_passkey_mfa(p, "OPTIONAL", "SINGLE_FACTOR")
    secret = _enrol_passkey_totp(p)
    challenge = p.initiate(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)
    done = p.respond(challenge["Session"], challenge="SOFTWARE_TOKEN_MFA", SOFTWARE_TOKEN_MFA_CODE=_totp_code(secret))
    assert _amr_acr(done["AuthenticationResult"]) == (["mfa", "otp", "pwd"], "urn:cognito:loa:4")


@pytest.mark.usefixtures("_enable_persistence")
def test_passkeys_survive_a_restart(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid = call("CreateUserPool", PoolName="restart", Policies=_first_factor_policies("PASSWORD", "WEB_AUTHN"))["UserPool"]["Id"]
    call("SetUserPoolMfaConfig", UserPoolId=pid, WebAuthnConfiguration={"RelyingPartyId": "localhost"})
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="c",
               ExplicitAuthFlows=["ALLOW_USER_AUTH"])["UserPoolClient"]["ClientId"]
    call("AdminCreateUser", UserPoolId=pid, Username="alice", MessageAction="SUPPRESS")
    call("AdminSetUserPassword", UserPoolId=pid, Username="alice", Password=_USER_AUTH_PASSWORD, Permanent=True)

    def start(**params):
        return call("InitiateAuth", ClientId=cid, AuthFlow="USER_AUTH", AuthParameters={"USERNAME": "alice", **params})

    token = start(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)["AuthenticationResult"]["AccessToken"]
    authenticator = _Authenticator()
    call("CompleteWebAuthnRegistration", AccessToken=token, Credential=authenticator.create(
        call("StartWebAuthnRegistration", AccessToken=token)["CredentialCreationOptions"]))
    _cognito_round_trip(mod)
    started = start(PREFERRED_CHALLENGE="WEB_AUTHN")
    options = json.loads(started["ChallengeParameters"]["CREDENTIAL_REQUEST_OPTIONS"])
    done = call("RespondToAuthChallenge", ClientId=cid, ChallengeName="WEB_AUTHN", Session=started["Session"],
                ChallengeResponses={"USERNAME": "alice", "CREDENTIAL": authenticator.get(options)})
    assert "AccessToken" in done["AuthenticationResult"]

    # Without a password the passkey is the only factor, and starts without being chosen.
    mod._user_pools[pid]["_users"]["alice"]["_password"] = ""
    only = start()
    assert (only["ChallengeName"], only["AvailableChallenges"]) == ("WEB_AUTHN", ["WEB_AUTHN"])
    assert start(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=_USER_AUTH_PASSWORD)["ChallengeName"] == "SELECT_CHALLENGE"
