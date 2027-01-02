# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
Amazon Cognito Service Emulator.

Covers two boto3 clients:
  cognito-idp  — User Pools (X-Amz-Target: AWSCognitoIdentityProviderService.*)
  cognito-identity — Identity Pools (X-Amz-Target: AWSCognitoIdentityService.*)

User Pools operations:
  CreateUserPool, DeleteUserPool, DescribeUserPool, ListUserPools, UpdateUserPool,
  AddCustomAttributes,
  CreateUserPoolClient, DeleteUserPoolClient, DescribeUserPoolClient,
  ListUserPoolClients, UpdateUserPoolClient, GetUICustomization, SetUICustomization,
  AdminCreateUser, AdminDeleteUser, AdminGetUser, ListUsers,
  AdminSetUserPassword, AdminUpdateUserAttributes,
  AdminInitiateAuth, AdminRespondToAuthChallenge,
  InitiateAuth, RespondToAuthChallenge, SignUp, ConfirmSignUp,
  ResendConfirmationCode, ForgotPassword, ConfirmForgotPassword, ChangePassword,
  GetUser, UpdateUserAttributes, DeleteUser,
  AdminAddUserToGroup, AdminRemoveUserFromGroup,
  AdminListGroupsForUser, AdminListUserAuthEvents,
  AdminUpdateAuthEventFeedback, UpdateAuthEventFeedback,
  CreateGroup, DeleteGroup, GetGroup, ListGroups,
  AdminConfirmSignUp, AdminDisableUser, AdminEnableUser,
  AdminResetUserPassword, AdminUserGlobalSignOut,
  GlobalSignOut, RevokeToken,
  CreateUserPoolDomain, DeleteUserPoolDomain, DescribeUserPoolDomain,
  UpdateUserPoolDomain,
  CreateIdentityProvider, DescribeIdentityProvider, UpdateIdentityProvider,
  DeleteIdentityProvider, ListIdentityProviders, GetIdentityProviderByIdentifier,
  AdminLinkProviderForUser, AdminDisableProviderForUser,
  GetUserPoolMfaConfig, SetUserPoolMfaConfig,
  AssociateSoftwareToken, VerifySoftwareToken,
  CreateCIMDPolicy, DescribeCIMDPolicy, UpdateCIMDPolicy, DeleteCIMDPolicy,
  ListCIMDPolicies, ListClientMetadataURLs, UpdateClientMetadataURLState,
  StartWebAuthnRegistration, CompleteWebAuthnRegistration,
  ListWebAuthnCredentials, DeleteWebAuthnCredential,
  TagResource, UntagResource, ListTagsForResource.

Identity Pools operations:
  CreateIdentityPool, DeleteIdentityPool, DescribeIdentityPool,
  ListIdentityPools, UpdateIdentityPool,
  GetId, GetCredentialsForIdentity, GetOpenIdToken,
  SetIdentityPoolRoles, GetIdentityPoolRoles,
  SetPrincipalTagAttributeMap, GetPrincipalTagAttributeMap,
  ListIdentities, DescribeIdentity, MergeDeveloperIdentities,
  UnlinkDeveloperIdentity, UnlinkIdentity,
  TagResource, UntagResource, ListTagsForResource.

Data-plane endpoints (path-based, form-encoded):
  GET  /oauth2/authorize   — redirect to external SAML/OIDC IdP, or serve the Hosted UI
                             sign-in form (single-page, or multi-step choice-based
                             sign-in when the client's ExplicitAuthFlows includes
                             ALLOW_USER_AUTH)
  POST /login              — process Hosted UI sign-in submissions (single-page or
                             choice-based) and redirect with an authorization code
  POST /saml2/idpresponse  — receive SAML assertion, create user, issue auth code
  POST /oauth2/token       — exchange authorization_code or client_credentials for tokens

Wire protocol:
  Both services use JSON with X-Amz-Target header.
  cognito-idp  credential scope: cognito-idp
  cognito-identity credential scope: cognito-identity
  Routing is handled in app.py via two separate SERVICE_HANDLERS entries.
"""

import base64
import contextvars
import copy
import hashlib
import hmac
import html as html_mod
import http.client
import io
import ipaddress
import json
import logging
import os
import re
import secrets
import shutil
import string
import struct
import threading
import time
import unicodedata
import urllib.request
import zlib
from datetime import datetime, timezone
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse
from xml.etree.ElementTree import Element, SubElement
from xml.etree.ElementTree import tostring as xml_tostring

from defusedxml.ElementTree import fromstring as safe_xml_parse

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import resource_lock, run_reentrant, spawn_background
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    get_request_client_ip,
    new_uuid,
    set_request_account_id,
    set_request_region,
)
from ministack.core.responses import (
    json_response as _core_json_response,
)

logger = logging.getLogger("cognito")

# ---------------------------------------------------------------------------
# RSA key pair for JWKS / token signing
# ---------------------------------------------------------------------------

_RSA_PRIVATE_KEY = None
_JWKS_KEY: dict = {}

# Real Cognito keeps its signing key stable across restarts and exposes the
# matching public key on the JWKS endpoint. Without persistence, every Python
# process (server, tests, helper scripts) would generate a fresh RSA key and
# tokens minted in one process would fail to verify in another. Persist the
# key to STATE_DIR so all processes share the same key.
_STATE_DIR = os.environ.get("STATE_DIR", "/tmp/ministack-state")
_RSA_KEY_PATH = os.path.join(_STATE_DIR, "cognito-rsa-key.pem")
_RSA_KEY_LOCK_PATH = f"{_RSA_KEY_PATH}.lock"

try:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    try:
        import fcntl
    except ImportError:
        fcntl = None

    def _load_rsa_key_from_disk(path=_RSA_KEY_PATH):
        try:
            with open(path, "rb") as _f:
                return serialization.load_pem_private_key(_f.read(), password=None)
        except Exception:
            return None

    def _open_rsa_key_lock_file():
        while True:
            try:
                return open(_RSA_KEY_LOCK_PATH, "a")
            except IsADirectoryError:
                # Recover lock directories left by earlier MiniStack versions.
                # rmdir only removes a directory, so a concurrent process that
                # already converted the path to the new lock file cannot have
                # its live lock stolen here.
                try:
                    os.rmdir(_RSA_KEY_LOCK_PATH)
                except (FileNotFoundError, NotADirectoryError):
                    continue
                continue

    def _persist_or_load_rsa_key(_key, path=_RSA_KEY_PATH):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        _pem = _key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        _tmp_path = f"{path}.{os.getpid()}.{secrets.token_hex(8)}.tmp"
        try:
            # A file lock gives process-safe creation/repair without relying
            # on hard links, and the OS releases it if a process exits mid-repair.
            if fcntl is not None:
                with _open_rsa_key_lock_file() as _lock_file:
                    fcntl.flock(_lock_file.fileno(), fcntl.LOCK_EX)
                    # Another process may have generated or repaired the shared
                    # key first. Reload that winner so pytest workers and the
                    # server expose the same JWKS.
                    _disk_key = _load_rsa_key_from_disk(path)
                    if _disk_key is not None:
                        return _disk_key
                    with open(_tmp_path, "xb") as _f:
                        _f.write(_pem)
                        _f.flush()
                        os.fsync(_f.fileno())
                    os.replace(_tmp_path, path)
                    _tmp_path = None
                    return _key
            # Platforms without fcntl still get a stable signing key in-process
            # and best-effort atomic persistence across restarts.
            _disk_key = _load_rsa_key_from_disk(path)
            if _disk_key is not None:
                return _disk_key
            with open(_tmp_path, "xb") as _f:
                _f.write(_pem)
                _f.flush()
                os.fsync(_f.fileno())
            os.replace(_tmp_path, path)
            _tmp_path = None
            return _key
        finally:
            if _tmp_path is not None:
                try:
                    os.unlink(_tmp_path)
                except FileNotFoundError:
                    pass

    def _persist_or_load_rsa_key_best_effort(_key, path=_RSA_KEY_PATH):
        try:
            return _persist_or_load_rsa_key(_key, path)
        except Exception:
            # Persistence is best-effort — if it fails, fall back to in-memory key.
            return _key

    _rsa_key = _load_rsa_key_from_disk() if os.path.exists(_RSA_KEY_PATH) else None
    if _rsa_key is None:
        _rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        _rsa_key = _persist_or_load_rsa_key_best_effort(_rsa_key)
    _RSA_PRIVATE_KEY = _rsa_key

    _pub = _rsa_key.public_key()
    _pub_numbers = _pub.public_numbers()

    def _int_to_base64url(n: int, length: int) -> str:
        data = n.to_bytes(length, byteorder="big")
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

    _JWKS_KEY = {
        "kty": "RSA",
        "alg": "RS256",
        "use": "sig",
        "kid": "ministack-key-1",
        "n": _int_to_base64url(_pub_numbers.n, 256),
        "e": _int_to_base64url(_pub_numbers.e, 3),
    }
except ImportError:
    # Fallback: static dummy key when cryptography is not installed
    _JWKS_KEY = {
        "kty": "RSA",
        "alg": "RS256",
        "use": "sig",
        "kid": "ministack-key-1",
        "n": (
            "wJUEhGbAmcKEHp7EaNBYYEmign_bbWUBnfQGTCZ0h4ViqHC_KQQ7A"
            "3E9X3OJ1P1E5VWZqvMfVN3l_0ljPBiA0XG4D4GBJzFJBmXq48Sk-"
            "G38q5LHxzH-ajLz7TrEMqSF3XTkmJ_7y3p3BdML2oFGm4F0DUUEU"
            "P3xmILPH2uo9g-5xRjYMh8i7V0xXyTAQS5Tw"
        ),
        "e": "AQAB",
    }


# Each user pool has two keys of its own, one for access tokens and one for ID
# tokens. They live in STATE_DIR beside the shared key so other processes sign alike.
_POOL_KEYS_DIR = os.path.join(_STATE_DIR, "cognito-pool-keys")
_POOL_KEY_USES = ("access", "id")
_pool_keys: dict = {}  # (pool id, use) -> (private key, JWK), a cache of the key files
_pool_keys_lock = threading.Lock()


_DOCUMENT_MEMBERS = frozenset(('Settings', 'CredentialCreationOptions'))


def _drop_none(value):
    """AWS omits unset members; it never sends null. Document members pass through as given."""
    if isinstance(value, dict):
        return {k: v if k in _DOCUMENT_MEMBERS else _drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_drop_none(v) for v in value]
    return value


def json_response(data, status=200, **kwargs):
    return _core_json_response(_drop_none(data), status, **kwargs)


def _pool_signing_key(pool_id: str, use: str):
    """The private key and JWK the pool signs `use` tokens with, or (None, None) without cryptography."""
    if _RSA_PRIVATE_KEY is None or not re.fullmatch(r"[\w-]+", pool_id or ""):
        return None, None
    with _pool_keys_lock:
        cached = _pool_keys.get((pool_id, use))
        if cached:
            return cached
        path = os.path.join(_POOL_KEYS_DIR, f"{pool_id}-{use}.pem")
        key = _load_rsa_key_from_disk(path) if os.path.exists(path) else None
        if key is None:
            key = _persist_or_load_rsa_key_best_effort(
                rsa.generate_private_key(public_exponent=65537, key_size=2048), path)
        public = key.public_key()
        der = public.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
        numbers = public.public_numbers()
        jwk = {
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "kid": base64.b64encode(hashlib.sha256(der).digest()).decode(),
            "n": _int_to_base64url(numbers.n, 256),
            "e": _int_to_base64url(numbers.e, 3),
        }
        _pool_keys[(pool_id, use)] = (key, jwk)
        return key, jwk


def _drop_pool_keys(pool_id: str) -> None:
    for use in _POOL_KEY_USES:
        _pool_keys.pop((pool_id, use), None)
        try:
            os.unlink(os.path.join(_POOL_KEYS_DIR, f"{pool_id}-{use}.pem"))
        except OSError:
            pass


def well_known_jwks(pool_id: str):
    """Return JWKS JSON for /{poolId}/.well-known/jwks.json."""
    keys = [_pool_signing_key(pool_id, use)[1] for use in _POOL_KEY_USES]
    keys = [k for k in keys if k] or [_JWKS_KEY]
    return 200, {"Content-Type": "application/json"}, json.dumps({"keys": keys}).encode()


def well_known_openid_configuration(pool_id: str, region: str | None = None,
                                    host: str | None = None, scheme: str = "http"):
    """Return OpenID Connect discovery document.

    `issuer` matches the JWT `iss` claim (real AWS URL) so OIDC clients that
    verify `iss == discovery.issuer` keep working. Endpoint URLs point at the
    MiniStack gateway where /oauth2/authorize, /oauth2/token, /oauth2/userInfo
    and /logout are actually served (added by PR #344). Real AWS serves these
    on the pool-domain host; MiniStack serves them on the gateway.
    """
    # The discovery `issuer` MUST match the JWT `iss` claim — OIDC clients that
    # verify `iss == discovery.issuer` break otherwise. _fake_token derives `iss`
    # from the pool's region (encoded in pool_id), so do the same here. The
    # `region` argument from the request scope is only used as a last-resort
    # fallback for malformed pool_ids.
    r = _pool_region(pool_id) if pool_id else (region or get_region())
    issuer = f"https://cognito-idp.{r}.amazonaws.com/{pool_id}"
    # Behind a TLS terminator every URL in the document has to be https, or it
    # disagrees with the https issuer and discovery fails.
    base = f"{scheme}://{host}" if host else f"{scheme}://{_MINISTACK_HOST}:{_MINISTACK_PORT}"
    pool_base = f"{base}/{pool_id}"
    doc = {
        "issuer": issuer,
        "jwks_uri": f"{pool_base}/.well-known/jwks.json",
        "authorization_endpoint": f"{base}/oauth2/authorize",
        "token_endpoint": f"{base}/oauth2/token",
        "userinfo_endpoint": f"{base}/oauth2/userInfo",
        "end_session_endpoint": f"{base}/logout",
        "response_types_supported": ["code", "token"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["RS256"],
        "scopes_supported": ["openid", "email", "phone", "profile"],
        "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post", "none"],
        "claims_supported": [
            "sub", "iss", "aud", "exp", "iat", "auth_time",
            "email", "email_verified", "name", "phone_number",
            "phone_number_verified", "cognito:username", "cognito:groups",
        ],
    }
    if (_get_pool_unscoped(pool_id) or {}).get("_cimd_policies"):
        doc["client_id_metadata_document_supported"] = True
    return 200, {"Content-Type": "application/json"}, json.dumps(doc).encode()

_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")
_MINISTACK_PORT = os.environ.get("GATEWAY_PORT", os.environ.get("EDGE_PORT", "4566"))

# SAML XML namespaces
_SAML_NS = {
    "samlp": "urn:oasis:names:tc:SAML:2.0:protocol",
    "saml": "urn:oasis:names:tc:SAML:2.0:assertion",
}

# ---------------------------------------------------------------------------
# User pool schema attributes
# ---------------------------------------------------------------------------
# Every user pool carries the standard OIDC attribute set, and DescribeUserPool
# returns it in `SchemaAttributes` (never `Schema` — that name only exists on the
# CreateUserPool/UpdateUserPool *request*). Custom attributes are returned with
# a `custom:` prefix, developer-only ones with `dev:`.
#   https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_UserPoolType.html
#   https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_SchemaAttributeType.html
#   https://docs.aws.amazon.com/cognito/latest/developerguide/user-pool-settings-attributes.html
# Clients diff against this list — the Terraform provider, for one, drops an
# attribute from state only when it matches the standard entry field for field —
# so the shapes below mirror what the real service answers with.

_ATTRIBUTE_CUSTOM_PREFIX = "custom:"
_ATTRIBUTE_DEV_PREFIX = "dev:"
_MAX_CUSTOM_ATTRIBUTES = 50


def _standard_string_attribute(name, min_length="0", max_length="2048"):
    return {
        "Name": name,
        "AttributeDataType": "String",
        "DeveloperOnlyAttribute": False,
        "Mutable": True,
        "Required": False,
        "StringAttributeConstraints": {
            "MinLength": min_length,
            "MaxLength": max_length,
        },
    }


def _standard_boolean_attribute(name):
    return {
        "Name": name,
        "AttributeDataType": "Boolean",
        "DeveloperOnlyAttribute": False,
        "Mutable": True,
        "Required": False,
    }


_STANDARD_SCHEMA_ATTRIBUTES = [
    _standard_string_attribute("sub", min_length="1"),
    _standard_string_attribute("name"),
    _standard_string_attribute("given_name"),
    _standard_string_attribute("family_name"),
    _standard_string_attribute("middle_name"),
    _standard_string_attribute("nickname"),
    _standard_string_attribute("preferred_username"),
    _standard_string_attribute("profile"),
    _standard_string_attribute("picture"),
    _standard_string_attribute("website"),
    _standard_string_attribute("email"),
    _standard_boolean_attribute("email_verified"),
    _standard_string_attribute("gender"),
    _standard_string_attribute("birthdate", min_length="10", max_length="10"),
    _standard_string_attribute("zoneinfo"),
    _standard_string_attribute("locale"),
    _standard_string_attribute("phone_number"),
    _standard_boolean_attribute("phone_number_verified"),
    _standard_string_attribute("address"),
    {
        "Name": "updated_at",
        "AttributeDataType": "Number",
        "DeveloperOnlyAttribute": False,
        "Mutable": True,
        "Required": False,
        "NumberAttributeConstraints": {"MinValue": "0"},
    },
]
# `sub` is the one standard attribute that is immutable and required.
for _attr in _STANDARD_SCHEMA_ATTRIBUTES:
    if _attr["Name"] == "sub":
        _attr["Mutable"] = False
        _attr["Required"] = True
del _attr

_STANDARD_ATTRIBUTES_BY_NAME = {a["Name"]: a for a in _STANDARD_SCHEMA_ATTRIBUTES}


def _schema_attribute_name(raw) -> str:
    """Return the stored attribute name, prefixing custom/developer attributes.

    AWS: "When you add an attribute with a Name value of MyAttribute, Amazon
    Cognito creates the custom attribute custom:MyAttribute", and dev:MyAttribute
    when DeveloperOnlyAttribute is true. A caller that already sent the prefix
    (as a round-tripped DescribeUserPool response does) keeps it.
    """
    name = (raw.get("Name") or "").strip()
    if (name in _STANDARD_ATTRIBUTES_BY_NAME
            or name.startswith(_ATTRIBUTE_CUSTOM_PREFIX)
            or name.startswith(_ATTRIBUTE_DEV_PREFIX)):
        return name
    prefix = (_ATTRIBUTE_DEV_PREFIX if raw.get("DeveloperOnlyAttribute")
              else _ATTRIBUTE_CUSTOM_PREFIX)
    return f"{prefix}{name}"


def _normalize_schema_attribute(raw: dict) -> dict:
    """Fill a request SchemaAttributeType out to its DescribeUserPool shape.

    Overriding a standard attribute (a pool that makes `email` required, say)
    starts from the standard entry, so unspecified fields keep the values the
    real service reports rather than dropping out of the response.
    """
    name = _schema_attribute_name(raw)
    base = _STANDARD_ATTRIBUTES_BY_NAME.get(name)
    attr = copy.deepcopy(base) if base else {
        "Name": name,
        "AttributeDataType": "String",
        "DeveloperOnlyAttribute": False,
        "Mutable": False,
        "Required": False,
    }
    attr["Name"] = name
    for key in ("AttributeDataType",):
        if raw.get(key):
            attr[key] = raw[key]
    for key in ("DeveloperOnlyAttribute", "Mutable", "Required"):
        if key in raw:
            attr[key] = bool(raw[key])
    for key in ("StringAttributeConstraints", "NumberAttributeConstraints"):
        if raw.get(key):
            attr[key] = dict(raw[key])
    return attr


def _build_schema_attributes(schema) -> list:
    """Standard attributes plus the caller's, as DescribeUserPool returns them."""
    attrs = copy.deepcopy(_STANDARD_SCHEMA_ATTRIBUTES)
    index = {a["Name"]: i for i, a in enumerate(attrs)}
    for raw in schema or []:
        if not isinstance(raw, dict):
            continue
        attr = _normalize_schema_attribute(raw)
        if attr["Name"] in index:
            attrs[index[attr["Name"]]] = attr
        else:
            index[attr["Name"]] = len(attrs)
            attrs.append(attr)
    return attrs


def _custom_attribute_count(pool) -> int:
    return sum(1 for a in pool.get("SchemaAttributes", [])
               if a["Name"].startswith((_ATTRIBUTE_CUSTOM_PREFIX, _ATTRIBUTE_DEV_PREFIX)))


# ---------------------------------------------------------------------------
# In-memory state — User Pools (cognito-idp)
# ---------------------------------------------------------------------------

_user_pools = AccountRegionScopedDict()
# pool_id -> {
#   Id, Name, Arn, CreationDate, LastModifiedDate, Status,
#   Policies, SchemaAttributes, AutoVerifiedAttributes, UsernameAttributes,
#   MfaConfiguration, EstimatedNumberOfUsers,
#   AdminCreateUserConfig, UserPoolTags,
#   Domain (str|None),
#   _clients: {client_id -> client_dict},
#   _users:   {username -> user_dict},
#   _groups:  {group_name -> group_dict},
#   _identity_providers: {provider_name -> provider_dict},
#   _resource_servers: {identifier -> resource_server_dict},
#   _ui_customizations: {client_id or ALL -> UICustomizationType},
#   _managed_login_brandings: {branding_id -> branding_dict},
#   _cimd_policies: {policy_id -> policy_dict, with the fetched documents under _documents},
# }

_pool_domain_map = AccountRegionScopedDict()   # domain -> pool_id

# ---------------------------------------------------------------------------
# In-memory state — OAuth2 Authorization Codes & Refresh Tokens
# ---------------------------------------------------------------------------

_authorization_codes: dict[str, dict] = {}   # code -> {client_id, pool_id, redirect_uri, scope, username, nonce, expires_at, code_challenge, code_challenge_method, resource}
_refresh_tokens: dict[str, dict] = {}        # refresh_token_value -> {pool_id, client_id, username, scope}
_revoked_tokens: set = set()                 # refresh tokens and origin_jti values revoked
_signed_out_tokens: set = set()              # the origin_jti values of those a global sign-out ended
# origin_jti -> {latest, rotated, rotated_at}: a rotating client's refresh-token family
_refresh_token_families: dict[str, dict] = {}
_refresh_token_families_lock = threading.Lock()

# ---------------------------------------------------------------------------
# In-memory state — Identity Pools (cognito-identity)
# ---------------------------------------------------------------------------

_identity_pools = AccountRegionScopedDict()
# identity_pool_id -> {
#   IdentityPoolId, IdentityPoolName, AllowUnauthenticatedIdentities,
#   SupportedLoginProviders, DeveloperProviderName,
#   OpenIdConnectProviderARNs, CognitoIdentityProviders,
#   SamlProviderARNs, IdentityPoolTags,
#   _roles: {authenticated: arn, unauthenticated: arn},
#   _principal_tags: {provider_name -> {UseDefaults, PrincipalTags}},
#   _identities: {identity_id -> identity_dict},
# }

_identity_tags = AccountRegionScopedDict()   # identity_pool_id -> {key: value}

# ---------------------------------------------------------------------------
# In-memory state — OAuth2 authorization codes
# ---------------------------------------------------------------------------
# Both `_auth_codes` (SAML / OIDC federation codes minted by
# `_oauth2_authorize_federation` and `_saml2_idp_response`) and
# `_authorization_codes` (managed-login PKCE flow) are intentionally
# plain dicts — NOT AccountScopedDict.
#
# The mint paths and the redeem path (`_oauth2_token`) are all public
# OAuth2 endpoints invoked without SigV4. With no AWS access key on the
# request, every operation runs under the default account, so
# AccountScopedDict would scope mint AND lookup to the same default
# account — functionally equivalent to a plain dict, no isolation
# gained or lost. Effective tenant isolation is provided by the random
# unguessable token namespace. See
# tests/test_cognito_auth_codes_persistence.py for a regression pin.

_auth_codes = {}   # code -> {pool_id, client_id, username, redirect_uri, scopes, state, created_at}
_AUTH_CODE_TTL = 300  # 5 minutes

# Managed-login (Hosted UI) NEW_PASSWORD_REQUIRED sessions. Plain dict for the
# same reason as `_auth_codes` above — no SigV4 on /login, so AccountScopedDict
# would add no isolation; the unguessable token is the isolation boundary.
_pending_new_password = {}   # token -> {pool_id, client_id, username, redirect_uri,
                              #           scope, state, response_type, nonce,
                              #           code_challenge, code_challenge_method, expires_at}
_NEW_PASSWORD_SESSION_TTL = 300  # 5 minutes

# Choice-based sign-in (Hosted UI, ALLOW_USER_AUTH) sessions. Plain dict for the
# same reason as `_pending_new_password` above — no SigV4 on /login.
_pending_user_auth = {}   # token -> {pool_id, client_id, username, redirect_uri, scope,
                          #           state, response_type, nonce, code_challenge,
                          #           code_challenge_method, available_challenges, expires_at}
_USER_AUTH_SESSION_TTL = 300  # 5 minutes

# Managed-login sign-in sessions behind the `cognito` cookie: a later /oauth2/authorize for any client of the same
# pool skips the form for an hour (AWS capture). Plain dict for the same reason as above.
_hosted_sessions = {}   # token -> {pool_id, username, expires_at}
_HOSTED_SESSION_TTL = 3600

# Hosted UI MFA sessions after a password: a TOTP or SMS challenge, or TOTP
# enrolment where the pool requires MFA. Plain dict for the same reason as above.
# They last the client's AuthSessionValidity, as AWS's `cognito` cookie does.
_pending_hosted_mfa = {}  # token -> {oauth fields, pool_id, username, kind: "verify"|"sms"|"setup",
                          #           secret, failures, expires_at}

# ---------------------------------------------------------------------------
# In-memory state — CUSTOM_AUTH Challenge Sessions
# ---------------------------------------------------------------------------

# Keep challenge sessions account-scoped: signed AdminInitiateAuth can mint a
# session in any region, while unsigned RespondToAuthChallenge redeems the
# opaque token without a SigV4 region. The session's pool_id pins downstream
# regional pool access in the worker context.
_challenge_sessions = AccountScopedDict()
# token (base64-encoded session token, opaque to client) -> {
#   'pool_id': str,
#   'client_id': str,
#   'username': str,
#   'created_at': float (epoch seconds),
#   'expires_at': float (epoch seconds),
#   'challenges': [
#     {
#       'challengeName': 'CUSTOM_CHALLENGE',
#       'challengeResult': bool | None,   # None = pending (not yet verified)
#       'challengeMetadata': str | None,  # 'MAGIC_LINK', 'SMS_OTP', etc.
#       'publicChallengeParameters': dict,
#       'privateChallengeParameters': dict,
#       'timestamp': float,
#     },
#     ...
#   ],
#   'last_challenge_metadata': str | None,
# }

_CHALLENGE_SESSION_TTL = 3600  # fallback only — see _create_challenge_session for TTL from client config
_MAX_CHALLENGE_ATTEMPTS = 3    # AWS parity — terminate CUSTOM_AUTH after 3 answered rounds


# ── Persistence ────────────────────────────────────────────

_REGION_PREFIX_RE = re.compile(r"^[a-z]+(-[a-z]+)+-\d+$")


def _region_from_pool_id(pool_id: str) -> str:
    if isinstance(pool_id, str) and "_" in pool_id:
        candidate = pool_id.rsplit("_", 1)[0]
        if _REGION_PREFIX_RE.match(candidate):
            return candidate
    return get_region()


def _region_from_identity_id(identity_id: str) -> str:
    if isinstance(identity_id, str) and ":" in identity_id:
        candidate = identity_id.split(":", 1)[0]
        if _REGION_PREFIX_RE.match(candidate):
            return candidate
    return get_region()


def get_state():
    return {
        "user_pools": copy.deepcopy(_user_pools),
        "pool_domain_map": copy.deepcopy(_pool_domain_map),
        "identity_pools": copy.deepcopy(_identity_pools),
        "identity_tags": copy.deepcopy(_identity_tags),
        "authorization_codes": copy.deepcopy(_authorization_codes),
        "refresh_tokens": copy.deepcopy(_refresh_tokens),
        "revoked_tokens": list(_revoked_tokens),
        "signed_out_tokens": list(_signed_out_tokens),
        "refresh_token_families": copy.deepcopy(_refresh_token_families),
        "auth_codes": copy.deepcopy(_auth_codes),
        "challenge_sessions": copy.deepcopy(_challenge_sessions),
    }


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    if data:
        _restore_regional_store(
            _user_pools,
            data.get("user_pools", {}),
            lambda pool_id, _pool: _region_from_pool_id(pool_id),
        )
        # Older state stored 60 for an unset validity; 60 hours exceeds AWS's one-day cap.
        for pool in _user_pools.all_values():
            for client in (pool.get("_clients") or {}).values():
                units = client.get("TokenValidityUnits") or {}
                for kind in ("AccessToken", "IdToken"):
                    if client.get(f"{kind}Validity") == 60 and not units.get(kind):
                        client[f"{kind}Validity"] = None

        _restore_regional_store(
            _pool_domain_map,
            data.get("pool_domain_map", {}),
            lambda _domain, pool_id: _region_from_pool_id(pool_id),
        )
        _restore_regional_store(
            _identity_pools,
            data.get("identity_pools", {}),
            lambda pool_id, _pool: _region_from_identity_id(pool_id),
        )
        _restore_regional_store(
            _identity_tags,
            data.get("identity_tags", {}),
            lambda pool_id, _tags: _region_from_identity_id(pool_id),
        )
        _authorization_codes.update(data.get("authorization_codes", {}))
        _refresh_tokens.update(data.get("refresh_tokens", {}))
        _revoked_tokens.update(data.get("revoked_tokens", []))
        _signed_out_tokens.update(data.get("signed_out_tokens", []))
        _refresh_token_families.update(data.get("refresh_token_families", {}))
        _auth_codes.update(data.get("auth_codes", {}))
        _challenge_sessions.update(data.get("challenge_sessions", {}))


def _ensure_schema_attributes(pool: dict) -> dict:
    """Backfill a pool restored from a pre-SchemaAttributes snapshot.

    Older snapshots stored the CreateUserPool request's `Schema` list verbatim
    and carried no `SchemaAttributes`; rebuilding from it on first use keeps a
    restored pool describing itself the way a freshly created one does, without
    rewriting records that a caller never touches.
    """
    if not pool.get("SchemaAttributes"):
        pool["SchemaAttributes"] = _build_schema_attributes(pool.pop("Schema", None))
    return pool


def _restore_regional_store(store, restored, region_for_item):
    """Restore a Cognito store, self-placing legacy records from their IDs."""
    if isinstance(restored, AccountRegionScopedDict):
        store.update(restored)
        return

    if isinstance(restored, AccountScopedDict):
        items = restored._data.items()
    elif isinstance(restored, dict):
        account_id = get_account_id()
        items = (((account_id, key), value) for key, value in restored.items())
    else:
        return

    for (account_id, key), value in items:
        store.set_scoped(account_id, region_for_item(key, value), key, value)




# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now_epoch() -> float:
    return datetime.now(timezone.utc).timestamp()


def _pool_arn(pool_id: str) -> str:
    return f"arn:aws:cognito-idp:{_pool_region(pool_id)}:{get_account_id()}:userpool/{pool_id}"


def _pool_id() -> str:
    suffix = "".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(26))
    return f"{get_region()}_{suffix[:9]}"


def _pool_region(pool_id: str) -> str:
    """Return the region encoded in a pool_id (format ``{region}_{suffix}``).

    Falls back to get_region() for empty or non-standard IDs so callers
    never have to special-case the edge cases. The regex accepts both
    3-segment commercial regions (e.g. ``us-east-1``, ``eu-central-1``) and
    4-segment GovCloud / ISO regions (e.g. ``us-gov-east-1``, ``us-iso-west-1``,
    ``eu-isoe-west-1``) — Cognito is available in GovCloud, so the parser must
    not silently fall through and reproduce the original `iss` bug there.
    """
    return _region_from_pool_id(pool_id)


def _client_id() -> str:
    return "".join(secrets.choice(string.digits + string.ascii_letters) for _ in range(26))


def _client_secret() -> str:
    return base64.b64encode(secrets.token_bytes(48)).decode()


def _identity_pool_id() -> str:
    return f"{get_region()}:{new_uuid()}"


def _identity_id(pool_id: str) -> str:
    return f"{get_region()}:{new_uuid()}"


class _InvalidCognitoIdentityArn(ValueError):
    pass


class _InvalidCognitoIdpArn(ValueError):
    pass


def _user_pool_id_from_arn(resource_arn: str) -> str | None:
    try:
        spec = parse_arn(resource_arn)
    except ArnParseError as exc:
        raise _InvalidCognitoIdpArn("Invalid Cognito IDP resource ARN.") from exc
    if spec.service != "cognito-idp":
        raise _InvalidCognitoIdpArn("Invalid Cognito IDP resource ARN.")
    if spec.region != get_region() or spec.account_id != get_account_id():
        return None
    prefix = "userpool/"
    if not spec.resource.startswith(prefix):
        raise _InvalidCognitoIdpArn("Invalid Cognito IDP resource ARN.")
    pool_id = spec.resource[len(prefix):]
    if not pool_id:
        raise _InvalidCognitoIdpArn("Invalid Cognito IDP resource ARN.")
    return pool_id


def _identity_pool_id_from_arn(resource_arn: str) -> str | None:
    try:
        spec = parse_arn(resource_arn)
    except ArnParseError as exc:
        raise _InvalidCognitoIdentityArn("Invalid Cognito Identity resource ARN.") from exc
    if spec.service != "cognito-identity":
        raise _InvalidCognitoIdentityArn("Invalid Cognito Identity resource ARN.")
    if spec.region != get_region() or spec.account_id != get_account_id():
        return None
    prefix = "identitypool/"
    if not spec.resource.startswith(prefix):
        raise _InvalidCognitoIdentityArn("Invalid Cognito Identity resource ARN.")
    pool_id = spec.resource[len(prefix):]
    if not pool_id:
        raise _InvalidCognitoIdentityArn("Invalid Cognito Identity resource ARN.")
    return pool_id


_VALIDITY_UNIT_SECONDS = {"seconds": 1, "minutes": 60, "hours": 3600, "days": 86400}


def _token_validity(pool_id: str, client_id: str, token_type: str) -> int:
    """Seconds a token of this app client is valid, by its settings or the AWS default."""
    client = _app_client(_user_pools.get(pool_id), client_id)
    kind, value, unit = {"id": ("IdToken", 1, "hours"), "refresh": ("RefreshToken", 30, "days")}.get(
        token_type, ("AccessToken", 1, "hours"))
    value = client.get(f"{kind}Validity") or value
    unit = (client.get("TokenValidityUnits") or {}).get(kind) or unit
    return int(value) * _VALIDITY_UNIT_SECONDS.get(unit, 3600)


_API_TOKEN_SCOPE = "aws.cognito.signin.user.admin"
_STANDARD_OAUTH_SCOPES = ("openid", "email", "phone", "profile", _API_TOKEN_SCOPE)


def _aws_scope_order(scopes: list[str], presized: bool = True) -> list[str]:
    """Scopes in the iteration order of a Java HashSet built from them, the order AWS lists them in."""
    # The token's set is sized for the scopes up front, the trigger event's grows as they are added
    limit = len(scopes) / 0.75
    if presized:
        limit = int(limit) + 1
    size = 16
    while size < limit:
        size *= 2

    def bucket(scope):
        h = 0
        for ch in scope:
            h = (31 * h + ord(ch)) & 0xFFFFFFFF
        return (h ^ (h >> 16)) & (size - 1)

    return sorted(scopes, key=bucket)


def _granted_scopes(client: dict | None, requested: str | None, grant: str = "authorization_code") -> str | None:
    """The scopes a token-endpoint grant carries: the requested ones the client allows, or all it allows."""
    listed = (client or {}).get("AllowedOAuthScopes") or []
    if not listed and not requested:
        # Only user sign-ins inherit the user-pool API scope.
        return "" if grant == "client_credentials" else None
    # client_credentials grants only resource-server scopes
    allowed = sorted(s for s in listed if "/" in s or grant != "client_credentials")
    wanted = requested.split() if requested else allowed
    if listed:
        wanted = [s for s in wanted if s in allowed]
    return " ".join(dict.fromkeys(wanted))


def _id_token_granted(scope: str | None) -> bool:
    """Whether a grant gets an ID token: API sign-ins always, OAuth grants only with openid."""
    return scope is None or "openid" in scope.split()


def _client_credentials_scope_error(pool: dict, client: dict, requested: str | None):
    """invalid_scope for a non-custom scope or no defined one, invalid_grant for one or a flow the client lacks."""
    allowed = client.get("AllowedOAuthScopes") or []
    wanted = requested.split() if requested else [s for s in allowed if "/" in s]
    defined = {
        f"{identifier}/{scope['ScopeName']}"
        for identifier, server in (pool.get("_resource_servers") or {}).items()
        for scope in server.get("Scopes", [])
    }
    if "client_credentials" not in (client.get("AllowedOAuthFlows") or []):
        # Unknown scopes fail first; known ones get invalid_grant without the flow
        known = [scope for scope in wanted if scope in defined or scope in _STANDARD_OAUTH_SCOPES]
        unknown = any("/" not in scope and scope not in _STANDARD_OAUTH_SCOPES for scope in wanted)
        error = "invalid_scope" if unknown or not known else "invalid_grant"
    # An undefined resource server scope is dropped when a defined one is requested
    elif (requested and not wanted) or any("/" not in scope for scope in wanted):
        error = "invalid_scope"
    elif any(scope in defined and scope not in allowed for scope in wanted):
        error = "invalid_grant"
    elif wanted and not defined.intersection(wanted):
        error = "invalid_scope"
    else:
        return None
    return 400, {"Content-Type": "application/json"}, json.dumps({"error": error}).encode()


# The first amr value -> acr, as AWS pairs them (measured): a password, a passkey, a password with a TOTP code.
_ACR_BY_AMR = {"pwd": "urn:cognito:loa:1", "swk": "urn:cognito:loa:3", "mfa": "urn:cognito:loa:4"}


def _fake_token(sub: str, pool_id: str, client_id: str, token_type: str = "access",
                 username: str = "", user_attrs: dict | None = None,
                 groups: list[str] | None = None,
                 nonce: str = "",
                 trigger_source: str = "TokenGeneration_Authentication",
                 client_metadata: dict | None = None, origin_jti: str = "",
                 scope: str | None = None, expires_at: int | None = None, audience: str = "",
                 amr: list | None = None) -> str:
    """Return a JWT signed with the RSA key when cryptography is available.

    For ``access`` and ``id`` tokens, runs the user pool's PreTokenGeneration
    Lambda trigger (V2_0 — both tokens; V1_0 — id token only) before signing.
    Refresh tokens are opaque in AWS and skip the trigger. ``scope`` is the
    grant's scopes; None for API sign-ins. ``audience`` is the resource the
    sign-in was bound to (RFC 8707): the access token's ``aud``, kept in the
    refresh token for the tokens it mints. ``amr`` is how the user signed in,
    kept there too; None where AWS's value is not known.
    """
    granted = _API_TOKEN_SCOPE if scope is None else scope
    now = int(time.time())
    origin_jti = origin_jti or new_uuid()
    claims = {
        "sub": sub,
        "iss": f"https://cognito-idp.{_pool_region(pool_id)}.amazonaws.com/{pool_id}",
        "token_use": token_type,
        "iat": now,
        "exp": expires_at or now + _token_validity(pool_id, client_id, token_type),
        "jti": new_uuid(),
    }
    if amr:
        claims["amr"] = amr
        claims["acr"] = _ACR_BY_AMR[amr[0]]
    if token_type == "id":
        # IdToken uses 'aud' (not 'client_id') per OIDC spec
        claims["aud"] = client_id
        claims["auth_time"] = now
        claims["origin_jti"] = origin_jti
        # OIDC requires the nonce from the authorize request to be echoed back
        # in the id_token so the client can mitigate replay attacks. Strict
        # OIDC clients (e.g. oidc-client-ts) silently discard tokens missing
        # an expected nonce.
        if nonce:
            claims["nonce"] = nonce
        if username:
            claims["cognito:username"] = username
        if groups:
            claims["cognito:groups"] = groups
        # Include user attributes in IdToken
        if user_attrs:
            for k, v in user_attrs.items():
                if k == "sub":
                    continue
                if k == "identities":
                    # "Your user's ID token contains all of their associated
                    # providers in the identities claim" — as an array, while
                    # the user attribute itself carries JSON text. The claim
                    # carries primary and dateCreated as strings.
                    try:
                        parsed = json.loads(v)
                    except (TypeError, ValueError):
                        claims[k] = v
                        continue
                    claims[k] = [_identity_claim(i) for i in parsed] if isinstance(parsed, list) else parsed
                    continue
                if k in ("email_verified", "phone_number_verified"):
                    # AWS carries the standard verified flags as JSON booleans in the ID token
                    claims[k] = v == "true"
                    continue
                claims[k] = v
            if "email" in user_attrs:
                claims.setdefault("email_verified", True)
    elif token_type == "access":
        claims["client_id"] = client_id
        claims["auth_time"] = now
        claims["origin_jti"] = origin_jti
        if audience:
            claims["aud"] = audience
        claims["scope"] = " ".join(_aws_scope_order(granted.split()))
        if username:
            claims["username"] = username
        if groups:
            claims["cognito:groups"] = groups
    else:
        # RefreshToken — opaque in real AWS, but we use a JWT stub for simplicity
        claims["client_id"] = client_id
        claims["origin_jti"] = origin_jti
        claims.update(_cimd_binding(_user_pools.get(pool_id), client_id))
        if scope is not None:
            claims["scope"] = scope
        if audience:
            claims["aud"] = audience

    if token_type in ("access", "id"):
        claims = _apply_pretoken_trigger(
            pool_id=pool_id,
            claims=claims,
            token_type=token_type,
            trigger_source=trigger_source,
            client_id=client_id,
            username=username,
            user_attrs=user_attrs or {},
            groups=groups or [],
            client_metadata=client_metadata,
            scope=granted,
        )
    return _signed_jwt(claims, pool_id, "id" if token_type == "id" else "access")


def _identity_claim(identity):
    """An identities entry as the ID token carries it, with primary and dateCreated as strings."""
    if not isinstance(identity, dict):
        return identity
    out = dict(identity)
    if "primary" in out:
        out["primary"] = str(out["primary"]).lower()
    if out.get("dateCreated") is not None:
        out["dateCreated"] = str(out["dateCreated"])
    return out


def _signed_jwt(claims: dict, pool_id: str = "", use: str = "") -> str:
    """A JWT over *claims*, signed with the pool's `use` key, else the shared key, when cryptography is available."""
    key, jwk = _pool_signing_key(pool_id, use) if pool_id else (None, None)
    if key is None:
        key, jwk = _RSA_PRIVATE_KEY, _JWKS_KEY
    header = base64.urlsafe_b64encode(
        json.dumps({"alg": "RS256", "kid": jwk["kid"]}).encode()
    ).rstrip(b"=").decode()
    payload = base64.urlsafe_b64encode(
        json.dumps(claims).encode()
    ).rstrip(b"=").decode()
    signing_input = f"{header}.{payload}".encode()
    if key is not None:
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import padding
        sig_bytes = key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
        sig = base64.urlsafe_b64encode(sig_bytes).rstrip(b"=").decode()
    else:
        sig = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=").decode()
    return f"{header}.{payload}.{sig}"


class _PreTokenRejected(Exception):
    """Raised when a PreTokenGeneration Lambda runs and returns an error."""


class _PreTokenUnavailable(Exception):
    """Raised when a PreTokenGeneration Lambda cannot be invoked."""


def _pretoken_error_code(exc) -> str:
    return ("UserLambdaValidationException" if isinstance(exc, _PreTokenRejected)
            else "UnexpectedLambdaException")


def _pretoken_error(exc):
    return error_response_json(_pretoken_error_code(exc), str(exc), 400)


def _pretoken_oauth2_error(exc):
    # The token endpoint passes Cognito's internal service exception through
    # as the "error" text instead of an OAuth error code
    error = (f"{exc} (Service: AWSCognitoIdentityProviderInternalService; Status Code: 400; "
             f"Error Code: {_pretoken_error_code(exc)}; Request ID: {new_uuid()}; Proxy: null)")
    return 400, {"Content-Type": "application/json;charset=UTF-8"}, json.dumps({"error": error}).encode()


def _lambda_error_message(body) -> str:
    """The ``errorMessage`` of a Lambda error result, else the body as text."""
    if isinstance(body, (bytes, bytearray)):
        body = body.decode("utf-8", "replace")
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except (TypeError, ValueError):
            return body
    if isinstance(body, dict) and body.get("errorMessage") is not None:
        return str(body["errorMessage"])
    return str(body)


def _apply_pretoken_trigger(pool_id: str, claims: dict, token_type: str,
                             trigger_source: str, client_id: str,
                             username: str, user_attrs: dict,
                             groups: list[str],
                             client_metadata: dict | None = None,
                             scope: str = _API_TOKEN_SCOPE) -> dict:
    """Invoke the user pool's PreTokenGeneration Lambda and apply its overrides.

    Honours both V1_0 (``LambdaConfig.PreTokenGeneration`` — id token only,
    legacy ``claimsOverrideDetails`` shape) and V2_0
    (``LambdaConfig.PreTokenGenerationConfig`` — id + access tokens,
    ``claimsAndScopeOverrideDetails`` shape).

    A Lambda that returns an error raises ``_PreTokenRejected`` (AWS's
    ``UserLambdaValidationException``); one that cannot be invoked raises
    ``_PreTokenUnavailable`` (``UnexpectedLambdaException``).
    """
    pool = _user_pools.get(pool_id)
    if not pool:
        return claims
    cfg = pool.get("LambdaConfig") or {}

    v2_cfg = cfg.get("PreTokenGenerationConfig") or {}
    v2_arn = v2_cfg.get("LambdaArn") or v2_cfg.get("LambdaArn".lower())
    v2_version = (v2_cfg.get("LambdaVersion") or "V2_0").upper()
    v1_arn = cfg.get("PreTokenGeneration")

    use_v2 = bool(v2_arn)
    arn = v2_arn or v1_arn
    if not arn:
        return claims
    # V1_0 only fires for id tokens.
    if not use_v2 and token_type != "id":
        return claims
    # Client credentials grants only fire V3_0.
    if trigger_source == "TokenGeneration_ClientCredentials" and v2_version != "V3_0":
        return claims

    event = _build_pretoken_event(
        pool_id=pool_id,
        client_id=client_id,
        username=username,
        user_attrs=user_attrs,
        groups=groups,
        trigger_source=trigger_source,
        version=v2_version if use_v2 else "V1_0",
        client_metadata=client_metadata,
        scope=scope,
    )

    trigger_name = f"PreTokenGeneration{v2_version}" if use_v2 else "PreTokenGeneration"
    try:
        # Lazy import to avoid a circular dependency between cognito and lambda_svc.
        from ministack.services import lambda_svc
        record, config, _name = lambda_svc._get_func_record_for_ref(arn)
        if record is None or config is None:
            # AWS reports a missing function as the invoke being denied
            raise _PreTokenUnavailable(
                f"{trigger_name} invocation failed due to error AccessDeniedException.")
        exec_record = lambda_svc._execution_record_for_config(record, config)
        result = lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as e:
        logger.warning("PreTokenGeneration Lambda invocation failed for pool %s: %s",
                       pool_id, e)
        if isinstance(e, _PreTokenUnavailable):
            raise
        raise _PreTokenUnavailable(
            f"{trigger_name} invocation failed due to error {type(e).__name__}.") from e

    if isinstance(result, dict) and result.get("error"):
        reason = _lambda_error_message(result.get("body"))
        logger.info("PreTokenGeneration Lambda rejected the token for pool %s: %s",
                    pool_id, reason)
        raise _PreTokenRejected(f"{trigger_name} failed with error {reason}.")
    payload = result.get("body") if isinstance(result, dict) else result
    response = _extract_trigger_response(payload)
    if not response:
        return claims

    if use_v2:
        section_name = "accessTokenGeneration" if token_type == "access" else "idTokenGeneration"
        scope_overrides = (response.get("claimsAndScopeOverrideDetails") or {}).get(section_name) or {}
    else:
        scope_overrides = response.get("claimsOverrideDetails") or {}

    add = scope_overrides.get("claimsToAddOrOverride") or {}
    if isinstance(add, dict):
        for k, v in add.items():
            claims[k] = v

    suppress = scope_overrides.get("claimsToSuppress") or []
    if isinstance(suppress, list):
        for k in suppress:
            claims.pop(k, None)

    if use_v2 and token_type == "access":
        scopes_add = scope_overrides.get("scopesToAdd") or []
        scopes_suppress = scope_overrides.get("scopesToSuppress") or []
        if scopes_add or scopes_suppress:
            current = (claims.get("scope") or "").split()
            current = [s for s in current if s not in scopes_suppress]
            for s in scopes_add:
                if s not in current:
                    current.append(s)
            claims["scope"] = " ".join(current)

    group_override = scope_overrides.get("groupOverrideDetails") or {}
    groups_to_override = group_override.get("groupsToOverride")
    if isinstance(groups_to_override, list):
        claims["cognito:groups"] = groups_to_override

    return claims


def _build_pretoken_event(pool_id: str, client_id: str, username: str,
                           user_attrs: dict, groups: list[str],
                           trigger_source: str, version: str,
                           client_metadata: dict | None = None,
                           scope: str = _API_TOKEN_SCOPE) -> dict:
    """Construct the event payload AWS sends to a PreTokenGeneration Lambda.

    Shape from the Cognito Developer Guide
    (https://docs.aws.amazon.com/cognito/latest/developerguide/user-pool-lambda-pre-token-generation.html).
    """
    request_block: dict = {
        "userAttributes": {k: v for k, v in (user_attrs or {}).items()
                           if isinstance(v, (str, int, float, bool))},
        "groupConfiguration": {
            "groupsToOverride": list(groups or []),
            "iamRolesToOverride": [],
            "preferredRole": None,
        },
    }
    # AWS leaves clientMetadata out when the request sent none.
    if client_metadata:
        request_block["clientMetadata"] = client_metadata
    if version.startswith("V2") or version.startswith("V3"):
        request_block["scopes"] = _aws_scope_order(scope.split(), presized=False)

    response_block = (
        {"claimsAndScopeOverrideDetails": None}
        if version.startswith("V2") or version.startswith("V3")
        else {"claimsOverrideDetails": None}
    )

    return {
        # The trigger's major version: "1", "2" or "3"
        "version": version.split("_")[0].lstrip("V"),
        "triggerSource": trigger_source,
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": "ClientCredentials" if trigger_source == "TokenGeneration_ClientCredentials" else username or "",
        "callerContext": {
            "awsSdkVersion": "aws-sdk-unknown-unknown",
            "clientId": client_id or "",
        },
        "request": request_block,
        "response": response_block,
    }


def _extract_trigger_response(payload) -> dict | None:
    """Pull the ``response`` block from a Lambda trigger invocation result.

    Cognito Lambda triggers return the full event echoed back with their
    overrides written into the ``response`` block (e.g.
    ``response.claimsAndScopeOverrideDetails`` for PreTokenGeneration V2/V3,
    ``response.autoConfirmUser`` for PreSignUp). Accept already-parsed dicts,
    JSON strings, and bytes.
    """
    if payload is None:
        return None
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = payload.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except (TypeError, ValueError):
            return None
    if not isinstance(payload, dict):
        return None
    return payload.get("response") if isinstance(payload.get("response"), dict) else payload


class _PreSignUpRejected(Exception):
    """Raised when a PreSignUp Lambda trigger rejects a federated sign-up."""


def _apply_presignup_trigger(pool_id: str, client_id: str, username: str,
                              user_attrs: dict,
                              trigger_source: str = "PreSignUp_ExternalProvider") -> dict:
    """Invoke the user pool's PreSignUp Lambda before persisting a federated user.

    Emulates AWS's ``PreSignUp_ExternalProvider`` trigger, which fires
    immediately before Cognito persists a user provisioned through IdP
    federation. Unlike ``_apply_pretoken_trigger``, this is fail-closed even
    when the Lambda cannot be invoked: on real AWS a Lambda that throws blocks
    the sign-up outright (``UserLambdaValidationException``), so any
    invocation failure or Lambda-reported error raises ``_PreSignUpRejected``
    instead of being swallowed.

    Returns the trigger's ``autoConfirmUser``/``autoVerifyEmail``/
    ``autoVerifyPhone`` overrides (all ``False`` if the pool has no
    ``LambdaConfig.PreSignUp`` configured, which is a no-op).
    """
    defaults = {"autoConfirmUser": False, "autoVerifyEmail": False, "autoVerifyPhone": False}
    pool = _user_pools.get(pool_id)
    if not pool:
        return defaults
    cfg = pool.get("LambdaConfig") or {}
    arn = cfg.get("PreSignUp")
    if not arn:
        return defaults

    event = _build_presignup_event(
        pool_id=pool_id, client_id=client_id, username=username,
        user_attrs=user_attrs, trigger_source=trigger_source,
    )

    try:
        # Lazy import to avoid a circular dependency between cognito and lambda_svc.
        from ministack.services import lambda_svc
        record, config, _name = lambda_svc._get_func_record_for_ref(arn)
        if record is None or config is None:
            raise RuntimeError(f"PreSignUp Lambda not found: {arn}")
        exec_record = lambda_svc._execution_record_for_config(record, config)
        result = lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as e:
        logger.warning("PreSignUp Lambda invocation failed for pool %s: %s", pool_id, e)
        raise _PreSignUpRejected(str(e)) from e

    if isinstance(result, dict) and result.get("error"):
        reason = _lambda_error_message(result.get("body"))
        logger.info("PreSignUp Lambda rejected sign-up for pool %s user %s: %s",
                    pool_id, username, reason)
        # AWS's format for every trigger error: "[trigger] failed with error [error text]".
        raise _PreSignUpRejected(f"PreSignUp failed with error {reason}.")

    payload = result.get("body") if isinstance(result, dict) else result
    response = _extract_trigger_response(payload) or {}
    return {
        "autoConfirmUser": bool(response.get("autoConfirmUser")),
        "autoVerifyEmail": bool(response.get("autoVerifyEmail")),
        "autoVerifyPhone": bool(response.get("autoVerifyPhone")),
    }


# Token claims Cognito owns; an IdP claim of the same name only becomes a user
# attribute when AttributeMapping maps it explicitly.
_FEDERATION_RESERVED_CLAIMS = frozenset(
    ("iss", "aud", "exp", "iat", "nbf", "jti", "azp", "auth_time"))


_FEDERATION_FLAT_SAFE = frozenset(string.ascii_letters + string.digits + ".-*_ ")


def _federation_claim_value(value):
    """A mapped OIDC claim as Cognito stores it (captured from AWS), None for a null claim."""
    def text(v):
        return v if isinstance(v, str) else json.dumps(v, separators=(",", ":"), ensure_ascii=False)

    if value is None:
        return None
    if not isinstance(value, list):
        return text(value)
    parts = [text(v) for v in value]
    if all(_FEDERATION_FLAT_SAFE.issuperset(p) for p in parts):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return "[" + ", ".join(
        "".join(c if c in _FEDERATION_FLAT_SAFE else "".join(f"%{b:02X}" for b in c.encode("utf-8", "surrogatepass"))
                for c in p)
        for p in parts) + "]"


def _drop_unmapped_reserved_claims(claims: dict, attr_mapping: dict) -> dict:
    """Registered token claims from InboundFederation output count only when mapped."""
    mapped = set(attr_mapping.values())
    return {k: v for k, v in claims.items()
            if k not in _FEDERATION_RESERVED_CLAIMS or k in mapped}


class _InboundFederationRejected(Exception):
    """Raised when an InboundFederation Lambda trigger fails the federated sign-in."""


def _apply_inbound_federation_trigger(pool_id: str, client_id: str, username: str,
                                       provider_name: str, provider_type: str,
                                       attributes: dict) -> dict:
    """The InboundFederation Lambda's userAttributesToMap, ``{}`` when unconfigured; a failure raises."""
    pool = _user_pools.get(pool_id)
    cfg = ((pool or {}).get("LambdaConfig") or {}).get("InboundFederation")
    arn = cfg.get("LambdaArn") if isinstance(cfg, dict) else None
    if not arn:
        return {}

    event = {
        "version": "1",
        "triggerSource": "InboundFederation_ExternalProvider",
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": username or "",
        "callerContext": {"awsSdkVersion": "aws-sdk-unknown-unknown", "clientId": client_id or ""},
        "request": {
            "providerName": provider_name,
            "providerType": provider_type,
            "attributes": attributes,
        },
        "response": {"userAttributesToMap": {}},
    }

    try:
        # Lazy import to avoid a circular dependency between cognito and lambda_svc.
        from ministack.services import lambda_svc
        record, config, _name = lambda_svc._get_func_record_for_ref(arn)
        if record is None or config is None:
            raise RuntimeError(f"InboundFederation Lambda not found: {arn}")
        exec_record = lambda_svc._execution_record_for_config(record, config)
        result = lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as e:
        logger.warning("InboundFederation Lambda invocation failed for pool %s: %s", pool_id, e)
        raise _InboundFederationRejected(str(e)) from e

    if isinstance(result, dict) and result.get("error"):
        reason = result.get("body") or "InboundFederation Lambda rejected the request."
        logger.info("InboundFederation Lambda rejected sign-in for pool %s user %s: %s",
                    pool_id, username, reason)
        raise _InboundFederationRejected(str(reason))

    payload = result.get("body") if isinstance(result, dict) else result
    to_map = (_extract_trigger_response(payload) or {}).get("userAttributesToMap")
    if not isinstance(to_map, dict):
        return {}
    return {str(k): str(v) for k, v in to_map.items()
            if isinstance(v, (str, int, float, bool))}


def _build_presignup_event(pool_id: str, client_id: str, username: str,
                            user_attrs: dict, trigger_source: str) -> dict:
    """Construct the event payload AWS sends to a PreSignUp Lambda.

    Shape from the Cognito Developer Guide
    (https://docs.aws.amazon.com/cognito/latest/developerguide/user-pool-lambda-pre-sign-up.html).
    ``validationData`` is always empty for federated sign-in — it only carries
    data supplied via ``ClientMetadata`` on the native ``SignUp`` API.
    """
    return {
        "version": "1",
        "triggerSource": trigger_source,
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": username or "",
        "callerContext": {
            "awsSdkVersion": "aws-sdk-unknown-unknown",
            "clientId": client_id or "",
        },
        "request": {
            "userAttributes": {k: v for k, v in (user_attrs or {}).items()
                               if isinstance(v, (str, int, float, bool))},
            "validationData": {},
        },
        "response": {
            "autoConfirmUser": False,
            "autoVerifyEmail": False,
            "autoVerifyPhone": False,
        },
    }


def _token_claims(token) -> dict:
    """The unverified claims of a JWT, or {} when it is not one."""
    try:
        claims = _decode_id_token_unverified(token)
    except (ValueError, AttributeError):
        return {}
    return claims if isinstance(claims, dict) else {}


def _signature_valid(token: str) -> bool:
    """Whether a JWT is signed with the key its issuer signs with: its user pool's, else the shared one."""
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    pool_id = str(_token_claims(token).get("iss", "")).rsplit("/", 1)[-1]
    if _get_pool_unscoped(pool_id) is not None:
        head = token.split(".", 1)[0]
        try:
            kid = json.loads(base64.urlsafe_b64decode(head + "=" * (-len(head) % 4))).get("kid")
        except (ValueError, AttributeError):
            return False
        keys = [k for k, jwk in (_pool_signing_key(pool_id, use) for use in _POOL_KEY_USES)
                if k is not None and jwk["kid"] == kid]
        if not keys:
            return False
        key = keys[0]
    else:
        key = _RSA_PRIVATE_KEY
    signing_input, _, sig = token.rpartition(".")
    try:
        key.public_key().verify(
            base64.urlsafe_b64decode(sig + "=" * (-len(sig) % 4)), signing_input.encode(),
            padding.PKCS1v15(), hashes.SHA256())
    except (InvalidSignature, ValueError):
        return False
    return True


def _token_owner(claims: dict):
    """The user named by a token's iss and username, False if the pool lacks it, None without either."""
    pool = _user_pools.get(str(claims.get("iss", "")).rsplit("/", 1)[-1])
    if not pool or not claims.get("username"):
        return None
    return pool["_users"].get(claims["username"]) or False


def _access_token_error(data: dict):
    """The error for an AccessToken AWS would not accept, or None."""
    token = data.get("AccessToken")
    if not token or not isinstance(token, str):
        return None
    claims = _token_claims(token)
    if token.count(".") != 2 or not claims:
        message = "Invalid Access Token"
    elif claims.get("token_use") != "access":
        message = "Invalid Access Token"
    elif _RSA_PRIVATE_KEY is not None and not _signature_valid(token):
        message = "Could not verify signature for Access Token"
    elif not isinstance(claims.get("exp"), (int, float)) or time.time() >= claims["exp"]:
        message = "Access Token has expired"
    elif (user := _token_owner(claims)) is False:
        return error_response_json("UserNotFoundException", "User does not exist.", 400)
    elif user and not user.get("Enabled", True):
        message = "User is disabled."
    elif claims.get("origin_jti") in _revoked_tokens:
        message = "Access Token has been revoked"
    elif _API_TOKEN_SCOPE not in str(claims.get("scope", _API_TOKEN_SCOPE)).split():
        message = "Access Token does not have required scopes"
    else:
        return None
    return error_response_json("NotAuthorizedException", message, 400)


def _user_from_token(token: str, pool: dict):
    """Decode a stub JWT and return the matching user from pool, or None."""
    try:
        payload_b64 = token.split(".")[1]
        payload = json.loads(base64.urlsafe_b64decode(payload_b64 + "=="))
        sub = payload.get("sub", "")
        for user in pool["_users"].values():
            if _attr_list_to_dict(user.get("Attributes", [])).get("sub") == sub:
                return user
    except Exception:
        pass
    return None


def _resolve_pool(pool_id: str):
    pool = _user_pools.get(pool_id)
    if not pool:
        return None, error_response_json(
            "ResourceNotFoundException",
            f"User pool {pool_id} does not exist.", 400,
        )
    return pool, None


def _resolve_user(pool: dict, username: str):
    if username is None:
        return None, error_response_json(
            "UserNotFoundException", "User does not exist.", 400,
        )

    user = pool["_users"].get(username)
    if user:
        return user, None

    # Real AWS also accepts the user's 'sub' UUID as Username.
    for u in pool["_users"].values():
        attrs = _attr_list_to_dict(u.get("Attributes", []))
        if attrs.get("sub") == username:
            return u, None

    # AliasAttributes (email, phone_number, preferred_username) and
    # UsernameAttributes (email, phone_number) let users sign in / be looked
    # up via those attribute values. Real Cognito requires email/phone
    # AliasAttributes to be verified (email_verified/phone_number_verified ==
    # "true") before the alias resolves; preferred_username has no
    # verification requirement. UsernameAttributes is different: it's the
    # pool's actual sign-in identifier (AdminCreateUser stores the given
    # value there without auto-verifying it), so it resolves unverified too.
    username_attrs = set(pool.get("UsernameAttributes") or [])
    alias_only_attrs = set(pool.get("AliasAttributes") or []) - username_attrs
    alias_attrs = username_attrs | alias_only_attrs
    if alias_attrs:
        for u in pool["_users"].values():
            attrs = _attr_list_to_dict(u.get("Attributes", []))
            for alias in alias_attrs:
                if attrs.get(alias) != username:
                    continue
                if alias in alias_only_attrs and alias in ("email", "phone_number"):
                    if str(attrs.get(f"{alias}_verified", "")).lower() != "true":
                        continue
                return u, None

    return None, error_response_json(
        "UserNotFoundException",
        "User does not exist.", 400,
    )


def _hides_user_existence(pool: dict, client_id: str) -> bool:
    """
    Whether this app client must not reveal that a user is unknown.

    With PreventUserExistenceErrors=ENABLED, real Cognito makes an unknown
    username indistinguishable from a wrong password across the flows it names:
    USER_PASSWORD_AUTH, USER_SRP_AUTH and ADMIN_USER_PASSWORD_AUTH answer
    NotAuthorizedException, ForgotPassword and ResendConfirmationCode answer a
    normal CodeDeliveryDetails, and ConfirmForgotPassword and ConfirmSignUp answer
    CodeMismatchException.

    The setting is a property of the app client, so it covers the admin
    *authentication* flow as well — AWS lists ADMIN_USER_PASSWORD_AUTH
    explicitly. It does not cover the directory operations: AdminGetUser and
    friends keep reporting UserNotFoundException.

    Two flows are deliberately untouched, as AWS handles them by other means:
    CUSTOM_AUTH, where Cognito instead invokes the challenge Lambda with
    UserNotFound=true, and USER_AUTH, where an unknown user is offered challenges
    that nobody can answer.
    """
    client = _app_client(pool, client_id)
    return client.get("PreventUserExistenceErrors", "LEGACY") == "ENABLED"


def _hidden_user_error(pool: dict, client_id: str, err):
    """
    `err` unless this client hides user existence, in which case the generic
    auth failure that a wrong password also produces.

    Used by every branch of the auth flows AWS names for the setting —
    USER_PASSWORD_AUTH, USER_SRP_AUTH and ADMIN_USER_PASSWORD_AUTH — including
    the RespondToAuthChallenge steps that continue them, because that is where
    an SRP sign-in resolves the user: masking only InitiateAuth would leave the
    browser flow leaking.
    """
    if _hides_user_existence(pool, client_id):
        return error_response_json(
            "NotAuthorizedException", "Incorrect username or password.", 400,
        )
    return err


def _client_user_not_found():
    """The UserNotFoundException of the sign-up confirmation and password recovery calls."""
    return error_response_json("UserNotFoundException", "Username/client id combination not found.", 400)


def _masked_destination(address: str) -> str:
    """
    Mask a delivery destination the way Cognito reports it: j***@e***.

    Applied to BOTH the real and the unknown-user path, which is what makes the
    two indistinguishable: returning the full address for a real user and a mask
    for an unknown one would just move the enumeration oracle into this field.
    AWS masks it in either case, and drops the domain suffix as well.

    For a user who does not exist there is no stored address, so an address-shaped
    username is masked instead; AWS documents ForgotPassword's simulated destination
    as "determined by the input username format" (_unknown_user_delivery).
    """
    if not address or "@" not in address:
        return "****"
    local, _, domain = address.partition("@")
    return f"{local[:1]}***@{domain[:1]}***"


def _masked_phone(number: str) -> str:
    """A phone number as Cognito's CodeDeliveryDetails shows it: +********0202."""
    return "+" + "*" * max(0, len(number) - 5) + number[-4:]


def _code_delivery(attribute: str, value: str) -> dict:
    if attribute == "phone_number":
        return {"Destination": _masked_phone(value), "DeliveryMedium": "SMS", "AttributeName": "phone_number"}
    return {"Destination": _masked_destination(value), "DeliveryMedium": "EMAIL", "AttributeName": "email"}


def _sign_up_code_attribute(pool, attrs):
    """Where a sign-up's code goes: the phone number when the pool verifies it and the user has one, else the email."""
    verified = pool.get("AutoVerifiedAttributes") or []
    for attribute in ("phone_number", "email"):
        if attribute in verified and attrs.get(attribute):
            return attribute
    return None


def _unknown_user_delivery(username: str, attribute: str) -> dict:
    """The made-up CodeDeliveryDetails a client that hides user existence answers for an unknown user.

    The shape follows the username: an address is masked as itself. For any other username AWS
    invents a destination, an SMS one for ForgotPassword and an email one for ResendConfirmationCode;
    MiniStack derives it from the username so it is stable.
    """
    if "@" in (username or ""):
        return _code_delivery("email", username)
    digest = hashlib.sha256(username.encode()).hexdigest()
    if attribute == "phone_number":
        return {"Destination": "+*******" + str(int(digest[:8], 16))[-4:].zfill(4),
                "DeliveryMedium": "SMS", "AttributeName": "phone_number"}
    letter = "abcdefghijklmnopqrstuvwxyz"[int(digest[:2], 16) % 26]
    return {"Destination": f"{(username or 'x')[:1].lower()}***@{letter}***", "DeliveryMedium": "EMAIL", "AttributeName": "email"}


def _user_out(user: dict) -> dict:
    """Serialise a user dict for API responses."""
    return {
        "Username": user["Username"],
        "Attributes": user.get("Attributes", []),
        "UserCreateDate": user.get("UserCreateDate", _now_epoch()),
        "UserLastModifiedDate": user.get("UserLastModifiedDate", _now_epoch()),
        "Enabled": user.get("Enabled", True),
        "UserStatus": user.get("UserStatus", "CONFIRMED"),
        "MFAOptions": user.get("MFAOptions", []),
    }


def _attr_list_to_dict(attrs: list) -> dict:
    return {a["Name"]: a["Value"] for a in attrs if "Name" in a}


def _dict_to_attr_list(d: dict) -> list:
    return [{"Name": k, "Value": v} for k, v in d.items()]


def _merge_attributes(existing: list, updates: list) -> list:
    d = _attr_list_to_dict(existing)
    d.update(_attr_list_to_dict(updates))
    return _dict_to_attr_list(d)


# ---------------------------------------------------------------------------
# CUSTOM_AUTH Challenge Session Helpers (Phase 2)
# ---------------------------------------------------------------------------

def _create_challenge_session(pool_id: str, client_id: str, username: str) -> tuple:
    """Create a new challenge session and return (token, session).
    
    Args:
        pool_id: User pool ID
        client_id: Client/App ID
        username: Authenticated username
        
    Returns:
        (token: str, session: dict)
    """
    token = base64.b64encode(secrets.token_bytes(32)).decode()
    now = time.time()
    
    # Compute TTL from client's AuthSessionValidity (in minutes), falling back to _CHALLENGE_SESSION_TTL
    pool = _user_pools.get(pool_id)
    client = (pool or {}).get("_clients", {}).get(client_id, {})
    ttl = client.get("AuthSessionValidity", 3) * 60  # AuthSessionValidity is in minutes
    
    session = {
        "pool_id": pool_id,
        "client_id": client_id,
        "username": username,
        "created_at": now,
        "expires_at": now + ttl,
        "challenges": [],
        "last_challenge_metadata": None,
    }
    _challenge_sessions[token] = session
    return (token, session)


def _get_challenge_session(token: str) -> tuple:
    """Retrieve a challenge session from storage.
    
    Args:
        token: Session token (base64-encoded)
        
    Returns:
        (session: dict | None, error_str: str | None)
    """
    session = _challenge_sessions.get(token)
    if session is None:
        return (None, "InvalidParameterException: Session does not exist")
    
    if time.time() > session["expires_at"]:
        del _challenge_sessions[token]
        return (None, "NotAuthorizedException: Session has expired")
    
    return (session, None)


def _append_challenge_to_session(session: dict, challenge_name: str,
                                 challenge_result: bool | None,
                                 challenge_metadata: str | None,
                                 public_params: dict | None,
                                 private_params: dict | None) -> None:
    """Append a challenge record to a session's challenge history.
    
    Args:
        session: The session dict
        challenge_name: Challenge name (e.g., 'CUSTOM_CHALLENGE')
        challenge_result: None (pending), True (correct), or False (incorrect)
        challenge_metadata: Metadata string (e.g., 'MAGIC_LINK')
        public_params: Public challenge parameters dict
        private_params: Private challenge parameters dict
    """
    session["challenges"].append({
        "challengeName": challenge_name,
        "challengeResult": challenge_result,
        "challengeMetadata": challenge_metadata,
        "publicChallengeParameters": public_params or {},
        "privateChallengeParameters": private_params or {},
        "timestamp": time.time(),
    })
    session["last_challenge_metadata"] = challenge_metadata


def _update_pending_challenge_result(session: dict, challenge_result: bool | None) -> None:
    """Record a VerifyAuthChallenge result on the round it belongs to.

    AWS records ONE ChallengeResult per CUSTOM_AUTH round, carrying BOTH the
    metadata (set by CreateAuthChallenge) and the result (from
    VerifyAuthChallengeResponse). Update the pending round's result in place
    rather than appending a second, metadata-less entry that would split the
    round across two session records — a consumer reading challengeMetadata and
    challengeResult from the same element could then never identify the step.

    Falls back to appending only when there is no pending round (empty or
    malformed history), preserving the prior behaviour for that edge case.
    """
    challenges = session["challenges"]
    if challenges and challenges[-1].get("challengeResult") is None:
        challenges[-1]["challengeResult"] = challenge_result
    else:
        _append_challenge_to_session(session, "CUSTOM_CHALLENGE", challenge_result,
                                     None, {}, {})


def _build_session_list(session: dict) -> list:
    """Build the session list for Lambda events (challenge history).
    
    Args:
        session: The session dict
        
    Returns:
        List of challenge records (challengeName, challengeMetadata, challengeResult)
    """
    return [
        {
            "challengeName": c["challengeName"],
            "challengeMetadata": c["challengeMetadata"],
            "challengeResult": c["challengeResult"],
        }
        for c in session["challenges"]
    ]


# ---------------------------------------------------------------------------
# CUSTOM_AUTH Lambda Trigger Event Builders (Phase 3)
# ---------------------------------------------------------------------------

def _build_define_auth_challenge_event(pool_id: str, client_id: str, username: str,
                                       user_attrs: dict, session: dict,
                                       client_metadata: dict | None = None) -> dict:
    """Build DefineAuthChallenge Lambda event.
    
    Called at both InitiateAuth and RespondToAuthChallenge to determine
    the next step in the authentication flow.
    """
    return {
        "version": "1",
        "triggerSource": "DefineAuthChallenge_Authentication",
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": username,
        "callerContext": {
            "awsSdkVersion": "aws-sdk-unknown-unknown",
            "clientId": client_id,
        },
        "request": {
            "userAttributes": user_attrs or {},
            "session": _build_session_list(session),
            "userNotFound": False,
            "clientMetadata": client_metadata or {},
        },
        "response": {
            "challengeName": None,
            "issueTokens": False,
            "failAuthentication": False,
        },
    }


def _build_create_auth_challenge_event(pool_id: str, client_id: str, username: str,
                                       user_attrs: dict, session: dict,
                                       client_metadata: dict) -> dict:
    """Build CreateAuthChallenge Lambda event.
    
    Called to generate the challenge (e.g., magic link, SMS OTP) that is sent
    to the user.
    """
    return {
        "version": "1",
        "triggerSource": "CreateAuthChallenge_Authentication",
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": username,
        "callerContext": {
            "awsSdkVersion": "aws-sdk-unknown-unknown",
            "clientId": client_id,
        },
        "request": {
            "userAttributes": user_attrs or {},
            "challengeName": "CUSTOM_CHALLENGE",
            "session": _build_session_list(session),
            "userNotFound": False,
            "clientMetadata": client_metadata or {},
        },
        "response": {
            "publicChallengeParameters": None,
            "privateChallengeParameters": None,
            "challengeMetadata": None,
        },
    }


def _build_verify_auth_challenge_event(pool_id: str, client_id: str, username: str,
                                       user_attrs: dict, session: dict,
                                       challenge_answer: str,
                                       client_metadata: dict) -> dict:
    """Build VerifyAuthChallengeResponse Lambda event.
    
    Called to verify the challenge response (e.g., validate the magic link token
    or SMS OTP).
    """
    last = session["challenges"][-1] if session["challenges"] else {}
    return {
        "version": "1",
        "triggerSource": "VerifyAuthChallengeResponse_Authentication",
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": username,
        "callerContext": {
            "awsSdkVersion": "aws-sdk-unknown-unknown",
            "clientId": client_id,
        },
        "request": {
            "userAttributes": user_attrs or {},
            "challengeName": "CUSTOM_CHALLENGE",
            "session": _build_session_list(session),
            "userNotFound": False,
            "challengeAnswer": challenge_answer,
            "publicChallengeParameters": last.get("publicChallengeParameters", {}),
            "privateChallengeParameters": last.get("privateChallengeParameters", {}),
            "clientMetadata": client_metadata or {},
        },
        "response": {
            "answerCorrect": None,
        },
    }


# ---------------------------------------------------------------------------
# CUSTOM_AUTH Lambda Invocation Wrappers (Phase 4)
# ---------------------------------------------------------------------------




# ---------------------------------------------------------------------------
# SRP password verifier (USER_SRP_AUTH and CUSTOM_WITH_SRP)
# ---------------------------------------------------------------------------

# The 3072-bit prime of RFC 5054 (Appendix A) with generator 2, the group Cognito and its client SDKs
# use; the RFC itself lists generator 5 for this prime.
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
_SRP_G = 2
_SRP_A_RE = re.compile(r"^[0-9a-fA-F]+$")
_SRP_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_SRP_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
# EEE MMM d HH:mm:ss z yyyy in English, parsed the way AWS does (measured): the weekday and
# month names in any case, one or two digits for the day, and UTC or GMT as the zone. The zone
# is the one part AWS reads case-sensitively, so `utc` is a format error where `wed` is not.
_SRP_TIMESTAMP_RE = re.compile(
    r"^((?i:Mon|Tue|Wed|Thu|Fri|Sat|Sun)) ((?i:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)) "
    r"(\d{1,2}) (\d{2}):(\d{2}):(\d{2}) (UTC|GMT) (\d{4})$"
)


def _srp_pad(n: int) -> bytes:
    """Big-endian bytes with a leading zero byte when the high bit is set, as the SDKs pad."""
    return n.to_bytes(n.bit_length() // 8 + 1, "big")


def _srp_hash(*parts: bytes) -> int:
    return int.from_bytes(hashlib.sha256(b"".join(parts)).digest(), "big")


_SRP_K = _srp_hash(_srp_pad(_SRP_N), _srp_pad(_SRP_G))


def _srp_verifier(pool_id: str, user_id: str, password: str, salt_hex: str) -> int:
    """v = g^x with x = H(salt | H(poolName + userId + ":" + password))."""
    pool_name = pool_id.split("_", 1)[-1]
    inner = hashlib.sha256(f"{pool_name}{user_id}:{password}".encode()).digest()
    return pow(_SRP_G, _srp_hash(_srp_pad(int(salt_hex, 16)), inner), _SRP_N)


def _srp_salt(seed: str) -> str:
    """A per-user salt derived from a stable seed, so it survives restarts like the user does.

    The first byte is never zero: the JavaScript SDK pads the salt as an
    integer and pycognito as the hex string, and the two only agree when no
    leading zero byte can be dropped.
    """
    digest = hashlib.sha256(f"cognito-srp-salt:{seed}".encode()).digest()
    while digest[0] == 0:
        digest = hashlib.sha256(digest).digest()
    return digest[:16].hex()


def _srp_challenge(pool_id: str, user: dict | None, user_id: str, srp_a: str,
                   secret_block: str) -> tuple:
    """PASSWORD_VERIFIER ChallengeParameters plus the state the response is checked against.

    An unknown user (PreventUserExistenceErrors=ENABLED) gets a salt derived from
    the name it was asked for and a verifier nobody can answer.
    """
    if user is not None:
        seed = _attr_list_to_dict(user.get("Attributes", [])).get("sub") or user["Username"]
        salt = _srp_salt(seed)
        v = _srp_verifier(pool_id, user_id, user.get("_password") or "", salt)
    else:
        salt = _srp_salt(f"{pool_id}:{user_id}")
        v = pow(_SRP_G, secrets.randbelow(_SRP_N - 2) + 1, _SRP_N)
    b = secrets.randbelow(_SRP_N - 2) + 1
    big_b = (_SRP_K * v + pow(_SRP_G, b, _SRP_N)) % _SRP_N
    params = {
        "SALT": salt,
        "SECRET_BLOCK": secret_block,
        "SRP_B": format(big_b, "x"),
        "USERNAME": user_id,
        "USER_ID_FOR_SRP": user_id,
    }
    state = {"srp_a": srp_a, "srp_b": format(big_b, "x"), "b": format(b, "x"),
             "salt": salt, "secret_block": secret_block}
    return params, state


def _srp_canonical_timestamp(timestamp: str) -> str | None:
    """The timestamp the proof is signed over, or None when it does not parse.

    The format check is lenient, the signature is not: it is computed over the
    canonical form (weekday derived from the date, unpadded day, UTC), so a
    padded day or a wrong weekday parses and then fails the proof.
    """
    match = _SRP_TIMESTAMP_RE.match(timestamp)
    if not match:
        return None
    _, month, day, hour, minute, second, _zone, year = match.groups()
    month = month.capitalize()
    try:
        moment = datetime(int(year), _SRP_MONTHS.index(month) + 1, int(day),
                          int(hour), int(minute), int(second))
    except ValueError:
        return None
    return (f"{_SRP_WEEKDAYS[moment.weekday()]} {month} {moment.day} "
            f"{moment:%H:%M:%S} UTC {moment.year}")


def _srp_response_format_error(responses: dict):
    """The request validation PASSWORD_VERIFIER applies before it looks at the proof.

    The keys are checked in the order AWS names them (measured): an empty
    response set is its own message, then USERNAME, TIMESTAMP, the signature
    and the secret block.
    """
    if not responses:
        return error_response_json("InvalidParameterException",
                                   "Missing required parameter challenge responses.", 400)
    for key in ("USERNAME", "TIMESTAMP", "PASSWORD_CLAIM_SIGNATURE", "PASSWORD_CLAIM_SECRET_BLOCK"):
        if not responses.get(key):
            return error_response_json("InvalidParameterException",
                                       f"Missing required parameter {key}", 400)
    if _srp_canonical_timestamp(responses["TIMESTAMP"]) is None:
        return error_response_json("InvalidParameterException",
                                   "TIMESTAMP format should be EEE MMM d HH:mm:ss z yyyy in english.", 400)
    try:
        base64.b64decode(responses["PASSWORD_CLAIM_SIGNATURE"], validate=True)
    except (ValueError, base64.binascii.Error):
        return error_response_json("InvalidParameterException",
                                   "Invalid PASSWORD_CLAIM_SIGNATURE format. Must be a Base64 string.", 400)
    return None


def _srp_proof_valid(pool_id: str, user: dict, state: dict, responses: dict) -> bool:
    """Recompute the client's PASSWORD_CLAIM_SIGNATURE from the stored password."""
    secret_block = responses["PASSWORD_CLAIM_SECRET_BLOCK"]
    if not hmac.compare_digest(secret_block.encode(), state["secret_block"].encode()):
        return False
    try:
        big_a = int(state["srp_a"], 16)
    except (TypeError, ValueError):
        # CUSTOM_AUTH stores SRP_A as the client sent it; a value that is not
        # hex cannot pass the proof.
        return False
    if big_a % _SRP_N == 0:
        return False
    big_b = int(state["srp_b"], 16)
    u = _srp_hash(_srp_pad(big_a), _srp_pad(big_b))
    if u == 0:
        return False
    user_id = user["Username"]
    v = _srp_verifier(pool_id, user_id, user.get("_password") or "", state["salt"])
    s = pow(big_a * pow(v, u, _SRP_N), int(state["b"], 16), _SRP_N)
    prk = hmac.new(_srp_pad(u), _srp_pad(s), hashlib.sha256).digest()
    key = hmac.new(prk, b"Caldera Derived Key\x01", hashlib.sha256).digest()[:16]
    message = (pool_id.split("_", 1)[-1] + user_id).encode() + base64.b64decode(secret_block) \
        + _srp_canonical_timestamp(responses["TIMESTAMP"]).encode()
    expected = hmac.new(key, message, hashlib.sha256).digest()
    return hmac.compare_digest(expected, base64.b64decode(responses["PASSWORD_CLAIM_SIGNATURE"]))


def _awaits_password_proof(session: dict) -> bool:
    """A USER_SRP_AUTH challenge, or a CUSTOM_WITH_SRP round still owing PASSWORD_VERIFIER."""
    return session.get("auth_flow") == "USER_SRP_AUTH" or bool(session.get("pending_builtin_challenge"))


def _return_custom_auth_password_verifier(token: str, session: dict, user: dict):
    """Return Cognito-owned PASSWORD_VERIFIER for CUSTOM_AUTH (CUSTOM_WITH_SRP)."""
    params, session["srp"] = _srp_challenge(
        session["pool_id"], user, user["Username"], session.get("srp_a", ""),
        base64.b64encode(secrets.token_bytes(32)).decode(),
    )
    session["pending_builtin_challenge"] = "PASSWORD_VERIFIER"
    return json_response({
        "ChallengeName": "PASSWORD_VERIFIER",
        "Session": token,
        "ChallengeParameters": params,
    })


def _continue_custom_auth_after_define(
    token: str,
    session: dict,
    user: dict,
    user_attrs: dict,
    client_metadata: dict,
    define_result,
):
    """Shared post-DefineAuth routing for CUSTOM_AUTH Initiate/Respond."""
    if define_result is None:
        # No DefineAuth Lambda — fall through to CreateAuthChallenge (prior behavior).
        define_resp = {"challengeName": "CUSTOM_CHALLENGE"}
    else:
        define_resp = (define_result.get("response") or {})

    if define_resp.get("failAuthentication"):
        del _challenge_sessions[token]
        return error_response_json("NotAuthorizedException",
                "Incorrect username or password", 400)
    if define_resp.get("issueTokens"):
        del _challenge_sessions[token]
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            session["pool_id"], session["client_id"], user,
            client_metadata=client_metadata,
        )})

    next_challenge = define_resp.get("challengeName")
    if not next_challenge:
        del _challenge_sessions[token]
        return error_response_json("InvalidLambdaResponseException",
            "DefineAuthChallenge returned unexpected response — not issuing tokens, "
            "not failing auth, and no challengeName set", 400)

    # Cognito-owned SRP challenges — do not invoke CreateAuthChallenge.
    if next_challenge in ("PASSWORD_VERIFIER", "SRP_A"):
        return _return_custom_auth_password_verifier(token, session, user)

    if next_challenge != "CUSTOM_CHALLENGE":
        del _challenge_sessions[token]
        return error_response_json("InvalidLambdaResponseException",
                "DefineAuthChallenge response invalid", 400)

    answered_count = sum(1 for c in session["challenges"]
                        if c.get("challengeResult") is not None)
    if answered_count >= _MAX_CHALLENGE_ATTEMPTS:
        del _challenge_sessions[token]
        return error_response_json("NotAuthorizedException",
                "Max authentication attempts exceeded", 400)

    create_result, err = _invoke_create_auth_challenge_trigger(
        session["pool_id"], session["client_id"], session["username"],
        user_attrs, session, client_metadata
    )
    if err:
        return err

    if create_result is not None:
        public_params = (create_result.get("response", {}) or {}).get("publicChallengeParameters") or {}
        private_params = (create_result.get("response", {}) or {}).get("privateChallengeParameters") or {}
        challenge_metadata = (create_result.get("response", {}) or {}).get("challengeMetadata")
    else:
        public_params = {"challenge": "PROVIDE_AUTH_PARAMETERS"}
        private_params = {"challenge": "PROVIDE_AUTH_PARAMETERS"}
        challenge_metadata = None

    _append_challenge_to_session(session, "CUSTOM_CHALLENGE", None, challenge_metadata,
                                public_params, private_params)
    return json_response({
        "ChallengeName": "CUSTOM_CHALLENGE",
        "Session": token,
        "ChallengeParameters": public_params,
    })


def _invoke_define_auth_challenge_trigger(pool_id: str, client_id: str, username: str,
                                          user_attrs: dict, session: dict,
                                          client_metadata: dict | None = None) -> tuple:
    """Invoke DefineAuthChallenge Lambda trigger.
    
    Returns:
        (payload_dict | None, error_response | None)
    """
    pool = _user_pools.get(pool_id)
    if pool is None:
        return (None, None)
    
    arn = (pool.get("LambdaConfig") or {}).get("DefineAuthChallenge")
    if not arn:
        return (None, None)
    
    event = _build_define_auth_challenge_event(
        pool_id, client_id, username, user_attrs, session, client_metadata
    )
    
    try:
        from ministack.services import lambda_svc
        name, qualifier = lambda_svc._resolve_name_and_qualifier(arn)
        record, _ = lambda_svc._get_func_record_for_qualifier(name, qualifier)
        if record is None:
            return (None, error_response_json("InvalidLambdaResponseException",
                    f"DefineAuthChallenge Lambda not found: {arn}", 400))
        result = lambda_svc._execute_function(record, event)
    except Exception as e:
        return (None, error_response_json("InvalidLambdaResponseException",
                f"DefineAuthChallenge invocation failed: {str(e)}", 400))
    
    if result.get("error"):
        return (None, error_response_json("InvalidLambdaResponseException",
                f"DefineAuthChallenge returned error: {str(result.get('body', ''))}", 400))
    
    body = result.get("body")
    if body is None:
        return (None, error_response_json("InvalidLambdaResponseException",
                "DefineAuthChallenge returned null body", 400))
    
    if isinstance(body, (str, bytes)):
        try:
            body = json.loads(body)
        except (ValueError, TypeError):
            return (None, error_response_json("InvalidLambdaResponseException",
                    "DefineAuthChallenge returned invalid JSON", 400))
    
    if not isinstance(body, dict):
        return (None, error_response_json("InvalidLambdaResponseException",
                "DefineAuthChallenge returned unexpected body type", 400))
    
    return (body, None)


def _invoke_create_auth_challenge_trigger(pool_id: str, client_id: str, username: str,
                                          user_attrs: dict, session: dict,
                                          client_metadata: dict) -> tuple:
    """Invoke CreateAuthChallenge Lambda trigger.
    
    Returns:
        (payload_dict | None, error_response | None)
    """
    pool = _user_pools.get(pool_id)
    if pool is None:
        return (None, None)
    
    arn = (pool.get("LambdaConfig") or {}).get("CreateAuthChallenge")
    if not arn:
        return (None, None)
    
    event = _build_create_auth_challenge_event(pool_id, client_id, username,
                                               user_attrs, session, client_metadata)
    
    try:
        from ministack.services import lambda_svc
        name, qualifier = lambda_svc._resolve_name_and_qualifier(arn)
        record, _ = lambda_svc._get_func_record_for_qualifier(name, qualifier)
        if record is None:
            return (None, error_response_json("InvalidLambdaResponseException",
                    f"CreateAuthChallenge Lambda not found: {arn}", 400))
        result = lambda_svc._execute_function(record, event)
    except Exception as e:
        return (None, error_response_json("InvalidLambdaResponseException",
                f"CreateAuthChallenge invocation failed: {str(e)}", 400))
    
    if result.get("error"):
        return (None, error_response_json("InvalidLambdaResponseException",
                f"CreateAuthChallenge returned error: {str(result.get('body', ''))}", 400))
    
    body = result.get("body")
    if body is None:
        return (None, error_response_json("InvalidLambdaResponseException",
                "CreateAuthChallenge returned null body", 400))
    
    if isinstance(body, (str, bytes)):
        try:
            body = json.loads(body)
        except (ValueError, TypeError):
            return (None, error_response_json("InvalidLambdaResponseException",
                    "CreateAuthChallenge returned invalid JSON", 400))
    
    if not isinstance(body, dict):
        return (None, error_response_json("InvalidLambdaResponseException",
                "CreateAuthChallenge returned unexpected body type", 400))
    
    return (body, None)


def _invoke_verify_auth_challenge_trigger(pool_id: str, client_id: str, username: str,
                                          user_attrs: dict, session: dict,
                                          challenge_answer: str,
                                          client_metadata: dict) -> tuple:
    """Invoke VerifyAuthChallengeResponse Lambda trigger.
    
    Returns:
        (payload_dict | None, error_response | None)
    """
    pool = _user_pools.get(pool_id)
    if pool is None:
        return (None, None)
    
    arn = (pool.get("LambdaConfig") or {}).get("VerifyAuthChallengeResponse")
    if not arn:
        return (None, None)
    
    event = _build_verify_auth_challenge_event(pool_id, client_id, username,
                                               user_attrs, session,
                                               challenge_answer, client_metadata)
    
    try:
        from ministack.services import lambda_svc
        name, qualifier = lambda_svc._resolve_name_and_qualifier(arn)
        record, _ = lambda_svc._get_func_record_for_qualifier(name, qualifier)
        if record is None:
            return (None, error_response_json("InvalidLambdaResponseException",
                    f"VerifyAuthChallengeResponse Lambda not found: {arn}", 400))
        result = lambda_svc._execute_function(record, event)
    except Exception as e:
        return (None, error_response_json("InvalidLambdaResponseException",
                f"VerifyAuthChallengeResponse invocation failed: {str(e)}", 400))
    
    if result.get("error"):
        return (None, error_response_json("InvalidLambdaResponseException",
                f"VerifyAuthChallengeResponse returned error: {str(result.get('body', ''))}", 400))
    
    body = result.get("body")
    if body is None:
        return (None, error_response_json("InvalidLambdaResponseException",
                "VerifyAuthChallengeResponse returned null body", 400))
    
    if isinstance(body, (str, bytes)):
        try:
            body = json.loads(body)
        except (ValueError, TypeError):
            return (None, error_response_json("InvalidLambdaResponseException",
                    "VerifyAuthChallengeResponse returned invalid JSON", 400))
    
    if not isinstance(body, dict):
        return (None, error_response_json("InvalidLambdaResponseException",
                "VerifyAuthChallengeResponse returned unexpected body type", 400))
    
    return (body, None)


# ---------------------------------------------------------------------------
# SAML / OAuth2 helpers
# ---------------------------------------------------------------------------

def _pool_domain_base_url(pool: dict) -> str:
    """Public base URL of the user pool's Cognito domain, or "" when it has none.

    A custom domain (one created with `CustomDomainConfig`) is served on its own
    FQDN; a prefix domain expands to the regional Cognito host. This is how AWS
    builds the federation endpoints — from the configured domain, not from the
    request headers.

    Both forms are `https://`, as on AWS. MiniStack does not itself terminate TLS
    for them: a custom domain is expected to be fronted by whatever terminates it
    externally (nginx, an ALB, CloudFront) and proxied back to the gateway, which
    is exactly the topology the domain exists to describe. The certificate named
    in `CustomDomainConfig.CertificateArn` is recorded, never served.
    """
    if pool.get("CustomDomain"):
        return f"https://{pool['CustomDomain']}"
    if pool.get("Domain"):
        return f"https://{pool['Domain']}.auth.{_pool_region(pool.get('Id', ''))}.amazoncognito.com"
    return ""


def _acs_url(pool: dict) -> str:
    """Assertion Consumer Service URL for SAML responses.

    AWS serves this at `https://{user pool domain}/saml2/idpresponse`. A pool with
    no domain configured falls back to the local gateway, which is all a
    non-federated setup ever needs.
    """
    base = _pool_domain_base_url(pool) or f"http://{_MINISTACK_HOST}:{_MINISTACK_PORT}"
    return f"{base}/saml2/idpresponse"


def _oidc_callback_url(pool: dict) -> str:
    """OIDC callback URL — external OIDC IdPs redirect back here with `code`+`state`."""
    base = _pool_domain_base_url(pool) or f"http://{_MINISTACK_HOST}:{_MINISTACK_PORT}"
    return f"{base}/oauth2/idpresponse"


# ProviderDetails key -> OpenID Provider metadata key for the same endpoint.
_OIDC_DISCOVERED_ENDPOINTS = {"authorize_url": "authorization_endpoint", "token_url": "token_endpoint"}


def _fetch_json(request, timeout=10, open_url=None, limit=None):
    """(response, parsed body) of a URL or Request: an OSError when it fails, a ValueError when it is not JSON.

    With a limit, the body may be no longer than that many bytes, nor take longer than the timeout as a whole.
    """
    with (open_url or urllib.request.urlopen)(request, timeout=timeout) as resp:
        if limit is None:
            body = resp.read()
        else:
            body, deadline = b"", time.monotonic() + timeout
            while chunk := resp.read1(limit + 1 - len(body)):
                body += chunk
                if len(body) > limit:
                    raise ValueError(f"it is larger than {limit} bytes")
                if time.monotonic() > deadline:
                    raise ValueError(f"it took longer than {timeout} s")
    return resp, json.loads(body.decode("utf-8"))


def _oidc_endpoint(details: dict, key: str) -> str:
    """An external OIDC IdP endpoint: the ProviderDetails value, else the one its issuer's discovery document advertises; "" if neither.

    AWS takes `authorize_url` / `token_url` only for an IdP whose endpoints it
    can't discover from `oidc_issuer`, so an issuer such as Google's, whose
    endpoints are not `{issuer}/authorize` and `{issuer}/token`, works with
    `oidc_issuer` alone. The document must name the configured issuer
    (OpenID Connect Discovery 1.0, section 4.3).
    """
    if details.get(key):
        return details[key]
    issuer = details.get("oidc_issuer", "")
    if not issuer:
        return ""
    try:
        _resp, metadata = _fetch_json(f"{issuer.rstrip('/')}/.well-known/openid-configuration")
    except (OSError, ValueError) as exc:
        logger.warning("Cognito: OIDC discovery for %s failed: %s", issuer, exc)
        return ""
    if not isinstance(metadata, dict) or metadata.get("issuer") != issuer:
        logger.warning("Cognito: OIDC discovery document of %s names another issuer", issuer)
        return ""
    url = metadata.get(_OIDC_DISCOVERED_ENDPOINTS[key])
    return url if isinstance(url, str) else ""


def _saml_sso_url_from_metadata(metadata_xml: str) -> str:
    """The IdP's HTTP-Redirect SingleSignOnService Location, the binding Cognito sends AuthnRequests on; "" if none."""
    if not metadata_xml:
        return ""
    try:
        root = safe_xml_parse(metadata_xml.strip())
    except Exception:
        return ""
    for el in root.iter("{urn:oasis:names:tc:SAML:2.0:metadata}SingleSignOnService"):
        if el.get("Binding") == "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" and el.get("Location"):
            return el.get("Location")
    return ""


def _build_saml_authn_request(pool: dict, destination: str) -> str:
    """Build a minimal SAML AuthnRequest, deflate + base64-encode for HTTP-Redirect binding."""
    req = Element("{urn:oasis:names:tc:SAML:2.0:protocol}AuthnRequest")
    req.set("ID", "_" + new_uuid())
    req.set("Version", "2.0")
    req.set("IssueInstant", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    req.set("AssertionConsumerServiceURL", _acs_url(pool))
    req.set("Destination", destination)
    req.set("ProtocolBinding", "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST")
    issuer = SubElement(req, "{urn:oasis:names:tc:SAML:2.0:assertion}Issuer")
    issuer.text = f"urn:amazon:cognito:sp:{pool.get('Id', '')}"
    xml_bytes = xml_tostring(req, encoding="unicode").encode("utf-8")
    # Raw deflate (strip zlib header/checksum) per SAML HTTP-Redirect binding
    deflated = zlib.compress(xml_bytes)[2:-4]
    return base64.b64encode(deflated).decode()


def _parse_saml_response(saml_response_b64: str) -> dict:
    """Decode and parse a SAML Response, extract NameID and attributes."""
    xml_bytes = base64.b64decode(saml_response_b64)
    root = safe_xml_parse(xml_bytes)
    name_id_el = root.find(".//{urn:oasis:names:tc:SAML:2.0:assertion}Subject/"
                           "{urn:oasis:names:tc:SAML:2.0:assertion}NameID")
    name_id = name_id_el.text if name_id_el is not None else None
    attrs = {}
    for attr_el in root.findall(".//{urn:oasis:names:tc:SAML:2.0:assertion}AttributeStatement/"
                                "{urn:oasis:names:tc:SAML:2.0:assertion}Attribute"):
        attr_name = attr_el.get("Name", "")
        val_el = attr_el.find("{urn:oasis:names:tc:SAML:2.0:assertion}AttributeValue")
        if val_el is not None and val_el.text:
            attrs[attr_name] = val_el.text
    return {"name_id": name_id, "attributes": attrs}


def _all_pools():
    """Iterate ALL user pools across ALL accounts.

    OAuth2 endpoints are accessed by browsers without AWS credentials, so the
    normal account-scoped iteration would miss pools created under a specific
    account.  Yields (pool_id, pool_dict) pairs.
    """
    for (_account_id, _region, pid), pool in _user_pools.all_items():
        yield pid, pool


def _get_pool_unscoped(pool_id: str):
    """Look up a pool globally and pin its owning scope for downstream work."""
    for (account_id, region, pid), pool in _user_pools.all_items():
        if pid == pool_id:
            set_request_account_id(account_id)
            set_request_region(region)
            return pool
    return None


def _find_pool_by_client_id(client_id: str):
    """Return (pool_id, pool, client) or (None, None, None).

    Searches across ALL accounts because OAuth2 endpoints are accessed by
    browsers without AWS credentials, so the normal account-scoped lookup
    would miss pools created under a specific account.
    """
    if _is_metadata_url(client_id):
        return _find_metadata_client(client_id)
    for (account_id, region, pid), pool in _user_pools.all_items():
        client = pool["_clients"].get(client_id)
        if client is not None:
            set_request_account_id(account_id)
            set_request_region(region)
            return pid, pool, client
    return None, None, None


def _cleanup_expired_relay_codes():
    """Remove SAML/OIDC relay auth codes older than _AUTH_CODE_TTL.

    `/saml2/idpresponse` and `/oauth2/idpresponse` run reentrantly, so this can
    run on multiple threads at once while another thread concurrently inserts
    or pops from `_auth_codes` — iterating the live dict view would raise
    "dictionary changed size during iteration". Snapshot with `list(...)`
    first, and `pop(..., None)` rather than `del` since a key collected into
    `expired` may already have been consumed by another thread by the time
    this one gets to remove it.
    """
    now = time.time()
    expired = [k for k, v in list(_auth_codes.items()) if now - v.get("created_at", 0) > _AUTH_CODE_TTL]
    for k in expired:
        _auth_codes.pop(k, None)


def _oauth2_revoke(method, headers, body):
    """POST /oauth2/revoke: a form post revoking a refresh token and the tokens issued from it (recorded on AWS,
    eu-north-1). Success, an unknown token and one already revoked all answer 200 with an empty body."""
    content_type = (headers or {}).get("content-type", "").split(";", 1)[0].strip().lower()
    if method != "POST" or content_type != "application/x-www-form-urlencoded":
        return 415, {}, b""
    form = {k: v[0] for k, v in parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True).items()}
    token = form.get("token", "")
    if not token:
        return _oauth2_error("invalid_request", "Invalid parameter in request")
    cid, csec = _authenticate_client(headers, form)
    _hosted_ui_host.set((headers or {}).get("host", ""))
    claims = _token_claims(token)
    kind = claims.get("token_use")
    metadata = _is_metadata_url(cid) or _is_metadata_url(claims.get("client_id"))
    if metadata:
        client = _cimd_token_client(claims, cid, headers, form)
        refused = (not client or (kind == "refresh" and not _cimd_token_bound(claims, cid, client))
                   or (kind == "access" and claims.get("client_id") != cid))
    else:
        client = _find_pool_by_client_id(cid)[2]
        refused = not client or (client.get("ClientSecret") and csec not in _client_secret_values(client))
    if refused:
        return _oauth2_error("invalid_client", "Invalid client credentials in request", 401)
    if metadata and kind in ("access", "id"):
        return _oauth2_error("unsupported_token_type")
    _revoke_token({"Token": token})
    return 200, {}, b""


def _authenticate_client(headers: dict, form: dict):
    """Extract client_id / client_secret from Basic auth header or form body."""
    auth = headers.get("authorization", "") if headers else ""
    if auth.lower().startswith("basic "):
        try:
            decoded = base64.b64decode(auth.split(" ", 1)[1]).decode("utf-8")
            cid, csec = decoded.split(":", 1)
            # RFC 6749 §2.3.1: the client id and secret are
            # application/x-www-form-urlencoded before base64, so a secret
            # containing "/" or "+" arrives as %2F/%2B and must be decoded to
            # match the stored value. The client_secret_post path already gets
            # this via parse_qs.
            return unquote(cid), unquote(csec)
        except Exception:
            pass
    return form.get("client_id", ""), form.get("client_secret", "")


def _generate_auth_code() -> str:
    return secrets.token_urlsafe(32)


def _cleanup_expired_codes():
    """Remove expired managed-login authorization codes.

    `/oauth2/token` runs reentrantly, so this can run on multiple threads at
    once while `_issue_auth_code_redirect` (from `/login`, on the event loop)
    or another `/oauth2/token` call concurrently inserts or pops from
    `_authorization_codes` — iterating the live dict view would raise
    "dictionary changed size during iteration". Snapshot with `list(...)`
    first, and `pop(..., None)` rather than `del` since a key collected into
    `expired` may already have been consumed by another thread by the time
    this one gets to remove it.
    """
    now = time.time()
    expired = [code for code, entry in list(_authorization_codes.items()) if entry["expires_at"] < now]
    for code in expired:
        _authorization_codes.pop(code, None)


def _verify_pkce(code_verifier: str, code_challenge: str, method: str) -> bool:
    # Cognito supports only S256.
    if method != "S256":
        return False
    digest = hashlib.sha256(code_verifier.encode()).digest()
    computed = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return computed == code_challenge


def _pkce_refusal(code_challenge: str, code_challenge_method: str):
    """Why Cognito refuses an authorize request's PKCE parameters, or None."""
    if bool(code_challenge) != bool(code_challenge_method):
        return "missing_required_code_challenge_parameter"
    if code_challenge and code_challenge_method != "S256":
        return "unsupported_code_challenge_method"
    return None


def _pkce_error_redirect(redirect_uri: str, code_challenge: str, code_challenge_method: str, state: str):
    """The invalid_request redirect for PKCE parameters Cognito refuses, or None."""
    if not _pkce_refusal(code_challenge, code_challenge_method):
        return None
    sep = "&" if "?" in redirect_uri else "?"
    location = f"{redirect_uri}{sep}error=invalid_request"
    if state:
        location += f"&state={quote(state)}"
    return 302, {"Location": location, "Cache-Control": "no-store"}, b""


def _qp(query_params: dict, key: str, default: str = "") -> str:
    """Extract a single value from query_params (which may have list values)."""
    v = query_params.get(key, default)
    return v[0] if isinstance(v, list) else v


# ---------------------------------------------------------------------------
# Entry points — two separate handle_request functions
# ---------------------------------------------------------------------------

async def handle_request(method, path, headers, body, query_params):
    """Unified entry point — dispatches to IDP or Identity based on target prefix."""
    target = headers.get("x-amz-target", "")

    # Path-based endpoints (form-encoded or no body — must run before JSON parse)
    if path.startswith("/oauth2/authorize"):
        return await run_reentrant(handle_oauth2_authorize, method, path, headers, query_params,
                                   thread_name="ministack-cognito-authorize")
    # These three routes can invoke PreSignUp/PreTokenGeneration Lambda triggers,
    # which may call back into ministack over HTTP — run_reentrant gives that
    # callback its own thread instead of queuing behind this request's thread.
    if path.startswith("/saml2/idpresponse"):
        return await run_reentrant(_saml2_idp_response, body, query_params,
                                   thread_name="ministack-cognito-trigger")
    if path.startswith("/oauth2/idpresponse"):
        return await run_reentrant(_oauth2_idp_response, method, body, query_params,
                                   thread_name="ministack-cognito-trigger")
    if path.startswith("/oauth2/token"):
        return await run_reentrant(_run_oauth2_token, {}, query_params, body, headers,
                                   thread_name="ministack-cognito-trigger")
    if path.startswith("/oauth2/revoke"):
        return await run_reentrant(_oauth2_revoke, method, headers, body, thread_name="ministack-cognito-revoke")

    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        return error_response_json("SerializationException", "Invalid JSON", 400)

    if target.startswith("AWSCognitoIdentityService."):
        action = target.split(".")[-1]
        return await _dispatch_identity(action, data)

    if target.startswith("AWSCognitoIdentityProviderService."):
        action = target.split(".")[-1]
        return await _dispatch_idp(action, data)

    return error_response_json("InvalidAction", f"Unknown Cognito target: {target}", 400)


# ---------------------------------------------------------------------------
# IDP dispatcher
# ---------------------------------------------------------------------------

_UNSIGNED_IDP_ACTIONS = {
    "AssociateSoftwareToken",
    "ChangePassword",
    "CompleteWebAuthnRegistration",
    "ConfirmForgotPassword",
    "ConfirmSignUp",
    "DeleteUser",
    "DeleteWebAuthnCredential",
    "ForgotPassword",
    "GetTokensFromRefreshToken",
    "GetUser",
    "GetUserAttributeVerificationCode",
    "GetUserAuthFactors",
    "GlobalSignOut",
    "InitiateAuth",
    "ListWebAuthnCredentials",
    "ResendConfirmationCode",
    "RespondToAuthChallenge",
    "RevokeToken",
    "SetUserMFAPreference",
    "SignUp",
    "StartWebAuthnRegistration",
    "UpdateAuthEventFeedback",
    "UpdateUserAttributes",
    "VerifySoftwareToken",
    "VerifyUserAttribute",
}

_UNSIGNED_IDENTITY_ACTIONS = {
    "GetCredentialsForIdentity",
    "GetId",
    "GetOpenIdToken",
    "UnlinkIdentity",
}


def _pool_id_from_token(token: str) -> str:
    if not isinstance(token, str) or not token:
        return ""
    try:
        claims = _decode_id_token_unverified(token)
    except (ValueError, TypeError, json.JSONDecodeError):
        return ""
    if not isinstance(claims, dict):
        return ""
    issuer = claims.get("iss", "")
    if not isinstance(issuer, str):
        return ""
    return issuer.rsplit("/", 1)[-1] if "/" in issuer else ""


def _pool_scope_for_client(client_id: str):
    """Find a client owner within the ambient account without widening tenants."""
    if not client_id:
        return None
    account_id = get_account_id()
    request_region = get_region()
    matches = []
    for (owner_account, region, pool_id), pool in _user_pools.all_items():
        if owner_account != account_id or client_id not in pool.get("_clients", {}):
            continue
        if region == request_region:
            return pool_id, region
        matches.append((pool_id, region))
    return matches[0] if len(matches) == 1 else None


def _pin_unsigned_idp_scope(data: dict) -> None:
    pool_id = data.get("UserPoolId", "")

    if not pool_id:
        session = _challenge_sessions.get(data.get("Session", ""))
        if session:
            pool_id = session.get("pool_id", "")

    if not pool_id:
        for field in ("AccessToken", "RefreshToken", "Token"):
            token = data.get(field, "")
            if not isinstance(token, str) or not token:
                continue
            pool_id = _pool_id_from_token(token)
            if not pool_id:
                pool_id = (_refresh_tokens.get(token) or {}).get("pool_id", "")
            if pool_id:
                break

    if pool_id:
        set_request_region(_pool_region(pool_id))
        return

    client_scope = _pool_scope_for_client(data.get("ClientId", ""))
    if client_scope:
        _pool_id, region = client_scope
        set_request_region(region)


_SECRET_HASH_PARAMETERS = {
    "SignUp": "",
    "ConfirmSignUp": "",
    "ResendConfirmationCode": "",
    "ForgotPassword": "",
    "ConfirmForgotPassword": "",
    "InitiateAuth": "AuthParameters",
    "AdminInitiateAuth": "AuthParameters",
    "RespondToAuthChallenge": "ChallengeResponses",
    "AdminRespondToAuthChallenge": "ChallengeResponses",
}


def _validate_client_secret_hash(action: str, data: dict):
    """Authenticate confidential app clients before user changes or triggers.

    Enforced under AUTH=true.
    Refresh authentication uses the token owner's username (or sub for a
    UsernameAttributes pool), rather than the alias used at initial sign-in.
    """
    parameter = _SECRET_HASH_PARAMETERS.get(action)
    if parameter is None:
        return None
    cid = data.get("ClientId")
    if action.startswith("Admin"):
        pool = _user_pools.get(data.get("UserPoolId"))
    else:
        pool, _pid = _pool_for_client(cid)
    client = (pool or {}).get("_clients", {}).get(cid)
    if not client:
        # Let the operation retain its own missing-pool/client errors.
        return None

    params = data.get(parameter, {}) if parameter else data
    if parameter == "ChallengeResponses":
        session = _challenge_sessions.get(data.get("Session"))
        if session and (session["client_id"] != cid or session["pool_id"] != pool["Id"]):
            return error_response_json("NotAuthorizedException", "Invalid session for the user.", 400)

    username = params.get("USERNAME" if parameter else "Username")
    refreshing = parameter == "AuthParameters" and data.get("AuthFlow") in ("REFRESH_TOKEN_AUTH", "REFRESH_TOKEN")
    if refreshing and not client.get("ClientSecret") and _rotation_grace(pool, cid) is not None:
        # A public client that rotates refresh tokens is refused the flow ahead of its token.
        return None
    if refreshing:
        # AWS rejects invalid refresh tokens before examining their secret hash.
        user, error = _refresh_auth_user(pool, pool["Id"], cid, params.get("REFRESH_TOKEN", ""))
        if error:
            return error
        username = (
            _attr_list_to_dict(user.get("Attributes", [])).get("sub")
            if pool.get("UsernameAttributes") else user["Username"]
        )

    supplied = params.get("SECRET_HASH" if parameter else "SecretHash")
    if not client.get("ClientSecret"):
        # AWS ignores an extra hash on refresh and challenge responses, but
        # rejects it on initial authentication and the self-service APIs.
        if refreshing or parameter == "ChallengeResponses":
            return None
        if supplied:
            return error_response_json(
                "InvalidParameterException",
                f"App client {cid} is not configured for secret but secret hash was received", 400,
            )
        return None
    if not supplied:
        return error_response_json(
            "NotAuthorizedException",
            f"Client {cid} is configured with secret but SECRET_HASH was not received", 400,
        )
    if isinstance(username, str) and isinstance(supplied, str) and supplied.isascii():
        for secret_value in _client_secret_values(client):
            try:
                expected = base64.b64encode(hmac.new(
                    secret_value.encode("utf-8"),
                    (username + cid).encode("utf-8"), hashlib.sha256,
                ).digest())
            except UnicodeEncodeError:
                continue
            if hmac.compare_digest(expected, supplied.encode("ascii")):
                return None
    return error_response_json(
        "NotAuthorizedException", f"Unable to verify secret hash for client {cid}", 400,
    )


# AuthFlow -> (the ExplicitAuthFlows entries that enable it, the refusal without one)
_PASSWORD_AUTH_FLOWS = {
    "USER_PASSWORD_AUTH": ({"ALLOW_USER_PASSWORD_AUTH", "USER_PASSWORD_AUTH"},
                           "USER_PASSWORD_AUTH flow not enabled for this client"),
    "ADMIN_USER_PASSWORD_AUTH": ({"ALLOW_ADMIN_USER_PASSWORD_AUTH", "ADMIN_NO_SRP_AUTH"},
                                 "Auth flow not enabled for this client"),
    "ADMIN_NO_SRP_AUTH": ({"ALLOW_ADMIN_USER_PASSWORD_AUTH", "ADMIN_NO_SRP_AUTH"},
                          "Auth flow not enabled for this client"),
}


def _auth_flow_error(action: str, data: dict):
    """InvalidParameterException for a password flow the app client's ExplicitAuthFlows leaves out, or None."""
    flow = data.get("AuthFlow")
    if (not isinstance(flow, str) or not action.endswith("InitiateAuth")
            or action.startswith("Admin") != flow.startswith("ADMIN_")):
        return None
    enabling = _PASSWORD_AUTH_FLOWS.get(flow)
    if not enabling:
        return None
    cid = data.get("ClientId")
    pool = _user_pools.get(data.get("UserPoolId")) if action.startswith("Admin") else _pool_for_client(cid)[0]
    flows = set(((pool or {}).get("_clients", {}).get(cid) or {}).get("ExplicitAuthFlows") or [])
    if flows and not flows & enabling[0]:
        return error_response_json("InvalidParameterException", enabling[1], 400)
    return None


def _run_idp_handler(handler, action: str, data: dict):
    if action in ("InitiateAuth", "GetTokensFromRefreshToken", "RevokeToken") and _is_metadata_url(data.get("ClientId")):
        return _branding_invalid(
            f"1 validation error detected: Value '{data['ClientId']}' at 'clientId' failed to satisfy constraint: "
            f"Member must satisfy regular expression pattern: {_CIMD_CLIENT_ID_RE.pattern}")
    if action in _UNSIGNED_IDP_ACTIONS:
        _pin_unsigned_idp_scope(data)
    from ministack.app import AUTH
    error = (_validate_client_secret_hash(action, data) or _auth_flow_error(action, data)
             or _access_token_error(data) or _confirmation_code_error(action, data)) if AUTH else None
    if error:
        return error
    try:
        return handler(data)
    except (_PreTokenRejected, _PreTokenUnavailable) as e:
        return _pretoken_error(e)
    except _PostAuthenticationInvalid as e:
        return error_response_json("InvalidLambdaResponseException", str(e), 400)


def _run_identity_handler(handler, action: str, data: dict):
    if action in _UNSIGNED_IDENTITY_ACTIONS:
        identity_id = data.get("IdentityPoolId") or data.get("IdentityId")
        if identity_id:
            set_request_region(_region_from_identity_id(identity_id))
    return handler(data)

async def _dispatch_idp(action: str, data: dict):
    handlers = {
        # User Pool CRUD
        "CreateUserPool": _create_user_pool,
        "DeleteUserPool": _delete_user_pool,
        "DescribeUserPool": _describe_user_pool,
        "ListUserPools": _list_user_pools,
        "UpdateUserPool": _update_user_pool,
        "AddCustomAttributes": _add_custom_attributes,
        # User Pool Client CRUD
        "CreateUserPoolClient": _create_user_pool_client,
        "DeleteUserPoolClient": _delete_user_pool_client,
        "DescribeUserPoolClient": _describe_user_pool_client,
        "AddUserPoolClientSecret": _add_user_pool_client_secret,
        "ListUserPoolClientSecrets": _list_user_pool_client_secrets,
        "DeleteUserPoolClientSecret": _delete_user_pool_client_secret,
        "ListUserPoolClients": _list_user_pool_clients,
        "UpdateUserPoolClient": _update_user_pool_client,
        "GetUICustomization": _get_ui_customization,
        "SetUICustomization": _set_ui_customization,
        # Managed login branding
        "CreateManagedLoginBranding": _create_managed_login_branding,
        "DescribeManagedLoginBranding": _describe_managed_login_branding,
        "DescribeManagedLoginBrandingByClient": _describe_managed_login_branding_by_client,
        "UpdateManagedLoginBranding": _update_managed_login_branding,
        "DeleteManagedLoginBranding": _delete_managed_login_branding,
        # Client ID metadata documents
        "CreateCIMDPolicy": _create_cimd_policy,
        "DescribeCIMDPolicy": _describe_cimd_policy,
        "UpdateCIMDPolicy": _update_cimd_policy,
        "DeleteCIMDPolicy": _delete_cimd_policy,
        "ListCIMDPolicies": _list_cimd_policies,
        "ListClientMetadataURLs": _list_client_metadata_urls,
        "UpdateClientMetadataURLState": _update_client_metadata_url_state,
        # Resource Servers
        "CreateResourceServer": _create_resource_server,
        "UpdateResourceServer": _update_resource_server,
        "DescribeResourceServer": _describe_resource_server,
        "DeleteResourceServer": _delete_resource_server,
        "ListResourceServers": _list_resource_servers,
        # User management
        "AdminCreateUser": _admin_create_user,
        "AdminDeleteUser": _admin_delete_user,
        "AdminGetUser": _admin_get_user,
        "AdminGetUserAuthFactors": _admin_get_user_auth_factors,
        "ListUsers": _list_users,
        "AdminSetUserPassword": _admin_set_user_password,
        "AdminUpdateUserAttributes": _admin_update_user_attributes,
        "AdminConfirmSignUp": _admin_confirm_sign_up,
        "AdminDisableUser": _admin_disable_user,
        "AdminEnableUser": _admin_enable_user,
        "AdminResetUserPassword": _admin_reset_user_password,
        "AdminUserGlobalSignOut": _admin_user_global_sign_out,
        "AdminListGroupsForUser": _admin_list_groups_for_user,
        "AdminListUserAuthEvents": _admin_list_user_auth_events,
        "AdminUpdateAuthEventFeedback": _admin_update_auth_event_feedback,
        "UpdateAuthEventFeedback": _update_auth_event_feedback,
        "AdminAddUserToGroup": _admin_add_user_to_group,
        "AdminRemoveUserFromGroup": _admin_remove_user_from_group,
        # Auth flows
        "AdminInitiateAuth": _admin_initiate_auth,
        "AdminRespondToAuthChallenge": _admin_respond_to_auth_challenge,
        "InitiateAuth": _initiate_auth,
        "GetTokensFromRefreshToken": _get_tokens_from_refresh_token,
        "RespondToAuthChallenge": _respond_to_auth_challenge,
        "GlobalSignOut": _global_sign_out,
        "RevokeToken": _revoke_token_api,
        # Self-service
        "SignUp": _sign_up,
        "ConfirmSignUp": _confirm_sign_up,
        "ResendConfirmationCode": _resend_confirmation_code,
        "ForgotPassword": _forgot_password,
        "ConfirmForgotPassword": _confirm_forgot_password,
        "ChangePassword": _change_password,
        "GetUser": _get_user,
        "GetUserAuthFactors": _get_user_auth_factors,
        "ListWebAuthnCredentials": _list_web_authn_credentials,
        "StartWebAuthnRegistration": _start_web_authn_registration,
        "CompleteWebAuthnRegistration": _complete_web_authn_registration,
        "DeleteWebAuthnCredential": _delete_web_authn_credential,
        "UpdateUserAttributes": _update_user_attributes,
        "GetUserAttributeVerificationCode": _get_user_attribute_verification_code,
        "VerifyUserAttribute": _verify_user_attribute,
        "DeleteUser": _delete_user,
        # Groups
        "CreateGroup": _create_group,
        "DeleteGroup": _delete_group,
        "GetGroup": _get_group,
        "ListGroups": _list_groups,
        "ListUsersInGroup": _list_users_in_group,
        # Domain
        "CreateUserPoolDomain": _create_user_pool_domain,
        "DeleteUserPoolDomain": _delete_user_pool_domain,
        "DescribeUserPoolDomain": _describe_user_pool_domain,
        "UpdateUserPoolDomain": _update_user_pool_domain,
        # Identity Providers
        "CreateIdentityProvider": _create_identity_provider,
        "DescribeIdentityProvider": _describe_identity_provider,
        "UpdateIdentityProvider": _update_identity_provider,
        "DeleteIdentityProvider": _delete_identity_provider,
        "ListIdentityProviders": _list_identity_providers,
        "GetIdentityProviderByIdentifier": _get_identity_provider_by_identifier,
        "AdminLinkProviderForUser": _admin_link_provider_for_user,
        "AdminDisableProviderForUser": _admin_disable_provider_for_user,
        # MFA
        "GetUserPoolMfaConfig": _get_user_pool_mfa_config,
        "SetUserPoolMfaConfig": _set_user_pool_mfa_config,
        "AssociateSoftwareToken": _associate_software_token,
        "VerifySoftwareToken": _verify_software_token,
        "AdminSetUserMFAPreference": _admin_set_user_mfa_preference,
        "SetUserMFAPreference": _set_user_mfa_preference,
        # Tags
        "TagResource": _idp_tag_resource,
        "UntagResource": _idp_untag_resource,
        "ListTagsForResource": _idp_list_tags_for_resource,
    }
    handler = handlers.get(action)
    if not handler:
        return error_response_json("InvalidAction", f"Unknown Cognito IDP action: {action}", 400)
    # Run the sync handler in a worker thread so trigger Lambdas (which call
    # back into ministack over HTTP) don't deadlock against a blocked event
    # loop. The Lambda response path needs the loop free to accept new
    # requests while _execute_function is running.
    return await run_reentrant(_run_idp_handler, handler, action, data,
                               thread_name="ministack-cognito-trigger")


# ---------------------------------------------------------------------------
# Identity Pool dispatcher
# ---------------------------------------------------------------------------

async def _dispatch_identity(action: str, data: dict):
    handlers = {
        "CreateIdentityPool": _create_identity_pool,
        "DeleteIdentityPool": _delete_identity_pool,
        "DescribeIdentityPool": _describe_identity_pool,
        "ListIdentityPools": _list_identity_pools,
        "UpdateIdentityPool": _update_identity_pool,
        "GetId": _get_id,
        "GetCredentialsForIdentity": _get_credentials_for_identity,
        "GetOpenIdToken": _get_open_id_token,
        "SetIdentityPoolRoles": _set_identity_pool_roles,
        "GetIdentityPoolRoles": _get_identity_pool_roles,
        "SetPrincipalTagAttributeMap": _set_principal_tag_attribute_map,
        "GetPrincipalTagAttributeMap": _get_principal_tag_attribute_map,
        "ListIdentities": _list_identities,
        "DescribeIdentity": _describe_identity,
        "MergeDeveloperIdentities": _merge_developer_identities,
        "UnlinkDeveloperIdentity": _unlink_developer_identity,
        "UnlinkIdentity": _unlink_identity,
        "TagResource": _identity_tag_resource,
        "UntagResource": _identity_untag_resource,
        "ListTagsForResource": _identity_list_tags_for_resource,
    }
    handler = handlers.get(action)
    if not handler:
        return error_response_json("InvalidAction", f"Unknown Cognito Identity action: {action}", 400)
    return await run_reentrant(_run_identity_handler, handler, action, data,
                               thread_name="ministack-cognito-trigger")


# ===========================================================================
# USER POOL CRUD
# ===========================================================================

_USER_POOL_TIERS = ("ESSENTIALS", "LITE", "PLUS")


def _threat_protection_on(add_ons) -> bool:
    return (add_ons or {}).get("AdvancedSecurityMode", "OFF") != "OFF"


def _user_pool_tier(pool: dict) -> str:
    """The pool's feature plan, defaulting as CreateUserPool does when the request omits it."""
    tier = pool.get("UserPoolTier")
    if tier is None:
        tier = "PLUS" if _threat_protection_on(pool.get("UserPoolAddOns")) else "ESSENTIALS"
    return tier


def _first_auth_factors(policies) -> list:
    return ((policies or {}).get("SignInPolicy") or {}).get("AllowedFirstAuthFactors") or ["PASSWORD"]


def _sign_in_policy_error(policies, mfa: str, webauthn):
    """Refuse a sign-in policy without PASSWORD, or with first factors the required MFA rules out; else None."""
    factors = set(_first_auth_factors(policies))
    if mfa != "ON":
        message = None if "PASSWORD" in factors else (
            "Password should be configured as one of the allowed first auth factors.")
    elif "PASSWORD" not in factors:
        message = "Password needs to be enabled as one of the authFactor if MFA is enabled."
    elif factors - {"PASSWORD", "WEB_AUTHN"}:
        message = _OTP_FACTOR_WITH_MFA
    elif "WEB_AUTHN" in factors and not _webauthn_is_multi_factor(webauthn):
        message = "WEB_AUTHN cannot be used as an auth factor when MFA is enabled if not configured for MFA."
    else:
        message = None
    return error_response_json("InvalidParameterException", message, 400) if message else None


_OTP_FACTOR_WITH_MFA = "Only PASSWORD and WEB_AUTHN (if configured) can be enabled as an auth factor if MFA is enabled."


def _user_pool_tier_error(tier, add_ons, policies, current=None, cimd=False):
    """Refuse an unknown tier or a feature it lacks: threat protection on ESSENTIALS, password history and first
    factors other than PASSWORD on LITE."""
    if tier not in _USER_POOL_TIERS:
        return error_response_json(
            "InvalidParameterException",
            f"1 validation error detected: Value '{tier}' at 'userPoolTier' failed to satisfy constraint: "
            f"Member must satisfy enum value set: [{', '.join(_USER_POOL_TIERS)}]", 400)
    if tier == "ESSENTIALS" and _threat_protection_on(add_ons):
        feature = "Threat Protection"
    elif tier == "LITE" and cimd:
        feature = _CIMD_FEATURE
    elif tier == "LITE" and ((policies or {}).get("PasswordPolicy") or {}).get("PasswordHistorySize"):
        feature = "Password History"
    elif tier == "LITE" and set(_first_auth_factors(policies)) - {"PASSWORD"}:
        feature = "Passwordless Sign-In"
    else:
        return None
    # A plan change the pool's features rule out has its own error code.
    code = "TierChangeNotAllowedException" if current not in (None, tier) else "FeatureUnavailableInTierException"
    return error_response_json(
        code, f"The following features need to be disabled for the {tier} pricing tier configured: {feature}", 400)


def _custom_sender_key_error(lambda_config):
    """The error AWS answers for a custom sender trigger without a usable KMSKeyID, or None."""
    lambda_config = lambda_config or {}
    if not (lambda_config.get("CustomEmailSender") or lambda_config.get("CustomSMSSender")):
        return None
    key_id = lambda_config.get("KMSKeyID")
    if not key_id:
        return error_response_json(
            "InvalidParameterException", "KMSKeyId parameter is required when Custom SMS/Email Lambda trigger is used.", 400)
    if not _KMS_KEY_ARN_RE.fullmatch(key_id):
        return error_response_json("InvalidParameterException", (
            f"1 validation error detected: Value '{key_id}' at 'lambdaConfig.kMSKeyID' failed to satisfy constraint: "
            f"Member must satisfy regular expression pattern: {_KMS_KEY_ARN_RE.pattern}"), 400)
    if ":alias/" in key_id:
        return error_response_json("InvalidParameterException", (
            "Encountered error when CreateGrant was attempted on the input KMS key - "
            "Key Aliases are not supported for this operation."), 400)
    from ministack.services import kms as kms_mod
    key = kms_mod._resolve_key(key_id)
    if not key:
        return error_response_json("InvalidParameterException", (
            f"Encountered error when CreateGrant was attempted on the input KMS key - Key '{key_id}' does not exist"), 400)
    if key.get("KeyState") == "PendingDeletion":
        return error_response_json("InvalidParameterException", (
            f"Encountered error when CreateGrant was attempted on the input KMS key - {key_id} is pending deletion."), 400)
    return None


_KMS_KEY_ARN_RE = re.compile(
    r"arn:[\w+=/,.@-]+:[\w+=/,.@-]+:([\w+=/,.@-]*)?:[0-9]+:[\w+=/,.@-]+(:[\w+=/,.@-]+)?(:[\w+=/,.@-]+)?")
_TEMPORARY_PASSWORD_RE = re.compile(r"^[\S]+.*[\S]+$")


def _sms_configuration_error(auto_verified, sms_configuration):
    if "phone_number" in (auto_verified or []) and not sms_configuration:
        return error_response_json(
            "InvalidParameterException", "SMS configuration is required when phone_number is selected for auto verification", 400)
    return None


def _update_settings_error(auto_verified, update_settings):
    kept = (update_settings or {}).get("AttributesRequireVerificationBeforeUpdate") or []
    if not set(kept) <= set(auto_verified or []):
        return error_response_json("InvalidParameterException",
                                   "All attributes in AttributesRequireVerificationBeforeUpdate must exist in AutoVerifiedAttributes", 400)
    return None


def _create_user_pool(data):
    name = data.get("PoolName")
    if not name:
        return error_response_json("InvalidParameterException", "PoolName is required.", 400)
    err = (_custom_sender_key_error(data.get("LambdaConfig"))
           or _sms_configuration_error(data.get("AutoVerifiedAttributes"), data.get("SmsConfiguration"))
           or _update_settings_error(data.get("AutoVerifiedAttributes"), data.get("UserAttributeUpdateSettings")))
    if err:
        return err

    # "You can't require that users provide a value for the attribute" — a
    # custom (or developer-only) schema entry with Required=true is a pool
    # real Cognito refuses to create.
    for raw in data.get("Schema") or []:
        if (isinstance(raw, dict) and raw.get("Required")
                and _schema_attribute_name(raw).startswith(
                    (_ATTRIBUTE_CUSTOM_PREFIX, _ATTRIBUTE_DEV_PREFIX))):
            return error_response_json(
                "InvalidParameterException",
                "Required custom attributes are not supported.", 400)
    tier = _user_pool_tier(data)
    # What AWS says to first factors that clash with MFA required at creation is not known.
    err = (_user_pool_tier_error(tier, data.get("UserPoolAddOns"), data.get("Policies"))
           or _sign_in_policy_error(data.get("Policies"), "OFF", None))
    if err:
        return err

    pid = _pool_id()
    now = _now_epoch()
    pool = {
        "Id": pid,
        "Name": name,
        "Arn": _pool_arn(pid),
        "CreationDate": now,
        "LastModifiedDate": now,
        "Policies": data.get("Policies", {
            "PasswordPolicy": {
                "MinimumLength": 8,
                "RequireUppercase": True,
                "RequireLowercase": True,
                "RequireNumbers": True,
                "RequireSymbols": True,
                "TemporaryPasswordValidityDays": 7,
            }
        }),
        "SchemaAttributes": _build_schema_attributes(data.get("Schema")),
        "AutoVerifiedAttributes": data.get("AutoVerifiedAttributes", []),
        "AliasAttributes": data.get("AliasAttributes", []),
        "UsernameAttributes": data.get("UsernameAttributes", []),
        "SmsVerificationMessage": data.get("SmsVerificationMessage", ""),
        "EmailVerificationMessage": data.get("EmailVerificationMessage", ""),
        "EmailVerificationSubject": data.get("EmailVerificationSubject", ""),
        "SmsAuthenticationMessage": data.get("SmsAuthenticationMessage", ""),
        "MfaConfiguration": data.get("MfaConfiguration", "OFF"),
        "EstimatedNumberOfUsers": 0,
        "EmailConfiguration": _email_configuration_out(data.get("EmailConfiguration", {})),
        "SmsConfiguration": data.get("SmsConfiguration", {}),
        "UserPoolTags": data.get("UserPoolTags", {}),
        "AdminCreateUserConfig": data.get("AdminCreateUserConfig", {
            "AllowAdminCreateUserOnly": False,
            "UnusedAccountValidityDays": 7,
        }),
        "AccountRecoverySetting": data.get("AccountRecoverySetting", {}),
        "DeletionProtection": data.get("DeletionProtection", "INACTIVE"),
        "LambdaConfig": data.get("LambdaConfig", {}),
        "UserPoolTier": tier,
        "Domain": None,
        "CustomDomain": None,
        "_clients": {},
        "_users": {},
        "_groups": {},
        "_identity_providers": {},
        "_resource_servers": {},
    }
    if data.get("DeviceConfiguration"):
        pool["DeviceConfiguration"] = data["DeviceConfiguration"]
    if data.get("UsernameConfiguration"):
        pool["UsernameConfiguration"] = data["UsernameConfiguration"]
    if data.get("UserPoolAddOns"):
        pool["UserPoolAddOns"] = data["UserPoolAddOns"]
    if data.get("VerificationMessageTemplate"):
        pool["VerificationMessageTemplate"] = data["VerificationMessageTemplate"]
    if data.get("UserAttributeUpdateSettings"):
        pool["UserAttributeUpdateSettings"] = data["UserAttributeUpdateSettings"]
    _user_pools[pid] = pool
    logger.info("Cognito: CreateUserPool %s (%s)", name, pid)
    return json_response({"UserPool": _pool_out(pool)})


def _delete_user_pool(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    for configured in (pool.get("Domain"), pool.get("CustomDomain")):
        if configured:
            _pool_domain_map.pop(configured, None)
    del _user_pools[pid]
    _drop_pool_keys(pid)
    return json_response({})


def _describe_user_pool(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    return json_response({"UserPool": _pool_out(pool)})


def _list_user_pools(data):
    max_results = min(data.get("MaxResults", 60), 60)
    next_token = data.get("NextToken")
    pools = sorted(_user_pools.values(), key=lambda p: p["CreationDate"])
    start = int(next_token) if next_token else 0
    page = pools[start:start + max_results]
    resp = {
        "UserPools": [
            {"Id": p["Id"], "Name": p["Name"],
             "LastModifiedDate": p["LastModifiedDate"], "CreationDate": p["CreationDate"]}
            for p in page
        ]
    }
    if start + max_results < len(pools):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


def _with_sign_in_policy(policies, current) -> dict:
    """*policies* with the SignInPolicy they leave out: that of *current*, else PASSWORD alone."""
    return {**(policies or {}), "SignInPolicy": {"AllowedFirstAuthFactors": _first_auth_factors(
        policies if (policies or {}).get("SignInPolicy") else current)}}


def _update_user_pool(data, check_mfa=True):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    if "LambdaConfig" in data:
        err = _custom_sender_key_error(data["LambdaConfig"])
        if err:
            return err
    err = _sms_configuration_error(data.get("AutoVerifiedAttributes"), data.get("SmsConfiguration")) or _update_settings_error(
        # Measured: an omitted AutoVerifiedAttributes counts as none, an omitted setting as the stored one.
        data.get("AutoVerifiedAttributes", []),
        data.get("UserAttributeUpdateSettings", pool.get("UserAttributeUpdateSettings")))
    if err:
        return err
    policies = (_with_sign_in_policy(data["Policies"], pool.get("Policies")) if "Policies" in data
                else pool.get("Policies"))
    # An omitted tier keeps the pool's plan; omitted add-ons stay out of the check, AWS resets them.
    current = _user_pool_tier(pool)
    # A pool saved by an older version may have first factors that are refused now. It can still be updated otherwise.
    sends_factors = bool((data.get("Policies") or {}).get("SignInPolicy"))
    checked = policies if sends_factors or data.get("UserPoolTier", current) != current else {
        **(policies or {}), "SignInPolicy": None}
    err = _user_pool_tier_error(data.get("UserPoolTier", current), data.get("UserPoolAddOns"),
                                checked, current, cimd=bool(pool.get("_cimd_policies")))
    if not err and check_mfa and data.get("MfaConfiguration") == "ON" and pool.get("MfaConfiguration") != "ON":
        err = error_response_json("InvalidParameterException",
                                  "Cannot turn MFA functionality ON, once the user pool has been created.", 400)
    if not err and sends_factors:
        mfa = data.get("MfaConfiguration", pool.get("MfaConfiguration")) if check_mfa else "OFF"
        err = _sign_in_policy_error(policies, mfa, pool.get("WebAuthnConfiguration"))
    if err:
        return err
    updatable = {
        "Policies", "AutoVerifiedAttributes", "SmsVerificationMessage",
        "EmailVerificationMessage", "EmailVerificationSubject",
        "SmsAuthenticationMessage", "MfaConfiguration", "DeviceConfiguration",
        "EmailConfiguration", "SmsConfiguration", "UserPoolTags",
        "AdminCreateUserConfig", "UserPoolAddOns", "VerificationMessageTemplate",
        "AccountRecoverySetting", "LambdaConfig",
        "UserAttributeUpdateSettings", "UserPoolTier",
        # Deletion protection is switched off through UpdateUserPool before a
        # protected pool can be deleted (per the DeletionProtection property
        # on the CloudFormation resource reference).
        "DeletionProtection",
    }
    for k in updatable:
        if k in data:
            pool[k] = data[k]
    if "Policies" in data:
        pool["Policies"] = policies
    if data.get("PoolName"):
        pool["Name"] = data["PoolName"]
    if "EmailConfiguration" in data:
        pool["EmailConfiguration"] = _email_configuration_out(data["EmailConfiguration"])
    pool["LastModifiedDate"] = _now_epoch()
    return json_response({})


def _add_custom_attributes(data):
    # https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_AddCustomAttributes.html
    # Adds to the pool schema only: 1-25 attributes per call, each stored under
    # its `custom:` (or `dev:`) prefix, and custom attributes can never be
    # removed or redefined afterwards.
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    custom_attributes = data.get("CustomAttributes")
    if not isinstance(custom_attributes, list) or not custom_attributes:
        return error_response_json(
            "InvalidParameterException",
            "1 validation error detected: Value null at 'customAttributes' failed to "
            "satisfy constraint: Member must not be null", 400)
    if len(custom_attributes) > 25:
        return error_response_json(
            "InvalidParameterException",
            "1 validation error detected: Value at 'customAttributes' failed to satisfy "
            "constraint: Member must have length less than or equal to 25", 400)

    existing = {a["Name"] for a in _ensure_schema_attributes(pool)["SchemaAttributes"]}
    additions = []
    for raw in custom_attributes:
        if not isinstance(raw, dict) or not (raw.get("Name") or "").strip():
            return error_response_json(
                "InvalidParameterException", "Invalid attribute name.", 400)
        attr = _normalize_schema_attribute(raw)
        if not attr["Name"].startswith((_ATTRIBUTE_CUSTOM_PREFIX, _ATTRIBUTE_DEV_PREFIX)):
            # A standard attribute name is not a custom attribute; AWS refuses
            # rather than silently redefining the standard schema entry.
            return error_response_json(
                "InvalidParameterException",
                f"{attr['Name']} is a standard attribute and cannot be added as a "
                "custom attribute.", 400)
        if attr["Name"] in existing:
            return error_response_json(
                "InvalidParameterException",
                f"{attr['Name']}: Attribute already exists in the schema.", 400)
        if attr.get("Required"):
            return error_response_json(
                "InvalidParameterException",
                "Required custom attributes are not supported.", 400)
        existing.add(attr["Name"])
        additions.append(attr)

    if _custom_attribute_count(pool) + len(additions) > _MAX_CUSTOM_ATTRIBUTES:
        return error_response_json(
            "InvalidParameterException",
            f"user pool can have up to {_MAX_CUSTOM_ATTRIBUTES} custom attributes.", 400)

    pool["SchemaAttributes"].extend(additions)
    pool["LastModifiedDate"] = _now_epoch()
    logger.info("Cognito: AddCustomAttributes %s (%s)",
                ", ".join(a["Name"] for a in additions), pid)
    return json_response({})


def _email_configuration_out(email_configuration) -> dict:
    # AWS reports EmailSendingAccount even when the request omitted it: an
    # unspecified account means Cognito's built-in mailer.
    # https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_EmailConfigurationType.html
    config = dict(email_configuration or {})
    # Cognito reports its default mailer even when no explicit email options
    # were supplied. This also normalizes pools created by older MiniStack
    # versions whose persisted EmailConfiguration was empty.
    config.setdefault("EmailSendingAccount", "COGNITO_DEFAULT")
    return config


def _pool_out(pool: dict) -> dict:
    _ensure_schema_attributes(pool)
    output = {k: v for k, v in pool.items() if not k.startswith("_")}
    output["UserPoolTier"] = _user_pool_tier(pool)
    output["Policies"] = _with_sign_in_policy(pool.get("Policies"), None)
    if "EmailConfiguration" in output:
        output["EmailConfiguration"] = _email_configuration_out(
            output["EmailConfiguration"]
        )
    return output


# ===========================================================================
# USER POOL CLIENT CRUD
# ===========================================================================

def _refresh_token_rotation(rotation, explicit_auth_flows):
    """The client's stored RefreshTokenRotation and the error AWS answers for it, one of them None."""
    grace = rotation.get("RetryGracePeriodSeconds", 0)
    if isinstance(grace, bool):
        return None, error_response_json(
            "SerializationException", f"{str(grace).upper()}_VALUE can not be converted to an Integer", 400)
    if isinstance(grace, str):
        return None, error_response_json("SerializationException", "STRING_VALUE can not be converted to an Integer", 400)
    if isinstance(grace, float):
        grace = int(grace)
    feature = rotation.get("Feature")
    errors = []
    if feature is None:
        errors.append("Value null at 'refreshTokenRotation.feature' failed to satisfy constraint: Member must not be null")
    elif feature not in ("ENABLED", "DISABLED"):
        errors.append(f"Value '{feature}' at 'refreshTokenRotation.feature' failed to satisfy constraint: "
                      "Member must satisfy enum value set: [ENABLED, DISABLED]")
    if isinstance(grace, int) and grace > 60:
        errors.append(f"Value '{grace}' at 'refreshTokenRotation.retryGracePeriodSeconds' "
                      "failed to satisfy constraint: Member must have value less than or equal to 60")
    elif isinstance(grace, int) and grace < 0:
        errors.append(f"Value '{grace}' at 'refreshTokenRotation.retryGracePeriodSeconds' "
                      "failed to satisfy constraint: Member must have value greater than or equal to 0")
    if errors:
        return None, _validation_errors(errors)
    if feature == "ENABLED" and "ALLOW_REFRESH_TOKEN_AUTH" in (explicit_auth_flows or []):
        return None, error_response_json("InvalidParameterException", (
            "ALLOW_REFRESH_TOKEN_AUTH is not a permitted ExplicitAuthFlow when refresh token rotation is enabled."), 400)
    # A disabled rotation keeps no grace period.
    return {"Feature": feature, "RetryGracePeriodSeconds": int(grace or 0) if feature == "ENABLED" else 0}, None


def _unknown_supported_provider(pool, data):
    """The error AWS answers for the first SupportedIdentityProviders name the pool does not have, else None."""
    for name in data.get("SupportedIdentityProviders") or []:
        # The match is case-sensitive, also for COGNITO.
        if name != "COGNITO" and name not in pool.get("_identity_providers", {}):
            return error_response_json(
                "InvalidParameterException",
                f"The provider {name} does not exist for User Pool {pool['Id']}.", 400)
    return None


def _create_user_pool_client(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    err = _unknown_supported_provider(pool, data)
    if err:
        return err
    rotation = None
    if data.get("RefreshTokenRotation") is not None:
        rotation, err = _refresh_token_rotation(data["RefreshTokenRotation"], data.get("ExplicitAuthFlows"))
        if err:
            return err

    cid = _client_id()
    now = _now_epoch()
    generate_secret = data.get("GenerateSecret", False)
    client = {
        "UserPoolId": pid,
        "ClientName": data.get("ClientName", ""),
        "ClientId": cid,
        "ClientSecret": _client_secret() if generate_secret else None,
        "CreationDate": now,
        "LastModifiedDate": now,
        "RefreshTokenValidity": data.get("RefreshTokenValidity", 30),
        "AccessTokenValidity": data.get("AccessTokenValidity"),
        "IdTokenValidity": data.get("IdTokenValidity"),
        "TokenValidityUnits": data.get("TokenValidityUnits", {}),
        "ReadAttributes": data.get("ReadAttributes", []),
        "WriteAttributes": data.get("WriteAttributes", []),
        "ExplicitAuthFlows": data.get("ExplicitAuthFlows", []),
        "SupportedIdentityProviders": data.get("SupportedIdentityProviders", []),
        "CallbackURLs": data.get("CallbackURLs", []),
        "LogoutURLs": data.get("LogoutURLs", []),
        "DefaultRedirectURI": data.get("DefaultRedirectURI", ""),
        "AllowedOAuthFlows": data.get("AllowedOAuthFlows", []),
        "AllowedOAuthScopes": data.get("AllowedOAuthScopes", []),
        "AllowedOAuthFlowsUserPoolClient": data.get("AllowedOAuthFlowsUserPoolClient", False),
        "AnalyticsConfiguration": data.get("AnalyticsConfiguration"),
        "PreventUserExistenceErrors": data.get("PreventUserExistenceErrors", "LEGACY"),
        "EnableTokenRevocation": data.get("EnableTokenRevocation", True),
        "EnablePropagateAdditionalUserContextData": data.get("EnablePropagateAdditionalUserContextData", False),
        "AuthSessionValidity": data.get("AuthSessionValidity", 3),
        "RefreshTokenRotation": rotation,
    }
    pool["_clients"][cid] = client
    out = {k: v for k, v in client.items() if v is not None}
    return json_response({"UserPoolClient": out})


def _delete_user_pool_client(data):
    pid = data.get("UserPoolId")
    cid = data.get("ClientId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    if cid not in pool["_clients"]:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)
    del pool["_clients"][cid]
    return json_response({})


def _describe_user_pool_client(data):
    pid = data.get("UserPoolId")
    cid = data.get("ClientId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    client = pool["_clients"].get(cid)
    if not client:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)
    return json_response({"UserPoolClient": _client_view(pool, client)})


def _client_view(pool, client):
    """The client as AWS describes it: ``ClientSecret`` is the secret it was created with, absent once deleted."""
    hidden = client["ClientId"] in pool.get("_client_secret_hidden", ())
    return {k: v for k, v in client.items() if v is not None and not (hidden and k == "ClientSecret")}


def _client_secret_list(pool, client):
    """The client's active secrets, oldest first; a client created with a secret starts with that one."""
    store = pool.setdefault("_client_secrets", {})
    cid = client["ClientId"]
    if cid not in store:
        created = client.get("CreationDate") or _now_epoch()
        store[cid] = ([{"id": f"{cid}--{int(created * 1000)}", "value": client["ClientSecret"], "created": created}]
                      if client.get("ClientSecret") else [])
    return store[cid]


def _client_secret_values(client) -> list:
    """Every secret the client accepts (AddUserPoolClientSecret allows two at once)."""
    if not client.get("ClientSecret"):
        return []
    pool = _get_pool_unscoped(client.get("UserPoolId", ""))
    added = ((pool or {}).get("_client_secrets") or {}).get(client.get("ClientId"))
    return [s["value"] for s in added] if added else [client["ClientSecret"]]


def _client_for_secret_call(data):
    pool, err = _resolve_pool(data.get("UserPoolId"))
    if err:
        return None, None, err
    client = pool["_clients"].get(data.get("ClientId"))
    if not client:
        return None, None, error_response_json("ResourceNotFoundException",
                                               f"Client {data.get('ClientId')} not found.", 400)
    return pool, client, None


def _add_user_pool_client_secret(data):
    pool, client, err = _client_for_secret_call(data)
    if err:
        return err
    if not client.get("ClientSecret"):
        return error_response_json("InvalidParameterException",
                                   "User pool client secret not enabled. Cannot create new secret.", 400)
    current = _client_secret_list(pool, client)
    if len(current) >= 2:
        return error_response_json("LimitExceededException", "Client secrets cannot exceed limit of 2 secrets.", 400)
    supplied = data.get("ClientSecret")
    value = supplied or "".join(secrets.choice(string.ascii_lowercase + string.digits) for _ in range(51))
    now = _now_epoch()
    entry = {"id": f"{client['ClientId']}--{int(now * 1000)}", "value": value, "created": now}
    current.append(entry)
    descriptor = {"ClientSecretId": entry["id"], "ClientSecretCreateDate": now}
    if not supplied:
        descriptor["ClientSecretValue"] = value
    return json_response({"ClientSecretDescriptor": descriptor})


def _list_user_pool_client_secrets(data):
    pool, client, err = _client_for_secret_call(data)
    if err:
        return err
    return json_response({"ClientSecrets": [{"ClientSecretId": s["id"], "ClientSecretCreateDate": s["created"]}
                                            for s in _client_secret_list(pool, client)]})


def _delete_user_pool_client_secret(data):
    pool, client, err = _client_for_secret_call(data)
    if err:
        return err
    current = _client_secret_list(pool, client)
    entry = next((s for s in current if s["id"] == data.get("ClientSecretId")), None)
    if entry is None:
        return error_response_json("ResourceNotFoundException", "Client secret does not exist", 400)
    if len(current) == 1:
        return error_response_json("InvalidParameterException", "Cannot delete the only client secret.", 400)
    current.remove(entry)
    if entry["value"] == client.get("ClientSecret"):
        # The client keeps a secret, but no longer describes one.
        client["ClientSecret"] = current[0]["value"]
        pool.setdefault("_client_secret_hidden", {})[client["ClientId"]] = True
    return json_response({})


def _list_user_pool_clients(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    max_results = min(data.get("MaxResults", 60), 60)
    next_token = data.get("NextToken")
    clients = sorted(pool["_clients"].values(), key=lambda c: c["CreationDate"])
    start = int(next_token) if next_token else 0
    page = clients[start:start + max_results]
    resp = {
        "UserPoolClients": [
            {"ClientId": c["ClientId"], "UserPoolId": pid, "ClientName": c["ClientName"]}
            for c in page
        ]
    }
    if start + max_results < len(clients):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


def _update_user_pool_client(data):
    pid = data.get("UserPoolId")
    cid = data.get("ClientId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    client = pool["_clients"].get(cid)
    if not client:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)
    err = _unknown_supported_provider(pool, data)
    if err:
        return err
    updatable = {
        "ClientName", "RefreshTokenValidity", "AccessTokenValidity", "IdTokenValidity",
        "TokenValidityUnits", "ReadAttributes", "WriteAttributes", "ExplicitAuthFlows",
        "SupportedIdentityProviders", "CallbackURLs", "LogoutURLs", "DefaultRedirectURI",
        "AllowedOAuthFlows", "AllowedOAuthScopes", "AllowedOAuthFlowsUserPoolClient",
        "AnalyticsConfiguration", "PreventUserExistenceErrors", "EnableTokenRevocation",
        "EnablePropagateAdditionalUserContextData", "AuthSessionValidity",
    }
    # Left out of an update, rotation stays as it was, as on AWS.
    rotation = data["RefreshTokenRotation"] if data.get("RefreshTokenRotation") is not None else client.get("RefreshTokenRotation")
    if rotation is not None:
        rotation, err = _refresh_token_rotation(rotation, data.get("ExplicitAuthFlows", client.get("ExplicitAuthFlows")))
        if err:
            return err
        client["RefreshTokenRotation"] = rotation
    for k in updatable:
        if k in data:
            client[k] = data[k]
    client["LastModifiedDate"] = _now_epoch()
    return json_response({"UserPoolClient": _client_view(pool, client)})


def _ui_customization_target(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return None, None, err
    cid = data.get("ClientId") or "ALL"
    if cid != "ALL" and cid not in pool["_clients"]:
        return None, None, error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)
    return pool, cid, None


def _set_ui_customization(data):
    pool, cid, err = _ui_customization_target(data)
    if err:
        return err
    if not (pool.get("Domain") or pool.get("CustomDomain")):
        return error_response_json(
            "InvalidParameterException", "There has to be an existing domain associated with this user pool", 400)
    # ImageFile is accepted but not stored: ministack does not serve the classic hosted UI assets.
    now = _now_epoch()
    ui = pool.setdefault("_ui_customizations", {})
    ui[cid] = {
        "UserPoolId": pool["Id"], "ClientId": cid, "CSS": data.get("CSS", ""), "CSSVersion": str(int(now * 1000)),
        "CreationDate": ui.get(cid, {}).get("CreationDate", now), "LastModifiedDate": now,
    }
    return json_response({"UICustomization": ui[cid]})


def _get_ui_customization(data):
    pool, cid, err = _ui_customization_target(data)
    if err:
        return err
    ui = pool.get("_ui_customizations", {})
    return json_response({"UICustomization": ui.get(cid) or ui.get("ALL") or {}})


# ---------------------------------------------------------------------------
# Managed login branding
# ---------------------------------------------------------------------------
# One branding per app client, kept on the pool, so it outlives the client it
# was made for, as on AWS. The checks run in the order AWS ran them in
# eu-west-2 on 2026-11-04. The hosted UI ministack serves is its own and
# does not render a branding.

# The managed login style AWS answers for a branding that uses Cognito's values.
# DescribeManagedLoginBranding with ReturnMergedResources returns these settings
# with a branding's own merged over them. Captured from
# DescribeManagedLoginBranding in eu-west-2 on 2026-11-04.
DEFAULT_SETTINGS = {'components': {'secondaryButton': {'lightMode': {'hover': {'backgroundColor': 'f2f8fdff',
                                                            'borderColor': '033160ff',
                                                            'textColor': '033160ff'},
                                                  'defaults': {'backgroundColor': 'ffffffff',
                                                               'borderColor': '0972d3ff',
                                                               'textColor': '0972d3ff'},
                                                  'active': {'backgroundColor': 'd3e7f9ff',
                                                             'borderColor': '033160ff',
                                                             'textColor': '033160ff'}},
                                    'darkMode': {'hover': {'backgroundColor': '192534ff',
                                                           'borderColor': '89bdeeff',
                                                           'textColor': '89bdeeff'},
                                                 'defaults': {'backgroundColor': '0f1b2aff',
                                                              'borderColor': '539fe5ff',
                                                              'textColor': '539fe5ff'},
                                                 'active': {'backgroundColor': '354150ff',
                                                            'borderColor': '89bdeeff',
                                                            'textColor': '89bdeeff'}}},
                'form': {'lightMode': {'backgroundColor': 'ffffffff', 'borderColor': 'c6c6cdff'},
                         'borderRadius': 8.0,
                         'backgroundImage': {'enabled': False},
                         'logo': {'location': 'CENTER',
                                  'position': 'TOP',
                                  'enabled': False,
                                  'formInclusion': 'IN'},
                         'darkMode': {'backgroundColor': '0f1b2aff', 'borderColor': '424650ff'}},
                'alert': {'lightMode': {'error': {'backgroundColor': 'fff7f7ff',
                                                  'borderColor': 'd91515ff'}},
                          'borderRadius': 12.0,
                          'darkMode': {'error': {'backgroundColor': '1a0000ff',
                                                 'borderColor': 'eb6f6fff'}}},
                'favicon': {'enabledTypes': ['ICO', 'SVG']},
                'pageBackground': {'image': {'enabled': True},
                                   'lightMode': {'color': 'ffffffff'},
                                   'darkMode': {'color': '0f1b2aff'}},
                'pageText': {'lightMode': {'bodyColor': '414d5cff',
                                           'headingColor': '000716ff',
                                           'descriptionColor': '414d5cff'},
                             'darkMode': {'bodyColor': 'b6bec9ff',
                                          'headingColor': 'd1d5dbff',
                                          'descriptionColor': 'b6bec9ff'}},
                'phoneNumberSelector': {'displayType': 'TEXT'},
                'primaryButton': {'lightMode': {'hover': {'backgroundColor': '033160ff',
                                                          'textColor': 'ffffffff'},
                                                'defaults': {'backgroundColor': '0972d3ff',
                                                             'textColor': 'ffffffff'},
                                                'active': {'backgroundColor': '033160ff',
                                                           'textColor': 'ffffffff'},
                                                'disabled': {'backgroundColor': 'ffffffff',
                                                             'borderColor': 'ffffffff'}},
                                  'darkMode': {'hover': {'backgroundColor': '89bdeeff',
                                                         'textColor': '000716ff'},
                                               'defaults': {'backgroundColor': '539fe5ff',
                                                            'textColor': '000716ff'},
                                               'active': {'backgroundColor': '539fe5ff',
                                                          'textColor': '000716ff'},
                                               'disabled': {'backgroundColor': 'ffffffff',
                                                            'borderColor': 'ffffffff'}}},
                'pageFooter': {'lightMode': {'borderColor': 'd5dbdbff',
                                             'background': {'color': 'fafafaff'}},
                               'backgroundImage': {'enabled': False},
                               'logo': {'location': 'START', 'enabled': False},
                               'darkMode': {'borderColor': '424650ff',
                                            'background': {'color': '0f141aff'}}},
                'pageHeader': {'lightMode': {'borderColor': 'd5dbdbff',
                                             'background': {'color': 'fafafaff'}},
                               'backgroundImage': {'enabled': False},
                               'logo': {'location': 'START', 'enabled': False},
                               'darkMode': {'borderColor': '424650ff',
                                            'background': {'color': '0f141aff'}}},
                'idpButton': {'standard': {'lightMode': {'hover': {'backgroundColor': 'f2f8fdff',
                                                                   'borderColor': '033160ff',
                                                                   'textColor': '033160ff'},
                                                         'defaults': {'backgroundColor': 'ffffffff',
                                                                      'borderColor': '424650ff',
                                                                      'textColor': '424650ff'},
                                                         'active': {'backgroundColor': 'd3e7f9ff',
                                                                    'borderColor': '033160ff',
                                                                    'textColor': '033160ff'}},
                                           'darkMode': {'hover': {'backgroundColor': '192534ff',
                                                                  'borderColor': '89bdeeff',
                                                                  'textColor': '89bdeeff'},
                                                        'defaults': {'backgroundColor': '0f1b2aff',
                                                                     'borderColor': 'c6c6cdff',
                                                                     'textColor': 'c6c6cdff'},
                                                        'active': {'backgroundColor': '354150ff',
                                                                   'borderColor': '89bdeeff',
                                                                   'textColor': '89bdeeff'}}},
                              'custom': {}}},
 'componentClasses': {'dropDown': {'lightMode': {'hover': {'itemBackgroundColor': 'f4f4f4ff',
                                                           'itemBorderColor': '7d8998ff',
                                                           'itemTextColor': '000716ff'},
                                                 'defaults': {'itemBackgroundColor': 'ffffffff'},
                                                 'match': {'itemBackgroundColor': '414d5cff',
                                                           'itemTextColor': '0972d3ff'}},
                                   'borderRadius': 8.0,
                                   'darkMode': {'hover': {'itemBackgroundColor': '081120ff',
                                                          'itemBorderColor': '5f6b7aff',
                                                          'itemTextColor': 'e9ebedff'},
                                                'defaults': {'itemBackgroundColor': '192534ff'},
                                                'match': {'itemBackgroundColor': 'd1d5dbff',
                                                          'itemTextColor': '89bdeeff'}}},
                      'input': {'lightMode': {'defaults': {'backgroundColor': 'ffffffff',
                                                           'borderColor': '7d8998ff'},
                                              'placeholderColor': '5f6b7aff'},
                                'borderRadius': 8.0,
                                'darkMode': {'defaults': {'backgroundColor': '0f1b2aff',
                                                          'borderColor': '5f6b7aff'},
                                             'placeholderColor': '8d99a8ff'}},
                      'inputDescription': {'lightMode': {'textColor': '5f6b7aff'},
                                           'darkMode': {'textColor': '8d99a8ff'}},
                      'buttons': {'borderRadius': 8.0},
                      'optionControls': {'lightMode': {'defaults': {'backgroundColor': 'ffffffff',
                                                                    'borderColor': '7d8998ff'},
                                                       'selected': {'backgroundColor': '0972d3ff',
                                                                    'foregroundColor': 'ffffffff'}},
                                         'darkMode': {'defaults': {'backgroundColor': '0f1b2aff',
                                                                   'borderColor': '7d8998ff'},
                                                      'selected': {'backgroundColor': '539fe5ff',
                                                                   'foregroundColor': '000716ff'}}},
                      'statusIndicator': {'lightMode': {'success': {'backgroundColor': 'f2fcf3ff',
                                                                    'borderColor': '037f0cff',
                                                                    'indicatorColor': '037f0cff'},
                                                        'pending': {'indicatorColor': 'AAAAAAAA'},
                                                        'warning': {'backgroundColor': 'fffce9ff',
                                                                    'borderColor': '8d6605ff',
                                                                    'indicatorColor': '8d6605ff'},
                                                        'error': {'backgroundColor': 'fff7f7ff',
                                                                  'borderColor': 'd91515ff',
                                                                  'indicatorColor': 'd91515ff'}},
                                          'darkMode': {'success': {'backgroundColor': '001a02ff',
                                                                   'borderColor': '29ad32ff',
                                                                   'indicatorColor': '29ad32ff'},
                                                       'pending': {'indicatorColor': 'AAAAAAAA'},
                                                       'warning': {'backgroundColor': '1d1906ff',
                                                                   'borderColor': 'e0ca57ff',
                                                                   'indicatorColor': 'e0ca57ff'},
                                                       'error': {'backgroundColor': '1a0000ff',
                                                                 'borderColor': 'eb6f6fff',
                                                                 'indicatorColor': 'eb6f6fff'}}},
                      'divider': {'lightMode': {'borderColor': 'ebebf0ff'},
                                  'darkMode': {'borderColor': '232b37ff'}},
                      'idpButtons': {'icons': {'enabled': True}},
                      'focusState': {'lightMode': {'borderColor': '0972d3ff'},
                                     'darkMode': {'borderColor': '539fe5ff'}},
                      'inputLabel': {'lightMode': {'textColor': '000716ff'},
                                     'darkMode': {'textColor': 'd1d5dbff'}},
                      'link': {'lightMode': {'hover': {'textColor': '033160ff'},
                                             'defaults': {'textColor': '0972d3ff'}},
                               'darkMode': {'hover': {'textColor': '89bdeeff'},
                                            'defaults': {'textColor': '539fe5ff'}}}},
 'categories': {'form': {'sessionTimerDisplay': 'NONE',
                         'instructions': {'enabled': False},
                         'languageSelector': {'enabled': False},
                         'displayGraphics': True,
                         'location': {'horizontal': 'CENTER', 'vertical': 'CENTER'}},
                'auth': {'federation': {'interfaceStyle': 'BUTTON_LIST', 'order': []},
                         'authMethodOrder': [[{'display': 'BUTTON', 'type': 'FEDERATED'},
                                              {'display': 'INPUT', 'type': 'USERNAME_PASSWORD'}]]},
                'global': {'colorSchemeMode': 'LIGHT',
                           'pageFooter': {'enabled': False},
                           'pageHeader': {'enabled': False},
                           'spacingDensity': 'REGULAR'},
                'signUp': {'acceptanceElements': [{'enforcement': 'NONE', 'textKey': 'en'}]}}}

_BRANDING_CATEGORIES = (
    "PAGE_FOOTER_BACKGROUND", "SMS_GRAPHIC", "PASSWORD_GRAPHIC", "EMAIL_GRAPHIC", "FORM_LOGO",
    "FORM_BACKGROUND", "FAVICON_ICO", "PAGE_HEADER_LOGO", "PAGE_HEADER_BACKGROUND",
    "AUTH_APP_GRAPHIC", "PASSKEY_GRAPHIC", "FAVICON_SVG", "IDP_BUTTON_ICON", "PAGE_BACKGROUND",
    "PAGE_FOOTER_LOGO",
)
_BRANDING_COLOR_MODES = ("DARK", "LIGHT", "DYNAMIC")
_BRANDING_EXTENSIONS = ("SVG", "JPEG", "PNG", "ICO", "WEBP")
_BRANDING_FAVICON_EXTENSIONS = {"FAVICON_ICO": "ICO", "FAVICON_SVG": "SVG"}
_BRANDING_ID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[4][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$")
_BRANDING_VALUES_ERROR = "useCognitoProvidedValues or settings should be specified (but not both)"
_BRANDING_NOT_FOUND = "ManagedLoginBranding does not exist."


def _branding_invalid(message):
    return error_response_json("InvalidParameterException", message, 400)


def _validation_errors(problems):
    count = f"{len(problems)} validation error{'s' if len(problems) > 1 else ''} detected"
    return _branding_invalid(f"{count}: {'; '.join(problems)}")


def _branding_serialization_error(value, structure=False):
    """The deserialization error AWS's JSON protocol answers for a member of the wrong JSON type."""
    if isinstance(value, list):
        message = "Start of list found where not expected"
    elif structure:
        message = "Expected null"
    elif isinstance(value, bool):
        message = f"{'TRUE' if value else 'FALSE'}_VALUE can not be converted to a String"
    elif isinstance(value, (int, float)):
        message = "NUMBER_VALUE can not be converted to a String"
    else:
        message = "Start of structure or map found where not expected."
    return error_response_json("SerializationException", message, 400, message_key="Message")


def _branding_shape_error(data, assets):
    for key in ("UserPoolId", "ClientId", "ManagedLoginBrandingId"):
        if data.get(key) is not None and not isinstance(data[key], str):
            return _branding_serialization_error(data[key])
    if not isinstance(assets, list):
        return _branding_serialization_error(assets, structure=not isinstance(assets, dict))
    for asset in assets:
        if not isinstance(asset, dict):
            return _branding_serialization_error(asset, structure=True)
    return None


def _branding_asset_repr(asset):
    """An asset as AWS's validator prints it in a list-length error (a Java object dump)."""
    try:
        size = len(base64.b64decode(asset.get("Bytes") or "", validate=False))
    except (ValueError, TypeError):
        size = 0
    rid = asset.get("ResourceId")
    return (f"AssetType(category={asset.get('Category')}, colorMode={asset.get('ColorMode')}, "
            f"extension={asset.get('Extension')}, bytes=java.nio.HeapByteBuffer[pos=0 lim={size} cap={size}], "
            f"resourceId={'null' if rid is None else rid})")


def _branding_request_error(data, requires_id=False):
    """AWS's request validation, which answers ahead of every other check: the
    id's pattern, then each asset's extension, color mode and category."""
    bid = data.get("ManagedLoginBrandingId")
    if requires_id and bid is None:
        return _branding_invalid("1 validation error detected: Value null at 'managedLoginBrandingId' failed to "
                                 "satisfy constraint: Member must not be null")
    if bid is not None and not (isinstance(bid, str) and _BRANDING_ID_RE.match(bid)):
        return _branding_invalid(
            f"1 validation error detected: Value '{bid}' at 'managedLoginBrandingId' failed to satisfy constraint: "
            f"Member must satisfy regular expression pattern: {_BRANDING_ID_RE.pattern}")
    assets = data.get("Assets") or []
    invalid = _branding_shape_error(data, assets)
    if invalid:
        return invalid
    problems = []
    if len(assets) > 40:
        listed = ", ".join(_branding_asset_repr(a) for a in assets)
        problems.append(f"Value '[{listed}]' at 'assets' failed to satisfy constraint: "
                        "Member must have length less than or equal to 40")
    for i, asset in enumerate(assets, start=1):
        rid = asset.get("ResourceId")
        if rid is not None and not re.fullmatch(r"[\w\- ]+", str(rid)):
            problems.append(f"Value '{rid}' at 'assets.{i}.member.resourceId' failed to satisfy constraint: "
                            "Member must satisfy regular expression pattern: ^[\\w\\- ]+$")
        for member, key, allowed in (("extension", "Extension", _BRANDING_EXTENSIONS),
                                     ("colorMode", "ColorMode", _BRANDING_COLOR_MODES),
                                     ("category", "Category", _BRANDING_CATEGORIES)):
            if asset.get(key) not in allowed:
                problems.append(f"Value '{asset.get(key)}' at 'assets.{i}.member.{member}' failed to satisfy "
                                f"constraint: Member must satisfy enum value set: [{', '.join(allowed)}]")
    return _validation_errors(problems) if problems else None


def _branding_values_error(data):
    """AWS needs exactly one of UseCognitoProvidedValues=true and Settings."""
    if (data.get("UseCognitoProvidedValues") is True) == (data.get("Settings") is not None):
        return _branding_invalid(_BRANDING_VALUES_ERROR)
    return None


def _branding_asset_key(asset):
    return asset.get("Category"), asset.get("ColorMode"), asset.get("ResourceId")


def _branding_assets_error(pool, assets):
    keys = [_branding_asset_key(a) for a in assets]
    repeated = sorted({k for k in keys if keys.count(k) > 1}, key=keys.index)
    if repeated:
        names = ", ".join(f"{mode.lower()}-{category.lower()}" + (f"-{rid}" if rid else "")
                          for category, mode, rid in repeated)
        return _branding_invalid(f"Multiple instances of assets: [{names}]")
    problems = []
    for asset in assets:
        category, rid = asset["Category"], asset.get("ResourceId")
        if category in _BRANDING_FAVICON_EXTENSIONS and asset.get("Extension") != _BRANDING_FAVICON_EXTENSIONS[category]:
            reason = f"{category} extension type must be one of [{_BRANDING_FAVICON_EXTENSIONS[category]}]."
        elif rid and category != "IDP_BUTTON_ICON":
            reason = f"Resource Id is not supported for asset category '{category}'"
        elif rid and rid not in pool.get("_identity_providers", {}):
            reason = f"Resource Id '{rid}' for asset category '{category}' not found"
        else:
            continue
        rid_part = f", resourceId: {rid}" if rid else ""
        problems.append(f"{{category: {category}, extension: {asset.get('Extension')}, colorMode: {asset['ColorMode']}"
                        f"{rid_part}, errorMessage: \"{reason}\"}}")
    if problems:
        return _branding_invalid(f"Invalid assets provided. Validation errors: [{','.join(problems)}]")
    return None


def _branding_settings_error(settings):
    """A property Cognito's own settings lack is refused, and so is a value of another JSON type.

    AWS validates the settings against a schema it does not publish; Cognito's
    default settings carry the same properties and types, so they stand in
    for it here. An empty object there, such as idpButton.custom, is a map
    whose values must be objects, and what goes inside them is not checked.
    Lists are checked as lists, not item by item."""
    def first_problem(own, default, path):
        if isinstance(default, dict) and not default:
            if not isinstance(own, dict):
                return path, "InvalidDataType"
            bad = next((k for k, v in own.items() if not isinstance(v, dict)), None)
            return (f"{path}.{bad}", "InvalidDataType") if bad is not None else None
        if isinstance(default, dict):
            if not isinstance(own, dict):
                return path, "InvalidDataType"
            for key, value in own.items():
                if key not in default:
                    return f"{path}.{key}", "UnknownProperty"
                found = first_problem(value, default[key], f"{path}.{key}")
                if found:
                    return found
            return None
        if isinstance(default, bool) or isinstance(own, bool):
            same = isinstance(own, bool) and isinstance(default, bool)
        elif isinstance(default, (int, float)):
            same = isinstance(own, (int, float))
        else:
            same = isinstance(own, type(default))
        return None if same else (path, "InvalidDataType")

    found = first_problem(settings, DEFAULT_SETTINGS, "$")
    if found:
        return _branding_invalid(
            f"Invalid settings provided. Validation errors: [{{property: {found[0]}, errorType: {found[1]}}}]")
    return None


def _branding_numbers(settings, defaults):
    """Settings with each whole number a float where Cognito's own is one: AWS answers 4 as 4.0."""
    if isinstance(settings, dict) and isinstance(defaults, dict):
        return {k: _branding_numbers(v, defaults.get(k)) for k, v in settings.items()}
    if (isinstance(settings, int) and not isinstance(settings, bool)
            and isinstance(defaults, float)):
        return float(settings)
    return settings


def _branding_assets(assets):
    return [{k: a[k] for k in ("Category", "ColorMode", "Extension", "Bytes", "ResourceId") if k in a}
            for a in assets or []]


def _merge_branding_settings(defaults, own):
    """A branding's settings over Cognito's, object by object; a list replaces the default list."""
    if not isinstance(defaults, dict) or not isinstance(own, dict):
        return copy.deepcopy(own)
    merged = copy.deepcopy(defaults)
    for key, value in own.items():
        merged[key] = _merge_branding_settings(defaults.get(key), value)
    return merged


def _branding_out(branding, merged=False):
    out = {
        "ManagedLoginBrandingId": branding["ManagedLoginBrandingId"],
        "UserPoolId": branding["UserPoolId"],
        "UseCognitoProvidedValues": branding["UseCognitoProvidedValues"],
    }
    if merged:
        # AWS also merges its own default artwork into Assets; that artwork is not
        # redistributed here, so only the settings are merged.
        out["Settings"] = _merge_branding_settings(DEFAULT_SETTINGS, branding.get("Settings") or {})
    elif not branding["UseCognitoProvidedValues"]:
        out["Settings"] = copy.deepcopy(branding["Settings"])
    out["Assets"] = copy.deepcopy(branding["Assets"])
    out["CreationDate"] = branding["CreationDate"]
    out["LastModifiedDate"] = branding["LastModifiedDate"]
    return {"ManagedLoginBranding": out}


def _branding_client_pool(data, named_elsewhere=False):
    """The pool of a call naming a client, or the error AWS answers: it names the pool when that is missing, and
    with named_elsewhere also when the client is another pool's."""
    pid, cid = data.get("UserPoolId"), data.get("ClientId")
    for value in (pid, cid):
        if value is not None and not isinstance(value, str):
            return None, _branding_serialization_error(value)
    pool = _user_pools.get(pid)
    if not pool:
        return None, error_response_json(
            "ResourceNotFoundException", f"User pool client {cid} does not exist in user pool {pid}.", 400)
    if cid not in pool["_clients"]:
        elsewhere = named_elsewhere and any(cid in p["_clients"] for p in _user_pools.values())
        where = f" in user pool {pid}" if elsewhere else ""
        return None, error_response_json("ResourceNotFoundException", f"User pool client {cid} does not exist{where}.", 400)
    return pool, None


def _branding_pool(data):
    """_resolve_pool, with the message the managed login branding and CIMD policy calls answer, which has no full stop."""
    if not data.get("UserPoolId"):
        return None, _branding_invalid("UserPoolId must not be null")
    pid = data["UserPoolId"]
    pool = _user_pools.get(pid)
    if not pool:
        return None, error_response_json("ResourceNotFoundException", f"User pool {pid} does not exist", 400)
    return pool, None


def _create_managed_login_branding(data):
    err = _branding_request_error(data)
    if err:
        return err
    pool, err = _branding_client_pool(data)
    if err:
        return err
    assets = _branding_assets(data.get("Assets"))
    err = (_branding_values_error(data) or _branding_assets_error(pool, assets)
           or (data.get("Settings") is not None and _branding_settings_error(data["Settings"])))
    if err:
        return err
    cid = data["ClientId"]
    brandings = pool.setdefault("_managed_login_brandings", {})
    if any(b["ClientId"] == cid for b in brandings.values()):
        return error_response_json("ManagedLoginBrandingExistsException",
                                   f"A ManagedLoginBranding already exists for client {cid}", 400)
    now = _now_epoch()
    ucpv = data.get("UseCognitoProvidedValues") is True
    branding = {
        "ManagedLoginBrandingId": new_uuid(),
        "UserPoolId": pool["Id"],
        "ClientId": cid,
        "UseCognitoProvidedValues": ucpv,
        "Settings": None if ucpv else _branding_numbers(copy.deepcopy(data["Settings"]), DEFAULT_SETTINGS),
        "Assets": assets,
        "CreationDate": now,
        "LastModifiedDate": now,
    }
    brandings[branding["ManagedLoginBrandingId"]] = branding
    return json_response(_branding_out(branding))


def _find_branding(data, update=False):
    """The pool and branding a call names. An update's values, assets and settings are checked
    ahead of the lookup, as AWS checks them."""
    err = _branding_request_error(data, requires_id=True)
    if err:
        return None, None, err
    pool, err = _branding_pool(data)
    if err:
        return None, None, err
    if update:
        err = (_branding_values_error(data) or _branding_assets_error(pool, _branding_assets(data.get("Assets")))
               or (data.get("Settings") is not None and _branding_settings_error(data["Settings"])))
        if err:
            return None, None, err
    branding = pool.get("_managed_login_brandings", {}).get(data["ManagedLoginBrandingId"])
    if not branding:
        return None, None, error_response_json("ResourceNotFoundException", _BRANDING_NOT_FOUND, 400)
    return pool, branding, None


def _describe_managed_login_branding(data):
    _, branding, err = _find_branding(data)
    if err:
        return err
    return json_response(_branding_out(branding, merged=data.get("ReturnMergedResources") is True))


def _describe_managed_login_branding_by_client(data):
    pool, err = _branding_client_pool(data)
    if err:
        return err
    cid = data["ClientId"]
    branding = next((b for b in pool.get("_managed_login_brandings", {}).values() if b["ClientId"] == cid), None)
    if not branding:
        return error_response_json("ResourceNotFoundException",
                                   f"ManagedLoginBranding for client {cid} does not exist.", 400)
    return json_response(_branding_out(branding, merged=data.get("ReturnMergedResources") is True))


def _update_managed_login_branding(data):
    _, branding, err = _find_branding(data, update=True)
    if err:
        return err
    given = _branding_assets(data.get("Assets"))
    # An asset replaces the one with its category, color mode and resource id and goes last; an update
    # never removes one. AWS answers the others in an order of its own; they keep their order here.
    assets = {_branding_asset_key(a): a for a in branding["Assets"]}
    for asset in given:
        assets.pop(_branding_asset_key(asset), None)
        assets[_branding_asset_key(asset)] = asset
    ucpv = data.get("UseCognitoProvidedValues") is True
    branding["UseCognitoProvidedValues"] = ucpv
    branding["Settings"] = None if ucpv else _branding_numbers(copy.deepcopy(data["Settings"]), DEFAULT_SETTINGS)
    branding["Assets"] = list(assets.values())
    branding["LastModifiedDate"] = _now_epoch()
    return json_response(_branding_out(branding))


def _delete_managed_login_branding(data):
    pool, branding, err = _find_branding(data)
    if err:
        return err
    del pool["_managed_login_brandings"][branding["ManagedLoginBrandingId"]]
    return json_response({})


# ---------------------------------------------------------------------------
# Client ID metadata documents (CIMD)
# ---------------------------------------------------------------------------
# A client whose client_id is the https address of a JSON document describing it. A policy names the
# addresses a pool accepts and the app client they sign in as: the document gives the redirect URIs and
# grants, the app client everything else. The messages, limits and matching rules were recorded on AWS in
# eu-west-2 on 2026-12-28.

_CIMD_MAX_POLICIES = 10
_CIMD_CACHE_SECONDS = (86400, 31556952)
_CIMD_MAX_AGE = 31536000  # The longest Cache-Control max-age AWS follows, shorter than its CacheDuration limit.
_CIMD_DOCUMENT_BYTES = 5120
_CIMD_FETCH_SECONDS = 1  # AWS took an answer 0.9 seconds late, and refused one 1.5 late or 1.2 long in pieces.
_CIMD_FEATURE = "Client ID Metadata Document"
_CIMD_PATTERN_RE = re.compile(r"^https://[!$-;=@-\[\]_a-z~]+$")
_CIMD_URL_RE = re.compile(r"^https://[^\s]+$")
_CIMD_ID_RE = re.compile(r"^[a-z0-9]+$")
_CIMD_CLIENT_ID_RE = re.compile(r"[\w+-]+")
_CIMD_REFUSED_NETWORKS = tuple(ipaddress.ip_network(n) for n in (
    "192.88.99.0/24", "::ffff:0:0/96", "64:ff9b::/96"))
_cimd_cache_lock = threading.Lock()
# The Host header of the hosted UI request being served, which names the pool on AWS.
_hosted_ui_host: contextvars.ContextVar[str] = contextvars.ContextVar("cognito_hosted_ui_host", default="")


def _is_metadata_url(client_id) -> bool:
    """Whether a client_id is an address rather than an app client's id, which has no colon."""
    return isinstance(client_id, str) and "://" in client_id


def _cimd_tier_error(pool):
    if _user_pool_tier(pool) != "LITE":
        return None
    return error_response_json("FeatureUnavailableInTierException", (
        f"The following feature is not available for the LITE pricing tier configured: {_CIMD_FEATURE}"), 400)


def _cimd_type_error(data):
    """The deserialization error AWS's JSON protocol answers for a member of the wrong JSON type."""
    for key in ("UserPoolId", "ClientId", "PolicyName", "CIMDPolicyId", "URL", "Action", "NextToken"):
        if data.get(key) is not None and not isinstance(data[key], str):
            return _branding_serialization_error(data[key])
    patterns = data.get("URLPatterns")
    if patterns is not None and not isinstance(patterns, list):
        return error_response_json("SerializationException", "Expected list or null", 400, message_key="Message")
    for value in patterns or []:
        if value is not None and not isinstance(value, str):
            return _branding_serialization_error(value)
    return _integer_type_error(data.get("CacheDuration")) or _integer_type_error(data.get("MaxResults"))


def _cimd_request_error(data, *required):
    """AWS's request validation, which answers ahead of every lookup: the pool id alone, then the rest together."""
    err = _cimd_type_error(data)
    if err:
        return err
    if not data.get("UserPoolId"):
        return _branding_invalid("UserPoolId must not be null")
    problems = []

    def fail(member, value, rule):
        shown = f"Value {value}" if value == "null" else f"Value '{value}'"
        problems.append(f"{shown} at '{member}' failed to satisfy constraint: Member must {rule}")

    def text(key, member, shortest, longest, matches, pattern):
        value = data.get(key)
        if value is None:
            if key in required:
                fail(member, "null", "not be null")
            return
        if len(value) < shortest:
            fail(member, value, f"have length greater than or equal to {shortest}")
        if len(value) > longest:
            fail(member, value, f"have length less than or equal to {longest}")
        if not matches(value):
            fail(member, value, f"satisfy regular expression pattern: {pattern}")

    def number(key, member, lowest, highest):
        value = data.get(key)
        if value is not None and int(value) < lowest:
            fail(member, int(value), f"have value greater than or equal to {lowest}")
        if value is not None and int(value) > highest:
            fail(member, int(value), f"have value less than or equal to {highest}")

    text("ClientId", "clientId", 1, 128, _CIMD_CLIENT_ID_RE.fullmatch, _CIMD_CLIENT_ID_RE.pattern)
    text("PolicyName", "policyName", 1, 32,
         lambda v: v and all(unicodedata.category(c)[0] in "LMSNPZ" for c in v),
         r"[\p{L}\p{M}\p{S}\p{N}\p{P}\p{Z}]+")
    number("CacheDuration", "cacheDuration", *_CIMD_CACHE_SECONDS)
    patterns = data.get("URLPatterns")
    shown = f"[{', '.join('null' if p is None else p for p in patterns or [])}]"
    if patterns is None and "URLPatterns" in required:
        fail("uRLPatterns", "null", "not be null")
    elif patterns is not None and not patterns:
        fail("uRLPatterns", shown, "have length greater than or equal to 1")
    elif patterns and len(patterns) > 5:
        fail("uRLPatterns", shown, "have length less than or equal to 5")
    if any(p is not None and not (12 <= len(p) <= 256 and _CIMD_PATTERN_RE.fullmatch(p)) for p in patterns or []):
        fail("uRLPatterns", shown, (
            "satisfy constraint: [Member must have length less than or equal to 256, Member must have length greater "
            f"than or equal to 12, Member must satisfy regular expression pattern: {_CIMD_PATTERN_RE.pattern}]"))
    text("CIMDPolicyId", "cIMDPolicyId", 1, 64, _CIMD_ID_RE.fullmatch, _CIMD_ID_RE.pattern)
    text("URL", "uRL", 12, 256, _CIMD_URL_RE.fullmatch, _CIMD_URL_RE.pattern)
    number("MaxResults", "maxResults", 1, 60)
    if "Action" in required and data.get("Action") is None:
        fail("action", "null", "not be null")
    elif data.get("Action") not in (None, "INVALIDATE", "REFRESH"):
        fail("action", data["Action"], "satisfy enum value set: [INVALIDATE, REFRESH]")
    return _validation_errors(problems) if problems else None


def _cimd_split(address: str, wildcard: bool = False):
    """(host and port in lower case, path) of a metadata address or a policy's pattern, or None for one AWS refuses:
    a loopback, private or reserved host, a user name, an empty or dot path segment, an escape that is not needed
    or not in upper case, and in a pattern a `*` that is not one whole domain label or path segment."""
    if not (isinstance(address, str) and 12 <= len(address) <= 256 and _CIMD_PATTERN_RE.fullmatch(address)):
        return None
    authority, slash, path = address[len("https://"):].partition("/")
    path = slash + path
    if address.count("*") > (1 if wildcard else 0) or any("*" in s and s != "*" for s in path.split("/")):
        return None
    if "//" in path or {".", ".."} & set(path.split("/")) or "%" in authority:
        return None
    try:
        plain = unquote(path, errors="strict")
    except UnicodeDecodeError:
        return None
    if "%" in plain or re.search(r"[\x00-\x1f\x7f]", plain) or quote(plain, safe="/!$&'()*+,;=:@") != path:
        return None
    host, port = authority.lower(), None
    if not host.startswith("[") or not host.endswith("]"):
        host, colon, port = authority.lower().rpartition(":")
        if not colon:
            host, port = port, None
    if port is not None and not (re.fullmatch(r"[0-9]{1,5}", port) and 0 < int(port) < 65536):
        return None
    if host.startswith("["):
        labels = None
        literal = host[1:-1] if host.endswith("]") else ""
    else:
        labels = host.split(".")
        if any(not label or re.search(r"[@%:\[\]]", label) or ("*" in label and label != "*") for label in labels):
            return None
        literal = host if labels[-1].isdigit() else None
    if literal is not None:
        try:
            ip = ipaddress.ip_address(literal)
        except ValueError:
            return None
        if not ip.is_global or ip.is_multicast or any(ip in net for net in _CIMD_REFUSED_NETWORKS if net.version == ip.version):
            return None
    elif labels[-1] == "localhost":
        return None
    return authority.lower(), path


def _cimd_match(pattern: str, address: str):
    """How closely a pattern matches a metadata address, to compare with another's, or None.

    The host outranks the path, and a wildcard further from the domain's root, or later in the path, is closer.
    A `*` stands for one or more whole labels or segments. Hosts match in any case, paths exactly but for a
    slash at the end.
    """
    wanted, given = _cimd_split(pattern, wildcard=True), _cimd_split(address)
    if not wanted or not given:
        return None
    rank = []
    for want, have, stand_in in ((wanted[0], given[0], r"[^:]+"), (wanted[1].rstrip("/"), given[1].rstrip("/"), ".+")):
        before, star, after = want.partition("*")
        if not re.fullmatch(re.escape(before) + (stand_in if star else "") + re.escape(after), have):
            return None
        rank.append((not star, before, after))
    (exact_host, sub, domain), (exact_path, start, end) = rank
    return exact_host, len(domain), len(sub), exact_path, len(start), len(end)


def _cimd_best_match(pool, address):
    """(closeness, policy) of the pool's policy that matches a metadata address most closely, or None."""
    matches = [(rank, policy) for policy in list((pool or {}).get("_cimd_policies", {}).values())
               for rank in (_cimd_match(p, address) for p in policy["URLPatterns"]) if rank]
    return max(matches, key=lambda m: m[0]) if matches else None


def _cimd_policy_for(pool, address):
    best = _cimd_best_match(pool, address)
    return best[1] if best else None


def _cimd_redirect_uri_valid(uri) -> bool:
    """Whether AWS takes a document with this redirect URI: plain http only to loopback, an app's own scheme, no
    fragment or user name, and at least 12 characters."""
    if not isinstance(uri, str) or len(uri) < 12 or re.search(r"[#\s\x00-\x1f\x7f]", uri):
        return False
    scheme = re.match(r"([A-Za-z][A-Za-z0-9+.-]*):", uri)
    if not scheme or scheme.group(1).lower() in ("about", "blob", "data", "file", "javascript", "vbscript"):
        return False
    if scheme.group(1).lower() not in ("http", "https"):
        return True
    try:
        parsed = urlparse(uri)
        host = parsed.hostname
    except ValueError:
        return False
    return bool(host) and "@" not in parsed.netloc and (parsed.scheme == "https" or host in ("localhost", "127.0.0.1", "::1"))


def _cimd_document_problem(document, address):
    """Why AWS refuses a document fetched from an address, or None."""
    if not isinstance(document, dict):
        return "it is not a JSON object"
    if document.get("client_id") != address:
        return "its client_id is not its own address"
    uris = document.get("redirect_uris")
    if not isinstance(uris, list) or not uris or not all(_cimd_redirect_uri_valid(u) for u in uris):
        return "its redirect_uris are missing or not allowed"
    if document.get("token_endpoint_auth_method") != "none":
        return "its token_endpoint_auth_method is not none"
    if document.get("client_secret") is not None or document.get("client_secret_expires_at") is not None:
        return "it carries a client secret"
    for key in ("grant_types", "response_types"):
        if not isinstance(document.get(key) or [], list):
            return f"its {key} is not a list"
    return None


def _fetch_client_metadata(address: str):
    """(document, Cache-Control max-age or None) from a metadata address, or a ValueError or OSError.

    As AWS fetches it: one GET that waits a second for each read, follows no redirect and takes only a 200 of at
    most 5 KiB with a JSON content type. The caller has already matched the address to a policy.
    """
    from ministack.services.eventbridge import _http_open  # follows no redirect

    request = urllib.request.Request(address, headers={"User-Agent": "Amazon/IdPConfig"})
    try:
        response, document = _fetch_json(request, _CIMD_FETCH_SECONDS, _http_open, _CIMD_DOCUMENT_BYTES)
    except RecursionError:
        raise ValueError("it is nested too deeply") from None
    if response.status != 200:
        raise ValueError(f"it answered {response.status}")
    content_type = response.headers.get_content_type()
    if content_type != "application/json" and not content_type.endswith("+json"):
        raise ValueError(f"its content type is {content_type}")
    problem = _cimd_document_problem(document, address)
    if problem:
        raise ValueError(problem)
    max_age = re.search(r"(?:^|[\s,])max-age=(\d+)", response.headers.get("Cache-Control") or "", re.IGNORECASE)
    return document, int(max_age.group(1)) if max_age else None


def _cimd_document(policy, address, refresh=False):
    """The document at an address a policy matches, from the policy's cache while it lasts, or None."""
    cached = policy["_documents"].get(address)
    if cached and not refresh and time.time() < cached["expires"]:
        return cached["document"]
    try:
        document, max_age = _fetch_client_metadata(address)
    except (OSError, ValueError, http.client.HTTPException) as exc:
        logger.warning("Cognito: client metadata document %s refused: %s", address, exc)
        return None
    if max_age is None or not _CIMD_CACHE_SECONDS[0] <= max_age <= _CIMD_MAX_AGE:
        max_age = policy["CacheDuration"]
    # Only the members a sign-in reads are kept, so a document adds nothing else to the saved state.
    document = {k: document[k] for k in ("redirect_uris", "grant_types") if document.get(k) is not None}
    with _cimd_cache_lock:
        # A new dict each time, so a state snapshot never sees one change size, without the expired documents.
        now = int(time.time())
        policy["_documents"] = {**{k: v for k, v in policy["_documents"].items() if now < v["expires"]},
                                address: {"document": document, "expires": now + max_age}}
    return document


def _cimd_prefetch(policy):
    """Fetch the documents a policy names without a wildcard, off the request: an unreachable one fails nothing."""
    for address in policy["URLPatterns"]:
        if "*" not in address and address not in policy["_documents"]:
            spawn_background(_cimd_document, policy, address, thread_name="ministack-cognito-cimd")


def _cimd_grants(document) -> list:
    """The grants a document asks for: client_credentials is left out, and none at all means the code grant alone."""
    return [g for g in document.get("grant_types") or [] if g != "client_credentials"] or ["authorization_code"]


def _cimd_binding(pool, client_id) -> dict:
    """What ties a code or refresh token issued to a metadata address to the app client its policy names."""
    return {"app_client_id": _app_client(pool, client_id).get("ClientId")} if _is_metadata_url(client_id) else {}


def _app_client(pool, client_id):
    """The app client behind a client_id: the policy's for a metadata address, whose document is not read. {} if none."""
    clients = (pool or {}).get("_clients") or {}
    if _is_metadata_url(client_id):
        client_id = (_cimd_policy_for(pool, client_id) or {}).get("ClientId")
    return clients.get(client_id) or {}


def _pool_client(pool, client_id):
    """The client a hosted UI request names, or None. A metadata address answers its policy's app client with the
    document's redirect URIs in place of the app client's own."""
    clients = (pool or {}).get("_clients") or {}
    if not _is_metadata_url(client_id):
        return clients.get(client_id)
    policy = _cimd_policy_for(pool, client_id)
    client = clients.get(policy["ClientId"]) if policy else None
    document = _cimd_document(policy, client_id) if client else None
    if document is None:
        return None
    return {**client, "CallbackURLs": document["redirect_uris"], "DefaultRedirectURI": "",
            "_cimd_grants": _cimd_grants(document)}


def _find_metadata_client(address):
    """_find_pool_by_client_id for a metadata address, which several pools may accept. AWS knows the pool by the
    domain asked, and so does this where the request's host is a pool's domain. MiniStack serves every pool on its
    own host too: there it is the closest match of a pool whose policy still has an app client."""
    host = _hosted_ui_host.get().split(":")[0].lower()
    region = re.fullmatch(r"[^.]+\.auth\.([a-z0-9-]+)\.amazoncognito\.com", host)
    pools = list(_user_pools.all_items())
    domains = [(_named_domain(pool, host), key, pool) for key, pool in pools]
    exact = [(key, pool) for domain, key, pool in domains if domain == host]
    labelled = [(key, pool) for domain, key, pool in domains if domain and (not region or region[1] == key[1])]
    found = [(best[0], key, pool) for key, pool in exact or labelled or pools
             if (best := _cimd_best_match(pool, address)) and best[1]["ClientId"] in pool["_clients"]]
    if not found:
        return None, None, None
    _closeness, (account_id, region, pid), pool = max(found, key=lambda f: f[0])
    if len(found) > 1:
        logger.info("Cognito: %d pools accept %s at this host; %s signs it in", len(found), address, pid)
    client = _pool_client(pool, address)
    if client is None:
        return None, None, None
    set_request_account_id(account_id)
    set_request_region(region)
    return pid, pool, client


def _issued_client(pool, client_id):
    """The client redeeming a code or token of a pool. A metadata address is read by that pool's own policy."""
    return _pool_client(pool, client_id) if _is_metadata_url(client_id) else _find_pool_by_client_id(client_id)[2]


def _redirect_uri_allowed(client, redirect_uri) -> bool:
    """Whether a client may be sent back to a redirect URI. A metadata document's loopback one matches on any port."""
    registered = client.get("CallbackURLs") or []
    if redirect_uri in registered or "_cimd_grants" not in client:
        return redirect_uri in registered

    def portless(uri):
        match = re.fullmatch(r"(https?://(?:localhost|127\.0\.0\.1|\[::1\]))(?::[0-9]{1,5})?((?:[/?].*)?)", uri)
        return match and match.groups()

    wanted = portless(redirect_uri)
    return wanted is not None and any(portless(uri) == wanted for uri in registered)


def _cimd_policy_out(policy, pool, patterns=None):
    """A policy as AWS answers it, without its ClientId once the app client is deleted."""
    out = {k: v for k, v in policy.items() if not k.startswith("_")}
    if policy["ClientId"] not in pool["_clients"]:
        del out["ClientId"]
    out["URLPatterns"] = patterns or sorted(policy["URLPatterns"])
    return out


def _find_cimd_policy(data):
    """The pool and policy a call names."""
    err = _cimd_request_error(data, "CIMDPolicyId")
    if err:
        return None, None, err
    pool, err = _branding_pool(data)
    if err:
        return None, None, err
    policy = pool.get("_cimd_policies", {}).get(data["CIMDPolicyId"])
    if not policy:
        return None, None, _cimd_policy_missing(data)
    return pool, policy, None


def _cimd_policy_missing(data):
    return error_response_json("ResourceNotFoundException", (
        f"CIMD policy {data['CIMDPolicyId']} does not exist in user pool {data['UserPoolId']}."), 400)


def _cimd_client_error(data):
    """(pool, error) for the app client a policy would use: the pool's plan first, then the client."""
    cid = data["ClientId"]
    pool = _user_pools.get(data["UserPoolId"])
    err = _cimd_tier_error(pool) if pool else None
    if err:
        return None, err
    pool, err = _branding_client_pool(data, named_elsewhere=True)
    if err:
        return None, err
    if pool["_clients"][cid].get("ClientSecret"):
        return None, _branding_invalid(
            f"User pool client {cid} has a client secret. A CIMD policy can only be assigned to a public client.")
    return pool, None


def _cimd_patterns_error(patterns):
    for pattern in patterns:
        if _cimd_split(pattern, wildcard=True) is None:
            return _branding_invalid(f"'{'null' if pattern is None else pattern}' is not a valid CIMD policy URL pattern")
    repeated = next((p for i, p in enumerate(patterns) if p in patterns[:i]), None)
    return _branding_invalid(f"Duplicate URL pattern in request: '{repeated}'") if repeated else None


def _cimd_pattern_owner(pool, patterns, but=None):
    """The id of another policy of the pool that has one of these patterns, or None."""
    return next((pid for pid, policy in list(pool.get("_cimd_policies", {}).items())
                 if pid != but and set(patterns) & set(policy["URLPatterns"])), None)


_CIMD_PATTERN_TAKEN = "One or more metadata URLs are already registered to another CIMD policy for this tenant."


def _create_cimd_policy(data):
    err = _cimd_request_error(data, "ClientId", "PolicyName", "URLPatterns")
    if err:
        return err
    pool, err = _cimd_client_error(data)
    err = err or _cimd_patterns_error(data["URLPatterns"])
    if err:
        return err
    policies = pool.setdefault("_cimd_policies", {})
    if len(policies) >= _CIMD_MAX_POLICIES:
        return error_response_json("LimitExceededException",
                                   f"The limit for cimd-policies is: {_CIMD_MAX_POLICIES}.", 400)
    if _cimd_pattern_owner(pool, data["URLPatterns"]):
        return _branding_invalid(_CIMD_PATTERN_TAKEN)
    now = _now_epoch()
    policy = {
        "UserPoolId": pool["Id"],
        "CIMDPolicyId": new_uuid().replace("-", ""),
        "ClientId": data["ClientId"],
        "PolicyName": data["PolicyName"],
        "CacheDuration": int(data.get("CacheDuration") or _CIMD_CACHE_SECONDS[0]),
        "URLPatterns": list(data["URLPatterns"]),
        "CreationDate": now,
        "LastModifiedDate": now,
        "_documents": {},
    }
    policies[policy["CIMDPolicyId"]] = policy
    _cimd_prefetch(policy)
    # A write answers the patterns as a Java HashSet lists them, a read sorted.
    return json_response({"CIMDPolicy": _cimd_policy_out(policy, pool, _aws_scope_order(policy["URLPatterns"]))})


def _describe_cimd_policy(data):
    pool, policy, err = _find_cimd_policy(data)
    if err:
        return err
    return json_response({"CIMDPolicy": _cimd_policy_out(policy, pool)})


def _update_cimd_policy(data):
    err = _cimd_request_error(data, "CIMDPolicyId", "ClientId", "URLPatterns")
    if err:
        return err
    pool, err = _cimd_client_error(data)
    if err:
        return err
    policy = pool.get("_cimd_policies", {}).get(data["CIMDPolicyId"])
    if not policy:
        return _cimd_policy_missing(data)
    err = _cimd_patterns_error(data["URLPatterns"])
    if err:
        return err
    if _cimd_pattern_owner(pool, data["URLPatterns"], but=policy["CIMDPolicyId"]):
        return _branding_invalid(_CIMD_PATTERN_TAKEN)
    policy.update({
        "ClientId": data["ClientId"],
        "PolicyName": data.get("PolicyName") or policy["PolicyName"],
        "CacheDuration": int(data.get("CacheDuration") or policy["CacheDuration"]),
        "URLPatterns": list(data["URLPatterns"]),
        "LastModifiedDate": _now_epoch(),
    })
    _cimd_prefetch(policy)
    return json_response({"CIMDPolicy": _cimd_policy_out(policy, pool, _aws_scope_order(policy["URLPatterns"]))})


def _delete_cimd_policy(data):
    pool, policy, err = _find_cimd_policy(data)
    if err:
        return err
    del pool["_cimd_policies"][policy["CIMDPolicyId"]]
    return json_response({})


def _cimd_page(data, items, key, name):
    """A page of items sorted by a member, whose token names the last one listed."""
    items = sorted(items, key=lambda item: item[key])
    if data.get("NextToken"):
        try:
            after = base64.urlsafe_b64decode(data["NextToken"]).decode()
        except ValueError:
            after = ""
        if not after.startswith(f"{name}:"):
            return _branding_invalid("Invalid pagination token provided")
        items = [item for item in items if item[key] > after.partition(":")[2]]
    size = int(data.get("MaxResults") or 60)
    out = {name: items[:size]}
    if len(items) > size:
        out["NextToken"] = base64.urlsafe_b64encode(f"{name}:{items[size - 1][key]}".encode()).decode()
    return json_response(out)


def _list_cimd_policies(data):
    err = _cimd_request_error(data)
    if err:
        return err
    pool, err = _branding_pool(data)
    if err:
        return err
    policies = [{k: v for k, v in _cimd_policy_out(p, pool).items() if k not in ("UserPoolId", "URLPatterns")}
                for p in list(pool.get("_cimd_policies", {}).values())]
    return _cimd_page(data, policies, "CIMDPolicyId", "CIMDPolicies")


def _list_client_metadata_urls(data):
    _pool, policy, err = _find_cimd_policy(data)
    if err:
        return err
    urls = [{"URL": url, "ExpirationDate": entry["expires"]} for url, entry in list(policy["_documents"].items())
            if time.time() < entry["expires"]]
    return _cimd_page(data, urls, "URL", "ClientMetadataURLs")


def _update_client_metadata_url_state(data):
    err = _cimd_request_error(data, "CIMDPolicyId", "URL", "Action")
    if err:
        return err
    pid, url = data["UserPoolId"], data["URL"]
    pool = _user_pools.get(pid)
    if not pool:
        # AWS leaves out the space.
        return error_response_json("ResourceNotFoundException", f"UserPool with ID: {pid}does not exist.", 400)
    err = _cimd_tier_error(pool)
    if err:
        return err
    policy = pool.get("_cimd_policies", {}).get(data["CIMDPolicyId"])
    if data["Action"] == "INVALIDATE":
        if not policy:
            return _cimd_policy_missing(data)
        with _cimd_cache_lock:
            policy["_documents"] = {k: v for k, v in policy["_documents"].items() if k != url}
        return json_response({})
    if not policy or not any(_cimd_match(p, url) for p in policy["URLPatterns"]):
        return error_response_json("ResourceNotFoundException", (
            f"CIMD policy {data['CIMDPolicyId']} does not exist in user pool {pid}, "
            f"or URL {url} matches no CIMD policy in it."), 400)
    if time.time() >= (policy["_documents"].get(url) or {}).get("expires", 0):
        return error_response_json("CachedCIMDURLDoesNotExistException",
                                   f"URL {url} is not cached for user pool {pid}.", 400)
    # A failed refresh keeps the cached document.
    if _cimd_document(policy, url, refresh=True) is None:
        return _branding_invalid(f"Unable to retrieve a valid client metadata document from {url}")
    return json_response({})


# ---------------------------------------------------------------------------
# Resource Servers
# ---------------------------------------------------------------------------
# Scoped to what CDK/Terraform actually exercise: CRUD + list, keyed by the
# caller-supplied Identifier (not a separately generated id — that matches
# real AWS, where Identifier is also the resource server's primary key
# within a pool and is reused directly in OAuth scope strings as
# "{Identifier}/{ScopeName}").

def _resource_server_dict(pool_id, identifier, name, scopes):
    return {
        "UserPoolId": pool_id,
        "Identifier": identifier,
        "Name": name,
        "Scopes": scopes,
    }


def _pool_resource_servers(pool):
    # setdefault, not direct indexing — pools created before this field
    # existed (or via a CFN provisioner that builds its own pool dict, e.g.
    # _cognito_user_pool_create) may not have "_resource_servers" yet.
    return pool.setdefault("_resource_servers", {})


def _create_resource_server(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    resource_servers = _pool_resource_servers(pool)

    identifier = data.get("Identifier")
    if not identifier:
        return error_response_json(
            "InvalidParameterException", "Identifier is required.", 400,
        )
    if identifier in resource_servers:
        return error_response_json(
            "InvalidParameterException",
            f"Resource server {identifier} already exists.", 400,
        )

    server = _resource_server_dict(
        pid, identifier, data.get("Name", identifier), data.get("Scopes", []),
    )
    resource_servers[identifier] = server
    return json_response({"ResourceServer": server})


def _update_resource_server(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    identifier = data.get("Identifier")
    server = _pool_resource_servers(pool).get(identifier)
    if not server:
        return error_response_json(
            "ResourceNotFoundException",
            f"Resource server {identifier} does not exist.", 400,
        )

    if "Name" in data:
        server["Name"] = data["Name"]
    if "Scopes" in data:
        server["Scopes"] = data["Scopes"]
    return json_response({"ResourceServer": server})


def _describe_resource_server(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    identifier = data.get("Identifier")
    server = _pool_resource_servers(pool).get(identifier)
    if not server:
        return error_response_json(
            "ResourceNotFoundException",
            f"Resource server {identifier} does not exist.", 400,
        )
    return json_response({"ResourceServer": server})


def _delete_resource_server(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    identifier = data.get("Identifier")
    resource_servers = _pool_resource_servers(pool)
    if identifier not in resource_servers:
        return error_response_json(
            "ResourceNotFoundException",
            f"Resource server {identifier} does not exist.", 400,
        )
    del resource_servers[identifier]
    return json_response({})


def _list_resource_servers(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    max_results = min(data.get("MaxResults", 50), 50)
    next_token = data.get("NextToken")
    servers = sorted(
        _pool_resource_servers(pool).values(), key=lambda s: s["Identifier"],
    )
    start = int(next_token) if next_token else 0
    page = servers[start:start + max_results]
    resp = {"ResourceServers": page}
    if start + max_results < len(servers):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


def _password_policy_errors(pool, password):
    """Return a list of PasswordPolicy violation strings, or [] if compliant."""
    policy = pool.get("Policies", {}).get("PasswordPolicy", {})
    min_len = policy.get("MinimumLength", 8)
    errors = []
    if len(password) < min_len:
        errors.append("Password not long enough")
    if policy.get("RequireUppercase", True) and not any(c.isupper() for c in password):
        errors.append("Password must have uppercase characters")
    if policy.get("RequireLowercase", True) and not any(c.islower() for c in password):
        errors.append("Password must have lowercase characters")
    if policy.get("RequireNumbers", True) and not any(c.isdigit() for c in password):
        errors.append("Password must have numeric characters")
    if policy.get("RequireSymbols", True) and not any(c in "^$*.[]{}()?-\"!@#%&/\\,><':;|_~`+=" for c in password):
        errors.append("Password must have symbol characters")
    return errors


def _validate_password(pool, password, prefix="Password did not conform with policy"):
    """The pool's PasswordPolicy answer for a password, or None. AWS names only the first rule it breaks,
    and words the prefix differently per operation."""
    errors = _password_policy_errors(pool, password)
    if errors:
        return error_response_json("InvalidPasswordException", f"{prefix}: {errors[0]}", 400)
    return None


# ===========================================================================
# EMAIL DELIVERY (invitation + verification)
# ===========================================================================

# AWS Cognito's COGNITO_DEFAULT sender; can be overridden per pool via
# EmailConfiguration.From or globally via the COGNITO_DEFAULT_FROM env var.
_COGNITO_DEFAULT_FROM = "no-reply@verificationemail.com"

# Default templates Cognito uses when InviteMessageTemplate /
# VerificationMessageTemplate are not configured on the pool.
_DEFAULT_INVITE_SUBJECT = "Your temporary password"
_DEFAULT_INVITE_MESSAGE = (
    "Your username is {username} and temporary password is {####}."
)
_DEFAULT_VERIFICATION_SUBJECT = "Your verification code"
_DEFAULT_VERIFICATION_MESSAGE = "Your verification code is {####}."
_DEFAULT_VERIFICATION_LINK_MESSAGE = (
    "Please click the link below to verify your email address. {##Verify Email##}"
)
_DEFAULT_EMAIL_OTP_SUBJECT = "Your sign-in code"
_DEFAULT_EMAIL_OTP_MESSAGE = "Your sign-in code is {####}."


def _cognito_email_enabled() -> bool:
    val = os.environ.get("COGNITO_EMAIL_ENABLED", "true").strip().lower()
    return val not in ("0", "false", "no", "off", "disabled")


def _resolve_email_sender(pool: dict) -> tuple:
    """Resolve (from, reply_to, configuration_set) from the pool's EmailConfiguration.

    Falls back to the COGNITO_DEFAULT sender, mirroring real AWS behaviour
    where EmailSendingAccount=COGNITO_DEFAULT uses no-reply@verificationemail.com.
    A user-supplied From always wins, regardless of EmailSendingAccount.
    """
    cfg = pool.get("EmailConfiguration") or {}
    from_addr = cfg.get("From") or cfg.get("FromEmailAddress") or ""
    if not from_addr:
        from_addr = os.environ.get("COGNITO_DEFAULT_FROM", _COGNITO_DEFAULT_FROM)
    reply_to = cfg.get("ReplyToEmailAddress") or ""
    config_set = cfg.get("ConfigurationSet") or ""
    return from_addr, reply_to, config_set


def _expand_template(template: str, username: str, code: str) -> str:
    """Apply Cognito's `{username}` and `{####}` placeholder substitutions."""
    if not template:
        return ""
    return template.replace("{username}", username or "").replace("{####}", code or "")


def _template_username(pool: dict, username: str, attr_dict: dict) -> str:
    """Value substituted for `{username}`. In a UsernameAttributes pool the
    stored Username is an internal UUID, but the user-facing username is the
    email / phone number they registered with."""
    username_attrs = pool.get("UsernameAttributes") or []
    for attr in ("email", "phone_number"):
        if attr in username_attrs and (attr_dict or {}).get(attr):
            return attr_dict[attr]
    return username


def _resolve_invite_template(pool: dict) -> tuple:
    """Return (subject, message_text, message_html) for invitation mail."""
    tpl = (pool.get("AdminCreateUserConfig") or {}).get("InviteMessageTemplate") or {}
    subject = tpl.get("EmailSubject") or _DEFAULT_INVITE_SUBJECT
    body = tpl.get("EmailMessage") or _DEFAULT_INVITE_MESSAGE
    # AWS lets EmailMessage be HTML; we store the same text in both slots when
    # the template doesn't disambiguate. SMS template is intentionally ignored.
    return subject, body, ""


def _resolve_verification_template(pool: dict, by_link: bool = False) -> tuple:
    """Return (subject, message_text) for verification/forgot-password mail."""
    tpl = pool.get("VerificationMessageTemplate") or {}
    if by_link:
        subject = (
            tpl.get("EmailSubjectByLink")
            or pool.get("EmailVerificationSubject")
            or _DEFAULT_VERIFICATION_SUBJECT
        )
        body = (
            tpl.get("EmailMessageByLink")
            or _DEFAULT_VERIFICATION_LINK_MESSAGE
        )
        return subject, body
    subject = (
        tpl.get("EmailSubject")
        or pool.get("EmailVerificationSubject")
        or _DEFAULT_VERIFICATION_SUBJECT
    )
    body = (
        tpl.get("EmailMessage")
        or pool.get("EmailVerificationMessage")
        or _DEFAULT_VERIFICATION_MESSAGE
    )
    return subject, body


def _looks_like_html(text: str) -> bool:
    if not text:
        return False
    return bool(re.search(r"<[a-zA-Z/!][^>]*>", text))


def _deliver_cognito_email(pool, to_email, subject, body, type_name, extra=None):
    """Hand a fully-rendered message off to the SES recorder.

    Skipped when COGNITO_EMAIL_ENABLED=false or recipient is missing.
    Errors are swallowed so user-facing Cognito calls never fail because of
    email-only problems (matches AWS, which reports delivery failures async).
    """
    if not _cognito_email_enabled() or not to_email:
        return None
    from_addr, reply_to, config_set = _resolve_email_sender(pool)
    extras = dict(extra or {})
    extras["UserPoolId"] = pool.get("Id", "")
    if reply_to:
        extras["ReplyToAddresses"] = [reply_to]
    body_text = "" if _looks_like_html(body) else body
    body_html = body if _looks_like_html(body) else ""
    try:
        from ministack.services import ses as ses_mod  # local import: avoid cycle
        return ses_mod.send_internal_email(
            source=from_addr,
            to_addrs=[to_email],
            subject=subject,
            body_text=body_text,
            body_html=body_html,
            type_name=type_name,
            config_set=config_set,
            extra=extras,
        )
    except Exception:
        logger.exception("Cognito: failed to record %s for pool %s", type_name, pool.get("Id"))
        return None


def _wants_email_delivery(data: dict) -> bool:
    """Per AWS, DesiredDeliveryMediums defaults to ['SMS']. We treat the
    parameter being absent as 'EMAIL' too so out-of-the-box flows that don't
    pass it still surface invitation mail — AWS itself falls back when no
    SmsConfiguration is set on the pool, which mirrors our SMS-less emulator.
    """
    mediums = data.get("DesiredDeliveryMediums")
    if not mediums:
        return True
    return "EMAIL" in [str(m).upper() for m in mediums]


class _CustomMessageRejected(Exception):
    """Raised when a CustomMessage Lambda trigger fails or reports an error."""


class _CustomMessageInvalid(Exception):
    """Raised when a CustomMessage Lambda returns a message AWS would refuse."""


def _custom_message_error(exc):
    code = ("InvalidLambdaResponseException" if isinstance(exc, _CustomMessageInvalid)
            else "UserLambdaValidationException")
    return error_response_json(code, str(exc), 400)


def _apply_custom_message_trigger(pool: dict, trigger_source: str, username: str,
                                  user_attrs: dict, client_metadata=None,
                                  username_parameter: str = "{username}") -> dict:
    """Invoke the pool's CustomMessage Lambda and return its ``response`` block.

    Fail-closed like AWS, where a CustomMessage Lambda that throws fails the
    calling API with ``UserLambdaValidationException``. Returns ``{}`` when the
    pool has no ``LambdaConfig.CustomMessage``.
    """
    arn = (pool.get("LambdaConfig") or {}).get("CustomMessage")
    if not arn:
        return {}
    pool_id = pool.get("Id", "")
    event = {
        "version": "1",
        "triggerSource": trigger_source,
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": username or "",
        "callerContext": {
            "awsSdkVersion": "aws-sdk-unknown-unknown",
            "clientId": "CLIENT_ID_NOT_APPLICABLE",
        },
        "request": {
            "userAttributes": {k: v for k, v in (user_attrs or {}).items()
                               if isinstance(v, (str, int, float, bool))},
            "codeParameter": "{####}",
            "usernameParameter": username_parameter,
            "clientMetadata": dict(client_metadata or {}),
        },
        "response": {"smsMessage": None, "emailMessage": None, "emailSubject": None},
    }
    try:
        # Lazy import to avoid a circular dependency between cognito and lambda_svc.
        from ministack.services import lambda_svc
        record, config, _name = lambda_svc._get_func_record_for_ref(arn)
        if record is None or config is None:
            raise RuntimeError(f"CustomMessage Lambda not found: {arn}")
        exec_record = lambda_svc._execution_record_for_config(record, config)
        result = lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as e:
        logger.warning("CustomMessage Lambda invocation failed for pool %s: %s", pool_id, e)
        raise _CustomMessageRejected(str(e)) from e

    if isinstance(result, dict) and result.get("error"):
        raise _CustomMessageRejected(f"CustomMessage failed with error {_lambda_error_message(result.get('body'))}.")
    payload = result.get("body") if isinstance(result, dict) else result
    return _extract_trigger_response(payload) or {}


def _render_invitation_message(pool, username, temp_password, attr_dict,
                               client_metadata=None) -> tuple:
    """Return the (subject, body) of an invitation email.

    A CustomMessage Lambda's ``emailSubject`` / ``emailMessage`` replace the
    pool's InviteMessageTemplate; either one left out falls back to the template.
    Raises ``_CustomMessageRejected`` when the Lambda fails, and
    ``_CustomMessageInvalid`` when its ``emailMessage`` lacks the ``{username}``
    or ``{####}`` placeholder that AWS requires for AdminCreateUser messages.
    """
    subject_tpl, body_tpl, _ = _resolve_invite_template(pool)
    custom = _apply_custom_message_trigger(
        pool, "CustomMessage_AdminCreateUser", username, attr_dict, client_metadata,
    )
    custom_body = custom.get("emailMessage")
    if custom_body and not ("{####}" in custom_body and "{username}" in custom_body):
        raise _CustomMessageInvalid(
            "CustomMessage emailMessage must contain both {username} and {####}.")
    subject_tpl = custom.get("emailSubject") or subject_tpl
    body_tpl = custom_body or body_tpl
    display = _template_username(pool, username, attr_dict)
    return (_expand_template(subject_tpl, display, temp_password),
            _expand_template(body_tpl, display, temp_password))


def _deliver_invitation_email(pool, username, attr_dict, subject, body, sender=None):
    email = (attr_dict or {}).get("email")
    if not email:
        return None
    if sender and _send_to_custom_email_sender(pool, attr_dict, **sender):
        return None
    return _deliver_cognito_email(
        pool, email, subject, body,
        type_name="CognitoInvitationMessage",
        extra={"Username": username},
    )


def _send_verification_email(pool, username, attr_dict, code, attribute_name="email", sender=None, by_link=None):
    email = (attr_dict or {}).get("email")
    if not email:
        return None
    if sender and _send_to_custom_email_sender(pool, attr_dict, code=code, **sender):
        return None
    # CONFIRM_WITH_LINK means body uses {##...##} link placeholder; we still
    # interpolate {####} as the verification code for compatibility.
    if by_link is None:
        by_link = (pool.get("VerificationMessageTemplate") or {}).get(
            "DefaultEmailOption"
        ) == "CONFIRM_WITH_LINK"
    subject_tpl, body_tpl = _resolve_verification_template(pool, by_link=by_link)
    display = _template_username(pool, username, attr_dict)
    subject = _expand_template(subject_tpl, display, code)
    body = _expand_template(body_tpl, display, code)
    return _deliver_cognito_email(
        pool, email, subject, body,
        type_name="CognitoVerificationMessage",
        extra={"Username": username, "AttributeName": attribute_name},
    )


def _send_email_otp(pool, username, attr_dict, code, sender=None):
    """Send the EMAIL_OTP first-factor sign-in code. AWS has no template
    configuration API for this message, so it always uses the built-in text."""
    if sender and _send_to_custom_email_sender(pool, attr_dict, code=code, **sender):
        return None
    return _deliver_cognito_email(
        pool, attr_dict["email"],
        _DEFAULT_EMAIL_OTP_SUBJECT,
        _expand_template(
            _DEFAULT_EMAIL_OTP_MESSAGE,
            _template_username(pool, username, attr_dict),
            code,
        ),
        type_name="CognitoEmailOtpMessage",
        extra={"Username": username},
    )


_CLIENT_ID_NOT_APPLICABLE = "CLIENT_ID_NOT_APPLICABLE"


def _html_encoded_code(code) -> str:
    """The code as Cognito hands it to a custom sender: A&<>"'1a arrives as A&amp;&lt;&gt;&quot;&#39;1a."""
    return html_mod.escape(str(code), quote=True).replace("&#x27;", "&#39;")


class _CustomEmailSenderUnavailable(Exception):
    """The pool's custom email sender can't be reached: its KMS key or its Lambda."""


# ---------------------------------------------------------------------------
# AWS Encryption SDK messages, as Cognito writes them for a custom sender trigger
# ---------------------------------------------------------------------------
# Cognito hands a custom email sender the code (or temporary password) as an
# Encryption SDK ciphertext: a version 1 message with algorithm suite 0x0378
# (AES-256-GCM, HKDF-SHA384, ECDSA P-384), one aws-kms encrypted data key for the
# pool's KMSKeyID, an encryption context of userpool-id and the signing key's
# aws-crypto-public-key, and the whole plaintext in one final frame of a 4096-byte
# framed body. A sender decrypts it with any Encryption SDK and a KMS keyring for
# that key, so the data key here comes from ministack's own KMS, whose Decrypt
# then opens it.
# Spec: https://github.com/awslabs/aws-encryption-sdk-specification

_ESDK_SUITE_ID = 0x0378
_ESDK_VERSION = 0x01
_ESDK_TYPE_CUSTOMER_AED = 0x80
_ESDK_CONTENT_FRAMED = 0x02
_ESDK_IV_LENGTH = 12
_ESDK_TAG_LENGTH = 16
_ESDK_FRAME_LENGTH = 4096
_ESDK_FINAL_FRAME = 0xFFFFFFFF
_ESDK_FINAL_FRAME_AAD = b"AWSKMSEncryptionClient Final Frame"
_ESDK_PUBLIC_KEY_CONTEXT_KEY = "aws-crypto-public-key"
# The DER signature of a P-384 key varies in length. Cognito's are always 103 bytes,
# so a signature is made again until one is.
_ESDK_SIGNATURE_LENGTH = 103


def _esdk_u16(value: int) -> bytes:
    return struct.pack(">H", value)


def _esdk_field(value: bytes) -> bytes:
    return _esdk_u16(len(value)) + value


def _esdk_serialize_context(context: dict) -> bytes:
    if not context:
        return b""
    pairs = sorted((k.encode(), v.encode()) for k, v in context.items())
    return _esdk_u16(len(pairs)) + b"".join(_esdk_field(k) + _esdk_field(v) for k, v in pairs)


def _esdk_frame_iv(sequence: int) -> bytes:
    return b"\x00" * (_ESDK_IV_LENGTH - 4) + struct.pack(">I", sequence)


def _esdk_signing_key():
    """A fresh P-384 key and its compressed public point, base64 encoded, for the encryption context."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    private_key = ec.generate_private_key(ec.SECP384R1())
    public = private_key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.CompressedPoint)
    return private_key, base64.b64encode(public).decode()


def _esdk_encrypt(plaintext: bytes, data_key: bytes, encrypted_data_key: bytes, key_arn: str,
            context: dict, private_key) -> bytes:
    """Build the message. ``context`` must already carry ``aws-crypto-public-key``
    for ``private_key``, because KMS bound ``encrypted_data_key`` to the whole context."""
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    if _ESDK_PUBLIC_KEY_CONTEXT_KEY not in context:
        raise ValueError("the encryption context needs the signing key's public point")
    if len(plaintext) > _ESDK_FRAME_LENGTH:
        raise ValueError("a custom sender's code fits one frame")

    message_id = os.urandom(16)
    aad = _esdk_serialize_context(context)
    header = (
        bytes([_ESDK_VERSION, _ESDK_TYPE_CUSTOMER_AED]) + _esdk_u16(_ESDK_SUITE_ID) + message_id
        + _esdk_field(aad)
        + _esdk_u16(1) + _esdk_field(b"aws-kms") + _esdk_field(key_arn.encode()) + _esdk_field(encrypted_data_key)
        + bytes([_ESDK_CONTENT_FRAMED]) + b"\x00\x00\x00\x00"
        + bytes([_ESDK_IV_LENGTH]) + struct.pack(">I", _ESDK_FRAME_LENGTH)
    )

    key = HKDF(algorithm=hashes.SHA384(), length=32, salt=None,
               info=_esdk_u16(_ESDK_SUITE_ID) + message_id).derive(data_key)
    aes = AESGCM(key)
    header_iv = b"\x00" * _ESDK_IV_LENGTH
    header_auth = header_iv + aes.encrypt(header_iv, b"", header)

    sequence = 1
    frame_iv = _esdk_frame_iv(sequence)
    frame_aad = message_id + _ESDK_FINAL_FRAME_AAD + struct.pack(">I", sequence) + struct.pack(">Q", len(plaintext))
    sealed = aes.encrypt(frame_iv, plaintext, frame_aad)
    content, tag = sealed[:-_ESDK_TAG_LENGTH], sealed[-_ESDK_TAG_LENGTH:]
    body = (struct.pack(">I", _ESDK_FINAL_FRAME) + struct.pack(">I", sequence) + frame_iv
            + struct.pack(">I", len(content)) + content + tag)

    signed = header + header_auth + body
    for _ in range(64):
        signature = private_key.sign(signed, ec.ECDSA(hashes.SHA384()))
        if len(signature) == _ESDK_SIGNATURE_LENGTH:
            return signed + _esdk_field(signature)
    raise RuntimeError("could not produce a fixed-length ECDSA signature")


def _send_to_custom_email_sender(pool, attr_dict, trigger, user_name, user_status, code,
                                 client_id=None, client_metadata=None) -> bool:
    """Hand the email to the pool's custom email sender, if it has one, in place of Cognito's own.

    As on AWS the Lambda is invoked asynchronously, retried on failure, and
    never fails the call that sent the email. ``code`` reaches it as an AWS
    Encryption SDK message under the pool's ``KMSKeyID``, which the Lambda
    decrypts through KMS. Returns False when the pool has no custom email
    sender, so the caller sends the email itself.
    """
    lambda_config = pool.get("LambdaConfig") or {}
    arn = (lambda_config.get("CustomEmailSender") or {}).get("LambdaArn")
    if not arn:
        return False
    pool_id = pool.get("Id", "")
    try:
        from ministack.services import kms as kms_mod
        from ministack.services import lambda_svc

        private_key, public_key = _esdk_signing_key()
        context = {"userpool-id": pool_id, "aws-crypto-public-key": public_key}
        key, data_key, encrypted_data_key = kms_mod._generate_data_key_common(
            {"KeyId": lambda_config.get("KMSKeyID", ""), "EncryptionContext": context})
        if key is None:
            raise _CustomEmailSenderUnavailable(
                f"KMS key {lambda_config.get('KMSKeyID')!r} cannot encrypt the code: {encrypted_data_key[2]!r}")
        message = _esdk_encrypt(_html_encoded_code(code).encode(), data_key,
                                encrypted_data_key, key["Arn"], context, private_key)
        record, config, _name = lambda_svc._get_func_record_for_ref(arn)
        if record is None or config is None:
            raise _CustomEmailSenderUnavailable(f"CustomEmailSender Lambda not found: {arn}")
        attributes = {k: v for k, v in (attr_dict or {}).items() if isinstance(v, str)}
        attributes["cognito:user_status"] = user_status
        event = {
            "version": "1",
            "triggerSource": f"CustomEmailSender_{trigger}",
            "region": _pool_region(pool_id),
            "userPoolId": pool_id,
            "userName": user_name,
            "callerContext": {"awsSdkVersion": "aws-sdk-unknown-unknown", "clientId": client_id},
            "request": {
                "type": "customEmailSenderRequestV1",
                "code": base64.b64encode(message).decode(),
                "clientMetadata": dict(client_metadata) if client_metadata else None,
                "userAttributes": attributes,
            },
        }
        lambda_svc.invoke_async_with_retry(lambda_svc._execution_record_for_config(record, config), event)
    except _CustomEmailSenderUnavailable as e:
        logger.warning("Cognito: CustomEmailSender_%s for pool %s was not sent: %s", trigger, pool_id, e)
    except ImportError:
        logger.warning("Cognito: CustomEmailSender_%s for pool %s was not sent: encrypting its code needs the "
                       "cryptography package (pip install ministack[full])", trigger, pool_id)
    except Exception:
        logger.exception("Cognito: CustomEmailSender_%s for pool %s was not sent", trigger, pool_id)
    return True


# ===========================================================================
# USER MANAGEMENT
# ===========================================================================

_USERNAME_EMAIL_RE = re.compile(r"[^@\s]+@[^@\s]+")
_USERNAME_PHONE_RE = re.compile(r"\+[0-9]{3,18}")


def _username_alias_attribute(pool: dict, username: str):
    """Return which UsernameAttributes alias ("email"/"phone_number") the
    given Username value should be registered as, or None if the pool
    doesn't use UsernameAttributes. Real Cognito never uses the caller-
    supplied value as the actual Username in this mode: the Username is the
    user's sub and the supplied value is stored as the alias attribute.
    """
    username_attrs = set(pool.get("UsernameAttributes") or [])
    if "email" in username_attrs and "phone_number" in username_attrs:
        return "phone_number" if _USERNAME_PHONE_RE.fullmatch(username) else "email"
    if "email" in username_attrs:
        return "email"
    if "phone_number" in username_attrs:
        return "phone_number"
    return None


def _new_user_error(pool: dict, username: str, attr_dict: dict):
    """InvalidParameterException for a Username or attributes AdminCreateUser and SignUp refuse, else None."""
    username_attrs = set(pool.get("UsernameAttributes") or [])
    message = None
    if username_attrs and not (
        "email" in username_attrs and _USERNAME_EMAIL_RE.fullmatch(username)
        or "phone_number" in username_attrs and _USERNAME_PHONE_RE.fullmatch(username)
    ):
        if username_attrs == {"email"}:
            message = "Username should be an email."
        elif username_attrs == {"phone_number"}:
            message = "Username should be a phone number."
        else:
            message = "Username should be either an email or a phone number."
    elif "sub" in attr_dict:
        message = "Cannot modify the non-mutable attribute sub"
    elif username_attrs:
        alias_attr = _username_alias_attribute(pool, username)
        if attr_dict.get(alias_attr) and attr_dict[alias_attr] != username:
            label = "email" if alias_attr == "email" else "phone number"
            message = (f"User {label} should be empty or same as username, "
                       f"since username attribute is {alias_attr}.")
    return error_response_json("InvalidParameterException", message, 400) if message else None


def _admin_create_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    username = data.get("Username")
    if not username:
        return error_response_json("InvalidParameterException", "Username is required.", 400)
    username_err = _new_user_error(pool, username, _attr_list_to_dict(data.get("UserAttributes", [])))
    if username_err:
        return username_err

    if "TemporaryPassword" in data and not _TEMPORARY_PASSWORD_RE.fullmatch(str(data["TemporaryPassword"])):
        return error_response_json("InvalidParameterException", (
            "1 validation error detected: Value at 'temporaryPassword' failed to satisfy constraint: "
            f"Member must satisfy regular expression pattern: {_TEMPORARY_PASSWORD_RE.pattern}"), 400)
    alias_attr = _username_alias_attribute(pool, username)
    message_action = (data.get("MessageAction") or "").upper()
    if alias_attr:
        existing, _ = _resolve_user(pool, username)
    else:
        existing = pool["_users"].get(username)
    if message_action == "RESEND":
        if not existing:
            return error_response_json(
                "UserNotFoundException", "User does not exist.", 400,
            )
        if existing.get("UserStatus") != "FORCE_CHANGE_PASSWORD":
            return error_response_json(
                "UnsupportedUserStateException",
                f"Resend not possible. {existing['Username']} status is not FORCE_CHANGE_PASSWORD", 400)
        # A resent invitation carries a new temporary password, and the old one stops working.
        temp_password = data.get("TemporaryPassword") or _generate_temp_password(pool)
        pw_err = _validate_password(pool, temp_password, "Password does not conform to policy")
        if pw_err:
            return pw_err
        attr_dict = _attr_list_to_dict(existing.get("Attributes", []))
        invitation = None
        if _wants_email_delivery(data) and attr_dict.get("email"):
            try:
                invitation = _render_invitation_message(
                    pool, existing["Username"], temp_password, attr_dict, data.get("ClientMetadata"),
                )
            except (_CustomMessageRejected, _CustomMessageInvalid) as e:
                return _custom_message_error(e)
        existing["_password"] = temp_password
        existing["UserLastModifiedDate"] = _now_epoch()
        if invitation:
            _deliver_invitation_email(pool, existing["Username"], attr_dict, *invitation, sender={
                "trigger": "AdminCreateUser", "user_name": username, "user_status": existing.get("UserStatus"),
                "code": temp_password, "client_id": _CLIENT_ID_NOT_APPLICABLE,
                "client_metadata": data.get("ClientMetadata")})
        return json_response({"User": _user_out(existing)})

    if existing:
        return error_response_json(
            "UsernameExistsException",
            "User account already exists.", 400,
        )

    now = _now_epoch()
    temp_password = data.get("TemporaryPassword") or _generate_temp_password(pool)
    pw_err = _validate_password(pool, temp_password, "Password did not conform with password policy")
    if pw_err:
        return pw_err
    attrs = data.get("UserAttributes", [])
    # Ensure sub attribute
    attr_dict = _attr_list_to_dict(attrs)
    if "sub" not in attr_dict:
        attr_dict["sub"] = new_uuid()
    if alias_attr:
        attr_dict.setdefault(alias_attr, username)
        real_username = attr_dict["sub"]
    else:
        real_username = username
    attrs = _dict_to_attr_list(attr_dict)

    # Rendered before the user is persisted: a failing CustomMessage Lambda
    # fails the call without leaving the user behind, as on AWS.
    invitation = None
    if message_action != "SUPPRESS" and _wants_email_delivery(data) and attr_dict.get("email"):
        try:
            invitation = _render_invitation_message(
                pool, real_username, temp_password, attr_dict, data.get("ClientMetadata"),
            )
        except (_CustomMessageRejected, _CustomMessageInvalid) as e:
            return _custom_message_error(e)

    user = {
        "Username": real_username,
        "Attributes": attrs,
        "UserCreateDate": now,
        "UserLastModifiedDate": now,
        "Enabled": True,
        "UserStatus": "FORCE_CHANGE_PASSWORD",
        "MFAOptions": [],
        "_password": temp_password,
        "_groups": [],
        "_tokens": [],
    }
    pool["_users"][real_username] = user
    pool["EstimatedNumberOfUsers"] = len(pool["_users"])
    logger.info("Cognito: AdminCreateUser %s in pool %s", real_username, pid)

    if invitation:
        _deliver_invitation_email(pool, real_username, attr_dict, *invitation, sender={
            "trigger": "AdminCreateUser", "user_name": username, "user_status": user["UserStatus"],
            "code": temp_password, "client_id": _CLIENT_ID_NOT_APPLICABLE,
            "client_metadata": data.get("ClientMetadata")})

    return json_response({"User": _user_out(user)})


def _admin_delete_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    # Delete by the resolved Username. In a UsernameAttributes pool the caller
    # can pass an alias (email), which is not the "_users" key.
    del pool["_users"][user["Username"]]
    pool["EstimatedNumberOfUsers"] = len(pool["_users"])
    # A deleted user's refresh tokens end with it: a new user of the same name inherits none of them.
    for token in [t for t, e in _refresh_tokens.items()
                  if e.get("username") == user["Username"] and e.get("pool_id") == pid]:
        del _refresh_tokens[token]
    return json_response({})


def _admin_get_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    out = _user_out(user)
    # AdminGetUser uses UserAttributes, not Attributes (per AWS API shape)
    out["UserAttributes"] = out.pop("Attributes", [])
    out["UserMFASettingList"] = user.get("_mfa_enabled", [])
    out["PreferredMfaSetting"] = user.get("_preferred_mfa", "")
    return json_response(out)


def _list_users(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    limit = min(data.get("Limit", 60), 60)
    pagination_token = data.get("PaginationToken")
    filter_str = data.get("Filter", "")

    users = list(pool["_users"].values())

    # Simple filter: "attribute_name = \"value\"" or "attribute_name ^= \"value\""
    if filter_str:
        users = _apply_user_filter(users, filter_str)

    start = 0
    try:
        start = int(pagination_token) if pagination_token else 0
    except (ValueError, TypeError):
        start = 0
    page = users[start:start + limit]
    resp = {"Users": [_user_out(u) for u in page]}
    if start + limit < len(users):
        resp["PaginationToken"] = str(start + limit)
    return json_response(resp)


def _admin_set_user_password(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    new_pw = data.get("Password", "")
    pw_err = _validate_password(pool, new_pw, "Password does not conform to policy")
    if pw_err:
        return pw_err
    user["_password"] = new_pw
    permanent = data.get("Permanent", False)
    if permanent:
        user["UserStatus"] = "CONFIRMED"
    else:
        user["UserStatus"] = "FORCE_CHANGE_PASSWORD"
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _admin_update_user_attributes(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    _sent, err = _apply_attribute_update(pool, user, data.get("UserAttributes", []), None, data.get("ClientMetadata"))
    if err:
        return err
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _admin_confirm_sign_up(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    user["UserStatus"] = "CONFIRMED"
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _admin_disable_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    user["Enabled"] = False
    user["UserLastModifiedDate"] = _now_epoch()
    from ministack.app import AUTH
    if AUTH:
        # Every session ends: its tokens stay revoked after AdminEnableUser.
        _sign_out_sessions(user)
        for tok in [t for t, e in _refresh_tokens.items()
                    if e.get("username") == user["Username"] and e.get("pool_id") == pid]:
            del _refresh_tokens[tok]
    return json_response({})


def _admin_enable_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    user["Enabled"] = True
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _reset_code_attribute(user):
    """Where a password reset's code goes: the verified email, else the verified phone number."""
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    for attribute in ("email", "phone_number"):
        if attrs.get(attribute) and str(attrs.get(f"{attribute}_verified", "")).lower() == "true":
            return attribute, attrs[attribute]
    return None, None


def _cannot_reset_password():
    return error_response_json("InvalidParameterException", (
        "Cannot reset password for the user as there is no registered/verified email or phone_number"), 400)


def _admin_reset_user_password(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    attribute, _destination = _reset_code_attribute(user)
    if not attribute:
        return _cannot_reset_password()
    status_before_reset = user.get("UserStatus")
    user["UserStatus"] = "RESET_REQUIRED"
    user["UserLastModifiedDate"] = _now_epoch()
    code = "654321"
    user["_reset_code"] = code
    if attribute == "email":
        attrs = _attr_list_to_dict(user.get("Attributes", []))
        _send_verification_email(pool, username, attrs, code, attribute_name="password", sender={
            "trigger": "ForgotPassword", "user_name": user["Username"], "user_status": status_before_reset,
            "client_metadata": data.get("ClientMetadata")})
    return json_response({})


def _resend_confirmation_code(data):
    cid = data.get("ClientId")
    username = data.get("Username")

    pool = None
    for p in _user_pools.values():
        if cid in p["_clients"]:
            pool = p
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    if not (pool.get("AutoVerifiedAttributes") or []):
        return error_response_json("NotAuthorizedException", "Cannot resend codes. Auto verification not turned on.", 400)
    user, _err = _resolve_user(pool, username)
    if not user:
        if _hides_user_existence(pool, cid):
            return json_response({"CodeDeliveryDetails": _unknown_user_delivery(username, "email")})
        return _client_user_not_found()
    if user.get("UserStatus") == "CONFIRMED" and not _hides_user_existence(pool, cid):
        return error_response_json("InvalidParameterException", "User is already confirmed.", 400)
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    attribute = _sign_up_code_attribute(pool, attrs)
    if not attribute:
        return error_response_json("InvalidParameterException", "Cannot send code to either phone_number or email", 400)
    code = user.get("_confirmation_code") or "123456"
    user["_confirmation_code"] = code
    user["_confirmation_attribute"] = attribute
    if attribute == "email":
        _send_verification_email(pool, username, attrs, code, sender={
            "trigger": "ResendCode", "user_name": user["Username"], "user_status": user.get("UserStatus"),
            "client_id": cid, "client_metadata": data.get("ClientMetadata")})
    return json_response({"CodeDeliveryDetails": _code_delivery(attribute, attrs[attribute])})


def _admin_user_global_sign_out(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    # Invalidate every token issued before now (checked by REFRESH_TOKEN_AUTH)
    # and drop the user's OAuth-flow refresh tokens.
    user["_signout_at"] = _now_epoch()
    _sign_out_sessions(user)
    uname = user.get("Username", username)
    for tok in [t for t, e in _refresh_tokens.items()
                if e.get("username") == uname and e.get("pool_id") == pid]:
        del _refresh_tokens[tok]
    return json_response({})


def _admin_list_groups_for_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    groups = [
        pool["_groups"][g] for g in user.get("_groups", [])
        if g in pool["_groups"]
    ]
    return json_response({"Groups": [_group_out(g) for g in groups]})


_AUTH_EVENTS_MAX_RESULTS = 60
_AUTH_EVENT_ID_RE = re.compile(r"[\w+-]+")


def _auth_events_add_on_error(pool: dict):
    """UserPoolAddOnNotEnabledException for a pool without threat protection, else None."""
    if _threat_protection_on(pool.get("UserPoolAddOns")):
        return None
    return error_response_json(
        "UserPoolAddOnNotEnabledException",
        "This is an add on feature. Please update AdvancedSecurityMode"
        " for your user pool to access this API.",
        400,
    )


def _record_auth_event(pool: dict, user: dict, data: dict, event_type: str, response: str,
                       challenges: tuple = (), session: str | None = None) -> None:
    """Log an auth event with the verdict AWS gives a low-risk request, when the pool logs events."""
    if not _threat_protection_on(pool.get("UserPoolAddOns")):
        return
    open_event = _open_sign_in_event(user, data) if event_type == "SignIn" else None
    if open_event:
        open_event.update(EventResponse=response, _session=session or open_event["_session"])
        open_event["ChallengeResponses"] += [{"ChallengeName": n, "ChallengeResponse": r} for n, r in challenges]
        if response == "Pass":
            del open_event["_session"]
        return
    event = {
        "EventId": new_uuid(),
        "EventType": event_type,
        "CreationDate": round(_now_epoch(), 3),
        "EventResponse": response,
        "EventRisk": {"RiskDecision": "NoRisk", "CompromisedCredentialsDetected": False},
        "ChallengeResponses": [{"ChallengeName": name, "ChallengeResponse": result}
                               for name, result in challenges],
        # The admin flows' ContextData names the user's address; "null" is what AWS
        # reports for a place it cannot locate, and nothing here locates one.
        "EventContextData": {
            "IpAddress": (data.get("ContextData") or {}).get("IpAddress") or get_request_client_ip(),
            "City": "null",
            "Country": "null",
        },
    }
    if session:
        # The challenge session that will answer this InProgress sign-in.
        event["_session"] = session
    user.setdefault("_auth_events", []).append(event)


def _open_sign_in_event(user: dict, data: dict):
    """The event of the sign-in that a challenge response goes on with, or None."""
    responses = data.get("ChallengeResponses") or {}
    token = data.get("Session") or responses.get("PASSWORD_CLAIM_SECRET_BLOCK")
    return next((e for e in user.get("_auth_events", []) if token and e.get("_session") == token), None)


def _finish_auth_event(user: dict, session: str | None, challenge: str, passed: bool) -> None:
    """Close the sign-in event the answered challenge session left InProgress, with its result."""
    for event in reversed(user.get("_auth_events", [])):
        if session and event.get("_session") == session:
            del event["_session"]
            event["EventResponse"] = "Pass" if passed else "Fail"
            event["ChallengeResponses"].append(
                {"ChallengeName": challenge, "ChallengeResponse": "Success" if passed else "Failure"})
            return


_JSON_INTEGER_ERRORS = {
    str: "STRING_VALUE can not be converted to an Integer",
    list: "Start of list found where not expected",
    dict: "Start of structure or map found where not expected.",
}


def _integer_type_error(value):
    """The deserialization error AWS answers for an integer member of the wrong JSON type, or None."""
    if isinstance(value, bool):
        message = f"{str(value).upper()}_VALUE can not be converted to an Integer"
    else:
        message = _JSON_INTEGER_ERRORS.get(type(value))
    return error_response_json("SerializationException", message, 400, message_key="Message") if message else None


def _admin_list_user_auth_events(data):
    """List a user's auth events newest first; pools without threat protection are refused first."""
    raw = data.get("MaxResults")
    err = _integer_type_error(raw)
    if err:
        return err
    max_results = int(raw or 0)
    if not 0 <= max_results <= _AUTH_EVENTS_MAX_RESULTS:
        bound = ("greater than or equal to 0" if max_results < 0
                 else f"less than or equal to {_AUTH_EVENTS_MAX_RESULTS}")
        return error_response_json(
            "InvalidParameterException",
            f"1 validation error detected: Value '{max_results}' at 'maxResults' failed to satisfy"
            f" constraint: Member must have value {bound}",
            400,
        )
    max_results = max_results or _AUTH_EVENTS_MAX_RESULTS
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    err = _auth_events_add_on_error(pool)
    if err:
        return err
    username = data.get("Username")
    user, _ = _resolve_user(pool, username)
    if user is None:
        # Real AWS answers this op with the plain message, without the name.
        return error_response_json(
            "UserNotFoundException", "User does not exist.", 400,
        )
    events = user.get("_auth_events", [])[::-1]
    # The token names the last event listed, as AWS's does: <EventId>#<CreationDate>.
    after = (data.get("NextToken") or "").split("#", 1)[0]
    start = next((i + 1 for i, event in enumerate(events) if event["EventId"] == after), 0)
    page = [{k: v for k, v in event.items() if not k.startswith("_")}
            for event in events[start:start + max_results]]
    resp = {"AuthEvents": page}
    if start + max_results < len(events):
        last = page[-1]
        stamp = datetime.fromtimestamp(last["CreationDate"], timezone.utc).isoformat(timespec="milliseconds")
        resp["NextToken"] = f"{last['EventId']}#{stamp.replace('+00:00', 'Z')}"
    return json_response(resp)


def _auth_event_feedback_error(data: dict):
    """The input validation AWS applies to EventId and FeedbackValue."""
    value = data.get("FeedbackValue")
    if value not in ("Invalid", "Valid"):
        return error_response_json(
            "InvalidParameterException",
            f"1 validation error detected: Value '{value}' at 'feedbackValue' failed to satisfy"
            " constraint: Member must satisfy enum value set: [Invalid, Valid]",
            400,
        )
    event_id = data.get("EventId") or ""
    if not _AUTH_EVENT_ID_RE.fullmatch(event_id):
        return error_response_json(
            "InvalidParameterException",
            f"1 validation error detected: Value '{event_id}' at 'eventId' failed to satisfy"
            " constraint: Member must satisfy regular expression pattern: [\\w+-]+",
            400,
        )
    return None


def _admin_update_auth_event_feedback(data):
    """Record the admin's Valid or Invalid verdict on one of a user's auth events."""
    err = _auth_event_feedback_error(data)
    if err:
        return err
    pool, err = _resolve_pool(data.get("UserPoolId"))
    if err:
        return err
    err = _auth_events_add_on_error(pool)
    if err:
        return err
    user, _ = _resolve_user(pool, data.get("Username"))
    if user is None:
        return error_response_json("NotAuthorizedException", "Incorrect username or password.", 400)
    event = next((e for e in user.get("_auth_events", []) if e["EventId"] == data["EventId"]), None)
    if event is None:
        return error_response_json("InvalidParameterException", "EventId is invalid", 400)
    event["EventFeedback"] = {
        "FeedbackValue": data["FeedbackValue"],
        "Provider": "Admin",
        "FeedbackDate": round(_now_epoch(), 3),
    }
    return json_response({})


def _update_auth_event_feedback(data):
    """User feedback by a notification email's token; no notification is sent here, so no token is valid."""
    err = _auth_event_feedback_error(data)
    if err:
        return err
    pool, err = _resolve_pool(data.get("UserPoolId"))
    if err:
        return err
    err = _auth_events_add_on_error(pool)
    if err:
        return err
    return error_response_json("NotAuthorizedException", "Invalid session provided", 400)


def _admin_add_user_to_group(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    group_name = data.get("GroupName")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    if group_name not in pool["_groups"]:
        return error_response_json("ResourceNotFoundException", f"Group {group_name} not found.", 400)
    if group_name not in user.get("_groups", []):
        user.setdefault("_groups", []).append(group_name)
        pool["_groups"][group_name].setdefault("_members", []).append(user["Username"])
    return json_response({})


def _admin_remove_user_from_group(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    group_name = data.get("GroupName")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    if group_name in user.get("_groups", []):
        user["_groups"].remove(group_name)
    if group_name in pool["_groups"]:
        members = pool["_groups"][group_name].get("_members", [])
        if user["Username"] in members:
            members.remove(user["Username"])
    return json_response({})


# ===========================================================================
# AUTH FLOWS
# ===========================================================================

def _mfa_challenge_for_user(pool: dict, user: dict, pid: str, username: str) -> dict | None:
    """Return a SOFTWARE_TOKEN_MFA challenge dict if the pool+user require it, else None."""
    mfa_config = pool.get("MfaConfiguration", "OFF")
    if mfa_config == "OFF":
        return None
    enabled_mfa = user.get("_mfa_enabled", [])
    # A TOTP enrolled on the hosted page signs in with a code too, though it sets no MFA preference.
    has_totp = "SOFTWARE_TOKEN_MFA" in enabled_mfa or bool(
        user.get("_totp_secret") and (user.get("_totp_hosted") or mfa_config == "ON"))
    # OPTIONAL: only challenge if user has TOTP set up
    if mfa_config == "OPTIONAL" and not has_totp:
        return None
    # ON without a factor yet: AWS answers MFA_SETUP where TOTP can be set up; other cases still sign in.
    if mfa_config == "ON" and not has_totp:
        if not (pool.get("SoftwareTokenMfaConfiguration") or {}).get("Enabled"):
            return None
        session = base64.b64encode(secrets.token_bytes(32)).decode()
        _mfa_setup_users[session] = (pid, user["Username"])
        return {"ChallengeName": "MFA_SETUP", "Session": session,
                "ChallengeParameters": {"MFAS_CAN_SETUP": '["SOFTWARE_TOKEN_MFA"]'}}
    session = base64.b64encode(secrets.token_bytes(32)).decode()
    return {
        "ChallengeName": "SOFTWARE_TOKEN_MFA",
        "Session": session,
        "ChallengeParameters": {
            "USER_ID_FOR_SRP": username,
            "FRIENDLY_DEVICE_NAME": "TOTP device",
        },
    }


class _PostAuthenticationInvalid(Exception):
    """Raised when a PostAuthentication Lambda does not return the event."""


def _apply_postauth_trigger(pool_id: str, client_id: str, user: dict, client_metadata: dict | None,
                            new_device_used: bool = False):
    """Invoke the pool's PostAuthentication Lambda after a sign-in, before tokens are issued."""
    pool = _user_pools.get(pool_id)
    arn = ((pool or {}).get("LambdaConfig") or {}).get("PostAuthentication")
    if not arn:
        return
    attrs = {k: v for k, v in _attr_list_to_dict(user.get("Attributes", [])).items()
             if isinstance(v, (str, int, float, bool))}
    attrs["cognito:user_status"] = user.get("UserStatus", "CONFIRMED")
    request = {"userAttributes": attrs, "newDeviceUsed": new_device_used}
    # AWS leaves out InitiateAuth's ClientMetadata; only challenge responses pass it.
    if client_metadata:
        request["clientMetadata"] = client_metadata
    event = {
        "version": "1",
        "triggerSource": "PostAuthentication_Authentication",
        "region": _pool_region(pool_id),
        "userPoolId": pool_id,
        "userName": user.get("Username", ""),
        "callerContext": {"awsSdkVersion": "aws-sdk-unknown-unknown", "clientId": client_id or ""},
        "request": request,
        "response": {},
    }
    try:
        # Lazy import to avoid a circular dependency between cognito and lambda_svc.
        from ministack.services import lambda_svc
        record, config, _name = lambda_svc._get_func_record_for_ref(arn)
        if record is None or config is None:
            raise _PreTokenUnavailable("PostAuthentication invocation failed due to error AccessDeniedException.")
        exec_record = lambda_svc._execution_record_for_config(record, config)
        result = lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as e:
        logger.warning("PostAuthentication Lambda invocation failed for pool %s: %s", pool_id, e)
        if isinstance(e, _PreTokenUnavailable):
            raise
        raise _PreTokenUnavailable(
            f"PostAuthentication invocation failed due to error {type(e).__name__}.") from e
    if isinstance(result, dict) and result.get("error"):
        raise _PreTokenRejected(f"PostAuthentication failed with error {_lambda_error_message(result.get('body'))}.")
    payload = result.get("body") if isinstance(result, dict) else result
    if isinstance(payload, (bytes, bytearray)):
        payload = payload.decode("utf-8", "replace")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            raise _PostAuthenticationInvalid("Unrecognizable lambda output")
    if payload is None:
        raise _PostAuthenticationInvalid("Invalid lambda function output : Invalid JSON")
    if not isinstance(payload, dict):
        raise _PostAuthenticationInvalid("Unrecognizable lambda output")


def _build_auth_result(pool_id: str, client_id: str, user: dict, nonce: str = "",
                        trigger_source: str = "TokenGeneration_Authentication",
                        client_metadata: dict | None = None, origin_jti: str = "",
                        scope: str | None = None, audience: str = "", amr: list | None = None) -> dict:
    if trigger_source in ("TokenGeneration_Authentication", "TokenGeneration_NewPasswordChallenge"):
        _apply_postauth_trigger(pool_id, client_id, user, client_metadata,
                                new_device_used=trigger_source == "TokenGeneration_NewPasswordChallenge")
    if not origin_jti:
        origin_jti = new_uuid()
        user.setdefault("_origin_jtis", []).append(origin_jti)
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    sub = attrs.get("sub", user["Username"])
    username = user.get("Username", "")
    groups = user.get("_groups", [])
    return {
        "AccessToken": _fake_token(sub, pool_id, client_id, "access", username=username,
                                    user_attrs=attrs, groups=groups,
                                    trigger_source=trigger_source,
                                    client_metadata=client_metadata, origin_jti=origin_jti, scope=scope,
                                    audience=audience, amr=amr),
        "IdToken": _fake_token(sub, pool_id, client_id, "id", username=username,
                               user_attrs=attrs, groups=groups, nonce=nonce,
                               trigger_source=trigger_source,
                               client_metadata=client_metadata, origin_jti=origin_jti, scope=scope, amr=amr),
        "RefreshToken": _fake_token(sub, pool_id, client_id, "refresh", origin_jti=origin_jti, scope=scope,
                                    audience=audience, amr=amr),
        "TokenType": "Bearer",
        "ExpiresIn": _token_validity(pool_id, client_id, "access"),
    }


def _password_auth_result(pool: dict, pid: str, cid: str, user: dict, username: str,
                          client_metadata: dict | None = None, data: dict | None = None):
    """What a verified password answers: NEW_PASSWORD_REQUIRED, an MFA challenge or tokens."""
    mfa_challenge = None
    if user.get("UserStatus") != "FORCE_CHANGE_PASSWORD":
        mfa_challenge = _mfa_challenge_for_user(pool, user, pid, username)
    _record_auth_event(pool, user, data or {}, "SignIn", "InProgress" if mfa_challenge else "Pass",
                       (("Password", "Success"),), (mfa_challenge or {}).get("Session"))
    if user.get("UserStatus") == "FORCE_CHANGE_PASSWORD":
        _apply_postauth_trigger(pid, cid, user, client_metadata)
        session = base64.b64encode(secrets.token_bytes(32)).decode()
        return json_response({
            "ChallengeName": "NEW_PASSWORD_REQUIRED",
            "Session": session,
            "ChallengeParameters": {
                "USER_ID_FOR_SRP": username,
                "requiredAttributes": "[]",
                "userAttributes": json.dumps(_attr_list_to_dict(user.get("Attributes", []))),
            },
        })
    if mfa_challenge:
        return json_response(mfa_challenge)
    return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
        pid, cid, user, client_metadata=client_metadata, amr=["pwd"])})


def _no_password_error(user: dict):
    """The refusal of a password sign-in for a user who has none, or None."""
    if user.get("_password"):
        return None
    return error_response_json("InvalidParameterException", "Invalid input given", 400)


def _sign_in_user(pool: dict, username: str | None) -> tuple:
    """_resolve_user for a sign-in: usernames and aliases, but unlike in the directory operations not the sub."""
    user, err = _resolve_user(pool, username)
    if user is not None and user["Username"] != username \
            and _attr_list_to_dict(user.get("Attributes", [])).get("sub") == username:
        return None, error_response_json("UserNotFoundException", "User does not exist.", 400)
    return user, err


def _password_sign_in(pool: dict, pid: str, cid: str, user: dict, username: str, password: str | None, data: dict,
                      client_metadata: dict | None = None):
    """Check a plaintext password and answer as a sign-in with it does."""
    if not user.get("Enabled", True):
        return error_response_json("NotAuthorizedException", "User is disabled.", 400)
    # Answered before the password is looked at, right or wrong; a disabled
    # user is refused as disabled first (measured).
    if user.get("UserStatus") == "UNCONFIRMED":
        return error_response_json("UserNotConfirmedException", "User is not confirmed.", 400)
    refused = _password_signin_refused(user) or _no_password_error(user)
    if refused:
        return refused
    if user["_password"] != password:
        _record_auth_event(pool, user, data, "SignIn", "Fail", (("Password", "Failure"),))
        return error_response_json("NotAuthorizedException", "Incorrect username or password.", 400)
    # Only a correct password learns that a reset is required.
    if user.get("UserStatus") == "RESET_REQUIRED":
        return _password_reset_required()
    return _password_auth_result(pool, pid, cid, user, username, client_metadata, data)


def _srp_a_error(srp_a):
    if not srp_a:
        return error_response_json("InvalidParameterException", "Missing required parameter SRP_A", 400)
    if not _SRP_A_RE.match(srp_a):
        return error_response_json(
            "InvalidParameterException",
            f"1 validation error detected: Value '{srp_a}' at 'sRPA' failed to satisfy constraint: "
            "Member must satisfy regular expression pattern: ^[0-9a-fA-F]+$", 400)
    return None


def _initiate_user_srp_auth(pool: dict, pid: str, cid: str, auth_params: dict):
    """USER_SRP_AUTH for InitiateAuth and AdminInitiateAuth: a real PASSWORD_VERIFIER.

    AWS returns no Session here; the SECRET_BLOCK the client echoes back is the
    handle to the pending challenge, valid for AuthSessionValidity.
    """
    flows = pool["_clients"].get(cid, {}).get("ExplicitAuthFlows") or []
    # An empty or legacy-only ExplicitAuthFlows keeps SRP enabled.
    if any(f.startswith("ALLOW_") for f in flows) and "ALLOW_USER_SRP_AUTH" not in flows:
        return error_response_json("InvalidParameterException",
                                   "USER_SRP_AUTH is not enabled for the client.", 400)
    srp_a = auth_params.get("SRP_A")
    err = _srp_a_error(srp_a)
    if err:
        return err
    username = auth_params.get("USERNAME")
    user = _sign_in_user(pool, username)[0]
    if user is None:
        if not username or not _hides_user_existence(pool, cid):
            return error_response_json("UserNotFoundException", "User does not exist.", 400)
        user_id = username
    else:
        # A client that hides users learns this from the answer to its proof (measured).
        if not user.get("Enabled", True) and not _hides_user_existence(pool, cid):
            return _user_disabled()
        if user.get("UserStatus") == "UNCONFIRMED":
            return error_response_json("UserNotConfirmedException", "User is not confirmed.", 400)
        err = _no_password_error(user)
        if err:
            return err
        user_id = user["Username"]
    _token, params = _start_srp_session(pid, cid, user, user_id, srp_a)
    return json_response({"ChallengeName": "PASSWORD_VERIFIER", "ChallengeParameters": params})


def _start_srp_session(pid: str, cid: str, user: dict | None, user_id: str, srp_a: str) -> tuple:
    """A pending PASSWORD_VERIFIER as (session token, ChallengeParameters); the token is also its SECRET_BLOCK."""
    token, session = _create_challenge_session(pid, cid, user_id)
    session["auth_flow"] = "USER_SRP_AUTH"
    params, session["srp"] = _srp_challenge(pid, user, user_id, srp_a, token)
    return token, params


def _respond_to_password_verifier(data: dict, cid: str):
    """PASSWORD_VERIFIER for RespondToAuthChallenge and its admin variant.

    A CUSTOM_WITH_SRP round arrives with the CUSTOM_AUTH Session and continues
    with DefineAuthChallenge; USER_SRP_AUTH is found by its SECRET_BLOCK.
    """
    responses = data.get("ChallengeResponses") or {}
    err = _srp_response_format_error(responses)
    if err:
        return err
    denied = error_response_json("NotAuthorizedException", "Incorrect username or password.", 400)
    token = data.get("Session")
    session = _get_challenge_session(token)[0] if token else None
    custom = session is not None and session.get("pending_builtin_challenge") == "PASSWORD_VERIFIER"
    if not custom:
        token = responses.get("PASSWORD_CLAIM_SECRET_BLOCK") or ""
        session = _get_challenge_session(token)[0]
        if session is None or "srp" not in session or session.get("pending_builtin_challenge"):
            return denied
    if session["client_id"] != cid:
        return denied
    # USER_AUTH answers with a Session, which a right proof spends. A proof without it does not (measured).
    one_time = bool(data.get("Session")) and not custom
    if one_time and session.get("used"):
        return _session_spent()
    pool = _user_pools.get(session["pool_id"])
    if not pool:
        return error_response_json("ResourceNotFoundException",
                                   f"Pool {session['pool_id']} not found.", 400)
    user = _resolve_user(pool, session["username"])[0]
    # A USER_SRP_AUTH challenge answers any number of proofs until the session expires, as on AWS.
    if user is None or not _srp_proof_valid(session["pool_id"], user, session["srp"], responses):
        if user is not None and not custom:
            _record_auth_event(pool, user, data, "SignIn", "Fail", (("Password", "Failure"),))
        return denied
    if not user.get("Enabled", True):
        return _user_disabled()
    refused = _password_signin_refused(user)
    if refused:
        return refused
    if user.get("UserStatus") == "RESET_REQUIRED":
        return _password_reset_required()
    client_metadata = data.get("ClientMetadata", {})
    if one_time and not _spend_session(session):
        return _session_spent()
    if not custom:
        return _password_auth_result(pool, session["pool_id"], cid, user, user["Username"],
                                     client_metadata, data)
    _append_challenge_to_session(session, "PASSWORD_VERIFIER", True, None, {}, {})
    session["pending_builtin_challenge"] = None
    user_attrs = _attr_list_to_dict(user.get("Attributes", []))
    define_result, err = _invoke_define_auth_challenge_trigger(
        session["pool_id"], session["client_id"], session["username"],
        user_attrs, session, client_metadata
    )
    if err:
        return err
    return _continue_custom_auth_after_define(
        token, session, user, user_attrs, client_metadata, define_result
    )


# ---------------------------------------------------------------------------
# USER_AUTH (choice-based sign-in)
# ---------------------------------------------------------------------------

_PREFERRED_CHALLENGES = ("PASSWORD", "PASSWORD_SRP", "SMS_OTP", "EMAIL_OTP", "WEB_AUTHN")


def _missing_parameter(name: str):
    return error_response_json("InvalidParameterException", f"Missing required parameter {name}", 400)


def _available_challenges(pool: dict, user: dict | None) -> list:
    """The first factors USER_AUTH offers this user; None is an unknown user of a client that hides them.

    The pool's AllowedFirstAuthFactors decide; an unknown user of a pool with EMAIL_OTP is offered only that
    (eu-north-1 capture).
    """
    factors = _available_first_auth_factors(pool)
    # A user who turned on MFA needs the password. A passkey only stands in for MFA the pool requires (measured).
    owes_mfa = user is not None and _user_owes_mfa(pool, user)
    passkey = "WEB_AUTHN" in _first_auth_factors(pool.get("Policies")) and _relying_party_id(pool) and (
        user is None or _usable_passkeys(pool, user)) and (not owes_mfa or _passkey_replaces_mfa(pool))
    if user is None and "EMAIL_OTP" in factors:
        return ["EMAIL_OTP"]
    available = ["PASSWORD_SRP", "PASSWORD"] if user is None or user.get("_password") else []
    if user and not owes_mfa and "EMAIL_OTP" in factors and _attr_list_to_dict(user.get("Attributes", [])).get("email"):
        available.append("EMAIL_OTP")
    return [*available, *(["WEB_AUTHN"] if passkey else [])]


def _user_owes_mfa(pool: dict, user: dict) -> bool:
    """Whether the pool requires MFA or the user turned it on, by TOTP or SMS."""
    mfa = pool.get("MfaConfiguration", "OFF")
    return mfa == "ON" or (mfa == "OPTIONAL" and (
        bool(user.get("_mfa_enabled"))
        or bool(user.get("_totp_secret") and user.get("_totp_hosted"))))


def _passkey_replaces_mfa(pool: dict) -> bool:
    return pool.get("MfaConfiguration") == "ON" and _webauthn_is_multi_factor(pool.get("WebAuthnConfiguration"))


def _initiate_user_auth(pool: dict, pid: str, cid: str, data: dict):
    """USER_AUTH for InitiateAuth and AdminInitiateAuth."""
    if "ALLOW_USER_AUTH" not in (pool["_clients"][cid].get("ExplicitAuthFlows") or []):
        return error_response_json("InvalidParameterException", "USER_AUTH flow not enabled for this client", 400)
    params = data.get("AuthParameters") or {}
    if not params:
        return _missing_parameter("auth parameters.")
    username = params.get("USERNAME")
    if not username:
        return _missing_parameter("USERNAME")
    preferred = params.get("PREFERRED_CHALLENGE")
    if preferred and preferred not in _PREFERRED_CHALLENGES:
        return error_response_json(
            "InvalidParameterException", "The preferred challenge must be one of the supported challenges. "
            f"[{', '.join(_PREFERRED_CHALLENGES)}]", 400)
    user, err = _sign_in_user(pool, username)
    hides = _hides_user_existence(pool, cid)
    if err and not hides:
        return err
    disabled = user is not None and not user.get("Enabled", True)
    if disabled and not hides:
        return _user_disabled()
    # A client that hides users offers the choice first, and refuses only a password (AWS capture).
    if user and not disabled and user.get("UserStatus") == "UNCONFIRMED" and (not hides or preferred == "PASSWORD"):
        return error_response_json("UserNotConfirmedException", "User is not confirmed.", 400)

    # A client that hides users is told of a disabled one by the first factor's answer (measured).
    available = _available_challenges(pool, user)
    if not available:
        return error_response_json("InvalidParameterException", "Invalid input given", 400)
    # A single factor starts without being chosen.
    if "WEB_AUTHN" in available and (preferred == "WEB_AUTHN" or (not preferred and len(available) == 1)):
        return _start_passkey_challenge(pool, pid, cid, user, username, data, AvailableChallenges=available)
    # So does a lone EMAIL_OTP, unless another challenge was preferred (eu-north-1 capture).
    if "EMAIL_OTP" in available and (preferred == "EMAIL_OTP" or (not preferred and len(available) == 1)):
        return _start_email_otp(pool, pid, cid, user, username, data, AvailableChallenges=available)
    if preferred in available:
        return _continue_user_auth(pool, pid, cid, user, username, preferred, params, data)
    token, _session = _user_auth_session(pid, cid, user, username)
    _follow_user_auth(pool, user, data, token)
    return json_response({"ChallengeName": "SELECT_CHALLENGE", "Session": token, "ChallengeParameters": {},
                          "AvailableChallenges": available})


def _user_disabled():
    return error_response_json("NotAuthorizedException", "User is disabled.", 400)


def _session_spent():
    return error_response_json(
        "NotAuthorizedException", "Invalid session for the user, session can only be used once.", 400)


def _spend_session(session: dict) -> bool:
    """Use a one-time session up. False when another request, on another thread, got there first."""
    mine = new_uuid()
    return session.setdefault("used", mine) == mine


def _user_auth_session(pid: str, cid: str, user: dict | None, username: str) -> tuple:
    token, session = _create_challenge_session(pid, cid, user["Username"] if user else username)
    session["auth_flow"] = "USER_AUTH"
    session["simulated"] = user is None
    return token, session


def _follow_user_auth(pool: dict, user: dict | None, data: dict, token: str) -> None:
    """Keep one auth event for a USER_AUTH sign-in: open since it started, and carried along to each new session."""
    if user is not None:
        _record_auth_event(pool, user, data, "SignIn", "InProgress", session=token)


def _start_email_otp(pool: dict, pid: str, cid: str, user: dict | None, username: str, data: dict, **extra):
    """Mail an EMAIL_OTP sign-in code and answer its challenge. An unknown user gets a made-up destination, and a
    disabled one of a client that hides users the same answer without a mail."""
    token, session = _user_auth_session(pid, cid, user, username)
    _follow_user_auth(pool, user, data, token)
    session["challenge"] = "EMAIL_OTP"
    attrs = _attr_list_to_dict(user.get("Attributes", [])) if user else {}
    if attrs.get("email"):
        session["otp_code"] = _EMAIL_OTP_CODE
        if user.get("Enabled", True):
            _send_email_otp(pool, user["Username"], attrs, _EMAIL_OTP_CODE, sender={
                "trigger": "Authentication", "user_name": user["Username"], "user_status": user.get("UserStatus"),
                "client_id": cid})
        destination = _masked_destination(attrs["email"])
    else:
        destination = f"{username[:1]}***@{secrets.choice(string.ascii_lowercase)}***"
    return json_response({
        "ChallengeName": "EMAIL_OTP", "Session": token,
        "ChallengeParameters": {"CODE_DELIVERY_DELIVERY_MEDIUM": "EMAIL", "CODE_DELIVERY_DESTINATION": destination},
        **extra})


def _respond_to_email_otp(pool: dict, pid: str, cid: str, data: dict):
    """EMAIL_OTP of a USER_AUTH sign-in: the mailed code signs the user in."""
    session, user, err = _open_user_auth_session(pool, cid, data)
    if err:
        return err
    if session.get("challenge") != "EMAIL_OTP":
        return error_response_json("CodeMismatchException", "Invalid code/session provided", 400)
    code = data["ChallengeResponses"].get("EMAIL_OTP_CODE")
    if not code:
        return _missing_parameter("EMAIL_OTP_CODE")
    if user is None or not hmac.compare_digest(str(code), session.get("otp_code", "")):
        if user is not None:
            _record_auth_event(pool, user, data, "SignIn", "Fail", (("OneTimeCode", "Failure"),))
        return error_response_json("CodeMismatchException", "Invalid code or auth state for the user.", 400)
    if not _spend_session(session):
        return _session_spent()
    if not user.get("Enabled", True):
        return _user_disabled()
    _record_auth_event(pool, user, data, "SignIn", "Pass", (("OneTimeCode", "Success"),))
    return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
        pid, cid, user, client_metadata=data.get("ClientMetadata"))})


def _continue_user_auth(pool: dict, pid: str, cid: str, user: dict | None, username: str, challenge: str,
                        params: dict, data: dict, client_metadata: dict | None = None):
    """Go on with the chosen first factor, whose parameters came along with the choice."""
    if challenge == "EMAIL_OTP":
        return _start_email_otp(pool, pid, cid, user, username, data)
    if challenge == "PASSWORD_SRP":
        err = _srp_a_error(params.get("SRP_A"))
        if err:
            return err
        token, srp_params = _start_srp_session(pid, cid, user, user["Username"] if user else username, params["SRP_A"])
        _follow_user_auth(pool, user, data, token)
        return json_response({"ChallengeName": "PASSWORD_VERIFIER", "Session": token,
                              "ChallengeParameters": srp_params})
    if not params.get("PASSWORD"):
        return _missing_parameter("PASSWORD")
    if user is None:
        return error_response_json("NotAuthorizedException", "Incorrect username or password.", 400)
    return _password_sign_in(pool, pid, cid, user, user["Username"], params["PASSWORD"], data, client_metadata)


def _open_user_auth_session(pool: dict, cid: str, data: dict) -> tuple:
    """The USER_AUTH session a challenge response names, as (session, user, error).

    The user is None in a session simulated for an unknown user.
    """
    responses = data.get("ChallengeResponses") or {}
    if not responses.get("USERNAME"):
        return None, None, _missing_parameter("USERNAME")
    token = data.get("Session")
    if not token:
        return None, None, _missing_parameter("Session")
    session, session_error = _get_challenge_session(token)
    if session_error and "expired" in session_error:
        return None, None, error_response_json(
            "NotAuthorizedException", "Invalid session for the user, session is expired.", 400)
    if session is None or session.get("auth_flow") != "USER_AUTH":
        return None, None, error_response_json("CodeMismatchException", "Invalid code/session provided", 400)
    if session.get("used"):
        return None, None, _session_spent()
    mismatch = error_response_json("CodeMismatchException", "Invalid code or auth state for the user.", 400)
    if session["client_id"] != cid:
        return None, None, mismatch
    if session["simulated"]:
        return (session, None, None) if responses["USERNAME"] == session["username"] else (None, None, mismatch)
    named, err = _sign_in_user(pool, responses["USERNAME"])
    if named is None and _resolve_user(pool, responses["USERNAME"])[0] is not None:  # the sub
        return None, None, _hidden_user_error(pool, cid, err)
    hides = _hides_user_existence(pool, cid)
    passkey = data.get("ChallengeName") == "WEB_AUTHN"
    if named is None and passkey:
        return None, None, _passkey_failed() if hides else err
    if named is None or named["Username"] != session["username"]:
        return None, None, mismatch
    if not named.get("Enabled", True) and not hides:
        return None, None, _user_disabled()
    if not named.get("Enabled", True) and passkey:
        return None, None, error_response_json(
            "NotAuthorizedException", "Disabled user cannot authenticate with WebAuthn.", 400)
    return session, named, None


def _respond_to_select_challenge(pool: dict, pid: str, cid: str, data: dict):
    """SELECT_CHALLENGE for RespondToAuthChallenge and its admin variant."""
    session, user, err = _open_user_auth_session(pool, cid, data)
    if err:
        return err
    if session.get("challenge"):
        return error_response_json("CodeMismatchException", "Invalid code/session provided", 400)
    responses = data["ChallengeResponses"]
    answer = responses.get("ANSWER")
    if not answer:
        return _missing_parameter("ANSWER")
    if answer not in _available_challenges(pool, user):
        needs_password = answer in ("EMAIL_OTP", "WEB_AUTHN") and user is not None and _user_owes_mfa(pool, user)
        return error_response_json("InvalidParameterException", "Password Challenge is Required to SignIn."
                                   if needs_password else "The selected challenge is not available.", 400)
    # An accepted choice uses the session up, even when the password that came with it is wrong or missing (measured).
    if not _spend_session(session):
        return _session_spent()
    if answer == "WEB_AUTHN":
        return _start_passkey_challenge(pool, pid, cid, user, session["username"], data)
    return _continue_user_auth(pool, pid, cid, user, session["username"], answer, responses, data,
                               data.get("ClientMetadata"))


_PASSKEY_SIGN_IN_ERRORS = {
    "type": ("InvalidParameterException", "Client data type should be 'get' on authentication"),
    "challenge": ("InvalidParameterException", "Challenge does not match"),
    "origin": ("NotAuthorizedException", "Origin is not allowed"),
    "cross_origin": ("NotAuthorizedException", "Cross origin is not supported"),
    "rp_id": ("NotAuthorizedException", "RpId is not valid"),
    "presence": ("NotAuthorizedException", "User should be present"),
    "verification": ("NotAuthorizedException", "User should be verified"),
    "signature": ("NotAuthorizedException", "Invalid credential"),
    "counter": ("NotAuthorizedException", "Invalid credential"),
    "unknown": ("NotAuthorizedException", "Credential does not exist"),
    "malformed": ("InvalidParameterException", "Credential data is not valid."),
    "content": ("InvalidParameterException", "Credential data is not valid"),
}


def _passkey_failed():
    return error_response_json("NotAuthorizedException", "Failed to authenticate Passkey.", 400)


def _start_passkey_challenge(pool: dict, pid: str, cid: str, user: dict | None, username: str, data: dict, **extra):
    """Answer WEB_AUTHN with the options for navigator.credentials.get().

    AWS pads the list of some users with made-up credential IDs. Here only an unknown user gets one.
    """
    token, session = _user_auth_session(pid, cid, user, username)
    _follow_user_auth(pool, user, data, token)
    challenge = session["passkey_challenge"] = _b64url(secrets.token_bytes(16))
    if user is None:
        made_up = _b64url(hashlib.sha256(f"{pid}:{username}".encode()).digest()[:20])
        allowed = [{"type": "public-key", "id": made_up, "transports": ["hybrid", "internal"]}]
    else:
        allowed = [{"type": "public-key", "id": c["CredentialId"], "transports": c["AuthenticatorTransports"]}
                   for c in _usable_passkeys(pool, user)]
    options = {
        "challenge": challenge,
        "timeout": int((session["expires_at"] - session["created_at"]) * 1000),
        "rpId": _relying_party_id(pool),
        "allowCredentials": allowed,
        "userVerification": _sign_in_user_verification(pool),
    }
    return json_response({"ChallengeName": "WEB_AUTHN", "Session": token, "ChallengeParameters": {
        "CREDENTIAL_REQUEST_OPTIONS": json.dumps(options, separators=(",", ":"))}, **extra})


def _sign_in_user_verification(pool: dict) -> str:
    return "required" if _passkey_replaces_mfa(pool) else _user_verification(pool)


def _respond_to_passkey_challenge(pool: dict, pid: str, cid: str, data: dict):
    """WEB_AUTHN for RespondToAuthChallenge and its admin variant. A refused passkey leaves the session open."""
    session, user, err = _open_user_auth_session(pool, cid, data)
    if err:
        return err
    if not session.get("passkey_challenge"):
        return error_response_json("NotAuthorizedException", "Invalid session for the user", 400)
    text = data["ChallengeResponses"].get("CREDENTIAL")
    if not text:
        return _missing_parameter("CREDENTIAL")
    if user is None:
        return _passkey_failed()
    err = _passkey_library_error()
    if err:
        return err
    try:
        try:
            credential = json.loads(text)
        except (TypeError, ValueError) as e:
            raise _PasskeyError("malformed") from e
        handle = _passkey_response(credential).get("userHandle")
        passkey_id = _b64url(_unb64url(credential.get("rawId")))
        if not isinstance(handle, (str, type(None))):
            raise _PasskeyError("malformed")
        passkey = next((c for c in _usable_passkeys(pool, user) if c["CredentialId"] == passkey_id), None)
        if passkey is None or handle not in (None, _passkey_user_handle(user)):
            raise _PasskeyError("unknown")
        with _passkeys_lock(pool):
            if session.get("used"):
                return _session_spent()
            passkey["_sign_count"] = _verify_passkey_assertion(
                credential, passkey["RelyingPartyId"], session["passkey_challenge"],
                _sign_in_user_verification(pool) == "required",
                base64.b64decode(passkey["_public_key"]), passkey["_sign_count"])
            if not _spend_session(session):
                return _session_spent()
    except _PasskeyError as e:
        _record_auth_event(pool, user, data, "SignIn", "Fail", (("WebAuthn", "Failure"),))
        return error_response_json(*_PASSKEY_SIGN_IN_ERRORS[e.reason], 400)
    _record_auth_event(pool, user, data, "SignIn", "Pass", (("WebAuthn", "Success"),))
    return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
        pid, cid, user, client_metadata=data.get("ClientMetadata"), amr=["swk"])})


def _admin_initiate_auth(data):
    pid = data.get("UserPoolId")
    cid = data.get("ClientId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    if cid not in pool["_clients"]:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    auth_flow = data.get("AuthFlow", "")
    auth_params = data.get("AuthParameters", {})

    if auth_flow in ("ADMIN_USER_PASSWORD_AUTH", "ADMIN_NO_SRP_AUTH"):
        username = auth_params.get("USERNAME")
        password = auth_params.get("PASSWORD")
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        return _password_sign_in(pool, pid, cid, user, username, password, data)

    if auth_flow == "USER_SRP_AUTH":
        return _initiate_user_srp_auth(pool, pid, cid, auth_params)

    if auth_flow == "USER_AUTH":
        return _initiate_user_auth(pool, pid, cid, data)

    if auth_flow in ("REFRESH_TOKEN_AUTH", "REFRESH_TOKEN"):
        if _rotation_grace(pool, cid) is not None:
            return _rotation_unsupported()
        refresh_token = auth_params.get("REFRESH_TOKEN", "")
        result, err = _refresh_auth_result(pool, pid, cid, refresh_token)
        if err:
            return err
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": result})

    if auth_flow == "CUSTOM_AUTH":
        # Validate ExplicitAuthFlows
        client = pool["_clients"].get(cid, {})
        flows = client.get("ExplicitAuthFlows", [])
        if any(f.startswith("ALLOW_") for f in flows) and "ALLOW_CUSTOM_AUTH" not in flows:
            return error_response_json("InvalidParameterException",
                    "CUSTOM_AUTH is not enabled for the client.", 400)

        # Get username
        username = auth_params.get("USERNAME")
        if not username:
            return error_response_json("InvalidParameterException",
                    "USERNAME is required.", 400)

        # Validate user
        user, err = _resolve_user(pool, username)
        if err:
            return err
        if not user.get("Enabled", True):
            return error_response_json("NotAuthorizedException",
                    "User is disabled.", 400)

        # Extract ClientMetadata (top-level field, NOT inside AuthParameters)
        client_metadata = data.get("ClientMetadata", {})

        # Build user_attrs dict
        user_attrs = _attr_list_to_dict(user.get("Attributes", []))

        # Create session
        token, session = _create_challenge_session(pid, cid, username)

        # AWS CUSTOM_WITH_SRP: client sends SRP_A on InitiateAuth; Cognito records
        # SRP_A success before DefineAuthChallenge so DefineAuth can return
        # PASSWORD_VERIFIER (built-in), then later CUSTOM_CHALLENGE for MFA.
        if auth_params.get("SRP_A") or auth_params.get("CHALLENGE_NAME") == "SRP_A":
            _append_challenge_to_session(session, "SRP_A", True, None, {}, {})
            session["srp_a"] = auth_params.get("SRP_A") or ""

        # Invoke DefineAuthChallenge first
        define_result, err = _invoke_define_auth_challenge_trigger(
            pid, cid, username, user_attrs, session, client_metadata
        )
        if err:
            del _challenge_sessions[token]
            return err

        return _continue_custom_auth_after_define(
            token, session, user, user_attrs, client_metadata, define_result
        )

    return error_response_json("InvalidParameterException", f"Unsupported AuthFlow: {auth_flow}", 400)


def _software_token_code_refused(user, responses):
    """A SOFTWARE_TOKEN_MFA code that does not match; a user who never enrolled TOTP has no code that does."""
    totp_secret = user.get("_totp_secret")
    if not totp_secret:
        return "SOFTWARE_TOKEN_MFA" not in (user.get("_mfa_enabled") or [])
    return not _totp_matches(totp_secret, responses.get("SOFTWARE_TOKEN_MFA_CODE", ""))


def _mfa_setup_response(pool, pid, cid, data, responses):
    """MFA_SETUP answered with VerifySoftwareToken's session: AWS then asks for a SOFTWARE_TOKEN_MFA code. A user
    who has not enrolled yet gets MFA_SETUP again."""
    _mfa_setup_users.pop(responses.get("SESSION") or data.get("Session") or "", None)
    user, _err = _resolve_user(pool, responses.get("USERNAME"))
    if _err:
        return _hidden_user_error(pool, cid, _err)
    challenge = _mfa_challenge_for_user(pool, user, pid, user["Username"])
    if challenge is None:
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            pid, cid, user, client_metadata=data.get("ClientMetadata", {}))})
    return json_response(challenge)


def _admin_respond_to_auth_challenge(data):
    pid = data.get("UserPoolId")
    cid = data.get("ClientId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    if cid not in pool["_clients"]:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    challenge_name = data.get("ChallengeName", "")
    responses = data.get("ChallengeResponses", {})

    if challenge_name == "CUSTOM_CHALLENGE":
        # Extract parameters
        token = data.get("Session")
        challenge_answer = responses.get("ANSWER", "")
        client_metadata = data.get("ClientMetadata", {})

        # Validate session; one awaiting a password proof is not a custom challenge.
        session, err = _get_challenge_session(token)
        if not err and session.get("auth_flow") == "USER_AUTH":  # AWS capture
            return error_response_json("NotAuthorizedException", "Invalid session for the user.", 400)
        if not err and _awaits_password_proof(session):
            err = "InvalidParameterException: Session does not exist"
        if err:
            # Parse the error from the helper
            if "Session does not exist" in err:
                return error_response_json("InvalidParameterException",
                        "Session does not exist", 400)
            elif "expired" in err.lower():
                return error_response_json("NotAuthorizedException",
                        "Session has expired", 400)
            return error_response_json("InvalidParameterException", err, 400)

        # Re-resolve pool and user
        pool = _user_pools.get(session["pool_id"])
        if not pool:
            return error_response_json("ResourceNotFoundException",
                    f"Pool {session['pool_id']} not found.", 400)
        
        user, err = _resolve_user(pool, session["username"])
        if err:
            del _challenge_sessions[token]
            return err

        user_attrs = _attr_list_to_dict(user.get("Attributes", []))

        # Invoke VerifyAuthChallenge
        verify_result, err = _invoke_verify_auth_challenge_trigger(
            session["pool_id"], session["client_id"], session["username"],
            user_attrs, session, challenge_answer, client_metadata
        )
        if err:
            return err

        # Determine answer_correct
        if verify_result is not None:
            answer_correct = bool((verify_result.get("response", {}) or {}).get("answerCorrect", False))
        else:
            # No Lambda configured — auto-fail (caller must provide answer)
            answer_correct = False

        # Record the verify result on the pending round — AWS keeps ONE merged
        # ChallengeResult per round (metadata + result), not two split entries.
        _update_pending_challenge_result(session, answer_correct)

        # Invoke DefineAuthChallenge (evaluates full session history)
        define_result, err = _invoke_define_auth_challenge_trigger(
            session["pool_id"], session["client_id"], session["username"],
            user_attrs, session, client_metadata
        )
        if err:
            return err

        return _continue_custom_auth_after_define(
            token, session, user, user_attrs, client_metadata, define_result
        )

    if challenge_name == "PASSWORD_VERIFIER":
        return _respond_to_password_verifier(data, cid)

    if challenge_name == "SELECT_CHALLENGE":
        return _respond_to_select_challenge(pool, pid, cid, data)

    if challenge_name == "EMAIL_OTP":
        return _respond_to_email_otp(pool, pid, cid, data)

    if challenge_name == "WEB_AUTHN":
        return _respond_to_passkey_challenge(pool, pid, cid, data)

    if challenge_name == "NEW_PASSWORD_REQUIRED":
        username = responses.get("USERNAME")
        new_password = responses.get("NEW_PASSWORD")
        client_metadata = data.get("ClientMetadata", {})
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        refused = _password_signin_refused(user)
        if refused:
            return refused
        if new_password:
            user["_password"] = new_password
        user["UserStatus"] = "CONFIRMED"
        user["UserLastModifiedDate"] = _now_epoch()
        _record_auth_event(pool, user, data, "PasswordChange", "Pass")
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            pid, cid, user, trigger_source="TokenGeneration_NewPasswordChallenge",
            client_metadata=client_metadata, amr=["pwd"])})

    if challenge_name == "SMS_MFA":
        username = responses.get("USERNAME")
        client_metadata = data.get("ClientMetadata", {})
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            pid, cid, user, client_metadata=client_metadata)})

    if challenge_name == "SOFTWARE_TOKEN_MFA":
        username = responses.get("USERNAME")
        client_metadata = data.get("ClientMetadata", {})
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        # The code is checked against the secret VerifySoftwareToken enrolled.
        # A user enrolled before secrets were stored has nothing to check
        # against; that legacy state keeps the old accept-any behaviour until
        # re-enrolment.
        if _software_token_code_refused(user, responses):
            _finish_auth_event(user, data.get("Session"), "Mfa", False)
            return error_response_json(
                "CodeMismatchException", "Invalid code received for user", 400)
        _finish_auth_event(user, data.get("Session"), "Mfa", True)
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            pid, cid, user, client_metadata=client_metadata, amr=["mfa", "otp", "pwd"])})

    if challenge_name == "MFA_SETUP":
        return _mfa_setup_response(pool, pid, cid, data, responses)

    return error_response_json("InvalidParameterException", f"Unsupported challenge: {challenge_name}", 400)


def _pool_for_client(cid):
    """Return (pool, pool_id) for the client id, or (None, None)."""
    for p_id, p in _user_pools.items():
        if cid in p["_clients"]:
            return p, p_id
    return None, None


def _rotation_grace(pool, cid):
    """The retry grace period of a client that rotates refresh tokens, else None."""
    rotation = _app_client(pool, cid).get("RefreshTokenRotation") or {}
    return int(rotation.get("RetryGracePeriodSeconds", 0)) if rotation.get("Feature") == "ENABLED" else None


def _next_refresh_token(pid, cid, grace, refresh_token, claims):
    """A rotating client's next refresh token, or None for a reused one.

    Only the newest token of a sign-in's family refreshes. The token it
    replaced may be retried for ``grace`` seconds after it was first used,
    each retry minting a newer token in turn; any other reuse is refused
    without revoking the family. A new token keeps the family's original
    expiry: rotation never extends a session, as on AWS.
    """
    origin = claims.get("origin_jti") or refresh_token
    minted = _fake_token(claims.get("sub", ""), pid, cid, "refresh",
                         origin_jti=claims.get("origin_jti", ""), scope=claims.get("scope"),
                         expires_at=claims.get("exp"), audience=claims.get("aud", ""), amr=claims.get("amr"))
    with _refresh_token_families_lock:
        family = _refresh_token_families.setdefault(
            origin, {"latest": refresh_token, "rotated": None, "rotated_at": 0})
        now = _now_epoch()
        if refresh_token == family["latest"]:
            family["rotated"], family["rotated_at"] = refresh_token, now
        elif refresh_token != family["rotated"] or now - family["rotated_at"] >= grace:
            return None
        family["latest"] = minted
    return minted


def _rotated_out(refresh_token, origin):
    """A token a newer one replaced while its client rotated, which stays refused once rotation is off."""
    family = _refresh_token_families.get(origin or refresh_token)
    return bool(family) and refresh_token != family["latest"]


def _rotation_unsupported():
    return error_response_json("UnsupportedOperationException", "This API does not support refresh token rotation", 400)


def _refresh_token_reused():
    return error_response_json("RefreshTokenReuseException", "Refresh token reuse detected", 400)


def _refresh_auth_user(pool, pid, cid, refresh_token):
    """Resolve a refresh-token owner without issuing tokens or invoking triggers."""
    if not refresh_token:
        return None, error_response_json("NotAuthorizedException", "Refresh token is missing.", 400)
    try:
        claims = _decode_id_token_unverified(refresh_token)
    except (ValueError, AttributeError):
        claims = None
    if (not isinstance(claims, dict) or claims.get("token_use") != "refresh"
            or str(claims.get("iss", "")).rsplit("/", 1)[-1] != pid):
        return None, error_response_json("NotAuthorizedException", "Invalid Refresh Token", 400)
    from ministack.app import AUTH
    if AUTH and _RSA_PRIVATE_KEY is not None and not _signature_valid(refresh_token):
        return None, error_response_json("NotAuthorizedException", "Invalid Refresh Token", 400)
    if claims.get("client_id") != cid:
        different = "Invalid Refresh Token" if _is_metadata_url(claims.get("client_id")) else "Refresh Token has different Client"
        return None, error_response_json("NotAuthorizedException", different, 400)
    exp = claims.get("exp")
    if isinstance(exp, (int, float)) and time.time() >= exp:
        return None, error_response_json("NotAuthorizedException", "Refresh Token has expired", 400)
    user = _user_from_token(refresh_token, pool)
    if not user:
        return None, error_response_json("NotAuthorizedException",
                                         "The user has been deleted for the associated refresh token", 400)
    if AUTH and not user.get("Enabled", True):
        return None, error_response_json("NotAuthorizedException", "User is disabled.", 400)
    origin = claims.get("origin_jti")
    if _rotation_grace(pool, cid) is not None:
        # Revoking any token of a rotating family revokes it all, and AWS names no reason;
        # a global sign-out still answers "has been revoked".
        if refresh_token in _revoked_tokens or (origin in _revoked_tokens and origin not in _signed_out_tokens):
            return None, error_response_json("NotAuthorizedException", "", 400)
        if origin in _signed_out_tokens or _refresh_token_revoked(refresh_token, user):
            return None, error_response_json("NotAuthorizedException", "Refresh Token has been revoked", 400)
    elif (_refresh_token_revoked(refresh_token, user) or (AUTH and isinstance(origin, str) and origin in _revoked_tokens)
          or _rotated_out(refresh_token, origin)):
        return None, error_response_json("NotAuthorizedException",
                                         "Refresh Token has been revoked", 400)
    return user, None


def _refresh_auth_result(pool, pid, cid, refresh_token, reused=_refresh_token_reused):
    """Shared REFRESH_TOKEN_AUTH core. Returns (auth_result_dict, error_response);
    exactly one is non-None. Used by InitiateAuth's REFRESH_TOKEN_AUTH branch and
    by GetTokensFromRefreshToken so both mint tokens identically. A rotating
    client gets a new refresh token too, and ``reused()`` for a reused one."""
    user, err = _refresh_auth_user(pool, pid, cid, refresh_token)
    if err:
        return None, err
    claims = _token_claims(refresh_token)
    result = _build_auth_result(pid, cid, user, trigger_source="TokenGeneration_RefreshTokens",
                                origin_jti=claims.get("origin_jti", ""),
                                scope=claims.get("scope"), audience=claims.get("aud", ""), amr=claims.get("amr"))
    grace = _rotation_grace(pool, cid)
    rotated = None
    if grace is not None:
        # Rotated only once the tokens exist, so a failing PreTokenGeneration trigger leaves the family as it was.
        rotated = _next_refresh_token(pid, cid, grace, refresh_token, claims)
        if rotated is None:
            return None, reused()
    if rotated:
        result["RefreshToken"] = rotated
    else:
        result.pop("RefreshToken", None)  # AWS doesn't return a new refresh token here
    return result, None


def _get_tokens_from_refresh_token(data):
    """GetTokensFromRefreshToken — the only session-refresh path aws-amplify
    v6.15+ uses (added by AWS in 2025 alongside refresh token rotation). Accepts
    a top-level ``RefreshToken``/``ClientId`` and reuses the REFRESH_TOKEN_AUTH
    core, returning the same ``AuthenticationResult`` shape: with a new
    RefreshToken for a client that rotates them, and without one otherwise."""
    cid = data.get("ClientId")
    refresh_token = data.get("RefreshToken")
    if not cid:
        return error_response_json("InvalidParameterException",
                                   "Missing required parameter ClientId", 400)
    if not refresh_token:
        return error_response_json("InvalidParameterException",
                                   "Missing required parameter RefreshToken", 400)
    pool, pid = _pool_for_client(cid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)
    from ministack.app import AUTH
    secret = pool["_clients"][cid].get("ClientSecret")
    if AUTH and secret:
        # The token is checked before the secret.
        _user, err = _refresh_auth_user(pool, pid, cid, refresh_token)
        if err:
            return err
    if AUTH and secret and not data.get("ClientSecret"):
        return error_response_json("NotAuthorizedException",
                                   f"Client {cid} is configured for secret but secret was not received", 400)
    if AUTH and secret and data.get("ClientSecret") not in _client_secret_values(pool["_clients"][cid]):
        return error_response_json("NotAuthorizedException", f"Unable to verify secret hash for client {cid}", 400)
    result, err = _refresh_auth_result(pool, pid, cid, refresh_token)
    if err:
        return err
    return json_response({"AuthenticationResult": result})


def _initiate_auth(data):
    """Public InitiateAuth — same logic as AdminInitiateAuth but no UserPoolId required."""
    cid = data.get("ClientId")
    auth_flow = data.get("AuthFlow", "")
    auth_params = data.get("AuthParameters", {})

    # Find pool by client id
    pool = None
    pid = None
    for p_id, p in _user_pools.items():
        if cid in p["_clients"]:
            pool = p
            pid = p_id
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    if auth_flow in ("USER_PASSWORD_AUTH",):
        username = auth_params.get("USERNAME")
        password = auth_params.get("PASSWORD")
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        return _password_sign_in(pool, pid, cid, user, username, password, data)

    if auth_flow in ("REFRESH_TOKEN_AUTH", "REFRESH_TOKEN"):
        if _rotation_grace(pool, cid) is not None:
            return _rotation_unsupported()
        result, err = _refresh_auth_result(pool, pid, cid, auth_params.get("REFRESH_TOKEN", ""))
        if err:
            return err
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": result})

    if auth_flow == "USER_SRP_AUTH":
        return _initiate_user_srp_auth(pool, pid, cid, auth_params)

    if auth_flow == "USER_AUTH":
        return _initiate_user_auth(pool, pid, cid, data)

    if auth_flow == "CUSTOM_AUTH":
        # Validate ExplicitAuthFlows
        client = pool["_clients"].get(cid, {})
        flows = client.get("ExplicitAuthFlows", [])
        if any(f.startswith("ALLOW_") for f in flows) and "ALLOW_CUSTOM_AUTH" not in flows:
            return error_response_json("InvalidParameterException",
                    "CUSTOM_AUTH is not enabled for the client.", 400)

        # Get username
        username = auth_params.get("USERNAME")
        if not username:
            return error_response_json("InvalidParameterException",
                    "USERNAME is required.", 400)

        # Validate user
        user, err = _resolve_user(pool, username)
        if err:
            return err
        if not user.get("Enabled", True):
            return error_response_json("NotAuthorizedException",
                    "User is disabled.", 400)

        # Extract ClientMetadata (top-level field, NOT inside AuthParameters)
        client_metadata = data.get("ClientMetadata", {})

        # Build user_attrs dict
        user_attrs = _attr_list_to_dict(user.get("Attributes", []))

        # Create session
        token, session = _create_challenge_session(pid, cid, username)

        # AWS CUSTOM_WITH_SRP: client sends SRP_A on InitiateAuth; Cognito records
        # SRP_A success before DefineAuthChallenge so DefineAuth can return
        # PASSWORD_VERIFIER (built-in), then later CUSTOM_CHALLENGE for MFA.
        if auth_params.get("SRP_A") or auth_params.get("CHALLENGE_NAME") == "SRP_A":
            _append_challenge_to_session(session, "SRP_A", True, None, {}, {})
            session["srp_a"] = auth_params.get("SRP_A") or ""

        # Invoke DefineAuthChallenge first
        define_result, err = _invoke_define_auth_challenge_trigger(
            pid, cid, username, user_attrs, session, client_metadata
        )
        if err:
            del _challenge_sessions[token]
            return err

        return _continue_custom_auth_after_define(
            token, session, user, user_attrs, client_metadata, define_result
        )

    return error_response_json("InvalidParameterException", f"Unsupported AuthFlow: {auth_flow}", 400)


def _respond_to_auth_challenge(data):
    cid = data.get("ClientId")
    challenge_name = data.get("ChallengeName", "")
    responses = data.get("ChallengeResponses", {})

    pool = None
    pid = None
    for p_id, p in _user_pools.items():
        if cid in p["_clients"]:
            pool = p
            pid = p_id
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    if challenge_name == "CUSTOM_CHALLENGE":
        # Extract parameters
        token = data.get("Session")
        challenge_answer = responses.get("ANSWER", "")
        client_metadata = data.get("ClientMetadata", {})

        # Validate session; one awaiting a password proof is not a custom challenge.
        session, err = _get_challenge_session(token)
        if not err and session.get("auth_flow") == "USER_AUTH":  # AWS capture
            return error_response_json("NotAuthorizedException", "Invalid session for the user.", 400)
        if not err and _awaits_password_proof(session):
            err = "InvalidParameterException: Session does not exist"
        if err:
            # Parse the error from the helper
            if "Session does not exist" in err:
                return error_response_json("InvalidParameterException",
                        "Session does not exist", 400)
            elif "expired" in err.lower():
                return error_response_json("NotAuthorizedException",
                        "Session has expired", 400)
            return error_response_json("InvalidParameterException", err, 400)

        # Re-resolve pool and user
        pool = _user_pools.get(session["pool_id"])
        if not pool:
            return error_response_json("ResourceNotFoundException",
                    f"Pool {session['pool_id']} not found.", 400)
        
        user, err = _resolve_user(pool, session["username"])
        if err:
            del _challenge_sessions[token]
            return err

        user_attrs = _attr_list_to_dict(user.get("Attributes", []))

        # Invoke VerifyAuthChallenge
        verify_result, err = _invoke_verify_auth_challenge_trigger(
            session["pool_id"], session["client_id"], session["username"],
            user_attrs, session, challenge_answer, client_metadata
        )
        if err:
            return err

        # Determine answer_correct
        if verify_result is not None:
            answer_correct = bool((verify_result.get("response", {}) or {}).get("answerCorrect", False))
        else:
            # No Lambda configured — auto-fail (caller must provide answer)
            answer_correct = False

        # Record the verify result on the pending round — AWS keeps ONE merged
        # ChallengeResult per round (metadata + result), not two split entries.
        _update_pending_challenge_result(session, answer_correct)

        # Invoke DefineAuthChallenge (evaluates full session history)
        define_result, err = _invoke_define_auth_challenge_trigger(
            session["pool_id"], session["client_id"], session["username"],
            user_attrs, session, client_metadata
        )
        if err:
            return err

        return _continue_custom_auth_after_define(
            token, session, user, user_attrs, client_metadata, define_result
        )

    if challenge_name == "PASSWORD_VERIFIER":
        return _respond_to_password_verifier(data, cid)

    if challenge_name == "SELECT_CHALLENGE":
        return _respond_to_select_challenge(pool, pid, cid, data)

    if challenge_name == "EMAIL_OTP":
        return _respond_to_email_otp(pool, pid, cid, data)

    if challenge_name == "WEB_AUTHN":
        return _respond_to_passkey_challenge(pool, pid, cid, data)

    if challenge_name == "NEW_PASSWORD_REQUIRED":
        username = responses.get("USERNAME")
        new_password = responses.get("NEW_PASSWORD") or responses.get("PASSWORD")
        client_metadata = data.get("ClientMetadata", {})
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        refused = _password_signin_refused(user)
        if refused:
            return refused
        if new_password:
            user["_password"] = new_password
        user["UserStatus"] = "CONFIRMED"
        user["UserLastModifiedDate"] = _now_epoch()
        _record_auth_event(pool, user, data, "PasswordChange", "Pass")
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            pid, cid, user, trigger_source="TokenGeneration_NewPasswordChallenge",
            client_metadata=client_metadata, amr=["pwd"])})

    if challenge_name == "MFA_SETUP":
        return _mfa_setup_response(pool, pid, cid, data, responses)

    if challenge_name == "SOFTWARE_TOKEN_MFA":
        username = responses.get("USERNAME")
        client_metadata = data.get("ClientMetadata", {})
        user, _err = _resolve_user(pool, username)
        if _err:
            return _hidden_user_error(pool, cid, _err)
        # The code is checked against the enrolled secret (legacy pre-secret
        # enrolments keep accept-any until re-enrolment).
        if _software_token_code_refused(user, responses):
            _finish_auth_event(user, data.get("Session"), "Mfa", False)
            return error_response_json(
                "CodeMismatchException", "Invalid code received for user", 400)
        _finish_auth_event(user, data.get("Session"), "Mfa", True)
        return json_response({"ChallengeParameters": {}, "AuthenticationResult": _build_auth_result(
            pid, cid, user, client_metadata=client_metadata, amr=["mfa", "otp", "pwd"])})

    return error_response_json("InvalidParameterException", f"Unsupported challenge: {challenge_name}", 400)


def _sign_out_sessions(user: dict) -> None:
    ended = user.pop("_origin_jtis", [])
    _revoked_tokens.update(ended)
    _signed_out_tokens.update(ended)


def _refresh_token_revoked(refresh_token: str, user: dict | None) -> bool:
    """True if a refresh token has been revoked (RevokeToken) or invalidated by a
    GlobalSignOut that happened after the token was issued."""
    if refresh_token in _revoked_tokens:
        return True
    signout_at = (user or {}).get("_signout_at", 0)
    if signout_at:
        try:
            payload = json.loads(
                base64.urlsafe_b64decode(refresh_token.split(".")[1] + "=="))
            if int(payload.get("iat", 0)) < int(signout_at):
                return True
        except Exception:
            pass
    return False


def _global_sign_out(data):
    # AWS invalidates every token issued to the user before the sign-out. Mark
    # the user with a sign-out timestamp (checked by REFRESH_TOKEN_AUTH) and drop
    # any OAuth-flow refresh tokens so /oauth2/token can't mint new ones either.
    access_token = data.get("AccessToken", "")
    try:
        payload = json.loads(
            base64.urlsafe_b64decode(access_token.split(".")[1] + "=="))
    except Exception:
        return json_response({})
    username = payload.get("username", "")
    iss = payload.get("iss", "")
    pool_id = iss.rsplit("/", 1)[-1] if iss else ""
    pool = _user_pools.get(pool_id)
    if pool and username:
        user = pool["_users"].get(username)
        if user:
            user["_signout_at"] = _now_epoch()
            _sign_out_sessions(user)
    if username and pool_id:
        for tok in [t for t, e in _refresh_tokens.items()
                    if e.get("username") == username and e.get("pool_id") == pool_id]:
            del _refresh_tokens[tok]
    return json_response({})


def _revoke_token_api(data):
    """RevokeToken. A token issued to a metadata address is revoked at /oauth2/revoke only."""
    if _is_metadata_url(_token_claims(data.get("Token") or "").get("client_id")):
        return error_response_json("UnauthorizedException", "Invalid client or secret", 400)
    return _revoke_token(data)


def _revoke_token(data):
    # AWS revokes the supplied refresh token (and tokens derived from it). Record
    # it as revoked (checked by REFRESH_TOKEN_AUTH) and drop the OAuth-flow entry.
    token = data.get("Token", "")
    if token:
        _revoked_tokens.add(token)
        _refresh_tokens.pop(token, None)
        claims = _token_claims(token)
        if claims.get("token_use") == "refresh" and claims.get("origin_jti"):
            _revoked_tokens.add(claims["origin_jti"])
    return json_response({})


# ===========================================================================
# SELF-SERVICE (public-facing)
# ===========================================================================

def _sign_up(data):
    cid = data.get("ClientId")
    username = data.get("Username")
    password = data.get("Password", "")

    pool = None
    pid = None
    for p_id, p in _user_pools.items():
        if cid in p["_clients"]:
            pool = p
            pid = p_id
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)
    username_err = _new_user_error(pool, username or "", _attr_list_to_dict(data.get("UserAttributes", [])))
    if username_err:
        return username_err
    alias_attr = _username_alias_attribute(pool, username)
    existing = _resolve_user(pool, username)[0] if alias_attr else pool["_users"].get(username)
    if existing:
        return error_response_json("UsernameExistsException", "User already exists.", 400)

    pw_err = _validate_password(pool, password)
    if pw_err:
        return pw_err

    now = _now_epoch()
    attrs = data.get("UserAttributes", [])
    attr_dict = _attr_list_to_dict(attrs)
    if "sub" not in attr_dict:
        attr_dict["sub"] = new_uuid()
    if alias_attr:
        # As in AdminCreateUser: the email/phone becomes the alias, the sub the Username.
        attr_dict.setdefault(alias_attr, username)
        username = attr_dict["sub"]
    attrs = _dict_to_attr_list(attr_dict)

    # SignUp creates UNCONFIRMED unless the pool's PreSignUp Lambda trigger
    # auto-confirms — invoked before the user is persisted, fail-closed, as on
    # AWS (a rejecting or failing trigger blocks the sign-up with
    # UserLambdaValidationException).
    status = "UNCONFIRMED"
    try:
        presignup = _apply_presignup_trigger(
            pid, cid, username, dict(attr_dict),
            trigger_source="PreSignUp_SignUp",
        )
    except _PreSignUpRejected as e:
        logger.info("Cognito: PreSignUp Lambda rejected sign-up for %s: %s", username, e)
        return error_response_json("UserLambdaValidationException", str(e), 400)
    if presignup["autoConfirmUser"]:
        status = "CONFIRMED"
    if presignup["autoVerifyEmail"] and "email" in attr_dict:
        attr_dict["email_verified"] = "true"
    if presignup["autoVerifyPhone"] and "phone_number" in attr_dict:
        attr_dict["phone_number_verified"] = "true"
    # Only a pool that verifies the address sends the sign-up a code; the email is unverified either way.
    code_attribute = _sign_up_code_attribute(pool, attr_dict)
    for verifiable in ("email", "phone_number"):
        if verifiable in attr_dict:
            attr_dict.setdefault(f"{verifiable}_verified", "false")
    attrs = _dict_to_attr_list(attr_dict)

    user = {
        "Username": username,
        "Attributes": attrs,
        "UserCreateDate": now,
        "UserLastModifiedDate": now,
        "Enabled": True,
        "UserStatus": status,
        "MFAOptions": [],
        "_password": password,
        "_groups": [],
        "_tokens": [],
    }
    pool["_users"][username] = user
    pool["EstimatedNumberOfUsers"] = len(pool["_users"])

    resp = {
        "UserConfirmed": status == "CONFIRMED",
        "UserSub": attr_dict["sub"],
    }
    if code_attribute and status != "CONFIRMED":
        # An auto-confirmed user has nothing to verify — no code is delivered.
        user["_confirmation_code"] = "123456"
        user["_confirmation_attribute"] = code_attribute
        resp["CodeDeliveryDetails"] = _code_delivery(code_attribute, attr_dict[code_attribute])
        if code_attribute == "email":
            _send_verification_email(pool, username, attr_dict, user["_confirmation_code"], sender={
                "trigger": "SignUp", "user_name": username, "user_status": status,
                "client_id": cid, "client_metadata": data.get("ClientMetadata")})
    return json_response(resp)


def _code_error(issued, code):
    """ExpiredCodeException when no code was issued, CodeMismatchException for another code, else None."""
    if not issued:
        return error_response_json(
            "ExpiredCodeException", "Invalid code provided, please request a code again.", 400)
    if code != issued:
        return error_response_json(
            "CodeMismatchException", "Invalid verification code provided, please try again.", 400)
    return None


def _confirmation_code_error(action: str, data: dict):
    """The error for a ConfirmSignUp, ConfirmForgotPassword or VerifyUserAttribute the issued code does not allow, or None."""
    if action == "VerifyUserAttribute":
        user, _pool = _user_pool_for_access_token(data.get("AccessToken", ""))
        attr = data.get("AttributeName")
        if (not user or attr not in _VERIFIABLE_ATTRIBUTES
                or not (_attr_list_to_dict(user.get("Attributes", [])).get(attr)
                        or (user.get("_pending_attributes") or {}).get(attr))):
            return None
        return _code_error((user.get("_attribute_codes") or {}).get(attr), data.get("Code"))
    if action not in ("ConfirmSignUp", "ConfirmForgotPassword"):
        return None
    pool, _pid = _pool_for_client(data.get("ClientId"))
    user = _resolve_user(pool, data.get("Username"))[0] if pool else None
    if not user:
        return None
    if action == "ConfirmForgotPassword":
        return _code_error(user.get("_reset_code"), data.get("ConfirmationCode"))
    if user.get("UserStatus") != "UNCONFIRMED":
        return error_response_json(
            "NotAuthorizedException", f"User cannot be confirmed. Current status is {user.get('UserStatus')}", 400)
    return _code_error(user.get("_confirmation_code"), data.get("ConfirmationCode"))


def _confirm_sign_up(data):
    cid = data.get("ClientId")
    username = data.get("Username")

    pool = None
    for p in _user_pools.values():
        if cid in p["_clients"]:
            pool = p
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    user, err = _resolve_user(pool, username)
    if err:
        if _hides_user_existence(pool, cid):
            return error_response_json(
                "CodeMismatchException",
                "Invalid verification code provided, please try again.", 400,
            )
        return _client_user_not_found()

    # Codes are checked under AUTH=true (_confirmation_code_error).
    user.pop("_confirmation_code", None)
    attribute = user.pop("_confirmation_attribute", None)
    if attribute:
        # Confirming with the code verifies the address it went to.
        user["Attributes"] = _merge_attributes(user.get("Attributes", []), [{"Name": f"{attribute}_verified", "Value": "true"}])
    user["UserStatus"] = "CONFIRMED"
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _forgot_password(data):
    cid = data.get("ClientId")
    username = data.get("Username")

    pool = None
    for p in _user_pools.values():
        if cid in p["_clients"]:
            pool = p
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    user, _err = _resolve_user(pool, username)
    if _err:
        if _hides_user_existence(pool, cid) and not (pool.get("AutoVerifiedAttributes") or []):
            return _cannot_reset_password()
        if _hides_user_existence(pool, cid):
            # Answer as though a code had been sent; nothing is delivered and no state changes.
            return json_response({"CodeDeliveryDetails": _unknown_user_delivery(username, "phone_number")})
        return _client_user_not_found()

    attribute, destination = _reset_code_attribute(user)
    if not attribute:
        return _cannot_reset_password()
    code = "654321"
    user["_reset_code"] = code
    if attribute == "email":
        attrs = _attr_list_to_dict(user.get("Attributes", []))
        _send_verification_email(pool, username, attrs, code, attribute_name="password", sender={
            "trigger": "ForgotPassword", "user_name": user["Username"], "user_status": user.get("UserStatus"),
            "client_id": cid, "client_metadata": data.get("ClientMetadata")})
    return json_response({"CodeDeliveryDetails": _code_delivery(attribute, destination)})


def _confirm_forgot_password(data):
    cid = data.get("ClientId")
    username = data.get("Username")
    new_password = data.get("Password", "")

    pool = None
    for p in _user_pools.values():
        if cid in p["_clients"]:
            pool = p
            break
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {cid} not found.", 400)

    user, _err = _resolve_user(pool, username)
    if _err:
        if _hides_user_existence(pool, cid):
            # An unknown username looks like a bad code, which is what a caller
            # would see for a real user given the wrong code.
            return error_response_json(
                "CodeMismatchException",
                "Invalid verification code provided, please try again.", 400,
            )
        return _client_user_not_found()

    # Codes are checked under AUTH=true (_confirmation_code_error).
    pw_err = _validate_password(pool, new_password)
    if pw_err:
        return pw_err
    user.pop("_reset_code", None)
    user["_password"] = new_password
    user["UserStatus"] = "CONFIRMED"
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _user_pool_for_access_token(access_token):
    """Resolve (user, pool) from an access token across the pools in scope."""
    if not access_token:
        return None, None
    for pool in _user_pools.values():
        user = _user_from_token(access_token, pool)
        if user:
            return user, pool
    return None, None


def _change_password(data):
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    proposed = data.get("ProposedPassword", "")
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    # PreviousPassword is required when the user has a password
    # and is checked before ProposedPassword's policy (measured).
    # AWS names the missing parameter "OldPassword" in its message.
    if user.get("_password"):
        previous = data.get("PreviousPassword")
        if not previous:
            return error_response_json("InvalidParameterException", "Missing required parameter OldPassword", 400)
        if previous != user["_password"]:
            return error_response_json("NotAuthorizedException", "Incorrect username or password.", 400)
    pw_err = _validate_password(pool, proposed)
    if pw_err:
        return pw_err
    user["_password"] = proposed
    user["UserLastModifiedDate"] = _now_epoch()
    _record_auth_event(pool, user, data, "PasswordChange", "Pass")
    return json_response({})


def _get_user(data):
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    user, _pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    out = _user_out(user)
    # GetUser uses UserAttributes, not Attributes (per AWS API shape)
    out["UserAttributes"] = out.pop("Attributes", [])
    out["UserMFASettingList"] = user.get("_mfa_enabled", [])
    out["PreferredMfaSetting"] = user.get("_preferred_mfa", "")
    return json_response(out)


def _auth_factors_out(user, pool):
    # AWS lists EMAIL_OTP for any email attribute, verified or not, whatever the pool's sign-in policy.
    factors = []
    if user.get("_password"):
        factors.append("PASSWORD")
    if _attr_list_to_dict(user.get("Attributes", [])).get("email"):
        factors.append("EMAIL_OTP")
    if _usable_passkeys(pool, user):
        factors.append("WEB_AUTHN")
    if user.get("_totp_secret"):
        factors.append("SOFTWARE_TOKEN")
    out = {"Username": user["Username"], "ConfiguredUserAuthFactors": factors}
    if user.get("_preferred_mfa"):
        out["PreferredMfaSetting"] = user["_preferred_mfa"]
    if user.get("_mfa_enabled"):
        out["UserMFASettingList"] = user["_mfa_enabled"]
    return out


def _get_user_auth_factors(data):
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid Access Token", 400)
    return json_response(_auth_factors_out(user, pool))


def _admin_get_user_auth_factors(data):
    pool, err = _resolve_pool(data.get("UserPoolId"))
    if err:
        return err
    user, err = _resolve_user(pool, data.get("Username"))
    if err:
        return err
    return json_response(_auth_factors_out(user, pool))


# ---------------------------------------------------------------------------
# Passkeys
# ---------------------------------------------------------------------------

# The checks of https://www.w3.org/TR/webauthn-2/ on a credential, as AWS applies them. Like AWS, they leave the
# attestation statement unverified.
_PASSKEY_ALGORITHMS = (-7, -257)  # ES256, RS256
_PASSKEY_TRANSPORTS = {"ble", "cable", "hybrid", "internal", "nfc", "smart-card", "usb"}
_PASSKEY_ATTESTATION_FORMATS = {"android-key", "android-safetynet", "apple", "fido-u2f", "none", "packed", "tpm"}

_PASSKEY_USER_PRESENT = 0x01
_PASSKEY_USER_VERIFIED = 0x04
_PASSKEY_ATTESTED_CREDENTIAL = 0x40


class _PasskeyError(Exception):
    """A check that failed: malformed, content (malformed inside the client or authenticator data), type, challenge,
    origin, cross_origin, rp_id, presence, verification, signature or counter."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64url(text: str) -> bytes:
    try:
        return base64.b64decode(text + "=" * (-len(text) % 4), altchars=b"-_", validate=True)
    except (TypeError, ValueError) as e:
        raise _PasskeyError("malformed") from e


def _verify_passkey_registration(credential: dict, rp_id: str, challenges, require_verification: bool) -> dict:
    """Check a navigator.credentials.create() result against the challenges the relying party has open.

    Returns the credential's id, transports, authenticator attachment or None, public key (SubjectPublicKeyInfo),
    signature counter, AAGUID and challenge. The id is rawId as sent, which browsers fill from the signed data.
    """
    import cbor2

    response = _passkey_response(credential)
    credential_id = _b64url(_unb64url(credential.get("rawId")))
    transports, attachment = response.get("transports"), credential.get("authenticatorAttachment")
    if (not credential_id or not isinstance(transports, list)
            or not all(isinstance(t, str) and t in _PASSKEY_TRANSPORTS for t in transports)
            or not isinstance(attachment, (str, type(None)))):
        raise _PasskeyError("malformed")
    client_data = _passkey_client_data(response, "webauthn.create")
    if client_data["challenge"] not in challenges:
        raise _PasskeyError("challenge")
    _check_passkey_origin(client_data, rp_id)
    try:
        attestation = cbor2.loads(_unb64url(response.get("attestationObject")))
        auth_data = attestation["authData"]
        if attestation["fmt"] not in _PASSKEY_ATTESTATION_FORMATS or not isinstance(attestation["attStmt"], dict):
            raise _PasskeyError("malformed")
        flags, sign_count = _check_passkey_authenticator_data(auth_data, rp_id, require_verification)
        if not flags & _PASSKEY_ATTESTED_CREDENTIAL:
            raise _PasskeyError("malformed")
        aaguid, id_length = struct.unpack_from(">16sH", auth_data, 37)
        # Extension data may follow the key, so only the first item is decoded.
        public_key = _passkey_public_key(cbor2.CBORDecoder(io.BytesIO(auth_data[55 + id_length:])).decode())
    except (cbor2.CBORDecodeError, struct.error, KeyError, TypeError, ValueError) as e:
        raise _PasskeyError("malformed") from e
    return {"id": credential_id, "transports": sorted(set(transports)), "attachment": attachment,
            "public_key": public_key, "sign_count": sign_count, "aaguid": aaguid.hex(),
            "challenge": client_data["challenge"]}


def _verify_passkey_assertion(credential: dict, rp_id: str, challenge: str, require_verification: bool,
                              public_key: bytes, sign_count: int) -> int:
    """Check a navigator.credentials.get() result and return the new signature counter."""
    response = _passkey_response(credential)
    client_data = _passkey_client_data(response, "webauthn.get")
    if client_data.get("challenge") != challenge:
        raise _PasskeyError("challenge")
    _check_passkey_origin(client_data, rp_id)
    auth_data = _unb64url(response.get("authenticatorData"))
    _flags, new_count = _check_passkey_authenticator_data(auth_data, rp_id, require_verification)
    signed = auth_data + hashlib.sha256(_unb64url(response["clientDataJSON"])).digest()
    if not _passkey_signature_valid(public_key, _unb64url(response.get("signature")), signed):
        raise _PasskeyError("signature")
    # An authenticator without a counter always sends 0.
    if (new_count or sign_count) and new_count <= sign_count:
        raise _PasskeyError("counter")
    return new_count


def _passkey_response(credential) -> dict:
    response = credential.get("response") if isinstance(credential, dict) else None
    if not isinstance(response, dict):
        raise _PasskeyError("malformed")
    return response


def _passkey_client_data(response: dict, expected_type: str) -> dict:
    try:
        client_data = json.loads(_unb64url(response.get("clientDataJSON")))
    except ValueError as e:
        raise _PasskeyError("content") from e
    if not isinstance(client_data, dict) or not all(
            isinstance(client_data.get(k), str) for k in ("type", "challenge", "origin")):
        raise _PasskeyError("content")
    cross_origin = client_data.get("crossOrigin")
    if not (cross_origin is None or isinstance(cross_origin, int) or cross_origin in ("true", "false")):
        raise _PasskeyError("content")
    if client_data["type"] != expected_type:
        raise _PasskeyError("type")
    return client_data


def _check_passkey_origin(client_data: dict, rp_id: str) -> None:
    """Accept https on the relying party's domain or below it, http or https on localhost, and Android apps."""
    origin = client_data["origin"]
    if not origin.startswith("android:apk-key-hash:"):
        try:
            url = urlparse(origin)
            host = url.hostname or ""
        except ValueError as e:
            raise _PasskeyError("origin") from e
        rp_id = rp_id.lower()
        local = rp_id == "localhost" and host == rp_id and url.scheme in ("http", "https")
        if not local and not (url.scheme == "https" and (host == rp_id or host.endswith("." + rp_id))):
            raise _PasskeyError("origin")
    if client_data.get("crossOrigin") not in (None, False, "false"):
        raise _PasskeyError("cross_origin")


def _check_passkey_authenticator_data(auth_data: bytes, rp_id: str, require_verification: bool) -> tuple:
    try:
        rp_id_hash, flags, sign_count = struct.unpack_from(">32sBI", auth_data)
    except struct.error as e:
        raise _PasskeyError("content") from e
    if rp_id_hash != hashlib.sha256(rp_id.encode()).digest():
        raise _PasskeyError("rp_id")
    if not flags & _PASSKEY_USER_PRESENT:
        raise _PasskeyError("presence")
    if require_verification and not flags & _PASSKEY_USER_VERIFIED:
        raise _PasskeyError("verification")
    return flags, sign_count


def _passkey_public_key(cose: dict) -> bytes:
    """A COSE_Key of a supported algorithm as DER SubjectPublicKeyInfo."""
    if not isinstance(cose, dict):
        raise _PasskeyError("malformed")
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec, rsa

    if (cose[1], cose[3]) == (2, -7) and cose[-1] == 1:
        key = ec.EllipticCurvePublicNumbers(
            int.from_bytes(cose[-2], "big"), int.from_bytes(cose[-3], "big"), ec.SECP256R1()).public_key()
    elif (cose[1], cose[3]) == (3, -257):
        key = rsa.RSAPublicNumbers(int.from_bytes(cose[-2], "big"), int.from_bytes(cose[-1], "big")).public_key()
    else:
        raise _PasskeyError("malformed")
    return key.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)


def _passkey_signature_valid(public_key: bytes, signature: bytes, signed: bytes) -> bool:
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec, padding

    key = serialization.load_der_public_key(public_key)
    try:
        if isinstance(key, ec.EllipticCurvePublicKey):
            key.verify(signature, signed, ec.ECDSA(hashes.SHA256()))
        else:
            key.verify(signature, signed, padding.PKCS1v15(), hashes.SHA256())
    except InvalidSignature:
        return False
    return True


_MAX_PASSKEYS = 20
# MiniStack's own bound: AWS still took a challenge after 320 seconds, whatever the 60 second timeout it advertises.
_PASSKEY_CHALLENGE_TTL = 3600
_PASSKEY_PROVIDERS = {
    "ea9b8d664d011d213ce4b6b48cb575d4": "Google Password Manager",
    "fbfc3007154e4ecc8c0b6e020557d7bd": "iCloud Keychain",
}
_PASSKEY_REGISTRATION_ERRORS = {
    "type": ("WebAuthnCredentialNotSupportedException", "Client data type should be 'create' on registration"),
    "challenge": ("WebAuthnChallengeNotFoundException", "The challenge does not exist or has expired"),
    "client": ("WebAuthnClientMismatchException",
               "Challenge is not issued by the same client as the presented access token"),
    "origin": ("WebAuthnOriginNotAllowedException", "The origin is not allowed"),
    "cross_origin": ("WebAuthnOriginNotAllowedException", "Cross origin is not allowed"),
    "rp_id": ("WebAuthnRelyingPartyMismatchException",
              "Credential's relying party id does not match with the configured value"),
    "presence": ("WebAuthnCredentialNotSupportedException", "User presence is required"),
    "verification": ("WebAuthnCredentialNotSupportedException", "User verification is required"),
    "malformed": ("InvalidParameterException", "Credential data is not valid"),
    "content": ("InvalidParameterException", "Credential data is not valid"),
}


def _passkeys_lock(pool: dict):
    """Registrations and deletions in one pool: a passkey's id is unique across the pool's users."""
    return resource_lock("cognito-passkeys", pool["Id"])


def _relying_party_id(pool: dict) -> str:
    """The configured relying party ID, else the pool's domain, else ""."""
    configured = (pool.get("WebAuthnConfiguration") or {}).get("RelyingPartyId")
    return configured or _pool_domain_base_url(pool).removeprefix("https://")


def _user_verification(pool: dict) -> str:
    return (pool.get("WebAuthnConfiguration") or {}).get("UserVerification", "preferred")


def _usable_passkeys(pool: dict, user: dict) -> list:
    """The user's passkeys for the pool's current relying party, newest first."""
    rp_id = _relying_party_id(pool)
    return [c for c in _sorted_passkeys(user) if c["RelyingPartyId"] == rp_id]


def _passkey_position(passkey: dict) -> tuple:
    return passkey["CreatedAt"], passkey["CredentialId"]


def _sorted_passkeys(user: dict) -> list:
    """All the user's passkeys, newest first."""
    return sorted(user.get("_passkeys") or [], key=_passkey_position, reverse=True)


def _passkey_library_error():
    """The error for an installation without the packages passkeys need, or None."""
    try:
        import cbor2  # noqa: F401
        import cryptography  # noqa: F401
    except ImportError:
        logger.warning("Passkeys need the cbor2 and cryptography packages (pip install ministack[full])")
        return error_response_json("InternalErrorException", "Passkeys need the cbor2 and cryptography packages (ministack[full])", 500)
    return None


def _passkey_request(data: dict) -> tuple:
    """The user and pool of a passkey call's access token, as (user, pool, error)."""
    access_token = data.get("AccessToken")
    if not access_token:
        return None, None, error_response_json(
            "InvalidParameterException", "1 validation error detected: Value at 'accessToken' failed to satisfy "
            "constraint: Member must not be null", 400)
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return None, None, error_response_json("NotAuthorizedException", "Invalid Access Token", 400)
    return user, pool, None


def _passkey_registration_refused(pool: dict, user: dict):
    """The error for a pool or user that cannot take another passkey, or None."""
    if "WEB_AUTHN" not in _first_auth_factors(pool.get("Policies")):
        return error_response_json("WebAuthnNotEnabledException", "WebAuthn not enabled for this pool.", 400)
    if not _relying_party_id(pool):
        return error_response_json("WebAuthnConfigurationMissingException",
                                   "No relying party Id or domain configured for the user pool.", 400)
    return _passkey_limit_error(user) or _passkey_library_error()


def _passkey_limit_error(user: dict):
    if len(user.get("_passkeys") or []) < _MAX_PASSKEYS:
        return None
    return error_response_json("LimitExceededException",
                               f"The limit for registered WebAuthn credentials is: {_MAX_PASSKEYS}.", 400)


def _open_passkey_challenges(user: dict) -> dict:
    now = time.time()
    return {c: v for c, v in (user.get("_passkey_challenges") or {}).items() if v["expires_at"] > now}


def _start_web_authn_registration(data):
    user, pool, err = _passkey_request(data)
    if err:
        return err
    err = _passkey_registration_refused(pool, user)
    if err:
        return err
    challenge = _b64url(secrets.token_bytes(16))
    with _passkeys_lock(pool):
        user["_passkey_challenges"] = {**_open_passkey_challenges(user), challenge: {
            "expires_at": time.time() + _PASSKEY_CHALLENGE_TTL,
            "client_id": _token_claims(data["AccessToken"]).get("client_id"),
        }}
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    # A pool that signs in by email or phone number shows that, not the generated username.
    name = next((attrs[a] for a in pool.get("UsernameAttributes") or [] if attrs.get(a)), user["Username"])
    rp_id = _relying_party_id(pool)
    return json_response({"CredentialCreationOptions": {
        "rp": {"id": rp_id, "name": rp_id},
        "user": {"id": _passkey_user_handle(user), "name": name, "displayName": name},
        "challenge": challenge,
        "pubKeyCredParams": [{"type": "public-key", "alg": alg} for alg in _PASSKEY_ALGORITHMS],
        "timeout": 60000,
        "excludeCredentials": [{"type": "public-key", "id": c["CredentialId"]} for c in _usable_passkeys(pool, user)],
        "authenticatorSelection": {"requireResidentKey": True, "residentKey": "required",
                                   "userVerification": _user_verification(pool)},
    }})


def _passkey_user_handle(user: dict) -> str:
    sub = _attr_list_to_dict(user.get("Attributes", [])).get("sub") or user["Username"]
    return _b64url(sub.encode())


def _complete_web_authn_registration(data):
    user, pool, err = _passkey_request(data)
    if err:
        return err
    err = _passkey_registration_refused(pool, user)
    if err:
        return err
    if data.get("Credential") is None:
        return error_response_json(
            "InvalidParameterException", "1 validation error detected: Value null at 'credential' failed to satisfy "
            "constraint: Member must not be null", 400)
    challenge_clients = {c["_challenge"]: c["_client_id"] for c in list(user.get("_passkeys") or [])}
    challenge_clients.update({c: v["client_id"] for c, v in _open_passkey_challenges(user).items()})
    client_id = _token_claims(data["AccessToken"]).get("client_id")
    try:
        verified = _verify_passkey_registration(
            data["Credential"], _relying_party_id(pool), challenge_clients, _user_verification(pool) == "required")
        if challenge_clients[verified["challenge"]] != client_id:
            raise _PasskeyError("client")
        with _passkeys_lock(pool):
            return _store_passkey(pool, user, client_id, verified)
    except _PasskeyError as e:
        return error_response_json(*_PASSKEY_REGISTRATION_ERRORS[e.reason], 400)


def _store_passkey(pool: dict, user: dict, client_id: str, verified: dict):
    """Add a verified passkey to the user, unless another request spent its challenge or stored it meanwhile."""
    passkeys = user.setdefault("_passkeys", [])
    existing = next((c for c in passkeys if c["_challenge"] == verified["challenge"]), None)
    if existing:
        # Sending a completed registration again succeeds; its challenge takes no other credential (measured).
        if existing["CredentialId"] == verified["id"]:
            return json_response({})
        raise _PasskeyError("challenge")
    if any(c["CredentialId"] == verified["id"] for u in list(pool["_users"].values()) for c in u.get("_passkeys") or []):
        raise _PasskeyError("malformed")
    err = _passkey_limit_error(user)
    if err:
        return err
    passkey = {
        "CredentialId": verified["id"],
        "FriendlyCredentialName": _PASSKEY_PROVIDERS.get(verified["aaguid"]) or {
            "platform": "Device-bound Passkey", "cross-platform": "Roaming passkey",
        }.get(verified["attachment"], "Passkey"),
        "RelyingPartyId": _relying_party_id(pool),
        "CreatedAt": _now_epoch(),
        "_challenge": verified["challenge"],
        "_client_id": client_id,
        "_public_key": base64.b64encode(verified["public_key"]).decode(),
        "_sign_count": verified["sign_count"],
    }
    passkey["AuthenticatorTransports"] = verified["transports"]
    if verified["attachment"] is not None:
        passkey["AuthenticatorAttachment"] = verified["attachment"]
    passkeys.append(passkey)
    user["_passkey_challenges"].pop(verified["challenge"], None)
    return json_response({})


def _list_web_authn_credentials(data):
    user, _pool, err = _passkey_request(data)
    if err:
        return err
    limit = data.get("MaxResults") or _MAX_PASSKEYS
    if limit > _MAX_PASSKEYS:
        return error_response_json(
            "InvalidParameterException", f"1 validation error detected: Value '{limit}' at 'maxResults' failed to "
            f"satisfy constraint: Member must have value less than or equal to {_MAX_PASSKEYS}", 400)
    passkeys = _sorted_passkeys(user)
    if data.get("NextToken"):
        # The token holds a position, so it outlives the passkeys of its page. Another user's lists nothing (measured).
        try:
            owner, *position = json.loads(_unb64url(data["NextToken"]))
            passkeys = [c for c in passkeys if owner == _passkey_user_handle(user) and _passkey_position(c) < tuple(position)]
        except (_PasskeyError, TypeError, ValueError):
            return error_response_json("InvalidParameterException", "Invalid code/session provided", 400)
    page = passkeys[:limit]
    # AWS leaves out AuthenticatorTransports when there are none (measured).
    out = {"Credentials": [{k: v for k, v in c.items() if not k.startswith("_") and v != []} for c in page]}
    if limit < len(passkeys):
        out["NextToken"] = _b64url(json.dumps([_passkey_user_handle(user), *_passkey_position(page[-1])]).encode())
    return json_response(out)


def _delete_web_authn_credential(data):
    user, pool, err = _passkey_request(data)
    if err:
        return err
    credential_id = data.get("CredentialId")
    if credential_id is None:
        return error_response_json(
            "InvalidParameterException", "1 validation error detected: Value null at 'credentialId' failed to satisfy "
            "constraint: Member must not be null", 400)
    with _passkeys_lock(pool):
        passkeys = user.get("_passkeys") or []
        passkey = next((c for c in passkeys if c["CredentialId"] == credential_id), None)
        if passkey is None:
            return error_response_json("ResourceNotFoundException", "The credential does not exist", 400)
        passkeys.remove(passkey)
    return json_response({})


def _update_user_attributes(data):
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    updates = data.get("UserAttributes", [])
    verified = next((u["Name"] for u in updates if u.get("Name") in ("email_verified", "phone_number_verified")), None)
    if verified:
        return error_response_json("InvalidParameterException", f"Cannot modify the non-mutable attribute {verified}", 400)
    sent, err = _apply_attribute_update(pool, user, updates,
                                        _token_claims(access_token).get("client_id"), data.get("ClientMetadata"))
    if err:
        return err
    user["UserLastModifiedDate"] = _now_epoch()
    if not sent:
        return json_response({})
    return json_response({"CodeDeliveryDetailsList": [_code_delivery(attribute, value) for attribute, value in sent]})


_VERIFIABLE_ATTRIBUTES = ("email", "phone_number")
_ATTRIBUTE_VERIFICATION_CODE = "123456"


def _alias_key(pool, value):
    if (pool.get("UsernameConfiguration") or {}).get("CaseSensitive") is False:
        return value.lower()
    return value


def _alias_taken(pool, user, attribute, value):
    """Another user in a pool that signs in by this attribute already holds the value, verified or not."""
    if attribute not in (pool.get("UsernameAttributes") or []):
        return False
    wanted = _alias_key(pool, value)
    return any(other is not user and _alias_key(pool, _attr_list_to_dict(other.get("Attributes", [])).get(attribute) or "") == wanted
               for other in pool["_users"].values())


def _alias_exists(attribute):
    return error_response_json("AliasExistsException", f"An account with the given {attribute} already exists.", 400)


def _is_true(value):
    return str(value or "").lower() == "true"


def _take_email_alias(pool, user, email):
    """In a pool with an email alias, the address a user has just verified stops being verified for anyone else."""
    if "email" not in (pool.get("AliasAttributes") or []):
        return
    for other in pool["_users"].values():
        attrs = _attr_list_to_dict(other.get("Attributes", []))
        if other is not user and attrs.get("email") == email and _is_true(attrs.get("email_verified")):
            other["Attributes"] = _merge_attributes(other["Attributes"], [{"Name": "email_verified", "Value": "false"}])


def _apply_attribute_update(pool, user, updates, client_id, client_metadata):
    """Merge an attribute update. Returns ((attribute, value) for each code sent; an error).

    A changed email or phone number is unverified until verified, unless an
    admin's update sets it verified, and a pool that auto-verifies it sends the
    new value a code, which replaces any earlier one. An attribute in
    AttributesRequireVerificationBeforeUpdate keeps its old value, which still
    signs in, until the new one is verified. The pending value and its code
    outlive a later change back and an admin's verified update; a later change
    replaces them. The other attributes apply at once.
    """
    current = _attr_list_to_dict(user.get("Attributes", []))
    given = _attr_list_to_dict(updates)
    kept = set((pool.get("UserAttributeUpdateSettings") or {}).get("AttributesRequireVerificationBeforeUpdate") or [])
    marked = {a for a in _VERIFIABLE_ATTRIBUTES if _is_true(given.get(f"{a}_verified"))}
    changed = [a for a in _VERIFIABLE_ATTRIBUTES if given.get(a) and given[a] != current.get(a)]
    held = {a for a in changed if a in kept and a not in marked}
    taken = next((a for a in changed if a not in held and _alias_taken(pool, user, a, given[a])), None)
    if taken:
        return None, _alias_exists(taken)
    merged = [u for u in updates if u.get("Name") not in held]
    merged += [{"Name": f"{a}_verified", "Value": "false"} for a in changed if a not in held and a not in marked]
    user["Attributes"] = _merge_attributes(user.get("Attributes", []), merged)
    if "email" in marked:
        _take_email_alias(pool, user, _attr_list_to_dict(user["Attributes"]).get("email"))
    pending = user.setdefault("_pending_attributes", {})
    codes = user.setdefault("_attribute_codes", {})
    code_for = user.setdefault("_attribute_code_for", {})
    sent = []
    for attribute in changed:
        if attribute in held:
            pending[attribute] = given[attribute]
        elif attribute in kept:
            continue
        codes.pop(attribute, None)
        if attribute in marked or attribute not in (pool.get("AutoVerifiedAttributes") or []):
            continue
        codes[attribute] = _ATTRIBUTE_VERIFICATION_CODE
        code_for[attribute] = given[attribute]
        sent.append((attribute, given[attribute]))
        if attribute == "email":
            # The code goes to the new address; a pending one leaves email_verified as it was.
            attrs = {**_attr_list_to_dict(user["Attributes"]), "email": given["email"]}
            _send_verification_email(pool, user["Username"], attrs, _ATTRIBUTE_VERIFICATION_CODE, by_link=False, sender={
                "trigger": "UpdateUserAttribute", "user_name": user["Username"], "user_status": user.get("UserStatus"),
                "client_id": client_id, "client_metadata": client_metadata})
    return sent, None


def _get_user_attribute_verification_code(data):
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    attr = data.get("AttributeName")
    if attr not in _VERIFIABLE_ATTRIBUTES:
        return error_response_json(
            "InvalidParameterException", "Invalid attribute name. Only phone_number and email can be verified.", 400)
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    if not attrs.get(attr):
        message = ("User does not have a valid registered phone number" if attr == "phone_number"
                   else "User does not have a valid registered email")
        return error_response_json("InvalidParameterException", message, 400)
    if attr == "phone_number" and not pool.get("SmsConfiguration"):
        return error_response_json("InvalidParameterException", (
            "Invalid phone number provided/Unable to send the message. User pool does not have SMS configuration "
            "to send messages."), 400)
    # A code requested while a change is pending is for the current value, and replaces the pending one's.
    user.setdefault("_attribute_codes", {})[attr] = _ATTRIBUTE_VERIFICATION_CODE
    user.setdefault("_attribute_code_for", {})[attr] = attrs[attr]
    if attr == "email":
        _send_verification_email(pool, user["Username"], attrs, _ATTRIBUTE_VERIFICATION_CODE, by_link=False, sender={
            "trigger": "VerifyUserAttribute", "user_name": user["Username"], "user_status": user.get("UserStatus"),
            "client_id": _token_claims(access_token).get("client_id"), "client_metadata": data.get("ClientMetadata")})
    return json_response({"CodeDeliveryDetails": _code_delivery(attr, attrs[attr])})


def _verify_user_attribute(data):
    """Mark the attribute verified, and move a pending value to the one its code went to.
    The code itself is checked only with AUTH=true, as for ConfirmSignUp."""
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    attr = data.get("AttributeName")
    if attr not in _VERIFIABLE_ATTRIBUTES:
        return error_response_json(
            "InvalidParameterException", "Invalid attribute name. Only phone_number and email can be verified.", 400)
    pending = (user.get("_pending_attributes") or {}).get(attr)
    if not (_attr_list_to_dict(user.get("Attributes", [])).get(attr) or pending):
        return error_response_json(
            "InvalidParameterException", f"Unable to verify attribute: {attr} no value set to verify", 400)
    moving = pending and (user.get("_attribute_code_for") or {}).get(attr) == pending
    if moving and _alias_taken(pool, user, attr, pending):
        return _alias_exists(attr)
    (user.get("_attribute_codes") or {}).pop(attr, None)
    updates = [{"Name": f"{attr}_verified", "Value": "true"}]
    if moving:
        updates.append({"Name": attr, "Value": user["_pending_attributes"].pop(attr)})
    user["Attributes"] = _merge_attributes(user.get("Attributes", []), updates)
    if attr == "email":
        _take_email_alias(pool, user, _attr_list_to_dict(user["Attributes"]).get("email"))
    user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _delete_user(data):
    access_token = data.get("AccessToken", "")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Access token is missing.", 400)
    user, pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    username = user["Username"]
    del pool["_users"][username]
    pool["EstimatedNumberOfUsers"] = len(pool["_users"])
    return json_response({})


# ===========================================================================
# GROUPS
# ===========================================================================

def _create_group(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    name = data.get("GroupName")
    if not name:
        return error_response_json("InvalidParameterException", "GroupName is required.", 400)
    if name in pool["_groups"]:
        return error_response_json("GroupExistsException", f"Group {name} already exists.", 400)
    _cog_role_arn = data.get("RoleArn", "")
    if _cog_role_arn:
        from ministack.core.iam_evaluator import validate_role_arn
        _cog_role_err = validate_role_arn(_cog_role_arn)
        if _cog_role_err:
            return error_response_json("InvalidParameterException", _cog_role_err, 400)

    now = _now_epoch()
    group = {
        "GroupName": name,
        "UserPoolId": pid,
        "Description": data.get("Description", ""),
        "RoleArn": _cog_role_arn,
        "Precedence": data.get("Precedence", 0),
        "CreationDate": now,
        "LastModifiedDate": now,
        "_members": [],
    }
    pool["_groups"][name] = group
    return json_response({"Group": _group_out(group)})


def _delete_group(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    name = data.get("GroupName")
    if name not in pool["_groups"]:
        return error_response_json("ResourceNotFoundException", f"Group {name} not found.", 400)
    # Remove group from all member users
    for username in pool["_groups"][name].get("_members", []):
        user = pool["_users"].get(username)
        if user and name in user.get("_groups", []):
            user["_groups"].remove(name)
    del pool["_groups"][name]
    return json_response({})


def _get_group(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    name = data.get("GroupName")
    group = pool["_groups"].get(name)
    if not group:
        return error_response_json("ResourceNotFoundException", f"Group {name} not found.", 400)
    return json_response({"Group": _group_out(group)})


def _list_groups(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    limit = min(data.get("Limit", 60), 60)
    next_token = data.get("NextToken")
    groups = sorted(pool["_groups"].values(), key=lambda g: g["GroupName"])
    start = int(next_token) if next_token else 0
    page = groups[start:start + limit]
    resp = {"Groups": [_group_out(g) for g in page]}
    if start + limit < len(groups):
        resp["NextToken"] = str(start + limit)
    return json_response(resp)


def _group_out(group: dict) -> dict:
    return {k: v for k, v in group.items() if not k.startswith("_")}


def _list_users_in_group(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    name = data.get("GroupName")
    group = pool["_groups"].get(name)
    if not group:
        return error_response_json("ResourceNotFoundException", f"Group {name} not found.", 400)
    limit = min(data.get("Limit", 60), 60)
    next_token = data.get("NextToken")
    members = group.get("_members", [])
    start = int(next_token) if next_token else 0
    page = members[start:start + limit]
    users = [_user_out(pool["_users"][u]) for u in page if u in pool["_users"]]
    resp = {"Users": users}
    if start + limit < len(members):
        resp["NextToken"] = str(start + limit)
    return json_response(resp)


# ===========================================================================
# DOMAIN
# ===========================================================================

def _cloudfront_domain(domain: str) -> str:
    """Deterministic CloudFront distribution domain fronting a custom domain."""
    return f"d{hashlib.sha256(domain.encode()).hexdigest()[:13]}.cloudfront.net"


def _managed_login_version(requested, current):
    """The domain's managed login version: a value other than 1 or 2 keeps the current one."""
    return requested if requested in (1, 2) else current


def _create_user_pool_domain(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    domain = data.get("Domain")
    if not domain:
        return error_response_json("InvalidParameterException", "Domain is required.", 400)
    if domain in _pool_domain_map:
        return error_response_json("InvalidParameterException", f"Domain {domain} already exists.", 400)
    # CustomDomainConfig is what separates the two kinds of domain: supplied means
    # `Domain` is a full FQDN served as-is, omitted means it is a bare prefix AWS
    # expands to {prefix}.auth.{region}.amazoncognito.com. A pool may hold one of
    # each, so they are stored in separate fields.
    custom_config = data.get("CustomDomainConfig")
    if custom_config is None and pool.get("Domain"):
        return error_response_json(
            "InvalidParameterException", "User pool already has a domain configured.", 400)
    if custom_config is not None:
        if not isinstance(custom_config, dict) or not custom_config.get("CertificateArn"):
            return error_response_json(
                "InvalidParameterException",
                "CustomDomainConfig must specify a CertificateArn.", 400)
        pool["CustomDomain"] = domain
        pool["_custom_domain_config"] = custom_config
        cloudfront = _cloudfront_domain(domain)
    else:
        pool["Domain"] = domain
        # A prefix (Amazon Cognito) domain has no CloudFront alias target to
        # CNAME to, so AWS returns a null CloudFrontDomain for it — omit it.
        cloudfront = None
    _pool_domain_map[domain] = pid
    version = _managed_login_version(data.get("ManagedLoginVersion"), 1)
    pool.setdefault("_managed_login_versions", {})[domain] = version
    resp = {"ManagedLoginVersion": version}
    if cloudfront:
        resp["CloudFrontDomain"] = cloudfront
    return json_response(resp)


def _update_user_pool_domain(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    domain = data.get("Domain")
    owner = _pool_domain_map.get(domain)
    if owner is None:
        return error_response_json("ResourceNotFoundException", "User pool domain was not found.", 400)
    if owner != pid:
        return error_response_json(
            "InvalidParameterException", "The domain is not configured for this user pool.", 400)
    is_custom = pool.get("CustomDomain") == domain
    custom_config = data.get("CustomDomainConfig")
    if is_custom and custom_config is None:
        return error_response_json(
            "InvalidParameterException", "Cannot convert custom domain to prefix domain.", 400)
    if custom_config is not None:
        if not is_custom:
            return error_response_json(
                "InvalidParameterException", "Cannot convert prefix domain to custom domain.", 400)
        if not isinstance(custom_config, dict) or not custom_config.get("CertificateArn"):
            return error_response_json(
                "InvalidParameterException",
                "CustomDomainConfig must specify a CertificateArn.", 400)
    versions = pool.setdefault("_managed_login_versions", {})
    version = _managed_login_version(data.get("ManagedLoginVersion"), versions.get(domain, 1))
    routing = data.get("Routing")
    if routing:
        if version != 2:
            return error_response_json(
                "InvalidParameterException", "Routing field is not supported for Hosted UI (classic)", 400)
        # Failover routes to a replica region, and no user pool here has one.
        region = (routing.get("Failover") or {}).get("SecondaryRegion")
        if region == _pool_region(pid):
            return error_response_json(
                "InvalidParameterException",
                "Routing field can only be configured when replica status is one of: "
                "ACTIVE, CREATING, INACTIVE. Current status: null", 400)
        return error_response_json(
            "InvalidParameterException", f"Region {region} is not active for the user pool", 400)
    versions[domain] = version
    resp = {"ManagedLoginVersion": version}
    if is_custom:
        if custom_config is not None:
            pool["_custom_domain_config"] = custom_config
        resp["CloudFrontDomain"] = _cloudfront_domain(domain)
    return json_response(resp)


def _delete_user_pool_domain(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    domain = data.get("Domain")
    _pool_domain_map.pop(domain, None)
    pool.get("_managed_login_versions", {}).pop(domain, None)
    if domain and pool.get("CustomDomain") == domain:
        pool["CustomDomain"] = None
        pool.pop("_custom_domain_config", None)
    elif domain and pool.get("Domain") == domain:
        pool["Domain"] = None
    return json_response({})


def _describe_user_pool_domain(data):
    domain = data.get("Domain")
    pid = _pool_domain_map.get(domain)
    if not pid:
        return json_response({"DomainDescription": {}})
    pool = _user_pools.get(pid, {})
    is_custom = pool.get("CustomDomain") == domain
    return json_response({
        "DomainDescription": {
            "UserPoolId": pid,
            "AWSAccountId": get_account_id(),
            "Domain": domain,
            "S3Bucket": "",
            # Only a custom domain has a CloudFront alias target; a prefix
            # domain has none (same as its null CloudFrontDomain on create).
            "CloudFrontDistribution": (_cloudfront_domain(domain) if is_custom
                                       else ""),
            "Version": "1",
            "Status": "ACTIVE",
            "CustomDomainConfig": pool.get("_custom_domain_config", {}) if is_custom else {},
            "ManagedLoginVersion": pool.get("_managed_login_versions", {}).get(domain, 1),
        }
    })


# ===========================================================================
# IDENTITY PROVIDERS
# ===========================================================================

VALID_PROVIDER_TYPES = {"SAML", "Facebook", "Google", "LoginWithAmazon", "SignInWithApple", "OIDC"}


_OIDC_ENDPOINT_KEYS = ("oidc_issuer", "authorize_url", "token_url", "attributes_url", "jwks_uri")


def _oidc_endpoint_query_error(provider_type, details):
    """AWS refuses an OIDC endpoint that carries a query string (recorded on AWS, eu-north-1)."""
    if provider_type != "OIDC" or not isinstance(details, dict):
        return None
    if any("?" in str(details.get(k) or "") for k in _OIDC_ENDPOINT_KEYS):
        return error_response_json("InvalidParameterException", "Endpoint can not contain queries", 400)
    return None


def _create_identity_provider(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    provider_name = data.get("ProviderName")
    if not provider_name:
        return error_response_json("InvalidParameterException", "ProviderName is required.", 400)
    provider_type = data.get("ProviderType")
    if not provider_type:
        return error_response_json("InvalidParameterException", "ProviderType is required.", 400)
    if provider_type not in VALID_PROVIDER_TYPES:
        return error_response_json("InvalidParameterException", f"Invalid ProviderType: {provider_type}.", 400)
    providers = pool.setdefault("_identity_providers", {})
    if provider_name in providers:
        return error_response_json("DuplicateProviderException",
                                   f"A provider with name {provider_name} already exists.", 400)
    if (err := _oidc_endpoint_query_error(provider_type, data.get("ProviderDetails"))):
        return err
    idp_identifiers = data.get("IdpIdentifiers", [])
    # Check identifier uniqueness across all providers in this pool
    existing_ids = set()
    for p in providers.values():
        existing_ids.update(p.get("IdpIdentifiers", []))
    for ident in idp_identifiers:
        if ident in existing_ids:
            return error_response_json("DuplicateProviderException",
                                       f"IdpIdentifier {ident} is already in use.", 400)
    now = _now_epoch()
    provider = {
        "UserPoolId": pid,
        "ProviderName": provider_name,
        "ProviderType": provider_type,
        "ProviderDetails": data.get("ProviderDetails", {}),
        "AttributeMapping": data.get("AttributeMapping", {}),
        "IdpIdentifiers": idp_identifiers,
        "CreationDate": now,
        "LastModifiedDate": now,
    }
    providers[provider_name] = provider
    _provider_group(pool, pid, provider_name)
    logger.info("Cognito: CreateIdentityProvider %s in pool %s", provider_name, pid)
    return json_response({"IdentityProvider": provider})


def _describe_identity_provider(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    provider_name = data.get("ProviderName")
    providers = pool.get("_identity_providers", {})
    provider = providers.get(provider_name)
    if not provider:
        return error_response_json("ResourceNotFoundException",
                                   f"Identity provider {provider_name} does not exist.", 400)
    return json_response({"IdentityProvider": provider})


def _update_identity_provider(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    provider_name = data.get("ProviderName")
    providers = pool.get("_identity_providers", {})
    provider = providers.get(provider_name)
    if not provider:
        return error_response_json("ResourceNotFoundException",
                                   f"Identity provider {provider_name} does not exist.", 400)
    if (err := _oidc_endpoint_query_error(provider.get("ProviderType"), data.get("ProviderDetails"))):
        return err
    if "ProviderDetails" in data:
        provider["ProviderDetails"] = data["ProviderDetails"]
    if "AttributeMapping" in data:
        provider["AttributeMapping"] = data["AttributeMapping"]
    if "IdpIdentifiers" in data:
        new_ids = data["IdpIdentifiers"]
        # Check uniqueness against other providers in the pool
        existing_ids = set()
        for name, p in providers.items():
            if name != provider_name:
                existing_ids.update(p.get("IdpIdentifiers", []))
        for ident in new_ids:
            if ident in existing_ids:
                return error_response_json("DuplicateProviderException",
                                           f"IdpIdentifier {ident} is already in use.", 400)
        provider["IdpIdentifiers"] = new_ids
    provider["LastModifiedDate"] = _now_epoch()
    return json_response({"IdentityProvider": provider})


def _delete_identity_provider(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    provider_name = data.get("ProviderName")
    providers = pool.get("_identity_providers", {})
    if provider_name not in providers:
        return error_response_json("ResourceNotFoundException",
                                   f"Identity provider {provider_name} does not exist.", 400)
    del providers[provider_name]
    logger.info("Cognito: DeleteIdentityProvider %s from pool %s", provider_name, pid)
    return json_response({})


def _list_identity_providers(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    providers = pool.get("_identity_providers", {})
    max_results = min(data.get("MaxResults", 60), 60)
    next_token = data.get("NextToken")
    sorted_providers = sorted(providers.values(), key=lambda p: p["CreationDate"])
    start = int(next_token) if next_token else 0
    page = sorted_providers[start:start + max_results]
    resp = {
        "Providers": [
            {
                "ProviderName": p["ProviderName"],
                "ProviderType": p["ProviderType"],
                "LastModifiedDate": p["LastModifiedDate"],
                "CreationDate": p["CreationDate"],
            }
            for p in page
        ]
    }
    if start + max_results < len(sorted_providers):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


def _get_identity_provider_by_identifier(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    identifier = data.get("IdpIdentifier")
    if not identifier:
        return error_response_json("InvalidParameterException", "IdpIdentifier is required.", 400)
    for provider in pool.get("_identity_providers", {}).values():
        if identifier in provider.get("IdpIdentifiers", []):
            return json_response({"IdentityProvider": provider})
    return error_response_json("ResourceNotFoundException",
                               f"Identity provider with identifier {identifier} does not exist.", 400)


# ===========================================================================
# MFA CONFIG
# ===========================================================================

# ---------------------------------------------------------------------------
# Linking federated users to an existing profile (#1499)
#
# "When a federated user signs in to your user pool for the first time, Amazon
# Cognito looks for a local profile that you have linked to their identity. If
# no linked profile exists, your user pool creates a new profile." Links are
# created ahead of that first sign-in, typically from a PreSignUp trigger.
# ---------------------------------------------------------------------------

# "You can link up to five federated users to each user profile."
_PROVIDER_LINK_MAX_PER_USER = 5
# "You can link users to each IdP from up to five IdP attribute claims."
_PROVIDER_LINK_MAX_ATTRIBUTES_PER_IDP = 5
# ProviderName values Cognito recognises without a SAML/OIDC configuration.
_SOCIAL_PROVIDER_TYPES = {
    "Facebook": "Facebook",
    "Google": "Google",
    "LoginWithAmazon": "LoginWithAmazon",
    "SignInWithApple": "SignInWithApple",
}


def _provider_links(pool: dict) -> dict:
    """{(provider, attribute_name, attribute_value): destination username}."""
    return pool.setdefault("_provider_links", {})


def _provider_link_key(provider_name, attribute_name, attribute_value):
    return "\x00".join((provider_name, attribute_name or "", attribute_value))


def _provider_type_for(pool: dict, provider_name: str) -> str:
    """Resolve the IdP's ProviderType, preferring the pool's own configuration."""
    for provider in pool.get("_identity_providers", {}).values():
        if provider.get("ProviderName") == provider_name:
            return provider.get("ProviderType") or "OIDC"
    return _SOCIAL_PROVIDER_TYPES.get(provider_name, "OIDC")


def _user_identities(user: dict) -> list:
    """The user's `identities` attribute, decoded. AWS stores it as JSON text."""
    raw = _attr_list_to_dict(user.get("Attributes", [])).get("identities")
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return []
    return parsed if isinstance(parsed, list) else []


def _set_user_identities(user: dict, identities: list) -> None:
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    if identities:
        attrs["identities"] = json.dumps(identities)
    else:
        attrs.pop("identities", None)
    user["Attributes"] = _dict_to_attr_list(attrs)


def _provider_user_identifier(data, field):
    """Validate a ProviderUserIdentifierType member. Returns (value, error)."""
    raw = data.get(field)
    if not isinstance(raw, dict):
        return None, error_response_json(
            "InvalidParameterException", f"{field} is required.", 400)
    provider_name = (raw.get("ProviderName") or "").strip()
    attribute_value = (raw.get("ProviderAttributeValue") or "").strip()
    if not provider_name:
        return None, error_response_json(
            "InvalidParameterException",
            f"{field}.ProviderName is required.", 400)
    if not attribute_value:
        return None, error_response_json(
            "InvalidParameterException",
            f"{field}.ProviderAttributeValue is required.", 400)
    return {
        "ProviderName": provider_name,
        "ProviderAttributeName": (raw.get("ProviderAttributeName") or "").strip(),
        "ProviderAttributeValue": attribute_value,
    }, None


def _federated_profile_username(provider_name, attribute_value):
    """Auto-created federated profiles are named `{Provider name}_identifier`."""
    return f"{provider_name}_{attribute_value}"


def _provider_group(pool, pool_id, provider_name):
    """The group `{user pool id}_{IdP name}` that holds the IdP's auto-created profiles."""
    name = f"{pool_id}_{provider_name}"
    group = pool["_groups"].get(name)
    if group is None:
        now = _now_epoch()
        group = pool["_groups"][name] = {
            "GroupName": name,
            "UserPoolId": pool_id,
            "CreationDate": now,
            "LastModifiedDate": now,
            "_members": [],
        }
    return group


def _start_federated_profile(pool, pool_id, user, provider_name, user_id):
    """Record a new IdP profile's own identity and add it to the IdP's group."""
    _set_user_identities(user, [{
        "userId": user_id,
        "providerName": provider_name,
        "providerType": _provider_type_for(pool, provider_name),
        "issuer": None,
        "primary": True,
        "dateCreated": int(time.time() * 1000),
    }])
    group = _provider_group(pool, pool_id, provider_name)
    group["_members"].append(user["Username"])
    user["_groups"].append(group["GroupName"])


def _admin_link_provider_for_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    destination, err = _provider_user_identifier(data, "DestinationUser")
    if err:
        return err
    source, err = _provider_user_identifier(data, "SourceUser")
    if err:
        return err

    # "This user must be a federated user (for example, a SAML or Facebook
    # user), not another native user."
    if source["ProviderName"] == "Cognito":
        return error_response_json(
            "InvalidParameterException",
            "SourceUser must be a federated user, not a Cognito user.", 400)

    # The source identity has to come from an identity provider of the pool.
    if source["ProviderName"] not in pool.get("_identity_providers", {}):
        return error_response_json(
            "InvalidParameterException",
            "SourceProviderName must match a Provider that is configured for the User Pool", 400)

    # "For a native username + password user, the ProviderAttributeValue for
    # the DestinationUser should be the username in the user pool. For a
    # federated user, it should be the provider-specific user_id." The
    # DestinationUser's ProviderAttributeName is ignored.
    if destination["ProviderName"] == "Cognito":
        destination_username = destination["ProviderAttributeValue"]
    else:
        destination_username = _federated_profile_username(
            destination["ProviderName"], destination["ProviderAttributeValue"])
    destination_user = pool["_users"].get(destination_username)
    if not destination_user:
        return error_response_json(
            "UserNotFoundException", "User does not exist.", 400)

    # "To link a federated user who has previously signed in, you must first
    # delete their existing profile."
    source_profile = _federated_profile_username(
        source["ProviderName"], source["ProviderAttributeValue"])
    if source_profile in pool["_users"]:
        return error_response_json(
            "AliasExistsException",
            "This user already exists in the user pool. To link this "
            "federated identity, delete the existing profile first.", 400)

    links = _provider_links(pool)
    key = _provider_link_key(
        source["ProviderName"], source["ProviderAttributeName"],
        source["ProviderAttributeValue"])
    linked_to = links.get(key)
    if linked_to == destination_username:
        return json_response({})
    if linked_to:
        return error_response_json(
            "AliasExistsException",
            "This federated identity is already linked to another user "
            "profile.", 400)

    identities = _user_identities(destination_user)
    if len(identities) >= _PROVIDER_LINK_MAX_PER_USER:
        return error_response_json(
            "LimitExceededException",
            "You can link up to "
            f"{_PROVIDER_LINK_MAX_PER_USER} federated users to each user "
            "profile.", 400)
    attribute_names = {
        stored_key.split("\x00")[1]
        for stored_key in links
        if stored_key.split("\x00")[0] == source["ProviderName"]
    }
    if (source["ProviderAttributeName"] not in attribute_names
            and len(attribute_names) >= _PROVIDER_LINK_MAX_ATTRIBUTES_PER_IDP):
        return error_response_json(
            "LimitExceededException",
            "You can link users to each IdP from up to "
            f"{_PROVIDER_LINK_MAX_ATTRIBUTES_PER_IDP} IdP attribute claims.",
            400)

    links[key] = destination_username
    identities.append({
        "userId": source["ProviderAttributeValue"],
        "providerName": source["ProviderName"],
        "providerType": _provider_type_for(pool, source["ProviderName"]),
        # AWS carries the SAML entity issuer here and null for social IdPs. We
        # never learn an entity id, so it stays null.
        "issuer": None,
        # A linked identity is never the profile's primary one.
        "primary": False,
        "dateCreated": int(time.time() * 1000),
    })
    _set_user_identities(destination_user, identities)
    destination_user["UserLastModifiedDate"] = _now_epoch()
    logger.info("Cognito: linked %s user %s to %s in pool %s",
                source["ProviderName"], source["ProviderAttributeValue"],
                destination_username, pid)
    return json_response({})


def _password_reset_required():
    return error_response_json("PasswordResetRequiredException", "Password reset required for the user", 400)


def _password_signin_refused(user):
    """The refusal a password sign-in draws for a provider-deactivated local user.

    AdminDisableProviderForUser with ProviderName=Cognito: "they can't use
    their password to sign in", while the profile itself stays (AdminGetUser,
    tokens already issued, and non-password flows are untouched).
    """
    if user.get("_provider_disabled"):
        return error_response_json(
            "NotAuthorizedException", "Incorrect username or password.", 400)
    return None


def _admin_disable_provider_for_user(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err

    user_identifier, err = _provider_user_identifier(data, "User")
    if err:
        return err

    # "To deactivate a local user, set ProviderName to Cognito and the
    # ProviderAttributeName to Cognito_Subject. The ProviderAttributeValue
    # must be user's local username." The user keeps existing but can no
    # longer sign in with their password.
    if user_identifier["ProviderName"] == "Cognito":
        user, err = _resolve_user(pool, user_identifier["ProviderAttributeValue"])
        if err:
            return err
        user["_provider_disabled"] = True
        user["UserLastModifiedDate"] = _now_epoch()
        return json_response({})

    links = _provider_links(pool)
    key = _provider_link_key(
        user_identifier["ProviderName"],
        user_identifier["ProviderAttributeName"],
        user_identifier["ProviderAttributeValue"])
    destination_username = links.get(key)
    if not destination_username:
        return error_response_json(
            "ResourceNotFoundException",
            "The specified federated identity is not linked to a user "
            "profile.", 400)

    del links[key]
    destination_user = pool["_users"].get(destination_username)
    if destination_user:
        identities = [
            identity for identity in _user_identities(destination_user)
            if not (identity.get("providerName") == user_identifier["ProviderName"]
                    and identity.get("userId")
                    == user_identifier["ProviderAttributeValue"])
        ]
        _set_user_identities(destination_user, identities)
        destination_user["UserLastModifiedDate"] = _now_epoch()
    return json_response({})


def _merge_federated_attrs(user: dict, user_attrs: dict, now) -> str:
    """Apply a federated sign-in's mapped attributes to an existing profile; return its sub."""
    merged = _attr_list_to_dict(user.get("Attributes", []))
    # `sub` is Cognito's own immutable identifier; a mapped IdP `sub` claim must not replace it.
    merged.update({k: v for k, v in user_attrs.items() if k != "sub"})
    user["Attributes"] = _dict_to_attr_list(merged)
    user["UserLastModifiedDate"] = now
    return merged.get("sub", new_uuid())


def _linked_username_for_federation(pool, provider_name, name_id, user_attrs):
    """Resolve a federated sign-in to a linked local profile, if one exists.

    Cognito looks for the link before it would create a `{Provider}_id`
    profile, so a linked user signs in to the profile they were linked to
    rather than getting a second one.
    """
    links = _provider_links(pool)
    if not links:
        return None
    # "When you set ProviderAttributeName to Cognito_Subject, Amazon Cognito
    # will automatically parse the default unique identifier found in the
    # subject from the IdP token."
    candidates = [("Cognito_Subject", name_id), ("", name_id)]
    # "For OIDC, the ProviderAttributeName can be any mapped value from a claim
    # in the ID token" — match against the mapped attributes of this sign-in.
    candidates.extend(
        (attribute_name, value)
        for attribute_name, value in (user_attrs or {}).items()
        if isinstance(value, str)
    )
    for attribute_name, value in candidates:
        username = links.get(
            _provider_link_key(provider_name, attribute_name, value))
        if username and username in pool["_users"]:
            return username
    return None



_MFA_CONFIG_BLOCKS = ("SmsMfaConfiguration", "SoftwareTokenMfaConfiguration", "EmailMfaConfiguration",
                      "WebAuthnConfiguration")


def _get_user_pool_mfa_config(data):
    # https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_GetUserPoolMfaConfig.html
    # A configuration that was never set is absent from the response rather than
    # reported as a disabled block — clients diff the response against their
    # desired state, so an invented SoftwareTokenMfaConfiguration reads as drift.
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    resp = {"MfaConfiguration": pool.get("MfaConfiguration", "OFF")}
    for key in _MFA_CONFIG_BLOCKS:
        # `is not None`, not truthiness: a caller turning software-token MFA
        # off sends an empty object — `enabled = false` serialises with the
        # false field omitted — and that is a value it set, not a field it left
        # unset. Dropping it makes the caller re-send the change on every run.
        value = pool.get(key)
        if value is None:
            continue
        if key == "SoftwareTokenMfaConfiguration":
            value = {"Enabled": bool(value.get("Enabled", False))}
        elif not value:
            continue
        resp[key] = value
    return json_response(resp)


def _admin_set_user_mfa_preference(data):
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    username = data.get("Username")
    user, err = _resolve_user(pool, username)
    if err:
        return err
    _apply_mfa_preference(user, data)
    return json_response({})


def _set_user_mfa_preference(data):
    """Public (user-facing) version — resolves user from AccessToken."""
    access_token = data.get("AccessToken")
    if not access_token:
        return error_response_json("NotAuthorizedException", "Missing access token.", 400)
    user, _pool = _user_pool_for_access_token(access_token)
    if not user:
        return error_response_json("NotAuthorizedException", "Invalid access token.", 400)
    _apply_mfa_preference(user, data)
    return json_response({})


def _apply_mfa_preference(user: dict, data: dict):
    """Shared logic for Admin and user-facing SetUserMFAPreference."""
    totp_settings = data.get("SoftwareTokenMfaSettings", {})
    sms_settings = data.get("SMSMfaSettings", {})
    enabled_mfa = user.setdefault("_mfa_enabled", [])

    if totp_settings.get("Enabled"):
        if "SOFTWARE_TOKEN_MFA" not in enabled_mfa:
            enabled_mfa.append("SOFTWARE_TOKEN_MFA")
        if totp_settings.get("PreferredMfa"):
            user["_preferred_mfa"] = "SOFTWARE_TOKEN_MFA"
    elif "Enabled" in totp_settings and not totp_settings["Enabled"]:
        enabled_mfa[:] = [m for m in enabled_mfa if m != "SOFTWARE_TOKEN_MFA"]
        user.pop("_totp_hosted", None)
        if user.get("_preferred_mfa") == "SOFTWARE_TOKEN_MFA":
            user["_preferred_mfa"] = ""

    if sms_settings.get("Enabled"):
        if "SMS_MFA" not in enabled_mfa:
            enabled_mfa.append("SMS_MFA")
        if sms_settings.get("PreferredMfa"):
            user["_preferred_mfa"] = "SMS_MFA"
    elif "Enabled" in sms_settings and not sms_settings["Enabled"]:
        enabled_mfa[:] = [m for m in enabled_mfa if m != "SMS_MFA"]
        if user.get("_preferred_mfa") == "SMS_MFA":
            user["_preferred_mfa"] = ""


_USER_VERIFICATIONS = ("preferred", "required")
_WEBAUTHN_FACTOR_CONFIGURATIONS = ("MULTI_FACTOR_WITH_USER_VERIFICATION", "SINGLE_FACTOR")


def _webauthn_is_multi_factor(config) -> bool:
    return (config or {}).get("FactorConfiguration") == "MULTI_FACTOR_WITH_USER_VERIFICATION"


def _webauthn_configuration_error(config: dict):
    """The error for a WebAuthnConfiguration AWS refuses, or None."""
    rp_id = config.get("RelyingPartyId")
    message = None
    if rp_id is not None and not 1 <= len(rp_id) <= 127:
        bound = "less than or equal to 127" if rp_id else "greater than or equal to 1"
        message = (f"1 validation error detected: Value '{rp_id}' at 'webAuthnConfiguration.relyingPartyId' failed to "
                   f"satisfy constraint: Member must have length {bound}")
    for key, member, allowed in (
            ("UserVerification", "userVerification", _USER_VERIFICATIONS),
            ("FactorConfiguration", "factorConfiguration", _WEBAUTHN_FACTOR_CONFIGURATIONS)):
        if not message and key in config and config[key] not in allowed:
            message = (f"1 validation error detected: Value '{config[key]}' at 'webAuthnConfiguration.{member}' failed "
                       f"to satisfy constraint: Member must satisfy enum value set: [{', '.join(allowed)}]")
    if not message and rp_id:
        if not re.fullmatch(r"[A-Za-z0-9.-]+", rp_id):
            message = "RelyingPartyId contains invalid characters"
        # Only single labels are recognized as public suffixes; AWS checks the whole list.
        elif "." not in rp_id and rp_id.lower() != "localhost":
            message = "RelyingPartyId must not be part of public-suffix-list"
    return error_response_json("InvalidParameterException", message, 400) if message else None


def _set_user_pool_mfa_config(data):
    """Replace the pool's whole MFA configuration: what the request leaves out, or sends as null, is unset."""
    pid = data.get("UserPoolId")
    pool, err = _resolve_pool(pid)
    if err:
        return err
    mfa = "OFF" if data.get("MfaConfiguration") is None else data["MfaConfiguration"]
    config = {key: data[key] for key in _MFA_CONFIG_BLOCKS if data.get(key) is not None}
    webauthn = config.get("WebAuthnConfiguration")
    if webauthn is not None:
        webauthn = {k: v for k, v in webauthn.items() if v is not None}
        err = _webauthn_configuration_error(webauthn)
        if err:
            return err
        webauthn = config["WebAuthnConfiguration"] = {"FactorConfiguration": "SINGLE_FACTOR", **webauthn}
    message = None
    factors = _first_auth_factors(pool.get("Policies"))
    sms, email = config.get("SmsMfaConfiguration"), config.get("EmailMfaConfiguration")
    # What AWS answers for a pool that can send SMS or email is not known, so those are not checked further.
    no_sms_sender = not any((c or {}).get("SnsCallerArn") for c in (
        (sms or {}).get("SmsConfiguration"), pool.get("SmsConfiguration")))
    no_email_sender = _email_configuration_out(pool.get("EmailConfiguration"))["EmailSendingAccount"] == "COGNITO_DEFAULT"
    if sms is not None and no_sms_sender:
        message = "Invalid SMS MFA configuration given, external id and a valid caller arn are required."
    elif mfa == "OFF" and ("SoftwareTokenMfaConfiguration" in config or (email is not None and no_email_sender)):
        message = "Invalid MFA configuration given, can't turn off MFA and configure an MFA together."
    elif email is not None and no_email_sender:
        message = ("Cannot set EmailMfaConfiguration when user pool EmailConfiguration contains an EmailSendingAccount "
                   "of COGNITO_DEFAULT. Update the value of EmailSendingAccount.")
    elif mfa != "OFF" and not config.keys() - {"WebAuthnConfiguration"}:
        message = "Invalid MFA Configuration given. SMS MFA, Email MFA, or Software Token MFA must be enabled."
    elif mfa == "ON" and set(factors) - {"PASSWORD", "WEB_AUTHN"}:
        message = _OTP_FACTOR_WITH_MFA
    elif mfa == "ON" and "WEB_AUTHN" in factors and not _webauthn_is_multi_factor(webauthn):
        message = ("Cannot set WebAuthn factor configuration to SINGLE_FACTOR if MFA is required and WebAuthn is an "
                   "allowed first auth factor.")
    if message:
        return error_response_json("InvalidParameterException", message, 400)
    for key in _MFA_CONFIG_BLOCKS:
        pool.pop(key, None)
    pool.update(config, MfaConfiguration=mfa, LastModifiedDate=_now_epoch())
    return _get_user_pool_mfa_config({"UserPoolId": pid})


# Session string (from AssociateSoftwareToken) -> pending TOTP secret, for the
# MFA_SETUP flow where no access token exists yet. Ephemeral, keyed by an
# unguessable random session — the same isolation argument as the OAuth code
# stores above.
_totp_session_secrets: dict[str, str] = {}
# An MFA_SETUP challenge's session, and the AssociateSoftwareToken / VerifySoftwareToken sessions that carry it
# on -> (pool id, username): the user enrolling before they have an access token.
_mfa_setup_users: dict[str, tuple[str, str]] = {}


def _mfa_setup_user(session):
    owner = _mfa_setup_users.get(session or "")
    pool = _get_pool_unscoped(owner[0]) if owner else None
    return (_resolve_user(pool, owner[1])[0] if pool else None), owner


def _totp_code(secret_b32: str, step_offset: int = 0) -> str:
    """RFC 6238: HMAC-SHA1, 30-second step, 6 digits."""
    return _totp_code_at(secret_b32, int(time.time() // 30) + step_offset)


def _totp_code_at(secret_b32: str, counter: int) -> str:
    key = base64.b32decode(secret_b32 + "=" * (-len(secret_b32) % 8), casefold=True)
    mac = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    offset = mac[-1] & 0x0F
    return f"{(struct.unpack('>I', mac[offset:offset + 4])[0] & 0x7FFFFFFF) % 10**6:06d}"


def _totp_matches(secret_b32: str, user_code) -> bool:
    """Accept the current step plus one on either side, as authenticators drift."""
    if not secret_b32 or not isinstance(user_code, str):
        return False
    try:
        return any(hmac.compare_digest(_totp_code(secret_b32, off), user_code)
                   for off in (-1, 0, 1))
    except Exception:
        return False


def _user_for_access_token(access_token):
    return _user_pool_for_access_token(access_token)[0]


def _associate_software_token(data):
    """Issue a TOTP secret and remember it as pending for verification."""
    secret = base64.b32encode(secrets.token_bytes(20)).decode()
    session = base64.b64encode(secrets.token_bytes(32)).decode()
    user = _user_for_access_token(data.get("AccessToken"))
    if user is not None:
        user["_totp_pending_secret"] = secret
    owner = _mfa_setup_users.pop(data.get("Session") or "", None)
    if owner:
        _mfa_setup_users[session] = owner
    _totp_session_secrets[session] = secret
    return json_response({"SecretCode": secret, "Session": session})


def _verify_software_token(data):
    """Verify the user's code against the pending secret (RFC 6238) and, on
    success, promote it to the active TOTP secret and mark the user enrolled."""
    access_token = data.get("AccessToken")
    session = data.get("Session")
    user_code = data.get("UserCode", "")

    user = _user_for_access_token(access_token)
    owner = None
    if user is None and session:
        user, owner = _mfa_setup_user(session)
    secret = None
    if owner:
        secret = _totp_session_secrets.get(session)
    elif user is not None:
        secret = user.get("_totp_pending_secret") or user.get("_totp_secret")
    if not secret and session:
        secret = _totp_session_secrets.get(session)
    if not secret:
        # Nothing was associated: there is no secret to verify a code against.
        return error_response_json(
            "EnableSoftwareTokenMFAException",
            "No software token MFA has been associated for verification.", 400)
    if not _totp_matches(secret, user_code):
        return error_response_json(
            "EnableSoftwareTokenMFAException", "Code mismatch", 400)

    if user is not None:
        user["_totp_secret"] = secret
        user.pop("_totp_pending_secret", None)
        user.pop("_totp_device_name", None)
        # With an access token AWS only verifies: TOTP stays off until SetUserMFAPreference (capture, eu-north-1).
        if owner:
            user.setdefault("_mfa_enabled", [])
            if "SOFTWARE_TOKEN_MFA" not in user["_mfa_enabled"]:
                user["_mfa_enabled"].append("SOFTWARE_TOKEN_MFA")
            user["_preferred_mfa"] = "SOFTWARE_TOKEN_MFA"
    if session:
        _totp_session_secrets.pop(session, None)

    resp = {"Status": "SUCCESS"}
    if session:
        resp["Session"] = base64.b64encode(secrets.token_bytes(32)).decode()
        if owner:
            _mfa_setup_users.pop(session, None)
            _mfa_setup_users[resp["Session"]] = owner
    return json_response(resp)


# ===========================================================================
# IDP TAGS
# ===========================================================================

def _idp_tag_resource(data):
    arn = data.get("ResourceArn", "")
    tags = data.get("Tags", {})
    try:
        pid = _user_pool_id_from_arn(arn)
    except _InvalidCognitoIdpArn as exc:
        return error_response_json("InvalidParameterException", str(exc), 400)
    pool = _user_pools.get(pid) if pid else None
    if pool and pool.get("Arn") == arn:
        pool["UserPoolTags"].update(tags)
        return json_response({})
    return error_response_json("ResourceNotFoundException", f"Resource {arn} not found.", 400)


def _idp_untag_resource(data):
    arn = data.get("ResourceArn", "")
    tag_keys = data.get("TagKeys", [])
    try:
        pid = _user_pool_id_from_arn(arn)
    except _InvalidCognitoIdpArn as exc:
        return error_response_json("InvalidParameterException", str(exc), 400)
    pool = _user_pools.get(pid) if pid else None
    if pool and pool.get("Arn") == arn:
        for k in tag_keys:
            pool["UserPoolTags"].pop(k, None)
        return json_response({})
    return error_response_json("ResourceNotFoundException", f"Resource {arn} not found.", 400)


def _idp_list_tags_for_resource(data):
    arn = data.get("ResourceArn", "")
    try:
        pid = _user_pool_id_from_arn(arn)
    except _InvalidCognitoIdpArn as exc:
        return error_response_json("InvalidParameterException", str(exc), 400)
    pool = _user_pools.get(pid) if pid else None
    if pool and pool.get("Arn") == arn:
        return json_response({"Tags": pool.get("UserPoolTags", {})})
    return error_response_json("ResourceNotFoundException", f"Resource {arn} not found.", 400)


# ===========================================================================
# OAUTH2 / OIDC / SAML ENDPOINTS (data plane)
# ===========================================================================

def _oauth2_error(error: str, description: str = "", status: int = 400):
    body = json.dumps({"error": error, **({"error_description": description} if description else {})}).encode()
    return status, {"Content-Type": "application/json"}, body


def _unallowed_scope(client, scope) -> bool:
    """Whether an authorize request asks for a scope the client does not allow."""
    allowed_scopes = client.get("AllowedOAuthScopes") or []
    return any(s not in allowed_scopes for s in (scope or "").split())


def _invalid_scope_redirect(client, redirect_uri: str, scope: str, state: str):
    """The redirect back to the app for an authorize request with a scope the client does not allow, or None."""
    if not (redirect_uri and client.get("AllowedOAuthScopes") and _unallowed_scope(client, scope)):
        return None
    sep = "&" if "?" in redirect_uri else "?"
    location = f"{redirect_uri}{sep}error=invalid_request&error_description=invalid_scope"
    if state:
        location += f"&state={quote(state)}"
    return 302, {"Location": location, "Cache-Control": "no-store"}, b""


def _use_choice_based_ui(client) -> bool:
    """True when the client's ExplicitAuthFlows opts into USER_AUTH (choice-based
    sign-in), which drives a multi-step Hosted UI instead of the single-page form."""
    return "ALLOW_USER_AUTH" in client.get("ExplicitAuthFlows", [])


_SUPPORTED_FIRST_AUTH_FACTORS = ("PASSWORD", "EMAIL_OTP")


def _available_first_auth_factors(pool):
    """Resolve the first-factor choices for choice-based sign-in from
    Policies.SignInPolicy.AllowedFirstAuthFactors (default ["PASSWORD"])."""
    factors = [f for f in _first_auth_factors(pool.get("Policies")) if f in _SUPPORTED_FIRST_AUTH_FACTORS]
    # AWS forbids OTP factors when MFA is required, restricting the choice to passwords.
    if pool.get("MfaConfiguration") == "ON":
        factors = [f for f in factors if f == "PASSWORD"]
    return factors or ["PASSWORD"]


def _page_shell(title, heading, body_html):
    """Shared page chrome (CSS + card layout) for all Hosted UI login pages."""
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{title}</title>
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;
  background:#f0f2f5;display:flex;justify-content:center;align-items:center;min-height:100vh}}
.card{{background:#fff;border-radius:8px;box-shadow:0 2px 8px rgba(0,0,0,.1);
  padding:40px;width:400px;max-width:90vw}}
h1{{font-size:24px;font-weight:600;color:#232f3e;margin-bottom:24px;text-align:center}}
label{{display:block;font-size:14px;font-weight:500;color:#545b64;margin-bottom:4px}}
input[type=text],input[type=password]{{width:100%;padding:10px 12px;border:1px solid #aab7b8;
  border-radius:4px;font-size:14px;margin-bottom:16px;outline:none;transition:border-color .15s}}
input[type=text]:focus,input[type=password]:focus{{border-color:#0073bb;box-shadow:0 0 0 2px rgba(0,115,187,.2)}}
button{{width:100%;padding:10px;background:#0073bb;color:#fff;border:none;border-radius:4px;
  font-size:16px;font-weight:500;cursor:pointer;transition:background .15s;margin-bottom:12px}}
button:hover{{background:#005a94}}
.error{{background:#fce8e6;color:#d13212;border:1px solid #d13212;border-radius:4px;
  padding:10px;margin-bottom:16px;font-size:13px;text-align:center}}
.footer{{text-align:center;margin-top:20px;font-size:12px;color:#879596}}
</style>
</head>
<body>
<div class="card">
<h1>{heading}</h1>
{body_html}
<div class="footer">Powered by ministack</div>
</div>
</body>
</html>"""


def _login_page_html(client_id, redirect_uri, scope, state, response_type,
                     code_challenge="", code_challenge_method="", nonce="", resource="",
                     error_message=""):
    esc = html_mod.escape
    err_block = ""
    if error_message:
        err_block = f'<div class="error">{esc(error_message)}</div>'
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="client_id" value="{esc(client_id)}">
<input type="hidden" name="redirect_uri" value="{esc(redirect_uri)}">
<input type="hidden" name="scope" value="{esc(scope)}">
<input type="hidden" name="state" value="{esc(state)}">
<input type="hidden" name="response_type" value="{esc(response_type)}">
<input type="hidden" name="code_challenge" value="{esc(code_challenge)}">
<input type="hidden" name="code_challenge_method" value="{esc(code_challenge_method)}">
<input type="hidden" name="nonce" value="{esc(nonce)}">
<input type="hidden" name="resource" value="{esc(resource)}">
<label for="username">Username</label>
<input type="text" id="username" name="username" autocomplete="username" required autofocus>
<label for="password">Password</label>
<input type="password" id="password" name="password" autocomplete="current-password" required>
<button type="submit">Sign in</button>
</form>
{_forgot_password_link(client_id, redirect_uri, scope, state, response_type, code_challenge, code_challenge_method, nonce, resource)}"""
    return _page_shell("Sign in", "Sign in", body)


def _new_password_page_html(np_token, error_message=""):
    esc = html_mod.escape
    err_block = ""
    if error_message:
        err_block = f'<div class="error">{esc(error_message)}</div>'
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="np_token" value="{esc(np_token)}">
<label for="new_password">New password</label>
<input type="password" id="new_password" name="new_password" autocomplete="new-password" required autofocus>
<label for="confirm_password">Confirm new password</label>
<input type="password" id="confirm_password" name="confirm_password" autocomplete="new-password" required>
<button type="submit">Update password</button>
</form>"""
    return _page_shell("Change password", "Set a new password", body)


def _username_page_html(client_id, redirect_uri, scope, state, response_type,
                        code_challenge="", code_challenge_method="", nonce="", resource="",
                        error_message=""):
    """Step 1 of choice-based sign-in (ALLOW_USER_AUTH): username only."""
    esc = html_mod.escape
    err_block = ""
    if error_message:
        err_block = f'<div class="error">{esc(error_message)}</div>'
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="auth_flow" value="USER_AUTH">
<input type="hidden" name="client_id" value="{esc(client_id)}">
<input type="hidden" name="redirect_uri" value="{esc(redirect_uri)}">
<input type="hidden" name="scope" value="{esc(scope)}">
<input type="hidden" name="state" value="{esc(state)}">
<input type="hidden" name="response_type" value="{esc(response_type)}">
<input type="hidden" name="code_challenge" value="{esc(code_challenge)}">
<input type="hidden" name="code_challenge_method" value="{esc(code_challenge_method)}">
<input type="hidden" name="nonce" value="{esc(nonce)}">
<input type="hidden" name="resource" value="{esc(resource)}">
<label for="username">Username</label>
<input type="text" id="username" name="username" autocomplete="username" required autofocus>
<button type="submit">Next</button>
</form>"""
    return _page_shell("Sign in", "Sign in", body)


_CHALLENGE_LABELS = {
    "PASSWORD": "Password",
    "EMAIL_OTP": "Email code",
}


def _select_challenge_page_html(ua_token, available_challenges, error_message=""):
    """Step 2 of choice-based sign-in: pick an authentication method."""
    esc = html_mod.escape
    err_block = ""
    if error_message:
        err_block = f'<div class="error">{esc(error_message)}</div>'
    buttons = "\n".join(
        f'<button type="submit" name="challenge" value="{esc(c)}">'
        f'{esc(_CHALLENGE_LABELS.get(c, c))}</button>'
        for c in available_challenges
    )
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="ua_token" value="{esc(ua_token)}">
{buttons}
</form>"""
    return _page_shell("Sign in", "Choose how to sign in", body)


def _password_page_html(ua_token, username, error_message=""):
    """Step 3 of choice-based sign-in: password entry."""
    esc = html_mod.escape
    err_block = ""
    if error_message:
        err_block = f'<div class="error">{esc(error_message)}</div>'
    session = _pending_user_auth.get(ua_token) or {}
    link = _forgot_password_link(*(session.get(k, "") for k in _HOSTED_OAUTH_FIELDS)) if session else ""
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="ua_token" value="{esc(ua_token)}">
<label for="password">Password for {esc(username)}</label>
<input type="password" id="password" name="password" autocomplete="current-password" required autofocus>
<button type="submit">Sign in</button>
</form>
{link}"""
    return _page_shell("Sign in", "Sign in", body)


_HOSTED_OAUTH_FIELDS = ("client_id", "redirect_uri", "scope", "state", "response_type",
                        "code_challenge", "code_challenge_method", "nonce", "resource")


def _forgot_password_link(*oauth_values):
    query = urlencode(dict(zip(_HOSTED_OAUTH_FIELDS, oauth_values)))
    return f'<p style="text-align:center;font-size:14px"><a href="/forgotPassword?{html_mod.escape(query)}">Forgot your password?</a></p>'


def _oauth_hidden_fields(oauth):
    esc = html_mod.escape
    return "\n".join(f'<input type="hidden" name="{k}" value="{esc(oauth.get(k, ""))}">' for k in _HOSTED_OAUTH_FIELDS)


def _sign_in_url(oauth):
    """ministack's sign-in page for the same OAuth request, where AWS's hosted UI has /login."""
    return "/oauth2/authorize?" + urlencode({k: oauth[k] for k in _HOSTED_OAUTH_FIELDS if oauth.get(k)})


def _sign_in_again(oauth):
    return 302, {"Location": _sign_in_url(oauth), "Cache-Control": "no-store"}, b""


def _html_page(html_body, status=200):
    return status, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")


def _hosted_error_page(error):
    body = f"""<p style="text-align:center;font-size:14px;margin-bottom:16px">An error was encountered with the requested page.</p>
<div class="error">{html_mod.escape(error)}</div>"""
    return _html_page(_page_shell("Sign in", "Sign in", body), 400)


def _forgot_password_page_html(oauth, by_email, error_message=""):
    esc = html_mod.escape
    err_block = f'<div class="error">{esc(error_message)}</div>' if error_message else ""
    what = "Email" if by_email else "Username"
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="step" value="forgot_password">
{_oauth_hidden_fields(oauth)}
<label for="username">Enter your {what} below and we will send a message to reset your password</label>
<input type="text" id="username" name="username" autocomplete="username" required autofocus>
<button type="submit">Reset my password</button>
</form>"""
    return _page_shell("Forgot your password?", "Forgot your password?", body)


def _confirm_forgot_password_page_html(oauth, username, destination, delivery_medium, error_message=""):
    """The code-and-new-password page, whose sentence AWS builds from its hidden
    destination and deliveryMedium fields; after a password mismatch AWS hands
    those two back swapped, so the sentence reads "...by m***@e*** to EMAIL"."""
    esc = html_mod.escape
    err_block = f'<div class="error">{esc(error_message)}</div>' if error_message else ""
    medium = "email" if delivery_medium == "EMAIL" else delivery_medium
    sent = f"We have sent a password reset code by {medium} to {destination}. Enter it below to reset your password."
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="step" value="confirm_forgot_password">
<input type="hidden" name="username" value="{esc(username)}">
<input type="hidden" name="destination" value="{esc(destination)}">
<input type="hidden" name="deliveryMedium" value="{esc(delivery_medium)}">
{_oauth_hidden_fields(oauth)}
<p style="font-size:14px;margin-bottom:16px">{esc(sent)}</p>
<label for="code">Code</label>
<input type="password" id="code" name="code" autocomplete="one-time-code" required autofocus>
<label for="password">New Password</label>
<input type="password" id="password" name="password" autocomplete="new-password" required>
<label for="confirmPassword">Enter New Password Again</label>
<input type="password" id="confirmPassword" name="confirmPassword" autocomplete="new-password" required>
<button type="submit">Change Password</button>
</form>"""
    return _page_shell("Reset your password", "Reset your password", body)


def _masked_phone(phone):
    return "+" + "*" * max(len(phone) - 5, 0) + phone[-4:]


def _mfa_page_html(mfa_token, session, prompt, error_message=""):
    esc = html_mod.escape
    err_block = f'<div class="error">{esc(error_message)}</div>' if error_message else ""
    body = f"""<form method="POST" action="/login">
<input type="hidden" name="mfa_token" value="{esc(mfa_token)}">
{_oauth_hidden_fields(session)}
<label for="authentication_code">{esc(prompt)}</label>
{err_block}
<input type="text" id="authentication_code" name="authentication_code" inputmode="numeric" autocomplete="one-time-code" required autofocus>
<button type="submit">Sign in</button>
</form>"""
    return _page_shell("Sign in", "Sign in", body)


def _mfa_setup_page_html(mfa_token, session, error_message=""):
    esc = html_mod.escape
    err_block = f'<div class="error">{esc(error_message)}</div>' if error_message else ""
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="mfa_token" value="{esc(mfa_token)}">
{_oauth_hidden_fields(session)}
<p style="font-size:14px;margin-bottom:4px">1</p>
<p style="font-size:14px;margin-bottom:12px">Install an authenticator app on your mobile device.</p>
<p style="font-size:14px;margin-bottom:4px">2</p>
<p style="font-size:14px;margin-bottom:8px">Scan this QR code with your authenticator app. Alternatively, you can manually enter a secret key in your authenticator app.</p>
<p style="font-size:14px;margin-bottom:12px"><a id="showSecretKey" href="#" onclick="document.getElementById('secretKeySection').hidden=false;this.hidden=true;document.getElementById('hideSecretKey').hidden=false;return false">Show secret key</a>
<a id="hideSecretKey" href="#" hidden onclick="document.getElementById('secretKeySection').hidden=true;this.hidden=true;document.getElementById('showSecretKey').hidden=false;return false">Hide secret key</a></p>
<div id="secretKeySection" hidden>
<p style="font-size:14px;margin-bottom:4px">Secret key</p>
<p id="secretKey" style="font-family:monospace;word-break:break-all;margin-bottom:16px">{esc(session["secret"])}</p>
</div>
<p style="font-size:14px;margin-bottom:4px">3</p>
<label for="userCode">Enter a code from your authenticator app</label>
<input type="text" id="userCode" name="userCode" inputmode="numeric" autocomplete="one-time-code" required autofocus>
<label for="friendlyDeviceName">Enter a friendly device name - optional</label>
<input type="text" id="friendlyDeviceName" name="friendlyDeviceName">
<button type="submit">Sign in</button>
</form>
<p style="text-align:center;font-size:14px"><a href="{esc(_sign_in_url(session))}">Back</a></p>"""
    return _page_shell("Set up authenticator app MFA", "Set up authenticator app MFA", body)


def _email_otp_page_html(ua_token, error_message=""):
    """Step 3 of choice-based sign-in: EMAIL_OTP code entry. The destination
    email address is intentionally not shown, to avoid user enumeration."""
    esc = html_mod.escape
    err_block = ""
    if error_message:
        err_block = f'<div class="error">{esc(error_message)}</div>'
    body = f"""{err_block}
<form method="POST" action="/login">
<input type="hidden" name="ua_token" value="{esc(ua_token)}">
<label for="code">Enter the code we emailed you</label>
<input type="text" id="code" name="code" inputmode="numeric" autocomplete="one-time-code" required autofocus>
<button type="submit">Sign in</button>
</form>"""
    return _page_shell("Sign in", "Enter verification code", body)


# -- /oauth2/authorize (GET) ------------------------------------------------

def _oauth2_authorize_federation(query_params):
    """Redirect to external IdP (SAML or OIDC) when identity_provider is specified."""
    response_type = _qp(query_params, "response_type")
    client_id = _qp(query_params, "client_id")
    redirect_uri = _qp(query_params, "redirect_uri")
    identity_provider = _qp(query_params, "identity_provider")
    state = _qp(query_params, "state")
    scope = _qp(query_params, "scope", "openid")
    nonce = _qp(query_params, "nonce")

    if not client_id:
        return error_response_json("InvalidParameterException", "client_id is required.", 400)

    pool_id, pool, client = _find_pool_by_client_id(client_id)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Client {client_id} not found.", 400)

    if not _redirect_uri_allowed(client, redirect_uri):
        return error_response_json("InvalidParameterException",
                                   f"redirect_uri {redirect_uri} is not in CallbackURLs.", 400)
    invalid_scope = _invalid_scope_redirect(client, redirect_uri, _qp(query_params, "scope"), state)
    if invalid_scope:
        return invalid_scope

    if not identity_provider:
        return error_response_json("InvalidParameterException", "identity_provider is required.", 400)

    provider = pool.get("_identity_providers", {}).get(identity_provider)
    if not provider:
        return error_response_json("ResourceNotFoundException",
                                   f"Identity provider {identity_provider} not found.", 400)

    # Store relay context for the callback
    _cleanup_expired_relay_codes()
    relay_key = secrets.token_urlsafe(24)
    _auth_codes[relay_key] = {
        "type": "relay",
        "pool_id": pool_id,
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "state": state,
        "scope": scope,
        # Echoed in the ID token issued to the app, not forwarded to the IdP.
        "nonce": nonce,
        "code_challenge": _qp(query_params, "code_challenge"),
        "code_challenge_method": _qp(query_params, "code_challenge_method"),
        **_cimd_binding(pool, client_id),
        "provider_name": identity_provider,
        "created_at": time.time(),
    }

    provider_type = provider.get("ProviderType", "")
    details = provider.get("ProviderDetails", {})

    if provider_type == "SAML":
        # Resolve IdP SSO URL: IDPSSOEndpoint > MetadataFile > MetadataURL.
        # MetadataURL is used verbatim because MiniStack does not fetch remote metadata.
        sso_url = (details.get("IDPSSOEndpoint")
                   or _saml_sso_url_from_metadata(details.get("MetadataFile", ""))
                   or details.get("MetadataURL", ""))
        if not sso_url:
            return error_response_json(
                "InvalidParameterException",
                "SAML provider has no IDPSSOEndpoint, MetadataFile with an HTTP-Redirect SingleSignOnService, or MetadataURL.",
                400)
        saml_request = _build_saml_authn_request(pool, sso_url)
        redirect_url = sso_url + ("&" if "?" in sso_url else "?") + urlencode({
            "SAMLRequest": saml_request,
            "RelayState": relay_key,
        })
    elif provider_type == "OIDC":
        # OIDC authorize redirect
        authorize_url = _oidc_endpoint(details, "authorize_url")
        if not authorize_url:
            return error_response_json("InvalidParameterException",
                                       "OIDC provider has no authorize_url and none was discovered from its oidc_issuer.", 400)
        oidc_client_id = details.get("client_id", "")
        redirect_url = authorize_url + ("&" if "?" in authorize_url else "?") + urlencode({
            "response_type": response_type or "code",
            "client_id": oidc_client_id,
            "redirect_uri": _oidc_callback_url(pool),
            "scope": details.get("authorize_scopes", scope),
            "state": relay_key,
        })
    else:
        return error_response_json("InvalidParameterException",
                                   f"Federated sign-in not supported for {provider_type}.", 400)

    logger.info("Cognito: OAuth2 authorize redirect to %s for provider %s", provider_type, identity_provider)
    return 302, {"Location": redirect_url, "Content-Type": "text/html"}, b""


def _named_domain(pool, host):
    """The pool's domain a request's host names, a custom domain exactly and a prefix domain as its first label, or
    None. MiniStack serves every domain on one host."""
    host = (host or "").split(":")[0].lower()
    domains = {d.lower() for d in (pool or {}).get("_managed_login_versions") or {}}
    if host in domains:
        return host
    label = host.split(".", 1)[0]
    return label if label in domains else None


def _managed_login(pool, headers):
    """Whether the request is served by managed login (version 2) rather than the classic hosted UI: the domain
    its host names, else any of the pool's."""
    versions = {d.lower(): v for d, v in (pool.get("_managed_login_versions") or {}).items()}
    domain = _named_domain(pool, next((v for k, v in (headers or {}).items() if k.lower() == "host"), ""))
    return versions[domain] == 2 if domain else 2 in versions.values()


def _error_page_redirect(error, client_id):
    """Managed login's redirect to its /error page."""
    return 302, {"Location": f"/error?{urlencode({'error': error, 'client_id': client_id})}",
                 "Cache-Control": "no-store"}, b""


def handle_error_page(method, path, headers, query_params):
    """GET /error, the page managed login sends a refused request to."""
    return _hosted_error_page(_qp(query_params, "error"))


def _cimd_authorize_refusal(query_params, headers):
    """What AWS answers an authorize request whose client_id is a metadata address it does not accept as sent, or
    None: its /error page until the redirect URI is known to be the document's, then a redirect with the error.
    The classic hosted UI accepts no metadata address."""
    response_type, redirect_uri = _qp(query_params, "response_type"), _qp(query_params, "redirect_uri")
    if not response_type:
        return _hosted_error_page("Required parameters missing")
    client_id = _qp(query_params, "client_id")
    _pid, pool, client = _find_pool_by_client_id(client_id)
    grant = {"code": "authorization_code", "token": "implicit"}.get(response_type)
    if not client or not grant or not _managed_login(pool, headers):
        return _error_page_redirect("invalid_request", client_id)
    if grant not in client["_cimd_grants"]:
        return _error_page_redirect("unauthorized_client", client_id)
    if not _redirect_uri_allowed(client, redirect_uri):
        return _error_page_redirect("redirect_mismatch", client_id)
    if response_type != "code":
        return None
    pkce = _pkce_refusal(_qp(query_params, "code_challenge"), _qp(query_params, "code_challenge_method"))
    if "code" not in (client.get("AllowedOAuthFlows") or []):
        error, description = "invalid_request", "unauthorized_client"
    elif _unallowed_scope(client, _qp(query_params, "scope")):
        error, description = "invalid_scope", "invalid_scope"
    elif pkce:
        error, description = "invalid_request", pkce
    else:
        return None
    location = _error_location(redirect_uri, _qp(query_params, "state"), description, error)
    return 302, {"Location": location, "Cache-Control": "no-store"}, b""


def handle_oauth2_authorize(method, path, headers, query_params):
    """GET /oauth2/authorize — if identity_provider is given, redirect to external IdP;
    otherwise show managed login form."""
    _hosted_ui_host.set((headers or {}).get("host", ""))
    if _is_metadata_url(_qp(query_params, "client_id")):
        refusal = _cimd_authorize_refusal(query_params, headers)
        if refusal:
            return refusal
    # Federation redirect (SAML / OIDC external IdP)
    identity_provider = _qp(query_params, "identity_provider")
    if identity_provider and identity_provider != "COGNITO":  # COGNITO names the pool's own sign-in page
        return _oauth2_authorize_federation(query_params)
    # A client whose only provider is an external one goes straight to it (recorded on AWS, eu-north-1).
    _pid, sole_pool, sole_client = _find_pool_by_client_id(_qp(query_params, "client_id"))
    sole = (sole_client or {}).get("SupportedIdentityProviders") or []
    if (not identity_provider and len(sole) == 1 and sole[0] != "COGNITO"
            and sole[0] in (sole_pool or {}).get("_identity_providers", {})):
        return _oauth2_authorize_federation({**query_params, "identity_provider": sole[0]})

    # Managed login UI
    client_id = _qp(query_params, "client_id")
    redirect_uri = _qp(query_params, "redirect_uri")
    response_type = _qp(query_params, "response_type")
    scope = _qp(query_params, "scope")
    state = _qp(query_params, "state")
    code_challenge = _qp(query_params, "code_challenge")
    code_challenge_method = _qp(query_params, "code_challenge_method")
    nonce = _qp(query_params, "nonce")

    if response_type != "code":
        return _oauth2_error("unsupported_response_type", "Only response_type=code is supported.")

    if not client_id:
        return _oauth2_error("invalid_request", "client_id is required.")

    pool_id, pool, client = _find_pool_by_client_id(client_id)
    if not pool:
        return _oauth2_error("invalid_client", f"Client {client_id} not found.")

    if "code" not in client.get("AllowedOAuthFlows", []):
        return _oauth2_error("unauthorized_client", "Client is not allowed to use the code flow.")

    # Validate redirect_uri
    if not redirect_uri:
        redirect_uri = client.get("DefaultRedirectURI", "")
    if not redirect_uri:
        return _oauth2_error("invalid_request", "redirect_uri is required.")
    if not _redirect_uri_allowed(client, redirect_uri):
        return _oauth2_error("invalid_request", f"redirect_uri is not allowed: {redirect_uri}")
    invalid_scope = _invalid_scope_redirect(client, redirect_uri, scope, state)
    if invalid_scope:
        return invalid_scope
    pkce_error = _pkce_error_redirect(redirect_uri, code_challenge, code_challenge_method, state)
    if pkce_error:
        return pkce_error

    # Managed login binds an RFC 8707 resource and honors prompt; the classic hosted UI ignores both.
    managed = _managed_login(pool, headers)
    resource = _qp(query_params, "resource") if managed else ""
    prompt = _qp(query_params, "prompt").split() if managed else []
    # A live sign-in session of this pool skips the form for any of its clients, unless prompt=login (AWS capture).
    session_user = _hosted_session_user(headers, pool_id)
    if not session_user and "none" in prompt:
        sep = "&" if "?" in redirect_uri else "?"
        location = f"{redirect_uri}{sep}error=login_required&error_description=Login+required"
        if state:
            location += f"&state={quote(state)}"
        return 302, {"Location": location, "Cache-Control": "no-store"}, b""
    if session_user and "login" not in prompt:
        return _issue_auth_code_redirect(client_id, pool_id, redirect_uri, scope, session_user, nonce,
                                         code_challenge, code_challenge_method, state, resource=resource,
                                         from_session=True)
    if _use_choice_based_ui(client):
        html_body = _username_page_html(
            client_id, redirect_uri, scope, state, response_type,
            code_challenge, code_challenge_method, nonce, resource=resource,
        )
    else:
        html_body = _login_page_html(
            client_id, redirect_uri, scope, state, response_type,
            code_challenge, code_challenge_method, nonce, resource=resource,
        )
    return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")


# -- /saml2/idpresponse (POST) ---------------------------------------------

def _saml2_idp_response(body: bytes, query_params):
    """POST /saml2/idpresponse — receive SAML assertion, create user, redirect with auth code."""
    # Parse form-encoded body
    form = {}
    if body:
        try:
            parsed = parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
            form = {k: v[0] for k, v in parsed.items()}
        except Exception:
            pass

    saml_response_b64 = form.get("SAMLResponse", "")
    relay_state = form.get("RelayState", "")

    if not saml_response_b64:
        logger.warning("Cognito SAML callback: missing `SAMLResponse` form field")
        return error_response_json("InvalidParameterException",
                                   "SAML callback missing `SAMLResponse` form field.", 400)

    # Look up relay context
    relay = _auth_codes.pop(relay_state, None)
    if not relay or relay.get("type") != "relay":
        logger.warning(
            "Cognito SAML callback: no matching relay for RelayState=%s (expired after %ds, "
            "already consumed, or never issued by /oauth2/authorize). "
            "Re-start the federated login flow from /oauth2/authorize.",
            relay_state, _AUTH_CODE_TTL,
        )
        return error_response_json(
            "InvalidParameterException",
            "SAML callback `RelayState` does not match any pending authorize flow "
            "(expired, already consumed, or unknown).",
            400,
        )

    pool_id = relay["pool_id"]
    client_id = relay["client_id"]
    redirect_uri = relay["redirect_uri"]
    state = relay.get("state", "")
    provider_name = relay["provider_name"]

    pool = _get_pool_unscoped(pool_id)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"User pool {pool_id} not found.", 400)

    provider = pool.get("_identity_providers", {}).get(provider_name)
    if not provider:
        return error_response_json("ResourceNotFoundException",
                                   f"Identity provider {provider_name} not found.", 400)

    # Parse SAML assertion
    try:
        saml_data = _parse_saml_response(saml_response_b64)
    except Exception as e:
        logger.warning("Cognito: failed to parse SAML response: %s", e)
        return error_response_json("InvalidParameterException", f"Failed to parse SAML response: {e}", 400)

    name_id = saml_data.get("name_id")
    if not name_id:
        return error_response_json("InvalidParameterException", "SAML assertion missing NameID.", 400)

    # Apply attribute mapping: IdP claim name → Cognito attribute name
    attr_mapping = provider.get("AttributeMapping", {})
    reverse_mapping = {v: k for k, v in attr_mapping.items()}  # IdP claim → Cognito attr
    try:
        to_map = _apply_inbound_federation_trigger(
            pool_id, client_id, name_id, provider_name, "SAML",
            {"samlResponse": saml_data["attributes"]})
        idp_attrs = (_drop_unmapped_reserved_claims(to_map, attr_mapping) if to_map
                     else dict(saml_data.get("attributes", {})))
    except _InboundFederationRejected as e:
        logger.info("Cognito: InboundFederation Lambda rejected SAML sign-in for %s: %s",
                    name_id, e)
        return error_response_json("UserLambdaValidationException", str(e), 400)
    user_attrs = {}
    for idp_claim, value in idp_attrs.items():
        cognito_attr = reverse_mapping.get(idp_claim, idp_claim)
        user_attrs[cognito_attr] = value

    # Create or update federated user. A profile linked ahead of this first
    # sign-in wins over minting a new `{Provider}_id` one (#1499).
    username = (_linked_username_for_federation(pool, provider_name, name_id, user_attrs)
                or f"{provider_name}_{name_id}")
    existing_user = pool["_users"].get(username)
    now = _now_epoch()

    if existing_user:
        sub = _merge_federated_attrs(existing_user, user_attrs, now)
    else:
        sub = new_uuid()
        if "email" not in user_attrs:
            user_attrs["email"] = name_id if "@" in name_id else ""
        try:
            presignup = _apply_presignup_trigger(pool_id, client_id, username, user_attrs)
        except _PreSignUpRejected as e:
            logger.info("Cognito: PreSignUp Lambda rejected SAML federation sign-up for %s: %s",
                        username, e)
            return error_response_json("UserLambdaValidationException", str(e), 400)
        # A PreSignUp link (AdminLinkProviderForUser) signs in as the linked profile.
        linked_username = _linked_username_for_federation(
            pool, provider_name, name_id, user_attrs)
        if linked_username:
            username = linked_username
            if not user_attrs.get("email"):
                user_attrs.pop("email", None)  # placeholder must not blank the profile's email
            sub = _merge_federated_attrs(pool["_users"][username], user_attrs, now)
        else:
            if presignup["autoVerifyEmail"] and "email" in user_attrs:
                user_attrs["email_verified"] = "true"
            if presignup["autoVerifyPhone"] and "phone_number" in user_attrs:
                user_attrs["phone_number_verified"] = "true"
            user_attrs["sub"] = sub
            user = {
                "Username": username,
                "Attributes": _dict_to_attr_list(user_attrs),
                "UserCreateDate": now,
                "UserLastModifiedDate": now,
                "Enabled": True,
                "UserStatus": "EXTERNAL_PROVIDER",
                "MFAOptions": [],
                "_password": "",
                "_groups": [],
                "_tokens": [],
            }
            pool["_users"][username] = user
            pool["EstimatedNumberOfUsers"] = len(pool["_users"])
            _start_federated_profile(pool, pool_id, user, provider_name, name_id)

    # Generate authorization code
    _cleanup_expired_relay_codes()
    code = secrets.token_urlsafe(32)
    _auth_codes[code] = {
        "type": "code",
        "pool_id": pool_id,
        "client_id": client_id,
        "username": username,
        "sub": sub,
        "redirect_uri": redirect_uri,
        "scopes": relay.get("scope", "openid"),
        "nonce": relay.get("nonce", ""),
        **{k: relay[k] for k in ("code_challenge", "code_challenge_method", "app_client_id") if k in relay},
        "created_at": time.time(),
    }

    # Redirect to app callback
    params = {"code": code}
    if state:
        params["state"] = state
    location = redirect_uri + ("&" if "?" in redirect_uri else "?") + urlencode(params)
    logger.info("Cognito: SAML IdP response — user %s created/updated, redirecting to app", username)
    return 302, {"Location": location, "Content-Type": "text/html"}, b""


# -- /oauth2/idpresponse (GET/POST) -----------------------------------------

def _decode_id_token_unverified(id_token: str) -> dict:
    """Decode a JWT id_token payload without verifying its signature.

    Matches MiniStack's wider stance on emulator-side crypto checks: we don't
    verify SigV4 on AWS requests and we don't verify SAML response signatures
    on `/saml2/idpresponse`, so we don't verify OIDC id_token signatures here
    either. The threat model for a local emulator is developer testing, not
    token forgery, and adding a JWKS fetch + RS256 verify would be inconsistent
    with the rest of the codebase. Documented gap from real AWS Cognito.
    """
    parts = id_token.split(".")
    if len(parts) < 2:
        raise ValueError("id_token is not a JWT (expected at least header.payload)")
    payload_b64 = parts[1]
    payload_b64 += "=" * (-len(payload_b64) % 4)  # base64url padding
    payload_bytes = base64.urlsafe_b64decode(payload_b64.encode("ascii"))
    return json.loads(payload_bytes.decode("utf-8"))


def _error_location(redirect_uri: str, app_state: str, description: str, error: str = "invalid_request") -> str:
    params = [("error_description", description)] + ([("state", app_state)] if app_state else []) + \
        [("error", error)]
    sep = "&" if "?" in redirect_uri else "?"
    return f"{redirect_uri}{sep}{urlencode(params)}"


def _federation_error_redirect(redirect_uri: str, app_state: str, description: str):
    return 302, {"Location": _error_location(redirect_uri, app_state, description), "Content-Type": "text/html"}, b""


def _oauth2_idp_response(method, body, query_params):
    """GET/POST /oauth2/idpresponse — external OIDC IdP callback.

    Mirrors `_saml2_idp_response` for the OIDC `authorization_code` flow:
    the IdP redirects back to MiniStack with `code` and `state` in the query
    string (or POST body, depending on the IdP's `response_mode`). MiniStack
    exchanges the code for tokens at the IdP's `token_url`, decodes the
    returned id_token (no signature verification — see
    `_decode_id_token_unverified`), provisions or refreshes the federated
    user, and redirects to the app's `redirect_uri` with a MiniStack-issued
    authorization code so the app's existing `/oauth2/token` flow continues
    to work.
    """
    import urllib.error

    # Pull `code` + `state` from query string first, then POST form body.
    code = _qp(query_params, "code")
    state = _qp(query_params, "state")
    if (not code or not state) and body and method == "POST":
        try:
            form = parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
            code = code or (form.get("code", [""])[0])
            state = state or (form.get("state", [""])[0])
        except Exception:
            pass

    if not code:
        logger.warning("Cognito OIDC callback: missing `code` query param")
        return error_response_json("InvalidParameterException",
                                   "OIDC callback missing `code` query parameter.", 400)
    if not state:
        logger.warning("Cognito OIDC callback: missing `state` query param")
        return error_response_json("InvalidParameterException",
                                   "OIDC callback missing `state` query parameter.", 400)

    relay = _auth_codes.pop(state, None)
    if not relay or relay.get("type") != "relay":
        logger.warning(
            "Cognito OIDC callback: no matching relay for state=%s (expired after %ds, "
            "already consumed, or never issued by /oauth2/authorize). "
            "Re-start the federated login flow from /oauth2/authorize.",
            state, _AUTH_CODE_TTL,
        )
        return error_response_json(
            "InvalidParameterException",
            "OIDC callback `state` does not match any pending authorize flow "
            "(expired, already consumed, or unknown).",
            400,
        )

    pool_id = relay["pool_id"]
    client_id = relay["client_id"]
    redirect_uri = relay["redirect_uri"]
    app_state = relay.get("state", "")
    provider_name = relay["provider_name"]

    pool = _get_pool_unscoped(pool_id)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"User pool {pool_id} not found.", 400)

    provider = pool.get("_identity_providers", {}).get(provider_name)
    if not provider or provider.get("ProviderType", "") != "OIDC":
        return error_response_json("ResourceNotFoundException",
                                   f"OIDC provider {provider_name} not found.", 400)

    details = provider.get("ProviderDetails", {})
    token_url = _oidc_endpoint(details, "token_url")
    if not token_url:
        return error_response_json("InvalidParameterException",
                                   "OIDC provider has no token_url and none was discovered from its oidc_issuer.", 400)

    oidc_client_id = details.get("client_id", "")
    oidc_client_secret = details.get("client_secret", "")

    # Exchange code for tokens at the IdP's token endpoint.
    token_body = urlencode({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": _oidc_callback_url(pool),
        "client_id": oidc_client_id,
        "client_secret": oidc_client_secret,
    }).encode("ascii")
    req = urllib.request.Request(
        token_url,
        data=token_body,
        headers={"Content-Type": "application/x-www-form-urlencoded",
                 "Accept": "application/json"},
        method="POST",
    )
    try:
        _resp, token_data = _fetch_json(req)
    except urllib.error.HTTPError as exc:
        # The refusal goes back to the app: "<provider> Error - <status> <error> <error_description>".
        logger.warning("Cognito: OIDC token exchange failed: HTTP %s — %s", exc.code, exc.reason)
        try:
            answer = json.loads(exc.read().decode("utf-8"))
        except (ValueError, UnicodeDecodeError, OSError):
            answer = None
        detail = (" ".join(str(answer[k]) for k in ("error", "error_description") if answer.get(k))
                  if isinstance(answer, dict) else "") or "error getting token"
        return _federation_error_redirect(redirect_uri, app_state, f"{provider_name} Error - {exc.code} {detail}")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        # A token endpoint that cannot be reached is described by its host (recorded on AWS, eu-north-1).
        logger.warning("Cognito: OIDC token exchange failed: %s", exc)
        return _federation_error_redirect(redirect_uri, app_state, urlparse(token_url).hostname or token_url)
    except ValueError as exc:
        return error_response_json("InvalidParameterException",
                                   f"OIDC token endpoint returned non-JSON: {exc}", 400)

    id_token = token_data.get("id_token", "")
    access_token = token_data.get("access_token", "")
    if not id_token:
        return error_response_json("InvalidParameterException",
                                   "OIDC token response missing id_token.", 400)

    try:
        claims = _decode_id_token_unverified(id_token)
    except (ValueError, json.JSONDecodeError, base64.binascii.Error) as exc:
        return error_response_json("InvalidParameterException",
                                   f"Could not decode id_token: {exc}", 400)

    # Apply attribute mapping (IdP claim → Cognito attribute), same shape
    # as the SAML branch.
    attr_mapping = provider.get("AttributeMapping", {})
    reverse_mapping = {v: k for k, v in attr_mapping.items()}
    try:
        to_map = _apply_inbound_federation_trigger(
            pool_id, client_id, claims.get('sub') or claims.get('email') or '',
            provider_name, "OIDC", {"idToken": claims})
    except _InboundFederationRejected as e:
        logger.info("Cognito: InboundFederation Lambda rejected OIDC sign-in for %s: %s",
                    claims.get("sub"), e)
        return error_response_json("UserLambdaValidationException", str(e), 400)
    if to_map:
        idp_claims = _drop_unmapped_reserved_claims(to_map, attr_mapping)
    else:
        # Only the claims the attribute mapping names reach the user (recorded on AWS, eu-north-1).
        idp_claims = {}
        for k, v in claims.items():
            if k in reverse_mapping:
                value = _federation_claim_value(v)
                if value is not None:
                    idp_claims[k] = value
    user_attrs = {}
    for idp_claim, value in idp_claims.items():
        user_attrs[reverse_mapping.get(idp_claim, idp_claim)] = value

    # Stable identifier: prefer `sub` from id_token, fall back to `email` or
    # a generated UUID so users can be re-found on subsequent logins.
    name_id = (claims.get("sub")
               or claims.get("email")
               or user_attrs.get("email")
               or "")
    if not name_id:
        return error_response_json("InvalidParameterException",
                                   "OIDC id_token has no `sub` or `email` claim.", 400)

    username = (_linked_username_for_federation(pool, provider_name, name_id, user_attrs)
                or f"{provider_name}_{name_id}")
    existing_user = pool["_users"].get(username)
    now = _now_epoch()

    if existing_user:
        sub = _merge_federated_attrs(existing_user, user_attrs, now)
    else:
        sub = new_uuid()
        if "email" not in user_attrs and "@" in name_id:
            user_attrs["email"] = name_id
        if "email" in user_attrs and "email_verified" not in attr_mapping:
            # A mapped email starts unverified unless the mapping names email_verified (recorded on AWS).
            user_attrs["email_verified"] = "false"
        try:
            presignup = _apply_presignup_trigger(pool_id, client_id, username, user_attrs)
        except _PreSignUpRejected as e:
            logger.info("Cognito: PreSignUp Lambda rejected OIDC federation sign-up for %s: %s",
                        username, e)
            return error_response_json("UserLambdaValidationException", str(e), 400)
        # A PreSignUp link (AdminLinkProviderForUser) signs in as the linked profile.
        linked_username = _linked_username_for_federation(
            pool, provider_name, name_id, user_attrs)
        if linked_username:
            username = linked_username
            sub = _merge_federated_attrs(pool["_users"][username], user_attrs, now)
        else:
            if presignup["autoVerifyEmail"] and "email" in user_attrs:
                user_attrs["email_verified"] = "true"
            if presignup["autoVerifyPhone"] and "phone_number" in user_attrs:
                user_attrs["phone_number_verified"] = "true"
            user_attrs["sub"] = sub
            user = {
                "Username": username,
                "Attributes": _dict_to_attr_list(user_attrs),
                "UserCreateDate": now,
                "UserLastModifiedDate": now,
                "Enabled": True,
                "UserStatus": "EXTERNAL_PROVIDER",
                "MFAOptions": [],
                "_password": "",
                "_groups": [],
                "_tokens": [],
            }
            pool["_users"][username] = user
            pool["EstimatedNumberOfUsers"] = len(pool["_users"])
            _start_federated_profile(pool, pool_id, user, provider_name, name_id)

    # Issue MiniStack auth code so the app's /oauth2/token call works.
    _cleanup_expired_relay_codes()
    ms_code = secrets.token_urlsafe(32)
    _auth_codes[ms_code] = {
        "type": "code",
        "pool_id": pool_id,
        "client_id": client_id,
        "username": username,
        "sub": sub,
        "redirect_uri": redirect_uri,
        "scopes": relay.get("scope", "openid"),
        "nonce": relay.get("nonce", ""),
        **{k: relay[k] for k in ("code_challenge", "code_challenge_method", "app_client_id") if k in relay},
        "created_at": time.time(),
        "_oidc_access_token": access_token,  # kept for /oauth2/userInfo passthrough
    }

    params = {"code": ms_code}
    if app_state:
        params["state"] = app_state
    location = redirect_uri + ("&" if "?" in redirect_uri else "?") + urlencode(params)
    logger.info("Cognito: OIDC IdP response — user %s created/updated, redirecting to app", username)
    return 302, {"Location": location, "Content-Type": "text/html"}, b""


# -- /login (POST) ----------------------------------------------------------

def _hosted_mfa_kind(pool, user):
    """The page a hosted UI sign-in shows after the password: "verify" (TOTP),
    "sms", "setup" (TOTP enrolment, only where the pool requires MFA and allows
    TOTP), or None for the authorization code."""
    mfa = pool.get("MfaConfiguration", "OFF")
    if mfa == "OFF":
        return None
    enabled = user.get("_mfa_enabled") or []
    totp = bool(user.get("_totp_secret")) and ("SOFTWARE_TOKEN_MFA" in enabled or user.get("_totp_hosted")
                                               or mfa == "ON")
    sms = "SMS_MFA" in enabled
    if totp and sms:
        return "sms" if user.get("_preferred_mfa") == "SMS_MFA" else "verify"
    if totp:
        return "verify"
    if sms:
        return "sms"
    if mfa != "ON":
        return None
    if (pool.get("SoftwareTokenMfaConfiguration") or {}).get("Enabled"):
        return "setup"
    if (_attr_list_to_dict(user.get("Attributes", [])).get("phone_number")
            and (pool.get("SmsMfaConfiguration") or pool.get("SmsConfiguration"))):
        return "sms"
    # MFA is required and the user has no factor they can use or set up: AWS refuses the sign-in.
    return "unavailable"


def _hosted_mfa_prompt(session, user):
    if session["kind"] == "sms":
        phone = _attr_list_to_dict(user.get("Attributes", [])).get("phone_number", "")
        return f"Enter the code that was sent by sms to {_masked_phone(phone)}."
    return f"Please enter the code from {user.get('_totp_device_name') or 'your passcode app'}."


def _finish_password_sign_in(pool, pool_id, user, oauth):
    """After a hosted UI password: the MFA challenge or enrolment page, or the authorization code."""
    kind = _hosted_mfa_kind(pool, user)
    if kind == "unavailable":
        return _hosted_error_page("MFA is required and no MFA method is available for this user.")
    if kind:
        now = time.time()
        for stale in [t for t, s in _pending_hosted_mfa.items() if s["expires_at"] < now]:
            _pending_hosted_mfa.pop(stale, None)
        client = _app_client(pool, oauth.get("client_id"))
        token = secrets.token_urlsafe(24)
        session = _pending_hosted_mfa[token] = {
            **{k: oauth.get(k, "") for k in _HOSTED_OAUTH_FIELDS}, "pool_id": pool_id,
            "username": user["Username"], "kind": kind,
            "secret": base64.b32encode(secrets.token_bytes(32)).decode().rstrip("=") if kind == "setup" else None,
            "expires_at": now + client.get("AuthSessionValidity", 3) * 60,
        }
        if kind == "setup":
            return _html_page(_mfa_setup_page_html(token, session))
        return _html_page(_mfa_page_html(token, session, _hosted_mfa_prompt(session, user)))
    return _issue_auth_code_redirect(
        oauth["client_id"], pool_id, oauth["redirect_uri"], oauth["scope"], user["Username"],
        oauth.get("nonce", ""), oauth.get("code_challenge", ""), oauth.get("code_challenge_method", ""),
        oauth.get("state", ""), resource=oauth.get("resource", ""))


def _totp_matching_step(secret_b32, user_code):
    """The 30-second step whose code `user_code` is, within the drift `_totp_matches` allows, or None."""
    if not secret_b32 or not isinstance(user_code, str):
        return None
    now_step = int(time.time() // 30)
    try:
        return next((step for step in (now_step - 1, now_step, now_step + 1)
                     if hmac.compare_digest(_totp_code_at(secret_b32, step), user_code)), None)
    except Exception:
        return None


# AWS's lockout for failed sign-in attempts, which it applies to MFA codes: after five failures the user is locked
# for 2^(n-5) seconds, up to about 15 minutes. Attempts while locked don't count; a success, or 15 quiet minutes
# after a lockout, resets it.
_MFA_LOCKOUT_AFTER = 5
_MFA_LOCKOUT_MAX_SECONDS = 900


def _mfa_locked(user, now):
    if (user.get("_mfa_failures", 0) >= _MFA_LOCKOUT_AFTER
            and now - user.get("_mfa_last_failure", 0) >= _MFA_LOCKOUT_MAX_SECONDS):
        _mfa_reset(user)
    return now < user.get("_mfa_locked_until", 0)


def _mfa_failed(user, now):
    failures = user["_mfa_failures"] = user.get("_mfa_failures", 0) + 1
    user["_mfa_last_failure"] = now
    if failures >= _MFA_LOCKOUT_AFTER:
        user["_mfa_locked_until"] = now + min(2 ** min(failures - _MFA_LOCKOUT_AFTER, 10), _MFA_LOCKOUT_MAX_SECONDS)


def _mfa_reset(user):
    for key in ("_mfa_failures", "_mfa_last_failure", "_mfa_locked_until"):
        user.pop(key, None)


def _handle_hosted_mfa_submit(mfa_token, form):
    """The MFA challenge or enrolment page's submission. TOTP codes are checked
    for real, as for the API; an SMS code is accepted as the API's SMS_MFA
    challenge accepts it."""
    session = _pending_hosted_mfa.get(mfa_token)
    if not session or session["expires_at"] < time.time():
        _pending_hosted_mfa.pop(mfa_token, None)
        oauth = session or _extract_oauth_form_params(form)
        if oauth.get("client_id"):
            return _sign_in_again(oauth)
        return _oauth2_error("invalid_request", "Session has expired. Please sign in again.")
    pool = _get_pool_unscoped(session["pool_id"])
    user = _resolve_user(pool, session["username"])[0] if pool else None
    if not user:
        _pending_hosted_mfa.pop(mfa_token, None)
        return _oauth2_error("invalid_request", "Session has expired. Please sign in again.")
    kind = session["kind"]

    def again(message):
        if kind == "setup":
            return _html_page(_mfa_setup_page_html(mfa_token, session, message))
        return _html_page(_mfa_page_html(mfa_token, session, _hosted_mfa_prompt(session, user), message))

    status_error = _hosted_ui_user_status_error(user)
    if status_error:
        return again(status_error)
    if kind == "setup":
        if not _totp_matches(session["secret"], form.get("userCode", "").strip()):
            return again("Invalid or expired code entered. Try again.")
        user["_totp_secret"] = session["secret"]
        user["_totp_hosted"] = True
        user.pop("_totp_pending_secret", None)
        device_name = form.get("friendlyDeviceName", "").strip()
        if device_name:
            user["_totp_device_name"] = device_name
        else:
            user.pop("_totp_device_name", None)
    elif kind == "verify":
        code = form.get("authentication_code", "").strip()
        if not code:
            return again("Missing required parameter SOFTWARE_TOKEN_MFA_CODE")
        now = time.time()
        if _mfa_locked(user, now):
            return again("Too many invalid credentials attempts. User temporarily locked. "
                         "Please try again after few seconds.")
        step = _totp_matching_step(user.get("_totp_secret"), code)
        if step is None:
            _mfa_failed(user, now)
            return again("The code entered is invalid, please try again.")
        if step == user.get("_totp_used_step"):
            return again("Your software token has already been used once.")
        user["_totp_used_step"] = step
        _mfa_reset(user)
    del _pending_hosted_mfa[mfa_token]
    return _issue_auth_code_redirect(
        session["client_id"], session["pool_id"], session["redirect_uri"], session["scope"], user["Username"],
        session["nonce"], session["code_challenge"], session["code_challenge_method"], session["state"],
        resource=session.get("resource", ""))


def handle_forgot_password_page(method, path, headers, query_params):
    """GET /forgotPassword — the page the sign-in page's "Forgot your password?"
    link opens. AWS sends a bad request to /error with a 302; it is rendered here."""
    oauth = {k: _qp(query_params, k) for k in _HOSTED_OAUTH_FIELDS}
    _hosted_ui_host.set((headers or {}).get("host", ""))
    _pool_id, pool, client = _find_pool_by_client_id(oauth["client_id"])
    if not pool:
        return _oauth2_error("invalid_client", f"Client {oauth['client_id']} not found.")
    if not _redirect_uri_allowed(client, oauth["redirect_uri"]):
        return _hosted_error_page("redirect_mismatch")
    if oauth["response_type"] != "code":
        return _hosted_error_page("unauthorized_client")
    return _html_page(_forgot_password_page_html(oauth, "email" in (pool.get("UsernameAttributes") or [])))


def _hosted_reset_refused(user):
    """Whether the hosted UI refuses to send this user a reset code, as it does an unknown one."""
    if user is None or not user.get("Enabled", True) or user.get("UserStatus") == "FORCE_CHANGE_PASSWORD":
        return True
    attrs = _attr_list_to_dict(user.get("Attributes", []))
    return not attrs.get("email") or str(attrs.get("email_verified", "")).lower() != "true"


def _handle_forgot_password_submit(form):
    oauth = _extract_oauth_form_params(form)
    _pool_id, pool, _client = _find_pool_by_client_id(oauth["client_id"])
    if not pool:
        return _oauth2_error("invalid_client", f"Client {oauth['client_id']} not found.")
    username = form.get("username", "")
    if _hosted_reset_refused(_resolve_user(pool, username)[0]):
        if not _hides_user_existence(pool, oauth["client_id"]):
            return _html_page(_forgot_password_page_html(
                oauth, "email" in (pool.get("UsernameAttributes") or []),
                "Could not reset password for the account, please contact support or try again"))
        destination = _masked_destination(username)
    else:
        _status, _, body = _forgot_password({"ClientId": _client["ClientId"], "Username": username})
        destination = json.loads(body)["CodeDeliveryDetails"]["Destination"]
    return _html_page(_confirm_forgot_password_page_html(oauth, username, destination, "EMAIL"))


def _handle_confirm_forgot_password_submit(form):
    """The confirm page's submission, refused in AWS's order: a password
    mismatch, then the code (checked under AUTH=true only, as for the API),
    then the password policy."""
    oauth = _extract_oauth_form_params(form)
    _pool_id, pool, _client = _find_pool_by_client_id(oauth["client_id"])
    if not pool:
        return _oauth2_error("invalid_client", f"Client {oauth['client_id']} not found.")
    username, password, code = form.get("username", ""), form.get("password", ""), form.get("code", "").strip()
    destination, medium = form.get("destination", ""), form.get("deliveryMedium", "")

    def again(message, destination=destination, medium=medium):
        return _html_page(_confirm_forgot_password_page_html(oauth, username, destination, medium, message))

    if password != form.get("confirmPassword", ""):
        return again("Password does not match the confirm password.", destination=medium, medium=destination)
    invalid_code = "Invalid verification code provided, please try again."
    from ministack.app import AUTH
    if AUTH:
        user = _resolve_user(pool, username)[0]
        if user is None or _code_error(user.get("_reset_code"), code):
            return again(invalid_code)
    policy = _password_policy_errors(pool, password)
    if policy:
        reason = "Password not long enough" if policy[0].startswith("Password must have length") else policy[0]
        return again(f"Password does not conform to policy: {reason}")
    status, _, _body = _confirm_forgot_password(
        {"ClientId": _client["ClientId"], "Username": username, "ConfirmationCode": code, "Password": password})
    if status >= 400:
        return again(invalid_code)
    return _sign_in_again(oauth)


def _session_cookie(token=None):
    """The `cognito` session cookie as AWS sets it on a managed-login sign-in, or as /logout clears it (AWS capture);
    `_cookie_domain` adds the Domain."""
    if not token:
        return 'cognito=""; Expires=Thu, 01-Jan-1970 00:00:10 GMT; Path=/; Secure; HttpOnly; SameSite=Lax'
    expires = time.strftime("%a, %d-%b-%Y %H:%M:%S GMT", time.gmtime(time.time() + _HOSTED_SESSION_TTL))
    return (f"cognito={token}; Version=1; Max-Age={_HOSTED_SESSION_TTL}; Expires={expires}; Path=/; Secure; "
            "HttpOnly; SameSite=Lax")


def _cookie_domain(response, headers):
    """Scope a `cognito` Set-Cookie to the host the browser used, as AWS scopes it to the domain's host."""
    status, out, body = response
    cookie = (out or {}).get("Set-Cookie", "")
    host = ((headers or {}).get("host") or "").strip()
    if cookie.startswith("cognito=") and re.fullmatch(r"[A-Za-z0-9.-]+(:\d+)?|\[[0-9A-Fa-f:.]+\](:\d+)?", host):
        host = host.rsplit("]", 1)[0] + "]" if host.startswith("[") else host.split(":", 1)[0]
        name_value, rest = cookie.split("; ", 1)
        if rest.startswith("Version=1; "):
            name_value, rest = f"{name_value}; Version=1", rest[len("Version=1; "):]
        out = {**out, "Set-Cookie": f"{name_value}; Domain={host}; {rest}"}
    return status, out, body


def _session_token(headers):
    """The value of the request's last `cognito` cookie, or "". SimpleCookie would drop it with another site's cookie it
    can't parse, and leave a browser signed in after /logout."""
    cookies = re.findall(r'(?:^|;)\s*cognito="?([^;"]*)', (headers or {}).get("cookie") or "")
    return cookies[-1].strip() if cookies else ""


def _hosted_session_user(headers, pool_id):
    """The username of a live sign-in session of ``pool_id`` the request's `cognito` cookie carries, or None."""
    token = _session_token(headers)
    session = _hosted_sessions.get(token) if token else None
    if not session:
        return None
    if time.time() >= session["expires_at"]:
        _hosted_sessions.pop(token, None)
        return None
    if session["pool_id"] != pool_id:
        return None
    user = (_user_pools.get(pool_id) or {}).get("_users", {}).get(session["username"])
    if not user or not user.get("Enabled", True):
        return None
    return session["username"]


def _issue_auth_code_redirect(client_id, pool_id, redirect_uri, scope, username, nonce,
                               code_challenge, code_challenge_method, state, resource="", from_session=False):
    """Mint an authorization code and build the 302 redirect response for the Hosted UI. A sign-in (not a session
    reuse) also sets the `cognito` session cookie."""
    client = _pool_client(_get_pool_unscoped(pool_id), client_id) or {}
    if not _redirect_uri_allowed(client, redirect_uri):
        return _oauth2_error("invalid_request", f"redirect_uri is not allowed: {redirect_uri}")
    pkce_error = _pkce_error_redirect(redirect_uri, code_challenge, code_challenge_method, state)
    if pkce_error:
        return pkce_error
    user = (_user_pools.get(pool_id) or {}).get("_users", {}).get(username)
    try:
        if user and not from_session:
            _apply_postauth_trigger(pool_id, client_id, user, None)
    except (_PreTokenRejected, _PreTokenUnavailable, _PostAuthenticationInvalid) as e:
        # No code: AWS sends the browser back to /login, which answers 401 with the trigger's error (eu-north-1, 2026-11-20).
        page = _login_page_html(client_id, redirect_uri, scope, state, "code", code_challenge, code_challenge_method,
                                nonce, resource, error_message=str(e))
        return 401, {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"}, page.encode("utf-8")
    code = _generate_auth_code()
    _authorization_codes[code] = {
        "client_id": client_id,
        "pool_id": pool_id,
        "redirect_uri": redirect_uri,
        "scope": scope,
        "username": username,
        "nonce": nonce,
        "code_challenge": code_challenge,
        "code_challenge_method": code_challenge_method,
        "resource": resource,
        "expires_at": time.time() + 300,
        **_cimd_binding(_user_pools.get(pool_id), client_id),
    }

    sep = "&" if "?" in redirect_uri else "?"
    location = f"{redirect_uri}{sep}code={quote(code)}"
    if state:
        location += f"&state={quote(state)}"

    headers = {"Location": location, "Cache-Control": "no-store"}
    if not from_session:
        now = time.time()
        for stale in [t for t, rec in _hosted_sessions.items() if now >= rec["expires_at"]]:
            _hosted_sessions.pop(stale, None)
        token = secrets.token_urlsafe(32)
        _hosted_sessions[token] = {"pool_id": pool_id, "username": username, "expires_at": now + _HOSTED_SESSION_TTL}
        headers["Set-Cookie"] = _session_cookie(token)
    return 302, headers, b""


def _hosted_ui_user_status_error(user) -> str:
    """Disabled/unconfirmed checks shared by every Hosted UI first-factor path
    (PASSWORD and EMAIL_OTP alike), applied once a user has been resolved."""
    if not user.get("Enabled", True):
        return "User is disabled."
    if user.get("UserStatus") not in ("CONFIRMED", "FORCE_CHANGE_PASSWORD"):
        return "User is not confirmed."
    return ""


def _authenticate_hosted_ui_user(pool, username, password):
    """Validate username/password for the Hosted UI login paths.

    Returns (user, error_msg); error_msg is empty on success. "No such user"
    and "wrong password" intentionally share the same error text so the
    Hosted UI never reveals whether a username exists by that path alone;
    the disabled/unconfirmed messages below do distinguish an existing
    account from a nonexistent one, matching the pre-existing single-page
    login behavior this helper was extracted from.
    """
    user, _err = _resolve_user(pool, username)
    if _err:
        return None, "Incorrect username or password."
    status_error = _hosted_ui_user_status_error(user)
    if status_error:
        return None, status_error
    if _password_signin_refused(user) is not None:
        return None, "Incorrect username or password."
    if user.get("_password") != password:
        return None, "Incorrect username or password."
    return user, ""


def _extract_oauth_form_params(form: dict) -> dict:
    """Pull the OAuth2 authorize-request fields that the Hosted UI carries as hidden
    form fields across its login/username/challenge steps, with their defaults."""
    return {
        "client_id": form.get("client_id", ""),
        "redirect_uri": form.get("redirect_uri", ""),
        "scope": form.get("scope", ""),
        "state": form.get("state", ""),
        "response_type": form.get("response_type", "code"),
        "code_challenge": form.get("code_challenge", ""),
        "code_challenge_method": form.get("code_challenge_method", ""),
        "nonce": form.get("nonce", ""),
        "resource": form.get("resource", ""),
    }


def _start_new_password_session(pool_id, client_id, username, redirect_uri, scope, state,
                                response_type, nonce, code_challenge, code_challenge_method, resource="") -> str:
    """Create a `_pending_new_password` session for a FORCE_CHANGE_PASSWORD user reached
    via either Hosted UI login path (single-page or choice-based), returning its token."""
    np_token = secrets.token_urlsafe(24)
    _pending_new_password[np_token] = {
        "pool_id": pool_id,
        "client_id": client_id,
        "username": username,
        "redirect_uri": redirect_uri,
        "scope": scope,
        "state": state,
        "response_type": response_type,
        "nonce": nonce,
        "code_challenge": code_challenge,
        "code_challenge_method": code_challenge_method,
        "resource": resource,
        "expires_at": time.time() + _NEW_PASSWORD_SESSION_TTL,
    }
    return np_token


def handle_login_submit(method, path, headers, body, query_params):
    """POST /login — process the login form and redirect with auth code."""
    _hosted_ui_host.set((headers or {}).get("host", ""))
    return _cookie_domain(_handle_login_submit(headers, body), headers)


def _handle_login_submit(headers, body):
    form: dict = {}
    if body:
        try:
            parsed = parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
            form = {k: v[0] for k, v in parsed.items()}
        except Exception:
            pass

    np_token = form.get("np_token", "")
    if np_token:
        return _handle_new_password_submit(np_token, form)
    if form.get("resource") and not _managed_login(_find_pool_by_client_id(form.get("client_id", ""))[1] or {}, headers):
        form["resource"] = ""

    if form.get("mfa_token"):
        return _handle_hosted_mfa_submit(form["mfa_token"], form)
    if form.get("step") == "forgot_password":
        return _handle_forgot_password_submit(form)
    if form.get("step") == "confirm_forgot_password":
        return _handle_confirm_forgot_password_submit(form)

    ua_token = form.get("ua_token", "")
    if ua_token:
        return _handle_user_auth_submit(ua_token, form)

    if form.get("auth_flow") == "USER_AUTH":
        return _handle_user_auth_start(form)

    username = form.get("username", "")
    password = form.get("password", "")
    oauth = _extract_oauth_form_params(form)
    client_id = oauth["client_id"]
    redirect_uri = oauth["redirect_uri"]
    scope = oauth["scope"]
    state = oauth["state"]
    response_type = oauth["response_type"]
    code_challenge = oauth["code_challenge"]
    code_challenge_method = oauth["code_challenge_method"]
    nonce = oauth["nonce"]
    resource = oauth["resource"]

    pool_id, pool, client = _find_pool_by_client_id(client_id)
    if not pool:
        return _oauth2_error("invalid_client", f"Client {client_id} not found.")

    user, error_msg = _authenticate_hosted_ui_user(pool, username, password)

    if error_msg:
        html_body = _login_page_html(
            client_id, redirect_uri, scope, state, response_type,
            code_challenge, code_challenge_method, nonce, resource=resource,
            error_message=error_msg,
        )
        return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    if user.get("UserStatus") == "FORCE_CHANGE_PASSWORD":
        np_token = _start_new_password_session(
            pool_id, client_id, user["Username"], redirect_uri, scope, state,
            response_type, nonce, code_challenge, code_challenge_method, resource=resource,
        )
        html_body = _new_password_page_html(np_token)
        return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    return _finish_password_sign_in(pool, pool_id, user, oauth)


_EMAIL_OTP_CODE = "123456"


def _begin_user_auth_challenge(pool, ua_token, session, challenge):
    """Confirm the chosen first factor for a pending choice-based sign-in
    session and render its page. For EMAIL_OTP, this is also when the code
    is generated and mailed; a missing user or email intentionally leaves
    `otp_code` unset instead of erroring, so the page renders identically
    either way and verification simply fails later (avoids user enumeration).
    """
    session["challenge"] = challenge
    if challenge == "EMAIL_OTP":
        user, _err = _resolve_user(pool, session["username"])
        attr_dict = _attr_list_to_dict(user.get("Attributes", [])) if user else {}
        if user and attr_dict.get("email"):
            session["otp_code"] = _EMAIL_OTP_CODE
            # AWS leaves the sign-in's ClientMetadata out of this event.
            _send_email_otp(pool, session["username"], attr_dict, _EMAIL_OTP_CODE, sender={
                "trigger": "Authentication", "user_name": user["Username"], "user_status": user.get("UserStatus"),
                "client_id": session.get("client_id")})
        return _email_otp_page_html(ua_token)
    return _password_page_html(ua_token, session["username"])


def _handle_user_auth_start(form):
    """POST /login with `auth_flow=USER_AUTH` — step 1 of choice-based sign-in.

    Only collects the username. Real Cognito's USER_AUTH flow returns
    AvailableChallenges regardless of whether the username exists (to avoid
    user enumeration), so no user lookup happens here.
    """
    username = form.get("username", "")
    oauth = _extract_oauth_form_params(form)
    client_id = oauth["client_id"]

    pool_id, pool, client = _find_pool_by_client_id(client_id)
    if not pool:
        return _oauth2_error("invalid_client", f"Client {client_id} not found.")
    if not _use_choice_based_ui(client):
        return _oauth2_error("invalid_request", "USER_AUTH flow not allowed for this client.")

    available_challenges = _available_first_auth_factors(pool)
    ua_token = secrets.token_urlsafe(24)
    session = {
        "pool_id": pool_id,
        "username": username,
        "available_challenges": available_challenges,
        "challenge": "",
        "expires_at": time.time() + _USER_AUTH_SESSION_TTL,
        **oauth,
    }
    _pending_user_auth[ua_token] = session

    if len(available_challenges) == 1:
        html_body = _begin_user_auth_challenge(pool, ua_token, session, available_challenges[0])
    else:
        html_body = _select_challenge_page_html(ua_token, available_challenges)
    return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")


def _handle_user_auth_submit(ua_token, form):
    """POST /login with `ua_token` — steps 2/3 of choice-based sign-in: challenge
    selection and challenge verification (PASSWORD or EMAIL_OTP)."""
    session = _pending_user_auth.get(ua_token)
    if not session or session["expires_at"] < time.time():
        _pending_user_auth.pop(ua_token, None)
        return _oauth2_error("invalid_request", "Session has expired. Please sign in again.")

    pool = _get_pool_unscoped(session["pool_id"])
    if not pool:
        _pending_user_auth.pop(ua_token, None)
        return error_response_json("ResourceNotFoundException",
                                   f"User pool {session['pool_id']} not found.", 400)

    challenge = session["challenge"]

    if not challenge:
        chosen = form.get("challenge", "")
        if chosen not in session["available_challenges"]:
            html_body = _select_challenge_page_html(
                ua_token, session["available_challenges"],
                error_message="Invalid authentication method.",
            )
            return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")
        html_body = _begin_user_auth_challenge(pool, ua_token, session, chosen)
        return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    if challenge == "PASSWORD":
        password = form.get("password", "")
        user, error_msg = _authenticate_hosted_ui_user(pool, session["username"], password)
        if error_msg:
            html_body = _password_page_html(ua_token, session["username"], error_message=error_msg)
            return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")
    else:  # EMAIL_OTP
        code = form.get("code", "")
        otp_code = session.get("otp_code")
        if not otp_code or code != otp_code:
            html_body = _email_otp_page_html(ua_token, error_message="Incorrect code.")
            return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")
        user, _err = _resolve_user(pool, session["username"])
        status_error = _hosted_ui_user_status_error(user) if user else "Incorrect code."
        if status_error:
            html_body = _email_otp_page_html(ua_token, error_message=status_error)
            return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    if user.get("UserStatus") == "FORCE_CHANGE_PASSWORD":
        np_token = _start_new_password_session(
            session["pool_id"], session["client_id"], user["Username"],
            session["redirect_uri"], session["scope"], session["state"],
            session["response_type"], session["nonce"],
            session["code_challenge"], session["code_challenge_method"], resource=session.get("resource", ""),
        )
        _pending_user_auth.pop(ua_token, None)
        html_body = _new_password_page_html(np_token)
        return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    _pending_user_auth.pop(ua_token, None)
    if session.get("challenge") == "PASSWORD":
        return _finish_password_sign_in(pool, session["pool_id"], user, session)
    return _issue_auth_code_redirect(
        session["client_id"], session["pool_id"], session["redirect_uri"], session["scope"],
        user["Username"], session["nonce"], session["code_challenge"],
        session["code_challenge_method"], session["state"], resource=session.get("resource", ""),
    )


def _handle_new_password_submit(np_token, form):
    """POST /login with `np_token` — finalize a FORCE_CHANGE_PASSWORD flow started by the
    Hosted UI login form."""
    session = _pending_new_password.get(np_token)
    if not session or session["expires_at"] < time.time():
        _pending_new_password.pop(np_token, None)
        return _oauth2_error("invalid_request", "Session has expired. Please sign in again.")

    new_password = form.get("new_password", "")
    confirm_password = form.get("confirm_password", "")

    if new_password != confirm_password:
        html_body = _new_password_page_html(np_token, error_message="Passwords do not match.")
        return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    pool = _get_pool_unscoped(session["pool_id"])
    if not pool:
        _pending_new_password.pop(np_token, None)
        return error_response_json("ResourceNotFoundException",
                                   f"User pool {session['pool_id']} not found.", 400)

    policy_errors = _password_policy_errors(pool, new_password)
    if policy_errors:
        html_body = _new_password_page_html(
            np_token,
            error_message="Password did not conform with policy: " + "; ".join(policy_errors),
        )
        return 200, {"Content-Type": "text/html; charset=utf-8"}, html_body.encode("utf-8")

    user, err = _resolve_user(pool, session["username"])
    if err:
        _pending_new_password.pop(np_token, None)
        return err

    user["_password"] = new_password
    user["UserStatus"] = "CONFIRMED"
    user["UserLastModifiedDate"] = _now_epoch()

    del _pending_new_password[np_token]

    return _finish_password_sign_in(pool, session["pool_id"], user, session)


# -- /oauth2/token (POST) ---------------------------------------------------

def _refreshes(client) -> bool:
    """Whether a sign-in gets a refresh token: always, unless a metadata document leaves the grant out."""
    return "refresh_token" in (client or {}).get("_cimd_grants", ["refresh_token"])


def _cimd_token_client(claims, cid, headers, form):
    """The client a metadata address names at /oauth2/token or /oauth2/revoke, or None. The pool is the one a
    code or token was issued by. A client of this kind is public, so a request with a secret names none."""
    if not _is_metadata_url(cid) or "client_secret" in form or (headers or {}).get("authorization"):
        return None
    issuer = str(claims.get("iss") or "").rsplit("/", 1)[-1]
    pool = _get_pool_unscoped(claims.get("pool_id") or issuer)
    return _pool_client(pool, cid) if pool else _find_pool_by_client_id(cid)[2]


def _cimd_token_bound(issued, cid, client) -> bool:
    """Whether a code or refresh token was issued to a metadata address and the app client its policy names now."""
    return issued.get("client_id") == cid and issued.get("app_client_id") == client["ClientId"]


def _code_mismatch(issued, cid, redirect_uri, code_verifier):
    """How a token request differs from the code it redeems: "client", "redirect", "no verifier", "verifier" or None."""
    if issued.get("client_id") != cid:
        return "client"
    if issued.get("redirect_uri") and issued["redirect_uri"] != redirect_uri:
        return "redirect"
    challenge = issued.get("code_challenge")
    if challenge and not code_verifier:
        return "no verifier"
    if challenge and not _verify_pkce(code_verifier, challenge, issued.get("code_challenge_method", "")):
        return "verifier"
    return None


_CODE_MISMATCH_CIMD = {"client": ("unauthorized_client", "invalid_client"),
                       "redirect": ("unauthorized_client", "invalid_redirect"),
                       "no verifier": ("invalid_request", "invalid_code_verifier"), "verifier": ("invalid_request", "")}
_CODE_MISMATCH = {"client": ("invalid_grant", "client_id mismatch."), "redirect": ("invalid_grant", "redirect_uri mismatch."),
                  "no verifier": ("invalid_grant", "code_verifier is required."),
                  "verifier": ("invalid_grant", "PKCE verification failed.")}


def _cimd_token_refusal(form, cid, headers):
    """What AWS answers a token request that names a metadata address, or uses a code or refresh token issued to
    one, and does not match it, or None. AWS spends a code sent with another client, redirect URI or verifier."""
    grant_type = form.get("grant_type", "")
    if grant_type == "refresh_token":
        claims = _token_claims(form.get("refresh_token", ""))
        if not _is_metadata_url(cid) and not _is_metadata_url(claims.get("client_id")):
            return None
        if _is_metadata_url(cid):
            client = _cimd_token_client(claims, cid, headers, form)
            if not client:
                return _oauth2_error("invalid_client")
            if _cimd_token_bound(claims, cid, client):
                return None if "refresh_token" in client["_cimd_grants"] else _oauth2_error("unauthorized_client")
        return _oauth2_error("invalid_grant" if cid else "invalid_client")

    code = form.get("code", "")
    issued = _authorization_codes.get(code) or _auth_codes.get(code) or {}
    if grant_type != "authorization_code" or issued.get("type") == "relay":
        issued = {}
    if not _is_metadata_url(cid) and not _is_metadata_url(issued.get("client_id")):
        return None
    client = _cimd_token_client(issued, cid, headers, form) or {}
    if not cid or (_is_metadata_url(cid) and not client):
        return _oauth2_error("invalid_client")
    if grant_type != "authorization_code":
        return _oauth2_error("unauthorized_client" if grant_type else "invalid_request")
    if "redirect_uri" not in form:
        return _oauth2_error("invalid_request", "invalid_redirect")
    if not issued or issued.get("expires_at", float("inf")) < time.time():
        refusal = _oauth2_error("invalid_grant")
    else:
        mismatch = ("client" if not client or not _cimd_token_bound(issued, cid, client)
                    else _code_mismatch(issued, cid, form["redirect_uri"], form.get("code_verifier")))
        if not mismatch:
            return None
        refusal = _oauth2_error(*_CODE_MISMATCH_CIMD[mismatch])
    _authorization_codes.pop(code, None)
    _auth_codes.pop(code, None)
    return refusal


def _oauth2_refresh_token_reused():
    """/oauth2/token's answer to a refresh token a rotating client refuses, or one rotation replaced: the bare error."""
    return _oauth2_error("invalid_grant")


def _oauth2_refresh_api_issued_token(refresh_val: str, cid: str, csec: str):
    """Refresh tokens minted by InitiateAuth / RespondToAuthChallenge never enter
    ``_refresh_tokens`` (that registry only holds Hosted UI grants), yet AWS accepts
    them at /oauth2/token. Validate them with the REFRESH_TOKEN_AUTH core, and the
    client as the authorization_code branch does."""
    try:
        claims = _decode_id_token_unverified(refresh_val)
    except ValueError:
        claims = None
    if not isinstance(claims, dict) or claims.get("token_use") != "refresh":
        return _oauth2_error("invalid_grant", "Invalid refresh token.")
    pid = str(claims.get("iss", "")).rsplit("/", 1)[-1]
    pool = _get_pool_unscoped(pid)
    if not pool:
        return _oauth2_error("invalid_grant", "Invalid refresh token.")
    client_id = cid or str(claims.get("client_id", ""))
    client = _issued_client(pool, client_id)
    if not client or (client.get("ClientSecret") and csec not in _client_secret_values(client)):
        return _oauth2_error("invalid_client", "Invalid client credentials.")
    result, err = _refresh_auth_result(pool, pid, client_id, refresh_val, reused=_oauth2_refresh_token_reused)
    if err:
        if err[2] == _oauth2_refresh_token_reused()[2]:
            return err
        if _rotation_grace(pool, client_id) is not None or _rotated_out(refresh_val, _token_claims(refresh_val).get("origin_jti")):
            return _oauth2_refresh_token_reused()
        return _oauth2_error("invalid_grant", "Invalid refresh token.")
    resp = {
        "access_token": result["AccessToken"],
        "id_token": result["IdToken"],
        "token_type": "Bearer",
        "expires_in": result["ExpiresIn"],
    }
    if result.get("RefreshToken"):
        resp["refresh_token"] = result["RefreshToken"]
    if not _id_token_granted(claims.get("scope")):
        del resp["id_token"]
    return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode()


def _oauth2_token(data, query_params, raw_body: bytes = b"", headers: dict | None = None):
    """/oauth2/token endpoint — supports authorization_code, refresh_token, client_credentials."""
    # Parse form-encoded body
    form: dict = {}
    if raw_body:
        try:
            parsed = parse_qs(raw_body.decode("utf-8", errors="replace"), keep_blank_values=True)
            form = {k: v[0] for k, v in parsed.items()}
        except Exception:
            pass

    grant_type = form.get("grant_type", "")

    # Client authentication
    cid, csec = _authenticate_client(headers or {}, form)
    _hosted_ui_host.set((headers or {}).get("host", ""))
    refusal = _cimd_token_refusal(form, cid, headers)
    if refusal:
        return refusal

    # ── authorization_code ──
    if grant_type == "authorization_code":
        code = form.get("code", "")
        redirect_uri = form.get("redirect_uri", "")
        code_verifier = form.get("code_verifier", "")

        # Try managed-login authorization codes first
        _cleanup_expired_codes()
        entry = _authorization_codes.get(code)
        if entry:
            mismatch = _code_mismatch(entry, cid, redirect_uri, code_verifier)
            if mismatch:
                return _oauth2_error(*_CODE_MISMATCH[mismatch])

            # Validate client secret BEFORE consuming the code. AWS rejects bad
            # client authentication without invalidating the single-use code, so
            # a client that authenticates in two steps (HTTP Basic, then
            # client_secret_post fallback — as Go/Vault does) can still succeed
            # on the retry. Consuming the code first turned that retry into
            # invalid_grant "Invalid or expired authorization code" (#932).
            client = _issued_client(_get_pool_unscoped(entry["pool_id"]), cid)
            if client and client.get("ClientSecret") and csec not in _client_secret_values(client):
                return _oauth2_error("invalid_client", "Invalid client credentials.")

            # Consume code (one-time use). This handler runs off the loop
            # (run_reentrant), so two concurrent requests for the same code
            # can both reach this point after passing validation above — pop()
            # is the atomic single-use gate; the loser must not proceed past it
            # even though it already "validated" against the (about-to-be-stale)
            # entry.
            if _authorization_codes.pop(code, None) is not entry:
                return _oauth2_error("invalid_grant", "Invalid or expired authorization code.")

            pool_id = entry["pool_id"]
            pool = _get_pool_unscoped(pool_id)
            if not pool:
                return _oauth2_error("server_error", "User pool not found.")

            user = pool["_users"].get(entry["username"])
            if not user:
                return _oauth2_error("server_error", "User not found.")
            from ministack.app import AUTH
            if AUTH and not user.get("Enabled", True):
                # A code issued before AdminDisableUser no longer signs the user in.
                return _oauth2_error("invalid_grant", "User is disabled.")

            resource = entry.get("resource", "")
            if resource and resource not in _pool_resource_servers(pool):
                # An unregistered resource fails the exchange, not the sign-in, and AWS gives no description.
                return 400, {"Content-Type": "application/json"}, json.dumps({"error": "invalid_grant"}).encode()
            scope = _granted_scopes(client, entry.get("scope"))
            result = _build_auth_result(pool_id, cid, user, nonce=entry.get("nonce", ""),
                                         trigger_source="TokenGeneration_HostedAuth", scope=scope, audience=resource)
            refresh_val = result["RefreshToken"]
            resp = {
                "access_token": result["AccessToken"],
                "id_token": result["IdToken"],
                "refresh_token": refresh_val,
                "token_type": "Bearer",
                "expires_in": result["ExpiresIn"],
            }
            if _refreshes(client):
                _refresh_tokens[refresh_val] = {
                    "pool_id": pool_id,
                    "client_id": cid,
                    "username": entry["username"],
                    "scope": entry.get("scope", ""),
                }
            else:
                del resp["refresh_token"]
            if not _id_token_granted(scope):
                del resp["id_token"]
            return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode()

        # Try SAML/OIDC federation auth codes
        _cleanup_expired_relay_codes()
        code_data = _auth_codes.pop(code, None)
        if code_data and code_data.get("type") == "code":
            if cid and code_data["client_id"] != cid:
                return _oauth2_error("invalid_grant", "client_id mismatch.")
            if redirect_uri and code_data["redirect_uri"] != redirect_uri:
                return _oauth2_error("invalid_grant", "redirect_uri mismatch.")

            pool_id = code_data["pool_id"]
            username = code_data["username"]
            sub = code_data["sub"]
            effective_client_id = code_data["client_id"]

            user_attrs = {}
            groups = []
            origin_jti = new_uuid()
            pool = _get_pool_unscoped(pool_id)
            client = _issued_client(pool, effective_client_id)
            scope = _granted_scopes(client, code_data.get("scopes"))
            if pool:
                user = pool["_users"].get(username)
                if user:
                    user_attrs = _attr_list_to_dict(user.get("Attributes", []))
                    groups = user.get("_groups", [])
                    user.setdefault("_origin_jtis", []).append(origin_jti)

            access_token = _fake_token(sub, pool_id, effective_client_id, "access", username,
                                        user_attrs=user_attrs, groups=groups,
                                        trigger_source="TokenGeneration_HostedAuth", origin_jti=origin_jti,
                                        scope=scope)
            id_token = _fake_token(sub, pool_id, effective_client_id, "id", username, user_attrs=user_attrs,
                                    groups=groups, trigger_source="TokenGeneration_HostedAuth",
                                    nonce=code_data.get("nonce", ""), origin_jti=origin_jti, scope=scope)
            refresh_token = _fake_token(sub, pool_id, effective_client_id, "refresh", origin_jti=origin_jti,
                                        scope=scope)

            resp = {
                "id_token": id_token,
                "access_token": access_token,
                "refresh_token": refresh_token,
                "token_type": "Bearer",
                "expires_in": _token_validity(pool_id, effective_client_id, "access"),
            }
            if not _refreshes(client):
                del resp["refresh_token"]
            if not _id_token_granted(scope):
                del resp["id_token"]
            return json_response(resp)

        return _oauth2_error("invalid_grant", "Invalid or expired authorization code.")

    # ── refresh_token ──
    if grant_type == "refresh_token":
        refresh_val = form.get("refresh_token", "")
        entry = _refresh_tokens.get(refresh_val)
        if not entry:
            return _oauth2_refresh_api_issued_token(refresh_val, cid, csec)

        pool_id = entry["pool_id"]
        pool = _get_pool_unscoped(pool_id)
        if not pool:
            return _oauth2_error("server_error", "User pool not found.")
        user = pool["_users"].get(entry["username"])
        if not user:
            return _oauth2_error("server_error", "User not found.")
        from ministack.app import AUTH
        registry_origin = _token_claims(refresh_val).get("origin_jti")
        revoked = _refresh_token_revoked(refresh_val, user) or (
            isinstance(registry_origin, str) and registry_origin in _revoked_tokens)
        rotating = _rotation_grace(pool, cid or entry["client_id"]) is not None
        if (revoked and rotating) or _rotated_out(refresh_val, registry_origin):
            return _oauth2_refresh_token_reused()
        if AUTH and (not user.get("Enabled", True) or revoked):
            return _oauth2_refresh_token_reused() if rotating else _oauth2_error("invalid_grant", "Invalid refresh token.")

        # Validate client secret if client has one
        client = _issued_client(pool, cid or entry["client_id"])
        if client and client.get("ClientSecret") and csec and csec not in _client_secret_values(client):
            return _oauth2_error("invalid_client", "Invalid client credentials.")

        client_id = cid or entry["client_id"]
        attrs = _attr_list_to_dict(user.get("Attributes", []))
        sub = attrs.get("sub", user["Username"])
        username = user.get("Username", "")
        refresh_claims = _token_claims(refresh_val)
        origin_jti = refresh_claims.get("origin_jti", "")
        scope = refresh_claims.get("scope")
        exp = refresh_claims.get("exp")
        if isinstance(exp, (int, float)) and time.time() >= exp:
            if _rotation_grace(pool, client_id) is not None:
                return _oauth2_refresh_token_reused()
            return _oauth2_error("invalid_grant", "Invalid refresh token.")
        resp = {
            "access_token": _fake_token(sub, pool_id, client_id, "access", username=username, user_attrs=attrs,
                                         groups=user.get("_groups", []),
                                         trigger_source="TokenGeneration_RefreshTokens", origin_jti=origin_jti,
                                         scope=scope, audience=refresh_claims.get("aud", "")),
            "id_token": _fake_token(sub, pool_id, client_id, "id", username=username, user_attrs=attrs,
                                     groups=user.get("_groups", []),
                                     trigger_source="TokenGeneration_RefreshTokens", origin_jti=origin_jti,
                                     scope=scope),
            "token_type": "Bearer",
            "expires_in": _token_validity(pool_id, client_id, "access"),
        }
        grace = _rotation_grace(pool, client_id)
        if grace is not None:
            rotated = _next_refresh_token(pool_id, client_id, grace, refresh_val, refresh_claims)
            if rotated is None:
                return _oauth2_refresh_token_reused()
            _refresh_tokens[rotated] = dict(entry)
            resp["refresh_token"] = rotated
        if not _id_token_granted(scope):
            del resp["id_token"]
        return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode()

    # ── client_credentials ──
    if grant_type == "client_credentials":
        pool_id, pool, client = _find_pool_by_client_id(cid)
        if not pool or not client:
            return _oauth2_error("invalid_client", "Client not found.")
        if (csec not in _client_secret_values(client)) if client.get("ClientSecret") else csec != "":
            return _oauth2_error("invalid_client", "Invalid client credentials.")

        scope_error = _client_credentials_scope_error(pool, client, form.get("scope"))
        if scope_error:
            return scope_error
        if not client.get("ClientSecret"):
            return _oauth2_error("invalid_client", "client_credentials requires a confidential client.")

        # M2M's own client-metadata channel — a JSON object, urlencoded, in
        # the aws_client_metadata POST field (there's no ClientMetadata
        # request field on this grant the way there is on
        # Initiate/RespondToAuthChallenge). parse_qs already url-decoded the
        # form, so this is the raw JSON string.
        client_metadata = {}
        raw_metadata = form.get("aws_client_metadata", "")
        if raw_metadata:
            try:
                parsed_metadata = json.loads(raw_metadata)
                if isinstance(parsed_metadata, dict):
                    client_metadata = parsed_metadata
            except (json.JSONDecodeError, TypeError):
                pass

        scope = _granted_scopes(client, form.get("scope"), "client_credentials")
        access_token = _fake_token(cid, pool_id, cid, "access",
                                    trigger_source="TokenGeneration_ClientCredentials",
                                    client_metadata=client_metadata, scope=scope)
        resp = {
            "access_token": access_token,
            "token_type": "Bearer",
            "expires_in": _token_validity(pool_id, cid, "access"),
        }
        return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode()

    return 400, {"Content-Type": "application/json"}, json.dumps({"error": "unsupported_grant_type"}).encode()


def _run_oauth2_token(data, query_params, raw_body: bytes = b"", headers: dict | None = None):
    try:
        return _oauth2_token(data, query_params, raw_body, headers)
    except (_PreTokenRejected, _PreTokenUnavailable) as e:
        return _pretoken_oauth2_error(e)


async def handle_oauth2_token(method, path, headers, body, query_params):
    """Public entry point called from app.py for POST /oauth2/token."""
    return await run_reentrant(_run_oauth2_token, {}, query_params, body, headers,
                               thread_name="ministack-cognito-trigger")


# -- /oauth2/userInfo (GET/POST) ---------------------------------------------

def _userinfo_token_error(token: str):
    """The error_description /oauth2/userInfo answers for a token AWS would not accept, or None."""
    claims = _token_claims(token)
    if token.count(".") != 2 or not claims:
        return "Access token format is not valid"
    if not isinstance(claims.get("client_id"), str):
        return "Value of client_id in token claims must be a String"
    if claims.get("token_use") != "access":
        return "Access token format is not valid"
    expired = "Access token is expired or user has globally signed out, disabled, or been deleted"
    # _access_token_error's checks without the admin scope, which userInfo does not require.
    if ((_RSA_PRIVATE_KEY is not None and not _signature_valid(token))
            or not isinstance(claims.get("exp"), (int, float)) or time.time() >= claims["exp"]
            or claims.get("origin_jti") in _revoked_tokens):
        return expired
    if not isinstance(claims.get("username"), str):
        return "Value of username in token claims must be a String"
    pool = _get_pool_unscoped(str(claims.get("iss", "")).rsplit("/", 1)[-1])
    user = _user_from_token(token, pool) if pool else None
    if not user or not user.get("Enabled", True):
        return expired
    if "openid" not in str(claims.get("scope", "")).split():
        return "Access token does not contain the 'openid' scope"
    return None


def handle_oauth2_userinfo(method, path, headers, body, query_params):
    """GET or POST /oauth2/userInfo — return user claims from the access token."""
    auth = headers.get("authorization", "")
    if not auth.lower().startswith("bearer "):
        return 401, {"Content-Type": "application/json", "WWW-Authenticate": "Bearer"}, \
            json.dumps({"error": "invalid_token", "error_description": "Missing Bearer token."}).encode()

    token = auth.split(" ", 1)[1].strip()
    from ministack.app import AUTH
    error = _userinfo_token_error(token) if AUTH else None
    if _is_metadata_url(_token_claims(token).get("client_id")):
        # AWS refuses these tokens here, while it answers a plain client's.
        return _oauth2_error("invalid_token", "Access token format is not valid", 401)
    if error:
        iss = _token_claims(token).get("iss")
        pool_id = iss.rsplit("/", 1)[-1] if isinstance(iss, str) else ""
        # The pool's own issuer, never the text a token claims.
        realm = (f"realm=https://cognito-idp.{pool_id.split('_', 1)[0]}.amazonaws.com/{pool_id}, "
                 if pool_id and _get_pool_unscoped(pool_id) else "")
        return 401, {"Content-Type": "application/json", "WWW-Authenticate": f"Bearer {realm}error=INVALID_TOKEN"}, \
            json.dumps({"error": "invalid_token", "error_description": error}).encode()
    # Decode JWT payload
    try:
        parts = token.split(".")
        payload_b64 = parts[1]
        # Add padding
        payload_b64 += "=" * (4 - len(payload_b64) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_b64))
    except Exception:
        return 401, {"Content-Type": "application/json", "WWW-Authenticate": "Bearer"}, \
            json.dumps({"error": "invalid_token", "error_description": "Invalid token."}).encode()

    sub = payload.get("sub", "")
    username = payload.get("username", "") or payload.get("cognito:username", "")

    # Extract pool_id from the issuer claim to scope the lookup
    iss = payload.get("iss", "")
    token_pool_id = iss.rsplit("/", 1)[-1] if "/" in iss else ""

    # Find user — prefer the specific pool from the token
    user = None
    if token_pool_id:
        pool = _get_pool_unscoped(token_pool_id)
        if pool:
            if username and username in pool["_users"]:
                user = pool["_users"][username]
            else:
                for u in pool["_users"].values():
                    attrs = _attr_list_to_dict(u.get("Attributes", []))
                    if attrs.get("sub") == sub:
                        user = u
                        break

    # Fallback: search all pools (no AWS auth in browser)
    if not user:
        for _, pool in _all_pools():
            if username and username in pool["_users"]:
                user = pool["_users"][username]
                break
            for u in pool["_users"].values():
                attrs = _attr_list_to_dict(u.get("Attributes", []))
                if attrs.get("sub") == sub:
                    user = u
                    break
            if user:
                break

    if not user:
        return 401, {"Content-Type": "application/json", "WWW-Authenticate": "Bearer"}, \
            json.dumps({"error": "invalid_token", "error_description": "User not found."}).encode()

    attrs = _attr_list_to_dict(user.get("Attributes", []))
    claims = {"sub": attrs.get("sub", user["Username"])}
    # Standard OIDC claims
    for key in ("email", "email_verified", "name", "family_name", "given_name",
                "middle_name", "phone_number", "phone_number_verified",
                "preferred_username", "nickname", "picture", "profile", "website",
                "gender", "birthdate", "zoneinfo", "locale", "address", "updated_at"):
        if key in attrs:
            claims[key] = attrs[key]
    # Custom attributes. Real Cognito returns these for both `openid` and
    # `openid profile`, bounded by the app client's read attributes.
    for key, value in attrs.items():
        if key.startswith("custom:") or key.startswith("dev:custom:"):
            claims[key] = value
    # AWS returns the plain `username` claim; `cognito:username` stays for
    # callers already reading it here.
    claims["username"] = user.get("Username", "")
    claims["cognito:username"] = user.get("Username", "")
    groups = user.get("_groups", [])
    if groups:
        claims["cognito:groups"] = groups

    return 200, {"Content-Type": "application/json"}, json.dumps(claims).encode()


# -- /logout (GET) -----------------------------------------------------------

def handle_logout(method, path, headers, query_params):
    """GET /logout — redirect to the logout URI."""
    client_id = _qp(query_params, "client_id")
    logout_uri = _qp(query_params, "logout_uri")

    if not client_id:
        return _oauth2_error("invalid_request", "client_id is required.")
    if _is_metadata_url(client_id):
        # AWS signs the browser out and sends it to /login with the same query: a logout_uri is not followed.
        _hosted_ui_host.set((headers or {}).get("host", ""))
        if not _find_pool_by_client_id(client_id)[2]:
            return _hosted_error_page("invalid_request")
        session = _session_token(headers)
        _hosted_sessions.pop(session, None)
        query = "&".join(f"{k}={_qp(query_params, k)}" for k in query_params)
        return _cookie_domain((302, {"Location": f"/login?{query}", "Cache-Control": "no-store",
                                     **({"Set-Cookie": _session_cookie()} if session else {})}, b""), headers)
    if not logout_uri:
        return _oauth2_error("invalid_request", "logout_uri is required.")

    _, _, client = _find_pool_by_client_id(client_id)
    if not client:
        return _oauth2_error("invalid_client", f"Client {client_id} not found.")

    allowed = client.get("LogoutURLs", [])
    if allowed and logout_uri not in allowed:
        return _oauth2_error("invalid_request", f"logout_uri is not allowed: {logout_uri}")

    _hosted_sessions.pop(_session_token(headers), None)
    return _cookie_domain((302, {"Location": logout_uri, "Cache-Control": "no-store",
                                 "Set-Cookie": _session_cookie()}, b""), headers)


# ===========================================================================
# IDENTITY POOLS (cognito-identity)
# ===========================================================================

def _create_identity_pool(data):
    name = data.get("IdentityPoolName")
    if not name:
        return error_response_json("InvalidParameterException", "IdentityPoolName is required.", 400)
    iid = _identity_pool_id()
    pool = {
        "IdentityPoolId": iid,
        "IdentityPoolName": name,
        "AllowUnauthenticatedIdentities": data.get("AllowUnauthenticatedIdentities", False),
        "AllowClassicFlow": data.get("AllowClassicFlow", False),
        "SupportedLoginProviders": data.get("SupportedLoginProviders", {}),
        "DeveloperProviderName": data.get("DeveloperProviderName", ""),
        "OpenIdConnectProviderARNs": data.get("OpenIdConnectProviderARNs", []),
        "CognitoIdentityProviders": data.get("CognitoIdentityProviders", []),
        "SamlProviderARNs": data.get("SamlProviderARNs", []),
        "IdentityPoolTags": data.get("IdentityPoolTags", {}),
        "_roles": {},
        "_principal_tags": {},
        "_identities": {},
    }
    _identity_pools[iid] = pool
    return json_response(_identity_pool_out(pool))


def _delete_identity_pool(data):
    iid = data.get("IdentityPoolId")
    if iid not in _identity_pools:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    del _identity_pools[iid]
    _identity_tags.pop(iid, None)
    return json_response({})


def _describe_identity_pool(data):
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    return json_response(_identity_pool_out(pool))


def _list_identity_pools(data):
    max_results = min(data.get("MaxResults", 60), 60)
    next_token = data.get("NextToken")
    pools = sorted(_identity_pools.values(), key=lambda p: p["IdentityPoolId"])
    start = int(next_token) if next_token else 0
    page = pools[start:start + max_results]
    resp = {
        "IdentityPools": [
            {"IdentityPoolId": p["IdentityPoolId"], "IdentityPoolName": p["IdentityPoolName"]}
            for p in page
        ]
    }
    if start + max_results < len(pools):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


def _update_identity_pool(data):
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    updatable = {
        "IdentityPoolName", "AllowUnauthenticatedIdentities", "AllowClassicFlow",
        "SupportedLoginProviders", "DeveloperProviderName", "OpenIdConnectProviderARNs",
        "CognitoIdentityProviders", "SamlProviderARNs", "IdentityPoolTags",
    }
    for k in updatable:
        if k in data:
            pool[k] = data[k]
    return json_response(_identity_pool_out(pool))


def _get_id(data):
    from ministack.app import AUTH
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    logins = data.get("Logins") or {}
    if AUTH:
        error = _identity_logins_error(pool, None, logins)
        if error:
            return error
    owner = _link_logins(pool, None, logins)
    if owner:
        return json_response({"IdentityId": owner})
    identity_id = _identity_id(iid)
    pool["_identities"][identity_id] = {
        "IdentityId": identity_id,
        "Logins": data.get("Logins", {}),
        "CreationDate": _now_epoch(),
        "LastModifiedDate": _now_epoch(),
    }
    return json_response({"IdentityId": identity_id})


def _identity_login_fields(logins: dict) -> tuple[list[str], list[str]]:
    """The amr list and the API Gateway provider strings of an identity's logins."""
    # The provider string is "<provider>,<provider>:CognitoSignIn:<sub>" per
    # the mapping template reference, sub from the login's id token.
    provider_parts = []
    amr = ["authenticated"] if logins else ["unauthenticated"]
    for provider_name, login_token in logins.items():
        sub = ""
        try:
            payload = json.loads(base64.urlsafe_b64decode(
                login_token.split(".")[1] + "=="))
            sub = payload.get("sub", "")
        except Exception:
            pass
        # amr carries the bare provider name (what trust policies match with
        # ForAnyValue:StringLike per the Cognito RBAC doc) and, for a
        # user-pool sign-in, the CognitoSignIn entry alongside it.
        amr.append(provider_name)
        if sub:
            provider_parts.append(f"{provider_name},{provider_name}:CognitoSignIn:{sub}")
            amr.append(f"{provider_name}:CognitoSignIn:{sub}")
        else:
            provider_parts.append(provider_name)
    return amr, provider_parts


def _get_credentials_for_identity(data):
    """Vend identity-pool credentials AND register them as an STS session.

    The AUTH=true evaluator resolves temporary keys through ``sts._sessions``;
    unregistered vended keys were rejected as an invalid security token, so
    our own GetCredentialsForIdentity output could never call an enforced API.
    On AWS these credentials are the pool role assumed with the session name
    ``CognitoIdentityCredentials`` — GetCallerIdentity reports
    ``arn:aws:sts::<account>:assumed-role/<RoleName>/CognitoIdentityCredentials``.
    """
    from ministack.app import AUTH
    identity_id = data.get("IdentityId", new_uuid())
    now = int(time.time())
    logins = data.get("Logins") or {}
    pool = None
    for _iid, candidate in _identity_pools.items():
        if identity_id in candidate.get("_identities", {}):
            pool = candidate
            if AUTH:
                error = _identity_logins_error(candidate, identity_id, logins)
                if error:
                    return error
            identity_id = _link_logins(candidate, identity_id, logins)
            if not logins:
                logins = candidate["_identities"][identity_id].get("Logins") or {}
            break

    flavor = "authenticated" if logins else "unauthenticated"
    role_arn = (pool or {}).get("_roles", {}).get(flavor, "")
    # A pool with no SetIdentityPoolRoles keeps vending (lenient, matching the
    # emulator's accept-all model) under a synthesized role name.
    role_name = role_arn.rpartition("/")[2] if role_arn else "CognitoIdentityPoolRole"

    access_key = f"ASIA{''.join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(16))}"
    secret_key = base64.b64encode(secrets.token_bytes(30)).decode()
    session_token = base64.b64encode(secrets.token_bytes(64)).decode()
    role_id = "AROA" + new_uuid().replace("-", "")[:17].upper()

    # The cognito* identity fields API Gateway reports for IAM-authorized
    # calls, precomputed here where the login tokens are at hand.
    amr, provider_parts = _identity_login_fields(logins)

    from ministack.services import sts as sts_svc
    sts_svc.register_session(access_key, {
        "Arn": (f"arn:aws:sts::{get_account_id()}:assumed-role/"
                f"{role_name}/CognitoIdentityCredentials"),
        "UserId": f"{role_id}:CognitoIdentityCredentials",
        "SecretAccessKey": secret_key,
        "SessionToken": session_token,
        "Expiration": now + 3600,
        "AccountId": get_account_id(),
        "PrincipalType": "AssumedRole",
        "_identity_id": identity_id,
        "_identity_pool_id": (pool or {}).get("IdentityPoolId", ""),
        "_logins": logins,
        "_cognito_auth_type": "authenticated" if logins else "unauthenticated",
        "_cognito_auth_provider": ",".join(provider_parts) or None,
        "_cognito_amr": amr,
    })

    return json_response({
        "IdentityId": identity_id,
        "Credentials": {
            "AccessKeyId": access_key,
            "SecretKey": secret_key,
            "SessionToken": session_token,
            "Expiration": now + 3600,
        },
    })


_LOGIN_TOKEN_CLOCK_SKEW = 300


def _identity_logins_error(pool: dict, identity_id: str | None, logins: dict):
    """The NotAuthorizedException for Logins AWS would not accept for an identity (None: a new one), or None."""
    identity = pool["_identities"][identity_id] if identity_id else {}
    stored = identity.get("Logins") or {}
    if not logins:
        if not stored and not identity.get("_merged_into"):
            return None
        return error_response_json("NotAuthorizedException", f"Access to Identity '{identity_id}' is forbidden.", 400)
    unsupported = "Token is not from a supported provider of this identity pool."
    mismatch = "Logins don't match. Please include at least one valid login for this identity or identity pool."
    if not isinstance(logins, dict):
        return error_response_json("NotAuthorizedException", unsupported, 400)
    not_oidc = "Invalid login token. Not a valid OpenId Connect identity token."
    skewed_now = int(time.time()) - _LOGIN_TOKEN_CLOCK_SKEW
    supported = set(pool.get("SupportedLoginProviders") or {}) | set(pool.get("SamlProviderARNs") or [])
    supported |= {arn.split("oidc-provider/", 1)[-1] for arn in pool.get("OpenIdConnectProviderARNs") or []}
    if pool.get("DeveloperProviderName"):
        supported.add("cognito-identity.amazonaws.com")
    for provider, token in logins.items():
        clients = [p.get("ClientId") for p in pool.get("CognitoIdentityProviders") or []
                   if p.get("ProviderName") == provider]
        claims = _token_claims(token)
        is_jwt = isinstance(token, str) and token.count(".") == 2 and bool(claims)
        if provider == "accounts.google.com" and not is_jwt and provider in (pool.get("SupportedLoginProviders") or {}):
            message = not_oidc
        elif not provider.startswith("cognito-idp.") and provider not in supported:
            message = unsupported
        elif not provider.startswith("cognito-idp."):
            # A supported provider's token is opaque here; an identity's own login must still be the one it holds.
            if provider in stored and token != stored[provider] and (
                    not claims.get("sub") or _token_claims(stored[provider]).get("sub") != claims.get("sub")):
                message = mismatch
            else:
                continue
        elif not clients:
            message = unsupported
        elif not is_jwt:
            message = not_oidc
        elif claims.get("iss") != f"https://{provider}":
            message = "Invalid login token. Issuer doesn't match providerName"
        elif _RSA_PRIVATE_KEY is not None and not _signature_valid(token):
            message = "Invalid login token. Token signature invalid."
        elif "aud" not in claims:
            message = "Invalid login token. Missing a required claim: aud"
        elif claims["aud"] not in clients:
            message = unsupported
        elif not isinstance(claims.get("exp"), (int, float)) or skewed_now >= claims["exp"]:
            message = f"Invalid login token. Token expired: {skewed_now} >= {claims.get('exp')}"
        elif provider in stored and _token_claims(stored[provider]).get("sub") != claims.get("sub"):
            message = mismatch
        else:
            continue
        return error_response_json("NotAuthorizedException", message, 400)
    # An identity with a login needs one of its own; a disabled one, a login another identity holds.
    if stored and not any(provider in stored for provider in logins) or (
            identity.get("_merged_into") and not _login_owner(pool, logins)):
        return error_response_json("NotAuthorizedException", mismatch, 400)
    return None


def _login_owner(pool: dict, logins: dict):
    """The id of the pool's identity that already holds one of these logins, or None."""
    if not isinstance(logins, dict):
        return None
    for provider, token in logins.items():
        sub = _token_claims(token).get("sub")
        for identity_id, identity in pool["_identities"].items():
            held = (identity.get("Logins") or {}).get(provider)
            # Only a user pool token is verified, so only its sub identifies a user.
            if held is not None and (held == token or (
                    sub and provider.startswith("cognito-idp.") and _token_claims(held).get("sub") == sub)):
                return identity_id
    return None


def _link_logins(pool: dict, identity_id: str | None, logins: dict):
    """Link Logins to the identity the call answers for, merge the identities holding them into it, return its id."""
    identities = pool["_identities"]
    caller = identities[identity_id] if identity_id else None
    # An identity with a login answers for itself; one without (or disabled) gives way to the login's identity.
    target = identity_id if caller and caller.get("Logins") else _login_owner(pool, logins) or identity_id
    if target is None:
        return None
    identity = identities[target]
    merged = dict.fromkeys(_login_owner(pool, {provider: token}) for provider, token in logins.items())
    if target != identity_id and caller and not caller.get("_merged_into"):
        merged[identity_id] = None
    merged.pop(None, None)
    merged.pop(target, None)
    now = _now_epoch()
    linked = dict(logins)
    for other_id in merged:
        other = identities[other_id]
        linked = {**(other.get("Logins") or {}), **linked}
        other.update(Logins={}, _merged_into=target, LastModifiedDate=now)
    added = {provider: token for provider, token in linked.items() if provider not in (identity.get("Logins") or {})}
    if added:
        identity["Logins"] = {**(identity.get("Logins") or {}), **added}
        identity["LastModifiedDate"] = now
    return target


def _identity_login_names(identity: dict) -> list:
    """An identity's Logins as DescribeIdentity lists them; DISABLED and the region once merged into another."""
    if identity.get("_merged_into"):
        return ["DISABLED", identity["IdentityId"].partition(":")[0]]
    return list((identity.get("Logins") or {}).keys())


def _get_open_id_token(data):
    from ministack.app import AUTH
    identity_id = data.get("IdentityId", new_uuid())
    # Find pool containing this identity
    pool_id = ""
    logins = data.get("Logins") or {}
    for iid, pool in _identity_pools.items():
        if identity_id in pool["_identities"]:
            pool_id = iid
            if AUTH:
                error = _identity_logins_error(pool, identity_id, logins)
                if error:
                    return error
            identity_id = _link_logins(pool, identity_id, logins)
            logins = logins or pool["_identities"][identity_id].get("Logins") or {}
            break
    if not pool_id:
        return error_response_json("ResourceNotFoundException", f"Identity '{identity_id}' not found.", 400)
    now = int(time.time())
    claims = {
        "sub": identity_id,
        "aud": pool_id,
        "amr": _identity_login_fields(logins)[0],
        "iss": "https://cognito-identity.amazonaws.com",
        "iat": now,
        "exp": now + 600,
        "https://cognito-identity.amazonaws.com/identity-pool-arn": (
            f"arn:aws:cognito-identity:{get_region()}:{get_account_id()}:identitypool/{pool_id}"),
    }
    return json_response({"IdentityId": identity_id, "Token": _signed_jwt(claims)})


def _set_identity_pool_roles(data):
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    # The call sets the whole configuration: RoleMappings is optional on the
    # API reference and no call removes a mapping on its own, so an omitted
    # member clears what was there. Reasoned from the API surface, not
    # measured against a live account.
    pool["_roles"] = data.get("Roles", {})
    pool["_role_mappings"] = data.get("RoleMappings", {})
    return json_response({})


def _get_identity_pool_roles(data):
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    return json_response({
        "IdentityPoolId": iid,
        "Roles": pool.get("_roles", {}),
        # .get, not indexing: pools created before this field existed (and the
        # ones the CloudFormation provisioner builds itself) carry no entry.
        "RoleMappings": pool.get("_role_mappings", {}),
    })


def _principal_tag_target(data):
    """Resolve the (IdentityPoolId, IdentityProviderName) pair both principal-tag
    operations require. Returns (pool, provider_name, error_response)."""
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return None, "", error_response_json(
            "ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    provider = data.get("IdentityProviderName")
    if not provider:
        return None, "", error_response_json(
            "InvalidParameterException", "IdentityProviderName is required.", 400)
    return pool, provider, None


def _principal_tag_out(iid, provider, mapping):
    return {
        "IdentityPoolId": iid,
        "IdentityProviderName": provider,
        "UseDefaults": mapping["UseDefaults"],
        "PrincipalTags": mapping["PrincipalTags"],
    }


def _set_principal_tag_attribute_map(data):
    pool, provider, err = _principal_tag_target(data)
    if err:
        return err
    # Both members are optional and are stored exactly as sent. UseDefaults
    # selects the per-provider default claim-to-tag mapping (`sub` and `aud`
    # for a user pool IdP), which AWS applies when it vends credentials rather
    # than materializing into PrincipalTags — so no default map is fabricated
    # here. AWS accepts both members together: terraform-provider-aws sends
    # UseDefaults with an empty PrincipalTags on every destroy.
    mapping = {
        "UseDefaults": data.get("UseDefaults", False),
        "PrincipalTags": data.get("PrincipalTags", {}),
    }
    pool.setdefault("_principal_tags", {})[provider] = mapping
    return json_response(_principal_tag_out(pool["IdentityPoolId"], provider, mapping))


def _get_principal_tag_attribute_map(data):
    pool, provider, err = _principal_tag_target(data)
    if err:
        return err
    mapping = pool.get("_principal_tags", {}).get(provider)
    if not mapping:
        # A provider nobody has configured is not readable: AWS answers
        # ResourceNotFoundException with this message rather than describing an
        # empty mapping (verified against cognito-identity in ap-southeast-2).
        return error_response_json(
            "ResourceNotFoundException",
            f"No Principal Tags configured for Provider {provider}", 400)
    return json_response(_principal_tag_out(pool["IdentityPoolId"], provider, mapping))


def _list_identities(data):
    iid = data.get("IdentityPoolId")
    pool = _identity_pools.get(iid)
    if not pool:
        return error_response_json("ResourceNotFoundException", f"Identity pool {iid} not found.", 400)
    max_results = min(data.get("MaxResults", 60), 60)
    identities = [i for i in pool["_identities"].values()
                  if not (data.get("HideDisabled") and i.get("_merged_into"))][:max_results]
    return json_response({
        "IdentityPoolId": iid,
        "Identities": [
            {"IdentityId": i["IdentityId"], "Logins": _identity_login_names(i),
             "CreationDate": i["CreationDate"], "LastModifiedDate": i["LastModifiedDate"]}
            for i in identities
        ],
    })


def _describe_identity(data):
    identity_id = data.get("IdentityId")
    for pool in _identity_pools.values():
        identity = pool["_identities"].get(identity_id)
        if identity:
            return json_response({
                "IdentityId": identity_id,
                "Logins": _identity_login_names(identity),
                "CreationDate": identity["CreationDate"],
                "LastModifiedDate": identity["LastModifiedDate"],
            })
    return error_response_json("ResourceNotFoundException", f"Identity {identity_id} not found.", 400)


def _merge_developer_identities(data):
    # Stub — return a new identity id
    return json_response({"IdentityId": _identity_id(data.get("IdentityPoolId", ""))})


def _unlink_developer_identity(data):
    return json_response({})


def _unlink_identity(data):
    return json_response({})


def _identity_tag_resource(data):
    arn = data.get("ResourceArn", "")
    tags = data.get("Tags", {})
    try:
        iid = _identity_pool_id_from_arn(arn)
    except _InvalidCognitoIdentityArn as exc:
        return error_response_json("InvalidParameterException", str(exc), 400)
    if not iid or iid not in _identity_pools:
        return error_response_json("ResourceNotFoundException", f"Resource {arn} not found.", 400)
    _identity_tags.setdefault(iid, {}).update(tags)
    return json_response({})


def _identity_untag_resource(data):
    arn = data.get("ResourceArn", "")
    tag_keys = data.get("TagKeys", [])
    try:
        iid = _identity_pool_id_from_arn(arn)
    except _InvalidCognitoIdentityArn as exc:
        return error_response_json("InvalidParameterException", str(exc), 400)
    if not iid or iid not in _identity_pools:
        return error_response_json("ResourceNotFoundException", f"Resource {arn} not found.", 400)
    for k in tag_keys:
        _identity_tags.get(iid, {}).pop(k, None)
    return json_response({})


def _identity_list_tags_for_resource(data):
    arn = data.get("ResourceArn", "")
    try:
        iid = _identity_pool_id_from_arn(arn)
    except _InvalidCognitoIdentityArn as exc:
        return error_response_json("InvalidParameterException", str(exc), 400)
    if not iid or iid not in _identity_pools:
        return error_response_json("ResourceNotFoundException", f"Resource {arn} not found.", 400)
    return json_response({"Tags": _identity_tags.get(iid, {})})


def _identity_pool_out(pool: dict) -> dict:
    return {k: v for k, v in pool.items() if not k.startswith("_")}


# ===========================================================================
# MISC HELPERS
# ===========================================================================

def _generate_temp_password(pool) -> str:
    # Ensure at least one char from each required class to satisfy default policy
    required = [
        secrets.choice(string.ascii_uppercase),
        secrets.choice(string.ascii_lowercase),
        secrets.choice(string.digits),
        secrets.choice("!@#$%^&*"),
    ]
    chars = string.ascii_uppercase + string.ascii_lowercase + string.digits + "!@#$%^&*"
    length = max(12, int(((pool.get("Policies") or {}).get("PasswordPolicy") or {}).get("MinimumLength") or 0))
    remaining = [secrets.choice(chars) for _ in range(length - len(required))]
    password = required + remaining
    secrets.SystemRandom().shuffle(password)
    return "".join(password)


# Attributes that AWS documents as case-sensitive in the ListUsers Filter; all
# other searchable attributes match case-insensitively.
_CASE_SENSITIVE_FILTER_ATTRIBUTES = {"username", "status"}


def _apply_user_filter(users: list, filter_str: str) -> list:
    """
    Supports Cognito filter syntax:
      "attribute_name" = "value"   (AWS official syntax; attribute name quoted)
      attribute_name = "value"     (unquoted, kept for backward compatibility)
      attribute_name ^= "value"    (starts with)
      attribute_name != "value"

    Attribute names are case-sensitive. Value matching is case-insensitive for
    most searchable attributes, but the ListUsers API reference documents
    "username" and "status" as case-sensitive.
    """
    m = re.match(r'"?(\w+)"?\s*(=|\^=|!=)\s*"([^"]*)"', filter_str.strip())
    if not m:
        logger.warning("Cognito: ListUsers Filter could not be parsed, ignoring: %r", filter_str)
        return users
    attr_name, op, value = m.group(1), m.group(2), m.group(3)
    case_sensitive = attr_name in _CASE_SENSITIVE_FILTER_ATTRIBUTES
    value_key = value if case_sensitive else value.casefold()
    result = []
    for user in users:
        attr_dict = _attr_list_to_dict(user.get("Attributes", []))
        # Also check top-level fields like username, status
        field_val = attr_dict.get(attr_name, "")
        if attr_name == "username":
            field_val = user.get("Username", "")
        elif attr_name == "status":
            # "status" filters on the account's Enabled/Disabled state (toggled by
            # AdminEnableUser/AdminDisableUser), not the UserStatus confirmation-state enum
            # (CONFIRMED, FORCE_CHANGE_PASSWORD, etc.). Matches real AWS Cognito's ListUsers
            # Filter semantics, where "status" = "Enabled" never matches UserStatus values.
            field_val = "Enabled" if user.get("Enabled", True) else "Disabled"
        elif attr_name == "email_verified":
            field_val = attr_dict.get("email_verified", "")
        field_key = field_val if case_sensitive else field_val.casefold()
        if op == "=" and field_key == value_key:
            result.append(user)
        elif op == "^=" and field_key.startswith(value_key):
            result.append(user)
        elif op == "!=" and field_key != value_key:
            result.append(user)
    return result


# ===========================================================================
# RESET
# ===========================================================================

def reset():
    _user_pools.clear()
    _pool_keys.clear()
    shutil.rmtree(_POOL_KEYS_DIR, ignore_errors=True)
    _pool_domain_map.clear()
    _identity_pools.clear()
    _identity_tags.clear()
    _auth_codes.clear()
    _authorization_codes.clear()
    _refresh_tokens.clear()
    _revoked_tokens.clear()
    _signed_out_tokens.clear()
    _refresh_token_families.clear()
    _challenge_sessions.clear()
    _pending_new_password.clear()
    _pending_hosted_mfa.clear()
    _mfa_setup_users.clear()
    _pending_user_auth.clear()
    _hosted_sessions.clear()
