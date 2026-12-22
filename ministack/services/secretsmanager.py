# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
SecretsManager Service Emulator.
JSON-based API via X-Amz-Target.
Supports: CreateSecret, GetSecretValue, ListSecrets, DeleteSecret,
          RestoreSecret, UpdateSecret, DescribeSecret, PutSecretValue,
          UpdateSecretVersionStage, TagResource, UntagResource,
          ListSecretVersionIds, RotateSecret, GetRandomPassword,
          ReplicateSecretToRegions,
          PutResourcePolicy, GetResourcePolicy, DeleteResourcePolicy,
          ValidateResourcePolicy.
"""

import base64
import copy
import json
import logging
import os
import re
import secrets as stdlib_secrets
import string
import time
from datetime import datetime, timedelta, timezone

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import spawn_background
from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    new_uuid,
    request_scope,
)
from ministack.core.responses import (
    json_response as _core_json_response,
)

logger = logging.getLogger("secretsmanager")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")


_secrets = AccountRegionScopedDict()
_resource_policies = AccountRegionScopedDict()
# name -> {
#   ARN, Name, Description, Tags: [{Key, Value}],
#   CreatedDate, LastChangedDate, LastAccessedDate,
#   DeletedDate (scheduled deletion epoch | None),
#   RotationEnabled, RotationLambdaARN, RotationRules,
#   ReplicationStatus: [{Region, Status, StatusMessage}],
#   Versions: { version_id: {SecretString, SecretBinary, CreatedDate, Stages: [str]} }
# }


def _drop_none(value):
    """AWS omits unset members; it never sends null."""
    if isinstance(value, dict):
        return {k: _drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_drop_none(v) for v in value]
    return value


def json_response(data, status=200, **kwargs):
    return _core_json_response(_drop_none(data), status, **kwargs)


# ── Persistence ────────────────────────────────────────────

def get_state():
    return {
        "secrets": copy.deepcopy(_secrets),
        "resource_policies": copy.deepcopy(_resource_policies),
    }


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    if data:
        _secrets.update(data.get("secrets", {}))
        _resource_policies.update(data.get("resource_policies", {}))




# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _secret_scope_from_arn(secret_id):
    try:
        spec = parse_arn(secret_id)
    except ArnParseError:
        return None
    if (
        spec.partition != "aws"
        or spec.service != "secretsmanager"
    ):
        return None
    prefix = "secret:"
    if not spec.resource.startswith(prefix):
        return None
    name = spec.resource[len(prefix):]
    if not name:
        return None
    return spec, name


def _secret_name_from_arn(secret_id):
    scope = _secret_scope_from_arn(secret_id)
    if not scope:
        return None
    spec, name = scope
    if spec.region != get_region() or spec.account_id != get_account_id():
        return None
    return name


def _secret_arn_for_region(secret, region):
    try:
        spec = parse_arn(secret["ARN"])
    except ArnParseError:
        return f"arn:aws:secretsmanager:{region}:{get_account_id()}:secret:{secret['Name']}-{new_uuid()[:6]}"
    return f"arn:{spec.partition}:secretsmanager:{region}:{spec.account_id}:{spec.resource}"


def _resolve(secret_id, *, use_arn_scope=False, cross_account=False):
    """Look up a secret by name or ARN.  Returns (storage_key, record) or (None, None).

    Supports three lookup modes (matching real AWS behaviour):
      1. By name:        "my-secret"
      2. By full ARN:    "arn:aws:secretsmanager:...:secret:my-secret-A1B2C3"
      3. By partial ARN: "arn:aws:secretsmanager:...:secret:my-secret" (no random suffix)

    ``use_arn_scope`` searches the region in the ARN. ``cross_account`` also
    lets the ARN name another account.
    """
    if not secret_id:
        return None, None
    if secret_id.startswith("arn:"):
        scope = _secret_scope_from_arn(secret_id)
        if not scope:
            return None, None
        spec, _ = scope
        if spec.account_id != get_account_id() and not cross_account:
            return None, None
        if use_arn_scope:
            candidates = _secrets.items_scoped(spec.account_id, spec.region)
        else:
            if spec.region != get_region():
                return None, None
            candidates = _secrets.items()
        for key, s in candidates:
            if s["ARN"] == secret_id:
                return key, s
        # A partial ARN is the full ARN minus the "-XXXXXX" suffix that
        # CreateSecret appends, so it must match exactly that and nothing
        # longer. A bare prefix test also matched "my-secret-admin-XXXXXX"
        # for "my-secret" and returned whichever was stored first.
        suffix_len = len("-") + 6
        for key, s in candidates:
            arn = s["ARN"]
            if (len(arn) == len(secret_id) + suffix_len
                    and arn.startswith(secret_id + "-")):
                return key, s
        return None, None
    if secret_id in _secrets:
        return secret_id, _secrets[secret_id]
    for key, s in _secrets.items():
        if s["ARN"] == secret_id:
            return key, s
    return None, None


def _find_stage_version(secret, stage):
    """Return (version_id, version_dict) for the version carrying *stage*."""
    for vid, ver in secret["Versions"].items():
        if stage in ver["Stages"]:
            return vid, ver
    return None, None


def resolve_secret_string(secret_id, version_stage="AWSCURRENT", version_id=None, cross_account=False):
    """Return the SecretString for *secret_id* at *version_stage* (or the
    version *version_id*), or None.

    Used by other services (e.g. ECS, CloudFormation dynamic references) that
    need to read a secret value in-process without going through the HTTP API.
    With *cross_account*, an ARN is read in the account it names.
    Returns None if the secret does not exist, is scheduled for deletion, or
    has no value for the stage / version.
    """
    _, secret = _resolve(secret_id, use_arn_scope=True, cross_account=cross_account)
    if not secret or secret.get("DeletedDate"):
        return None
    if version_id:
        ver = secret["Versions"].get(version_id)
    else:
        _, ver = _find_stage_version(secret, version_stage)
    if not ver:
        return None
    return ver.get("SecretString")


def _resolve_for_reader(secret_id):
    """``_resolve`` as Secrets Manager reads a SecretId for another service: an
    ARN whose name ends in a hyphen and six letters, digits or underscores is
    read as a full ARN, so it never matches as a partial one."""
    key, secret = _resolve(secret_id)
    if secret and secret_id.startswith("arn:") and secret["ARN"] != secret_id:
        scope = _secret_scope_from_arn(secret_id)
        if not scope or re.search(r"-[A-Za-z0-9_]{6}\Z", scope[1]):
            return None, None
    return key, secret


def resolve_secret_version(secret_id, version_id):
    """Return ``(secret, version)`` for the version *version_id* of
    *secret_id*, ``(secret, None)`` when *version_id* is None or unknown, or
    ``(None, None)``.

    Used by AppConfig to read a deployed version in-process. Only the
    caller's account and region are searched, and a secret scheduled for
    deletion resolves to ``(None, None)``.
    """
    _, secret = _resolve_for_reader(secret_id)
    if not secret or secret.get("DeletedDate"):
        return None, None
    return secret, secret["Versions"].get(version_id)


def find_secret(secret_id):
    """The secret *secret_id* names in the caller's account and region,
    whatever its state, or None."""
    return _resolve_for_reader(secret_id)[1]


def pull_through_secret(secret_id):
    """``(state, kms_key_id, secret_string)`` of the secret an ECR pull-through cache rule names, in the caller's
    account and region. *state* is "missing", "unreadable" (scheduled for deletion, or a binary value) or "ok"."""
    secret = find_secret(secret_id)
    if not secret:
        return "missing", None, None
    _, ver = _find_stage_version(secret, "AWSCURRENT")
    if not ver or (ver.get("SecretString") is None and ver.get("SecretBinary") is None):
        return "missing", None, None
    if secret.get("DeletedDate") or ver.get("SecretString") is None:
        return "unreadable", secret.get("KmsKeyId"), None
    return "ok", secret.get("KmsKeyId"), ver["SecretString"]


def secret_exists(secret_id):
    """True if *secret_id* (name, full or partial ARN) names a secret in the
    caller's account and region that is not scheduled for deletion and has a
    current value (a secret created without one has no version on AWS)."""
    _, secret = _resolve_for_reader(secret_id)
    if not secret or secret.get("DeletedDate"):
        return False
    _, ver = _find_stage_version(secret, "AWSCURRENT")
    return bool(ver) and (ver.get("SecretString") is not None or ver.get("SecretBinary") is not None)


def create_secret_in_process(name, secret_string, description=""):
    """Create a secret on behalf of another service (e.g. RDS managed master
    user passwords) without going through the HTTP API.

    The seam is one-directional: other services call into Secrets Manager,
    never the reverse. Returns the new secret's ARN, or None when a secret
    named *name* already exists.
    """
    if name in _secrets:
        return None
    arn, _ = _store_new_secret(name, secret_string=secret_string, description=description)
    return arn


def put_secret_value_in_process(secret_id, secret_string):
    """Store a new AWSCURRENT version for *secret_id* on behalf of another
    service, promoting stages the same way UpdateSecret does (old AWSCURRENT
    becomes AWSPREVIOUS). Returns True on success, False when the secret does
    not exist or is scheduled for deletion.
    """
    _, secret = _resolve(secret_id, use_arn_scope=True)
    if not secret or secret.get("DeletedDate"):
        return False
    _publish_new_version(secret, secret_string=secret_string)
    return True


def delete_secret_in_process(secret_id):
    """Force-delete *secret_id* on behalf of another service (no recovery
    window — mirrors RDS deleting its managed master user secret when the
    owning resource is deleted). Returns True when a secret was deleted.
    """
    key, secret = _resolve(secret_id, use_arn_scope=True)
    if not secret:
        return False
    _purge_secret(key, secret)
    return True


def _emit_secret_label_updated(secret, label, version_id):
    """Native Secrets Manager → EventBridge ``Secret Label Updated`` event, fired
    when a staging label moves to a new version — for every label except
    ``AWSPENDING`` / ``AWSPREVIOUS`` (custom labels included). Metadata-only
    changes (tags, description, rotation config, policy) do not emit. Delivered
    to the default event bus; failures are swallowed so they never break the
    mutation. (AWS: Secret event notifications.)"""
    try:
        from ministack.services import eventbridge as _eb
        _eb._dispatch_event({
            "EventId": new_uuid(),
            "Source": "aws.secretsmanager",
            "DetailType": "Secret Label Updated",
            "Detail": json.dumps({
                "name": secret["Name"],
                "labelUpdated": label,
                "versionId": version_id,
            }),
            "EventBusName": "default",
            "Time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "Resources": [secret["ARN"]],
            "Account": get_account_id(),
            "Region": get_region(),
        })
    except Exception:
        logger.exception("SecretsManager→EventBridge delivery failed for %s", secret.get("Name"))


def _apply_current_promotion(secret, new_vid):
    """
    Promote *new_vid* to AWSCURRENT.
    * old AWSCURRENT  →  AWSPREVIOUS
    * old AWSPREVIOUS  →  removed (a version left with no label is kept, deprecated)
    """
    old_curr_vid = None
    old_prev_vid = None
    for vid, ver in list(secret["Versions"].items()):
        if vid == new_vid:
            continue
        if "AWSCURRENT" in ver["Stages"]:
            old_curr_vid = vid
        if "AWSPREVIOUS" in ver["Stages"]:
            old_prev_vid = vid

    if old_prev_vid and old_prev_vid in secret["Versions"]:
        stages = secret["Versions"][old_prev_vid]["Stages"]
        if "AWSPREVIOUS" in stages:
            stages.remove("AWSPREVIOUS")

    if old_curr_vid and old_curr_vid in secret["Versions"]:
        stages = secret["Versions"][old_curr_vid]["Stages"]
        if "AWSCURRENT" in stages:
            stages.remove("AWSCURRENT")
        if "AWSPENDING" in stages:
            stages.remove("AWSPENDING")
        if "AWSPREVIOUS" not in stages:
            stages.append("AWSPREVIOUS")

    ver = secret["Versions"].get(new_vid)
    if ver:
        if "AWSCURRENT" not in ver["Stages"]:
            ver["Stages"].append("AWSCURRENT")
        if "AWSPENDING" in ver["Stages"]:
            ver["Stages"].remove("AWSPENDING")
        _emit_secret_label_updated(secret, "AWSCURRENT", new_vid)
    if secret.get("RotationEnabled"):
        # A new value set by hand counts as a rotation.
        secret["LastRotatedDate"] = int(time.time())
        _schedule_rotation(secret)


def _publish_new_version(secret, secret_string=None, secret_binary=None, version_id=None):
    """Add a new version to *secret* and promote it to AWSCURRENT.

    Shared by ``UpdateSecret`` and the in-process seam so stage promotion and
    replica sync cannot drift between the two paths. Returns the version id.
    """
    vid = version_id or new_uuid()
    now = int(time.time())
    secret["Versions"][vid] = {
        "SecretString": secret_string,
        "SecretBinary": secret_binary,
        "CreatedDate": now,
        "Stages": [],
    }
    _apply_current_promotion(secret, vid)
    secret["LastChangedDate"] = now
    _sync_replicas(secret)
    return vid


def _purge_secret(key, secret):
    """Remove *secret* (stored under *key*) and everything hanging off it:
    replicas and any orphaned resource policy."""
    _delete_replicas(secret)
    del _secrets[key]
    _resource_policies.pop(secret["ARN"], None)


def _vid_to_stages(secret):
    return {vid: list(ver["Stages"]) for vid, ver in secret["Versions"].items() if ver["Stages"]}


def _sync_replicas(secret):
    source_scope = _secret_scope_from_arn(secret["ARN"])
    account_id = source_scope[0].account_id if source_scope else get_account_id()
    source_region = source_scope[0].region if source_scope else get_region()
    for status in secret.get("ReplicationStatus", []):
        region = status.get("Region")
        if not region:
            continue
        if region == source_region:
            continue
        replica = _secrets.get_scoped(account_id, region, secret["Name"])
        if not replica:
            continue
        if replica.get("ARN") != _secret_arn_for_region(secret, region):
            continue
        replica_arn = replica["ARN"]
        replica_kms_key_id = replica.get("KmsKeyId")
        updated = copy.deepcopy(secret)
        updated["ARN"] = replica_arn
        updated["ReplicationStatus"] = []
        updated["_PrimarySecretArn"] = secret["ARN"]
        updated["_PrimaryRegion"] = source_region
        if replica_kms_key_id:
            updated["KmsKeyId"] = replica_kms_key_id
        else:
            updated.pop("KmsKeyId", None)
        _secrets.set_scoped(account_id, region, secret["Name"], updated)


def _is_replica(secret):
    return bool(secret.get("_PrimarySecretArn"))


def _replica_mutation_error():
    return error_response_json(
        "InvalidRequestException",
        "You can't perform this operation on a replica secret.",
        400,
    )


def _delete_replicas(secret):
    source_scope = _secret_scope_from_arn(secret["ARN"])
    account_id = source_scope[0].account_id if source_scope else get_account_id()
    source_region = source_scope[0].region if source_scope else get_region()
    for status in secret.get("ReplicationStatus", []):
        region = status.get("Region")
        if not region:
            continue
        if region == source_region:
            continue
        replica = _secrets.get_scoped(account_id, region, secret["Name"])
        if replica and replica.get("ARN") == _secret_arn_for_region(secret, region):
            _resource_policies.pop_scoped(account_id, region, replica["ARN"], None)
            _secrets.pop_scoped(account_id, region, secret["Name"], None)


def _replica_policy_targets(secret):
    source_scope = _secret_scope_from_arn(secret["ARN"])
    account_id = source_scope[0].account_id if source_scope else get_account_id()
    source_region = source_scope[0].region if source_scope else get_region()
    for status in secret.get("ReplicationStatus", []):
        region = status.get("Region")
        if not region:
            continue
        if region == source_region:
            continue
        replica = _secrets.get_scoped(account_id, region, secret["Name"])
        if replica and replica.get("ARN") == _secret_arn_for_region(secret, region):
            yield account_id, region, replica["ARN"]


def _sync_replica_resource_policy(secret, policy):
    for account_id, region, replica_arn in _replica_policy_targets(secret):
        _resource_policies.set_scoped(account_id, region, replica_arn, copy.deepcopy(policy))


def _delete_replica_resource_policies(secret):
    for account_id, region, replica_arn in _replica_policy_targets(secret):
        _resource_policies.pop_scoped(account_id, region, replica_arn, None)


def _unlink_from_primary(replica):
    primary_arn = replica.get("_PrimarySecretArn")
    if not primary_arn:
        return
    primary_scope = _secret_scope_from_arn(primary_arn)
    replica_scope = _secret_scope_from_arn(replica["ARN"])
    if not primary_scope or not replica_scope:
        return
    primary_spec, _ = primary_scope
    replica_spec, _ = replica_scope
    for _name, candidate in _secrets.items_scoped(primary_spec.account_id, primary_spec.region):
        if candidate.get("ARN") != primary_arn:
            continue
        candidate["ReplicationStatus"] = [
            status
            for status in candidate.get("ReplicationStatus", [])
            if status.get("Region") != replica_spec.region
        ]
        return


def _cleanup_overwritten_secret(secret):
    _delete_replicas(secret)
    if _is_replica(secret):
        _unlink_from_primary(secret)


def _remove_stage(secret, version_id, stage):
    """Detach *stage* from *version_id*. Returns True when a label was removed."""
    ver = secret["Versions"].get(version_id)
    if not ver or stage not in ver["Stages"]:
        return False
    ver["Stages"] = [label for label in ver["Stages"] if label != stage]
    return True


def _remove_stage_everywhere(secret, stage, except_version_id=None):
    for vid in list(secret["Versions"].keys()):
        if vid == except_version_id:
            continue
        _remove_stage(secret, vid, stage)


def _add_stage(secret, version_id, stage):
    ver = secret["Versions"].get(version_id)
    if ver and stage not in ver["Stages"]:
        ver["Stages"].append(stage)


# ---------------------------------------------------------------------------
# Router
# ---------------------------------------------------------------------------

def _parse_request_body(body):
    """The request must be one JSON object. Anything else is a SerializationException (captured for every
    action): a top-level list names itself, and the rest carry no message at all."""
    def refusal(message=None):
        data = {"__type": "SerializationException"}
        if message:
            data["Message"] = message
        # AWS sends this one as json 1.1 with no x-amzn-errortype header.
        return None, (400, {"Content-Type": "application/x-amz-json-1.1"}, json.dumps(data).encode("utf-8"))

    raw = body if isinstance(body, bytes) else (body or "").encode("utf-8")
    if raw.startswith(b"\xef\xbb\xbf"):
        return refusal()
    def reject_constant(name):
        raise ValueError(name)  # NaN and Infinity are not JSON

    try:
        # A stray invalid byte inside a string is accepted by AWS, so it is replaced rather than refused.
        data = json.loads(raw.decode("utf-8", errors="replace"), parse_constant=reject_constant)
    except ValueError:
        return refusal()
    if isinstance(data, list):
        return refusal("Start of list found where not expected")
    if not isinstance(data, dict):
        return refusal()
    return data, None


async def handle_request(method, path, headers, body, query_params):
    target = headers.get("x-amz-target", "")
    action = target.split(".")[-1] if "." in target else ""

    data, error = _parse_request_body(body)
    if error:
        return error

    handlers = {
        "CreateSecret": _create_secret,
        "GetSecretValue": _get_secret_value,
        "BatchGetSecretValue": _batch_get_secret_value,
        "ListSecrets": _list_secrets,
        "DeleteSecret": _delete_secret,
        "RestoreSecret": _restore_secret,
        "UpdateSecret": _update_secret,
        "DescribeSecret": _describe_secret,
        "PutSecretValue": _put_secret_value,
        "UpdateSecretVersionStage": _update_secret_version_stage,
        "TagResource": _tag_resource,
        "UntagResource": _untag_resource,
        "ListSecretVersionIds": _list_secret_version_ids,
        "RotateSecret": _rotate_secret,
        "CancelRotateSecret": _cancel_rotate_secret,
        "GetRandomPassword": _get_random_password,
        "ReplicateSecretToRegions": _replicate_secret_to_regions,
        "RemoveRegionsFromReplication": _remove_regions_from_replication,
        "StopReplicationToReplica": _stop_replication_to_replica,
        "PutResourcePolicy": _put_resource_policy,
        "GetResourcePolicy": _get_resource_policy,
        "DeleteResourcePolicy": _delete_resource_policy,
        "ValidateResourcePolicy": _validate_resource_policy,
    }

    handler = handlers.get(action)
    if not handler:
        return error_response_json("InvalidRequestException", f"Unknown action: {action}", 400)
    if action == "BatchGetSecretValue":
        from ministack.app import AUTH
        from ministack.core.router import extract_access_key_id

        access_key = (extract_access_key_id(headers, query_params) or "") if AUTH else None
        return handler(data, access_key)
    owner, secret = _foreign_secret(action, data)
    if owner:
        refused = _foreign_key_refusal(action, secret, owner)
        if refused:
            return refused
        with request_scope(owner, get_region()):
            return handler(data)
    return handler(data)


_FOREIGN_ACTIONS = {"GetSecretValue": "Decrypt", "PutSecretValue": "GenerateDataKey", "DescribeSecret": None}


def _foreign_secret(action, data):
    """``(owner account, secret)`` for a call naming another account's secret by ARN in this region."""
    secret_id = data.get("SecretId") if isinstance(data, dict) else None
    if action not in _FOREIGN_ACTIONS or not isinstance(secret_id, str) or not secret_id.startswith("arn:"):
        return None, None
    scope = _secret_scope_from_arn(secret_id)
    if not scope or scope[0].account_id == get_account_id() or scope[0].region != get_region():
        return None, None
    _, secret = _resolve(secret_id, use_arn_scope=True, cross_account=True)
    return (scope[0].account_id, secret) if secret else (None, None)


def _foreign_key_refusal(action, secret, owner):
    """Under AUTH=true, a value read or write of another account's secret needs a customer managed key whose
    policy allows the caller; the AWS managed key cannot be used across accounts (AWS capture)."""
    from ministack.app import AUTH
    from ministack.services import kms
    kms_action = _FOREIGN_ACTIONS[action]
    if not AUTH or kms_action is None:
        return None
    kms_key = secret.get("KmsKeyId") or ""
    if not kms_key or kms_key.endswith("alias/aws/secretsmanager"):
        return error_response_json("InvalidRequestException", "You can't access a secret from a different AWS "
                                   "account if you encrypt the secret with the default KMS service key.", 400)
    if not kms_key.startswith("arn:"):
        kms_key = f"arn:aws:kms:{get_region()}:{owner}:{'' if kms_key.startswith('alias/') else 'key/'}{kms_key}"
    _owner, key = kms._foreign_key(kms_key)
    if not key or not kms.key_policy_allows_caller(key, kms_action):
        return error_response_json("AccessDeniedException", "Access to KMS is not allowed", 400)
    return None


def _kms_value_error(kms_key_id, operation):
    """The error a value read ("decrypt"), write ("encrypt") or CreateSecret ("create") gets when the secret's
    customer managed key is disabled or pending deletion (AWS capture), or None."""
    from ministack.services import kms
    state = kms.held_key_state_error(kms_key_id) if kms_key_id else None
    if state is None:
        return None
    code, message = state
    if operation == "create" and code == "DisabledException":
        return error_response_json("InvalidParameterException",
                                   "The operation failed because the specified KMS key is disabled.", 400)
    detail = f"{message} (Service: AWSKMS; Status Code: 400; Error Code: {code}; Request ID: {new_uuid()}; Proxy: null)"
    if operation == "create":
        return error_response_json("PreconditionNotMetException", detail, 400)
    if operation == "decrypt":
        return error_response_json("DecryptionFailure", f"Secrets Manager can't decrypt the secret value: {detail}", 400)
    return error_response_json("EncryptionFailure", f"Secrets Manager can't encrypt the secret value: {detail}", 400)


# ---------------------------------------------------------------------------
# Actions
# ---------------------------------------------------------------------------

def _store_new_secret(name, secret_string=None, secret_binary=None, description="",
                      tags=None, kms_key_id=None, rotation_lambda_arn=None,
                      rotation_rules=None, version_id=None):
    """Store a brand-new secret; the caller must have checked *name* is free.

    Returns ``(arn, version_id)`` of the created secret; without a value there is no version (None).
    """
    arn = f"arn:aws:secretsmanager:{get_region()}:{get_account_id()}:secret:{name}-{new_uuid()[:6]}"
    has_value = secret_string is not None or secret_binary is not None
    vid = (version_id or new_uuid()) if has_value else None
    now = int(time.time())

    _secrets[name] = {
        "ARN": arn,
        "Name": name,
        "Description": description,
        "Tags": list(tags or []),
        "CreatedDate": now,
        "LastChangedDate": now,
        "LastAccessedDate": None,
        "DeletedDate": None,
        "RotationEnabled": None,
        "RotationLambdaARN": rotation_lambda_arn,
        "RotationRules": rotation_rules,
        "KmsKeyId": kms_key_id,
        "ReplicationStatus": [],
        "Versions": {vid: {
            "SecretString": secret_string,
            "SecretBinary": secret_binary,
            "CreatedDate": now,
            "Stages": ["AWSCURRENT"],
        }} if has_value else {},
        "CreateRequestToken": version_id,
    }
    return arn, vid


def _token_in_use(secret, token, data):
    """The refusal for a ClientRequestToken that already names a version of *secret* with other values, else None."""
    version = secret["Versions"].get(token)
    if version is None or (version.get("SecretString"), version.get("SecretBinary")) == (
            data.get("SecretString"), data.get("SecretBinary")):
        return None
    return error_response_json(
        "ResourceExistsException",
        f"You can't use ClientRequestToken {token} because that value is already in use "
        f"for a version of secret {secret['ARN']}.", 400,
    )


def _create_secret(data):
    name = data.get("Name")
    if not name:
        return error_response_json("InvalidParameterException", "Name is required.", 400)
    token = data.get("ClientRequestToken")
    if name in _secrets:
        existing = _secrets[name]
        if not token or existing.get("DeletedDate") or (
                token not in existing["Versions"] and token != existing.get("CreateRequestToken")):
            return error_response_json(
                "ResourceExistsException",
                f"The operation failed because the secret {name} already exists.", 400,
            )
        refused = _token_in_use(existing, token, data)
        if refused:
            return refused
        if token not in existing["Versions"] and (
                data.get("SecretString") is not None or data.get("SecretBinary") is not None):
            _publish_new_version(existing, data.get("SecretString"), data.get("SecretBinary"), version_id=token)
        result = {"ARN": existing["ARN"], "Name": name}
        if token in existing["Versions"]:
            result["VersionId"] = token
        return json_response(result)
    kms_error = _kms_value_error(data.get("KmsKeyId"), "create")
    if kms_error:
        return kms_error

    arn, vid = _store_new_secret(
        name,
        secret_string=data.get("SecretString"),
        secret_binary=data.get("SecretBinary"),
        description=data.get("Description", ""),
        tags=data.get("Tags"),
        kms_key_id=data.get("KmsKeyId"),
        rotation_lambda_arn=data.get("RotationLambdaARN"),
        rotation_rules=data.get("RotationRules"),
        version_id=token,
    )
    result = {"ARN": arn, "Name": name}
    if vid:
        result["VersionId"] = vid
    if data.get("AddReplicaRegions"):
        replicated = _replicate_secret_to_regions({
            "SecretId": arn,
            "AddReplicaRegions": data["AddReplicaRegions"],
            "ForceOverwriteReplicaSecret": data.get("ForceOverwriteReplicaSecret", False),
        })
        if replicated[0] != 200:
            _secrets.pop(name, None)
            return replicated
        result["ReplicationStatus"] = _secrets[name]["ReplicationStatus"]
    return json_response(result)


def _get_secret_value(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    kms_error = _kms_value_error(secret.get("KmsKeyId"), "decrypt")
    if kms_error:
        return kms_error

    secret["LastAccessedDate"] = int(time.time())

    req_vid = data.get("VersionId")
    req_stage = data.get("VersionStage", "AWSCURRENT")

    if req_vid:
        ver = secret["Versions"].get(req_vid)
        if not ver:
            return error_response_json(
                "ResourceNotFoundException",
                f"Secrets Manager can't find the specified secret version: {req_vid}.", 400,
            )
        vid = req_vid
    else:
        vid, ver = _find_stage_version(secret, req_stage)
        if not ver:
            return error_response_json(
                "ResourceNotFoundException",
                f"Secrets Manager can't find the specified secret value for staging label: {req_stage}.", 400,
            )

    result = {
        "ARN": secret["ARN"],
        "Name": secret["Name"],
        "VersionId": vid,
        "CreatedDate": ver["CreatedDate"],
    }
    if ver["Stages"]:
        result["VersionStages"] = list(ver["Stages"])
    if ver.get("SecretString") is not None:
        result["SecretString"] = ver["SecretString"]
    if ver.get("SecretBinary") is not None:
        result["SecretBinary"] = ver["SecretBinary"]
    return json_response(result)


def _batch_get_secret_value(data, access_key=None):
    """``access_key`` is None without AUTH. With it, a request by ``Filters``
    also needs ``secretsmanager:ListSecrets``, and a secret the caller holds no
    ``secretsmanager:GetSecretValue`` on is reported in ``Errors``. The primary
    check has already authenticated the key, so only policy denials occur."""
    from ministack.core.iam_actions import access_denied_response
    from ministack.core.iam_evaluator import enforce

    secret_ids = data.get("SecretIdList", [])
    results = []
    errors = []

    def authorize(action, resource_arn):
        if access_key is None:
            return None
        return enforce(access_key, action, "secretsmanager", get_region(), resource_arn=resource_arn)

    if secret_ids:
        targets = secret_ids
    else:
        denied = authorize("secretsmanager:ListSecrets", "*")
        if denied:
            return access_denied_response("secretsmanager", "secretsmanager:ListSecrets",
                                          getattr(denied, "principal_arn", ""), new_uuid(),
                                          explicit_deny=getattr(denied, "decision", "") == "Deny")
        names = sorted(n for n, s in _secrets.items() if not s.get("DeletedDate"))
        targets = [_secrets[n]["ARN"] for n in _filter_secret_names(names, data.get("Filters", []))]

    for sid in targets:
        _, secret = _resolve(sid)
        resource_arn = secret["ARN"] if secret else (
            sid if sid.startswith("arn:")
            else f"arn:aws:secretsmanager:{get_region()}:{get_account_id()}:secret:{sid}")
        denied = authorize("secretsmanager:GetSecretValue", resource_arn)
        if denied:
            principal = getattr(denied, "principal_arn", "")
            errors.append({
                "SecretId": sid,
                "ErrorCode": "AccessDeniedException",
                "Message": (
                    f"User: {principal} is not authorized to perform: "
                    f"secretsmanager:GetSecretValue on resource: {sid} "
                    + ("with an explicit deny in a resource-based policy"
                       if getattr(denied, "resource_policy_arn", "") else
                       "with an explicit deny in an identity-based policy"
                       if getattr(denied, "decision", "") == "Deny" else
                       "because no identity-based policy allows the secretsmanager:GetSecretValue action")
                ),
            })
            continue
        resp = _get_secret_value({"SecretId": sid})
        status, _, body = resp
        parsed = json.loads(body) if isinstance(body, bytes) else json.loads(body)
        if status >= 400:
            errors.append({
                "SecretId": sid,
                "ErrorCode": parsed.get("__type", "UnknownError"),
                "Message": parsed.get("message", ""),
            })
        else:
            results.append(parsed)

    return json_response({"SecretValues": results, "Errors": errors})


def _list_secrets(data):
    max_results = min(data.get("MaxResults", 100), 100)
    next_token = data.get("NextToken")
    filters = data.get("Filters", [])
    include_planned_deletion = bool(data.get("IncludePlannedDeletion", False))

    names = _filter_secret_names(sorted(
        n for n, s in _secrets.items()
        if include_planned_deletion or not s.get("DeletedDate")
    ), filters)

    start = 0
    if next_token:
        try:
            start = int(base64.b64decode(next_token))
        except Exception:
            pass

    page = names[start:start + max_results]
    secret_list = []
    for n in page:
        s = _secrets[n]
        entry = {
            "ARN": s["ARN"],
            "Name": s["Name"],
            "Description": s.get("Description", ""),
            "CreatedDate": s["CreatedDate"],
            "LastChangedDate": s["LastChangedDate"],
            "LastAccessedDate": s.get("LastAccessedDate"),
            "Tags": s.get("Tags", []),
            "SecretVersionsToStages": _vid_to_stages(s),
            "RotationEnabled": bool(s.get("RotationEnabled")),
            "LastRotatedDate": s.get("LastRotatedDate"),
            "NextRotationDate": s.get("NextRotationDate") if s.get("RotationEnabled") else None,
        }
        if s.get("DeletedDate"):
            entry["DeletedDate"] = s["DeletedDate"]
        if _primary_region(s):
            entry["PrimaryRegion"] = _primary_region(s)
        secret_list.append(entry)

    resp: dict = {"SecretList": secret_list}
    end = start + max_results
    if end < len(names):
        resp["NextToken"] = base64.b64encode(str(end).encode()).decode()
    return json_response(resp)


def _filter_secret_names(names, filters):
    """The ``names`` that pass every ListSecrets-style filter."""
    for f in filters:
        key = f.get("Key", "")
        values = [v.lower() for v in f.get("Values", [])]
        if key == "name":
            names = [n for n in names if any(v in n.lower() for v in values)]
        elif key == "tag-key":
            names = [n for n in names
                     if any(t.get("Key", "").lower() in values for t in _secrets[n].get("Tags", []))]
        elif key == "tag-value":
            names = [n for n in names
                     if any(t.get("Value", "").lower() in values for t in _secrets[n].get("Tags", []))]
        elif key == "description":
            names = [n for n in names
                     if any(v in _secrets[n].get("Description", "").lower() for v in values)]
    return names


def _delete_secret(data):
    secret_id = data.get("SecretId")
    key, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    force = data.get("ForceDeleteWithoutRecovery", False)
    window = data.get("RecoveryWindowInDays")

    # "If you forcibly delete an already deleted or nonexistent secret, the
    # operation does not return ResourceNotFoundException." A force delete
    # purges a secret that is already scheduled for deletion.
    if secret.get("DeletedDate") and not force:
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was already scheduled for deletion.", 400,
        )

    if force and window is not None:
        return error_response_json(
            "InvalidParameterException",
            "You can't use ForceDeleteWithoutRecovery in conjunction with RecoveryWindowInDays.", 400,
        )
    if window is None:
        window = 30
    if not force and not (7 <= window <= 30):
        return error_response_json(
            "InvalidParameterException",
            "RecoveryWindowInDays value must be between 7 and 30 days (inclusive).", 400,
        )
    # AWS checks these after the request itself is valid, for a forced delete as well.
    if _is_replica(secret):
        return error_response_json(
            "InvalidParameterException",
            "Operation not permitted on a replica secret. Call must be made in primary secret's region.", 400,
        )
    source_scope = _secret_scope_from_arn(secret["ARN"])
    source_region = source_scope[0].region if source_scope else get_region()
    replica_regions = sorted(
        status["Region"] for status in secret.get("ReplicationStatus", [])
        if status.get("Region") and status["Region"] != source_region
    )
    if replica_regions:
        return error_response_json(
            "InvalidParameterException",
            f"You can't delete secret {secret['ARN']} that still has replica regions [{', '.join(replica_regions)}].",
            400,
        )

    now = int(time.time())
    deletion_date = now if force else now + window * 86400

    if force:
        arn, sname = secret["ARN"], secret["Name"]
        # _purge_secret also cleans up any associated resource policy —
        # otherwise it lingers as an orphan keyed by the now-deleted ARN,
        # invisible to the API but still consuming memory and surviving
        # warm boot via the persistence path.
        _purge_secret(key, secret)
        return json_response({"ARN": arn, "Name": sname, "DeletionDate": deletion_date})

    secret["DeletedDate"] = deletion_date
    _sync_replicas(secret)
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"], "DeletionDate": deletion_date})


def _restore_secret(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if not secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "Secret is not scheduled for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()
    secret["DeletedDate"] = None
    _sync_replicas(secret)
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"]})


def _update_secret(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()

    if "Description" in data:
        secret["Description"] = data["Description"]
    if "KmsKeyId" in data:
        secret["KmsKeyId"] = data["KmsKeyId"]

    has_new_value = "SecretString" in data or "SecretBinary" in data
    if not has_new_value:
        secret["LastChangedDate"] = int(time.time())
        _sync_replicas(secret)
        return json_response({"ARN": secret["ARN"], "Name": secret["Name"]})

    vid = _publish_new_version(
        secret,
        secret_string=data.get("SecretString"),
        secret_binary=data.get("SecretBinary"),
    )
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"], "VersionId": vid})


def _primary_region(secret):
    """The Region AWS reports as a secret's PrimaryRegion: a replica's source Region, the secret's own
    Region when it has replicas, and nothing for a secret that is not replicated."""
    if secret.get("_PrimaryRegion"):
        return secret["_PrimaryRegion"]
    region = secret["ARN"].split(":")[3]
    # Only replicas elsewhere count: a legacy status naming the secret's own Region is not a replica.
    if any(r.get("Region") != region for r in secret.get("ReplicationStatus") or []):
        return region
    return None


def _describe_secret(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )

    result = {
        "ARN": secret["ARN"],
        "Name": secret["Name"],
        "Description": secret.get("Description", ""),
        "CreatedDate": secret["CreatedDate"],
        "LastChangedDate": secret["LastChangedDate"],
        "LastAccessedDate": secret.get("LastAccessedDate"),
        "Tags": secret.get("Tags", []),
        "VersionIdsToStages": _vid_to_stages(secret),
        # Null until the secret is first configured for rotation.
        "RotationEnabled": secret.get("RotationEnabled"),
        "LastRotatedDate": secret.get("LastRotatedDate"),
        "NextRotationDate": secret.get("NextRotationDate") if secret.get("RotationEnabled") else None,
    }
    if secret.get("DeletedDate"):
        result["DeletedDate"] = secret["DeletedDate"]
    if _primary_region(secret):
        result["PrimaryRegion"] = _primary_region(secret)
    if secret.get("KmsKeyId"):
        result["KmsKeyId"] = secret["KmsKeyId"]
    if secret.get("RotationLambdaARN"):
        result["RotationLambdaARN"] = secret["RotationLambdaARN"]
    if secret.get("RotationRules"):
        result["RotationRules"] = secret["RotationRules"]
    if secret.get("ReplicationStatus"):
        result["ReplicationStatus"] = secret["ReplicationStatus"]
    return json_response(result)


def _put_secret_value(data):
    if data.get("VersionStages") == []:
        return error_response_json(
            "ValidationException",
            "1 validation error detected: Value '[]' at 'versionStages' failed to satisfy constraint: "
            "Member must have length greater than or equal to 1", 400,
        )
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()
    kms_error = _kms_value_error(secret.get("KmsKeyId"), "encrypt")
    if kms_error:
        return kms_error

    vid = data.get("ClientRequestToken") or new_uuid()
    if vid in secret["Versions"]:
        refused = _token_in_use(secret, vid, data)
        if refused:
            return refused
        ver = secret["Versions"][vid]
        added = [label for label in data.get("VersionStages", ["AWSCURRENT"]) if label not in ver["Stages"]]
        for label in added:
            if label == "AWSCURRENT":
                _remove_stage(secret, vid, "AWSPREVIOUS")
                _apply_current_promotion(secret, vid)
            else:
                _remove_stage_everywhere(secret, label, except_version_id=vid)
                ver["Stages"].append(label)
        if added:
            secret["LastChangedDate"] = int(time.time())
            _sync_replicas(secret)
        return json_response({"ARN": secret["ARN"], "Name": secret["Name"], "VersionId": vid,
                              "VersionStages": list(ver["Stages"])})
    stages = data.get("VersionStages", ["AWSCURRENT"])
    now = int(time.time())
    first_version = not secret["Versions"]

    secret["Versions"][vid] = {
        "SecretString": data.get("SecretString"),
        "SecretBinary": data.get("SecretBinary"),
        "CreatedDate": now,
        "Stages": [],
    }

    if "AWSCURRENT" in stages:
        _apply_current_promotion(secret, vid)
    else:
        for _lbl in stages:
            _remove_stage_everywhere(secret, _lbl, except_version_id=vid)
        # The first version of a secret gets AWSCURRENT whatever VersionStages names (AWS capture).
        secret["Versions"][vid]["Stages"] = (["AWSCURRENT"] if first_version else []) + list(stages)
        for _lbl in stages:
            if _lbl not in ("AWSCURRENT", "AWSPENDING", "AWSPREVIOUS"):
                _emit_secret_label_updated(secret, _lbl, vid)

    secret["LastChangedDate"] = now
    _sync_replicas(secret)
    return json_response({
        "ARN": secret["ARN"],
        "Name": secret["Name"],
        "VersionId": vid,
        "VersionStages": list(secret["Versions"][vid]["Stages"]),
    })


def _update_secret_version_stage(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()

    version_stage = data.get("VersionStage")
    move_to_vid = data.get("MoveToVersionId")
    remove_from_vid = data.get("RemoveFromVersionId")

    if not version_stage:
        return error_response_json(
            "InvalidParameterException",
            "VersionStage is required.", 400,
        )
    if not move_to_vid and not remove_from_vid:
        return error_response_json(
            "InvalidParameterException",
            "You must specify MoveToVersionId or RemoveFromVersionId.", 400,
        )

    for version_id in [move_to_vid, remove_from_vid]:
        if version_id and version_id not in secret["Versions"]:
            return error_response_json(
                "ResourceNotFoundException",
                f"Secrets Manager can't find the specified secret version: {version_id}.", 400,
            )

    current_vid, _ = _find_stage_version(secret, version_stage)
    if move_to_vid:
        if current_vid and current_vid != move_to_vid:
            if not remove_from_vid:
                return error_response_json(
                    "InvalidParameterException",
                    f"The staging label {version_stage} is currently attached to version {current_vid}. "
                    "You must specify RemoveFromVersionId to move it.",
                    400,
                )
            if remove_from_vid != current_vid:
                return error_response_json(
                    "InvalidParameterException",
                    f"The staging label {version_stage} is currently attached to version {current_vid}, "
                    f"not version {remove_from_vid}.",
                    400,
                )
        elif remove_from_vid and remove_from_vid not in (current_vid, move_to_vid):
            return error_response_json(
                "InvalidParameterException",
                f"The staging label {version_stage} is not attached to version {remove_from_vid}.",
                400,
            )

    if remove_from_vid and not move_to_vid and current_vid != remove_from_vid:
        return error_response_json(
            "InvalidParameterException",
            f"The staging label {version_stage} is not attached to version {remove_from_vid}.",
            400,
        )

    old_current_vid = current_vid if version_stage == "AWSCURRENT" else None

    if remove_from_vid and remove_from_vid != move_to_vid:
        _remove_stage(secret, remove_from_vid, version_stage)

    if move_to_vid:
        _remove_stage_everywhere(secret, version_stage, except_version_id=move_to_vid)
        _add_stage(secret, move_to_vid, version_stage)
        if version_stage not in ("AWSPENDING", "AWSPREVIOUS"):
            _emit_secret_label_updated(secret, version_stage, move_to_vid)

        if old_current_vid and old_current_vid != move_to_vid:
            _remove_stage_everywhere(secret, "AWSPREVIOUS")
            _add_stage(secret, old_current_vid, "AWSPREVIOUS")

    secret["LastChangedDate"] = int(time.time())
    _sync_replicas(secret)
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"]})


def _tag_resource(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()
    existing = {t["Key"]: t for t in secret.get("Tags", [])}
    for t in data.get("Tags", []):
        existing[t["Key"]] = t
    secret["Tags"] = list(existing.values())
    _sync_replicas(secret)
    return json_response({})


def _untag_resource(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()
    keys_to_remove = set(data.get("TagKeys", []))
    secret["Tags"] = [t for t in secret.get("Tags", []) if t["Key"] not in keys_to_remove]
    _sync_replicas(secret)
    return json_response({})


def _list_secret_version_ids(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )

    max_results = min(data.get("MaxResults", 100), 100)
    next_token = data.get("NextToken")

    include_deprecated = data.get("IncludeDeprecated", False)
    all_vids = sorted(vid for vid, ver in secret["Versions"].items() if include_deprecated or ver["Stages"])
    start = 0
    if next_token:
        try:
            start = int(base64.b64decode(next_token))
        except Exception:
            pass

    page = all_vids[start:start + max_results]
    versions = []
    for vid in page:
        ver = secret["Versions"][vid]
        entry = {"VersionId": vid, "CreatedDate": ver["CreatedDate"]}
        if ver["Stages"]:
            entry["VersionStages"] = list(ver["Stages"])
        versions.append(entry)

    resp: dict = {
        "ARN": secret["ARN"],
        "Name": secret["Name"],
        "Versions": versions,
    }
    end = start + max_results
    if end < len(all_vids):
        resp["NextToken"] = base64.b64encode(str(end).encode()).decode()
    return json_response(resp)


_RATE = re.compile(r"rate\((\d+) (hours?|days?)\)")


def _rotation_rules_error(rules):
    """The refusal RotateSecret returns for these RotationRules, or None (AWS captures 2026-11-26)."""
    days, duration, expression = (rules.get(k) for k in ("AutomaticallyAfterDays", "Duration", "ScheduleExpression"))
    invalid = []
    if days is not None and not 1 <= int(days) <= 1000:
        bound = "less than or equal to 1000" if int(days) > 1000 else "greater than or equal to 1"
        invalid.append(f"Value '{days}' at 'rotationRules.automaticallyAfterDays' failed to satisfy constraint: "
                       f"Member must have value {bound}")
    if duration is not None:
        if not re.fullmatch(r"[0-9]+h", duration):
            invalid.append(f"Value '{duration}' at 'rotationRules.duration' failed to satisfy constraint: "
                           "Member must satisfy regular expression pattern: [0-9]+h")
        if not 2 <= len(duration) <= 3:
            bound = "less than or equal to 3" if len(duration) > 3 else "greater than or equal to 2"
            invalid.append(f"Value '{duration}' at 'rotationRules.duration' failed to satisfy constraint: "
                           f"Member must have length {bound}")
    if invalid:
        count = "1 validation error" if len(invalid) == 1 else f"{len(invalid)} validation errors"
        return error_response_json("ValidationException", f"{count} detected: " + "; ".join(invalid), 400)

    def refuse(message):
        return error_response_json("InvalidParameterException", message, 400)

    if days is not None and expression:
        return refuse("You cannot specify both rotation frequency and schedule expression together.")
    if duration is not None and days is None and not expression:
        return refuse("You must provide a schedule expression or rotation frequency when using the duration option.")
    hours = int(duration[:-1]) if duration else None
    if hours is not None and not 1 <= hours <= 24:
        return refuse("Duration must be at least 1 hour, at most 24 hour.")
    if expression:
        rate = _RATE.fullmatch(expression)
        if rate and rate.group(2).startswith("hour"):
            if not 4 <= int(rate.group(1)) < 24:
                return refuse("Rate in hour should be least 4 and less than 24.")
            if hours is not None and hours > int(rate.group(1)):
                return refuse("Duration cannot be greater than Rate in hour.")
        elif rate:
            if not 0 < int(rate.group(1)) <= 1000:
                return refuse("Rate in day should be greater than 0 and less than 1000.")
        else:
            fields = _rotation_cron(expression)
            if fields is None:
                return refuse("Invalid schedule expression.")
            if hours is not None and max(fields[1]) + hours > 24:
                return refuse("Starting hour and duration must be within a day.")
    return None


def _rotation_cron(expression):
    """Parsed cron() fields, or None. Rotation windows start on the hour and repeat within a year."""
    from ministack.services import eventbridge

    parts = expression[5:-1].split() if expression.startswith("cron(") and expression.endswith(")") else []
    if len(parts) != 6 or parts[0] != "0" or parts[5] != "*":
        return None
    if parts[1].startswith("/"):
        parts[1] = "0" + parts[1]
    return eventbridge._parse_cron_fields(f"cron({' '.join(parts)})")


def _rotation_schedule(rules, last_rotated):
    """(AutomaticallyAfterDays, NextRotationDate) for these rules. NextRotationDate is the end of the next
    rotation window: AWS capture 2026-11-26 and the RotationRules documentation."""
    now = datetime.now(timezone.utc)
    base = datetime.fromtimestamp(last_rotated, timezone.utc) if last_rotated else now
    duration = rules.get("Duration")
    window = timedelta(hours=int(duration[:-1])) if duration else None
    expression = rules.get("ScheduleExpression")
    rate = _RATE.fullmatch(expression) if expression else None
    if rate and rate.group(2).startswith("hour"):
        start = base.replace(minute=0, second=0, microsecond=0) + timedelta(hours=int(rate.group(1)))
        days, window = 1, window or timedelta(hours=1)
    elif expression and not rate:
        from ministack.services import eventbridge

        start = eventbridge._cron_next_fire(_rotation_cron(expression), now)
        if "/" in expression.split()[1]:
            days, window = 1, window or timedelta(hours=1)
        else:
            days = (start.date() - now.date()).days
    else:
        days = int(rate.group(1)) if rate else int(rules["AutomaticallyAfterDays"])
        start = base.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=days)
    end = start + window if window else start.replace(hour=0) + timedelta(days=1)
    return days, int((end - timedelta(seconds=1)).timestamp())


def _schedule_rotation(secret):
    rules = secret.get("RotationRules")
    if rules:
        days, secret["NextRotationDate"] = _rotation_schedule(rules, secret.get("LastRotatedDate"))
        secret["RotationRules"] = {"AutomaticallyAfterDays": days,
                                   **{k: rules[k] for k in ("Duration", "ScheduleExpression") if rules.get(k)}}


def _rotate_secret(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()
    rules = data.get("RotationRules")
    refused = _rotation_rules_error(rules) if rules else None
    if refused:
        return refused
    lambda_arn = data.get("RotationLambdaARN") or secret.get("RotationLambdaARN")
    if not lambda_arn:
        return error_response_json(
            "InvalidRequestException", "No Lambda rotation function ARN is associated with this secret.", 400)

    secret["RotationLambdaARN"] = lambda_arn
    if rules:
        secret["RotationRules"] = dict(rules)
        _schedule_rotation(secret)
    elif rules is not None:
        # Empty rules drop the rules; the rotation date already scheduled stays.
        secret["RotationRules"] = None
    secret["RotationEnabled"] = True

    vid = data.get("ClientRequestToken", new_uuid())
    if data.get("RotateImmediately", True) is not False:
        # The function gets createSecret, setSecret, testSecret and finishSecret and moves the stages itself.
        steps = ("createSecret", "setSecret", "testSecret", "finishSecret")
    else:
        # testSecret alone, against an AWSPENDING version created for the test and removed after it.
        steps = ("testSecret",)
        current = _find_stage_version(secret, "AWSCURRENT")[1] or {}
        _remove_stage_everywhere(secret, "AWSPENDING")
        secret["Versions"][vid] = {"SecretString": current.get("SecretString"),
                                   "SecretBinary": current.get("SecretBinary"), "CreatedDate": int(time.time()),
                                   "Stages": ["AWSPENDING"], "_RotationTest": True}
    secret["LastChangedDate"] = int(time.time())
    _sync_replicas(secret)
    spawn_background(_run_rotation, secret, lambda_arn, vid, steps, thread_name="secretsmanager-rotation")
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"], "VersionId": vid})


def _run_rotation(secret, lambda_arn: str, token: str, steps) -> None:
    from ministack.services import lambda_svc

    record, config, _name = lambda_svc._get_func_record_for_ref(lambda_arn)
    if record is None or config is None:
        logger.warning("RotateSecret: rotation function %s not found for %s", lambda_arn, secret["ARN"])
        return
    exec_record = lambda_svc._execution_record_for_config(record, config)
    for step in steps:
        event = {"ClientRequestToken": token, "RotationToken": new_uuid(), "SecretId": secret["ARN"], "Step": step}
        result = lambda_svc._execute_function_with_config_scope(exec_record, event)
        if result.get("error"):
            logger.warning("RotateSecret: %s failed at %s: %s", secret["ARN"], step, result.get("body"))
            return
    if "finishSecret" in steps:
        secret["LastRotatedDate"] = int(time.time())
        _schedule_rotation(secret)
    elif secret["Versions"].get(token, {}).get("_RotationTest"):
        del secret["Versions"][token]
    _sync_replicas(secret)


def _cancel_rotate_secret(data):
    _, secret = _resolve(data.get("SecretId"))
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()
    secret["RotationEnabled"] = False
    secret["LastChangedDate"] = int(time.time())
    _sync_replicas(secret)
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"]})


def _get_random_password(data):
    length = data.get("PasswordLength", 32)
    if not (1 <= length <= 4096):
        return error_response_json(
            "InvalidParameterException",
            "PasswordLength must be between 1 and 4096.", 400,
        )

    exclude_chars = set(data.get("ExcludeCharacters", ""))
    exclude_numbers = data.get("ExcludeNumbers", False)
    exclude_punctuation = data.get("ExcludePunctuation", False)
    exclude_upper = data.get("ExcludeUppercase", False)
    exclude_lower = data.get("ExcludeLowercase", False)
    include_space = data.get("IncludeSpace", False)
    require_each = data.get("RequireEachIncludedType", True)

    pools: list[list[str]] = []
    all_chars: list[str] = []

    def _add_pool(chars):
        filtered = [c for c in chars if c not in exclude_chars]
        if filtered:
            pools.append(filtered)
            all_chars.extend(filtered)

    if not exclude_lower:
        _add_pool(string.ascii_lowercase)
    if not exclude_upper:
        _add_pool(string.ascii_uppercase)
    if not exclude_numbers:
        _add_pool(string.digits)
    if not exclude_punctuation:
        _add_pool(string.punctuation)
    if include_space:
        _add_pool([" "])

    if not all_chars:
        return error_response_json(
            "InvalidParameterException",
            "No characters available to generate password.", 400,
        )
    if require_each and len(pools) > length:
        return error_response_json(
            "InvalidParameterException",
            "PasswordLength too short to include required character types.", 400,
        )

    rng = stdlib_secrets.SystemRandom()
    pw: list[str] = []
    if require_each:
        for pool in pools:
            pw.append(stdlib_secrets.choice(pool))
        for _ in range(length - len(pw)):
            pw.append(stdlib_secrets.choice(all_chars))
        rng.shuffle(pw)
    else:
        for _ in range(length):
            pw.append(stdlib_secrets.choice(all_chars))

    return json_response({"RandomPassword": "".join(pw)})


def _replicate_secret_to_regions(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if secret.get("DeletedDate"):
        return error_response_json(
            "InvalidRequestException",
            "You can't perform this operation on the secret because it was marked for deletion.", 400,
        )
    if _is_replica(secret):
        return _replica_mutation_error()

    force_overwrite = bool(data.get("ForceOverwriteReplicaSecret", False))
    existing_status = {
        status.get("Region"): status
        for status in secret.get("ReplicationStatus", [])
        if status.get("Region")
    }
    new_statuses = []
    source_scope = _secret_scope_from_arn(secret["ARN"])
    source_region = source_scope[0].region if source_scope else get_region()
    replica_updates = []
    for r in data.get("AddReplicaRegions", []):
        region = r.get("Region")
        if not region:
            continue
        if region == source_region:
            return error_response_json(
                "InvalidParameterException",
                "The replica region can't be the same as the primary secret region.",
                400,
            )
        replica_arn = _secret_arn_for_region(secret, region)
        existing = _secrets.get_scoped(get_account_id(), region, secret["Name"])
        if existing and existing.get("ARN") != replica_arn and not force_overwrite:
            return error_response_json(
                "ResourceExistsException",
                f"The operation failed because the secret {secret['Name']} already exists.",
                400,
            )
        existing_replica_kms = None
        if existing and existing.get("ARN") == replica_arn:
            existing_replica_kms = existing.get("KmsKeyId")
        kms_key_id = r.get("KmsKeyId") or existing_replica_kms
        old_policy_arn = None
        old_secret = None
        if existing and existing.get("ARN") != replica_arn:
            old_policy_arn = existing.get("ARN")
            old_secret = existing
        replica_updates.append((region, replica_arn, kms_key_id, old_policy_arn, old_secret))

        status = {
            "Region": region,
            "Status": "InSync",
            "StatusMessage": "Replication succeeded (stub).",
        }
        if kms_key_id:
            status["KmsKeyId"] = kms_key_id
        existing_status[region] = status
        new_statuses.append(status)

    for region, replica_arn, kms_key_id, old_policy_arn, old_secret in replica_updates:
        replica = copy.deepcopy(secret)
        replica["ARN"] = replica_arn
        replica["ReplicationStatus"] = []
        replica["_PrimarySecretArn"] = secret["ARN"]
        replica["_PrimaryRegion"] = source_region
        if kms_key_id:
            replica["KmsKeyId"] = kms_key_id
        else:
            replica.pop("KmsKeyId", None)
        if old_policy_arn:
            _resource_policies.pop_scoped(get_account_id(), region, old_policy_arn, None)
        if old_secret:
            _cleanup_overwritten_secret(old_secret)
        _secrets.set_scoped(get_account_id(), region, secret["Name"], replica)
        policy = _resource_policies.get(secret["ARN"])
        if policy is not None:
            _resource_policies.set_scoped(get_account_id(), region, replica_arn, copy.deepcopy(policy))

    secret["ReplicationStatus"] = list(existing_status.values())

    logger.info(
        "ReplicateSecretToRegions stub for %s, regions=%s",
        secret["Name"],
        [status.get("Region") for status in new_statuses],
    )

    return json_response({
        "ARN": secret["ARN"],
        "ReplicationStatus": secret["ReplicationStatus"],
    })


# Regions AWS accepted as replica regions in real captures (the aws partition; gov, iso and unlaunched
# names such as us-east-3 were refused). A region that already holds a replica is also accepted, because
# ReplicateSecretToRegions in MiniStack takes any name.
_REPLICA_REGIONS = frozenset({
    "us-east-1", "us-east-2", "us-northeast-1", "us-west-1", "us-west-2", "af-south-1", "ap-east-1", "ap-east-2",
    "ap-south-1", "ap-south-2", "ap-northeast-1", "ap-northeast-2", "ap-northeast-3",
    "ap-southeast-1", "ap-southeast-2", "ap-southeast-3", "ap-southeast-4", "ap-southeast-5",
    "ap-southeast-6", "ap-southeast-7", "ca-central-1", "ca-west-1", "eu-central-1", "eu-central-2",
    "eu-west-1", "eu-west-2", "eu-west-3", "eu-north-1", "eu-south-1", "eu-south-2",
    "il-central-1", "me-south-1", "me-central-1", "me-west-1", "sa-east-1", "sa-west-1", "mx-central-1",
})
_REGION_PATTERN = re.compile(r"([a-z]+-)+[0-9]+")
_SECRET_NAME_PATTERN = re.compile(r"[A-Za-z0-9/_+=.@!-]{1,512}")
_REGION_CONSTRAINT = (
    "Member must satisfy constraint: [Member must have length less than or equal to 128, "
    "Member must have length greater than or equal to 1, "
    "Member must satisfy regular expression pattern: ^([a-z]+-)+\\d+$]"
)


def _bean_value(items):
    text = "[" + ", ".join(str(i) for i in items) + "]"
    return f"'{text[:64]} ...'" if len(text) > 64 else f"'{text}'"


def _wire_type_error(secret_id, regions=None):
    """The JSON parser's refusal of a value that is not a string, checked before anything else.
    RemoveReplicaRegions (a list of strings) is read before SecretId, whatever the key order."""
    def refusal(item):
        if item is None or isinstance(item, str):
            return None
        if item is True or item is False:
            return f"{'TRUE' if item else 'FALSE'}_VALUE can not be converted to a String"
        if isinstance(item, (int, float)):
            return "NUMBER_VALUE can not be converted to a String"
        if isinstance(item, list):
            return "Start of list found where not expected"
        return "Start of structure or map found where not expected."

    message = None
    if isinstance(regions, list):
        message = next(filter(None, map(refusal, regions)), None)
    elif regions is not None:
        message = "Start of structure or map found where not expected." if isinstance(regions, dict) \
            else "Expected list or null"
    message = message or refusal(secret_id)
    if message:
        return error_response_json("SerializationException", message, 400, message_key="Message")
    return None


def _secret_id_error(secret_id):
    """SecretId checks AWS runs on SecretId before the model checks (captured order)."""
    if len(secret_id) > 1024:
        return error_response_json("InvalidParameterException", "SecretId exceeds size limit.", 400)
    if secret_id.startswith("arn:"):
        # Any partition passes; anything that is not a Secrets Manager secret ARN is an invalid name.
        parts = secret_id.split(":", 5)
        if len(parts) == 6 and parts[2] == "secretsmanager" and len(parts[5]) > len("secret:") \
                and parts[5].startswith("secret:"):
            return None
    elif _SECRET_NAME_PATTERN.fullmatch(secret_id):
        return None
    return error_response_json(
        "ValidationException",
        "Invalid name. Must be a valid name containing alphanumeric characters, or any of the following: -/_+=.@!",
        400,
    )


def _request_validation_error(secret_id, regions=(), check_regions=False):
    """The model-level ValidationException: every failed member is reported in one error."""
    errors = []
    if check_regions:
        if regions is None:
            errors.append("Value null at 'removeReplicaRegions' failed to satisfy constraint: Member must not be null")
        elif not regions:
            errors.append(
                "Value '[]' at 'removeReplicaRegions' failed to satisfy constraint: "
                "Member must have length greater than or equal to 1"
            )
        elif any(isinstance(r, str) and not (len(r) <= 128 and _REGION_PATTERN.fullmatch(r)) for r in regions):
            errors.append(
                f"Value {_bean_value(regions)} at 'removeReplicaRegions' failed to satisfy constraint: "
                + _REGION_CONSTRAINT
            )
    if secret_id is None:
        errors.append("Value null at 'secretId' failed to satisfy constraint: Member must not be null")
    if not errors:
        return None
    noun = "error" if len(errors) == 1 else "errors"
    return error_response_json(
        "ValidationException", f"{len(errors)} validation {noun} detected: " + "; ".join(errors), 400,
    )


def _remove_regions_from_replication(data):
    secret_id = data.get("SecretId")
    regions = data.get("RemoveReplicaRegions")
    error = _wire_type_error(secret_id, regions)
    if error:
        return error
    if secret_id is not None:
        error = _secret_id_error(secret_id)
        if error:
            return error
    error = _request_validation_error(secret_id, regions, check_regions=True)
    if error:
        return error
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if _is_replica(secret):
        return error_response_json(
            "InvalidParameterException",
            "Operation not permitted on a replica secret. Call must be made in primary secret's region.", 400,
        )
    source_scope = _secret_scope_from_arn(secret["ARN"])
    account_id = source_scope[0].account_id if source_scope else get_account_id()
    source_region = source_scope[0].region if source_scope else get_region()
    # AWS validates the whole request first: one bad region fails it with nothing removed.
    replicated = {status.get("Region") for status in secret.get("ReplicationStatus", [])}
    for region in regions:
        if region == source_region or region not in _REPLICA_REGIONS | replicated:
            return error_response_json("InvalidParameterException", "Invalid replica region.", 400)

    # Only a region still replicating is taken down; a replica that was stopped is a secret of its own.
    for region in set(regions) & replicated:
        replica = _secrets.get_scoped(account_id, region, secret["Name"])
        if (replica and replica.get("ARN") == _secret_arn_for_region(secret, region)
                and replica.get("_PrimarySecretArn") == secret["ARN"]):
            _resource_policies.pop_scoped(account_id, region, replica["ARN"], None)
            _secrets.pop_scoped(account_id, region, secret["Name"], None)
    # A region that was never a replica is a no-op in AWS, so only drop the statuses that are listed.
    secret["ReplicationStatus"] = [
        status for status in secret.get("ReplicationStatus", [])
        if status.get("Region") not in regions
    ]
    # Every successful call moves the primary's LastChangedDate, even one that removes nothing.
    secret["LastChangedDate"] = int(time.time())
    return json_response({"ARN": secret["ARN"], "ReplicationStatus": secret["ReplicationStatus"]})


def _stop_replication_to_replica(data):
    secret_id = data.get("SecretId")
    error = _wire_type_error(secret_id)
    if error:
        return error
    if secret_id is not None:
        error = _secret_id_error(secret_id)
        if error:
            return error
    error = _request_validation_error(secret_id)
    if error:
        return error
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    if not _is_replica(secret):
        if secret.get("ReplicationStatus"):
            message = "Operation not permitted on a primary secret. Call must be made in replica secret's region."
        else:
            message = "Operation not permitted on a primary/standalone secret."
        return error_response_json("InvalidParameterException", message, 400)

    _unlink_from_primary(secret)
    secret.pop("_PrimarySecretArn", None)
    secret.pop("_PrimaryRegion", None)
    secret["LastChangedDate"] = int(time.time())
    return json_response({"ARN": secret["ARN"]})


# ---------------------------------------------------------------------------
# Resource policies
# ---------------------------------------------------------------------------

def secret_policy_for_arn(resource_arn: str) -> tuple[str, str] | None:
    """The secret's resource policy and owner account, for the identity check."""
    scope = _secret_scope_from_arn(resource_arn)
    if scope and scope[0].account_id != get_account_id() and scope[0].region == get_region():
        spec = scope[0]
        secret = _secrets.get_scoped(spec.account_id, spec.region, resource_arn.partition(":secret:")[2][:-7])
        if not secret or secret["ARN"] != resource_arn:
            return None
        return _resource_policies.get_scoped(spec.account_id, spec.region, resource_arn) or "", spec.account_id
    secret = _secrets.get(resource_arn.partition(":secret:")[2][:-7])
    if not secret or secret["ARN"] != resource_arn:
        return None
    return _resource_policies.get(resource_arn) or "", get_account_id()


def foreign_secret_readable(secret_id: str) -> bool:
    """Under AUTH=true, whether the caller may read a secret another account owns: an explicit Allow in its
    resource policy, the caller's own GetSecretValue and kms:Decrypt, and a customer managed key whose policy
    allows the caller, since the AWS managed key cannot be used across accounts (Secrets Manager guide)."""
    from ministack.app import AUTH
    from ministack.core.iam_evaluator import EvalContext, _verified_key, caller_arn, enforce, resource_policy_allows
    from ministack.services import kms
    if not AUTH:
        return True
    _, secret = _resolve(secret_id, use_arn_scope=True, cross_account=True)
    if not secret:
        return True  # not found is reported by the caller
    spec, _ = _secret_scope_from_arn(secret["ARN"])
    if spec.account_id == get_account_id():
        return True
    caller = caller_arn()
    ctx = EvalContext(principal_arn=caller, principal_account=caller.split(":")[4],
                      principal_type="Root" if caller.endswith(":root") else
                      "AssumedRole" if ":assumed-role/" in caller else "User",
                      action="secretsmanager:GetSecretValue", resource_arn=secret["ARN"], region=spec.region)
    policy = _resource_policies.get_scoped(spec.account_id, spec.region, secret["ARN"])
    if not resource_policy_allows(policy, ctx, same_account=False):
        return False
    kms_key = secret.get("KmsKeyId") or ""
    if not kms_key or kms_key.endswith("alias/aws/secretsmanager"):
        return False
    if not kms_key.startswith("arn:"):
        kms_key = f"arn:aws:kms:{spec.region}:{spec.account_id}:{'' if kms_key.startswith('alias/') else 'key/'}{kms_key}"
    _owner, key = kms._foreign_key(kms_key)
    if not key or not kms.key_policy_allows_caller(key, "Decrypt", caller):
        return False
    identity = _verified_key.get()
    return (enforce(identity, "secretsmanager:GetSecretValue", "secretsmanager", spec.region, secret["ARN"]) is None
            and enforce(identity, "kms:Decrypt", "kms", spec.region, kms_key) is None)


def _put_resource_policy(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    policy = data.get("ResourcePolicy", "{}")
    _resource_policies[secret["ARN"]] = policy
    _sync_replica_resource_policy(secret, policy)
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"]})


def _get_resource_policy(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    policy = _resource_policies.get(secret["ARN"])
    result = {"ARN": secret["ARN"], "Name": secret["Name"]}
    if policy is not None:
        result["ResourcePolicy"] = policy
    return json_response(result)


def _delete_resource_policy(data):
    secret_id = data.get("SecretId")
    _, secret = _resolve(secret_id)
    if not secret:
        return error_response_json(
            "ResourceNotFoundException",
            "Secrets Manager can't find the specified secret.", 400,
        )
    _resource_policies.pop(secret["ARN"], None)
    _delete_replica_resource_policies(secret)
    return json_response({"ARN": secret["ARN"], "Name": secret["Name"]})


def _validate_resource_policy(data):
    return json_response({
        "PolicyValidationPassed": True,
        "ValidationErrors": [],
    })


def reset():
    _secrets.clear()
    _resource_policies.clear()
