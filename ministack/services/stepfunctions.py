# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
Step Functions Service Emulator with ASL execution engine.
JSON-based API via X-Amz-Target (AWSStepFunctions).

Supports: CreateStateMachine, DeleteStateMachine, DescribeStateMachine,
          UpdateStateMachine, ListStateMachines,
          StartExecution, StartSyncExecution, StopExecution,
          DescribeExecution, DescribeStateMachineForExecution, ListExecutions,
          GetExecutionHistory,
          SendTaskSuccess, SendTaskFailure, SendTaskHeartbeat,
          CreateActivity, DeleteActivity, DescribeActivity, ListActivities,
          GetActivityTask,
          TagResource, UntagResource, ListTagsForResource,
          PublishStateMachineVersion, DeleteStateMachineVersion,
          ListStateMachineVersions,
          CreateStateMachineAlias, UpdateStateMachineAlias,
          DeleteStateMachineAlias, DescribeStateMachineAlias,
          ListStateMachineAliases.

ASL state types: Pass, Task, Choice, Wait, Succeed, Fail, Parallel, Map.
Task states invoke Lambda functions via services.lambda_svc when available.
Executions run in background threads and transition through RUNNING ->
SUCCEEDED / FAILED / TIMED_OUT / ABORTED.
"""

import ast
import asyncio
import base64
import contextvars
import copy
import json
import logging
import math
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from concurrent.futures import wait as futures_wait
from datetime import datetime, timedelta, timezone

try:
    import jsonata
except ImportError:  # the wheel is optional at runtime: JSONata states refuse
    jsonata = None   # cleanly instead of the whole service failing to load

try:
    import brotli
except ImportError:  # optional: without it, a br response fails with States.Http.InvalidCompressionType
    brotli = None

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import run_reentrant
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    _service_model,
    error_response_json,
    get_account_id,
    get_region,
    new_uuid,
    now_iso,
)
from ministack.core.responses import (
    json_response as _core_json_response,
)

logger = logging.getLogger("states")


def _drop_none(value):
    """AWS omits unset members; it never sends null."""
    if isinstance(value, dict):
        return {k: _drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_drop_none(v) for v in value]
    return value


def json_response(data, status=200, **kwargs):
    return _core_json_response(_drop_none(data), status, **kwargs)


# Scale factor for Wait state durations and retry intervals.
# 0 = skip all waits, 0.01 = 1% of normal, 1 = normal (default).
# Set via SFN_WAIT_SCALE environment variable.

def _parse_wait_scale():
    raw = os.environ.get("SFN_WAIT_SCALE", "1")
    try:
        val = float(raw)
    except (ValueError, TypeError):
        logger.warning("Invalid SFN_WAIT_SCALE=%r, using default 1.0", raw)
        return 1.0
    if not math.isfinite(val):
        logger.warning("Invalid SFN_WAIT_SCALE=%r, using default 1.0", raw)
        return 1.0
    return max(val, 0)

_SFN_WAIT_SCALE = _parse_wait_scale()

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")

# SFN mock config — compatible with LocalStack's SFN_MOCK_CONFIG / LOCALSTACK_SFN_MOCK_CONFIG
_sfn_mock_config = AccountScopedDict()
_sfn_mock_config_path = (
    os.environ.get("SFN_MOCK_CONFIG")
    or os.environ.get("LOCALSTACK_SFN_MOCK_CONFIG")
    or ""
)
if _sfn_mock_config_path:
    try:
        with open(_sfn_mock_config_path) as f:
            _sfn_mock_config = json.load(f)
        logger.info("SFN mock config loaded from %s", _sfn_mock_config_path)
    except Exception as e:
        logger.warning("Failed to load SFN mock config from %s: %s", _sfn_mock_config_path, e)


def _get_mock_response(sm_name: str, test_case: str, state_name: str, attempt: int) -> dict | None:
    """Look up a mock response for a state using the AWS SFN Local mock config format.

    Format: StateMachines.<SM>.TestCases.<TC>.<State> -> response name
            MockedResponses.<name>.<attempt> -> {Return: ...} or {Throw: ...}
    Attempt keys can be "0", "1", "1-3", etc.
    """
    sm_cfg = _sfn_mock_config.get("StateMachines", {}).get(sm_name, {})
    if not test_case or not sm_cfg:
        return None
    tc = sm_cfg.get("TestCases", {}).get(test_case, {})
    response_name = tc.get(state_name)
    if not response_name:
        return None
    mocked = _sfn_mock_config.get("MockedResponses", {}).get(response_name, {})
    if not mocked:
        return None
    # Match attempt: exact ("0") or range ("1-3")
    str_attempt = str(attempt)
    if str_attempt in mocked:
        return mocked[str_attempt]
    for key, val in mocked.items():
        if "-" in key:
            parts = key.split("-", 1)
            try:
                lo, hi = int(parts[0]), int(parts[1])
                if lo <= attempt <= hi:
                    return val
            except ValueError:
                continue
    return None

_state_machines = AccountRegionScopedDict()
_executions = AccountRegionScopedDict()
# The running execution's role, for integrations that act as it (AUTH=true).
_execution_role_arn: contextvars.ContextVar[str] = contextvars.ContextVar("sfn_execution_role_arn", default="")
# Continuation tokens are ephemeral, like AWS's 24-hour history tokens. Each
# token fixes the history length so new events cannot shift reverse-order pages.
_HISTORY_TOKEN_TTL_SECONDS = 24 * 60 * 60
_history_page_tokens = {}
_history_page_tokens_lock = threading.Lock()
_events_lock = threading.Lock()
_task_tokens = AccountRegionScopedDict()
_tags = AccountRegionScopedDict()
_activities = AccountRegionScopedDict()
_activity_tasks = AccountRegionScopedDict()
_map_runs = AccountRegionScopedDict()

# version_arn -> {stateMachineVersionArn, stateMachineRevisionId,
#                 description, creationDate, definition, roleArn, type,
#                 loggingConfiguration}
# Version ARN shape: arn:aws:states:<region>:<acct>:stateMachine:<name>:<N>
_state_machine_versions = AccountRegionScopedDict()

# alias_arn -> {stateMachineAliasArn, name, description,
#               routingConfiguration: [{stateMachineVersionArn, weight}],
#               creationDate, updateDate}
# Alias ARN shape: arn:aws:states:<region>:<acct>:stateMachine:<name>:<aliasName>
_state_machine_aliases = AccountRegionScopedDict()

# ── Persistence ────────────────────────────────────────────

def get_state():
    return {
        "state_machines": copy.deepcopy(_state_machines),
        "executions": copy.deepcopy(_executions),
        "tags": copy.deepcopy(_tags),
        "activities": copy.deepcopy(_activities),
        "state_machine_versions": copy.deepcopy(_state_machine_versions),
        "state_machine_aliases": copy.deepcopy(_state_machine_aliases),
        "map_runs": copy.deepcopy(_map_runs),
    }


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    if not data:
        return
    _state_machines.update(data.get("state_machines", {}))
    _executions.update(data.get("executions", {}))
    _map_runs.update(data.get("map_runs", {}))
    _tags.update(data.get("tags", {}))
    _activities.update(data.get("activities", {}))
    _state_machine_versions.update(data.get("state_machine_versions", {}))
    _state_machine_aliases.update(data.get("state_machine_aliases", {}))
    # Executions that were RUNNING when the process died cannot resume —
    # mark them FAILED, following the ECS precedent (tasks → STOPPED).
    for exc in _executions.all_values():
        if exc.get("status") == "RUNNING":
            exc["status"] = "FAILED"
            exc["stopDate"] = now_iso()
            exc["error"] = "States.ServiceRestart"
            exc["cause"] = "Execution was running when service restarted"




_TIMESTAMP_RESPONSE_FIELDS = {
    "creationDate",
    "redriveDate",
    "startDate",
    "stopDate",
    "timestamp",
    "updateDate",
}


def _timestamp_response_value(value):
    """Step Functions models timestamps as JSON numbers, not ISO strings."""
    if not isinstance(value, str):
        return value
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return value


def _normalize_timestamp_response(payload, field_name=None):
    if isinstance(payload, dict):
        return {
            key: _normalize_timestamp_response(value, key)
            for key, value in payload.items()
        }
    if isinstance(payload, list):
        return [_normalize_timestamp_response(item, field_name) for item in payload]
    if field_name in _TIMESTAMP_RESPONSE_FIELDS:
        return _timestamp_response_value(payload)
    return payload


def _finalize_response(response):
    """Serialize Step Functions timestamps in the format AWS SDKs expect."""
    status, headers, body = response
    if not body:
        return response
    try:
        payload = json.loads(body)
    except (TypeError, ValueError):
        return response

    normalized = _normalize_timestamp_response(payload)
    if normalized == payload:
        return response
    return json_response(normalized, status)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

# Actions that run a state machine to completion inside the request. They
# re-enter MiniStack (Lambda invokes, aws-sdk integrations), so they run on a
# dedicated thread rather than holding the event loop those nested calls need.
_OFF_LOOP_ACTIONS = {"StartSyncExecution", "TestState"}


async def handle_request(method, path, headers, body, query_params):
    target = headers.get("x-amz-target", "")
    action = target.split(".")[-1] if "." in target else ""

    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        return error_response_json("SerializationException", "Invalid JSON", 400)

    handlers = {
        "CreateStateMachine": _create_state_machine,
        "DeleteStateMachine": _delete_state_machine,
        "DescribeStateMachine": _describe_state_machine,
        "UpdateStateMachine": _update_state_machine,
        "ListStateMachines": _list_state_machines,
        "StartExecution": _start_execution,
        "StopExecution": _stop_execution,
        "DescribeExecution": _describe_execution,
        "ListExecutions": _list_executions,
        "GetExecutionHistory": _get_execution_history,
        "SendTaskSuccess": _send_task_success,
        "SendTaskFailure": _send_task_failure,
        "SendTaskHeartbeat": _send_task_heartbeat,
        "TagResource": _tag_resource,
        "UntagResource": _untag_resource,
        "ListTagsForResource": _list_tags_for_resource,
        "StartSyncExecution": _start_sync_execution,
        "DescribeStateMachineForExecution": _describe_state_machine_for_execution,
        "CreateActivity": _create_activity,
        "DeleteActivity": _delete_activity,
        "DescribeActivity": _describe_activity,
        "ListActivities": _list_activities,
        "GetActivityTask": _get_activity_task,
        "TestState": _test_state,
        "ValidateStateMachineDefinition": _validate_state_machine_definition,
        "PublishStateMachineVersion": _publish_state_machine_version,
        "DeleteStateMachineVersion": _delete_state_machine_version,
        "ListStateMachineVersions": _list_state_machine_versions,
        "CreateStateMachineAlias": _create_state_machine_alias,
        "UpdateStateMachineAlias": _update_state_machine_alias,
        "DeleteStateMachineAlias": _delete_state_machine_alias,
        "DescribeStateMachineAlias": _describe_state_machine_alias,
        "ListStateMachineAliases": _list_state_machine_aliases,
        "ListMapRuns": _list_map_runs,
        "DescribeMapRun": _describe_map_run,
        "UpdateMapRun": _update_map_run,
    }

    handler = handlers.get(action)
    if not handler:
        return error_response_json("InvalidAction", f"Unknown action: {action}", 400)
    if action in ("StartExecution", "StartSyncExecution") and headers.get("x-amzn-trace-id"):
        data["traceHeader"] = headers["x-amzn-trace-id"]
    if action == "GetActivityTask":
        return _finalize_response(await _get_activity_task(data))
    if action in _OFF_LOOP_ACTIONS:
        # These run a state machine to completion inline. Every task state calls
        # back into MiniStack — Lambda invokes, aws-sdk service integrations —
        # so this must not hold the event loop: the nested calls need it, and a
        # service handler that awaits (Docker work runs off-loop now) cannot be
        # driven from the loop thread at all. Dedicated thread, not the shared
        # pool, because the work re-enters the server.
        return _finalize_response(
            await run_reentrant(handler, data, thread_name="ministack-sfn-sync-exec"))
    return _finalize_response(handler(data))


# ---------------------------------------------------------------------------
# State machine CRUD
# ---------------------------------------------------------------------------

_NEXT_OR_END_TYPES = ("Pass", "Task", "Wait", "Parallel", "Map")


def _pointer(name):
    return name.replace("~", "~0").replace("/", "~1")


def _structure_diagnostics(definition_str) -> list:
    """The top-level structure errors AWS reports (AWS capture, 2026-11-18): a state with both or neither of
    Next and End, a StartAt or Next naming no state, a state StartAt never reaches, and no terminal state.
    A definition that is not an object with a States map of objects is left to the other checks."""
    if not isinstance(definition_str, str):
        return []
    try:
        definition = json.loads(definition_str)
    except (TypeError, ValueError):
        return []
    states = definition.get("States") if isinstance(definition, dict) else None
    if not isinstance(states, dict) or not all(isinstance(s, dict) for s in states.values()):
        return []

    def diag(code, message, location=None):
        d = {"severity": "ERROR", "code": code, "message": message}
        if location is not None:
            d["location"] = location
        return d

    out = [] if states else [diag("SCHEMA_VALIDATION_FAILED", "Value cannot be empty", "/States")]
    for name, state in states.items():
        if state.get("Type") in _NEXT_OR_END_TYPES:
            has_next, has_end = "Next" in state, "End" in state
            if has_next and has_end:
                out.append(diag("SCHEMA_VALIDATION_FAILED",
                                "There should only be one of the following fields: [Next, End]",
                                f"/States/{_pointer(name)}"))
            elif not has_next and not has_end:
                out.append(diag("SCHEMA_VALIDATION_FAILED",
                                "This object should have only one of the following fields: [Next, End]",
                                f"/States/{_pointer(name)}"))
    start = definition.get("StartAt")
    if isinstance(start, str) and start not in states:
        out.append(diag("MISSING_TRANSITION_TARGET", f"Missing 'Next' target: {start}", "/StartAt"))
    for name, state in states.items():
        target = state.get("Next")
        if isinstance(target, str) and target not in states:
            out.append(diag("MISSING_TRANSITION_TARGET", f"Missing 'Next' target: {target}",
                            f"/States/{_pointer(name)}/Next"))
    reached, todo = set(), [start] if start in states else []
    while todo:
        name = todo.pop()
        if name in reached or name not in states:
            continue
        reached.add(name)
        state = states[name]
        targets = [state.get("Next"), state.get("Default")]
        targets += [c.get("Next") for c in state.get("Choices") or [] if isinstance(c, dict)]
        targets += [c.get("Next") for c in state.get("Catch") or [] if isinstance(c, dict)]
        todo += [t for t in targets if isinstance(t, str)]
    for name in states:
        if name not in reached:
            out.append(diag("MISSING_TRANSITION_TARGET", f'State "{name}" is not reachable.',
                            f"/States/{_pointer(name)}"))
    if not any(s.get("Type") in ("Succeed", "Fail") or s.get("End") is True for s in states.values()):
        out.append(diag("MISSING_END_STATE", "Workflow has no terminal state"))
    out.extend(_http_task_tree_diagnostics(states, "/States", definition.get("QueryLanguage", "JSONPath")))
    return out


def _structure_refusal(definition_str) -> str | None:
    """CreateStateMachine / UpdateStateMachine's InvalidDefinition message for those errors, or None."""
    found = _structure_diagnostics(definition_str)
    if not found:
        return None
    return "Invalid State Machine Definition: '" + ", ".join(
        f"{d['code']}: {d['message']} at {d.get('location', 'null')}" for d in found) + "'"


def _validate_definition_jsonata(definition_str) -> str | None:
    """The first malformed ``{% ... %}`` expression's refusal, or None.

    AWS rejects a definition carrying an unparsable JSONata expression at
    CreateStateMachine/UpdateStateMachine time with InvalidDefinition and an
    INVALID_JSONATA_EXPRESSION message naming the field's path — a typo never
    reaches an execution. Parse only: evaluation errors stay runtime."""
    if jsonata is None or not isinstance(definition_str, str):
        return None
    try:
        definition = json.loads(definition_str)
    except (TypeError, ValueError):
        return None  # JSON validity is judged by the existing checks

    def walk(node, path):
        if isinstance(node, dict):
            for k, v in node.items():
                found = walk(v, f"{path}/{k}")
                if found:
                    return found
        elif isinstance(node, list):
            for i, v in enumerate(node):
                found = walk(v, f"{path}/{i}")
                if found:
                    return found
        elif (isinstance(node, str) and node.startswith("{%")
                and node.endswith("%}")):
            try:
                jsonata.Jsonata.jsonata(node[2:-2].strip())
            except Exception as exc:
                return f"INVALID_JSONATA_EXPRESSION: {exc}\n  at {path or '/'}"
        return None

    return walk(definition, "")


_ENCRYPTION_TYPES = ("AWS_OWNED_KEY", "CUSTOMER_MANAGED_KMS_KEY")
# What AWS stores when a CUSTOMER_MANAGED_KMS_KEY configuration has no reuse period.
_DEFAULT_KMS_DATA_KEY_REUSE_PERIOD = 300


def _default_encryption():
    """The encryptionConfiguration a machine reports when no customer
    managed key was set. A fresh dict each call, so no two records share one."""
    return {"type": "AWS_OWNED_KEY"}


# How AWS's JSON deserializer names a value of the wrong JSON type.
def _json_token(value):
    if isinstance(value, bool):
        return "TRUE_VALUE" if value else "FALSE_VALUE"
    if isinstance(value, (int, float)):
        return "NUMBER_VALUE"
    return "STRING_VALUE"


def _wrong_json_type(value, expected):
    """AWS's SerializationException message for a member of the wrong JSON
    type, or None. expected is "Integer", "String" or "structure"."""
    if isinstance(value, list):
        return "Start of list found where not expected"
    if isinstance(value, dict):
        return None if expected == "structure" else "Start of structure or map found where not expected."
    if expected == "structure":
        return "Expected null"
    if expected == "Integer":
        if isinstance(value, (bool, str)):
            return f"{_json_token(value)} can not be converted to an Integer"
        return None
    if isinstance(value, str):
        return None
    return f"{_json_token(value)} can not be converted to a String"


def _encryption_serialization_error(cfg):
    """The SerializationException AWS answers when encryptionConfiguration or
    one of its members has the wrong JSON type. AWS reports one member,
    checking them in the order reuse period, kmsKeyId, type whatever order
    the request lists them in. A JSON null is not an error: AWS treats it as
    an absent field. This exception's message member is "Message" on the
    wire."""
    if cfg is None:
        return None
    message = _wrong_json_type(cfg, "structure")
    if message is None:
        for member, expected in (("kmsDataKeyReusePeriodSeconds", "Integer"),
                                 ("kmsKeyId", "String"), ("type", "String")):
            if cfg.get(member) is not None:
                message = _wrong_json_type(cfg[member], expected)
                if message:
                    break
    if message is None:
        return None
    return error_response_json("SerializationException", message, 400, message_key="Message")


def _with_integer_period(cfg):
    """The configuration with a JSON number period read as an integer: AWS
    accepts 300.5 and stores 300."""
    period = cfg.get("kmsDataKeyReusePeriodSeconds")
    if isinstance(period, float):
        return {**cfg, "kmsDataKeyReusePeriodSeconds": int(period)}
    return cfg


def _encryption_validation_error(cfg):
    """The ValidationException for an encryptionConfiguration that breaks the
    member constraints, or None. AWS reports every broken constraint in one
    message, in the order reuse period, kmsKeyId, type."""
    problems = []
    period = cfg.get("kmsDataKeyReusePeriodSeconds")
    if isinstance(period, int) and not isinstance(period, bool):
        if period < 60:
            problems.append(
                f"Value '{period}' at 'encryptionConfiguration.kmsDataKeyReusePeriodSeconds' "
                "failed to satisfy constraint: Member must have value greater than or equal to 60")
        elif period > 900:
            problems.append(
                f"Value '{period}' at 'encryptionConfiguration.kmsDataKeyReusePeriodSeconds' "
                "failed to satisfy constraint: Member must have value less than or equal to 900")
    key_id = cfg.get("kmsKeyId")
    if isinstance(key_id, str):
        if not key_id:
            problems.append(
                "Value '' at 'encryptionConfiguration.kmsKeyId' failed to satisfy "
                "constraint: Member must have length greater than or equal to 1")
        elif len(key_id) > 2048:
            problems.append(
                f"Value '{key_id}' at 'encryptionConfiguration.kmsKeyId' failed to satisfy "
                "constraint: Member must have length less than or equal to 2048")
    enc_type = cfg.get("type")
    if enc_type is None:
        problems.append(
            "Value null at 'encryptionConfiguration.type' failed to satisfy "
            "constraint: Member must not be null")
    elif enc_type not in _ENCRYPTION_TYPES:
        problems.append(
            f"Value '{enc_type}' at 'encryptionConfiguration.type' failed to satisfy "
            f"constraint: Member must satisfy enum value set: [{', '.join(_ENCRYPTION_TYPES)}]")
    if not problems:
        return None
    count = (f"{len(problems)} validation error detected" if len(problems) == 1
             else f"{len(problems)} validation errors detected")
    return error_response_json("ValidationException", f"{count}: " + "; ".join(problems), 400)


def _encryption_configuration_error(cfg):
    """The InvalidEncryptionConfiguration for a well-formed configuration
    whose members do not fit its type, or None. The key is not looked up in
    KMS."""
    if cfg["type"] == "CUSTOMER_MANAGED_KMS_KEY":
        if cfg.get("kmsKeyId") is None:
            return error_response_json(
                "InvalidEncryptionConfiguration",
                "Invalid Encryption Configuration: Must set a valid kmsKeyId.", 400)
        return None
    if cfg.get("kmsKeyId") is not None:
        return error_response_json(
            "InvalidEncryptionConfiguration",
            "Invalid Encryption Configuration: Custom kmsKeyId is not allowed when "
            "selecting AWS_OWNED_KEY.", 400)
    if cfg.get("kmsDataKeyReusePeriodSeconds") is not None:
        return error_response_json(
            "InvalidEncryptionConfiguration",
            "Invalid Encryption Configuration: Custom kmsDataKeyReusePeriodSeconds is not "
            "allowed when selecting AWS_OWNED_KEY.", 400)
    return None


def _stored_encryption(cfg):
    """The configuration a machine stores and describes for an accepted
    request value: AWS_OWNED_KEY when absent, and a customer managed key with
    the 300 second default when no reuse period was sent."""
    if cfg is None or cfg["type"] == "AWS_OWNED_KEY":
        return _default_encryption()
    period = cfg.get("kmsDataKeyReusePeriodSeconds")
    return {
        "type": "CUSTOMER_MANAGED_KMS_KEY",
        "kmsKeyId": cfg["kmsKeyId"],
        "kmsDataKeyReusePeriodSeconds": (
            _DEFAULT_KMS_DATA_KEY_REUSE_PERIOD if period is None else period),
    }


def _create_state_machine(data):
    name = data.get("name")
    if not name:
        return error_response_json("ValidationException", "name is required", 400)
    # AWS checks the encryptionConfiguration's JSON types and member
    # constraints before the definition, and whether its members fit its
    # type after the definition and before the existing-machine check.
    encryption = data.get("encryptionConfiguration")
    invalid = _encryption_serialization_error(encryption)
    if invalid is None and encryption is not None:
        encryption = _with_integer_period(encryption)
        invalid = _encryption_validation_error(encryption)
    if invalid:
        return invalid
    invalid = _validate_definition_jsonata(data.get("definition")) or _structure_refusal(data.get("definition"))
    if invalid:
        return error_response_json("InvalidDefinition", invalid, 400)
    if encryption is not None:
        invalid = _encryption_configuration_error(encryption)
        if invalid:
            return invalid
    encryption = _stored_encryption(encryption)

    arn = f"arn:aws:states:{get_region()}:{get_account_id()}:stateMachine:{name}"
    if arn in _state_machines:
        # Creating the same machine twice is idempotent on AWS and makes SDK retry safe
        # It checks the sfn itself: definition, type, logging, encryption and whether the call publishes
        existing = _state_machines[arn]
        publishes = bool(data.get("publish"))
        if (data.get("definition", "{}") == existing["definition"]
                and data.get("type", "STANDARD") == existing["type"]
                and data.get("loggingConfiguration",
                             {"level": "OFF", "includeExecutionData": False})
                == existing["loggingConfiguration"]
                and encryption == existing.get("encryptionConfiguration", _default_encryption())
                and publishes == bool(existing.get("createVersionArn"))
                # AWS's idempotency check also covers versionDescription: a
                # publishing re-create carrying a different description is a
                # different machine, not a retry.
                and (not publishes
                     or data.get("versionDescription", "")
                     == _state_machine_versions.get(
                         existing.get("createVersionArn") or "", {}
                     ).get("description", ""))):
            response = {"stateMachineArn": arn, "creationDate": existing["creationDate"]}
            if publishes:
                response["stateMachineVersionArn"] = existing["createVersionArn"]
            return json_response(response)
        return error_response_json(
            "StateMachineAlreadyExists",
            f"State machine {name} already exists", 400)

    role_arn = data.get("roleArn",
                        f"arn:aws:iam::{get_account_id()}:role/StepFunctionsRole")
    from ministack.core.iam_evaluator import validate_role_arn
    role_err = validate_role_arn(role_arn)
    if role_err:
        return error_response_json("ValidationException", role_err, 400)

    ts = now_iso()
    _state_machines[arn] = {
        "stateMachineArn": arn,
        "name": name,
        "definition": data.get("definition", "{}"),
        "roleArn": role_arn,
        "type": data.get("type", "STANDARD"),
        "creationDate": ts,
        "status": "ACTIVE",
        "loggingConfiguration": data.get(
            "loggingConfiguration",
            {"level": "OFF", "includeExecutionData": False}),
        # Machines without a customer managed key report AWS_OWNED_KEY.
        "encryptionConfiguration": encryption,
        **({"tracingConfiguration": data["tracingConfiguration"]}
           if data.get("tracingConfiguration") else {}),
        # AWS rotates revisionId on every Create/Update. Callers use it
        # as an optimistic-concurrency precondition when publishing a
        # version (see _publish_state_machine_version).
        "revisionId": new_uuid(),
        # Monotonic high-water mark for published version numbers. AWS
        # never reuses a version number after delete (publish v1, v2,
        # v3, delete v3 → next publish is v4, not v3). Tracking the
        # mark here, rather than scanning surviving versions, preserves
        # that invariant.
        "lastVersionNumber": 0,
    }

    tags = data.get("tags", [])
    if tags:
        _tags[arn] = list(tags)

    response = {"stateMachineArn": arn, "creationDate": ts}
    # AWS CreateStateMachine accepts publish=True to auto-publish v1
    # in the same call; response carries stateMachineVersionArn.
    if data.get("publish"):
        _state_machines[arn]["lastVersionNumber"] += 1
        next_number = _state_machines[arn]["lastVersionNumber"]
        version_arn = f"{arn}:{next_number}"
        _state_machines[arn]["createVersionArn"] = version_arn
        _state_machine_versions[version_arn] = {
            "stateMachineVersionArn": version_arn,
            "stateMachineArn": arn,
            "stateMachineRevisionId": _state_machines[arn]["revisionId"],
            "description": data.get("versionDescription", ""),
            "creationDate": ts,
            "definition": _state_machines[arn]["definition"],
            "roleArn": _state_machines[arn]["roleArn"],
            "type": _state_machines[arn]["type"],
            "loggingConfiguration": copy.deepcopy(
                _state_machines[arn]["loggingConfiguration"]),
            "encryptionConfiguration": copy.deepcopy(
                _state_machines[arn]["encryptionConfiguration"]),
            **({"tracingConfiguration": copy.deepcopy(_state_machines[arn]["tracingConfiguration"])}
               if _state_machines[arn].get("tracingConfiguration") else {}),
        }
        response["stateMachineVersionArn"] = version_arn
    return json_response(response)


def _delete_state_machine(data):
    arn = data.get("stateMachineArn")
    if arn not in _state_machines:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {arn} not found", 400)
    del _state_machines[arn]
    _tags.pop(arn, None)
    # Clean up executions for this state machine
    stale = [k for k, v in _executions.items() if v.get("stateMachineArn") == arn]
    for k in stale:
        _executions.pop(k, None)
    return json_response({})


# Bookkeeping the machine record carries that is NOT part of AWS's
# DescribeStateMachine response shape and must never reach a caller.
_SM_INTERNAL_KEYS = frozenset({"createVersionArn", "lastVersionNumber"})


def _describe_state_machine(data):
    arn = data.get("stateMachineArn")
    sm = _state_machines.get(arn)
    if sm:
        body = {k: v for k, v in sm.items() if k not in _SM_INTERNAL_KEYS}
        # Machines persisted before encryptionConfiguration was stored.
        body.setdefault("encryptionConfiguration", _default_encryption())
        return json_response(body)
    # AWS's DescribeStateMachine also accepts a qualified version ARN
    # (arn:...:stateMachine:<name>:<N>) and returns the snapshot
    # captured at publish time, with stateMachineArn echoing the
    # qualified form.
    version = _state_machine_versions.get(arn) if arn else None
    if version:
        base_sm = _state_machines.get(version["stateMachineArn"]) or {}
        return json_response({
            "stateMachineArn": version["stateMachineVersionArn"],
            "name": base_sm.get("name", ""),
            "definition": version.get("definition") or base_sm.get("definition", "{}"),
            "roleArn": version.get("roleArn") or base_sm.get("roleArn", ""),
            "type": version.get("type") or base_sm.get("type", "STANDARD"),
            "creationDate": version.get("creationDate"),
            "status": "ACTIVE",
            "description": version.get("description", ""),
            "loggingConfiguration": version.get("loggingConfiguration")
                or base_sm.get("loggingConfiguration", {"level": "OFF"}),
            "encryptionConfiguration": version.get("encryptionConfiguration")
                or _default_encryption(),
            **({"tracingConfiguration": version["tracingConfiguration"]}
               if version.get("tracingConfiguration") else {}),
            "revisionId": version.get("stateMachineRevisionId", ""),
        })
    # DescribeStateMachine on an alias ARN: AWS accepts it and returns
    # state-machine-shaped fields (definition/roleArn/...) resolved from
    # the base state machine; per AWS's response shape for this API,
    # routingConfiguration is NOT one of the returned fields (callers
    # who want routing should use DescribeStateMachineAlias).
    alias = _state_machine_aliases.get(arn) if arn else None
    if alias:
        base_sm = _state_machines.get(_state_machine_arn_from_alias_arn(arn)) or {}
        return json_response({
            "stateMachineArn": alias["stateMachineAliasArn"],
            "name": base_sm.get("name", ""),
            "definition": base_sm.get("definition", "{}"),
            "roleArn": base_sm.get("roleArn", ""),
            "type": base_sm.get("type", "STANDARD"),
            "creationDate": alias.get("creationDate"),
            "status": "ACTIVE",
            "description": alias.get("description", ""),
            "loggingConfiguration": base_sm.get("loggingConfiguration", {"level": "OFF"}),
            "revisionId": base_sm.get("revisionId", ""),
        })
    return error_response_json(
        "StateMachineDoesNotExist",
        f"State machine {arn} not found", 400)


def _update_state_machine(data):
    # AWS checks the encryptionConfiguration's JSON types and member
    # constraints before it looks the machine up, and whether its members fit
    # its type before the definition. Everything is checked before anything
    # is written, so a refused call changes nothing.
    encryption = data.get("encryptionConfiguration")
    invalid = _encryption_serialization_error(encryption)
    if invalid is None and encryption is not None:
        encryption = _with_integer_period(encryption)
        invalid = _encryption_validation_error(encryption)
    if invalid:
        return invalid
    arn = data.get("stateMachineArn")
    sm = _state_machines.get(arn)
    if not sm:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {arn} not found", 400)
    if encryption is not None:
        invalid = _encryption_configuration_error(encryption)
        if invalid:
            return invalid
        if "definition" not in data:
            return error_response_json(
                "MissingRequiredParameter",
                "The definition must be specified when updating the EncryptionConfiguration", 400)
    if "definition" in data:
        invalid = _validate_definition_jsonata(data["definition"]) or _structure_refusal(data["definition"])
        if invalid:
            return error_response_json("InvalidDefinition", invalid, 400)
        sm["definition"] = data["definition"]
    if "roleArn" in data:
        sm["roleArn"] = data["roleArn"]
    if "loggingConfiguration" in data:
        sm["loggingConfiguration"] = data["loggingConfiguration"]
    if data.get("tracingConfiguration"):
        sm["tracingConfiguration"] = data["tracingConfiguration"]
    if encryption is not None:
        sm["encryptionConfiguration"] = _stored_encryption(encryption)
    # Rotate revisionId so subsequent PublishStateMachineVersion calls
    # with a stale caller-supplied revisionId raise ConflictException
    # (matches AWS optimistic-concurrency semantics).
    sm["revisionId"] = new_uuid()
    ts = now_iso()
    response = {"updateDate": ts, "revisionId": sm["revisionId"]}
    # UpdateStateMachine also supports publish=True, which atomically
    # publishes a new version with the post-update state; response
    # carries the new stateMachineVersionArn. Mirrors AWS.
    if data.get("publish"):
        sm["lastVersionNumber"] = sm.get("lastVersionNumber", 0) + 1
        next_number = sm["lastVersionNumber"]
        version_arn = f"{arn}:{next_number}"
        _state_machine_versions[version_arn] = {
            "stateMachineVersionArn": version_arn,
            "stateMachineArn": arn,
            "stateMachineRevisionId": sm["revisionId"],
            "description": data.get("versionDescription", ""),
            "creationDate": ts,
            "definition": sm["definition"],
            "roleArn": sm["roleArn"],
            "type": sm["type"],
            "loggingConfiguration": copy.deepcopy(sm["loggingConfiguration"]),
            "encryptionConfiguration": copy.deepcopy(
                sm.get("encryptionConfiguration") or _default_encryption()),
            **({"tracingConfiguration": copy.deepcopy(sm["tracingConfiguration"])}
               if sm.get("tracingConfiguration") else {}),
        }
        response["stateMachineVersionArn"] = version_arn
    return json_response(response)


def _list_state_machines(data):
    all_machines = [
        {"stateMachineArn": sm["stateMachineArn"], "name": sm["name"],
         "type": sm["type"], "creationDate": sm["creationDate"]}
        for sm in _state_machines.values()
    ]
    return _offset_page(data, "stateMachines", all_machines)


def _offset_page(data, key, items):
    start = 0
    if data.get("nextToken"):
        try:
            start = int(data["nextToken"])
        except (TypeError, ValueError):
            start = -1
        if start < 0:
            return error_response_json("InvalidToken", "Invalid Token: 'Invalid token'", 400)
    end = start + (data.get("maxResults") or 100)
    resp = {key: items[start:end]}
    if end < len(items):
        resp["nextToken"] = str(end)
    return json_response(resp)


# ---------------------------------------------------------------------------
# Execution lifecycle
# ---------------------------------------------------------------------------

def _execution_version_arn(arn):
    """The version ARN an execution of ``arn`` runs: the version itself, or
    for an alias the version _resolve_state_machine_arn picks. None for a
    base state machine."""
    if arn in _state_machine_versions:
        return arn
    alias = _state_machine_aliases.get(arn)
    routing = (alias or {}).get("routingConfiguration") or []
    if routing:
        return max(routing, key=lambda r: r.get("weight", 0)).get("stateMachineVersionArn")
    return None


def _resolve_state_machine_arn(arn):
    """Resolve a state-machine, version, or alias ARN to the base state-machine
    ARN. Returns None when the ARN doesn't match anything in any of the three
    stores.

    Real AWS accepts all three shapes wherever a ``stateMachineArn`` is taken
    (StartExecution, DescribeExecution, EventBridge target Arn, …):

      * ``arn:aws:states:<r>:<a>:stateMachine:<name>``           — base
      * ``arn:aws:states:<r>:<a>:stateMachine:<name>:<version>`` — published version
      * ``arn:aws:states:<r>:<a>:stateMachine:<name>:<alias>``   — alias

    For an alias, we pick the highest-weighted version in the routing config
    and resolve that version back to its base state machine.
    """
    if arn in _state_machines:
        return arn
    version = _state_machine_versions.get(arn)
    if version:
        return version.get("stateMachineArn")
    alias = _state_machine_aliases.get(arn)
    if alias:
        routing = alias.get("routingConfiguration") or []
        # AWS picks one of the configured versions by weight on each
        # invocation. For determinism in test contexts we pick the
        # highest-weighted entry (ties → first listed).
        if routing:
            chosen = max(routing, key=lambda r: r.get("weight", 0))
            version_arn = chosen.get("stateMachineVersionArn", "")
            ver = _state_machine_versions.get(version_arn)
            if ver:
                return ver.get("stateMachineArn")
    return None


def _start_execution(data):
    sm_arn_raw = data.get("stateMachineArn", "")
    # Support #TestCaseName suffix for mock config
    test_case = ""
    if "#" in sm_arn_raw:
        sm_arn, test_case = sm_arn_raw.rsplit("#", 1)
    else:
        sm_arn = sm_arn_raw
    base_arn = _resolve_state_machine_arn(sm_arn)
    if base_arn is None:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {sm_arn} not found", 400)
    requested_arn = sm_arn
    sm_arn = base_arn

    sm = _state_machines[sm_arn]
    # An execution started on a version or an alias runs that version (StartExecution) and reports its ARN, and the
    # alias ARN when started on an alias.
    version_arn = _execution_version_arn(requested_arn)
    started_on = {
        **({"stateMachineVersionArn": version_arn} if version_arn else {}),
        **({"stateMachineAliasArn": requested_arn} if requested_arn in _state_machine_aliases else {}),
    }
    name = data.get("name") or new_uuid()
    exec_arn = (f"arn:aws:states:{get_region()}:{get_account_id()}"
                f":execution:{sm['name']}:{name}")

    # Reject duplicate execution names
    if exec_arn in _executions:
        return error_response_json(
            "ExecutionAlreadyExists",
            f"Execution already exists: '{exec_arn}'", 400)

    start_date = now_iso()
    input_str = data.get("input", "{}")

    _executions[exec_arn] = {
        "executionArn": exec_arn,
        "stateMachineArn": sm_arn,
        "name": name,
        "status": "RUNNING",
        "startDate": start_date,
        "stopDate": None,
        "input": input_str,
        "inputDetails": {"included": True},
        "output": None,
        "outputDetails": {"included": True},
        "testCase": test_case,
        "mockAttempts": {},
        **({"traceHeader": data["traceHeader"]} if data.get("traceHeader") else {}),
        # DescribeStateMachineForExecution reports the encryption configuration
        # the execution started with: the version's when a version or an alias
        # was named.
        "encryptionConfiguration": copy.deepcopy(
            (_state_machine_versions.get(version_arn) or sm)
            .get("encryptionConfiguration") or _default_encryption()),
        **started_on,
        "events": [
            {"id": 1, "type": "ExecutionStarted", "timestamp": start_date,
             "executionStartedEventDetails": {
                 "input": input_str, "roleArn": sm["roleArn"], **started_on}},
        ],
    }

    # Propagate the request's contextvars (notably the account ID and region set by
    # set_request_account_id) into the background execution thread. Python's
    # threading.Thread does NOT automatically copy contextvars, so without
    # this snapshot the worker runs under the default scope and silently
    # fails to find the execution stored under the caller's account and
    # region. See issue #639.
    _emit_execution_status_event(_executions[exec_arn])

    ctx_snapshot = contextvars.copy_context()
    threading.Thread(
        target=ctx_snapshot.run,
        args=(_run_execution, exec_arn),
        daemon=True,
    ).start()

    logger.info("Step Functions execution started: %s", exec_arn)
    return json_response({"executionArn": exec_arn, "startDate": start_date})


def _stop_execution(data):
    exec_arn = data.get("executionArn")
    execution = _executions.get(exec_arn)
    if not execution:
        return error_response_json(
            "ExecutionDoesNotExist",
            f"Execution {exec_arn} not found", 400)
    # A client may retry after the abort was applied but its response was lost.
    # Return the original result without rewriting the cause or emitting a
    # second ExecutionAborted event.
    if execution["status"] == "ABORTED":
        return json_response({"stopDate": execution["stopDate"]})
    if execution["status"] != "RUNNING":
        return error_response_json(
            "ValidationException", "Execution is not running", 400)

    stop_date = now_iso()
    execution["status"] = "ABORTED"
    execution["stopDate"] = stop_date
    execution["error"] = data.get("error")
    execution["cause"] = data.get("cause")
    _add_event(execution, "ExecutionAborted", {
        "executionAbortedEventDetails": {
            "error": data.get("error", ""),
            "cause": data.get("cause", ""),
        },
    })
    _emit_execution_status_event(execution)
    return json_response({"stopDate": stop_date})


def _describe_execution(data):
    exec_arn = data.get("executionArn")
    execution = _executions.get(exec_arn)
    if not execution:
        return error_response_json(
            "ExecutionDoesNotExist",
            f"Execution {exec_arn} not found", 400)
    result = {
        "executionArn": execution["executionArn"],
        "stateMachineArn": execution["stateMachineArn"],
        "name": execution["name"],
        "status": execution["status"],
        "startDate": execution["startDate"],
        "stopDate": execution["stopDate"],
        "input": execution["input"],
        "inputDetails": execution.get("inputDetails", {"included": True}),
        "output": execution["output"],
        "outputDetails": execution.get("outputDetails", {"included": True}),
    }
    if execution.get("error"):
        result["error"] = execution["error"]
    if execution.get("cause"):
        result["cause"] = execution["cause"]
    if execution.get("mapRunArn"):
        result["mapRunArn"] = execution["mapRunArn"]
    if execution.get("traceHeader"):
        result["traceHeader"] = execution["traceHeader"]
    for key in ("stateMachineVersionArn", "stateMachineAliasArn"):
        if execution.get(key):
            result[key] = execution[key]
    return json_response(result)


def _map_run_view(run):
    return {k: v for k, v in run.items() if not k.startswith("_")}


def _list_map_runs(data):
    exec_arn = data.get("executionArn")
    if exec_arn not in _executions:
        return error_response_json("ExecutionDoesNotExist", f"Execution Does Not Exist: '{exec_arn}'", 400)
    runs = [{"executionArn": r["executionArn"], "mapRunArn": r["mapRunArn"], "stateMachineArn": r["_stateMachineArn"],
             "startDate": r["startDate"], **({"stopDate": r["stopDate"]} if r.get("stopDate") else {})}
            for r in _map_runs.values() if r["executionArn"] == exec_arn]
    return _offset_page(data, "mapRuns", runs)


def _describe_map_run(data):
    run = _map_runs.get(data.get("mapRunArn"))
    if run is None:
        return error_response_json("ResourceNotFound", f"Map Run Does Not Exist: '{data.get('mapRunArn')}'", 400)
    return json_response(_map_run_view(run))


def _update_map_run(data):
    run = _map_runs.get(data.get("mapRunArn"))
    if run is None:
        return error_response_json("ResourceNotFound", f"Map Run Does Not Exist: '{data.get('mapRunArn')}'", 400)
    for field in ("maxConcurrency", "toleratedFailurePercentage", "toleratedFailureCount"):
        if field in data:
            run[field] = data[field]
    return json_response({})


def _execution_sort_key(execution):
    """AWS lists the most recent execution first: a running one by its
    startDate, the rest by stopDate. The ARN breaks ties, so the order is
    total and a token can resume it."""
    return (execution["stopDate"] or execution["startDate"], execution["executionArn"])


def _encode_execution_token(execution):
    """Tokens carry the sort position of the last execution returned, not an
    index, as AWS's do: with an offset, an execution started between pages
    would repeat one."""
    raw = json.dumps(list(_execution_sort_key(execution))).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_execution_token(token):
    try:
        moment, arn = json.loads(base64.urlsafe_b64decode(token.encode("ascii")))
        return (str(moment), str(arn))
    except Exception:
        return None


def _list_executions(data):
    cursor = None
    if data.get("nextToken"):
        cursor = _decode_execution_token(data["nextToken"])
        if cursor is None:
            return error_response_json("InvalidToken", "Invalid Token: 'Invalid token'", 400)
    sm_arn = data.get("stateMachineArn")
    map_run_arn = data.get("mapRunArn")
    if map_run_arn and map_run_arn not in _map_runs:
        return error_response_json("ResourceNotFound", f"Map Run Does Not Exist: '{map_run_arn}'", 400)
    status_filter = data.get("statusFilter")
    all_execs = []
    for ex in _executions.values():
        if sm_arn and ex["stateMachineArn"] != sm_arn:
            continue
        if map_run_arn and ex.get("mapRunArn") != map_run_arn:
            continue
        if status_filter and ex["status"] != status_filter:
            continue
        item = {
            "executionArn": ex["executionArn"],
            "stateMachineArn": ex["stateMachineArn"],
            "name": ex["name"],
            "status": ex["status"],
            "startDate": ex["startDate"],
            "stopDate": ex.get("stopDate"),
        }
        if ex.get("mapRunArn"):
            item["mapRunArn"] = ex["mapRunArn"]
        all_execs.append(item)
    all_execs.sort(key=_execution_sort_key, reverse=True)
    if cursor is not None:
        all_execs = [e for e in all_execs if _execution_sort_key(e) < cursor]
    max_results = int(data.get("maxResults") or 1000)
    page = all_execs[:max_results]
    resp = {"executions": page}
    if len(all_execs) > max_results:
        resp["nextToken"] = _encode_execution_token(page[-1])
    return json_response(resp)


def _get_execution_history(data):
    exec_arn = data.get("executionArn")
    execution = _executions.get(exec_arn)
    if not execution:
        return error_response_json(
            "ExecutionDoesNotExist",
            f"Execution {exec_arn} not found", 400)
    max_results = data.get("maxResults", 100)
    if max_results == 0 and not isinstance(max_results, bool):
        max_results = 100
    if not isinstance(max_results, int) or isinstance(max_results, bool) or not 0 < max_results <= 1000:
        return error_response_json("ValidationException", "maxResults must be between 0 and 1000", 400)

    reverse_order = data.get("reverseOrder", False)
    include_data = data.get("includeExecutionData", True)
    events = list(execution["events"])
    token = data.get("nextToken")
    if token is None:
        start, snapshot_size = 0, len(events)
    else:
        with _history_page_tokens_lock:
            page_state = _history_page_tokens.get(token) if isinstance(token, str) else None
        if (page_state is None or page_state["expires"] <= time.time()
                or page_state["executionArn"] != exec_arn
                or page_state["maxResults"] != max_results
                or page_state["reverseOrder"] != reverse_order
                or page_state["includeExecutionData"] != include_data
                or page_state["snapshotSize"] > len(events)):
            return error_response_json("InvalidToken", "Invalid pagination token", 400)
        start, snapshot_size = page_state["start"], page_state["snapshotSize"]

    events = events[:snapshot_size]
    if reverse_order:
        events.reverse()

    page = events[start:start + max_results]
    if include_data is False:
        page = [copy.deepcopy(event) for event in page]
        for event in page:
            for key, details in event.items():
                if key.endswith("EventDetails") and isinstance(details, dict):
                    for payload in ("input", "output"):
                        if payload in details:
                            del details[payload]

    response = {"events": page}
    if start + max_results < snapshot_size:
        now = time.time()
        with _history_page_tokens_lock:
            # Dict insertion order is creation order, so expired tokens are
            # removed from the front without scanning live continuations.
            while _history_page_tokens:
                oldest = next(iter(_history_page_tokens))
                if _history_page_tokens[oldest]["expires"] > now:
                    break
                del _history_page_tokens[oldest]
            next_token = new_uuid()
            _history_page_tokens[next_token] = {
                "executionArn": exec_arn,
                "maxResults": max_results,
                "reverseOrder": reverse_order,
                "includeExecutionData": include_data,
                "start": start + max_results,
                "snapshotSize": snapshot_size,
                "expires": now + _HISTORY_TOKEN_TTL_SECONDS,
            }
        response["nextToken"] = next_token
    return json_response(response)


def _start_sync_execution(data):
    sm_arn_raw = data.get("stateMachineArn", "")
    test_case = ""
    if "#" in sm_arn_raw:
        sm_arn, test_case = sm_arn_raw.rsplit("#", 1)
    else:
        sm_arn = sm_arn_raw
    if sm_arn not in _state_machines:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {sm_arn} not found", 400)

    sm = _state_machines[sm_arn]
    name = data.get("name") or new_uuid()
    exec_arn = (f"arn:aws:states:{get_region()}:{get_account_id()}"
                f":execution:{sm['name']}:{name}")

    start_date = now_iso()
    input_str = data.get("input", "{}")

    _executions[exec_arn] = {
        "executionArn": exec_arn,
        "stateMachineArn": sm_arn,
        "name": name,
        "status": "RUNNING",
        "startDate": start_date,
        "stopDate": None,
        "input": input_str,
        "inputDetails": {"included": True},
        "output": None,
        "outputDetails": {"included": True},
        "testCase": test_case,
        "mockAttempts": {},
        **({"traceHeader": data["traceHeader"]} if data.get("traceHeader") else {}),
        "events": [
            {"id": 1, "type": "ExecutionStarted", "timestamp": start_date,
             "executionStartedEventDetails": {
                 "input": input_str, "roleArn": sm["roleArn"]}},
        ],
    }
    # StartSyncExecution is the express-flavored path: express workflows emit
    # no EventBridge status events on AWS, so the emitter skips this record.
    _executions[exec_arn]["sync"] = True

    _run_execution(exec_arn)

    execution = _executions[exec_arn]
    resp = {
        "executionArn": exec_arn,
        "stateMachineArn": sm_arn,
        "name": name,
        "startDate": start_date,
        "stopDate": execution.get("stopDate") or now_iso(),
        "status": execution["status"],
        "input": input_str,
        "inputDetails": {"included": True},
        "output": execution.get("output") or "{}",
        "outputDetails": {"included": True},
    }
    if execution.get("traceHeader"):
        resp["traceHeader"] = execution["traceHeader"]
    # Include error/cause for failed executions (matches AWS SFN behaviour)
    if execution["status"] == "FAILED":
        failed_events = [
            e for e in execution.get("events", [])
            if e.get("type") == "ExecutionFailed"
        ]
        if failed_events:
            details = failed_events[-1].get("executionFailedEventDetails", {})
            resp["error"] = details.get("error", "")
            resp["cause"] = details.get("cause", "")
    return json_response(resp)


def _describe_state_machine_for_execution(data):
    exec_arn = data.get("executionArn")
    execution = _executions.get(exec_arn)
    if not execution:
        return error_response_json(
            "ExecutionDoesNotExist",
            f"Execution {exec_arn} not found", 400)

    sm_arn = execution["stateMachineArn"]
    sm = _state_machines.get(sm_arn)
    if not sm:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {sm_arn} not found", 400)

    ran = _state_machine_versions.get(execution.get("stateMachineVersionArn")) or sm
    return json_response({
        "stateMachineArn": sm["stateMachineArn"],
        "name": sm["name"],
        "definition": ran["definition"],
        "roleArn": sm["roleArn"],
        "updateDate": sm.get("creationDate", now_iso()),
        "encryptionConfiguration": copy.deepcopy(
            execution.get("encryptionConfiguration")
            or sm.get("encryptionConfiguration") or _default_encryption()),
    })


# ---------------------------------------------------------------------------
# Callback pattern — SendTask*
# ---------------------------------------------------------------------------

def _send_task_success(data):
    token = data.get("taskToken")
    output = data.get("output", "{}")
    info = _task_tokens.get(token)
    if not info:
        return error_response_json(
            "TaskDoesNotExist", "Task token not found", 400)
    info["result"] = output
    info["event"].set()
    return json_response({})


def _send_task_failure(data):
    token = data.get("taskToken")
    info = _task_tokens.get(token)
    if not info:
        return error_response_json(
            "TaskDoesNotExist", "Task token not found", 400)
    info["error"] = {
        "Error": data.get("error", "TaskFailed"),
        "Cause": data.get("cause", ""),
    }
    info["event"].set()
    return json_response({})


def _send_task_heartbeat(data):
    token = data.get("taskToken")
    info = _task_tokens.get(token)
    if not info:
        return error_response_json(
            "TaskDoesNotExist", "Task token not found", 400)
    info["heartbeat"] = now_iso()
    return json_response({})


# ---------------------------------------------------------------------------
# Activity CRUD
# ---------------------------------------------------------------------------

def _create_activity(data):
    name = data.get("name")
    if not name:
        return error_response_json("ValidationException", "name is required", 400)

    encryption = data.get("encryptionConfiguration")
    invalid = _encryption_serialization_error(encryption)
    if invalid is None and encryption is not None:
        encryption = _with_integer_period(encryption)
        invalid = _encryption_validation_error(encryption) or _encryption_configuration_error(encryption)
    if invalid:
        return invalid

    arn = f"arn:aws:states:{get_region()}:{get_account_id()}:activity:{name}"
    if arn in _activities:
        return error_response_json(
            "ActivityAlreadyExists", f"Activity already exists: {arn}", 400)

    ts = now_iso()
    _activities[arn] = {"activityArn": arn, "name": name, "creationDate": ts}
    if encryption is not None:
        _activities[arn]["encryptionConfiguration"] = _stored_encryption(encryption)
    _activity_tasks[arn] = []

    tags = data.get("tags", [])
    if tags:
        _tags[arn] = list(tags)

    return json_response({"activityArn": arn, "creationDate": ts})


def _delete_activity(data):
    arn = data.get("activityArn")
    if arn not in _activities:
        return error_response_json(
            "ActivityDoesNotExist", f"Activity {arn} not found", 400)
    del _activities[arn]
    _activity_tasks.pop(arn, None)
    _tags.pop(arn, None)
    return json_response({})


def _describe_activity(data):
    arn = data.get("activityArn")
    act = _activities.get(arn)
    if not act:
        return error_response_json(
            "ActivityDoesNotExist", f"Activity {arn} not found", 400)
    return json_response(act)


def _list_activities(data):
    acts = [
        {"activityArn": a["activityArn"], "name": a["name"], "creationDate": a["creationDate"]}
        for a in _activities.values()
    ]
    return _offset_page(data, "activities", acts)


async def _get_activity_task(data):
    arn = data.get("activityArn")
    if arn not in _activities:
        return error_response_json(
            "ActivityDoesNotExist", f"Activity {arn} not found", 400)

    queue = _activity_tasks.get(arn, [])
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if queue:
            task = queue.pop(0)
            return json_response({"taskToken": task["taskToken"], "input": task["input"]})
        await asyncio.sleep(0.5)

    return json_response({})


# ---------------------------------------------------------------------------
# Tagging
# ---------------------------------------------------------------------------

def _tag_resource(data):
    arn = data.get("resourceArn")
    new_tags = data.get("tags", [])
    account_id, region, error = _tag_resource_scope_from_arn(arn)
    if error:
        return error
    existing = _tags.get_scoped(account_id, region, arn)
    if existing is None:
        existing = []
        _tags.set_scoped(account_id, region, arn, existing)
    existing_map = {t["key"]: i for i, t in enumerate(existing)}
    for tag in new_tags:
        idx = existing_map.get(tag["key"])
        if idx is not None:
            existing[idx] = tag
        else:
            existing.append(tag)
            existing_map[tag["key"]] = len(existing) - 1
    return json_response({})


def _untag_resource(data):
    arn = data.get("resourceArn")
    keys_to_remove = set(data.get("tagKeys", []))
    account_id, region, error = _tag_resource_scope_from_arn(arn)
    if error:
        return error
    existing = _tags.get_scoped(account_id, region, arn, [])
    _tags.set_scoped(
        account_id,
        region,
        arn,
        [t for t in existing if t["key"] not in keys_to_remove],
    )
    return json_response({})


def _list_tags_for_resource(data):
    arn = data.get("resourceArn")
    account_id, region, error = _tag_resource_scope_from_arn(arn)
    if error:
        return error
    return json_response({"tags": _tags.get_scoped(account_id, region, arn, [])})


def _tag_resource_scope_from_arn(arn):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None, None, _invalid_tag_resource_arn(arn)
    if spec.service != "states" or not _is_stepfunctions_taggable_resource(spec.resource):
        return None, None, _invalid_tag_resource_arn(arn)
    if spec.account_id != get_account_id():
        return None, None, error_response_json(
            "AccessDeniedException",
            "User is not authorized to access this resource.",
            400,
        )
    if spec.region != get_region():
        return None, None, error_response_json(
            "InvalidArn",
            f"Invalid ARN: {arn} is expected to be within the request region {get_region()}.",
            400,
        )
    return spec.account_id, spec.region, None


def _is_stepfunctions_taggable_resource(resource):
    return isinstance(resource, str) and (
        resource.startswith("stateMachine:") or resource.startswith("activity:")
    )


def _invalid_tag_resource_arn(arn):
    return error_response_json("InvalidArn", f"Invalid resource ARN: {arn}", 400)


# ---------------------------------------------------------------------------
# Event helper
# ---------------------------------------------------------------------------

def _add_event(execution, event_type, details=None):
    # Map items and Parallel branches add events from several threads
    with _events_lock:
        event = {
            "id": len(execution["events"]) + 1,
            "type": event_type,
            "timestamp": now_iso(),
        }
        if details:
            event.update(details)
        execution["events"].append(event)
    return event


# ---------------------------------------------------------------------------
# TestState API
# ---------------------------------------------------------------------------

def _test_state(data):
    """Execute a single state in isolation — AWS TestState API."""
    definition_str = data.get("definition")
    if not definition_str:
        return error_response_json("InvalidDefinition", "definition is required", 400)

    try:
        definition = json.loads(definition_str) if isinstance(definition_str, str) else definition_str
    except json.JSONDecodeError:
        return error_response_json("InvalidDefinition", "Invalid JSON in definition", 400)

    input_str = data.get("input", "{}")
    try:
        input_data = json.loads(input_str) if isinstance(input_str, str) else input_str
    except json.JSONDecodeError:
        return error_response_json("InvalidExecutionInput", "Invalid JSON in input", 400)

    inspection_level = data.get("inspectionLevel", "INFO")
    state_name = data.get("stateName")
    mock_raw = data.get("mock")
    if isinstance(mock_raw, str):
        try:
            mock = json.loads(mock_raw)
        except json.JSONDecodeError:
            mock = None
    else:
        mock = mock_raw

    # If definition has States (full SM definition), extract the target state
    if "States" in definition:
        if not state_name:
            state_name = definition.get("StartAt")
        states = definition.get("States", {})
        if state_name not in states:
            return error_response_json("InvalidDefinition",
                f"State '{state_name}' not found in definition", 400)
        state_def = states[state_name]
    else:
        # Single state definition
        state_def = definition
        if not state_name:
            state_name = "TestState"

    state_type = state_def.get("Type")
    if not state_type:
        return error_response_json("InvalidDefinition", "State must have a Type", 400)
    state_loc = f"/States/{_pointer(state_name)}" if "States" in definition else "/States/StateName"
    http_diags = _http_task_state_diagnostics(
        state_def, state_loc, definition.get("QueryLanguage", "JSONPath"))
    if http_diags:
        return error_response_json(
            "InvalidDefinition",
            "Invalid State Machine Definition: '" + ", ".join(
                f"{d['code']}: {d['message']} at {d.get('location', 'null')}" for d in http_diags) + "'",
            400,
        )

    # Build context
    user_ctx = data.get("context")
    if user_ctx:
        try:
            ctx = json.loads(user_ctx) if isinstance(user_ctx, str) else user_ctx
        except json.JSONDecodeError:
            ctx = {}
    else:
        ctx = {}
    ctx.setdefault("Execution", {"Id": f"arn:aws:states:{get_region()}:{get_account_id()}:execution:test:{new_uuid()}", "Name": "test", "StartTime": now_iso()})
    ctx.setdefault("StateMachine", {"Id": "test", "Name": "test"})
    ctx["State"] = {"Name": state_name, "EnteredTime": now_iso()}
    # Inherit top-level QueryLanguage when the definition is a full state machine;
    # for single-state definitions the state's own QueryLanguage still wins via
    # `_state_query_language`.
    ctx.setdefault("QueryLanguage", definition.get("QueryLanguage", "JSONPath"))
    ctx.setdefault("variables", {})

    inspection_data = {}
    if inspection_level in ("DEBUG", "TRACE"):
        inspection_data["input"] = json.dumps(input_data)

    result = {}
    try:
        if state_type == "Pass":
            output, next_state = _execute_pass(state_def, input_data, ctx)
            result = {"status": "SUCCEEDED", "output": json.dumps(output)}
            if next_state:
                result["nextState"] = next_state

        elif state_type == "Choice":
            output, next_state = _execute_choice(state_def, input_data, ctx)
            result = {"status": "SUCCEEDED", "output": json.dumps(output)}
            if next_state:
                result["nextState"] = next_state

        elif state_type == "Wait":
            output, next_state = _execute_wait(state_def, input_data, ctx)
            result = {"status": "SUCCEEDED", "output": json.dumps(output)}
            if next_state:
                result["nextState"] = next_state

        elif state_type == "Succeed":
            output = _execute_succeed(state_def, input_data, ctx)
            result = {"status": "SUCCEEDED", "output": json.dumps(output)}

        elif state_type == "Fail":
            error, cause = _fail_state_error(state_def, input_data, ctx)
            result = {"status": "FAILED", "error": error, "cause": cause}

        elif state_type == "Task":
            state_ql = state_def.get("QueryLanguage") or definition.get("QueryLanguage", "JSONPath")
            is_jsonata_task = state_ql == "JSONata"
            if is_jsonata_task:
                effective = _apply_jsonata_arguments(state_def, input_data, ctx)
                if inspection_level in ("DEBUG", "TRACE"):
                    inspection_data["afterArguments"] = json.dumps(effective)
            else:
                after_input = _apply_input_path(state_def, input_data, ctx)
                effective = _apply_parameters(state_def, after_input, ctx)
                if inspection_level in ("DEBUG", "TRACE"):
                    inspection_data["afterInputPath"] = json.dumps(after_input)
                    inspection_data["afterParameters"] = json.dumps(effective)

            # Mock support
            if mock:
                if "errorOutput" in mock:
                    err = mock["errorOutput"]
                    error_code = err.get("error", "MockError")
                    cause = err.get("cause", "Mocked failure")
                    # Check Catch
                    catchers = state_def.get("Catch", [])
                    catcher = _find_matching_catcher(catchers, error_code)
                    if catcher:
                        error_output = {"Error": error_code, "Cause": cause}
                        output = _apply_result_path_raw(
                            catcher.get("ResultPath", "$"), input_data, error_output)
                        result = {
                            "status": "CAUGHT_ERROR",
                            "output": json.dumps(output),
                            "error": error_code,
                            "cause": cause,
                            "nextState": catcher["Next"],
                        }
                    else:
                        # Check Retry
                        retriers = state_def.get("Retry", [])
                        retrier, _ = _find_matching_retrier(retriers, error_code, {})
                        if retrier is not None:
                            retry_config = data.get("stateConfiguration", {})
                            retry_count = retry_config.get("retrierRetryCount", 0)
                            max_attempts = retrier.get("MaxAttempts", 3)
                            if retry_count < max_attempts:
                                interval = retrier.get("IntervalSeconds", 1)
                                backoff = retrier.get("BackoffRate", 2.0)
                                result = {
                                    "status": "RETRIABLE",
                                    "error": error_code,
                                    "cause": cause,
                                }
                                if inspection_level in ("DEBUG", "TRACE"):
                                    inspection_data["errorDetails"] = {
                                        "retryBackoffIntervalSeconds": interval * (backoff ** retry_count),
                                        "retryIndex": 0,
                                    }
                            else:
                                result = {"status": "FAILED", "error": error_code, "cause": cause}
                        else:
                            result = {"status": "FAILED", "error": error_code, "cause": cause}
                elif "result" in mock:
                    try:
                        mock_result = json.loads(mock["result"]) if isinstance(mock["result"], str) else mock["result"]
                    except json.JSONDecodeError:
                        mock_result = mock["result"]
                    task_result = _apply_result_selector(state_def, mock_result)
                    output = _apply_result_path(state_def, input_data, task_result)
                    output = _apply_output_path(state_def, output, ctx)
                    result = {"status": "SUCCEEDED", "output": json.dumps(output)}
                    next_state = _next_or_end(state_def)
                    if next_state:
                        result["nextState"] = next_state
            else:
                # Real execution
                resource = state_def.get("Resource", "")
                http_trace = {} if (inspection_level == "TRACE" and resource == "arn:aws:states:::http:invoke") else None
                try:
                    if http_trace is not None:
                        task_result = _invoke_http_endpoint(
                            resource, effective, trace=http_trace,
                            reveal_secrets=bool(data.get("revealSecrets")),
                        )
                    else:
                        task_result = _invoke_resource(resource, effective)
                    if is_jsonata_task:
                        if inspection_level in ("DEBUG", "TRACE"):
                            inspection_data["result"] = json.dumps(task_result)
                        output = _apply_jsonata_output(
                            state_def, input_data, ctx, result=task_result, default=task_result)
                    else:
                        task_result = _apply_result_selector(state_def, task_result)

                        if inspection_level in ("DEBUG", "TRACE"):
                            inspection_data["result"] = json.dumps(task_result)
                            inspection_data["afterResultSelector"] = json.dumps(task_result)

                        output = _apply_result_path(state_def, input_data, task_result)

                        if inspection_level in ("DEBUG", "TRACE"):
                            inspection_data["afterResultPath"] = json.dumps(output)

                        output = _apply_output_path(state_def, output, ctx)
                    result = {"status": "SUCCEEDED", "output": json.dumps(output)}
                    next_state = _next_or_end(state_def)
                    if next_state:
                        result["nextState"] = next_state
                except _ExecutionError as err:
                    catchers = state_def.get("Catch", [])
                    catcher = _find_matching_catcher(catchers, err.error)
                    if catcher:
                        error_output = {"Error": err.error, "Cause": err.cause}
                        output = _apply_result_path_raw(
                            catcher.get("ResultPath", "$"), input_data, error_output)
                        result = {
                            "status": "CAUGHT_ERROR",
                            "output": json.dumps(output),
                            "error": err.error,
                            "nextState": catcher["Next"],
                        }
                        if err.cause is not None:
                            result["cause"] = err.cause
                    else:
                        retriers = state_def.get("Retry", [])
                        retrier, retrier_idx = _find_matching_retrier(retriers, err.error, {})
                        retry_config = data.get("stateConfiguration", {})
                        retry_count = retry_config.get("retrierRetryCount", 0)
                        if retrier is not None and retry_count < retrier.get("MaxAttempts", 3):
                            interval = retrier.get("IntervalSeconds", 1)
                            backoff = retrier.get("BackoffRate", 2.0)
                            result = {"status": "RETRIABLE", "error": err.error}
                            if err.cause is not None:
                                result["cause"] = err.cause
                            if inspection_level in ("DEBUG", "TRACE"):
                                inspection_data["errorDetails"] = {
                                    "retryBackoffIntervalSeconds": int(interval * (backoff ** retry_count)),
                                    "retryIndex": retrier_idx,
                                }
                        else:
                            result = {"status": "FAILED", "error": err.error}
                            if err.cause is not None:
                                result["cause"] = err.cause
                finally:
                    if http_trace:
                        if "request" in http_trace:
                            inspection_data["request"] = http_trace["request"]
                        if "response" in http_trace:
                            inspection_data["response"] = http_trace["response"]
        else:
            return error_response_json("InvalidDefinition", f"Unsupported state type: {state_type}", 400)

    except _ExecutionError as err:
        result = {"status": "FAILED", "error": err.error, "cause": err.cause}

    if inspection_level in ("DEBUG", "TRACE") and inspection_data:
        result["inspectionData"] = inspection_data

    return json_response(result)


# ---------------------------------------------------------------------------
# ValidateStateMachineDefinition API
# ---------------------------------------------------------------------------

def _validate_state_machine_definition(data):
    found = _structure_diagnostics(data.get("definition"))
    return json_response({"result": "FAIL" if found else "OK", "diagnostics": found, "truncated": False})


# ===================================================================
# ASL Execution Engine
# ===================================================================

class _ExecutionError(Exception):
    def __init__(self, error, cause):
        self.error = error
        self.cause = cause
        super().__init__(f"{error}: {cause}")


def _iso_to_epoch_ms(iso):
    """AWS's ISO record stamp -> the epoch-millisecond integer the status
    event carries (the documented payloads show 13-digit values)."""
    if not iso:
        return None
    try:
        dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    except ValueError:
        return None
    return int(dt.timestamp() * 1000)


# The status event excludes an input/output whose escaped form exceeds 248 KiB
# (an EventBridge quota Step Functions documents for these events); the
# inputDetails/outputDetails "included" flag reports the exclusion.
_STATUS_EVENT_PAYLOAD_CAP = 248 * 1024


def _emit_execution_status_event(execution) -> None:
    """Publish "Step Functions Execution Status Change" to the default bus.

    Standard-workflow executions emit this automatically on AWS at every
    status change (source aws.states): it is how consumers track a run
    without polling DescribeExecution. Delivery is best-effort there, so a
    publish failure is logged and never fails the execution. Sync-started
    executions (the express-flavored path) emit nothing, as on AWS.
    """
    if execution.get("sync"):
        return
    status = execution["status"]
    failed = status == "FAILED"
    redrivable = status in ("FAILED", "TIMED_OUT")
    detail = {
        "executionArn": execution["executionArn"],
        "stateMachineArn": execution["stateMachineArn"],
        "name": execution["name"],
        "status": status,
        "startDate": _iso_to_epoch_ms(execution.get("startDate")),
        "stopDate": _iso_to_epoch_ms(execution.get("stopDate")),
        "input": execution.get("input"),
        "inputDetails": {"included": True},
        # The documented payloads carry the output only on SUCCEEDED; a failed
        # record's local output (the Error/Cause document) stays off the event.
        "output": execution.get("output") if status == "SUCCEEDED" else None,
        "outputDetails": {"included": True} if status == "SUCCEEDED" else None,
        "stateMachineVersionArn": None,
        "stateMachineAliasArn": None,
        "redriveCount": 0,
        "redriveDate": None,
        "redriveStatus": "REDRIVABLE" if redrivable else "NOT_REDRIVABLE",
        "redriveStatusReason": (
            f"Execution is {status} and is redrivable" if redrivable
            else f"Execution is {status} and cannot be redriven"
        ),
        "error": execution.get("error") if failed else "States.Timeout" if status == "TIMED_OUT" else None,
        "cause": execution.get("cause") if failed else None,
    }
    if detail["input"] is not None and len(detail["input"]) > _STATUS_EVENT_PAYLOAD_CAP:
        detail["input"] = None
        detail["inputDetails"] = {"included": False}
    if detail["output"] is not None and len(detail["output"]) > _STATUS_EVENT_PAYLOAD_CAP:
        detail["output"] = None
        detail["outputDetails"] = {"included": False}
    try:
        from ministack.services import eventbridge
        eventbridge._put_events({
            "Entries": [{
                "Source": "aws.states",
                "DetailType": "Step Functions Execution Status Change",
                "Detail": json.dumps(detail),
                "Resources": [execution["executionArn"]],
            }]
        }, allow_aws_source=True)
    except Exception:
        logger.warning("Failed to publish execution status event for %s",
                       execution["executionArn"], exc_info=True)


def _run_execution(exec_arn):
    """Background thread: walk the ASL definition to completion."""
    execution = _executions.get(exec_arn)
    if not execution:
        return

    time.sleep(0.15)

    sm = _state_machines.get(execution["stateMachineArn"])
    if not sm:
        _fail_execution(execution, "StateMachineDeleted",
                        "State machine no longer exists")
        return
    _execution_role_arn.set(sm.get("roleArn", ""))

    try:
        definition = json.loads(
            (_state_machine_versions.get(execution.get("stateMachineVersionArn")) or sm)["definition"])
    except json.JSONDecodeError:
        _fail_execution(execution, "InvalidDefinition",
                        "Could not parse state machine definition")
        return

    all_states = definition.get("States", {})
    current_name = definition.get("StartAt")
    if not current_name or current_name not in all_states:
        _fail_execution(execution, "InvalidDefinition",
                        f"StartAt state '{current_name}' not found")
        return

    try:
        current_input = json.loads(execution["input"])
    except json.JSONDecodeError:
        current_input = {}

    ctx = {
        "QueryLanguage": definition.get("QueryLanguage", "JSONPath"),
        "Execution": {
            "Id": exec_arn,
            "Input": current_input,
            "Name": execution["name"],
            "StartTime": execution["startDate"],
        },
        "StateMachine": {
            "Id": execution["stateMachineArn"],
            "Name": sm["name"],
        },
        # Workflow variables set by `Assign`; Map items and Parallel branches get a copy
        "variables": {},
    }

    timer = _start_execution_timeout(execution, definition)
    try:
        while current_name and execution["status"] == "RUNNING":
            state_def = all_states.get(current_name)
            if not state_def:
                raise _ExecutionError(
                    "States.Runtime",
                    f"State '{current_name}' not found in definition")

            ctx["State"] = {"Name": current_name, "EnteredTime": now_iso(), "RetryCount": 0}
            state_type = state_def.get("Type")

            entered = _add_event(execution, f"{state_type}StateEntered", {
                "stateEnteredEventDetails": {
                    "name": current_name,
                    "input": json.dumps(current_input),
                },
            })
            if state_type == "Map":
                _check_inline_map_fields(state_def, current_name, entered["id"])

            if state_type == "Succeed":
                current_input = _execute_succeed(state_def, current_input, ctx)
                _add_event(execution, "SucceedStateExited", {
                    "stateExitedEventDetails": {
                        "name": current_name,
                        "output": json.dumps(current_input),
                    },
                })
                current_name = None
                continue

            if state_type == "Fail":
                raise _ExecutionError(*_fail_state_error(state_def, current_input, ctx))

            handler_fn = {
                "Pass": _execute_pass,
                "Task": _execute_task,
                "Choice": _execute_choice,
                "Wait": _execute_wait,
                "Parallel": _execute_parallel,
                "Map": _execute_map,
            }.get(state_type)

            if not handler_fn:
                raise _ExecutionError(
                    "States.Runtime", f"Unknown state type: {state_type}")

            if state_type in ("Task", "Parallel", "Map"):
                current_input, next_name = handler_fn(
                    state_def, current_input, execution, ctx)
            elif state_type == "Wait":
                current_input, next_name = handler_fn(
                    state_def, current_input, ctx, execution=execution)
            else:
                current_input, next_name = handler_fn(
                    state_def, current_input, ctx)

            # AWS writes no event after ExecutionAborted, so a stopped run skips the exit event.
            if execution["status"] != "RUNNING":
                break

            _add_event(execution, f"{state_type}StateExited", {
                "stateExitedEventDetails": {
                    "name": current_name,
                    "output": json.dumps(current_input),
                },
            })
            current_name = next_name

        if execution["status"] == "RUNNING":
            output_json = json.dumps(current_input)
            execution["status"] = "SUCCEEDED"
            execution["output"] = output_json
            execution["stopDate"] = now_iso()
            _add_event(execution, "ExecutionSucceeded", {
                "executionSucceededEventDetails": {"output": output_json},
            })
            _emit_execution_status_event(execution)

    except _ExecutionError as err:
        _fail_execution(execution, err.error, err.cause)
    except Exception as exc:
        logger.exception("Unexpected error in execution %s", exec_arn)
        _fail_execution(execution, "States.Runtime", str(exc))
    finally:
        if timer:
            timer.cancel()


def _start_execution_timeout(execution, definition):
    """Start the timer for the definition's TimeoutSeconds, which bounds the whole execution."""
    timeout = definition.get("TimeoutSeconds")
    if execution.get("sync") or not isinstance(timeout, int) or timeout <= 0:
        return None
    # AWS counts the timeout from the execution's start, so the run thread's start delay counts too.
    started = _parse_ts(execution.get("startDate"))
    elapsed = (datetime.now(timezone.utc) - started).total_seconds() if started else 0.0
    timer = threading.Timer(max(0.0, timeout - elapsed), contextvars.copy_context().run,
                            args=(_time_out_execution, execution))
    timer.daemon = True
    timer.start()
    return timer


def _time_out_execution(execution):
    # AWS writes no exit event for the state that was running.
    if execution["status"] != "RUNNING":
        return
    execution["status"] = "TIMED_OUT"
    execution["stopDate"] = now_iso()
    _add_event(execution, "ExecutionTimedOut", {
        "executionTimedOutEventDetails": {"error": "States.Timeout"},
    })
    _emit_execution_status_event(execution)


def _fail_execution(execution, error, cause):
    if execution["status"] != "RUNNING":  # stopped meanwhile: AWS writes nothing after ExecutionAborted
        return
    execution["status"] = "FAILED"
    execution["error"] = error
    execution["cause"] = cause
    execution["output"] = json.dumps({"Error": error, "Cause": cause})
    execution["stopDate"] = now_iso()
    _add_event(execution, "ExecutionFailed", {
        "executionFailedEventDetails": {"error": error, "cause": cause},
    })
    _emit_execution_status_event(execution)


# ---------------------------------------------------------------------------
# Pass state
# ---------------------------------------------------------------------------

def _execute_pass(state_def, raw_input, ctx=None):
    if _state_query_language(state_def, ctx) == "JSONata":
        # JSONata Pass: `Output` replaces the JSONPath chain. Missing Output
        # passes input through unchanged (matches AWS behavior — Pass with no
        # transformation is the identity state).
        output = _apply_jsonata_output(state_def, raw_input, ctx, default=raw_input)
        # Pass has no API call, so `$states.result` in Assign expressions
        # refers to the state's computed Output (per AWS docs).
        _apply_state_assign(state_def, raw_input, ctx, result=output)
        return output, _next_or_end(state_def)

    effective = _apply_input_path(state_def, raw_input, ctx)
    effective = _apply_parameters(state_def, effective, ctx)

    assignment_result = state_def.get("Result", effective)
    result = _apply_result_selector(state_def, assignment_result)
    output = _apply_result_path(state_def, raw_input, result)
    output = _apply_output_path(state_def, output, ctx)
    _apply_state_assign(state_def, effective, ctx, result=assignment_result)
    return output, _next_or_end(state_def)


# ---------------------------------------------------------------------------
# Task state (with Retry / Catch)
# ---------------------------------------------------------------------------

def _execute_task(state_def, raw_input, execution, ctx):
    resource = state_def.get("Resource", "")
    is_callback = ".waitForTaskToken" in resource
    query_language = _state_query_language(state_def, ctx)

    # SFN mock config — return canned response if configured (AWS SFN Local format)
    _mock_throw = None
    if _sfn_mock_config and execution:
        test_case = execution.get("testCase", "")
        sm_name = ctx.get("StateMachine", {}).get("Name", "")
        state_name = ctx.get("State", {}).get("Name", "")
        attempts = execution.get("mockAttempts", {})
        attempt = attempts.get(state_name, 0)
        mock = _get_mock_response(sm_name, test_case, state_name, attempt)
        if mock is not None:
            attempts[state_name] = attempt + 1
            if "Throw" in mock:
                # Feed the mocked error into the same Retry/Catch machinery a real
                # task failure uses (#903). Raising here bypassed Catch entirely.
                _mock_throw = _ExecutionError(
                    mock["Throw"].get("Error", "MockError"),
                    mock["Throw"].get("Cause", "Mocked failure"))
            else:
                mock_result = mock.get("Return", {})
                if query_language == "JSONata":
                    output = _apply_jsonata_output(
                        state_def,
                        raw_input,
                        ctx,
                        result=mock_result,
                        default=mock_result,
                    )
                    _apply_state_assign(state_def, raw_input, ctx, result=mock_result)
                else:
                    result = _apply_result_selector(state_def, mock_result)
                    output = _apply_result_path(state_def, raw_input, result)
                    output = _apply_output_path(state_def, output, ctx)
                    _apply_state_assign(state_def, raw_input, ctx, result=mock_result)
                return output, _next_or_end(state_def)

    if is_callback:
        ctx["Task"] = {"Token": new_uuid()}

    retriers = state_def.get("Retry", [])
    catchers = state_def.get("Catch", [])
    retry_counts: dict = {}
    last_error: _ExecutionError | None = None

    while True:
        # Each attempt sees its own $$.State.RetryCount.
        ctx["State"]["RetryCount"] = sum(retry_counts.values())
        if query_language != "JSONata":
            effective = _apply_parameters(state_def, _apply_input_path(state_def, raw_input, ctx), ctx)
        try:
            if query_language == "JSONata":
                effective = _apply_jsonata_arguments(state_def, raw_input, ctx)

            if resource == "arn:aws:states:::http:invoke":
                sched_details = {
                    "resourceType": "http",
                    "resource": "invoke",
                    "region": get_region(),
                    "parameters": json.dumps(effective, separators=(",", ":")),
                }
                if "TimeoutSeconds" in state_def:
                    sched_details["timeoutInSeconds"] = state_def["TimeoutSeconds"]
                _add_event(execution, "TaskScheduled", {"taskScheduledEventDetails": sched_details})
                _add_event(execution, "TaskStarted", {
                    "taskStartedEventDetails": {"resourceType": "http", "resource": "invoke"},
                })
            else:
                _add_event(execution, "TaskScheduled", {
                    "taskScheduledEventDetails": {
                        "resourceType": "lambda" if "lambda" in resource else "states",
                        "resource": resource,
                    },
                })

            if _mock_throw is not None:
                raise _mock_throw

            if is_callback:
                task_result = _invoke_with_callback(
                    resource, effective, ctx["Task"]["Token"], state_def)
            # Skip activities: their timeout starts when a worker gets the task, not here
            elif "TimeoutSeconds" in state_def and ":activity:" not in resource:
                task_result = _invoke_resource_with_timeout(
                    resource, effective, state_def["TimeoutSeconds"])
            else:
                task_result = _invoke_resource(resource, effective)

            if resource == "arn:aws:states:::http:invoke":
                _add_event(execution, "TaskSucceeded", {
                    "taskSucceededEventDetails": {
                        "resourceType": "http",
                        "resource": "invoke",
                        "output": json.dumps(task_result),
                    },
                })
            else:
                _add_event(execution, "TaskSucceeded", {
                    "taskSucceededEventDetails": {
                        "output": json.dumps(task_result),
                        "resource": resource,
                    },
                })

            if query_language == "JSONata":
                output = _apply_jsonata_output(
                    state_def,
                    raw_input,
                    ctx,
                    result=task_result,
                    default=task_result,
                )
                # Task `Assign` sees `$states.result` = raw API result (per
                # AWS), not the post-Output transformed value.
                _apply_state_assign(state_def, raw_input, ctx, result=task_result)
            else:
                result = _apply_result_selector(state_def, task_result)
                output = _apply_result_path(state_def, raw_input, result)
                output = _apply_output_path(state_def, output, ctx)
                _apply_state_assign(state_def, raw_input, ctx, result=task_result)
            return output, _next_or_end(state_def)

        except _ExecutionError as err:
            last_error = err
            if resource == "arn:aws:states:::http:invoke":
                _add_event(execution, "TaskFailed", {
                    "taskFailedEventDetails": {
                        "resourceType": "http",
                        "resource": "invoke",
                        "error": err.error,
                        "cause": err.cause,
                    },
                })
            else:
                _add_event(execution, "TaskFailed", {
                    "taskFailedEventDetails": {
                        "error": err.error, "cause": err.cause,
                        "resource": resource,
                    },
                })

            retrier, retrier_idx = _find_matching_retrier(
                retriers, err.error, retry_counts)
            if retrier is not None:
                count = retry_counts.get(retrier_idx, 0)
                interval = retrier.get("IntervalSeconds", 1)
                backoff = retrier.get("BackoffRate", 2.0)
                sleep_sec = interval * (backoff ** count)
                _scaled_sleep(min(sleep_sec, 60))
                retry_counts[retrier_idx] = count + 1
                continue
            break

    if last_error:
        catcher = _find_matching_catcher(catchers, last_error.error)
        if catcher:
            error_output = {"Error": last_error.error, "Cause": last_error.cause}
            output = _apply_catcher(catcher, raw_input, ctx, query_language, error_output)
            return output, catcher["Next"]
        raise last_error

    raise _ExecutionError("States.Runtime", "Task failed with no error captured")


def _invoke_resource(resource, input_data):
    """Dispatch to Lambda or return a mock/passthrough."""
    if "states:::lambda:invoke" in resource:
        func_ref = input_data.get("FunctionName", "")
        payload = input_data.get("Payload", input_data)
        func_ref = _resolve_lambda_function_ref(func_ref, optimized=True)
        result = _call_lambda(func_ref, payload)
        return {"StatusCode": 200, "Payload": result}

    func_ref = _extract_lambda_ref(resource)
    if func_ref:
        return _call_lambda(func_ref, input_data)

    # Activity resource — enqueue task and wait for worker to call GetActivityTask + SendTask*
    if ":activity:" in resource:
        return _invoke_activity(resource, input_data)

    if resource.startswith("arn:aws:states:::states:startExecution.sync"):
        return _invoke_nested_start_execution_sync(resource, input_data)
    if resource.startswith("arn:aws:states:::states:startExecution"):
        return _invoke_nested_start_execution(resource, input_data)

    # Service integration dispatch
    clean = resource.replace(".sync", "").replace(".waitForTaskToken", "")
    for prefix, handler in _SERVICE_DISPATCH.items():
        if clean.startswith(prefix):
            return handler(resource, input_data)

    # Generic aws-sdk:* service integration
    if "aws-sdk:" in resource:
        return _invoke_aws_sdk_integration(resource, input_data)

    # An optimized service integration (arn:aws:states:::<service>:<action>)
    # that reaches here is one MiniStack does not implement. Real AWS supports
    # every documented optimized integration, so echoing the input back as a
    # SUCCEEDED result hides a genuine gap (a state machine "passes" locally
    # while its side effect never happens). Fail loudly instead, mirroring the
    # aws-sdk dispatcher's "not yet implemented" failure.
    if resource.startswith("arn:aws:states:::"):
        raise _ExecutionError(
            "States.Runtime",
            f"{resource} is not yet implemented in MiniStack. Use the generic "
            "arn:aws:states:::aws-sdk:<service>:<action> form, or open an issue "
            "for this optimized integration.",
        )

    return input_data


def _invoke_resource_with_timeout(resource, input_data, timeout):
    """Run the task, and raise States.Timeout when it runs longer than TimeoutSeconds.

    This function does not stop the task thread. The task continues to run, but the state ignores its result.
    """
    pool = ThreadPoolExecutor(max_workers=1)
    # Workers do not inherit contextvars, so copy them to keep the account and region scope (#639).
    future = pool.submit(contextvars.copy_context().run, _invoke_resource, resource, input_data)
    pool.shutdown(wait=False)
    try:
        return future.result(timeout=timeout)
    except FutureTimeoutError:
        raise _ExecutionError("States.Timeout", f"Task timed out after {timeout} seconds") from None


def _invoke_activity(resource, input_data):
    """Enqueue a task for the activity worker and block until SendTaskSuccess/Failure."""
    arn = resource
    if arn not in _activities:
        raise _ExecutionError(
            "ActivityDoesNotExist", f"Activity {arn} not found")

    token = new_uuid()
    evt = threading.Event()
    _task_tokens[token] = {"event": evt, "result": None, "error": None, "heartbeat": None}

    _activity_tasks[arn].append({
        "taskToken": token,
        "input": json.dumps(input_data),
    })

    timeout = 99999
    if not evt.wait(timeout=timeout):
        _task_tokens.pop(token, None)
        raise _ExecutionError("States.Timeout", "Activity task timed out waiting for worker")

    info = _task_tokens.pop(token, {})
    if info.get("error"):
        e = info["error"]
        raise _ExecutionError(e.get("Error", "TaskFailed"), e.get("Cause", ""))
    result_raw = info.get("result", "{}")
    try:
        return json.loads(result_raw) if isinstance(result_raw, str) else result_raw
    except json.JSONDecodeError:
        return result_raw


def _invoke_with_callback(resource, input_data, token, state_def):
    """waitForTaskToken pattern: invoke then block until callback."""
    evt = threading.Event()
    _task_tokens[token] = {
        "event": evt, "result": None, "error": None, "heartbeat": None}

    clean_resource = resource.replace(".waitForTaskToken", "")
    func_ref = _extract_lambda_ref(clean_resource)
    if not func_ref and "states:::lambda:invoke" in clean_resource:
        func_ref = input_data.get("FunctionName", "")
        func_ref = _resolve_lambda_function_ref(func_ref, optimized=True)

    if func_ref:
        # For lambda:invoke[.waitForTaskToken] the resolved Parameters wrap the
        # Lambda event under "Payload" (alongside "FunctionName"). Deliver only
        # the Payload, mirroring the synchronous lambda:invoke path
        # (_invoke_resource). Otherwise the handler receives the integration
        # envelope ({"FunctionName": ..., "Payload": {...}}) instead of its
        # input and fails to find the task token / its arguments.
        lambda_payload = input_data.get("Payload", input_data) \
            if isinstance(input_data, dict) else input_data
        try:
            _call_lambda(func_ref, lambda_payload)
        except _ExecutionError:
            pass
    else:
        # Non-Lambda service integrations (sqs:sendMessage, sns:publish, …) must
        # actually perform the call — delivering the payload that carries the
        # task token — before we block for the callback. Without this the task is
        # scheduled but nothing is ever sent and the execution hangs forever
        # (#959). A failed integration fails the task (propagates) rather than
        # hanging.
        try:
            for prefix, handler in _SERVICE_DISPATCH.items():
                if clean_resource.startswith(prefix):
                    handler(clean_resource, input_data)
                    break
            else:
                if "aws-sdk:" in clean_resource:
                    _invoke_aws_sdk_integration(clean_resource, input_data)
                elif clean_resource.startswith(
                        "arn:aws:states:::states:startExecution"):
                    # The child execution carries the task token in its input,
                    # so it has to be started before we block on the callback.
                    _invoke_nested_start_execution(clean_resource, input_data)
                elif clean_resource.startswith("arn:aws:states:::"):
                    # An optimized integration MiniStack does not implement.
                    # Falling through here sends nothing and then blocks on the
                    # callback until TimeoutSeconds (default 99999), so the
                    # execution hangs instead of reporting the gap. Fail loudly,
                    # matching the synchronous dispatcher in _invoke_resource.
                    raise _ExecutionError(
                        "States.Runtime",
                        f"{resource} is not yet implemented in MiniStack. Use "
                        "the generic arn:aws:states:::aws-sdk:<service>:<action> "
                        "form, or open an issue for this optimized integration.",
                    )
        except _ExecutionError:
            _task_tokens.pop(token, None)
            raise

    timeout = state_def.get("TimeoutSeconds", 99999)
    if not evt.wait(timeout=timeout):
        _task_tokens.pop(token, None)
        raise _ExecutionError("States.Timeout",
                              "Task timed out waiting for callback")

    info = _task_tokens.pop(token, {})
    if info.get("error"):
        e = info["error"]
        raise _ExecutionError(e.get("Error", "TaskFailed"),
                              e.get("Cause", ""))
    result_raw = info.get("result", "{}")
    try:
        return json.loads(result_raw) if isinstance(result_raw, str) else result_raw
    except json.JSONDecodeError:
        return result_raw


def _call_lambda(func_ref, event):
    """Invoke a Lambda via the co-located lambda_svc module (synchronous)."""
    try:
        from ministack.services import lambda_svc
    except ImportError:
        logger.warning("lambda_svc unavailable; returning passthrough for %s", func_ref)
        return event

    func, config, func_name = lambda_svc._get_func_record_for_ref(func_ref)
    if not func or not config:
        raise _ExecutionError(
            "Lambda.ResourceNotFoundException",
            f"Function not found: {func_name}")

    exec_record = lambda_svc._execution_record_for_config(func, config)
    result = lambda_svc._execute_function_with_config_scope(exec_record, event)

    if result.get("service_error"):
        # Lambda itself failed (Invoke answered 500 ServiceException); Step Functions names it Lambda.<ErrorName>.
        body = result.get("body") or {}
        raise _ExecutionError("Lambda.ServiceException", body.get("message", "") if isinstance(body, dict) else str(body))
    if result.get("error"):
        body = result.get("body", {})
        if isinstance(body, dict):
            # AWS reports a failed Lambda task with Error set to the function's
            # errorType and Cause set to a JSON-encoded string of the error
            # payload ({"errorType": ..., "errorMessage": ..., "trace": [...]}),
            # NOT the bare errorMessage. Consumers (Catch handlers, downstream
            # tasks) routinely json.loads(Cause) to read errorType/errorMessage,
            # so emit the JSON form to match.
            raise _ExecutionError(
                body.get("errorType", "Lambda.Unknown"),
                json.dumps(body))
        raise _ExecutionError("Lambda.Unknown", str(body))

    body = result.get("body")
    if body is None:
        return None
    if isinstance(body, (dict, list)):
        return body
    try:
        return json.loads(body) if isinstance(body, (str, bytes)) else body
    except (json.JSONDecodeError, TypeError):
        return body


# ---------------------------------------------------------------------------
# Choice state
# ---------------------------------------------------------------------------

def _execute_choice(state_def, raw_input, ctx=None):
    if _state_query_language(state_def, ctx) == "JSONata":
        for choice in state_def.get("Choices", []):
            if _evaluate_jsonata_choice_rule(choice, raw_input, ctx):
                # Per-branch Output (if present) takes precedence; otherwise
                # input passes through unchanged.
                output = _apply_jsonata_output(choice, raw_input, ctx, default=raw_input)
                # Per-branch Assign — `$states.result` is not applicable on
                # Choice (no API call); only `$states.input` and existing
                # variables are usable.
                _apply_state_assign(choice, raw_input, ctx)
                return output, choice["Next"]
        default = state_def.get("Default")
        if default:
            # State-level Assign applies when falling through to Default.
            _apply_state_assign(state_def, raw_input, ctx)
            return raw_input, default
        raise _ExecutionError("States.NoChoiceMatched",
                              "No choice rule matched and no Default")

    effective = _apply_input_path(state_def, raw_input, ctx)

    for choice in state_def.get("Choices", []):
        if _evaluate_rule(choice, effective, ctx):
            output = _apply_output_path(state_def, effective, ctx)
            _apply_state_assign(choice, effective, ctx)
            return output, choice["Next"]

    default = state_def.get("Default")
    if default:
        output = _apply_output_path(state_def, effective, ctx)
        _apply_state_assign(state_def, effective, ctx)
        return output, default

    raise _ExecutionError("States.NoChoiceMatched",
                          "No choice rule matched and no Default")


def _evaluate_jsonata_choice_rule(rule, raw_input, ctx):
    condition = rule.get("Condition")
    if condition is None:
        return False
    if isinstance(condition, bool):
        return condition
    if isinstance(condition, str) and condition.startswith("{%") and condition.endswith("%}"):
        expr = condition[2:-2].strip()
        return _truthy(_evaluate_jsonata(expr, raw_input, ctx))
    # Non-expression literal — JSONata Choice without {% %} is invalid per AWS,
    # but treat as plain truthy for parity with how literal Output is handled.
    return _truthy(condition)


def _resolve_path_or_ctx(path, data, ctx):
    if path.startswith("$$."):
        return _resolve_ctx_path(path, ctx or {})
    if path.startswith("$") and len(path) > 1 and path[1] not in ".[":
        match = re.match(r"^\$([^.[\s]+)(.*)$", path)
        if match:
            name, suffix = match.groups()
            variables = (ctx or {}).get("variables", {})
            if name not in variables:
                raise _ExecutionError("States.Runtime", f"Undefined workflow variable: {name}")
            return _resolve_path("$" + suffix, variables[name])
    return _resolve_path(path, data)


def _evaluate_rule(rule, data, ctx=None):
    if "And" in rule:
        return all(_evaluate_rule(r, data, ctx) for r in rule["And"])
    if "Or" in rule:
        return any(_evaluate_rule(r, data, ctx) for r in rule["Or"])
    if "Not" in rule:
        return not _evaluate_rule(rule["Not"], data, ctx)

    variable = rule.get("Variable")
    if not variable:
        return False
    value = _resolve_path_or_ctx(variable, data, ctx)

    # --- type checks ---
    if "IsPresent" in rule:
        return (value is not None) == rule["IsPresent"]
    if "IsNull" in rule:
        return (value is None) == rule["IsNull"]
    if "IsNumeric" in rule:
        return isinstance(value, (int, float)) == rule["IsNumeric"]
    if "IsString" in rule:
        return isinstance(value, str) == rule["IsString"]
    if "IsBoolean" in rule:
        return isinstance(value, bool) == rule["IsBoolean"]
    if "IsTimestamp" in rule:
        return _is_timestamp(value) == rule["IsTimestamp"]

    # --- string ---
    if "StringEquals" in rule:
        return value == rule["StringEquals"]
    if "StringEqualsPath" in rule:
        return value == _resolve_path_or_ctx(rule["StringEqualsPath"], data, ctx)
    if "StringLessThan" in rule:
        return isinstance(value, str) and value < rule["StringLessThan"]
    if "StringGreaterThan" in rule:
        return isinstance(value, str) and value > rule["StringGreaterThan"]
    if "StringLessThanEquals" in rule:
        return isinstance(value, str) and value <= rule["StringLessThanEquals"]
    if "StringGreaterThanEquals" in rule:
        return isinstance(value, str) and value >= rule["StringGreaterThanEquals"]
    if "StringMatches" in rule:
        pattern = re.escape(rule["StringMatches"]).replace(r"\*", ".*")
        return isinstance(value, str) and bool(re.fullmatch(pattern, value))

    # --- numeric ---
    if "NumericEquals" in rule:
        return _is_num(value) and value == rule["NumericEquals"]
    if "NumericEqualsPath" in rule:
        return _is_num(value) and value == _resolve_path_or_ctx(rule["NumericEqualsPath"], data, ctx)
    if "NumericLessThan" in rule:
        return _is_num(value) and value < rule["NumericLessThan"]
    if "NumericGreaterThan" in rule:
        return _is_num(value) and value > rule["NumericGreaterThan"]
    if "NumericLessThanEquals" in rule:
        return _is_num(value) and value <= rule["NumericLessThanEquals"]
    if "NumericGreaterThanEquals" in rule:
        return _is_num(value) and value >= rule["NumericGreaterThanEquals"]
    if "NumericLessThanPath" in rule:
        rhs = _resolve_path_or_ctx(rule["NumericLessThanPath"], data, ctx)
        return _is_num(value) and _is_num(rhs) and value < rhs
    if "NumericGreaterThanPath" in rule:
        rhs = _resolve_path_or_ctx(rule["NumericGreaterThanPath"], data, ctx)
        return _is_num(value) and _is_num(rhs) and value > rhs
    if "NumericLessThanEqualsPath" in rule:
        rhs = _resolve_path_or_ctx(rule["NumericLessThanEqualsPath"], data, ctx)
        return _is_num(value) and _is_num(rhs) and value <= rhs
    if "NumericGreaterThanEqualsPath" in rule:
        rhs = _resolve_path_or_ctx(rule["NumericGreaterThanEqualsPath"], data, ctx)
        return _is_num(value) and _is_num(rhs) and value >= rhs

    # --- boolean ---
    if "BooleanEquals" in rule:
        return value is rule["BooleanEquals"] or value == rule["BooleanEquals"]
    if "BooleanEqualsPath" in rule:
        return value == _resolve_path_or_ctx(rule["BooleanEqualsPath"], data, ctx)

    # --- timestamp ---
    for op, cmp_fn in [("TimestampEquals", lambda a, b: a == b),
                       ("TimestampLessThan", lambda a, b: a < b),
                       ("TimestampGreaterThan", lambda a, b: a > b),
                       ("TimestampLessThanEquals", lambda a, b: a <= b),
                       ("TimestampGreaterThanEquals", lambda a, b: a >= b)]:
        if op in rule:
            a, b = _parse_ts(value), _parse_ts(rule[op])
            return a is not None and b is not None and cmp_fn(a, b)

    return False


# ---------------------------------------------------------------------------
# Wait state
# ---------------------------------------------------------------------------

def _execute_wait(state_def, raw_input, ctx=None, execution=None):
    if _state_query_language(state_def, ctx) == "JSONata":
        # JSONata Wait: Seconds and Timestamp may be expressions, and Output
        # and Assign replace the JSONPath chain, as for Pass.
        if "Seconds" in state_def:
            _scaled_sleep(_jsonata_wait_seconds(state_def, raw_input, ctx), execution)
        elif "Timestamp" in state_def:
            _sleep_until(_jsonata_wait_timestamp(state_def, raw_input, ctx), execution)
        output = _apply_jsonata_output(state_def, raw_input, ctx, default=raw_input)
        _apply_state_assign(state_def, raw_input, ctx)
        return output, _next_or_end(state_def)

    effective = _apply_input_path(state_def, raw_input, ctx)

    if "Seconds" in state_def:
        _scaled_sleep(state_def["Seconds"], execution)
    elif "Timestamp" in state_def:
        _sleep_until(state_def["Timestamp"], execution)
    elif "SecondsPath" in state_def:
        secs = _resolve_path(state_def["SecondsPath"], effective)
        if isinstance(secs, (int, float)) and secs > 0:
            _scaled_sleep(secs, execution)
    elif "TimestampPath" in state_def:
        ts_str = _resolve_path(state_def["TimestampPath"], effective)
        if isinstance(ts_str, str):
            _sleep_until(ts_str, execution)

    output = _apply_output_path(state_def, effective, ctx)
    _apply_state_assign(state_def, effective, ctx)
    return output, _next_or_end(state_def)


def _jsonata_wait_seconds(state_def, raw_input, ctx):
    seconds = _jsonata_state_field(state_def, "Seconds", "number", raw_input, ctx)
    if not float(seconds).is_integer():
        raise _ExecutionError(
            "States.QueryEvaluationError",
            f"The Seconds field cannot be parsed as an integer: {json.dumps(seconds)}")
    if seconds < 0:
        raise _ExecutionError(
            "States.QueryEvaluationError",
            f"Seconds cannot be negative but was: {json.dumps(seconds)}")
    return seconds


def _jsonata_wait_timestamp(state_def, raw_input, ctx):
    timestamp = _jsonata_state_field(state_def, "Timestamp", "string", raw_input, ctx)
    if _parse_ts(timestamp) is None:
        raise _ExecutionError(
            "States.QueryEvaluationError",
            "The Timestamp field cannot be parsed as an ISO-8601 extended offset "
            f"date-time format string: {timestamp}")
    return timestamp


def _scaled_sleep(seconds, execution=None):
    scaled = seconds * _SFN_WAIT_SCALE
    if scaled <= 0:
        return
    if execution is None:
        time.sleep(scaled)
        return
    # A stopped execution ends its Wait at once, as on AWS.
    deadline = time.monotonic() + scaled
    while execution["status"] == "RUNNING" and time.monotonic() < deadline:
        time.sleep(max(0, min(0.1, deadline - time.monotonic())))


def _sleep_until(iso_ts, execution=None):
    try:
        target = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
        delta = (target - datetime.now(timezone.utc)).total_seconds()
        if delta > 0:
            _scaled_sleep(delta, execution)
    except (ValueError, TypeError):
        pass


# ---------------------------------------------------------------------------
# Succeed state
# ---------------------------------------------------------------------------

def _execute_succeed(state_def, raw_input, ctx=None):
    """Compute a Succeed state's output for JSONata or JSONPath."""
    if _state_query_language(state_def, ctx) == "JSONata":
        return _apply_jsonata_output(state_def, raw_input, ctx, default=raw_input)
    output = _apply_input_path(state_def, raw_input, ctx)
    return _apply_output_path(state_def, output, ctx)


# ---------------------------------------------------------------------------
# Fail state
# ---------------------------------------------------------------------------

def _fail_state_error(state_def, raw_input, ctx=None):
    """The error and cause a Fail state ends with. JSONata states may give
    either as an expression; JSONPath states may select either from the
    input with ErrorPath or CausePath. Both must be strings."""
    return (_fail_state_field(state_def, "Error", "States.Fail", raw_input, ctx),
            _fail_state_field(state_def, "Cause", "", raw_input, ctx))


def _fail_state_field(state_def, field, default, raw_input, ctx):
    if field in state_def and _state_query_language(state_def, ctx) == "JSONata":
        return _jsonata_state_field(state_def, field, "string", raw_input, ctx)
    path = state_def.get(f"{field}Path")
    if path is None:
        return state_def.get(field, default)
    value = (_evaluate_intrinsic(path, raw_input, ctx) if path.startswith("States.")
             else _resolve_path_or_ctx(path, raw_input, ctx))
    if not isinstance(value, str):
        raise _ExecutionError(
            "States.Runtime",
            f"The value referenced by {field}Path must be a string, "
            f"but the value was: {json.dumps(value)}")
    return value


# ---------------------------------------------------------------------------
# Parallel state
# ---------------------------------------------------------------------------

def _with_retry_and_catch(state_def, raw_input, ctx, attempt):
    """Run a Parallel or Map attempt under the state's Retry and Catch fields."""
    state = ctx["State"]
    retry_counts: dict = {}
    while True:
        # Branches share ctx and leave their own State in it; each attempt starts from this state's, counted.
        ctx["State"] = {**state, "RetryCount": sum(retry_counts.values())}
        try:
            return attempt()
        except _ExecutionError as err:
            retrier, retrier_idx = _find_matching_retrier(
                state_def.get("Retry", []), err.error, retry_counts)
            if retrier is not None:
                count = retry_counts.get(retrier_idx, 0)
                interval = retrier.get("IntervalSeconds", 1)
                _scaled_sleep(min(interval * (retrier.get("BackoffRate", 2.0) ** count), 60))
                retry_counts[retrier_idx] = count + 1
                continue
            catcher = _find_matching_catcher(state_def.get("Catch", []), err.error)
            if catcher is None:
                raise
            error_output = {"Error": err.error, "Cause": err.cause}
            output = _apply_catcher(catcher, raw_input, ctx, _state_query_language(state_def, ctx), error_output)
            return output, catcher["Next"]


def _execute_parallel(state_def, raw_input, execution, ctx):
    return _with_retry_and_catch(
        state_def, raw_input, ctx,
        lambda: _run_parallel_branches(state_def, raw_input, execution, ctx))


def _run_parallel_branches(state_def, raw_input, execution, ctx):
    effective = _apply_input_path(state_def, raw_input, ctx)
    effective = _apply_parameters(state_def, effective, ctx)

    branches = state_def.get("Branches", [])
    results = [None] * len(branches)
    errors = [None] * len(branches)

    def run_branch(idx, branch):
        try:
            results[idx] = _run_sub_machine(
                branch.get("States", {}),
                branch.get("StartAt"),
                effective, execution, copy.deepcopy(ctx))
        except Exception as exc:
            errors[idx] = exc

    # Each branch runs in its own thread; propagate the parent's contextvars
    # so scoped store lookups (account ID, region) keep resolving to the
    # current execution's tenant. Take a fresh copy_context() per branch —
    # a single Context cannot be entered by two threads concurrently. See
    # issue #639.
    threads = [
        threading.Thread(
            target=contextvars.copy_context().run,
            args=(run_branch, i, b),
            daemon=True,
        )
        for i, b in enumerate(branches)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for err in errors:
        if err is not None:
            raise err if isinstance(err, _ExecutionError) else _ExecutionError(
                "States.BranchFailed", str(err))

    result = _apply_result_selector(state_def, results)
    output = _apply_result_path(state_def, raw_input, result)
    output = _apply_output_path(state_def, output, ctx)
    _apply_state_assign(state_def, raw_input, ctx, result=results)
    return output, _next_or_end(state_def)


# ---------------------------------------------------------------------------
# Map state
# ---------------------------------------------------------------------------

def _check_inline_map_fields(state_def, state_name, entered_event_id):
    """Fail an Inline Map that has a field that only a Distributed Map supports.

    AWS fails the execution when it enters such a Map, and a Catch or Retry on the Map does not handle the error.
    So the state loops call this right after they write MapStateEntered, with that event's id for the cause text,
    and not through the Map's _with_retry_and_catch.
    """
    processor = state_def.get("Iterator") or state_def.get("ItemProcessor", {})
    if (processor.get("ProcessorConfig") or {}).get("Mode") == "DISTRIBUTED":
        return
    if any(field in state_def for field in ("ItemReader", "ItemBatcher", "ResultWriter")):
        raise _ExecutionError(
            "States.Runtime",
            f"An error occurred while executing the state '{state_name}' (entered at the event id "
            f"#{entered_event_id}). The ItemReader, ItemBatcher and ResultWriter fields are not supported for "
            "INLINE maps")


def _execute_map(state_def, raw_input, execution, ctx):
    return _with_retry_and_catch(
        state_def, raw_input, ctx,
        lambda: _run_map_items(state_def, raw_input, execution, ctx))


def _run_map_items(state_def, raw_input, execution, ctx):
    # No _apply_parameters here: on a Map, Parameters is the deprecated ItemSelector spelling and
    # is applied per item below -- and ItemsPath must resolve against the untransformed input
    effective = _apply_input_path(state_def, raw_input, ctx)
    is_jsonata = _state_query_language(state_def, ctx) == "JSONata"

    if is_jsonata and "Items" in state_def:
        items = _jsonata_state_field(state_def, "Items", "array", raw_input, ctx)
    else:
        items = _resolve_path_or_ctx(state_def.get("ItemsPath", "$"), effective, ctx)
    if not isinstance(items, list):
        items = [items]

    iterator = state_def.get("Iterator") or state_def.get("ItemProcessor", {})
    iter_states = iterator.get("States", {})
    iter_start = iterator.get("StartAt")
    max_conc = state_def.get("MaxConcurrency", 0)
    if is_jsonata and "MaxConcurrency" in state_def:
        max_conc = _jsonata_state_field(state_def, "MaxConcurrency", "number", raw_input, ctx)
    if (iterator.get("ProcessorConfig") or {}).get("Mode") == "DISTRIBUTED":
        return _run_distributed_map(state_def, raw_input, effective, items, int(max_conc), iterator, execution, ctx)

    results = [None] * len(items)
    errors = [None] * len(items)

    def run_item(idx, item):
        try:
            item_ctx = copy.deepcopy(ctx)
            item_ctx["Map"] = {"Item": {"Index": idx, "Value": item}}
            item_params = state_def.get("ItemSelector") or state_def.get("Parameters")
            if not item_params:
                item_input = item
            elif is_jsonata:
                # $states.context.Map.Item.Value provides the item.
                item_input = _apply_jsonata_template(item_params, raw_input, item_ctx)
            else:
                # ItemSelector $ paths resolve against the Map state's effective input,
                # not the individual item. $$.Map.Item.Value provides the item.
                item_input = _resolve_params_obj(item_params, effective, item_ctx)
            results[idx] = _run_sub_machine(
                iter_states, iter_start, item_input, execution, item_ctx)
        except Exception as exc:
            errors[idx] = exc

    workers = max_conc if max_conc > 0 else (len(items) or 1)
    # ThreadPoolExecutor workers do not inherit the submitting thread's
    # contextvars, so wrap each submitted callable with copy_context().run
    # to keep scoped store lookups bound to the current tenant. Take
    # a fresh copy_context() per item — a single Context cannot be entered
    # by two threads concurrently. See issue #639.
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [
            pool.submit(contextvars.copy_context().run, run_item, i, item)
            for i, item in enumerate(items)
        ]
        futures_wait(futs)

    for err in errors:
        if err is not None:
            raise err if isinstance(err, _ExecutionError) else _ExecutionError(
                "States.MapFailed", str(err))

    if is_jsonata:
        output = _apply_jsonata_output(state_def, raw_input, ctx, result=results, default=results)
        _apply_state_assign(state_def, raw_input, ctx, result=results)
        return output, _next_or_end(state_def)

    result = _apply_result_selector(state_def, results)
    output = _apply_result_path(state_def, raw_input, result)
    output = _apply_output_path(state_def, output, ctx)
    _apply_state_assign(state_def, raw_input, ctx, result=results)
    return output, _next_or_end(state_def)


_CSV_DELIMITERS = {"COMMA": ",", "PIPE": "|", "SEMICOLON": ";", "SPACE": " ", "TAB": "\t"}


def _s3_object_text(bucket, key):
    from ministack.services import s3

    status, _headers, body = s3._get_object(bucket, key, {}, {})
    if status != 200:
        raise _ExecutionError("States.ItemReaderFailed", f"The specified key does not exist. (Bucket: {bucket}, Key: {key})")
    return body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else str(body)


def _parse_reader_items(text, config):
    """Items of a JSON, JSONL or CSV dataset, as the Distributed Map reads them."""
    import csv
    import io

    input_type = config.get("InputType", "JSON")
    if input_type == "JSONL":
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    if input_type == "CSV":
        rows = list(csv.reader(io.StringIO(text), delimiter=_CSV_DELIMITERS.get(config.get("CSVDelimiter", "COMMA"), ",")))
        if config.get("CSVHeaderLocation") == "GIVEN":
            headers = list(config.get("CSVHeaders") or [])
        else:
            headers, rows = (rows[0], rows[1:]) if rows else ([], [])
        # Missing fields are empty strings and extra fields are dropped.
        return [{h: (row[i] if i < len(row) else "") for i, h in enumerate(headers)} for row in rows if row]
    data = json.loads(text)
    pointer = config.get("ItemsPointer")
    if pointer:
        for part in pointer.strip("/").split("/"):
            data = data[int(part)] if isinstance(data, list) else data[part]
    return data


def _read_map_items(reader, effective, ctx):
    from ministack.services import s3

    params = _resolve_params_obj(reader.get("Parameters") or reader.get("Arguments") or {}, effective, ctx)
    config = reader.get("ReaderConfig") or {}
    resource = reader.get("Resource", "")
    if resource.endswith("s3:listObjectsV2"):
        bucket = s3._buckets.get(params.get("Bucket"))
        if bucket is None:
            raise _ExecutionError("States.ItemReaderFailed", f"The specified bucket does not exist. (Bucket: {params.get('Bucket')})")
        prefix = params.get("Prefix", "")
        items = []
        for key in sorted(k for k in bucket["objects"] if k.startswith(prefix)):
            obj = bucket["objects"][key]
            if config.get("Transformation") == "LOAD_AND_FLATTEN":
                items.extend(_parse_reader_items(_s3_object_text(params["Bucket"], key), config))
                continue
            items.append({"Etag": obj.get("etag", ""), "Key": key, "LastModified": _epoch_seconds(obj.get("last_modified")),
                          "Size": obj.get("size", 0), "StorageClass": obj.get("storage_class") or "STANDARD"})
    else:
        items = _parse_reader_items(_s3_object_text(params.get("Bucket"), params.get("Key")), config)
    max_items = config.get("MaxItems")
    if config.get("MaxItemsPath"):
        max_items = _resolve_path_or_ctx(config["MaxItemsPath"], effective, ctx)
    return items[:int(max_items)] if max_items else items


def _epoch_seconds(stamp):
    from datetime import datetime

    if isinstance(stamp, (int, float)):
        return int(stamp)
    try:
        return int(datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return 0


def _run_distributed_map(state_def, raw_input, effective, items, max_conc, iterator, execution, ctx):
    """Each item runs as a child workflow execution of a Map Run, which ListMapRuns, DescribeMapRun and
    ListExecutions(mapRunArn) report."""
    if state_def.get("ItemReader"):
        items = _read_map_items(state_def["ItemReader"], effective, ctx)
    if not isinstance(items, list):
        items = [items]
    is_jsonata = _state_query_language(state_def, ctx) == "JSONata"

    parent_sm = execution["stateMachineArn"].split(":")
    sm_name, region, account = parent_sm[6], parent_sm[3], parent_sm[4]
    label = state_def.get("Label") or new_uuid()
    child_sm_arn = f"arn:aws:states:{region}:{account}:stateMachine:{sm_name}/{label}"
    map_run_arn = f"arn:aws:states:{region}:{account}:mapRun:{sm_name}/{label}:{new_uuid()}"
    batcher = state_def.get("ItemBatcher")
    item_selector = state_def.get("ItemSelector") or state_def.get("Parameters")
    if batcher:
        units = _item_batches(batcher, item_selector, items, raw_input, effective, ctx, is_jsonata)
    else:
        units = [(item, 1) for item in items]
    tolerated_pct = float(state_def.get("ToleratedFailurePercentage") or 0)
    tolerated_count = int(state_def.get("ToleratedFailureCount") or 0)
    zero = {k: 0 for k in ("pending", "running", "succeeded", "failed", "timedOut", "aborted", "total", "resultsWritten",
                          "failuresNotRedrivable", "pendingRedrive")}
    run = {
        "mapRunArn": map_run_arn, "executionArn": execution["executionArn"], "status": "RUNNING",
        "startDate": now_iso(), "maxConcurrency": max_conc, "toleratedFailurePercentage": tolerated_pct,
        "toleratedFailureCount": tolerated_count, "itemCounts": dict(zero, total=len(items), pending=len(items)),
        "executionCounts": dict(zero, total=len(units), pending=len(units)), "redriveCount": 0,
        "_stateMachineArn": child_sm_arn,
    }
    _map_runs[map_run_arn] = run
    results = [None] * len(units)
    failures = [None] * len(units)
    lock = threading.Lock()

    def run_child(idx, item, n_items):
        if batcher:
            # The item is a batch. A batched child's context has no Map key, as on AWS.
            child_input, item_ctx = item, copy.deepcopy(ctx)
        else:
            child_input, item_ctx = _select_map_item(item_selector, idx, item, raw_input, effective, ctx, is_jsonata)
        name = new_uuid()
        child = {
            "executionArn": f"arn:aws:states:{region}:{account}:execution:{sm_name}/{label}:{name}",
            "stateMachineArn": child_sm_arn, "name": name, "status": "RUNNING", "startDate": now_iso(),
            "stopDate": None, "input": json.dumps(child_input), "inputDetails": {"included": True}, "output": None,
            "outputDetails": {"included": True}, "mapRunArn": map_run_arn, "events": [],
            "testCase": execution.get("testCase"), "mockAttempts": {},
        }
        _executions[child["executionArn"]] = child
        with lock:
            for counts, n in ((run["itemCounts"], n_items), (run["executionCounts"], 1)):
                counts["pending"] -= n
                counts["running"] += n
        try:
            results[idx] = _run_sub_machine(iterator.get("States", {}), iterator.get("StartAt"),
                                            child_input, child, item_ctx)
            child.update(status="SUCCEEDED", output=json.dumps(results[idx]))
            outcome = "succeeded"
        except Exception as exc:
            err = exc if isinstance(exc, _ExecutionError) else _ExecutionError("States.TaskFailed", str(exc))
            failures[idx] = err
            child.update(status="FAILED", error=err.error, cause=err.cause)
            outcome = "failed"
        child["stopDate"] = now_iso()
        with lock:
            for counts, n in ((run["itemCounts"], n_items), (run["executionCounts"], 1)):
                counts["running"] -= n
                counts[outcome] += n

    workers = max_conc if max_conc > 0 else (min(len(units), 64) or 1)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures_wait([pool.submit(contextvars.copy_context().run, run_child, i, unit, n)
                      for i, (unit, n) in enumerate(units)])

    # A failed batch counts all of its items as failed, as on AWS.
    failed = sum(units[i][1] for i, f in enumerate(failures) if f is not None)
    limits = []
    if "ToleratedFailureCount" in state_def:
        limits.append(failed > tolerated_count)
    if "ToleratedFailurePercentage" in state_def:
        limits.append(failed * 100 > tolerated_pct * len(items))
    # With no threshold set, any failed item fails the Map Run.
    exceeded = bool(failed) and (any(limits) if limits else True)
    run["status"] = "FAILED" if exceeded else "SUCCEEDED"
    run["stopDate"] = now_iso()
    if exceeded:
        raise _ExecutionError("States.ExceedToleratedFailureThreshold",
                              "The specified tolerated failure threshold was exceeded")
    if is_jsonata:
        output = _apply_jsonata_output(state_def, raw_input, ctx, result=results, default=results)
        _apply_state_assign(state_def, raw_input, ctx, result=results)
        return output, _next_or_end(state_def)
    result = _apply_result_selector(state_def, results)
    output = _apply_result_path(state_def, raw_input, result)
    output = _apply_output_path(state_def, output, ctx)
    _apply_state_assign(state_def, raw_input, ctx, result=results)
    return output, _next_or_end(state_def)


def _select_map_item(item_selector, idx, item, raw_input, effective, ctx, is_jsonata):
    """The child input for one Map item, and the context with $$.Map.Item that the ItemSelector reads."""
    item_ctx = copy.deepcopy(ctx)
    item_ctx["Map"] = {"Item": {"Index": idx, "Value": item}}
    if not item_selector:
        return item, item_ctx
    if is_jsonata:
        return _apply_jsonata_template(item_selector, raw_input, item_ctx), item_ctx
    return _resolve_params_obj(item_selector, effective, item_ctx), item_ctx


def _item_batches(batcher, item_selector, items, raw_input, effective, ctx, is_jsonata):
    """The ItemBatcher batches in item order, each as (child input, number of items). A batch ends at
    MaxItemsPerBatch items, or before the compact UTF-8 JSON of the child input passes MaxInputBytesPerBatch."""
    selected = [_select_map_item(item_selector, i, item, raw_input, effective, ctx, is_jsonata)[0]
                for i, item in enumerate(items)]
    max_items = _item_batcher_limit(batcher, "MaxItemsPerBatch", raw_input, effective, ctx, is_jsonata)
    # Without a byte limit a batch still stops at 256 KiB (AWS ItemBatcher doc).
    max_bytes = _item_batcher_limit(batcher, "MaxInputBytesPerBatch", raw_input, effective, ctx, is_jsonata) or 262144
    envelope = {}
    if "BatchInput" in batcher:
        envelope["BatchInput"] = (_apply_jsonata_template(batcher["BatchInput"], raw_input, ctx) if is_jsonata
                                  else _resolve_params_obj(batcher["BatchInput"], effective, ctx))
    base = _json_bytes({**envelope, "Items": []})
    batches, current, size = [], [], base
    for item in selected:
        item_size = _json_bytes(item)
        new_size = size + item_size + (1 if current else 0)
        if current and ((max_items and len(current) == max_items) or (max_bytes and new_size > max_bytes)):
            batches.append(current)
            current, new_size = [], base + item_size
        current.append(item)
        size = new_size
    if current:
        batches.append(current)
    return [({**envelope, "Items": batch}, len(batch)) for batch in batches]


def _item_batcher_limit(batcher, field, raw_input, effective, ctx, is_jsonata):
    """An ItemBatcher limit from a JSONata expression, a <field>Path, or a value. None when it is not set."""
    if is_jsonata and field in batcher:
        return _jsonata_state_field(batcher, field, "number", raw_input, ctx)
    if f"{field}Path" in batcher:
        return _resolve_path_or_ctx(batcher[f"{field}Path"], effective, ctx)
    return batcher.get(field)


def _json_bytes(value):
    return len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


# ---------------------------------------------------------------------------
# Sub-machine runner (Parallel branches / Map iterations)
# ---------------------------------------------------------------------------

def _run_sub_machine(states, start_at, input_data, execution, ctx):
    current_name = start_at
    current_input = copy.deepcopy(input_data)

    # A stopped execution starts no more states in a Map or Parallel branch, as on AWS.
    while current_name and execution["status"] == "RUNNING":
        state_def = states.get(current_name)
        if not state_def:
            raise _ExecutionError(
                "States.Runtime", f"State '{current_name}' not found")

        state_type = state_def.get("Type")
        ctx["State"] = {"Name": current_name, "EnteredTime": now_iso(), "RetryCount": 0}

        entered = _add_event(execution, f"{state_type}StateEntered", {
            "stateEnteredEventDetails": {
                "name": current_name,
                "input": json.dumps(current_input),
            },
        })
        if state_type == "Map":
            _check_inline_map_fields(state_def, current_name, entered["id"])

        if state_type == "Succeed":
            current_input = _execute_succeed(state_def, current_input, ctx)
            _add_event(execution, "SucceedStateExited", {
                "stateExitedEventDetails": {
                    "name": current_name,
                    "output": json.dumps(current_input),
                },
            })
            return current_input
        if state_type == "Fail":
            raise _ExecutionError(*_fail_state_error(state_def, current_input, ctx))

        handler_fn = {
            "Pass": _execute_pass,
            "Task": _execute_task,
            "Choice": _execute_choice,
            "Wait": _execute_wait,
            "Parallel": _execute_parallel,
            "Map": _execute_map,
        }.get(state_type)

        if not handler_fn:
            raise _ExecutionError(
                "States.Runtime", f"Unknown state type: {state_type}")

        if state_type in ("Task", "Parallel", "Map"):
            current_input, next_name = handler_fn(
                state_def, current_input, execution, ctx)
        elif state_type == "Wait":
            current_input, next_name = handler_fn(
                state_def, current_input, ctx, execution=execution)
        else:
            current_input, next_name = handler_fn(
                state_def, current_input, ctx)

        if execution["status"] != "RUNNING":
            break

        _add_event(execution, f"{state_type}StateExited", {
            "stateExitedEventDetails": {
                "name": current_name,
                "output": json.dumps(current_input),
            },
        })
        current_name = next_name

    return current_input


# ===================================================================
# Path / Parameter processing
# ===================================================================

def _apply_input_path(state_def, data, ctx=None):
    ip = state_def.get("InputPath", "$")
    if ip is None:
        return {}
    return _resolve_path_or_ctx(ip, data, ctx)


def _apply_output_path(state_def, data, ctx=None):
    op = state_def.get("OutputPath", "$")
    if op is None:
        return {}
    return _resolve_path_or_ctx(op, data, ctx)


def _apply_parameters(state_def, data, ctx=None):
    params = state_def.get("Parameters")
    if not params:
        return data
    return _resolve_params_obj(params, data, ctx)


def _apply_result_selector(state_def, data):
    sel = state_def.get("ResultSelector")
    if not sel:
        return data
    return _resolve_params_obj(sel, data)


def _apply_result_path(state_def, original, result):
    return _apply_result_path_raw(
        state_def.get("ResultPath", "$"), original, result)


def _apply_result_path_raw(result_path, original, result):
    if result_path is None:
        return copy.deepcopy(original)
    if result_path == "$":
        return result

    output = copy.deepcopy(original) if isinstance(original, dict) else {}
    parts = result_path.lstrip("$.").split(".")
    cur = output
    for p in parts[:-1]:
        if p not in cur or not isinstance(cur.get(p), dict):
            cur[p] = {}
        cur = cur[p]
    cur[parts[-1]] = result
    return output


def _state_query_language(state_def, ctx=None):
    return state_def.get("QueryLanguage") or (ctx or {}).get("QueryLanguage", "JSONPath")


def _apply_jsonata_arguments(state_def, raw_input, ctx=None):
    if "Arguments" not in state_def:
        return raw_input
    return _apply_jsonata_template(
        state_def["Arguments"],
        raw_input,
        ctx,
    )


def _apply_jsonata_output(state_def, raw_input, ctx=None, result=None, error_output=None, default=None):
    if "Output" not in state_def:
        return default
    return _apply_jsonata_template(
        state_def["Output"],
        raw_input,
        ctx,
        result=result,
        error_output=error_output,
    )


def _apply_state_assign(state_def, raw_input, ctx, result=None, error_output=None):
    """Evaluate a state's JSONPath or JSONata `Assign` field and merge results
    into ``ctx['variables']`` so later JSONata expressions can reference them
    as ``$name``. Variables are execution-scoped per AWS.

    Called after the state's output is computed so that `$states.result` in
    Assign expressions sees the state's actual result.
    """
    if ctx is None:
        return
    assign = state_def.get("Assign")
    if not isinstance(assign, dict):
        return
    variables = ctx.setdefault("variables", {})
    if _state_query_language(state_def, ctx) == "JSONata":
        assigned = {
            name: _apply_jsonata_template(template, raw_input, ctx,
                                          result=result, error_output=error_output)
            for name, template in assign.items()
        }
    else:
        data = result if state_def.get("Type") in ("Task", "Pass", "Map", "Parallel") else raw_input
        if error_output is not None:
            data = error_output
        assigned = _resolve_params_obj(assign, data, ctx)
    # All expressions see state-entry values, including assignments to peers.
    variables.update(copy.deepcopy(assigned))


def _apply_jsonata_template(value, raw_input, ctx=None, result=None, error_output=None):
    if isinstance(value, str):
        if value.startswith("{%") and value.endswith("%}"):
            expr = value[2:-2].strip()
            return _evaluate_jsonata(expr, raw_input, ctx, result, error_output)
        return value
    if isinstance(value, dict):
        return {
            key: _apply_jsonata_template(val, raw_input, ctx, result, error_output)
            for key, val in value.items()
        }
    if isinstance(value, list):
        return [
            _apply_jsonata_template(item, raw_input, ctx, result, error_output)
            for item in value
        ]
    return value


def _jsonata_state_field(state_def, field, expected, raw_input, ctx):
    """A state field that may be a JSONata expression, evaluated and held to
    the JSON type AWS requires of it."""
    value = _apply_jsonata_template(state_def[field], raw_input, ctx)
    if _json_type(value) != expected:
        raise _ExecutionError(
            "States.QueryEvaluationError",
            f"The JSONata expression specified for the field '{field}' returned an "
            f"unexpected result type. Expected '{expected}', but was "
            f"'{_json_type(value)}' for value: {json.dumps(value)}")
    return value


def _json_type(value):
    """The JSON type name AWS reports for a JSONata result."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if _is_num(value):
        return "number"
    if isinstance(value, str):
        return "string"
    return "array" if isinstance(value, list) else "object"


def _evaluate_jsonata(expression, raw_input, ctx=None, result=None, error_output=None):
    """Evaluate a Step Functions JSONata expression (the text inside `{% %}`).

    Parsing and evaluation are delegated to the `jsonata` package, a port of
    the reference jsonata-js engine. AWS documents Step Functions as
    implementing the JSONata 2.0.6 specification, with `$eval` the sole
    omission (`$parse` replaces it). On top of the base engine we bind the
    reserved `$states` variable and the workflow-scoped `$name` variables, and
    register the six functions Step Functions adds over base JSONata.

    Every evaluation failure surfaces as `States.QueryEvaluationError`, the one
    error code AWS raises for any JSONata failure (type error, undefined
    result, timeout, stack overflow). The 1-second timeout mirrors the limit
    AWS documents for expression evaluation.
    """
    ctx = ctx or {}
    states = {
        "input": raw_input,
        "result": result,
        "errorOutput": error_output,
        "context": ctx,
    }
    # Bare `$name` references resolve to workflow-scoped variables; `$states`
    # is the reserved variable. The document is left unset (None) so bare paths
    # do not resolve against the state input, which AWS reaches only via
    # `$states.input`.
    if jsonata is None:
        raise _ExecutionError(
            "States.QueryEvaluationError",
            "JSONata support requires the jsonata-python package, which is "
            "not installed in this build")
    # jsonata-python reads a None binding as undefined, so a null variable uses its NULL_VALUE sentinel.
    bindings = {
        name: jsonata.utils.Utils.NULL_VALUE if value is None else value
        for name, value in ctx.get("variables", {}).items()
    }
    bindings["states"] = states
    try:
        expr = jsonata.Jsonata.jsonata(expression, timeout=1000)
        _register_sfn_jsonata_functions(expr)
        value = expr.evaluate(None, bindings)
    except _ExecutionError:
        raise
    except Exception as exc:
        # AWS's cause leads with the JSONata error code (T2010, D3030, ...).
        # The engine keeps it in JException.error and leaves it out of the
        # message, so it is prefixed here; a plain Python exception has none.
        code = getattr(exc, "error", None)
        message = f"{code}: {exc}" if isinstance(code, str) and code else str(exc)
        raise _ExecutionError("States.QueryEvaluationError", message)
    if value is None and not _jsonata_result_defined(expression, bindings):
        # AWS raises on an expression that yields JSONata `undefined` (a missing
        # field or unbound variable): "JSON cannot represent an undefined value
        # expression." An explicit `null` is representable and passes through.
        # The engine returns None for both, so `$exists` tells them apart.
        raise _ExecutionError(
            "States.QueryEvaluationError",
            f"JSONata expression did not return a result: {expression}")
    return value


def _jsonata_result_defined(expression, bindings):
    """True if `expression` yields a value (including an explicit `null`), False
    if it yields JSONata `undefined`. Distinguishes the two so an explicit null
    passes through while an undefined result raises, matching AWS."""
    try:
        probe = jsonata.Jsonata.jsonata(f"$exists(({expression}))", timeout=1000)
        _register_sfn_jsonata_functions(probe)
        return bool(probe.evaluate(None, bindings))
    except Exception:
        # If the probe cannot evaluate, treat the None result as undefined —
        # AWS errors on non-results rather than emitting null.
        return False


# The six functions Step Functions adds on top of base JSONata, documented
# under "JSONata functions provided by Step Functions". They mirror the
# States.* intrinsics available to JSONPath states. Per AWS, functions that
# take integer parameters round any non-integer argument down.
def _register_sfn_jsonata_functions(expr):
    # Two base-engine functions are shadowed because jsonata-python returns a
    # value where AWS (and jsonata-js) fail the evaluation; the shadows refuse
    # exactly there and delegate everywhere else.
    expr.register_lambda("toMillis", _sfn_jsonata_to_millis)
    expr.register_lambda("replace", _sfn_jsonata_replace)
    expr.register_lambda("partition", _sfn_jsonata_partition)
    expr.register_lambda("range", _sfn_jsonata_range)
    expr.register_lambda("hash", _sfn_jsonata_hash)
    expr.register_lambda("random", _sfn_jsonata_random)
    expr.register_lambda("uuid", _sfn_jsonata_uuid)
    expr.register_lambda("parse", _sfn_jsonata_parse)


def _sfn_jsonata_to_millis(timestamp=None, picture=None):
    """`$toMillis` requiring a real ISO 8601 timestamp, as AWS does (D3110).

    jsonata-python's parser also accepts a space-separated form; AWS refuses
    it, so the space form and anything else the parser cannot read answer the
    documented D3110 message."""
    from jsonata import functions as _jsonata_functions
    refusal = ValueError(
        "D3110: The argument of the toMillis function must be an ISO 8601 "
        f'formatted timestamp. Given "{timestamp}"')
    if picture is None and isinstance(timestamp, str) and "T" not in timestamp:
        raise refusal
    try:
        return _jsonata_functions.Functions.datetime_to_millis(timestamp, picture)
    except ValueError:
        raise refusal


def _sfn_jsonata_replace(string=None, pattern=None, replacement=None, limit=None):
    """`$replace` refusing a regex that can match nothing, as AWS does (D1004)."""
    from jsonata import functions as _jsonata_functions
    if hasattr(pattern, "search"):
        m = pattern.search("")
        if m is not None and m.group() == "":
            raise ValueError("D1004: Regular expression matches zero length string")
    return _jsonata_functions.Functions.replace(string, pattern, replacement, limit)


def _sfn_jsonata_partition(array, size):
    """`$partition(array, size)` -> array chunked into sub-arrays of `size`."""
    size = math.floor(size)
    if size <= 0:
        raise ValueError("$partition chunk size must be a positive integer")
    return [array[i:i + size] for i in range(0, len(array), size)]


def _sfn_jsonata_range(start, end, step):
    """`$range(start, end, step)` -> values from `start`, stepped by `step`,
    up to and including `end`. `step` may be negative."""
    start, end, step = math.floor(start), math.floor(end), math.floor(step)
    if step == 0:
        raise ValueError("$range delta must not be zero")
    values = []
    value = start
    if step > 0:
        while value <= end:
            values.append(value)
            value += step
    else:
        while value >= end:
            values.append(value)
            value += step
    return values


def _sfn_jsonata_hash(source, algorithm):
    """`$hash(source, algorithm)` -> hex digest. Algorithm is one of
    MD5, SHA-1, SHA-256, SHA-384, SHA-512."""
    import hashlib
    digest = _HASH_INTRINSIC_ALGORITHMS.get(algorithm)
    if digest is None or not isinstance(source, str):
        raise ValueError(
            "$hash algorithm must be one of MD5, SHA-1, SHA-256, SHA-384, SHA-512")
    return hashlib.new(digest, source.encode("utf-8")).hexdigest()


def _sfn_jsonata_random(seed=None):
    """`$random([seed])` -> float n where 0 <= n < 1. A given seed is
    deterministic."""
    import random
    if seed is None:
        return random.random()
    return random.Random(math.floor(seed)).random()


def _sfn_jsonata_uuid():
    """`$uuid()` -> a v4 UUID string."""
    return new_uuid()


def _sfn_jsonata_parse(text):
    """`$parse(string)` -> the JSON value the string deserializes to."""
    return json.loads(text)


def _truthy(value):
    """JSONata truthiness: null/false/0/empty string/empty array/empty object are falsy.
    For arrays, an array containing only falsy values is itself falsy (JSONata spec)."""
    if value is None or value is False:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value == 0:
        return False
    if isinstance(value, str) and len(value) == 0:
        return False
    if isinstance(value, dict) and len(value) == 0:
        return False
    if isinstance(value, list):
        if len(value) == 0:
            return False
        return any(_truthy(v) for v in value)
    return True


def _parse_jsonpath_tokens(path):
    """Parse the JSONPath subset used by ASL paths."""
    tokens = []
    pos = 1 # Skip the initial "$".

    while pos < len(path):
        if path[pos] == ".":
            pos += 1

            # Ending on "." is invalid.
            if pos >= len(path):
                return None

            # ".*"
            if path[pos] == "*":
                tokens.append(("wildcard", None))
                pos += 1
                continue

            # Bracket notation after "." - next pass will find the bracket.
            if path[pos] == "[":
                continue

            # ".field"
            start = pos
            while pos < len(path) and path[pos] not in ".[":
                pos += 1
            if start == pos:
                return None
            tokens.append(("field", path[start:pos]))
            continue

        # No ".", so must have opening bracket.
        if path[pos] != "[":
            return None
        pos += 1

        # Ending on "[" is invalid.
        if pos >= len(path):
            return None

        # "[*]"
        if path[pos] == "*":
            tokens.append(("wildcard", None))
            pos += 1

        # Array index, eg "[0]"
        elif path[pos].isdigit():
            start = pos
            while pos < len(path) and path[pos].isdigit():
                pos += 1
            tokens.append(("index", int(path[start:pos])))

        # Quoted field name, eg "['field']"
        elif path[pos] in ("'", '"'):
            start = pos
            quote = path[pos]
            pos += 1
            escaped = False
            while pos < len(path):
                if escaped:
                    escaped = False
                elif path[pos] == "\\":
                    escaped = True
                elif path[pos] == quote:
                    break
                pos += 1
            if pos >= len(path):
                return None
            try:
                field = ast.literal_eval(path[start:pos + 1])
            except (SyntaxError, ValueError):
                return None
            if not isinstance(field, str):
                return None
            tokens.append(("field", field))
            pos += 1
        else:
            return None

        # Ensure there's a closing bracket.
        if pos >= len(path) or path[pos] != "]":
            return None
        pos += 1

    return tokens


def _resolve_path(path, data):
    if path == "$" or not path:
        return data
    if not path.startswith("$"):
        return data

    tokens = _parse_jsonpath_tokens(path)
    if tokens is None:
        return None

    projected = any(kind == "wildcard" for kind, _ in tokens)
    values = [data]
    for kind, value in tokens:
        resolved = []
        for current in values:
            if kind == "field":
                if isinstance(current, dict) and value in current:
                    resolved.append(current[value])
            elif kind == "index":
                if isinstance(current, list) and value < len(current):
                    resolved.append(current[value])
                elif isinstance(current, list):
                    resolved.append(None)
            elif isinstance(current, list):
                resolved.extend(current)
            elif isinstance(current, dict):
                resolved.extend(current.values())
        values = resolved

    if projected:
        return values
    return values[0] if values else None


def _parse_intrinsic_args(s, pos):
    """Recursive descent parser for intrinsic function arguments.

    Returns (list_of_args, next_pos) where next_pos is after the closing ')'.
    """
    args = []
    pos = _skip_ws(s, pos)
    if pos < len(s) and s[pos] == ")":
        return args, pos + 1

    while pos < len(s):
        pos = _skip_ws(s, pos)
        if pos >= len(s):
            break

        ch = s[pos]

        if s[pos:].startswith("States."):
            arg, pos = _parse_intrinsic_call(s, pos)
            args.append(arg)
        elif ch == "'":
            # Scan for closing quote, handling \' escapes.
            end = pos + 1
            while end < len(s):
                if s[end] == '\\' and end + 1 < len(s):
                    end += 2
                elif s[end] == "'":
                    break
                else:
                    end += 1
            args.append(("str", s[pos + 1 : end]))
            pos = end + 1
        elif ch == "$":
            end = pos
            while end < len(s) and s[end] not in (",", ")"):
                end += 1
            args.append(("path", s[pos:end].strip()))
            pos = end
        elif ch in "0123456789-":
            end = pos + 1
            while end < len(s) and s[end] not in (",", ")"):
                end += 1
            tok = s[pos:end].strip()
            if "." in tok:
                args.append(("num", float(tok)))
            else:
                args.append(("num", int(tok)))
            pos = end
        elif s[pos : pos + 4] == "true":
            args.append(("bool", True))
            pos += 4
        elif s[pos : pos + 5] == "false":
            args.append(("bool", False))
            pos += 5
        elif s[pos : pos + 4] == "null":
            args.append(("null", None))
            pos += 4
        else:
            pos += 1
            continue

        pos = _skip_ws(s, pos)
        if pos < len(s) and s[pos] == ",":
            pos += 1
        elif pos < len(s) and s[pos] == ")":
            return args, pos + 1

    return args, pos


def _skip_ws(s, pos):
    while pos < len(s) and s[pos] in " \t\n\r":
        pos += 1
    return pos


def _parse_intrinsic_call(s, pos):
    """Parse a States.Xxx(...) call starting at pos. Returns (('call', name, args), next_pos)."""
    paren = s.index("(", pos)
    name = s[pos:paren].strip()
    args, end = _parse_intrinsic_args(s, paren + 1)
    return ("call", name, args), end


def _eval_intrinsic_arg(arg, data, ctx):
    """Evaluate a single parsed argument node."""
    kind = arg[0]
    if kind == "str":
        return arg[1]
    elif kind == "num" or kind == "bool" or kind == "null":
        return arg[1]
    elif kind == "path":
        path = arg[1]
        if path.startswith("$$."):
            return _resolve_ctx_path(path, ctx or {})
        return _resolve_path_or_ctx(path, data, ctx)
    elif kind == "call":
        return _exec_intrinsic(arg, data, ctx)
    return None


# Real AWS caps the base64 intrinsics and States.Hash at 10,000 characters of input
_BASE64_INTRINSIC_MAX = 10_000

# The five States.Hash publishes, mapped to what hashlib calls them.
_HASH_INTRINSIC_ALGORITHMS = {
    "MD5": "md5", "SHA-1": "sha1", "SHA-256": "sha256", "SHA-384": "sha384", "SHA-512": "sha512",
}


def _base64_intrinsic_arg(name, value):
    """Validate single string argument of States.Base64Encode / States.Base64Decode."""
    if not isinstance(value, str) or len(value) > _BASE64_INTRINSIC_MAX:
        raise ValueError(f"Invalid arguments in {name}")
    return value


def _exec_intrinsic(node, data, ctx):
    """Execute a parsed intrinsic call node ('call', name, args)."""
    _, name, raw_args = node
    args = [_eval_intrinsic_arg(a, data, ctx) for a in raw_args]

    if name == "States.StringToJson":
        return json.loads(args[0])
    elif name == "States.JsonToString":
        return json.dumps(args[0], separators=(",", ":"))
    elif name == "States.JsonMerge":
        merged = {}
        merged.update(args[0])
        merged.update(args[1])
        return merged
    elif name == "States.Base64Encode":
        import base64
        text = _base64_intrinsic_arg(name, args[0])
        return base64.b64encode(text.encode("utf-8")).decode("ascii")
    elif name == "States.Base64Decode":
        import base64
        raw = _base64_intrinsic_arg(name, args[0])
        # AWS decodes leniently, so pad rather than reject input that arrives without it.
        return base64.b64decode(raw + "=" * (-len(raw) % 4)).decode("utf-8", errors="replace")
    elif name == "States.Format":
        # AWS States.Format: \' → ', \{ → {, \} → }, \\ → \ in
        # template segments only.  Interpolated values are verbatim.
        template = args[0]
        arg_idx = 1
        out: list[str] = []
        i = 0
        while i < len(template):
            ch = template[i]
            if ch == '\\' and i + 1 < len(template):
                out.append(template[i + 1])
                i += 2
            elif ch == '{' and i + 1 < len(template) and template[i + 1] == '}':
                if arg_idx < len(args):
                    val = args[arg_idx]
                    out.append(str(val) if not isinstance(val, str) else val)
                    arg_idx += 1
                i += 2
            else:
                out.append(ch)
                i += 1
        return "".join(out)
    elif name == "States.Hash":
        import hashlib
        text, algorithm = args[0], args[1]
        digest = _HASH_INTRINSIC_ALGORITHMS.get(algorithm)
        if digest is None or not isinstance(text, str) or len(text) > _BASE64_INTRINSIC_MAX:
            raise ValueError(f"Invalid arguments in {name}")
        return hashlib.new(digest, text.encode("utf-8")).hexdigest()
    elif name == "States.StringSplit":
        # Every character of the second argument is a delimiter in its own right, and a run of them
        # yields no empty members, so splitting an ARN on ":" indexes the same either way.
        text, delimiters = args[0], args[1]
        parts, current = [], []
        for ch in text:
            if ch in delimiters:
                if current:
                    parts.append("".join(current))
                    current = []
            else:
                current.append(ch)
        if current:
            parts.append("".join(current))
        return parts
    elif name == "States.ArrayGetItem":
        return args[0][int(args[1])]
    elif name == "States.Array":
        return list(args)
    elif name == "States.ArrayLength":
        return len(args[0])
    elif name == "States.ArrayContains":
        return args[1] in args[0]
    elif name == "States.ArrayUnique":
        seen = []
        for item in args[0]:
            if item not in seen:
                seen.append(item)
        return seen
    elif name == "States.ArrayPartition":
        arr, chunk = args[0], int(args[1])
        return [arr[i:i + chunk] for i in range(0, len(arr), chunk)]
    elif name == "States.ArrayRange":
        start, end, step = int(args[0]), int(args[1]), int(args[2])
        return list(range(start, end + 1, step))
    elif name == "States.MathRandom":
        import random
        return random.randint(int(args[0]), int(args[1]))
    elif name == "States.MathAdd":
        return int(args[0]) + int(args[1])
    elif name == "States.UUID":
        return new_uuid()

    raise ValueError(f"Unsupported intrinsic function: {name}")


def _evaluate_intrinsic(expression, data, ctx):
    """Parse and evaluate a States.* intrinsic function expression."""
    node, _ = _parse_intrinsic_call(expression, 0)
    return _exec_intrinsic(node, data, ctx)


def _resolve_params_obj(template, data, ctx=None):
    if not isinstance(template, dict):
        return template
    result = {}
    for key, value in template.items():
        if key.endswith(".$"):
            real_key = key[:-2]
            if isinstance(value, str):
                if value.startswith("States."):
                    result[real_key] = _evaluate_intrinsic(value, data, ctx)
                elif value.startswith("$$."):
                    result[real_key] = _resolve_ctx_path(value, ctx or {})
                else:
                    result[real_key] = _resolve_path_or_ctx(value, data, ctx)
            else:
                result[real_key] = value
        elif isinstance(value, dict):
            result[key] = _resolve_params_obj(value, data, ctx)
        elif isinstance(value, list):
            result[key] = [
                _resolve_params_obj(v, data, ctx) if isinstance(v, dict) else v
                for v in value
            ]
        else:
            result[key] = value
    return result


def _resolve_ctx_path(path, ctx):
    if not path.startswith("$$."):
        return None
    return _resolve_path(path[1:], ctx)


# ===================================================================
# Retry / Catch helpers
# ===================================================================

def _error_matches(error_equals, error):
    """Return True when a retrier's or catcher's ErrorEquals list matches this error name.

    States.TaskFailed matches every error name except States.Timeout, as the
    AWS Step Functions error handling guide describes.
    """
    if "States.ALL" in error_equals or error in error_equals:
        return True
    return "States.TaskFailed" in error_equals and error != "States.Timeout"


def _find_matching_retrier(retriers, error, retry_counts):
    """The first retrier matching the error decides; once it has used its MaxAttempts there is no retry."""
    for idx, retrier in enumerate(retriers):
        if _error_matches(retrier.get("ErrorEquals", []), error):
            if retry_counts.get(idx, 0) >= retrier.get("MaxAttempts", 3):
                return None, -1
            return retrier, idx
    return None, -1


def _find_matching_catcher(catchers, error):
    for catcher in catchers:
        if _error_matches(catcher.get("ErrorEquals", []), error):
            return catcher
    return None


def _apply_catcher(catcher, raw_input, ctx, query_language, error_output):
    """Build a caught error's output and apply the catcher's Assign."""
    if query_language == "JSONata" and "Output" in catcher:
        output = _apply_jsonata_output(catcher, raw_input, ctx, error_output=error_output, default=error_output)
    else:
        output = _apply_result_path_raw(catcher.get("ResultPath", "$"), raw_input, error_output)
    if query_language == "JSONata":
        # Catch handlers can also carry `Assign`. `$states.errorOutput`
        # is available here; `$states.result` is not (per AWS).
        _apply_state_assign(catcher, raw_input, ctx, error_output=error_output)
    return output


# ===================================================================
# Misc helpers
# ===================================================================

def _extract_lambda_name(resource):
    func_ref = _extract_lambda_ref(resource)
    if not func_ref:
        return None
    if isinstance(func_ref, str) and func_ref.startswith("arn:"):
        try:
            spec = parse_arn(func_ref)
        except ArnParseError:
            return None
        parts = spec.resource.split(":", 2)
        if len(parts) >= 2 and parts[0] == "function":
            return parts[1]
    if isinstance(func_ref, str) and ":" in func_ref:
        return func_ref.split(":", 1)[0]
    return func_ref


def _extract_lambda_ref(resource):
    if not resource:
        return None
    if ":function:" in resource:
        return _resolve_lambda_function_ref(resource, optimized=False)
    return None


def _resolve_lambda_function_name(value, optimized):
    func_ref = _resolve_lambda_function_ref(value, optimized)
    if not isinstance(func_ref, str):
        return func_ref
    if func_ref.startswith("arn:"):
        try:
            spec = parse_arn(func_ref)
        except ArnParseError:
            return func_ref
        parts = spec.resource.split(":", 2)
        if len(parts) >= 2 and parts[0] == "function":
            return parts[1]
    if ":" in func_ref:
        return func_ref.split(":", 1)[0]
    return func_ref


def _lambda_ref_error(value, optimized, message):
    if optimized:
        raise _ExecutionError(
            "Lambda.ResourceNotFoundException",
            f"Function not found: {value}. {message}",
        )
    raise _ExecutionError(
        "States.Runtime",
        f"Invalid Lambda resource '{value}': {message}",
    )


def _resolve_lambda_function_ref(value, optimized):
    if not value:
        return value
    if not isinstance(value, str):
        return value
    if ":function:" not in value:
        return value

    if not value.startswith("arn:"):
        return value.split(":function:")[-1]

    try:
        spec = parse_arn(value)
    except ArnParseError as exc:
        _lambda_ref_error(value, optimized, str(exc))
    if spec.service != "lambda":
        _lambda_ref_error(value, optimized, f"expected Lambda ARN, got {spec.service!r}")

    parts = spec.resource.split(":", 2)
    if len(parts) < 2 or parts[0] != "function":
        _lambda_ref_error(value, optimized, "expected resource shape function:<name>[:qualifier]")

    if spec.account_id != get_account_id():
        if optimized:
            raise _ExecutionError(
                "Lambda.AWSLambdaException",
                f"User is not authorized to access function {value}",
            )
        raise _ExecutionError(
            "States.Runtime",
            f"The resource '{value}' belongs to a different account. "
            f"Expected '{get_account_id()}', was '{spec.account_id}'.",
        )

    if spec.region != get_region():
        if optimized:
            raise _ExecutionError(
                "Lambda.ResourceNotFoundException",
                f"Functions from '{spec.region}' are not reachable in this region ('{get_region()}')",
            )
        raise _ExecutionError(
            "States.Runtime",
            f"The resource '{value}' belongs to a different region. "
            f"Expected '{get_region()}', was '{spec.region}'.",
        )

    return value


def _next_or_end(state_def):
    if state_def.get("End"):
        return None
    return state_def.get("Next")


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _is_timestamp(v):
    if not isinstance(v, str):
        return False
    try:
        datetime.fromisoformat(v.replace("Z", "+00:00"))
        return True
    except (ValueError, TypeError):
        return False


def _parse_ts(v):
    if isinstance(v, str):
        try:
            return datetime.fromisoformat(v.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            pass
    return None


# ===================================================================
# Service integrations (Task state dispatch)
# ===================================================================


def _invoke_nested_start_execution(resource, input_data):
    """Start a nested Step Functions execution without waiting for completion."""
    request = _nested_start_execution_request(input_data)
    status, _, body = _start_execution(request)
    payload = json.loads(body) if body else {}

    if status >= 400:
        raise _ExecutionError(
            payload.get("__type", "States.Runtime"),
            payload.get("message", "Nested execution failed to start"),
        )

    return {
        "ExecutionArn": payload.get("executionArn"),
        "StartDate": payload.get("startDate"),
    }


def _invoke_nested_start_execution_sync(resource, input_data):
    """Run a nested Step Functions execution and wait for the child result."""
    request = _nested_start_execution_request(input_data)
    status, _, body = _start_sync_execution(request)
    payload = json.loads(body) if body else {}

    if status >= 400:
        raise _ExecutionError(
            payload.get("__type", "States.Runtime"),
            payload.get("message", "Nested execution failed to start"),
        )

    if payload.get("status") != "SUCCEEDED":
        # The response has no error or cause for a stopped child, so read its record.
        child = _executions.get(payload.get("executionArn")) or payload
        raise _ExecutionError(*_nested_execution_failure(child))

    output_value = payload.get("output") or "{}"
    if resource.endswith(".sync:2") and isinstance(output_value, str):
        try:
            output_value = json.loads(output_value)
        except json.JSONDecodeError:
            pass

    return {
        "ExecutionArn": payload.get("executionArn"),
        "Input": payload.get("input", "{}"),
        "InputDetails": payload.get("inputDetails", {"included": True}),
        "Name": payload.get("name"),
        "Output": output_value,
        "OutputDetails": payload.get("outputDetails", {"included": True}),
        "StartDate": payload.get("startDate"),
        "StateMachineArn": payload.get("stateMachineArn"),
        "Status": payload.get("status"),
        "StopDate": payload.get("stopDate"),
    }


def _nested_start_execution_request(input_data):
    state_machine_arn = input_data.get("StateMachineArn") or input_data.get("stateMachineArn")
    if not state_machine_arn:
        raise _ExecutionError("ValidationException", "StateMachineArn is required")

    nested_input = input_data.get("Input", input_data.get("input", {}))
    if isinstance(nested_input, str):
        input_str = nested_input
    else:
        input_str = json.dumps(nested_input)

    request = {
        "stateMachineArn": state_machine_arn,
        "input": input_str,
    }
    name = input_data.get("Name") or input_data.get("name")
    if name:
        request["name"] = name
    return request


def _nested_execution_failure(child):
    """Return the error and cause that a .sync parent Task fails with when its child doesn't succeed.

    AWS always uses States.TaskFailed. The cause is the child's DescribeExecution
    response as compact JSON with sorted keys.
    """
    describe = {
        "ExecutionArn": child.get("executionArn"),
        "Input": child.get("input", "{}"),
        "InputDetails": {"Included": True},
        "Name": child.get("name"),
        "RedriveCount": 0,
        # AWS reported REDRIVABLE for a FAILED, TIMED_OUT and ABORTED child.
        "RedriveStatus": "REDRIVABLE",
        "StartDate": _iso_to_epoch_ms(child.get("startDate")),
        "StateMachineArn": child.get("stateMachineArn"),
        "Status": child.get("status"),
        "StopDate": _iso_to_epoch_ms(child.get("stopDate")),
    }
    # AWS leaves out both keys for a timed-out child, which has no error or cause.
    if child.get("error"):
        describe["Error"] = child["error"]
    if child.get("cause"):
        describe["Cause"] = child["cause"]
    return "States.TaskFailed", json.dumps(describe, separators=(",", ":"), sort_keys=True)


def _invoke_sqs_send_message(resource, input_data):
    """arn:aws:states:::sqs:sendMessage"""
    try:
        from ministack.services import sqs
    except ImportError:
        logger.warning("sqs module unavailable; returning passthrough")
        return input_data
    try:
        url = input_data.get("QueueUrl", "")
        payload = dict(input_data)
        body = payload.get("MessageBody")
        if isinstance(body, (dict, list)):
            # SFN serialises an object MessageBody to JSON text before calling
            # SQS (which requires a string body).
            payload["MessageBody"] = json.dumps(body)
        result = sqs._act_send_message(payload, url)
        return result
    except sqs._KmsErr as e:
        raise _ExecutionError(
            f"SQS.{e.code}Exception",
            f"{e.message} (Service: AmazonSQS; Status Code: 400; Error Code: "
            f"{sqs._QUERY_COMPAT_CODES.get(e.code, e.code)}; Request ID: {new_uuid()}; Proxy: null)")
    except sqs._Err as e:
        raise _ExecutionError(f"SQS.{e.code}", e.message)


def _invoke_sns_publish(resource, input_data):
    """arn:aws:states:::sns:publish"""
    try:
        from ministack.services import sns
    except ImportError:
        logger.warning("sns module unavailable; returning passthrough")
        return input_data
    status, _, body = sns._publish(input_data)
    if status >= 400:
        raise _ExecutionError(
            "SNS.PublishFailed",
            body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body),
        )
    decoded = body.decode() if isinstance(body, bytes) else body
    m = re.search(r"<MessageId>(.+?)</MessageId>", decoded)
    msg_id = m.group(1) if m else new_uuid()
    return {"MessageId": msg_id}


def _invoke_dynamodb(op_name, input_data):
    """arn:aws:states:::dynamodb:{putItem,getItem,deleteItem,updateItem}"""
    try:
        from ministack.services import dynamodb
    except ImportError:
        logger.warning("dynamodb module unavailable; returning passthrough")
        return input_data
    fn_map = {
        "putItem": dynamodb._put_item,
        "getItem": dynamodb._get_item,
        "deleteItem": dynamodb._delete_item,
        "updateItem": dynamodb._update_item,
    }
    fn = fn_map.get(op_name)
    if not fn:
        raise _ExecutionError(
            "States.Runtime", f"Unsupported DynamoDB operation: {op_name}"
        )
    status, _, body = fn(input_data)
    result = json.loads(body) if body else {}
    if status >= 400:
        # Optimized integrations use DynamoDB.*, unlike the SDK's DynamoDb.*.
        # The service wire error may be bare, already prefixed, or #-qualified.
        error_name = result.get("__type", "AmazonDynamoDBException").rsplit("#", 1)[-1].rsplit(".", 1)[-1]
        error_type = f"DynamoDB.{error_name}"
        raise _ExecutionError(error_type, result.get("message", ""))
    return result


def _invoke_ecs_run_task(resource, input_data):
    """arn:aws:states:::ecs:runTask[.sync]"""
    try:
        from ministack.services import ecs
    except ImportError:
        logger.warning("ecs module unavailable; returning passthrough")
        return input_data
    ecs_data = _pascal_to_camel(input_data)
    status, _, body = ecs._run_task(ecs_data)
    result = json.loads(body) if body else {}
    if status >= 400:
        raise _ExecutionError("ECS.RunTaskFailed", result.get("message", str(result)))

    is_sync = resource.rstrip("/").endswith(".sync")
    if is_sync and result.get("tasks"):
        task_arns = [t["taskArn"] for t in result["tasks"]]
        cluster = ecs_data.get("cluster", "default")
        task = _poll_ecs_tasks(cluster, task_arns)["tasks"][0]
        # As on AWS, the state's result (or its failure's cause) is the stopped task itself.
        document = _ecs_task_document(task)
        if _ecs_task_failed(cluster, task):
            raise _ExecutionError("States.TaskFailed", json.dumps(document))
        return document

    return result


def _ecs_task_failed(cluster, task):
    """Whether a stopped task failed: an essential container exited non-zero, or none exited (it never started)."""
    from ministack.services import ecs

    stored = ecs._resolve_task(task.get("taskArn", ""), ecs._resolve_cluster_name(cluster) or cluster) or {}
    essentials = stored.get("_container_essentials") or []
    exits = [c.get("exitCode") for i, c in enumerate(task.get("containers", []))
             if (essentials[i] if i < len(essentials) else True)]
    return not any(code is not None for code in exits) or any(code not in (None, 0) for code in exits)


def _ecs_task_document(task):
    """An ECS task as the optimized integration reports it: PascalCase keys, epoch-millisecond timestamps."""
    from ministack.services import ecs

    def millis(value):
        if isinstance(value, str):
            return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)
        return int(value * 1000) if isinstance(value, (int, float)) else value

    def convert(value):
        if isinstance(value, list):
            return [convert(v) for v in value]
        if not isinstance(value, dict):
            return value
        return {(k[:1].upper() + k[1:]): (millis(v) if k in ecs._ECS_TIMESTAMP_FIELDS else convert(v))
                for k, v in value.items()}

    return convert(task)


def _poll_ecs_tasks(cluster, task_arns):
    """Poll DescribeTasks until all tasks are STOPPED (max 10 min).

    Returns the full DescribeTasks result including exit codes — the state
    machine definition decides how to handle success/failure via Choice or Catch.
    """
    from ministack.services import ecs

    for _ in range(600):
        _scaled_sleep(1)
        status, _, body = ecs._describe_tasks({"cluster": cluster, "tasks": task_arns})
        result = json.loads(body) if body else {}
        tasks = result.get("tasks", [])
        if tasks and all(t.get("lastStatus") == "STOPPED" for t in tasks):
            return result
    raise _ExecutionError("States.Timeout", "ECS tasks did not complete in time")


def _invoke_glue_start_job_run(resource, input_data):
    """arn:aws:states:::glue:startJobRun[.sync]"""
    result = _dispatch_aws_sdk_json(_AWS_SDK_SERVICE_MAP["glue"], "glue", "startJobRun", input_data)
    if resource.rstrip("/").endswith(".sync"):
        return _poll_glue_job_run(input_data["JobName"], result["JobRunId"])
    # Step Functions adds the request's JobName to the StartJobRun response.
    return {"JobName": input_data["JobName"], **result}


def _poll_glue_job_run(job_name, run_id):
    """Poll GetJobRun until the run ends. A run that does not succeed fails the task."""
    while True:
        # Not scaled: SFN_WAIT_SCALE=0 would turn the poll into a busy loop.
        time.sleep(1)
        job_run = _dispatch_aws_sdk_json(
            _AWS_SDK_SERVICE_MAP["glue"], "glue", "getJobRun", {"JobName": job_name, "RunId": run_id})["JobRun"]
        # The optimized integration gives timestamps as epoch milliseconds, not the aws-sdk ISO strings.
        for field in ("StartedOn", "LastModifiedOn", "CompletedOn"):
            if field in job_run:
                job_run[field] = int(datetime.fromisoformat(job_run[field].replace("Z", "+00:00")).timestamp() * 1000)
        if job_run["JobRunState"] == "SUCCEEDED":
            return job_run
        if job_run["JobRunState"] in ("FAILED", "ERROR", "TIMEOUT", "STOPPED"):
            raise _ExecutionError("States.TaskFailed", json.dumps(job_run))


def _pascal_to_camel(d):
    """Recursively convert PascalCase keys to camelCase for ECS internals."""
    if isinstance(d, list):
        return [_pascal_to_camel(v) for v in d]
    if not isinstance(d, dict):
        return d
    out = {}
    for k, v in d.items():
        new_key = k[0].lower() + k[1:] if k else k
        out[new_key] = _pascal_to_camel(v)
    return out


# ---------------------------------------------------------------------------
# Generic aws-sdk:* task dispatcher
# ---------------------------------------------------------------------------

# Map aws-sdk service names to MiniStack internal routing info.
# service_key overrides the key used in app.SERVICE_HANDLERS when it differs
# from the sdk service name.
_AWS_SDK_SERVICE_MAP = {
    # JSON-protocol services: use X-Amz-Target header
    "dynamodb": {"target_prefix": "DynamoDB_20120810", "protocol": "json"},
    "secretsmanager": {"target_prefix": "secretsmanager", "protocol": "json"},
    "sfn": {
        "target_prefix": "AWSStepFunctions",
        "protocol": "json",
        "service_key": "states",
        "param_case": "lower-camel",
    },
    "logs": {"target_prefix": "Logs_20140328", "protocol": "json"},
    "cloudwatchlogs": {"target_prefix": "Logs_20140328", "protocol": "json",
                       "param_case": "lower-camel", "service_key": "logs"},
    "ssm": {"target_prefix": "AmazonSSM", "protocol": "json"},
    "eventbridge": {"target_prefix": "AWSEvents", "protocol": "json", "service_key": "events"},
    "kinesis": {"target_prefix": "Kinesis_20131202", "protocol": "json"},
    "glue": {"target_prefix": "AWSGlue", "protocol": "json"},
    "athena": {"target_prefix": "AmazonAthena", "protocol": "json"},
    "ecs": {"target_prefix": "AmazonEC2ContainerServiceV20141113", "protocol": "json"},
    "ecr": {"target_prefix": "AmazonEC2ContainerRegistry_V20150921", "protocol": "json"},
    "kms": {"target_prefix": "TrentService", "protocol": "json"},
    "applicationautoscaling": {"target_prefix": "AnyScaleFrontendService", "protocol": "json",
                               "service_key": "application-autoscaling"},
    # Query-protocol services
    "sqs": {"protocol": "query"},
    "sns": {"protocol": "query"},
    "rds": {"protocol": "query"},
    "elasticache": {"protocol": "query"},
    "ec2": {"protocol": "query"},
    "iam": {"protocol": "query"},
    "sts": {"protocol": "query"},
    "cloudwatch": {"protocol": "query", "service_key": "monitoring"},
    # REST-JSON services: path-based routing with JSON body
    "rdsdata": {"protocol": "rest-json", "service_key": "rds-data"},
    # REST-XML services: per-op path templates, header/querystring routing, XML responses
    "s3": {"protocol": "rest-xml", "service_key": "s3"},
    "route53": {"protocol": "rest-xml", "service_key": "route53"},
    "lambda": {"protocol": "rest"},
    "scheduler": {"protocol": "rest"},
    "opensearch": {"protocol": "rest"},
}

# Map lowercase service names used in aws-sdk ARNs to the PascalCase prefix
# that real AWS Step Functions uses when surfacing SDK errors (e.g.,
# "SecretsManager.ResourceExistsException").
_AWS_SDK_ERROR_PREFIX = {
    "secretsmanager": "SecretsManager",
    "dynamodb": "DynamoDb",
    "sfn": "Sfn",
    "logs": "CloudWatchLogs",
    "cloudwatchlogs": "CloudWatchLogs",
    "ssm": "Ssm",
    "eventbridge": "EventBridge",
    "kinesis": "Kinesis",
    "glue": "Glue",
    "athena": "Athena",
    "ecs": "Ecs",
    "ecr": "Ecr",
    "kms": "Kms",
    "applicationautoscaling": "ApplicationAutoScaling",
    "sqs": "Sqs",
    "sns": "Sns",
    "rds": "Rds",
    "elasticache": "ElastiCache",
    "ec2": "Ec2",
    "iam": "Iam",
    "sts": "Sts",
    "cloudwatch": "CloudWatch",
    "rdsdata": "RdsData",
    "s3": "S3",
    "lambda": "Lambda",
    "scheduler": "Scheduler",
    "opensearch": "OpenSearch",
}

_AWS_SDK_ERROR_CODE_OVERRIDES = {
    "rds": {
        "GlobalClusterNotFoundFault": "GlobalClusterNotFoundException",
        "DBClusterNotFoundFault": "DbClusterNotFoundException",
        "GlobalClusterAlreadyExistsFault": "GlobalClusterAlreadyExistsException",
        "InvalidGlobalClusterStateFault": "InvalidGlobalClusterStateException",
        "InvalidDBClusterStateFault": "InvalidDbClusterStateException",
        "InvalidParameterCombination": "RdsException",
        "InvalidParameterValue": "RdsException",
    },
}


def _prefix_sdk_error(service_name: str, error_code: str) -> str:
    """Prefix an SDK error code with the service name, matching real AWS SFN behavior.

    E.g., ("secretsmanager", "ResourceExistsException") -> "SecretsManager.ResourceExistsException"
    States.* errors and already service-prefixed errors are returned as-is.
    Non-EC2 dotted legacy codes are preserved for backwards compatibility.
    """
    if error_code.startswith("States."):
        return error_code
    error_code = _AWS_SDK_ERROR_CODE_OVERRIDES.get(service_name, {}).get(error_code, error_code)
    prefix = _AWS_SDK_ERROR_PREFIX.get(service_name, service_name.capitalize())
    if error_code.startswith(f"{prefix}."):
        return error_code
    if "." in error_code and service_name != "ec2":
        return error_code
    return f"{prefix}.{error_code}"

# Static action→path maps for REST-JSON services.
# Avoids a botocore runtime dependency for path resolution.
_REST_JSON_ACTION_PATHS = {
    "rds-data": {
        "ExecuteStatement": "/Execute",
        "BatchExecuteStatement": "/BatchExecute",
        "BeginTransaction": "/BeginTransaction",
        "CommitTransaction": "/CommitTransaction",
        "RollbackTransaction": "/RollbackTransaction",
    },
}


def _dispatch_aws_sdk_json(service_info, service_name, action, input_data):
    """Dispatch an aws-sdk integration call to a JSON-protocol MiniStack service."""
    from ministack import app

    target_prefix = service_info["target_prefix"]
    # SFN ARNs use camelCase (e.g. getRandomPassword) but service handlers
    # expect PascalCase (GetRandomPassword).
    pascal_action = action[0].upper() + action[1:] if action else action
    target = f"{target_prefix}.{pascal_action}"
    service_key = service_info.get("service_key", service_name)

    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    wire_data = _sdk_json_params(service_info, service_key, pascal_action, input_data)
    # Secrets Manager's SFN SDK integration takes literal UTF-8 text for
    # SecretBinary; its HTTP API takes base64. Translate only at this boundary,
    # without changing the state input or guessing whether the text is base64.
    if (service_name == "secretsmanager"
            and pascal_action in {"CreateSecret", "PutSecretValue"}
            and isinstance(wire_data, dict)
            and isinstance(wire_data.get("SecretBinary"), str)):
        wire_data = dict(wire_data)
        wire_data["SecretBinary"] = base64.b64encode(wire_data["SecretBinary"].encode("utf-8")).decode("ascii")
    body = json.dumps(wire_data)
    headers = {
        "x-amz-target": target,
        "content-type": "application/x-amz-json-1.0",
        "host": f"{service_key}.{get_region()}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential=test/20260101/{get_region()}/{service_key}/aws4_request"
        ),
    }

    # Service handlers are async def and may now genuinely await (services that
    # drive Docker run that work off the event loop), so they cannot be driven
    # by hand with ``coro.send(None)``: the first step would execute with no
    # running loop and raise "no running event loop". Schedule on the loop that
    # is actually serving and wait here. This runs on a Step Functions execution
    # thread, never on the loop itself, so the wait cannot deadlock.
    status, resp_headers, resp_body = app.call_service_handler_sync(
        handler, "POST", "/", headers, body, {})

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else resp_body
    result = json.loads(decoded) if decoded else {}

    if status >= 400:
        error_type = result.get("__type", result.get("Error", {}).get("Code", "ServiceException"))
        error_msg = result.get("message", result.get("Message", str(result)))
        raise _ExecutionError(_prefix_sdk_error(service_name, error_type), error_msg)

    if (service_name == "secretsmanager" and pascal_action == "GetSecretValue"
            and isinstance(result, dict) and "SecretBinary" in result):
        result["SecretBinary"] = base64.b64decode(result["SecretBinary"]).decode("utf-8", errors="replace")

    return _sdk_json_result(service_key, pascal_action, result)


# The AWS SDK for Java v2 renames a member it cannot use as named, and Step
# Functions returns that name: DynamoDB's NULL attribute value is Nul.
_SDK_MEMBER_NAME_OVERRIDES = {("AttributeValue", "NULL"): "Nul"}


def _sdk_json_result(service_key, action, result):
    """A JSON-protocol aws-sdk result shaped by the operation's output model, as Step Functions returns it."""
    model = _service_model(service_key)
    shape = (model.operation_model(action).output_shape
             if model is not None and action in model.operation_names else None)
    if shape is None:
        if isinstance(result, dict):
            return {_api_name_to_sfn_key(k): v for k, v in result.items()}
        return result
    return _sdk_json_value(result, shape)


def _sdk_json_value(value, shape):
    if shape.type_name == "structure" and isinstance(value, dict):
        return {
            _SDK_MEMBER_NAME_OVERRIDES.get((shape.name, key), _api_name_to_sfn_key(key)):
                _sdk_json_value(item, shape.members[key]) if key in shape.members else item
            for key, item in value.items() if item is not None
        }
    if shape.type_name == "list" and isinstance(value, list):
        return [_sdk_json_value(item, shape.member) for item in value]
    if shape.type_name == "map" and isinstance(value, dict):
        return {key: _sdk_json_value(item, shape.value) for key, item in value.items()}
    if shape.type_name == "timestamp" and _is_num(value):
        moment = datetime.fromtimestamp(value, timezone.utc)
        return moment.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return value


_SDK_PARAM_NAME_OVERRIDES = {(shape, sdk): wire for (shape, wire), sdk in _SDK_MEMBER_NAME_OVERRIDES.items()}


def _sdk_json_params(service_info, service_key, action, input_data):
    """aws-sdk Parameters on the wire, renamed by the operation's input model; map keys are data."""
    model = _service_model(service_key)
    shape = (model.operation_model(action).input_shape
             if model is not None and action in model.operation_names else None)
    if shape is None:
        if service_info.get("param_case") == "lower-camel":
            return _convert_keys_to_camel(input_data or {})
        return input_data
    return _sdk_json_param_value(input_data or {}, shape)


def _sdk_json_param_value(value, shape):
    if shape.type_name == "structure" and isinstance(value, dict) and not getattr(shape, "is_document_type", False):
        by_sdk_name = {_api_name_to_sfn_key(name): name for name in shape.members}
        renamed = {}
        for key, item in value.items():
            name = (key if key in shape.members
                    else _SDK_PARAM_NAME_OVERRIDES.get((shape.name, key)) or by_sdk_name.get(key, key))
            member = shape.members.get(name)
            renamed[name] = _sdk_json_param_value(item, member) if member is not None else item
        return renamed
    if shape.type_name == "list" and isinstance(value, list):
        return [_sdk_json_param_value(item, shape.member) for item in value]
    if shape.type_name == "map" and isinstance(value, dict):
        return {key: _sdk_json_param_value(item, shape.value) for key, item in value.items()}
    return value


def _flatten_query_params(data, prefix=""):
    """Flatten a JSON dict into AWS query-protocol form params.

    Handles nested dicts, lists (Member.N convention), and scalar values.
    """
    params = {}
    if not isinstance(data, dict):
        return params
    for key, value in data.items():
        full_key = f"{prefix}{key}" if not prefix else f"{prefix}.{key}"
        if isinstance(value, dict):
            params.update(_flatten_query_params(value, full_key))
        elif isinstance(value, list):
            for i, item in enumerate(value, 1):
                member_key = f"{full_key}.member.{i}"
                if isinstance(item, dict):
                    params.update(_flatten_query_params(item, member_key))
                else:
                    params[member_key] = str(item)
        elif isinstance(value, bool):
            params[full_key] = "true" if value else "false"
        else:
            params[full_key] = str(value)
    return params


# Wire names EC2 numbers list parameters under. Mostly the singular of the SDK
# member name (VolumeIds -> VolumeId.N), but sometimes the plural
# (IpPermissions.N) and sometimes a different word (Resources -> ResourceId.N).
# A wrong name is dropped silently — the call still succeeds and the parameter
# never applies — so the exceptions are listed rather than guessed. Generated
# from the botocore EC2 model (queryName, else capitalized locationName) for the
# actions ec2.py serves; see check_sfn_ec2_list_params.py.
_EC2_QUERY_LIST_NAMES = {
    "ExecutableUsers": "ExecutableBy",
    "Groups": "SecurityGroupId",
    "IpPermissions": "IpPermissions",
    "IpRanges": "IpRanges",
    "Ipv6Ranges": "Ipv6Ranges",
    "LaunchTemplateConfigs": "LaunchTemplateConfigs",
    "Overrides": "Overrides",
    "OwnerIds": "Owner",
    "Resources": "ResourceId",
    "RestorableByUserIds": "RestorableBy",
    "AddTransitGatewayCidrBlocks": "AddTransitGatewayCidrBlocks",
    "RemoveTransitGatewayCidrBlocks": "RemoveTransitGatewayCidrBlocks",
    "TransitGatewayAttachmentIds": "TransitGatewayAttachmentIds",
    "TransitGatewayCidrBlocks": "TransitGatewayCidrBlocks",
    "TransitGatewayIds": "TransitGatewayIds",
    "TransitGatewayRouteTableIds": "TransitGatewayRouteTableIds",
    "TunnelOptions": "TunnelOptions",
    "UserIdGroupPairs": "Groups",
    "Versions": "LaunchTemplateVersion",
}

# Names spelled both ways across those actions, so they cannot go above. The
# enclosing list settles most — PrefixListIds is plural inside an IpPermission
# and singular in DescribePrefixLists — the rest are top-level, where only the
# action can.
_EC2_QUERY_LIST_NAMES_BY_PARENT = {
    ("IpPermissions", "PrefixListIds"): "PrefixListIds",
    ("NetworkInterfaces", "Ipv6Addresses"): "Ipv6Addresses",
    ("NetworkInterfaces", "PrivateIpAddresses"): "PrivateIpAddresses",
}

_EC2_QUERY_LIST_NAMES_BY_ACTION = {
    ("CreateNetworkInterface", "Ipv6Addresses"): "Ipv6Addresses",
    ("CreateNetworkInterface", "PrivateIpAddresses"): "PrivateIpAddresses",
    ("CreateTransitGatewayRouteTable", "TagSpecifications"): "TagSpecifications",
    ("CreateTransitGatewayVpcAttachment", "SubnetIds"): "SubnetIds",
    ("CreateTransitGatewayVpcAttachment", "TagSpecifications"): "TagSpecifications",
    ("ModifyTransitGatewayVpcAttachment", "AddSubnetIds"): "AddSubnetIds",
    ("ModifyTransitGatewayVpcAttachment", "RemoveSubnetIds"): "RemoveSubnetIds",
    ("DescribeVpcClassicLinkDnsSupport", "VpcIds"): "VpcIds",
    ("ModifySnapshotAttribute", "GroupNames"): "UserGroup",
}


def _ec2_query_list_name(key, action=None, parent=""):
    """Wire name EC2 numbers a list parameter under: VolumeIds -> VolumeId.N."""
    # Most specific context first: enclosing list, then action, then the names
    # that are the same everywhere.
    if (parent, key) in _EC2_QUERY_LIST_NAMES_BY_PARENT:
        return _EC2_QUERY_LIST_NAMES_BY_PARENT[(parent, key)]
    if (action, key) in _EC2_QUERY_LIST_NAMES_BY_ACTION:
        return _EC2_QUERY_LIST_NAMES_BY_ACTION[(action, key)]
    if key in _EC2_QUERY_LIST_NAMES:
        return _EC2_QUERY_LIST_NAMES[key]
    # Everything else is the singular of an English plural: Entries -> Entry,
    # Ipv4Prefixes -> Ipv4Prefix, VolumeIds -> VolumeId.
    if len(key) < 2 or not key.endswith("s") or key.endswith("ss"):
        return key
    if key.endswith("ies") and len(key) > 3:
        return key[:-3] + "y"
    if key.endswith(("ses", "xes", "zes", "ches", "shes")):
        return key[:-2]
    return key[:-1]


def _flatten_ec2_query_params(data, prefix="", action=None, parent=""):
    """Flatten EC2 query params using EC2's numbered-list convention.

    Most query services in MiniStack use ``member.N`` in the Step Functions
    adapter. EC2's Query API expects bare numbered lists for the shapes used
    here (e.g. ``Filter.1.Value.1`` and ``GroupId.1``). ``action`` and
    ``parent`` — the list this one is nested in — select the names EC2 spells
    differently depending on where they appear.
    """
    params = {}
    if not isinstance(data, dict):
        return params
    for key, value in data.items():
        full_key = f"{prefix}{key}" if not prefix else f"{prefix}.{key}"
        if isinstance(value, dict):
            # A struct member does not rename its children; the enclosing list does.
            params.update(_flatten_ec2_query_params(value, full_key, action, parent))
        elif isinstance(value, list):
            list_key = _ec2_query_list_name(key, action, parent)
            full_list_key = f"{prefix}{list_key}" if not prefix else f"{prefix}.{list_key}"
            for i, item in enumerate(value, 1):
                item_key = f"{full_list_key}.{i}"
                if isinstance(item, dict):
                    params.update(_flatten_ec2_query_params(item, item_key, action, key))
                else:
                    params[item_key] = str(item)
        elif isinstance(value, bool):
            params[full_key] = "true" if value else "false"
        else:
            params[full_key] = str(value)
    return params


# Fields in AWS XML responses that should be coerced to native types in JSON.
# Only fields that Step Functions consumers rely on being non-string.
_XML_NUMERIC_FIELDS = frozenset({
    "Port", "BackupRetentionPeriod", "AllocatedStorage", "Iops",
    "MonitoringInterval", "PromotionTier", "DbInstancePort",
    "MaxAllocatedStorage", "StorageThroughput",
})
# Known AWS query-protocol list wrappers.  These remain lists for empty,
# singleton, and multi-item responses, including irregular wrapper/item names.
_XML_LIST_WRAPPER_TAGS = frozenset({
    "Parameters", "DBClusterMembers", "VpcSecurityGroups",
    "AvailabilityZones", "Subnets", "ReadReplicaDBInstanceIdentifiers",
    "ReadReplicaDBClusterIdentifiers", "DBSecurityGroups",
    "OptionGroupMemberships", "OptionGroupsList", "StatusInfos", "DomainMemberships",
    "AssociatedRoles", "TagList", "ProcessorFeatures",
    "EnabledCloudwatchLogsExports", "GlobalClusterMembers", "GlobalClusters",
    "DBParameterGroups", "DBInstances", "DBClusters", "Readers",
    "SupportedNetworkTypes",
    "Roles", "Users", "Groups", "Policies", "AttachedPolicies", "PolicyNames",
    "InstanceProfiles", "ServerCertificateMetadataList", "AccessKeyMetadata",
    "Metrics", "Dimensions", "MetricAlarms", "CompositeAlarms",
    "MetricDataResults", "Datapoints", "QueueUrls",
})
_XML_BOOLEAN_FIELDS = frozenset({
    "MultiAZ", "Multiaz", "StorageEncrypted", "DeletionProtection",
    "PubliclyAccessible", "AutoMinorVersionUpgrade",
    "CopyTagsToSnapshot", "IamDatabaseAuthenticationEnabled",
    "PerformanceInsightsEnabled", "HttpEndpointEnabled",
    "CrossAccountClone", "CustomerOwnedIpEnabled",
    "IsStorageConfigUpgradeAvailable", "IsWriter", "IsDataLossAllowed",
    "IsTruncated",
})


def _xml_element_to_dict(element):
    """Convert an XML element tree to a JSON-friendly dict.

    Strips namespace prefixes.  Repeated child tags become lists.
    Leaf text nodes become strings.

    AWS query-protocol list convention: when a parent element contains only
    children that all share the same tag (e.g. ``<DBClusters><DBCluster>...
    </DBCluster></DBClusters>`` or ``<member>...</member>``), the parent is
    treated as a **list wrapper** and its value becomes a JSON array — even
    when there is only a single child.  This matches the real AWS SDK
    behaviour that Step Functions consumers rely on (``DbClusters[0]``).
    """
    # Strip namespace
    tag = element.tag.split("}")[-1] if "}" in element.tag else element.tag

    children = list(element)
    if not children:
        text = element.text or ""
        # Empty self-closing tags that are known list wrappers should become
        # empty arrays, not empty strings (e.g. <Parameters/> → []).
        if not text and tag in _XML_LIST_WRAPPER_TAGS:
            return tag, []
        # Leaf node — keep as string by default.  Only coerce specific known
        # numeric/boolean fields that Step Functions consumers rely on (e.g.
        # Port must be an integer for JSON unmarshal into int64).
        if text and tag in _XML_NUMERIC_FIELDS:
            try:
                return tag, int(text)
            except ValueError:
                try:
                    return tag, float(text)
                except ValueError:
                    pass
        if text and tag in _XML_BOOLEAN_FIELDS:
            if text == "true":
                return tag, True
            if text == "false":
                return tag, False
        return tag, text

    # Detect list-wrapper elements: all children share the same tag name AND
    # the parent is a known wrapper, looks like a plural wrapper (e.g.
    # DBClusters→DBCluster, AvailabilityZones→AvailabilityZone), or children
    # use the generic "member" tag.  Known wrappers cover AWS names whose item
    # tag cannot be inferred from the wrapper name (e.g.
    # VpcSecurityGroups→VpcSecurityGroupMembership).
    child_tags = {(c.tag.split("}")[-1] if "}" in c.tag else c.tag) for c in children}
    if len(child_tags) == 1:
        child_tag_name = next(iter(child_tags))
        is_member = child_tag_name == "member"
        is_plural = (
            tag.endswith(child_tag_name + "s")
            or tag == child_tag_name + "s"
            or (tag.endswith("Ids") and child_tag_name == "Id")
        )
        has_multiple = len(children) > 1
        if tag in _XML_LIST_WRAPPER_TAGS or is_member or is_plural or has_multiple:
            # Treat as a list.
            items = []
            for child in children:
                _, child_val = _xml_element_to_dict(child)
                items.append(child_val)
            return tag, items

    result = {}
    for child in children:
        child_tag, child_val = _xml_element_to_dict(child)
        if child_tag in result:
            existing = result[child_tag]
            if not isinstance(existing, list):
                result[child_tag] = [existing]
            result[child_tag].append(child_val)
        else:
            result[child_tag] = child_val
    return tag, result


# Known AWS acronyms that appear as uppercase runs in wire-format names.
# Used by _sfn_key_to_api_name to reverse the Java SDK V2 naming convention.
# Excludes Arn/Id (single uppercase in wire format) and Http/Https/Ec2
# (contain digits or are mixed-case in wire format, not pure acronym runs).
_AWS_ACRONYMS = frozenset({
    "Db", "Iam", "Vpc", "Ssl", "Kms", "Ttl", "Io", "Az",
    "Ebs", "Ssh", "Mfa", "Dns", "Acl",
    "Tcp", "Udp", "Iops", "Ca", "Sg",
})

# Most query-protocol RDS params expand SDK-style "Db" to wire-format "DB".
# Some global-cluster operations are AWS-shape exceptions: their members use
# "DbClusterIdentifier", and sending "DBClusterIdentifier" is ignored.
_QUERY_PARAM_NAME_OVERRIDES = {
    # RDS spells this request member with mixed-case ``Vpc``. The shared
    # acronym converter expands it to ``VPCSecurityGroupIds``, which the RDS
    # handler correctly ignores as an unknown Query API parameter.
    ("rds", "CreateDBCluster"): {
        "VpcSecurityGroupIds": "VpcSecurityGroupIds",
    },
    ("rds", "ModifyDBCluster"): {
        "VpcSecurityGroupIds": "VpcSecurityGroupIds",
    },
    ("rds", "RemoveFromGlobalCluster"): {
        "DbClusterIdentifier": "DbClusterIdentifier",
    },
    ("rds", "SwitchoverGlobalCluster"): {
        "TargetDbClusterIdentifier": "TargetDbClusterIdentifier",
    },
    ("rds", "FailoverGlobalCluster"): {
        "TargetDbClusterIdentifier": "TargetDbClusterIdentifier",
    },
    ("ec2", "CreateSecurityGroup"): {
        "Description": "GroupDescription",
    },
}

# Lambda's REST/JSON wire format is mixed-case, so most SFN SDK-convention keys
# already match the wire form (VpcConfig, TracingConfig, S3Bucket, ...). The
# divergent all-caps acronym field below would otherwise be silently ignored by
# the Lambda handler, which reads the wire name.
_LAMBDA_SFN_TO_WIRE_KEYS = {
    "KmsKeyArn": "KMSKeyArn",
}


def _sfn_key_to_api_name(name):
    """Convert SFN SDK key name to AWS wire-format name.

    Reverses _api_name_to_sfn_key: expands known acronyms back to uppercase.
    Examples: DbClusters -> DBClusters, KmsKeyId -> KMSKeyId,
              VpcSecurityGroupIds -> VPCSecurityGroupIds
    """
    if not name:
        return name
    import re
    tokens = re.findall(r"[A-Z][a-z]*|[a-z]+|[0-9]+", name)
    return "".join(t.upper() if t in _AWS_ACRONYMS else t for t in tokens)


def _convert_params_to_api_names(data, name_overrides=None, expand_acronyms=True):
    """Recursively convert SFN SDK-style param names to AWS wire-format names.

    ``expand_acronyms=False`` for services like EC2 whose wire names carry no uppercase acronym.
    """
    if isinstance(data, dict):
        converted = {}
        for key, value in data.items():
            if name_overrides and key in name_overrides:
                wire_key = name_overrides[key]
            elif expand_acronyms:
                wire_key = _sfn_key_to_api_name(key)
            else:
                wire_key = key
            converted[wire_key] = _convert_params_to_api_names(value, name_overrides, expand_acronyms)
        return converted
    if isinstance(data, list):
        return [_convert_params_to_api_names(item, name_overrides, expand_acronyms) for item in data]
    return data


def _normalize_lambda_rest_input(input_data):
    """Rename top-level Lambda REST keys whose SFN and wire names differ."""
    if not isinstance(input_data, dict):
        return input_data
    out = dict(input_data)
    for sfn_key, wire_key in _LAMBDA_SFN_TO_WIRE_KEYS.items():
        if sfn_key in out and wire_key not in out:
            out[wire_key] = out.pop(sfn_key)
    return out


def _api_name_to_sfn_key(name):
    """Convert an AWS API member name to SFN SDK integration key name.

    SFN uses the Java SDK V2 naming convention: consecutive uppercase characters
    (acronyms) are lowered except the last one when followed by a lowercase char.
    Examples: DBClusters -> DbClusters, DBClusterArn -> DbClusterArn,
              IAMDatabaseAuthenticationEnabled -> IamDatabaseAuthenticationEnabled,
              SS -> Ss
    """
    if not name:
        return name
    result = []
    i = 0
    while i < len(name):
        if name[i].isupper():
            j = i
            while j < len(name) and name[j].isupper():
                j += 1
            run_len = j - i
            if run_len == 1:
                result.append(name[i])
                i += 1
            else:
                if j < len(name) and name[j].islower():
                    result.append(name[i:j - 1].lower())
                    result.append(name[j - 1])
                else:
                    result.append(name[i:j].lower())
                i = j
        else:
            result.append(name[i])
            i += 1
    key = "".join(result)
    return key[0].upper() + key[1:]


def _convert_keys_to_sfn_convention(obj):
    """Recursively convert dict keys from AWS API naming to SFN/Java SDK V2 naming.

    Also converts datetime objects to epoch seconds (AWS SFN convention).
    """
    import datetime
    if isinstance(obj, dict):
        return {_api_name_to_sfn_key(k): _convert_keys_to_sfn_convention(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_convert_keys_to_sfn_convention(item) for item in obj]
    if isinstance(obj, datetime.datetime):
        return obj.timestamp()
    return obj


def _query_item_list(value):
    if value in (None, ""):
        return []
    if isinstance(value, dict) and "item" in value:
        item = value["item"]
        return item if isinstance(item, list) else [item]
    return value if isinstance(value, list) else [value]


def _normalize_sqs_attribute_map(result):
    """Repeated <Attribute><Name>/<Value> children as the SDK's Attributes map."""
    items = result if isinstance(result, list) else [result]
    attributes = {}
    for item in items:
        if isinstance(item, dict) and "Name" in item:
            attributes[item["Name"]] = item.get("Value", "")
    return {"Attributes": attributes}

# EC2 reuses some names depending on parent. Special case for flattening
_EC2_FIELDS_BY_PARENT = {
    ("attachmentSet", "status"): "State",
    ("instancesSet", "groupSet"): "SecurityGroups",
    ("instancesSet", "reason"): "StateTransitionReason",
    ("ipPermissions", "groups"): "UserIdGroupPairs",
    ("ipPermissionsEgress", "groups"): "UserIdGroupPairs",
    ("productCodes", "productCode"): "ProductCodeId",
    ("productCodes", "type"): "ProductCodeType",
    ("snapshotSet", "status"): "State",
    ("volumeSet", "status"): "State",
}

# EC2 reuses some names depending on action. Special case for flattening
_EC2_FIELDS_BY_ACTION = {
    ("AttachVolume", "status"): "State",
    ("CreateSnapshot", "status"): "State",
    ("CreateVolume", "status"): "State",
    ("DetachVolume", "status"): "State",
    ("StartInstances", "instancesSet"): "StartingInstances",
    ("StopInstances", "instancesSet"): "StoppingInstances",
    ("TerminateInstances", "instancesSet"): "TerminatingInstances",
}


# Elements whose SDK plural is not "<name minus Set> + s".
_EC2_GENERIC_NAME_OVERRIDES = {
    # Members that keep the Set suffix
    "cidrBlockAssociationSet": "CidrBlockAssociationSet",
    "ipv6CidrBlockAssociationSet": "Ipv6CidrBlockAssociationSet",
    # Members whose SDK name the suffix rule cannot reach at all.
    "keySet": "KeyPairs",
    "volumeModificationSet": "VolumesModifications",
    "fleetInstanceSet": "Instances",
    "groupDescription": "Description",
    "instanceState": "State",
    "blockDeviceMapping": "BlockDeviceMappings",
    "securityGroupInfo": "SecurityGroups",
    "dnsName": "PublicDnsName",
    "ipAddress": "PublicIpAddress",
}

_EC2_GENERIC_NUMERIC_FIELDS = frozenset({
    "size", "iops", "throughput", "code", "coreCount", "threadsPerCore",
    "amiLaunchIndex", "fromPort", "toPort", "volumeSize", "deviceIndex",
    "partitionNumber", "ruleNumber", "port",
})

_EC2_GENERIC_BOOLEAN_FIELDS = frozenset({
    "encrypted", "multiAttachEnabled", "deleteOnTermination", "sourceDestCheck",
    "ebsOptimized", "enaSupport", "fastRestored", "isDefault", "default",
    "mapPublicIpOnLaunch", "enableDnsSupport", "enableDnsHostnames", "primary",
    "associatePublicIpAddress", "egress", "return", "requesterManaged",
})

# Members that are arrays even though they don't end with Set
_EC2_LIST_FIELDS = frozenset({
    "blockDeviceMapping", "groups", "ipPermissions", "ipPermissionsEgress",
    "ipRanges", "ipv6Ranges", "prefixListIds", "productCodes", "securityGroupInfo",
})

def _ec2_generic_sdk_name(wire_name, action=None, parent=""):
    """SDK member name for a wire element: context first, then the flat rules."""
    if not wire_name:
        return wire_name
    # Special case for scoped fields
    scoped = _EC2_FIELDS_BY_PARENT.get((parent, wire_name))
    if scoped is None:
        scoped = _EC2_FIELDS_BY_ACTION.get((action, wire_name)) if not parent else None
    if scoped is not None:
        return scoped

    if wire_name in _EC2_GENERIC_NAME_OVERRIDES:
        return _EC2_GENERIC_NAME_OVERRIDES[wire_name]
    if wire_name.endswith("Set") and len(wire_name) > 3:
        # The member is the base, pluralised. A base already in the plural is left alone
        # (instancesSet -> Instances); the rest follow English, so Entry -> Entries and
        # InstanceStatus -> InstanceStatuses rather than Entrys and InstanceStatus.
        base = wire_name[:-3]
        base = base[0].upper() + base[1:]
        if base.endswith("y") and base[-2:-1].lower() not in "aeiou":
            return base[:-1] + "ies"
        if base.lower().endswith(("us", "ss", "x", "z", "ch", "sh")):
            return base + "es"
        return base if base.endswith("s") else base + "s"
    return wire_name[0].upper() + wire_name[1:]

def _apply_ec2_generic(wire_key, value, action=None, parent=""):
    """Shape one wire element into its SDK form with the current type."""

    # An empty element parses to {} with some XML readers and "" with others.
    if not value and (wire_key.endswith("Set") or wire_key in _EC2_LIST_FIELDS):
        return []
    if isinstance(value, dict):
        # Flatten wrapped list
        if set(value) == {"item"}:
            return [_apply_ec2_generic(wire_key, item, action, parent)
                    for item in _query_item_list(value)]

        return {_ec2_generic_sdk_name(k, action, wire_key): _apply_ec2_generic(k, v, action, wire_key)
                for k, v in value.items()}
    if isinstance(value, list):
        return [_apply_ec2_generic(wire_key, item, action, parent) for item in value]

    # Convert int and bool.
    if wire_key in _EC2_GENERIC_NUMERIC_FIELDS and isinstance(value, str) and value.strip():
        try:
            return int(value)
        except ValueError:
            return value
    if wire_key in _EC2_GENERIC_BOOLEAN_FIELDS:
        return {"true": True, "false": False}.get(value, value)

    # Return element as str is default
    return value


def _normalize_query_response(service_key, action, result):
    # GetQueueAttributes is the one Query result that arrives as a list, so it is
    # handled before the struct guard below.
    if service_key == "sqs" and action == "GetQueueAttributes":
        return _normalize_sqs_attribute_map(result)
    if not isinstance(result, dict):
        return result
    if service_key == "ec2":
        shaped = {}
        for wire_key, value in result.items():
            if wire_key.lower() == "requestid":
                continue
            shaped[_ec2_generic_sdk_name(wire_key, action)] = _apply_ec2_generic(
                wire_key, value, action)
        return shaped
    return result


def _dispatch_aws_sdk_query(service_info, service_name, action, input_data):
    """Dispatch an aws-sdk integration call to a query-protocol MiniStack service."""
    import xml.etree.ElementTree as ET
    from urllib.parse import urlencode

    from ministack import app

    service_key = service_info.get("service_key", service_name)
    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    # SFN ARNs use camelCase (e.g. createDBSubnetGroup) but query-protocol
    # services expect PascalCase (CreateDBSubnetGroup).
    pascal_action = action[0].upper() + action[1:] if action else action
    # Convert SFN SDK-style param names (DbSubnetGroupName) to wire-format
    # names (DBSubnetGroupName) before flattening to query params.
    name_overrides = _QUERY_PARAM_NAME_OVERRIDES.get((service_key, pascal_action))
    # EC2 is the exception: its serialiser only capitalises the first letter
    wire_data = _convert_params_to_api_names(input_data, name_overrides, expand_acronyms=service_key != "ec2")
    form_params = {"Action": pascal_action}
    if service_key == "ec2":
        form_params.update(_flatten_ec2_query_params(wire_data, action=pascal_action))
    else:
        form_params.update(_flatten_query_params(wire_data))
    # Query-protocol handlers follow HTTP-server contract and take body as bytes.
    body = urlencode(form_params).encode("utf-8")

    headers = {
        "content-type": "application/x-www-form-urlencoded",
        "host": f"{service_key}.{get_region()}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential=test/20260101/{get_region()}/{service_key}/aws4_request"
        ),
    }

    # Scheduled on the serving loop — see _dispatch_aws_sdk_json.
    status, resp_headers, resp_body = app.call_service_handler_sync(
        handler, "POST", "/", headers, body, {})

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else resp_body

    # Parse XML response to JSON
    if status >= 400:
        # Try to extract error from XML
        try:
            root = ET.fromstring(decoded)
            err_el = root.find(".//{http://rds.amazonaws.com/doc/2014-10-31/}Error")
            if err_el is None:
                # Try without namespace
                err_el = root.find(".//Error")
            if err_el is not None:
                code = err_el.findtext("{http://rds.amazonaws.com/doc/2014-10-31/}Code")
                if code is None:
                    code = err_el.findtext("Code")
                msg = err_el.findtext("{http://rds.amazonaws.com/doc/2014-10-31/}Message")
                if msg is None:
                    msg = err_el.findtext("Message")
                raise _ExecutionError(_prefix_sdk_error(service_name, code or "ServiceException"), msg or decoded)
        except _ExecutionError:
            raise
        except Exception:
            pass
        raise _ExecutionError(_prefix_sdk_error(service_name, "ServiceException"), decoded)

    # Convert successful XML response to dict, then apply SFN key naming convention
    try:
        root = ET.fromstring(decoded)
        _, result = _xml_element_to_dict(root)
        if isinstance(result, dict):
            # Unwrap the <ActionResult> wrapper if present
            result_key = f"{pascal_action}Result"
            if result_key in result:
                result = result[result_key]
        if isinstance(result, dict):
            result.pop("ResponseMetadata", None)
        result = _normalize_query_response(service_key, pascal_action, result)
        return _convert_keys_to_sfn_convention(result)
    except ET.ParseError:
        raise _ExecutionError("States.Runtime", f"Failed to parse {service_name} XML response")


def _pascal_key_to_camel(key):
    """Convert a single PascalCase key to camelCase: 'ResourceArn' -> 'resourceArn'."""
    if not key:
        return key
    return key[0].lower() + key[1:]


def _convert_keys_to_camel(data):
    """Recursively convert dict keys from PascalCase to camelCase."""
    if isinstance(data, dict):
        return {_pascal_key_to_camel(k): _convert_keys_to_camel(v) for k, v in data.items()}
    if isinstance(data, list):
        return [_convert_keys_to_camel(v) for v in data]
    return data


def _dispatch_aws_sdk_rest_json(service_info, service_name, action, input_data):
    """Dispatch an aws-sdk integration call to a REST-JSON protocol MiniStack service."""
    from ministack import app

    service_key = service_info.get("service_key", service_name)
    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    pascal_action = action[0].upper() + action[1:] if action else action

    # Look up the REST path from the static map; fall back to /<Action>
    action_paths = _REST_JSON_ACTION_PATHS.get(service_key, {})
    path = action_paths.get(pascal_action, f"/{pascal_action}")

    # REST-JSON services use camelCase on the wire, but SFN Parameters use
    # PascalCase.  AWS SFN converts automatically; we must do the same.
    wire_data = _convert_keys_to_camel(input_data or {})
    body = json.dumps(wire_data).encode("utf-8")
    headers = {
        "content-type": "application/json",
        "host": f"{service_key}.{get_region()}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential=test/20260101/{get_region()}/{service_key}/aws4_request"
        ),
    }

    # Scheduled on the serving loop — see _dispatch_aws_sdk_json.
    status, resp_headers, resp_body = app.call_service_handler_sync(
        handler, "POST", path, headers, body, {})

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else resp_body

    if status >= 400:
        try:
            err_data = json.loads(decoded)
            code = (err_data.get("code") or err_data.get("__type")
                    or _error_type_header(resp_headers, "ServiceException"))
            msg = err_data.get("message") or err_data.get("Message") or decoded
            raise _ExecutionError(_prefix_sdk_error(service_name, code), msg)
        except _ExecutionError:
            raise
        except Exception:
            raise _ExecutionError(_prefix_sdk_error(service_name, "ServiceException"), decoded)

    try:
        result = json.loads(decoded) if decoded else {}
    except (json.JSONDecodeError, TypeError):
        return decoded

    return _convert_keys_to_sfn_convention(result)


def _dispatch_aws_sdk_lambda_rest(service_info, service_name, action, input_data):
    """Dispatch the Lambda REST aws-sdk calls needed by Step Functions workflows."""
    from urllib.parse import quote

    from ministack import app

    service_key = service_info.get("service_key", service_name)
    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    pascal_action = action[0].upper() + action[1:] if action else action
    input_data = _normalize_lambda_rest_input(input_data or {})
    query_params = {}
    method = "GET"
    body = b""

    if pascal_action == "GetAlias":
        function_name = input_data.get("FunctionName", "")
        alias_name = input_data.get("Name", "")
        path = (
            "/2015-03-31/functions/"
            f"{quote(str(function_name), safe=':')}/aliases/{quote(str(alias_name), safe='')}"
        )
    elif pascal_action in {"GetFunction", "GetFunctionConfiguration"}:
        function_name = input_data.get("FunctionName", "")
        path = f"/2015-03-31/functions/{quote(str(function_name), safe=':')}"
        if pascal_action == "GetFunctionConfiguration":
            path += "/configuration"
        qualifier = input_data.get("Qualifier")
        if qualifier is not None:
            query_params["Qualifier"] = str(qualifier)
    elif pascal_action == "CreateFunction":
        method = "POST"
        path = "/2015-03-31/functions"
        body = json.dumps(input_data).encode("utf-8")
    elif pascal_action == "UpdateFunctionConfiguration":
        method = "PUT"
        function_name = input_data.get("FunctionName", "")
        path = f"/2015-03-31/functions/{quote(str(function_name), safe=':')}/configuration"
        body = json.dumps(
            {key: value for key, value in input_data.items() if key != "FunctionName"}
        ).encode("utf-8")
    elif pascal_action == "UpdateFunctionCode":
        method = "PUT"
        function_name = input_data.get("FunctionName", "")
        path = f"/2015-03-31/functions/{quote(str(function_name), safe=':')}/code"
        body = json.dumps(
            {key: value for key, value in input_data.items() if key != "FunctionName"}
        ).encode("utf-8")
    elif pascal_action == "CreateAlias":
        method = "POST"
        function_name = input_data.get("FunctionName", "")
        path = f"/2015-03-31/functions/{quote(str(function_name), safe=':')}/aliases"
        body = json.dumps(
            {key: value for key, value in input_data.items() if key != "FunctionName"}
        ).encode("utf-8")
    elif pascal_action == "UpdateAlias":
        method = "PUT"
        function_name = input_data.get("FunctionName", "")
        alias_name = input_data.get("Name", "")
        path = (
            "/2015-03-31/functions/"
            f"{quote(str(function_name), safe=':')}/aliases/{quote(str(alias_name), safe='')}"
        )
        body = json.dumps(
            {
                key: value
                for key, value in input_data.items()
                if key not in ("FunctionName", "Name")
            }
        ).encode("utf-8")
    elif pascal_action == "GetPolicy":
        function_name = input_data.get("FunctionName", "")
        path = f"/2015-03-31/functions/{quote(str(function_name), safe=':')}/policy"
        qualifier = input_data.get("Qualifier")
        if qualifier is not None:
            query_params["Qualifier"] = str(qualifier)
    elif pascal_action in {"GetResourcePolicy", "PutResourcePolicy"}:
        resource_arn = input_data.get("ResourceArn", "")
        path = f"/2026-07-09/resource-policy/{quote(str(resource_arn), safe=':')}"
        if pascal_action == "PutResourcePolicy":
            method = "PUT"
            body = json.dumps(
                {key: value for key, value in input_data.items() if key != "ResourceArn"}
            ).encode("utf-8")
    else:
        raise _ExecutionError(
            "States.Runtime",
            f"aws-sdk:{service_name}:{action} is not yet implemented in MiniStack "
            "(lambda REST dispatcher covers createFunction, updateFunctionConfiguration, "
            "updateFunctionCode, createAlias, updateAlias, getAlias, getFunction, getFunctionConfiguration, "
            "getPolicy, getResourcePolicy, and putResourcePolicy)",
        )

    # Embed the current SFN execution's account ID as the access-key segment
    # of the synthetic Authorization header so the called handler resolves to
    # the same account the execution is running in. Hardcoding "test" here
    # would force every aws-sdk:lambda call into the default account and break
    # any non-default-account caller. ``app.py`` parses the credential scope
    # and only treats a 12-digit access key as an account override, so a
    # default-account caller still resolves correctly.
    caller_account = get_account_id()
    headers = {
        "content-type": "application/json",
        "host": f"{service_key}.{get_region()}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential={caller_account}/20260101/"
            f"{get_region()}/{service_key}/aws4_request"
        ),
    }

    # Scheduled on the serving loop — see _dispatch_aws_sdk_json. This replaces
    # a guard that failed the execution outright when a handler awaited; that is
    # now an ordinary, supported case.
    status, resp_headers, resp_body = app.call_service_handler_sync(
        handler, method, path, headers, body, query_params)

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else resp_body
    if status >= 400:
        try:
            err_data = json.loads(decoded)
            code = (err_data.get("__type") or err_data.get("code") or "ServiceException").rsplit("#", 1)[-1]
            msg = err_data.get("message") or err_data.get("Message") or decoded
            raise _ExecutionError(_prefix_sdk_error(service_name, code), msg)
        except _ExecutionError:
            raise
        except Exception:
            raise _ExecutionError(_prefix_sdk_error(service_name, "ServiceException"), decoded)

    try:
        result = json.loads(decoded) if decoded else {}
    except (json.JSONDecodeError, TypeError):
        return decoded

    output = _convert_keys_to_sfn_convention(result)
    if pascal_action == "GetFunction" and isinstance(result, dict):
        # Tags and environment variables are user maps, not SDK member names.
        if "Tags" in result:
            output["Tags"] = result["Tags"]
        environment = result.get("Configuration", {}).get("Environment", {})
        if "Variables" in environment:
            output["Configuration"]["Environment"]["Variables"] = environment["Variables"]
    return output


# EventBridge Scheduler REST routes: action -> (method, path, {member: querystring}).
# The other members go in the JSON body for POST/PUT. Task output keeps the
# Scheduler member names unchanged.
_SCHEDULER_ROUTES = {
    "CreateSchedule": ("POST", "/schedules/{Name}", {}),
    "GetSchedule": ("GET", "/schedules/{Name}", {"GroupName": "groupName"}),
    "UpdateSchedule": ("PUT", "/schedules/{Name}", {}),
    "DeleteSchedule": ("DELETE", "/schedules/{Name}", {"GroupName": "groupName"}),
    "ListSchedules": ("GET", "/schedules", {
        "GroupName": "ScheduleGroup", "NamePrefix": "NamePrefix", "State": "State"}),
    "CreateScheduleGroup": ("POST", "/schedule-groups/{Name}", {}),
    "GetScheduleGroup": ("GET", "/schedule-groups/{Name}", {}),
    "DeleteScheduleGroup": ("DELETE", "/schedule-groups/{Name}", {}),
    "ListScheduleGroups": ("GET", "/schedule-groups", {"NamePrefix": "NamePrefix"}),
}

_SCHEDULER_TIMESTAMPS = ("CreationDate", "LastModificationDate", "StartDate", "EndDate")


def _scheduler_timestamp_out(value):
    """Epoch seconds as the ISO-8601 UTC string a task outputs (milliseconds only when non-zero)."""
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return value
    try:
        millis = int(round(value * 1000))
        text = datetime.fromtimestamp(millis // 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    except (ValueError, OverflowError, OSError):
        # A number from Parameters outside the datetime range is shown as it was stored.
        return value
    if millis % 1000:
        text += f".{millis % 1000:03d}"
    return text + "Z"


_SCHEDULER_TIMESTAMP_IN = re.compile(
    r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d+))?(Z|[+-]\d\d:[0-5]\d)")


def _scheduler_timestamp_in(value):
    """An ISO-8601 timestamp string from Parameters as epoch seconds, cut to milliseconds."""
    match = _SCHEDULER_TIMESTAMP_IN.fullmatch(value) if isinstance(value, str) else None
    if not match:
        return value
    year, month, day, hour, minute, second, fraction, zone = match.groups()
    offset = timedelta(0)
    if zone != "Z":
        offset = timedelta(hours=int(zone[1:3]), minutes=int(zone[4:6])) * (1 if zone[0] == "+" else -1)
    try:
        # An impossible date, an offset of a day or more, or an instant outside
        # years 1-9999 in UTC is left for Scheduler.
        parsed = datetime(int(year), int(month), int(day), int(hour), int(minute), int(second),
                          tzinfo=timezone(offset)).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return value
    millis = int((fraction or "").ljust(3, "0")[:3])
    return int(parsed.timestamp()) + millis / 1000


def _dispatch_aws_sdk_scheduler_rest(service_info, service_name, action, input_data):
    """Dispatch the EventBridge Scheduler REST aws-sdk calls."""
    from urllib.parse import quote

    from ministack import app

    service_key = service_info.get("service_key", service_name)
    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    pascal_action = action[0].upper() + action[1:] if action else action
    route = _SCHEDULER_ROUTES.get(pascal_action)
    if route is None:
        raise _ExecutionError(
            "States.Runtime",
            f"aws-sdk:{service_name}:{action} is not yet implemented in MiniStack "
            "(scheduler dispatcher covers createSchedule, getSchedule, updateSchedule, "
            "deleteSchedule, listSchedules, createScheduleGroup, getScheduleGroup, "
            "deleteScheduleGroup, and listScheduleGroups)",
        )
    method, path, query_members = route

    members = dict(input_data or {})
    if "{Name}" in path:
        path = path.replace("{Name}", quote(str(members.pop("Name", "")), safe=""))
    query_params = {
        wire: str(members.pop(member))
        for member, wire in query_members.items()
        if member in members
    }
    for member in ("StartDate", "EndDate"):
        if member in members:
            members[member] = _scheduler_timestamp_in(members[member])
    target = members.get("Target")
    if isinstance(target, dict) and isinstance(target.get("Input"), (dict, list)):
        # Target.Input is a string member; a JSON object or array is sent as compact JSON text.
        members["Target"] = {**target, "Input": json.dumps(
            target["Input"], separators=(",", ":"), ensure_ascii=False)}
    body = json.dumps(members).encode("utf-8") if method in ("POST", "PUT") else b""

    # Same account and region as the execution; see _dispatch_aws_sdk_lambda_rest.
    caller_account = get_account_id()
    headers = {
        "content-type": "application/json",
        "host": f"{service_key}.{get_region()}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential={caller_account}/20260101/"
            f"{get_region()}/{service_key}/aws4_request"
        ),
    }

    status, _resp_headers, resp_body = app.call_service_handler_sync(
        handler, method, path, headers, body, query_params)

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else resp_body
    if status >= 400:
        try:
            err_data = json.loads(decoded)
            code = err_data.get("__type") or "ServiceException"
            msg = err_data.get("Message") or decoded
        except Exception:
            code, msg = "ServiceException", decoded
        raise _ExecutionError(
            _prefix_sdk_error(service_name, code),
            f"{msg} (Service: Scheduler, Status Code: {status}, Request ID: {new_uuid()}) "
            "(SDK Attempt Count: 1)",
        )

    result = json.loads(decoded) if decoded else {}
    records = [result]
    for list_key in ("Schedules", "ScheduleGroups"):
        records.extend(result.get(list_key) or [])
    for record in records:
        for member in _SCHEDULER_TIMESTAMPS:
            if member in record:
                record[member] = _scheduler_timestamp_out(record[member])
    return result


# Amazon OpenSearch Service REST-JSON routes:
# action -> (method, path_template, {input_member: wire_querystring}).
# Path parameters in {Braces} and querystring members are popped from input_data;
# remaining members are serialized as the JSON body on POST/PUT requests.
_OPENSEARCH_ROUTES = {
    "CreateDomain": ("POST", "/2021-01-01/opensearch/domain", {}),
    "DescribeDomain": ("GET", "/2021-01-01/opensearch/domain/{DomainName}", {}),
    "DescribeDomains": ("POST", "/2021-01-01/opensearch/domain-info", {}),
    "DeleteDomain": ("DELETE", "/2021-01-01/opensearch/domain/{DomainName}", {}),
    "ListDomainNames": ("GET", "/2021-01-01/domain", {"EngineType": "engineType"}),
    "UpdateDomainConfig": ("POST", "/2021-01-01/opensearch/domain/{DomainName}/config", {}),
    "DescribeDomainConfig": ("GET", "/2021-01-01/opensearch/domain/{DomainName}/config", {}),
    "DescribeDomainChangeProgress": (
        "GET",
        "/2021-01-01/opensearch/domain/{DomainName}/progress",
        {"ChangeId": "changeid"},
    ),
    "DescribeDryRunProgress": (
        "GET",
        "/2021-01-01/opensearch/domain/{DomainName}/dryRun",
        {"DryRunId": "dryRunId", "LoadDryRunConfig": "loadDryRunConfig"},
    ),
    "UpgradeDomain": ("POST", "/2021-01-01/opensearch/upgradeDomain", {}),
    "GetUpgradeStatus": (
        "GET",
        "/2021-01-01/opensearch/upgradeDomain/{DomainName}/status",
        {},
    ),
    "GetUpgradeHistory": (
        "GET",
        "/2021-01-01/opensearch/upgradeDomain/{DomainName}/history",
        {"MaxResults": "maxResults", "NextToken": "nextToken"},
    ),
    "ListVersions": (
        "GET",
        "/2021-01-01/opensearch/versions",
        {"MaxResults": "maxResults", "NextToken": "nextToken"},
    ),
    "GetCompatibleVersions": (
        "GET",
        "/2021-01-01/opensearch/compatibleVersions",
        {"DomainName": "domainName"},
    ),
    "AddTags": ("POST", "/2021-01-01/tags", {}),
    "ListTags": ("GET", "/2021-01-01/tags/", {"ARN": "arn"}),
    "RemoveTags": ("POST", "/2021-01-01/tags-removal", {}),
    "CreatePackage": ("POST", "/2021-01-01/packages", {}),
    "UpdatePackage": ("POST", "/2021-01-01/packages/update", {}),
    "DescribePackages": ("POST", "/2021-01-01/packages/describe", {}),
    "DeletePackage": ("DELETE", "/2021-01-01/packages/{PackageID}", {}),
    "AssociatePackage": ("POST", "/2021-01-01/packages/associate/{PackageID}/{DomainName}", {}),
    "DissociatePackage": ("POST", "/2021-01-01/packages/dissociate/{PackageID}/{DomainName}", {}),
    "ListPackagesForDomain": (
        "GET",
        "/2021-01-01/domain/{DomainName}/packages",
        {"MaxResults": "maxResults", "NextToken": "nextToken"},
    ),
}

_OPENSEARCH_TIMESTAMPS = frozenset({
    "AutomatedUpdateDate",
    "AnonymousAuthDisableDate",
    "StartTime",
    "StartTimestamp",
    "LastUpdatedTime",
    "EndTime",
    "CreationDate",
    "UpdateDate",
    "StartAt",
    "LastUpdated",
    "CreatedAt",
    "LastUpdatedAt",
})

_OPENSEARCH_PATH_PARAM_RE = re.compile(r"\{([^}]+)\}")

# Real AWS Step Functions (Java SDK v2) normalizes these ALL-CAPS acronyms on
# aws-sdk:opensearch:* inputs and outputs, while keeping PackageID, EnforceHTTPS,
# and MultiAZWithStandbyEnabled unchanged (captured on real AWS, us-east-1).
_OPENSEARCH_WIRE_TO_SFN = {
    "ARN": "Arn",
    "EBSOptions": "EbsOptions",
    "EBSEnabled": "EbsEnabled",
    "VPCOptions": "VpcOptions",
    "VPCId": "VpcId",
    "IPAddressType": "IpAddressType",
    "TLSSecurityPolicy": "TlsSecurityPolicy",
    "AIMLOptions": "AimlOptions",
    "SAMLOptions": "SamlOptions",
    "JWTOptions": "JwtOptions",
    "IAMFederationOptions": "IamFederationOptions",
    "MasterUserARN": "MasterUserArn",
    "IdentityCenterInstanceARN": "IdentityCenterInstanceArn",
    "IdentityCenterApplicationARN": "IdentityCenterApplicationArn",
}
_OPENSEARCH_SFN_TO_WIRE = {v: k for k, v in _OPENSEARCH_WIRE_TO_SFN.items()}


def _opensearch_input_to_wire(value):
    """Map SFN Java-SDK-v2 acronym keys to OpenSearch REST-JSON wire member names."""
    if isinstance(value, list):
        return [_opensearch_input_to_wire(item) for item in value]
    if not isinstance(value, dict):
        return value
    return {
        _OPENSEARCH_SFN_TO_WIRE.get(k, k): _opensearch_input_to_wire(v)
        for k, v in value.items()
    }


def _render_opensearch_path(path_template, members, action):
    """Fill URI path placeholders from members, raising States.Runtime if missing."""
    from urllib.parse import quote

    def replace(match):
        param = match.group(1)
        val = members.pop(param, None)
        if val is None or val == "":
            raise _ExecutionError(
                "States.Runtime",
                f"Missing required parameter '{param}' for aws-sdk:opensearch:{action}",
            )
        return quote(str(val), safe="")

    return _OPENSEARCH_PATH_PARAM_RE.sub(replace, path_template)


def _format_opensearch_output(value):
    """Normalize wire keys to SFN names and convert numeric epoch timestamps to ISO-8601 UTC."""
    if isinstance(value, list):
        return [_format_opensearch_output(item) for item in value]
    if not isinstance(value, dict):
        return value
    return {
        _OPENSEARCH_WIRE_TO_SFN.get(k, k): (
            _scheduler_timestamp_out(v) if k in _OPENSEARCH_TIMESTAMPS else _format_opensearch_output(v)
        )
        for k, v in value.items()
    }


def _error_type_header(resp_headers, default):
    """The error code in x-amzn-errortype, without the ':<namespace>' suffix AWS may append."""
    lower_headers = {k.lower(): v for k, v in (resp_headers or {}).items()}
    return lower_headers.get("x-amzn-errortype", default).split(":")[0]


def _parse_opensearch_error(resp_headers, decoded):
    """Extract (code, message) from an OpenSearch REST error response."""
    fallback_code = _error_type_header(resp_headers, "OpenSearchException")
    try:
        err_data = json.loads(decoded)
    except Exception:
        return fallback_code, decoded
    code = err_data.get("__type", fallback_code)
    msg = err_data.get("Message", err_data.get("message", decoded))
    return code, msg


def _raise_opensearch_sdk_error(service_name, status, resp_headers, decoded):
    """Translate an OpenSearch REST error response into a Step Functions _ExecutionError."""
    code, msg = _parse_opensearch_error(resp_headers, decoded)
    raise _ExecutionError(
        _prefix_sdk_error(service_name, code),
        f"{msg} (Service: OpenSearch, Status Code: {status}, Request ID: {new_uuid()}) "
        "(SDK Attempt Count: 1)",
    )


def _build_opensearch_request(route, action, input_data):
    """Build wire (method, path, query_params, body, headers) for an OpenSearch REST call."""
    method, path_template, query_members = route
    members = _opensearch_input_to_wire(input_data or {})
    path = _render_opensearch_path(path_template, members, action)
    query_params = {
        wire: str(members.pop(member))
        for member, wire in query_members.items()
        if members.get(member) is not None
    }
    body = json.dumps(members).encode("utf-8") if method in ("POST", "PUT") else b""
    caller_account = get_account_id()
    region = get_region()
    headers = {
        "content-type": "application/json",
        "host": f"es.{region}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential={caller_account}/20260101/"
            f"{region}/es/aws4_request"
        ),
    }
    return method, path, query_params, body, headers


def _dispatch_aws_sdk_opensearch_rest(service_info, service_name, action, input_data):
    """Dispatch Amazon OpenSearch Service REST-JSON aws-sdk calls."""
    from ministack import app

    service_key = service_info.get("service_key", service_name)
    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    pascal_action = action[:1].upper() + action[1:]
    route = _OPENSEARCH_ROUTES.get(pascal_action)
    if route is None:
        raise _ExecutionError(
            "States.Runtime",
            f"aws-sdk:{service_name}:{action} is not yet implemented in MiniStack",
        )

    method, path, query_params, body, headers = _build_opensearch_request(route, action, input_data)
    status, resp_headers, resp_body = app.call_service_handler_sync(
        handler, method, path, headers, body, query_params
    )

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else resp_body
    if status >= 400:
        _raise_opensearch_sdk_error(service_name, status, resp_headers, decoded)

    result = json.loads(decoded) if decoded else {}
    return _format_opensearch_output(result)


# ---------------------------------------------------------------------------
# REST-XML aws-sdk dispatch (S3)
# ---------------------------------------------------------------------------
#
# Per-operation spec table. Each entry mirrors botocore's S3 service-2.json
# routing for one operation. Avoids a botocore runtime dependency.
#
# Fields:
#   method:        HTTP verb sent to the s3 handler.
#   path:          path template; "{Bucket}" and "{Key+}" substituted from input.
#   query_params:  {InputFieldPascalCase: querystring-name}.
#                  Static "list-type=2" style flags are appended below.
#   header_params: {InputFieldPascalCase: HTTP-header-name}.
#   static_query:  static query-string pairs always appended (e.g. "list-type=2").
#   result_root:   XML element name unwrapped from the response body. None means
#                  return the raw parsed dict.
#   list_fields:   tuple of dict-keys whose XML "<X><Member/></X>" or repeated
#                  child element should be normalised to a Python list (S3 XML is
#                  inconsistent: ListBucketResult.Contents is a repeated element,
#                  not a wrapped list).
#   header_outputs:{HTTP-header-name: OutputFieldPascalCase} response headers
#                  to fold into the result dict (e.g. ETag from PUT/COPY).
#   metadata_output: collect the dynamic x-amz-meta-* response headers into a
#                  result "Metadata" map (prefix stripped). Needed because
#                  header_outputs maps exact header names and user metadata
#                  arrives as N dynamic headers.
#
# Phase 1 covers non-Body operations (no GetObject/PutObject). Body shape for
# aws-sdk:s3:getObject/putObject is convention-based (Java SDK V2 → base64) and
# not currently doc-cited; defer until verified.
_S3_OP_SPECS = {
    "ListBuckets": {
        "method": "GET", "path": "/",
        "result_root": "ListAllMyBucketsResult",
        "list_fields": ("Buckets",),
    },
    "CreateBucket": {
        "method": "PUT", "path": "/{Bucket}",
        "header_params": {"ACL": "x-amz-acl"},
        "result_root": None,
        "header_outputs": {"location": "Location"},
    },
    "DeleteBucket": {
        "method": "DELETE", "path": "/{Bucket}",
        "result_root": None,
    },
    "HeadBucket": {
        "method": "HEAD", "path": "/{Bucket}",
        "result_root": None,
    },
    "GetBucketVersioning": {
        "method": "GET", "path": "/{Bucket}",
        "static_query": (("versioning", ""),),
        "result_root": "VersioningConfiguration",
    },
    "ListObjectsV2": {
        "method": "GET", "path": "/{Bucket}",
        "static_query": (("list-type", "2"),),
        "query_params": {
            "Prefix": "prefix",
            "Delimiter": "delimiter",
            "MaxKeys": "max-keys",
            "ContinuationToken": "continuation-token",
            "StartAfter": "start-after",
            "EncodingType": "encoding-type",
            "FetchOwner": "fetch-owner",
        },
        "result_root": "ListBucketResult",
        "list_fields": ("Contents", "CommonPrefixes"),
    },
    "ListObjects": {
        "method": "GET", "path": "/{Bucket}",
        "query_params": {
            "Prefix": "prefix",
            "Delimiter": "delimiter",
            "MaxKeys": "max-keys",
            "Marker": "marker",
            "EncodingType": "encoding-type",
        },
        "result_root": "ListBucketResult",
        "list_fields": ("Contents", "CommonPrefixes"),
    },
    "HeadObject": {
        "method": "HEAD", "path": "/{Bucket}/{Key+}",
        "query_params": {"VersionId": "versionId"},
        "result_root": None,
        "header_outputs": {
            "etag": "ETag",
            "content-length": "ContentLength",
            "content-type": "ContentType",
            "last-modified": "LastModified",
            "x-amz-version-id": "VersionId",
        },
        "metadata_output": True,
    },
    "CopyObject": {
        "method": "PUT", "path": "/{Bucket}/{Key+}",
        "header_params": {
            "CopySource": "x-amz-copy-source",
            "MetadataDirective": "x-amz-metadata-directive",
            "TaggingDirective": "x-amz-tagging-directive",
            "ACL": "x-amz-acl",
            "StorageClass": "x-amz-storage-class",
        },
        "result_root": "CopyObjectResult",
        "header_outputs": {"x-amz-version-id": "VersionId"},
    },
    "DeleteObject": {
        "method": "DELETE", "path": "/{Bucket}/{Key+}",
        "query_params": {"VersionId": "versionId"},
        "result_root": None,
        "header_outputs": {
            "x-amz-version-id": "VersionId",
            "x-amz-delete-marker": "DeleteMarker",
        },
    },
    "GetObjectTagging": {
        "method": "GET", "path": "/{Bucket}/{Key+}",
        "static_query": (("tagging", ""),),
        "query_params": {"VersionId": "versionId"},
        "result_root": "Tagging",
        "list_fields": ("TagSet",),
    },
    "PutObjectTagging": {
        "method": "PUT", "path": "/{Bucket}/{Key+}",
        "static_query": (("tagging", ""),),
        "query_params": {"VersionId": "versionId"},
        "body_field": "Tagging",
        "body_root": "Tagging",
        "result_root": None,
    },
}

# Route 53 wraps XML lists ("<Changes><Change/></Changes>") where S3 repeats the parent element,
# hence list_members. The zone id is substituted verbatim: botocore's fix_route53_ids runs inside
# boto3, not Step Functions, and AWS rejects the "/hostedzone/" form.
_ROUTE53_OP_SPECS = {
    "ChangeResourceRecordSets": {
        "method": "POST", "path": "/2013-04-01/hostedzone/{Id}/rrset/",
        "path_params": {"Id": "HostedZoneId"},
        "body_field": "ChangeBatch",
        # Unlike S3, the request element wraps the input field rather than being it.
        "body_wrapper": "ChangeResourceRecordSetsRequest",
        "body_xmlns": "https://route53.amazonaws.com/doc/2013-04-01/",
        "list_members": {"Changes": "Change", "ResourceRecords": "ResourceRecord"},
    },
}

# Keyed by service, like _REST_JSON_ACTION_PATHS: the protocol is shared, the op specs are not.
_REST_XML_OP_SPECS = {
    "s3": _S3_OP_SPECS,
    "route53": _ROUTE53_OP_SPECS,
}


def _rest_xml_substitute_path(template, input_data, spec=None):
    """Substitute path placeholders: S3's {Bucket}/{Key+}, plus the spec's path_params."""
    out = template
    if "{Bucket}" in out:
        bucket = input_data.get("Bucket", "")
        out = out.replace("{Bucket}", bucket)
    if "{Key+}" in out:
        key = input_data.get("Key", "")
        out = out.replace("{Key+}", key)
    for placeholder, field in ((spec or {}).get("path_params") or {}).items():
        out = out.replace("{" + placeholder + "}", str(input_data.get(field, "")))
    return out


def _rest_xml_build_body(root_name, payload, list_members=None, xmlns=None):
    """Build a minimal XML body for the small handful of ops that need one.

    A list is emitted as a repeated parent element ("<Contents/><Contents/>", S3's shape) unless
    list_members names its member element, in which case it is wrapped
    ("<Changes><Change/></Changes>", Route 53's shape). Getting this wrong is silent: the handler
    finds no members and reads the change batch as empty.
    """
    import xml.etree.ElementTree as ET
    list_members = list_members or {}
    root = ET.Element(root_name, {"xmlns": xmlns} if xmlns else {})

    def _emit(parent, name, value):
        if isinstance(value, dict):
            child = ET.SubElement(parent, name)
            for k, v in value.items():
                _emit(child, k, v)
        elif isinstance(value, list):
            member = list_members.get(name)
            if member:
                wrapper = ET.SubElement(parent, name)
                for item in value:
                    _emit(wrapper, member, item)
            else:
                for item in value:
                    _emit(parent, name, item)
        else:
            child = ET.SubElement(parent, name)
            child.text = "" if value is None else str(value)

    if isinstance(payload, dict):
        for k, v in payload.items():
            _emit(root, k, v)
    return ET.tostring(root, encoding="utf-8", short_empty_elements=False)


def _s3_normalize_lists(parsed, list_fields):
    """Force fields named in list_fields to be Python lists in the parsed dict.

    S3's XML mixes two list patterns: ``<Buckets><Bucket>..</Bucket>..</Buckets>``
    (wrapped) and ``<Contents>..</Contents><Contents>..</Contents>`` (repeated
    siblings). Both arrive here as the parent value being one of:
    empty-string (no items), dict (single item, possibly wrapped under "Bucket"
    or similar), or list (multiple items). Always normalise to a list.
    """
    if not isinstance(parsed, dict) or not list_fields:
        return parsed
    for field in list_fields:
        if field not in parsed:
            continue
        value = parsed[field]
        if value in (None, ""):
            parsed[field] = []
        elif isinstance(value, dict):
            # Wrapped form: {"Bucket": [...]} or {"Bucket": {...}} → unwrap.
            if len(value) == 1:
                inner = next(iter(value.values()))
                if isinstance(inner, list):
                    parsed[field] = inner
                else:
                    parsed[field] = [inner] if inner not in (None, "") else []
            else:
                parsed[field] = [value]
        # If already a list, leave alone.
    return parsed


def _dispatch_aws_sdk_rest_xml(service_info, service_name, action, input_data):
    """Dispatch an aws-sdk integration call to a REST-XML protocol service."""
    import xml.etree.ElementTree as ET
    from urllib.parse import quote, urlencode

    from ministack import app

    service_key = service_info.get("service_key", service_name)
    handler = app.SERVICE_HANDLERS.get(service_key)
    if not handler:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_key}' is not available in MiniStack",
        )

    pascal_action = action[0].upper() + action[1:] if action else action
    op_specs = _REST_XML_OP_SPECS.get(service_key) or {}
    spec = op_specs.get(pascal_action)
    if not spec:
        covered = ", ".join(sorted(op_specs)) or "no operations"
        raise _ExecutionError(
            "States.Runtime",
            f"aws-sdk:{service_name}:{action} is not yet implemented in MiniStack "
            f"(rest-xml dispatcher covers: {covered})",
        )

    input_data = input_data or {}
    method = spec["method"]
    path = _rest_xml_substitute_path(spec["path"], input_data, spec)

    # S3 handler routes by the query_params dict, not by parsing the path —
    # so build the dict and ALSO append a query string for handlers that
    # inspect the raw path. Both forms stay in sync.
    query_dict = {}
    query_pairs = []
    for key, qname in (spec.get("query_params") or {}).items():
        if key in input_data and input_data[key] is not None:
            query_dict[qname] = str(input_data[key])
            query_pairs.append((qname, str(input_data[key])))
    for qname, qvalue in spec.get("static_query") or ():
        query_dict[qname] = qvalue
        query_pairs.append((qname, qvalue))
    if query_pairs:
        path_with_query = f"{path}?{urlencode(query_pairs, quote_via=quote)}"
    else:
        path_with_query = path

    headers = {
        "host": f"{service_key}.{REGION}.amazonaws.com",
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential=test/20260101/{REGION}/{service_key}/aws4_request"
        ),
    }
    for key, hname in (spec.get("header_params") or {}).items():
        if key in input_data and input_data[key] is not None:
            headers[hname.lower()] = str(input_data[key])

    body = b""
    body_field = spec.get("body_field")
    if body_field and body_field in input_data:
        wrapper = spec.get("body_wrapper")
        root_name = wrapper or spec.get("body_root", body_field)
        payload = {body_field: input_data[body_field]} if wrapper else input_data[body_field]
        # SDK-convention names have to go out as wire names: route53 ignores <Ttl> and stores no TTL.
        payload = _convert_params_to_api_names(payload)
        body = _rest_xml_build_body(root_name, payload, spec.get("list_members"),
                                    spec.get("body_xmlns"))
        headers["content-type"] = "application/xml"
        headers["content-length"] = str(len(body))

    # S3's path parser splits on "/" without stripping the query string —
    # passing the raw path with "?..." would treat "?list-type=2" as part of
    # the bucket name. Send the query-less path; the dict is the source of
    # truth for query routing.
    # Scheduled on the serving loop — see _dispatch_aws_sdk_json.
    status, resp_headers, resp_body = app.call_service_handler_sync(
        handler, method, path, headers, body, query_dict)

    decoded = resp_body.decode("utf-8") if isinstance(resp_body, bytes) else (resp_body or "")
    norm_resp_headers = {k.lower(): v for k, v in (resp_headers or {}).items()}

    if status >= 400:
        # Same shape as before for S3 ("S3.S3Exception", "S3 returned status 404") without
        # hardcoding it: the prefix map already knows what each service is called.
        prefix = _AWS_SDK_ERROR_PREFIX.get(service_name, service_name.capitalize())
        code = f"{prefix}Exception"
        message = decoded or f"{prefix} returned status {status}"
        if decoded:
            try:
                err_root = ET.fromstring(decoded)
                # Route 53 nests Code/Message under <Error> with a default xmlns, so match local
                # names anywhere rather than find("Code").
                found = {}
                for el in err_root.iter():
                    local = el.tag.split("}")[-1] if "}" in el.tag else el.tag
                    if local in ("Code", "Message") and local not in found and el.text:
                        found[local] = el.text
                code = found.get("Code", code)
                message = found.get("Message", message)
            except ET.ParseError:
                pass
        # Named after the SDK exception class: S3.NoSuchBucketException.
        if not code.endswith("Exception"):
            code += "Exception"
        raise _ExecutionError(_prefix_sdk_error(service_name, code), message)

    result = {}
    if decoded.strip():
        try:
            root = ET.fromstring(decoded)
            _, parsed = _xml_element_to_dict(root)
            if isinstance(parsed, dict):
                result = parsed
            elif parsed in (None, ""):
                result = {}
            else:
                result = {"Result": parsed}
        except ET.ParseError:
            result = {}

    for hname, output_key in (spec.get("header_outputs") or {}).items():
        if hname in norm_resp_headers:
            value = norm_resp_headers[hname]
            if output_key in ("ContentLength",):
                try:
                    value = int(value)
                except (TypeError, ValueError):
                    pass
            elif output_key == "DeleteMarker":
                value = str(value).lower() == "true"
            result[output_key] = value

    result = _s3_normalize_lists(result, spec.get("list_fields") or ())

    converted = _convert_keys_to_sfn_convention(result)

    # User metadata keys are returned verbatim by AWS (S3 lowercases them on
    # write), so they must be attached AFTER the SFN key conversion — running
    # them through _api_name_to_sfn_key would turn "shardcount" into
    # "Shardcount" and break $.Metadata.<key> paths.
    if spec.get("metadata_output"):
        converted["Metadata"] = {
            hname[len("x-amz-meta-"):]: value
            for hname, value in norm_resp_headers.items()
            if hname.startswith("x-amz-meta-")
        }

    return converted


def _invoke_aws_sdk_integration(resource, input_data):
    """Dispatch arn:aws:states:::aws-sdk:<service>:<action> to the target MiniStack service."""
    # Parse service and action from ARN
    parts = resource.replace(".sync", "").replace(".waitForTaskToken", "").split(":")
    # arn:aws:states:::aws-sdk:<service>:<action>
    # parts after split: ['arn', 'aws', 'states', '', '', 'aws-sdk', '<service>', '<action>']
    if len(parts) < 8 or parts[5] != "aws-sdk":
        raise _ExecutionError("States.Runtime", f"Invalid aws-sdk resource ARN: {resource}")
    service_name = parts[6].lower()
    action = parts[7]

    service_info = _AWS_SDK_SERVICE_MAP.get(service_name)
    if not service_info:
        raise _ExecutionError(
            "States.Runtime",
            f"Service '{service_name}' is not supported in MiniStack aws-sdk integrations",
        )

    protocol = service_info["protocol"]
    if protocol == "json":
        return _dispatch_aws_sdk_json(service_info, service_name, action, input_data)
    elif protocol == "query":
        return _dispatch_aws_sdk_query(service_info, service_name, action, input_data)
    elif protocol == "rest-json":
        return _dispatch_aws_sdk_rest_json(service_info, service_name, action, input_data)
    elif protocol == "rest-xml":
        return _dispatch_aws_sdk_rest_xml(service_info, service_name, action, input_data)
    elif protocol == "rest" and service_name == "lambda":
        return _dispatch_aws_sdk_lambda_rest(service_info, service_name, action, input_data)
    elif protocol == "rest" and service_name == "scheduler":
        return _dispatch_aws_sdk_scheduler_rest(service_info, service_name, action, input_data)
    elif protocol == "rest" and service_name == "opensearch":
        return _dispatch_aws_sdk_opensearch_rest(service_info, service_name, action, input_data)
    else:
        raise _ExecutionError(
            "States.Runtime",
            f"aws-sdk integration for {protocol}-protocol service '{service_name}' "
            "is not yet implemented; use native service integrations instead",
        )


def _invoke_events_put_events(resource, input_data):
    """arn:aws:states:::events:putEvents — actually publish to EventBridge.

    Without this the task fell through to the passthrough at the end of
    _invoke_resource: it reported SUCCEEDED but never delivered the event, so a
    state machine that emits notifications completed green while the target
    never fired.
    """
    try:
        from ministack.services import eventbridge
    except ImportError:
        logger.warning("eventbridge module unavailable; returning passthrough")
        return input_data
    _put_events_denial(input_data)
    status, _, body = eventbridge._put_events(input_data)
    result = json.loads(body) if body else {}
    if status >= 400:
        raise _ExecutionError(
            result.get("__type", "EventBridge.EventBridgeException"),
            result.get("message", ""),
        )
    return result


def _put_events_denial(input_data):
    """Under AUTH=true, fail the task as AWS does when the execution role's policies do not allow the put on a bus."""
    from ministack.app import AUTH
    role_arn = _execution_role_arn.get()
    if not AUTH or not role_arn:
        return
    from ministack.core.iam_actions import eventbridge_entry_checks, identity_denial_message
    from ministack.core.iam_evaluator import EvalContext, _gather_role_policies, evaluate

    account, region = get_account_id(), get_region()
    role = role_arn.rsplit("/", 1)[-1]
    principal = f"arn:aws:sts::{account}:assumed-role/{role}/{new_uuid().replace('-', '')}"
    policies = _gather_role_policies(role, account)
    for bus_arn, entry_context in eventbridge_entry_checks(json.dumps(input_data).encode(), region, account):
        ctx = EvalContext(principal_arn=principal, principal_type="AssumedRole", principal_account=account,
                          action="events:PutEvents", resource_arn=bus_arn, region=region,
                          service_context=entry_context)
        decision = evaluate(ctx, policies).decision
        if decision != "Allow":
            raise _ExecutionError(
                "EventBridge.AmazonEventBridgeException",
                identity_denial_message("events:PutEvents", principal, bus_arn, decision == "Deny")
                + f" (Service: AmazonEventBridge; Status Code: 400; Error Code: AccessDeniedException; "
                f"Request ID: {new_uuid()}; Proxy: null)")


_HTTP_TASK_METHODS = ("GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS")
_HTTP_TASK_TIMEOUT_SECONDS = 60
_HTTP_TASK_MAX_RESPONSE_BYTES = 262144
_HTTP_TASK_ALLOWED_FIELDS = frozenset({
    "ApiEndpoint", "Method", "Authentication", "InvocationConfig",
    "Headers", "QueryParameters", "RequestBody", "Transform",
})
_HTTP_TASK_ARRAY_FORMATS = ("INDICES", "BRACKETS", "REPEAT", "COMMAS")
# Exhaustive printable-ASCII sweep on real AWS (2026-11-24, us-west-2): only '%' and ':' are rejected in header names.
_HTTP_TASK_ILLEGAL_HEADER_CHARS = ("%", ":")
# Real AWS ConnectionArns carry a trailing /<uuid>; MiniStack's eventbridge.create_connection omits it, so accept both.
_HTTP_TASK_CONN_ARN_RE = re.compile(
    r"^arn:aws[a-z-]*:events:([a-z0-9-]+):(\d{12}):connection/[^/\s]+(?:/[^/\s]+)?$"
)
# Headers Step Functions rejects during schema validation: ValidateStateMachineDefinition,
# CreateStateMachine, UpdateStateMachine, TestState (for static Parameters), and at runtime
# inside the wrapped "The Parameters '...' could not be used to start the Task: [...]" error.
_HTTP_TASK_SCHEMA_DENIED_HEADERS = frozenset({
    "authorization", "connection", "content-md5", "expect", "host", "max-forwards", "proxy-authenticate", "server",
    "te", "trailer", "transfer-encoding", "upgrade", "via", "www-authenticate",
})
_HTTP_TASK_DENIED_HEADER_PREFIXES = ("x-amz-", "x-amzn-", "x-forwarded-")
# Headers Step Functions accepts in a state machine definition but rejects at runtime with a
# bare States.Runtime cause "The 'Headers' field contains unsupported values: [...]"
# (AWS capture 2026-11-22, us-west-2).
_HTTP_TASK_RUNTIME_DENIED_HEADERS = frozenset({
    "a-im", "accept-charset", "accept-datetime", "accept-encoding", "cache-control", "content-encoding", "date",
    "forwarded", "from", "http2-settings", "origin", "pragma", "proxy-authorization", "referer", "warning",
})


def _is_jsonata_expr(value):
    return isinstance(value, str) and value.startswith("{%") and value.endswith("%}")


def _http_task_headers_error(headers, *, static=False, jsonata=False) -> str | None:
    """First schema error for an HTTP Task's Headers field, or None (AWS capture 2026-11-22, us-west-2)."""
    if headers is None:
        return None
    if static and jsonata and _is_jsonata_expr(headers):
        return None
    if not isinstance(headers, dict):
        return "The value of the field 'Headers' has an invalid format"
    denied = []
    for key, val in headers.items():
        if static and not jsonata and isinstance(key, str) and key.endswith(".$"):
            continue
        if static and jsonata and _is_jsonata_expr(val):
            continue
        if not isinstance(key, str) or not key.strip():
            return "The 'Headers' field cannot contain empty keys."
        if val is None:
            return "The 'Headers' field cannot contain null values."
        if isinstance(val, dict):
            return "The 'Headers' field cannot contain nested values."
        if isinstance(val, list):
            if any(isinstance(item, (dict, list)) for item in val):
                return "The 'Headers' field cannot contain nested values."
            if any(not isinstance(item, str) for item in val):
                return "'Header' values must be strings or arrays of strings."
            texts = [key, *val]
        elif not isinstance(val, str):
            return "'Header' values must be strings or arrays of strings."
        else:
            texts = [key, val]
        # AWS schema-validates Headers as printable US-ASCII and RFC 7230 token names (captures 2026-11-24).
        if any(ord(ch) > 127 for text in texts for ch in text):
            return "The 'Headers' field must only contain US-ASCII characters"
        if any(ord(ch) < 32 or ord(ch) == 127 for text in texts for ch in text):
            return "The 'Headers' field must not contain control characters"
        trimmed = key.strip()
        bad_chars = [ch for ch in _HTTP_TASK_ILLEGAL_HEADER_CHARS if ch in trimmed]
        if bad_chars:
            return f"The 'Headers' field name must not contain illegal characters [{', '.join(bad_chars)}]"
        if " " in trimmed:
            return "The 'Headers' field name must not contain illegal whitespace"
        lower = trimmed.lower()
        if lower in _HTTP_TASK_SCHEMA_DENIED_HEADERS or lower.startswith(_HTTP_TASK_DENIED_HEADER_PREFIXES):
            if lower not in denied:
                denied.append(lower)
    if denied:
        return f"The 'Headers' field contains unsupported values: [{', '.join(denied)}]"
    return None


def _http_task_transform_error(transform, *, static=False, jsonata=False) -> str | None:
    """Schema error for an HTTP Task's Transform field, or None (AWS capture 2026-11-24, us-west-2)."""
    if transform is None:
        return None
    if static and jsonata and _is_jsonata_expr(transform):
        return None
    if not isinstance(transform, dict):
        return "The value of the field 'Transform' has an invalid format"

    def base_key(k):
        return k[:-2] if (static and not jsonata and isinstance(k, str) and k.endswith(".$")) else k

    def skipped(obj, name):
        if not static:
            return False
        if not jsonata and f"{name}.$" in obj and name not in obj:
            return True
        if jsonata and name in obj and _is_jsonata_expr(obj[name]):
            return True
        return False

    for k in transform:
        if base_key(k) not in ("RequestBodyEncoding", "RequestEncodingOptions"):
            return "The value of the field 'Transform' has an invalid format"
    if "RequestBodyEncoding" in transform and not skipped(transform, "RequestBodyEncoding"):
        if transform["RequestBodyEncoding"] not in (None, "NONE", "URL_ENCODED"):
            return "The value of the field 'Transform' has an invalid format"
    if "RequestEncodingOptions" in transform and not skipped(transform, "RequestEncodingOptions"):
        opts = transform["RequestEncodingOptions"]
        if opts is not None:
            if not isinstance(opts, dict):
                return "The value of the field 'Transform' has an invalid format"
            for k in opts:
                if base_key(k) != "ArrayFormat":
                    return "The value of the field 'Transform' has an invalid format"
            if "ArrayFormat" in opts and not skipped(opts, "ArrayFormat"):
                if opts["ArrayFormat"] not in (None, *_HTTP_TASK_ARRAY_FORMATS):
                    return "The value of the field 'Transform' has an invalid format"
    return None


def _http_task_schema_errors(params, *, static=False, jsonata=False) -> list[str]:
    """Schema-level errors for an HTTP Task's Parameters or Arguments (AWS captures 2026-11-22 & 2026-11-24)."""
    import urllib.parse

    if not isinstance(params, dict):
        if static:
            return []
        return [
            "The field 'ApiEndpoint' is required but was missing",
            "The field 'Method' is required but was missing",
        ]

    def has_field(obj, name):
        return name in obj or (static and not jsonata and f"{name}.$" in obj)

    def static_skip(obj, name):
        if not static:
            return False
        if not jsonata and f"{name}.$" in obj and name not in obj:
            return True
        if jsonata and name in obj and _is_jsonata_expr(obj[name]):
            return True
        return False

    missing = []
    if not has_field(params, "ApiEndpoint"):
        missing.append("The field 'ApiEndpoint' is required but was missing")
    if not has_field(params, "Method"):
        missing.append("The field 'Method' is required but was missing")
    if missing:
        return missing

    if not static_skip(params, "Method"):
        method_val = params.get("Method")
        if not (static and method_val is None) and method_val not in _HTTP_TASK_METHODS:
            return ["The value of the field 'Method' must be one of [GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS]"]

    errors = []
    for k in params:
        if static and not jsonata and isinstance(k, str) and k.endswith(".$"):
            continue
        if static and jsonata and _is_jsonata_expr(params[k]):
            continue
        if k not in _HTTP_TASK_ALLOWED_FIELDS:
            errors.append(f'The field "{k}" is not supported by Step Functions')

    if "Headers" in params and not static_skip(params, "Headers"):
        hdr_err = _http_task_headers_error(params["Headers"], static=static, jsonata=jsonata)
        if hdr_err:
            errors.append(hdr_err)

    if "Transform" in params and not static_skip(params, "Transform"):
        tr_err = _http_task_transform_error(params["Transform"], static=static, jsonata=jsonata)
        if tr_err:
            errors.append(tr_err)

    if not static_skip(params, "ApiEndpoint"):
        endpoint = params.get("ApiEndpoint")
        if static and endpoint is None:
            pass
        elif not isinstance(endpoint, str):
            errors.append("The value for the field 'ApiEndpoint' must be a STRING")
        elif not endpoint:
            errors.append("The value for the 'ApiEndpoint' field cannot be empty")
        else:
            url = urllib.parse.urlsplit(endpoint)
            if not url.scheme or not url.netloc:
                errors.append("The value for the 'ApiEndpoint' field is not valid")
            elif url.scheme not in ("http", "https"):
                errors.append("The value for the 'ApiEndpoint' field must have the scheme 'https'")
            elif url.query:
                errors.append("The value for the 'ApiEndpoint' field must not contain query parameters")

    has_inv = (params.get("InvocationConfig") is not None) or (
        static and not jsonata and "InvocationConfig.$" in params
    )
    has_auth = (params.get("Authentication") is not None) or (
        static and not jsonata and "Authentication.$" in params
    )
    if has_inv and has_auth:
        errors.append("The field 'InvocationConfig' cannot be used with 'Authentication'")
    elif not has_inv and not has_auth:
        errors.append("The field must contain exactly one of 'InvocationConfig' or 'Authentication'")
        errors.append("The field 'InvocationConfig.ConnectionArn' is required but was missing")
    else:
        auth_key = "InvocationConfig" if has_inv else "Authentication"
        if not static_skip(params, auth_key):
            auth_obj = params.get(auth_key)
            if not isinstance(auth_obj, dict):
                errors.append("The field 'InvocationConfig.ConnectionArn' is required but was missing")
            else:
                extra_auth = [
                    k for k in auth_obj
                    if (k[:-2] if (static and not jsonata and isinstance(k, str) and k.endswith(".$")) else k)
                    != "ConnectionArn"
                ]
                if extra_auth:
                    errors.append(f"The value of the field '{auth_key}' has an invalid format")
                elif not static_skip(auth_obj, "ConnectionArn"):
                    if not has_field(auth_obj, "ConnectionArn") or auth_obj.get("ConnectionArn") is None:
                        errors.append(f"The field '{auth_key}.ConnectionArn' is required but was missing")
                    elif not isinstance(auth_obj.get("ConnectionArn"), str):
                        errors.append(f"The value of the field '{auth_key}' has an invalid format")
                    elif not auth_obj["ConnectionArn"]:
                        errors.append("The value for the 'ConnectionArn' field must have a minimum length of 1")
                    else:
                        m = _HTTP_TASK_CONN_ARN_RE.match(auth_obj["ConnectionArn"])
                        if not m:
                            errors.append("The value for the 'ConnectionArn' field is not valid")
                        elif m.group(1) != get_region():
                            errors.append(
                                f"The value for the 'ConnectionArn' field has region {m.group(1)} "
                                f"but must be the same region as the state machine ({get_region()})"
                            )

    return errors


def _http_task_state_diagnostics(state, state_path, query_language) -> list:
    if state.get("Type") != "Task" or state.get("Resource") != "arn:aws:states:::http:invoke":
        return []
    ql = state.get("QueryLanguage") or query_language
    is_jsonata = ql == "JSONata"
    field = "Arguments" if is_jsonata else "Parameters"
    if field not in state:
        if is_jsonata:
            return []
        return [{"severity": "ERROR", "code": "SCHEMA_VALIDATION_FAILED",
                 "message": "Parameters field is required for resource ARN: arn:aws:states:::http:invoke",
                 "location": f"{state_path}/Resource"}]
    params = state.get(field)
    if is_jsonata and _is_jsonata_expr(params):
        return []
    return [
        {"severity": "ERROR", "code": "SCHEMA_VALIDATION_FAILED",
         "message": message, "location": f"{state_path}/{field}"}
        for message in _http_task_schema_errors(params, static=True, jsonata=is_jsonata)
    ]


def _http_task_tree_diagnostics(states, states_path, query_language) -> list:
    out = []
    for name, state in states.items():
        if not isinstance(state, dict):
            continue
        state_path = f"{states_path}/{_pointer(name)}"
        out.extend(_http_task_state_diagnostics(state, state_path, query_language))
        state_ql = state.get("QueryLanguage") or query_language
        if state.get("Type") == "Parallel" and isinstance(state.get("Branches"), list):
            for idx, branch in enumerate(state["Branches"]):
                if isinstance(branch, dict) and isinstance(branch.get("States"), dict):
                    out.extend(_http_task_tree_diagnostics(
                        branch["States"], f"{state_path}/Branches[{idx}]/States",
                        branch.get("QueryLanguage") or state_ql))
        elif state.get("Type") == "Map":
            for sub_key in ("ItemProcessor", "Iterator"):
                sub = state.get(sub_key)
                if isinstance(sub, dict) and isinstance(sub.get("States"), dict):
                    out.extend(_http_task_tree_diagnostics(
                        sub["States"], f"{state_path}/{sub_key}/States",
                        sub.get("QueryLanguage") or state_ql))
    return out
# Step Functions' own phrase for a status code: the StatusText of a result and the Cause of a failed call. It is not
# the phrase the server sent, and a code that is not here (418, 599) has none.
_HTTP_TASK_STATUS_TEXT = {
    200: "OK", 201: "Created", 202: "Accepted", 203: "Non Authoritative Information", 204: "No Content",
    205: "Reset Content", 206: "Partial Content", 207: "Multi-Status", 208: "Already Reported", 226: "IM Used",
    300: "Multiple Choices", 301: "Moved Permanently", 302: "Moved Temporarily", 303: "See Other",
    304: "Not Modified", 305: "Use Proxy", 307: "Temporary Redirect", 308: "Permanent Redirect",
    400: "Bad Request", 401: "Unauthorized", 402: "Payment Required", 403: "Forbidden", 404: "Not Found",
    405: "Method Not Allowed", 406: "Not Acceptable", 407: "Proxy Authentication Required", 408: "Request Timeout",
    409: "Conflict", 410: "Gone", 411: "Length Required", 412: "Precondition Failed", 413: "Request Too Long",
    414: "Request-URI Too Long", 415: "Unsupported Media Type", 416: "Requested Range Not Satisfiable",
    417: "Expectation Failed", 420: "Method Failure", 421: "Misdirected Request", 422: "Unprocessable Content", 423: "Locked",
    424: "Failed Dependency", 425: "Too Early", 426: "Upgrade Required", 428: "Precondition Required",
    429: "Too Many Requests", 431: "Request Header Fields Too Large", 451: "Unavailable For Legal Reasons",
    500: "Internal Server Error", 501: "Not Implemented", 502: "Bad Gateway", 503: "Service Unavailable",
    504: "Gateway Timeout", 505: "Http Version Not Supported", 506: "Variant Also Negotiates",
    507: "Insufficient Storage", 508: "Loop Detected", 510: "Not Extended", 511: "Network Authentication Required",
}


def _http_task_query_pairs(key, value, array_format="INDICES"):
    """One QueryParameters / URL_ENCODED entry as (name, text) pairs."""
    if isinstance(value, dict):
        for name, item in value.items():
            yield from _http_task_query_pairs(f"{key}[{name}]", item, array_format)
    elif isinstance(value, list):
        if array_format == "COMMAS":
            yield key, ",".join(
                item if isinstance(item, str) else json.dumps(item, separators=(",", ":")) for item in value
            )
        elif array_format == "BRACKETS":
            for item in value:
                yield from _http_task_query_pairs(f"{key}[]", item, array_format)
        elif array_format == "REPEAT":
            for item in value:
                yield from _http_task_query_pairs(key, item, array_format)
        else:
            for index, item in enumerate(value):
                yield from _http_task_query_pairs(f"{key}[{index}]", item, array_format)
    else:
        yield key, value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))


def _http_task_form_encode(value, array_format="INDICES") -> str:
    import urllib.parse

    if isinstance(value, dict):
        items = value.items()
    elif isinstance(value, list):
        items = ((str(i), item) for i, item in enumerate(value))
    else:
        return ""
    pairs = [pair for name, item in items for pair in _http_task_query_pairs(name, item, array_format)]
    return "&".join(
        f"{urllib.parse.quote(name, safe='')}={urllib.parse.quote(text, safe='')}" for name, text in pairs
    )


def _invoke_http_endpoint(resource, input_data, *, trace=None, reveal_secrets=False):
    """arn:aws:states:::http:invoke — call an HTTP API through an EventBridge connection.

    Where MiniStack differs from AWS on purpose: AWS takes only an https ApiEndpoint on a public domain name with no
    port, and refuses http, an IP address, localhost and a port. A local API is none of those, so they are accepted
    here, as API destinations accept them. ConnectionArn also accepts MiniStack's name-only format alongside AWS's
    /<uuid> format.
    """
    import codecs
    import socket
    import urllib.error
    import urllib.parse
    import urllib.request

    from ministack.services import eventbridge

    def parameter_error(message):
        parameters = json.dumps(input_data, separators=(",", ":"))
        return _ExecutionError(
            "States.Runtime", f"The Parameters '{parameters}' could not be used to start the Task: [{message}]")

    if isinstance(input_data, dict):
        null_required = [f for f in ("ApiEndpoint", "Method") if f in input_data and input_data[f] is None]
        if null_required:
            raise _ExecutionError("States.Runtime", f"Required fields [{', '.join(null_required)}] are missing.")

    schema_errors = _http_task_schema_errors(input_data)
    if schema_errors:
        raise parameter_error(", ".join(schema_errors))
    task_headers = input_data.get("Headers") or {}
    runtime_denied = list(dict.fromkeys(
        name.lower() for name in task_headers if name.lower() in _HTTP_TASK_RUNTIME_DENIED_HEADERS
    ))
    if runtime_denied:
        raise _ExecutionError(
            "States.Runtime",
            f"The 'Headers' field contains unsupported values: [{', '.join(runtime_denied)}]",
        )

    url = urllib.parse.urlsplit(input_data["ApiEndpoint"])
    raw_path = url.path or "/"
    encoded_path = urllib.parse.quote(raw_path, safe="/:@!$&'()*+,-._~")
    base_endpoint = urllib.parse.urlunsplit((url.scheme, url.netloc, encoded_path, "", ""))
    auth_cfg = input_data.get("InvocationConfig") or input_data.get("Authentication")
    conn_arn = auth_cfg["ConnectionArn"]
    # QueryParameters accepts an object or array (0=v0&1=v1); other shapes are ignored (AWS capture 2026-11-24).
    raw_qp = input_data.get("QueryParameters")
    if isinstance(raw_qp, dict):
        task_query = raw_qp
    elif isinstance(raw_qp, list):
        task_query = {str(i): v for i, v in enumerate(raw_qp)}
    else:
        task_query = {}

    # arn:aws:events:<region>:<account>:connection/<name>[/<uuid>]
    conn_name = conn_arn.split(":connection/", 1)[-1].split("/", 1)[0]
    conn = eventbridge._connections.get(conn_name)
    if conn is None:
        raise _ExecutionError("Events.ConnectionResource.ResourceNotFound", "Connection resource not found.")
    if conn.get("ConnectionState") != "AUTHORIZED":
        raise _ExecutionError(
            "Events.ConnectionResource.InvalidConnectionState",
            "Connection resource is not authorized. This is likely a configuration issue with your connection.")

    # The connection's own parameters win over the task's, for a header whatever its case.
    invocation = (conn.get("AuthParameters") or {}).get("InvocationHttpParameters") or {}
    conn_query = eventbridge._connection_params_map(invocation.get("QueryStringParameters"))
    conn_body = eventbridge._connection_params_map(invocation.get("BodyParameters"))
    fixed_headers = [
        ("User-Agent", f"Amazon|StepFunctions|HttpInvoke|{get_region()}"),
        ("Range", "bytes=0-262144"),
    ]
    fixed_lower = {"user-agent", "range"}
    # A task cannot replace User-Agent or Range; leading/trailing whitespace on keys is trimmed.
    task_hdr_pairs = [
        (name.strip(), ", ".join(value) if isinstance(value, list) else value)
        for name, value in task_headers.items()
        if name.strip().lower() not in fixed_lower
    ]
    conn_hdr_map = {
        name.lower(): (name, value)
        for name, value in eventbridge._connection_params_map(invocation.get("HeaderParameters")).items()
        if name.lower() not in fixed_lower
    }

    has_task_body = "RequestBody" in input_data
    task_body = input_data.get("RequestBody")
    if conn_body:
        if has_task_body and not isinstance(task_body, dict):
            raise _ExecutionError(
                "States.Runtime", "Cannot merge connection body authorization parameters with request body.")
        body = {**(task_body if has_task_body else {}), **conn_body}
        has_body_to_send = True
    else:
        body = task_body
        has_body_to_send = has_task_body

    transform = input_data.get("Transform") or {}
    url_encoded = isinstance(transform, dict) and transform.get("RequestBodyEncoding") == "URL_ENCODED"
    array_format = (
        ((transform.get("RequestEncodingOptions") or {}).get("ArrayFormat") or "INDICES")
        if isinstance(transform, dict)
        else "INDICES"
    )

    def serialize_body(val):
        if url_encoded and isinstance(val, (dict, list)):
            return _http_task_form_encode(val, array_format)
        if isinstance(val, str):
            return val
        return json.dumps(val, separators=(",", ":"))

    data = None
    body_text = None
    task_body_text = None
    default_content_type = None
    if has_body_to_send:
        body_text = serialize_body(body)
        data = body_text.encode("utf-8")
        default_content_type = (
            "application/json; charset=UTF-8" if (has_task_body and isinstance(task_body, dict)) else "*/*; charset=UTF-8"
        )
        task_body_text = serialize_body(task_body if has_task_body else {})

    def build_url_pairs(pairs):
        if not pairs:
            return base_endpoint
        encoded = "&".join(
            f"{urllib.parse.quote(name, safe='')}={urllib.parse.quote(text, safe='')}" for name, text in pairs
        )
        return f"{base_endpoint}?{encoded}"

    task_query_pairs = [
        pair for name, value in task_query.items() for pair in _http_task_query_pairs(name, value)
    ]
    conn_query_pairs = [
        pair for name, value in conn_query.items() for pair in _http_task_query_pairs(name, value)
    ]
    conn_query_keys = {name for name, _ in conn_query_pairs}
    task_endpoint = build_url_pairs(task_query_pairs)
    endpoint = build_url_pairs([p for p in task_query_pairs if p[0] not in conn_query_keys] + conn_query_pairs)
    token_key = (get_account_id(), get_region(), conn_name)
    is_oauth = conn.get("AuthorizationType") == "OAUTH_CLIENT_CREDENTIALS"

    def send(auth_headers):
        auth_hdr_map = {
            name.lower(): (name, value)
            for name, value in auth_headers.items()
            if name.lower() not in fixed_lower
        }
        task_trace_dict = {name: [value] for name, value in task_hdr_pairs}
        for name, value in fixed_headers:
            task_trace_dict[name] = [value]

        wire_trace_dict = {
            name: [value]
            for name, value in task_hdr_pairs
            if name.lower() not in conn_hdr_map and name.lower() not in auth_hdr_map
        }
        for low, (name, value) in conn_hdr_map.items():
            if low not in auth_hdr_map:
                wire_trace_dict[name] = [value]
        for name, value in auth_hdr_map.values():
            wire_trace_dict[name] = [value]
        for name, value in fixed_headers:
            wire_trace_dict[name] = [value]

        if trace is not None:
            # TestState TRACE omits all connection-supplied headers, query params, and body params unless
            # revealSecrets=True, and does not list the auto-defaulted Content-Type (AWS capture 2026-11-24, us-west-2).
            shown_headers = wire_trace_dict if reveal_secrets else task_trace_dict
            req_trace = {
                "protocol": url.scheme,
                "method": input_data["Method"],
                "url": endpoint if reveal_secrets else task_endpoint,
                "headers": json.dumps(shown_headers, separators=(",", ":")),
            }
            shown_body = body_text if reveal_secrets else task_body_text
            if shown_body is not None:
                req_trace["body"] = shown_body
            trace["request"] = req_trace

        conn_denied = [
            low for low in conn_hdr_map
            if low not in auth_hdr_map and (
                low in _HTTP_TASK_RUNTIME_DENIED_HEADERS
                or low in _HTTP_TASK_SCHEMA_DENIED_HEADERS
                or low.startswith(_HTTP_TASK_DENIED_HEADER_PREFIXES)
            )
        ]
        if conn_denied:
            raise _ExecutionError(
                "States.Runtime",
                f"The 'Headers' field contains unsupported values: [{', '.join(conn_denied)}]",
            )

        if any(name.lower() == "content-length" for name in wire_trace_dict) or (
            input_data["Method"] == "OPTIONS" and data is not None
        ):
            raise _ExecutionError(
                "States.Runtime", "AWS Step Functions experienced an internal failure while calling the service http"
            )

        # Collapse duplicate-case task headers with ',' for urllib (matches AWS wire behavior on {"X-Dup":"1","x-dup":"2"}).
        wire_by_lower = {}
        for name, value in task_hdr_pairs:
            low = name.lower()
            if low in conn_hdr_map or low in auth_hdr_map:
                continue
            if low in wire_by_lower:
                prev_name, prev_val = wire_by_lower[low]
                wire_by_lower[low] = (prev_name, f"{prev_val},{value}")
            else:
                wire_by_lower[low] = (name, value)
        for low, pair in conn_hdr_map.items():
            if low not in auth_hdr_map:
                wire_by_lower[low] = pair
        for low, pair in auth_hdr_map.items():
            wire_by_lower[low] = pair
        for name, value in fixed_headers:
            wire_by_lower[name.lower()] = (name, value)

        req_headers = dict(wire_by_lower.values())
        if default_content_type and "content-type" not in wire_by_lower:
            req_headers["Content-Type"] = default_content_type
        def read_capped(resp):
            import http.client

            limit = _HTTP_TASK_MAX_RESPONSE_BYTES + 1
            chunks = []
            total = 0
            while total < limit:
                chunk = resp.read(min(65536, limit - total))
                if not chunk:
                    remaining = getattr(resp, "length", None)
                    if remaining is None:
                        remaining = getattr(getattr(resp, "fp", None), "length", None)
                    if remaining is not None and remaining > 0:
                        raise http.client.IncompleteRead(b"".join(chunks), remaining)
                    break
                chunks.append(chunk)
                total += len(chunk)
            return b"".join(chunks)

        request = urllib.request.Request(endpoint, data=data, method=input_data["Method"], headers=req_headers)
        try:
            try:
                with eventbridge._http_open(request, timeout=_HTTP_TASK_TIMEOUT_SECONDS) as response:
                    return response.status, response.headers, read_capped(response)
            except urllib.error.HTTPError as exc:
                return exc.code, exc.headers, read_capped(exc)
        except OSError as exc:
            reason = getattr(exc, "reason", exc)
            if isinstance(reason, socket.gaierror):
                raise _ExecutionError(
                    "States.Http.IpError", f"Unable to resolve domain '{url.hostname}' to IpV4 address.") from None
            if isinstance(reason, TimeoutError):
                raise _ExecutionError("States.Http.Socket", "Request timed out.") from None
            # AWS cannot reach a closed local port (it refuses localhost and ports), so it has no answer to copy here.
            raise _ExecutionError("States.Http.Socket", str(reason)) from None
        except Exception as exc:
            raise _ExecutionError("States.Http.Socket", str(exc)) from None

    try:
        auth_headers = eventbridge._connection_auth_headers(conn, token_key)
    except Exception:
        eventbridge._evict_oauth_token(conn_name)
        raise _ExecutionError(
            "Events.ConnectionResource.InvalidConnectionState",
            "Connection resource is not authorized. This is likely a configuration issue with your connection.",
        ) from None

    status, response_headers, raw = send(auth_headers)
    if status == 401 and is_oauth:
        # On 401 with OAuth, real AWS retries once and triggers EventBridge token refresh rather than immediately
        # deauthorizing the connection (AWS capture 2026-11-24, us-west-2). Refresh synchronously here, matching
        # EventBridge API destinations.
        try:
            refreshed = eventbridge._connection_auth_headers(conn, token_key, force_refresh=True)
        except Exception:
            eventbridge._evict_oauth_token(conn_name)
        else:
            status, response_headers, raw = send(refreshed)

    if len(raw) > _HTTP_TASK_MAX_RESPONSE_BYTES:
        raise _ExecutionError(
            "States.DataLimitExceeded",
            "The state/task 'http' returned a result with a size exceeding the maximum number of bytes service limit.",
        )

    resp_hdr_map = {}
    seen_resp_lower = set()
    for name in response_headers.keys():
        low = name.lower()
        if low not in seen_resp_lower:
            seen_resp_lower.add(low)
            resp_hdr_map[name] = response_headers.get_all(name)

    has_resp_body = input_data["Method"] != "HEAD" and status not in (204, 304)
    raw_ct = response_headers.get("Content-Type")
    raw_media_type = raw_ct.split(";", 1)[0].strip() if raw_ct else ""
    explicit_charset = response_headers.get_content_charset()
    charset_valid = True
    if explicit_charset:
        try:
            codecs.lookup(explicit_charset)
        except LookupError:
            charset_valid = False

    status_text = _HTTP_TASK_STATUS_TEXT.get(status)
    if trace is not None:
        resp_trace = {
            "protocol": url.scheme,
            "statusCode": str(status),
            "headers": json.dumps(resp_hdr_map, separators=(",", ":")),
        }
        if status_text:
            resp_trace["statusMessage"] = status_text
        if has_resp_body and charset_valid:
            # AWS TRACE decodes response.body using the explicit charset, or ASCII with replacement when omitted.
            resp_trace["body"] = raw.decode(explicit_charset or "ascii", errors="replace")
        trace["response"] = resp_trace

    if status == 401 and not is_oauth:
        conn["ConnectionState"] = "DEAUTHORIZED"
        conn["StateReason"] = ("Request failed due to Unauthorized access. Authorization could not be granted "
                               "using the credentials provided in the request.")
        eventbridge._evict_oauth_token(conn_name)
    if not 200 <= status < 300:
        raise _ExecutionError(f"States.Http.StatusCode.{status}", status_text)
    if has_resp_body and not charset_valid:
        raise _ExecutionError(
            "States.Runtime", "AWS Step Functions experienced an internal failure while calling the service http"
        )
    if raw and (
        raw_media_type == "application/octet-stream"
        or raw_media_type.startswith(("image/", "video/", "audio/"))
    ):
        raise _ExecutionError(
            "States.Runtime",
            f"Unsupported response content-type '{raw_ct}'. Please see documentation for list of unsupported content-types.",
        )

    result = {
        "Headers": resp_hdr_map,
        "StatusCode": status,
    }
    if status_text:
        result["StatusText"] = status_text
    if has_resp_body:
        body_bytes = raw
        raw_ce = response_headers.get("Content-Encoding")
        if raw_ce and body_bytes:
            import zlib

            enc = raw_ce.strip()
            if enc == "gzip":
                wbits = 16 + zlib.MAX_WBITS
            elif enc == "deflate":
                wbits = zlib.MAX_WBITS
            elif enc != "br" or brotli is None:
                raise _ExecutionError(
                    "States.Http.InvalidCompressionType",
                    "Invalid Compression type received from the server",
                )
            try:
                if enc == "br":
                    body_bytes = brotli.decompress(body_bytes)
                    over = len(body_bytes) > _HTTP_TASK_MAX_RESPONSE_BYTES
                else:
                    decomp = zlib.decompressobj(wbits)
                    body_bytes = decomp.decompress(body_bytes, _HTTP_TASK_MAX_RESPONSE_BYTES + 1)
                    if len(body_bytes) <= _HTTP_TASK_MAX_RESPONSE_BYTES:
                        body_bytes += decomp.flush(_HTTP_TASK_MAX_RESPONSE_BYTES + 1 - len(body_bytes))
                    over = len(body_bytes) > _HTTP_TASK_MAX_RESPONSE_BYTES or bool(decomp.unconsumed_tail)
            except Exception:
                raise _ExecutionError(
                    "States.Http.FailedToParseResponse", "Failed to parse HTTP response"
                ) from None
            if over:
                raise _ExecutionError(
                    "States.DataLimitExceeded",
                    "The state/task 'http' returned a result with a size exceeding the maximum number of bytes service limit.",
                )
        try:
            decoded = body_bytes.decode(explicit_charset or "utf-8", errors="strict")
        except UnicodeDecodeError:
            raise _ExecutionError(
                "States.Runtime",
                "Response from HTTP request cannot be read as a valid String. "
                "This is likely caused by the response being binary/image/video/audio data.",
            ) from None
        if raw_media_type == "application/json" and decoded != "":
            stripped = decoded.lstrip()
            if not stripped:
                result["ResponseBody"] = None
            else:
                def _reject_constant(token):
                    raise ValueError(f"Unsupported JSON constant: {token}")

                try:
                    parsed, end = json.JSONDecoder(parse_constant=_reject_constant).raw_decode(stripped)
                    if (
                        (isinstance(parsed, (int, float, bool)) or parsed is None)
                        and end < len(stripped)
                        and not stripped[end].isspace()
                        and stripped[end] not in '{["}],:'
                    ):
                        result["ResponseBody"] = decoded
                    else:
                        result["ResponseBody"] = parsed
                except ValueError:
                    result["ResponseBody"] = decoded
        else:
            result["ResponseBody"] = decoded
    if len(json.dumps(result, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > _HTTP_TASK_MAX_RESPONSE_BYTES:
        raise _ExecutionError(
            "States.DataLimitExceeded",
            "The state/task 'http' returned a result with a size exceeding the maximum number of bytes service limit.",
        )
    return result


_SERVICE_DISPATCH = {
    "arn:aws:states:::http:invoke": _invoke_http_endpoint,
    "arn:aws:states:::sqs:sendMessage": _invoke_sqs_send_message,
    "arn:aws:states:::sns:publish": _invoke_sns_publish,
    "arn:aws:states:::events:putEvents": _invoke_events_put_events,
    "arn:aws:states:::dynamodb:putItem": lambda r, d: _invoke_dynamodb("putItem", d),
    "arn:aws:states:::dynamodb:getItem": lambda r, d: _invoke_dynamodb("getItem", d),
    "arn:aws:states:::dynamodb:deleteItem": lambda r, d: _invoke_dynamodb(
        "deleteItem", d
    ),
    "arn:aws:states:::dynamodb:updateItem": lambda r, d: _invoke_dynamodb(
        "updateItem", d
    ),
    "arn:aws:states:::ecs:runTask": _invoke_ecs_run_task,
    "arn:aws:states:::glue:startJobRun": _invoke_glue_start_job_run,
}


def reset():
    _state_machines.clear()
    _executions.clear()
    with _history_page_tokens_lock:
        _history_page_tokens.clear()
    _task_tokens.clear()
    _tags.clear()
    _activities.clear()
    _activity_tasks.clear()
    _state_machine_versions.clear()
    _state_machine_aliases.clear()
    _map_runs.clear()


# ---------------------------------------------------------------------------
# State machine version CRUD
# ---------------------------------------------------------------------------

def _publish_state_machine_version(data):
    """Publish a new version of a state machine.

    The version snapshots the current definition/roleArn/etc. Version
    numbers are monotonic per state machine starting at 1.

    ``revisionId`` (optional) is the AWS optimistic-concurrency
    precondition: if supplied and the state machine's current revisionId
    doesn't match, AWS returns ConflictException. Callers use this to
    refuse publishing a snapshot that has shifted under them.
    """
    arn = data.get("stateMachineArn")
    sm = _state_machines.get(arn)
    if not sm:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {arn} not found", 400)

    # AWS optimistic-concurrency check: the caller can supply a
    # revisionId they last read from the state machine; if it no longer
    # matches, something updated the state machine in between and the
    # caller should re-read before publishing.
    requested_revision = data.get("revisionId")
    if requested_revision and requested_revision != sm.get("revisionId"):
        return error_response_json(
            "ConflictException",
            f"Failed to publish the State Machine version for revision {requested_revision}. "
            f"The current State Machine revision is {sm.get('revisionId')}.",
            400,
        )

    # Bump the per-state-machine high-water mark. AWS never reuses a
    # version number after delete (publish v1, v2, v3, delete v3 →
    # next publish is v4); tracking the mark on the base SM rather
    # than scanning surviving versions preserves that invariant.
    sm["lastVersionNumber"] = sm.get("lastVersionNumber", 0) + 1
    next_number = sm["lastVersionNumber"]

    version_arn = f"{arn}:{next_number}"
    ts = now_iso()
    # Snapshot the current state machine's revisionId into the version
    # so Describe on the version ARN can echo it back.
    snapshot_revision = sm.get("revisionId", "")
    _state_machine_versions[version_arn] = {
        "stateMachineVersionArn": version_arn,
        "stateMachineArn": arn,
        "stateMachineRevisionId": snapshot_revision,
        "description": data.get("description", ""),
        "creationDate": ts,
        "definition": sm.get("definition", "{}"),
        "roleArn": sm.get("roleArn", ""),
        "type": sm.get("type", "STANDARD"),
        "loggingConfiguration": copy.deepcopy(
            sm.get("loggingConfiguration", {"level": "OFF"})),
        "encryptionConfiguration": copy.deepcopy(
            sm.get("encryptionConfiguration") or _default_encryption()),
    }
    return json_response({
        "stateMachineVersionArn": version_arn,
        "creationDate": ts,
    })


def _delete_state_machine_version(data):
    version_arn = data.get("stateMachineVersionArn")
    if version_arn not in _state_machine_versions:
        # AWS semantics: DeleteStateMachineVersion on a nonexistent version
        # is a no-op (200 OK), matching other idempotent delete APIs.
        return json_response({})
    # AWS rejects DeleteStateMachineVersion while any alias still routes
    # to the version (ConflictException). Iterate aliases defensively —
    # _state_machine_aliases is declared by the alias module, so if
    # aliases haven't been imported/used, nothing to check.
    for alias_arn, alias in _state_machine_aliases.items():
        for entry in alias.get("routingConfiguration", []):
            if entry.get("stateMachineVersionArn") == version_arn:
                return error_response_json(
                    "ConflictException",
                    f"Version {version_arn} cannot be deleted while referenced "
                    f"by alias {alias_arn} (routingConfiguration).",
                    400,
                )
    del _state_machine_versions[version_arn]
    return json_response({})


def _list_state_machine_versions(data):
    arn = data.get("stateMachineArn")
    if arn not in _state_machines:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {arn} not found", 400)

    matching = []
    for version_arn, version in _state_machine_versions.items():
        if version["stateMachineArn"] != arn:
            continue
        matching.append({
            "stateMachineVersionArn": version_arn,
            "creationDate": version["creationDate"],
        })
    # AWS returns versions in descending creationDate order (newest first).
    matching.sort(key=lambda v: v["creationDate"], reverse=True)

    return _offset_page(data, "stateMachineVersions", matching)


# ---------------------------------------------------------------------------
# State machine alias CRUD (routes traffic across multiple versions)
# ---------------------------------------------------------------------------

def _validate_routing_config(routing, state_machine_arn):
    """AWS routing rules: 1-2 entries, weights in [0,100] summing to 100,
    no duplicate version entries, and every referenced version ARN must
    belong to the same state machine and exist."""
    if not isinstance(routing, list) or not (1 <= len(routing) <= 2):
        return error_response_json(
            "ValidationException",
            "routingConfiguration must have 1 or 2 entries.", 400)
    total = 0
    seen_version_arns = set()
    for entry in routing:
        weight = entry.get("weight")
        version_arn = entry.get("stateMachineVersionArn")
        if weight is None or not isinstance(weight, int) or not (0 <= weight <= 100):
            return error_response_json(
                "ValidationException",
                "routingConfiguration.weight must be an integer in [0, 100].", 400)
        if not version_arn:
            return error_response_json(
                "ValidationException",
                "routingConfiguration.stateMachineVersionArn is required.", 400)
        if not version_arn.startswith(f"{state_machine_arn}:"):
            return error_response_json(
                "ValidationException",
                "routingConfiguration version ARN must belong to the same state machine.", 400)
        if version_arn not in _state_machine_versions:
            return error_response_json(
                "ResourceNotFound",
                f"Version not found: {version_arn}", 400)
        if version_arn in seen_version_arns:
            return error_response_json(
                "ValidationException",
                "routingConfiguration cannot contain duplicate version entries.", 400)
        seen_version_arns.add(version_arn)
        total += weight
    if total != 100:
        return error_response_json(
            "ValidationException",
            f"routingConfiguration weights must sum to 100 (got {total}).", 400)
    return None


# Alias names must match AWS's documented regex: alphanumerics,
# underscore, and hyphen only; 1-80 characters.
_ALIAS_NAME_RE = re.compile(r"^[0-9A-Za-z_\-]+$")


def _validate_alias_name(name):
    """Return an error response if the alias name is malformed per AWS rules,
    else None."""
    if not isinstance(name, str) or not (1 <= len(name) <= 80):
        return error_response_json(
            "ValidationException",
            "Alias name must be 1-80 characters.", 400)
    if not _ALIAS_NAME_RE.match(name):
        return error_response_json(
            "ValidationException",
            "Alias name must match pattern ^[0-9A-Za-z_-]+$.", 400)
    return None


def _state_machine_arn_from_alias_arn(alias_arn):
    return alias_arn.rsplit(":", 1)[0]


def _create_state_machine_alias(data):
    name = data.get("name")
    if not name:
        return error_response_json("ValidationException", "name is required.", 400)
    name_err = _validate_alias_name(name)
    if name_err:
        return name_err
    routing = data.get("routingConfiguration")
    if not routing:
        return error_response_json(
            "ValidationException",
            "routingConfiguration is required.", 400)
    # Reject malformed shapes (dict, scalar, etc.) before any indexing.
    # AWS rejects these with ValidationException; without this, a caller
    # who sends a dict (e.g. accidentally unwrapped) would hit a Python
    # TypeError on routing[0] and surface a 500 instead.
    if not isinstance(routing, list):
        return error_response_json(
            "ValidationException",
            "routingConfiguration must be a list.", 400)
    if not routing or not isinstance(routing[0], dict):
        return error_response_json(
            "ValidationException",
            "routingConfiguration must contain at least one entry shaped "
            "{stateMachineVersionArn, weight}.", 400)
    # All routing entries must reference the same state machine. Derive
    # the state-machine ARN from the first entry and validate.
    first_version_arn = routing[0].get("stateMachineVersionArn")
    if not first_version_arn:
        return error_response_json(
            "ValidationException",
            "routingConfiguration.stateMachineVersionArn is required.", 400)
    state_machine_arn = first_version_arn.rsplit(":", 1)[0]
    if state_machine_arn not in _state_machines:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {state_machine_arn} not found", 400)

    err = _validate_routing_config(routing, state_machine_arn)
    if err:
        return err

    alias_arn = f"{state_machine_arn}:{name}"
    if alias_arn in _state_machine_aliases:
        return error_response_json(
            "ConflictException",
            f"Alias {name} already exists.", 400)

    ts = now_iso()
    _state_machine_aliases[alias_arn] = {
        "stateMachineAliasArn": alias_arn,
        "name": name,
        "description": data.get("description", ""),
        "routingConfiguration": [dict(r) for r in routing],
        "creationDate": ts,
        "updateDate": ts,
    }
    return json_response({
        "stateMachineAliasArn": alias_arn,
        "creationDate": ts,
    })


def _update_state_machine_alias(data):
    alias_arn = data.get("stateMachineAliasArn")
    alias = _state_machine_aliases.get(alias_arn)
    if not alias:
        return error_response_json(
            "ResourceNotFound",
            f"Alias {alias_arn} not found", 400)
    if "description" in data:
        alias["description"] = data["description"]
    if "routingConfiguration" in data:
        state_machine_arn = _state_machine_arn_from_alias_arn(alias_arn)
        err = _validate_routing_config(data["routingConfiguration"], state_machine_arn)
        if err:
            return err
        alias["routingConfiguration"] = [dict(r) for r in data["routingConfiguration"]]
    ts = now_iso()
    alias["updateDate"] = ts
    return json_response({"updateDate": ts})


def _delete_state_machine_alias(data):
    alias_arn = data.get("stateMachineAliasArn")
    # Match AWS semantics: delete is idempotent (no 404 on missing alias).
    _state_machine_aliases.pop(alias_arn, None)
    return json_response({})


def _describe_state_machine_alias(data):
    alias_arn = data.get("stateMachineAliasArn")
    alias = _state_machine_aliases.get(alias_arn)
    if not alias:
        return error_response_json(
            "ResourceNotFound",
            f"Alias {alias_arn} not found", 400)
    return json_response({
        "stateMachineAliasArn": alias["stateMachineAliasArn"],
        "name": alias["name"],
        "description": alias.get("description", ""),
        "routingConfiguration": [dict(r) for r in alias.get("routingConfiguration", [])],
        "creationDate": alias["creationDate"],
        "updateDate": alias.get("updateDate", alias["creationDate"]),
    })


def _list_state_machine_aliases(data):
    state_machine_arn = data.get("stateMachineArn")
    if state_machine_arn not in _state_machines:
        return error_response_json(
            "StateMachineDoesNotExist",
            f"State machine {state_machine_arn} not found", 400)

    matching = []
    for alias_arn, alias in _state_machine_aliases.items():
        if _state_machine_arn_from_alias_arn(alias_arn) != state_machine_arn:
            continue
        matching.append({
            "stateMachineAliasArn": alias_arn,
            "creationDate": alias["creationDate"],
        })
    matching.sort(key=lambda a: a["creationDate"], reverse=True)

    return _offset_page(data, "stateMachineAliases", matching)
