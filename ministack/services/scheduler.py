# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
EventBridge Scheduler Service Emulator.
REST/JSON protocol — /schedules/* and /schedule-groups/* paths.

Supports:
  Schedules:  CreateSchedule, GetSchedule, ListSchedules,
              UpdateSchedule, DeleteSchedule
  Groups:     CreateScheduleGroup, GetScheduleGroup,
              ListScheduleGroups, DeleteScheduleGroup
  Tags:       TagResource, UntagResource, ListTagsForResource
"""

import copy
import functools
import json
import logging
import os
import re
import threading
import time
import zoneinfo
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    get_account_id,
    get_region,
    new_uuid,
    set_request_account_id,
    set_request_region,
)

logger = logging.getLogger("scheduler")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

_schedules = AccountRegionScopedDict()  # "group/name" -> schedule record
_schedule_groups = AccountRegionScopedDict()  # group_name -> group record
_tags = AccountScopedDict()  # ARN key embeds region; account scoping is sufficient.


def reset():
    _schedules.clear()
    _schedule_groups.clear()
    _tags.clear()
    _schedule_last_fired.clear()


def get_state():
    # Preserve scoped wrappers; casting to a plain dict drops account/region
    # metadata and would persist only the current request's resources. Both
    # wrapper types have JSON encoder hooks in core/persistence.
    return {
        "schedules": copy.deepcopy(_schedules),
        "schedule_groups": copy.deepcopy(_schedule_groups),
        "tags": copy.deepcopy(_tags),
        "last_fired": _last_fired_state(),
    }


def _last_fired_state():
    """The last runs that must survive a restart: without them a completed at() schedule runs again and a
    rate() schedule runs early. A cron() schedule starts over, so it does not make up for missed runs."""
    last_fired = AccountRegionScopedDict()
    for state_key, fired_at in list(_schedule_last_fired.items()):
        schedule = _schedules._data.get(state_key)
        if schedule and not schedule.get("ScheduleExpression", "").startswith("cron("):
            last_fired._data[state_key] = fired_at
    return last_fired


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    _schedules.update(data.get("schedules", {}))
    _schedule_groups.update(data.get("schedule_groups", {}))
    _tags.update(data.get("tags", {}))
    if "last_fired" in data:
        _schedule_last_fired.update(data["last_fired"]._data)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now():
    return time.time()


def _schedule_arn(group, name):
    return f"arn:aws:scheduler:{get_region()}:{get_account_id()}:schedule/{group}/{name}"


def _group_arn(name):
    return f"arn:aws:scheduler:{get_region()}:{get_account_id()}:schedule-group/{name}"


def _json_resp(status, body):
    return status, {"Content-Type": "application/json"}, json.dumps(body).encode()


def _error(status, code, message):
    return status, {"Content-Type": "application/json", "x-amzn-errortype": code}, json.dumps({"__type": code, "Message": message}).encode()


# EventBridgeParameters.Source pattern, as AWS names it in its validation message.
_EB_SOURCE_PATTERN = r"(?=[/\.\-_A-Za-z0-9]+)((?!aws\.).*)|(\$(\.[\w_-]+(\[(\d+|\*)\])*)*)"
# The same pattern for Python: AWS's "." stops at every Java line terminator.
_EB_SOURCE_RE = re.compile(
    r"(?=[/\.\-_A-Za-z0-9]+)((?!aws\.)[^\n\r\u0085\u2028\u2029]*)|(\$(\.[\w_-]+(\[(\d+|\*)\])*)*)",
    re.ASCII,
)


def _not_a_string_message(value):
    """AWS's SerializationException message for a string member sent as another JSON type."""
    if isinstance(value, bool):
        return f"{'TRUE' if value else 'FALSE'}_VALUE can not be converted to a String"
    if isinstance(value, (int, float)):
        return "NUMBER_VALUE can not be converted to a String"
    if isinstance(value, dict):
        return "Start of structure or map found where not expected."
    return "Start of list found where not expected"


def _eventbridge_parameters_error(target):
    """AWS's error for a CreateSchedule or UpdateSchedule Target.EventBridgeParameters, or None.
    AWS reports a member of the wrong JSON type first, then aggregates validation errors,
    before any schedule or group lookup and for every target type."""
    params = target.get("EventBridgeParameters") if isinstance(target, dict) else None
    if params is None:
        return None
    if isinstance(params, list):
        return _error(400, "SerializationException", "Start of list found where not expected")
    if not isinstance(params, dict):
        return _error(400, "SerializationException", "Expected null")
    members = (("DetailType", "detailType", 128), ("Source", "source", 256))
    for member, _path, _max_len in members:
        value = params.get(member)
        if value is not None and not isinstance(value, str):
            return _error(400, "SerializationException", _not_a_string_message(value))
    errors = []
    for member, path, max_len in members:
        value = params.get(member)
        where = f"at 'target.eventBridgeParameters.{path}' failed to satisfy constraint"
        if value is None:
            errors.append(f"Value null {where}: Member must not be null")
            continue
        if member == "Source" and not _EB_SOURCE_RE.fullmatch(value):
            errors.append(f"Value '{value}' {where}: Member must satisfy regular expression pattern: "
                          f"{_EB_SOURCE_PATTERN}")
        if len(value) < 1:
            errors.append(f"Value '{value}' {where}: Member must have length greater than or equal to 1")
        elif len(value) > max_len:
            errors.append(f"Value '{value}' {where}: Member must have length less than or equal to {max_len}")
    return _validation_errors(errors)


def _validation_errors(errors):
    """AWS's error for members that break the constraints of the API, or None without any."""
    if not errors:
        return None
    count = "1 validation error" if len(errors) == 1 else f"{len(errors)} validation errors"
    return _error(400, "ValidationException", f"{count} detected: " + "; ".join(errors))


_DLQ_ARN_PATTERN = r"arn:aws[a-z-]*:sqs:[a-z0-9\-]+:\d{12}:[a-zA-Z0-9\-_]+"


def _constraint_error(body):
    """AWS's error for an enum value or dead-letter queue ARN that a schedule can't have, or None."""
    window, target = (body.get(k) if isinstance(body.get(k), dict) else {} for k in ("FlexibleTimeWindow", "Target"))
    dlq = target.get("DeadLetterConfig")
    dlq_arn = dlq.get("Arn") if isinstance(dlq, dict) else None
    enums = (
        ("state", body.get("State"), ("ENABLED", "DISABLED")),
        ("actionAfterCompletion", body.get("ActionAfterCompletion"), ("DELETE", "NONE")),
        ("flexibleTimeWindow.mode", window.get("Mode"), ("FLEXIBLE", "OFF")),
    )
    for value in (*(value for _path, value, _allowed in enums), dlq_arn):
        if value is not None and not isinstance(value, str):
            return _error(400, "SerializationException", _not_a_string_message(value))
    errors = [f"Value '{value}' at '{path}' failed to satisfy constraint: Member must satisfy enum value set: "
              f"[{', '.join(allowed)}]" for path, value, allowed in enums if value is not None and value not in allowed]
    if dlq_arn is not None and not re.fullmatch(_DLQ_ARN_PATTERN, dlq_arn, re.ASCII):
        errors.append(f"Value '{dlq_arn}' at 'target.deadLetterConfig.arn' failed to satisfy constraint: "
                      f"Member must satisfy regular expression pattern: {_DLQ_ARN_PATTERN}")
    return _validation_errors(errors)


# AWS also accepts an offset as time zone, such as +02:00 or GMT+2 (AWS capture).
_ZONE_OFFSET_RE = re.compile(r"(?:UTC|GMT|UT)?([+-])(\d{1,2})(?::?([0-5]\d))?", re.ASCII)


@functools.lru_cache(maxsize=256)
def _time_zone(name):
    """The tzinfo for a ScheduleExpressionTimezone, or None for a name AWS refuses. Names are case-sensitive."""
    offset = _ZONE_OFFSET_RE.fullmatch(name)
    if offset:
        sign, hours, minutes = offset.groups()
        delta = timedelta(hours=int(hours), minutes=int(minutes or 0))
        if delta > timedelta(hours=18):
            return None
        return timezone(-delta if sign == "-" else delta)
    if name in zoneinfo.available_timezones():
        return zoneinfo.ZoneInfo(name)
    # Windows has no zone database and some Linux packages leave out old names such as US/Eastern.
    # dateutil, which botocore depends on, has its own copy.
    from dateutil.zoneinfo import get_zonefile_instance
    return get_zonefile_instance().get(name)


def _time_zone_error(name):
    """AWS's error for a CreateSchedule or UpdateSchedule ScheduleExpressionTimezone, or None."""
    if name is None:
        return None
    if not isinstance(name, str):
        return _error(400, "SerializationException", _not_a_string_message(name))
    if not name:
        return _error(400, "ValidationException",
                      "1 validation error detected: Value '' at 'scheduleExpressionTimezone' failed to satisfy "
                      "constraint: Member must have length greater than or equal to 1")
    if _time_zone(name) is None:
        return _error(400, "ValidationException", f"Invalid timezone {name}.")
    return None


def _ensure_default_group():
    """Ensure the 'default' group exists."""
    key = "default"
    if key not in _schedule_groups:
        _schedule_groups[key] = {
            "Arn": _group_arn("default"),
            "Name": "default",
            "State": "ACTIVE",
            "CreationDate": _now(),
            "LastModificationDate": _now(),
        }


def _tag_resource_arn(arn):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None, _error(400, "ValidationException", f"Invalid ResourceArn: {arn}")

    if (
        spec.partition != "aws"
        or spec.service != "scheduler"
        or spec.region != get_region()
        or spec.account_id != get_account_id()
    ):
        return None, _error(404, "ResourceNotFoundException", f"Resource {arn} does not exist.")

    parts = spec.resource.split("/")
    if len(parts) == 3 and parts[0] == "schedule":
        key = f"{parts[1]}/{parts[2]}"
        schedule = _schedules.get(key)
        if schedule and schedule.get("Arn") == arn:
            return schedule["Arn"], None
        return None, _error(404, "ResourceNotFoundException", f"Resource {arn} does not exist.")

    if len(parts) == 2 and parts[0] == "schedule-group":
        if parts[1] == "default":
            _ensure_default_group()
        group = _schedule_groups.get(parts[1])
        if group and group.get("Arn") == arn:
            return group["Arn"], None
        return None, _error(404, "ResourceNotFoundException", f"Resource {arn} does not exist.")

    return None, _error(404, "ResourceNotFoundException", f"Resource {arn} does not exist.")


# ---------------------------------------------------------------------------
# Schedules
# ---------------------------------------------------------------------------

# AWS refuses an at() value outside at(yyyy-mm-ddThh:mm:ss), such as a Z suffix or fractional seconds.
_AT_EXPRESSION_RE = re.compile(r"at\(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\)")


_CRON_LIMITS = ((0, 59), (0, 23), (1, 31), (1, 12), (1, 7), (1970, 2199))


def _cron_fields(expression):
    """The parsed fields of a cron() expression, or None for an invalid one. AWS accepts one without the
    year (AWS capture)."""
    from ministack.services import eventbridge as _eb

    match = re.fullmatch(r"cron\((.+)\)", expression.strip())
    if not match:
        return None
    parts = match.group(1).split()
    if len(parts) == 5:
        parts.append("*")
    # _parse_cron_fields doesn't check ranges. The number after / or # is not a value of the field.
    for part, (low, high) in zip(parts, _CRON_LIMITS):
        if any(not low <= int(value) <= high for value in re.findall(r"(?<![/#\d])\d{1,9}", part)):
            return None
    return _eb._parse_cron_fields(f"cron({' '.join(parts)})")


def _expression_error(body):
    """AWS's error for a ScheduleExpressionTimezone or ScheduleExpression, or None. The zone comes first."""
    from ministack.services import eventbridge as _eb

    invalid = _time_zone_error(body.get("ScheduleExpressionTimezone"))
    if invalid:
        return invalid
    expression = body.get("ScheduleExpression")
    if expression is None:
        return None
    if not isinstance(expression, str):
        return _error(400, "SerializationException", _not_a_string_message(expression))
    zone = _time_zone(body.get("ScheduleExpressionTimezone") or "UTC")
    fields = None
    if expression.startswith("cron("):
        valid = fields = _cron_fields(expression)
    elif expression.startswith("at("):
        valid = _AT_EXPRESSION_RE.fullmatch(expression) and _at_time_epoch(expression, zone) is not None
    else:
        valid = _eb._parse_rate_seconds(expression)  # neither None nor 0
    if not valid:
        return _error(400, "ValidationException", f"Invalid Schedule Expression {expression}.")
    # AWS's wording with a StartDate or EndDate was not captured, so those are not refused.
    if fields and fields[5] and not body.get("StartDate") and not body.get("EndDate"):
        now = _now()
        # Later years are not searched: _next_cron_epoch only looks four years ahead.
        if (max(fields[5]) <= datetime.fromtimestamp(now, tz=zone).year
                and _next_cron_epoch(fields, now, zone) is None):
            return _error(400, "ValidationException",
                          f"The schedule expression {expression}, with StartDate null and EndDate null, is invalid "
                          "because it will never schedule an invocation.")
    return None


def _create_schedule(name, body):
    _ensure_default_group()

    group = body.get("GroupName", "default")
    key = f"{group}/{name}"

    if key in _schedules:
        return _error(409, "ConflictException",
                       f"Schedule {name} already exists.")

    # Validate required fields
    if not body.get("ScheduleExpression"):
        return _error(400, "ValidationException",
                       "1 validation error detected: Value at 'scheduleExpression' failed to satisfy constraint.")
    invalid = _expression_error(body)
    if invalid:
        return invalid
    if not body.get("FlexibleTimeWindow"):
        return _error(400, "ValidationException",
                       "1 validation error detected: Value at 'flexibleTimeWindow' failed to satisfy constraint.")
    if not body.get("Target"):
        return _error(400, "ValidationException",
                       "1 validation error detected: Value at 'target' failed to satisfy constraint.")

    target = body.get("Target", {})
    if not target.get("Arn") or not target.get("RoleArn"):
        return _error(400, "ValidationException",
                       "Target Arn and RoleArn are required.")

    # Validate group exists
    if group != "default" and group not in _schedule_groups:
        return _error(404, "ResourceNotFoundException",
                       f"Schedule group {group} does not exist.")

    now = _now()
    arn = _schedule_arn(group, name)

    # A deleted schedule may have left its last run behind under the same name.
    _schedule_last_fired.pop((get_account_id(), get_region(), key), None)
    _schedules[key] = {
        "Arn": arn,
        "Name": name,
        "GroupName": group,
        "ScheduleExpression": body["ScheduleExpression"],
        "ScheduleExpressionTimezone": body.get("ScheduleExpressionTimezone") or "UTC",
        "FlexibleTimeWindow": body["FlexibleTimeWindow"],
        "Target": target,
        "State": body.get("State", "ENABLED"),
        "ActionAfterCompletion": body.get("ActionAfterCompletion", "NONE"),
        "Description": body.get("Description", ""),
        "StartDate": body.get("StartDate"),
        "EndDate": body.get("EndDate"),
        "KmsKeyArn": body.get("KmsKeyArn"),
        "CreationDate": now,
        "LastModificationDate": now,
    }

    return _json_resp(200, {"ScheduleArn": arn})


def _forget_last_run_if_moved(key, old, new):
    """A schedule updated to another expression starts over, as a new one does, and so does an at() or cron()
    schedule moved to another time zone. A cron() schedule counts from the update, so that a run due before
    the next tick is not missed."""
    new_expr = new["ScheduleExpression"]
    old_zone, new_zone = (s.get("ScheduleExpressionTimezone") or "UTC" for s in (old, new))
    if new_expr == old["ScheduleExpression"] and (new_zone == old_zone or new_expr.startswith("rate(")):
        return
    state_key = (get_account_id(), get_region(), key)
    if new_expr.startswith("cron("):
        _schedule_last_fired[state_key] = _now()
    else:
        _schedule_last_fired.pop(state_key, None)


def _update_schedule(name, body):
    group = body.get("GroupName", "default")
    key = f"{group}/{name}"

    if key not in _schedules:
        return _error(404, "ResourceNotFoundException",
                       f"Schedule {name} does not exist.")

    if not body.get("ScheduleExpression"):
        return _error(400, "ValidationException",
                       "1 validation error detected: Value at 'scheduleExpression' failed to satisfy constraint.")
    invalid = _expression_error(body)
    if invalid:
        return invalid
    if not body.get("FlexibleTimeWindow"):
        return _error(400, "ValidationException",
                       "1 validation error detected: Value at 'flexibleTimeWindow' failed to satisfy constraint.")
    if not body.get("Target"):
        return _error(400, "ValidationException",
                       "1 validation error detected: Value at 'target' failed to satisfy constraint.")

    target = body.get("Target", {})
    existing = _schedules[key]
    arn = existing["Arn"]

    _forget_last_run_if_moved(key, existing, body)
    _schedules[key] = {
        "Arn": arn,
        "Name": name,
        "GroupName": group,
        "ScheduleExpression": body["ScheduleExpression"],
        "ScheduleExpressionTimezone": body.get("ScheduleExpressionTimezone") or "UTC",
        "FlexibleTimeWindow": body["FlexibleTimeWindow"],
        "Target": target,
        "State": body.get("State", "ENABLED"),
        "ActionAfterCompletion": body.get("ActionAfterCompletion", "NONE"),
        "Description": body.get("Description", ""),
        "StartDate": body.get("StartDate"),
        "EndDate": body.get("EndDate"),
        "KmsKeyArn": body.get("KmsKeyArn"),
        "CreationDate": existing["CreationDate"],
        "LastModificationDate": _now(),
    }

    return _json_resp(200, {"ScheduleArn": arn})


def _get_schedule(name, query):
    group = query.get("groupName", "default")
    key = f"{group}/{name}"

    sched = _schedules.get(key)
    if not sched:
        return _error(404, "ResourceNotFoundException",
                       f"Schedule {name} does not exist.")

    result = {k: v for k, v in sched.items() if v is not None}
    return _json_resp(200, result)


def _paged(query, key, items):
    try:
        start = max(int(query.get("NextToken") or 0), 0)
    except (TypeError, ValueError):
        start = 0
    try:
        end = start + int(query.get("MaxResults") or 100)
    except (TypeError, ValueError):
        end = start + 100
    body = {key: items[start:end]}
    if end < len(items):
        body["NextToken"] = str(end)
    return _json_resp(200, body)


def _list_schedules(query):
    _ensure_default_group()

    group_filter = query.get("ScheduleGroup")
    name_prefix = query.get("NamePrefix", "")
    state_filter = query.get("State")

    results = []
    for key, sched in _schedules.items():
        if group_filter and sched["GroupName"] != group_filter:
            continue
        if name_prefix and not sched["Name"].startswith(name_prefix):
            continue
        if state_filter and sched["State"] != state_filter:
            continue
        results.append({
            "Arn": sched["Arn"],
            "Name": sched["Name"],
            "GroupName": sched["GroupName"],
            "State": sched["State"],
            "CreationDate": sched["CreationDate"],
            "LastModificationDate": sched["LastModificationDate"],
            "Target": {"Arn": sched["Target"].get("Arn", "")},
        })

    return _paged(query, "Schedules", results)


def _delete_schedule(name, query):
    group = query.get("groupName", "default")
    key = f"{group}/{name}"

    if key not in _schedules:
        return _error(404, "ResourceNotFoundException",
                       f"Schedule {name} does not exist.")

    arn = _schedules[key]["Arn"]
    del _schedules[key]
    _tags.pop(arn, None)

    return _json_resp(200, {})


# ---------------------------------------------------------------------------
# Schedule Groups
# ---------------------------------------------------------------------------

def _create_schedule_group(name, body):
    _ensure_default_group()

    if name in _schedule_groups:
        return _error(409, "ConflictException",
                       f"Schedule group {name} already exists.")

    now = _now()
    arn = _group_arn(name)

    _schedule_groups[name] = {
        "Arn": arn,
        "Name": name,
        "State": "ACTIVE",
        "CreationDate": now,
        "LastModificationDate": now,
    }

    # Handle tags
    tags = body.get("Tags", [])
    if tags:
        _tags[arn] = {t["Key"]: t["Value"] for t in tags}

    return _json_resp(200, {"ScheduleGroupArn": arn})


def _get_schedule_group(name):
    _ensure_default_group()

    group = _schedule_groups.get(name)
    if not group:
        return _error(404, "ResourceNotFoundException",
                       f"Schedule group {name} does not exist.")

    return _json_resp(200, group)


def _list_schedule_groups(query):
    _ensure_default_group()

    name_prefix = query.get("NamePrefix", "")

    results = []
    for name, group in _schedule_groups.items():
        if name_prefix and not name.startswith(name_prefix):
            continue
        results.append(group)

    return _paged(query, "ScheduleGroups", results)


def _delete_schedule_group(name, query):
    if name == "default":
        return _error(400, "ValidationException",
                       "The default schedule group cannot be deleted.")

    if name not in _schedule_groups:
        return _error(404, "ResourceNotFoundException",
                       f"Schedule group {name} does not exist.")

    # Delete all schedules in this group
    keys_to_delete = [k for k, v in _schedules.items() if v["GroupName"] == name]
    for k in keys_to_delete:
        arn = _schedules[k]["Arn"]
        del _schedules[k]
        _tags.pop(arn, None)

    arn = _schedule_groups[name]["Arn"]
    del _schedule_groups[name]
    _tags.pop(arn, None)

    return _json_resp(200, {})


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def _tag_resource(arn, body):
    arn, err = _tag_resource_arn(arn)
    if err:
        return err
    tags = body.get("Tags", [])
    existing = _tags.get(arn, {})
    existing.update({t["Key"]: t["Value"] for t in tags})
    _tags[arn] = existing
    return _json_resp(200, {})


def _untag_resource(arn, query):
    arn, err = _tag_resource_arn(arn)
    if err:
        return err
    keys = query.get("TagKeys", [])
    if isinstance(keys, str):
        keys = [keys]
    existing = _tags.get(arn, {})
    for k in keys:
        existing.pop(k, None)
    if existing:
        _tags[arn] = existing
    else:
        _tags.pop(arn, None)
    return _json_resp(200, {})


def _list_tags(arn):
    arn, err = _tag_resource_arn(arn)
    if err:
        return err
    existing = _tags.get(arn, {})
    tags = [{"Key": k, "Value": v} for k, v in existing.items()]
    return _json_resp(200, {"Tags": tags})


# ---------------------------------------------------------------------------
# Request Router
# ---------------------------------------------------------------------------

async def handle_request(method, path, headers, body_bytes, query_params):
    try:
        body = json.loads(body_bytes) if body_bytes else {}
    except json.JSONDecodeError:
        body = {}

    query = {k: (v[0] if isinstance(v, list) else v) for k, v in query_params.items()}

    # Schedule routes: /schedules and /schedules/{name}
    m = re.fullmatch(r"/schedules/([A-Za-z0-9_.@-]+)", path)
    if m:
        name = m.group(1)
        if method in ("POST", "PUT"):
            invalid = _eventbridge_parameters_error(body.get("Target")) or _constraint_error(body)
            if invalid:
                return invalid
        if method == "POST":
            return _create_schedule(name, body)
        if method == "GET":
            return _get_schedule(name, query)
        if method == "PUT":
            return _update_schedule(name, body)
        if method == "DELETE":
            return _delete_schedule(name, query)

    if path == "/schedules" and method == "GET":
        return _list_schedules(query)

    # Schedule group routes: /schedule-groups and /schedule-groups/{name}
    m = re.fullmatch(r"/schedule-groups/([A-Za-z0-9_.@-]+)", path)
    if m:
        name = m.group(1)
        if method == "POST":
            return _create_schedule_group(name, body)
        if method == "GET":
            return _get_schedule_group(name)
        if method == "DELETE":
            return _delete_schedule_group(name, query)

    if path == "/schedule-groups" and method == "GET":
        return _list_schedule_groups(query)

    # Tags routes: /tags/{arn+}
    if path.startswith("/tags/"):
        arn = unquote(path[6:])  # Everything after /tags/
        if method == "GET":
            return _list_tags(arn)
        if method == "POST":
            return _tag_resource(arn, body)
        if method == "DELETE":
            return _untag_resource(arn, query)

    return _error(400, "ValidationException", f"No route for {method} {path}")


# ---------------------------------------------------------------------------
# Schedule firing (issue #958)
# ---------------------------------------------------------------------------
# A background sweep over ``_schedules`` that fires each due schedule's target,
# mirroring ``eventbridge._tick_scheduled_rules`` but over the Scheduler store
# and its single-``Target`` shape. Rate/cron parsing and target dispatch are
# reused from EventBridge so behavior matches the rules path exactly; the extras
# unique to Scheduler are handled here: ``at()`` one-time expressions,
# ``ActionAfterCompletion`` one-shot delete, ``State`` and ``StartDate``/``EndDate``.

_SCHEDULE_TICK_INTERVAL = 10  # seconds between sweeps
_schedule_last_fired: dict = {}  # (account_id, region, "group/name") -> epoch
_ticker_thread: "threading.Thread | None" = None


def _to_epoch(value):
    """StartDate/EndDate arrive as rest-json unix timestamps (numbers); tolerate
    ISO-8601 strings too. Returns a float epoch, or None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _at_time_epoch(expr: str, zone):
    """Parse an ``at(yyyy-mm-ddThh:mm:ss)`` one-time expression, a local time in
    ``zone``, to a UTC epoch, or None when the expression is not an ``at()`` form."""
    m = re.match(r"^\s*at\((.+)\)\s*$", expr)
    if not m:
        return None
    try:
        dt = datetime.fromisoformat(m.group(1).strip())
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=zone, fold=1)  # of a time that occurs twice, the second, as for cron()
    return dt.timestamp()


def _next_cron_epoch(fields, after, zone):
    """The first time after the epoch ``after`` that matches the cron fields in ``zone``, as an epoch, or None.
    A local time that a clock change skips does not run, and one that occurs twice runs only the second time."""
    from ministack.services import eventbridge as _eb

    # _cron_next_fire steps through clock times, so give it the local time labelled as UTC.
    # In an hour that will repeat, go back by the clock change: all of its times are still to come.
    local = datetime.fromtimestamp(after, tz=zone)
    repeated = local.replace(fold=0).utcoffset() - local.replace(fold=1).utcoffset()
    local = local.replace(tzinfo=timezone.utc, fold=0) - max(repeated, timedelta(0))
    limit = local + timedelta(days=4 * 366)  # some expressions name only skipped times
    while (local := _eb._cron_next_fire(fields, local)) is not None and local <= limit:
        due = local.replace(tzinfo=zone, fold=1).timestamp()
        exists = datetime.fromtimestamp(due, tz=zone).replace(tzinfo=timezone.utc) == local
        if exists and due > after:
            return due
    return None


# Any other name, letter case or spacing stays in the Input as written (AWS capture).
_CONTEXT_ATTRIBUTE_RE = re.compile(r"<aws\.scheduler\.(schedule-arn|scheduled-time|execution-id|attempt-number)>")


def _scheduled_time(due):
    return datetime.fromtimestamp(int(due), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _with_context_attributes(text, sched, due, execution_id):
    """``text`` with Scheduler's context attributes filled in for a run due at the epoch ``due``. The values
    go in as plain text, also outside JSON strings, and one run has one execution ID (AWS capture)."""
    values = {
        "schedule-arn": sched.get("Arn") or "",
        "scheduled-time": _scheduled_time(due),
        "execution-id": execution_id,
        "attempt-number": "1",  # MiniStack makes one attempt per run
    }
    return _CONTEXT_ATTRIBUTE_RE.sub(lambda m: values[m.group(1)], text)


def _send_to_dlq(target, sched, due, execution_id, payload):
    """Put the SendMessage call that failed because the target queue doesn't exist on the schedule's dead-letter
    queue. AWS does so at once, also with the default RetryPolicy (AWS capture)."""
    from ministack.services import eventbridge as _eb
    from ministack.services import sqs as _sqs

    dlq_arn = (target.get("DeadLetterConfig") or {}).get("Arn")
    queue = parse_arn(target["Arn"])
    if not dlq_arn or queue.service != "sqs":
        return
    attributes = {
        "CONTAINS_INVALID_PAYLOAD": "false",
        "ERROR_CODE": "AWS.SimpleQueueService.NonExistentQueue",
        "ERROR_MESSAGE": "The specified queue does not exist.",
        "EXECUTION_ID": execution_id,
        "IS_PAYLOAD_TRUNCATED": "false",
        "RETRY_ATTEMPTS": "0",
        "SCHEDULED_TIME": _scheduled_time(due),
        "SCHEDULE_ARN": sched.get("Arn") or "",
        "TARGET_ARN": target["Arn"],
    }
    # A stack can store the number as text.
    if str((target.get("RetryPolicy") or {}).get("MaximumRetryAttempts")) == "0":
        attributes["EXHAUSTED_RETRY_CONDITION"] = "MaximumRetryAttempts"
    body = {"MessageBody": payload, "QueueUrl": _sqs._queue_url_for_account(queue.account_id, queue.resource)}
    try:
        _eb._dispatch_to_sqs(parse_arn(dlq_arn), json.dumps(body, separators=(",", ":"), ensure_ascii=False), {},
                             {k: {"DataType": "String", "StringValue": v} for k, v in attributes.items()})
    except (ArnParseError, _eb._TargetDeliveryError) as exc:
        logger.warning("Scheduler: dead-letter queue %s not delivered: %s", dlq_arn, exc)


def _is_event_bus_arn(arn):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return False
    return spec.service == "events" and spec.resource.startswith("event-bus/")


def _tick_schedules():
    """Fire every ENABLED schedule that is due, honoring State, Start/EndDate,
    at()/rate()/cron() expressions and ActionAfterCompletion one-shot delete."""
    from ministack.services import eventbridge as _eb

    now = time.time()
    previous_account = get_account_id()
    previous_region = get_region()
    try:
        for state_key, sched in list(_schedules._data.items()):
            account_id, region, key = state_key
            if sched.get("State") != "ENABLED":
                continue
            end = _to_epoch(sched.get("EndDate"))
            if end is not None and now > end:
                # A recurring schedule past its EndDate has "completed".
                if sched.get("ActionAfterCompletion") == "DELETE":
                    _schedules._data.pop(state_key, None)
                    _schedule_last_fired.pop(state_key, None)
                continue
            start = _to_epoch(sched.get("StartDate"))
            if start is not None and now < start:
                continue

            expr = sched.get("ScheduleExpression", "")
            one_shot = False
            last_run = now

            # A schedule saved by an older version can have a name that is refused now.
            zone = _time_zone(sched.get("ScheduleExpressionTimezone") or "UTC") or timezone.utc
            at_epoch = _at_time_epoch(expr, zone)
            if at_epoch is not None:
                # One-time at(): fire once when the moment has passed.
                if now < at_epoch or state_key in _schedule_last_fired:
                    continue
                one_shot = True
                due = at_epoch
            else:
                interval = _eb._parse_rate_seconds(expr)
                if interval:  # an older version could save rate(0 minutes)
                    # rate(): first run at the StartDate, or right away without one, then every interval
                    # from the time the first run was due; after a pause only the latest run is made.
                    since = _schedule_last_fired.get(state_key)
                    if since is not None and now - since < interval:
                        continue
                    if since is None:
                        # Runs count from the StartDate, even one that has passed, else from the
                        # creation or the update that started the schedule over (AWS capture).
                        since = start if start is not None else _to_epoch(sched.get("LastModificationDate"))
                        if since is None:
                            since = now
                    due = last_run = now - (now - since) % interval
                else:
                    fields = _cron_fields(expr)
                    if fields is None:
                        continue  # unsupported / unparseable expression
                    # cron(): fire once per scheduled occurrence.
                    if state_key not in _schedule_last_fired:
                        _schedule_last_fired[state_key] = now
                        continue
                    due = _next_cron_epoch(fields, _schedule_last_fired[state_key], zone)
                    if due is None or now < due:
                        continue

            _schedule_last_fired[state_key] = last_run
            target = sched.get("Target") or {}
            if not target.get("Arn"):
                continue
            execution_id = new_uuid()
            if isinstance(target.get("Input"), str):
                target = {**target, "Input": _with_context_attributes(target["Input"], sched, due, execution_id)}
            # Fire under the schedule's own account and region so target dispatch
            # observes the same request scope as the schedule resource.
            set_request_account_id(account_id)
            set_request_region(region)
            event = {
                "EventId": new_uuid(),
                "Source": "aws.scheduler",
                "DetailType": "Scheduled Event",
                "Detail": "{}",
                "Time": now,
                "Resources": [sched.get("Arn", "")],
                "Account": account_id,
                "Region": get_region(),
            }
            # A templated PutEvents target publishes with its own Source and DetailType
            # and no resources; without EventBridgeParameters AWS publishes nothing.
            eb_params = target.get("EventBridgeParameters") or {}
            publish = True
            if _is_event_bus_arn(target["Arn"]):
                publish = bool(eb_params)
                event["Resources"] = []
            if eb_params.get("Source"):
                event["Source"] = eb_params["Source"]
            if eb_params.get("DetailType"):
                event["DetailType"] = eb_params["DetailType"]
            try:
                if publish:
                    try:
                        _eb._invoke_target(target, event, sched, from_rule=False)
                    except _eb._TargetDeliveryError as failure:
                        _send_to_dlq(target, sched, due, execution_id, failure.payload)
            except Exception:
                logger.exception(
                    "Scheduler dispatch error for %s (account %s, region %s)",
                    key,
                    account_id,
                    region,
                )

            # ActionAfterCompletion=DELETE on a one-time at() schedule: remove after
            # firing. Recurring DELETE schedules "complete" at EndDate (handled above);
            # at() with NONE stays but never refires (guarded by _schedule_last_fired).
            if one_shot and sched.get("ActionAfterCompletion") == "DELETE":
                _schedules._data.pop(state_key, None)
                _schedule_last_fired.pop(state_key, None)
    finally:
        set_request_account_id(previous_account)
        set_request_region(previous_region)


def _ticker_loop():
    while True:
        time.sleep(_SCHEDULE_TICK_INTERVAL)
        try:
            _tick_schedules()
        except Exception:
            logger.exception("Scheduler ticker error")


def start_scheduler() -> None:
    """Start the schedule-firing daemon (idempotent). Wired from the gateway
    lifespan.startup, mirroring ``eventbridge.start_scheduler``."""
    global _ticker_thread
    if _ticker_thread is not None and _ticker_thread.is_alive():
        return
    _ticker_thread = threading.Thread(
        target=_ticker_loop, daemon=True, name="evb-scheduler-ticker"
    )
    _ticker_thread.start()
