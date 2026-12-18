# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
EventBridge Pipes service emulator.

REST/JSON protocol — /v1/pipes/* and /tags/* paths.

SDK surface:
  ListPipes, CreatePipe, DescribePipe, UpdatePipe, DeletePipe,
  StartPipe, StopPipe, ListTagsForResource, TagResource, UntagResource

Runtime (background poller + CloudFormation) scope is intentionally limited to:
- Source: DynamoDB Streams, with FilterCriteria
- Target: SNS, Step Functions state machine, EventBridge event bus (with InputTemplate)
"""

import copy
import datetime
import json
import logging
import os
import re
import threading
import time
from urllib.parse import unquote

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    _request_account_id,
    _request_region,
    get_account_id,
    get_region,
)
from ministack.services.eventbridge import NO_MATCH, is_json_path, select_json_path

logger = logging.getLogger("pipes")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
CROSS_REGION_PIPE_ERROR = "Creating cross-region pipe is not permitted."
CROSS_ACCOUNT_PIPE_ERROR = "Creating cross-account pipe is not permitted."

_pipes = AccountRegionScopedDict()       # pipe_name -> pipe record
_positions = AccountRegionScopedDict()   # pipe_arn -> next stream record index
_poller_started = False
_poller_lock = threading.Lock()


def get_state():
    return {
        "pipes": copy.deepcopy(_pipes),
        "positions": copy.deepcopy(_positions),
    }


def load_persisted_state(data) -> None:
    _restore_state(data)
    # Restored RUNNING pipes need the background poller — register_pipe is the
    # only other place that starts it, and it is not called on warm boot.
    if any(pipe.get("CurrentState") == "RUNNING" for pipe in _pipes.all_values()):
        _ensure_poller()


def _restore_state(data):
    if data:
        _restore_pipe_store(data.get("pipes", {}))
        _restore_position_store(data.get("positions", {}))


def _pipe_arn_scope(pipe_arn: str, default_account_id: str | None = None) -> tuple[str, str]:
    try:
        spec = parse_arn(pipe_arn)
    except ArnParseError:
        return default_account_id or get_account_id(), get_region()
    if spec.service != "pipes":
        return default_account_id or get_account_id(), get_region()
    return spec.account_id or default_account_id or get_account_id(), spec.region or get_region()


def _pipe_record_scope(pipe: dict, default_account_id: str | None = None) -> tuple[str, str]:
    return _pipe_arn_scope(pipe.get("Arn", ""), default_account_id)


def _restore_pipe_store(data) -> None:
    if isinstance(data, AccountRegionScopedDict):
        _pipes.update(data)
        return
    if isinstance(data, AccountScopedDict):
        for (account_id, name), pipe in data._data.items():
            restored_account_id, region = _pipe_record_scope(pipe, account_id)
            _pipes.set_scoped(restored_account_id, region, name, copy.deepcopy(pipe))
        return
    if isinstance(data, dict):
        for key, pipe in data.items():
            if isinstance(key, tuple) and len(key) == 3:
                account_id, region, name = key
            elif isinstance(key, tuple) and len(key) == 2:
                account_id, name = key
                account_id, region = _pipe_record_scope(pipe, account_id)
            else:
                name = key
                account_id, region = _pipe_record_scope(pipe)
            _pipes.set_scoped(account_id, region, name, copy.deepcopy(pipe))


def _restore_position_store(data) -> None:
    if isinstance(data, AccountRegionScopedDict):
        _positions.update(data)
        return
    if isinstance(data, AccountScopedDict):
        for (account_id, pipe_arn), position in data._data.items():
            restored_account_id, region = _pipe_arn_scope(pipe_arn, account_id)
            _positions.set_scoped(restored_account_id, region, pipe_arn, position)
        return
    if isinstance(data, dict):
        for key, position in data.items():
            if isinstance(key, tuple) and len(key) == 3:
                account_id, region, pipe_arn = key
            elif isinstance(key, tuple) and len(key) == 2:
                account_id, pipe_arn = key
                account_id, region = _pipe_arn_scope(pipe_arn, account_id)
            else:
                pipe_arn = key
                account_id, region = _pipe_arn_scope(pipe_arn)
            _positions.set_scoped(account_id, region, pipe_arn, position)


def _iter_all_pipes():
    for scoped_key, pipe in list(_pipes.all_items()):
        account_id, region, _name = scoped_key
        yield account_id, region, pipe




def reset():
    _pipes.clear()
    _positions.clear()


def check_same_region(*arns):
    """Raise ValueError when an ARN names a region other than the pipe's."""
    for component_arn in arns:
        try:
            component_region = parse_arn(component_arn).region
        except ArnParseError:
            continue
        if component_region and component_region != get_region():
            raise ValueError(CROSS_REGION_PIPE_ERROR)


def _field_error(name: str, message: str) -> str:
    return json.dumps({"ValidationErrorFields": [{"Name": name, "Message": message}]}, separators=(",", ":"))


def check_target_supported(target: str) -> None:
    """Pipes does not take an SNS FIFO topic, a Custom Event Bus (``event-busv2``) or
    another account's event bus as a target (all measured on AWS)."""
    if target.startswith("arn:") and target.split(":")[2:3] == ["sns"] and target.endswith(".fifo"):
        raise ValueError("SNS FIFO topics are not supported as a pipe target.")
    if _arn_service(target) != "events":
        return
    spec = parse_arn(target)
    if spec.resource.startswith("event-busv2/"):
        raise ValueError(_field_error("Target", "Invalid pipe target ARN"))
    if spec.account_id != get_account_id():
        raise ValueError(_field_error("Target", CROSS_ACCOUNT_PIPE_ERROR))


_EVENT_BUS_MAX_BATCH_SIZE = 10


def check_batch_size(target: str, source_params: dict) -> None:
    """Pipes takes at most ten records per batch for an event bus target (measured on AWS)."""
    batch_size = ((source_params or {}).get("DynamoDBStreamParameters") or {}).get("BatchSize")
    if _arn_service(target) == "events" and batch_size is not None and batch_size > _EVENT_BUS_MAX_BATCH_SIZE:
        raise ValueError(_field_error("BatchSize", (
            f"The configured batch size {batch_size} is greater than the max supported batch size "
            f"{_EVENT_BUS_MAX_BATCH_SIZE} for target events.")))


# The patterns AWS names in its messages, verbatim; AWS searches with them, so Source is unanchored.
_JSON_PATH_PATTERN = r"^\$(\.[\w/_-]+(\[(\d+|\*)\])*)*$"
_EVENT_SOURCE_PATTERN = r"(?=[/\.\-_A-Za-z0-9]+)((?!aws\.).*)|(\$(\.[\w/_-]+(\[(\d+|\*)\])*)*)"
_ARN_OR_JSON_PATH_PATTERN = (
    r"^arn:(aws[a-zA-Z0-9-]*):([a-zA-Z0-9\-]+):([a-z]{2,4}((-gov)|(-de)|(-iso([a-z]?)))?-[a-z]+(-\d{1})?)?"
    r":(\d{12})?:(.+)|(\$(\.[\w/_-]+(\[(\d+|\*)\])*)*)$"
)
_EVENT_BUS_MAX_RESOURCES = 10
_ENDPOINT_ID_PATTERN = r"^[A-Za-z0-9\-]+[\.][A-Za-z0-9\-]+$"


def _too_long(value: str, maximum: int) -> list:
    if len(value) > maximum:
        return [f'string "{value}" is too long (length: {len(value)}, maximum allowed: {maximum})']
    return []


def _string_errors(value: str, maximum: int, pattern: str | None = None) -> list:
    errors = []
    if not value:
        errors.append(f'string "{value}" is too short (length: {len(value)}, required minimum: 1)')
    errors += _too_long(value, maximum)
    if pattern and not re.search(pattern, value):
        errors.append(f'ECMA 262 regex "{pattern}" does not match input string "{value}"')
    return errors


_MAX_FILTERS = 5
_MAX_FILTER_PATTERN_LENGTH = 4096
_MAX_INPUT_TEMPLATE_LENGTH = 8192


def _filter_criteria_errors(source_params: dict) -> list:
    filters = ((source_params or {}).get("FilterCriteria") or {}).get("Filters") or []
    errors = []
    if len(filters) > _MAX_FILTERS:
        errors.append(f"array is too long: must have at most {_MAX_FILTERS} elements "
                      f"but instance has {len(filters)} elements")
    for item in filters:
        errors += _too_long(item.get("Pattern", ""), _MAX_FILTER_PATTERN_LENGTH)
    return errors


def check_parameter_schema(source_params: dict, target_params: dict) -> None:
    """CreatePipe and UpdatePipe check FilterCriteria, InputTemplate and EventBridgeEventBusParameters
    against their schema and list every violation in one message (measured on AWS)."""
    target_params = target_params or {}
    errors = _filter_criteria_errors(source_params)
    errors += _too_long(target_params.get("InputTemplate") or "", _MAX_INPUT_TEMPLATE_LENGTH)
    errors += _event_bus_parameter_errors(target_params.get("EventBridgeEventBusParameters") or {})
    if errors:
        raise ValueError("[" + ", ".join(errors) + "]")


def check_filter_patterns(source_params: dict) -> None:
    """Each filter must be an event pattern EventBridge accepts (measured on AWS)."""
    from ministack.services import eventbridge as _eb

    for item in ((source_params or {}).get("FilterCriteria") or {}).get("Filters") or []:
        pattern = item.get("Pattern", "")
        reason = _eb._event_pattern_error(pattern) if pattern else ""
        if reason is not None:
            raise ValueError(_field_error("Pattern", f"Invalid Event Pattern. Reason: {reason}."))


def _event_bus_parameter_errors(params: dict) -> list:
    errors = []
    if "EndpointId" in params:
        errors += _string_errors(params["EndpointId"], 50, _ENDPOINT_ID_PATTERN)
    if "DetailType" in params:
        errors += _string_errors(params["DetailType"], 128)
    if "Source" in params:
        errors += _string_errors(params["Source"], 256, _EVENT_SOURCE_PATTERN)
    resources = params.get("Resources") or []
    if len(resources) > _EVENT_BUS_MAX_RESOURCES:
        errors.append(f"array is too long: must have at most {_EVENT_BUS_MAX_RESOURCES} elements "
                      f"but instance has {len(resources)} elements")
    for resource in resources:
        errors += _string_errors(resource, 1600, _ARN_OR_JSON_PATH_PATTERN)
    if "Time" in params:
        errors += _string_errors(params["Time"], 256, _JSON_PATH_PATTERN)
    return errors


def register_pipe(
    *,
    name: str,
    source: str,
    target: str,
    role_arn: str = "",
    desired_state: str = "RUNNING",
    starting_position: str = "LATEST",
    tags: dict | None = None,
    description: str = "",
):
    pipe_region = get_region()
    # AWS rejects cross-region source/target ARNs before role validation.
    check_same_region(source, target)
    check_target_supported(target)

    arn = f"arn:aws:pipes:{pipe_region}:{get_account_id()}:pipe/{name}"
    state = "STOPPED" if str(desired_state).upper() == "STOPPED" else "RUNNING"
    start = str(starting_position or "LATEST").upper()
    if start not in ("LATEST", "TRIM_HORIZON"):
        start = "LATEST"

    now = int(time.time())
    _pipes[name] = {
        "Name": name,
        "Arn": arn,
        "RoleArn": role_arn,
        "Description": description or "",
        "Source": source,
        "Target": target,
        "DesiredState": state,
        "CurrentState": state,
        "StartingPosition": start,
        "Tags": tags or {},
        "CreationTime": now,
        "LastModifiedTime": now,
    }
    _positions[arn] = _initial_position(_pipes[name])

    _ensure_poller()
    return _pipes[name]


def delete_pipe(name: str):
    pipe = _pipes.pop(name, None)
    if pipe:
        _positions.pop(pipe["Arn"], None)


def _ensure_poller():
    global _poller_started
    with _poller_lock:
        if not _poller_started:
            t = threading.Thread(target=_poll_loop, daemon=True)
            t.start()
            _poller_started = True


def _poll_loop():
    while True:
        try:
            _poll_once()
        except Exception as e:
            logger.error("Pipes poller error: %s", e)
        time.sleep(1 if _pipes.has_any() else 5)


def _poll_once():
    from ministack.services import dynamodb as _ddb

    stream_records = getattr(_ddb, "_stream_records", None)
    if stream_records is None:
        return

    for pipe_account_id, pipe_region, pipe in _iter_all_pipes():
        account_token = _request_account_id.set(pipe_account_id)
        region_token = _request_region.set(pipe_region)
        try:
            _poll_pipe(_ddb, pipe, pipe_account_id)
        finally:
            _request_region.reset(region_token)
            _request_account_id.reset(account_token)


def _poll_pipe(_ddb, pipe: dict, pipe_account_id: str) -> None:
    if pipe.get("CurrentState") != "RUNNING":
        return
    if _arn_service(pipe.get("Source", "")) != "dynamodb":
        return

    source = _dynamodb_stream_source(pipe.get("Source", ""))
    if source is None:
        return
    source_spec, table_name = source
    if source_spec.account_id != pipe_account_id:
        return

    scope = {"account_id": pipe_account_id, "region": source_spec.region}
    # Positions are absolute stream positions: records expiring off the
    # front of the stream must not shift a pipe's read position.
    horizon = _ddb.stream_start_position(table_name, **scope)
    end = _ddb.stream_end_position(table_name, **scope)
    pos = max(int(_positions.get(pipe["Arn"], 0)), horizon)
    if pos >= end:
        return

    limit = None
    if _arn_service(pipe.get("Target", "")) == "events":
        limit = _stream_batch_size(pipe) or _EVENT_BUS_MAX_BATCH_SIZE
    filters = _filter_patterns(pipe)
    # Filtered-out records don't count toward the batch, so with filters every record is read.
    count = end - pos if filters or limit is None else min(end - pos, limit)
    records = _ddb.stream_records_since(table_name, pos, count, **scope)
    offsets = [i for i, rec in enumerate(records) if _passes_filters(filters, rec)]
    if limit is not None and len(offsets) > limit:
        offsets = offsets[:limit]
        consumed = offsets[-1] + 1
    else:
        consumed = len(records)
    delivered = _deliver_batch(pipe, [records[i] for i in offsets]) if offsets else 0
    # Records a filter drops are done with; a failed record is retried from its own position.
    advance = consumed if delivered == len(offsets) else offsets[delivered]
    if advance:
        _positions[pipe["Arn"]] = pos + advance


def _stream_batch_size(pipe: dict):
    return ((pipe.get("SourceParameters") or {}).get("DynamoDBStreamParameters") or {}).get("BatchSize")


def _filter_patterns(pipe: dict) -> list:
    filters = ((pipe.get("SourceParameters") or {}).get("FilterCriteria") or {}).get("Filters") or []
    return [item.get("Pattern", "") for item in filters]


def _passes_filters(patterns: list, record: dict) -> bool:
    """A record goes on when it matches any filter; one no filter matches is dropped (measured on AWS)."""
    from ministack.services import eventbridge as _eb

    return not patterns or any(_eb.matches_document(pattern, record) for pattern in patterns)


def _deliver_batch(pipe: dict, batch: list) -> int:
    """How many records, from the front of the batch, reached the target. The
    rest are left on the stream: the position stops at the first of them and the
    next poll retries from there, until the records age out of the retention window."""
    target_arn = pipe.get("Target", "")
    target_service = _arn_service(target_arn)
    if target_service == "states":
        return len(batch) if _start_state_machine_from_records(target_arn, pipe, batch) else 0
    if target_service == "sns":
        for rec in batch:
            _publish_record_to_sns(target_arn, pipe, rec)
        return len(batch)
    if target_service == "events":
        return _put_records_to_event_bus(target_arn, pipe, batch)
    logger.warning(
        "Pipes %s: holding %d record(s); MiniStack delivers to sns, states and events, "
        "not to %s", pipe.get("Name"), len(batch), target_service or target_arn)
    return 0


def _from_record(value, record):
    """A parameter that is a JSON path takes what the path selects in the record."""
    return select_json_path(value, record) if is_json_path(value) else value


def _as_string(resolved) -> str:
    """A path that matches nothing gives an empty string; anything but a string is sent as JSON."""
    if resolved is NO_MATCH:
        return ""
    return resolved if isinstance(resolved, str) else json.dumps(resolved, separators=(",", ":"))


def _event_bus_value(value, record):
    return _as_string(_from_record(value, record))


def _event_bus_resources(values, record):
    resources = []
    for value in values or []:
        resolved = _from_record(value, record)
        resources.extend(map(_as_string, resolved) if isinstance(resolved, list) else [_as_string(resolved)])
    return resources


_TIMESTAMP = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:\d{2})")


def _event_bus_time(value, record) -> float:
    """Pipes takes a date, ``T``, a time and a zone, and sends PutEvents the epoch seconds."""
    resolved = _from_record(value, record)
    match = _TIMESTAMP.fullmatch(resolved) if isinstance(resolved, str) else None
    if match:
        seconds, fraction, zone = match.groups()
        try:
            moment = datetime.datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone))
            return moment.timestamp() + float(fraction or 0)
        except ValueError:
            pass
    raise ValueError(f"The Time parameter must be a valid timestamp. Received {_as_string(resolved)}.")


_RESERVED_VARIABLES = (
    "aws.pipes.pipe-name", "aws.pipes.pipe-arn", "aws.pipes.source-arn", "aws.pipes.target-arn",
    "aws.pipes.event.ingestion-time", "aws.pipes.event.json", "aws.pipes.event",
)
# A path needs at least one step: Pipes leaves `<$>` in the output as written (measured on AWS).
_PLACEHOLDER = re.compile(
    r"<(\$(?:\.[A-Za-z0-9_/*-]+|\[(?:[0-9]+|\*)\])+|" + "|".join(map(re.escape, _RESERVED_VARIABLES)) + r")>")


def _reserved_variable(name: str, pipe: dict, record: dict):
    if name in ("aws.pipes.event", "aws.pipes.event.json"):
        return record
    if name == "aws.pipes.event.ingestion-time":
        now = datetime.datetime.now(datetime.timezone.utc)
        return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
    return pipe.get({"aws.pipes.pipe-name": "Name", "aws.pipes.pipe-arn": "Arn",
                     "aws.pipes.source-arn": "Source", "aws.pipes.target-arn": "Target"}[name], "")


def _inside_json_strings(template: str, placeholders: list) -> list:
    """For each placeholder, whether it sits between the quotes of a JSON string."""
    states, in_string, escaped, i = [], False, False, 0
    starts = {m.start(): m.end() for m in placeholders}
    while i < len(template):
        if i in starts:
            states.append(in_string)
            i = starts[i]
            continue
        char = template[i]
        if escaped:
            escaped = False
        elif char == "\\" and in_string:
            escaped = True
        elif char == '"':
            in_string = not in_string
        i += 1
    return states


def _template_value(value, in_string: bool, json_template: bool) -> str:
    """In a JSON template an unquoted string is quoted and a path that matches nothing gives `""`;
    between quotes the raw string goes in, escaped; other values go in as JSON (measured on AWS)."""
    if value is NO_MATCH:
        return '""' if json_template and not in_string else ""
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    if in_string:
        return json.dumps(text, ensure_ascii=False)[1:-1]
    if json_template and isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    return text


def render_input_template(template: str, pipe: dict, record: dict) -> str:
    """The record as an InputTemplate turns it into: `<$.path>` and Pipes' reserved variables replaced.
    A template that isn't JSON once its placeholders are filled takes every value as plain text."""
    placeholders = list(_PLACEHOLDER.finditer(template))
    in_strings = _inside_json_strings(template, placeholders)
    pieces, last = [], 0
    for m, in_string in zip(placeholders, in_strings):
        pieces.append(template[last:m.start()])
        pieces.append("" if in_string else "null")
        last = m.end()
    pieces.append(template[last:])
    try:
        json.loads("".join(pieces))
        json_template = True
    except ValueError:
        json_template = False

    out, last = [], 0
    for m, in_string in zip(placeholders, in_strings):
        token = m.group(1)
        value = (_reserved_variable(token, pipe, record) if token.startswith("aws.pipes.")
                 else select_json_path(token, record))
        out.append(template[last:m.start()])
        out.append(_template_value(value, in_string, json_template))
        last = m.end()
    out.append(template[last:])
    return "".join(out)


def _event_bus_entry(bus_arn: str, pipe: dict, params: dict, record: dict) -> dict:
    """Without parameters, Source and DetailType are ``Pipe <name>`` and ``Event from <eventSource>``.
    Source, DetailType, Resources and Time read the record, not what the InputTemplate makes of it.
    Raises ValueError, as Pipes fails the batch before PutEvents, for a Time that is not a timestamp."""
    template = (pipe.get("TargetParameters") or {}).get("InputTemplate")
    entry = {
        "EventBusName": bus_arn,
        "Source": _event_bus_value(params["Source"], record) if params.get("Source")
        else f"Pipe {pipe.get('Name', '')}",
        "DetailType": _event_bus_value(params["DetailType"], record) if params.get("DetailType")
        else f"Event from {record.get('eventSource', '')}",
        "Detail": render_input_template(template, pipe, record) if template else json.dumps(record),
        "Resources": _event_bus_resources(params.get("Resources"), record),
    }
    if params.get("Time"):
        entry["Time"] = _event_bus_time(params["Time"], record)
    return entry


def _event_bus_entry_error(entry: dict) -> str | None:
    """PutEvents refuses an entry whose Source or DetailType is empty, or whose Detail is not a JSON object."""
    for field in ("Source", "DetailType"):
        if not entry[field]:
            return f"Parameter {field} is not valid. Reason: {field} is a required argument."
    try:
        detail = json.loads(entry["Detail"])
    except ValueError:
        detail = None
    if not isinstance(detail, dict):
        return "Detail is malformed."
    return None


def _put_records_to_event_bus(bus_arn: str, pipe: dict, records: list) -> int:
    """One PutEvents for the batch, one event per record with the record as the event detail.

    A Time that isn't a timestamp fails the whole batch before PutEvents. Otherwise every event is
    sent, and the records before the first failed event count as delivered; the retry starts at that
    record and sends the events after it again (measured on AWS)."""
    from ministack.services import eventbridge as _eb

    params = (pipe.get("TargetParameters") or {}).get("EventBridgeEventBusParameters") or {}
    try:
        entries = [_event_bus_entry(bus_arn, pipe, params, rec) for rec in records]
    except ValueError as e:
        logger.warning("Pipes %s: target invocation on %s failed: %s", pipe.get("Name"), bus_arn, e)
        return 0
    errors = {i: error for i, error in enumerate(map(_event_bus_entry_error, entries)) if error}
    sent = [i for i in range(len(entries)) if i not in errors]
    if sent:
        request = {"Entries": [entries[i] for i in sent]}
        if params.get("EndpointId"):
            request["EndpointId"] = params["EndpointId"]
        status, _headers, body = _eb._put_events(request)
        if status >= 400:
            errors.update((i, f"{status}: {body}") for i in sent)
        else:
            results = json.loads(body).get("Entries", [])
            errors.update((i, result["ErrorMessage"]) for i, result in zip(sent, results) if result.get("ErrorCode"))
    if not errors:
        return len(records)
    first = min(errors)
    logger.warning("Pipes %s: PutEvents on %s failed for %d of %d event(s): %s",
                   pipe.get("Name"), bus_arn, len(errors), len(entries), errors[first])
    return first


def _start_state_machine_from_records(sm_arn: str, pipe: dict, records: list) -> bool:
    """Start one execution carrying the batch as the JSON array Pipes delivers.

    `_start_execution` answers the `(status, headers, body)` triple every
    MiniStack handler answers; anything from 400 up means no execution started.
    """
    from ministack.services import stepfunctions as _sfn

    status, _headers, body = _sfn._start_execution({
        "stateMachineArn": sm_arn,
        "input": json.dumps(records),
    })
    if status >= 400:
        logger.warning("Pipes %s: StartExecution on %s failed (%s): %s",
                       pipe.get("Name"), sm_arn, status, body)
        return False
    return True


def _publish_record_to_sns(topic_arn: str, pipe: dict, record: dict):
    from ministack.services import sns as _sns

    try:
        result = _sns.publish_internal(topic_arn, json.dumps(record), f"Pipes {pipe.get('Name', '')}")
    except _sns.SnsPublishError as exc:
        logger.warning("Pipes %s: SNS publish to %s refused: %s", pipe.get("Name"), topic_arn, exc)
        return
    if result is None:
        logger.warning("Pipes %s: SNS topic not found %s", pipe.get("Name"), topic_arn)


def _arn_service(arn: str) -> str:
    """Classify a target ARN for dispatch; invalid stored targets are ignored."""
    try:
        return parse_arn(arn).service
    except ArnParseError:
        return ""


def _table_name_from_stream_arn(stream_arn: str) -> str:
    """Return a DynamoDB table name for Pipes runtime dispatch, or empty string."""
    source = _dynamodb_stream_source(stream_arn)
    return "" if source is None else source[1]


def _dynamodb_stream_source(stream_arn: str):
    """Return the parsed source ARN and table name for a DynamoDB stream."""
    try:
        spec = parse_arn(stream_arn)
    except ArnParseError:
        return None
    if spec.service != "dynamodb":
        return None
    parts = spec.resource.split("/")
    if (
        len(parts) < 4
        or parts[0] != "table"
        or parts[2] != "stream"
        or not parts[1]
        or not parts[3]
    ):
        return None
    return spec, parts[1]


def _pipe_account_id(pipe: dict) -> str:
    try:
        spec = parse_arn(pipe.get("Arn", ""))
    except ArnParseError:
        return get_account_id()
    if spec.service != "pipes" or not spec.account_id:
        return get_account_id()
    return spec.account_id


def _initial_position(pipe: dict) -> int:
    from ministack.services import dynamodb as _ddb

    source = _dynamodb_stream_source(pipe.get("Source", ""))
    if source is None:
        return 0
    source_spec, table_name = source
    pipe_account_id = _pipe_account_id(pipe)
    if source_spec.account_id != pipe_account_id:
        return 0

    stream_records = getattr(_ddb, "_stream_records", None)
    if stream_records is None:
        return 0
    scope = {"account_id": pipe_account_id, "region": source_spec.region}
    if pipe.get("StartingPosition") == "TRIM_HORIZON":
        return _ddb.stream_start_position(table_name, **scope)
    return _ddb.stream_end_position(table_name, **scope)


# ---------------------------------------------------------------------------
# REST/JSON request handler (endpointPrefix "pipes", protocol rest-json).
#
# Op / method / requestUri (botocore pipes/2015-10-07/service-2.json):
#   ListPipes             GET    /v1/pipes
#   CreatePipe            POST   /v1/pipes/{Name}
#   DescribePipe          GET    /v1/pipes/{Name}
#   UpdatePipe            PUT    /v1/pipes/{Name}
#   DeletePipe            DELETE /v1/pipes/{Name}
#   StartPipe             POST   /v1/pipes/{Name}/start
#   StopPipe              POST   /v1/pipes/{Name}/stop
#   ListTagsForResource   GET    /tags/{resourceArn}
#   TagResource           POST   /tags/{resourceArn}
#   UntagResource         DELETE /tags/{resourceArn}
#
# JSON-protocol timestamps are int epoch seconds (Timestamp shape).
# ---------------------------------------------------------------------------

_VALID_REQUESTED_STATE = ("RUNNING", "STOPPED")


def _json_resp(status, body):
    return status, {"Content-Type": "application/json"}, json.dumps(body).encode()


def _error(status, code, message):
    return (
        status,
        {"Content-Type": "application/json", "x-amzn-errortype": code},
        json.dumps({"__type": code, "message": message}).encode(),
    )


def _not_found(name):
    # Matches the real AWS NotFoundException message for DescribePipe/DeletePipe
    # etc. (member: "message").
    return _error(404, "NotFoundException", f"Pipe {name} does not exist.")


def _single(v):
    return v[0] if isinstance(v, list) else v


def _lifecycle_response(pipe):
    """Shape shared by CreatePipe/UpdatePipe/DeletePipe/StartPipe/StopPipe."""
    return {
        "Arn": pipe.get("Arn", ""),
        "Name": pipe.get("Name", ""),
        "DesiredState": pipe.get("DesiredState", "RUNNING"),
        "CurrentState": pipe.get("CurrentState", "RUNNING"),
        "CreationTime": int(pipe.get("CreationTime", 0)),
        "LastModifiedTime": int(pipe.get("LastModifiedTime", pipe.get("CreationTime", 0))),
    }


def _summary(pipe):
    """ListPipes Pipe summary member shape."""
    out = {
        "Name": pipe.get("Name", ""),
        "Arn": pipe.get("Arn", ""),
        "DesiredState": pipe.get("DesiredState", "RUNNING"),
        "CurrentState": pipe.get("CurrentState", "RUNNING"),
        "StateReason": pipe.get("StateReason", ""),
        "CreationTime": int(pipe.get("CreationTime", 0)),
        "LastModifiedTime": int(pipe.get("LastModifiedTime", pipe.get("CreationTime", 0))),
        "Source": pipe.get("Source", ""),
        "Target": pipe.get("Target", ""),
    }
    if pipe.get("Enrichment"):
        out["Enrichment"] = pipe["Enrichment"]
    return out


_OPTIONAL_PIPE_FIELDS = (
    "SourceParameters", "Enrichment", "EnrichmentParameters", "TargetParameters",
    "LogConfiguration", "KmsKeyIdentifier",
)


def _describe_response(pipe):
    out = {
        "Arn": pipe.get("Arn", ""),
        "Name": pipe.get("Name", ""),
        "Description": pipe.get("Description", ""),
        "DesiredState": pipe.get("DesiredState", "RUNNING"),
        "CurrentState": pipe.get("CurrentState", "RUNNING"),
        "StateReason": pipe.get("StateReason", ""),
        "Source": pipe.get("Source", ""),
        "Target": pipe.get("Target", ""),
        "RoleArn": pipe.get("RoleArn", ""),
        "Tags": pipe.get("Tags", {}) or {},
        "CreationTime": int(pipe.get("CreationTime", 0)),
        "LastModifiedTime": int(pipe.get("LastModifiedTime", pipe.get("CreationTime", 0))),
    }
    for key in _OPTIONAL_PIPE_FIELDS:
        if pipe.get(key):
            out[key] = pipe[key]
    # A pipe with no target parameters describes them as {} (measured on AWS).
    out.setdefault("TargetParameters", {})
    return out


# Source fields only CreatePipe takes (absent from the UpdatePipeSource* shapes).
_CREATE_ONLY_SOURCE_FIELDS = {
    "KinesisStreamParameters": ("StartingPosition", "StartingPositionTimestamp"),
    "DynamoDBStreamParameters": ("StartingPosition",),
    "ActiveMQBrokerParameters": ("QueueName",),
    "RabbitMQBrokerParameters": ("QueueName", "VirtualHost"),
    "ManagedStreamingKafkaParameters": ("ConsumerGroupID", "StartingPosition", "TopicName"),
    "SelfManagedKafkaParameters": (
        "AdditionalBootstrapServers", "ConsumerGroupID", "StartingPosition", "TopicName"),
}


def _apply_optional_fields(pipe, body):
    for key in ("Enrichment", "KmsKeyIdentifier"):
        if key in body:
            if body[key]:
                pipe[key] = body[key]
            else:
                pipe.pop(key, None)
    if "LogConfiguration" in body:
        if body["LogConfiguration"]:
            pipe["LogConfiguration"] = copy.deepcopy(body["LogConfiguration"])
        else:
            pipe.pop("LogConfiguration", None)
    for key in ("SourceParameters", "EnrichmentParameters", "TargetParameters"):
        sent = body.get(key)
        if not isinstance(sent, dict):
            continue
        merged = copy.deepcopy(pipe.get(key) or {})
        for sub, value in sent.items():
            kept = {}
            if key == "SourceParameters" and isinstance(merged.get(sub), dict):
                kept = {f: merged[sub][f] for f in _CREATE_ONLY_SOURCE_FIELDS.get(sub, ())
                        if f in merged[sub]}
            merged[sub] = copy.deepcopy(value)
            if kept and isinstance(merged[sub], dict):
                merged[sub].update(kept)
        # An empty Filters list removes the filter, and an empty template is not kept (measured on AWS).
        if not (merged.get("FilterCriteria") or {}).get("Filters"):
            merged.pop("FilterCriteria", None)
        if not merged.get("InputTemplate"):
            merged.pop("InputTemplate", None)
        pipe[key] = merged


def _find_pipe_by_arn(arn):
    for pipe in _pipes.values():
        if pipe.get("Arn") == arn:
            return pipe
    return None


def _create_pipe(name, body):
    if name in _pipes:
        return _error(409, "ConflictException", f"Pipe {name} already exists.")
    source = body.get("Source", "")
    target = body.get("Target", "")
    role_arn = body.get("RoleArn", "")
    desired = str(body.get("DesiredState", "RUNNING")).upper()
    if desired not in _VALID_REQUESTED_STATE:
        return _error(
            400,
            "ValidationException",
            f"DesiredState must be one of {list(_VALID_REQUESTED_STATE)}.",
        )
    source_params = body.get("SourceParameters") or {}
    stream_params = (
        source_params.get("DynamoDBStreamParameters")
        or source_params.get("KinesisStreamParameters")
        or {}
    ) if isinstance(source_params, dict) else {}
    try:
        check_parameter_schema(source_params, body.get("TargetParameters"))
        check_filter_patterns(source_params)
        check_batch_size(target, source_params)
        pipe = register_pipe(
            name=name,
            source=source,
            target=target,
            role_arn=role_arn,
            desired_state=desired,
            starting_position=stream_params.get("StartingPosition") or "LATEST",
            tags=body.get("Tags") or {},
            description=body.get("Description", "") or "",
        )
    except ValueError as e:
        return _error(400, "ValidationException", str(e))
    _apply_optional_fields(pipe, body)
    if _arn_service(source) == "dynamodb" and _arn_service(target) == "events":
        stream = pipe.setdefault("SourceParameters", {}).setdefault("DynamoDBStreamParameters", {})
        stream.setdefault("BatchSize", _EVENT_BUS_MAX_BATCH_SIZE)
    _pipes[name] = pipe
    return _json_resp(200, _lifecycle_response(pipe))


def _describe_pipe(name):
    pipe = _pipes.get(name)
    if pipe is None:
        return _not_found(name)
    return _json_resp(200, _describe_response(pipe))


def _update_pipe(name, body):
    pipe = _pipes.get(name)
    if pipe is None:
        return _not_found(name)
    sent_source_params = body.get("SourceParameters") or {}
    batch_size = (sent_source_params.get("DynamoDBStreamParameters") or {}).get("BatchSize")
    if batch_size is None:
        batch_size = ((pipe.get("SourceParameters") or {}).get("DynamoDBStreamParameters") or {}).get("BatchSize")
    try:
        check_target_supported(body.get("Target") or "")
        check_parameter_schema(sent_source_params, body.get("TargetParameters"))
        check_filter_patterns(sent_source_params)
        check_batch_size(body.get("Target") or pipe.get("Target", ""),
                         {"DynamoDBStreamParameters": {"BatchSize": batch_size}})
    except ValueError as e:
        return _error(400, "ValidationException", str(e))
    if "Description" in body:
        pipe["Description"] = body.get("Description", "") or ""
    if "RoleArn" in body:
        pipe["RoleArn"] = body.get("RoleArn", "") or ""
    if "Target" in body and body.get("Target"):
        pipe["Target"] = body["Target"]
    if "DesiredState" in body:
        desired = str(body.get("DesiredState", "")).upper()
        if desired not in _VALID_REQUESTED_STATE:
            return _error(
                400,
                "ValidationException",
                f"DesiredState must be one of {list(_VALID_REQUESTED_STATE)}.",
            )
        pipe["DesiredState"] = desired
        pipe["CurrentState"] = desired
    _apply_optional_fields(pipe, body)
    pipe["LastModifiedTime"] = int(time.time())
    _pipes[name] = pipe
    return _json_resp(200, _lifecycle_response(pipe))


def _delete_pipe_op(name):
    pipe = _pipes.get(name)
    if pipe is None:
        return _not_found(name)
    resp = {
        "Arn": pipe.get("Arn", ""),
        "Name": pipe.get("Name", ""),
        "DesiredState": "DELETED",
        "CurrentState": "DELETING",
        "CreationTime": int(pipe.get("CreationTime", 0)),
        "LastModifiedTime": int(pipe.get("LastModifiedTime", pipe.get("CreationTime", 0))),
    }
    delete_pipe(name)
    return _json_resp(200, resp)


def _set_state(name, desired):
    pipe = _pipes.get(name)
    if pipe is None:
        return _not_found(name)
    pipe["DesiredState"] = desired
    pipe["CurrentState"] = desired
    pipe["LastModifiedTime"] = int(time.time())
    _pipes[name] = pipe
    return _json_resp(200, _lifecycle_response(pipe))


def _list_pipes(query):
    name_prefix = _single(query.get("NamePrefix"))
    desired_state = _single(query.get("DesiredState"))
    current_state = _single(query.get("CurrentState"))
    source_prefix = _single(query.get("SourcePrefix"))
    target_prefix = _single(query.get("TargetPrefix"))
    limit = _single(query.get("Limit"))

    pipes = sorted(_pipes.values(), key=lambda p: p.get("Name", ""))
    result = []
    for pipe in pipes:
        if name_prefix and not pipe.get("Name", "").startswith(name_prefix):
            continue
        if desired_state and pipe.get("DesiredState") != desired_state:
            continue
        if current_state and pipe.get("CurrentState") != current_state:
            continue
        if source_prefix and not pipe.get("Source", "").startswith(source_prefix):
            continue
        if target_prefix and not pipe.get("Target", "").startswith(target_prefix):
            continue
        result.append(_summary(pipe))

    next_token = None
    if limit:
        try:
            n = int(limit)
            if 0 < n < len(result):
                next_token = result[n]["Name"]
                result = result[:n]
        except (TypeError, ValueError):
            pass

    body = {"Pipes": result}
    if next_token is not None:
        body["NextToken"] = next_token
    return _json_resp(200, body)


def _list_tags(arn):
    pipe = _find_pipe_by_arn(arn)
    if pipe is None:
        return _not_found(arn)
    return _json_resp(200, {"tags": pipe.get("Tags", {}) or {}})


def _tag_resource(arn, body):
    pipe = _find_pipe_by_arn(arn)
    if pipe is None:
        return _not_found(arn)
    pipe.setdefault("Tags", {}).update(body.get("tags", {}) or {})
    return _json_resp(200, {})


def _untag_resource(arn, query):
    pipe = _find_pipe_by_arn(arn)
    if pipe is None:
        return _not_found(arn)
    keys = query.get("tagKeys", [])
    if not isinstance(keys, list):
        keys = [keys]
    tags = pipe.setdefault("Tags", {})
    for k in keys:
        tags.pop(k, None)
    return _json_resp(200, {})


async def handle_request(method, path, headers, body_bytes, query_params):
    try:
        body = json.loads(body_bytes) if body_bytes else {}
    except (json.JSONDecodeError, TypeError):
        body = {}
    if not isinstance(body, dict):
        body = {}

    # Pipe lifecycle sub-actions: /v1/pipes/{Name}/start | /stop
    if path.startswith("/v1/pipes/"):
        rest = path[len("/v1/pipes/"):]
        if rest.endswith("/start"):
            return _set_state(unquote(rest[: -len("/start")]), "RUNNING")
        if rest.endswith("/stop"):
            return _set_state(unquote(rest[: -len("/stop")]), "STOPPED")
        name = unquote(rest)
        if name:
            if method == "POST":
                return _create_pipe(name, body)
            if method == "GET":
                return _describe_pipe(name)
            if method == "PUT":
                return _update_pipe(name, body)
            if method == "DELETE":
                return _delete_pipe_op(name)

    if path == "/v1/pipes" and method == "GET":
        return _list_pipes(query_params)

    # Tag routes: /tags/{resourceArn+}
    if path.startswith("/tags/"):
        arn = unquote(path[len("/tags/"):])
        if method == "GET":
            return _list_tags(arn)
        if method == "POST":
            return _tag_resource(arn, body)
        if method == "DELETE":
            return _untag_resource(arn, query_params)

    return _error(400, "ValidationException", f"No route for {method} {path}")
