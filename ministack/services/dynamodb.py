# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
DynamoDB Service Emulator.
Supports: CreateTable, DeleteTable, DescribeTable, ListTables, UpdateTable,
          PutItem, GetItem, DeleteItem, UpdateItem, Query, Scan,
          BatchWriteItem, BatchGetItem, TransactWriteItems, TransactGetItems,
          DescribeTimeToLive, UpdateTimeToLive,
          DescribeContinuousBackups, UpdateContinuousBackups, DescribeEndpoints,
          TagResource, UntagResource, ListTagsOfResource,
          EnableKinesisStreamingDestination, DisableKinesisStreamingDestination,
          DescribeKinesisStreamingDestination, UpdateKinesisStreamingDestination,
          ExecuteStatement (PartiQL: SELECT, INSERT, UPDATE, DELETE).
Legacy conditional parameters: Expected (PutItem/UpdateItem/DeleteItem),
          KeyConditions (Query), ScanFilter/QueryFilter (Scan/Query).
Uses X-Amz-Target header for action routing (JSON API).
"""

import base64
import binascii
import copy
import csv
import datetime
import gzip
import hashlib
import io
import json
import logging
import math
import os
import re
import struct
import threading
import time
from collections import defaultdict
from decimal import Context, Decimal, InvalidOperation

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import esm_wake, spawn_background
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
    new_uuid,
    now_iso,
    request_scope,
)
from ministack.services._dynamodb_keywords import AWS_KEYWORDS, PartiqlError
from ministack.services._dynamodb_keywords import parse_statement as parse_partiql_statement
from ministack.services._dynamodb_keywords import statement_fingerprint as partiql_statement_fingerprint

logger = logging.getLogger("dynamodb")

_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")


def _conditional_check_failed(data, old_item, message="The conditional request failed"):
    """Standard ConditionalCheckFailedException response, with `Item` populated
    when the caller passed `ReturnValuesOnConditionCheckFailure="ALL_OLD"` and
    we have the prior item. AWS returns the existing item in the error body
    so callers don't have to re-fetch (see CancellationReason / Put / Update /
    Delete shapes in service-2.json)."""
    body = {"__type": "ConditionalCheckFailedException", "message": message}
    if data.get("ReturnValuesOnConditionCheckFailure") == "ALL_OLD" and old_item:
        body["Item"] = old_item
    return 400, {
        "Content-Type": "application/x-amz-json-1.0",
        "x-amzn-errortype": "ConditionalCheckFailedException",
    }, json.dumps(body, ensure_ascii=False).encode("utf-8")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
_DDB_PARTITION_RE = re.compile(r"^aws(?:-[a-z]+)*$")
_DDB_REGION_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)+-[0-9]+$")
_DDB_ACCOUNT_RE = re.compile(r"^[0-9]{12}$")
# CsvOptions.Delimiter: {"max": 1, "min": 1, "pattern": "[,;:|\\t ]"}.
_CSV_DELIMITER_RE = re.compile(r"[,;:|\t ]")

# Real AWS reports Export/Import as IN_PROGRESS at submit time; the flip to
# COMPLETED happens asynchronously. We simulate that by holding IN_PROGRESS
# on the first DescribeExport/DescribeImport calls within this grace window.
_EXPORT_COMPLETE_AFTER_SEC = float(os.environ.get("MINISTACK_DDB_EXPORT_COMPLETE_AFTER_SEC", "1"))
_IMPORT_COMPLETE_AFTER_SEC = 1.0
# "The log group name is /aws-dynamodb/imports. The error log stream name is
# import-id/error."
_IMPORT_LOG_GROUP = "/aws-dynamodb/imports"
# "DynamoDB Import from Amazon S3 can support up to 50 concurrent import jobs".
_IMPORT_CONCURRENCY_LIMIT = 50


# Region-scoped: DynamoDB tables are region-specific in AWS. Account-only
# keying made name lookups find cross-region tables while ARN ops (which
# validate spec.region == request region) rejected them — a self-contradiction
# (B7). Legacy account-scoped persistence migrates via the table's TableArn.
_tables = AccountRegionScopedDict()
_tags = AccountRegionScopedDict()
_ttl_settings = AccountRegionScopedDict()
_pitr_settings = AccountRegionScopedDict()
# Kinesis streaming destinations — TableName -> list of
# {"StreamArn": str, "DestinationStatus": "ACTIVE"|"DISABLED",
#  "ApproximateCreationDateTimePrecision": "MILLISECOND"|"MICROSECOND"}.
# ACTIVE entries get each _emit_stream_event record fanned out via
# kinesis.put_record_internal; DISABLED entries stay on the describe
# response (matching the ~24 h AWS retention window for readability).
_kinesis_destinations = AccountRegionScopedDict()
# Contributor Insights — key is "TableName" or "TableName/index/IndexName".
# Value: {"ContributorInsightsStatus": "ENABLED"|"DISABLED",
#         "LastUpdateDateTime": int epoch, "ContributorInsightsRuleList": [str, ...]}.
_backups = AccountRegionScopedDict()  # BackupArn -> BackupDescription dict
_contributor_insights = AccountRegionScopedDict()
# Resource-based policies — ResourceArn -> {"Policy": str, "RevisionId": str}.
_resource_policies = AccountRegionScopedDict()
# Export tasks — ExportArn -> ExportDescription dict.
_exports = AccountRegionScopedDict()
# Import tasks — ImportArn -> ImportTableDescription dict.
_imports = AccountRegionScopedDict()
_lock = threading.Lock()


# ── Persistence ────────────────────────────────────────────

def get_state():
    tables = AccountRegionScopedDict()
    for (account_id, region, table_name), table in _tables.all_items():
        tables.set_scoped(account_id, region, table_name, copy.deepcopy(
            {k: v for k, v in table.items() if k != _INDEX_MEMBERS}))
    return {
        "tables": tables,
        "tags": copy.deepcopy(_tags),
        "ttl_settings": copy.deepcopy(_ttl_settings),
        "pitr_settings": copy.deepcopy(_pitr_settings),
        "kinesis_destinations": copy.deepcopy(_kinesis_destinations),
        "contributor_insights": copy.deepcopy(_contributor_insights),
        "backups": copy.deepcopy(_backups),
        "resource_policies": copy.deepcopy(_resource_policies),
        "exports": copy.deepcopy(_exports),
        "imports": copy.deepcopy(_imports),
        # Lambda and Pipes persist their read positions, which index these records.
        "stream_records": copy.deepcopy(_stream_records),
        "stream_trimmed": copy.deepcopy(_stream_trimmed),
        "closed_streams": copy.deepcopy(_closed_streams),
    }


def _table_name_from_metadata_key(key) -> str:
    if not isinstance(key, str):
        return str(key)
    return key.split("/index/", 1)[0]


def _metadata_value_region(value) -> str | None:
    if isinstance(value, str) and value.startswith("arn:"):
        try:
            spec = parse_arn(value)
        except ArnParseError:
            return None
        return spec.region or None
    if isinstance(value, dict):
        for nested in value.values():
            region = _metadata_value_region(nested)
            if region:
                return region
    if isinstance(value, (list, tuple, set)):
        for nested in value:
            region = _metadata_value_region(nested)
            if region:
                return region
    return None


def _legacy_regions_for_table_metadata(account_id: str, key, value=None) -> list[str]:
    table_name = _table_name_from_metadata_key(key)
    regions = sorted({
        region
        for (stored_account_id, region, stored_table_name), _table in _tables.all_items()
        if stored_account_id == account_id and stored_table_name == table_name
    })
    value_region = _metadata_value_region(value)
    if value_region and (not regions or value_region in regions):
        return [value_region]
    if len(regions) == 1:
        return regions
    if regions:
        return regions
    return [get_region()]


def _restore_table_name_metadata(store: AccountRegionScopedDict, data) -> None:
    if isinstance(data, AccountRegionScopedDict):
        store.update(data)
        return
    if isinstance(data, AccountScopedDict):
        for (account_id, key), value in data._data.items():
            for region in _legacy_regions_for_table_metadata(account_id, key, value):
                store.set_scoped(account_id, region, key, copy.deepcopy(value))
        return
    if isinstance(data, dict):
        for key, value in data.items():
            if isinstance(key, tuple) and len(key) == 3:
                account_id, _region, original_key = key
                regions = [_region]
            elif isinstance(key, tuple) and len(key) == 2:
                account_id, original_key = key
                regions = _legacy_regions_for_table_metadata(account_id, original_key, value)
            else:
                account_id = get_account_id()
                original_key = key
                regions = _legacy_regions_for_table_metadata(account_id, original_key, value)
            for region in regions:
                store.set_scoped(account_id, region, original_key, copy.deepcopy(value))


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    if data:
        _tables.update(data.get("tables", {}))
        # Restore items as defaultdict(dict) — JSON deserializes as plain dict
        for tbl in _tables.all_values():
            if isinstance(tbl.get("items"), dict) and not isinstance(tbl["items"], defaultdict):
                tbl["items"] = defaultdict(dict, tbl["items"])
            # Migrate legacy SSEDescription shape (pre-#411): convert
            # {Enabled, KMSMasterKeyId} → {Status, KMSMasterKeyArn, SSEType}.
            sse = tbl.get("SSEDescription")
            if sse and "Status" not in sse and ("Enabled" in sse or "KMSMasterKeyId" in sse):
                tbl["SSEDescription"] = _sse_description_from_spec(sse)
        _tags.update(data.get("tags", {}))
        _restore_table_name_metadata(_ttl_settings, data.get("ttl_settings", {}))
        _restore_table_name_metadata(_pitr_settings, data.get("pitr_settings", {}))
        _restore_table_name_metadata(_kinesis_destinations, data.get("kinesis_destinations", {}))
        _restore_table_name_metadata(_contributor_insights, data.get("contributor_insights", {}))
        _backups.update(data.get("backups", {}))
        _resource_policies.update(data.get("resource_policies", {}))
        _exports.update(data.get("exports", {}))
        _imports.update(data.get("imports", {}))
        _stream_records.update(data.get("stream_records", {}))
        _stream_trimmed.update(data.get("stream_trimmed", {}))
        _closed_streams.update(data.get("closed_streams", {}))
        # No worker on this side of the restart; DescribeImport closes it out.
        for _desc in _imports._data.values():
            if isinstance(_desc, dict) and _desc.get("ImportStatus") == "IN_PROGRESS":
                _desc["_orphaned"] = True




# ---------------------------------------------------------------------------
# Validation helpers — AWS-canonical limit + format enforcement.
#
# Sources:
#   * botocore service-2.json (2012-08-10) — shape ranges and required fields.
#   * AWS DynamoDB Developer Guide:
#     - "Service, account, and table quotas" (400 KB items, 38-digit numbers,
#        1E+126/-1E-130 magnitude bounds, 25 items per BatchWriteItem,
#        100 items per BatchGetItem, 100/4MB per TransactWriteItems).
#     - "Working with items" (empty sets rejected, no duplicate set elements,
#        attribute-name + value bytes count toward size).
#     - "Reserved words" (https://docs.aws.amazon.com/amazondynamodb/latest/
#        developerguide/ReservedWords.html).
# ---------------------------------------------------------------------------

# Numeric bounds per AWS docs.
_DDB_NUM_MAX_DIGITS = 38
_DDB_NUM_POS_MAX_EXP = 126   # |n| <= 9.9999...E+125 (positive 126 inclusive)
_DDB_NUM_NEG_MIN_EXP = -130  # smallest non-zero magnitude is 1E-130

# Item size caps.
_DDB_ITEM_MAX_BYTES = 400 * 1024
# TransactWriteItems / TransactGetItems caps.
_DDB_TXN_WRITE_MAX_ITEMS = 100
_DDB_TXN_GET_MAX_ITEMS = 100
_DDB_TXN_MAX_BYTES = 4 * 1024 * 1024
# Batch caps.
_DDB_BATCH_WRITE_MAX = 25
_DDB_BATCH_GET_MAX = 100
# Expression size limit (bytes of the expression string).
_DDB_EXPR_MAX_BYTES = 4096
# Key attribute value length limits.
_DDB_KEY_MAX_BYTES = 2048
_DDB_SORT_KEY_MAX_BYTES = 1024
# Document nesting depth limit (32 levels, leaf is at level 32 means 31 nesting levels for containers).
_DDB_MAX_NESTING_DEPTH = 32


_DDB_NUM = Context(prec=38)  # DynamoDB Numbers carry up to 38 significant digits


def _ddb_canonicalize_number(s: str) -> str | None:
    """The canonical form of a Number string, or None when DynamoDB refuses it."""
    if s is None:
        return None
    if not isinstance(s, str) or not s:
        return None
    if _number_error(s):
        return None
    # AWS rejects numbers with whitespace or underscores even though Python's
    # Decimal() accepts them (e.g. " 5", "5 ", "1_000").
    if s != s.strip() or '_' in s:
        return None
    raw = s
    # Reject empty / sign-only / non-numeric.
    try:
        d = Decimal(raw)
    except InvalidOperation:
        return None
    if d.is_nan() or d.is_infinite():
        return None
    # Significant-digit count: digits of the coefficient excluding leading zeros.
    sign, digits, exp = d.as_tuple()
    # Strip trailing zeros from significand to get true significant-digit count.
    sig = list(digits)
    while len(sig) > 1 and sig[-1] == 0:
        sig.pop()
        exp += 1
    while len(sig) > 1 and sig[0] == 0:
        sig.pop(0)
    if len(sig) > _DDB_NUM_MAX_DIGITS:
        return None
    if d == 0:
        return "0"
    # Magnitude check: AWS limits magnitude such that the decimal exponent of
    # the leading digit lies in [-130, 125]. Compute as adjusted exponent =
    # exp + (number_of_digits - 1). DynamoDB accepts 1E-130 through 9.9999E+125.
    adjusted = exp + len(sig) - 1
    if adjusted > _DDB_NUM_POS_MAX_EXP - 1:  # > 125
        return None
    if adjusted < _DDB_NUM_NEG_MIN_EXP:  # < -130
        return None
    # Canonical string: use Decimal's normalize but format without trailing zeros
    # and without unnecessary leading zeros.
    # Decimal's normalize() returns scientific notation for very large/small;
    # we want the human-readable form when reasonable. Format manually.
    sign_str = "-" if sign else ""
    digits_str = "".join(str(x) for x in sig)
    if exp >= 0:
        text = digits_str + "0" * exp
        return sign_str + text
    # exp < 0
    point = len(digits_str) + exp
    if point <= 0:
        text = "0." + "0" * (-point) + digits_str
    else:
        text = digits_str[:point] + "." + digits_str[point:]
    # Strip trailing dot if any.
    if text.endswith("."):
        text = text[:-1]
    return sign_str + text


_NESTING_MSG = ("Nesting Levels have exceeded supported limits: "
                "Attributes in the item have nested levels beyond supported limit")


# Past this leaf level the single-item operations refuse a value by a second check.
_DDB_SECOND_NESTING_LEVEL = 62


def _nesting_level(value, depth: int = 1) -> int:
    """Level of the deepest leaf, counting the attribute itself as level 1."""
    if not isinstance(value, dict) or len(value) != 1:
        return depth
    (vtype, vval), = value.items()
    children = vval.values() if vtype == "M" and isinstance(vval, dict) else (
        vval if vtype == "L" and isinstance(vval, list) else ())
    return max((_nesting_level(v, depth + 1) for v in children), default=depth)


def _value_nesting_error(values: dict, first_level: int) -> tuple | None:
    """ExpressionAttributeValues nested past ``first_level`` are refused in the envelope, and past
    the second limit naming the key."""
    deepest = None
    for key, value in values.items():
        level = _nesting_level(value)
        if level > _DDB_SECOND_NESTING_LEVEL:
            return error_response_json("ValidationException",
                f"ExpressionAttributeValues contains invalid value: {_NESTING_MSG} for key {key}", 400)
        if level > first_level and deepest is None:
            deepest = key
    if deepest is not None:
        return error_response_json("ValidationException", f"1 validation error detected: {_NESTING_MSG}", 400)
    return None


def _nesting_exceeded(value, depth: int = 1) -> bool:
    if depth > _DDB_MAX_NESTING_DEPTH:
        return True
    if not isinstance(value, dict) or len(value) != 1:
        return False
    (vtype, vval), = value.items()
    if vtype == "M" and isinstance(vval, dict):
        return any(_nesting_exceeded(v, depth + 1) for v in vval.values())
    if vtype == "L" and isinstance(vval, list):
        return any(_nesting_exceeded(v, depth + 1) for v in vval)
    return False


_NOT_NUMERIC = "The parameter cannot be converted to a numeric value"
_NUM_OVERFLOW = "Number overflow. Attempting to store a number with magnitude larger than supported range"
_NUM_UNDERFLOW = "Number underflow. Attempting to store a number with magnitude smaller than supported range"
_NUM_DIGITS = "Attempting to store more than 38 significant digits in a Number"
_NUMBER_TEXT_RE = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)(?:[eE]([+-]?\d+))?$")


def _number_error(text) -> str | None:
    """Why DynamoDB refuses a number: the exponent is read as a 64-bit integer before the
    magnitude (1E-130 to 9.99E+125, zero by the exponent it is written with) and the 38 digits."""
    if not isinstance(text, str):
        return f"{_NOT_NUMERIC}: {text}"
    match = _NUMBER_TEXT_RE.match(text)
    if not match:
        return f"{_NOT_NUMERIC}: {text}"
    exponent = int(match.group(2) or 0)
    if not -(2 ** 63) <= exponent < 2 ** 63:
        return f"{_NOT_NUMERIC}: {text}"
    integer, _, fraction = match.group(1).partition(".")
    digits = (integer + fraction).lstrip("0")
    # BigDecimal's precision - scale - 1; zero has a precision of 1.
    adjusted = max(len(digits), 1) - (len(fraction) - exponent) - 1
    if adjusted > _DDB_NUM_POS_MAX_EXP - 1:
        return _NUM_OVERFLOW
    if adjusted < _DDB_NUM_NEG_MIN_EXP:
        return _NUM_UNDERFLOW
    if len(digits.rstrip("0")) > _DDB_NUM_MAX_DIGITS:
        return _NUM_DIGITS
    return None


def _duplicate_set_message(vtype: str, members: list) -> str | None:
    """A set is read into a sorted set: the message lists what was read, in byte order, then the
    repeat, then the members not yet read."""
    if vtype == "NS":
        canon = [_ddb_canonicalize_number(m) if isinstance(m, str) else m for m in members]
        if len(set(canon)) == len(canon):
            return None
        return "One or more parameter values were invalid: Input collection contains duplicates."
    def order(m):
        if vtype == "BS":
            try:
                return base64.b64decode(m) if isinstance(m, str) else bytes(m)
            except (ValueError, TypeError):
                return str(m).encode()
        return str(m).encode("utf-8")
    seen = {}
    for i, member in enumerate(members):
        k = order(member)
        if k in seen:
            shown = [seen[x] for x in sorted(seen)] + [member] + list(members[i + 1:])
            if vtype == "BS":
                return ("One or more parameter values were invalid: Input collection "
                        f"{json.dumps(shown, separators=(',', ':'))}of type BS contains duplicates.")
            return ("One or more parameter values were invalid: Input collection "
                    f"{json.dumps(shown, ensure_ascii=False)} contains duplicates.")
        seen[k] = member
    return None


def _attribute_value_error(value) -> str | None:
    """The first bad number or duplicate set member in a value, in document order."""
    if not isinstance(value, dict) or len(value) != 1:
        return None
    (vtype, vval), = value.items()
    if vtype == "N":
        return _number_error(vval)
    if vtype in ("SS", "NS", "BS") and isinstance(vval, list):
        if vtype == "NS":
            for member in vval:
                err = _number_error(member)
                if err:
                    return err
        return _duplicate_set_message(vtype, vval)
    if vtype == "M" and isinstance(vval, dict):
        children = vval.values()
    elif vtype == "L" and isinstance(vval, list):
        children = vval
    else:
        return None
    for child in children:
        err = _attribute_value_error(child)
        if err:
            return err
    return None


def _request_values(data) -> list:
    """Every attribute value a single-table request carries."""
    values = []
    for field in ("Item", "Key", "ExclusiveStartKey", "ExpressionAttributeValues"):
        container = data.get(field)
        if isinstance(container, dict):
            values.extend(container.values())
    for field in ("AttributeUpdates", "Expected"):
        for spec in (data.get(field) or {}).values() if isinstance(data.get(field), dict) else ():
            if isinstance(spec, dict):
                if "Value" in spec:
                    values.append(spec["Value"])
                values.extend(spec.get("AttributeValueList") or [])
    for field in ("KeyConditions", "QueryFilter"):
        for spec in (data.get(field) or {}).values() if isinstance(data.get(field), dict) else ():
            if isinstance(spec, dict):
                values.extend(spec.get("AttributeValueList") or [])
    return values


def _values_error_response(values, envelope: bool) -> tuple | None:
    for value in values:
        err = _attribute_value_error(value)
        if err:
            return error_response_json("ValidationException",
                                       f"1 validation error detected: {err}" if envelope else err, 400)
    return None


def _validate_attribute_value(attr_name: str, value: dict, _depth: int = 1) -> tuple | None:
    """Recursively validate a single attribute value. Returns an error response
    tuple if invalid, or None if OK. May mutate `value` to canonicalize numbers.
    _depth starts at 1 (top-level attribute value); containers increment before
    recursing. AWS enforces a maximum nesting depth of 32 levels.
    """
    if _depth > _DDB_MAX_NESTING_DEPTH:
        return error_response_json("ValidationException", _NESTING_MSG, 400)
    if not isinstance(value, dict) or not value:
        return error_response_json("ValidationException",
            "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes", 400)
    if len(value) != 1:
        return error_response_json("ValidationException",
            "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes", 400)
    (vtype, vval), = value.items()
    if vtype == "S":
        if not isinstance(vval, str):
            return error_response_json("ValidationException",
                "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes", 400)
    elif vtype == "N":
        canon = _ddb_canonicalize_number(vval)
        if canon is None:
            return error_response_json("ValidationException",
                f"The parameter cannot be converted to a numeric value: {vval}", 400)
        value["N"] = canon
    elif vtype == "B":
        # Per AWS docs: "An attribute value can be an empty string or empty
        # binary value if the attribute is not used for a table or index key."
        # The key-specific empty-binary rejection is enforced separately at
        # PutItem / UpdateItem level, so accept empty binary for non-key here.
        if not isinstance(vval, (str, bytes)):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: Binary attribute value type mismatch", 400)
    elif vtype == "BOOL":
        if not isinstance(vval, bool):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: BOOL value must be true or false", 400)
    elif vtype == "NULL":
        if vval is not True:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: Null attribute value types must have the value of true", 400)
    elif vtype == "SS":
        if not isinstance(vval, list) or not vval:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: An string set  may not be empty", 400)
        if len(set(vval)) != len(vval):
            return error_response_json("ValidationException",
                f"One or more parameter values were invalid: Input collection [{', '.join(str(v) for v in vval)}] contains duplicates.", 400)
        for s in vval:
            if not isinstance(s, str):
                return error_response_json("ValidationException",
                    "One or more parameter values were invalid: An string set may not be empty", 400)
    elif vtype == "NS":
        if not isinstance(vval, list) or not vval:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: An number set  may not be empty", 400)
        seen = set()
        new_vals = []
        for n in vval:
            canon = _ddb_canonicalize_number(n if isinstance(n, str) else str(n))
            if canon is None:
                return error_response_json("ValidationException",
                    f"The parameter cannot be converted to a numeric value: {n}", 400)
            if canon in seen:
                return error_response_json("ValidationException",
                    f"One or more parameter values were invalid: Input collection [{', '.join(str(v) for v in vval)}] contains duplicates.", 400)
            seen.add(canon)
            new_vals.append(canon)
        value["NS"] = new_vals
    elif vtype == "BS":
        if not isinstance(vval, list) or not vval:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: Binary sets should not be empty", 400)
        seen = set()
        for b in vval:
            # Empty binary members (zero-length) ARE allowed in BS sets — only
            # empty SS members (empty strings) are forbidden. Binary key attributes
            # are forbidden separately; here we only validate the set value.
            key = b if isinstance(b, str) else (b.decode("latin-1") if isinstance(b, bytes) else None)
            if key is None:
                return error_response_json("ValidationException",
                    "One or more parameter values were invalid: Binary set element must be binary type", 400)
            if key in seen:
                return error_response_json("ValidationException",
                    f"One or more parameter values were invalid: Input collection [{', '.join(str(v) for v in vval)}]of type BS contains duplicates.", 400)
            seen.add(key)
    elif vtype == "L":
        if not isinstance(vval, list):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: List must be a list", 400)
        for sub in vval:
            err = _validate_attribute_value(attr_name, sub, _depth + 1)
            if err:
                return err
    elif vtype == "M":
        if not isinstance(vval, dict):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: Map must be a map", 400)
        for k, sub in vval.items():
            err = _validate_attribute_value(attr_name, sub, _depth + 1)
            if err:
                return err
    else:
        return error_response_json("ValidationException",
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes", 400)
    return None


def _attribute_value_size(value: dict) -> int:
    """Estimated byte size of an AttributeValue per AWS accounting.

    AWS docs: "The size of an item is the sum of the lengths of its attribute
    names and values." Per-type rules approximated from public guidance:
      - String/Binary: byte length of the value.
      - Number: 1 byte + ceil(digits / 2) bytes (max 21 bytes per number).
      - Boolean/Null: 1 byte.
      - List/Map: 3 bytes overhead + 1 byte per element + sum of child sizes.
      - SS/NS/BS: sum of element sizes.
    """
    if not isinstance(value, dict) or len(value) != 1:
        return 0
    (vtype, vval), = value.items()
    if vtype == "S":
        return len(vval.encode("utf-8")) if isinstance(vval, str) else 0
    if vtype == "N":
        return _number_size_bytes(vval)
    if vtype == "B":
        if isinstance(vval, bytes):
            return len(vval)
        try:
            import base64
            return len(base64.b64decode(vval))
        except Exception:
            return len(vval) if isinstance(vval, str) else 0
    if vtype in ("BOOL", "NULL"):
        return 1
    if vtype == "SS":
        return sum(len(s.encode("utf-8")) for s in vval if isinstance(s, str))
    if vtype == "NS":
        return sum(_number_size_bytes(n) for n in vval)
    if vtype == "BS":
        total = 0
        for b in vval:
            if isinstance(b, bytes):
                total += len(b)
            else:
                try:
                    import base64
                    total += len(base64.b64decode(b))
                except Exception:
                    total += len(b) if isinstance(b, str) else 0
        return total
    if vtype == "L":
        return 3 + sum(1 + _attribute_value_size(sub) for sub in vval if isinstance(sub, dict))
    if vtype == "M":
        total = 3
        for k, sub in vval.items():
            total += 1 + len(k.encode("utf-8")) + _attribute_value_size(sub)
        return total
    return 0


# A Query/Scan page holds at most 1 MB of items read, before any filter.
_DDB_PAGE_SIZE_BYTES = 1_048_576


def _start_key_type_error(table, esk) -> bool:
    """An ExclusiveStartKey attribute whose type is not the one its key schema declares."""
    for name, av in esk.items():
        expected = _get_attr_type(table, name)
        if not (isinstance(av, dict) and len(av) == 1) or (expected and next(iter(av)) != expected):
            return True
    return False


def _paginate_evaluated_items(items, limit, table, index_name=None):
    """One Query/Scan page: up to ``Limit`` items, ending on the item that takes the data read past
    1 MB, which is returned (AWS capture via paritysuite, 2026-11-29). An index read that fetches
    nothing counts the index entry. Returns (page, stopped_at_boundary)."""
    page = []
    page_bytes = 0
    for item in items:
        entry = _apply_index_projection(item, table, index_name) if index_name else item
        item_bytes = _item_size_bytes(entry)
        page.append(item)
        page_bytes += item_bytes
        if (limit is not None and len(page) >= int(limit)) or page_bytes >= _DDB_PAGE_SIZE_BYTES:
            return page, True
    return page, False


def _number_size_bytes(text) -> int:
    """Base-100 digit pairs aligned on the decimal point, plus 1, plus 1 if negative."""
    s = str(text).strip()
    negative = s.startswith("-")
    s = s.lstrip("+-")
    mantissa, _, exp_text = s.lower().partition("e")
    whole, _, fraction = mantissa.partition(".")
    digits = whole + fraction
    if not digits.isdigit() or (exp_text and not exp_text.lstrip("+-").isdigit()):
        return 1
    exponent = (int(exp_text) if exp_text else 0) - len(fraction)
    stripped = digits.lstrip("0").rstrip("0")
    if not stripped:
        return 1
    exponent += len(digits.lstrip("0")) - len(stripped)
    if exponent % 2:
        stripped += "0"
    if len(stripped) % 2:
        stripped = "0" + stripped
    return 1 + len(stripped) // 2 + (1 if negative else 0)


def _item_size_bytes(item: dict) -> int:
    total = 0
    if not isinstance(item, dict):
        return 0
    for name, value in item.items():
        total += len(name.encode("utf-8"))
        total += _attribute_value_size(value)
    return total


_ITEM_SIZE_MSG = "Item size has exceeded the maximum allowed size"
_UPDATE_SIZE_MSG = "Item size to update has exceeded the maximum allowed size"


def _update_request_charge(expr: str, attr_values: dict, attr_names: dict, item_before: dict) -> int:
    """What UpdateItem's SET and ADD clauses are given: every attribute name in the target path (aliases
    resolved, list indexes free) plus each value operand, as given, at every use. Paths read from, the
    key, REMOVE and DELETE cost nothing."""
    names = attr_names or {}
    values = attr_values or {}

    def target_cost(path):
        return sum(len(p.encode("utf-8")) for p in path if not isinstance(p, int))

    def operand(tokens):
        if not tokens:
            return 0
        if tokens[0][0] == "VALUE_REF" and len(tokens) == 1:
            return _attribute_value_size(values.get(tokens[0][1]))
        if tokens[0][0] == "IDENT" and len(tokens) > 1 and tokens[1][0] == "LPAREN":
            close = _find_matching_paren(tokens, 1)
            return sum(expression(arg) for arg in _split_by_comma(tokens[2:close]))
        if tokens[0][0] == "LPAREN":
            return expression(tokens[1:_find_matching_paren(tokens, 0)])
        return 0

    def expression(tokens):
        depth = 0
        for i, tok in enumerate(tokens):
            depth += tok[0] == "LPAREN"
            depth -= tok[0] == "RPAREN"
            if depth == 0 and tok[0] in ("PLUS", "MINUS") and i > 0:
                return operand(tokens[:i]) + expression(tokens[i + 1:])
        return operand(tokens)

    clauses = []
    for tok in _tokenize(expr):
        if tok[0] == "IDENT" and tok[1].upper() in ("SET", "REMOVE", "ADD", "DELETE"):
            clauses.append((tok[1].upper(), []))
        elif tok[0] != "EOF" and clauses:
            clauses[-1][1].append(tok)
    size = 0
    for clause, tokens in clauses:
        for action in _split_by_comma(tokens):
            if clause == "SET":
                eq = next((i for i, t in enumerate(action) if t[0] == "EQ"), len(action))
                size += target_cost(_parse_path_from_tokens(action[:eq], names)) + expression(action[eq + 1:])
            elif clause == "ADD":
                path = _parse_path_from_tokens(action[:-1], names)
                added = values.get(action[-1][1]) if action[-1][0] == "VALUE_REF" else None
                size += target_cost(path) + _attribute_value_size(added)
    return size

def _key_length_error(item: dict, pk_name: str | None, sk_name: str | None) -> tuple | None:
    # Key attribute value length limits: partition key max 2048 bytes, sort key max 1024 bytes.
    for key_name, max_bytes in ((pk_name, _DDB_KEY_MAX_BYTES), (sk_name, _DDB_SORT_KEY_MAX_BYTES)):
        if not key_name or key_name not in item:
            continue
        raw = item[key_name]
        if not isinstance(raw, dict) or len(raw) != 1:
            continue
        (ktype, kval), = raw.items()
        key_bytes = 0
        if ktype == "S" and isinstance(kval, str):
            key_bytes = len(kval.encode("utf-8"))
        elif ktype == "B":
            try:
                key_bytes = len(base64.b64decode(kval)) if isinstance(kval, str) else len(kval)
            except Exception:
                key_bytes = len(kval) if isinstance(kval, (str, bytes)) else 0
        if key_bytes > max_bytes:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes" if key_name == sk_name else
                "One or more parameter values were invalid: Aggregated size of all hash keys has exceeded the size limit of 2048 bytes", 400)
    return None


def _validate_item(item: dict, pk_name: str | None = None, sk_name: str | None = None,
                   size_msg: str = _ITEM_SIZE_MSG) -> tuple | None:
    """Validate a full item: each attribute, then total size cap. Mutates
    Number values to canonical form."""
    if not isinstance(item, dict):
        return error_response_json("ValidationException",
            "Item must be a structure", 400)
    for name, value in item.items():
        # Empty string/binary not allowed for hash/sort key attributes
        if name in (pk_name, sk_name):
            err = _empty_key_value_error(name, value)
            if err:
                return err
        err = _validate_attribute_value(name, value)
        if err:
            return err
    err = _key_length_error(item, pk_name, sk_name)
    if err:
        return err
    if _item_size_bytes(item) > _DDB_ITEM_MAX_BYTES:
        return error_response_json("ValidationException", size_msg, 400)
    return None

# DynamoDB Streams: table_name -> list of stream records
# Each record follows the DynamoDB Streams event format consumed by Lambda ESMs.
_stream_records = AccountRegionScopedDict()


def _stream_label() -> str:
    """A DynamoDB stream label: ISO 8601 with millisecond precision and NO
    trailing ``Z``, matching the form AWS puts in a stream ARN — e.g.
    ``2015-05-11T21:21:33.291`` (not ``now_iso()``'s ``...291Z``)."""
    return now_iso()[:-1]
# Records dropped off the front of each table's stream, so a consumer's read
# position stays an absolute index into the stream rather than an offset into
# the surviving slice.
_stream_trimmed = AccountRegionScopedDict()
_stream_seq_counter = 0
_stream_seq_lock = threading.Lock()

# AWS DynamoDB Streams keeps records for 24 hours; retention is purely
# time-based, so records are expired by age and by nothing else.
_STREAM_RETENTION_SECONDS = 24 * 60 * 60


def _record_age_cutoff(record: dict, cutoff: float) -> bool:
    created = (record.get("dynamodb") or {}).get("ApproximateCreationDateTime")
    if not created:
        # No creation time to age against (restored or hand-built records) —
        # keep it rather than treating it as infinitely old.
        return False
    return created < cutoff


def _trim_stream_records(table_name: str, *, account_id=None, region=None) -> None:
    """Expire a table's stream records older than the retention window.

    Called from the read paths as well as on write, so a stream that stopped
    receiving records still ages out of its retention window.
    """
    if account_id is None or region is None:
        records = _stream_records.get(table_name)
    else:
        records = _stream_records.get_scoped(account_id, region, table_name)
    if not records:
        return
    cutoff = time.time() - _STREAM_RETENTION_SECONDS
    expired = 0
    while expired < len(records) and _record_age_cutoff(records[expired], cutoff):
        expired += 1
    if not expired:
        return
    del records[:expired]
    if account_id is None or region is None:
        _stream_trimmed[table_name] = _stream_trimmed.get(table_name, 0) + expired
    else:
        _stream_trimmed.set_scoped(
            account_id, region, table_name,
            _stream_trimmed.get_scoped(account_id, region, table_name, 0) + expired,
        )


def _live_stream_records(table_name: str, account_id=None, region=None) -> list[dict]:
    if account_id is None or region is None:
        return _stream_records.get(table_name) or []
    return _stream_records.get_scoped(account_id, region, table_name) or []


def _trimmed_count(table_name: str, account_id=None, region=None) -> int:
    if account_id is None or region is None:
        return _stream_trimmed.get(table_name, 0)
    return _stream_trimmed.get_scoped(account_id, region, table_name, 0)


def stream_start_position(table_name: str, *, account_id=None, region=None) -> int:
    """Oldest position still readable from a table's stream (TRIM_HORIZON)."""
    _trim_stream_records(table_name, account_id=account_id, region=region)
    return _trimmed_count(table_name, account_id, region)


def stream_end_position(table_name: str, *, account_id=None, region=None) -> int:
    """Position just past the newest record in a table's stream (LATEST)."""
    _trim_stream_records(table_name, account_id=account_id, region=region)
    return (
        _trimmed_count(table_name, account_id, region)
        + len(_live_stream_records(table_name, account_id, region))
    )


def stream_records_since(
    table_name: str, position: int, limit: int, *, account_id=None, region=None
) -> list[dict]:
    """Read up to ``limit`` records from an absolute stream position. A position
    behind the trim horizon resumes at the horizon, as an AWS shard iterator
    does once its records expire."""
    _trim_stream_records(table_name, account_id=account_id, region=region)
    records = _live_stream_records(table_name, account_id, region)
    offset = max(0, position - _trimmed_count(table_name, account_id, region))
    return records[offset:offset + limit]


def stream_live_records(table_name: str, *, account_id=None, region=None) -> list[dict]:
    """The table's unexpired records, oldest first. Index ``i`` in this list is
    absolute position ``stream_start_position(...) + i``."""
    _trim_stream_records(table_name, account_id=account_id, region=region)
    return _live_stream_records(table_name, account_id, region)


# Streams closed by disabling them or deleting their table, by stream ARN.
# "If you disable a stream on a table, the data in the stream continues to be
# readable for 24 hours."
_closed_streams = AccountRegionScopedDict()


def _sweep_closed_streams() -> None:
    cutoff = time.time() - _STREAM_RETENTION_SECONDS
    for (account_id, region, arn), closed in _closed_streams.all_items():
        if closed["ClosedAt"] < cutoff:
            _closed_streams.pop_scoped(account_id, region, arn, None)


def stream_shard_id(stream_arn: str) -> str:
    """The one shard of a stream: shardId-<20 digits>-<8 hex>, its own to each stream."""
    digest = hashlib.sha256(stream_arn.encode("utf-8")).hexdigest()
    return f"shardId-{int(digest[8:24], 16) % 10 ** 20:020d}-{digest[:8]}"


def closed_streams_for(table_name: str) -> list:
    """(arn, closed stream) of a table's earlier streams still within retention."""
    _sweep_closed_streams()
    return [(arn, c) for arn, c in _closed_streams.items() if c.get("TableName") == table_name]


def closed_stream(stream_arn: str) -> dict | None:
    """The closed stream ``stream_arn`` with its unexpired records, or None."""
    _sweep_closed_streams()
    closed = _closed_streams.get(stream_arn)
    if closed is None:
        return None
    records = closed["records"]
    cutoff = time.time() - _STREAM_RETENTION_SECONDS
    expired = 0
    while expired < len(records) and _record_age_cutoff(records[expired], cutoff):
        expired += 1
    if expired:
        del records[:expired]
        closed["trimmed"] += expired
    return closed


def _stream_enabled(table_or_request):
    return bool((table_or_request.get("StreamSpecification") or {}).get("StreamEnabled"))


def drop_stream_records(table_name: str, table: dict | None = None) -> None:
    """Detach the table's current stream; an enabled one stays readable as closed."""
    records = _stream_records.pop(table_name, None) or []
    trimmed = _stream_trimmed.pop(table_name, 0)
    spec = (table or {}).get("StreamSpecification") or {}
    arn = (table or {}).get("LatestStreamArn")
    if not spec.get("StreamEnabled") or not arn:
        return
    _sweep_closed_streams()
    _closed_streams[arn] = {
        "TableName": table_name,
        "StreamLabel": table.get("LatestStreamLabel", ""),
        "StreamViewType": spec.get("StreamViewType", "NEW_AND_OLD_IMAGES"),
        "KeySchema": copy.deepcopy(table.get("KeySchema", [])),
        "CreationRequestDateTime": table.get("CreationDateTime", 0),
        "ClosedAt": time.time(),
        "records": records,
        "trimmed": trimmed,
    }


def _next_stream_seq():
    global _stream_seq_counter
    with _stream_seq_lock:
        _stream_seq_counter += 1
        return f"{int(time.time() * 1000):020d}{_stream_seq_counter:010d}"


def _build_change_record(table: dict, event_name: str, old_item: dict | None, new_item: dict | None, view_type: str,
                         ttl: bool = False) -> dict:
    """Build a DynamoDB Streams-shaped change record. ``view_type`` controls
    whether OldImage / NewImage are populated."""
    record: dict = {
        "eventID": new_uuid(),
        "eventName": event_name,
        "eventVersion": "1.1",
        "eventSource": "aws:dynamodb",
        "awsRegion": get_region(),
        "dynamodb": {
            "ApproximateCreationDateTime": int(time.time()),
            "Keys": {},
            "SequenceNumber": _next_stream_seq(),
            "SizeBytes": 0,
            "StreamViewType": view_type,
        },
        "eventSourceARN": table.get("LatestStreamArn") or f"{table['TableArn']}/stream/{_stream_label()}",
    }

    ref_item = new_item or old_item or {}
    pk_name = table["pk_name"]
    sk_name = table["sk_name"]
    if pk_name and pk_name in ref_item:
        record["dynamodb"]["Keys"][pk_name] = ref_item[pk_name]
    if sk_name and sk_name in ref_item:
        record["dynamodb"]["Keys"][sk_name] = ref_item[sk_name]

    if view_type in ("NEW_AND_OLD_IMAGES", "OLD_IMAGE") and old_item:
        record["dynamodb"]["OldImage"] = old_item
    if view_type in ("NEW_AND_OLD_IMAGES", "NEW_IMAGE") and new_item:
        record["dynamodb"]["NewImage"] = new_item
    if ttl:
        record["userIdentity"] = {"PrincipalId": "dynamodb.amazonaws.com", "Type": "Service"}

    return record


def _emit_stream_event(table_name: str, event_name: str, old_item: dict | None, new_item: dict | None,
                       replicate: bool = True, ttl: bool = False):
    """Emit a change to DynamoDB Streams (if enabled) and to any ACTIVE Kinesis
    streaming destinations registered for this table.

    AWS treats DynamoDB Streams and Kinesis streaming destination as
    independent subscriptions — a table can have either, both, or neither.
    Each path is gated independently here; the function name is kept for
    backwards compatibility with existing call sites."""
    table = _tables.get(table_name)
    if not table:
        return
    if replicate:
        _replicate_write(table, event_name, old_item, new_item)

    spec = table.get("StreamSpecification") or {}
    streams_enabled = bool(spec.get("StreamEnabled"))
    has_kinesis = bool(_kinesis_destinations.get(table_name))
    if not streams_enabled and not has_kinesis:
        return

    # A PutItem/UpdateItem that changes no data writes no stream record.
    if streams_enabled and not (event_name == "MODIFY" and old_item == new_item):
        view_type = spec.get("StreamViewType", "NEW_AND_OLD_IMAGES")
        record = _build_change_record(table, event_name, old_item, new_item, view_type, ttl=ttl)
        if table_name not in _stream_records:
            _stream_records[table_name] = []
        _stream_records[table_name].append(record)
        esm_wake.set()
        _trim_stream_records(table_name)

    if has_kinesis:
        # AWS's Kinesis streaming destination always carries the equivalent of
        # NEW_AND_OLD_IMAGES — the StreamViewType setting belongs to Streams,
        # not to the Kinesis fan-out path. Build a fresh record so its
        # SequenceNumber and eventID are independent of the Streams record.
        kinesis_record = _build_change_record(table, event_name, old_item, new_item, "NEW_AND_OLD_IMAGES")
        _fan_out_to_kinesis(table_name, kinesis_record)


def _fan_out_to_kinesis(table_name: str, record: dict) -> None:
    """Deliver a Streams record to every ACTIVE Kinesis streaming destination
    registered for this table. Failures are logged and swallowed so DynamoDB
    writes stay green even if the downstream stream disappeared."""
    dests = _kinesis_destinations.get(table_name, [])
    if not dests:
        return
    try:
        from ministack.services.kinesis import put_record_internal
    except Exception as exc:  # pragma: no cover - kinesis module missing
        logger.warning("Kinesis streaming destination: import failed: %s", exc)
        return
    payload = json.dumps(record, default=str).encode("utf-8")
    pk = record.get("eventID", new_uuid())
    for dest in dests:
        if dest.get("DestinationStatus") != "ACTIVE":
            continue
        try:
            put_record_internal(dest["StreamArn"], pk, payload)
        except Exception as exc:
            logger.warning(
                "Kinesis streaming destination delivery failed for %s -> %s: %s",
                table_name, dest.get("StreamArn"), exc,
            )

# ---------------------------------------------------------------------------
# TTL background reaper
# ---------------------------------------------------------------------------

def _reap_expired_items(now: float) -> None:
    """Delete the items whose TTL attribute has expired, each with a TTL REMOVE stream record."""
    with _lock:
        for (account_id, region, table_name), setting in list(_ttl_settings.all_items()):
            if setting.get("TimeToLiveStatus") != "ENABLED":
                continue
            attr = setting.get("AttributeName", "")
            if not attr:
                continue
            table = _tables.get_scoped(account_id, region, table_name)
            if not table:
                continue
            for pk_val, sk_map in list(table["items"].items()):
                for sk_val, item in list(sk_map.items()):
                    ttl_attr = item.get(attr)
                    if ttl_attr is None:
                        continue
                    try:
                        expired = float(_extract_key_val(ttl_attr)) <= now
                    except (ValueError, TypeError):
                        continue
                    if not expired:
                        continue
                    old_item = _remove_item(table, pk_val, sk_val)
                    # Only the region that expired it marks the record; replicas get a plain REMOVE.
                    with request_scope(account_id, region):
                        _emit_stream_event(table_name, "REMOVE", old_item, None, ttl=True)
                    logger.debug("TTL expired item %s/%s from %s", pk_val, sk_val, table_name)


def _ttl_reaper():
    """Periodically delete items whose TTL attribute has expired."""
    while True:
        time.sleep(60)
        try:
            _reap_expired_items(time.time())
        except Exception as exc:
            logger.error("TTL reaper error: %s", exc)


threading.Thread(target=_ttl_reaper, daemon=True, name="dynamodb-ttl-reaper").start()


async def handle_request(method: str, path: str, headers: dict, body: bytes, query_params: dict) -> tuple:
    target = headers.get("x-amz-target", "")
    action = target.split(".")[-1] if "." in target else ""

    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        return error_response_json("SerializationException", "Invalid JSON", 400)

    handlers = {
        "CreateTable": _create_table,
        "DeleteTable": _delete_table,
        "DescribeTable": _describe_table,
        "ListTables": _list_tables,
        "UpdateTable": _update_table,
        "PutItem": _put_item,
        "GetItem": _get_item,
        "DeleteItem": _delete_item,
        "UpdateItem": _update_item,
        "Query": _query,
        "Scan": _scan,
        "BatchWriteItem": _batch_write_item,
        "BatchGetItem": _batch_get_item,
        "TransactWriteItems": _transact_write_items,
        "TransactGetItems": _transact_get_items,
        "DescribeTimeToLive": _describe_ttl,
        "UpdateTimeToLive": _update_ttl,
        "DescribeContinuousBackups": _describe_continuous_backups,
        "UpdateContinuousBackups": _update_continuous_backups,
        "DescribeEndpoints": _describe_endpoints,
        "TagResource": _tag_resource,
        "UntagResource": _untag_resource,
        "ListTagsOfResource": _list_tags,
        "EnableKinesisStreamingDestination": _enable_kinesis_streaming_destination,
        "DisableKinesisStreamingDestination": _disable_kinesis_streaming_destination,
        "DescribeKinesisStreamingDestination": _describe_kinesis_streaming_destination,
        "UpdateKinesisStreamingDestination": _update_kinesis_streaming_destination,
        "ExecuteStatement": _execute_statement,
        "BatchExecuteStatement": _batch_execute_statement,
        "ExecuteTransaction": _execute_transaction,
        "UpdateContributorInsights": _update_contributor_insights,
        "DescribeContributorInsights": _describe_contributor_insights,
        "ListContributorInsights": _list_contributor_insights,
        "PutResourcePolicy": _put_resource_policy,
        "GetResourcePolicy": _get_resource_policy,
        "DeleteResourcePolicy": _delete_resource_policy,
        "ExportTableToPointInTime": _export_table_to_point_in_time,
        "DescribeExport": _describe_export,
        "ListExports": _list_exports,
        "ImportTable": _import_table,
        "DescribeImport": _describe_import,
        "ListImports": _list_imports,
        "CreateBackup": _create_backup,
        "DescribeBackup": _describe_backup,
        "DeleteBackup": _delete_backup,
        "ListBackups": _list_backups,
        "RestoreTableFromBackup": _restore_table_from_backup,
        "RestoreTableToPointInTime": _restore_table_to_point_in_time,
        "DescribeLimits": _describe_limits,
        "SearchVectors": _search_vectors,
    }

    handler = handlers.get(action)
    if not handler:
        return error_response_json("UnknownOperationException", f"Unknown operation: {action}", 400)
    err = _table_arn_error(action, data) or _table_accounts_error(action, data)
    if err:
        return _with_crc32(*err)
    refs = _item_table_refs(action, data) if action in _ITEM_ACTIONS else []
    owner = _foreign_item_owner(action, data)
    if owner:
        with request_scope(owner, get_region()):
            status, resp_headers, resp_body = handler(data)
    else:
        status, resp_headers, resp_body = handler(data)
    if status == 200 and refs:
        resp_body = _echo_table_arns(action, refs, resp_body)
    return _with_crc32(status, resp_headers, resp_body)


def _echo_table_arns(action, refs, resp_body):
    """A response names each table the way the request did: by ARN when it was sent as an ARN."""
    spelled = {}
    for ref in refs:
        if isinstance(ref, str) and ref.startswith("arn:"):
            spec = _dynamodb_arn_spec(ref)
            if spec and spec.resource.startswith("table/"):
                spelled.setdefault(spec.resource[len("table/"):], ref)
    if not spelled:
        return resp_body
    try:
        payload = json.loads(resp_body)
    except (TypeError, ValueError):
        return resp_body
    asked = set(refs)
    capacity = payload.get("ConsumedCapacity")
    for entry in capacity if isinstance(capacity, list) else [capacity] if isinstance(capacity, dict) else []:
        name = entry.get("TableName")
        if name in spelled and (name not in asked or action not in ("BatchGetItem", "BatchWriteItem")):
            entry["TableName"] = spelled[name]
    for field in ("Responses", "UnprocessedKeys", "UnprocessedItems", "ItemCollectionMetrics"):
        mapping = payload.get(field)
        if action in ("BatchGetItem", "BatchWriteItem") and isinstance(mapping, dict):
            payload[field] = {spelled[k] if k in spelled and k not in asked else k: v for k, v in mapping.items()}
    return json.dumps(payload)


def _with_crc32(status, resp_headers, resp_body):
    # Go SDK v2 DynamoDB client validates x-amz-crc32 on Close()
    import zlib
    body_bytes = resp_body if isinstance(resp_body, bytes) else resp_body.encode("utf-8")
    resp_headers["x-amz-crc32"] = str(zlib.crc32(body_bytes) & 0xFFFFFFFF)
    return status, resp_headers, resp_body


# ---------------------------------------------------------------------------
# Table operations
# ---------------------------------------------------------------------------

def _sse_description_from_spec(spec: dict | None) -> dict | None:
    """Convert the request's ``SSESpecification`` into the response-shape
    ``SSEDescription`` AWS actually returns on DescribeTable.

    Request shape (caller):
        {"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": "<arn|alias|id>"}

    Response shape (SSEDescription per AWS docs):
        {"Status": "ENABLED" | "DISABLED",
         "SSEType": "AES256" | "KMS",
         "KMSMasterKeyArn": "<key-arn>",   # only when SSEType == KMS
         "InaccessibleEncryptionDateTime": <optional>}

    Terraform waiters read ``Status`` and ``KMSMasterKeyArn``; the legacy
    ``Enabled`` / ``KMSMasterKeyId`` names are request-only and Terraform
    v6 will hang forever waiting for a status that never appears (#411).
    """
    if not spec:
        return None
    enabled = bool(spec.get("Enabled", False))
    # AWS default: when SSEType is omitted and Enabled is true, SSE-KMS with
    # the AWS-managed key (alias/aws/dynamodb) is configured. SSEType "AES256"
    # is not a valid CreateTable input — only "KMS" or omission.
    sse_type = spec.get("SSEType") or "KMS"
    desc = {
        "Status": "ENABLED" if enabled else "DISABLED",
        "SSEType": sse_type,
    }
    if sse_type == "KMS":
        kms_key = spec.get("KMSMasterKeyId") or spec.get("KMSMasterKeyArn")
        if not kms_key:
            # AWS-managed key — fabricate a deterministic alias ARN.
            kms_key = f"arn:aws:kms:{get_region()}:{get_account_id()}:alias/aws/dynamodb"
        desc["KMSMasterKeyArn"] = kms_key
    return desc


_EXPR_IDENT = re.compile(r"[A-Za-z0-9_#:]")


def _leading_underscore_error(data, fields, envelope):
    """A bare name starting with "_" is a syntax error in every expression; `near` is the token
    before it, the underscore and the name after it, as written."""
    for field in fields:
        expr = data.get(field)
        if not isinstance(expr, str):
            continue
        for i, ch in enumerate(expr):
            if ch != "_" or (i and _EXPR_IDENT.match(expr[i - 1])) or (i and expr[i - 1] == "."):
                continue
            end = i + 1
            while end < len(expr) and re.match(r"[A-Za-z0-9]", expr[end]):
                end += 1
            start = i
            j = i
            while j and expr[j - 1].isspace():
                j -= 1
            if j:
                k = j - 1
                if _EXPR_IDENT.match(expr[k]):
                    while k and _EXPR_IDENT.match(expr[k - 1]):
                        k -= 1
                elif k and expr[k - 1:j] in ("<=", ">=", "<>"):
                    k -= 1
                start = k
            message = f'Invalid {field}: Syntax error; token: "_", near: "{expr[start:end]}"'
            return error_response_json("ValidationException",
                ("1 validation error detected: " if envelope else "") + message, 400)
    return None


def _validate_data_plane_table_name(name, both: bool = False) -> tuple | None:
    """Used by PutItem/GetItem/DeleteItem/UpdateItem/Query/Scan: returns a
    ValidationException for null, empty, too-long, or pattern-violating
    table names — BEFORE any other validators fire so the conformance
    'reports only tableName' tests match. Data-plane length range is 1..255
    (the 3-char minimum is a control-plane rule)."""
    if name is None:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null", 400)
    if not isinstance(name, str):
        return error_response_json("ValidationException",
            "1 validation error detected: Value at 'tableName' failed to satisfy constraint: Member must be a string", 400)
    if len(name) < 1:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{name}' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    if name.startswith("arn:"):
        return None  # A table ARN not in this account and region answers ResourceNotFoundException.
    # Measured in characters; the first broken constraint alone, except UpdateItem lists the pattern then the length.
    prefix = f"Value '{name}' at 'tableName' failed to satisfy constraint: Member must "
    length = ("have length greater than or equal to 3" if len(name) < 3
              else "have length less than or equal to 255" if len(name) > 255 else None)
    pattern = None if re.fullmatch(r"[A-Za-z0-9_.\-]+", name) else "satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
    broken = [r for r in ((pattern, length) if both else (length, pattern)) if r]
    if not both:
        broken = broken[:1]
    if broken:
        return error_response_json("ValidationException",
            f"{len(broken)} validation error{'s' if len(broken) > 1 else ''} detected: "
            + "; ".join(prefix + r for r in broken), 400)
    return None


# Regions that answer differently from the rest, per the paritysuite.org split registry.
_OLDER_VALIDATION_REGIONS = frozenset(("eu-south-2", "me-central-1"))
_OLDER_BATCH_GET_REGIONS = frozenset(("me-central-1",))
_ECHOING_SCAN_REGIONS = frozenset(("me-central-1",))  # paritysuite.org split registry, 2026-11-14
# Regions where UpdateItem accepts a 32-level ExpressionAttributeValue (same registry, 2026-11-14).
# Regions still refusing a 32-level ExpressionAttributeValue in UpdateItem validation (paritysuite
# split update-item-nesting-depth-expression-value, 2026-11-21 sweep).
_SHALLOW_EAV_REGIONS = frozenset(("me-central-1",))


def _older_validation_region() -> bool:
    return get_region() in _OLDER_VALIDATION_REGIONS


def _older_member_errors(data, op: str) -> tuple | None:
    """Where PutItem (empty table name and bad ReturnValues) and UpdateItem (bad ReturnValues and
    ReturnConsumedCapacity) still join their member errors in the older per-value form."""
    rv, rcc = data.get("ReturnValues"), data.get("ReturnConsumedCapacity")
    bad_rv = rv is not None and rv not in _UPDATE_RV_VALUES
    bad_rcc = rcc is not None and rcc not in _RETURN_CONSUMED_CAPACITY_VALUES
    if op == "put" and not (data.get("TableName") == "" and bad_rv and not bad_rcc
                            and data.get("ReturnItemCollectionMetrics") is None):
        return None
    if op == "update" and not (bad_rv and bad_rcc and data.get("TableName") and "Key" in data
                               and data.get("ReturnItemCollectionMetrics") is None):
        return None
    pieces = []
    rcc = data.get("ReturnConsumedCapacity")
    if rcc is not None and rcc not in _RETURN_CONSUMED_CAPACITY_VALUES:
        pieces.append(f"Value '{rcc}' at 'returnConsumedCapacity' failed to satisfy constraint: "
                      "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")
    rv = data.get("ReturnValues")
    if rv is not None and rv not in _UPDATE_RV_VALUES:
        pieces.append(f"Value '{rv}' at 'returnValues' failed to satisfy constraint: {_OLDER_RV_ENUM}")
    if data.get("TableName") == "":
        pieces.append("Value '' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 1")
    if not pieces:
        return None
    return error_response_json("ValidationException",
        f"{len(pieces)} validation error{'s' if len(pieces) > 1 else ''} detected: " + "; ".join(pieces), 400)


def _older_layer_error(data, op: str) -> tuple | None:
    """PutItem, UpdateItem and DeleteItem read a request without a Key, or with a value nested past
    the second limit, in an older form: member errors joined in member order, before any table."""
    key_missing = op != "put" and "Key" not in data
    if not key_missing and max((_nesting_level(v) for v in _request_values(data)), default=0) <= _DDB_SECOND_NESTING_LEVEL:
        return None
    def enum(member, wire, allowed, listed):
        value = data.get(member)
        if value is not None and value not in allowed:
            return f"Value '{value}' at '{wire}' failed to satisfy constraint: Member must satisfy enum value set: [{listed}]"
        return None

    def absent(member, wire):
        return f"Value null at '{wire}' failed to satisfy constraint: Member must not be null" if data.get(member) is None else None

    name = data.get("TableName")
    checks = {
        "rv": lambda: enum("ReturnValues", "returnValues", _UPDATE_RV_VALUES, "ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW"),
        "co": lambda: enum("ConditionalOperator", "conditionalOperator", ("AND", "OR"), "OR, AND"),
        "rvoccf": lambda: enum("ReturnValuesOnConditionCheckFailure", "returnValuesOnConditionCheckFailure",
                               ("ALL_OLD", "NONE"), "ALL_OLD, NONE"),
        "rcc": lambda: enum("ReturnConsumedCapacity", "returnConsumedCapacity", _RETURN_CONSUMED_CAPACITY_VALUES,
                            "INDEXES, TOTAL, NONE"),
        "ricm": lambda: enum("ReturnItemCollectionMetrics", "returnItemCollectionMetrics", ("SIZE", "NONE"), "SIZE, NONE"),
        "item": lambda: absent("Item", "item"),
        "key": lambda: absent("Key", "key"),
        "name": lambda: (absent("TableName", "tableName") if name is None else
                         "Value '' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 1"
                         if name == "" else None),
    }
    order = {
        "put": ("rv", "co", "item", "rvoccf", "rcc", "ricm", "name"),
        "update": ("rcc", "name", "rv", "co", "rvoccf", "ricm", "key"),
        "delete": ("rv", "co", "rvoccf", "rcc", "ricm", "key", "name"),
    }[op]
    pieces = [p for p in (checks[c]() for c in order) if p]
    if not pieces and isinstance(name, str) and not name.startswith("arn:"):
        # The name's length (in UTF-16 units) and pattern are checked once every member passes.
        units = len(name.encode("utf-16-le")) // 2
        if units < 3:
            pieces.append(f"Value '{name}' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3")
        elif units > 255:
            pieces.append(f"Value '{name}' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255")
        if not re.fullmatch(r"[A-Za-z0-9_.\-]+", name):
            pieces.append(f"Value '{name}' at 'tableName' failed to satisfy constraint: "
                          "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
    if pieces:
        return error_response_json("ValidationException",
            f"{len(pieces)} validation error{'s' if len(pieces) > 1 else ''} detected: " + "; ".join(pieces), 400)
    rv = data.get("ReturnValues")
    if op == "delete" and rv in _UPDATE_RV_VALUES - _PUT_DELETE_RV_VALUES:
        return error_response_json("ValidationException", "ReturnValues can only be ALL_OLD or NONE", 400)
    return None


def _expected_error(expected) -> str | None:
    """The first malformed legacy Expected condition."""
    if not isinstance(expected, dict):
        return None
    for name, cond in expected.items():
        if not isinstance(cond, dict):
            continue
        has_value, has_list = "Value" in cond, "AttributeValueList" in cond
        op = cond.get("ComparisonOperator")
        if has_value and has_list:
            return f"Value and AttributeValueList cannot be used together for Attribute: {name}"
        if cond.get("Exists") is True and not has_value and not op:
            return f"Value must be provided when Exists is true for Attribute: {name}"
        if cond.get("Exists") is False and has_value:
            return f"Value cannot be used when Exists is false for Attribute: {name}"
        if op and op not in ("NULL", "NOT_NULL") and not has_value and not has_list:
            return f"Value or AttributeValueList must be used with ComparisonOperator: {op} for Attribute: {name}"
        if op == "BETWEEN" and len(cond.get("AttributeValueList") or []) != 2:
            return "Invalid number of argument(s) for the BETWEEN ComparisonOperator"
    return None


def _single_write_request_error(data) -> tuple | None:
    """Request checks PutItem, UpdateItem and DeleteItem report inside the validation envelope."""
    for field in ("ExpressionAttributeValues", "ExpressionAttributeNames"):
        if field in data and data[field] == {}:
            return error_response_json("ValidationException", f"1 validation error detected: {field} must not be empty", 400)
    if not any(data.get(f) for f in ("ConditionExpression", "UpdateExpression")):
        for field in ("ExpressionAttributeValues", "ExpressionAttributeNames"):
            if data.get(field):
                return error_response_json("ValidationException",
                    f"1 validation error detected: {field} can only be specified when using expressions", 400)
    if "ConditionExpression" in data and isinstance(data["ConditionExpression"], str) and not data["ConditionExpression"].strip():
        return error_response_json("ValidationException",
            "1 validation error detected: Invalid ConditionExpression: The expression can not be empty;", 400)
    err = _expected_error(data.get("Expected"))
    if err:
        return error_response_json("ValidationException",
            f"1 validation error detected: One or more parameter values were invalid: {err}", 400)
    return None


def _multi_validation_error(failures: list[tuple]) -> tuple | None:
    """AWS returns ONE ValidationException with all simultaneously-invalid
    parameters concatenated:
        '2 validation errors detected: Value ... at 'p1' ...; Value ... at 'p2' ...'
    `failures` is a list of (value, param_path, constraint) tuples.
    """
    if not failures:
        return None
    pieces = [
        f"Value '{val}' at '{path}' failed to satisfy constraint: {constraint}"
        for val, path, constraint in failures
    ]
    return error_response_json("ValidationException",
        f"{len(pieces)} validation error{'s' if len(pieces) > 1 else ''} detected: " + "; ".join(pieces), 400)


def _check_per_op_param_enums(data: dict, rv_allowed: set | None, first_only: bool = False) -> tuple | None:
    """Collect every enum-style validation error in one envelope so the
    'reports X and Y together' conformance tests match AWS exactly."""
    failures: list[tuple] = []
    rv = data.get("ReturnValues")
    if rv is not None and rv_allowed is not None and rv not in rv_allowed:
        failures.append((rv, "returnValues", f"Member must satisfy enum value set: {sorted(rv_allowed)}"))
    rcc = data.get("ReturnConsumedCapacity")
    if rcc is not None and rcc not in _RETURN_CONSUMED_CAPACITY_VALUES:
        failures.append((rcc, "returnConsumedCapacity", "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"))
    ricm = data.get("ReturnItemCollectionMetrics")
    if ricm is not None and ricm not in _RETURN_ITEM_COLLECTION_METRICS:
        failures.append((ricm, "returnItemCollectionMetrics", "Member must satisfy enum value set: [NONE, SIZE]"))
    return _multi_validation_error(failures[:1] if first_only else failures)


_TABLE_NAME_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")
_INDEX_NAME_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")


def _malformed_table_reference(name) -> bool:
    """A data-plane table reference is a table name or a table ARN."""
    if not isinstance(name, str):
        return False
    if name.startswith("arn:"):
        return len(name) > 1024
    return not 3 <= len(name) <= 255 or not _TABLE_NAME_RE.match(name)
_VALID_ATTR_TYPES = {"S", "N", "B"}
_VALID_KEY_TYPES = {"HASH", "RANGE"}
_VALID_BILLING_MODES = {"PROVISIONED", "PAY_PER_REQUEST"}
_VALID_TABLE_CLASSES = {"STANDARD", "STANDARD_INFREQUENT_ACCESS"}
_INVALID_TABLE_CLASS = ("Invalid table-class parameter provided. Please try again with a valid table-class value: "
                        "[STANDARD, STANDARD_INFREQUENT_ACCESS].")
_STREAM_VIEW_TYPES = ("NEW_IMAGE", "OLD_IMAGE", "NEW_AND_OLD_IMAGES", "KEYS_ONLY")
_VALID_PROJECTION_TYPES = {"ALL", "KEYS_ONLY", "INCLUDE"}


def _name_constraint_errors(name, at, utf16):
    """Every broken length and pattern constraint on a table or index name, length first.
    Table names are measured in UTF-16 units; index names and ExclusiveStartTableName in characters."""
    size = len(name.encode("utf-16-le")) // 2 if utf16 else len(name)
    out = []
    if size < 3:
        out.append((name, at, "Member must have length greater than or equal to 3"))
    elif size > 255:
        out.append((name, at, "Member must have length less than or equal to 255"))
    if not re.fullmatch(r"[A-Za-z0-9_.\-]+", name):
        out.append((name, at, "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"))
    return out


def _control_plane_name_error(raw):
    """DescribeTable, DeleteTable and UpdateTable check a plain table name before looking it up."""
    if not isinstance(raw, str) or raw.startswith("arn:") or not raw:
        return None
    return _multi_validation_error(_name_constraint_errors(raw, "tableName", True))


def _validate_table_name(name: str) -> tuple | None:
    """Per AWS DynamoDB Developer Guide: 3-255 chars, pattern [A-Za-z0-9_.-].
    Used by CreateTable; data-plane uses a wider 1..255 range via
    `_validate_data_plane_table_name`."""
    if not isinstance(name, str) or not name:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null", 400)
    return _multi_validation_error(_name_constraint_errors(name, "tableName", True))


def _validate_key_schema(key_schema: list, attr_defs: list, context: str = "tableName") -> tuple | None:
    """Validates KeySchema + AttributeDefinitions per AWS rules:
       - 1 HASH required; 0 or 1 RANGE allowed.
       - Every key attribute must appear in AttributeDefinitions.
       - No duplicate attribute names in KeySchema.
    """
    if not key_schema:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'keySchema' failed to satisfy constraint: Member must not be null", 400)
    if not isinstance(key_schema, list) or len(key_schema) == 0 or len(key_schema) > 2:
        # AWS dumps the key_schema as a Java-toString list of
        # `KeySchemaElement(attributeName=…, keyType=…)` entries.
        if isinstance(key_schema, list):
            _dump = "[" + ", ".join(
                f"KeySchemaElement(attributeName={(ks or {}).get('AttributeName', '')}, keyType={(ks or {}).get('KeyType', '')})"
                for ks in key_schema
            ) + "]"
        else:
            _dump = str(key_schema)
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{_dump}' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 2", 400)
    hash_count = 0
    range_count = 0
    seen_names = set()
    for idx, ks in enumerate(key_schema, start=1):
        attr = ks.get("AttributeName")
        kt = ks.get("KeyType")
        if not attr:
            return error_response_json("ValidationException",
                "1 validation error detected: Value null at 'keySchema.member.attributeName' failed to satisfy constraint: Member must not be null", 400)
        if kt not in _VALID_KEY_TYPES:
            return error_response_json("ValidationException",
                f"1 validation error detected: Value '{kt}' at 'keySchema.{idx}.member.keyType' failed to satisfy constraint: Member must satisfy enum value set: [HASH, RANGE]", 400)
        if attr in seen_names:
            return error_response_json("ValidationException",
                "Invalid KeySchema: Some index key attribute have no definition", 400)
        seen_names.add(attr)
        if kt == "HASH":
            hash_count += 1
        elif kt == "RANGE":
            range_count += 1
    if hash_count != 1:
        return error_response_json("ValidationException",
            "1 validation error detected: KeySchema must contain exactly one HASH key", 400)
    # Every key attribute must be defined in AttributeDefinitions.
    defined = {a.get("AttributeName"): a.get("AttributeType") for a in (attr_defs or [])}
    for ks in key_schema:
        attr = ks["AttributeName"]
        if attr not in defined:
            return error_response_json("ValidationException",
                f"Hash Key not specified in Attribute Definitions. Type unknown: {attr}", 400)
        if defined[attr] not in _VALID_ATTR_TYPES:
            return error_response_json("ValidationException",
                f"Invalid AttributeType for attribute {attr}: {defined[attr]}", 400)
    return None


def _create_table(data):
    # AWS distinguishes absent-TableName (parameter required) from null/empty
    # TableName (length / pattern violations). Match both message classes.
    if "TableName" not in data:
        return error_response_json("ValidationException",
            "The parameter 'TableName' is required but was not present in the request", 400)
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_table_name(name)
    if err:
        return err
    # Index names are member constraints, GSIs before LSIs whatever the request's order.
    failures = []
    for field, member in (("GlobalSecondaryIndexes", "globalSecondaryIndexes"), ("LocalSecondaryIndexes", "localSecondaryIndexes")):
        for position, index in enumerate(data.get(field) or [], start=1):
            iname = index.get("IndexName") if isinstance(index, dict) else None
            if not isinstance(iname, str):
                continue
            failures.extend(_name_constraint_errors(iname, f"{member}.{position}.member.indexName", False))
    view_type = (data.get("StreamSpecification") or {}).get("StreamViewType")
    if view_type is not None and view_type not in _STREAM_VIEW_TYPES:
        failures.append((view_type, "streamSpecification.streamViewType",
                         f"Member must satisfy enum value set: [{', '.join(_STREAM_VIEW_TYPES)}]"))
    sse_type = (data.get("SSESpecification") or {}).get("SSEType")
    if sse_type is not None and sse_type not in ("AES256", "KMS"):
        failures.append((sse_type, "sSESpecification.sSEType", "Member must satisfy enum value set: [AES256, KMS]"))
    err = _multi_validation_error(failures)
    if err:
        return err
    err = _tags_error(data.get("Tags") or [])
    if err:
        return err
    vector_indexes = data.get("VectorIndexes") or []
    for position, vix in enumerate(vector_indexes, start=1):
        err = _vector_index_request_error(vix, f"vectorIndexes.{position}.member")
        if err:
            return err
    if name in _tables:
        return error_response_json("ResourceInUseException", f"Table already exists: {name}", 400)

    key_schema = data.get("KeySchema")
    attr_defs = data.get("AttributeDefinitions") or []
    # Validate AttributeDefinitions structure.
    seen_attr_names = set()
    for idx, ad in enumerate(attr_defs, start=1):
        an = ad.get("AttributeName")
        at = ad.get("AttributeType")
        if not an:
            return error_response_json("ValidationException",
                "1 validation error detected: AttributeDefinitions element missing AttributeName", 400)
        if at not in _VALID_ATTR_TYPES:
            return error_response_json("ValidationException",
                f"1 validation error detected: Value '{at}' at 'attributeDefinitions.{idx}.member.attributeType' failed to satisfy constraint: Member must satisfy enum value set: [B, N, S]", 400)
        if an in seen_attr_names:
            return error_response_json("ValidationException",
                f"Duplicate AttributeName in AttributeDefinitions: {an}", 400)
        seen_attr_names.add(an)
    err = _validate_key_schema(key_schema, attr_defs)
    if err:
        return err
    pk_name = sk_name = None
    for ks in key_schema:
        if ks["KeyType"] == "HASH":
            pk_name = ks["AttributeName"]
        elif ks["KeyType"] == "RANGE":
            sk_name = ks["AttributeName"]

    # BillingMode validation.
    billing_mode = data.get("BillingMode", "PROVISIONED")
    if billing_mode not in _VALID_BILLING_MODES:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{billing_mode}' at 'billingMode' failed to satisfy constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]", 400)
    # TableClass validation.
    table_class = data.get("TableClass")
    if table_class is not None and table_class not in _VALID_TABLE_CLASSES:
        return error_response_json("ValidationException", _INVALID_TABLE_CLASS, 400)
    # ProvisionedThroughput required when PROVISIONED.
    pt = data.get("ProvisionedThroughput")
    if billing_mode == "PROVISIONED":
        if not pt or not isinstance(pt, dict):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must both be "
                "specified when BillingMode is PROVISIONED", 400)
        if int(pt.get("ReadCapacityUnits", 0)) <= 0 or int(pt.get("WriteCapacityUnits", 0)) <= 0:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must be greater than zero", 400)
    elif pt is not None:
        return error_response_json("ValidationException",
            "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST", 400)
    if sse_type == "AES256":
        return error_response_json("ValidationException",
            "One or more parameter values were invalid: SSEType AES256 is not supported", 400)

    gsis = copy.deepcopy(data.get("GlobalSecondaryIndexes", []))
    lsis = copy.deepcopy(data.get("LocalSecondaryIndexes", []))

    # LSI validation: requires the base table to have a RANGE key, and each LSI
    # must have the same HASH key as the base table.
    if lsis and not sk_name:
        # AWS-canonical (dynamodb-conformance.org capture): the
        # documented LSI rejection on a hash-only table is the
        # generic "One or more parameter values were invalid:" prefix.
        return error_response_json("ValidationException",
            "One or more parameter values were invalid: Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex", 400)
    for lsi in lsis:
        lks = lsi.get("KeySchema") or []
        if not any(k.get("KeyType") == "HASH" and k.get("AttributeName") == pk_name for k in lks):
            return error_response_json("ValidationException",
                f"Local Secondary Index '{lsi.get('IndexName')}' must use the table's hash key", 400)

    # Duplicate-index-name detection across LSI + GSI.
    seen_index_names = set()
    for idx in lsis + gsis + vector_indexes:
        iname = idx.get("IndexName")
        if iname and iname in seen_index_names:
            return error_response_json("ValidationException",
                f"One or more parameter values were invalid: Duplicate index name: {iname}", 400)
        if iname:
            seen_index_names.add(iname)

    # Validate index Projection settings.
    for idx in gsis + lsis:
        proj = idx.get("Projection") or {}
        ptype = proj.get("ProjectionType", "ALL")
        if ptype not in _VALID_PROJECTION_TYPES:
            return error_response_json("ValidationException",
                f"One or more parameter values were invalid: Unknown ProjectionType: {ptype}", 400)
        if ptype == "INCLUDE" and not proj.get("NonKeyAttributes"):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified", 400)
        if ptype == "KEYS_ONLY" and proj.get("NonKeyAttributes"):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: KEYS_ONLY projection type is not compatible with NonKeyAttributes", 400)

    # Validate StreamSpecification: StreamEnabled:false with StreamViewType is invalid.
    stream_spec = data.get("StreamSpecification")
    if stream_spec and stream_spec.get("StreamEnabled") is False and stream_spec.get("StreamViewType"):
        return error_response_json("ValidationException",
            "One or more parameter values were invalid: Table is being created with a stream disabled, UpdateViewType should not be specified", 400)

    # Every attribute referenced in any index KeySchema must be in AttributeDefinitions.
    referenced_attrs = set()
    for ks in key_schema:
        referenced_attrs.add(ks["AttributeName"])
    for idx_group in (gsis, lsis):
        for idx in idx_group:
            for k in idx.get("KeySchema") or []:
                referenced_attrs.add(k.get("AttributeName"))
    err = _vector_indexes_error(vector_indexes, [], billing_mode, seen_attr_names)
    if err:
        return err
    for vix in vector_indexes:
        referenced_attrs |= _vector_search_attrs(vix)
    for ad_name in referenced_attrs:
        if ad_name not in seen_attr_names:
            return error_response_json("ValidationException",
                f"Some AttributeDefinitions are not present in KeySchema: {ad_name}", 400)
    # AttributeDefinitions must not include unused attrs (real AWS rejects).
    unused = seen_attr_names - referenced_attrs
    if unused:
        return error_response_json("ValidationException",
            f"One or more parameter values were invalid: Some AttributeDefinitions are not used: {sorted(unused)}", 400)

    gsi_default_throughput = (
        {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}
        if billing_mode == "PAY_PER_REQUEST"
        else {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
    )
    for gsi in gsis:
        gsi.setdefault("IndexStatus", "ACTIVE")
        gsi.setdefault("ProvisionedThroughput", gsi_default_throughput)
        gsi["IndexArn"] = f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{name}/index/{gsi['IndexName']}"
        gsi["IndexSizeBytes"] = 0
        gsi["ItemCount"] = 0
    for lsi in lsis:
        lsi["IndexArn"] = f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{name}/index/{lsi['IndexName']}"
        lsi["IndexSizeBytes"] = 0
        lsi["ItemCount"] = 0

    _tables[name] = {
        "TableName": name,
        "KeySchema": key_schema,
        "AttributeDefinitions": attr_defs,
        "pk_name": pk_name,
        "sk_name": sk_name,
        "items": defaultdict(dict),
        "TableStatus": "ACTIVE",
        "CreationDateTime": int(time.time()),
        "ItemCount": 0,
        "TableSizeBytes": 0,
        "TableArn": f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{name}",
        "TableId": new_uuid(),
        "GlobalSecondaryIndexes": gsis,
        "LocalSecondaryIndexes": lsis,
        "ProvisionedThroughput": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}
            if billing_mode == "PAY_PER_REQUEST"
            else data.get("ProvisionedThroughput", {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}),
        "BillingModeSummary": {"BillingMode": billing_mode},
        # Captured: a disabled stream at creation leaves no StreamSpecification, label or ARN.
        "StreamSpecification": data.get("StreamSpecification") if _stream_enabled(data) else None,
        "SSEDescription": _sse_description_from_spec(data.get("SSESpecification")),
        "DeletionProtectionEnabled": data.get("DeletionProtectionEnabled", False),
    }
    if vector_indexes:
        _tables[name]["VectorIndexes"] = [_vector_index_record(name, v, online=False) for v in vector_indexes]
    # TableClass round-trip — DescribeTable echoes the configured class via
    # TableClassSummary (real AWS shape).
    if table_class:
        _tables[name]["TableClassSummary"] = {
            "TableClass": table_class,
            "LastUpdateDateTime": int(time.time()),
        }
    # OnDemandThroughput round-trip — only meaningful for PAY_PER_REQUEST.
    on_demand = data.get("OnDemandThroughput")
    if on_demand is not None:
        _tables[name]["OnDemandThroughput"] = {
            "MaxReadRequestUnits": int(on_demand.get("MaxReadRequestUnits", -1)),
            "MaxWriteRequestUnits": int(on_demand.get("MaxWriteRequestUnits", -1)),
        }
    if data.get("WarmThroughput"):
        _tables[name]["WarmThroughput"] = _warm_throughput_description(data["WarmThroughput"])
    if _stream_enabled(data):
        stream_label = _stream_label()
        _tables[name]["LatestStreamLabel"] = stream_label
        _tables[name]["LatestStreamArn"] = f"{_tables[name]['TableArn']}/stream/{stream_label}"
    if data.get("Tags"):
        _tags[_tables[name]["TableArn"]] = data["Tags"]
    if data.get("ResourcePolicy"):
        _resource_policies[_tables[name]["TableArn"]] = {"Policy": data["ResourcePolicy"], "RevisionId": new_uuid()}
    logger.info("DynamoDB table created: %s", name)
    return json_response({"TableDescription": _table_description(name)})


def _delete_table(data):
    err = _control_plane_name_error(data.get("TableName"))
    if err:
        return err
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("ResourceNotFoundException", f"Requested resource not found: Table: {name} not found", 400)
    if _tables[name].get("DeletionProtectionEnabled"):
        return error_response_json("ValidationException",
            "Table is protected against deletion. To delete the table, disable deletion protection.", 400)
    if any(_vector_phase(v) != "active" for v in _tables[name].get("VectorIndexes") or []) \
            or any(_gsi_creating(_tables[name], g["IndexName"]) for g in _tables[name].get("GlobalSecondaryIndexes") or []):
        return error_response_json("ResourceInUseException",
            "Attempt to change a resource which is still in use: Cannot delete table while indexes are being "
            "created, updated, or deleted.", 400)
    desc = _table_description(name)
    desc["TableStatus"] = "DELETING"
    # DeleteTable's answer leaves out the schema, the indexes and the creation time (AWS capture).
    for field in ("KeySchema", "AttributeDefinitions", "CreationDateTime",
                  "GlobalSecondaryIndexes", "LocalSecondaryIndexes"):
        desc.pop(field, None)
    remaining = [r for r in _replica_group(_tables[name]) if r != get_region()]
    deleted = _tables.pop(name)
    if remaining:
        _set_replica_group(name, remaining)
    _tags.pop(desc.get("TableArn", ""), None)
    _ttl_settings.pop(name, None)
    _pitr_settings.pop(name, None)
    _kinesis_destinations.pop(name, None)
    drop_stream_records(name, deleted)
    return json_response({"TableDescription": desc})


def _describe_table(data):
    err = _control_plane_name_error(data.get("TableName"))
    if err:
        return err
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("ResourceNotFoundException", f"Requested resource not found: Table: {name} not found", 400)
    return json_response({"Table": _table_description(name)})


def _list_tables(data):
    limit = data.get("Limit", 100)
    start = data.get("ExclusiveStartTableName", "")
    if isinstance(start, str) and start:
        err = _multi_validation_error(_name_constraint_errors(start, "exclusiveStartTableName", False))
        if err:
            return err
    names = sorted(_tables.keys())
    if start:
        names = [n for n in names if n > start]
    names = names[:limit]
    result = {"TableNames": names}
    if len(names) == limit and names:
        result["LastEvaluatedTableName"] = names[-1]
    return json_response(result)


_GLOBAL_TABLE_VERSION = "2019.11.21"


def _replica_group(table) -> list:
    """Every region of the global table ``table`` belongs to, its own included."""
    return table.get("_global_regions") or []


def _set_replica_group(name, regions):
    account = get_account_id()
    for region in regions:
        member = _tables.get_scoped(account, region, name)
        if member is not None:
            member["_global_regions"] = sorted(regions) if len(regions) > 1 else []


def _create_replica(name, table, region):
    """Copy ``table`` into ``region`` as a replica, with its items."""
    account = get_account_id()
    replica = copy.deepcopy({k: v for k, v in table.items() if k not in ("items", _INDEX_MEMBERS)})
    replica["items"] = defaultdict(dict, copy.deepcopy(dict(table["items"])))
    arn = f"arn:aws:dynamodb:{region}:{account}:table/{name}"
    replica.update({
        "TableArn": arn, "TableId": new_uuid(), "CreationDateTime": int(time.time()),
        "TableStatus": "ACTIVE", "DeletionProtectionEnabled": False,
    })
    for index in replica.get("GlobalSecondaryIndexes", []) + replica.get("LocalSecondaryIndexes", []):
        index["IndexArn"] = f"{arn}/index/{index['IndexName']}"
    label = _stream_label()
    replica["LatestStreamLabel"] = label
    replica["LatestStreamArn"] = f"{arn}/stream/{label}"
    _tables.set_scoped(account, region, name, replica)
    ttl = _ttl_settings.get(name)
    if ttl:
        _ttl_settings.set_scoped(account, region, name, copy.deepcopy(ttl))


def _apply_replica_updates(name, table, updates):
    """UpdateTable ReplicaUpdates (global tables version 2019.11.21)."""
    account, home = get_account_id(), get_region()
    regions = set(_replica_group(table)) or {home}
    for update in updates:
        action = next(iter(update), None)
        region = (update.get(action) or {}).get("RegionName", "")
        if region == home:
            return error_response_json("ValidationException",
                "Cannot add, delete, or update the local region through ReplicaUpdates. "
                "Use CreateTable, DeleteTable, or UpdateTable as required.", 400)
        if action == "Create":
            if _tables.get_scoped(account, region, name) is not None:
                return error_response_json("ValidationException",
                    f"Failed to create a the new replica of table with name: '{name}' "
                    "because one or more replicas already existed as tables.", 400)
            # MREC replicates through Streams, so they are on for every replica.
            if not (table.get("StreamSpecification") or {}).get("StreamEnabled"):
                table["StreamSpecification"] = {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
                label = _stream_label()
                table["LatestStreamLabel"] = label
                table["LatestStreamArn"] = f"{table['TableArn']}/stream/{label}"
            _create_replica(name, table, region)
            regions.add(region)
        elif action in ("Update", "Delete"):
            if region not in regions:
                return error_response_json("ValidationException",
                    "Replica specified in the Replica Update or Replica Delete action of the request was not found.", 400)
            if action == "Delete":
                deleted = _tables.pop_scoped(account, region, name, None)
                _ttl_settings.pop_scoped(account, region, name, None)
                _pitr_settings.pop_scoped(account, region, name, None)
                with request_scope(account, region):
                    drop_stream_records(name, deleted)
                regions.discard(region)
    _set_replica_group(name, regions)
    if len(regions) <= 1:
        table["_global_regions"] = []
    return None


def _replicate_write(table, event_name, old_item, new_item):
    """Apply a write to the table's other replicas, as MREC global tables do."""
    regions = _replica_group(table)
    if not regions:
        return
    account, home, name = get_account_id(), get_region(), table["TableName"]
    item = new_item if new_item is not None else old_item
    for region in regions:
        if region == home:
            continue
        with request_scope(account, region):
            replica = _tables.get(name)
            if replica is None:
                continue
            pk_val = _extract_key_val(item.get(replica["pk_name"]))
            sk_val = _extract_key_val(item.get(replica["sk_name"])) if replica["sk_name"] else "__no_sort__"
            previous = replica["items"].get(pk_val, {}).get(sk_val)
            if new_item is None:
                _remove_item(replica, pk_val, sk_val)
            else:
                _set_item(replica, pk_val, sk_val, copy.deepcopy(new_item))
            if new_item is None and previous is None:
                continue
            replica_event = "REMOVE" if new_item is None else ("MODIFY" if previous else "INSERT")
            _emit_stream_event(name, replica_event, previous,
                               copy.deepcopy(new_item) if new_item is not None else None, replicate=False)


def _warm_throughput_description(requested, current=None):
    desc = dict(current or {"ReadUnitsPerSecond": 0, "WriteUnitsPerSecond": 0})
    for key in ("ReadUnitsPerSecond", "WriteUnitsPerSecond"):
        if requested.get(key) is not None:
            desc[key] = int(requested[key])
    desc["Status"] = "ACTIVE"
    return desc


def _update_table(data):
    err = _control_plane_name_error(data.get("TableName"))
    if err:
        return err
    failures = []
    for position, update in enumerate(data.get("GlobalSecondaryIndexUpdates") or [], start=1):
        iname = ((update or {}).get("Create") or {}).get("IndexName") if isinstance(update, dict) else None
        if isinstance(iname, str):
            failures.extend(_name_constraint_errors(
                iname, f"globalSecondaryIndexUpdates.{position}.member.create.indexName", False))
    err = _multi_validation_error(failures)
    if err:
        return err
    if "TableClass" in data and data["TableClass"] not in _VALID_TABLE_CLASSES:
        return error_response_json("ValidationException", _INVALID_TABLE_CLASS, 400)
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("ResourceNotFoundException", f"Requested resource not found: Table: {name} not found", 400)
    table = _tables[name]

    # UpdateTable must carry at least one actionable change. AttributeDefinitions
    # on its own is rejected by AWS (and no API can change a key attribute's
    # type — MiniStack used to merge it in and silently mutate the key). #1432
    _ACTIONABLE_UPDATE_PARAMS = (
        "ProvisionedThroughput", "BillingMode", "GlobalSecondaryIndexUpdates",
        "StreamSpecification", "SSESpecification", "ReplicaUpdates", "TableClass",
        "OnDemandThroughput", "DeletionProtectionEnabled", "WarmThroughput", "VectorIndexUpdates",
    )
    if not any(k in data for k in _ACTIONABLE_UPDATE_PARAMS):
        return error_response_json("ValidationException",
            "At least one of ProvisionedThroughput, BillingMode, UpdateStreamEnabled, "
            "GlobalSecondaryIndexUpdates, SSESpecification, ReplicaUpdates or TableClass "
            "is required", 400)

    err = _gsi_updates_error(name, table, data)
    if err:
        return err

    if "StreamSpecification" in data and not _stream_enabled(data) and not _stream_enabled(table):
        return error_response_json("ValidationException", f"Table has no stream to disable: TableName: {name}", 400)
    if "StreamSpecification" in data and _stream_enabled(data) and _stream_enabled(table):
        return error_response_json("ValidationException", f"Table already has an enabled stream: TableName: {name}", 400)

    current_billing = table.get("BillingModeSummary", {}).get("BillingMode", "PROVISIONED")
    new_billing = data.get("BillingMode")
    err = _apply_vector_index_updates(name, table, data, new_billing or current_billing)
    if err:
        return err
    # ProvisionedThroughput validation when supplied.
    pt = data.get("ProvisionedThroughput")
    if pt is not None:
        # PAY_PER_REQUEST + ProvisionedThroughput is invalid.
        if new_billing == "PAY_PER_REQUEST" or (new_billing is None and current_billing == "PAY_PER_REQUEST"):
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: ProvisionedThroughput should not be specified when BillingMode is PAY_PER_REQUEST", 400)
        rcu = int(pt.get("ReadCapacityUnits", 0))
        wcu = int(pt.get("WriteCapacityUnits", 0))
        if rcu <= 0 or wcu <= 0:
            return error_response_json("ValidationException",
                "One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must be greater than zero", 400)
        existing_pt = table.get("ProvisionedThroughput") or {}
        # AWS rejects an UpdateTable that would result in no change.
        _effective_billing = new_billing or current_billing
        if (
            _effective_billing == "PROVISIONED"
            and current_billing == "PROVISIONED"
            and rcu == int(existing_pt.get("ReadCapacityUnits", 0))
            and wcu == int(existing_pt.get("WriteCapacityUnits", 0))
        ):
            return error_response_json("ValidationException",
                "The provisioned throughput for the table will not change. The requested value equals the current value.", 400)
        table["ProvisionedThroughput"] = pt
    if new_billing is not None:
        if new_billing not in _VALID_BILLING_MODES:
            return error_response_json("ValidationException",
                f"1 validation error detected: Value '{new_billing}' at 'billingMode' failed to satisfy constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]", 400)
        table["BillingModeSummary"] = {"BillingMode": new_billing, "LastUpdateToPayPerRequestDateTime": int(time.time())}
        if new_billing == "PAY_PER_REQUEST":
            table["ProvisionedThroughput"] = {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}
    if "AttributeDefinitions" in data:
        # Merge incoming AttributeDefinitions with existing ones (union by name).
        # A redeclaration of an existing attribute — even with a conflicting
        # type — is accepted and the STORED type wins; real DynamoDB neither
        # rejects nor overwrites (measured eu-west-2, 2026-07-12, paritysuite).
        existing_ad = {ad["AttributeName"]: ad for ad in table.get("AttributeDefinitions", [])}
        for ad in data["AttributeDefinitions"]:
            existing_ad.setdefault(ad["AttributeName"], ad)
        table["AttributeDefinitions"] = list(existing_ad.values())
    if "StreamSpecification" in data:
        stream_spec = data["StreamSpecification"] or {}
        stream_was_enabled = _stream_enabled(table)
        if stream_was_enabled and not stream_spec.get("StreamEnabled"):
            drop_stream_records(name, table)
        # Captured: disabling drops StreamSpecification; the last label and ARN stay.
        table["StreamSpecification"] = stream_spec if stream_spec.get("StreamEnabled") else None
        if stream_spec.get("StreamEnabled") and not stream_was_enabled:
            stream_label = _stream_label()
            table["LatestStreamLabel"] = stream_label
            table["LatestStreamArn"] = f"{table['TableArn']}/stream/{stream_label}"
    if "SSESpecification" in data:
        # Terraform v6 calls UpdateTable(SSESpecification=...) on warm boots
        # when it sees the legacy shape in state (#411). Convert to the
        # response-shape SSEDescription with a proper Status field so the
        # Terraform waiter can observe ENABLED/DISABLED and return.
        table["SSEDescription"] = _sse_description_from_spec(data["SSESpecification"])
    if "DeletionProtectionEnabled" in data:
        table["DeletionProtectionEnabled"] = data["DeletionProtectionEnabled"]
    # TableClass change round-trip.
    if "TableClass" in data:
        tc = data["TableClass"]
        table["TableClassSummary"] = {"TableClass": tc, "LastUpdateDateTime": int(time.time())}
    # OnDemandThroughput change round-trip.
    if "OnDemandThroughput" in data:
        odt = data["OnDemandThroughput"] or {}
        table["OnDemandThroughput"] = {
            "MaxReadRequestUnits": int(odt.get("MaxReadRequestUnits", -1)),
            "MaxWriteRequestUnits": int(odt.get("MaxWriteRequestUnits", -1)),
        }
    if data.get("WarmThroughput"):
        table["WarmThroughput"] = _warm_throughput_description(data["WarmThroughput"], table.get("WarmThroughput"))

    existing_idx_names = {g["IndexName"] for g in table.get("GlobalSecondaryIndexes", [])}
    # A new index's key attributes must all appear in the REQUEST's own
    # AttributeDefinitions — stored definitions do not satisfy the check
    # (measured eu-west-2, 2026-07-12, paritysuite).
    defined_attrs = {a["AttributeName"] for a in data.get("AttributeDefinitions", [])}
    if data.get("GlobalSecondaryIndexUpdates"):
        table.pop(_INDEX_MEMBERS, None)
    for update in data.get("GlobalSecondaryIndexUpdates", []):
        if "Create" in update:
            gsi_def = copy.deepcopy(update["Create"])
            idx_name = gsi_def.get("IndexName")
            if idx_name in existing_idx_names and _gsi_creating(table, idx_name):
                return error_response_json("ResourceInUseException",
                    f"Attempt to change a resource which is still in use: Index is being created.  Table: {name} "
                    f"Index: {idx_name}", 400)
            if idx_name in existing_idx_names:
                return error_response_json("ValidationException",
                    f"Attempting to create a duplicate index: {idx_name}", 400)
            # Every key attribute of the new GSI must be in AttributeDefinitions.
            for k in gsi_def.get("KeySchema") or []:
                if k.get("AttributeName") not in defined_attrs:
                    return error_response_json("ValidationException",
                        f"One or more parameter values were invalid: AttributeDefinitions does not contain {k.get('AttributeName')} referenced by GSI {idx_name}", 400)
            gsi_def["IndexStatus"] = "CREATING"
            gsi_def["Backfilling"] = False
            gsi_def["_online_since"] = time.time()
            gsi_billing = table.get("BillingModeSummary", {}).get("BillingMode", "PROVISIONED")
            gsi_def.setdefault(
                "ProvisionedThroughput",
                {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}
                if gsi_billing == "PAY_PER_REQUEST"
                else {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            )
            gsi_def["IndexArn"] = f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{name}/index/{gsi_def['IndexName']}"
            gsi_def["IndexSizeBytes"] = 0
            gsi_def["ItemCount"] = 0
            table["GlobalSecondaryIndexes"].append(gsi_def)
            existing_idx_names.add(idx_name)
        elif "Delete" in update:
            idx_name = update["Delete"]["IndexName"]
            if idx_name not in existing_idx_names:
                return error_response_json("ResourceNotFoundException",
                    f"Requested resource not found: Index: {idx_name}", 400)
            table["GlobalSecondaryIndexes"] = [g for g in table["GlobalSecondaryIndexes"] if g["IndexName"] != idx_name]
            existing_idx_names.discard(idx_name)
        elif "Update" in update:
            idx_name = update["Update"]["IndexName"]
            if idx_name not in existing_idx_names:
                return error_response_json("ResourceNotFoundException",
                    f"Requested resource not found: Index: {idx_name}", 400)
            for gsi in table["GlobalSecondaryIndexes"]:
                if gsi["IndexName"] == idx_name:
                    if "ProvisionedThroughput" in update["Update"]:
                        gsi["ProvisionedThroughput"] = update["Update"]["ProvisionedThroughput"]

    # After all GSI changes, prune AttributeDefinitions to only those attributes
    # still referenced by the table's KeySchema or remaining indexes.
    referenced = set()
    for ks in table.get("KeySchema", []):
        referenced.add(ks.get("AttributeName"))
    for idx in table.get("GlobalSecondaryIndexes", []) + table.get("LocalSecondaryIndexes", []):
        for ks in idx.get("KeySchema", []):
            referenced.add(ks.get("AttributeName"))
    for vix in table.get("VectorIndexes") or []:
        referenced |= _vector_search_attrs(vix)
    table["AttributeDefinitions"] = [
        ad for ad in table.get("AttributeDefinitions", [])
        if ad["AttributeName"] in referenced
    ]

    if data.get("ReplicaUpdates"):
        err = _apply_replica_updates(name, table, data["ReplicaUpdates"])
        if err:
            return err

    return json_response({"TableDescription": _table_description(name)})


# An index added by UpdateTable is CREATING for a moment before it is ACTIVE (AWS takes minutes).
_GSI_CREATE_SECONDS = 2.0


def _gsi_creating(table, index_name) -> bool:
    gsi = next((g for g in table.get("GlobalSecondaryIndexes") or [] if g.get("IndexName") == index_name), None)
    started = gsi.get("_online_since") if gsi else None
    if started is None:
        return False
    if time.time() - started < _GSI_CREATE_SECONDS:
        return True
    gsi.pop("_online_since", None)
    gsi.pop("Backfilling", None)
    gsi["IndexStatus"] = "ACTIVE"
    return False


def finish_gsi_builds(table):
    """End every index build on the table at once, for callers that wait for ACTIVE."""
    for gsi in table.get("GlobalSecondaryIndexes") or []:
        if gsi.get("_online_since") is not None:
            gsi["_online_since"] = 0
            _gsi_creating(table, gsi["IndexName"])


_ONE_INDEX_AT_A_TIME = "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table"


def _gsi_updates_error(name, table, data):
    """What UpdateTable refuses in GlobalSecondaryIndexUpdates before anything changes (AWS capture via
    paritysuite): more than one create or delete, a repeated attribute definition, a new index's key
    schema, projection and throughput, and an Update of an index the table does not have."""
    updates = [u for u in data.get("GlobalSecondaryIndexUpdates") or [] if isinstance(u, dict)]
    if sum(1 for u in updates if "Create" in u or "Delete" in u) > 1:
        return error_response_json("LimitExceededException", _ONE_INDEX_AT_A_TIME, 400)
    seen = set()
    for definition in data.get("AttributeDefinitions") or []:
        attr = (definition or {}).get("AttributeName")
        if attr in seen:
            return error_response_json("ValidationException", f"Attribute Name is duplicated: {attr}", 400)
        seen.add(attr)
    billing = data.get("BillingMode") or table.get("BillingModeSummary", {}).get("BillingMode", "PROVISIONED")
    existing = {g["IndexName"] for g in table.get("GlobalSecondaryIndexes") or []}
    invalid = "One or more parameter values were invalid: "
    for update in updates:
        create = update.get("Create")
        if isinstance(create, dict):
            index = create.get("IndexName")
            schema = create.get("KeySchema") or []
            if schema and schema[0].get("KeyType") != "HASH":
                return error_response_json("ValidationException",
                    "Invalid KeySchema: The first KeySchemaElement is not a HASH key type", 400)
            projection = create.get("Projection") or {}
            ptype = projection.get("ProjectionType", "ALL")
            if ptype == "INCLUDE" and not projection.get("NonKeyAttributes"):
                return error_response_json("ValidationException",
                    invalid + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified", 400)
            if ptype in ("KEYS_ONLY", "ALL") and projection.get("NonKeyAttributes"):
                return error_response_json("ValidationException",
                    invalid + f"ProjectionType is {ptype}, but NonKeyAttributes is specified", 400)
            if billing == "PROVISIONED" and not create.get("ProvisionedThroughput"):
                return error_response_json("ValidationException",
                    invalid + f"Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: {index}", 400)
            if billing == "PAY_PER_REQUEST" and create.get("ProvisionedThroughput"):
                return error_response_json("ValidationException",
                    invalid + f"Neither ReadCapacityUnits nor WriteCapacityUnits can be specified for index: {index} "
                    "when BillingMode is PAY_PER_REQUEST", 400)
        target = update.get("Update")
        if isinstance(target, dict) and target.get("IndexName") not in existing:
            return error_response_json("ResourceNotFoundException",
                f"Requested resource not found: Index {target.get('IndexName')} for table {name}", 400)
    return None


def _table_description(name):
    t = _tables[name]
    _restoring(t)
    desc = {
        "TableName": t["TableName"],
        "KeySchema": t["KeySchema"],
        "AttributeDefinitions": t["AttributeDefinitions"],
        "TableStatus": t["TableStatus"],
        "CreationDateTime": t["CreationDateTime"],
        "ItemCount": t["ItemCount"],
        "TableSizeBytes": t["TableSizeBytes"],
        "TableArn": t["TableArn"],
        "TableId": t.get("TableId", new_uuid()),
        "ProvisionedThroughput": t["ProvisionedThroughput"],
    }
    if t.get("BillingModeSummary"):
        desc["BillingModeSummary"] = t["BillingModeSummary"]
    if t.get("GlobalSecondaryIndexes"):
        building = [_gsi_creating(t, g["IndexName"]) for g in t["GlobalSecondaryIndexes"]]
        desc["GlobalSecondaryIndexes"] = [{k: v for k, v in g.items() if not k.startswith("_")}
                                          for g in t["GlobalSecondaryIndexes"]]
        if any(building) and desc["TableStatus"] == "ACTIVE":
            desc["TableStatus"] = "UPDATING"
    if t.get("LocalSecondaryIndexes"):
        desc["LocalSecondaryIndexes"] = t["LocalSecondaryIndexes"]
    if t.get("VectorIndexes"):
        desc["VectorIndexes"] = [_vector_index_description(v) for v in t["VectorIndexes"]]
        if desc["TableStatus"] == "ACTIVE" and any(_vector_phase(v) == "allocating" for v in t["VectorIndexes"]):
            desc["TableStatus"] = "UPDATING"
    if _stream_enabled(t):
        desc["StreamSpecification"] = t["StreamSpecification"]
    if t.get("LatestStreamArn"):
        desc["LatestStreamLabel"] = t.get("LatestStreamLabel", "")
        desc["LatestStreamArn"] = t["LatestStreamArn"]
    if t.get("SSEDescription"):
        desc["SSEDescription"] = t["SSEDescription"]
    if t.get("RestoreSummary"):
        desc["RestoreSummary"] = dict(t["RestoreSummary"])
    if t.get("TableClassSummary"):
        desc["TableClassSummary"] = t["TableClassSummary"]
    if t.get("OnDemandThroughput"):
        desc["OnDemandThroughput"] = t["OnDemandThroughput"]
    desc["DeletionProtectionEnabled"] = t.get("DeletionProtectionEnabled", False)
    if _replica_group(t):
        desc["GlobalTableVersion"] = _GLOBAL_TABLE_VERSION
        desc["Replicas"] = [{"RegionName": r, "ReplicaStatus": "ACTIVE"}
                            for r in _replica_group(t) if r != get_region()]
    desc["WarmThroughput"] = t.get("WarmThroughput", {
        "ReadUnitsPerSecond": 0,
        "WriteUnitsPerSecond": 0,
        "Status": "ACTIVE",
    })
    return desc


# ---------------------------------------------------------------------------
# Item operations
# ---------------------------------------------------------------------------

_PUT_DELETE_RV_VALUES = {"NONE", "ALL_OLD"}
_OLDER_RV_ENUM = "Member must satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]"
_UPDATE_RV_VALUES = {"NONE", "ALL_OLD", "ALL_NEW", "UPDATED_OLD", "UPDATED_NEW"}
_RETURN_ITEM_COLLECTION_METRICS = {"NONE", "SIZE"}
_RETURN_CONSUMED_CAPACITY_VALUES = {"NONE", "TOTAL", "INDEXES"}


def _validate_return_consumed_capacity(data) -> tuple | None:
    rcc = data.get("ReturnConsumedCapacity")
    if rcc is None:
        return None
    if rcc not in _RETURN_CONSUMED_CAPACITY_VALUES:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{rcc}' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]", 400)
    return None


def _validate_projection_expression_syntax(expr: str) -> str | None:
    """AWS-shape syntax + reserved-keyword validator for ProjectionExpression.

    Surfaces two AWS-canonical errors before per-item processing:
      - `"Invalid ProjectionExpression: Syntax error; token: <c>, near: <ctx>"`
        when the expression starts with a non-path-start character.
      - `"Invalid ProjectionExpression: Attribute name is a reserved keyword;
        reserved keyword: <kw>"` when any unaliased root identifier is a
        reserved DynamoDB keyword.
    """
    s = expr.lstrip()
    if not s:
        return None
    c = s[0]
    if not (c.isalnum() or c == "#" or c == "_"):
        near = s[: min(len(s), 2)]
        return f'Invalid ProjectionExpression: Syntax error; token: "{c}", near: "{near}"'
    empty = re.search(r",(\s*),(\s*[^\s,]*)", s)
    if empty:
        return f'Invalid ProjectionExpression: Syntax error; token: ",", near: "{empty.group(0)}"'
    # Reserved-keyword scan on each unaliased root identifier.
    for path in (p.strip() for p in expr.split(",")):
        if not path:
            continue
        head = path.split(".")[0].split("[")[0].strip()
        if head and not head.startswith("#") and head.upper() in AWS_KEYWORDS:
            return f"Invalid ProjectionExpression: Attribute name is a reserved keyword; reserved keyword: {head}"
    return None


def _projection_overlap_error(expr: str, attr_names: dict) -> str | None:
    """AWS rejects a ProjectionExpression whose paths overlap (equal, or one a
    prefix of another), on the paths after alias resolution, naming the first
    overlapping pair in request order."""
    paths = [_parse_projection_path(p, attr_names or {}) for p in expr.split(",") if p.strip()]
    for j, later in enumerate(paths):
        for earlier in paths[:j]:
            n = min(len(earlier), len(later))
            if earlier[:n] == later[:n]:
                def show(path):
                    return "[" + ", ".join(f"[{v}]" if kind == "index" else str(v) for kind, v in path) + "]"
                return ("Invalid ProjectionExpression: Two document paths overlap with each other; "
                        f"must remove or rewrite one of these paths; path one: {show(earlier)}, path two: {show(later)}")
    return None


def _projection_overlap_response(data) -> tuple | None:
    expr = (data.get("ProjectionExpression") or "").strip()
    message = _projection_overlap_error(expr, data.get("ExpressionAttributeNames")) if expr else None
    return error_response_json("ValidationException", message, 400) if message else None


def _expression_size_error(data, expression_fields: tuple, wording: str | dict = "figure") -> tuple | None:
    """Each expression is capped at 4096 bytes of its raw text. PutItem and UpdateItem wrap the
    sentence in the validation envelope, reads and transactions give it bare (``wording``)."""
    for fname in expression_fields:
        body = data.get(fname) or ""
        size = len(body.encode("utf-8")) if isinstance(body, str) else 0
        if size > _DDB_EXPR_MAX_BYTES:
            style = wording.get(fname, "figure") if isinstance(wording, dict) else wording
            message = f"Invalid {fname}: Expression size has exceeded the maximum allowed size;"
            if style == "envelope":
                message = f"1 validation error detected: {message}"
            elif style == "figure":
                message += f" expression size: {size}"
            return error_response_json("ValidationException", message, 400)
    return None


def _envelope_condition_refs(err: tuple | None) -> tuple | None:
    """A single-item write reports an undefined reference in its condition inside the envelope."""
    if err and b'"Invalid ConditionExpression: An expression attribute' in err[2]:
        message = json.loads(err[2])["message"]
        return error_response_json("ValidationException", f"1 validation error detected: {message}", 400)
    return err


def _validate_expression_attrs(data, expression_fields: tuple, size_wording: str | dict = "figure") -> tuple | None:
    """Expression size, then names and values defined but unused, or used but undefined."""
    err = _expression_size_error(data, expression_fields, size_wording)
    if err:
        return err
    has_any_expr = any(data.get(f) for f in expression_fields)
    eav = data.get("ExpressionAttributeValues")
    ean = data.get("ExpressionAttributeNames")
    if eav and not has_any_expr:
        suffix = ""
        if len(expression_fields) == 1:
            suffix = f": {expression_fields[0]} is null"
        return error_response_json("ValidationException",
            f"ExpressionAttributeValues can only be specified when using expressions{suffix}", 400)
    if ean and not has_any_expr:
        return error_response_json("ValidationException",
            "ExpressionAttributeNames can only be specified when using expressions: KeyConditionExpression, ConditionExpression, ProjectionExpression, FilterExpression, UpdateExpression", 400)
    # Build a string of all referenced expressions for substring scanning.
    expr_text = " ".join(data.get(f) or "" for f in expression_fields)
    if eav:
        for placeholder in eav.keys():
            if placeholder not in expr_text:
                return error_response_json("ValidationException",
                    f"Value provided in ExpressionAttributeValues unused in expressions: keys: {{{placeholder}}}", 400)
    if ean:
        for alias in ean.keys():
            if alias not in expr_text:
                return error_response_json("ValidationException",
                    f"Value provided in ExpressionAttributeNames unused in expressions: keys: {{{alias}}}", 400)
    for fname in expression_fields:
        body = data.get(fname) or ""
        if not body:
            continue
        for ref in re.findall(r":[A-Za-z_][A-Za-z0-9_]*", body):
            if not eav or ref not in eav:
                return error_response_json("ValidationException",
                    f"Invalid {fname}: An expression attribute value used in expression is not defined; attribute value: {ref}", 400)
        for ref in re.findall(r"#[A-Za-z_][A-Za-z0-9_]*", body):
            if not ean or ref not in ean:
                return error_response_json("ValidationException",
                    f"Invalid {fname}: An expression attribute name used in the document path is not defined; attribute name: {ref}", 400)
    return None


def _validate_return_values(data, allowed: set) -> tuple | None:
    rv = data.get("ReturnValues")
    if rv is None:
        return None
    if rv not in allowed:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{rv}' at 'returnValues' failed to satisfy constraint: Member must satisfy enum value set: {sorted(allowed)}", 400)
    return None


def _validate_return_item_collection_metrics(data) -> tuple | None:
    ricm = data.get("ReturnItemCollectionMetrics")
    if ricm is None:
        return None
    if ricm not in _RETURN_ITEM_COLLECTION_METRICS:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{ricm}' at 'returnItemCollectionMetrics' failed to satisfy constraint: Member must satisfy enum value set: ['NONE', 'SIZE']", 400)
    return None


def _add_item_collection_metrics(result: dict, data: dict, table: dict, item: dict | None, key: dict | None):
    """Populate result["ItemCollectionMetrics"] when the caller requested SIZE
    and the table has at least one LSI. AWS returns the ItemCollectionKey
    (just the hash key of the affected item) and a SizeEstimateRangeGB
    placeholder."""
    if data.get("ReturnItemCollectionMetrics") != "SIZE":
        return
    if not table.get("LocalSecondaryIndexes"):
        return
    pk_name = table.get("pk_name")
    if not pk_name:
        return
    source = item or key or {}
    if pk_name not in source:
        return
    result["ItemCollectionMetrics"] = {
        "ItemCollectionKey": {pk_name: source[pk_name]},
        "SizeEstimateRangeGB": [0.0, 1.0],
    }


def _put_item(data):
    err = (_older_validation_region() and _older_member_errors(data, "put")) or _older_layer_error(data, "put")
    if err:
        return err
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name)
    if err:
        return err
    err = _leading_underscore_error(data, ('ConditionExpression',), True)
    if err:
        return err
    err = _check_per_op_param_enums(data, _PUT_DELETE_RV_VALUES)
    if err:
        return err
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException",
            "Requested resource not found", 400)
    err = _values_error_response(_request_values(data), envelope=True) or _single_write_request_error(data)
    if err:
        return err
    err = _envelope_condition_refs(_validate_expression_attrs(data, ("ConditionExpression",), "envelope"))
    if err:
        return err

    item = data.get("Item", {})
    if isinstance(item, dict):
        level = max((_nesting_level(v) for v in item.values()), default=0)
        if _DDB_MAX_NESTING_DEPTH < level <= _DDB_SECOND_NESTING_LEVEL:
            return error_response_json("ValidationException", f"1 validation error detected: {_NESTING_MSG}", 400)
    err = _validate_item(item, table.get("pk_name"), table.get("sk_name"))
    if err:
        return err
    # Validate GSI/LSI key attribute types and values.
    err = _validate_index_key_values(table, item)
    if err:
        return err
    # Hash key must be present.
    if table.get("pk_name") and table["pk_name"] not in item:
        return error_response_json("ValidationException",
            f"One or more parameter values were invalid: Missing the key {table['pk_name']} in the item", 400)
    if table.get("sk_name") and table["sk_name"] not in item:
        return error_response_json("ValidationException",
            f"One or more parameter values were invalid: Missing the key {table['sk_name']} in the item", 400)
    # A key attribute present with the wrong type is a ValidationException on
    # PutItem, as on UpdateItem/GetItem/TransactWrite (real AWS: "Type mismatch
    # for key <name> expected: <S> actual: <N>").
    type_msg = _key_type_mismatch_reason(table, item)
    if type_msg:
        return error_response_json("ValidationException", type_msg, 400)
    pk_val = _extract_key_val(item.get(table["pk_name"]))
    sk_val = _extract_key_val(item.get(table["sk_name"])) if table["sk_name"] else "__no_sort__"
    old_item = table["items"].get(pk_val, {}).get(sk_val)

    cond_expr = data.get("ConditionExpression")
    expected = data.get("Expected")
    if cond_expr and expected:
        return error_response_json("ValidationException", "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}", 400)
    if cond_expr:
        try:
            cond_eval = _evaluate_condition(cond_expr, old_item or {}, data.get("ExpressionAttributeValues", {}), data.get("ExpressionAttributeNames", {}))
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
        if not cond_eval:
            return _conditional_check_failed(data, old_item)
    elif expected:
        if not _evaluate_expected(old_item or {}, expected, data.get("ConditionalOperator", "AND")):
            return _conditional_check_failed(data, old_item)

    _set_item(table, pk_val, sk_val, item)

    event_name = "MODIFY" if old_item else "INSERT"
    _emit_stream_event(name, event_name, old_item, item)

    result = {}
    if data.get("ReturnValues") == "ALL_OLD" and old_item:
        result["Attributes"] = old_item
    _add_consumed_capacity(result, data, name, write=True, old_item=old_item, new_item=item)
    _add_item_collection_metrics(result, data, table, item, None)
    return json_response(result)


def _get_item(data):
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name)
    if err:
        return err
    err = _leading_underscore_error(data, ('ProjectionExpression',), False)
    if err:
        return err
    err = _check_per_op_param_enums(data, None)
    if err:
        return err
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException",
            "Requested resource not found", 400)
    err = _values_error_response(_request_values(data), envelope=False)
    if err:
        return err
    if data.get("ProjectionExpression") and data.get("AttributesToGet"):
        return error_response_json("ValidationException",
            "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}", 400)
    _pe = (data.get("ProjectionExpression") or "").strip()
    if _pe:
        _pe_err = _validate_projection_expression_syntax(_pe)
        if _pe_err:
            return error_response_json("ValidationException", _pe_err, 400)
    err = _validate_expression_attrs(data, ("ProjectionExpression",), "bare") or _projection_overlap_response(data)
    if err:
        return err

    key = data.get("Key", {})
    pk_val, sk_val, key_err = _resolve_table_key_values(table, key, allow_extra=False)
    if key_err:
        return key_err
    item = table["items"].get(pk_val, {}).get(sk_val)

    result = {}
    if item:
        try:
            result["Item"] = _apply_projection(item, data)
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
    _add_consumed_capacity(result, data, name, read_bytes=_billed_item_bytes(table, item) if item else 0)
    return json_response(result)


def _delete_item(data):
    err = _older_layer_error(data, "delete")
    if err:
        return err
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name)
    if err:
        return err
    err = _leading_underscore_error(data, ('ConditionExpression',), True)
    if err:
        return err
    if data.get("ReturnValues") in _UPDATE_RV_VALUES - _PUT_DELETE_RV_VALUES:
        return error_response_json("ValidationException",
            "1 validation error detected: ReturnValues can only be ALL_OLD or NONE", 400)
    err = _check_per_op_param_enums(data, _PUT_DELETE_RV_VALUES)
    if err:
        return err
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException",
            "Requested resource not found", 400)
    err = _values_error_response(_request_values(data), envelope=True) or _single_write_request_error(data)
    if err:
        return err
    err = _envelope_condition_refs(_validate_expression_attrs(data, ("ConditionExpression",)))
    if err:
        return err

    key = data.get("Key", {})
    pk_val, sk_val, key_err = _resolve_table_key_values(table, key, allow_extra=False)
    if key_err:
        return key_err
    old_item = table["items"].get(pk_val, {}).get(sk_val)

    cond_expr = data.get("ConditionExpression")
    expected = data.get("Expected")
    if cond_expr and expected:
        return error_response_json("ValidationException", "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}", 400)
    if cond_expr:
        try:
            cond_eval = _evaluate_condition(cond_expr, old_item or {}, data.get("ExpressionAttributeValues", {}), data.get("ExpressionAttributeNames", {}))
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
        if not cond_eval:
            return _conditional_check_failed(data, old_item)
    elif expected:
        if not _evaluate_expected(old_item or {}, expected, data.get("ConditionalOperator", "AND")):
            return _conditional_check_failed(data, old_item)

    if old_item is not None:
        _remove_item(table, pk_val, sk_val)
        _emit_stream_event(name, "REMOVE", old_item, None)

    result = {}
    if data.get("ReturnValues") == "ALL_OLD" and old_item:
        result["Attributes"] = old_item
    _add_consumed_capacity(result, data, name, write=True, old_item=old_item)
    _add_item_collection_metrics(result, data, table, None, key)
    return json_response(result)


def _key_attribute_update_error(table, updated_attrs):
    """AWS error for an update whose targets include a hash or range key."""
    tops = {p[0] if isinstance(p, tuple) else p for p in updated_attrs}
    for key_name in (table.get("pk_name"), table.get("sk_name")):
        if key_name and key_name in tops:
            return error_response_json("ValidationException",
                f"One or more parameter values were invalid: Cannot update attribute {key_name}. This attribute is part of the key", 400)
    return None


def _update_item(data):
    err = (_older_validation_region() and _older_member_errors(data, "update")) or _older_layer_error(data, "update")
    if err:
        return err
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name, both=True)
    if err:
        return err
    err = _leading_underscore_error(data, ('UpdateExpression', 'ConditionExpression'), True)
    if err:
        return err
    # UpdateItem stops at the first invalid enum, unlike the other writes.
    err = _check_per_op_param_enums(data, _UPDATE_RV_VALUES, first_only=True)
    if err:
        return err
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException",
            "Requested resource not found", 400)
    err = _values_error_response(_request_values(data), envelope=True) or _single_write_request_error(data)
    if err:
        return err
    # Pre-validate UpdateExpression syntax BEFORE the unused-EAV check.
    # AWS reports `"Invalid UpdateExpression: Syntax error; token: <first>,
    # near: <first second>"` for a body that doesn't start with a clause
    # keyword (SET / ADD / REMOVE / DELETE), regardless of EAV usage.
    _ue_pre = (data.get("UpdateExpression") or "").strip()
    if _ue_pre:
        _ue_tokens = _ue_pre.split()
        if _ue_tokens and _ue_tokens[0].upper() not in ("SET", "ADD", "REMOVE", "DELETE"):
            _near = " ".join(_ue_tokens[:2])
            return error_response_json("ValidationException",
                f'Invalid UpdateExpression: Syntax error; token: "{_ue_tokens[0]}", near: "{_near}"', 400)
        if syntax := _update_syntax_error(_ue_pre):
            return error_response_json("ValidationException", "1 validation error detected: " + syntax, 400)
    bad_name = next((k for k in data.get("ExpressionAttributeNames") or {}
                     if not re.fullmatch(r"#[A-Za-z0-9_]+", str(k))), None)
    if bad_name is not None:
        return error_response_json("ValidationException",
            f'ExpressionAttributeNames contains invalid key: Syntax error; key: "{bad_name}"', 400)
    err = _envelope_condition_refs(_validate_expression_attrs(data, ("ConditionExpression", "UpdateExpression"), "envelope"))
    if err:
        return err
    first_limit = _DDB_MAX_NESTING_DEPTH if get_region() in _SHALLOW_EAV_REGIONS else _DDB_MAX_NESTING_DEPTH + 1
    err = _value_nesting_error(data.get("ExpressionAttributeValues") or {}, first_limit)
    if err:
        return err

    key = data.get("Key", {})
    pk_val, sk_val, key_err = _resolve_table_key_values(table, key, allow_extra=False)
    if key_err:
        return key_err

    existing = table["items"].get(pk_val, {}).get(sk_val)
    old_item = copy.deepcopy(existing) if existing else None
    item = copy.deepcopy(existing) if existing else dict(key)
    update_text = data.get("UpdateExpression")
    if update_text and _update_request_charge(update_text, data.get("ExpressionAttributeValues"),
                                              data.get("ExpressionAttributeNames"), existing or {}) > _DDB_ITEM_MAX_BYTES:
        return error_response_json("ValidationException", _UPDATE_SIZE_MSG, 400)

    cond_expr = data.get("ConditionExpression")
    expected = data.get("Expected")
    if cond_expr and expected:
        return error_response_json("ValidationException", "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}", 400)
    if cond_expr:
        cond_target = existing or {}
        try:
            cond_eval = _evaluate_condition(cond_expr, cond_target, data.get("ExpressionAttributeValues", {}), data.get("ExpressionAttributeNames", {}))
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
        if not cond_eval:
            return _conditional_check_failed(data, existing)
    elif expected:
        if not _evaluate_expected(existing or {}, expected, data.get("ConditionalOperator", "AND")):
            return _conditional_check_failed(data, existing)

    update_expr = data.get("UpdateExpression", "")
    attribute_updates = data.get("AttributeUpdates")
    eav = data.get("ExpressionAttributeValues", {})
    ean = data.get("ExpressionAttributeNames", {})

    if update_expr and attribute_updates:
        return error_response_json("ValidationException", "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributeUpdates} Expression parameters: {UpdateExpression}", 400)
    # An empty UpdateExpression string is rejected by AWS.
    if "UpdateExpression" in data and not update_expr.strip():
        return error_response_json("ValidationException",
            "Invalid UpdateExpression: The expression can not be empty;", 400)

    # AWS pre-validates UpdateExpression syntax — the first identifier must be
    # a clause keyword (SET / ADD / REMOVE / DELETE). Anything else is
    # `"Invalid UpdateExpression: Syntax error; token: <first>, near: <first second>"`.
    if update_expr.strip():
        _tokens_pre = update_expr.strip().split()
        if _tokens_pre and _tokens_pre[0].upper() not in ("SET", "ADD", "REMOVE", "DELETE"):
            _near = " ".join(_tokens_pre[:2])
            return error_response_json("ValidationException",
                f'Invalid UpdateExpression: Syntax error; token: "{_tokens_pre[0]}", near: "{_near}"', 400)

    updated_attrs = set()
    if update_expr:
        # AWS rejects an UpdateExpression that targets a key attribute, even
        # when the item doesn't exist yet or the value is unchanged — the
        # rejection is parse-time, and precedes the runtime operand-type
        # errors the evaluator raises. `updated_attrs` is owned here so the
        # targets resolved before a raise are still available; they are already
        # alias-resolved, so the expression is never scanned a second time.
        try:
            item, updated_attrs = _apply_update_expression(item, update_expr, eav, ean, updated_attrs,
                                                           missing=existing is None)
        except ValueError as exc:
            return (_key_attribute_update_error(table, updated_attrs)
                    or error_response_json("ValidationException", str(exc), 400))
        key_err = _key_attribute_update_error(table, updated_attrs)
        if key_err:
            return key_err
    elif attribute_updates:
        given = sum(len(n.encode("utf-8")) + _attribute_value_size(u.get("Value"))
                    for n, u in attribute_updates.items()
                    if isinstance(u, dict) and (u.get("Action") or "PUT") in ("PUT", "ADD") and u.get("Value") is not None)
        if given > _DDB_ITEM_MAX_BYTES:
            return error_response_json("ValidationException", _UPDATE_SIZE_MSG, 400)
        if any(isinstance(u, dict) and u.get("Value") is not None and _nesting_level(u["Value"]) > _DDB_MAX_NESTING_DEPTH
               for u in attribute_updates.values()):
            return error_response_json("ValidationException", f"1 validation error detected: {_NESTING_MSG}", 400)
        try:
            item = _apply_attribute_updates(item, attribute_updates)
        except _AttributeUpdatesValidationError as exc:
            return error_response_json("ValidationException", str(exc), 400)
        updated_attrs = set(attribute_updates.keys())
    # AWS rejects any update that would mutate a hash or range key value.
    for key_name in (table.get("pk_name"), table.get("sk_name")):
        if key_name and key_name in item and existing is not None:
            if item.get(key_name) != existing.get(key_name):
                return error_response_json("ValidationException",
                    f"One or more parameter values were invalid: Cannot update attribute {key_name}. This attribute is part of the key", 400)

    # AWS rejects updates with invalid values
    err = _validate_item(item, table.get("pk_name"), table.get("sk_name"), _UPDATE_SIZE_MSG)
    if err:
        return err
    # An index key the update leaves alone but the item already holds with the wrong type (AWS capture).
    if update_expr and existing is not None and _index_key_type_reason(table, item):
        for index_name, hashes, ranges in _index_key_schemas(table):
            for key_name in hashes + ranges:
                if (key_name in item and key_name not in {u[0] if isinstance(u, tuple) else u for u in updated_attrs}
                        and item[key_name] == existing.get(key_name)
                        and not _index_key_types_hold(table, item, [key_name])
                        and not _gsi_creating(table, index_name)):
                    return error_response_json("ValidationException",
                        "The update expression attempted to update the secondary index key to unsupported type", 400)
    # Validate GSI/LSI key attribute types and values after the update is applied.
    err = _validate_index_key_values(table, item, update_expr=bool(data.get("UpdateExpression")))
    if err:
        return err

    takes_away = (_update_only_takes_away(update_expr) if update_expr
                  else bool(attribute_updates) and all(isinstance(u, dict) and u.get("Action") == "DELETE"
                                                       for u in attribute_updates.values()))
    stores = existing is not None or not takes_away
    if stores:
        _set_item(table, pk_val, sk_val, item)
        _emit_stream_event(name, "MODIFY" if old_item else "INSERT", old_item, item)

    result = {}
    rv = data.get("ReturnValues", "NONE")
    if not stores:
        pass
    elif rv == "ALL_NEW":
        result["Attributes"] = item
    elif rv == "ALL_OLD" and old_item:
        result["Attributes"] = old_item
    elif rv in ("UPDATED_OLD", "UPDATED_NEW"):
        attrs = _diff_attributes(old_item or {}, item, updated_attrs, return_old=rv == "UPDATED_OLD")
        if attrs:
            result["Attributes"] = attrs
    _add_consumed_capacity(result, data, name, write=True, old_item=old_item, new_item=item)
    _add_item_collection_metrics(result, data, table, item, key)
    return json_response(result)


# ---------------------------------------------------------------------------
# Query / Scan
# ---------------------------------------------------------------------------

_KEY_OPERAND_TYPES = {"begins_with": {"S", "B"}}


def _key_condition_clauses(tokens) -> list:
    """Top-level AND-separated clauses; the AND inside BETWEEN stays in its clause."""
    clauses, current, depth, in_between = [], [], 0, False
    for tok in tokens:
        if tok[0] == "EOF":
            break
        depth += tok[0] == "LPAREN"
        depth -= tok[0] == "RPAREN"
        is_and = tok[0] == "IDENT" and tok[1].upper() == "AND" and depth == 0
        if is_and and in_between:
            in_between = False
        elif is_and:
            clauses.append(current)
            current = []
            continue
        elif tok[0] == "IDENT" and tok[1].upper() == "BETWEEN":
            in_between = True
        current.append(tok)
    if current:
        clauses.append(current)
    return clauses


def _key_condition_operand_error(key_cond: str, eav: dict) -> tuple | None:
    """Clauses in written order: a value the request never defined, or an operand no key type fits."""
    for clause in _key_condition_clauses(_tokenize(key_cond)):
        idents = {tok[1].lower() for tok in clause if tok[0] == "IDENT"}
        if "begins_with" in idents:
            op, allowed = "begins_with", _KEY_OPERAND_TYPES["begins_with"]
        elif "between" in idents:
            op, allowed = "BETWEEN", {"S", "N", "B"}
        else:
            ordering = next((tok[1] for tok in clause if tok[0] in ("LT", "LE", "GT", "GE")), None)
            op, allowed = ordering, ({"S", "N", "B"} if ordering else None)
        for tok in clause:
            if tok[0] != "VALUE_REF":
                continue
            value = (eav or {}).get(tok[1])
            if value is None:
                return error_response_json("ValidationException",
                    "Invalid KeyConditionExpression: An expression attribute value used in expression is not defined; "
                    f"attribute value: {tok[1]}", 400)
            vtype = next(iter(value)) if isinstance(value, dict) and value else None
            if allowed and vtype not in allowed:
                return error_response_json("ValidationException",
                    "Invalid KeyConditionExpression: Incorrect operand type for operator or function; "
                    f"operator or function: {op}, operand type: {vtype}", 400)
    return None


def _query(data):
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name)
    if err:
        return err
    err = _leading_underscore_error(data, ('KeyConditionExpression', 'FilterExpression', 'ProjectionExpression'), False)
    if err:
        return err
    err = _check_per_op_param_enums(data, None)
    if err:
        return err
    if data.get("ConditionalOperator") is not None and data["ConditionalOperator"] not in ("AND", "OR"):
        return error_response_json("ValidationException",
            f"Value '{data['ConditionalOperator']}' at 'conditionalOperator' failed to satisfy constraint: "
            "Member must satisfy enum value set: [AND, OR]", 400)
    if data.get("KeyConditionExpression"):
        err = _key_condition_operand_error(data["KeyConditionExpression"], data.get("ExpressionAttributeValues"))
        if err:
            return err
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException",
            "Requested resource not found", 400)
    err = _values_error_response(_request_values(data), envelope=False)
    if err:
        return err
    # Non-existent IndexName → ValidationException (not ResourceNotFoundException).
    idx_req = data.get("IndexName")
    if idx_req:
        known = {g["IndexName"] for g in table.get("GlobalSecondaryIndexes", [])} | \
                {l["IndexName"] for l in table.get("LocalSecondaryIndexes", [])}
        if idx_req not in known or _gsi_creating(table, idx_req):
            return error_response_json("ValidationException",
                f"The table does not have the specified index: {idx_req}", 400)
        err = _index_read_error(table, idx_req, data, query=True)
        if err:
            return err
    # AWS-canonical: empty KeyConditionExpression is rejected BEFORE the
    # unused-EAV check (EAV is presumed valid in this case — the empty
    # expression is the load-bearing error).
    if "KeyConditionExpression" in data and not (data["KeyConditionExpression"] or "").strip():
        return error_response_json("ValidationException",
            "Invalid KeyConditionExpression: The expression can not be empty;", 400)
    # AWS pre-validates redundant parentheses at parse time, not at evaluation
    # time — so the check must fire even when no items match the query.
    for _slot in ("KeyConditionExpression", "FilterExpression"):
        _expr = (data.get(_slot) or "").strip()
        if _expr:
            try:
                _err = _check_redundant_parens(_tokenize(_expr), _slot)
                if _err:
                    return error_response_json("ValidationException", _err, 400)
            except Exception:
                pass
    err = (_validate_expression_attrs(data, ("KeyConditionExpression", "FilterExpression", "ProjectionExpression"),
                                       {"FilterExpression": "bare", "ProjectionExpression": "bare"})
           or _projection_overlap_response(data))
    if err:
        return err

    eav = data.get("ExpressionAttributeValues", {})
    ean = data.get("ExpressionAttributeNames", {})
    key_cond = data.get("KeyConditionExpression", "")
    key_conditions = data.get("KeyConditions")
    filter_expr = data.get("FilterExpression", "")
    limit = data.get("Limit")
    scan_forward = data.get("ScanIndexForward", True)
    esk = data.get("ExclusiveStartKey")
    index_name = data.get("IndexName")
    # A ProjectionExpression / AttributesToGet without an explicit Select is
    # equivalent to Select=SPECIFIC_ATTRIBUTES (AWS Query docs); only default to
    # ALL_ATTRIBUTES when no projection is requested.
    select = data.get("Select")
    if select is None:
        select = "SPECIFIC_ATTRIBUTES" if (data.get("ProjectionExpression") or data.get("AttributesToGet")) else "ALL_ATTRIBUTES"

    if key_cond and key_conditions:
        return error_response_json("ValidationException", "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {KeyConditions} Expression parameters: {KeyConditionExpression}", 400)
    if data.get("ProjectionExpression") and data.get("AttributesToGet"):
        return error_response_json("ValidationException",
            "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}", 400)
    if data.get("FilterExpression") and data.get("QueryFilter"):
        return error_response_json("ValidationException",
            "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {QueryFilter} Expression parameters: {FilterExpression}", 400)
    # Empty KeyConditionExpression rejected explicitly.
    if "KeyConditionExpression" in data and not (data["KeyConditionExpression"] or "").strip():
        # AWS-canonical (dynamodb-conformance.org capture).
        return error_response_json("ValidationException",
            "Invalid KeyConditionExpression: The expression can not be empty;", 400)
    # Select must be one of the canonical enum values when supplied.
    if "Select" in data and data["Select"] not in {"ALL_ATTRIBUTES", "ALL_PROJECTED_ATTRIBUTES", "SPECIFIC_ATTRIBUTES", "COUNT"}:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{data['Select']}' at 'select' failed to satisfy constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]", 400)
    # Malformed ExclusiveStartKey: must include all key attributes of the
    # table (and the index, if querying an index).
    esk_val = data.get("ExclusiveStartKey")
    if esk_val is not None and not isinstance(esk_val, dict):
        return error_response_json("ValidationException",
            "The provided starting key is invalid", 400)
    # Limit must be >= 1 when supplied.
    if limit is not None and int(limit) <= 0:
        return error_response_json("ValidationException",
            "1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1", 400)
    # Select validation per AWS (messages measured against real DynamoDB by
    # paritysuite). A ProjectionExpression with a non-SPECIFIC Select is
    # reported first, even when the IndexName rule is also broken.
    if "Select" in data and data.get("ProjectionExpression"):
        if select == "ALL_ATTRIBUTES":
            return error_response_json("ValidationException",
                "Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES", 400)
        if select == "COUNT":
            return error_response_json("ValidationException",
                "Cannot specify the ProjectionExpression when choosing to get only the Count", 400)
        if select == "ALL_PROJECTED_ATTRIBUTES":
            return error_response_json("ValidationException",
                "Cannot specify the ProjectionExpression when choosing to get ALL_PROJECTED_ATTRIBUTES", 400)
    if select == "ALL_PROJECTED_ATTRIBUTES" and not index_name:
        return error_response_json("ValidationException",
            "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName", 400)
    if select == "SPECIFIC_ATTRIBUTES" and not data.get("ProjectionExpression") and not data.get("AttributesToGet"):
        return error_response_json("ValidationException",
            "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES", 400)

    pk_name, sk_name, is_gsi = _resolve_index_keys(table, index_name)
    index = _index_def(table, index_name) if index_name else None
    hash_names, range_names = _index_key_lists(index) if index else ([pk_name], [sk_name] if sk_name else [])
    multi_key = len(hash_names) > 1 or len(range_names) > 1
    if multi_key:
        pk_name, sk_name = hash_names[0], (range_names[0] if range_names else None)
    # ConsistentRead on a GSI is invalid (only LSIs support strongly-consistent reads).
    if data.get("ConsistentRead") and is_gsi:
        return error_response_json("ValidationException",
            "Consistent reads are not supported on global secondary indexes", 400)

    # ExclusiveStartKey must contain the base table's key attributes; when
    # querying an index, it must also contain the index's key attributes.
    # Real DynamoDB's LastEvaluatedKey always carries both sets, so a missing
    # attribute means the cursor wasn't issued by a previous Query response.
    if esk:
        required = {table["pk_name"]}
        if table.get("sk_name"):
            required.add(table["sk_name"])
        if index_name:
            required.update(hash_names + range_names)
        required.discard(None)
        if set(esk) != required or _start_key_type_error(table, esk):
            return error_response_json("ValidationException",
                "The provided starting key is invalid", 400)

    if key_cond:
        named = []
        for clause in _key_condition_clauses(_tokenize(key_cond)):
            ref = next((t for t in clause if t[0] in ("IDENT", "NAME_REF") and t[1].lower() not in _DDB_EXPR_FUNCTIONS
                        and t[1].upper() not in ("AND", "BETWEEN")), None)
            if ref:
                named.append(ean.get(ref[1], ref[1]) if ref[0] == "NAME_REF" else ref[1])
        if len(set(named)) < len(named):
            return error_response_json("ValidationException",
                "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one condition per key", 400)
        key_count = len([n for n in hash_names + range_names if n])
        if len(named) > key_count:
            return error_response_json("ValidationException",
                f"The number of query conditions ({len(named)}) exceeds the number of key attributes defined in the schema ({key_count})", 400)
    # Every partition-key attribute needs an equality condition; a
    # multi-attribute partition is the tuple of their values.
    pk_vals = []
    for _hn in hash_names:
        if key_conditions:
            _hv = _extract_pk_from_key_conditions(key_conditions, _hn)
        else:
            _hv = _extract_pk_from_condition(key_cond, eav, ean, _hn)
        if _hv is None:
            return error_response_json("ValidationException",
                f"Query condition missed key schema element: {_hn}", 400)
        pk_vals.append(_hv)
    pk_val = pk_vals[0] if len(pk_vals) == 1 else tuple(pk_vals)
    # A key-condition value whose type does not match the key's schema type is
    # rejected, as on real AWS ("Condition parameter type does not match schema
    # type") — MiniStack used to accept N for an S key and return the row.
    for _kn in hash_names + range_names:
        if not _kn:
            continue
        _av = _key_condition_av(key_cond, key_conditions, eav, ean, _kn)
        if isinstance(_av, dict) and len(_av) == 1:
            _expected = _get_attr_type(table, _kn)
            if _expected and next(iter(_av)) != _expected:
                return error_response_json("ValidationException",
                    "One or more parameter values were invalid: Condition "
                    "parameter type does not match schema type", 400)
    # Reject non-key attributes in KeyConditionExpression: every bare identifier
    # in the expression must be either the hash key or the sort key (resolved
    # via ExpressionAttributeNames if aliased).
    if key_cond:
        try:
            kce_tokens = _tokenize(key_cond)
        except Exception:
            kce_tokens = []
        allowed = set(hash_names + range_names)
        # A document path on a key attribute is rejected up front (AWS).
        if any(tok[0] == "DOT" for tok in kce_tokens):
            return error_response_json("ValidationException",
                "KeyConditionExpressions cannot have conditions on nested attributes", 400)
        for tok in kce_tokens:
            if tok[0] == "IDENT":
                name_ = tok[1]
                if name_.lower() in _DDB_EXPR_FUNCTIONS:
                    continue
                if name_.upper() in ("AND", "OR", "NOT", "BETWEEN"):
                    continue
                if name_ not in allowed:
                    return error_response_json("ValidationException",
                        f"Query condition missed key schema element: {name_}", 400)
            elif tok[0] == "NAME_REF":
                resolved = ean.get(tok[1])
                if resolved and resolved not in allowed:
                    return error_response_json("ValidationException",
                        f"Query condition missed key schema element: {resolved}", 400)
        # Multi-attribute sort keys are queried left to right without gaps,
        # and only the last one queried may use a range condition.
        multi_err = _multi_sort_condition_error(kce_tokens, ean, range_names) if len(range_names) > 1 else None
        if multi_err:
            return error_response_json("ValidationException", multi_err, 400)
        # Key-condition operands are validated like key values themselves:
        # an empty string/binary operand is rejected with the same error AWS
        # raises for empty key attribute values.
        cur_attr = pk_name
        for tok in kce_tokens:
            if tok[0] == "IDENT" and tok[1] in allowed:
                cur_attr = tok[1]
            elif tok[0] == "NAME_REF" and ean.get(tok[1]) in allowed:
                cur_attr = ean[tok[1]]
            elif tok[0] == "VALUE_REF":
                err = _empty_key_value_error(cur_attr, eav.get(tok[1]))
                if err:
                    return err
        # AWS validates BETWEEN bounds at parse time: lower must be <= upper,
        # even when the partition holds no items.
        for i, tok in enumerate(kce_tokens):
            if (tok[0] == "IDENT" and tok[1].upper() == "BETWEEN"
                    and i + 3 < len(kce_tokens)
                    and kce_tokens[i + 1][0] == "VALUE_REF"
                    and kce_tokens[i + 2][0] == "IDENT" and kce_tokens[i + 2][1].upper() == "AND"
                    and kce_tokens[i + 3][0] == "VALUE_REF"):
                err = _between_bounds_error(eav.get(kce_tokens[i + 1][1]), eav.get(kce_tokens[i + 3][1]))
                if err:
                    return err
        # An ExclusiveStartKey must itself satisfy the key condition — AWS
        # rejects a cursor whose sort value falls outside the range predicate
        # (it could never have been issued by a previous page of this query).
        if esk and [_extract_key_val(esk.get(n)) for n in hash_names] != pk_vals:
            return error_response_json("ValidationException",
                "The provided starting key is outside query boundaries based on provided conditions", 400)
        if esk and sk_name:
            try:
                esk_matches = _evaluate_condition(key_cond, esk, eav, ean, slot="KeyConditionExpression")
            except ValueError:
                esk_matches = True
            if not esk_matches:
                return error_response_json("ValidationException",
                    "The provided starting key does not match the range key predicate", 400)

    members = _index_members(table).get(index_name) if index_name else None
    if members is not None:
        # Only this index partition; sparse items are never members.
        bucket = table["items"]
        candidates = [bucket[pk][sk] for pk, sk in members.get(pk_val, ()) if sk in bucket.get(pk, ())]
    elif is_gsi or index_name:
        candidates = []
        for pk_bucket in table["items"].values():
            for it in pk_bucket.values():
                if pk_name in it and _extract_key_val(it[pk_name]) == pk_val:
                    if sk_name and sk_name not in it:
                        continue
                    candidates.append(it)
    else:
        candidates = list(table["items"].get(pk_val, {}).values())

    if is_gsi or index_name:
        # GSI/LSI: order by (INDEX_SORT, BASE_PK, BASE_SK). The base-table keys
        # tiebreak rows with equal INDEX_SORT (or hash-only GSIs), matching
        # real DynamoDB's hidden ordering and making pagination cursors stable.
        sort_keys = _index_order_keys(table, range_names)
        candidates.sort(
            key=lambda it: tuple(_index_order_value(it, n, t) for n, t in sort_keys),
            reverse=not scan_forward,
        )
    elif sk_name:
        sk_type = _get_attr_type(table, sk_name)
        candidates.sort(key=lambda it: _sort_key_value(it.get(sk_name), sk_type), reverse=not scan_forward)

    if key_conditions:
        candidates = [it for it in candidates if _evaluate_key_conditions_item(it, key_conditions, pk_name)]
    elif key_cond:
        try:
            candidates = [it for it in candidates if _evaluate_condition(key_cond, it, eav, ean, slot="KeyConditionExpression")]
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)

    if esk:
        candidates = _apply_exclusive_start_key(
            candidates, esk, pk_name, range_names if multi_key else sk_name, scan_forward, table=table)

    # AWS returns a LastEvaluatedKey whenever it stopped *because of* the
    # limit — including when the results end exactly at the limit, since it
    # doesn't look ahead. The follow-up page then returns 0 items and no key.
    fetch = _lsi_fetches(table, index_name, data) if index_name else False
    candidates, has_more = _paginate_evaluated_items(candidates, limit, table, None if fetch else index_name)

    scanned_count = len(candidates)
    query_filter = data.get("QueryFilter")
    if query_filter and not filter_expr:
        filtered = [it for it in candidates if _evaluate_legacy_filter(it, query_filter)]
    elif filter_expr:
        try:
            filtered = [it for it in candidates if _evaluate_condition(
                filter_expr, it if fetch else _apply_index_projection(it, table, index_name), eav, ean,
                slot="FilterExpression")]
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
    else:
        filtered = candidates

    if select == "COUNT":
        result = {"Count": len(filtered), "ScannedCount": scanned_count}
    else:
        try:
            # Two-stage projection: first restrict to what the index projects
            # (when querying a GSI/LSI), then apply any user ProjectionExpression
            # / AttributesToGet. AWS only exposes attributes the index actually
            # projects through index reads.
            stage1 = [it if fetch else _apply_index_projection(it, table, index_name) for it in filtered]
            projected = [_apply_projection(it, data) for it in stage1]
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
        result = {
            "Items": projected,
            "Count": len(filtered),
            "ScannedCount": scanned_count,
        }

    if has_more and candidates:
        lek = _build_key(candidates[-1], table["pk_name"], table["sk_name"])
        if index_name:
            for k in hash_names + range_names:
                if k in candidates[-1]:
                    lek.setdefault(k, candidates[-1][k])
        result["LastEvaluatedKey"] = lek

    _add_consumed_capacity(result, data, name, index_name=index_name,
                           read_units=_read_charge(table, index_name, data, candidates, fetch))
    return json_response(result)


def _scan(data):
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name)
    if err:
        return err
    err = _leading_underscore_error(data, ('FilterExpression', 'ProjectionExpression'), False)
    if err:
        return err
    err = _check_per_op_param_enums(data, None)
    if err:
        return err
    scan_filter = data.get("ScanFilter")
    if data.get("ConditionalOperator") and isinstance(scan_filter, dict) and len(scan_filter) < 2:
        return error_response_json("ValidationException",
            "ConditionalOperator can only be used when Filter or Expected has two or more elements", 400)
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException",
            "Requested resource not found", 400)
    # Non-existent IndexName → ValidationException.
    idx_req = data.get("IndexName")
    if idx_req:
        known = {g["IndexName"] for g in table.get("GlobalSecondaryIndexes", [])} | \
                {l["IndexName"] for l in table.get("LocalSecondaryIndexes", [])}
        if idx_req in {v["IndexName"] for v in table.get("VectorIndexes") or []}:
            return error_response_json("ValidationException",
                "Scan operation not supported on this index type", 400)
        if idx_req not in known or _gsi_creating(table, idx_req):
            return error_response_json("ValidationException",
                f"The table does not have the specified index: {idx_req}", 400)
        err = _index_read_error(table, idx_req, data, query=False)
        if err:
            return err
    # Pre-validate redundant parens on FilterExpression — AWS rejects at parse
    # time, so the error must fire even when the table is empty.
    _fexpr = (data.get("FilterExpression") or "").strip()
    if _fexpr:
        try:
            _err = _check_redundant_parens(_tokenize(_fexpr), "FilterExpression")
            if _err:
                return error_response_json("ValidationException", _err, 400)
        except Exception:
            pass
        # AWS rejects begins_with with a non-string/binary operand at parse
        # time. The 2nd argument is referenced by EAV placeholder (:foo);
        # peek at its declared type.
        _eav = data.get("ExpressionAttributeValues") or {}
        for _m in re.finditer(r"begins_with\s*\([^,]+,\s*(:[A-Za-z0-9_]+)\s*\)", _fexpr):
            _ph = _m.group(1)
            _av = _eav.get(_ph) or {}
            _t = next(iter(_av.keys()), None) if isinstance(_av, dict) and _av else None
            if _t and _t not in ("S", "B"):
                return error_response_json("ValidationException",
                    f"Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: {_t}", 400)
    err = _validate_expression_attrs(data, ("FilterExpression", "ProjectionExpression"), {"FilterExpression": "bare"}) or _projection_overlap_response(data)
    if err:
        return err

    filter_expr = data.get("FilterExpression", "")
    eav = data.get("ExpressionAttributeValues", {})
    ean = data.get("ExpressionAttributeNames", {})
    limit = data.get("Limit")
    esk = data.get("ExclusiveStartKey")
    index_name = data.get("IndexName")
    # A ProjectionExpression / AttributesToGet without an explicit Select is
    # equivalent to Select=SPECIFIC_ATTRIBUTES (AWS Scan docs); only default to
    # ALL_ATTRIBUTES when no projection is requested.
    select = data.get("Select")
    if select is None:
        select = "SPECIFIC_ATTRIBUTES" if (data.get("ProjectionExpression") or data.get("AttributesToGet")) else "ALL_ATTRIBUTES"

    # Limit must be > 0 when provided (AWS rejects Limit=0).
    echoing = get_region() in _ECHOING_SCAN_REGIONS
    if limit is not None and int(limit) <= 0:
        member = f"Value '{limit}' at 'limit'" if echoing else "Value at 'Limit'"
        return error_response_json("ValidationException",
            f"1 validation error detected: {member} failed to satisfy constraint: Member must have value greater than or equal to 1", 400)
    if data.get("ProjectionExpression") and data.get("AttributesToGet"):
        return error_response_json("ValidationException",
            "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}", 400)
    if data.get("FilterExpression") and data.get("ScanFilter"):
        return error_response_json("ValidationException",
            "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {ScanFilter} Expression parameters: {FilterExpression}", 400)
    # Segment / TotalSegments validation per AWS.
    segment = data.get("Segment")
    total_segments = data.get("TotalSegments")
    if segment is not None and total_segments is None:
        return error_response_json("ValidationException",
            "The TotalSegments parameter is required but was not present in the request when Segment parameter is present", 400)
    if total_segments is not None and segment is None:
        return error_response_json("ValidationException",
            "The Segment parameter is required but was not present in the request when parameter TotalSegments is present", 400)
    if segment is not None and total_segments is not None:
        seg = int(segment); ts = int(total_segments)
        if ts < 1 or ts > 1_000_000:
            return error_response_json("ValidationException",
                "TotalSegments must be between 1 and 1000000", 400)
        # Negative segment uses the standard "1 validation error detected"
        # envelope with the lowercase 'segment' slot and "greater than or
        # equal to 0" floor — distinct from the segment>=totalSegments error.
        if seg < 0:
            member = f"Value '{seg}' at 'segment'" if echoing else "Value at 'Segment'"
            return error_response_json("ValidationException",
                f"1 validation error detected: {member} failed to satisfy constraint: Member must have value greater than or equal to 0", 400)
        if seg >= ts:
            detail = f": Segment: {seg} is not less than TotalSegments: {ts}" if echoing else ""
            return error_response_json("ValidationException",
                f"The Segment parameter is zero-based and must be less than parameter TotalSegments{detail}", 400)
    # Select validation per AWS (messages measured against real DynamoDB by
    # paritysuite — Scan reuses the Query-worded IndexName message verbatim).
    if "Select" in data and data.get("ProjectionExpression"):
        if select == "ALL_ATTRIBUTES":
            return error_response_json("ValidationException",
                "Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES", 400)
        if select == "COUNT":
            return error_response_json("ValidationException",
                "Cannot specify the ProjectionExpression when choosing to get only the Count", 400)
        if select == "ALL_PROJECTED_ATTRIBUTES":
            return error_response_json("ValidationException",
                "Cannot specify the ProjectionExpression when choosing to get ALL_PROJECTED_ATTRIBUTES", 400)
    if select == "ALL_PROJECTED_ATTRIBUTES" and not index_name:
        return error_response_json("ValidationException",
            "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName", 400)
    if select == "SPECIFIC_ATTRIBUTES" and not data.get("ProjectionExpression") and not data.get("AttributesToGet"):
        return error_response_json("ValidationException",
            ("" if echoing else "1 validation error detected: ")
            + "Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES", 400)
    # ConsistentRead on a GSI is invalid.
    if index_name and data.get("ConsistentRead"):
        _, _, is_gsi_scan = _resolve_index_keys(table, index_name)
        if is_gsi_scan:
            return error_response_json("ValidationException",
                "Consistent reads are not supported on global secondary indexes", 400)
    # Query Limit also validated above for parity.

    all_items = []
    for pk in sorted(table["items"].keys()):
        for sk in sorted(table["items"][pk].keys()):
            all_items.append(table["items"][pk][sk])

    if index_name:
        pk_name_idx, sk_name_idx, is_gsi = _resolve_index_keys(table, index_name)
        idx_hashes, idx_ranges = _index_key_lists(_index_def(table, index_name) or {})
        if is_gsi:
            # Sparse GSI semantics: items lacking ANY of the index's key
            # attributes (hash, or range on a composite GSI) don't appear.
            all_items = [it for it in all_items if all(n in it for n in idx_hashes + idx_ranges)
                         and _index_key_types_hold(table, it, idx_hashes + idx_ranges)]
        else:
            # LSI: items lacking the index's RANGE attribute don't appear.
            if sk_name_idx:
                all_items = [it for it in all_items if sk_name_idx in it]
        # Sort by index key ordering so ESK/LEK pagination is consistent.
        sort_keys = _index_order_keys(table, idx_ranges or sk_name_idx)
        all_items.sort(key=lambda it: tuple(_index_order_value(it, n, t) for n, t in sort_keys))

    # Parallel scan: partition items deterministically across segments by
    # hashing the partition key. AWS guarantees segments return disjoint
    # subsets and their union equals the full table scan.
    if segment is not None and total_segments is not None:
        import hashlib as _hl
        seg_n = int(segment); ts_n = int(total_segments)
        if index_name:
            pk_attr = pk_name_idx
        else:
            pk_attr = table.get("pk_name") or "pk"
        def _seg_match(it):
            pk_val = _extract_key_val(it.get(pk_attr, {}))
            h = _hl.sha1(str(pk_val).encode("utf-8")).digest()
            return (int.from_bytes(h[:4], "big") % ts_n) == seg_n
        all_items = [it for it in all_items if _seg_match(it)]

    if esk:
        # ESK must contain the base-table key attributes (and the index's keys
        # when scanning an index). AWS LastEvaluatedKey always carries both sets;
        # a missing attribute indicates the cursor wasn't issued by Scan.
        required = {table["pk_name"]}
        if table.get("sk_name"):
            required.add(table["sk_name"])
        if index_name:
            required.update(idx_hashes + idx_ranges)
        required.discard(None)
        if set(esk) != required or _start_key_type_error(table, esk):
            return error_response_json("ValidationException", "The provided starting key is invalid" + (
                ": The provided key element does not match the schema" if echoing else ""), 400)
        if index_name:
            # For index scans, use index-aware ordering (same as Query pagination).
            all_items = _apply_exclusive_start_key(
                all_items, esk, pk_name_idx, idx_ranges if len(idx_ranges) > 1 else sk_name_idx,
                scan_forward=True, table=table
            )
        else:
            all_items = _apply_exclusive_start_key_scan(all_items, esk, table)

    # Same LastEvaluatedKey semantics as Query: stopping exactly at the limit
    # still yields a key, because AWS doesn't look ahead.
    fetch = _lsi_fetches(table, index_name, data) if index_name else False
    all_items, has_more = _paginate_evaluated_items(all_items, limit, table, None if fetch else index_name)

    scanned_count = len(all_items)

    # Legacy ScanFilter / QueryFilter support
    scan_filter = data.get("ScanFilter") or data.get("QueryFilter")
    if scan_filter and not filter_expr:
        filtered = [it for it in all_items if _evaluate_legacy_filter(it, scan_filter)]
    elif filter_expr:
        try:
            filtered = [it for it in all_items if _evaluate_condition(
                filter_expr, it if fetch else _apply_index_projection(it, table, index_name), eav, ean,
                slot="FilterExpression")]
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
    else:
        filtered = all_items

    if select == "COUNT":
        result = {"Count": len(filtered), "ScannedCount": scanned_count}
    else:
        try:
            stage1 = [it if fetch else _apply_index_projection(it, table, index_name) for it in filtered]
            projected = [_apply_projection(it, data) for it in stage1]
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
        result = {
            "Items": projected,
            "Count": len(filtered),
            "ScannedCount": scanned_count,
        }

    if has_more and all_items:
        lek = _build_key(all_items[-1], table["pk_name"], table["sk_name"])
        if index_name:
            for k in idx_hashes + idx_ranges:
                if k in all_items[-1]:
                    lek.setdefault(k, all_items[-1][k])
        result["LastEvaluatedKey"] = lek

    _add_consumed_capacity(result, data, name, index_name=index_name,
                           read_units=_read_charge(table, index_name, data, all_items, fetch))
    return json_response(result)


# ---------------------------------------------------------------------------
# PartiQL — ExecuteStatement
# ---------------------------------------------------------------------------

def _statement_length_error(statement, at):
    if isinstance(statement, str) and len(statement) > 8192:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{statement}' at '{at}' failed to satisfy constraint: "
            "Member must have length less than or equal to 8192", 400)
    return None


def _execute_statement(data):
    statement = data.get("Statement", "")
    parameters = data.get("Parameters", [])

    if not statement or not statement.strip():
        return error_response_json("ValidationException", "Statement must not be null or empty", 400)
    if err := _statement_length_error(statement, "statement"):
        return err
    limit = data.get("Limit")
    if isinstance(limit, str):
        return error_response_json("SerializationException", "STRING_VALUE cannot be converted to Integer", 400)
    if isinstance(limit, (int, float)) and not isinstance(limit, bool) and limit < 1:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{limit}' at 'limit' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1", 400)

    try:
        parsed = _parse_partiql(statement, parameters)
    except ValueError as e:
        return error_response_json("ValidationException", str(e), 400)

    op = parsed["op"]
    table_name = parsed["table"]
    table = _tables.get(table_name)
    if not table:
        message = "Requested resource not found"
        if not parsed.get("from_first"):
            message += f": Table: {table_name} not found"
        return error_response_json("ResourceNotFoundException", message, 400)

    if op == "SELECT":
        if parsed.get("index"):
            status, headers, body = _partiql_select_index(table, parsed, data)
        else:
            overlap = _pq_overlap_error(table, parsed.get("where"))
            if overlap:
                return error_response_json("ValidationException", overlap, 400)
            status, headers, body = _partiql_select_paged(table, parsed, data)
    elif op == "INSERT":
        status, headers, body = _partiql_insert(table, parsed)
    elif op == "UPDATE":
        status, headers, body = _partiql_update(table, parsed, data)
    elif op == "DELETE":
        status, headers, body = _partiql_delete(table, parsed, data)
    else:
        return error_response_json("ValidationException", f"Unsupported PartiQL operation: {op}", 400)
    # Attach ConsumedCapacity per AWS when ReturnConsumedCapacity != NONE.
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if status == 200 and rc != "NONE":
        try:
            payload = json.loads(body)
        except (TypeError, ValueError):
            payload = None
        if isinstance(payload, dict) and "ConsumedCapacity" not in payload:
            units = max(1.0, float(len(payload.get("Items", []) or [1])))
            payload["ConsumedCapacity"] = {"TableName": table_name, "CapacityUnits": units}
            new_body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            return status, headers, new_body
    return status, headers, body


def _pq_and_conjuncts(where):
    out, stack = [], [where]
    while stack:
        node = stack.pop()
        if node[0] == "and":
            stack.extend((node[2], node[1]))
        else:
            out.append(node)
    return out


def _pq_path_roots(node):
    roots, stack = [], [node]
    while stack:
        n = stack.pop()
        if isinstance(n, tuple) and n and n[0] == "path":
            if n[1] and isinstance(n[1][0], str):
                roots.append(n[1][0])
        elif isinstance(n, (tuple, list)):
            stack.extend(reversed([c for c in n if isinstance(c, (tuple, list))]))
    return roots


def _java_hash_set_order(names):
    """Iteration order of a java.util.HashSet built from `names` (DynamoDB lists these that way)."""
    names = list(dict.fromkeys(names))
    capacity = 16
    while len(names) > capacity * 0.75:
        capacity *= 2

    def bucket(name):
        h = 0
        for unit in struct.unpack(f">{len(name.encode('utf-16-be')) // 2}H", name.encode("utf-16-be")):
            h = (31 * h + unit) & 0xFFFFFFFF
        return (h ^ (h >> 16)) & (capacity - 1)

    return sorted(names, key=lambda n: (bucket(n), names.index(n)))


def _pq_index_token_state(token):
    try:
        return json.loads(base64.b64decode(token).decode("utf-8"))
    except Exception:
        return None


def _partiql_select_index(table, parsed, data):
    """Serve SELECT ... FROM "table"."index" per real DynamoDB (paritysuite):
    membership and projection follow the index; an LSI reaches back to the
    base table for unprojected attributes (charged on the table arm per row
    walked) while a GSI rejects them; a keyed read refuses filters on
    unprojected attributes; capacity lands on the index arm; NextTokens are
    bound to the index that minted them."""
    index_name = parsed["index"]
    refusal = _pq_multi_attribute_index_error(table, index_name)
    if refusal:
        return error_response_json("ValidationException", refusal, 400)
    gsis = {i.get("IndexName"): (i, True) for i in table.get("GlobalSecondaryIndexes", []) or []}
    lsis = {i.get("IndexName"): (i, False) for i in table.get("LocalSecondaryIndexes", []) or []}
    idx, is_gsi = (gsis.get(index_name) or lsis.get(index_name) or (None, None))
    if idx is None and index_name in {v["IndexName"] for v in table.get("VectorIndexes") or []}:
        return error_response_json("ValidationException",
            "Scan operation not supported on this index type", 400)
    if idx is None:
        return error_response_json("ValidationException",
            "The table does not have the specified index", 400)

    consistent = bool(data.get("ConsistentRead"))
    if consistent and is_gsi:
        return error_response_json("ValidationException",
            "Strongly consistent read is not supported on Global Secondary Indexes", 400)
    rate = 1.0 if consistent else 0.5

    key_names = [ks.get("AttributeName") for ks in idx.get("KeySchema", []) or []]
    table_keys = [table.get("pk_name")] + ([table.get("sk_name")] if table.get("sk_name") else [])
    proj = idx.get("Projection") or {}
    ptype = proj.get("ProjectionType", "ALL")
    view_attrs = None  # None == ALL
    if ptype != "ALL":
        view_attrs = set(key_names) | set(table_keys)
        if ptype == "INCLUDE":
            view_attrs |= set(proj.get("NonKeyAttributes") or [])

    idx_pk = next((k.get("AttributeName") for k in idx.get("KeySchema") or [] if k.get("KeyType") == "HASH"), None)
    idx_sk = next((k.get("AttributeName") for k in idx.get("KeySchema") or [] if k.get("KeyType") == "RANGE"), None)
    idx_table = {"pk_name": idx_pk, "sk_name": idx_sk, "AttributeDefinitions": table.get("AttributeDefinitions")}
    refused_branch = None
    where = parsed.get("where")
    if view_attrs is not None and where is not None and where[0] == "or":
        if _pq_read_plan(idx_table, parsed)[1] == _PQ_OVERLAPPING:
            return error_response_json("ValidationException", _PQ_OVERLAPPING, 400)
        # An OR branch keyed on the index that filters on what the index lacks is read last, and
        # refused when the read reaches it (AWS capture via paritysuite, 2026-11-30).
        branches, stack = [], [where]
        while stack:
            node = stack.pop()
            if node[0] == "or":
                stack.extend((node[2], node[1]))
            else:
                branches.append(node)
        allowed, missing = [], []
        for branch in branches:
            branch_keyed, roots = False, []
            for conjunct in _pq_and_conjuncts(branch):
                atoms = _pq_conditions(conjunct)
                if atoms and all(a in key_names for a, _op, _v in atoms):
                    branch_keyed = True
                else:
                    roots.extend(_pq_path_roots(conjunct))
            lacking = [a for a in roots if a not in view_attrs]
            if branch_keyed and lacking:
                missing.extend(lacking)
            else:
                allowed.append(branch)
        if missing:
            refused_branch = error_response_json("ValidationException",
                f"One or more parameter values were invalid: Secondary index {index_name} does not project "
                f"one or more filter attributes: [{', '.join(dict.fromkeys(missing))}]", 400)
            token = data.get("NextToken")
            if not allowed or (token and (_pq_index_token_state(token) or {}).get("r")):
                return refused_branch
            reduced = allowed[0]
            for branch in allowed[1:]:
                reduced = ("or", reduced, branch)
            parsed = {**parsed, "where": reduced, "conditions": _pq_conditions(reduced),
                      "where_fn": lambda item, _w=reduced: _pq_truthy(_pq_eval(_w, item))}

    conditions = parsed.get("conditions") or []
    keyed = any(attr in key_names for attr, _op, _v in conditions)
    filter_attrs = [a for a, _op, _v in conditions]
    if not conditions and parsed.get("where") is not None and parsed["where"][0] == "and":
        # An OR beside the key condition stays a filter on what it names.
        for conjunct in _pq_and_conjuncts(parsed["where"]):
            atoms = _pq_conditions(conjunct)
            if atoms and all(a in key_names for a, _op, _v in atoms):
                keyed = True
            else:
                filter_attrs.extend(_pq_path_roots(conjunct))
    if keyed and view_attrs is not None:
        unprojected_filters = list(dict.fromkeys(a for a in filter_attrs if a not in view_attrs))
        if unprojected_filters:
            return error_response_json("ValidationException",
                f"One or more parameter values were invalid: Secondary index {index_name} does not project "
                f"one or more filter attributes: [{', '.join(unprojected_filters)}]", 400)

    projections = parsed.get("projections")
    reach_back = False
    if projections and view_attrs is not None:
        unprojected = _java_hash_set_order(a for a in projections if a not in view_attrs)
        if unprojected:
            if is_gsi:
                return error_response_json("ValidationException",
                    f"One or more parameter values were invalid: Global secondary index {index_name} does not project [{', '.join(unprojected)}]", 400)
            reach_back = True

    def _index_view(item):
        if view_attrs is None:
            return dict(item)
        return {k: v for k, v in item.items() if k in view_attrs}

    # Membership + index ordering.
    members = []
    for pk in table["items"]:
        for sk in table["items"][pk]:
            it = table["items"][pk][sk]
            if all(k in it for k in key_names):
                members.append(it)
    def _order_key(it):
        return tuple(json.dumps(it.get(k), sort_keys=True) for k in key_names + table_keys)
    members.sort(key=_order_key)

    # A set of index keys (an OR or IN) reads each key in turn, each charged on its own.
    plan, plan_err = _pq_read_plan(idx_table, parsed)
    segmented = not plan_err and plan is not None and len(plan) > 1

    token = data.get("NextToken")
    state = {}
    if token:
        try:
            import base64 as _b64
            state = json.loads(_b64.b64decode(token).decode("utf-8"))
            assert state.get("t") == table.get("TableName") and state.get("i") == index_name
            assert ("s" in state) == segmented
        except Exception:
            return error_response_json("ValidationException",
                "The provided NextToken is invalid", 400)
    limit = _pq_limit(data)
    next_token = None
    index_units = None
    if segmented:
        def size_units(rows):
            return rate * max(1, -(-sum(_item_size_bytes(_index_view(r)) for r in rows) // 4096))
        descending = bool(parsed.get("order") and parsed["order"][1])
        page, index_units, nxt = _pq_walk(
            plan, lambda v: [m for m in members if _ddb_equals(m.get(idx_pk), v)], idx_sk, _order_key,
            limit, state, descending, size_units, False)
        if nxt is not None:
            next_token = _pq_token(table, {"i": index_name, **nxt})
    else:
        # Rows walked = rows matching the key conditions (filters apply later).
        key_conds = [(a, o, v) for a, o, v in conditions if a in key_names]
        walked = [it for it in members
                  if all(_eval_partiql_pred(_index_view(it), a, o, v) for a, o, v in key_conds)]
        offset = int(state.get("o", 0))
        page = walked[offset:]
        if limit is not None and limit < len(page):
            page = page[:limit]
            next_token = _pq_token(table, {"i": index_name, "o": offset + len(page)})

    where_fn = parsed.get("where_fn")
    kept = [it for it in page if (where_fn is None or where_fn(_index_view(it)))]

    items = []
    for it in kept:
        if projections:
            src = it if reach_back else _index_view(it)
            row = {}
            for attr in projections:
                if attr in src:
                    row[attr] = src[attr]
                elif ("." in attr or "[" in attr):
                    try:
                        parts = _partiql_parse_path(attr)
                    except ValueError:
                        continue
                    leaf = _partiql_get_path(src, parts)
                    if leaf is not None:
                        key = _pq_result_name(parts, attr)
                        row[key] = leaf
            items.append(row)
        else:
            items.append(_index_view(it))

    if refused_branch is not None and not next_token:
        next_token = _pq_token(table, {"i": index_name, "r": 1})
    payload = {"Items": items}
    if next_token:
        payload["NextToken"] = next_token
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if rc != "NONE":
        table_units = rate * len(page) if reach_back else 0.0
        index_units = rate if index_units is None else index_units
        total = index_units + table_units
        cap = {"TableName": table.get("TableName"), "CapacityUnits": total}
        if rc == "INDEXES":
            cap["Table"] = {"CapacityUnits": table_units}
            arm = {"GlobalSecondaryIndexes" if is_gsi else "LocalSecondaryIndexes": {index_name: {"CapacityUnits": index_units}}}
            cap.update(arm)
        payload["ConsumedCapacity"] = cap
    return 200, {"Content-Type": "application/x-amz-json-1.0"}, json.dumps(payload, ensure_ascii=False).encode("utf-8")


def _partiql_select(table, parsed):
    all_items = []
    for pk in sorted(table["items"].keys()):
        for sk in sorted(table["items"][pk].keys()):
            all_items.append(table["items"][pk][sk])

    if parsed.get("where_fn"):
        filtered = [it for it in all_items if parsed["where_fn"](it)]
    else:
        filtered = all_items
    if parsed.get("order"):
        parts, descending = parsed["order"]
        filtered.sort(key=lambda it: _ddb_comparable(_partiql_get_path(it, parts))[1] if _partiql_get_path(it, parts) else "",
                      reverse=descending)

    projections = parsed.get("projections")
    if projections:
        projected = []
        for it in filtered:
            proj = {}
            for attr in projections:
                if attr in it:
                    proj[attr] = it[attr]
                elif "." in attr or "[" in attr:
                    # Document path: the result column is named by the final
                    # path segment (SELECT mymap.nested -> {nested: ...}).
                    try:
                        parts = _partiql_parse_path(attr)
                    except ValueError:
                        continue
                    leaf = _partiql_get_path(it, parts)
                    if leaf is not None:
                        key = _pq_result_name(parts, attr)
                        proj[key] = leaf
            projected.append(proj)
        filtered = projected

    return json_response({"Items": filtered})


_PQ_RANGE_OPS = ("<", "<=", ">", ">=")
_PQ_OVERLAPPING = "Overlapping conditions with range keys are not supported in where clause"


def _pq_key_type(table, name):
    for definition in table.get("AttributeDefinitions") or []:
        if definition.get("AttributeName") == name:
            return definition.get("AttributeType")
    return None


def _pq_key_dnf(node, keys, cap=512):
    """The WHERE clause as OR-branches of key atoms (attr, op, value). A non-key or negated term reads as
    true, so it adds nothing; a negated key term adds the marker ("~", attr). None when it grows too wide."""
    kind = node[0]

    def attr(n):
        return n[1][0] if n[0] == "path" and len(n[1]) == 1 and n[1][0] in keys else None

    if kind == "and":
        left, right = _pq_key_dnf(node[1], keys, cap), _pq_key_dnf(node[2], keys, cap)
        if left is None or right is None or len(left) * len(right) > cap:
            return None
        return [a + b for a in left for b in right]
    if kind == "or":
        left, right = _pq_key_dnf(node[1], keys, cap), _pq_key_dnf(node[2], keys, cap)
        if left is None or right is None:
            return None
        if [] in left or [] in right:
            return [[]]
        return left + right if len(left) + len(right) <= cap else None
    if kind == "not" or (kind == "cmp" and node[1] == "<>"):
        names = set()
        stack = [node]
        while stack:
            n = stack.pop()
            if isinstance(n, tuple) and n and n[0] == "path" and len(n[1]) == 1 and n[1][0] in keys:
                names.add(n[1][0])
            elif isinstance(n, (tuple, list)):
                stack.extend(c for c in n if isinstance(c, (tuple, list)))
        return [[(a, "~", None) for a in sorted(names)]]
    flip = {"<": ">", ">": "<", "<=": ">=", ">=": "<=", "=": "="}
    if kind == "cmp" and node[1] in flip:
        if attr(node[2]) and node[3][0] == "lit":
            return [[(attr(node[2]), node[1], node[3][1])]]
        if attr(node[3]) and node[2][0] == "lit":
            return [[(attr(node[3]), flip[node[1]], node[2][1])]]
    if kind == "between" and attr(node[1]) and node[2][0] == node[3][0] == "lit":
        return [[(attr(node[1]), ">=", node[2][1]), (attr(node[1]), "<=", node[3][1])]]
    if kind == "in" and attr(node[1]) and node[2][0] == "options" and all(o[0] == "lit" for o in node[2][1]):
        return [[(attr(node[1]), "=", o[1])] for o in node[2][1]] or [[]]
    if kind == "call" and node[1] == "begins_with" and len(node[2]) == 2 and attr(node[2][0]) \
            and node[2][1][0] == "lit":
        return [[(attr(node[2][0]), "begins_with", node[2][1][1])]]
    return [[]]


def _pq_or_conjunct_errors(table, where):
    """An OR inside the top-level AND: a negated sort-key term there stays in the filter, which may
    not name a key; a lone OR mixing a sort-key branch with a non-key branch overlaps."""
    sk = table.get("sk_name")
    if not sk or where is None or where[0] != "and":
        return None
    conjuncts, stack = [], [where]
    while stack:
        node = stack.pop()
        if node[0] == "and":
            stack.extend((node[2], node[1]))
        else:
            conjuncts.append(node)
    ors = [c for c in conjuncts if c[0] == "or"]
    keys = {table.get("pk_name"), sk}
    raws = [_pq_key_dnf_raw(group, keys) or [] for group in ors]
    if any((sk, "~", None) in b for raw in raws for b in raw):
        return f"Filter Expression can only contain non-primary key attributes: Primary key attribute: {sk}"
    if len(raws) == 1:
        positive = [any(a == sk and op != "~" for a, op, _ in b) for b in raws[0]]
        if any(positive) and [] in raws[0]:
            return _PQ_OVERLAPPING
    return None


def _pq_or_pairs_scan(table, where):
    """Two or more ANDed ORs, each offering a different sort key value or a filter, read the whole
    table (AWS capture via paritysuite, 2026-11-30)."""
    sk = table.get("sk_name")
    if not sk or where[0] != "and":
        return False
    ors = [c for c in _pq_and_conjuncts(where) if c[0] == "or"]
    if len(ors) < 2:
        return False
    keys = {table.get("pk_name"), sk}
    offered = []
    for group in ors:
        raw = _pq_key_dnf_raw(group, keys) or []
        values = [v for b in raw for a, op, v in b if a == sk and op == "="]
        if not values or [] not in raw:
            return False
        offered.append(values)
    return not any(_ddb_equals(v, w) for i, a in enumerate(offered) for b in offered[i + 1:]
                   for v in a for w in b)


def _pq_key_dnf_raw(node, keys):
    """The branches of a single OR, without folding a branch that reads as true into the rest."""
    if node[0] != "or":
        return _pq_key_dnf(node, keys)
    left, right = _pq_key_dnf_raw(node[1], keys), _pq_key_dnf_raw(node[2], keys)
    return None if left is None or right is None else left + right


def _pq_read_plan(table, parsed):
    """How a base-table SELECT reads: a list of (pk value, segment) key reads in read order, or None
    for a scan, or an error message. A segment is ("point", value) or ("range", lo, lo_inc, hi, hi_inc, prefix)."""
    where = parsed.get("where")
    pk, sk = table.get("pk_name"), table.get("sk_name")
    err = _pq_or_conjunct_errors(table, where)
    if err:
        return None, err
    if where is None or _pq_or_pairs_scan(table, where):
        return None, None
    branches = _pq_key_dnf(where, {pk, sk} - {None})
    if branches is None:
        return None, None
    pk_type = _pq_key_type(table, pk)
    reads = []  # (pk value, segment, negated)
    for branch in branches:
        pk_atoms = [(op, v) for a, op, v in branch if a == pk]
        if not pk_atoms or any(op != "=" for op, _ in pk_atoms):
            return None, None
        values = [v for _, v in pk_atoms]
        sk_atoms = [(op, v) for a, op, v in branch if a == sk and op != "~"]
        ranged = any(op in _PQ_RANGE_OPS or op == "begins_with" for op, _ in sk_atoms)
        vtype = next(iter(values[0])) if isinstance(values[0], dict) and values[0] else None
        if vtype not in ("S", "N", "B"):
            if ranged:
                return None, None
            return None, f"Key value must be of type S, N, or B. Key name: {pk}, Key type: {vtype}"
        if vtype != pk_type:
            if ranged:
                return None, None
            return None, f"Key attribute's data type should match its data type in table's schema: Key {pk}"
        if any(not _ddb_equals(values[0], v) for v in values[1:]):
            continue
        negated = any(a == sk and op == "~" for a, op, _ in branch)
        points = [v for op, v in sk_atoms if op == "="]
        lo = hi = prefix = None
        lo_inc = hi_inc = True
        for op, v in sk_atoms:
            if op in (">", ">="):
                if lo is None or _compare_ddb(v, ">", lo) or (_ddb_equals(v, lo) and op == ">"):
                    lo, lo_inc = v, op == ">="
            elif op in ("<", "<="):
                if hi is None or _compare_ddb(v, "<", hi) or (_ddb_equals(v, hi) and op == "<"):
                    hi, hi_inc = v, op == "<="
            elif op == "begins_with":
                prefix = v
        if points:
            point = points[0]
            if any(not _ddb_equals(point, p) for p in points[1:]):
                continue
            if not _pq_in_segment(point, ("range", lo, lo_inc, hi, hi_inc, prefix)):
                continue
            reads.append((values[0], ("point", point), negated))
        else:
            reads.append((values[0], ("range", lo, lo_inc, hi, hi_inc, prefix), negated))
    # Order: by partition, then by the segment's first sort key.
    partitions = []
    for value, _seg, _neg in reads:
        if not any(_ddb_equals(value, p) for p in partitions):
            partitions.append(value)
    order = parsed.get("order")
    descending = bool(order and order[1])
    if order and len(partitions) > 1 and order[0] != [pk]:
        return None, ("Must have hash key in ORDER BY clause when more than one hash key condition "
                      "specified in WHERE clause.")
    plan = []
    for value in sorted(partitions, key=_ddb_comparable):
        segs = [(seg, neg) for v, seg, neg in reads if _ddb_equals(v, value)]
        unique = []
        for seg, neg in segs:
            if not any(seg[0] == "point" == u[0][0] and _ddb_equals(seg[1], u[0][1]) for u in unique):
                unique.append((seg, neg))
        for i, (a, a_neg) in enumerate(unique):
            for b, b_neg in unique[i + 1:]:
                if not (a_neg or b_neg) and _pq_segments_meet(a, b):
                    return None, _PQ_OVERLAPPING
        if any(seg[0] == "range" and seg[1:] == (None, True, None, True, None) for seg, _ in unique) \
                or any(_pq_segments_meet(a, b) for i, (a, _) in enumerate(unique) for b, _ in unique[i + 1:]):
            unique = [(("range", None, True, None, True, None), False)]
        unique.sort(key=lambda s: _ddb_comparable(_pq_segment_start(s[0])) if _pq_segment_start(s[0]) else ("",))
        if descending:
            unique.reverse()
        plan.extend((value, seg) for seg, _ in unique)
    return plan, None


def _pq_segment_start(seg):
    return seg[1] if seg[0] == "point" else (seg[1] if seg[1] is not None else seg[5])


def _pq_in_segment(value, seg):
    if seg[0] == "point":
        return _ddb_equals(value, seg[1])
    _, lo, lo_inc, hi, hi_inc, prefix = seg
    if lo is not None and not _compare_ddb(value, ">=" if lo_inc else ">", lo):
        return False
    if hi is not None and not _compare_ddb(value, "<=" if hi_inc else "<", hi):
        return False
    if prefix is not None:
        return _pq_truthy(_pq_call("begins_with", [value, prefix], None))
    return True


def _pq_segments_meet(a, b):
    if a[0] == "point":
        return _pq_in_segment(a[1], b)
    if b[0] == "point":
        return _pq_in_segment(b[1], a)
    def bounded(seg):
        _, lo, lo_inc, hi, hi_inc, prefix = seg
        if isinstance(prefix, dict) and "S" in prefix:
            if lo is None or _compare_ddb(prefix, ">", lo):
                lo, lo_inc = prefix, True
            ceiling = {"S": prefix["S"] + "\U0010ffff"}
            if hi is None or _compare_ddb(ceiling, "<", hi):
                hi, hi_inc = ceiling, True
        return lo, lo_inc, hi, hi_inc

    alo, alo_inc, ahi, ahi_inc = bounded(a)
    blo, blo_inc, bhi, bhi_inc = bounded(b)
    def below(hi, hi_inc, lo, lo_inc):
        if hi is None or lo is None:
            return False
        return _compare_ddb(hi, "<", lo) or (_ddb_equals(hi, lo) and not (hi_inc and lo_inc))
    return not below(ahi, ahi_inc, blo, blo_inc) and not below(bhi, bhi_inc, alo, alo_inc)


def _pq_limit(data):
    limit = data.get("Limit")
    if limit is None:
        return None
    if isinstance(limit, bool) or not isinstance(limit, (int, float)):
        return None
    return None if limit >= 2 ** 31 else int(limit)


def _pq_token(table, payload):
    return base64.b64encode(json.dumps({"t": table.get("TableName"), **payload}).encode()).decode("ascii")


def _pq_read_token(table, token):
    try:
        decoded = json.loads(base64.b64decode(token).decode("utf-8"))
        if decoded.get("t") != table.get("TableName") or "i" in decoded:
            raise ValueError
        return decoded
    except Exception:
        return None


def _pq_walk(plan, partition_rows, sk, order_key, limit, state, descending, size_units, unique):
    """Read the plan's segments in order from state {"s": segment, "n": rows already read in it}.
    Each segment is charged on the page that reaches it. With a unique sort key, a page that ends
    on a segment's closed bound moves on to the next segment, so the last one mints no token."""
    index, skip = int(state.get("s", 0)), int(state.get("n", 0))
    read, units, next_state = [], 0.0, None
    while index < len(plan):
        value, seg = plan[index]
        rows = [r for r in partition_rows(value) if sk is None or (sk in r and _pq_in_segment(r[sk], seg))]
        rows.sort(key=order_key or (lambda r: _ddb_comparable(r.get(sk)) if sk else 0))
        if descending:
            rows.reverse()
        rows = rows[skip:]
        room = None if limit is None else limit - len(read)
        taken = rows if room is None else rows[:room]
        read.extend(taken)
        if taken or not skip:
            units += size_units(taken)
        if room is not None and len(taken) >= room:
            last = taken[-1].get(sk) if taken and sk else None
            if seg[0] == "point":
                bound, inclusive = seg[1], True
            else:
                bound, inclusive = (seg[1], seg[2]) if descending else (seg[3], seg[4])
            closed = unique and last is not None and bound is not None and inclusive and _ddb_equals(last, bound)
            if closed or (unique and seg[0] == "point"):
                if index + 1 < len(plan):
                    next_state = {"s": index + 1}
            else:
                next_state = {"s": index, "n": skip + len(taken)}
            break
        index, skip = index + 1, 0
    return read, units, next_state


def _partiql_select_paged(table, parsed, data):
    """ExecuteStatement's base-table SELECT: key reads in order, each branch charged on the page that
    reaches it, Limit counting the items read and a page ending on a closed bound ending the read."""
    plan, err = _pq_read_plan(table, parsed)
    if err:
        return error_response_json("ValidationException", err, 400)
    consistent = bool(data.get("ConsistentRead"))
    rate = 1.0 if consistent else 0.5
    limit = _pq_limit(data)
    state = {}
    if data.get("NextToken"):
        state = _pq_read_token(table, data["NextToken"])
        if state is None:
            return error_response_json("ValidationException", "The provided NextToken is invalid", 400)
    pk, sk = table.get("pk_name"), table.get("sk_name")
    where_fn = parsed.get("where_fn")
    read, units, next_state = [], 0.0, None

    def size_units(rows):
        return rate * max(1, -(-sum(_item_size_bytes(r) for r in rows) // 4096))

    if plan is None:
        rows = [table["items"][p][s] for p in sorted(table["items"]) for s in sorted(table["items"][p])]
        start = int(state.get("o", 0))
        page = rows[start:] if limit is None else rows[start:start + limit]
        read = page
        if limit is not None and len(page) == limit:
            next_state = {"o": start + len(page)}
        units = rate * max(1 if state else 4, -(-sum(_item_size_bytes(r) for r in page) // 4096))
    else:
        descending = bool(parsed.get("order") and parsed["order"][1])
        partitions = lambda value: (table["items"].get(_extract_key_val(value)) or {}).values()  # noqa: E731
        read, units, next_state = _pq_walk(plan, partitions, sk, None, limit, state, descending, size_units, True)

    items = [r for r in read if where_fn is None or where_fn(r)]
    if plan is None and parsed.get("order"):
        parts, desc = parsed["order"]
        items.sort(key=lambda it: _ddb_comparable(_partiql_get_path(it, parts)) if _partiql_get_path(it, parts) else ("",),
                   reverse=desc)
    projections = parsed.get("projections")
    if projections:
        projected = []
        for it in items:
            row = {}
            for attr in projections:
                if attr in it:
                    row[attr] = it[attr]
                elif "." in attr or "[" in attr:
                    try:
                        parts = _partiql_parse_path(attr)
                    except ValueError:
                        continue
                    leaf = _partiql_get_path(it, parts)
                    if leaf is not None:
                        row[_pq_result_name(parts, attr)] = leaf
            projected.append(row)
        items = projected
    payload = {"Items": items}
    if next_state is not None:
        payload["NextToken"] = _pq_token(table, next_state)
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if rc in ("TOTAL", "INDEXES"):
        cap = {"TableName": table.get("TableName"), "CapacityUnits": units}
        if rc == "INDEXES":
            cap["Table"] = {"CapacityUnits": units}
        payload["ConsumedCapacity"] = cap
    return json_response(payload)


def _partiql_insert(table, parsed):
    item = parsed.get("item", {})
    if isinstance(item, dict) and set(item) == {"M"}:
        item = item["M"]
    if not item:
        return error_response_json("ValidationException", "INSERT requires a value list", 400)
    pk_val = _extract_key_val(item.get(table["pk_name"]))
    sk_val = _extract_key_val(item.get(table["sk_name"])) if table["sk_name"] else "__no_sort__"
    if not pk_val:
        return error_response_json("ValidationException",
                                   "Missing partition key in INSERT", 400)
    # DynamoDB PartiQL INSERT on an existing primary key returns
    # DuplicateItemException (verified against AWS docs + botocore error list).
    if pk_val in table["items"] and sk_val in table["items"][pk_val]:
        return error_response_json("DuplicateItemException",
                                   "Duplicate primary key exists in table", 400)
    if _item_size_bytes(item) > _DDB_ITEM_MAX_BYTES:
        return error_response_json("ValidationException", _ITEM_SIZE_MSG, 400)
    _set_item(table, pk_val, sk_val, item)
    return json_response({"Items": []})


def _partiql_key_target(table, parsed):
    """(pk, sk, condition, error): the item every key attribute's equality names, and the WHERE as
    a condition on it (a failing condition is ConditionalCheckFailedException)."""
    pk_typed = sk_typed = None
    pk_attr, sk_attr = table.get("pk_name"), table.get("sk_name")
    for attr, op, val in parsed.get("conditions") or []:
        if attr == pk_attr and op == "=":
            pk_typed = val
        elif sk_attr and attr == sk_attr and op == "=":
            sk_typed = val
    if pk_typed is None or (sk_attr and sk_typed is None):
        return None, None, None, error_response_json(
            "ValidationException", "Where clause does not contain a mandatory equality on all key attributes", 400)
    where_fn = parsed.get("where_fn") or (lambda item: True)
    return _extract_key_val(pk_typed), (_extract_key_val(sk_typed) if sk_attr else "__no_sort__"), where_fn, None

def _partiql_parse_path(raw):
    """Parse a PartiQL document path: 'profile.sub' -> ["profile", "sub"],
    'tags[0]' -> ["tags", 0]. Attribute names may be double-quoted."""
    import re as _re
    parts = []
    for seg in raw.split('.'):
        seg = seg.strip().strip('"')
        m = _re.match(r'^([^\[\]]+)((?:\[\d+\])*)$', seg)
        if not m:
            raise ValueError(f"Invalid document path: {raw}")
        parts.append(m.group(1))
        for idx in _re.findall(r'\[(\d+)\]', m.group(2)):
            parts.append(int(idx))
    return parts


def _partiql_get_path(item, parts):
    if item is None:
        return None
    node = item.get(parts[0])
    for part in parts[1:]:
        if node is None:
            return None
        if isinstance(part, str):
            node = node.get("M", {}).get(part) if isinstance(node, dict) else None
        else:
            lst = node.get("L") if isinstance(node, dict) else None
            node = lst[part] if lst is not None and part < len(lst) else None
    return node


def _partiql_walk_parent(item, parts):
    """The AV container holding the leaf of `parts`, or None if the path's
    ancestors don't exist / have the wrong shape."""
    node = None
    for i, part in enumerate(parts[:-1]):
        if i == 0:
            node = item.get(part)
        elif isinstance(part, str):
            node = node["M"].get(part) if (isinstance(node, dict) and "M" in node) else None
        else:
            lst = node.get("L") if isinstance(node, dict) else None
            node = lst[part] if lst is not None and part < len(lst) else None
        if node is None:
            return None
    return node


_PARTIQL_BAD_PATH = "The document path provided in the update expression is invalid for update"


def _partiql_set_path(item, parts, val):
    """Apply a SET along a document path. Returns an error message or None.
    A list index at or past the end appends (AWS clamps); a missing ancestor
    (including SET tags[0] on an absent attribute) is rejected, not created."""
    if len(parts) == 1:
        item[parts[0]] = val
        return None
    parent = _partiql_walk_parent(item, parts)
    if parent is None:
        return _PARTIQL_BAD_PATH
    leaf = parts[-1]
    if isinstance(leaf, str):
        if not (isinstance(parent, dict) and "M" in parent):
            return _PARTIQL_BAD_PATH
        parent["M"][leaf] = val
    else:
        if not (isinstance(parent, dict) and "L" in parent):
            return _PARTIQL_BAD_PATH
        lst = parent["L"]
        if leaf < len(lst):
            lst[leaf] = val
        else:
            lst.append(val)
    return None


def _partiql_remove_path(item, parts):
    """Apply a REMOVE along a document path (missing paths are no-ops)."""
    if len(parts) == 1:
        item.pop(parts[0], None)
        return None
    parent = _partiql_walk_parent(item, parts)
    if parent is None:
        return None
    leaf = parts[-1]
    if isinstance(leaf, str):
        if isinstance(parent, dict) and "M" in parent:
            parent["M"].pop(leaf, None)
    else:
        if isinstance(parent, dict) and "L" in parent and leaf < len(parent["L"]):
            del parent["L"][leaf]
    return None


def _partiql_modified_items(item_before, item_after, paths, want_old):
    """RETURNING MODIFIED OLD/NEW * per real DynamoDB: only the changed leaf
    comes back — nested map paths as a one-leaf fragment, list indices packed
    densely in ascending index order (measured by paritysuite). Reading the
    post-image at the written path naturally yields the shifted element after
    a list REMOVE and nothing for a clamped out-of-range append."""
    frag = {}
    list_packs = {}
    for parts in paths:
        top = parts[0]
        old_leaf = _partiql_get_path(item_before, parts)
        new_leaf = _partiql_get_path(item_after, parts)
        if old_leaf == new_leaf:
            continue
        leaf = old_leaf if want_old else new_leaf
        if leaf is None:
            continue
        if len(parts) == 1:
            frag[top] = leaf
        elif len(parts) == 2 and isinstance(parts[1], int):
            list_packs.setdefault(top, []).append((parts[1], leaf))
        elif all(isinstance(part, str) for part in parts):
            node = frag.setdefault(top, {"M": {}})
            if not (isinstance(node, dict) and set(node.keys()) == {"M"}):
                continue
            cur = node
            for part in parts[1:-1]:
                cur = cur["M"].setdefault(part, {"M": {}})
            cur["M"][parts[-1]] = leaf
        else:
            src = item_before if want_old else item_after
            v = (src or {}).get(top)
            if v is not None:
                frag[top] = v
    for top, pairs in list_packs.items():
        pairs.sort(key=lambda x: x[0])
        frag[top] = {"L": [leaf for _, leaf in pairs]}
    return [frag] if frag else []


def _pq_set_function(name, current, members):
    """set_add / set_delete on the set an attribute holds; None removes the attribute."""
    if not isinstance(members, dict) or next(iter(members), None) not in _PQ_SET_TYPES:
        raise ValueError("An operand in the update expression has an incorrect data type")
    mtype = next(iter(members))
    if current is not None and next(iter(current)) != mtype:
        raise ValueError("An operand in the update expression has an incorrect data type")
    have = list(current[mtype]) if current else []
    if name == "set_add":
        return {mtype: have + [m for m in members[mtype] if m not in have]}
    if current is None:
        return None
    kept = [m for m in have if m not in members[mtype]]
    return {mtype: kept} if kept else None


def _partiql_update(table, parsed, data=None):
    returning = parsed.get("returning")
    if returning:
        valid_returning = {"ALL OLD *", "ALL NEW *", "MODIFIED OLD *", "MODIFIED NEW *"}
        if returning.upper().strip() not in valid_returning:
            return error_response_json("ValidationException",
                f"Invalid returning clause: RETURNING {returning} is not supported", 400)
    pk_key, sk_key, condition, err = _partiql_key_target(table, parsed)
    if err:
        return err
    item = table["items"].get(pk_key, {}).get(sk_key)
    # UPDATE on a missing key → ConditionalCheckFailedException (not upsert).
    if item is None:
        return _conditional_check_failed({}, None)
    try:
        holds = condition(item)
    except ValueError as exc:
        return error_response_json("ValidationException", str(exc), 400)
    if not holds:
        return _conditional_check_failed(data or {}, item)
    item_before = copy.deepcopy(item)
    work = copy.deepcopy(item)
    applied_paths = []
    try:
        for parts, value in parsed.get("assignments") or []:
            if value[0] == "setfn":
                result = _pq_set_function(value[1], _partiql_get_path(work, parts), value[2])
                if result is None:
                    _partiql_remove_path(work, parts)
                    applied_paths.append(parts)
                    continue
            else:
                result = _pq_eval(value, work)
            if result is None:
                return error_response_json("ValidationException", _PARTIQL_BAD_PATH, 400)
            err_msg = _partiql_set_path(work, parts, _copy_attribute_value(result))
            if err_msg:
                return error_response_json("ValidationException", err_msg, 400)
            applied_paths.append(parts)
    except ValueError as exc:
        return error_response_json("ValidationException", str(exc), 400)
    for parts in parsed.get("removes") or []:
        _partiql_remove_path(work, parts)
        applied_paths.append(parts)
    if _item_size_bytes(work) > _DDB_ITEM_MAX_BYTES:
        return error_response_json("ValidationException", _UPDATE_SIZE_MSG, 400)
    _set_item(table, pk_key, sk_key, work)
    item_after = work
    if returning:
        r = returning.upper().strip()
        if r in ("MODIFIED OLD *", "MODIFIED NEW *"):
            items_list = _partiql_modified_items(item_before, item_after, applied_paths,
                                                 want_old=(r == "MODIFIED OLD *"))
        elif r == "ALL OLD *":
            items_list = [item_before] if item_before else []
        else:
            items_list = [copy.deepcopy(item_after)]
        return json_response({"Items": items_list})
    return json_response({"Items": []})

def _partiql_delete(table, parsed, data=None):
    returning = parsed.get("returning")

    # Validate RETURNING clause — DELETE only supports ALL OLD *
    if returning:
        r = returning.upper().strip()
        if r not in ("ALL OLD *",):
            return error_response_json("ValidationException",
                f"Invalid returning clause: RETURNING {returning.strip()}. Only RETURNING ALL OLD * is allowed in DELETE statements.", 400)

    pk_key, sk_key, non_key_fn, err = _partiql_key_target(table, parsed)
    if err:
        return err

    item = table["items"].get(pk_key, {}).get(sk_key)

    # If item doesn't exist and there are non-key predicates, that's a silent no-op.
    # If item doesn't exist and there are NO non-key predicates, also a silent no-op.
    if item is None:
        if returning and returning.upper().strip() == "ALL OLD *":
            return json_response({"Items": []})
        return json_response({"Items": []})

    try:
        holds = non_key_fn(item)
    except ValueError as exc:
        return error_response_json("ValidationException", str(exc), 400)
    if not holds:
        return _conditional_check_failed(data or {}, item)

    item_before = copy.deepcopy(item) if returning else None
    _remove_item(table, pk_key, sk_key)

    if returning and returning.upper().strip() == "ALL OLD *":
        return json_response({"Items": [item_before] if item_before else []})
    return json_response({"Items": []})


def _pq_select_key_error(table, parsed) -> bool:
    """A batch or transaction SELECT reads one item: equality on every key attribute, no functions."""
    if parsed.get("index"):
        return True
    eq_attrs = {attr for attr, op, _ in parsed.get("conditions") or [] if op == "="}
    need = {table.get("pk_name")} | ({table.get("sk_name")} if table.get("sk_name") else set())
    return not need.issubset(eq_attrs) or _pq_has_call(parsed.get("where"))


def _pq_multi_attribute_index_error(table, index_name):
    for idx in (table.get("GlobalSecondaryIndexes") or []) + (table.get("LocalSecondaryIndexes") or []):
        if idx.get("IndexName") == index_name:
            kinds = [k.get("KeyType") for k in idx.get("KeySchema") or []]
            if kinds.count("HASH") > 1 or kinds.count("RANGE") > 1:
                return ("PartiQL statements cannot be executed on tables with multi-attribute HASH keys "
                        "or multi-attribute RANGE keys.")
    return None


# ---------------------------------------------------------------------------
# PartiQL — BatchExecuteStatement
# ---------------------------------------------------------------------------

_DDB_BATCH_PARTIQL_MAX = 25


def _batch_execute_statement(data):
    statements = data.get("Statements")
    if not statements:
        return error_response_json("ValidationException",
            "1 validation error detected: Value '[]' at 'statements' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    if len(statements) > _DDB_BATCH_PARTIQL_MAX:
        return error_response_json("ValidationException",
            f"Member must have length less than or equal to {_DDB_BATCH_PARTIQL_MAX}", 400)
    for i, stmt in enumerate(statements):
        if err := _statement_length_error(stmt.get("Statement"), f"statements.{i + 1}.member.statement"):
            return err
    responses = []
    rc = data.get("ReturnConsumedCapacity", "NONE")
    per_table_units: dict[str, float] = {}
    for stmt in statements:
        raw_stmt = stmt.get("Statement", "")
        # Pre-check: RETURNING clause in batch is surfaced as per-statement error.
        import re as _re
        _ret_match = _re.search(r'\s+RETURNING\s+', raw_stmt, _re.IGNORECASE)
        if _ret_match:
            _ret_orig = raw_stmt[_ret_match.end():].strip().rstrip(';').strip()
            _ret_clause = _ret_orig.upper()
            _valid_ret = {"ALL OLD *", "ALL NEW *", "MODIFIED OLD *", "MODIFIED NEW *"}
            # For DELETE, only ALL OLD * is valid (verbatim AWS message,
            # measured by paritysuite).
            _is_delete = raw_stmt.strip().upper().startswith("DELETE")
            if _is_delete and _ret_clause not in ("ALL OLD *",):
                responses.append({"Error": {"Code": "ValidationError",
                    "Message": f"Invalid returning clause: RETURNING {_ret_orig}. Only RETURNING ALL OLD * is allowed in DELETE statements."}})
                continue
            if _ret_clause not in _valid_ret:
                responses.append({"Error": {"Code": "ValidationError",
                    "Message": f"Invalid RETURNING clause: {_ret_clause}"}})
                continue
        # Parse up front — parse failures and batch-only SELECT constraints are
        # per-member rejections that never reach a table (no TableName echoed,
        # no capacity charged).
        try:
            parsed = _parse_partiql(raw_stmt, stmt.get("Parameters", []))
        except ValueError as exc:
            responses.append({"Error": {"Code": "ValidationError", "Message": str(exc)}})
            continue
        if parsed["op"] == "SELECT":
            tbl = _tables.get(parsed["table"])
            refusal = _pq_multi_attribute_index_error(tbl, parsed.get("index")) if tbl else None
            if refusal or (tbl is not None and _pq_select_key_error(tbl, parsed)):
                responses.append({"Error": {"Code": "ValidationError", "Message": refusal or
                    "Select statements within BatchExecuteStatement must specify the primary key in the where clause."}})
                continue
        sub = {"Statement": raw_stmt, "Parameters": stmt.get("Parameters", [])}
        if stmt.get("ReturnValuesOnConditionCheckFailure"):
            sub["ReturnValuesOnConditionCheckFailure"] = stmt["ReturnValuesOnConditionCheckFailure"]
        status, _, body = _execute_statement(sub)
        try:
            payload = json.loads(body)
        except (TypeError, ValueError):
            payload = {}
        ran = False
        if status == 200:
            entry: dict = {"TableName": parsed["table"]}
            items = payload.get("Items")
            if items:
                entry["Item"] = items[0]
            responses.append(entry)
            ran = True
        else:
            err_code = payload.get("__type", "ValidationException")
            err_msg = payload.get("message", "")
            # Per-statement error code: AWS uses "ValidationError" for validation
            # errors, and the short name (sans Exception) for other errors.
            short = err_code.split("#")[-1]
            if short == "ValidationException":
                short = "ValidationError"
            elif short.endswith("Exception"):
                short = short[: -len("Exception")]
            err_entry: dict = {"Error": {"Code": short, "Message": err_msg}}
            if short == "ConditionalCheckFailed" and payload.get("Item"):
                err_entry["Error"]["Item"] = payload["Item"]
            # TableName is echoed only on a member that ran and failed during
            # execution — not on one rejected before it reached its table.
            if short in ("ConditionalCheckFailed", "DuplicateItem"):
                err_entry["TableName"] = parsed["table"]
                ran = True
            responses.append(err_entry)
        if ran:
            # Reads rate by the member's own ConsistentRead; writes cost 1 WCU.
            if parsed["op"] == "SELECT":
                units = 1.0 if stmt.get("ConsistentRead") else 0.5
            else:
                units = 1.0
            per_table_units[parsed["table"]] = per_table_units.get(parsed["table"], 0.0) + units
    result = {"Responses": responses}
    if rc != "NONE":
        result["ConsumedCapacity"] = [
            {"TableName": t, "CapacityUnits": u}
            for t, u in per_table_units.items()
        ]
    return json_response(result)


# ---------------------------------------------------------------------------
# PartiQL — ExecuteTransaction
# ---------------------------------------------------------------------------

_DDB_TXN_PARTIQL_MAX = 100


def _execute_transaction(data):
    statements = data.get("TransactStatements")
    if not statements:
        return error_response_json("ValidationException",
            "1 validation error detected: Value '[]' at 'transactStatements' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    if len(statements) > _DDB_TXN_PARTIQL_MAX:
        return error_response_json("ValidationException",
            f"Member must have length less than or equal to {_DDB_TXN_PARTIQL_MAX}", 400)

    for i, stmt in enumerate(statements):
        if err := _statement_length_error(stmt.get("Statement"), f"transactStatements.{i + 1}.member.statement"):
            return err
    # ClientRequestToken idempotency parity with TransactWriteItems.
    crt = data.get("ClientRequestToken")
    signature = None
    if crt:
        prior = _txn_token_lookup(crt)
        signature = _token_signature(data)
        if prior is not None:
            if prior.get("signature") == signature:
                replay = {k: v for k, v in prior.get("response", {}).items() if k != "ConsumedCapacity"}
                if data.get("ReturnConsumedCapacity", "NONE") != "NONE":
                    consumed = []
                    for tname, sizes in (prior.get("sizes") or {}).items():
                        read_units = sum(2.0 * max(1.0, float(-(-sz // 4096))) for sz in sizes)
                        entry = {"TableName": tname, "CapacityUnits": read_units, "ReadCapacityUnits": read_units}
                        if data.get("ReturnConsumedCapacity") == "INDEXES":
                            entry["Table"] = {"CapacityUnits": read_units, "ReadCapacityUnits": read_units}
                        consumed.append(entry)
                    if consumed:
                        replay["ConsumedCapacity"] = consumed
                return json_response(replay)
            return error_response_json("IdempotentParameterMismatchException",
                _TOKEN_MISMATCH_MSG, 400)

    # Parse every statement and detect duplicate-INSERT pre-emptively so the
    # whole transaction is rejected (matches AWS semantics — all-or-nothing).
    parsed_list = []
    for stmt_index, stmt in enumerate(statements):
        statement = stmt.get("Statement", "")
        parameters = stmt.get("Parameters", [])
        # RETURNING clause is not allowed in transaction statements.
        import re as _re2
        if _re2.search(r'\s+RETURNING\s+', statement, _re2.IGNORECASE):
            return error_response_json("ValidationException",
                f"Validation failed in TransactStatements[{stmt_index}]: RETURNING clause is not supported in ExecuteTransaction.", 400)
        prefix = f"Validation failed in TransactStatements[{stmt_index}]: "
        try:
            parsed = _parse_partiql(statement, parameters)
        except PartiqlError as e:
            return error_response_json("ValidationException", (prefix if e.statement_level else "") + str(e), 400)
        except ValueError as e:
            return error_response_json("ValidationException", str(e), 400)
        if parsed.get("op") == "SELECT" and parsed.get("index"):
            return error_response_json("ValidationException",
                f"{prefix}Reads on indices are not supported within transactions.", 400)
        table = _tables.get(parsed["table"])
        if not table:
            return error_response_json("ResourceNotFoundException",
                f"Requested resource not found: Table: {parsed['table']} not found", 400)
        if parsed["op"] == "SELECT" and _pq_select_key_error(table, parsed):
            return error_response_json("ValidationException",
                f"{prefix}Select statements within ExecuteTransaction must specify the primary key in the where clause.", 400)
        if parsed["op"] == "EXISTS":
            inner = parsed["select"]
            key_only = all(op == "=" and attr in (table.get("pk_name"), table.get("sk_name"))
                           for attr, op, _ in inner.get("conditions") or [])
            if _pq_select_key_error(table, {**inner, "where": None}) or (key_only and not _pq_has_call(inner.get("where"))):
                return error_response_json("ValidationException",
                    f"{prefix}EXISTS() must contain a single item read with additional condition", 400)
        parsed_list.append((parsed, table))

    # Apply each statement; collect any failures to roll back. Take ONE
    # snapshot per table up front so rollback restores the pre-transaction
    # state, not the state mid-transaction.
    snapshots: dict[str, dict] = {}
    for parsed, table in parsed_list:
        tname = table["TableName"]
        if tname not in snapshots:
            snapshots[tname] = copy.deepcopy(dict(table["items"]))
    rc = data.get("ReturnConsumedCapacity", "NONE")
    responses = []
    failure = None
    for idx, (parsed, table) in enumerate(parsed_list):
        if parsed["op"] == "EXISTS":
            inner = parsed["select"]
            pk_key, sk_key, condition, _err = _partiql_key_target(table, inner)
            found = table["items"].get(pk_key, {}).get(sk_key)
            if found is None or not condition(found):
                failure = (idx, "ConditionalCheckFailed", "The conditional request failed")
                break
            continue
        if parsed["op"] == "SELECT":
            status, _, body = _partiql_select(table, parsed)
        elif parsed["op"] == "INSERT":
            status, _, body = _partiql_insert(table, parsed)
        elif parsed["op"] == "UPDATE":
            status, _, body = _partiql_update(table, parsed)
        elif parsed["op"] == "DELETE":
            status, _, body = _partiql_delete(table, parsed)
        else:
            failure = (idx, "ValidationException", f"Unsupported op: {parsed['op']}")
            break
        if status != 200:
            try:
                err_body = json.loads(body)
            except (TypeError, ValueError):
                err_body = {}
            failure = (idx, err_body.get("__type", "ValidationException"), err_body.get("message", ""))
            break
        try:
            payload = json.loads(body)
        except (TypeError, ValueError):
            payload = {}
        entry = {}
        if "Items" in payload and payload["Items"]:
            entry["Item"] = payload["Items"][0]
        responses.append(entry)

    if failure is not None:
        # Roll back: restore each table's items from its snapshot.
        for tname, items in snapshots.items():
            tbl = _tables.get(tname)
            if tbl is not None:
                tbl["items"] = defaultdict(dict, items)
                _items_replaced(tbl)
        idx, code, msg = failure
        reasons = [{"Code": "None"} for _ in statements]
        code = code.split("#")[-1]
        reasons[idx] = {"Code": "ValidationError" if code == "ValidationException" else code, "Message": msg}
        # AWS returns TransactionCanceledException with per-statement reasons.
        body = json.dumps({
            "__type": "TransactionCanceledException",
            "message": f"Transaction cancelled, please refer cancellation reasons for specific reasons [{', '.join(r['Code'] for r in reasons)}]",
            "CancellationReasons": reasons,
        }).encode("utf-8")
        return 400, {"Content-Type": "application/x-amz-json-1.0", "x-amzn-errortype": "TransactionCanceledException"}, body

    reads = any(parsed["op"] == "SELECT" for parsed, _ in parsed_list)
    result = {"Responses": responses if reads else []}
    # Per-table item sizes: a transactional write costs 2 x ceil(size/1KB) WCU,
    # a same-token replay 2 x ceil(size/4KB) RCU (measured, paritysuite).
    txn_sizes: dict = {}
    for parsed, _ in parsed_list:
        tname = parsed["table"]
        tbl = _tables.get(tname)
        sz = 0
        if tbl is not None and parsed["op"] != "SELECT":
            try:
                pk_key, sk_key, _fn, _err = _partiql_key_target(tbl, parsed)
                if _err is None:
                    it = tbl["items"].get(pk_key, {}).get(sk_key)
                    sz = _item_size_bytes(it) if it else 0
            except Exception:
                sz = 0
        txn_sizes.setdefault(tname, []).append(sz)
    if rc != "NONE":
        consumed = []
        for tname, sizes in txn_sizes.items():
            write_units = sum(2.0 * _capacity_kb(sz) for sz in sizes)
            entry = {"TableName": tname, "CapacityUnits": write_units, "WriteCapacityUnits": write_units}
            if rc == "INDEXES":
                entry["Table"] = {"CapacityUnits": write_units, "WriteCapacityUnits": write_units}
            consumed.append(entry)
        result["ConsumedCapacity"] = consumed
    if crt:
        _txn_token_store(crt, {"signature": signature, "response": result, "sizes": txn_sizes})
    return json_response(result)


_PARAM_NUMBER_RE = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)(?:[eE]([+-]?\d+))?$")
_INT32_MIN, _INT32_MAX = -(2 ** 31), 2 ** 31 - 1


def _wrap_int32(n: int) -> int:
    return (n + 2 ** 31) % 2 ** 32 - 2 ** 31


def _partiql_number_param_error(text) -> str | None:
    """A number parameter is read as Java's BigDecimal reads a string: an exponent or scale outside
    a 32-bit integer cannot be converted, and the magnitude check wraps in 32-bit arithmetic."""
    unconvertible = "The parameter cannot be converted to a numeric value"
    if not isinstance(text, str) or text == "":
        return unconvertible
    match = _PARAM_NUMBER_RE.match(text)
    if not match:
        return f"{unconvertible}: {text}"
    exponent = int(match.group(2) or 0)
    mantissa = match.group(1)
    fraction = len(mantissa.split(".", 1)[1]) if "." in mantissa else 0
    scale = fraction - exponent
    if not _INT32_MIN <= exponent <= _INT32_MAX or not _INT32_MIN <= scale <= _INT32_MAX:
        return f"{unconvertible}: {text}"
    digits = mantissa.replace(".", "").lstrip("0")
    if not digits:
        return None
    wrapped = _wrap_int32(len(digits) - scale)
    if wrapped != len(digits) - scale:
        if wrapped - 1 < _DDB_NUM_NEG_MIN_EXP:
            return "Number underflow. Attempting to store a number with magnitude smaller than supported range"
        return "Number overflow. Attempting to store a number with magnitude larger than supported range"
    return None


def _partiql_parameter_error(value, level: int = 1) -> str | None:
    """The first problem in a parameter, in document order: too deep, or a number that cannot be read."""
    if level > _DDB_MAX_NESTING_DEPTH:
        return _NESTING_MSG
    if not isinstance(value, dict) or len(value) != 1:
        return None
    (vtype, vval), = value.items()
    if vtype == "N":
        return _partiql_number_param_error(vval)
    if vtype == "NS" and isinstance(vval, list):
        return next(filter(None, (_partiql_number_param_error(n) for n in vval)), None)
    children = vval.values() if vtype == "M" and isinstance(vval, dict) else (
        vval if vtype == "L" and isinstance(vval, list) else ())
    return next(filter(None, (_partiql_parameter_error(v, level + 1) for v in children)), None)


def _parse_partiql(statement, parameters):
    """Parse a PartiQL statement into the shape the executors run."""
    for parameter in parameters or []:
        err = _partiql_parameter_error(parameter)
        if err:
            raise ValueError(err)
    parsed = parse_partiql_statement(statement, parameters)
    for table in (parsed.get("table"), (parsed.get("select") or {}).get("table")):
        if isinstance(table, str) and not (3 <= len(table) <= 255 and _TABLE_NAME_RE.match(table)):
            raise ValueError("Table name should be within the length [3, 255] and only contain "
                             "'a-z', 'A-Z', '0-9', '-', '_', '.'.")
    where = parsed.get("where")
    parsed["where_fn"] = (lambda item, _w=where: _pq_truthy(_pq_eval(_w, item))) if where is not None else None
    parsed["conditions"] = _pq_conditions(where)
    if parsed.get("projections") is not None:
        parsed["projections"] = [_pq_path_text(parts) for parts in parsed["projections"]]
    if parsed["op"] == "EXISTS":
        inner = parsed["select"]
        inner["where_fn"] = ((lambda item, _w=inner["where"]: _pq_truthy(_pq_eval(_w, item)))
                             if inner.get("where") is not None else None)
        inner["conditions"] = _pq_conditions(inner.get("where"))
    return parsed


def _pq_result_name(parts, default):
    """The name a selected path comes back under: its last named step, with the indexes after it."""
    for i in range(len(parts) - 1, -1, -1):
        if isinstance(parts[i], str):
            return parts[i] + "".join(f"[{p}]" for p in parts[i + 1:])
    return default


def _pq_path_text(parts):
    return "".join(f"[{p}]" if isinstance(p, int) else (f".{p}" if i else p) for i, p in enumerate(parts))


def _pq_truthy(value):
    return isinstance(value, dict) and value.get("BOOL") is True


def _pq_bool(flag):
    return {"BOOL": bool(flag)}


_PQ_SET_TYPES = ("SS", "NS", "BS")


def _pq_eval(node, item):
    """A PartiQL expression's value on an item; a missing path is None."""
    kind = node[0]
    if kind == "lit":
        return node[1]
    if kind == "path":
        return _partiql_get_path(item, node[1])
    if kind == "missing":
        return None
    if kind == "and":
        return _pq_bool(_pq_truthy(_pq_eval(node[1], item)) and _pq_truthy(_pq_eval(node[2], item)))
    if kind == "or":
        return _pq_bool(_pq_truthy(_pq_eval(node[1], item)) or _pq_truthy(_pq_eval(node[2], item)))
    if kind == "not":
        return _pq_bool(not _pq_truthy(_pq_eval(node[1], item)))
    if kind == "cmp":
        return _pq_bool(_compare_ddb(_pq_eval(node[2], item), node[1], _pq_eval(node[3], item)))
    if kind == "between":
        value = _pq_eval(node[1], item)
        return _pq_bool(_compare_ddb(value, ">=", _pq_eval(node[2], item))
                        and _compare_ddb(value, "<=", _pq_eval(node[3], item)))
    if kind == "in":
        value = _pq_eval(node[1], item)
        options = node[2]
        candidates = ([_pq_eval(o, item) for o in options[1]] if options[0] == "options"
                      else (options[1] or {}).get("L") or [])
        return _pq_bool(value is not None and any(_ddb_equals(value, c) for c in candidates))
    if kind == "is":
        value, wanted, negated = _pq_eval(node[1], item), node[2], node[3]
        if wanted == "MISSING":
            result = value is None
        elif wanted == "NULL":
            result = value is None or value == {"NULL": True}
        elif value is None:
            result = False
        else:
            vtype = next(iter(value))
            result = vtype in _PQ_SET_TYPES if wanted == "BAG" else vtype == wanted
        return _pq_bool(result != negated)
    if kind == "call":
        return _pq_call(node[1], [_pq_eval(a, item) for a in node[2]], node[2])
    if kind == "arith":
        left, right = _pq_eval(node[2], item), _pq_eval(node[3], item)
        if not (left and right and "N" in left and "N" in right):
            raise ValueError("An operand in the update expression has an incorrect data type")
        total = (_DDB_NUM.add if node[1] == "+" else _DDB_NUM.subtract)(Decimal(left["N"]), Decimal(right["N"]))
        return {"N": _ddb_canonicalize_number(str(total)) or str(total)}
    if kind == "map":
        return {"M": {k: _pq_eval(v, item) for k, v in node[1]}}
    if kind == "list":
        return {"L": [_pq_eval(v, item) for v in node[1]]}
    if kind == "like":
        raise ValueError("Unsupported operation: Like")
    raise ValueError(f"Unsupported operation: {kind}")


def _pq_call(name, args, nodes):
    first = args[0] if args else None
    if name == "attribute_exists":
        return _pq_bool(first is not None)
    if name == "attribute_not_exists":
        return _pq_bool(first is None)
    second = args[1] if len(args) > 1 else None
    if name == "begins_with":
        if first is None or second is None:
            return _pq_bool(False)
        for t in ("S", "B"):
            if t in first and t in second:
                return _pq_bool(first[t].startswith(second[t]))
        return _pq_bool(False)
    if name == "contains":
        if first is None or second is None:
            return _pq_bool(False)
        if "S" in first and "S" in second:
            return _pq_bool(second["S"] in first["S"])
        vtype = next(iter(first))
        if vtype in _PQ_SET_TYPES:
            member = second.get(vtype[0])
            return _pq_bool(member is not None and member in first[vtype])
        if vtype == "L":
            return _pq_bool(any(_ddb_equals(v, second) for v in first["L"]))
        return _pq_bool(False)
    if name == "size":
        if first is None:
            return None
        vtype, value = next(iter(first.items()))
        if vtype == "S":
            return {"N": str(len(value))}
        if vtype == "B":
            return {"N": str(len(base64.b64decode(value)) if isinstance(value, str) else len(value))}
        if vtype in ("L", "M") or vtype in _PQ_SET_TYPES:
            return {"N": str(len(value))}
        return None
    if name == "attribute_type":
        return _pq_bool(first is not None and second is not None and second.get("S") == next(iter(first)))
    if name == "if_not_exists" and len(args) == 2:
        return first if first is not None else second
    raise ValueError(f"Unsupported operation: {name}")


def _pq_conditions(where):
    """Top-level AND conjuncts on a top-level attribute, as (attr, op, value) for key targeting."""
    if where is None:
        return []
    conjuncts, stack = [], [where]
    while stack:
        node = stack.pop()
        if node[0] == "and":
            stack.extend((node[2], node[1]))
        elif node[0] == "or":
            return []
        else:
            conjuncts.append(node)
    out = []

    def attr_of(node):
        return node[1][0] if node[0] == "path" and len(node[1]) == 1 else None

    flip = {"<": ">", ">": "<", "<=": ">=", ">=": "<=", "=": "=", "<>": "<>"}
    for node in conjuncts:
        negated = node[0] == "not"
        inner = node[1] if negated else node
        prefix = "NOT:" if negated else ""
        if inner[0] == "cmp":
            left, right = inner[2], inner[3]
            if attr_of(left) and right[0] == "lit":
                out.append((attr_of(left), prefix + inner[1], right[1]))
            elif attr_of(right) and left[0] == "lit":
                out.append((attr_of(right), prefix + flip[inner[1]], left[1]))
        elif inner[0] == "between" and not negated and attr_of(inner[1]) and inner[2][0] == inner[3][0] == "lit":
            out.append((attr_of(inner[1]), ">=", inner[2][1]))
            out.append((attr_of(inner[1]), "<=", inner[3][1]))
        elif inner[0] == "in" and not negated and attr_of(inner[1]):
            options = inner[2]
            if options[0] == "options" and all(o[0] == "lit" for o in options[1]):
                out.append((attr_of(inner[1]), "IN", [o[1] for o in options[1]]))
        elif inner[0] == "call" and inner[1] == "begins_with" and len(inner[2]) == 2 \
                and attr_of(inner[2][0]) and inner[2][1][0] == "lit":
            out.append((attr_of(inner[2][0]), "not_begins_with" if negated else "begins_with", inner[2][1][1]))
        elif inner[0] == "is" and not negated and inner[2] == "MISSING" and attr_of(inner[1]):
            out.append((attr_of(inner[1]), "is_not_missing" if inner[3] else "is_missing", None))
    return out


def _pq_has_call(where) -> bool:
    if where is None:
        return False
    if where[0] == "call":
        return True
    return any(isinstance(c, tuple) and c and isinstance(c[0], str) and _pq_has_call(c) for c in where[1:])


def _pq_overlap_error(table, where):
    """OR branches overlapping on the sort key: one branch bounds it, another filters a non-key attribute."""
    sk = table.get("sk_name")
    if not sk or where is None or where[0] != "or":
        return None
    branches, stack = [], [where]
    while stack:
        node = stack.pop()
        if node[0] == "or":
            stack.extend((node[2], node[1]))
        else:
            branches.append(_pq_conditions(node) if node[0] != "or" else [])
    keys = {table.get("pk_name"), sk}
    positive = [any(a == sk and not op.startswith("NOT:") and op not in ("<>", "not_begins_with")
                    for a, op, _ in b) for b in branches]
    filtered = [any(a not in keys for a, _, _ in b) for b in branches]
    for i, b in enumerate(branches):
        if positive[i] and any(filtered[j] and not positive[j] for j in range(len(branches)) if j != i):
            return "Overlapping conditions with range keys are not supported in where clause"
    return None


def _eval_partiql_pred(item, attr, op, val):
    """Evaluate one PartiQL predicate against an item. `op` may carry a
    "NOT:" prefix for a negated comparison."""
    if isinstance(op, str) and op.startswith("NOT:"):
        return not _eval_partiql_pred(item, attr, op[4:], val)
    item_val = item.get(attr)
    if op == "begins_with":
        if item_val is None or not isinstance(item_val, dict) or "S" not in item_val:
            return False
        prefix = val.get("S", "") if isinstance(val, dict) else str(val)
        return item_val["S"].startswith(prefix)
    if op == "not_begins_with":
        if item_val is not None and isinstance(item_val, dict) and "S" in item_val:
            prefix = val.get("S", "") if isinstance(val, dict) else str(val)
            return not item_val["S"].startswith(prefix)
        return True
    if op == "is_missing":
        return item_val is None
    if op == "is_not_missing":
        return item_val is not None
    if op == "IN":
        return item_val is not None and any(_ddb_equals(item_val, v) for v in val)
    return _compare_ddb(item_val, op, val)


# ---------------------------------------------------------------------------
# Batch operations
# ---------------------------------------------------------------------------

def _accumulate_write_capacity(cap, table, old_item, new_item):
    """Fold one write's table + per-index units into a batch accumulator."""
    old_size = _item_size_bytes(old_item) if old_item else 0
    new_size = _item_size_bytes(new_item) if new_item else 0
    cap["table"] += _capacity_kb(max(old_size, new_size))
    for kind, key in (("GlobalSecondaryIndexes", "gsi"), ("LocalSecondaryIndexes", "lsi")):
        for idx in table.get(kind, []) or []:
            u = _index_write_units(table, idx, old_item, new_item)
            if u:
                cap[key][idx["IndexName"]] = cap[key].get(idx["IndexName"], 0.0) + u
    for index_name, size in _vector_write_bytes(table, old_item, new_item).items():
        vector = cap.setdefault("vector", {})
        vector[index_name] = vector.get(index_name, 0.0) + size


def _batch_write_item(data):
    _batch_capacity: dict = {}
    request_items = data.get("RequestItems")
    if not request_items:
        return error_response_json("ValidationException",
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    err = _batch_members_error(data, request_items, write=True)
    if err:
        return err
    # Total request count cap (25 per BatchWriteItem call).
    total = sum(len(v) for v in request_items.values())
    if total > _DDB_BATCH_WRITE_MAX and all(len(v) <= _DDB_BATCH_WRITE_MAX for v in request_items.values()):
        return error_response_json("ValidationException", "Too many items requested for the BatchWriteItem call", 400)
    if total > _DDB_BATCH_WRITE_MAX:
        # AWS dumps the full RequestItems map in Java-toString shape:
        # `{<tableName>=[<WriteRequest>, ...]}`. Match the structural envelope.
        parts = [f"{tn}=[{', '.join(repr(r) for r in reqs)}]" for tn, reqs in request_items.items()]
        dump = "{" + ", ".join(parts) + "}"
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{dump}' at 'requestItems' failed to satisfy constraint: Map value must satisfy constraint: [Member must have length less than or equal to {_DDB_BATCH_WRITE_MAX}, Member must have length greater than or equal to 1]", 400)
    # Duplicate target key detection — AWS rejects two writes to the same key
    # in a single BatchWriteItem call.
    seen_keys = set()
    for table_name, requests in request_items.items():
        table = _tables.get(_normalize_table_name(table_name))
        if not table:
            return error_response_json(
                "ResourceNotFoundException",
                "Requested resource not found",
                400,
            )
        for req in requests:
            # Validate every member up front: AWS rejects the whole
            # BatchWriteItem call before applying anything, so a bad member
            # must not leave earlier members written.
            if "PutRequest" in req:
                item = req["PutRequest"].get("Item", {})
                err = (_values_error_response(item.values() if isinstance(item, dict) else (), envelope=False)
                       or _validate_item(item, table.get("pk_name"), table.get("sk_name")))
                if err:
                    return err
                _, _, key_err = _resolve_table_key_values(table, item, allow_extra=True)
                if key_err:
                    return key_err
                err = _validate_index_key_values(table, item)
                if err:
                    return err
                key_repr = (table_name,
                            _extract_key_val(item.get(table.get("pk_name") or "")),
                            _extract_key_val(item.get(table.get("sk_name") or "")) if table.get("sk_name") else None)
            elif "DeleteRequest" in req:
                key = req["DeleteRequest"].get("Key", {})
                err = _values_error_response(key.values() if isinstance(key, dict) else (), envelope=False)
                if err:
                    return err
                _, _, key_err = _resolve_table_key_values(table, key, allow_extra=False)
                if key_err:
                    return key_err
                key_repr = (table_name,
                            _extract_key_val(key.get(table.get("pk_name") or "")),
                            _extract_key_val(key.get(table.get("sk_name") or "")) if table.get("sk_name") else None)
            else:
                continue
            if key_repr in seen_keys:
                return error_response_json("ValidationException",
                    "Provided list of item keys contains duplicates", 400)
            seen_keys.add(key_repr)
    unprocessed = {}
    for table_name, requests in request_items.items():
        table = _tables.get(_normalize_table_name(table_name))
        if not table:
            return error_response_json(
                "ResourceNotFoundException",
                "Requested resource not found",
                400,
            )
        cap = _batch_capacity.setdefault(table_name, {"table": 0.0, "gsi": {}, "lsi": {}})
        for req in requests:
            if "PutRequest" in req:
                item = req["PutRequest"]["Item"]
                item_err = _validate_item(item, table.get("pk_name"), table.get("sk_name"))
                if item_err:
                    return item_err
                pk_val, sk_val, key_err = _resolve_table_key_values(table, item, allow_extra=True)
                if key_err:
                    return key_err
                old_item = table["items"].get(pk_val, {}).get(sk_val)
                _set_item(table, pk_val, sk_val, item)
                _emit_stream_event(_normalize_table_name(table_name), "MODIFY" if old_item else "INSERT", old_item, item)
                _accumulate_write_capacity(cap, table, old_item, item)
            elif "DeleteRequest" in req:
                key = req["DeleteRequest"]["Key"]
                pk_val, sk_val, key_err = _resolve_table_key_values(table, key, allow_extra=False)
                if key_err:
                    return key_err
                old_item = table["items"].get(pk_val, {}).get(sk_val)
                _remove_item(table, pk_val, sk_val)
                if old_item:
                    _emit_stream_event(_normalize_table_name(table_name), "REMOVE", old_item, None)
                _accumulate_write_capacity(cap, table, old_item, None)
    result = {"UnprocessedItems": unprocessed}
    if data.get("ReturnItemCollectionMetrics") == "SIZE":
        # One entry per item collection written in a table with a local secondary index (AWS capture).
        metrics = {}
        for table_name, requests in request_items.items():
            table = _tables.get(_normalize_table_name(table_name)) or {}
            if not table.get("LocalSecondaryIndexes"):
                continue
            pk_name, seen = table.get("pk_name"), []
            for req in requests:
                source = (req.get("PutRequest") or {}).get("Item") or (req.get("DeleteRequest") or {}).get("Key") or {}
                if pk_name in source and source[pk_name] not in seen:
                    seen.append(source[pk_name])
            metrics[table_name] = [{"ItemCollectionKey": {pk_name: v}, "SizeEstimateRangeGB": [0.0, 1.0]} for v in seen]
        result["ItemCollectionMetrics"] = metrics
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if rc != "NONE":
        consumed = []
        for t in request_items:
            cap = _batch_capacity.get(t)
            if cap is None:
                continue
            total = cap["table"] + sum(cap["gsi"].values()) + sum(cap["lsi"].values())
            entry = {"TableName": t, "CapacityUnits": total}
            if rc == "INDEXES":
                entry["Table"] = {"CapacityUnits": cap["table"]}
                if cap["gsi"]:
                    entry["GlobalSecondaryIndexes"] = {n: {"CapacityUnits": u} for n, u in cap["gsi"].items()}
                if cap["lsi"]:
                    entry["LocalSecondaryIndexes"] = {n: {"CapacityUnits": u} for n, u in cap["lsi"].items()}
                if cap.get("vector"):
                    entry["VectorIndexes"] = {n: {"VectorWriteRequestBytes": b} for n, b in cap["vector"].items()}
            consumed.append(entry)
        result["ConsumedCapacity"] = consumed
    return json_response(result)


def _batch_get_item(data):
    request_items = data.get("RequestItems")
    if not request_items:
        if get_region() in _OLDER_BATCH_GET_REGIONS:
            return error_response_json("ValidationException", "The requestItems parameter is required for BatchGetItem", 400)
        return error_response_json("ValidationException",
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    err = _batch_members_error(data, request_items, write=False)
    if err:
        return err
    # Per-table key cap (100 per BatchGetItem call, per-table path in the error).
    for _bg_table_name, _bg_cfg in request_items.items():
        _bg_keys = _bg_cfg.get("Keys", [])
        if len(_bg_keys) > _DDB_BATCH_GET_MAX:
            return error_response_json("ValidationException",
                f"1 validation error detected: Value at 'RequestItems.{_bg_table_name}.member.Keys' failed to satisfy constraint: Member must have length less than or equal to {_DDB_BATCH_GET_MAX}", 400)
    # Duplicates, unparsable projections and the total key count are judged without the tables.
    for cfg in request_items.values():
        keys = cfg.get("Keys") if isinstance(cfg, dict) else None
        seen = set()
        for key in keys if isinstance(keys, list) else []:
            sig = json.dumps(key, sort_keys=True)
            if sig in seen:
                return error_response_json("ValidationException", "Provided list of item keys contains duplicates", 400)
            seen.add(sig)
    for cfg in request_items.values():
        _pe = (cfg.get("ProjectionExpression") or "").strip() if isinstance(cfg, dict) else ""
        _pe_err = _validate_projection_expression_syntax(_pe) if _pe else None
        if _pe_err:
            return error_response_json("ValidationException", _pe_err, 400)
        err = _projection_overlap_response(cfg) if _pe else None
        if err:
            return err
    if sum(len(c.get("Keys") or []) for c in request_items.values() if isinstance(c, dict)) > _DDB_BATCH_GET_MAX:
        return error_response_json("ValidationException", "Too many items requested for the BatchGetItem call", 400)
    # Non-existent table check before processing (AWS validates upfront).
    for table_name in request_items:
        if _normalize_table_name(table_name) not in _tables:
            return error_response_json("ResourceNotFoundException",
                "Requested resource not found", 400)
    for cfg in request_items.values():
        for key in (cfg.get("Keys") or []) if isinstance(cfg, dict) else ():
            err = _values_error_response(key.values() if isinstance(key, dict) else (), envelope=False)
            if err:
                return err
    # Duplicate-key rejection.
    for table_name, cfg in request_items.items():
        table = _tables[_normalize_table_name(table_name)]
        seen = set()
        for key in cfg.get("Keys", []):
            key_repr = (
                _extract_key_val(key.get(table.get("pk_name") or "")),
                _extract_key_val(key.get(table.get("sk_name") or "")) if table.get("sk_name") else None,
            )
            if key_repr in seen:
                return error_response_json("ValidationException",
                    "Provided list of item keys contains duplicates", 400)
            seen.add(key_repr)
    # One bad entry rejects the whole batch, and expression and non-expression
    # projections cannot be mixed even across tables.
    configs = [c for c in request_items.values() if isinstance(c, dict)]
    if any(c.get("ProjectionExpression") for c in configs) and any(c.get("AttributesToGet") for c in configs):
        return error_response_json("ValidationException",
            "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}", 400)
    for config in configs:
        err = _projection_overlap_response(config)
        if err:
            return err
    responses = {}
    unprocessed = {}
    units = {}
    for table_name, config in request_items.items():
        table = _tables.get(_normalize_table_name(table_name))
        if not table:
            unprocessed[table_name] = config
            continue
        responses[table_name] = []
        proj = config.get("ProjectionExpression")
        atg = config.get("AttributesToGet")
        config_ean = config.get("ExpressionAttributeNames", {})
        for key in config.get("Keys", []):
            pk_val, sk_val, key_err = _resolve_table_key_values(table, key, allow_extra=False)
            if key_err:
                return key_err
            item = table["items"].get(pk_val, {}).get(sk_val)
            if item:
                if proj:
                    item = _project_item(item, proj, config_ean)
                elif atg:
                    item = {k: item[k] for k in atg if k in item}
                responses[table_name].append(item)
            units[table_name] = units.get(table_name, 0) + _read_blocks(_item_size_bytes(table["items"].get(pk_val, {}).get(sk_val) or {})) * (
                1.0 if config.get("ConsistentRead") else 0.5)
    result = {"Responses": responses, "UnprocessedKeys": unprocessed}
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if rc in ("TOTAL", "INDEXES"):
        result["ConsumedCapacity"] = [
            {"TableName": t, "CapacityUnits": u, **({"Table": {"CapacityUnits": u}} if rc == "INDEXES" else {})}
            for t, u in units.items()]
    return json_response(result)


# ---------------------------------------------------------------------------
# Transaction operations
# ---------------------------------------------------------------------------

def _transact_write_items(data):
    items_list = data.get("TransactItems", [])
    for _txn_item in items_list if isinstance(items_list, list) else []:
        for _txn_op in (_txn_item.values() if isinstance(_txn_item, dict) else []):
            if isinstance(_txn_op, dict) and "TableName" in _txn_op:
                _txn_op["TableName"] = _normalize_table_name(_txn_op["TableName"])
    if not items_list:
        return error_response_json("ValidationException",
            "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    if len(items_list) > _DDB_TXN_WRITE_MAX_ITEMS:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '[{', '.join(repr(i) for i in items_list)}]' at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to {_DDB_TXN_WRITE_MAX_ITEMS}", 400)
    err = _transact_write_members_error(data, items_list)
    if err:
        return err
    # Each action is read in request order, before any table is looked up.
    for _member in items_list:
        err = _transact_write_action_error(*_extract_transact_op(_member))
        if err:
            return err
    # 4MB total payload cap.
    try:
        if len(json.dumps(data).encode("utf-8")) > _DDB_TXN_MAX_BYTES:
            return error_response_json("ValidationException",
                "Transaction request exceeds the 4MB transaction size limit", 400)
    except (TypeError, ValueError):
        pass
    # ClientRequestToken idempotency. AWS keeps the token<->payload mapping
    # for 10 minutes; a second call with the same token but different payload
    # raises IdempotentParameterMismatchException.
    crt = data.get("ClientRequestToken")
    if crt:
        prior = _txn_token_lookup(crt)
        signature = _token_signature(data)
        if prior is not None:
            if prior.get("signature") == signature:
                # A same-token replay does not re-apply the writes; AWS reports
                # a transactional READ of the stored result, recomputed against
                # the item sizes (2 x ceil(size/4KB) per item) — measured
                # against real DynamoDB (eu-west-2) by paritysuite.
                replay = {k: v for k, v in prior.get("response", {}).items() if k != "ConsumedCapacity"}
                rc_replay = data.get("ReturnConsumedCapacity", "NONE")
                if rc_replay != "NONE":
                    consumed = []
                    for tname, sizes in (prior.get("sizes") or {}).items():
                        read_units = sum(2.0 * max(1.0, float(-(-sz // 4096))) for sz in sizes)
                        entry = {"TableName": tname, "CapacityUnits": read_units, "ReadCapacityUnits": read_units}
                        if rc_replay == "INDEXES":
                            entry["Table"] = {"CapacityUnits": read_units, "ReadCapacityUnits": read_units}
                        consumed.append(entry)
                    if consumed:
                        replay["ConsumedCapacity"] = consumed
                return json_response(replay)
            return error_response_json("IdempotentParameterMismatchException",
                _TOKEN_MISMATCH_MSG, 400)
    # Up-front input errors are a ValidationException; wrong-typed keys and update type errors cancel.
    seen_targets = set()
    for transact in items_list:
        op_type, op = _extract_transact_op(transact)
        if op is None:
            continue
        tn = op.get("TableName", "")
        tbl = _tables.get(tn)
        if not tbl:
            continue
        key_src = op.get("Item", {}) if op_type == "Put" else op.get("Key", {})
        # Empty-string/binary key value -> top-level ValidationException.
        for kn in (tbl.get("pk_name"), tbl.get("sk_name")):
            if kn and kn in key_src:
                err = _empty_key_value_error(kn, key_src[kn])
                if err:
                    return err
        # Non-key attribute value / item-size validation is also up-front.
        if op_type == "Put":
            item_err = _validate_item(key_src, tbl.get("pk_name"), tbl.get("sk_name"))
            if item_err:
                return item_err
            # Empty-string/binary secondary-index key -> top-level
            # ValidationException; wrong-typed index keys instead cancel in
            # Phase 1 (measured against real DynamoDB by paritysuite).
            msg = _index_key_empty_reason(tbl, key_src) or _vector_write_reason(tbl, key_src)
            if msg:
                return error_response_json("ValidationException", msg, 400)
        elif op_type == "Update" and op.get("UpdateExpression"):
            pk_val = _extract_key_val(key_src.get(tbl["pk_name"]))
            sk_val = _extract_key_val(key_src.get(tbl["sk_name"])) if tbl["sk_name"] else "__no_sort__"
            existing = tbl["items"].get(pk_val, {}).get(sk_val)
            probe = copy.deepcopy(existing) if existing else dict(key_src)
            try:
                probe, _ = _apply_update_expression(probe, op.get("UpdateExpression", ""),
                                                    op.get("ExpressionAttributeValues", {}),
                                                    op.get("ExpressionAttributeNames", {}), missing=existing is None)
            except ValueError as exc:
                if "Incorrect operand type for operator or function" in str(exc):
                    return error_response_json("ValidationException", str(exc), 400)
                probe = None  # type errors surface in Phase 1 as cancellations
            if probe is not None:
                msg = _index_key_empty_reason(tbl, probe, update_expr=True)
                if msg:
                    return error_response_json("ValidationException", msg, 400)
        target = (tn,
                  _extract_key_val(key_src.get(tbl.get("pk_name") or "")),
                  _extract_key_val(key_src.get(tbl.get("sk_name") or "")) if tbl.get("sk_name") else None)
        if target in seen_targets:
            return error_response_json("ValidationException",
                "Transaction request cannot include multiple operations on one item", 400)
        seen_targets.add(target)

    # Phase 1: wrong-typed keys and update-expression type errors surface as a
    # per-item ValidationError cancellation reason, not a top-level exception.
    # Update-expression errors (expr_reasons) wait for the conditions, as in UpdateItem.
    val_reasons = {}
    expr_reasons = {}
    for idx, transact in enumerate(items_list):
        op_type, op = _extract_transact_op(transact)
        if op is None:
            continue
        tbl = _tables.get(op.get("TableName", ""))
        if not tbl:
            return error_response_json("ResourceNotFoundException", "Requested resource not found", 400)
        key_src = op.get("Item", {}) if op_type == "Put" else op.get("Key", {})
        type_msg = _key_type_mismatch_reason(tbl, key_src)
        if type_msg:
            # A Put names the mismatch; a Key-addressed member reports a schema mismatch.
            val_reasons[idx] = (type_msg if op_type == "Put"
                                else "The provided key element does not match the schema")
            continue
        if op_type == "Put":
            imsg = _index_key_type_reason(tbl, key_src)
            if imsg:
                val_reasons[idx] = imsg
                continue
        if op_type == "Update":
            ue = op.get("UpdateExpression", "")
            if ue:
                pk_val = _extract_key_val(key_src.get(tbl["pk_name"]))
                sk_val = _extract_key_val(key_src.get(tbl["sk_name"])) if tbl["sk_name"] else "__no_sort__"
                existing = tbl["items"].get(pk_val, {}).get(sk_val)
                probe = copy.deepcopy(existing) if existing else dict(key_src)
                try:
                    probe, _ = _apply_update_expression(probe, ue, op.get("ExpressionAttributeValues", {}), op.get("ExpressionAttributeNames", {}), missing=existing is None)
                except ValueError as exc:
                    expr_reasons[idx] = str(exc)
                else:
                    imsg = _index_key_type_reason(tbl, probe)
                    if imsg:
                        val_reasons[idx] = imsg
                    elif _item_size_bytes(probe) > _DDB_ITEM_MAX_BYTES:
                        val_reasons[idx] = _UPDATE_SIZE_MSG
                    elif any(_nesting_exceeded(v) for v in probe.values()):
                        val_reasons[idx] = "Nesting Levels have exceeded supported limits"
    if val_reasons:
        return _transact_validation_cancel_response(len(items_list), val_reasons)

    # Phase 1: evaluate ALL conditions and collect failures (AWS returns all,
    # not just the first).
    failures = {}  # idx -> existing_item_or_None
    for idx, transact in enumerate(items_list):
        op_type, op = _extract_transact_op(transact)
        if op is None:
            continue
        tbl = _tables[op.get("TableName", "")]
        cond = op.get("ConditionExpression", "")
        if cond:
            if op_type == "Put":
                existing = _get_item_by_key(tbl, _extract_key_from_item(tbl, op.get("Item", {})))
            else:
                existing = _get_item_by_key(tbl, op.get("Key", {}))
            try:
                holds = _evaluate_condition(cond, existing or {}, op.get("ExpressionAttributeValues", {}), op.get("ExpressionAttributeNames", {}))
            except ValueError as exc:
                # e.g. begins_with on a number operand
                return error_response_json("ValidationException", str(exc), 400)
            if not holds:
                fail_item = existing if op.get("ReturnValuesOnConditionCheckFailure") == "ALL_OLD" else None
                failures[idx] = fail_item

    # A failed condition wins over the member's own update-expression error.
    expr_reasons = {i: msg for i, msg in expr_reasons.items() if i not in failures}
    if failures or expr_reasons:
        return _transact_cancel_response(len(items_list), failures, expr_reasons)

    _txn_write_effects: dict = {}

    for transact in items_list:
        op_type, op = _extract_transact_op(transact)
        if op is None or op_type == "ConditionCheck":
            # A ConditionCheck writes nothing but still consumes transactional
            # write capacity (2 x ceil(size/1KB), measured by paritysuite).
            if op_type == "ConditionCheck" and op is not None:
                cc_tbl = _tables.get(op.get("TableName", ""))
                if cc_tbl:
                    cc_key = op.get("Key", {})
                    cc_pk = _extract_key_val(cc_key.get(cc_tbl["pk_name"]))
                    cc_sk = _extract_key_val(cc_key.get(cc_tbl["sk_name"])) if cc_tbl["sk_name"] else "__no_sort__"
                    cc_ref = cc_tbl["items"].get(cc_pk, {}).get(cc_sk) or cc_key
                    _txn_write_effects.setdefault(op.get("TableName", ""), []).append((cc_ref, cc_ref))
            continue
        table_name = op.get("TableName", "")
        tbl = _tables.get(table_name)
        if not tbl:
            continue
        if op_type == "Put":
            item = op["Item"]
            pk_val = _extract_key_val(item.get(tbl["pk_name"]))
            sk_val = _extract_key_val(item.get(tbl["sk_name"])) if tbl["sk_name"] else "__no_sort__"
            old_item = tbl["items"].get(pk_val, {}).get(sk_val)
            _set_item(tbl, pk_val, sk_val, item)
            _emit_stream_event(table_name, "MODIFY" if old_item else "INSERT", old_item, item)
            _txn_write_effects.setdefault(table_name, []).append((old_item, item))
        elif op_type == "Delete":
            key = op["Key"]
            pk_val = _extract_key_val(key.get(tbl["pk_name"]))
            sk_val = _extract_key_val(key.get(tbl["sk_name"])) if tbl["sk_name"] else "__no_sort__"
            old_item = tbl["items"].get(pk_val, {}).get(sk_val)
            _remove_item(tbl, pk_val, sk_val)
            if old_item:
                _emit_stream_event(table_name, "REMOVE", old_item, None)
            _txn_write_effects.setdefault(table_name, []).append((old_item, None))
        elif op_type == "Update":
            key = op["Key"]
            pk_val = _extract_key_val(key.get(tbl["pk_name"]))
            sk_val = _extract_key_val(key.get(tbl["sk_name"])) if tbl["sk_name"] else "__no_sort__"
            old_item = copy.deepcopy(tbl["items"].get(pk_val, {}).get(sk_val))
            item = copy.deepcopy(old_item) if old_item else dict(key)
            ue = op.get("UpdateExpression", "")
            if ue:
                item, _ = _apply_update_expression(item, ue, op.get("ExpressionAttributeValues", {}), op.get("ExpressionAttributeNames", {}), missing=old_item is None)
                if old_item is None and _update_only_takes_away(ue):
                    continue
            _set_item(tbl, pk_val, sk_val, item)
            _emit_stream_event(table_name, "MODIFY" if old_item else "INSERT", old_item, item)
            _txn_write_effects.setdefault(table_name, []).append((old_item, item))

    # ConsumedCapacity: a transactional write costs 2 x ceil(size/1KB) WCU per
    # item on the table (measured against real DynamoDB, eu-west-2, by
    # paritysuite); index replication is asynchronous, so index arms carry the
    # standard 1x units.
    result = {}
    txn_sizes: dict = {}
    rc = data.get("ReturnConsumedCapacity", "NONE")
    consumed = []
    for tname, effects in _txn_write_effects.items():
        tbl = _tables.get(tname, {})
        sizes = []
        write_units = 0.0
        gsi_units: dict = {}
        lsi_units: dict = {}
        vector_bytes: dict = {}
        for old_it, new_it in effects:
            sz = max(_item_size_bytes(old_it) if old_it else 0,
                     _item_size_bytes(new_it) if new_it else 0)
            sizes.append(sz)
            write_units += 2.0 * _capacity_kb(sz)
            for kind, acc in (("GlobalSecondaryIndexes", gsi_units), ("LocalSecondaryIndexes", lsi_units)):
                for idx in tbl.get(kind, []) or []:
                    u = _index_write_units(tbl, idx, old_it, new_it)
                    if u:
                        acc[idx["IndexName"]] = acc.get(idx["IndexName"], 0.0) + u
            for index_name, size in _vector_write_bytes(tbl, old_it, new_it).items():
                vector_bytes[index_name] = vector_bytes.get(index_name, 0.0) + size
        txn_sizes[tname] = sizes
        if rc != "NONE":
            total = write_units + sum(gsi_units.values()) + sum(lsi_units.values())
            entry = {"TableName": tname, "CapacityUnits": total, "WriteCapacityUnits": total}
            if rc == "INDEXES":
                entry["Table"] = {"CapacityUnits": write_units, "WriteCapacityUnits": write_units}
                if gsi_units:
                    entry["GlobalSecondaryIndexes"] = {n: {"CapacityUnits": u, "WriteCapacityUnits": u} for n, u in gsi_units.items()}
                if lsi_units:
                    entry["LocalSecondaryIndexes"] = {n: {"CapacityUnits": u, "WriteCapacityUnits": u} for n, u in lsi_units.items()}
                if vector_bytes:
                    entry["VectorIndexes"] = {n: {"VectorWriteRequestBytes": b} for n, b in vector_bytes.items()}
            consumed.append(entry)
        if data.get("ReturnItemCollectionMetrics") == "SIZE" and tbl.get("LocalSecondaryIndexes"):
            for old_it, new_it in effects:
                metrics = {}
                _add_item_collection_metrics(metrics, data, tbl, new_it or old_it, None)
                if metrics:
                    result.setdefault("ItemCollectionMetrics", {}).setdefault(tname, []).append(
                        metrics["ItemCollectionMetrics"])
    if rc != "NONE" and consumed:
        result["ConsumedCapacity"] = consumed
    if crt:
        _txn_token_store(crt, {"signature": signature, "response": result, "sizes": txn_sizes})
    return json_response(result)


_txn_idempotency = AccountRegionScopedDict()
_TOKEN_MISMATCH_MSG = "Specified idempotent token was used with different request parameters within the idempotency window"


def _token_signature(data):
    """What a ClientRequestToken is tied to: the request without the token, NONE spelt or left out
    alike, numbers by value and tables by name or ARN alike (AWS capture, 2026-11-30)."""
    def canon(v, key=None):
        if isinstance(v, dict):
            if len(v) == 1 and "N" in v and isinstance(v["N"], str):
                return {"N": _ddb_canonicalize_number(v["N"]) or v["N"]}
            if len(v) == 1 and "NS" in v and isinstance(v["NS"], list):
                return {"NS": sorted(_ddb_canonicalize_number(n) or n for n in v["NS"] if isinstance(n, str))}
            return {k: canon(x, k) for k, x in v.items()}
        if isinstance(v, list):
            return [canon(x) for x in v]
        if key == "TableName" and isinstance(v, str):
            return _normalize_table_name(v)
        if key == "Statement" and isinstance(v, str):
            return partiql_statement_fingerprint(v)
        return v
    sig = {k: v for k, v in data.items() if k != "ClientRequestToken"}
    for opt in ("ReturnConsumedCapacity", "ReturnItemCollectionMetrics"):
        if sig.get(opt) == "NONE":
            sig.pop(opt)
    return canon(sig)
_TXN_TOKEN_TTL = 600  # "valid for 10 minutes after the first request that uses it is completed"
_txn_token_sweep_at = 0.0


def _txn_token_lookup(crt):
    prior = _txn_idempotency.get(crt)
    if prior is not None and time.time() - prior["completed_at"] >= _TXN_TOKEN_TTL:
        _txn_idempotency.pop(crt, None)
        return None
    return prior


def _txn_token_store(crt, entry):
    global _txn_token_sweep_at
    now = time.time()
    entry["completed_at"] = now
    _txn_idempotency[crt] = entry
    if now >= _txn_token_sweep_at:
        _txn_token_sweep_at = now + 60
        for (account_id, region, token), prior in _txn_idempotency.all_items():
            if now - prior["completed_at"] >= _TXN_TOKEN_TTL:
                _txn_idempotency.pop_scoped(account_id, region, token, None)


def _transact_get_items(data):
    items_list = data.get("TransactItems", [])
    for _txn_item in items_list if isinstance(items_list, list) else []:
        for _txn_op in (_txn_item.values() if isinstance(_txn_item, dict) else []):
            if isinstance(_txn_op, dict) and "TableName" in _txn_op:
                _txn_op["TableName"] = _normalize_table_name(_txn_op["TableName"])
    if not items_list:
        return error_response_json("ValidationException",
            "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    if len(items_list) > _DDB_TXN_GET_MAX_ITEMS:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '[{', '.join(repr(i) for i in items_list)}]' at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to {_DDB_TXN_GET_MAX_ITEMS}", 400)
    failures = _transact_member_enum_failures(data)
    for idx, member in enumerate(items_list, 1):
        name = (member.get("Get") or {}).get("TableName") if isinstance(member, dict) else None
        if _malformed_table_reference(name):
            failures.append((name, f"transactItems.{idx}.member.get.tableName",
                             "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"))
    err = _multi_validation_error(failures)
    if err:
        return err
    # AWS pre-validates ProjectionExpression syntax + reserved keywords at the
    # request level for TransactGetItems — surfaces as a ValidationException,
    # not via the cancellation channel.
    for transact in items_list:
        _pe = (transact.get("Get", {}).get("ProjectionExpression") or "").strip()
        if _pe:
            _err = _validate_projection_expression_syntax(_pe)
            if _err:
                return error_response_json("ValidationException", _err, 400)
    for transact in items_list:
        err = _values_error_response(((transact.get("Get") or {}).get("Key") or {}).values(), envelope=False)
        if err:
            return err
    # Per-action ValidationError (e.g. empty Key) surfaces as
    # TransactionCanceledException with reason "ValidationError" per AWS.
    _cancel_reasons = []
    _has_cancel = False
    for transact in items_list:
        get_op = transact.get("Get") or {}
        tbl = _tables.get(get_op.get("TableName", ""))
        if not tbl:
            _cancel_reasons.append({"Code": "None"})
            continue
        key = get_op.get("Key") or {}
        if not key:
            _cancel_reasons.append({"Code": "ValidationError",
                                    "Message": "The provided key element does not match the schema"})
            _has_cancel = True
        else:
            _cancel_reasons.append({"Code": "None"})
    if _has_cancel:
        _msg = ("Transaction cancelled, please refer cancellation reasons for specific reasons [" +
                ", ".join(r["Code"] for r in _cancel_reasons) + "]")
        _body = json.dumps({
            "__type": "TransactionCanceledException",
            "message": _msg,
            "CancellationReasons": _cancel_reasons,
        }, ensure_ascii=False).encode("utf-8")
        return 400, {
            "Content-Type": "application/x-amz-json-1.0",
            "x-amzn-errortype": "TransactionCanceledException",
        }, _body
    # Duplicate-key rejection.
    seen = set()
    for transact in items_list:
        get_op = transact.get("Get", {})
        tbl = _tables.get(get_op.get("TableName", ""))
        if not tbl:
            return error_response_json("ResourceNotFoundException",
                "Requested resource not found", 400)
        key = get_op.get("Key", {})
        key_repr = (get_op.get("TableName"),
                    _extract_key_val(key.get(tbl.get("pk_name") or "")),
                    _extract_key_val(key.get(tbl.get("sk_name") or "")) if tbl.get("sk_name") else None)
        if key_repr in seen:
            return error_response_json("ValidationException",
                "Transaction request cannot include multiple operations on one item", 400)
        seen.add(key_repr)
    responses = []
    per_table_units: dict[str, float] = {}
    for transact in items_list:
        get_op = transact.get("Get", {})
        tname = get_op.get("TableName", "")
        tbl = _tables.get(tname)
        if not tbl:
            responses.append({})
            continue
        item = _get_item_by_key(tbl, get_op.get("Key", {}))
        # Twice a strongly consistent read of the whole item, per 4 KB (AWS capture via paritysuite).
        per_table_units[tname] = per_table_units.get(tname, 0.0) + 2.0 * _read_blocks(_item_size_bytes(item) if item else 0)
        if item:
            proj = get_op.get("ProjectionExpression")
            ean = get_op.get("ExpressionAttributeNames", {})
            if proj:
                item = _project_item(item, proj, ean)
                # AWS omits Item entirely when the projection matches no
                # attribute on a present item (rather than returning {}).
                if not item:
                    responses.append({})
                    continue
            responses.append({"Item": item})
        else:
            responses.append({})
    result = {"Responses": responses}
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if rc != "NONE":
        consumed = []
        for tname, units in per_table_units.items():
            entry = {"TableName": tname, "CapacityUnits": units, "ReadCapacityUnits": units}
            # AWS's INDEXES breakdown always includes the base Table block —
            # the ReadCapacityUnits attributed to the table itself, distinct
            # from index-side reads (which TransactGetItems never has, since
            # it can only read from the base table).
            if rc == "INDEXES":
                entry["Table"] = {"CapacityUnits": units, "ReadCapacityUnits": units}
            consumed.append(entry)
        result["ConsumedCapacity"] = consumed
    return json_response(result)


_TXN_TOKEN_TOO_LONG = ("1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: "
                       "Member must have length less than or equal to 36")


def _transact_member_enum_failures(data) -> list:
    failures = []
    rcc = data.get("ReturnConsumedCapacity")
    if rcc is not None and rcc not in _RETURN_CONSUMED_CAPACITY_VALUES:
        failures.append((rcc, "returnConsumedCapacity", "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"))
    ricm = data.get("ReturnItemCollectionMetrics")
    if ricm is not None and ricm not in _RETURN_ITEM_COLLECTION_METRICS:
        failures.append((ricm, "returnItemCollectionMetrics", "Member must satisfy enum value set: [SIZE, NONE]"))
    return failures


def _transact_write_members_error(data, items_list) -> tuple | None:
    """Member constraints, reported together before the actions are read."""
    crt = data.get("ClientRequestToken")
    if isinstance(crt, str) and len(crt) > 36:
        return error_response_json("ValidationException", _TXN_TOKEN_TOO_LONG, 400)
    failures = _transact_member_enum_failures(data)
    for idx, member in enumerate(items_list, 1):
        op_type, op = _extract_transact_op(member) if isinstance(member, dict) else (None, None)
        if op is None:
            failures.append(("", "transactItems",
                             "TransactWriteRequest should contain Delete or Put or Update or ConditionCheck"))
            continue
        name = op.get("TableName") if isinstance(op, dict) else None
        if _malformed_table_reference(name):
            path = f"transactItems.{idx}.member.{op_type[0].lower() + op_type[1:]}.tableName"
            failures.append((name, path, "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"))
    return _multi_validation_error(failures)


def _transact_write_action_error(op_type, op) -> tuple | None:
    """An action's own checks: expressions, then names, depth and values."""
    if not isinstance(op, dict):
        return None
    for field in ("ExpressionAttributeNames", "ExpressionAttributeValues"):
        if op.get(field) == {}:
            return error_response_json("ValidationException", f"{field} must not be empty", 400)
    if op_type == "Update" and isinstance(op.get("UpdateExpression"), str) and _update_request_charge(
            op["UpdateExpression"], op.get("ExpressionAttributeValues"), op.get("ExpressionAttributeNames"), {}
    ) > _DDB_ITEM_MAX_BYTES:
        return error_response_json("ValidationException", _UPDATE_SIZE_MSG, 400)
    err = _expression_size_error(op, ("ConditionExpression", "UpdateExpression"),
                                 {"ConditionExpression": "figure", "UpdateExpression": "bare"})
    if err:
        return err
    for slot in ("ConditionExpression", "UpdateExpression"):
        if slot in op and isinstance(op[slot], str) and not op[slot].strip():
            return error_response_json("ValidationException", f"Invalid {slot}: The expression can not be empty;", 400)
    eav, ean = op.get("ExpressionAttributeValues") or {}, op.get("ExpressionAttributeNames") or {}
    if op.get("ConditionExpression"):
        try:
            _evaluate_condition(op["ConditionExpression"], {}, eav, ean)
        except ValueError as exc:
            return error_response_json("ValidationException", str(exc), 400)
    fields = ("ConditionExpression", "UpdateExpression") if op_type == "Update" else ("ConditionExpression",)
    err = _validate_expression_attrs(op, fields)
    if err:
        return err
    item = op.get("Item") if isinstance(op.get("Item"), dict) else {}
    if "" in item:
        return error_response_json("ValidationException", "Empty attribute name", 400)
    for container in (item, op.get("Key") if isinstance(op.get("Key"), dict) else {}):
        if any(_nesting_exceeded(v) for v in container.values()):
            return error_response_json("ValidationException", _NESTING_MSG, 400)
    # A value one level past the item cap still reaches the condition.
    for key, value in eav.items():
        level = _nesting_level(value)
        if level > _DDB_SECOND_NESTING_LEVEL - 1:
            return error_response_json("ValidationException",
                f"ExpressionAttributeValues contains invalid value: {_NESTING_MSG} for key {key}", 400)
        if level > _DDB_MAX_NESTING_DEPTH + 1:
            return error_response_json("ValidationException", _NESTING_MSG, 400)
    return _values_error_response(_request_values(op), envelope=False)


def _batch_members_error(data, request_items, write: bool) -> tuple | None:
    """A malformed table name in RequestItems and the enums, reported together."""
    pieces = []
    if any(not isinstance(n, str) or _malformed_table_reference(n) for n in request_items):
        echoed = json.dumps(request_items, separators=(",", ":"), ensure_ascii=False)
        pieces.append(f"Value '{echoed}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: "
                      "[Member must have length less than or equal to 255, Member must have length greater than or equal to 3, "
                      "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]")
    for name, entry in request_items.items():
        members = entry if write else (entry.get("Keys") if isinstance(entry, dict) else None)
        if isinstance(members, list) and not members:
            path = f"RequestItems.{name}.member" + ("" if write else ".Keys")
            pieces.append(f"Value at '{path}' failed to satisfy constraint: Member must have length greater than or equal to 1")
    pieces += [f"Value '{v}' at '{path}' failed to satisfy constraint: {c}" for v, path, c in _transact_member_enum_failures(data)]
    if not pieces:
        return None
    return error_response_json("ValidationException",
        f"{len(pieces)} validation error{'s' if len(pieces) > 1 else ''} detected: " + "; ".join(pieces), 400)


def _extract_transact_op(transact):
    for op_type in ("ConditionCheck", "Put", "Delete", "Update"):
        if op_type in transact:
            return op_type, transact[op_type]
    return None, None


def _transact_cancel_response(total, failures, val_reasons):
    """Build a TransactionCanceledException response.

    *failures* is a dict mapping failed item indices to the existing item
    (or ``None`` if ``ReturnValuesOnConditionCheckFailure`` was not ``ALL_OLD``).
    All entries in the dict are marked ``ConditionalCheckFailed``; the rest are
    ``None``, or ``ValidationError`` for the indices in *val_reasons*.  AWS
    returns a reason entry for every item in the transaction.
    """
    reasons = []
    for i in range(total):
        if i in val_reasons:
            reasons.append({"Code": "ValidationError", "Message": val_reasons[i]})
        elif i in failures:
            entry = {"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"}
            if failures[i] is not None:
                entry["Item"] = failures[i]
            reasons.append(entry)
        else:
            reasons.append({"Code": "None"})
    data = {
        "__type": "TransactionCanceledException",
        "message": f"Transaction cancelled, please refer cancellation reasons for specific reasons [{', '.join(r['Code'] for r in reasons)}]",
        "CancellationReasons": reasons,
    }
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")
    return 400, {"Content-Type": "application/x-amz-json-1.0", "x-amzn-errortype": "TransactionCanceledException"}, body


# ---------------------------------------------------------------------------
# TTL operations
# ---------------------------------------------------------------------------

def _describe_ttl(data):
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("ResourceNotFoundException", f"Requested resource not found: Table: {name} not found", 400)
    setting = _ttl_settings.get(name, {"TimeToLiveStatus": "DISABLED"})
    desc = {"TimeToLiveStatus": setting.get("TimeToLiveStatus", "DISABLED")}
    if "AttributeName" in setting:
        desc["AttributeName"] = setting["AttributeName"]
    return json_response({"TimeToLiveDescription": desc})


_TTL_CHANGE_INTERVAL = 3600


def _update_ttl(data):
    spec = data.get("TimeToLiveSpecification")
    missing = (["timeToLiveSpecification"] if not isinstance(spec, dict) else
               [m for k, m in (("Enabled", "timeToLiveSpecification.enabled"),
                               ("AttributeName", "timeToLiveSpecification.attributeName")) if spec.get(k) is None])
    if missing:
        return error_response_json("ValidationException",
            f"{len(missing)} validation error{'s' if len(missing) > 1 else ''} detected: "
            + "; ".join(f"Value null at '{m}' failed to satisfy constraint: Member must not be null" for m in missing), 400)
    enabled = spec.get("Enabled") is True
    attr_name = spec.get("AttributeName")
    if not isinstance(attr_name, str) or attr_name == "":
        return error_response_json("ValidationException",
            "1 validation error detected: Value '' at 'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member must have length greater than or equal to 1", 400)
    if len(attr_name) > 255:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{attr_name}' at 'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member must have length less than or equal to 255", 400)
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("ResourceNotFoundException", f"Requested resource not found: Table: {name} not found", 400)
    current = _ttl_settings.get(name) or {"TimeToLiveStatus": "DISABLED"}
    active = current.get("TimeToLiveStatus") in ("ENABLED", "ENABLING")
    if active and current.get("AttributeName") != attr_name:
        return error_response_json("ValidationException",
            f"TimeToLive is active on a different AttributeName: current AttributeName is {current.get('AttributeName')}", 400)
    if active and enabled:
        return error_response_json("ValidationException", "TimeToLive is already enabled", 400)
    if not active and not enabled:
        return error_response_json("ValidationException", "TimeToLive is already disabled", 400)
    if time.time() - current.get("_ModifiedAt", 0) < _TTL_CHANGE_INTERVAL:
        return error_response_json("ValidationException",
            "Time to live has been modified multiple times within a fixed interval", 400)
    _ttl_settings[name] = {
        "TimeToLiveStatus": "ENABLED" if enabled else "DISABLED",
        "AttributeName": attr_name,
        "_ModifiedAt": time.time(),
    }
    # A global table's TTL settings are synchronized to every replica.
    for region in _replica_group(_tables[name]):
        if region != get_region():
            _ttl_settings.set_scoped(get_account_id(), region, name, dict(_ttl_settings[name]))
    return json_response({"TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": attr_name}})


# ---------------------------------------------------------------------------
# Continuous backups / PITR
# ---------------------------------------------------------------------------

def _continuous_backups_description(name):
    pitr_enabled = _pitr_settings.get(name, False)
    pitr_desc: dict = {
        "PointInTimeRecoveryStatus": "ENABLED" if pitr_enabled else "DISABLED",
    }
    if pitr_enabled:
        pitr_desc["RecoveryPeriodInDays"] = 35 if pitr_enabled is True else pitr_enabled
        table = _tables[name]
        if table.get("_pitr") is None:
            table["_pitr"] = {"since": time.time(), "base": copy.deepcopy(dict(table["items"])), "log": []}
        earliest, latest = _pitr_window(table)
        pitr_desc["EarliestRestorableDateTime"] = earliest
        pitr_desc["LatestRestorableDateTime"] = latest
    return json_response({
        "ContinuousBackupsDescription": {
            "ContinuousBackupsStatus": "ENABLED",
            "PointInTimeRecoveryDescription": pitr_desc,
        }
    })


def _describe_continuous_backups(data):
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("TableNotFoundException", f"Table not found: {name}", 400)
    return _continuous_backups_description(name)


def _update_continuous_backups(data):
    name = _normalize_table_name(data.get("TableName"))
    if name not in _tables:
        return error_response_json("TableNotFoundException", f"Table not found: {name}", 400)
    spec = data.get("PointInTimeRecoverySpecification", {})
    enabled = spec.get("PointInTimeRecoveryEnabled", False)
    # Stored as the recovery period in days when enabled, False when disabled.
    _pitr_settings[name] = int(spec.get("RecoveryPeriodInDays") or 35) if enabled else False
    if not enabled:
        _tables[name].pop("_pitr", None)
    return _continuous_backups_description(name)


# ---------------------------------------------------------------------------
# Endpoint discovery
# ---------------------------------------------------------------------------

def _describe_endpoints(data):
    # AWS endpoint discovery: clients call this once and use the returned
    # Address for follow-up calls. Returning real-AWS hostname would redirect
    # SDKs AWAY from MiniStack on cache miss. Return MiniStack's own host so
    # endpoint-discovery-aware SDKs keep talking to us.
    port = os.environ.get("GATEWAY_PORT", "4566")
    return json_response({
        "Endpoints": [{"Address": f"{_MINISTACK_HOST}:{port}", "CachePeriodInMinutes": 1440}]
    })


# ---------------------------------------------------------------------------
# Tag operations
# ---------------------------------------------------------------------------

def _dynamodb_arn_spec(arn: str):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None
    if (
        not _DDB_PARTITION_RE.match(spec.partition)
        or spec.service != "dynamodb"
        or not _DDB_REGION_RE.match(spec.region)
        or not _DDB_ACCOUNT_RE.match(spec.account_id)
    ):
        return None
    return spec


def _validate_tag_arn(arn: str) -> tuple | None:
    """ARN must (a) look like a DynamoDB ARN, (b) reference an existing table."""
    if not isinstance(arn, str) or _dynamodb_arn_spec(arn) is None:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{arn}' at 'resourceArn' failed to satisfy constraint: Member must satisfy regular expression pattern: arn:[a-z\\-]+:dynamodb:[a-z]{{2}}-[a-z]+-[0-9]:[0-9]{{12}}:.*", 400)
    tname = _table_name_from_arn(arn)
    if not tname or tname not in _tables:
        return error_response_json("ResourceNotFoundException",
            f"Requested resource not found: ResourceArn: {arn} not found", 400)
    return None


_MAX_TABLE_TAGS = 50
_TOO_MANY_TAGS = "Number of Tags exceed the current limit for the provided ResourceArn"


def _tags_error(tags):
    """A repeated key, more than 50 keys, or a key starting aws: (AWS capture, 2026-11-30)."""
    seen = set()
    for tag in tags:
        key = tag.get("Key") if isinstance(tag, dict) else None
        if key in seen:
            return error_response_json("ValidationException",
                f"Duplicate Tag Keys provided as input: Duplicate Tag Key found {key}", 400)
        seen.add(key)
    if len(seen) > _MAX_TABLE_TAGS:
        return error_response_json("ValidationException", _TOO_MANY_TAGS, 400)
    for key in seen:
        if isinstance(key, str) and key.startswith("aws:"):
            return error_response_json("ValidationException",
                f"Tag Key cannot be prefixed with aws:, Key: {key}", 400)
    return None


def _tag_resource(data):
    arn = data.get("ResourceArn", "")
    tags = data.get("Tags", [])
    if isinstance(arn, str) and _dynamodb_arn_spec(arn) is not None:
        err = _tags_error(tags)
        if err:
            return err
    err = _validate_tag_arn(arn)
    if err:
        return err
    existing = _tags.setdefault(arn, [])
    if len({t["Key"] for t in existing} | {t["Key"] for t in tags}) > _MAX_TABLE_TAGS:
        return error_response_json("ValidationException", _TOO_MANY_TAGS, 400)
    key_map = {t["Key"]: i for i, t in enumerate(existing)}
    for tag in tags:
        if tag["Key"] in key_map:
            existing[key_map[tag["Key"]]] = tag
        else:
            existing.append(tag)
    return json_response({})


def _untag_resource(data):
    arn = data.get("ResourceArn", "")
    err = _validate_tag_arn(arn)
    if err:
        return err
    keys = set(data.get("TagKeys", []))
    if arn in _tags:
        _tags[arn] = [t for t in _tags[arn] if t["Key"] not in keys]
    return json_response({})


def _list_tags(data):
    arn = data.get("ResourceArn", "")
    # ListTagsOfResource on a non-existent (but syntactically valid) ARN
    # returns AccessDeniedException on AWS — the API does not reveal whether
    # the resource exists. Syntactic validation still uses ValidationException.
    if not isinstance(arn, str) or _dynamodb_arn_spec(arn) is None:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{arn}' at 'resourceArn' failed to satisfy constraint: Member must satisfy regular expression pattern: arn:[a-z\\-]+:dynamodb:[a-z]{{2}}-[a-z]+-[0-9]:[0-9]{{12}}:.*", 400)
    tname = _table_name_from_arn(arn)
    if not tname or tname not in _tables:
        return error_response_json("AccessDeniedException",
            "Access denied. The user is not authorized to access this resource.", 400)
    return json_response({"Tags": _tags.get(arn, [])})


# ---------------------------------------------------------------------------
# Kinesis streaming destination (aws_dynamodb_kinesis_streaming_destination)
# ---------------------------------------------------------------------------
#
# AWS returns DestinationStatus="ENABLING" from Enable and then flips to
# "ACTIVE" after ~30-60 s. Terraform polls until ACTIVE so there is no
# behavioural gain from emulating the intermediate state — we return ACTIVE
# immediately to keep smoke tests fast. DISABLED destinations stay on the
# describe response (AWS retains them for ~24 h) so callers can observe the
# full lifecycle.

_VALID_PRECISIONS = {"MILLISECOND", "MICROSECOND"}


def _validate_kinesis_destination_request(data: dict) -> tuple[str | None, str | None, dict | None]:
    table_name = _normalize_table_name(data.get("TableName"))
    stream_arn = data.get("StreamArn")
    if not table_name:
        return None, None, error_response_json("ValidationException", "The parameter 'TableName' is required but was not present in the request", 400)
    if table_name not in _tables:
        return None, None, error_response_json(
            "ResourceNotFoundException", f"Requested resource not found: Table: {table_name} not found", 400
        )
    if not stream_arn:
        return None, None, error_response_json("ValidationException", "StreamArn is required", 400)
    return table_name, stream_arn, None


def _enable_kinesis_streaming_destination(data):
    table_name, stream_arn, err = _validate_kinesis_destination_request(data)
    if err:
        return err
    precision = (
        data.get("EnableKinesisStreamingConfiguration", {}).get(
            "ApproximateCreationDateTimePrecision", "MILLISECOND"
        )
        if isinstance(data.get("EnableKinesisStreamingConfiguration"), dict)
        else "MILLISECOND"
    )
    if precision not in _VALID_PRECISIONS:
        return error_response_json(
            "ValidationException",
            f"ApproximateCreationDateTimePrecision must be one of {sorted(_VALID_PRECISIONS)}",
            400,
        )

    # Lock the check-then-act so two concurrent Enables for the same
    # (table, ARN) cannot both pass the ACTIVE-already check and then both
    # append, leaving duplicate entries in the destinations list. Same lock
    # the TTL reaper and reset() use for module state mutation.
    with _lock:
        dests = _kinesis_destinations.get(table_name, [])
        for d in dests:
            if d.get("StreamArn") == stream_arn and d.get("DestinationStatus") == "ACTIVE":
                return error_response_json(
                    "ValidationException",
                    "Table is not in a valid state to enable Kinesis Streaming Destination: "
                    "EnableKinesisStreamingDestination must be DISABLED or ENABLE_FAILED to perform ENABLE operation.",
                    400,
                )

        entry = {
            "StreamArn": stream_arn,
            "DestinationStatus": "ACTIVE",
            "DestinationStatusDescription": "",
            "ApproximateCreationDateTimePrecision": precision,
        }
        # Replace any DISABLED entry for the same ARN; otherwise append.
        replaced = False
        for i, d in enumerate(dests):
            if d.get("StreamArn") == stream_arn:
                dests[i] = entry
                replaced = True
                break
        if not replaced:
            dests.append(entry)
        _kinesis_destinations[table_name] = dests

    # AWS returns "ENABLING" from Enable; the destination flips to "ACTIVE"
    # eventually. We store ACTIVE so subsequent Describe calls show steady-
    # state, but the immediate response must report the transitional state
    # to match what real AWS returns to a Terraform / SDK consumer that
    # polls on the response field.
    return json_response({
        "TableName": table_name,
        "StreamArn": stream_arn,
        "DestinationStatus": "ENABLING",
        "EnableKinesisStreamingConfiguration": {
            "ApproximateCreationDateTimePrecision": precision,
        },
    })


def _disable_kinesis_streaming_destination(data):
    table_name, stream_arn, err = _validate_kinesis_destination_request(data)
    if err:
        return err

    with _lock:
        dests = _kinesis_destinations.get(table_name, [])
        target = next(
            (d for d in dests if d.get("StreamArn") == stream_arn and d.get("DestinationStatus") == "ACTIVE"),
            None,
        )
        if not target:
            return error_response_json(
                "ValidationException",
                "Table is not in a valid state to enable Kinesis Streaming Destination: "
                "KinesisStreamingDestination must be ACTIVE to perform DISABLE operation.",
                400,
            )
        target["DestinationStatus"] = "DISABLED"
        _kinesis_destinations[table_name] = dests
        precision = target.get("ApproximateCreationDateTimePrecision", "MILLISECOND")

    # AWS returns "DISABLING" from Disable; storage is DISABLED so subsequent
    # Describe shows the steady-state.
    return json_response({
        "TableName": table_name,
        "StreamArn": stream_arn,
        "DestinationStatus": "DISABLING",
        "EnableKinesisStreamingConfiguration": {
            "ApproximateCreationDateTimePrecision": precision,
        },
    })


def _describe_kinesis_streaming_destination(data):
    table_name = _normalize_table_name(data.get("TableName"))
    if not table_name:
        return error_response_json("ValidationException", "The parameter 'TableName' is required but was not present in the request", 400)
    if table_name not in _tables:
        return error_response_json(
            "ResourceNotFoundException", f"Requested resource not found: Table: {table_name} not found", 400
        )
    dests = _kinesis_destinations.get(table_name, [])
    return json_response({
        "TableName": table_name,
        "KinesisDataStreamDestinations": [
            {
                "StreamArn": d["StreamArn"],
                "DestinationStatus": d["DestinationStatus"],
                "DestinationStatusDescription": d.get("DestinationStatusDescription", ""),
                "ApproximateCreationDateTimePrecision": d.get(
                    "ApproximateCreationDateTimePrecision", "MILLISECOND"
                ),
            }
            for d in dests
        ],
    })


def _update_kinesis_streaming_destination(data):
    table_name, stream_arn, err = _validate_kinesis_destination_request(data)
    if err:
        return err
    cfg = data.get("UpdateKinesisStreamingConfiguration") or {}
    precision = cfg.get("ApproximateCreationDateTimePrecision")
    if precision and precision not in _VALID_PRECISIONS:
        return error_response_json(
            "ValidationException",
            f"ApproximateCreationDateTimePrecision must be one of {sorted(_VALID_PRECISIONS)}",
            400,
        )

    with _lock:
        dests = _kinesis_destinations.get(table_name, [])
        target = next(
            (d for d in dests if d.get("StreamArn") == stream_arn and d.get("DestinationStatus") == "ACTIVE"),
            None,
        )
        if not any(d.get("StreamArn") == stream_arn for d in dests):
            return error_response_json(
                "ValidationException",
                "Table is not in a valid state to enable Kinesis Streaming Destination: "
                f"No streaming destination with streamArn: {stream_arn} found for table with tableName: {table_name}",
                400,
            )
        if not target:
            return error_response_json(
                "ResourceNotFoundException",
                f"No active Kinesis streaming destination for {stream_arn} on {table_name}",
                400,
            )
        if precision:
            target["ApproximateCreationDateTimePrecision"] = precision
        _kinesis_destinations[table_name] = dests
        applied_precision = target["ApproximateCreationDateTimePrecision"]

    # AWS returns "UPDATING" from Update; storage stays ACTIVE so subsequent
    # Describe shows the steady-state.
    return json_response({
        "TableName": table_name,
        "StreamArn": stream_arn,
        "DestinationStatus": "UPDATING",
        "UpdateKinesisStreamingConfiguration": {
            "ApproximateCreationDateTimePrecision": applied_precision,
        },
    })


# ---------------------------------------------------------------------------
# Contributor Insights
# ---------------------------------------------------------------------------

# AWS accepts either a bare TableName or a full table ARN in the TableName
# field of these ops (botocore shape `TableArn`). Normalize to TableName so
# we can key state on it.
def _normalize_table_name(value: str) -> str:
    if not isinstance(value, str):
        return value
    if value.startswith("arn:"):
        return _table_name_from_arn(value) or value
    return value


def _ci_key(table_name: str, index_name: str | None) -> str:
    return f"{table_name}/index/{index_name}" if index_name else table_name


def _update_contributor_insights(data):
    name = _normalize_table_name(data.get("TableName") or "")
    if not name:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null", 400)
    if name not in _tables:
        return error_response_json("ResourceNotFoundException",
            f"Requested resource not found: Table: {name} not found", 400)
    action = data.get("ContributorInsightsAction")
    if action not in ("ENABLE", "DISABLE"):
        return error_response_json("ValidationException",
            "1 validation error detected: Value at 'contributorInsightsAction' failed to satisfy constraint: "
            "Member must satisfy enum value set: [ENABLE, DISABLE]", 400)
    index_name = data.get("IndexName")
    if index_name:
        # Validate index exists
        tbl = _tables[name]
        idx_names = {g["IndexName"] for g in tbl.get("GlobalSecondaryIndexes", [])}
        if index_name not in idx_names:
            return error_response_json("ResourceNotFoundException",
                f"Requested resource not found: Index: {index_name} not found", 400)
    key = _ci_key(name, index_name)
    # ENABLE moves through ENABLING; AWS reports ENABLING immediately and
    # transitions to ENABLED on the next describe. Match that.
    new_status = "ENABLING" if action == "ENABLE" else "DISABLING"
    mode = data.get("ContributorInsightsMode") or (_contributor_insights.get(key) or {}).get("ContributorInsightsMode")
    _contributor_insights[key] = {
        "ContributorInsightsStatus": new_status,
        "LastUpdateDateTime": int(time.time()),
        "ContributorInsightsRuleList": [],
    }
    if mode:
        _contributor_insights[key]["ContributorInsightsMode"] = mode
    resp = {
        "TableName": name,
        "ContributorInsightsStatus": new_status,
    }
    if index_name:
        resp["IndexName"] = index_name
    if mode:
        resp["ContributorInsightsMode"] = mode
    return json_response(resp)


def _describe_contributor_insights(data):
    name = _normalize_table_name(data.get("TableName") or "")
    if not name:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null", 400)
    if name not in _tables:
        return error_response_json("ResourceNotFoundException",
            f"Requested resource not found: Table: {name} not found", 400)
    index_name = data.get("IndexName")
    if index_name:
        tbl = _tables[name]
        idx_names = {g["IndexName"] for g in tbl.get("GlobalSecondaryIndexes", [])}
        if index_name not in idx_names:
            return error_response_json("ResourceNotFoundException",
                f"Requested resource not found: Index: {index_name} not found", 400)
    key = _ci_key(name, index_name)
    entry = _contributor_insights.get(key)
    # Default state per AWS docs: DISABLED, no last-update timestamp, no rules.
    status = "DISABLED"
    last_update = None
    rules: list[str] = []
    if entry:
        # ENABLING/DISABLING transition to terminal state on subsequent describe.
        cur = entry.get("ContributorInsightsStatus", "DISABLED")
        if cur == "ENABLING":
            cur = "ENABLED"
            entry["ContributorInsightsStatus"] = "ENABLED"
            entry["LastUpdateDateTime"] = int(time.time())
        elif cur == "DISABLING":
            cur = "DISABLED"
            entry["ContributorInsightsStatus"] = "DISABLED"
            entry["LastUpdateDateTime"] = int(time.time())
        status = cur
        last_update = entry.get("LastUpdateDateTime")
        rules = list(entry.get("ContributorInsightsRuleList") or [])
    resp = {
        "TableName": name,
        "ContributorInsightsStatus": status,
        "ContributorInsightsRuleList": rules,
    }
    if index_name:
        resp["IndexName"] = index_name
    if last_update is not None:
        resp["LastUpdateDateTime"] = last_update
    if entry and entry.get("ContributorInsightsMode"):
        resp["ContributorInsightsMode"] = entry["ContributorInsightsMode"]
    return json_response(resp)


def _list_contributor_insights(data):
    name_filter = data.get("TableName")
    if name_filter:
        name_filter = _normalize_table_name(name_filter)
        if name_filter not in _tables:
            return error_response_json("ResourceNotFoundException",
                f"Requested resource not found: Table: {name_filter} not found", 400)
    max_results = data.get("MaxResults", 100)
    next_token = data.get("NextToken")
    summaries = []
    for key, entry in _contributor_insights.items():
        if "/index/" in key:
            tname, _, iname = key.partition("/index/")
        else:
            tname, iname = key, None
        if name_filter and tname != name_filter:
            continue
        summary = {
            "TableName": tname,
            "ContributorInsightsStatus": entry.get("ContributorInsightsStatus", "DISABLED"),
        }
        if iname:
            summary["IndexName"] = iname
        if entry.get("ContributorInsightsMode"):
            summary["ContributorInsightsMode"] = entry["ContributorInsightsMode"]
        summaries.append(summary)
    # Simple offset-based pagination
    start = 0
    if next_token:
        try:
            start = int(next_token)
        except ValueError:
            start = 0
    page = summaries[start:start + max_results]
    resp = {"ContributorInsightsSummaries": page}
    if start + max_results < len(summaries):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


# ---------------------------------------------------------------------------
# Resource-based policies
# ---------------------------------------------------------------------------

# Per botocore: ResourceArn must be a table or stream ARN. We support table
# ARNs here; stream policies are stored under the stream ARN key the same way.
def _table_name_from_arn(arn: str) -> str | None:
    if not isinstance(arn, str):
        return None
    spec = _dynamodb_arn_spec(arn)
    if (
        spec is None
        or spec.region != get_region()
        or spec.account_id != get_account_id()
    ):
        return None
    prefix = "table/"
    if not spec.resource.startswith(prefix):
        return None
    after = spec.resource[len(prefix):]
    if not after:
        return None
    # Strip /stream/... or /index/... suffixes.
    return after.split("/")[0]


_ITEM_ACTIONS = frozenset({"GetItem", "PutItem", "UpdateItem", "DeleteItem", "Query", "Scan", "BatchGetItem",
                           "BatchWriteItem", "TransactGetItems", "TransactWriteItems"})


def _item_table_refs(action, data):
    if not isinstance(data, dict):
        return []
    if action in ("BatchGetItem", "BatchWriteItem"):
        items = data.get("RequestItems")
        return list(items) if isinstance(items, dict) else []
    if action in ("TransactGetItems", "TransactWriteItems"):
        items = data.get("TransactItems")
        return [detail.get("TableName") for item in (items if isinstance(items, list) else [])
                if isinstance(item, dict) for detail in item.values() if isinstance(detail, dict)]
    return [data.get("TableName")]


_ARN_FRAME = ("Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
              "where Resource name must have length less than or equal to 255, "
              "Resource name must have length greater than or equal to 3, "
              "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
_BATCH_KEY_ARN = ("Map keys must satisfy constraint: [Valid resource name or resource arn must be given. "
                  "Valid resource arn format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
                  "where Resource name must have length less than or equal to 255, "
                  "Resource name must have length greater than or equal to 3, "
                  "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]")
_ARN_PARTITIONS = frozenset({"aws", "aws-cn", "aws-us-gov", "aws-iso", "aws-iso-b", "aws-iso-e", "aws-iso-f", "aws-eusc"})
_TABLE_ARN_CONTROL_PLANE = frozenset({"CreateTable", "DescribeTable", "UpdateTable", "DeleteTable", "DescribeTimeToLive",
                                      "UpdateTimeToLive", "DescribeContinuousBackups", "UpdateContinuousBackups",
                                      "CreateBackup", "ListBackups"})


def _table_arn_fault(arn: str) -> tuple[str, str | None] | None:
    """(constraint, segment) for a TableName ARN DynamoDB refuses; segment names the in-'<arn>' form."""
    parts = arn.split(":", 5)
    if len(parts) != 6 or not all(parts[i] for i in (1, 2, 3)) or "/" not in parts[5]:
        return _ARN_FRAME, None
    _, partition, vendor, region, account, resource = parts
    rtype, name = resource.split("/", 1)
    if "/" in name or not name:
        return _ARN_FRAME, None
    if partition not in _ARN_PARTITIONS:
        return "Invalid AWS partition", "AWS partition"
    if vendor != "dynamodb":
        return "Invalid vendor code", "vendor code"
    if region != get_region():
        return "Invalid AWS region", "AWS region"
    if rtype != "table":
        return "Invalid resource type", "resource type"
    if len(name) < 3:
        return "Table name of ARN must have length greater than or equal to 3", None
    if len(name) > 255:
        return "Table name of ARN must have length less than or equal to 255", None
    if not _TABLE_NAME_RE.match(name):
        return "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+", None
    if not _DDB_ACCOUNT_RE.match(account):
        return "Invalid subscriber ID", None
    return None


def _table_arn_error(action, data):
    """The ValidationException for a table ARN in TableName, RequestItems or TransactItems, ahead of the handler."""
    if not isinstance(data, dict):
        return None
    if action in ("BatchGetItem", "BatchWriteItem"):
        items = data.get("RequestItems")
        if not isinstance(items, dict):
            return None
        if any(isinstance(n, str) and n.startswith("arn:") and _table_arn_fault(n) for n in items):
            echoed = json.dumps(items, separators=(",", ":"), ensure_ascii=False)
            return error_response_json("ValidationException",
                f"1 validation error detected: Value '{echoed}' at 'requestItems' failed to satisfy constraint: "
                + _BATCH_KEY_ARN, 400)
        return None
    if action in ("TransactGetItems", "TransactWriteItems"):
        items = data.get("TransactItems")
        for i, item in enumerate(items if isinstance(items, list) else [], 1):
            for op, detail in (item.items() if isinstance(item, dict) else ()):
                ref = detail.get("TableName") if isinstance(detail, dict) else None
                fault = _table_arn_fault(ref) if isinstance(ref, str) and ref.startswith("arn:") else None
                if fault:
                    where = f"transactItems.{i}.member.{op[:1].lower() + op[1:]}.tableName"
                    return error_response_json("ValidationException",
                        f"1 validation error detected: Value '{ref}' at '{where}' failed to satisfy constraint: {fault[0]}", 400)
        return None
    ref = data.get("TableName")
    if (not isinstance(ref, str) or not ref.startswith("arn:")
            or action not in _ITEM_ACTIONS and action not in _TABLE_ARN_CONTROL_PLANE):
        return None
    fault = _table_arn_fault(ref)
    if not fault:
        return None
    constraint, segment = fault
    if action in _TABLE_ARN_CONTROL_PLANE and segment:
        return error_response_json("ValidationException",
            f"1 validation error detected: Invalid {segment} in '{ref}'", 400)
    return error_response_json("ValidationException",
        f"1 validation error detected: Value '{ref}' at 'tableName' failed to satisfy constraint: {constraint}", 400)


def _table_accounts_error(action, data):
    """A batch or transaction must name tables of one account."""
    if action not in ("BatchGetItem", "BatchWriteItem", "TransactGetItems", "TransactWriteItems"):
        return None
    owners = set()
    for ref in _item_table_refs(action, data):
        spec = _dynamodb_arn_spec(ref) if isinstance(ref, str) and ref.startswith("arn:") else None
        owners.add(spec.account_id if spec else get_account_id())
    if len(owners) > 1:
        return error_response_json("ValidationException",
            "Invalid request! All tables in the request must be from a single account.", 400)
    return None


def _foreign_item_owner(action, data) -> str | None:
    """The other account whose tables an item call names by ARN in this region; None for the caller's own."""
    if action not in _ITEM_ACTIONS:
        return None
    owners = set()
    for ref in _item_table_refs(action, data):
        spec = _dynamodb_arn_spec(ref) if isinstance(ref, str) and ref.startswith("arn:") else None
        if spec is None or spec.region != get_region() or not spec.resource.startswith("table/"):
            owners.add(get_account_id())
        else:
            owners.add(spec.account_id)
    owner = owners.pop() if len(owners) == 1 else None
    return owner if owner and owner != get_account_id() else None


def table_policy_for_arn(arn: str) -> tuple[str, str] | None:
    """The table's resource policy and owner account, for the identity check. A table ARN of another
    account answers even for a table that does not exist there, as AWS refuses it like a missing grant."""
    spec = _dynamodb_arn_spec(arn) if isinstance(arn, str) else None
    if spec is None or spec.region != get_region() or not spec.resource.startswith("table/"):
        return None
    name = spec.resource[len("table/"):].split("/")[0]
    table_arn = f"arn:{spec.partition}:dynamodb:{spec.region}:{spec.account_id}:table/{name}"
    if spec.account_id == get_account_id():
        return None
    entry = _resource_policies.get_scoped(spec.account_id, spec.region, table_arn)
    return (entry or {}).get("Policy") or "", spec.account_id


_POLICY_DOC_KEYS = ("Version", "Id", "Statement")
_POLICY_STATEMENT_KEYS = ("Sid", "Effect", "Principal", "NotPrincipal", "Action", "NotAction",
                          "Resource", "NotResource", "Condition")
_POLICY_NOT_FOUND = "Resource-based policy not found for the provided ResourceArn: "


def _ordered(obj, keys):
    return {**{k: obj[k] for k in keys if k in obj}, **{k: v for k, v in obj.items() if k not in keys}}


def _stored_policy(policy: str) -> str:
    """The document as DynamoDB keeps it: compact, keys in a fixed order, a one-element Action as a
    string (AWS capture via paritysuite, 2026-11-30)."""
    try:
        doc = json.loads(policy)
    except ValueError:
        return policy
    if not isinstance(doc, dict):
        return policy
    statements = doc.get("Statement")
    if isinstance(statements, list):
        fixed = []
        for st in statements:
            if isinstance(st, dict):
                if isinstance(st.get("Action"), list) and len(st["Action"]) == 1:
                    st = {**st, "Action": st["Action"][0]}
                st = _ordered(st, _POLICY_STATEMENT_KEYS)
            fixed.append(st)
        doc = {**doc, "Statement": fixed}
    return json.dumps(_ordered(doc, _POLICY_DOC_KEYS), separators=(",", ":"))


def _policy_target_error(arn):
    """(error, table name) for a ResourceArn: not an ARN, not DynamoDB's, or a table that does not exist."""
    if not isinstance(arn, str) or not arn.startswith("arn:"):
        return error_response_json("ValidationException",
            f"One or more parameter values were invalid: ARNs must start with 'arn:': {arn}", 400), None
    spec = _dynamodb_arn_spec(arn)
    if spec is None or not spec.resource.startswith("table/"):
        return error_response_json("ValidationException",
            f"One or more parameter values were invalid: Invalid resource Arn: {arn}", 400), None
    name = _table_name_from_arn(arn)
    if not name or name not in _tables:
        return error_response_json("ResourceNotFoundException",
            f"Requested resource not found: Table: {name} not found", 400), None
    return None, name


def _revision_error(expected, existing, table_name):
    if expected is None or (expected == "NO_POLICY" and existing is None):
        return None
    if existing is None:
        return error_response_json("PolicyNotFoundException",
            f"{_POLICY_NOT_FOUND}Requested update for policy with revision id {expected}, "
            f"but table {table_name} has no associated policy.", 400)
    if existing.get("RevisionId") != expected:
        return error_response_json("PolicyNotFoundException",
            f"{_POLICY_NOT_FOUND}Requested update for policy with revision id {expected}, but the policy "
            f"associated to target table {table_name} has revision id {existing.get('RevisionId')}.", 400)
    return None


def _put_resource_policy(data):
    arn = data.get("ResourceArn")
    policy = data.get("Policy")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'resourceArn' failed to satisfy constraint: Member must not be null", 400)
    if not policy:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'policy' failed to satisfy constraint: Member must not be null", 400)
    err, table_name = _policy_target_error(arn)
    if err:
        return err
    if len(policy.encode("utf-8")) > 20480:
        return error_response_json("ValidationException",
            "One or more parameter values were invalid: Maximum policy size of 20480 bytes exceeded", 400)
    existing = _resource_policies.get(arn)
    err = _revision_error(data.get("ExpectedRevisionId"), existing, table_name)
    if err:
        return err
    stored = _stored_policy(policy)
    if existing is not None and existing.get("Policy") == stored:
        return json_response({"RevisionId": existing["RevisionId"]})
    new_rev = new_uuid()
    _resource_policies[arn] = {"Policy": stored, "RevisionId": new_rev}
    return json_response({"RevisionId": new_rev})


def _get_resource_policy(data):
    arn = data.get("ResourceArn")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'resourceArn' failed to satisfy constraint: Member must not be null", 400)
    err, _ = _policy_target_error(arn)
    if err:
        return err
    entry = _resource_policies.get(arn)
    if not entry:
        return error_response_json("PolicyNotFoundException", f"{_POLICY_NOT_FOUND}{arn}", 400)
    return json_response({"Policy": entry["Policy"], "RevisionId": entry["RevisionId"]})


def _delete_resource_policy(data):
    arn = data.get("ResourceArn")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'resourceArn' failed to satisfy constraint: Member must not be null", 400)
    err, table_name = _policy_target_error(arn)
    if err:
        return err
    existing = _resource_policies.get(arn)
    err = _revision_error(data.get("ExpectedRevisionId"), existing, table_name)
    if err:
        return err
    if existing is None:
        return json_response({})
    _resource_policies.pop(arn, None)
    return json_response({"RevisionId": existing["RevisionId"]})


# ---------------------------------------------------------------------------
# Export / Import — local emulation. Exports write a JSON manifest + items
# to the target S3 bucket via the s3 service module; Imports read DYNAMODB_JSON
# from the source bucket. Implements the management-plane shape AWS returns.
# ---------------------------------------------------------------------------

def _export_arn(table_arn: str) -> str:
    return f"{table_arn}/export/{int(time.time() * 1000)}-{new_uuid()[:8]}"


def _import_arn(table_arn: str) -> str:
    """``<table arn>/import/<epoch millis>-<8 hex>``, the documented shape:
    ``arn:aws:dynamodb:us-east-1:ACCOUNT:table/target-table/import/01658528578619-c4d4e311``.
    """
    return f"{table_arn}/import/{int(time.time() * 1000):014d}-{new_uuid()[:8]}"


def _public(desc):
    return {k: v for k, v in desc.items() if not k.startswith("_")}


def _export_table_to_point_in_time(data):
    table_arn = data.get("TableArn")
    if not table_arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableArn' failed to satisfy constraint: Member must not be null", 400)
    fmt = data.get("ExportFormat") or "DYNAMODB_JSON"
    if fmt not in ("DYNAMODB_JSON", "ION"):
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{fmt}' at 'exportFormat' failed to satisfy constraint: "
            "Member must satisfy enum value set: [ION, DYNAMODB_JSON]", 400)
    table_name = _table_name_from_arn(table_arn)
    if not table_name or table_name not in _tables:
        return error_response_json("TableNotFoundException",
            f"Table not found: {table_arn}", 400)
    s3_bucket = data.get("S3Bucket")
    if not s3_bucket:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 's3Bucket' failed to satisfy constraint: Member must not be null", 400)
    export_type = data.get("ExportType") or "FULL_EXPORT"
    client_token = data.get("ClientToken")
    signature = json.dumps({k: v for k, v in data.items() if k != "ClientToken"}, sort_keys=True, default=str)
    # Idempotency: the same ClientToken returns the same export, or a conflict when the request differs.
    if client_token:
        for desc in _exports.values():
            if desc.get("ClientToken") == client_token:
                if desc.get("_signature", signature) != signature:
                    return error_response_json("ExportConflictException",
                        "Export conflict: Duplicate request detected with conflicting parameters", 400)
                return json_response({"ExportDescription": _public(desc)})
    if data.get("ExportTime") is not None:
        try:
            when = float(data["ExportTime"])
        except (TypeError, ValueError):
            when = _parse_iso_timestamp(data["ExportTime"])
        table = _tables[table_name]
        if when is None or when > time.time() or when < table.get("CreationDateTime", 0):
            return error_response_json("InvalidExportTimeException", "Export Time is invalid", 400)
        if table.get("_pitr") and when < _pitr_window(table)[0]:
            return error_response_json("InvalidExportTimeException",
                "Point in Time Recovery is not available for specified export time", 400)
    now = time.time()
    arn = _export_arn(table_arn)
    desc = {
        "ExportArn": arn,
        "ExportStatus": "IN_PROGRESS",
        "StartTime": now,
        "TableArn": table_arn,
        "TableId": _tables[table_name].get("TableId", new_uuid()),
        "S3Bucket": s3_bucket,
        "ExportFormat": fmt,
        "ExportType": export_type,
    }
    if data.get("ExportTime") is not None:
        desc["ExportTime"] = data["ExportTime"]
    if data.get("S3BucketOwner"):
        desc["S3BucketOwner"] = data["S3BucketOwner"]
    if data.get("S3Prefix"):
        desc["S3Prefix"] = data["S3Prefix"]
    if data.get("S3SseAlgorithm"):
        desc["S3SseAlgorithm"] = data["S3SseAlgorithm"]
    if data.get("S3SseKmsKeyId"):
        desc["S3SseKmsKeyId"] = data["S3SseKmsKeyId"]
    if client_token:
        desc["ClientToken"] = client_token
    desc["_signature"] = signature
    _exports[arn] = desc
    return json_response({"ExportDescription": _public(desc)})


def _describe_export(data):
    arn = data.get("ExportArn")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'exportArn' failed to satisfy constraint: Member must not be null", 400)
    desc = _exports.get(arn)
    if not desc:
        return error_response_json("ExportNotFoundException",
            f"Export not found: Export not found: {arn}", 400)
    if desc.get("ExportStatus") == "IN_PROGRESS" and (time.time() - desc.get("StartTime", 0)) >= _EXPORT_COMPLETE_AFTER_SEC:
        table_name = _table_name_from_arn(desc["TableArn"])
        table = _tables.get(table_name)
        if table:
            desc["ItemCount"] = len(table.get("items", {}))
            desc["BilledSizeBytes"] = table.get("TableSizeBytes", 0)
        desc["ExportStatus"] = "COMPLETED"
        desc["EndTime"] = time.time()
        desc["ExportManifest"] = f"AWSDynamoDB/{arn.split('/')[-1]}/manifest-summary.json"
    return json_response({"ExportDescription": _public(desc)})


def _list_exports(data):
    table_arn_filter = data.get("TableArn")
    max_results = data.get("MaxResults", 25)
    next_token = data.get("NextToken")
    summaries = []
    for desc in _exports.values():
        if table_arn_filter and desc.get("TableArn") != table_arn_filter:
            continue
        summaries.append({"ExportArn": desc["ExportArn"], "ExportStatus": desc["ExportStatus"], "ExportType": desc.get("ExportType", "FULL_EXPORT")})
    start = 0
    if next_token:
        try:
            start = int(next_token)
        except ValueError:
            start = 0
    page = summaries[start:start + max_results]
    resp = {"ExportSummaries": page}
    if start + max_results < len(summaries):
        resp["NextToken"] = str(start + max_results)
    return json_response(resp)


def _validate_csv_import_options(data):
    """``InputFormatOptions.Csv`` as the model bounds it.

    ``Delimiter`` is ``{"max": 1, "min": 1, "pattern": "[,;:|\\t ]"}``, and
    ``HeaderList`` names the attributes each column carries, so a blank or a
    repeat has no reading.
    """
    options = (data.get("InputFormatOptions") or {}).get("Csv")
    if not isinstance(options, dict):
        return None
    delimiter = options.get("Delimiter")
    if delimiter is not None and not _CSV_DELIMITER_RE.fullmatch(str(delimiter)):
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{delimiter}' at "
            "'inputFormatOptions.csv.delimiter' failed to satisfy constraint: "
            "Member must satisfy regular expression pattern: [,;:|\\t ]", 400)
    header = options.get("HeaderList")
    if header is None:
        return None
    if (not isinstance(header, list) or not header
            or any(not isinstance(name, str) or not name for name in header)
            or len(set(header)) != len(header)):
        return error_response_json(
            "ValidationException",
            "1 validation error detected: Value at 'inputFormatOptions.csv.headerList' "
            "failed to satisfy constraint: Member must contain distinct non-empty "
            "attribute names", 400)
    return None


def _drop_none(value):
    """AWS omits unset members; it never sends null."""
    if isinstance(value, dict):
        return {k: _drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_drop_none(v) for v in value]
    return value


def _import_description(desc):
    """The stored import without the result the grace window still holds back."""
    return _drop_none({k: v for k, v in desc.items() if not k.startswith("_")})


class _ImportFailed(Exception):
    """An import that cannot run, carrying the ``FailureCode`` it reports."""

    def __init__(self, code, message, *, table_created=True):
        super().__init__(message)
        self.code = code
        self.message = message
        # "Since the error was caught before the data was imported into the
        # table, a new DynamoDB table is not created."
        self.table_created = table_created


def _import_log_stream(import_arn):
    """The error stream of one import: log group ``/aws-dynamodb/imports``,
    stream ``<import id>/error`` where "The import ID is the last path element
    of the ImportArn field"."""
    from ministack.services import cloudwatch_logs as _cwl

    now_ms = int(time.time() * 1000)
    if _IMPORT_LOG_GROUP not in _cwl._log_groups:
        _cwl._log_groups[_IMPORT_LOG_GROUP] = {
            "arn": _cwl._make_group_arn(_IMPORT_LOG_GROUP),
            "creationTime": now_ms,
            "retentionInDays": None,
            "tags": {},
            "subscriptionFilters": {},
            "streams": {},
        }
    group = _cwl._log_groups[_IMPORT_LOG_GROUP]
    stream_name = f"{import_arn.rsplit('/', 1)[-1]}/error"
    if stream_name not in group["streams"]:
        group["streams"][stream_name] = {
            "events": [],
            "uploadSequenceToken": "1",
            "creationTime": now_ms,
            "firstEventTimestamp": None,
            "lastEventTimestamp": None,
            "lastIngestionTime": None,
        }
    return group["streams"][stream_name]


def _log_import_error(import_arn, bucket, key, item_index, message):
    """One item-level error, in the shape the documented log event carries:
    ``{"itemS3Pointer": {...}, "importArn": ..., "errorMessages": [...]}``."""
    from ministack.services import cloudwatch_logs as _cwl

    try:
        stream = _import_log_stream(import_arn)
    except Exception:
        logger.debug("DynamoDB import %s: error log unavailable", import_arn, exc_info=True)
        return
    ts = int(time.time() * 1000)
    _cwl._append_log_events(stream, [{
        "timestamp": ts,
        "message": json.dumps({
            "itemS3Pointer": {"bucket": bucket, "key": key, "itemIndex": item_index},
            "importArn": import_arn,
            "errorMessages": [message],
        }),
        "ingestionTime": ts,
    }])


def _import_source_objects(s3_source, compression):
    """``(key, bytes)`` for every object under the source prefix, key order.

    ``ProcessedSizeBytes`` counts what the import reads, and pricing "is based
    on the uncompressed size of the source data", so the caller measures the
    decompressed blob.
    """
    from ministack.services import s3 as s3_svc

    bucket_name = (s3_source or {}).get("S3Bucket")
    bucket = s3_svc._buckets.get(bucket_name)
    if bucket is None:
        raise _ImportFailed(
            "S3NoSuchBucket",
            "The specified bucket does not exist (Service: Amazon S3; Status Code: 404; "
            "Error Code: NoSuchBucket)",
            table_created=False)
    prefix = (s3_source or {}).get("S3KeyPrefix") or ""
    keys = sorted(key for key in bucket["objects"]
                  if key.startswith(prefix) and not key.endswith("/"))
    if not keys:
        raise _ImportFailed(
            "S3NoSuchKey",
            f"No objects were found under s3://{bucket_name}/{prefix}",
            table_created=False)
    objects = []
    for key in keys:
        raw = s3_svc._get_object_data(bucket_name, key)
        if raw is None:
            continue
        if compression == "GZIP":
            try:
                raw = gzip.decompress(raw)
            except OSError as exc:
                raise _ImportFailed("InputFormatError",
                                    f"{key} is not valid GZIP data: {exc}") from None
        objects.append((key, raw))
    return bucket_name, objects


def _import_csv_items(blob, options, attribute_types):
    """``(items, malformed_row_count)`` for one CSV object.

    "If this field is specified then the first line of each CSV file is treated
    as data instead of the header. If this field is not specified the the first
    line of each CSV file is treated as the header" (CsvOptions.HeaderList).
    A key column takes the type its AttributeDefinition declares; every other
    column is imported as a string, and an empty one is left off the item.
    """
    delimiter = options.get("Delimiter") or ","
    header = options.get("HeaderList")
    try:
        # utf-8-sig: a BOM would otherwise become part of the first header,
        # and every item would carry an attribute nothing can query.
        rows = list(csv.reader(io.StringIO(blob.decode("utf-8-sig")), delimiter=delimiter))
    except (UnicodeDecodeError, csv.Error) as exc:
        raise _ImportFailed("InputFormatError", f"The CSV source is malformed: {exc}") from None
    if not header:
        if not rows:
            return [], []
        header, rows = rows[0], rows[1:]
    items, malformed = [], []
    for index, row in enumerate(rows):
        if not any(cell.strip() for cell in row):
            continue
        if len(row) != len(header):
            malformed.append((index, f"CSV row has {len(row)} columns but the header "
                                     f"has {len(header)} columns"))
            continue
        item = {}
        for column, value in zip(header, row):
            if value == "":
                continue
            item[column] = {attribute_types.get(column, "S"): value}
        items.append((index, item))
    return items, malformed


def _import_dynamodb_json_items(blob):
    """``(items, malformed)`` for one DYNAMODB_JSON object: one
    ``{"Item": {...}}`` per line."""
    items, malformed = [], []
    for index, line in enumerate(blob.decode("utf-8", errors="replace").splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            malformed.append((index, f"The item is not valid JSON: {exc}"))
            continue
        item = record.get("Item") if isinstance(record, dict) else None
        if isinstance(item, dict):
            items.append((index, item))
        else:
            malformed.append((index, "The item is not in DYNAMODB_JSON format"))
    return items, malformed


def _drop_import_table(table_name):
    """Undo the table a failed import created, through the service's own path."""
    try:
        _delete_table({"TableName": table_name})
    except Exception:
        logger.debug("DynamoDB import: could not drop %s", table_name, exc_info=True)


def _run_import(import_arn, table_name):
    """Read the source and write its items, updating the description as it goes.

    Runs on a background thread with the submitting request's account and
    region snapshotted, so ``DescribeImport`` reports the counters climbing
    the way a real import does.
    """
    if _IMPORT_COMPLETE_AFTER_SEC > 0:
        time.sleep(_IMPORT_COMPLETE_AFTER_SEC)
    desc = _imports.get(import_arn)
    if not desc or desc.get("ImportStatus") != "IN_PROGRESS":
        return
    compression = desc.get("InputCompressionType") or "NONE"
    try:
        if compression not in ("NONE", "GZIP"):
            raise _ImportFailed(
                "InputCompressionTypeNotSupported",
                f"{compression} decompression needs a library MiniStack does not ship; "
                "use NONE or GZIP", table_created=False)
        if desc["InputFormat"] == "ION":
            raise _ImportFailed(
                "InputFormatNotSupported",
                "ION parsing needs a library MiniStack does not ship; "
                "use CSV or DYNAMODB_JSON", table_created=False)
        attribute_types = {
            defn.get("AttributeName"): defn.get("AttributeType", "S")
            for defn in (desc.get("TableCreationParameters") or {}).get(
                "AttributeDefinitions", [])
            if defn.get("AttributeName")
        }
        options = (desc.get("InputFormatOptions") or {}).get("Csv") or {}
        bucket_name, objects = _import_source_objects(desc.get("S3BucketSource"), compression)
        for key, blob in objects:
            desc["ProcessedSizeBytes"] += len(blob)
            try:
                if desc["InputFormat"] == "CSV":
                    items, malformed = _import_csv_items(blob, options, attribute_types)
                else:
                    items, malformed = _import_dynamodb_json_items(blob)
            except _ImportFailed as unreadable:
                # "If the Amazon S3 object itself is malformed ... we may skip
                # processing the remaining portion of the object."
                desc["ErrorCount"] += 1
                _log_import_error(import_arn, bucket_name, key, 0, unreadable.message)
                continue
            for index, reason in malformed:
                desc["ProcessedItemCount"] += 1
                desc["ErrorCount"] += 1
                _log_import_error(import_arn, bucket_name, key, index, reason)
            for index, item in items:
                desc["ProcessedItemCount"] += 1
                status, _headers, body = _put_item({"TableName": table_name, "Item": item})
                if status == 200:
                    # Counts loads, not the table's ItemCount: "the number of
                    # items processed in the import table description will not
                    # match the number of items in the target table".
                    desc["ImportedItemCount"] += 1
                else:
                    desc["ErrorCount"] += 1
                    _log_import_error(import_arn, bucket_name, key, index,
                                      _import_error_message(body))
    except _ImportFailed as failure:
        if not failure.table_created:
            _drop_import_table(table_name)
        _finish_import(desc, "FAILED", failure.code, failure.message)
        return
    except Exception:
        logger.exception("DynamoDB import %s crashed", import_arn)
        _finish_import(desc, "FAILED", "InternalServerError",
                       "Internal Failure. Please try your request again.")
        return

    if desc["ErrorCount"]:
        # "At the end of job, the import status is set to FAILED with a
        # FailureCode, ItemValidationError and the FailureMessage ..."
        _finish_import(
            desc, "FAILED", "ItemValidationError",
            "Some of the items failed validation checks and were not imported. "
            "Please check CloudWatch error logs for more details.")
        return
    _finish_import(desc, "COMPLETED")


def _import_error_message(body):
    """The message of the error response ``_put_item`` answered."""
    try:
        return json.loads(body.decode("utf-8")).get("message", "")
    except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
        return ""


def _finish_import(desc, status, failure_code=None, failure_message=None):
    desc["ImportStatus"] = status
    desc["EndTime"] = int(time.time())
    if failure_code:
        desc["FailureCode"] = failure_code
        desc["FailureMessage"] = failure_message


def _import_table(data):
    s3_source = data.get("S3BucketSource")
    fmt = data.get("InputFormat")
    table_params = data.get("TableCreationParameters")
    if not s3_source:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 's3BucketSource' failed to satisfy constraint: Member must not be null", 400)
    if not fmt:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'inputFormat' failed to satisfy constraint: Member must not be null", 400)
    if fmt not in ("CSV", "DYNAMODB_JSON", "ION"):
        return error_response_json("ValidationException",
            f"Invalid InputFormat: {fmt}. Valid values: CSV, DYNAMODB_JSON, ION", 400)
    if fmt == "CSV":
        err = _validate_csv_import_options(data)
        if err:
            return err
    if not table_params:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableCreationParameters' failed to satisfy constraint: Member must not be null", 400)
    table_name = table_params.get("TableName")
    if not table_name:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableCreationParameters.tableName' failed to satisfy constraint: Member must not be null", 400)
    if table_name in _tables:
        return error_response_json("ResourceInUseException",
            f"Table already exists: {table_name}", 400)
    client_token = data.get("ClientToken")
    if client_token:
        for desc in _imports.values():
            if desc.get("ClientToken") == client_token:
                return json_response({"ImportTableDescription": _import_description(desc)})
    running = sum(1 for desc in _imports.values()
                  if desc.get("ImportStatus") == "IN_PROGRESS")
    if running >= _IMPORT_CONCURRENCY_LIMIT:
        return error_response_json(
            "LimitExceededException",
            f"Subscriber limit exceeded: There is a limit of "
            f"{_IMPORT_CONCURRENCY_LIMIT} concurrent import jobs per account", 400)
    # Create the destination table from TableCreationParameters.
    create_req = dict(table_params)
    status, _, body = _create_table(create_req)
    if status != 200:
        return status, {"Content-Type": "application/x-amz-json-1.0"}, body
    table_arn = _tables[table_name]["TableArn"]
    table_id = _tables[table_name].get("TableId")
    arn = _import_arn(table_arn)
    now = int(time.time())
    desc = {
        "ImportArn": arn,
        "ImportStatus": "IN_PROGRESS",
        "TableArn": table_arn,
        "TableId": table_id,
        "S3BucketSource": s3_source,
        "CloudWatchLogGroupArn": (
            f"arn:aws:logs:{get_region()}:{get_account_id()}:log-group:{_IMPORT_LOG_GROUP}:*"),
        "InputFormat": fmt,
        "InputCompressionType": data.get("InputCompressionType") or "NONE",
        "StartTime": now,
        "ProcessedSizeBytes": 0,
        "ProcessedItemCount": 0,
        "ImportedItemCount": 0,
        "ErrorCount": 0,
        "TableCreationParameters": table_params,
    }
    if data.get("InputFormatOptions"):
        desc["InputFormatOptions"] = data["InputFormatOptions"]
    if client_token:
        desc["ClientToken"] = client_token
    _imports[arn] = desc
    # spawn_background snapshots this request's account and region.
    spawn_background(_run_import, arn, table_name, thread_name="ministack-ddb-import")
    return json_response({"ImportTableDescription": _import_description(desc)})


def _describe_import(data):
    arn = data.get("ImportArn")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'importArn' failed to satisfy constraint: Member must not be null", 400)
    desc = _imports.get(arn)
    if not desc:
        return error_response_json("ImportNotFoundException",
            f"Import not found: Import with arn: {arn} doesn't exist", 400)
    # An import restored from a snapshot has no worker behind it.
    if (desc.get("ImportStatus") == "IN_PROGRESS" and desc.get("_orphaned")
            and (time.time() - desc.get("StartTime", 0)) >= _IMPORT_COMPLETE_AFTER_SEC):
        _finish_import(desc, "FAILED", "InternalServerError",
                       "Internal Failure. Please try your request again.")
    return json_response({"ImportTableDescription": _import_description(desc)})


def _list_imports(data):
    table_arn_filter = data.get("TableArn")
    page_size = data.get("PageSize", 25)
    next_token = data.get("NextToken")
    summaries = []
    for desc in _imports.values():
        if table_arn_filter and desc.get("TableArn") != table_arn_filter:
            continue
        summaries.append(_drop_none({
            "ImportArn": desc["ImportArn"],
            "ImportStatus": desc["ImportStatus"],
            "TableArn": desc.get("TableArn"),
            "S3BucketSource": desc.get("S3BucketSource"),
            "CloudWatchLogGroupArn": desc.get("CloudWatchLogGroupArn"),
            "InputFormat": desc.get("InputFormat"),
            "StartTime": desc.get("StartTime"),
            "EndTime": desc.get("EndTime"),
        }))
    start = 0
    if next_token:
        try:
            start = int(next_token)
        except ValueError:
            start = 0
    page = summaries[start:start + page_size]
    resp = {"ImportSummaryList": page}
    if start + page_size < len(summaries):
        resp["NextToken"] = str(start + page_size)
    return json_response(resp)


# ---------------------------------------------------------------------------
# Backups — local emulation. CreateBackup snapshots the table; Restore re-creates
# the table from the snapshot. Shapes verified against botocore service-2.json.
# ---------------------------------------------------------------------------

def _backup_arn(table_name: str, backup_name: str) -> str:
    return (
        f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{table_name}/"
        f"backup/{int(time.time() * 1000)}-{new_uuid()[:8]}"
    )


def _create_backup(data):
    raw = data.get("TableName")
    if not raw:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null", 400)
    name = _normalize_table_name(raw)
    if name not in _tables:
        return error_response_json("TableNotFoundException", f"Table not found: {raw}", 400)
    backup_name = data.get("BackupName")
    if not backup_name:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'backupName' failed to satisfy constraint: Member must not be null", 400)
    table = _tables[name]
    arn = _backup_arn(name, backup_name)
    now = time.time()
    details = {
        "BackupArn": arn,
        "BackupName": backup_name,
        "BackupCreationDateTime": now,
        "BackupStatus": "AVAILABLE",
        "BackupType": "USER",
        "BackupSizeBytes": table.get("TableSizeBytes", 0),
    }
    desc = {
        "BackupDetails": details,
        "SourceTableDetails": {
            "TableName": name,
            "TableId": table.get("TableId"),
            "TableArn": table.get("TableArn"),
            "TableSizeBytes": table.get("TableSizeBytes", 0),
            "KeySchema": table.get("KeySchema", []),
            "TableCreationDateTime": table.get("CreationDateTime"),
            "ProvisionedThroughput": table.get("ProvisionedThroughput", {}),
            "ItemCount": table.get("ItemCount", 0),
            "BillingMode": table.get("BillingModeSummary", {}).get("BillingMode", "PROVISIONED"),
        },
        "SourceTableFeatureDetails": {
            "LocalSecondaryIndexes": table.get("LocalSecondaryIndexes", []),
            "GlobalSecondaryIndexes": [{k: v for k, v in g.items() if not k.startswith("_")}
                                       for g in table.get("GlobalSecondaryIndexes", [])],
            "StreamDescription": table.get("StreamSpecification"),
            "TimeToLiveDescription": {k: v for k, v in (_ttl_settings.get(name) or {}).items() if not k.startswith("_")} or None,
            "SSEDescription": table.get("SSEDescription"),
        },
        # Stash a deep snapshot of the items so Restore can rebuild the table.
        "_items_snapshot": copy.deepcopy(dict(table.get("items", {}))),
        "_attribute_definitions": copy.deepcopy(table.get("AttributeDefinitions", [])),
    }
    if table.get("VectorIndexes"):
        desc["SourceTableFeatureDetails"]["VectorIndexes"] = [_vector_index_info(v) for v in table["VectorIndexes"]]
    _backups[arn] = desc
    return json_response({"BackupDetails": details})


def _describe_backup(data):
    arn = data.get("BackupArn")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'backupArn' failed to satisfy constraint: Member must not be null", 400)
    desc = _backups.get(arn)
    if not desc:
        return error_response_json("BackupNotFoundException", f"Backup not found: {arn}", 400)
    # Strip the internal items snapshot from the wire response.
    public = {k: v for k, v in desc.items() if not k.startswith("_")}
    return json_response({"BackupDescription": _drop_none(public)})


def _delete_backup(data):
    arn = data.get("BackupArn")
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'backupArn' failed to satisfy constraint: Member must not be null", 400)
    desc = _backups.get(arn)
    if not desc:
        return error_response_json("BackupNotFoundException", f"Backup not found: {arn}", 400)
    if any((t.get("RestoreSummary") or {}).get("SourceBackupArn") == arn and _restoring(t) for t in _tables.values()):
        return error_response_json("BackupInUseException", f"Backup is being used to restore table: {arn}", 400)
    _backups.pop(arn, None)
    public = {k: v for k, v in desc.items() if not k.startswith("_")}
    public["BackupDetails"] = {**public["BackupDetails"], "BackupStatus": "DELETED"}
    return json_response({"BackupDescription": _drop_none(public)})


def _list_backups(data):
    table_filter = _normalize_table_name(data.get("TableName") or "")
    limit = data.get("Limit", 100)
    next_token = data.get("ExclusiveStartBackupArn")
    summaries = []
    for arn, desc in _backups.items():
        src = desc.get("SourceTableDetails", {})
        if table_filter and src.get("TableName") != table_filter:
            continue
        details = desc["BackupDetails"]
        summaries.append({
            "TableName": src.get("TableName"),
            "TableId": src.get("TableId"),
            "TableArn": src.get("TableArn"),
            "BackupArn": arn,
            "BackupName": details["BackupName"],
            "BackupCreationDateTime": details["BackupCreationDateTime"],
            "BackupStatus": details["BackupStatus"],
            "BackupType": details["BackupType"],
            "BackupSizeBytes": details["BackupSizeBytes"],
        })
    start = 0
    if next_token:
        for i, s in enumerate(summaries):
            if s["BackupArn"] == next_token:
                start = i + 1
                break
    page = summaries[start:start + limit]
    resp = {"BackupSummaries": page}
    if start + limit < len(summaries) and page:
        resp["LastEvaluatedBackupArn"] = page[-1]["BackupArn"]
    return json_response(resp)


def _restore_table_from_backup(data):
    target = data.get("TargetTableName")
    arn = data.get("BackupArn")
    if not target:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'targetTableName' failed to satisfy constraint: Member must not be null", 400)
    if not arn:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'backupArn' failed to satisfy constraint: Member must not be null", 400)
    desc = _backups.get(arn)
    if not desc:
        return error_response_json("BackupNotFoundException", f"Backup not found: {arn}", 400)
    if target in _tables:
        if _restoring(_tables[target]):
            return error_response_json("TableInUseException",
                f"Table: {target} is already being restored from backup: {arn}", 400)
        return error_response_json("TableAlreadyExistsException", f"Table already exists: {target}", 400)
    src = desc.get("SourceTableDetails", {})
    feat = desc.get("SourceTableFeatureDetails", {})
    attr_defs = desc.get("_attribute_definitions") or _tables.get(src.get("TableName"), {}).get("AttributeDefinitions", [])
    create_req = _restore_create_request(
        target, src.get("KeySchema", []), attr_defs,
        data.get("BillingModeOverride") or src.get("BillingMode", "PROVISIONED"),
        src.get("ProvisionedThroughput"), data,
        feat.get("GlobalSecondaryIndexes"), feat.get("LocalSecondaryIndexes"), feat.get("VectorIndexes"))
    status, _, body = _create_table(create_req)
    if status != 200:
        return status, {"Content-Type": "application/x-amz-json-1.0"}, body
    # Restore items.
    snap = desc.get("_items_snapshot") or {}
    _tables[target]["items"] = defaultdict(dict, copy.deepcopy(snap))
    _items_replaced(_tables[target])
    # AWS attaches a RestoreSummary to the response — clients (Terraform, the
    # AWS SDK) read SourceBackupArn / RestoreInProgress to track the restore.
    _start_restore(_tables[target], {
        "SourceBackupArn": arn,
        "SourceTableArn": src.get("TableArn") or _tables[target].get("TableArn", ""),
        "RestoreDateTime": int(time.time()),
    })
    return json_response({"TableDescription": _table_description(target)})


# A restore is CREATING for a moment before the table is ACTIVE (AWS takes minutes).
_RESTORE_COMPLETE_AFTER_SEC = 2.0


def _start_restore(table, summary):
    table["TableStatus"] = "CREATING"
    table["_restoring_until"] = time.time() + _RESTORE_COMPLETE_AFTER_SEC
    table["RestoreSummary"] = {**summary, "RestoreInProgress": True}


def _restoring(table) -> bool:
    """Whether a restore into the table is still running; one that has finished leaves it ACTIVE."""
    until = table.get("_restoring_until")
    if until is None:
        return False
    if time.time() < until:
        return True
    table.pop("_restoring_until", None)
    table["TableStatus"] = "ACTIVE"
    table["RestoreSummary"]["RestoreInProgress"] = False
    return False


def _iso_restore_time(ts):
    """A time as a restore refusal quotes it: milliseconds only when there are some."""
    millis = round(ts * 1000)
    text = datetime.datetime.fromtimestamp(millis // 1000, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return text + (f".{millis % 1000:03d}" if millis % 1000 else "") + "Z"


def _parse_iso_timestamp(value):
    try:
        return datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _restore_table_to_point_in_time(data):
    src_name = data.get("SourceTableName") or _normalize_table_name(data.get("SourceTableArn") or "")
    target = data.get("TargetTableName")
    if not target:
        return error_response_json("ValidationException",
            "1 validation error detected: Value null at 'targetTableName' failed to satisfy constraint: Member must not be null", 400)
    use_latest = bool(data.get("UseLatestRestorableTime"))
    requested = data.get("RestoreDateTime")
    if use_latest and requested is not None:
        return error_response_json("ValidationException",
            "Invalid Request: Both RestoreDateTime and UseLatestRestorableTime cannot be set for point-in-time restore "
            "request. Please specify either RestoreDateTime time or UseLatestRestorableTime", 400)
    if not use_latest and requested is None:
        return error_response_json("ValidationException",
            "Invalid Request: Either one of RestoreDateTime or UseLatestRestorableTime must be specified, but not both", 400)
    if not src_name or src_name not in _tables:
        return error_response_json("TableNotFoundException", f"Table not found: {src_name}", 400)
    src = _tables[src_name]
    if not _pitr_settings.get(src_name) or src.get("_pitr") is None:
        return error_response_json("PointInTimeRecoveryUnavailableException",
            f"Point in time recovery is not enabled for table '{src_name}'", 400)
    now = time.time()
    earliest, latest = _pitr_window(src, now)
    if use_latest:
        when = latest
    else:
        try:
            when = float(requested)
        except (TypeError, ValueError):
            when = _parse_iso_timestamp(requested)
        if when is None or when < earliest or when > now:
            shown = _iso_restore_time(when) if when is not None else requested
            return error_response_json("InvalidRestoreTimeException",
                f"RestoreDateTime '{shown}' must be within EarliestRestorableDateTime '{_iso_restore_time(earliest)}' "
                f"and LatestRestorableDateTime '{_iso_restore_time(latest)}' for table '{src_name}'", 400)
    if target in _tables:
        if _restoring(_tables[target]):
            return error_response_json("TableInUseException",
                f"Table is in the process of being created: {target}", 400)
        return error_response_json("TableAlreadyExistsException", f"Table already exists: {target}", 400)
    create_req = _restore_create_request(
        target, src.get("KeySchema", []), src.get("AttributeDefinitions", []),
        data.get("BillingModeOverride") or src.get("BillingModeSummary", {}).get("BillingMode", "PROVISIONED"),
        src.get("ProvisionedThroughput"), data,
        src.get("GlobalSecondaryIndexes"), src.get("LocalSecondaryIndexes"),
        [_vector_index_info(v) for v in src.get("VectorIndexes") or []])
    status, _, body = _create_table(create_req)
    if status != 200:
        return status, {"Content-Type": "application/x-amz-json-1.0"}, body
    _tables[target]["items"] = defaultdict(dict, _pitr_items_at(src, when))
    _items_replaced(_tables[target])
    _start_restore(_tables[target], {"SourceTableArn": src["TableArn"], "RestoreDateTime": when})
    return json_response({"TableDescription": _table_description(target)})


# ---------------------------------------------------------------------------
# Account-level — DescribeLimits.
# ---------------------------------------------------------------------------

def _describe_limits(data):
    return json_response({
        "AccountMaxReadCapacityUnits": 80000,
        "AccountMaxWriteCapacityUnits": 80000,
        "TableMaxReadCapacityUnits": 40000,
        "TableMaxWriteCapacityUnits": 40000,
    })


# ---------------------------------------------------------------------------
# Expression tokenizer
# ---------------------------------------------------------------------------

def _tokenize(expr):
    tokens = []
    i = 0
    n = len(expr)
    while i < n:
        c = expr[i]
        if c.isspace():
            i += 1
        elif c == '(':
            tokens.append(('LPAREN', '('));  i += 1
        elif c == ')':
            tokens.append(('RPAREN', ')'));  i += 1
        elif c == '[':
            tokens.append(('LBRACKET', '['));  i += 1
        elif c == ']':
            tokens.append(('RBRACKET', ']'));  i += 1
        elif c == ',':
            tokens.append(('COMMA', ','));  i += 1
        elif c == '.':
            tokens.append(('DOT', '.'));  i += 1
        elif c == '+':
            tokens.append(('PLUS', '+'));  i += 1
        elif c == '-':
            tokens.append(('MINUS', '-'));  i += 1
        elif c == '=':
            tokens.append(('EQ', '='));  i += 1
        elif c == '<':
            if i + 1 < n and expr[i + 1] == '>':
                tokens.append(('NE', '<>'));  i += 2
            elif i + 1 < n and expr[i + 1] == '=':
                tokens.append(('LE', '<='));  i += 2
            else:
                tokens.append(('LT', '<'));  i += 1
        elif c == '>':
            if i + 1 < n and expr[i + 1] == '=':
                tokens.append(('GE', '>='));  i += 2
            else:
                tokens.append(('GT', '>'));  i += 1
        elif c == ':':
            j = i + 1
            while j < n and (expr[j].isalnum() or expr[j] == '_'):
                j += 1
            tokens.append(('VALUE_REF', expr[i:j]));  i = j
        elif c == '#':
            j = i + 1
            while j < n and (expr[j].isalnum() or expr[j] == '_'):
                j += 1
            tokens.append(('NAME_REF', expr[i:j]));  i = j
        elif c.isdigit():
            j = i
            while j < n and (expr[j].isdigit() or expr[j] == '.'):
                j += 1
            tokens.append(('NUMBER', expr[i:j]));  i = j
        elif c.isalpha() or c == '_':
            j = i
            while j < n and (expr[j].isalnum() or expr[j] == '_'):
                j += 1
            tokens.append(('IDENT', expr[i:j]));  i = j
        else:
            i += 1
    tokens.append(('EOF', ''))
    return tokens


# ---------------------------------------------------------------------------
# Condition / filter expression evaluator (recursive descent)
# ---------------------------------------------------------------------------

class _ExprEval:
    __slots__ = ('tokens', 'pos', 'item', 'av', 'an')

    def __init__(self, tokens, item, attr_values, attr_names):
        self.tokens = tokens
        self.pos = 0
        self.item = item
        self.av = attr_values
        self.an = attr_names

    def peek(self, offset=0):
        p = self.pos + offset
        return self.tokens[p] if p < len(self.tokens) else ('EOF', '')

    def advance(self):
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def expect(self, ttype):
        tok = self.advance()
        if tok[0] != ttype:
            raise ValueError(f"Expected {ttype}, got {tok}")
        return tok

    def _is_kw(self, kw):
        t = self.peek()
        return t[0] == 'IDENT' and t[1].upper() == kw

    def evaluate(self):
        return self._or_expr()

    def _or_expr(self):
        left = self._and_expr()
        while self._is_kw('OR'):
            self.advance()
            right = self._and_expr()
            left = left or right
        return left

    def _and_expr(self):
        left = self._not_expr()
        while self._is_kw('AND'):
            self.advance()
            right = self._not_expr()
            left = left and right
        return left

    def _not_expr(self):
        if self._is_kw('NOT'):
            self.advance()
            return not self._not_expr()
        return self._primary()

    def _primary(self):
        tok = self.peek()
        if tok[0] == 'LPAREN':
            self.advance()
            result = self._or_expr()
            self.expect('RPAREN')
            return result

        if tok[0] == 'IDENT':
            fn = tok[1].lower()
            if fn == 'attribute_exists' and self.peek(1)[0] == 'LPAREN':
                return self._fn_attr_exists(True)
            if fn == 'attribute_not_exists' and self.peek(1)[0] == 'LPAREN':
                return self._fn_attr_exists(False)
            if fn == 'attribute_type' and self.peek(1)[0] == 'LPAREN':
                return self._fn_attr_type()
            if fn == 'begins_with' and self.peek(1)[0] == 'LPAREN':
                return self._fn_begins_with()
            if fn == 'contains' and self.peek(1)[0] == 'LPAREN':
                return self._fn_contains()

        left = self._operand()
        tok = self.peek()

        if tok[0] in ('EQ', 'NE', 'LT', 'GT', 'LE', 'GE'):
            op = self.advance()[1]
            right = self._operand()
            return _compare_ddb(left, op, right)

        if self._is_kw('BETWEEN'):
            self.advance()
            low = self._operand()
            if self._is_kw('AND'):
                self.advance()
            high = self._operand()
            return _compare_ddb(low, '<=', left) and _compare_ddb(left, '<=', high)

        if self._is_kw('IN'):
            self.advance()
            self.expect('LPAREN')
            values = [self._operand()]
            while self.peek()[0] == 'COMMA':
                self.advance()
                values.append(self._operand())
            self.expect('RPAREN')
            return any(_compare_ddb(left, '=', v) for v in values)

        return left is not None

    def _operand(self):
        tok = self.peek()
        if tok[0] == 'IDENT' and tok[1].lower() == 'size' and self.peek(1)[0] == 'LPAREN':
            return self._fn_size()
        if tok[0] == 'VALUE_REF':
            self.advance()
            return self.av.get(tok[1])
        path = self._parse_path()
        return _get_at_path(self.item, path)

    def _parse_path(self):
        parts = []
        tok = self.peek()
        if tok[0] == 'NAME_REF':
            self.advance()
            parts.append(self.an.get(tok[1], tok[1]))
        elif tok[0] == 'IDENT':
            self.advance()
            parts.append(tok[1])
        else:
            return parts
        while True:
            if self.peek()[0] == 'DOT':
                self.advance()
                tok = self.peek()
                if tok[0] == 'NAME_REF':
                    self.advance();  parts.append(self.an.get(tok[1], tok[1]))
                elif tok[0] == 'IDENT':
                    self.advance();  parts.append(tok[1])
                else:
                    break
            elif self.peek()[0] == 'LBRACKET':
                self.advance()
                idx = self.expect('NUMBER')
                parts.append(int(idx[1]))
                self.expect('RBRACKET')
            else:
                break
        return parts

    # --- built-in functions ---

    def _fn_attr_exists(self, should_exist):
        self.advance();  self.expect('LPAREN')
        path = self._parse_path()
        self.expect('RPAREN')
        exists = _get_at_path(self.item, path) is not None
        return exists if should_exist else not exists

    def _fn_attr_type(self):
        self.advance();  self.expect('LPAREN')
        path = self._parse_path()
        self.expect('COMMA')
        type_val = self._operand()
        self.expect('RPAREN')
        attr = _get_at_path(self.item, path)
        if attr is None or type_val is None:
            return False
        return _ddb_type(attr) == (type_val.get("S", "") if isinstance(type_val, dict) else "")

    def _fn_begins_with(self):
        self.advance();  self.expect('LPAREN')
        path = self._parse_path()
        self.expect('COMMA')
        substr = self._operand()
        self.expect('RPAREN')
        attr = _get_at_path(self.item, path)
        if attr is None or substr is None:
            return False
        if "S" in attr and "S" in substr:
            return attr["S"].startswith(substr["S"])
        if "B" in attr and "B" in substr:
            import base64
            def _b(v):
                if isinstance(v, bytes):
                    return v
                try:
                    return base64.b64decode(v)
                except Exception:
                    return v.encode("latin-1") if isinstance(v, str) else b""
            return _b(attr["B"]).startswith(_b(substr["B"]))
        # AWS rejects begins_with on a non-string/binary operand. The caller's
        # error wrapper prepends "Invalid <slot>:". Report the operand's type
        # (first key of the AttributeValue map: N, BOOL, NULL, …).
        op_type = next(iter(substr.keys())) if isinstance(substr, dict) and substr else "?"
        raise ValueError(f"Incorrect operand type for operator or function; operator or function: begins_with, operand type: {op_type}")

    def _fn_contains(self):
        self.advance();  self.expect('LPAREN')
        # Capture raw position so we can detect `contains(x, x)` with identical
        # path and operand — AWS rejects that as "operands must be distinct".
        path_start = self.pos
        path = self._parse_path()
        self.expect('COMMA')
        operand_start = self.pos
        val = self._operand()
        self.expect('RPAREN')
        # Cheap structural check: same token sequence for path and operand.
        path_tokens = self.tokens[path_start:operand_start - 1]
        operand_tokens = self.tokens[operand_start:self.pos - 1]
        if path_tokens == operand_tokens and path_tokens:
            # AWS reports the alias-resolved path. `path` is the parser's
            # resolved component list (e.g. ['data'] for #a -> data).
            try:
                path_text = ".".join(str(c) for c in path) if isinstance(path, list) else str(path)
            except Exception:
                path_text = "".join(t for t in path_tokens)
            raise ValueError(f"Invalid ConditionExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: contains, first operand: [{path_text}]")
        attr = _get_at_path(self.item, path)
        if attr is None or val is None:
            return False
        if "S" in attr and "S" in val:
            return val["S"] in attr["S"]
        if "SS" in attr and "S" in val:
            return val["S"] in attr["SS"]
        if "NS" in attr and "N" in val:
            return val["N"] in attr["NS"]
        if "BS" in attr and "B" in val:
            return val["B"] in attr["BS"]
        if "L" in attr:
            return any(_ddb_equals(e, val) for e in attr["L"])
        return False

    def _fn_size(self):
        self.advance();  self.expect('LPAREN')
        path = self._parse_path()
        self.expect('RPAREN')
        attr = _get_at_path(self.item, path)
        if attr is None:
            return None
        return {"N": str(_ddb_size(attr))}


_DDB_EXPR_FUNCTIONS = {
    "attribute_exists", "attribute_not_exists", "attribute_type",
    "begins_with", "contains", "size", "if_not_exists", "list_append",
}


def _check_reserved_keyword_usage(tokens) -> str | None:
    """AWS rejects any bare identifier in an expression that matches one of
    its system keywords; the user must alias the name with `#alias`. Detect
    by scanning IDENT tokens that aren't a known function name."""
    for tok in tokens:
        if tok[0] != "IDENT":
            continue
        name = tok[1]
        # Built-in functions and the logical/comparison operators are NOT
        # identifiers in user-name position.
        if name.lower() in _DDB_EXPR_FUNCTIONS:
            continue
        if name.upper() in ("AND", "OR", "NOT", "BETWEEN", "IN"):
            continue
        if name.upper() in AWS_KEYWORDS:
            return f"Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: {name}"
    return None


def _check_redundant_parens(tokens, slot: str = "ConditionExpression") -> str | None:
    """AWS rejects ConditionExpression / FilterExpression / KeyConditionExpression
    that contain redundant parentheses. The unambiguous, low-false-positive
    detection rule: an LPAREN whose immediately-following token is another
    LPAREN whose matching RPAREN is followed directly by the outer RPAREN —
    i.e. the `((expr))` pattern.

    Returns the AWS-canonical error string (`"Invalid <slot>: The expression
    has redundant parentheses;"`) when redundancy is detected, or None when
    the expression is fine.
    """
    n = len(tokens)
    for i in range(n - 1):
        if tokens[i][0] == 'LPAREN' and tokens[i + 1][0] == 'LPAREN':
            # Find matching RPAREN for the INNER LPAREN.
            depth = 0
            inner_end = None
            for j in range(i + 1, n):
                if tokens[j][0] == 'LPAREN':
                    depth += 1
                elif tokens[j][0] == 'RPAREN':
                    depth -= 1
                    if depth == 0:
                        inner_end = j
                        break
            if inner_end is not None and inner_end + 1 < n and tokens[inner_end + 1][0] == 'RPAREN':
                return f"Invalid {slot}: The expression has redundant parentheses;"
    return None


_COND_TOKEN_RE = re.compile(
    r"\s*(?:(?P<op><>|<=|>=|[=<>(),.\[\]])|(?P<name>#?[A-Za-z0-9_]+)|(?P<value>:[A-Za-z0-9_]+)|(?P<other>\S))")
_COND_COMPARATORS = {"=", "<>", "<", "<=", ">", ">="}
_COND_KEYWORDS = {"AND", "OR", "NOT", "BETWEEN", "IN"}


class _ConditionSyntaxError(Exception):
    pass


def _condition_syntax_error(expr: str, slot: str) -> str | None:
    """Grammar check of a condition, in one pass. Reports the token DynamoDB stops at and the text
    from the token before it to the token after it; any other fault is left to the evaluator."""
    tokens = []
    for m in _COND_TOKEN_RE.finditer(expr):
        if m.group("other"):
            return None
        group = "op" if m.group("op") else ("value" if m.group("value") else "name")
        text = m.group(group)
        kind = text.upper() if group == "name" and text.upper() in _COND_KEYWORDS else group
        tokens.append((kind, text, m.start(group), m.end(group)))
    pos = 0

    def peek(offset=0):
        i = pos + offset
        return tokens[i] if i < len(tokens) else ("EOF", "<EOF>", len(expr), len(expr))

    def fail():
        start = tokens[pos - 1][2] if pos > 0 else (tokens[pos][2] if pos < len(tokens) else len(expr))
        end = tokens[pos + 1][3] if pos + 1 < len(tokens) else (tokens[pos][3] if pos < len(tokens) else len(expr))
        raise _ConditionSyntaxError(f'Invalid {slot}: Syntax error; token: "{peek()[1]}", near: "{expr[start:end]}"')

    def take(kind=None, text=None):
        nonlocal pos
        tok = peek()
        if (kind and tok[0] != kind) or (text and tok[1] != text):
            fail()
        pos += 1
        return tok

    def path():
        if peek()[0] != "name" or peek()[1][0].isdigit():
            fail()
        take()
        while peek()[1] in (".", "["):
            if take()[1] == ".":
                take("name")
            else:
                if not peek()[1].isdigit():
                    fail()
                take()
                take("op", "]")

    def operand():
        tok = peek()
        if tok[0] == "value":
            take()
        elif tok[0] == "name" and peek(1)[1] == "(":
            take()
            arguments()
        else:
            path()

    def arguments():
        take("op", "(")
        operand()
        while peek()[1] == ",":
            take()
            operand()
        take("op", ")")

    def atom():
        tok = peek()
        if tok[1] == "(":
            take()
            disjunction()
            take("op", ")")
            return
        if tok[0] == "name" and peek(1)[1] == "(" and tok[1].lower() != "size":
            take()
            arguments()
            return
        operand()
        nxt = peek()
        if nxt[1] in _COND_COMPARATORS:
            take()
            operand()
        elif nxt[0] == "BETWEEN":
            take()
            operand()
            take("AND")
            operand()
        elif nxt[0] == "IN":
            take()
            arguments()
        else:
            fail()

    def negation():
        if peek()[0] == "NOT":
            take()
            negation()
        else:
            atom()

    def conjunction():
        negation()
        while peek()[0] == "AND":
            take()
            negation()

    def disjunction():
        conjunction()
        while peek()[0] == "OR":
            take()
            conjunction()

    try:
        disjunction()
        if pos < len(tokens):
            fail()
    except _ConditionSyntaxError as exc:
        return str(exc)
    return None


_UPDATE_TOKEN_RE = re.compile(
    r"\s*(?:(?P<op>[=(),.\[\]+-])|(?P<name>#?[A-Za-z0-9_]+)|(?P<value>:[A-Za-z0-9_]+)|(?P<other>\S))")
_UPDATE_CLAUSES = {"SET", "REMOVE", "ADD", "DELETE"}


def _update_syntax_error(expr: str) -> str | None:
    """Grammar check of an UpdateExpression, reported as DynamoDB does: the token it stops at, and the text
    from the token before it to the token after it (AWS capture, 2026-11-25). Other faults are left to the
    evaluator."""
    tokens = []
    for m in _UPDATE_TOKEN_RE.finditer(expr):
        if m.group("other"):
            return None
        group = "op" if m.group("op") else ("value" if m.group("value") else "name")
        text = m.group(group)
        kind = "clause" if group == "name" and text.upper() in _UPDATE_CLAUSES else group
        tokens.append((kind, text, m.start(group), m.end(group)))
    pos = 0

    def peek(offset=0):
        i = pos + offset
        return tokens[i] if i < len(tokens) else ("EOF", "<EOF>", len(expr), len(expr))

    def fail():
        start = tokens[pos - 1][2] if pos > 0 else (tokens[pos][2] if pos < len(tokens) else len(expr))
        end = tokens[pos + 1][3] if pos + 1 < len(tokens) else (tokens[pos][3] if pos < len(tokens) else len(expr))
        raise _ConditionSyntaxError(f'Invalid UpdateExpression: Syntax error; token: "{peek()[1]}", near: "{expr[start:end]}"')

    def take(kind=None, text=None):
        nonlocal pos
        tok = peek()
        if (kind and tok[0] != kind) or (text and tok[1] != text):
            fail()
        pos += 1
        return tok

    def path():
        if peek()[0] == "clause":
            raise _UpdateSyntaxDeferred  # a keyword as a name is the reserved-word check's to report
        if peek()[0] != "name" or peek()[1][0].isdigit():
            fail()
        take()
        while peek()[1] in (".", "["):
            if take()[1] == ".":
                if peek()[0] != "name" or peek()[1][0].isdigit():
                    fail()
                take()
            else:
                tok = peek()
                if not tok[1].isdigit():
                    fail()
                if len(tok[1]) > 1 and tok[1][0] == "0":
                    tokens[pos:pos + 1] = [(tok[0], "0", tok[2], tok[2] + 1), (tok[0], tok[1][1:], tok[2] + 1, tok[3])]
                    take()
                    fail()
                if int(tok[1]) > 2147483647:
                    raise _ConditionSyntaxError(
                        f"Invalid UpdateExpression: List index is not within the allowable range; index: [{tok[1]}]")
                take()
                take("op", "]")

    def operand():
        tok = peek()
        if tok[0] == "value":
            take()
        elif tok[0] == "name" and peek(1)[1] == "(":
            take()
            take("op", "(")
            operand()
            while peek()[1] == ",":
                take()
                operand()
            take("op", ")")
        else:
            path()

    def term():
        if peek()[1] == "(":
            take()
            value()
            take("op", ")")
        else:
            operand()

    def value():
        term()
        if peek()[1] in ("+", "-"):
            take()
            term()

    def action(clause):
        path()
        if clause == "SET":
            take("op", "=")
            value()
        elif clause in ("ADD", "DELETE"):
            take("value")

    try:
        while True:
            clause = take("clause")[1].upper()
            action(clause)
            while peek()[1] == ",":
                take()
                action(clause)
            if peek()[0] == "EOF":
                return None
            if peek()[0] != "clause":
                fail()
    except _ConditionSyntaxError as exc:
        return str(exc)
    except _UpdateSyntaxDeferred:
        return None


class _UpdateSyntaxDeferred(Exception):
    pass


def _evaluate_condition(expr, item, attr_values, attr_names,
                        slot: str = "ConditionExpression"):
    """Evaluate a DynamoDB expression. ``slot`` controls the "Invalid <X>:"
    prefix on error strings — pass "FilterExpression" / "KeyConditionExpression"
    / "ConditionExpression" so AWS-canonical wrapping matches the request
    parameter the expression came from."""
    if not expr or not expr.strip():
        return True
    try:
        tokens = _tokenize(expr)
        err = _check_redundant_parens(tokens, slot)
        if err:
            raise ValueError(err)
        err = _check_reserved_keyword_usage(tokens) or _condition_syntax_error(expr, slot)
        if err:
            raise ValueError(err)
        # AWS validates BETWEEN bounds at parse time for ConditionExpression too:
        # lower must be <= upper, or it's a ValidationException (not ConditionalCheckFailed).
        for i, tok in enumerate(tokens):
            if (tok[0] == "IDENT" and tok[1].upper() == "BETWEEN"
                    and i + 3 < len(tokens)
                    and tokens[i + 1][0] == "VALUE_REF"
                    and tokens[i + 2][0] == "IDENT" and tokens[i + 2][1].upper() == "AND"
                    and tokens[i + 3][0] == "VALUE_REF"):
                _lo = attr_values.get(tokens[i + 1][1])
                _hi = attr_values.get(tokens[i + 3][1])
                _berr = _between_bounds_error(_lo, _hi)
                if _berr:
                    raise ValueError(
                        f"Invalid {slot}: The BETWEEN operator requires upper bound to be greater than or equal to lower bound")
        return _ExprEval(tokens, item, attr_values, attr_names).evaluate()
    except ValueError as e:
        msg = str(e)
        # If the inner error is already an AWS-canonical message, propagate.
        if msg.startswith("Invalid ConditionExpression:") \
                or msg.startswith("Invalid UpdateExpression:") \
                or msg.startswith("Invalid FilterExpression:") \
                or msg.startswith("Invalid KeyConditionExpression:") \
                or msg.startswith("Invalid ProjectionExpression:"):
            raise
        logger.warning("Expression evaluation error: %s for expr: %s", e, expr)
        raise ValueError(f"Invalid {slot}: {e}")
    except Exception as e:
        logger.warning("Expression evaluation error: %s for expr: %s", e, expr)
        raise ValueError(f"Invalid {slot}: {e}")


# ---------------------------------------------------------------------------
# Update expression
# ---------------------------------------------------------------------------

_INVALID_UPDATE_PATH = "The document path provided in the update expression is invalid for update"
_UPDATE_WRONG_TYPE = "An operand in the update expression has an incorrect data type"


def _update_only_takes_away(expr):
    """An UpdateExpression of REMOVE and DELETE clauses only: on a key with no item it stores nothing."""
    words = {t[1].upper() for t in _tokenize(expr) if t[0] == "IDENT" and t[1].upper() in _UPDATE_CLAUSES}
    return bool(words) and words <= {"REMOVE", "DELETE"}


def _show_update_path(path):
    return "[" + ", ".join(f"[{p}]" if isinstance(p, int) else p for p in path) + "]"


def _update_actions(tokens, attr_names):
    """(clause, path, operand tokens) for every action, in the order the expression wrote them."""
    actions, clause, current = [], None, []

    def flush():
        if clause is None:
            return
        for part in _split_by_comma(current):
            if clause == "SET":
                eq = next((i for i, t in enumerate(part) if t[0] == "EQ"), None)
                if eq is not None:
                    actions.append((clause, _parse_path_from_tokens(part[:eq], attr_names), part[eq + 1:]))
            elif clause == "REMOVE":
                actions.append((clause, _parse_path_from_tokens(part, attr_names), None))
            else:
                vi = next((i for i in range(len(part) - 1, -1, -1) if part[i][0] == "VALUE_REF"), None)
                if vi is not None:
                    actions.append((clause, _parse_path_from_tokens(part[:vi], attr_names), part[vi]))

    for tok in tokens:
        if tok[0] == "IDENT" and tok[1].upper() in ("SET", "REMOVE", "ADD", "DELETE"):
            flush()
            clause, current = tok[1].upper(), []
        elif tok[0] != "EOF":
            current.append(tok)
    flush()
    return [a for a in actions if a[1]]


def _apply_update_expression(item, expr, attr_values, attr_names, updated_attrs=None, missing=False):
    """Every clause reads and addresses the item as it stood before the update: list indexes are the
    original positions, removals shift nothing another clause names, and SETs past the end of a list
    append in index order (AWS capture, 2026-11-29)."""
    work = copy.deepcopy(item)
    tokens = _tokenize(expr)
    err = _check_redundant_parens(tokens)
    if err:
        raise ValueError(err)
    scan_toks = [t for t in tokens if not (t[0] == "IDENT" and t[1].upper() in ("SET", "REMOVE", "ADD", "DELETE"))]
    err = _check_reserved_keyword_usage(scan_toks)
    if err:
        raise ValueError(err)
    updated_attrs = set() if updated_attrs is None else updated_attrs
    actions = _update_actions(tokens, attr_names)
    for _, path, _ in actions:
        updated_attrs.add(tuple(path))
    for j, (_, two, _) in enumerate(actions):
        for _, one, _ in actions[:j]:
            n = min(len(one), len(two))
            if one[:n] == two[:n]:
                raise ValueError(
                    "Invalid UpdateExpression: Two document paths overlap with each other; must remove or "
                    f"rewrite one of these paths; path one: {_show_update_path(one)}, path two: {_show_update_path(two)}")
    for clause, _, operand in actions:
        if clause in ("ADD", "DELETE"):
            val = attr_values.get(operand[1])
            op_type = _operand_type(val)
            if val is not None and op_type not in (("N", "SS", "NS", "BS") if clause == "ADD" else ("SS", "NS", "BS")):
                names = _AV_TYPE_NAMES if clause == "ADD" else _DELETE_OPERAND_TYPES
                raise ValueError(
                    "Invalid UpdateExpression: Incorrect operand type for operator or function; "
                    f"operator: {clause}, operand type: {names.get(op_type, op_type)}, typeSet: ALLOWED_FOR_{clause}_OPERAND")

    pre = copy.deepcopy(item)
    replaces, removals, appends = [], [], []
    for clause, path, operand in actions:
        if clause == "SET":
            value = _eval_set_value(operand, pre, attr_values, attr_names)
            if value is None:
                continue
        elif clause in ("ADD", "DELETE"):
            value = attr_values.get(operand[1])
            if value is None:
                continue
        last = path[-1]
        if len(path) == 1:
            container = work
        else:
            parent = _get_at_path(work, path[:-1])
            kind = "L" if isinstance(last, int) else "M"
            if not (isinstance(parent, dict) and kind in parent):
                if missing and clause in ("REMOVE", "DELETE"):
                    continue
                raise ValueError(_INVALID_UPDATE_PATH)
            container = parent[kind]
        in_list = isinstance(container, list)
        present = (0 <= last < len(container)) if in_list else last in container
        existing = container[last] if present else None
        if clause == "SET":
            (replaces if present or not in_list else appends).append((container, last, _copy_attribute_value(value)))
        elif clause == "REMOVE":
            if present:
                removals.append((container, last))
        elif clause == "ADD":
            op_type = _operand_type(value)
            if existing is None:
                if op_type == "N":
                    value = {"N": _ddb_canonicalize_number(value["N"]) or value["N"]}
                (appends if in_list else replaces).append((container, last, _copy_attribute_value(value)))
                continue
            if _operand_type(existing) != op_type:
                raise ValueError(_UPDATE_WRONG_TYPE)
            if op_type == "N":
                total = _DDB_NUM.add(Decimal(existing["N"]), Decimal(value["N"]))
                new = {"N": _ddb_canonicalize_number(str(total)) or str(total)}
            else:
                new = {op_type: sorted(set(existing[op_type]) | set(value[op_type]))}
            replaces.append((container, last, new))
        else:
            if existing is None:
                continue
            op_type = _operand_type(value)
            if _operand_type(existing) != op_type:
                raise ValueError(_UPDATE_WRONG_TYPE)
            remaining = [s for s in existing[op_type] if s not in value[op_type]]
            if remaining:
                replaces.append((container, last, {op_type: remaining}))
            else:
                removals.append((container, last))

    for container, key, value in replaces:
        container[key] = value
    for container, key in sorted(removals, key=lambda r: r[1] if isinstance(r[1], int) else -1, reverse=True):
        container.pop(key) if isinstance(container, list) else container.pop(key, None)
    for container, _, value in sorted(appends, key=lambda a: a[1]):
        container.append(value)
    return work, updated_attrs


def _copy_attribute_value(value):
    """A copy sharing nothing, not even with itself (copy.deepcopy's memo would keep `[x, x]` shared)."""
    if isinstance(value, dict):
        return {k: _copy_attribute_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_copy_attribute_value(v) for v in value]
    return value


def _eval_set_value(tokens, item, attr_values, attr_names):
    if not tokens:
        return None

    # Strip a single layer of matched outer parens — e.g.
    # `(if_not_exists(#v, :default) - :amt)`. Without this the binary-operator
    # scan below never sees the `-` at depth 0 and silently drops the
    # arithmetic, leaving the attribute at its original value (issue #648).
    # Only strip when the opening paren's matching close is the LAST token,
    # so `(a) + (b)` (two separate groups) isn't accidentally flattened.
    while (len(tokens) >= 2
           and tokens[0][0] == 'LPAREN'
           and tokens[-1][0] == 'RPAREN'
           and _find_matching_paren(tokens, 0) == len(tokens) - 1):
        tokens = tokens[1:-1]
        if not tokens:
            return None

    paren_depth = 0
    for i, tok in enumerate(tokens):
        if tok[0] == 'LPAREN':
            paren_depth += 1
        elif tok[0] == 'RPAREN':
            paren_depth -= 1
        elif paren_depth == 0 and tok[0] in ('PLUS', 'MINUS') and i > 0:
            left = _eval_set_value(tokens[:i], item, attr_values, attr_names)
            right = _eval_set_value(tokens[i + 1:], item, attr_values, attr_names)
            if left and right and "N" in left and "N" in right:
                lv, rv = Decimal(left["N"]), Decimal(right["N"])
                result = (_DDB_NUM.add if tok[0] == 'PLUS' else _DDB_NUM.subtract)(lv, rv)
                # Validate AWS magnitude bounds on the result — anything past
                # 9.9999E+125 / below 1E-130 raises "Number overflow".
                canon = _ddb_canonicalize_number(str(result))
                if canon is None:
                    raise ValueError("Number overflow. Attempting to store a number with magnitude larger than supported range")
                return {"N": canon}
            return left

    if len(tokens) >= 2 and tokens[0][0] == 'IDENT' and tokens[1][0] == 'LPAREN':
        fn = tokens[0][1].lower()
        inner_end = _find_matching_paren(tokens, 1)
        if fn == 'if_not_exists' and inner_end is not None:
            inner = tokens[2:inner_end]
            parts = _split_by_comma(inner)
            if len(parts) == 2:
                path = _parse_path_from_tokens(parts[0], attr_names)
                existing = _get_at_path(item, path)
                if existing is not None:
                    return existing
                return _eval_set_value(parts[1], item, attr_values, attr_names)
        if fn == 'list_append' and inner_end is not None:
            inner = tokens[2:inner_end]
            parts = _split_by_comma(inner)
            if len(parts) == 2:
                a = _eval_set_value(parts[0], item, attr_values, attr_names)
                b = _eval_set_value(parts[1], item, attr_values, attr_names)
                al = a.get("L", []) if isinstance(a, dict) else []
                bl = b.get("L", []) if isinstance(b, dict) else []
                return {"L": al + bl}

    if len(tokens) == 1:
        tok = tokens[0]
        if tok[0] == 'VALUE_REF':
            return attr_values.get(tok[1])

    path = _parse_path_from_tokens(tokens, attr_names)
    if path:
        val = _get_at_path(item, path)
        if val is not None:
            return val
        # A document path in a SET value must resolve — AWS rejects e.g.
        # `SET a = list_append(a, :v)` when `a` doesn't exist on the item
        # (if_not_exists is the sanctioned way to handle absence).
        raise ValueError("The provided expression refers to an attribute that does not exist in the item")

    if len(tokens) == 1 and tokens[0][0] == 'VALUE_REF':
        return attr_values.get(tokens[0][1])

    return None


_AV_TYPE_NAMES = {
    "S": "STRING", "N": "NUMBER", "B": "BINARY",
    "SS": "STRING SET", "NS": "NUMBER SET", "BS": "BINARY SET",
    "M": "MAP", "L": "LIST", "BOOL": "BOOLEAN", "NULL": "NULL",
}
_DELETE_OPERAND_TYPES = {**_AV_TYPE_NAMES, "B": "Binary", "BOOL": "BOOL"}


def _operand_type(av):
    if isinstance(av, dict) and len(av) == 1:
        return next(iter(av))
    return None


# ---------------------------------------------------------------------------
# Token helpers
# ---------------------------------------------------------------------------

def _split_by_comma(tokens):
    parts = []
    current = []
    depth = 0
    for tok in tokens:
        if tok[0] == 'LPAREN':
            depth += 1;  current.append(tok)
        elif tok[0] == 'RPAREN':
            depth -= 1;  current.append(tok)
        elif tok[0] == 'COMMA' and depth == 0:
            if current:
                parts.append(current)
            current = []
        else:
            current.append(tok)
    if current:
        parts.append(current)
    return parts


def _find_matching_paren(tokens, start):
    depth = 0
    for i in range(start, len(tokens)):
        if tokens[i][0] == 'LPAREN':
            depth += 1
        elif tokens[i][0] == 'RPAREN':
            depth -= 1
            if depth == 0:
                return i
    return None


def _parse_path_from_tokens(tokens, attr_names):
    parts = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if tok[0] == 'NAME_REF':
            parts.append(attr_names.get(tok[1], tok[1]))
        elif tok[0] == 'IDENT':
            parts.append(tok[1])
        elif tok[0] == 'LBRACKET':
            i += 1
            if i < len(tokens) and tokens[i][0] == 'NUMBER':
                parts.append(int(tokens[i][1]))
                i += 1
        elif tok[0] not in ('DOT', 'RBRACKET'):
            break
        i += 1
    return parts


# ---------------------------------------------------------------------------
# Path operations on DynamoDB-typed items
# ---------------------------------------------------------------------------

def _get_at_path(item, path_parts):
    if not path_parts or not item:
        return None
    current = item.get(path_parts[0])
    for part in path_parts[1:]:
        if current is None:
            return None
        if isinstance(part, int):
            if isinstance(current, dict) and "L" in current:
                lst = current["L"]
                if 0 <= part < len(lst):
                    current = lst[part]
                else:
                    return None
            else:
                return None
        else:
            if isinstance(current, dict) and "M" in current:
                current = current["M"].get(part)
            else:
                return None
    return current


# ---------------------------------------------------------------------------
# DynamoDB value comparison helpers
# ---------------------------------------------------------------------------

def _compare_ddb(left, op, right):
    if left is None or right is None:
        if op == '=':
            return left is None and right is None
        if op == '<>':
            return not (left is None and right is None)
        return False

    lt, lv = _ddb_comparable(left)
    rt, rv = _ddb_comparable(right)

    if lt != rt:
        return op == '<>'

    if op in ('<', '>', '<=', '>=') and lt not in ('S', 'N', 'B'):
        return False

    try:
        if op == '=':  return lv == rv
        if op == '<>': return lv != rv
        if op == '<':  return lv < rv
        if op == '>':  return lv > rv
        if op == '<=': return lv <= rv
        if op == '>=': return lv >= rv
    except TypeError:
        return False
    return False


def _ddb_comparable(val):
    if isinstance(val, dict):
        if "S" in val:
            return ("S", val["S"])
        if "N" in val:
            try:
                return ("N", Decimal(val["N"]))
            except (InvalidOperation, TypeError, ValueError):
                return ("N", Decimal(0))
        if "B" in val:
            # AWS sorts/compares binary values bytewise. Wire form is base64
            # (str) — decode to bytes before comparing so b'\x01' < b'\xff'.
            b = val["B"]
            if isinstance(b, bytes):
                return ("B", b)
            try:
                import base64
                return ("B", base64.b64decode(b))
            except Exception:
                return ("B", b if isinstance(b, str) else b"")
        if "BOOL" in val:
            return ("BOOL", val["BOOL"])
        if "NULL" in val:
            return ("NULL", None)
        if "SS" in val:
            return ("SS", frozenset(val["SS"]))
        if "NS" in val:
            return ("NS", frozenset(_canonical_number(n) for n in val["NS"]))
        if "BS" in val:
            return ("BS", frozenset(_canonical_binary(b) for b in val["BS"]))
        if "L" in val:
            # Lists compare element-wise, in order.
            return ("L", tuple(_ddb_comparable(el) for el in val["L"]))
        if "M" in val:
            # Maps compare by content, not key arrival order.
            return ("M", tuple(sorted((k, _ddb_comparable(v)) for k, v in val["M"].items())))
    return ("UNKNOWN", object())


def _canonical_number(n):
    try:
        return Decimal(n)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def _canonical_binary(b):
    if isinstance(b, bytes):
        return b
    try:
        import base64
        return base64.b64decode(b)
    except Exception:
        return b if isinstance(b, str) else b""


def _ddb_equals(a, b):
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    ta, va = _ddb_comparable(a)
    tb, vb = _ddb_comparable(b)
    return ta == tb and va == vb


def _ddb_type(val):
    if isinstance(val, dict):
        for t in ("S", "N", "B", "SS", "NS", "BS", "BOOL", "NULL", "L", "M"):
            if t in val:
                return t
    return ""


def _ddb_size(val):
    """AWS size() returns the size of a value per AWS rules:
    - S: number of UTF-16 code units (a surrogate pair counts as 2).
    - B: number of bytes in the decoded binary value.
    - SS/NS/BS/L/M: element count.
    """
    if isinstance(val, dict):
        if "S" in val:
            s = val["S"]
            # Sum: 1 unit for BMP chars, 2 for astral (surrogate pair) chars.
            return sum(2 if ord(c) > 0xFFFF else 1 for c in s)
        if "B" in val:
            b = val["B"]
            if isinstance(b, bytes):
                return len(b)
            try:
                import base64
                return len(base64.b64decode(b))
            except Exception:
                return len(b) if isinstance(b, str) else 0
        if "SS" in val: return len(val["SS"])
        if "NS" in val: return len(val["NS"])
        if "BS" in val: return len(val["BS"])
        if "L" in val:  return len(val["L"])
        if "M" in val:  return len(val["M"])
    return 0


# ---------------------------------------------------------------------------
# Key / index helpers
# ---------------------------------------------------------------------------

def _extract_key_val(attr):
    if not attr:
        return ""
    if isinstance(attr, dict):
        if "S" in attr: return attr["S"]
        if "N" in attr: return attr["N"]
        if "B" in attr: return attr["B"]
    return str(attr)


def _resolve_table_key_values(table, attrs, allow_extra):
    attrs = attrs if isinstance(attrs, dict) else {}
    expected_names = {table["pk_name"]}
    if table["sk_name"]:
        expected_names.add(table["sk_name"])
    if not allow_extra and set(attrs.keys()) != expected_names:
        return "", "", _key_schema_validation_error()
    for key_name in expected_names:
        if key_name not in attrs:
            return "", "", _key_schema_validation_error()
        expected_type = _get_attr_type(table, key_name)
        raw_value = attrs.get(key_name)
        if not isinstance(raw_value, dict) or set(raw_value.keys()) != {expected_type}:
            return "", "", _key_schema_validation_error()
        err = _empty_key_value_error(key_name, raw_value)
        if err:
            return "", "", err
    err = None if allow_extra else _key_length_error(attrs, table["pk_name"], table["sk_name"])
    if err:
        return "", "", err
    pk_val = _extract_key_val(attrs.get(table["pk_name"]))
    sk_val = _extract_key_val(attrs.get(table["sk_name"])) if table["sk_name"] else "__no_sort__"
    return pk_val, sk_val, None


def _key_schema_validation_error():
    return error_response_json("ValidationException", "The provided key element does not match the schema", 400)


def _index_key_type_reason(table: dict, item: dict) -> str | None:
    """AWS's type-mismatch message for a wrong-typed / non-scalar secondary
    index key attribute in `item`, or None. Used both as a top-level
    ValidationException (single writes) and as a per-item TransactionCanceled
    ValidationError reason (transactions)."""
    attr_defs = {ad["AttributeName"]: ad["AttributeType"]
                 for ad in (table.get("AttributeDefinitions") or [])}
    for idx in (table.get("GlobalSecondaryIndexes") or []) + (table.get("LocalSecondaryIndexes") or []):
        idx_name = idx.get("IndexName")
        if _gsi_creating(table, idx_name):
            continue
        for ks in (idx.get("KeySchema") or []):
            key_name = ks.get("AttributeName")
            if not key_name or key_name not in item:
                continue
            expected_type = attr_defs.get(key_name)
            if not expected_type:
                continue
            raw = item[key_name]
            if not isinstance(raw, dict) or len(raw) != 1:
                return f"One or more parameter values were invalid: Type mismatch for Index Key {key_name} Expected: {expected_type} Actual: map IndexName: {idx_name}"
            actual_type = next(iter(raw))
            if actual_type != expected_type:
                return f"One or more parameter values were invalid: Type mismatch for Index Key {key_name} Expected: {expected_type} Actual: {actual_type} IndexName: {idx_name}"
    return None


def _index_key_empty_reason(table: dict, item: dict, update_expr: bool = False) -> str | None:
    """AWS's empty-value message for a secondary index key attribute in `item`
    holding an empty string/binary, or None. UpdateItem words it differently
    and omits the index name (measured by paritysuite, 2026-06-23)."""
    attr_defs = {ad["AttributeName"]: ad["AttributeType"]
                 for ad in (table.get("AttributeDefinitions") or [])}
    for idx in (table.get("GlobalSecondaryIndexes") or []) + (table.get("LocalSecondaryIndexes") or []):
        idx_name = idx.get("IndexName")
        for ks in (idx.get("KeySchema") or []):
            key_name = ks.get("AttributeName")
            if not key_name or key_name not in item:
                continue
            expected_type = attr_defs.get(key_name)
            raw = item[key_name]
            if not isinstance(raw, dict) or len(raw) != 1:
                continue
            actual_type = next(iter(raw))
            if actual_type != expected_type:
                continue
            if (actual_type == "S" and raw.get("S") == "") or (actual_type == "B" and not raw.get("B")):
                kind = "string" if actual_type == "S" else "binary"
                if update_expr:
                    return f"One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value."
                return f"One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value. IndexName: {idx_name}, IndexKey: {key_name}"
    return None


def _validate_index_key_values(table: dict, item: dict, update_expr: bool = False) -> tuple | None:
    """Validate that any GSI/LSI key attributes present in `item` have the
    correct type and are not empty. AWS rejects puts/updates that would write
    a wrong-typed, non-scalar, or empty-string/binary value into a secondary
    index key attribute. Items missing a GSI key attribute entirely are fine —
    they just won't appear in that sparse GSI."""
    msg = _index_key_type_reason(table, item)
    if msg:
        return error_response_json("ValidationException", msg, 400)
    msg = _index_key_empty_reason(table, item, update_expr=update_expr)
    if msg:
        return error_response_json("ValidationException", msg, 400)
    msg = _vector_write_reason(table, item, update_expr=update_expr)
    if msg:
        return error_response_json("ValidationException", msg, 400)
    return None


# ---------------------------------------------------------------------------
# Vector indexes (CreateTable/UpdateTable VectorIndexes, SearchVectors)
# ---------------------------------------------------------------------------

_VECTOR_MAX_DIMENSIONS = 4096
_VECTOR_MAX_INDEXES = 5
_VECTOR_TOPK_MAX = 100
_VECTOR_WRITE_FLOOR_BYTES = 1024
# An index added by UpdateTable allocates (table UPDATING, Backfilling false),
# then backfills (table ACTIVE, Backfilling true), then turns ACTIVE.
_VECTOR_ALLOCATION_SECONDS = 3.0
_VECTOR_BACKFILL_SECONDS = 9.0
_VECTOR_DISTANCE_FUNCTIONS = ("COSINE", "DOT_PRODUCT", "EUCLIDEAN")
_VECTOR_INVALID = "One or more parameter values were invalid: "


def _vector_phase(vix: dict) -> str:
    """'allocating', 'backfilling' or 'active'."""
    started = vix.get("_online_since")
    if started is None:
        return "active"
    elapsed = time.time() - started
    if elapsed < _VECTOR_ALLOCATION_SECONDS:
        return "allocating"
    if elapsed < _VECTOR_ALLOCATION_SECONDS + _VECTOR_BACKFILL_SECONDS:
        return "backfilling"
    vix.pop("_online_since", None)
    return "active"


def _vector_index_request_error(vix, member: str) -> tuple | None:
    """Request-model constraints from botocore's CreateVectorIndexAction / VectorIndex."""
    def bad(field, value, constraint):
        return error_response_json("ValidationException",
            f"1 validation error detected: Value {value} at '{member}.{field}' "
            f"failed to satisfy constraint: {constraint}", 400)
    if not isinstance(vix, dict):
        return error_response_json("ValidationException", "VectorIndex must be a structure", 400)
    name = vix.get("IndexName")
    if not isinstance(name, str) or len(name) < 3:
        return bad("indexName", f"'{name}'", "Member must have length greater than or equal to 3")
    if len(name) > 255:
        return bad("indexName", f"'{name}'", "Member must have length less than or equal to 255")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", name):
        return bad("indexName", f"'{name}'", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
    dims = vix.get("Dimensions")
    if not isinstance(dims, int) or isinstance(dims, bool) or dims < 1:
        return bad("dimensions", f"'{dims}'", "Member must have value greater than or equal to 1")
    fn = vix.get("DistanceFunction")
    if fn not in _VECTOR_DISTANCE_FUNCTIONS:
        return bad("distanceFunction", f"'{fn}'", "Member must satisfy enum value set: [COSINE, DOT_PRODUCT, EUCLIDEAN]")
    attr = (vix.get("VectorAttribute") or {}).get("AttributeName")
    if not isinstance(attr, str) or not attr:
        return bad("vectorAttribute.attributeName", f"'{attr}'", "Member must have length greater than or equal to 1")
    ptype = (vix.get("Projection") or {}).get("ProjectionType")
    if ptype is not None and ptype not in _VALID_PROJECTION_TYPES:
        return bad("projection.projectionType", f"'{ptype}'", "Member must satisfy enum value set: [ALL, KEYS_ONLY, INCLUDE]")
    for element in vix.get("SearchSchema") or []:
        etype = (element or {}).get("SearchSchemaElementType")
        if etype not in ("HASH", "INLINE_FILTER"):
            return error_response_json("ValidationException",
                f"1 validation error detected: Value '{etype}' at '{member}.searchSchema' "
                "failed to satisfy constraint: Member must satisfy enum value set: [HASH, INLINE_FILTER]", 400)
    return None


def _vector_indexes_error(new: list, existing: list, billing_mode: str, defined_attrs: set) -> tuple | None:
    """Service-layer checks for vector indexes being added next to `existing`."""
    if not new:
        return None
    if billing_mode != "PAY_PER_REQUEST":
        return error_response_json("ValidationException",
            _VECTOR_INVALID + "Vector indexes are only supported for PAY_PER_REQUEST tables", 400)
    if len(existing) + len(new) > _VECTOR_MAX_INDEXES:
        return error_response_json("ValidationException",
            _VECTOR_INVALID + f"VectorIndex count exceeds the per-table limit of {_VECTOR_MAX_INDEXES}", 400)
    dims_by_attr = {v["VectorAttribute"]["AttributeName"]: v["Dimensions"] for v in existing}
    for vix in new:
        if vix["Dimensions"] > _VECTOR_MAX_DIMENSIONS:
            return error_response_json("ValidationException",
                _VECTOR_INVALID + f"Number of dimensions must be between 1 and {_VECTOR_MAX_DIMENSIONS} inclusive.", 400)
        for element in vix.get("SearchSchema") or []:
            if element.get("AttributeName") not in defined_attrs:
                return error_response_json("ValidationException",
                    _VECTOR_INVALID + "One element in SearchSchema is not defined in attribute definitions", 400)
        attr = vix["VectorAttribute"]["AttributeName"]
        if dims_by_attr.setdefault(attr, vix["Dimensions"]) != vix["Dimensions"]:
            return error_response_json("ValidationException",
                _VECTOR_INVALID + f"Conflicting attribute definition for '{attr}'. "
                "All VectorIndexes on the same vector attribute must use the same dimensions.", 400)
    return None


def _vector_index_record(table_name: str, vix: dict, online: bool) -> dict:
    record = {
        "IndexName": vix["IndexName"],
        "VectorAttribute": {"AttributeName": vix["VectorAttribute"]["AttributeName"]},
        "Projection": copy.deepcopy(vix.get("Projection") or {"ProjectionType": "ALL"}),
        "Dimensions": vix["Dimensions"],
        "DistanceFunction": vix["DistanceFunction"],
        "IndexArn": f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{table_name}/index/{vix['IndexName']}",
    }
    if vix.get("SearchSchema"):
        record["SearchSchema"] = [{"AttributeName": e["AttributeName"],
                                   "SearchSchemaElementType": e["SearchSchemaElementType"]}
                                  for e in vix["SearchSchema"]]
    if online:
        record["_online_since"] = time.time()
    return record


def _apply_vector_index_updates(name: str, table: dict, data: dict, billing_mode: str) -> tuple | None:
    updates = data.get("VectorIndexUpdates") or []
    if not updates:
        return None
    limit_error = error_response_json("LimitExceededException",
        "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table", 400)
    if len(updates) > 1:
        return limit_error
    update = updates[0] if isinstance(updates[0], dict) else {}
    existing = table.get("VectorIndexes") or []
    if "Create" in update:
        vix = update["Create"]
        err = _vector_index_request_error(vix, "vectorIndexUpdates.1.member.create")
        if err:
            return err
        if any(_vector_phase(v) != "active" for v in existing):
            return limit_error
        index_names = {i.get("IndexName") for i in (table.get("GlobalSecondaryIndexes") or [])
                       + (table.get("LocalSecondaryIndexes") or []) + existing}
        if vix["IndexName"] in index_names:
            return error_response_json("ValidationException",
                f"Attempting to create a duplicate index: {vix['IndexName']}", 400)
        defined = {a.get("AttributeName") for a in data.get("AttributeDefinitions") or []}
        err = _vector_indexes_error([vix], existing, billing_mode, defined)
        if err:
            return err
        table["VectorIndexes"] = existing + [_vector_index_record(name, vix, online=True)]
    elif "Delete" in update:
        index_name = (update["Delete"] or {}).get("IndexName")
        vix = next((v for v in existing if v["IndexName"] == index_name), None)
        if vix is None:
            return error_response_json("ResourceNotFoundException",
                f"Requested resource not found: Index: {index_name}", 400)
        if _vector_phase(vix) == "allocating":
            return error_response_json("ResourceInUseException",
                "Attempt to change a resource which is still in use: Index creation is in resource allocation "
                "phase. Retry deletion during backfilling phase or when the index is active. "
                f"Table: {name} Index: {index_name}", 400)
        table["VectorIndexes"] = [v for v in existing if v is not vix]
    return None


def _vector_index_info(vix: dict) -> dict:
    return {k: copy.deepcopy(v) for k, v in vix.items()
            if k in ("IndexName", "VectorAttribute", "SearchSchema", "Projection", "Dimensions", "DistanceFunction")}


def _restore_create_request(target, key_schema, attr_defs, billing_mode, throughput, data, gsis, lsis, vector_indexes):
    """CreateTable input for a restore, applying the request's index overrides."""
    create_req = {"TableName": target, "KeySchema": key_schema, "BillingMode": billing_mode}
    if billing_mode == "PROVISIONED":
        create_req["ProvisionedThroughput"] = throughput or {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
    for field, override, source in (("GlobalSecondaryIndexes", "GlobalSecondaryIndexOverride", gsis),
                                    ("LocalSecondaryIndexes", "LocalSecondaryIndexOverride", lsis),
                                    ("VectorIndexes", "VectorIndexOverride", vector_indexes)):
        chosen = data[override] if data.get(override) is not None else source
        if chosen:
            create_req[field] = [{k: copy.deepcopy(v) for k, v in idx.items() if not k.startswith("_")}
                                 for idx in chosen]
    referenced = {k.get("AttributeName") for k in key_schema}
    for idx in create_req.get("GlobalSecondaryIndexes", []) + create_req.get("LocalSecondaryIndexes", []):
        referenced |= {k.get("AttributeName") for k in idx.get("KeySchema") or []}
    for vix in create_req.get("VectorIndexes", []):
        referenced |= _vector_search_attrs(vix)
    create_req["AttributeDefinitions"] = [ad for ad in attr_defs if ad.get("AttributeName") in referenced]
    return create_req


def _vector_index_description(vix: dict) -> dict:
    phase = _vector_phase(vix)
    desc = {k: copy.deepcopy(v) for k, v in vix.items() if not k.startswith("_")}
    desc["IndexStatus"] = "ACTIVE" if phase == "active" else "CREATING"
    if phase != "active":
        desc["Backfilling"] = phase == "backfilling"
    desc["IndexSizeBytes"] = 0
    desc["ItemCount"] = 0
    return desc


def _vector_search_attrs(vix: dict) -> set:
    return {e["AttributeName"] for e in vix.get("SearchSchema") or []}


def _vector_hash_attr(vix: dict) -> str | None:
    for e in vix.get("SearchSchema") or []:
        if e.get("SearchSchemaElementType") == "HASH":
            return e.get("AttributeName")
    return None


def _to_f32(text) -> float | None:
    try:
        value = struct.unpack("f", struct.pack("f", float(text)))[0]
    except (OverflowError, ValueError, TypeError):
        return None
    return value if math.isfinite(value) else None


def _f32_number_text(value: float) -> str:
    packed = struct.pack("f", value)
    for digits in range(1, 10):
        text = f"{value:.{digits}g}"
        if struct.pack("f", float(text)) == packed:
            break
    return _ddb_canonicalize_number(text) or text


def _vector_write_reason(table: dict, item: dict, update_expr: bool = False) -> str | None:
    """AWS's message for an item a vector index on `table` cannot take, or None."""
    attr_defs = {ad["AttributeName"]: ad["AttributeType"] for ad in (table.get("AttributeDefinitions") or [])}
    for vix in table.get("VectorIndexes") or []:
        name = vix["IndexName"]
        attr = vix["VectorAttribute"]["AttributeName"]
        if attr in item:
            raw = item[attr]
            values = raw.get("L") if isinstance(raw, dict) and len(raw) == 1 else None
            if not isinstance(values, list):
                return ("One or more parameter values were invalid. Invalid type for parameter "
                        f"{attr}, Expected: 32-bit floating point number list IndexName: {name}")
            for i, element in enumerate(values):
                etype = next(iter(element)) if isinstance(element, dict) and len(element) == 1 else "M"
                if etype != "N" or _to_f32(element["N"]) is None:
                    return ("One or more parameter values were invalid. Invalid type for parameter "
                            f"{attr}[{i}], Expected: 32-bit floating point number, Actual: {etype}. IndexName: {name}")
            if len(values) != vix["Dimensions"]:
                return ("One or more parameter values were invalid. Invalid size for parameter "
                        f"{attr}, Expected: {vix['Dimensions']}, Actual: {len(values)} IndexName: {name}")
        for key_name in _vector_search_attrs(vix):
            raw = item.get(key_name)
            if not isinstance(raw, dict) or len(raw) != 1:
                continue
            actual_type = next(iter(raw))
            expected_type = attr_defs.get(key_name)
            if expected_type and actual_type != expected_type:
                return (_VECTOR_INVALID + f"Type mismatch for Index Key {key_name} Expected: {expected_type} "
                        f"Actual: {actual_type} IndexName: {name}")
            if (actual_type == "S" and raw["S"] == "") or (actual_type == "B" and not raw["B"]):
                kind = "string" if actual_type == "S" else "binary"
                if update_expr:
                    return ("One or more parameter values are not valid. The update expression attempted to update a "
                            "secondary index key to a value that is not supported. The AttributeValue for a key "
                            f"attribute cannot contain an empty {kind} value.")
                return ("One or more parameter values are not valid. A value specified for a secondary index key is "
                        f"not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value. "
                        f"IndexName: {name}, IndexKey: {key_name}")
    return None


def _vector_entry(table: dict, vix: dict, item: dict | None) -> dict | None:
    """The item as `vix` stores it, or None when the item is not in the index."""
    if not item:
        return None
    attr = vix["VectorAttribute"]["AttributeName"]
    values = (item.get(attr) or {}).get("L")
    if not isinstance(values, list) or len(values) != vix["Dimensions"]:
        return None
    vector = [_to_f32((v or {}).get("N")) for v in values]
    if any(v is None for v in vector):
        return None
    hash_attr = _vector_hash_attr(vix)
    if hash_attr and hash_attr not in item:
        return None
    projection = vix.get("Projection") or {}
    ptype = projection.get("ProjectionType", "ALL")
    keep = {table.get("pk_name"), table.get("sk_name"), attr} | _vector_search_attrs(vix)
    if ptype == "INCLUDE":
        keep |= set(projection.get("NonKeyAttributes") or [])
    entry = {k: v for k, v in item.items() if ptype == "ALL" or k in keep}
    entry[attr] = {"L": [{"N": _f32_number_text(v)} for v in vector]}
    return entry


def _vector_entry_bytes(vix: dict, entry: dict) -> int:
    attr = vix["VectorAttribute"]["AttributeName"]
    size = sum(len(k.encode("utf-8")) + _attribute_value_size(v) for k, v in entry.items() if k != attr)
    return size + len(attr.encode("utf-8")) + 4 * vix["Dimensions"]


def _vector_write_bytes(table: dict, old_item: dict | None, new_item: dict | None) -> dict:
    """VectorWriteRequestBytes per index whose stored entry the write changes."""
    charged = {}
    for vix in table.get("VectorIndexes") or []:
        old_entry = _vector_entry(table, vix, old_item)
        new_entry = _vector_entry(table, vix, new_item)
        if old_entry == new_entry:
            continue
        entry = new_entry if new_entry is not None else old_entry
        charged[vix["IndexName"]] = float(max(_VECTOR_WRITE_FLOOR_BYTES, _vector_entry_bytes(vix, entry)))
    return charged


_SEARCH_RANGE_OPS = {"<", "<=", ">", ">="}
_SEARCH_FUNCTIONS = {"attribute_exists", "attribute_not_exists"}


class _SearchConditionError(Exception):
    pass


def _parse_search_condition(tokens, attr_names):
    """A SearchConditionExpression as a tree: ("or"|"and", [nodes]), ("not", node), ("cmp", op, l, r),
    ("between", a, lo, hi), ("in", a, [operands]), ("fn", name, [operands]). Operands are ("attr", name)
    or ("val", ref)."""
    pos = [0]
    comparator = "Invalid SearchConditionExpression: Invalid comparator used in SearchConditionExpression"

    def peek():
        return tokens[pos[0]]

    def take():
        tok = tokens[pos[0]]
        pos[0] += 1
        return tok

    def word(tok, *words):
        return tok[0] == "IDENT" and tok[1].upper() in words

    def operand():
        tok = take()
        if tok[0] == "VALUE_REF":
            return ("val", tok[1])
        if tok[0] == "NAME_REF":
            return ("attr", attr_names.get(tok[1], tok[1]))
        if tok[0] == "IDENT" and not word(tok, "AND", "OR", "NOT", "BETWEEN", "IN"):
            return ("attr", tok[1])
        raise _SearchConditionError(comparator)

    def primary():
        tok = peek()
        if tok[0] == "LPAREN":
            take()
            node = disjunction()
            if take()[0] != "RPAREN":
                raise _SearchConditionError(comparator)
            return node
        if tok[0] == "IDENT" and tokens[pos[0] + 1][0] == "LPAREN" and not word(tok, "AND", "OR", "NOT"):
            take()
            take()
            args = [operand()]
            while peek()[0] == "COMMA":
                take()
                args.append(operand())
            if take()[0] != "RPAREN":
                raise _SearchConditionError(comparator)
            node = ("fn", tok[1], args)
            if peek()[0] in ("EQ", "NE", "LT", "LE", "GT", "GE"):
                op = take()[1]
                return ("cmp", op, node, operand())
            return node
        left = operand()
        tok = take()
        if tok[0] in ("EQ", "NE", "LT", "LE", "GT", "GE"):
            return ("cmp", tok[1], left, operand())
        if word(tok, "BETWEEN"):
            lo = operand()
            if not word(take(), "AND"):
                raise _SearchConditionError(comparator)
            return ("between", left, lo, operand())
        if word(tok, "IN"):
            if take()[0] != "LPAREN":
                raise _SearchConditionError(comparator)
            values = [operand()]
            while peek()[0] == "COMMA":
                take()
                values.append(operand())
            if take()[0] != "RPAREN":
                raise _SearchConditionError(comparator)
            return ("in", left, values)
        raise _SearchConditionError(comparator)

    def negation():
        if word(peek(), "NOT"):
            take()
            return ("not", negation())
        return primary()

    def conjunction():
        nodes = [negation()]
        while word(peek(), "AND"):
            take()
            nodes.append(negation())
        return nodes[0] if len(nodes) == 1 else ("and", nodes)

    def disjunction():
        nodes = [conjunction()]
        while word(peek(), "OR"):
            take()
            nodes.append(conjunction())
        return nodes[0] if len(nodes) == 1 else ("or", nodes)

    tree = disjunction()
    if peek()[0] != "EOF":
        raise _SearchConditionError(comparator)
    return tree


def _search_nodes(node):
    """Every node of the tree, in the order the expression writes them."""
    out, stack = [], [node]
    while stack:
        n = stack.pop()
        out.append(n)
        if n[0] in ("or", "and"):
            stack.extend(reversed(n[1]))
        elif n[0] == "not":
            stack.append(n[1])
        elif n[0] == "cmp":
            stack.extend(c for c in (n[3], n[2]) if c[0] == "fn")
    return out


def _search_av_text(av):
    (kind, value), = av.items()
    return f"AttributeValue: {{{kind}:{value}}}"


def _vector_condition(expr, attr_names, attr_values, vix, table):
    """(predicate over an index entry, error message) for a SearchConditionExpression (AWS capture via
    paritysuite, 2026-11-30 and 2026-12-02)."""
    invalid = "Invalid SearchConditionExpression: "
    if len(expr.encode("utf-8")) > _DDB_EXPR_MAX_BYTES:
        return None, invalid + "Expression size has exceeded the maximum allowed size;"
    tokens = _tokenize(expr)
    err = _check_redundant_parens(tokens, "SearchConditionExpression")
    if err:
        return None, err
    try:
        tree = _parse_search_condition(tokens, attr_names)
    except _SearchConditionError as e:
        return None, str(e)
    nodes = _search_nodes(tree)
    for n in nodes:
        if n[0] == "fn" and n[1] not in _SEARCH_FUNCTIONS:
            return None, invalid + f"The function is not allowed in a search condition; function: {n[1]}"
    conditions = [n for n in nodes if n[0] in ("cmp", "between", "in") or (n[0] == "fn" and n[1] in _SEARCH_FUNCTIONS)]
    operators = sum(1 if n[0] in ("cmp", "between", "in", "not", "fn") else len(n[1]) - 1
                    for n in nodes if n[0] != "fn" or n[1] in _SEARCH_FUNCTIONS)
    if operators > 300:
        return None, invalid + f"The expression contains too many operators; operator count: {operators}"
    if len(conditions) > 50:
        return None, invalid + f"The expression contains too many conditions; number of conditions: {len(conditions)}, maximum: 50"
    operands = []
    for n in conditions:
        operands.extend(n[2:4] if n[0] == "cmp" else n[1:4] if n[0] == "between" else [n[1], *n[2]] if n[0] == "in" else n[2])
    for o in operands:
        if o[0] == "val" and o[1] not in attr_values:
            return None, invalid + f"An expression attribute value used in expression is not defined; attribute value: {o[1]}"
    for n in conditions:
        if n[0] == "in" and len(n[2]) > 100:
            return None, invalid + f"The IN operator is provided with too many operands; number of operands: {len(n[2])}"
        if n[0] in ("in", "between"):
            rest = n[2] if n[0] == "in" else [n[2], n[3]]
            if n[1] in rest:
                shown = n[1][1] if n[1][0] == "attr" else n[1][1]
                return None, invalid + ("The first operand must be distinct from the remaining operands for this operator "
                                        f"or function; operator: {n[0].upper()}, first operand: [{shown}]")
        if n[0] == "between" and n[2][0] == n[3][0] == "val":
            lo, hi = attr_values[n[2][1]], attr_values[n[3][1]]
            bounds = f"lower bound operand: {_search_av_text(lo)}, upper bound operand: {_search_av_text(hi)}"
            if next(iter(lo)) != next(iter(hi)):
                return None, invalid + f"The BETWEEN operator requires same data type for lower and upper bounds; {bounds}"
            if _compare_ddb(lo, ">", hi):
                return None, invalid + ("The BETWEEN operator requires upper bound to be greater than or equal to "
                                        f"lower bound; {bounds}")
    schema = _vector_search_attrs(vix)
    for o in operands:
        if o[0] == "attr" and o[1] not in schema:
            return None, ("SearchConditionExpression must not contain any attributes that is not in SearchSchema. "
                          f"Invalid attribute: {o[1]}")
    hash_attr = _vector_hash_attr(vix)
    if hash_attr:
        if ("attr", hash_attr) not in operands:
            return None, "SearchConditionExpression must have all HASH attributes in configured SearchSchema"
        top = tree[1] if tree[0] == "and" else [tree]
        allowed = {id(n) for n in top if n[0] == "cmp" and n[1] == "=" and ("attr", hash_attr) in n[2:4]}
        for n in conditions:
            named = n[2:4] if n[0] == "cmp" else n[1:4] if n[0] == "between" else [n[1], *n[2]] if n[0] == "in" else n[2]
            if ("attr", hash_attr) in named and id(n) not in allowed:
                return None, f"SearchConditionExpression must use = on the HASH attribute, not inside OR or NOT; HASH attribute: {hash_attr}"
    for n in conditions:
        if (n[0] == "cmp" and n[1] in _SEARCH_RANGE_OPS) or n[0] == "between":
            for o in (n[2:4] if n[0] == "cmp" else n[1:2]):
                if o[0] == "attr" and o[1] != hash_attr and _get_attr_type(table, o[1]) != "N":
                    op = n[1] if n[0] == "cmp" else "BETWEEN"
                    return None, ("SearchConditionExpression allows this operator only on Number (N) attributes; "
                                  f"operator: {op}, attribute: {o[1]}, attribute type: {_get_attr_type(table, o[1])}")

    def value(o, entry):
        return entry.get(o[1]) if o[0] == "attr" else attr_values[o[1]]

    def key(av, exact):
        (kind, v), = av.items()
        if kind == "N":
            return kind, (Decimal(v) if exact else float(v))
        return kind, v

    def compare(op, a, b, exact):
        if a is None or b is None or len(a) != 1 or len(b) != 1 or next(iter(a)) != next(iter(b)):
            return op == "<>"
        x, y = key(a, exact)[1], key(b, exact)[1]
        return {"=": x == y, "<>": x != y, "<": x < y, "<=": x <= y, ">": x > y, ">=": x >= y}[op]

    def exact_for(*ops):
        return any(o[0] == "attr" and o[1] == hash_attr for o in ops)

    def holds(n, entry):
        kind = n[0]
        if kind == "and":
            return all(holds(c, entry) for c in n[1])
        if kind == "or":
            return any(holds(c, entry) for c in n[1])
        if kind == "not":
            return not holds(n[1], entry)
        if kind == "fn":
            present = n[2][0][0] == "attr" and n[2][0][1] in entry
            return present if n[1] == "attribute_exists" else not present
        if kind == "cmp":
            return compare(n[1], value(n[2], entry), value(n[3], entry), exact_for(n[2], n[3]))
        if kind == "between":
            v, exact = value(n[1], entry), exact_for(n[1])
            return v is not None and compare(">=", v, value(n[2], entry), exact) \
                and compare("<=", v, value(n[3], entry), exact)
        v, exact = value(n[1], entry), exact_for(n[1])
        return v is not None and any(compare("=", v, value(o, entry), exact) for o in n[2])

    return (lambda entry: holds(tree, entry)), None


def _vector_score(fn: str, query: list, vector: list) -> float:
    dot = sum(a * b for a, b in zip(query, vector))
    if fn == "DOT_PRODUCT":
        score = dot
    elif fn == "EUCLIDEAN":
        score = math.sqrt(sum((a - b) ** 2 for a, b in zip(query, vector)))
    else:
        norms = math.sqrt(sum(a * a for a in query)) * math.sqrt(sum(b * b for b in vector))
        score = 1.0 - (dot / norms if norms else 0.0)
    return _to_f32(score) or 0.0


_SEARCH_VECTORS_TYPES = {"TableName": "a string", "IndexName": "a string", "SearchVector": "a sequence", "TopK": "i32"}


def _search_vectors_shape_error(data) -> tuple | None:
    """SearchVectors reads its body with a strict deserialiser before any member is validated."""
    body = json.dumps(data, separators=(",", ":"))
    for key, value in data.items():
        if value is None and key in _SEARCH_VECTORS_TYPES:
            column = body.index(f'"{key}":null') + len(f'"{key}":null')
            return error_response_json("SerializationException",
                f"invalid type: null, expected {_SEARCH_VECTORS_TYPES[key]} at line 1 column {column}", 400)
    if "TableName" not in data:
        return error_response_json("ValidationException", f"missing field `TableName` at line 1 column {len(body)}", 400)
    return None


# VectorSearchRequestBytes: the larger of 1024 and a fixed part plus, per result, 66 bytes and each
# stored attribute at its value's size plus 2 (3 past 127 bytes); a returned vector adds 4 bytes a
# dimension and 1. The fixed part moved between 18 and 32 bytes a dimension in the captures (AWS
# capture via paritysuite, 2026-11-30).
_VECTOR_SEARCH_FLOOR_BYTES = 1024
_VECTOR_SEARCH_RESULT_BYTES = 66
_VECTOR_SEARCH_FIXED_BYTES_PER_DIMENSION = 24


def _search_vectors(data):
    err = _search_vectors_shape_error(data)
    if err:
        return err
    name = _normalize_table_name(data.get("TableName"))
    err = _validate_data_plane_table_name(name)
    if err:
        return err
    top_k = data.get("TopK")
    if not isinstance(top_k, int) or isinstance(top_k, bool) or top_k < 1:
        return error_response_json("ValidationException",
            f"1 validation error detected: Value '{top_k}' at 'topK' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1", 400)
    search_vector = data.get("SearchVector")
    if not isinstance(search_vector, list) or not search_vector:
        return error_response_json("ValidationException",
            "1 validation error detected: Value '[]' at 'searchVector' failed to satisfy constraint: "
            "Member must have length greater than or equal to 1", 400)
    if len(search_vector) > _VECTOR_MAX_DIMENSIONS:
        return error_response_json("ValidationException",
            "1 validation error detected: Value at 'searchVector' failed to satisfy constraint: "
            f"Member must have length less than or equal to {_VECTOR_MAX_DIMENSIONS}", 400)
    err = _validate_return_consumed_capacity(data)
    if err:
        return err
    table = _tables.get(name)
    if not table:
        return error_response_json("ResourceNotFoundException", "Requested resource not found", 400)
    if top_k > _VECTOR_TOPK_MAX:
        return error_response_json("ValidationException",
            f"Provided TopK value '{top_k}' is out of valid range. The value must be between 1 and {_VECTOR_TOPK_MAX} inclusive", 400)
    index_name = data.get("IndexName")
    vix = next((v for v in table.get("VectorIndexes") or [] if v["IndexName"] == index_name), None)
    phase = _vector_phase(vix) if vix else None
    if vix is None or phase == "allocating":
        return error_response_json("ValidationException",
            f"The table does not have the specified index: {index_name}", 400)
    if phase == "backfilling":
        return error_response_json("ValidationException",
            f"Cannot search backfilling vector index: {index_name}", 400)
    query = []
    for element in search_vector:
        value = _to_f32(element.get("N")) if isinstance(element, dict) and set(element) == {"N"} else None
        if value is None:
            return error_response_json("ValidationException",
                "Search vector contains invalid values. All values in the search vector must be a 32-bit "
                "floating-point number attribute", 400)
        query.append(value)
    if len(query) != vix["Dimensions"]:
        return error_response_json("ValidationException",
            f"Input search vector dimension {len(query)} does not match vector index dimension {vix['Dimensions']}", 400)
    condition = data.get("SearchConditionExpression")
    passes = None
    if condition:
        passes, msg = _vector_condition(condition, data.get("ExpressionAttributeNames") or {},
                                        data.get("ExpressionAttributeValues") or {}, vix, table)
        if msg:
            return error_response_json("ValidationException", msg, 400)
    elif _vector_hash_attr(vix):
        return error_response_json("ValidationException",
            "SearchConditionExpression must be provided when SearchSchema has a HASH key", 400)

    attr = vix["VectorAttribute"]["AttributeName"]
    scored = []
    for item in (it for bucket in list(table["items"].values()) for it in list(bucket.values())):
        entry = _vector_entry(table, vix, item)
        if entry is None or (passes is not None and not passes(entry)):
            continue
        vector = [float(v["N"]) for v in entry[attr]["L"]]
        scored.append((_vector_score(vix["DistanceFunction"], query, vector), entry))
    scored.sort(key=lambda pair: -pair[0] if vix["DistanceFunction"] == "DOT_PRODUCT" else pair[0])
    results = []
    searched = _VECTOR_SEARCH_FIXED_BYTES_PER_DIMENSION * vix["Dimensions"]
    for score, entry in scored[:top_k]:
        if data.get("ProjectionExpression"):
            shown = _project_item(entry, data["ProjectionExpression"], data.get("ExpressionAttributeNames") or {})
        else:
            shown = {k: v for k, v in entry.items() if k != attr}
        results.append({"Item": shown, "Score": score})
        searched += _VECTOR_SEARCH_RESULT_BYTES + sum(
            _attribute_value_size(v) + (3 if _attribute_value_size(v) >= 128 else 2)
            for k, v in entry.items() if k != attr)
        if attr in shown:
            searched += 4 * vix["Dimensions"] + 1
    result = {"SearchResults": results}
    if data.get("ReturnConsumedCapacity", "NONE") != "NONE":
        result["ConsumedCapacity"] = {"VectorSearchRequestBytes": float(max(_VECTOR_SEARCH_FLOOR_BYTES, searched))}
    return json_response(result)


def _key_type_mismatch_reason(table, attrs):
    """Return the AWS message for a key attribute present with the wrong type,
    else None. Unlike an empty key value (which real AWS rejects up front with a
    ValidationException), a wrong-typed key inside a transaction is surfaced as a
    per-item ValidationError cancellation reason."""
    if not isinstance(attrs, dict):
        return None
    for key_name in (table.get("pk_name"), table.get("sk_name")):
        if not key_name or key_name not in attrs:
            continue
        expected = _get_attr_type(table, key_name)
        raw = attrs.get(key_name)
        if isinstance(raw, dict) and len(raw) == 1:
            actual = next(iter(raw))
            if actual != expected:
                return (f"One or more parameter values were invalid: "
                        f"Type mismatch for key {key_name} expected: {expected} actual: {actual}")
    return None


def _transact_validation_cancel_response(total, val_reasons):
    """Build a TransactionCanceledException whose CancellationReasons carry a
    positional ValidationError for each failing member (Code "None" otherwise),
    matching how real DynamoDB reports per-item validation failures in a
    transaction (wrong-typed keys, update-expression type errors)."""
    reasons = []
    for i in range(total):
        if i in val_reasons:
            reasons.append({"Code": "ValidationError", "Message": val_reasons[i]})
        else:
            reasons.append({"Code": "None"})
    msg = ("Transaction cancelled, please refer cancellation reasons for specific reasons ["
           + ", ".join(r["Code"] for r in reasons) + "]")
    body = json.dumps({
        "__type": "TransactionCanceledException",
        "message": msg,
        "CancellationReasons": reasons,
    }, ensure_ascii=False).encode("utf-8")
    return 400, {
        "Content-Type": "application/x-amz-json-1.0",
        "x-amzn-errortype": "TransactionCanceledException",
    }, body


def _between_bounds_error(lo_av, hi_av):
    """Static BETWEEN bounds check for KeyConditionExpression. AWS rejects an
    inverted range (lower > upper) with a ValidationException at parse time."""
    if not isinstance(lo_av, dict) or not isinstance(hi_av, dict):
        return None
    if len(lo_av) != 1 or len(hi_av) != 1:
        return None
    (lt, lv), = lo_av.items()
    (ht, hv), = hi_av.items()
    if lt != ht:
        return None
    try:
        if lt == "N":
            inverted = Decimal(lv) > Decimal(hv)
        elif lt == "B":
            inverted = base64.b64decode(lv) > base64.b64decode(hv)
        else:
            inverted = str(lv) > str(hv)
    except (InvalidOperation, TypeError, ValueError, binascii.Error):
        return None
    if not inverted:
        return None
    return error_response_json("ValidationException",
        "Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be greater than or equal to lower bound; "
        f"lower bound operand: AttributeValue: {{{lt}:{lv}}}, upper bound operand: AttributeValue: {{{ht}:{hv}}}", 400)


def _empty_key_value_error(key_name, raw_value):
    """AWS rejects empty string/binary values for key attributes on every data
    plane operation (reads and deletes included), not just writes."""
    if not isinstance(raw_value, dict) or len(raw_value) != 1:
        return None
    (vtype, vval), = raw_value.items()
    if vtype == "S" and vval == "":
        return error_response_json("ValidationException",
            f"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: {key_name}", 400)
    if vtype == "B" and vval in ("", b""):
        return error_response_json("ValidationException",
            f"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty binary value. Key: {key_name}", 400)
    return None


def _resolve_index_keys(table, index_name):
    if not index_name:
        return table["pk_name"], table["sk_name"], False
    for gsi in table.get("GlobalSecondaryIndexes", []):
        if gsi["IndexName"] == index_name:
            pk = sk = None
            for ks in gsi["KeySchema"]:
                if ks["KeyType"] == "HASH":  pk = ks["AttributeName"]
                elif ks["KeyType"] == "RANGE": sk = ks["AttributeName"]
            return pk, sk, True
    for lsi in table.get("LocalSecondaryIndexes", []):
        if lsi["IndexName"] == index_name:
            pk = sk = None
            for ks in lsi["KeySchema"]:
                if ks["KeyType"] == "HASH":  pk = ks["AttributeName"]
                elif ks["KeyType"] == "RANGE": sk = ks["AttributeName"]
            return pk, sk, False
    return table["pk_name"], table["sk_name"], False


def _get_attr_type(table, attr_name):
    for ad in table.get("AttributeDefinitions", []):
        if ad["AttributeName"] == attr_name:
            return ad["AttributeType"]
    return "S"


def _sort_key_value(attr, sk_type):
    if attr is None:
        if sk_type == "N":
            return Decimal(0)
        if sk_type == "B":
            return b""
        return ""
    val = _extract_key_val(attr)
    if sk_type == "N":
        try:
            return Decimal(val)
        except (InvalidOperation, TypeError, ValueError):
            return Decimal(0)
    if sk_type == "B":
        # Bytewise ordering matches real DynamoDB. Wire form is base64.
        if isinstance(val, bytes):
            return val
        try:
            import base64
            return base64.b64decode(val)
        except Exception:
            return b""
    return val


def _extract_pk_from_condition(condition, attr_values, attr_names, pk_name):
    if not condition:
        return None
    pk_refs = [pk_name]
    for alias, real in attr_names.items():
        if real == pk_name:
            pk_refs.append(alias)
    for ref in pk_refs:
        m = re.search(rf'(?:^|[\s(]){re.escape(ref)}\s*=\s*(:\w+)', condition)
        if m and m.group(1) in attr_values:
            return _extract_key_val(attr_values[m.group(1)])
        m = re.search(rf'(:\w+)\s*=\s*{re.escape(ref)}(?:$|[\s)])', condition)
        if m and m.group(1) in attr_values:
            return _extract_key_val(attr_values[m.group(1)])
    return None


def _key_condition_av(condition, key_conditions, eav, attr_names, key_name):
    """The typed AttributeValue bound to ``key_name`` in a Query key condition,
    for the type-vs-schema check. Covers legacy KeyConditions and the
    KeyConditionExpression forms (``key <op> :v`` / ``:v = key``,
    ``begins_with(key, :v)``, ``key BETWEEN :lo AND :hi``); returns the first
    bound value, which is enough to catch a type mismatch."""
    if key_conditions:
        cond = key_conditions.get(key_name)
        if isinstance(cond, dict):
            avl = cond.get("AttributeValueList") or []
            return avl[0] if avl else None
        return None
    if not condition:
        return None
    refs = [key_name] + [a for a, r in attr_names.items() if r == key_name]
    for ref in refs:
        for pat in (rf'(?:^|[\s(]){re.escape(ref)}\s*(?:<=|>=|=|<|>)\s*(:\w+)',
                    rf'(:\w+)\s*(?:<=|>=|=|<|>)\s*{re.escape(ref)}(?:$|[\s)])',
                    rf'begins_with\s*\(\s*{re.escape(ref)}\s*,\s*(:\w+)\s*\)',
                    rf'{re.escape(ref)}\s+BETWEEN\s+(:\w+)'):
            m = re.search(pat, condition, re.I)
            if m and m.group(1) in eav:
                return eav[m.group(1)]
    return None


# ---------------------------------------------------------------------------
# Pagination helpers
# ---------------------------------------------------------------------------

def _index_order_value(item, name, type_hint):
    """Single position in the GSI/LSI ordering tuple. Hash-only items, sparse
    GSIs, or items missing a key get a stable filler so tuples remain
    comparable across the candidate set."""
    if not name or name not in item:
        return Decimal(0) if type_hint == "N" else ""
    return _sort_key_value(item.get(name), type_hint)


def _multi_sort_condition_error(tokens, ean, range_names) -> str | None:
    """Sort-key attributes of a multi-attribute key are queried left to right, with equality on all
    but the last one named."""
    ops = {}
    i = 0
    while i < len(tokens):
        kind, val = tokens[i]
        if kind == "IDENT" and val.lower() == "begins_with" and i + 2 < len(tokens):
            arg = tokens[i + 2]
            name = ean.get(arg[1]) if arg[0] == "NAME_REF" else arg[1]
            ops.setdefault(name, []).append("range")
            i += 3
            continue
        name = ean.get(val) if kind == "NAME_REF" else (val if kind == "IDENT" else None)
        if name in range_names and i + 1 < len(tokens):
            eq = tokens[i + 1][0] == "EQ" or (i >= 2 and tokens[i - 1][0] == "EQ" and tokens[i - 2][0] == "VALUE_REF")
            ops.setdefault(name, []).append("eq" if eq else "range")
        i += 1
    used = [n for n in range_names if n in ops]
    if any(len(ops[n]) != 1 for n in used):
        return "Query key condition not supported"
    if not used:
        return None
    last = used[-1]
    lacking = [n for n in range_names[:range_names.index(last)] if ops.get(n) != ["eq"]]
    if lacking:
        return (f"RANGE key attributes {', '.join(lacking)} must have equality conditions specified in the query "
                f"because a condition is present on key attribute {last}")
    return None


def _index_order_keys(table, sk_name):
    """Ordered list of (attr_name, attr_type) used to sort a GSI/LSI Query
    result deterministically: (INDEX_SORT, BASE_PK, BASE_SK). Real DynamoDB
    orders by (INDEX_HASH, INDEX_SORT, BASE_PK, BASE_SK); INDEX_HASH is fixed
    per Query so it drops out of the ordering. The base-table keys break ties
    when multiple items share the same INDEX_SORT value (or when the GSI is
    hash-only)."""
    seen = set()
    keys = []
    index_sorts = list(sk_name) if isinstance(sk_name, (list, tuple)) else [sk_name]
    for n in (*index_sorts, table.get("pk_name"), table.get("sk_name")):
        if n and n not in seen:
            seen.add(n)
            keys.append((n, _get_attr_type(table, n)))
    return keys


def _apply_exclusive_start_key(candidates, esk, pk_name, sk_name, scan_forward=True, table=None):
    """Skip past the ESK cursor item, breaking ties on the GSI sort key with
    the base table's primary key — same hidden ordering real DynamoDB uses."""
    if not esk or not candidates:
        return candidates
    # Hash-only base-table query — candidates are uniquely keyed by pk, so a
    # cursor at all simply means "we already returned this one item."
    if table is None and not sk_name:
        start_pk = _extract_key_val(esk.get(pk_name, {}))
        found = False
        result = []
        for item in candidates:
            if found:
                result.append(item)
            elif _extract_key_val(item.get(pk_name, {})) == start_pk:
                found = True
        return result
    keys = _index_order_keys(table, sk_name) if table is not None else []
    if not keys:
        # Fall back to the legacy single-key compare for callers that didn't
        # pass `table` (no GSI tiebreak available).
        if not sk_name or sk_name not in esk:
            return candidates
        start_sk = esk[sk_name]
        result = []
        for item in candidates:
            if item.get(sk_name) is None:
                continue
            op = '>' if scan_forward else '<'
            if _compare_ddb(item.get(sk_name), op, start_sk):
                result.append(item)
        return result
    cursor = tuple(_index_order_value(esk, n, t) for n, t in keys)
    result = []
    for item in candidates:
        item_tuple = tuple(_index_order_value(item, n, t) for n, t in keys)
        if scan_forward:
            if item_tuple > cursor:
                result.append(item)
        else:
            if item_tuple < cursor:
                result.append(item)
    return result


def _apply_exclusive_start_key_scan(all_items, esk, table):
    pk_name = table["pk_name"]
    sk_name = table["sk_name"]
    start_pk = _extract_key_val(esk.get(pk_name, {}))
    start_sk = _extract_key_val(esk.get(sk_name, {})) if sk_name and sk_name in esk else ""
    result = []
    for item in all_items:
        item_pk = _extract_key_val(item.get(pk_name, {}))
        item_sk = _extract_key_val(item.get(sk_name, {})) if sk_name and sk_name in item else ""
        if (item_pk, item_sk) > (start_pk, start_sk):
            result.append(item)
    return result


def _build_key(item, pk_name, sk_name):
    key = {}
    if pk_name and pk_name in item:
        key[pk_name] = item[pk_name]
    if sk_name and sk_name in item:
        key[sk_name] = item[sk_name]
    return key


# ---------------------------------------------------------------------------
# Projection helpers
# ---------------------------------------------------------------------------

def _apply_projection(item, data):
    proj = data.get("ProjectionExpression")
    ean = data.get("ExpressionAttributeNames", {})
    if proj:
        return _project_item(item, proj, ean)
    atg = data.get("AttributesToGet")
    if atg:
        # Legacy AttributesToGet: return ONLY the specified attributes, do NOT
        # auto-include key attributes (matches real AWS behavior).
        return {k: item[k] for k in atg if k in item}
    return item


def _projection_top_names(data) -> set:
    proj = data.get("ProjectionExpression")
    if proj:
        toks = [t for t in _tokenize(proj) if t[0] != "EOF"]
        ean = data.get("ExpressionAttributeNames", {})
        return {p[0] for p in (_parse_path_from_tokens(part, ean) for part in _split_by_comma(toks)) if p}
    return set(data.get("AttributesToGet") or [])


def _filter_top_names(data) -> list:
    """Top-level attribute names a FilterExpression or QueryFilter reads, in written order."""
    names = list((data.get("QueryFilter") or data.get("ScanFilter") or {}).keys())
    expr = data.get("FilterExpression")
    if isinstance(expr, str) and expr.strip():
        tokens = _tokenize(expr)
        ean = data.get("ExpressionAttributeNames") or {}
        for i, tok in enumerate(tokens):
            if i and tokens[i - 1][0] in ("DOT",):
                continue
            if tok[0] == "NAME_REF":
                names.append(ean.get(tok[1], tok[1]))
            elif (tok[0] == "IDENT" and tok[1].upper() not in ("AND", "OR", "NOT", "BETWEEN", "IN")
                  and tokens[i + 1][0] != "LPAREN"):
                names.append(tok[1])
    return list(dict.fromkeys(names))


def _index_read_error(table, index_name, data, query):
    """What a Query or Scan of a secondary index that does not project everything refuses (AWS capture
    via paritysuite): Select ALL_ATTRIBUTES or a projection naming an unprojected attribute on a global
    index, and a Query filter on an unprojected attribute of either kind."""
    gsi = next((i for i in table.get("GlobalSecondaryIndexes") or [] if i.get("IndexName") == index_name), None)
    idx = gsi or next((i for i in table.get("LocalSecondaryIndexes") or [] if i.get("IndexName") == index_name), None)
    if not idx or (idx.get("Projection") or {}).get("ProjectionType", "ALL") == "ALL":
        return None
    invalid = "One or more parameter values were invalid: "
    if gsi and data.get("Select") == "ALL_ATTRIBUTES":
        return error_response_json("ValidationException",
            invalid + f"Select type ALL_ATTRIBUTES is not supported for global secondary index {index_name} "
            "because its projection type is not ALL", 400)
    def unheld(names):
        held = set(_apply_index_projection({n: True for n in names}, table, index_name))
        return [n for n in names if n not in held]
    if gsi:
        try:
            missing = unheld(list(_projection_top_names(data)))
        except Exception:
            missing = []
        if missing:
            return error_response_json("ValidationException",
                invalid + f"Global secondary index {index_name} does not project [{', '.join(_java_hash_set_order(missing))}]", 400)
    if query:
        missing = unheld(_filter_top_names(data))
        if missing:
            return error_response_json("ValidationException",
                invalid + f"Secondary index {index_name} does not project one or more filter attributes: "
                f"[{', '.join(missing)}]", 400)
    return None


def _lsi_fetches(table, index_name, data) -> bool:
    """A read of a local secondary index that asks for what the index does not hold fetches each
    whole item from the table."""
    idx = next((i for i in table.get("LocalSecondaryIndexes") or [] if i.get("IndexName") == index_name), None)
    if not idx or (idx.get("Projection") or {}).get("ProjectionType", "ALL") == "ALL":
        return False
    if data.get("Select") == "ALL_ATTRIBUTES":
        return True
    held = set(_apply_index_projection({n: True for n in _projection_top_names(data)}, table, index_name))
    return bool(_projection_top_names(data) - held)


def _read_charge(table, index_name, data, page, fetch):
    """(table units, index units) of a Query or Scan page. The bytes read are added up and rounded to
    4 KB once; a fetch from the table rounds each item on its own (AWS capture via paritysuite)."""
    per_block = 1.0 if data.get("ConsistentRead") else 0.5
    if not index_name:
        return _read_blocks(sum(_item_size_bytes(it) for it in page)) * per_block, 0.0
    index_units = _read_blocks(sum(_item_size_bytes(_apply_index_projection(it, table, index_name))
                                   for it in page)) * per_block
    table_units = sum(_read_blocks(_item_size_bytes(it)) for it in page) * per_block if fetch else 0.0
    return table_units, index_units


def _apply_index_projection(item, table, index_name):
    """Restrict an item to the attributes that the queried index actually
    projects. AWS GSIs/LSIs declare a Projection of ALL / KEYS_ONLY / INCLUDE
    [NonKeyAttributes]; only those attributes are visible through the index.
    Returns the trimmed dict (with original wrapping)."""
    if not index_name:
        return item
    idx_def = None
    for collection in ("GlobalSecondaryIndexes", "LocalSecondaryIndexes"):
        for idx in (table.get(collection) or []):
            if idx.get("IndexName") == index_name:
                idx_def = idx
                break
        if idx_def:
            break
    if not idx_def:
        return item
    proj_cfg = idx_def.get("Projection") or {}
    ptype = proj_cfg.get("ProjectionType", "ALL")
    if ptype == "ALL":
        return item
    # Always keep base-table keys + the index's own keys.
    keep = set()
    keep.add(table.get("pk_name"))
    if table.get("sk_name"):
        keep.add(table["sk_name"])
    for ks in (idx_def.get("KeySchema") or []):
        an = ks.get("AttributeName")
        if an:
            keep.add(an)
    if ptype == "INCLUDE":
        for nk in (proj_cfg.get("NonKeyAttributes") or []):
            keep.add(nk)
    # KEYS_ONLY: only the keys (already added).
    return {k: v for k, v in item.items() if k in keep}


def _parse_projection_path(path: str, attr_names: dict) -> list:
    """Parse a ProjectionExpression path segment list.

    Examples:
        "a"            -> [("name","a")]
        "a.b"          -> [("name","a"),("name","b")]
        "a[0]"         -> [("name","a"),("index",0)]
        "#root.sub[2]" -> [("name","ROOT"),("name","sub"),("index",2)] (after EAN sub)
    """
    parts = []
    i = 0
    s = path.strip()
    while i < len(s):
        if s[i] == ".":
            i += 1
            continue
        if s[i] == "[":
            j = s.index("]", i)
            parts.append(("index", int(s[i + 1:j])))
            i = j + 1
            continue
        # Read a name token up to next . or [
        j = i
        while j < len(s) and s[j] not in (".", "["):
            j += 1
        token = s[i:j]
        if token.startswith("#"):
            token = attr_names.get(token, token)
        parts.append(("name", token))
        i = j
    return parts


def _project_one(node, path_parts):
    """Walk `path_parts` into a DynamoDB AttributeValue `node` and return a
    pruned copy that contains only the path, or None if the path doesn't
    exist. For list indices, returns a sparse dict-based representation
    so that _merge_projection can identify and merge same-index paths."""
    if not path_parts:
        return node
    if not isinstance(node, dict) or len(node) != 1:
        return None
    (vtype, vval), = node.items()
    kind, key = path_parts[0]
    rest = path_parts[1:]
    if kind == "name":
        if vtype != "M" or not isinstance(vval, dict) or key not in vval:
            return None
        sub = _project_one(vval[key], rest)
        if sub is None:
            return None
        return {"M": {key: sub}}
    if kind == "index":
        if vtype != "L" or not isinstance(vval, list):
            return None
        if key < 0 or key >= len(vval):
            return None
        sub = _project_one(vval[key], rest)
        if sub is None:
            return None
        # Represent as a sparse list with the element at position `key`.
        # This allows _merge_projection to correctly merge same-index paths.
        sparse = [None] * (key + 1)
        sparse[key] = sub
        return {"L": sparse}
    return None


def _merge_projection(into: dict | None, add: dict | None) -> dict | None:
    """Merge two projection-result AttributeValues at the same level.
    Both must share the same wrapping type (M or L); merging M unions keys,
    merging L merges elements that share the same index (AWS behaviour: two
    paths referencing sub-attributes of the same list index produce one element,
    not two separate single-element lists)."""
    if into is None:
        return add
    if add is None:
        return into
    if not isinstance(into, dict) or not isinstance(add, dict):
        return into
    if len(into) != 1 or len(add) != 1:
        return into
    (it_t, it_v), = into.items()
    (ad_t, ad_v), = add.items()
    if it_t != ad_t:
        return into
    if it_t == "M" and isinstance(it_v, dict) and isinstance(ad_v, dict):
        merged = dict(it_v)
        for k, v in ad_v.items():
            merged[k] = _merge_projection(merged.get(k), v) if k in merged else v
        return {"M": merged}
    if it_t == "L" and isinstance(it_v, list) and isinstance(ad_v, list):
        # AWS merges sub-attributes of the same list index into one element.
        # We reconstruct a merged list: for each index present in either side,
        # deep-merge the elements if both sides provide it, otherwise take
        # whichever side has it.
        # Represent each list as a dict[index -> value] for merging.
        def _to_indexed(lst):
            return {i: v for i, v in enumerate(lst)}
        into_idx = _to_indexed(it_v)
        add_idx = _to_indexed(ad_v)
        all_indices = sorted(set(into_idx) | set(add_idx))
        merged_list = []
        for idx in all_indices:
            if idx in into_idx and idx in add_idx:
                merged_list.append(_merge_projection(into_idx[idx], add_idx[idx]))
            elif idx in into_idx:
                merged_list.append(into_idx[idx])
            else:
                merged_list.append(add_idx[idx])
        return {"L": merged_list}
    return into


def _project_item(item, proj_expr, attr_names):
    """Apply a ProjectionExpression to an item, supporting nested map paths
    and list indexes. Multiple paths under the same root attribute are merged."""
    if not proj_expr:
        return item
    # AWS-keyword check on each unaliased root identifier.
    paths = [a.strip() for a in proj_expr.split(",") if a.strip()]
    for path in paths:
        head = path.split(".")[0].split("[")[0].strip()
        if head and not head.startswith("#") and head.upper() in AWS_KEYWORDS:
            raise ValueError(f"Invalid ProjectionExpression: Attribute name is a reserved keyword; reserved keyword: {head}")

    # Resolve all paths to their canonical (alias-substituted) string forms
    # and check for duplicates or parent/child overlaps — AWS rejects these.
    resolved_paths = []
    for path in paths:
        parts = _parse_projection_path(path, attr_names or {})
        resolved_paths.append(parts)

    def _path_str(parts):
        s = ""
        for kind, key in parts:
            if kind == "name":
                s += ("." if s else "") + key
            else:
                s += f"[{key}]"
        return s

    canonical = [_path_str(p) for p in resolved_paths]
    # Check for duplicates and parent/child overlaps.
    for i, p1 in enumerate(canonical):
        for j, p2 in enumerate(canonical):
            if i >= j:
                continue
            if p1 == p2:
                raise ValueError(
                    f"Invalid ProjectionExpression: Two document paths overlap with each other; "
                    f"must remove or rewrite one of these paths; path one: [{p1}], path two: [{p2}]"
                )
            # Check parent/child: p1 is ancestor of p2 if p2 starts with p1 followed by . or [
            p1_prefix_dot = p1 + "."
            p1_prefix_bracket = p1 + "["
            if p2.startswith(p1_prefix_dot) or p2.startswith(p1_prefix_bracket):
                raise ValueError(
                    f"Invalid ProjectionExpression: Two document paths overlap with each other; "
                    f"must remove or rewrite one of these paths; path one: [{p1}], path two: [{p2}]"
                )
            if p1.startswith(p2 + ".") or p1.startswith(p2 + "["):
                raise ValueError(
                    f"Invalid ProjectionExpression: Two document paths overlap with each other; "
                    f"must remove or rewrite one of these paths; path one: [{p2}], path two: [{p1}]"
                )

    result: dict = {}
    for parts in resolved_paths:
        if not parts:
            continue
        root_kind, root_name = parts[0]
        if root_kind != "name":
            continue
        if root_name not in item:
            continue
        sub = _project_one(item[root_name], parts[1:])
        if sub is None:
            continue
        if root_name in result:
            result[root_name] = _merge_projection(result[root_name], sub)
        else:
            result[root_name] = sub
    # Compact sparse lists per attribute: `result` maps attribute names to
    # AttributeValues, so compaction runs on each value (never on the outer
    # map, whose keys are attribute names, not type tags).
    return {name: _compact_projection(av) for name, av in result.items()}


def _compact_projection(value):
    """Recursively compact projection results: remove None placeholders from
    sparse L lists, preserving order of non-None elements."""
    if not isinstance(value, dict):
        return value
    if len(value) == 1:
        (vtype, vval), = value.items()
        if vtype == "L" and isinstance(vval, list):
            compacted = [_compact_projection(x) for x in vval if x is not None]
            return {"L": compacted}
        if vtype == "M" and isinstance(vval, dict):
            return {"M": {k: _compact_projection(v) for k, v in vval.items()}}
    return value


# ---------------------------------------------------------------------------
# Misc helpers
# ---------------------------------------------------------------------------

# Derived per table, never persisted: {index_name: {index hash value:
# {(base_pk, base_sk): None}}} (insertion-ordered), so a GSI/LSI Query reads its own partition
# instead of every item. Built on first use; dropped whenever items are
# replaced wholesale or the index set changes.
_INDEX_MEMBERS = "_index_members"


def _index_key_lists(index):
    """(HASH names, RANGE names) of an index KeySchema, in order; a GSI may
    have up to four of each (multi-attribute keys)."""
    schema = index.get("KeySchema", [])
    return ([k.get("AttributeName") for k in schema if k.get("KeyType") == "HASH"],
            [k.get("AttributeName") for k in schema if k.get("KeyType") == "RANGE"])


def _index_def(table, index_name):
    for index in table.get("GlobalSecondaryIndexes", []) + table.get("LocalSecondaryIndexes", []):
        if index.get("IndexName") == index_name:
            return index
    return None


def _index_key_schemas(table):
    for index in table.get("GlobalSecondaryIndexes", []) + table.get("LocalSecondaryIndexes", []):
        hashes, ranges = _index_key_lists(index)
        yield index.get("IndexName"), hashes, ranges


def _index_partition(item, hashes, ranges):
    """The index partition of an item: its HASH value, or the tuple of them
    for a multi-attribute key; None when any key attribute is missing."""
    if not hashes or any(n not in item for n in hashes + ranges):
        return None
    if len(hashes) == 1:
        return _extract_key_val(item[hashes[0]])
    return tuple(_extract_key_val(item[n]) for n in hashes)


def _index_key_types_hold(table, item, names) -> bool:
    """An item whose index key is of another type than the definition is left out of the index."""
    types = {ad.get("AttributeName"): ad.get("AttributeType") for ad in table.get("AttributeDefinitions") or []}
    return all(n not in types or (isinstance(item.get(n), dict) and types[n] in item[n]) for n in names)


def _index_members(table):
    members = table.get(_INDEX_MEMBERS)
    if members is None:
        members = {}
        for name, hash_key, range_key in _index_key_schemas(table):
            partitions = members.setdefault(name, {})
            for base_pk, sk_map in table["items"].items():
                for base_sk, item in sk_map.items():
                    partition = _index_partition(item, hash_key, range_key)
                    if partition is not None and _index_key_types_hold(table, item, hash_key + range_key):
                        partitions.setdefault(partition, {})[(base_pk, base_sk)] = None
        table[_INDEX_MEMBERS] = members
    return members


def _index_item(table, base_pk, base_sk, item, add):
    members = table.get(_INDEX_MEMBERS)
    if members is None:
        return
    for name, hash_key, range_key in _index_key_schemas(table):
        if name not in members:
            table.pop(_INDEX_MEMBERS, None)
            return
        partition = _index_partition(item, hash_key, range_key)
        if partition is None or not _index_key_types_hold(table, item, hash_key + range_key):
            continue
        partitions = members[name]
        if add:
            partitions.setdefault(partition, {})[(base_pk, base_sk)] = None
        elif partition in partitions:
            partitions[partition].pop((base_pk, base_sk), None)
            if not partitions[partition]:
                del partitions[partition]


def _set_item(table, pk_val, sk_val, item):
    """Store an item, keeping ItemCount and index membership current."""
    old_item = table["items"].get(pk_val, {}).get(sk_val)
    if old_item is not None:
        _index_item(table, pk_val, sk_val, old_item, add=False)
    else:
        table["ItemCount"] = table.get("ItemCount", 0) + 1
        table["TableSizeBytes"] = table["ItemCount"] * 200
    table["items"].setdefault(pk_val, {})[sk_val] = item
    _index_item(table, pk_val, sk_val, item, add=True)
    _pitr_record(table, pk_val, sk_val, item)
    return old_item


def _remove_item(table, pk_val, sk_val):
    """Delete an item, keeping ItemCount and index membership current."""
    sk_map = table["items"].get(pk_val)
    old_item = sk_map.pop(sk_val, None) if sk_map is not None else None
    if sk_map is not None and not sk_map:
        del table["items"][pk_val]
    if old_item is not None:
        _index_item(table, pk_val, sk_val, old_item, add=False)
        table["ItemCount"] = max(0, table.get("ItemCount", 0) - 1)
        table["TableSizeBytes"] = table["ItemCount"] * 200
        _pitr_record(table, pk_val, sk_val, None)
    return old_item


def _pitr_record(table, pk_val, sk_val, item):
    """Each write to a table with PITR, kept so a restore can rebuild any moment in the window."""
    history = table.get("_pitr")
    if history is not None:
        history["log"].append([time.time(), pk_val, sk_val, copy.deepcopy(item)])


def _pitr_items_at(table, when):
    history = table["_pitr"]
    items = copy.deepcopy(history["base"])
    for ts, pk_val, sk_val, item in history["log"]:
        if ts > when:
            break
        if item is None:
            items.get(pk_val, {}).pop(sk_val, None)
            if pk_val in items and not items[pk_val]:
                del items[pk_val]
        else:
            items.setdefault(pk_val, {})[sk_val] = copy.deepcopy(item)
    return items


def _pitr_window(table, now=None):
    """(earliest, latest) restorable times: the earliest is the whole second PITR was enabled in, the
    latest stays there for five minutes and then follows five minutes behind (AWS capture via
    paritysuite)."""
    now = time.time() if now is None else now
    days = _pitr_settings.get(table["TableName"]) or 35
    earliest = max(float(int(table["_pitr"]["since"])), float(int(now - days * 86400)))
    return earliest, max(earliest, now - 300)


def _items_replaced(table):
    """After table["items"] is swapped wholesale: recount and rebuild lazily."""
    table.pop(_INDEX_MEMBERS, None)
    _update_counts(table)


def _update_counts(table):
    count = sum(len(v) for v in table["items"].values())
    table["ItemCount"] = count
    table["TableSizeBytes"] = count * 200


def _check_legacy_comparison(item_val, op, attr_vals):
    """Evaluate a single legacy ComparisonOperator against an item attribute.

    Supports all DynamoDB legacy comparison operators:
    EQ, NE, LE, LT, GE, GT, NOT_NULL, NULL, CONTAINS, NOT_CONTAINS,
    BEGINS_WITH, IN, BETWEEN.

    Uses the type-aware _compare_ddb / _ddb_comparable helpers so that numeric
    comparisons work correctly (e.g. ``{"N":"10"} > {"N":"2"}``).
    """
    if op == "NOT_NULL":
        return item_val is not None
    if op == "NULL":
        return item_val is None
    if op == "EQ":
        return item_val is not None and _ddb_equals(item_val, attr_vals[0])
    if op == "NE":
        return item_val is None or not _ddb_equals(item_val, attr_vals[0])
    if op in ("LE", "LT", "GE", "GT"):
        sym = {"LE": "<=", "LT": "<", "GE": ">=", "GT": ">"}[op]
        return item_val is not None and _compare_ddb(item_val, sym, attr_vals[0])
    if op == "BETWEEN":
        return (item_val is not None
                and _compare_ddb(item_val, ">=", attr_vals[0])
                and _compare_ddb(item_val, "<=", attr_vals[1]))
    if op == "IN":
        return item_val is not None and any(_ddb_equals(item_val, v) for v in attr_vals)
    if op == "BEGINS_WITH":
        if item_val is None:
            return False
        val = _extract_key_val(item_val)
        target = _extract_key_val(attr_vals[0]) if attr_vals else ""
        return str(val).startswith(str(target))
    if op == "CONTAINS":
        if item_val is None:
            return False
        # For sets (SS/NS/BS), check membership; for S/B, check substring.
        item_type = _ddb_type(item_val)
        if item_type in ("SS", "NS", "BS"):
            target_val = _extract_key_val(attr_vals[0]) if attr_vals else ""
            return target_val in item_val[item_type]
        if item_type == "L":
            return any(_ddb_equals(el, attr_vals[0]) for el in item_val["L"])
        val = _extract_key_val(item_val)
        target = _extract_key_val(attr_vals[0]) if attr_vals else ""
        return str(target) in str(val)
    if op == "NOT_CONTAINS":
        if item_val is None:
            return True
        item_type = _ddb_type(item_val)
        if item_type in ("SS", "NS", "BS"):
            target_val = _extract_key_val(attr_vals[0]) if attr_vals else ""
            return target_val not in item_val[item_type]
        if item_type == "L":
            return not any(_ddb_equals(el, attr_vals[0]) for el in item_val["L"])
        val = _extract_key_val(item_val)
        target = _extract_key_val(attr_vals[0]) if attr_vals else ""
        return str(target) not in str(val)
    return True


def _evaluate_legacy_filter(item, scan_filter):
    """Evaluate legacy ScanFilter/QueryFilter conditions (implicit AND)."""
    for attr_name, condition in scan_filter.items():
        op = condition.get("ComparisonOperator", "")
        attr_vals = condition.get("AttributeValueList", [])
        if not _check_legacy_comparison(item.get(attr_name), op, attr_vals):
            return False
    return True


def _evaluate_expected(item, expected, conditional_operator="AND"):
    """Evaluate legacy ``Expected`` conditions (comparison, Exists or Value shorthand) on an item."""
    results = []
    for attr_name, cond in expected.items():
        item_val = item.get(attr_name)

        # Shorthand: Exists / Value (cannot coexist with ComparisonOperator)
        if "ComparisonOperator" not in cond:
            if "Exists" in cond:
                if cond["Exists"]:
                    results.append(item_val is not None)
                else:
                    results.append(item_val is None)
                continue
            if "Value" in cond:
                results.append(item_val is not None and _ddb_equals(item_val, cond["Value"]))
                continue
            # If neither — treat as attribute must exist (AWS default)
            results.append(item_val is not None)
            continue

        op = cond["ComparisonOperator"]
        attr_vals = cond.get("AttributeValueList", [])
        # NOT_CONTAINS in Expected needs an attribute to look in (AWS capture).
        results.append(item_val is not None if op == "NOT_CONTAINS" and item_val is None
                       else _check_legacy_comparison(item_val, op, attr_vals))

    if conditional_operator == "OR":
        return any(results) if results else True
    return all(results)


_SET_TYPES = ("SS", "NS", "BS")


class _AttributeUpdatesValidationError(Exception):
    """Raised when AttributeUpdates contains an invalid action/type combination.

    Real DynamoDB rejects DELETE-with-Value where the existing attribute is not a
    set, and ADD where the existing attribute (or the supplied value) is not a
    Number or set type. The caller translates this to a ValidationException.
    """


def _apply_attribute_updates(item, attribute_updates):
    """Apply legacy ``AttributeUpdates`` to an item.

    Each key is an attribute name.  The value has ``Action`` (``PUT``,
    ``DELETE``, or ``ADD``; default ``PUT``) and optionally ``Value``
    (a DynamoDB-typed attribute value).
    """
    item = copy.deepcopy(item)
    for attr_name, update in attribute_updates.items():
        action = update.get("Action", "PUT")
        value = update.get("Value")

        if action == "PUT":
            if value is not None:
                item[attr_name] = value
        elif action == "DELETE":
            if value is None:
                # No value → remove the attribute entirely
                item.pop(attr_name, None)
            else:
                value_set_type = next((t for t in _SET_TYPES if t in value), None)
                if value_set_type is None:
                    raise _AttributeUpdatesValidationError(
                        "One or more parameter values were invalid: "
                        "Action DELETE is not supported for the type of value "
                        f"provided for attribute {attr_name}"
                    )
                existing = item.get(attr_name)
                if existing is None:
                    continue
                if value_set_type not in existing:
                    raise _AttributeUpdatesValidationError(
                        "One or more parameter values were invalid: "
                        f"Type mismatch for attribute {attr_name}"
                    )
                remaining = [v for v in existing[value_set_type] if v not in set(value[value_set_type])]
                if remaining:
                    item[attr_name] = {value_set_type: remaining}
                else:
                    item.pop(attr_name, None)
        elif action == "ADD":
            if value is None:
                continue
            existing = item.get(attr_name)
            value_type = next(iter(value.keys()), None)
            if value_type not in ("N",) + _SET_TYPES:
                raise _AttributeUpdatesValidationError(
                    "One or more parameter values were invalid: "
                    "Action ADD is only supported for Number and set types "
                    f"for attribute {attr_name}"
                )
            if existing is not None and value_type not in existing:
                raise _AttributeUpdatesValidationError(
                    "One or more parameter values were invalid: "
                    f"Type mismatch for attribute {attr_name}"
                )
            if value_type == "N":
                inc = Decimal(value["N"])
                cur = Decimal(existing["N"]) if existing and "N" in existing else Decimal(0)
                item[attr_name] = {"N": str(_DDB_NUM.add(cur, inc))}
            else:
                cur = set(existing[value_type]) if existing and value_type in existing else set()
                item[attr_name] = {value_type: sorted(cur | set(value[value_type]))}
    return item


def _extract_pk_from_key_conditions(key_conditions, pk_name):
    """Extract the partition key value from a legacy ``KeyConditions`` map.

    The partition key entry must use ``EQ`` with exactly one value.
    Returns the extracted string/number value, or ``None`` if not found.
    """
    pk_cond = key_conditions.get(pk_name)
    if not pk_cond:
        return None
    op = pk_cond.get("ComparisonOperator", "")
    attr_vals = pk_cond.get("AttributeValueList", [])
    if op != "EQ" or len(attr_vals) != 1:
        return None
    return _extract_key_val(attr_vals[0])


def _evaluate_key_conditions_item(item, key_conditions, pk_name):
    """Check whether *item* satisfies all ``KeyConditions`` entries.

    The partition key is always checked via EQ.  The sort key (if present)
    supports: EQ, LE, LT, GE, GT, BEGINS_WITH, BETWEEN.
    """
    for attr_name, cond in key_conditions.items():
        op = cond.get("ComparisonOperator", "")
        attr_vals = cond.get("AttributeValueList", [])
        if not _check_legacy_comparison(item.get(attr_name), op, attr_vals):
            return False
    return True


def _capacity_kb(nbytes: int) -> float:
    """Write units for an entry of `nbytes` bytes: 1 WCU per started KB."""
    return max(1.0, float(-(-nbytes // 1024)))


def _index_write_view(table, idx, item):
    """The (key signature, projected view) of `item` in index `idx`, or None
    when the item is absent from the index (missing an index key attribute)."""
    if not item:
        return None
    key_names = [ks.get("AttributeName") for ks in idx.get("KeySchema", []) or []]
    for k in key_names:
        if k not in item:
            return None
    proj = idx.get("Projection") or {}
    ptype = proj.get("ProjectionType", "ALL")
    if ptype == "ALL":
        view = dict(item)
    else:
        view = {}
        table_keys = [table.get("pk_name")] + ([table.get("sk_name")] if table.get("sk_name") else [])
        for k in list(key_names) + table_keys:
            if k and k in item:
                view[k] = item[k]
        if ptype == "INCLUDE":
            for k in proj.get("NonKeyAttributes") or []:
                if k in item:
                    view[k] = item[k]
    key_sig = json.dumps([item.get(k) for k in key_names], sort_keys=True)
    return key_sig, view


def _index_write_units(table, idx, old_item, new_item):
    """Write units a Put/Update/Delete costs one index, per real DynamoDB:
    nothing when the index's stored view is unchanged, one write to insert or
    delete an entry or rewrite it in place, two (delete + insert) when the
    index key changes so the entry moves."""
    ov = _index_write_view(table, idx, old_item)
    nv = _index_write_view(table, idx, new_item)
    if ov is None and nv is None:
        return 0.0
    if ov is None:
        return _capacity_kb(_item_size_bytes(nv[1]))
    if nv is None:
        return _capacity_kb(_item_size_bytes(ov[1]))
    if ov[0] != nv[0]:
        return _capacity_kb(_item_size_bytes(ov[1])) + _capacity_kb(_item_size_bytes(nv[1]))
    if ov[1] == nv[1]:
        return 0.0
    return max(_capacity_kb(_item_size_bytes(ov[1])), _capacity_kb(_item_size_bytes(nv[1])))


def _billed_item_bytes(table: dict, item: dict) -> int:
    """A write bills an attribute a vector index reads at its name plus four bytes per dimension."""
    size = _item_size_bytes(item)
    dimensions = {(vix.get("VectorAttribute") or {}).get("AttributeName"): vix.get("Dimensions")
                  for vix in table.get("VectorIndexes") or []}
    for attr, dims in dimensions.items():
        values = (item.get(attr) or {}).get("L") if attr else None
        if isinstance(values, list) and len(values) == dims:
            size += 4 * dims - _attribute_value_size(item[attr])
    return size


def _read_blocks(nbytes: int) -> int:
    """Reads are billed in 4 KB blocks, at least one, a missing item included."""
    return max(1, -(-nbytes // 4096))


def _add_consumed_capacity(result, data, table_name, write=False, old_item=None,
                           new_item=None, index_name=None, read_bytes=0, read_units=None):
    rc = data.get("ReturnConsumedCapacity", "NONE")
    if rc == "NONE":
        return
    table = _tables.get(table_name, {})
    gsi_units: dict = {}
    lsi_units: dict = {}
    if write:
        old_size = _billed_item_bytes(table, old_item) if old_item else 0
        new_size = _billed_item_bytes(table, new_item) if new_item else 0
        table_units = _capacity_kb(max(old_size, new_size))
        for idx in table.get("GlobalSecondaryIndexes", []) or []:
            u = _index_write_units(table, idx, old_item, new_item)
            if u:
                gsi_units[idx["IndexName"]] = u
        for idx in table.get("LocalSecondaryIndexes", []) or []:
            u = _index_write_units(table, idx, old_item, new_item)
            if u:
                lsi_units[idx["IndexName"]] = u
    else:
        # Eventually-consistent reads cost 0.5 RCU; strongly-consistent 1.0.
        consistent = data.get("ConsistentRead", False)
        table_units = _read_blocks(read_bytes) * (1.0 if consistent else 0.5)
        if read_units is not None:
            table_units, index_units = read_units
            if index_name:
                kind = "GlobalSecondaryIndexes" if any(
                    i.get("IndexName") == index_name for i in table.get("GlobalSecondaryIndexes", []) or []) else None
                (gsi_units if kind else lsi_units)[index_name] = index_units
        elif index_name:
            # The index carries the read; the base table's share is 0.
            names_gsi = {i.get("IndexName") for i in table.get("GlobalSecondaryIndexes", []) or []}
            names_lsi = {i.get("IndexName") for i in table.get("LocalSecondaryIndexes", []) or []}
            if index_name in names_gsi:
                gsi_units[index_name] = table_units
                table_units = 0.0
            elif index_name in names_lsi:
                lsi_units[index_name] = table_units
                table_units = 0.0
    total = table_units + sum(gsi_units.values()) + sum(lsi_units.values())
    cap = {"TableName": table_name, "CapacityUnits": total}
    if rc == "INDEXES":
        cap["Table"] = {"CapacityUnits": table_units}
        if gsi_units:
            cap["GlobalSecondaryIndexes"] = {n: {"CapacityUnits": u} for n, u in gsi_units.items()}
        if lsi_units:
            cap["LocalSecondaryIndexes"] = {n: {"CapacityUnits": u} for n, u in lsi_units.items()}
        vector_bytes = _vector_write_bytes(table, old_item, new_item) if write else {}
        if vector_bytes:
            cap["VectorIndexes"] = {n: {"VectorWriteRequestBytes": b} for n, b in vector_bytes.items()}
    result["ConsumedCapacity"] = cap


def _get_item_by_key(table, key):
    pk_val = _extract_key_val(key.get(table["pk_name"]))
    sk_val = _extract_key_val(key.get(table["sk_name"])) if table["sk_name"] else "__no_sort__"
    return table["items"].get(pk_val, {}).get(sk_val)


def _extract_key_from_item(table, item):
    key = {}
    if table["pk_name"] in item:
        key[table["pk_name"]] = item[table["pk_name"]]
    if table["sk_name"] and table["sk_name"] in item:
        key[table["sk_name"]] = item[table["sk_name"]]
    return key


def _diff_attributes(old_item, new_item, updated_attrs, return_old=True):
    """The value at each updated path in one image, rebuilt with only those paths: map steps keep
    their keys, list steps pack the named elements in index order (AWS capture, 2026-11-29)."""
    src = old_item if return_old else new_item
    tree = {}
    for path in updated_attrs:
        path = (path,) if isinstance(path, str) else tuple(path)
        v = _get_at_path(src, list(path))
        if v is None:
            continue
        node = tree
        for step in path[:-1]:
            node = node.setdefault(step, _UpdatedBranch())
        node[path[-1]] = v

    def pack(node):
        if not isinstance(node, _UpdatedBranch):
            return node
        if all(isinstance(k, int) for k in node):
            return {"L": [pack(node[k]) for k in sorted(node)]}
        return {"M": {k: pack(v) for k, v in node.items()}}

    return {k: pack(v) for k, v in tree.items()}


class _UpdatedBranch(dict):
    pass


def reset():
    with _lock:
        _tables.clear()
        _tags.clear()
        _ttl_settings.clear()
        _pitr_settings.clear()
        _stream_records.clear()
        _stream_trimmed.clear()
        _closed_streams.clear()
        _kinesis_destinations.clear()
        _backups.clear()
        _contributor_insights.clear()
        _resource_policies.clear()
        _exports.clear()
        _imports.clear()
        _txn_idempotency.clear()
