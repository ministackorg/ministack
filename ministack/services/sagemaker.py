# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
Amazon SageMaker Feature Store.

Control plane on the ``sagemaker`` JSON 1.1 API (X-Amz-Target ``SageMaker.<Op>``): feature groups,
feature metadata and their tags. Runtime on ``sagemaker-featurestore-runtime`` (rest-json, same
``sagemaker`` signing name): records in the online store. Both answer from this module.
"""

import base64
import copy
import json
import math
import re
import time
from datetime import datetime, timezone
from urllib.parse import unquote

from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
)

JSON_1_1 = "application/x-amz-json-1.1"

_groups = AccountRegionScopedDict()   # FeatureGroupName -> record
_records = AccountRegionScopedDict()  # FeatureGroupName -> {record id -> record}

_NAME_RE = re.compile(r"^[a-zA-Z0-9]([_-]*[a-zA-Z0-9]){0,63}$")
_RESERVED = ("is_deleted", "write_time", "api_invocation_time")
_STORAGE_TYPES = ("InMemory", "Standard", "Standard_V2")
_SORT_BY = ("Name", "CreationTime", "OfflineStoreStatus", "FeatureGroupStatus")
_DELETION_MODES = ("SoftDelete", "HardDelete")
_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3}|\.\d{6})?(Z|[+-]\d{2}:?\d{2})$")
_INT_RE = re.compile(r"^[+-]?\d+$")
_CREATING_SECONDS = 1.0
_RT_NAME_PATTERN = ("(arn:aws[a-z\\-]*:sagemaker:[a-z0-9\\-]*:[0-9]{12}:feature-group/)?"
                    "([a-zA-Z0-9]([-_]*[a-zA-Z0-9]){0,63})")
_RT_NAME_RE = re.compile(f"^{_RT_NAME_PATTERN}$")
_TTL_SECONDS = {"Seconds": 1, "Minutes": 60, "Hours": 3600, "Days": 86400, "Weeks": 604800}


def reset():
    _groups.clear()
    _records.clear()


def get_state():
    return {"groups": copy.deepcopy(_groups), "records": copy.deepcopy(_records)}


def load_persisted_state(data):
    if not data:
        return
    _groups.update(data.get("groups", {}))
    _records.update(data.get("records", {}))


def _now():
    return round(time.time(), 3)


def _arn(name):
    return f"arn:aws:sagemaker:{get_region()}:{get_account_id()}:feature-group/{name}"


def _name_of(ref):
    ref = ref or ""
    return ref.split(":feature-group/", 1)[1] if ref.startswith("arn:") and ":feature-group/" in ref else ref


def _token(offset):
    return base64.b64encode(json.dumps({"o": offset}).encode()).decode()


def _offset(token):
    try:
        return int(json.loads(base64.b64decode(token))["o"]) if token else 0
    except Exception:
        return 0


# ---------------------------------------------------------------------------
# Control plane errors (JSON 1.1)
# ---------------------------------------------------------------------------

def _err(code, message, key="Message"):
    return error_response_json(code, message, 400, message_key=key, content_type=JSON_1_1)


def _validation(message):
    return _err("ValidationException", message, key="message")


def _group_not_found(ref):
    return _err("ResourceNotFound", f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name {ref}")


def _ok(data):
    return json_response(data, content_type=JSON_1_1)


# ---------------------------------------------------------------------------
# Feature groups
# ---------------------------------------------------------------------------

def _create_feature_group(data):
    name = data.get("FeatureGroupName") or ""
    if not _NAME_RE.match(name):
        return _validation(f"1 validation error detected: Value '{name}' at 'featureGroupName' failed to satisfy "
                           "constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9]([_-]*[a-zA-Z0-9]){0,63}")
    online = data.get("OnlineStoreConfig")
    storage = (online or {}).get("StorageType")
    if storage is not None and storage not in _STORAGE_TYPES:
        return _validation(f"1 validation error detected: Value '{storage}' at 'onlineStoreConfig.storageType' failed to "
                           "satisfy constraint: Member must satisfy enum value set: [InMemory, Standard, Standard_V2]")
    offline = data.get("OfflineStoreConfig")
    if not (online or {}).get("EnableOnlineStore") and not offline:
        return _validation("Validation Error: OnlineStore and OfflineStore cannot be both disabled. "
                           "Please enable at least one of them and retry the request.")
    definitions = data.get("FeatureDefinitions") or []
    names = [d.get("FeatureName") for d in definitions]
    if len(set(names)) != len(names):
        return _validation("Validation Error: FeatureDefinitions cannot have duplicate feature names.")
    for feature in names:
        if feature in _RESERVED:
            return _validation(f"Validation Error: FeatureName: [{feature}] is a reserved name of SageMaker FeatureStore. "
                               "Please select another FeatureName and retry the request. Full list of SageMaker "
                               "FeatureStore reserved names: [is_deleted, write_time, api_invocation_time]")
    if data.get("RecordIdentifierFeatureName") not in names:
        return _validation("Validation Error: RecordIdentifierFeatureName is not found in names of FeatureDefinitions.")
    event_time = data.get("EventTimeFeatureName")
    types = {d.get("FeatureName"): d.get("FeatureType") for d in definitions}
    if types.get(event_time) == "Integral":
        return _validation(f"Validation Error: invalid event time {event_time} feature type provided Integral. Event time "
                           "type should be either Fractional(Unix timestamp in seconds) or String (ISO-8601 format) type")
    if offline and not data.get("RoleArn"):
        return _validation("Validation Error: roleArn needs to be provided if OfflineStore is enabled.")
    if name in _groups:
        return _err("ResourceInUse", f"Resource Already Exists: FeatureGroup with name {name} already exists. "
                                     "Choose a different name.")

    created = _now()
    group = {
        "FeatureGroupArn": _arn(name),
        "FeatureGroupName": name,
        "RecordIdentifierFeatureName": data["RecordIdentifierFeatureName"],
        "EventTimeFeatureName": event_time,
        "FeatureDefinitions": [dict(d) for d in definitions],
        "CreationTime": created,
    }
    if online and online.get("EnableOnlineStore"):
        group["OnlineStoreConfig"] = copy.deepcopy(online)
    if offline:
        offline = copy.deepcopy(offline)
        s3 = offline.setdefault("S3StorageConfig", {})
        if s3.get("S3Uri"):
            s3["ResolvedOutputS3Uri"] = (f"{s3['S3Uri'].rstrip('/')}/{get_account_id()}/sagemaker/{get_region()}"
                                         f"/offline-store/{name}-{int(created)}/data")
        group["OfflineStoreConfig"] = offline
    group["ThroughputConfig"] = copy.deepcopy(data.get("ThroughputConfig") or {"ThroughputMode": "OnDemand"})
    if data.get("RoleArn"):
        group["RoleArn"] = data["RoleArn"]
    group["FeatureGroupStatus"] = "Creating"
    if data.get("Description"):
        group["Description"] = data["Description"]
    group["_tags"] = list(data.get("Tags") or [])
    group["_features"] = {d["FeatureName"]: {"CreationTime": created, "LastModifiedTime": created, "Parameters": []}
                          for d in definitions}
    _groups[name] = group
    _records[name] = {}
    return _ok({"FeatureGroupArn": group["FeatureGroupArn"]})


def _settle(group):
    if group["FeatureGroupStatus"] == "Creating" and time.time() - group["CreationTime"] >= _CREATING_SECONDS:
        group["FeatureGroupStatus"] = "Created"
    return group


def _describe_view(group):
    _settle(group)
    out = {k: copy.deepcopy(v) for k, v in group.items() if not k.startswith("_")}
    if "OnlineStoreConfig" in group:
        out["OnlineStoreReadWriteType"] = "ReadWrite"
        out["OnlineStoreReplicas"] = []
        out["OnlineStoreTotalItemCount"] = 0
        out["OnlineStoreTotalSizeBytes"] = 0
    order = ("FeatureGroupArn", "FeatureGroupName", "RecordIdentifierFeatureName", "EventTimeFeatureName",
             "FeatureDefinitions", "CreationTime", "LastModifiedTime", "OnlineStoreConfig", "OfflineStoreConfig",
             "ThroughputConfig", "RoleArn", "FeatureGroupStatus", "LastUpdateStatus", "Description",
             "OnlineStoreReadWriteType", "OnlineStoreReplicas", "OnlineStoreTotalItemCount", "OnlineStoreTotalSizeBytes")
    return {k: out[k] for k in order if k in out}


def _describe_feature_group(data):
    ref = data.get("FeatureGroupName")
    group = _groups.get(_name_of(ref))
    if not group:
        return _group_not_found(ref)
    return _ok(_describe_view(group))


def _list_feature_groups(data):
    sort_by = data.get("SortBy", "CreationTime")
    if sort_by not in _SORT_BY:
        return _validation(f"1 validation error detected: Value '{sort_by}' at 'sortBy' failed to satisfy constraint: "
                           "Member must satisfy enum value set: [Name, CreationTime, OfflineStoreStatus, FeatureGroupStatus]")
    items = [_settle(g) for g in _groups.values()]
    if data.get("NameContains"):
        items = [g for g in items if data["NameContains"] in g["FeatureGroupName"]]
    if data.get("FeatureGroupStatusEquals"):
        items = [g for g in items if g["FeatureGroupStatus"] == data["FeatureGroupStatusEquals"]]
    if data.get("CreationTimeAfter") is not None:
        items = [g for g in items if g["CreationTime"] > float(data["CreationTimeAfter"])]
    if data.get("CreationTimeBefore") is not None:
        items = [g for g in items if g["CreationTime"] < float(data["CreationTimeBefore"])]
    key = {"Name": "FeatureGroupName", "CreationTime": "CreationTime",
           "FeatureGroupStatus": "FeatureGroupStatus", "OfflineStoreStatus": "FeatureGroupName"}[sort_by]
    items.sort(key=lambda g: g[key], reverse=data.get("SortOrder", "Descending") == "Descending")
    start = _offset(data.get("NextToken"))
    size = int(data.get("MaxResults") or 100)
    page = items[start:start + size]
    out = {"FeatureGroupSummaries": [{"FeatureGroupName": g["FeatureGroupName"], "FeatureGroupArn": g["FeatureGroupArn"],
                                      "CreationTime": g["CreationTime"], "FeatureGroupStatus": g["FeatureGroupStatus"]}
                                     for g in page]}
    if start + size < len(items):
        out["NextToken"] = _token(start + size)
    return _ok(out)


def _update_feature_group(data):
    ref = data.get("FeatureGroupName")
    group = _groups.get(_name_of(ref))
    if not group:
        return _group_not_found(ref)
    existing = {d["FeatureName"] for d in group["FeatureDefinitions"]}
    additions = data.get("FeatureAdditions") or []
    for feature in additions:
        if feature.get("FeatureName") in existing:
            return _validation(f"Validation Error: Feature [{feature['FeatureName']}] already exists.")
    storage = (data.get("OnlineStoreConfig") or {}).get("StorageType")
    if storage is not None and storage not in _STORAGE_TYPES:
        return _validation(f"1 validation error detected: Value '{storage}' at 'onlineStoreConfig.storageType' failed to "
                           "satisfy constraint: Member must satisfy enum value set: [InMemory, Standard, Standard_V2]")
    now = _now()
    for feature in additions:
        group["FeatureDefinitions"].append(dict(feature))
        group["_features"][feature["FeatureName"]] = {"CreationTime": now, "LastModifiedTime": now, "Parameters": []}
    if data.get("OnlineStoreConfig") and "OnlineStoreConfig" in group:
        group["OnlineStoreConfig"].update(copy.deepcopy(data["OnlineStoreConfig"]))
    if data.get("ThroughputConfig"):
        group["ThroughputConfig"] = copy.deepcopy(data["ThroughputConfig"])
    group["LastModifiedTime"] = now
    group["LastUpdateStatus"] = {"Status": "Successful"}
    return _ok({"FeatureGroupArn": group["FeatureGroupArn"]})


def _delete_feature_group(data):
    ref = data.get("FeatureGroupName")
    name = _name_of(ref)
    if name not in _groups:
        return _group_not_found(ref)
    if _settle(_groups[name])["FeatureGroupStatus"] == "Creating":
        return _validation(f"Validation Error: FeatureGroup with name {name} cannot be deleted, because FeatureGroupStatus "
                           "is 'CREATING'.")
    _groups.pop(name, None)
    _records.pop(name, None)
    return _ok({})


def _feature_or_error(data):
    ref = data.get("FeatureGroupName")
    group = _groups.get(_name_of(ref))
    if not group:
        return None, None, _group_not_found(ref)
    feature = data.get("FeatureName")
    definition = next((d for d in group["FeatureDefinitions"] if d["FeatureName"] == feature), None)
    if not definition:
        return None, None, _err("ResourceNotFound", f"Resource Not Found: Amazon SageMaker can't find a Feature with "
                                                    f"name {feature} in FeatureGroup {group['FeatureGroupName']}.")
    return group, definition, None


def _describe_feature_metadata(data):
    group, definition, err = _feature_or_error(data)
    if err:
        return err
    meta = group["_features"][definition["FeatureName"]]
    out = {"FeatureGroupArn": group["FeatureGroupArn"], "FeatureGroupName": group["FeatureGroupName"],
           "FeatureName": definition["FeatureName"], "FeatureType": definition["FeatureType"],
           "CreationTime": meta["CreationTime"], "LastModifiedTime": meta["LastModifiedTime"]}
    if meta.get("Description"):
        out["Description"] = meta["Description"]
    out["Parameters"] = copy.deepcopy(meta["Parameters"])
    return _ok(out)


def _update_feature_metadata(data):
    group, definition, err = _feature_or_error(data)
    if err:
        return err
    meta = group["_features"][definition["FeatureName"]]
    if "Description" in data:
        meta["Description"] = data["Description"]
    params = {p["Key"]: p["Value"] for p in meta["Parameters"]}
    for key in data.get("ParameterRemovals") or []:
        params.pop(key, None)
    for p in data.get("ParameterAdditions") or []:
        params[p["Key"]] = p.get("Value", "")
    meta["Parameters"] = [{"Key": k, "Value": v} for k, v in params.items()]
    meta["LastModifiedTime"] = _now()
    return _ok({})


def _tag_group(data):
    ref = data.get("ResourceArn") or ""
    group = _groups.get(_name_of(ref))
    if not group:
        return None, _validation(f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name {_name_of(ref)} ")
    return group, None


def _add_tags(data):
    group, err = _tag_group(data)
    if err:
        return err
    tags = data.get("Tags") or []
    merged = {t["Key"]: t for t in group["_tags"]}
    for t in tags:
        merged[t["Key"]] = t
    group["_tags"] = list(merged.values())
    return _ok({"Tags": tags})


def _list_tags(data):
    group, err = _tag_group(data)
    if err:
        return err
    return _ok({"Tags": copy.deepcopy(group["_tags"])})


def _delete_tags(data):
    group, err = _tag_group(data)
    if err:
        return err
    keys = set(data.get("TagKeys") or [])
    group["_tags"] = [t for t in group["_tags"] if t["Key"] not in keys]
    return _ok({})


_CONTROL = {
    "CreateFeatureGroup": _create_feature_group,
    "DescribeFeatureGroup": _describe_feature_group,
    "ListFeatureGroups": _list_feature_groups,
    "UpdateFeatureGroup": _update_feature_group,
    "DeleteFeatureGroup": _delete_feature_group,
    "DescribeFeatureMetadata": _describe_feature_metadata,
    "UpdateFeatureMetadata": _update_feature_metadata,
    "AddTags": _add_tags,
    "ListTags": _list_tags,
    "DeleteTags": _delete_tags,
}


# ---------------------------------------------------------------------------
# Runtime (rest-json)
# ---------------------------------------------------------------------------

class _RuntimeError(Exception):
    def __init__(self, code, message, status=400, key="Message"):
        super().__init__(message)
        self.code, self.message, self.status, self.key = code, message, status, key


def _rt_error(code, message, status=400, key="Message"):
    return status, {"Content-Type": "application/json", "x-amzn-ErrorType": code}, \
        json.dumps({key: message}).encode()


def _rt_ok(data=None):
    return 200, {"Content-Type": "application/json"}, json.dumps(data or {}).encode()


def _invalid(message):
    raise _RuntimeError("ValidationError", f"Validation Error: {message}")


def _check_name(ref, field="featureGroupName"):
    if not _RT_NAME_RE.match(ref or ""):
        raise _RuntimeError("ValidationException", f"1 validation error detected: Value '{ref}' at '{field}' failed to satisfy "
                            f"constraint: Member must satisfy regular expression pattern: {_RT_NAME_PATTERN}", key="message")


def _group_for_record(ref):
    _check_name(ref)
    group = _groups.get(_name_of(ref))
    if not group:
        arn = ref if (ref or "").startswith("arn:") else _arn(ref)
        raise _RuntimeError("ValidationError", f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name [{arn}].")
    return group


def _require_online(group):
    if "OnlineStoreConfig" not in group:
        _invalid(f"OnlineStore must be enabled for FeatureGroup [{group['FeatureGroupName']}] to GetRecord.")


def _parse_event_time(group, value):
    kind = next(d["FeatureType"] for d in group["FeatureDefinitions"] if d["FeatureName"] == group["EventTimeFeatureName"])
    if kind == "Fractional":
        return _fractional(group["EventTimeFeatureName"], value)
    if not _ISO_RE.match(value or ""):
        _invalid("Unable to parse the value provided for the EventTime timestamp. String EventTime FeatureValues must be "
                 "an ISO-8601 string in the format(s) [yyyy-MM-dd'T'HH:mm:ssZ, yyyy-MM-dd'T'HH:mm:ss.SSSZ].")
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    if re.search(r"[+-]\d{4}$", text):
        text = text[:-2] + ":" + text[-2:]
    return datetime.fromisoformat(text).timestamp()


def _fractional(name, value):
    try:
        number = float(value)
        if not math.isfinite(number) or not re.match(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$", value.strip()):
            raise ValueError
        return number
    except (TypeError, ValueError):
        _invalid(f"Attempted to parse the feature value for the feature named [{name}] into a FeatureValue of type "
                 "Fractional. The provided value must be within the range of a double precision floating point number "
                 "defined by the IEEE 754 standard. The input format can be in either decimal form or scientific notation.")


def _check_values(group, record, *, unknown_message=None):
    """Validate a record's feature values; returns {name: value}."""
    types = {d["FeatureName"]: d["FeatureType"] for d in group["FeatureDefinitions"]}
    names = [v.get("FeatureName") for v in record]
    unknown = [n for n in names if n not in types]
    if unknown:
        _invalid(unknown_message or f"Provided values for Feature(s) [{', '.join(unknown)}] which don't exist in "
                                    f"FeatureGroup [{group['FeatureGroupName']}].")
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated:
        _invalid(f"Provided values for Feature(s) [{', '.join(repeated)}] multiple times. "
                 "Specify each feature value once per request.")
    for v in record:
        if "ValueAsString" not in v:
            _invalid(f"ValueAsString required for feature [{v['FeatureName']}].")
    for v in record:
        value, kind, name = v["ValueAsString"], types[v["FeatureName"]], v["FeatureName"]
        if name == group["EventTimeFeatureName"]:
            continue
        if kind == "Integral" and (not _INT_RE.match(value) or not -2**63 <= int(value) < 2**63):
            _invalid(f"Attempted to parse the feature value for the feature named [{name}] into a FeatureValue of type "
                     "Integral. The provided value must be within the range of a 64 bit signed integer.")
        if kind == "Fractional":
            _fractional(name, value)
    return {v["FeatureName"]: v["ValueAsString"] for v in record}


def _check_required(group, values):
    for name in (group["RecordIdentifierFeatureName"], group["EventTimeFeatureName"]):
        if name not in values:
            _invalid(f"Provided Record doesn't contain a required FeatureValue. Provide a FeatureValue with the name [{name}].")


def _check_target_stores(group, stores):
    off = [s for s in stores or [] if (s == "OnlineStore" and "OnlineStoreConfig" not in group)
           or (s == "OfflineStore" and "OfflineStoreConfig" not in group)]
    if off:
        _invalid(f"Provided TargetStores: [{', '.join(off)}] aren't enabled.")


def _expiry(group, event_time, ttl):
    ttl = ttl or (group.get("OnlineStoreConfig") or {}).get("TtlDuration")
    if not ttl:
        return None
    return event_time + _TTL_SECONDS.get(ttl.get("Unit"), 0) * int(ttl.get("Value", 0))


def _iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + \
        f"{int(round(epoch * 1000)) % 1000:03d}Z"


def _write(group, record, event_time, ttl):
    """Store a validated record in the online store, keeping the newest event time."""
    if "OnlineStoreConfig" not in group:
        return
    store = _records.setdefault(group["FeatureGroupName"], {})
    rid = next(v["ValueAsString"] for v in record if v["FeatureName"] == group["RecordIdentifierFeatureName"])
    current = store.get(rid)
    if current and event_time < current["event_time"]:
        return
    store[rid] = {"values": [dict(v) for v in record], "event_time": event_time,
                  "expires_at": _expiry(group, event_time, ttl), "deleted": False}


def _live(group, rid):
    rec = _records.get(group["FeatureGroupName"], {}).get(rid)
    if not rec or rec["deleted"] or (rec["expires_at"] is not None and rec["expires_at"] <= time.time()):
        return None
    return rec


def _record_view(group, rec, feature_names, expiration):
    values = rec["values"]
    if feature_names:
        values = [v for v in values if v["FeatureName"] in feature_names]
    out = {"ExpiresAt": None, "Record": [{**v, "ValueAsStringList": v.get("ValueAsStringList")} for v in copy.deepcopy(values)]}
    if expiration == "Enabled" and rec["expires_at"] is not None:
        out["ExpiresAt"] = _iso(rec["expires_at"])
    return out


def _put_record(name, data):
    group = _group_for_record(name)
    record = data.get("Record") or []
    values = _check_values(group, record)
    _check_required(group, values)
    event_time = _parse_event_time(group, values[group["EventTimeFeatureName"]])
    _check_target_stores(group, data.get("TargetStores"))
    if "OnlineStore" in (data.get("TargetStores") or ["OnlineStore"]):
        _write(group, record, event_time, data.get("TtlDuration"))
    return _rt_ok()


def _get_record(name, query):
    group = _group_for_record(name)
    _require_online(group)
    wanted = query.get("FeatureName") or []
    known = {d["FeatureName"] for d in group["FeatureDefinitions"]}
    unknown = [n for n in wanted if n not in known]
    if unknown:
        _invalid(f"Provided FeatureName(s) [{', '.join(unknown)}] doesn't exist in FeatureGroup [{group['FeatureGroupName']}].")
    rec = _live(group, _q(query, "RecordIdentifierValueAsString"))
    if not rec:
        return _rt_ok()
    return _rt_ok(_record_view(group, rec, wanted, _q(query, "ExpirationTimeResponse")))


def _update_record(name, data):
    group = _group_for_record(name)
    features = data.get("Features") or []
    names = [f.get("FeatureName") for f in features]
    if group["RecordIdentifierFeatureName"] in names:
        _invalid("The record identifier feature cannot be updated.")
    values = _check_values(group, features)
    ttl = data.get("TtlDuration") or (group.get("OnlineStoreConfig") or {}).get("TtlDuration")
    if ttl and group["EventTimeFeatureName"] not in values:
        _invalid("EventTime is required when TtlDuration is specified or when the feature group has a default TTL "
                 "configured. Include the EventTime feature in the Features list.")
    rid = data.get("RecordIdentifierValueAsString")
    rec = _live(group, rid)
    if not rec:
        raise _RuntimeError("ResourceNotFound", f"Record Not Found: Record not found with record identifier [{rid}].", 404)
    event_time = rec["event_time"]
    if group["EventTimeFeatureName"] in values:
        event_time = _parse_event_time(group, values[group["EventTimeFeatureName"]])
        if event_time < rec["event_time"]:
            raise _RuntimeError("ConflictException", "Update rejected: the provided EventTime is older than the record's "
                                                     "current EventTime. The record was not modified.", 409)
    merged = [dict(v) for v in rec["values"]]
    for f in features:
        slot = next((v for v in merged if v["FeatureName"] == f["FeatureName"]), None)
        if slot:
            slot.update(f)
        else:
            merged.append(dict(f))
    rec.update({"values": merged, "event_time": event_time,
                "expires_at": _expiry(group, event_time, data.get("TtlDuration")) if ttl else rec["expires_at"]})
    return _rt_ok()


def _delete_record(name, query):
    mode = _q(query, "DeletionMode") or "SoftDelete"
    if mode not in _DELETION_MODES:
        raise _RuntimeError("ValidationException", f"1 validation error detected: Value '{mode}' at 'deletionMode' failed "
                            "to satisfy constraint: Member must satisfy enum value set: [SoftDelete, HardDelete]",
                            key="message")
    group = _group_for_record(name)
    _check_target_stores(group, query.get("TargetStores"))
    store = _records.get(group["FeatureGroupName"], {})
    rid = _q(query, "RecordIdentifierValueAsString")
    rec = store.get(rid)
    if not rec:
        return _rt_ok()
    event_time = _parse_event_time(group, _q(query, "EventTime"))
    if mode == "HardDelete":
        if event_time < rec["event_time"]:
            _invalid("Delete event time must be same or after latest record event time.")
        store.pop(rid, None)
        return _rt_ok()
    if event_time < rec["event_time"]:
        return _rt_ok()
    rec.update({"deleted": True, "event_time": event_time})
    return _rt_ok()


def _list_records(name, data):
    _check_name(name)
    size = data.get("MaxResults")
    if size is not None and size > 100:
        raise _RuntimeError("ValidationException", f"1 validation error detected: Value '{size}' at 'maxResults' failed to "
                            "satisfy constraint: Member must have value less than or equal to 100", key="message")
    group = _group_for_record(name)
    _require_online(group)
    include_deleted = bool(data.get("IncludeSoftDeletedRecords"))
    ids = [rid for rid, rec in _records.get(group["FeatureGroupName"], {}).items()
           if include_deleted or _live(group, rid)]
    start = 0
    if data.get("NextToken"):
        try:
            token = json.loads(base64.b64decode(data["NextToken"]))
            if token["g"] != group["FeatureGroupArn"]:
                raise ValueError
            start = int(token["o"])
        except Exception:
            _invalid_token()
    size = int(data.get("MaxResults") or 100)
    out = {"RecordIdentifiers": ids[start:start + size]}
    if start + size < len(ids):
        out["NextToken"] = base64.b64encode(json.dumps({"g": group["FeatureGroupArn"], "o": start + size}).encode()).decode()
    return _rt_ok(out)


def _invalid_token():
    raise _RuntimeError("ValidationError", "Invalid pagination token")


def _java_list(values):
    return "null" if values is None else "[" + ", ".join(str(v) for v in values) + "]"


def _java_ttl(ttl):
    return "null" if ttl is None else f"TtlDuration(unit={ttl.get('Unit')}, value={ttl.get('Value')})"


def _batch_get_record(data):
    identifiers = data.get("Identifiers") or []
    if len(identifiers) > 100:
        listed = ", ".join(f"BatchGetRecordIdentifier(featureGroupName={i.get('FeatureGroupName')}, recordIdentifiersValueAsString="
                           f"{_java_list(i.get('RecordIdentifiersValueAsString'))}, featureNames={_java_list(i.get('FeatureNames'))})"
                           for i in identifiers)
        raise _RuntimeError("ValidationException", f"1 validation error detected: Value '[{listed}]' at 'identifiers' failed to "
                            "satisfy constraint: Member must have length less than or equal to 100", key="message")
    for i, ident in enumerate(identifiers, 1):
        _check_name(ident.get("FeatureGroupName"), f"identifiers.{i}.member.featureGroupName")
    named = [_name_of(i.get("FeatureGroupName")) for i in identifiers]
    if len(set(named)) != len(named):
        _invalid("identifier list contains at least two identifiers having same feature group name. Remove duplicates and try again.")
    records, errors = [], []
    for ident in identifiers:
        ref = ident.get("FeatureGroupName")
        ids = list(dict.fromkeys(ident.get("RecordIdentifiersValueAsString") or []))
        try:
            group = _group_for_record(ref)
            _require_online(group)
            known = {d["FeatureName"] for d in group["FeatureDefinitions"]}
            unknown = [n for n in ident.get("FeatureNames") or [] if n not in known]
            if unknown:
                _invalid(f"Provided FeatureName(s) [{', '.join(unknown)}] doesn't exist in FeatureGroup [{group['FeatureGroupName']}].")
        except _RuntimeError as e:
            errors += [{"FeatureGroupName": ref, "RecordIdentifierValueAsString": rid,
                        "ErrorCode": e.code, "ErrorMessage": e.message} for rid in ids]
            continue
        for rid in ids:
            rec = _live(group, rid)
            if rec:
                records.append({"FeatureGroupName": ref, "RecordIdentifierValueAsString": rid,
                                **_record_view(group, rec, ident.get("FeatureNames"), data.get("ExpirationTimeResponse"))})
    return _rt_ok({"Records": records, "Errors": errors, "UnprocessedIdentifiers": []})


def _batch_write_record(data):
    entries = data.get("Entries") or []
    if not entries:
        raise _RuntimeError("ValidationException", "1 validation error detected: Value '[]' at 'entries' failed to satisfy "
                            "constraint: Member must have length greater than or equal to 1", key="message")
    for i, entry in enumerate(entries, 1):
        _check_name(entry.get("FeatureGroupName"), f"entries.{i}.member.featureGroupName")
    if len(entries) > 25:
        listed = ", ".join(
            f"BatchWriteRecordEntry(featureGroupName={e.get('FeatureGroupName')}, record=["
            + ", ".join(f"FeatureValue(featureName={v.get('FeatureName')}, valueAsString={v.get('ValueAsString')}, "
                        f"valueAsStringList={_java_list(v.get('ValueAsStringList'))})" for v in e.get("Record") or [])
            + f"], targetStores={_java_list(e.get('TargetStores'))}, ttlDuration={_java_ttl(e.get('TtlDuration'))})"
            for e in entries)
        raise _RuntimeError("ValidationException", f"1 validation error detected: Value '[{listed}]' at 'entries' failed to "
                            "satisfy constraint: Member must have length less than or equal to 25", key="message")
    seen, plan = {}, []
    for entry in entries:
        group = _groups.get(_name_of(entry.get("FeatureGroupName")))
        if not group:
            plan.append((entry, None))
            continue
        types = {d["FeatureName"] for d in group["FeatureDefinitions"]}
        record = entry.get("Record") or []
        if any(v.get("FeatureName") not in types for v in record):
            plan.append((entry, "unknown"))
            continue
        scalar = next((v["FeatureName"] for v in record if "ValueAsString" not in v), None)
        if scalar:
            plan.append((entry, ("error", f"Validation Error: ValueAsString required for feature [{scalar}].")))
            continue
        present = {v["FeatureName"] for v in record}
        absent = next((n for n in (group["RecordIdentifierFeatureName"], group["EventTimeFeatureName"]) if n not in present), None)
        if absent:
            plan.append((entry, ("error", "Validation Error: Provided Record doesn't contain a required FeatureValue. "
                                          f"Provide a FeatureValue with the name [{absent}].")))
            continue
        values = _check_values(group, record)
        rid = values[group["RecordIdentifierFeatureName"]]
        if rid in seen.setdefault(group["FeatureGroupName"], set()):
            _invalid(f"Duplicate record identifier '{rid}' found in feature group '{group['FeatureGroupName']}'. "
                     "Each record within a feature group must have a unique record identifier.")
        seen[group["FeatureGroupName"]].add(rid)
        plan.append((entry, _parse_event_time(group, values[group["EventTimeFeatureName"]])))
    errors = []
    for entry, outcome in plan:
        if outcome is None:
            ref = entry.get("FeatureGroupName")
            arn = ref if (ref or "").startswith("arn:") else _arn(ref)
            errors.append({"Entry": copy.deepcopy(entry), "ErrorCode": "ValidationError", "ErrorMessage":
                           f"Resource Not Found: Amazon SageMaker can't find a FeatureGroup with name [{arn}]."})
        elif isinstance(outcome, tuple):
            errors.append({"Entry": copy.deepcopy(entry), "ErrorCode": "ValidationError", "ErrorMessage": outcome[1]})
        elif outcome == "unknown":
            group = _groups[_name_of(entry["FeatureGroupName"])]
            errors.append({"Entry": copy.deepcopy(entry), "ErrorCode": "ValidationError", "ErrorMessage":
                           "Validation Error: Provided values for Feature(s) contain invalid entries which don't exist "
                           f"in FeatureGroup [{group['FeatureGroupName']}]."})
        else:
            group = _groups[_name_of(entry["FeatureGroupName"])]
            if "OnlineStore" in (entry.get("TargetStores") or ["OnlineStore"]):
                _write(group, entry["Record"], outcome, entry.get("TtlDuration") or data.get("TtlDuration"))
    return _rt_ok({"Errors": errors, "UnprocessedEntries": []})


def _q(query, key):
    value = query.get(key)
    if isinstance(value, list):
        return value[0] if value else None
    return value


def _runtime(method, path, query, body):
    try:
        data = json.loads(body) if body else {}
    except ValueError:
        data = {}
    query = {k: (v if isinstance(v, list) else [v]) for k, v in (query or {}).items()}
    if method == "POST" and path == "/BatchGetRecord":
        return _batch_get_record(data)
    if method == "POST" and path == "/BatchWriteRecord":
        return _batch_write_record(data)
    if path.startswith("/FeatureGroup/"):
        rest = path[len("/FeatureGroup/"):]
        if method == "POST" and rest.endswith("/ListRecords"):
            return _list_records(unquote(rest[:-len("/ListRecords")]), data)
        if method == "POST" and rest.endswith("/Record"):
            return _update_record(unquote(rest[:-len("/Record")]), data)
        name = unquote(rest)
        if method == "PUT":
            return _put_record(name, data)
        if method == "GET":
            return _get_record(name, query)
        if method == "DELETE":
            return _delete_record(name, query)
    return _rt_error("UnknownOperationException", f"Unknown operation {method} {path}", 404)


async def handle_request(method, path, headers, body, query_params):
    target = headers.get("x-amz-target") or headers.get("X-Amz-Target") or ""
    if target:
        action = target.split(".", 1)[1] if "." in target else target
        fn = _CONTROL.get(action)
        if fn is None:
            return _err("UnknownOperationException", f"The operation {action} is not supported.", key="message")
        try:
            payload = json.loads(body) if body else {}
        except ValueError:
            payload = {}
        return fn(payload)
    try:
        return _runtime(method, path, query_params, body)
    except _RuntimeError as e:
        return _rt_error(e.code, e.message, e.status, e.key)
