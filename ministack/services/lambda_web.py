# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""Lambda web functions (REST-JSON, API version 2025-03-07, signing name `lambda`).

Control plane: web functions, revisions, endpoints, tags, resource policies, account settings.
Data plane: an endpoint's domain `<id>.x3y.lambda-web.<region>.on.aws` (or the path form
`/_aws/lambda-web/<domain>/...`) is served by the revision's own HTTP server, started from the
deployment zip with `AWS_LAMBDA_HTTP_ENDPOINT` the way the Lambda web runtime starts it.
"""

import base64
import copy
import io
import json
import logging
import random
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import uuid
import zipfile
from datetime import datetime, timezone
from urllib.parse import unquote

from ministack.core.responses import AccountRegionScopedDict, AccountScopedDict, get_account_id, get_region

logger = logging.getLogger(__name__)

_functions = AccountRegionScopedDict()     # name -> function record
_policies = AccountScopedDict()            # function arn -> {"policy", "revisionId"}
_tags = AccountScopedDict()                # function arn -> {key: value}
_page_tokens = {}                          # token -> offset

_RUNTIMES = {"nodejs24.x"}
_RATE_LIMITS = [0, 100, 200, 300, 400, 500, 600, 700, 800, 900, 1000, 2000, 3000, 4000, 5000, 6000, 7000, 8000, 9000, 10000]
_RESERVED_ENV = {
    "AWS_REGION", "AWS_DEFAULT_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
    "AWS_ACCOUNT_ID", "AWS_EXECUTION_ENV", "AWS_LAMBDA_HTTP_ENDPOINT", "AWS_LAMBDA_RUNTIME_API",
    "AWS_LAMBDA_METADATA_API", "AWS_LAMBDA_METADATA_TOKEN", "AWS_LAMBDA_FUNCTION_MEMORY_SIZE",
    "AWS_LAMBDA_INITIALIZATION_TYPE", "AWS_LAMBDA_LOG_LEVEL",
}
_NAME_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9_-]{0,62}[A-Za-z0-9])?$")
_FN_ARN_RE = re.compile(r"^arn:[^:]+:lambda:[^:]+:\d{12}:web-function/([^/]+)$")
_RES_ARN_PATTERN = r"arn:[^:]+:lambda:[^:]+:\d{12}:web-function/[^/]+"
_REV_RE = re.compile(r"^(?:arn:[^:]+:lambda:[^:]+:\d{12}:web-function/[^/]+/revision/)?(rev-[a-z0-9]+)$")
_HOST_RE = re.compile(r"^([a-z0-9]{16}\.x3y\.lambda-web\.[a-z0-9-]+\.on\.aws)(?::\d+)?$")


def reset():
    _stop_all_workers()
    _functions.clear()
    _policies.clear()
    _tags.clear()
    _page_tokens.clear()


def get_state():
    return {"functions": copy.deepcopy(_functions), "policies": copy.deepcopy(_policies), "tags": copy.deepcopy(_tags)}


def load_persisted_state(data):
    if not data:
        return
    _functions.update(data.get("functions", {}))
    _policies.update(data.get("policies", {}))
    _tags.update(data.get("tags", {}))


# ---------------------------------------------------------------------------
# Wire helpers
# ---------------------------------------------------------------------------

def _json(status, body=None):
    return status, {"Content-Type": "application/json"}, (b"" if body is None else json.dumps(body).encode())


def _error(code, status, message, extra=None):
    body = {"message": message, **(extra or {})}
    return status, {"Content-Type": "application/json", "x-amzn-ErrorType": code}, json.dumps(body).encode()


def _validation(message):
    return _error("ValidationException", 400, message)


def _constraint_errors(errors):
    if not errors:
        return None
    head = "1 validation error detected" if len(errors) == 1 else f"{len(errors)} validation errors detected"
    return _validation(f"{head}: " + "; ".join(errors))


def _range_error(value, path, lo=None, hi=None):
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        return None
    if lo is not None and value < lo:
        return f"Value '{value}' at '{path}' failed to satisfy constraint: Member must have value greater than or equal to {lo}"
    if hi is not None and value > hi:
        return f"Value '{value}' at '{path}' failed to satisfy constraint: Member must have value less than or equal to {hi}"
    return None


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _fn_arn(name):
    return f"arn:aws:lambda:{get_region()}:{get_account_id()}:web-function/{name}"


def _fn_missing(name):
    return _error("ResourceNotFoundException", 404, f"The function {_fn_arn(name)} does not exist.")


def _fn_missing_tagged(name):
    return _error("ResourceNotFoundException", 404, f"The function {_fn_arn(name)} does not exist.",
                  {"resourceId": None, "resourceType": None})


def _name_of(identifier):
    identifier = unquote(identifier or "")
    m = _FN_ARN_RE.match(identifier)
    return m.group(1) if m else identifier


def _function(identifier):
    return _functions.get(_name_of(identifier))


def _page(items, body, key):
    token = body.get("nextToken")
    start = _page_tokens.get(token, 0) if token else 0
    size = int(body.get("maxResults") or 50)
    out = {key: items[start:start + size]}
    if start + size < len(items):
        nxt = str(uuid.uuid4())
        _page_tokens[nxt] = start + size
        out["nextToken"] = nxt
    return out


def _filter_error(filters):
    bad = [f.get("name") for f in (filters or []) if f.get("name") != "state"]
    if bad:
        return _validation(f"The filter names [{', '.join(str(b) for b in bad)}] are invalid. Supported filter names are: [state].")
    return None


def _apply_filters(items, filters):
    for f in filters or []:
        values = set(f.get("values") or [])
        items = [i for i in items if i.get("state") in values]
    return items


# ---------------------------------------------------------------------------
# Revisions
# ---------------------------------------------------------------------------

def _rev_validation(build, service, prefix):
    errors = []
    service = service or {}
    errors.append(_range_error(service.get("timeoutSeconds"), f"{prefix}serviceConfig.timeoutSeconds", 3, 900))
    errors.append(_range_error(service.get("maxConcurrencyPerEnvironment"), f"{prefix}serviceConfig.maxConcurrencyPerEnvironment", 1, 128))
    return [e for e in errors if e]


def _rev_semantics(build, service):
    runtime = ((build or {}).get("runtimeConfig") or {}).get("runtime")
    if runtime not in _RUNTIMES:
        return _validation(f"The runtime {runtime} is invalid."), None
    s3obj = ((build or {}).get("codeConfig") or {}).get("s3Object") or {}
    from ministack.services import s3
    code = s3._get_object_data(s3obj.get("bucket") or "", s3obj.get("key") or "", s3obj.get("versionId"))
    if code is None:
        return _validation(f"The specified S3 object does not exist: s3://{s3obj.get('bucket')}/{s3obj.get('key')}. "
                           "Verify the object exists in the bucket."), None
    env = (service or {}).get("environmentVariables") or {}
    reserved = [k for k in env if k in _RESERVED_ENV]
    if reserved:
        return _validation("The environmentVariables cannot contain reserved keys. "
                           f"The request specified the reserved keys [{', '.join(reserved)}]."), None
    role = (service or {}).get("executionRoleArn") or ""
    if not _role_trusts_lambda(role):
        return _validation(f"The execution role {role} cannot be assumed by lambda.amazonaws.com. Verify its trust policy. "
                           "If the role was just created, retry in a few seconds."), None
    return None, code


def _role_trusts_lambda(role_arn):
    from ministack.services import iam
    role = iam._roles.get(role_arn.rsplit("/", 1)[-1])
    if not role or role.get("Arn") != role_arn:
        return False
    return "lambda.amazonaws.com" in unquote(str(role.get("AssumeRolePolicyDocument") or ""))


def _new_revision(fn, cfg, code):
    rid = "rev-" + "".join(random.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(5))
    build = copy.deepcopy(cfg.get("buildConfig"))
    service = copy.deepcopy(cfg.get("serviceConfig") or {})
    service.setdefault("timeoutSeconds", 30)
    service.setdefault("maxConcurrencyPerEnvironment", 64)
    logging_cfg = service.setdefault("telemetryConfig", {}).setdefault("loggingConfig", {})
    logging_cfg.setdefault("logGroup", f"/aws/lambda/web/{fn['functionName']}")
    logging_cfg.setdefault("applicationLogLevel", "INFO")
    logging_cfg.setdefault("systemLogLevel", "INFO")
    state, reason = "Active", "The revision is active."
    if not zipfile.is_zipfile(io.BytesIO(code)):
        state, reason = "Failed", "Failed to read zip file: zip: not a valid zip file"
    rev = {"functionArn": fn["functionArn"], "revisionArn": f"{fn['functionArn']}/revision/{rid}", "revisionId": rid,
           "buildConfig": build, "serviceConfig": service, "state": state, "stateReason": reason,
           "createdAt": _now(), "_code": base64.b64encode(code).decode()}
    if cfg.get("description") is not None:
        rev["description"] = cfg["description"]
    for key in ("kmsKeyArn",):
        if cfg.get(key):
            rev[key] = cfg[key]
    fn["revisions"][rid] = rev
    return rev


def _rev_view(rev, pending=False):
    out = {k: copy.deepcopy(v) for k, v in rev.items() if not k.startswith("_")}
    if pending:
        out["state"], out["stateReason"] = "Pending", "The revision is being activated."
    return _ordered(out, ["functionArn", "revisionArn", "revisionId", "description", "kmsKeyArn", "buildConfig",
                          "serviceConfig", "state", "stateReason", "createdAt"])


def _rev_summary(rev):
    return _ordered({k: rev[k] for k in ("revisionArn", "revisionId", "description", "state", "stateReason", "createdAt") if k in rev},
                    ["revisionArn", "revisionId", "description", "state", "stateReason", "createdAt"])


def _ordered(d, order):
    return {k: d[k] for k in order if k in d} | {k: v for k, v in d.items() if k not in order}


def _latest_active(fn):
    active = [r for r in fn["revisions"].values() if r["state"] == "Active"]
    return max(active, key=lambda r: r["createdAt"]) if active else None


def _create_revision(name, body):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    errors = _rev_validation(body.get("buildConfig"), body.get("serviceConfig"), "")
    if errors:
        return _constraint_errors(errors)
    err, code = _rev_semantics(body.get("buildConfig"), body.get("serviceConfig"))
    if err:
        return err
    rev = _new_revision(fn, body, code)
    if rev["state"] == "Active":
        for ep in fn["endpoints"].values():
            if ep["autoDeploymentMode"] == "LatestRevision":
                ep["revisionWeights"] = [{"revisionId": rev["revisionId"], "weight": 100}]
                ep["updateStatus"] = "Successful"
                ep["updateStatusReason"] = f"The endpoint was auto deployed with revision {rev['revisionId']}."
                ep["updatedAt"] = _now()
    return _json(202, _rev_view(rev, pending=True))


def _get_revision(name, rev_id):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    m = _REV_RE.match(unquote(rev_id))
    if not m:
        return _validation(f"Invalid revision id or ARN '{unquote(rev_id)}'")
    rev = fn["revisions"].get(m.group(1))
    if not rev:
        return _error("ResourceNotFoundException", 404, f"The revision {m.group(1)} does not exist.")
    return _json(200, _rev_view(rev))


def _delete_revision(name, rev_id):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    m = _REV_RE.match(unquote(rev_id))
    if not m:
        return _validation(f"Invalid revision id or ARN '{unquote(rev_id)}'")
    rid = m.group(1)
    if rid not in fn["revisions"]:
        return _error("ResourceNotFoundException", 404, f"The revision {rid} does not exist.")
    users = sorted(n for n, ep in fn["endpoints"].items() if any(w["revisionId"] == rid for w in ep["revisionWeights"]))
    if users:
        return _error("ConflictException", 409, f"The revision {rid} cannot be deleted because the endpoints "
                      f"[{', '.join(users)}] are using it. Update the endpoints to use other revisions first.")
    fn["revisions"].pop(rid)
    _stop_workers(fn["functionName"], rid)
    return _json(204)


def _list_revisions(name, body):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    err = _filter_error(body.get("filters"))
    if err:
        return err
    revs = sorted(fn["revisions"].values(), key=lambda r: r["createdAt"], reverse=True)
    revs = _apply_filters(revs, body.get("filters"))
    return _json(200, _page([_rev_summary(r) for r in revs], body, "revisions"))


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

def _endpoint_validation(cfg, prefix):
    errors = []
    for i, w in enumerate(cfg.get("revisionWeights") or [], 1):
        if w.get("revisionId") is None:
            errors.append(f"Value null at '{prefix}revisionWeights.{i}.member.revisionId' failed to satisfy constraint: Member must not be null")
        if w.get("weight") is None:
            errors.append(f"Value null at '{prefix}revisionWeights.{i}.member.weight' failed to satisfy constraint: Member must not be null")
        else:
            errors.append(_range_error(w.get("weight"), f"{prefix}revisionWeights.{i}.member.weight", 1, 100))
    scaling = cfg.get("scalingConfig") or {}
    errors.append(_range_error(scaling.get("maxEnvironments"), f"{prefix}scalingConfig.maxEnvironments", 2, 10000))
    return [e for e in errors if e]


def _rate_error(cfg):
    rate = (cfg.get("throttleConfig") or {}).get("rateLimit")
    if rate is not None and rate not in _RATE_LIMITS:
        return _validation(f"The rateLimit {rate} is invalid. Supported rate limits are: [{', '.join(str(r) for r in _RATE_LIMITS)}].")
    return None


def _regions(cfg):
    home = get_region()
    etype = cfg.get("endpointType")
    regions = [home] + [r for r in (cfg.get("regions") or []) if r != home]
    regions = list(dict.fromkeys(regions))
    shown = ", ".join(regions)
    if etype in ("MultiRegion", "PerRegion") and len(regions) < 2:
        return None, _validation(f"The endpointType {etype} requires at least 2 distinct regions. The home region {home} is added "
                                 f"automatically, so specify at least 1 additional region. The request results in the regions [{shown}].")
    if etype == "HomeRegion" and len(regions) > 1:
        return None, _validation(f"The endpointType HomeRegion supports only the home region {home}. "
                                 f"The request results in the regions [{shown}].")
    return regions, None


def _weights_error(fn, mode, weights, from_create_function=False):
    if mode == "LatestRevision" and weights:
        return _validation("The revisionWeights cannot be specified when the autoDeploymentMode is LatestRevision.")
    if mode == "Disabled" and not weights and not from_create_function:
        return _validation("The revisionWeights must be specified when the autoDeploymentMode is Disabled.")
    if weights:
        ids = [w["revisionId"] for w in weights]
        if len(set(ids)) != len(ids) or sum(w["weight"] for w in weights) != 100:
            return _validation("The revisionWeights must contain unique revisionIds, and the weights must total exactly 100.")
        for rid in ids:
            if rid not in fn["revisions"]:
                return _error("ResourceNotFoundException", 404, f"The revision {rid} does not exist.")
    return None


def _new_endpoint(fn, cfg, regions, weights):
    now = _now()
    domain = "".join(random.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(16)) + f".x3y.lambda-web.{get_region()}.on.aws"
    ep = {"endpointArn": f"{fn['functionArn']}/endpoint/{cfg['endpointName']}", "endpointName": cfg["endpointName"],
          "endpointType": cfg["endpointType"], "domainName": domain, "authType": cfg["authType"],
          "autoDeploymentMode": cfg.get("autoDeploymentMode") or "Disabled", "revisionWeights": weights,
          "regions": regions, "createdAt": now, "updatedAt": now}
    if cfg.get("description") is not None:
        ep["description"] = cfg["description"]
    for key in ("scalingConfig", "throttleConfig"):
        if cfg.get(key):
            ep[key] = copy.deepcopy(cfg[key])
    fn["endpoints"][ep["endpointName"]] = ep
    return ep


_EP_ORDER = ["functionArn", "endpointArn", "endpointName", "description", "endpointType", "domainName", "authType",
             "autoDeploymentMode", "revisionWeights", "regions", "scalingConfig", "throttleConfig", "state", "stateReason",
             "updateStatus", "updateStatusReason", "regionalEndpoints", "createdAt", "updatedAt"]
_REGIONAL_KEYS = ("authType", "revisionWeights", "scalingConfig", "throttleConfig")


def _regional(source, state, reason, update=None):
    out = {k: copy.deepcopy(source[k]) for k in _REGIONAL_KEYS if k in source}
    out["state"], out["stateReason"] = state, reason
    if update:
        out["updateStatus"], out["updateStatusReason"] = update
    return out


def _ep_view(fn, ep, mode="active", previous=None):
    out = {k: copy.deepcopy(v) for k, v in ep.items() if not k.startswith("_")}
    out["functionArn"] = fn["functionArn"]
    if mode == "pending":
        out["state"], out["stateReason"] = "Pending", "The endpoint is being activated and is not yet invokable in any region."
        out["regionalEndpoints"] = {r: _regional(ep, "Pending", "The endpoint is being activated in the region.") for r in ep["regions"]}
    else:
        out["state"], out["stateReason"] = "Active", "The endpoint is active and invokable."
        if mode == "updating":
            out["updateStatus"], out["updateStatusReason"] = "InProgress", "The endpoint is being updated."
            out["regionalEndpoints"] = {r: _regional(previous or ep, "Active", "The endpoint is active in the region.",
                                                     ("InProgress", "The endpoint is being updated in the region."))
                                        for r in ep["regions"]}
        else:
            update = None
            if ep.get("updateStatus"):
                reason = ep["updateStatusReason"]
                regional = reason[:-1] + " in the region." if reason.startswith("The endpoint was auto deployed") else "The endpoint is updated in the region."
                update = (ep["updateStatus"], regional)
            out["regionalEndpoints"] = {r: _regional(ep, "Active", "The endpoint is active in the region.", update) for r in ep["regions"]}
    return _ordered(out, _EP_ORDER)


def _ep_summary(ep):
    view = {k: copy.deepcopy(v) for k, v in ep.items() if not k.startswith("_")}
    view["state"], view["stateReason"] = "Active", "The endpoint is active and invokable."
    return _ordered(view, _EP_ORDER)


def _create_endpoint(name, body):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    errors = _endpoint_validation(body, "")
    if errors:
        return _constraint_errors(errors)
    err = _rate_error(body)
    if err:
        return err
    regions, err = _regions(body)
    if err:
        return err
    weights = copy.deepcopy(body.get("revisionWeights") or [])
    mode = body.get("autoDeploymentMode") or "Disabled"
    err = _weights_error(fn, mode, weights)
    if err:
        return err
    if body.get("endpointName") in fn["endpoints"]:
        return _error("ConflictException", 409, f"The endpoint {body['endpointName']} already exists.")
    if mode == "LatestRevision":
        latest = _latest_active(fn)
        weights = [{"revisionId": latest["revisionId"], "weight": 100}] if latest else []
    ep = _new_endpoint(fn, body, regions, weights)
    return _json(202, _ep_view(fn, ep, "pending"))


def _endpoint(fn, ep_name):
    return fn["endpoints"].get(unquote(ep_name))


def _ep_missing(ep_name):
    return _error("ResourceNotFoundException", 404, f"The endpoint {unquote(ep_name)} does not exist.")


def _get_endpoint(name, ep_name):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    ep = _endpoint(fn, ep_name)
    if not ep:
        return _ep_missing(ep_name)
    return _json(200, _ep_view(fn, ep))


def _update_endpoint(name, ep_name, body):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    errors = _endpoint_validation(body, "")
    if errors:
        return _constraint_errors(errors)
    err = _rate_error(body)
    if err:
        return err
    ep = _endpoint(fn, ep_name)
    if not ep:
        return _ep_missing(ep_name)
    mode = body.get("autoDeploymentMode") or ep["autoDeploymentMode"]
    weights = copy.deepcopy(body["revisionWeights"]) if body.get("revisionWeights") is not None else None
    if weights is not None or "autoDeploymentMode" in body:
        err = _weights_error(fn, mode, weights if weights is not None else ([] if mode == "LatestRevision" else ep["revisionWeights"]))
        if err:
            return err
    previous = copy.deepcopy(ep)
    ep["autoDeploymentMode"] = mode
    if weights is not None:
        ep["revisionWeights"] = weights
    elif mode == "LatestRevision" and body.get("autoDeploymentMode"):
        latest = _latest_active(fn)
        if latest:
            ep["revisionWeights"] = [{"revisionId": latest["revisionId"], "weight": 100}]
    for key in ("description", "authType"):
        if body.get(key) is not None:
            ep[key] = body[key]
    for key in ("scalingConfig", "throttleConfig"):
        if key in body:
            if body[key]:
                ep[key] = copy.deepcopy(body[key])
            else:
                ep.pop(key, None)
    ep["updateStatus"], ep["updateStatusReason"] = "Successful", "The endpoint is updated."
    ep["updatedAt"] = _now()
    return _json(202, _ep_view(fn, ep, "updating", previous))


def _delete_endpoint(name, ep_name):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    if not fn["endpoints"].pop(unquote(ep_name), None):
        return _ep_missing(ep_name)
    return _json(204)


def _list_endpoints(name, body):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    err = _filter_error(body.get("filters"))
    if err:
        return err
    eps = [_ep_summary(ep) for _, ep in sorted(fn["endpoints"].items())]
    return _json(200, _page(_apply_filters(eps, body.get("filters")), body, "endpoints"))


# ---------------------------------------------------------------------------
# Functions
# ---------------------------------------------------------------------------

def _fn_view(fn):
    return {k: fn[k] for k in ("functionName", "functionArn", "state", "stateReason", "createdAt", "updatedAt")}


def _create_function(body):
    name = body.get("functionName") or ""
    if not _NAME_RE.match(name):
        return _validation(f"Invalid function name or ARN '{name}'")
    rev_cfg, ep_cfg = body.get("revisionConfig"), body.get("endpointConfig")
    errors = _rev_validation((rev_cfg or {}).get("buildConfig"), (rev_cfg or {}).get("serviceConfig"), "revisionConfig.")
    errors += _endpoint_validation(ep_cfg or {}, "endpointConfig.")
    if errors:
        return _constraint_errors(errors)
    if not rev_cfg or not ep_cfg:
        return _validation("The revisionConfig and endpointConfig must be specified.")
    if name in _functions:
        return _error("ConflictException", 409, f"The function {_fn_arn(name)} already exists.")
    err, code = _rev_semantics(rev_cfg.get("buildConfig"), rev_cfg.get("serviceConfig"))
    if err:
        return err
    err = _rate_error(ep_cfg)
    if err:
        return err
    regions, err = _regions(ep_cfg)
    if err:
        return err
    mode = ep_cfg.get("autoDeploymentMode") or "Disabled"
    if mode == "LatestRevision" and ep_cfg.get("revisionWeights"):
        return _validation("The revisionWeights cannot be specified when the autoDeploymentMode is LatestRevision.")
    now = _now()
    fn = {"functionName": name, "functionArn": _fn_arn(name), "state": "Active", "stateReason": "The function is active.",
          "createdAt": now, "updatedAt": now, "revisions": {}, "endpoints": {}}
    _functions[name] = fn
    rev = _new_revision(fn, rev_cfg, code)
    ep = _new_endpoint(fn, ep_cfg, regions, [{"revisionId": rev["revisionId"], "weight": 100}])
    if body.get("tags"):
        _tags[fn["functionArn"]] = dict(body["tags"])
    out = _fn_view(fn)
    out["revision"] = _rev_summary(rev) | {"state": "Pending", "stateReason": "The revision is being activated."}
    ep_out = _ep_view(fn, ep, "pending")
    ep_out.pop("functionArn", None)
    ep_out.pop("regionalEndpoints", None)
    out["endpoint"] = ep_out
    if body.get("tags"):
        out["tags"] = dict(body["tags"])
    return _json(202, out)


def _get_function(name):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    return _json(200, _fn_view(fn))


def _delete_function(name):
    fn = _function(name)
    if not fn:
        return _fn_missing(_name_of(name))
    _functions.pop(fn["functionName"])
    _tags.pop(fn["functionArn"], None)
    _policies.pop(fn["functionArn"], None)
    _stop_workers(fn["functionName"])
    return _json(204)


def _list_functions(body):
    err = _filter_error(body.get("filters"))
    if err:
        return err
    items = [_fn_view(f) for f in sorted(_functions.values(), key=lambda f: f["createdAt"])]
    return _json(200, _page(_apply_filters(items, body.get("filters")), body, "functions"))


# ---------------------------------------------------------------------------
# Tags, resource policies, account settings
# ---------------------------------------------------------------------------

def _resource_error(value, field):
    if not re.fullmatch(_RES_ARN_PATTERN, value):
        pattern = _RES_ARN_PATTERN.replace("\\", "\\\\")
        return _validation(f"1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: "
                           f"Member must satisfy regular expression pattern: {pattern}")
    return None


def _tags_route(method, arn, body, query_params):
    err = _resource_error(arn, "resource")
    if err:
        return err
    name = _FN_ARN_RE.match(arn).group(1)
    if name not in _functions:
        return _fn_missing_tagged(name)
    arn = _functions[name]["functionArn"]
    if method == "GET":
        return _json(200, {"Tags": dict(_tags.get(arn, {}))})
    if method == "POST":
        _tags[arn] = {**_tags.get(arn, {}), **(body.get("Tags") or {})}
        return _json(204)
    keys = query_params.get("tagKeys") or []
    keys = keys if isinstance(keys, list) else [keys]
    _tags[arn] = {k: v for k, v in _tags.get(arn, {}).items() if k not in keys}
    return _json(204)


def _revision_id_error(value):
    if value is not None and not re.fullmatch(r"[0-9a-f-]{36}", value):
        return _validation(f"1 validation error detected: Value '{value}' at 'revisionId' failed to satisfy constraint: "
                           "Member must satisfy regular expression pattern: [0-9a-f-]{36}")
    return None


def _policy_route(method, arn, body, query):
    err = _resource_error(arn, "resourceArn")
    if err:
        return err
    rid = body.get("RevisionId") if method == "PUT" else query.get("RevisionId")
    err = _revision_id_error(rid)
    if err:
        return err
    name = _FN_ARN_RE.match(arn).group(1)
    if name not in _functions:
        return _fn_missing_tagged(name)
    arn = _functions[name]["functionArn"]
    no_policy = _error("ResourceNotFoundException", 404, "The function does not have a policy.", {"resourceId": None, "resourceType": None})
    if method == "GET":
        stored = _policies.get(arn)
        return _json(200, {"Policy": stored["policy"], "RevisionId": stored["revisionId"]}) if stored else no_policy
    if method == "DELETE":
        return _json(204) if _policies.pop(arn, None) else no_policy
    policy = body.get("Policy") or ""
    try:
        if not isinstance(json.loads(policy), dict):
            raise ValueError
    except ValueError:
        return _validation("Policy has syntax errors.")
    stored = {"policy": policy, "revisionId": str(uuid.uuid4())}
    _policies[arn] = stored
    return _json(200, {"Policy": policy, "RevisionId": stored["revisionId"]})


def _account_settings():
    return _json(200, {"accountQuotas": {"maxTotalArmVCpus": 200, "maxTotalRateLimit": 10000, "maxRevisionsPerFunction": 50,
                                         "maxEndpointsPerFunction": 10},
                       "accountUsage": {"functionCount": len(_functions)}})


# ---------------------------------------------------------------------------
# Control-plane dispatch
# ---------------------------------------------------------------------------

def handles(path):
    return path.startswith("/2025-03-07/")


def handle_request(method, path, body_bytes, query_params):
    try:
        body = json.loads(body_bytes) if body_bytes else {}
    except json.JSONDecodeError:
        body = {}
    query = {k: (v[0] if isinstance(v, list) and len(v) == 1 else v) for k, v in query_params.items()}
    rest = path[len("/2025-03-07/"):].strip("/")
    if rest == "web-account-settings" and method == "GET":
        return _account_settings()
    if rest.startswith("tags/"):
        return _tags_route(method, unquote(rest[len("tags/"):]), body, query_params)
    if rest.startswith("resource-policy/"):
        return _policy_route(method, unquote(rest[len("resource-policy/"):]), body, query)
    arn_name = re.match(r"^web-functions/(arn:[^/]+/[^/]+)(/.*)?$", rest)
    if arn_name:
        parts = ["web-functions", arn_name.group(1)] + [p for p in (arn_name.group(2) or "").split("/") if p]
    else:
        parts = rest.split("/")
    if parts[0] != "web-functions":
        return None
    if len(parts) == 1:
        if method == "PUT":
            return _create_function(body)
        if method == "POST":
            return _list_functions(body)
        return None
    name = parts[1]
    if len(parts) == 2:
        return {"GET": lambda: _get_function(name), "DELETE": lambda: _delete_function(name)}.get(method, lambda: None)()
    sub = parts[2]
    if sub == "list-revisions" and method == "POST":
        return _list_revisions(name, body)
    if sub == "list-endpoints" and method == "POST":
        return _list_endpoints(name, body)
    if sub == "revisions":
        if len(parts) == 3 and method == "POST":
            return _create_revision(name, body)
        if len(parts) == 4:
            return {"GET": lambda: _get_revision(name, parts[3]), "DELETE": lambda: _delete_revision(name, parts[3])}.get(method, lambda: None)()
    if sub == "endpoints":
        if len(parts) == 3 and method == "PUT":
            return _create_endpoint(name, body)
        if len(parts) == 4:
            return {"GET": lambda: _get_endpoint(name, parts[3]), "PATCH": lambda: _update_endpoint(name, parts[3], body),
                    "DELETE": lambda: _delete_endpoint(name, parts[3])}.get(method, lambda: None)()
    return None


# ---------------------------------------------------------------------------
# Data plane
# ---------------------------------------------------------------------------

_workers = {}            # (account, region, function, revision) -> _Worker
_workers_lock = threading.Lock()


def _html_error(code, title, message, request_id, error_type=None):
    body = (f"<!DOCTYPE html>\n<html>\n<head>\n    <title>HTTP Error {code}</title>\n</head>\n<body>\n    <h1>{code} {title}</h1>\n"
            f"    <p>{message}</p>\n    <p>Request ID: {request_id}</p>\n</body>\n</html>").encode()
    headers = {"content-type": "text/html", "lambda-web-request-id": request_id, "content-length": str(len(body))}
    if error_type:
        headers["lambda-web-error-type"] = error_type
    return code, headers, body


def _request_id():
    return base64.b32encode(secrets.token_bytes(16)).decode()[:26]


class _Worker:
    def __init__(self, fn, rev, account, region):
        self.fn_name = fn["functionName"]
        self.rev_id = rev["revisionId"]
        self.instance = uuid.uuid4().hex
        self.dir = tempfile.mkdtemp(prefix="ministack-lambda-web-")
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(rev["_code"]))) as z:
            z.extractall(self.dir)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        service = rev["serviceConfig"]
        from ministack.core import lambda_runtime
        env = {**lambda_runtime.host_process_env(), **(service.get("environmentVariables") or {})}
        env.update(lambda_runtime.execution_credentials({"FunctionArn": f"arn:aws:lambda:{region}:{account}:function:{self.fn_name}", "FunctionName": self.fn_name,
                                                         "Role": service.get("executionRoleArn", "")}))
        env.update({"AWS_LAMBDA_HTTP_ENDPOINT": f"127.0.0.1:{self.port}", "AWS_REGION": region, "AWS_DEFAULT_REGION": region,
                    "AWS_ACCOUNT_ID": account, "AWS_EXECUTION_ENV": f"AWS_Lambda_{rev['buildConfig']['runtimeConfig']['runtime']}-lambda-web",
                    "AWS_LAMBDA_INITIALIZATION_TYPE": "native-http", "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": "2048",
                    "AWS_LAMBDA_LOG_LEVEL": service["telemetryConfig"]["loggingConfig"].get("applicationLogLevel", "INFO"),
                    "NODE_PATH": self.dir})
        now = datetime.now(timezone.utc)
        self.stream = f"{now:%Y/%m/%d}/{self.fn_name}[{self.rev_id}]{self.instance}"
        self.log_group = service["telemetryConfig"]["loggingConfig"]["logGroup"]
        self.account, self.region = account, region
        self.proc = subprocess.Popen(["node", self.dir], cwd=self.dir, env=env, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, start_new_session=True)
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self):
        for raw in iter(self.proc.stdout.readline, b""):
            line = raw.decode("utf-8", "replace").rstrip("\n")
            _write_log(self.account, self.region, self.log_group, f"{self.stream}-{self.account}-{self.region}", json.dumps(
                {"timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                 "level": "INFO", "message": line, "region": self.region}))

    def alive(self):
        return self.proc.poll() is None

    def ready(self, deadline):
        while time.time() < deadline and self.alive():
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return True
            except OSError:
                time.sleep(0.05)
        return False

    def stop(self):
        try:
            self.proc.kill()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)


def _write_log(account, region, group, stream, message):
    try:
        from ministack.core.responses import set_request_account_id, set_request_region
        from ministack.services import cloudwatch_logs as cwl
        set_request_account_id(account)
        set_request_region(region)
        if group not in cwl._log_groups:
            cwl._create_log_group({"logGroupName": group})
        if stream not in cwl._log_groups[group]["streams"]:
            cwl._create_log_stream({"logGroupName": group, "logStreamName": stream})
        cwl._put_log_events({"logGroupName": group, "logStreamName": stream,
                             "logEvents": [{"timestamp": int(time.time() * 1000), "message": message}]})
    except Exception as e:  # logs never break traffic
        logger.debug("lambda-web log write failed: %s", e)


def _stop_workers(fn_name, rev_id=None):
    with _workers_lock:
        for key in [k for k in _workers if k[2] == fn_name and (rev_id is None or k[3] == rev_id)]:
            _workers.pop(key).stop()


def _stop_all_workers():
    with _workers_lock:
        for w in _workers.values():
            w.stop()
        _workers.clear()


def _worker_for(fn, rev, account, region):
    key = (account, region, fn["functionName"], rev["revisionId"])
    with _workers_lock:
        worker = _workers.get(key)
        if worker and not worker.alive():
            _workers.pop(key).stop()
            worker = None
        if not worker:
            worker = _Worker(fn, rev, account, region)
            _workers[key] = worker
        return worker


def parse_host(host, path):
    """Return (domainName, path) for a web function endpoint request, or None."""
    m = _HOST_RE.match((host or "").lower())
    if m:
        return m.group(1), path or "/"
    if path.startswith("/_aws/lambda-web/"):
        domain, _, rest = path[len("/_aws/lambda-web/"):].partition("/")
        if _HOST_RE.match(domain.lower()):
            return domain.lower(), "/" + rest
    return None


def _find_endpoint(domain):
    for (account, region, _name), fn in _functions.all_items():
        for ep in fn["endpoints"].values():
            if ep["domainName"] == domain:
                return account, region, fn, ep
    return None


def _iam_signed(headers):
    auth = headers.get("authorization", "")
    return auth.startswith("AWS4-HMAC-SHA256 ") and "x-amz-content-sha256" in headers and "x-amz-date" in headers


async def handle_endpoint_request(domain, method, path, raw_query, headers, body, client_ip):
    import asyncio
    request_id = _request_id()
    headers = {k.lower(): v for k, v in headers.items()}
    found = _find_endpoint(domain)
    if not found:
        return None
    account, region, fn, ep = found
    if ep["authType"] == "IamAuth" and not _iam_signed(headers):
        return _html_error(403, "Forbidden", "You are not authorized to access this endpoint.", request_id)
    if (ep.get("throttleConfig") or {}).get("rateLimit") == 0:
        return _html_error(503, "Service Unavailable", "The service is temporarily unable to handle your request. Please try again later.",
                           request_id, "Platform.EndpointDisabled")
    weights = ep["revisionWeights"]
    if not weights:
        return _html_error(503, "Service Unavailable", "Request failed due to an application error.", request_id, "Runtime.OriginRequestError")
    pick = random.uniform(0, 100)
    rid = weights[-1]["revisionId"]
    for w in weights:
        pick -= w["weight"]
        if pick <= 0:
            rid = w["revisionId"]
            break
    rev = fn["revisions"].get(rid)
    timeout = rev["serviceConfig"].get("timeoutSeconds", 30) if rev else 30
    if not rev or rev["state"] != "Active":
        return _html_error(503, "Service Unavailable", "Request failed due to an application error.", request_id, "Runtime.OriginRequestError")

    forward = {k: v for k, v in headers.items()
               if not k.startswith("lambda-web-") and k not in ("x-real-ip", "host", "connection", "content-length", "transfer-encoding")}
    if forward.get("authorization", "").startswith("AWS4-HMAC-SHA256"):
        forward.pop("authorization")
    forward["x-forwarded-for"] = f"{headers['x-forwarded-for']}, {client_ip}" if headers.get("x-forwarded-for") else client_ip
    forward.setdefault("x-forwarded-proto", "http")
    forward["lambda-web-request-id"] = request_id
    forward["lambda-web-endpoint-name"] = ep["endpointName"]

    def call():
        import http.client
        worker = _worker_for(fn, rev, account, region)
        if not worker.ready(time.time() + 10):
            return "error", None
        conn = http.client.HTTPConnection("127.0.0.1", worker.port, timeout=timeout)
        try:
            conn.putrequest(method, path + (f"?{raw_query}" if raw_query else ""), skip_host=True, skip_accept_encoding=True)
            conn.putheader("host", domain)
            for k, v in forward.items():
                conn.putheader(k, v)
            if body or method in ("POST", "PUT", "PATCH"):
                conn.putheader("content-length", str(len(body or b"")))
            conn.endheaders(body or None)
            resp = conn.getresponse()
            data = resp.read()
            return "ok", (resp.status, resp.getheaders(), data, worker)
        except socket.timeout:
            return "timeout", None
        except Exception:
            return "error", None
        finally:
            conn.close()

    outcome, result = await asyncio.to_thread(call)
    if outcome == "timeout":
        return _html_error(504, "Gateway Timeout", "The server failed to respond within the required time limit.", request_id,
                           "Runtime.RequestTimeout")
    if outcome == "error":
        return _html_error(503, "Service Unavailable", "Request failed due to an application error.", request_id, "Runtime.OriginRequestError")
    status, resp_headers, data, worker = result
    out = {}
    cookies = []
    for k, v in resp_headers:
        lk = k.lower()
        if lk in ("connection", "transfer-encoding", "keep-alive", "content-length"):
            continue
        if lk == "set-cookie":
            cookies.append(v)
            continue
        out[k] = v
    out["lambda-web-logstream"] = worker.stream
    out["lambda-web-request-id"] = request_id
    if cookies:
        out["Set-Cookie"] = cookies if len(cookies) > 1 else cookies[0]
    return status, out, data


def unknown(method, path):
    return _error("UnknownOperationException", 404, f"No operation for {method} {path}")
