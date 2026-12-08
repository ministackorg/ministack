# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""AWS Amplify Gen 3 (`amplifygen3`, REST-JSON): apps, environments, variables, source uploads,
deployments served through the gateway, aliases, access control, domains, integrations, network
connectors, backend branches and API keys, and git connections."""

import base64
import copy
import hashlib
import hmac
import io
import json
import mimetypes
import random
import re
import secrets
import string
import time
import uuid
import zipfile
from urllib.parse import quote, unquote

from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    get_account_id,
    get_region,
    set_request_account_id,
    set_request_region,
)

_apps = AccountRegionScopedDict()          # app name -> record (holds environments)
_uploads = AccountRegionScopedDict()       # source upload id -> record
_integrations = AccountRegionScopedDict()  # integration name -> record
_connections = AccountRegionScopedDict()   # connection id -> record
_connectors = AccountRegionScopedDict()    # network connector name -> record
_tags = AccountScopedDict()                # arn -> tags
_STORES = ("apps", "uploads", "integrations", "connections", "connectors", "tags")

_NAME_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9_-]*[A-Za-z0-9])?$")
_VAR_KEY_RE = re.compile(r"^[a-zA-Z]([a-zA-Z0-9_])*$")
_DEPLOYMENT_ID_RE = re.compile(r"^[a-z0-9]{10}$")
_MIGRATION_RE = re.compile(r"^\d{14}_.+\.sql$")
_RESERVED_VARS = {"AWS_REGION"}
_ENV_QUOTA = 2
_NAME_RULE = ("is invalid. Names can only include letters (a-z, A-Z), numbers (0-9), hyphens (-) and underscores (_). "
              "Cannot start or end with a hyphen or underscore.")
_PLAN_ACCESS = "The Amplify Basic plan does not support access control. Upgrade the plan to use this feature."
_PLAN_RESTORE = "The Amplify Basic plan does not support point-in-time restore. Upgrade the plan to use this feature."
_DEFAULT_AUTH = '{"appName":"App","emailAndPassword":{"enabled":true}}'
_INTEGRATION_TYPES = [
    {"Id": "aws:s3:bucket", "Name": "Amazon S3", "EnvironmentVariables": [{"Key": "BUCKET_NAME"}, {"Key": "BUCKET_REGION"}]},
    {"Id": "aws:dsql:cluster", "Name": "Amazon Aurora DSQL", "EnvironmentVariables": [
        {"Key": "PGHOST"}, {"Key": "PGUSER"}, {"Key": "PGDATABASE"}, {"Key": "PGPORT"}, {"Key": "PGSSLMODE"},
        {"Key": "DSQL_REGION"}, {"Key": "DSQL_ADMIN_USER"}]},
    {"Id": "aws:bedrock:model", "Name": "Amazon Bedrock", "EnvironmentVariables": [{"Key": "BEDROCK_REGION"}, {"Key": "BEDROCK_MODEL_ID"}]},
    {"Id": "custom", "Name": "Custom", "EnvironmentVariables": []},
]
_GIT_NAMES = {"GITHUB": "GitHub", "GITLAB": "GitLab"}
_UPLOAD_PREFIX = "/_aws/amplifygen3-upload/"
_SITE_PREFIX = "/_aws/amplify/"
_HOST_RE = re.compile(r"^(?:(?P<dep>[a-z0-9]{10})--)?(?P<app>[A-Za-z0-9_-]+)\.amplify\.app$", re.I)
_CACHE_CONTROL = "public, max-age=3, s-maxage=31536000, stale-while-revalidate=31536000"
_BUILD_SECONDS, _DEPLOY_SECONDS, _QUEUE_SECONDS = 0.5, 1.0, 0.5


def _store(name):
    return globals()["_" + name]


def reset():
    for name in _STORES:
        _store(name).clear()


def get_state():
    return {name: copy.deepcopy(_store(name)) for name in _STORES}


def load_persisted_state(data):
    if not data:
        return
    for name in _STORES:
        _store(name).update(data.get(name, {}))


# ---------------------------------------------------------------------------
# Wire helpers
# ---------------------------------------------------------------------------

def _json(body=None, status=200):
    return status, {"Content-Type": "application/json"}, (b"" if body is None else json.dumps(body).encode())


def _err(error_type, status, message, **extra):
    body = json.dumps({"message": message, **extra}, separators=(",", ":"))
    return status, {"Content-Type": "application/json", "x-amzn-ErrorType": error_type}, body.encode()


def _validation(message):
    return _err("ValidationException", 400, message)


def _not_found(message):
    return _err("ResourceNotFoundException", 404, message)


def _conflict(message):
    return _err("ConflictException", 409, message)


def _now():
    return round(time.time(), 3)


def _arn(resource):
    return f"arn:aws:amplifygen3:{get_region()}:{get_account_id()}:{resource}"


def _constraint_errors(errors):
    if not errors:
        return None
    noun = "error" if len(errors) == 1 else "errors"
    return _validation(f"{len(errors)} validation {noun} detected: " + "; ".join(errors))


def _deployment_id_errors(value, field):
    errors = []
    if len(value) < 10:
        errors.append(f"Value '{value}' at '{field}' failed to satisfy constraint: Member must have length greater than or equal to 10")
    elif len(value) > 10:
        errors.append(f"Value '{value}' at '{field}' failed to satisfy constraint: Member must have length less than or equal to 10")
    if not _DEPLOYMENT_ID_RE.match(value):
        errors.append(f"Value '{value}' at '{field}' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-z0-9]{{10}}")
    return errors


def _page(items, query, key):
    start = 0
    if query.get("nextToken"):
        try:
            start = int(json.loads(base64.b64decode(query["nextToken"]))["o"])
        except Exception:
            start = 0
    size = int(query.get("maxResults") or 100)
    out = {key: items[start:start + size]}
    if start + size < len(items):
        out["NextToken"] = base64.b64encode(json.dumps({"o": start + size}).encode()).decode()
    return out


def _put_tags(arn, tags):
    if tags:
        _tags[arn] = {**_tags.get(arn, {}), **tags}


# ---------------------------------------------------------------------------
# Lookups
# ---------------------------------------------------------------------------

def _app_missing(name):
    return _not_found(f"App with name '{name}' not found")


def _env_missing(app, name):
    return _not_found(f"Environment with name '{name}' not found in app '{app}'")


def _get_app(name):
    app = _apps.get(name)
    return (app, None) if app else (None, _app_missing(name))


def _get_env(app_name, env_name):
    app, err = _get_app(app_name)
    if err:
        return None, None, err
    env = app["envs"].get(env_name)
    return (app, env, None) if env else (app, None, _env_missing(app_name, env_name))


def _all_resource_arns():
    for _, app in _apps.items():
        yield app["AppArn"]
        for env in app["envs"].values():
            yield env["EnvironmentArn"]
            yield from (d["DeploymentArn"] for d in env["deployments"].values())
    for _, integ in _integrations.items():
        yield integ["IntegrationArn"]
    for _, nc in _connectors.items():
        yield nc["NetworkConnectorArn"]


# ---------------------------------------------------------------------------
# Apps
# ---------------------------------------------------------------------------

def _web_access_log(env_type, app_name):
    if env_type != "PRODUCTION":
        return {}
    return {"CloudWatchLogsConfig": {"Status": "ENABLED", "SamplingRate": 5,
                                     "LogGroupArn": f"arn:aws:logs:{get_region()}:{get_account_id()}:log-group:/aws/amplifygen3/"
                                                    f"{app_name}/production/access-logs"},
            "S3Config": {"Status": "DISABLED", "SamplingRate": 0}}


def _new_env(app_name, name, env_type, role, mode, now, web=None, rollout=None, backend=None, source=None, network=None):
    env = {"EnvironmentName": name, "EnvironmentArn": _arn(f"app/{app_name}/environment/{name}"), "Type": env_type,
           "EnvironmentRoleArn": role, "EnvironmentRolePermissionMode": mode or "SCOPED",
           "GradualRolloutConfig": rollout or {"PresetConfig": {"Preset": "ALL_AT_ONCE"}},
           "Web": {"AccessLogConfig": _web_access_log(env_type, app_name),
                   "EnvironmentAliasConfig": {"RoutingMode": "AUTO_ROUTE_TO_LATEST"},
                   "SkewProtectionConfig": {"Status": "ENABLED", "CookieMaxAgeSeconds": 86400}},
           "NetworkConfig": network or {}, "CreatedAt": now, "UpdatedAt": now,
           "vars": [], "deployments": {}, "aliases": {}, "alias_deleted": False, "branches": {}, "access": None}
    _merge_web(env, web)
    if backend is not None:
        env["Backend"] = backend
    if source:
        env["SourceConfig"] = source
    return env


def _merge_web(env, web):
    for key, value in (web or {}).items():
        if isinstance(value, dict):
            env["Web"][key] = {**env["Web"].get(key, {}), **value}
        else:
            env["Web"][key] = value


def _app_view(app, summary=False):
    out = {"AppName": app["AppName"], "AppArn": app["AppArn"]}
    if app.get("SourceConfig"):
        out["SourceConfig"] = copy.deepcopy(app["SourceConfig"])
    if not summary:
        if app.get("Web"):
            out["Web"] = copy.deepcopy(app["Web"])
        if app.get("Backend"):
            out["Backend"] = {**app["Backend"], "Status": app.get("BackendStatus", "READY"),
                              "DatabaseUsage": {"MonthlyBackendCapacityUnitHours": 0.0}}
    out["CreatedAt"], out["UpdatedAt"] = app["CreatedAt"], app["UpdatedAt"]
    return out


def _create_app(body):
    name = body.get("AppName") or ""
    configs = body.get("DefaultEnvironmentsConfiguration")
    if configs is None:
        return _validation("1 validation error detected: Value null at 'defaultEnvironmentsConfiguration' failed to satisfy "
                           "constraint: Member must not be null")
    if not _NAME_RE.match(name):
        return _validation(f"App name '{name}' {_NAME_RULE}")
    if not body.get("Backend") and any("Auth" in (c.get("Backend") or {}) for c in configs):
        return _validation(f"backend.auth is not allowed because app '{name}' has no backend. Remove backend.auth from the "
                           "request, or add a backend to the app and try again.")
    if name in _apps:
        return _conflict(f"App with name '{name}' already exists")
    now = _now()
    app = {"AppName": name, "AppArn": _arn(f"app/{name}"), "CreatedAt": now, "UpdatedAt": now, "envs": {}, "idp": None}
    for field in ("SourceConfig", "Web", "Backend"):
        if body.get(field):
            app[field] = copy.deepcopy(body[field])
    for cfg in configs:
        kind = cfg.get("EnvironmentType") or "PRODUCTION"
        env_name = kind.lower()
        perms = cfg.get("EnvironmentPermissionsConfig") or {}
        app["envs"][env_name] = _new_env(name, env_name, kind, perms.get("ExecutionRoleArn"), perms.get("PermissionMode"), now,
                                         backend=cfg.get("Backend"), network=cfg.get("EnvironmentNetworkConfig"))
    _apps[name] = app
    _put_tags(app["AppArn"], body.get("Tags"))
    return _json({"AppArn": app["AppArn"]})


def _update_app(name, body):
    app, err = _get_app(name)
    if err:
        return err
    source = body.get("SourceConfig")
    if source is not None:
        if "NoSource" in source:
            app.pop("SourceConfig", None)
        else:
            app["SourceConfig"] = copy.deepcopy(source)
    if body.get("Web"):
        web = app.setdefault("Web", {})
        for key, value in body["Web"].items():
            web[key] = {**web.get(key, {}), **value} if isinstance(value, dict) else value
    if body.get("Backend"):
        app["Backend"] = {**app.get("Backend", {}), **body["Backend"]}
    app["UpdatedAt"] = _now()
    return _json({})


def _delete_app(name):
    app = _apps.pop(name, None)
    if not app:
        return _app_missing(name)
    _tags.pop(app["AppArn"], None)
    return _json({})


def _list_apps(query):
    items = [_app_view(a, summary=True) for a in sorted(_apps.values(), key=lambda a: a["CreatedAt"])]
    return _json(_page(items, query, "Apps"))


def _resume_backend(name):
    app, err = _get_app(name)
    if err:
        return err
    if not app.get("Backend"):
        return _not_found(f"App '{name}' has no backend.")
    if app.get("BackendStatus", "READY") not in ("PAUSED", "PAUSING"):
        return _conflict(f"The backend for app '{name}' can be resumed only when its status is PAUSED or PAUSING. Check the "
                         "backend status with GetApp and try again.")
    app["BackendStatus"] = "READY"
    return _json({"Status": "RESUMING"})


def _delete_backend(name):
    app, err = _get_app(name)
    if err:
        return err
    if app.pop("Backend", None) is not None:
        app.pop("BackendStatus", None)
        app["UpdatedAt"] = _now()
        for env in app["envs"].values():
            env["branches"].clear()
    return _json({})


# ---------------------------------------------------------------------------
# Environments
# ---------------------------------------------------------------------------

def _env_view(app, env, summary=False):
    out = {"AppName": app["AppName"], "EnvironmentName": env["EnvironmentName"], "EnvironmentArn": env["EnvironmentArn"],
           "Type": env["Type"]}
    if summary:
        if env.get("SourceConfig"):
            out["SourceConfig"] = copy.deepcopy(env["SourceConfig"])
        out["Web"] = {"AccessLogConfig": copy.deepcopy(env["Web"].get("AccessLogConfig", {}))}
    else:
        out.update({"EnvironmentRoleArn": env["EnvironmentRoleArn"], "EnvironmentRolePermissionMode": env["EnvironmentRolePermissionMode"]})
        if env.get("SourceConfig"):
            out["SourceConfig"] = copy.deepcopy(env["SourceConfig"])
        out["GradualRolloutConfig"] = copy.deepcopy(env["GradualRolloutConfig"])
        out["Web"] = copy.deepcopy(env["Web"])
        out["NetworkConfig"] = copy.deepcopy(env["NetworkConfig"])
    out["CreatedAt"], out["UpdatedAt"] = env["CreatedAt"], env["UpdatedAt"]
    return out


def _create_env(app_name, body):
    app, err = _get_app(app_name)
    if err:
        return err
    name = body.get("EnvironmentName") or ""
    if not _NAME_RE.match(name):
        return _validation(f"Environment name '{name}' {_NAME_RULE}")
    if len(app["envs"]) >= _ENV_QUOTA:
        return _err("ServiceQuotaExceededException", 402, "You've reached the maximum number of environments for this app. Delete "
                    "an unused environment before creating a new one, or upgrade your plan.",
                    quotaCode="L-591DCE19", serviceCode="AWSAmplifyGen3")
    if name in app["envs"]:
        return _conflict(f"Environment with name '{name}' already exists in app '{app_name}'")
    if (body.get("SourceConfig") or {}).get("GitSource") and not app.get("SourceConfig"):
        return _validation("This app does not have a git source configured. Connect a git repository to the app before creating "
                           "a git deployment.")
    env = _new_env(app_name, name, "CUSTOM", body.get("EnvironmentRoleArn"), body.get("EnvironmentRolePermissionMode"), _now(),
                   web=body.get("Web"), rollout=body.get("GradualRolloutConfig"), backend=body.get("Backend"),
                   source=body.get("SourceConfig"), network=body.get("NetworkConfig"))
    app["envs"][name] = env
    _put_tags(env["EnvironmentArn"], body.get("Tags"))
    return _json({"EnvironmentArn": env["EnvironmentArn"]})


def _update_env(app_name, env_name, body):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    for field in ("EnvironmentRoleArn", "EnvironmentRolePermissionMode", "GradualRolloutConfig", "WafLogConfigs", "Backend"):
        if body.get(field) is not None:
            env[field] = copy.deepcopy(body[field])
    if body.get("SourceConfig") is not None:
        if "NoSource" in body["SourceConfig"]:
            env.pop("SourceConfig", None)
        else:
            env["SourceConfig"] = copy.deepcopy(body["SourceConfig"])
    if body.get("NetworkConfig") is not None:
        env["NetworkConfig"] = {k: v for k, v in {**env["NetworkConfig"], **body["NetworkConfig"]}.items() if v}
    _merge_web(env, body.get("Web"))
    env["UpdatedAt"] = _now()
    return _json({})


def _delete_env(app_name, env_name):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    if env["Type"] in ("PRODUCTION", "PREVIEW"):
        return _validation(f"The '{env_name}' environment cannot be deleted because 'Production' and 'Preview' are reserved "
                           "environments. Only custom environments can be deleted.")
    app["envs"].pop(env_name)
    _tags.pop(env["EnvironmentArn"], None)
    return _json({})


def _list_envs(app_name, query):
    app, err = _get_app(app_name)
    if err:
        return err
    items = [_env_view(app, e, summary=True) for _, e in sorted(app["envs"].items())]
    return _json(_page(items, query, "Environments"))


# ---------------------------------------------------------------------------
# Environment variables
# ---------------------------------------------------------------------------

def _var_view(var):
    out = {"Key": var["Key"]}
    if var["Type"] != "SENSITIVE":
        out["Value"] = var["Value"]
    out["Type"] = var["Type"]
    if var.get("Comment") is not None:
        out["Comment"] = var["Comment"]
    out["Scope"] = var["Scope"]
    return out


def _put_vars(app_name, env_name, body):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    items = body.get("EnvironmentVariables") or []
    err = _constraint_errors([f"Value '{v.get('Key')}' at 'environmentVariables.{i}.member.key' failed to satisfy constraint: "
                              "Member must satisfy regular expression pattern: [a-zA-Z]([a-zA-Z0-9_])*"
                              for i, v in enumerate(items, 1) if not _VAR_KEY_RE.match(v.get("Key") or "")])
    if err:
        return err
    for v in items:
        scope = v.get("Scope") or "ALL"
        if scope not in ("ALL", "BACKEND"):
            return _validation(f"Environment variable scope '{scope}' for key '{v['Key']}' is invalid. Valid values are: ALL, BACKEND")
        if v["Key"] in _RESERVED_VARS:
            return _validation(f"Environment variable key '{v['Key']}' is reserved and cannot be used")
    for v in items:
        record = {"Key": v["Key"], "Value": v.get("Value", ""), "Type": v.get("Type") or "PLAINTEXT", "Scope": v.get("Scope") or "ALL"}
        if v.get("Comment") is not None:
            record["Comment"] = v["Comment"]
        existing = next((i for i, cur in enumerate(env["vars"]) if cur["Key"] == v["Key"]), None)
        if existing is None:
            env["vars"].append(record)
        else:
            env["vars"][existing] = record
    return _json({})


def _delete_vars(app_name, env_name, keys):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    missing = [k for k in keys if all(v["Key"] != k for v in env["vars"])]
    if missing:
        return _not_found(f"The following environment variables for environment '{env_name}' do not exist: {', '.join(missing)}")
    env["vars"] = [v for v in env["vars"] if v["Key"] not in keys]
    return _json({})


def _list_vars(app_name, env_name, query):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    return _json(_page([_var_view(v) for v in env["vars"]], query, "EnvironmentVariables"))


# ---------------------------------------------------------------------------
# Source uploads
# ---------------------------------------------------------------------------

def _upload_url(upload, host):
    amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(upload["CreatedAt"]))
    credential = quote(f"{get_account_id()}/{amz_date[:8]}/{get_region()}/s3/aws4_request", safe="")
    path = f"{_UPLOAD_PREFIX}{get_account_id()}/{get_region()}/{upload['SourceUploadId']}/source-upload.zip"
    signature = hashlib.sha256(f"{path}{upload['CreatedAt']}".encode()).hexdigest()
    return (f"http://{host}{path}?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date={amz_date}"
            f"&X-Amz-SignedHeaders=content-type%3Bhost%3Bx-amz-checksum-sha256&X-Amz-Credential={credential}"
            f"&X-Amz-Expires=3600&X-Amz-Signature={signature}")


def _upload_view(upload, full=True):
    out = {"SourceUploadId": upload["SourceUploadId"]}
    if full:
        out["ZipUpload"] = {"Digest": upload["Digest"], "UploadUrl": upload["UploadUrl"], "UrlExpiresAt": upload["UrlExpiresAt"]}
    out["CreatedAt"] = upload["CreatedAt"]
    out["UploadExpiresAt"] = upload["UploadExpiresAt"]
    out["SizeInBytes"] = 0
    return out


def _create_upload(body, host):
    now = _now()
    upload = {"SourceUploadId": str(uuid.uuid4()), "Digest": (body.get("ZipUpload") or {}).get("Digest", ""),
              "CreatedAt": now, "UrlExpiresAt": round(now + 3600, 3), "UploadExpiresAt": round(now + 7 * 86400, 3), "data": None}
    upload["UploadUrl"] = _upload_url(upload, host)
    _uploads[upload["SourceUploadId"]] = upload
    out = _upload_view(upload)
    del out["CreatedAt"], out["SizeInBytes"]
    return _json(out)


def _get_upload(upload_id):
    upload = _uploads.get(upload_id)
    return _json(_upload_view(upload)) if upload else _not_found("SourceUpload not found.")


def _delete_upload(upload_id):
    if not _uploads.pop(upload_id, None):
        return _not_found("SourceUpload not found.")
    return _json(status=204)


def _list_uploads(query):
    items = [_upload_view(u, full=False) for u in sorted(_uploads.values(), key=lambda u: u["CreatedAt"], reverse=True)]
    return _json(_page(items, query, "SourceUploads"))


def handle_upload_put(method, path, headers, body):
    """The presigned PUT a CreateSourceUpload URL points at."""
    if not path.startswith(_UPLOAD_PREFIX) or method != "PUT":
        return None
    parts = path[len(_UPLOAD_PREFIX):].split("/")
    if len(parts) != 4:
        return None
    account, region, upload_id, _ = parts
    set_request_account_id(account)
    set_request_region(region)
    upload = _uploads.get(upload_id)
    if not upload:
        return 404, {"Content-Type": "application/xml"}, (b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>NoSuchUpload</Code>'
                                                         b"<Message>The specified upload does not exist.</Message></Error>")
    lower = {k.lower(): v for k, v in headers.items()}
    digest = base64.b64encode(hashlib.sha256(body).digest()).decode()
    if lower.get("x-amz-checksum-sha256", digest) != digest:
        return 400, {"Content-Type": "application/xml"}, (b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>BadDigest</Code>'
                                                         b"<Message>The SHA256 you specified did not match the calculated checksum."
                                                         b"</Message></Error>")
    upload["data"] = base64.b64encode(body).decode()
    return 200, {"ETag": f'"{hashlib.md5(body).hexdigest()}"', "x-amz-checksum-sha256": digest,
                 "x-amz-checksum-type": "FULL_OBJECT", "x-amz-server-side-encryption": "AES256", "Content-Length": "0"}, b""


# ---------------------------------------------------------------------------
# Deployments
# ---------------------------------------------------------------------------

def _session_policy(app_name, env_name, backend):
    statements = [
        {"Effect": "Allow", "Action": ["logs:CreateLogStream", "logs:CreateLogGroup", "logs:DescribeLogGroups", "logs:PutLogEvents"],
         "Resource": ["*"]},
        {"Effect": "Allow", "Action": ["amplifygen3:StartCacheRevalidation", "amplifygen3:ResetCache"],
         "Resource": [f"arn:aws:amplifygen3:{get_region()}:${{aws:PrincipalAccount}}:app/{app_name}/environment/{env_name}/deployment/*"]},
    ]
    if backend:
        statements += [
            {"Effect": "Allow", "Action": ["amplifygen3:Connect"],
             "Resource": [f"arn:aws:amplifygen3:{get_region()}:{get_account_id()}:app/{app_name}/environment/{env_name}/branch/*"],
             "Condition": {"StringEquals": {"aws:ResourceAccount": "${aws:PrincipalAccount}"}}},
            {"Effect": "Allow", "Action": ["signin:CreateOAuth2Token"],
             "Resource": ["arn:aws:signin:*:*:service-principal/amplifygen3.amazonaws.com"]},
        ]
    return json.dumps({"Version": "2012-10-17", "Statement": statements}, separators=(",", ":"))


def _read_zip(upload):
    if not upload or not upload.get("data"):
        return None
    try:
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(upload["data"]))) as z:
            return {n: base64.b64encode(z.read(n)).decode() for n in z.namelist() if not n.endswith("/")}
    except zipfile.BadZipFile:
        return None


def _deployment_files(app, source, files):
    if source.get("SourceType") != "SOURCE_CODE":
        return files
    out_dir = ((app.get("Web") or {}).get("BuildConfig") or {}).get("OutputDirectory", "").strip("/")
    prefix = f"{out_dir}/" if out_dir else ""
    if prefix and any(n.startswith(prefix) for n in files):
        return {n[len(prefix):]: v for n, v in files.items() if n.startswith(prefix)}
    return files


def _migration_error(app, files):
    directory = (app.get("Backend") or {}).get("MigrationsDirectory", "migrations").strip("/")
    bad = [n.rsplit("/", 1)[-1] for n in sorted(files) if n.startswith(directory + "/") and n.endswith(".sql")
           and not _MIGRATION_RE.match(n.rsplit("/", 1)[-1])]
    if bad:
        return (f"{len(bad)} migration file(s) end in .sql but do not match the required <14-digit-timestamp>_<name>.sql "
                f"migration convention: {', '.join(bad)}")
    return None


def _new_branch(app, env, name, now):
    suffix = f"{random.randint(0, 999999):06d}"
    host = f"{name}-{suffix}--{app['AppName']}"
    branch = {"BranchName": name, "BranchArn": _arn(f"app/{app['AppName']}/environment/{env['EnvironmentName']}/branch/{name}"),
              "CreatedAt": now, "Url": f"https://{host}.backend.amplify.app", "DbHost": f"{host}.db.amplify.app",
              "backend_id": "b-" + secrets.token_hex(4), "branch_id": "br-" + secrets.token_hex(4), "keys": {}}
    env["branches"][name] = branch
    return branch


def _new_api_key(branch):
    key_id = "k-" + secrets.token_hex(16)
    now = int(time.time())
    def b64(raw):
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")

    header = b64(json.dumps({"typ": "JWT", "alg": "HS256", "kid": "amplifygen3-apikey-hmac-v1"}, separators=(",", ":")).encode())
    claims = {"jti": key_id, "https://amplifygen3.aws/claims/apikey_type": "publishable",
              "https://amplifygen3.aws/claims/backend_id": branch["backend_id"],
              "https://amplifygen3.aws/claims/branch_id": branch["branch_id"],
              "https://amplifygen3.aws/claims/wrapped-key": b64(secrets.token_bytes(96))}
    payload = b64(json.dumps(claims, separators=(",", ":")).encode())
    signature = b64(hmac.new(secrets.token_bytes(32), f"{header}.{payload}".encode(), hashlib.sha256).digest())
    branch["keys"][key_id] = {"ApiKeyId": key_id, "ApiKey": f"{header}.{payload}.{signature}", "Status": "ACTIVE",
                              "CreatedAt": now, "UpdatedAt": now}
    return branch["keys"][key_id]


def _create_deployment(app_name, env_name, body):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    source = body.get("SourceConfig")
    if source is None:
        source = env.get("SourceConfig") or app.get("SourceConfig")
        if not source:
            return _validation("Neither the request nor the environment provides a source configuration. Provide a sourceConfig in the request.")
    if "GitSource" in source and not app.get("SourceConfig"):
        return _validation("This app does not have a git source configured. Connect a git repository to the app before creating a git deployment.")
    manual = source.get("ManualUploadSource")
    upload = _uploads.get(manual.get("SourceUploadId", "")) if manual else None
    if manual and not upload:
        return _validation("The specified sourceUploadId does not exist. Verify the ID is correct or create a new source upload.")
    now = _now()
    dep_id = "".join(random.choices(string.ascii_lowercase + string.digits, k=10))
    previous = max((d["EndAt"] for d in env["deployments"].values()), default=0)
    start = round(max(now + _QUEUE_SECONDS, previous + 0.3), 3)
    backend = bool(app.get("Backend"))
    files = _read_zip(upload) if manual else {}
    dep = {"DeploymentId": dep_id, "DeploymentArn": _arn(f"app/{app_name}/environment/{env_name}/deployment/{dep_id}"),
           "EnvironmentName": env_name, "SourceConfig": copy.deepcopy(source), "CreatedAt": now, "StartedAt": start,
           "vars": [_var_view(v) for v in env["vars"]], "backend": backend,
           "SessionPolicy": _session_policy(app_name, env_name, backend), "failure": None, "files": {}}
    if body.get("Description") is not None:
        dep["Description"] = body["Description"]
    if files is None:
        dep["failure"] = ("SOURCE_DOWNLOAD_FAILED", None, "Build")
    else:
        dep["files"] = _deployment_files(app, manual or {}, files)
    if backend and dep["failure"] is None:
        reason = _migration_error(app, files or {})
        if reason:
            dep["failure"] = ("MIGRATION_FAILED", reason, "Migration")
    if backend:
        branch_name = "source-upload" if manual else (source.get("GitSource") or {}).get("GitRef", "main")
        branch = env["branches"].get(branch_name) or _new_branch(app, env, branch_name, now)
        key = next((k for k in branch["keys"].values() if k["Status"] == "ACTIVE"), None)
        if body.get("PublishableKeyAction") == "CREATE_NEW" or key is None:
            key = _new_api_key(branch)
        dep["branch"], dep["key_id"] = branch_name, key["ApiKeyId"]
        dep["vars"] = [{"Key": "AMPLIFY_BACKEND_BRANCH_ARN", "Value": branch["BranchArn"]},
                       {"Key": "AMPLIFY_BACKEND_PUBLISHABLE_KEY", "Value": key["ApiKey"]},
                       {"Key": "AMPLIFY_BACKEND_URL", "Value": branch["Url"]},
                       {"Key": "AMPLIFY_BACKEND_PUBLIC_URL", "Value": branch["Url"]},
                       {"Key": "AMPLIFY_DATABASE_HOST", "Value": branch["DbHost"]},
                       {"Key": "AMPLIFY_DATABASE_PORT", "Value": "5432"},
                       {"Key": "AMPLIFY_DATABASE_NAME", "Value": "amplify"}]
        dep["vars"] = [{**v, "Type": "PLAINTEXT", "Scope": "ALL"} for v in dep["vars"]] + [_var_view(v) for v in env["vars"]]
    _schedule(dep)
    env["deployments"][dep_id] = dep
    if env["Type"] == "PRODUCTION" and "production" not in env["aliases"] and not env["alias_deleted"]:
        env["aliases"]["production"] = {"AliasName": "production", "CreatedAt": round(now + 0.2, 3), "manual": None, "manual_at": 0}
    _put_tags(dep["DeploymentArn"], body.get("Tags"))
    return _json({"DeploymentId": dep_id, "DeploymentArn": dep["DeploymentArn"], "Status": "QUEUED"})


def _schedule(dep):
    start = dep["StartedAt"]
    steps = ["Migration", "Build", "Deploy"] if dep["backend"] else ["Build", "Deploy"]
    plan, t = {}, start + 0.5
    for step in steps:
        length = _DEPLOY_SECONDS if step == "Deploy" else _BUILD_SECONDS
        plan[step] = (round(t, 3), round(t + length, 3))
        if dep["failure"] and dep["failure"][2] == step:
            dep["EndAt"] = round(t + length + 0.4, 3)
            break
        t += length + 0.3
    else:
        dep["EndAt"] = plan["Deploy"][1]
    dep["plan"] = plan


def _state(dep):
    now = time.time()
    steps_order = ["Build", "Migration", "Deploy"] if dep["backend"] else ["Build", "Deploy"]
    steps = {}
    for step in steps_order:
        window = dep["plan"].get(step)
        if not window or now < window[0]:
            steps[step] = {"Status": "NOT_STARTED"}
        elif dep["failure"] and dep["failure"][2] == step and now >= window[1]:
            steps[step] = {"Status": "FAILED", "StartedAt": window[0], "EndedAt": window[1]}
        elif now >= window[1]:
            steps[step] = {"Status": "SUCCEEDED", "StartedAt": window[0], "EndedAt": window[1]}
        else:
            steps[step] = {"Status": "IN_PROGRESS", "StartedAt": window[0]}
    if now < dep["StartedAt"]:
        status = "QUEUED"
    elif now < dep["EndAt"]:
        status = "IN_PROGRESS"
    else:
        status = "FAILED" if dep["failure"] else "SUCCEEDED"
    return status, steps


def _dep_view(app, dep, summary=False):
    status, steps = _state(dep)
    out = {"AppName": app["AppName"], "DeploymentId": dep["DeploymentId"], "DeploymentArn": dep["DeploymentArn"],
           "EnvironmentName": dep["EnvironmentName"]}
    if summary:
        out["Status"] = status
    out["SourceConfig"] = copy.deepcopy(dep["SourceConfig"])
    if dep.get("Description") is not None:
        out["Description"] = dep["Description"]
    if not summary:
        out["Status"] = status
    if status == "SUCCEEDED":
        out["DomainName"] = f"https://{dep['DeploymentId']}--{app['AppName']}.amplify.app"
    if not summary:
        out["EnvironmentVariables"] = copy.deepcopy(dep["vars"])
    out["CreatedAt"] = dep["CreatedAt"]
    if status != "QUEUED":
        out["StartedAt"] = dep["StartedAt"]
    if status in ("SUCCEEDED", "FAILED"):
        out["EndedAt"] = dep["EndAt"]
        if dep["failure"]:
            if dep["failure"][1]:
                out["StatusReason"] = dep["failure"][1]
            out["StatusReasonCode"] = dep["failure"][0]
    if summary:
        return out
    out["SessionPolicy"] = dep["SessionPolicy"]
    if dep.get("branch"):
        env = app["envs"].get(dep["EnvironmentName"]) or {}
        branch = (env.get("branches") or {}).get(dep["branch"])
        if branch:
            out["Branch"] = {"BranchName": branch["BranchName"], "BranchArn": branch["BranchArn"],
                             "Backend": {"Url": branch["Url"], "PublishableKeyId": dep["key_id"]}}
        out["Backend"] = {"MigrationsDirectory": (app.get("Backend") or {}).get("MigrationsDirectory", "migrations")}
    out["Steps"] = steps
    return out


def _deployment_lookup(app_name, env_name, dep_id, field="deploymentId"):
    err = _constraint_errors(_deployment_id_errors(dep_id, field))
    if err:
        return None, None, None, err
    app, env, err = _get_env(app_name, env_name)
    if err:
        return None, None, None, err
    dep = env["deployments"].get(dep_id)
    if not dep:
        return app, env, None, _not_found(f"Deployment with id '{dep_id}' not found in environment '{env_name}' of app '{app_name}'. "
                                          "Verify the deployment ID, environment name, and app name are correct.")
    return app, env, dep, None


def _get_deployment(app_name, env_name, dep_id):
    app, env, dep, err = _deployment_lookup(app_name, env_name, dep_id)
    return err or _json(_dep_view(app, dep))


def _delete_deployment(app_name, env_name, dep_id):
    app, env, dep, err = _deployment_lookup(app_name, env_name, dep_id)
    if err:
        return err
    env["deployments"].pop(dep_id)
    _tags.pop(dep["DeploymentArn"], None)
    return _json({})


def _list_deployments(app, envs, query):
    deps = [d for e in envs for d in e["deployments"].values()]
    items = [_dep_view(app, d, summary=True) for d in sorted(deps, key=lambda d: d["CreatedAt"], reverse=True)]
    return _json(_page(items, query, "Deployments"))


def _cache_call(body):
    _, _, _, err = _deployment_lookup(body.get("AppName", ""), body.get("EnvironmentName", ""), body.get("DeploymentId", ""))
    return err or _json({}, status=202)


# ---------------------------------------------------------------------------
# Aliases
# ---------------------------------------------------------------------------

def _routed(env, alias):
    latest = None
    if env["Web"].get("EnvironmentAliasConfig", {}).get("RoutingMode", "AUTO_ROUTE_TO_LATEST") == "AUTO_ROUTE_TO_LATEST":
        done = [d for d in env["deployments"].values() if _state(d)[0] == "SUCCEEDED"]
        latest = max(done, key=lambda d: d["EndAt"], default=None)
    if alias["manual"] and (not latest or alias["manual_at"] >= latest["EndAt"]) and alias["manual"] in env["deployments"]:
        return alias["manual"], alias["manual_at"]
    if latest:
        return latest["DeploymentId"], round(latest["EndAt"] - 0.6, 3)
    return None, alias["CreatedAt"]


def _alias_view(app, env, alias):
    dep_id, updated = _routed(env, alias)
    return {"AliasName": alias["AliasName"],
            "AliasArn": _arn(f"app/{app['AppName']}/environment/{env['EnvironmentName']}/alias/{alias['AliasName']}"),
            "Type": "ENVIRONMENT", "Url": f"https://{app['AppName']}.amplify.app",
            "RoutingConfig": [{"DeploymentId": dep_id, "Weight": 100}] if dep_id else [],
            "CreatedAt": alias["CreatedAt"], "UpdatedAt": max(updated, alias["CreatedAt"])}


def _get_alias(app_name, env_name, alias_name):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return None, None, None, err
    alias = env["aliases"].get(alias_name)
    if not alias:
        return app, env, None, _not_found(f"Alias '{alias_name}' not found in environment '{env_name}' of app '{app_name}'")
    return app, env, alias, None


def _update_alias(app_name, env_name, alias_name, body):
    routing = body.get("RoutingConfig") or []
    if len(routing) > 1:
        entries = ", ".join(f"RoutingConfigEntry(deploymentId={r.get('DeploymentId')}, weight={r.get('Weight')})" for r in routing)
        return _validation(f"1 validation error detected: Value '[{entries}]' at 'routingConfig' failed to satisfy constraint: "
                           "Member must have length less than or equal to 1")
    err = _constraint_errors([e for i, r in enumerate(routing, 1)
                              for e in _deployment_id_errors(r.get("DeploymentId", ""), f"routingConfig.{i}.member.deploymentId")])
    if err:
        return err
    preset = ((body.get("GradualRolloutConfig") or {}).get("PresetConfig") or {}).get("Preset")
    if preset and preset != "ALL_AT_ONCE":
        return _validation("Gradual rollout via UpdateAliasRouting is not supported. Rollouts start on deployment. Pass ALL_AT_ONCE "
                           "or omit the gradual rollout configuration.")
    app, env, alias, err = _get_alias(app_name, env_name, alias_name)
    if err:
        return err
    if routing:
        dep_id = routing[0]["DeploymentId"]
        if dep_id not in env["deployments"]:
            return _not_found(f"Deployment with id '{dep_id}' not found in environment '{env_name}' of app '{app_name}'. "
                              "Verify the deployment ID, environment name, and app name are correct.")
        alias["manual"], alias["manual_at"] = dep_id, _now()
    return _json({})


# ---------------------------------------------------------------------------
# Identity provider and access control
# ---------------------------------------------------------------------------

def _idc_provider(app_name):
    now = _now()
    return {"IdentityProviderName": f"{app_name}-Team-IdentityProvider",
            "IdentityProviderConfig": {"IamIdentityCenter": {"InstanceArn": f"arn:aws:sso:::instance/ssoins-{secrets.token_hex(8)}",
                                                             "GroupId": str(uuid.uuid4())}},
            "Status": "ACTIVE", "CreatedAt": now, "UpdatedAt": now}


def _access_status(access):
    if access["Status"] in ("ENABLING", "UPDATING") and time.time() >= access["settle_at"]:
        access["Status"] = "ENABLED"
    return access["Status"]


def _access_view(env, access):
    return {"EnvironmentName": env["EnvironmentName"], "ProviderType": access["ProviderType"], "Scope": access["Scope"],
            "Rule": copy.deepcopy(access["Rule"]), "Status": _access_status(access)}


def _enable_access(app_name, env_name, body):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    if app["idp"] is None:
        app["idp"] = _idc_provider(app_name)
    rule = body.get("Rule") or {"AnyAuthenticatedUser": {}}
    if "IamIdentityCenter" in app["idp"]["IdentityProviderConfig"] and rule.get("UserClaims"):
        return _validation("USER_CLAIMS rules are not supported with IDC identity providers. Only ANY_AUTHENTICATED_USER is supported.")
    if env["access"]:
        return _conflict(f"Access control is already enabled on environment '{env_name}'. Use UpdateAccessControl to modify or "
                         "DisableAccessControl to remove.")
    now = time.time()
    env["access"] = {"ProviderType": "IAM_IDENTITY_CENTER" if "IamIdentityCenter" in app["idp"]["IdentityProviderConfig"] else "OIDC",
                     "Scope": body.get("Scope") or "ALL_DEPLOYMENTS", "Rule": rule, "Status": "ENABLING", "settle_at": now + 0.2,
                     "enabled_at": now}
    return _json({"Status": "ENABLING"})


def _access_target(app_name, env_name):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return None, None, err
    if not env["access"]:
        return None, None, _not_found(f"Access control is not enabled on environment '{env_name}'.")
    return app, env, None


def _update_access(app_name, env_name, body):
    app, env, err = _get_env(app_name, env_name)
    if err:
        return err
    access = env["access"]
    if not access:
        return _json({"Status": "UPDATING"})
    if body.get("Rule"):
        access["Rule"] = body["Rule"]
    if body.get("Scope"):
        access["Scope"] = body["Scope"]
    access["Status"], access["settle_at"] = "UPDATING", time.time() + 5
    return _json({"Status": "UPDATING"})


def _disable_access(app_name, env_name):
    app, env, err = _access_target(app_name, env_name)
    if err:
        return err
    if _access_status(env["access"]) == "UPDATING":
        return _conflict(f"Cannot disable access control while an update is in progress on environment '{env_name}'. Wait for the "
                         "update to settle first.")
    env["access"] = None
    return _json({})


def _delete_idp(app_name):
    app, err = _get_app(app_name)
    if err:
        return err
    users = [(n, e["access"]) for n, e in sorted(app["envs"].items()) if e["access"]]
    if any(time.time() - a["enabled_at"] < 30 for _, a in users):
        return _conflict(f"Cannot delete the identity provider config because an access control enable is in progress for app "
                         f"'{app_name}'. Wait for the enable to settle, then retry.")
    if users:
        return _conflict(f"Cannot delete identity provider config because it is used by access control on environments: "
                         f"{', '.join(n for n, _ in users)}. Disable access control on those environments first.")
    app["idp"] = None
    return _json({})


def _get_idp(app_name):
    app, err = _get_app(app_name)
    if err:
        return err
    if not app["idp"]:
        return _not_found(f"No identity provider configured for app '{app_name}'. Call PutIdentityProviderConfig first.")
    return _json({"AppName": app_name, **copy.deepcopy(app["idp"])})


def _rotate_secret(app_name):
    app, err = _get_app(app_name)
    if err:
        return err
    if not app["idp"] or "IamIdentityCenter" in app["idp"]["IdentityProviderConfig"]:
        return _validation("Cannot rotate secret for an IDC identity provider. Secret rotation is only supported for OIDC providers.")
    return _json({})


# ---------------------------------------------------------------------------
# Domains
# ---------------------------------------------------------------------------

def _domain_missing(app_name, domain):
    return _not_found(f"Domain '{domain}' not found in app '{app_name}'. Verify the domain name and app name are correct.")


def _create_domain(app_name, body):
    app, err = _get_app(app_name)
    if err:
        return err
    domain = body.get("DomainName") or ""
    routing = body.get("Routing") or {}
    redirect = routing.get("redirect")
    if redirect:
        target = re.sub(r"^https://", "", redirect.get("TargetUrl", "")).split("/")[0]
        domains = app.setdefault("domains", {})
        if not (target == f"{app_name}.amplify.app" or (domains.get(target) or {}).get("DomainStatus") == "ACTIVE"):
            return _validation(f"Redirect target '{target}' is not a domain of app '{app_name}'. A domain can only redirect to an ACTIVE "
                               "domain or an environment's alias hostname of the same app.")
    now = _now()
    record = {"DomainAssociationArn": _arn(f"app/{app_name}/domain/{domain}"), "DomainName": domain, "AppName": app_name,
              "Routing": copy.deepcopy(routing), "DnsManagementType": body.get("DnsManagementType") or "MANUAL",
              "DomainStatus": "CREATING", "DnsRecords": [], "CreatedAt": now, "UpdatedAt": now}
    app.setdefault("domains", {})[domain] = record
    _put_tags(record["DomainAssociationArn"], body.get("Tags"))
    return _json({"DomainAssociationArn": record["DomainAssociationArn"], "DomainStatus": "CREATING", "DnsRecords": []}, status=201)


def _domain_route(method, app_name, domain, body, query):
    app, err = _get_app(app_name)
    if err:
        return err
    if method == "GET" and domain.endswith("/domain-connect"):
        return _validation("Callback URL is not an approved origin.")
    record = app.get("domains", {}).get(domain)
    if not record:
        return _domain_missing(app_name, domain)
    if method == "GET":
        return _json(copy.deepcopy(record))
    if method == "PATCH":
        record["Routing"], record["UpdatedAt"] = copy.deepcopy(body.get("Routing") or record["Routing"]), _now()
        return _json({"DomainStatus": "UPDATING"}, status=202)
    if method == "DELETE":
        app["domains"].pop(domain)
        _tags.pop(record["DomainAssociationArn"], None)
        return _json({"DomainStatus": "DELETING"}, status=202)
    return None


# ---------------------------------------------------------------------------
# Integrations
# ---------------------------------------------------------------------------

def _integration_vars(integ):
    out = []
    overrides = {v["Key"]: v for v in integ["vars"]}
    type_keys = next((t["EnvironmentVariables"] for t in _INTEGRATION_TYPES if t["Id"] == integ["IntegrationTypeId"]), [])
    bucket = ((integ.get("ResourceConfiguration") or {}).get("S3") or {}).get("BucketArn", "").rsplit(":", 1)[-1]
    values = {"BUCKET_NAME": bucket, "BUCKET_REGION": get_region()} if bucket else {}
    for key in [t["Key"] for t in type_keys] + [k for k in overrides if k not in {t["Key"] for t in type_keys}]:
        var = {"Key": key}
        if overrides.get(key, {}).get("KeyOverride"):
            var["KeyOverride"] = overrides[key]["KeyOverride"]
        value = overrides.get(key, {}).get("Value", values.get(key))
        if value is not None:
            var["Value"] = value
        var["Type"] = overrides.get(key, {}).get("Type", "PLAINTEXT")
        out.append(var)
    return out


def _integration_view(integ):
    return {"IntegrationName": integ["IntegrationName"], "IntegrationArn": integ["IntegrationArn"],
            "IntegrationTypeId": integ["IntegrationTypeId"], "ResourceConfiguration": copy.deepcopy(integ.get("ResourceConfiguration") or {}),
            "CreatedAt": integ["CreatedAt"], "UpdatedAt": integ["UpdatedAt"], "EnvironmentVariables": _integration_vars(integ)}


def _integration_missing(name):
    return _not_found(f"Integration configuration '{name}' not found")


def _create_integration(body):
    type_id = body.get("IntegrationTypeId") or ""
    if all(t["Id"] != type_id for t in _INTEGRATION_TYPES):
        return _validation(f"Integration type '{type_id}' is not supported. Use a supported integration type, then retry.")
    name = body.get("IntegrationName") or ""
    if name in _integrations:
        return _conflict(f"Integration configuration '{name}' already exists")
    now = _now()
    integ = {"IntegrationName": name, "IntegrationArn": _arn(f"integration-configuration/{name}"), "IntegrationTypeId": type_id,
             "ResourceConfiguration": copy.deepcopy(body.get("ResourceConfiguration") or {}),
             "vars": copy.deepcopy(body.get("EnvironmentVariables") or []), "CreatedAt": now, "UpdatedAt": now}
    _integrations[name] = integ
    _put_tags(integ["IntegrationArn"], body.get("Tags"))
    return _json({"IntegrationArn": integ["IntegrationArn"]})


def _update_integration(name, body):
    integ = _integrations.get(name)
    if not integ:
        return _integration_missing(name)
    type_keys = {t["Key"] for t in next((t["EnvironmentVariables"] for t in _INTEGRATION_TYPES if t["Id"] == integ["IntegrationTypeId"]), [])}
    for key in body.get("RemoveEnvironmentVariableKeys") or []:
        if key in type_keys:
            return _validation(f"Environment variable '{key}' is provided by integration type '{integ['IntegrationTypeId']}' and "
                               "cannot be removed.")
    integ["vars"] = [v for v in integ["vars"] if v["Key"] not in (body.get("RemoveEnvironmentVariableKeys") or [])]
    for var in body.get("EnvironmentVariables") or []:
        integ["vars"] = [v for v in integ["vars"] if v["Key"] != var["Key"]] + [var]
    if body.get("ResourceConfiguration"):
        integ["ResourceConfiguration"] = copy.deepcopy(body["ResourceConfiguration"])
    integ["UpdatedAt"] = _now()
    return _json({})


def _delete_integration(name):
    integ = _integrations.get(name)
    if not integ:
        return _integration_missing(name)
    if any(c["IntegrationName"] == name for c in _connections.values()):
        return _conflict(f"Cannot delete integration configuration '{name}' while it has connections. Delete its connections first.")
    _integrations.pop(name)
    _tags.pop(integ["IntegrationArn"], None)
    return _json({})


def _env_by_arn(arn):
    for _, app in _apps.items():
        for env in app["envs"].values():
            if env["EnvironmentArn"] == arn:
                return app, env
    return None, None


def _create_connection(body):
    integ = next((i for i in _integrations.values() if i["IntegrationArn"] == body.get("IntegrationArn")), None)
    if not integ:
        return _integration_missing((body.get("IntegrationArn") or "").rsplit("/", 1)[-1])
    app, env = _env_by_arn(body.get("EnvironmentArn"))
    if not env:
        parts = (body.get("EnvironmentArn") or "").split("/")
        return _env_missing(parts[1] if len(parts) > 3 else "", parts[-1])
    if any(c["IntegrationArn"] == integ["IntegrationArn"] and c["EnvironmentArn"] == env["EnvironmentArn"] for c in _connections.values()):
        return _conflict(f"A connection already exists between integration '{integ['IntegrationName']}' and environment "
                         f"'{env['EnvironmentName']}' in app '{app['AppName']}'. Delete the existing connection before creating a "
                         "new one, or use the existing connection.")
    now = _now()
    conn = {"ConnectionId": str(uuid.uuid4()), "IntegrationName": integ["IntegrationName"], "IntegrationArn": integ["IntegrationArn"],
            "EnvironmentArn": env["EnvironmentArn"], "CreatedAt": now, "UpdatedAt": now}
    _connections[conn["ConnectionId"]] = conn
    return _json({"ConnectionId": conn["ConnectionId"], "IntegrationName": conn["IntegrationName"]})


def _connection_missing(cid):
    return _not_found(f"Integration connection '{cid}' not found")


# ---------------------------------------------------------------------------
# Network connectors
# ---------------------------------------------------------------------------

def _connector_missing(name):
    return _not_found(f"Network connector '{name}' not found")


def _role_trusts_service(role_arn):
    from ministack.services import iam
    role = iam._roles.get((role_arn or "").rsplit("/", 1)[-1])
    if not role or role.get("Arn") != role_arn:
        return False
    try:
        doc = json.loads(unquote(role.get("AssumeRolePolicyDocument") or "{}")) if isinstance(role.get("AssumeRolePolicyDocument"), str) \
            else role.get("AssumeRolePolicyDocument") or {}
    except ValueError:
        return False
    for st in doc.get("Statement", []):
        services = (st.get("Principal") or {}).get("Service") if isinstance(st.get("Principal"), dict) else None
        services = [services] if isinstance(services, str) else services or []
        if st.get("Effect") == "Allow" and "amplifygen3.amazonaws.com" in services:
            return True
    return False


def _create_connector(body):
    if not _role_trusts_service(body.get("NetworkConnectorRoleArn")):
        return _validation("Invalid input for CreateNetworkConnector: The service is unable to assume the provided "
                           "NetworkConnectorOperatorRole. Please verify the trust policy on the role.")
    name = body.get("NetworkConnectorName") or ""
    if name in _connectors:
        return _conflict(f"Network connector '{name}' already exists")
    now = _now()
    nc = {"NetworkConnectorName": name, "NetworkConnectorArn": _arn(f"network-connector/{name}"),
          "SubnetIds": list(body.get("SubnetIds") or []), "SecurityGroupIds": list(body.get("SecurityGroupIds") or []),
          "NetworkConnectorRoleArn": body.get("NetworkConnectorRoleArn"), "Status": "ACTIVE", "CreatedAt": now, "UpdatedAt": now}
    _connectors[name] = nc
    _put_tags(nc["NetworkConnectorArn"], body.get("Tags"))
    return _json({"Status": "CREATING"})


def _connector_route(method, name, sub, body, query):
    nc = _connectors.get(name)
    if not nc:
        return _connector_missing(name)
    if sub == "environments" and method == "GET":
        refs = []
        for _, app in sorted(_apps.items()):
            for env in app["envs"].values():
                types = [t for t, k in (("BUILD", "BuildNetworkConnectorArn"), ("COMPUTE", "ComputeNetworkConnectorArn"))
                         if env["NetworkConfig"].get(k) == nc["NetworkConnectorArn"]]
                if types:
                    refs.append({"EnvironmentName": env["EnvironmentName"], "EnvironmentArn": env["EnvironmentArn"],
                                 "AppName": app["AppName"], "AppArn": app["AppArn"], "ConnectionTypes": types})
        return _json(_page(refs, query, "ConnectorReferences"))
    if sub:
        return None
    if method == "GET":
        return _json({k: copy.deepcopy(v) for k, v in nc.items()})
    if method == "PATCH":
        for field in ("SubnetIds", "SecurityGroupIds", "NetworkConnectorRoleArn"):
            if body.get(field) is not None:
                nc[field] = body[field]
        nc["UpdatedAt"] = _now()
        return _json({"Status": "UPDATING"})
    if method == "DELETE":
        _connectors.pop(name)
        _tags.pop(nc["NetworkConnectorArn"], None)
        return _json({"Status": "DELETING"})
    return None


# ---------------------------------------------------------------------------
# Branches, API keys, restore
# ---------------------------------------------------------------------------

def _branch_missing():
    return _not_found("The specified branch does not exist.")


def _branch_by_arn(arn):
    for _, app in _apps.items():
        for env in app["envs"].values():
            for branch in env["branches"].values():
                if branch["BranchArn"] == arn:
                    return app, env, branch
    return None, None, None


def _branch_view(app, env, branch):
    return {"AppName": app["AppName"], "EnvironmentName": env["EnvironmentName"], "BranchName": branch["BranchName"],
            "BranchArn": branch["BranchArn"], "CreatedAt": branch["CreatedAt"],
            "Backend": {"Url": branch["Url"], "Status": "READY", "Auth": (env.get("Backend") or {}).get("Auth", _DEFAULT_AUTH),
                        "DatabaseUsage": {"MonthlyBackendCapacityUnitHours": 0.0},
                        "DatabaseConnection": {"Host": branch["DbHost"], "Port": 5432, "Username": "amplify_admin",
                                               "DatabaseName": "amplify"}}}


def _api_keys_route(method, key_id, sub, body, query):
    branch_arn = query.get("branchArn") or body.get("BranchArn") or ""
    if key_id and method == "GET" and not re.fullmatch(r"k-[0-9a-f]{32}", key_id):
        return _validation("The request is not valid. Review the request and try again.")
    app, env, branch = _branch_by_arn(branch_arn)
    if not branch:
        return _branch_missing()
    if not key_id:
        keys = [k for k in branch["keys"].values() if not query.get("status") or k["Status"] == query["status"]]
        items = [{"ApiKeyId": k["ApiKeyId"], "Status": k["Status"], "CreatedAt": k["CreatedAt"], "UpdatedAt": k["UpdatedAt"]} for k in keys]
        return _json(_page(items, query, "ApiKeys"))
    key = branch["keys"].get(key_id)
    if not key:
        return _validation("The request is not valid. Review the request and try again.")
    if sub == "revoke" and method == "POST":
        if key["Status"] == "ACTIVE":
            key["Status"], key["UpdatedAt"] = "INACTIVE", int(time.time())
        return _json({"ApiKeyId": key_id, "Status": key["Status"]})
    if method == "GET" and not sub:
        return _json({"ApiKey": key["ApiKey"], "ApiKeyId": key_id, "CreatedAt": key["CreatedAt"], "Status": key["Status"],
                      "UpdatedAt": key["UpdatedAt"]})
    return None


def _restore_window(branch_arn):
    app, env, branch = _branch_by_arn(branch_arn)
    if not branch:
        return _branch_missing()
    if env["Type"] != "PRODUCTION":
        return _validation("Only the production branch of the Production environment can be restored. Provide the ARN of that branch.")
    return _validation(_PLAN_RESTORE)


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def _tags_route(method, arn, body, query_params):
    if arn not in set(_all_resource_arns()) and arn not in {d["DomainAssociationArn"] for _, a in _apps.items()
                                                            for d in a.get("domains", {}).values()}:
        return 404, {"Content-Type": "application/json", "x-amzn-ErrorType": "NotFoundException"}, \
            json.dumps({"message": "Resource was not found"}).encode()
    if method == "GET":
        return _json({"Tags": dict(_tags.get(arn, {}))})
    if method == "POST":
        _put_tags(arn, body.get("Tags") or {})
        return _json({})
    if method == "DELETE":
        keys = query_params.get("tagKeys") or []
        keys = keys if isinstance(keys, list) else [keys]
        _tags[arn] = {k: v for k, v in _tags.get(arn, {}).items() if k not in keys}
        return _json({})
    return None


# ---------------------------------------------------------------------------
# Git connections
# ---------------------------------------------------------------------------

def _git_route(method, sub, body, query):
    if sub == "connections" and method == "GET":
        return _json({"GitConnections": []})
    if sub == "connections" and method == "DELETE":
        return _json(status=204)
    if sub == "authorization/start" and method == "POST":
        provider = body.get("Provider") or ""
        if provider not in _GIT_NAMES:
            return _validation(f"1 validation error detected: Value '{provider}' at 'provider' failed to satisfy constraint: Member "
                               "must satisfy enum value set: [GITHUB, GITLAB]")
        return _validation("redirectUrl is not in the allowed origins list")
    if sub in ("repositories", "git-branches", "file", "folder") and method == "GET":
        name = _GIT_NAMES.get(query.get("provider") or "", "GitHub")
        return _err("GitConnectionDisconnectedException", 409, f"The connection to your {name} account is disconnected or the token "
                    f"has been revoked. Reconnect your {name} account and try again.")
    return None


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------

def _env_route(method, app_name, env_name, rest, body, query, query_params):
    if not rest:
        return {"GET": lambda: _get_env(app_name, env_name)[2] or _json(_env_view(*_get_env(app_name, env_name)[:2])),
                "PATCH": lambda: _update_env(app_name, env_name, body),
                "DELETE": lambda: _delete_env(app_name, env_name)}.get(method, lambda: None)()
    head, tail = rest[0], rest[1:]
    if head == "environment-variables":
        if method == "PUT":
            return _put_vars(app_name, env_name, body)
        if method == "GET":
            return _list_vars(app_name, env_name, query)
        if method == "DELETE":
            keys = query_params.get("keys") or []
            return _delete_vars(app_name, env_name, keys if isinstance(keys, list) else [keys])
    if head == "deployments":
        if not tail:
            if method == "POST":
                return _create_deployment(app_name, env_name, body)
            if method == "GET":
                app, env, err = _get_env(app_name, env_name)
                return err or _list_deployments(app, [env], query)
        elif len(tail) == 1:
            if method == "GET":
                return _get_deployment(app_name, env_name, tail[0])
            if method == "DELETE":
                return _delete_deployment(app_name, env_name, tail[0])
    if head == "aliases":
        if not tail and method == "GET":
            app, env, err = _get_env(app_name, env_name)
            if err:
                return err
            return _json(_page([_alias_view(app, env, a) for _, a in sorted(env["aliases"].items())], query, "Aliases"))
        if len(tail) == 1:
            if method == "PATCH":
                return _update_alias(app_name, env_name, tail[0], body)
            app, env, alias, err = _get_alias(app_name, env_name, tail[0])
            if err:
                return err
            if method == "GET":
                return _json(_alias_view(app, env, alias))
            if method == "DELETE":
                env["aliases"].pop(tail[0])
                env["alias_deleted"] = True
                return _json({})
        if tail[1:] == ["rollout", "cancel"] and method == "POST":
            app, env, alias, err = _get_alias(app_name, env_name, tail[0])
            return err or _validation("There is no active gradual rollout on this alias to stop.")
    if head == "access-control" and not tail:
        if method == "POST":
            return _enable_access(app_name, env_name, body)
        if method == "PATCH":
            return _update_access(app_name, env_name, body)
        if method == "DELETE":
            return _disable_access(app_name, env_name)
        if method == "GET":
            app, env, err = _access_target(app_name, env_name)
            return err or _json({**_access_view(env, env["access"])})
    if head == "branches":
        app, env, err = _get_env(app_name, env_name)
        if err:
            return err
        if not tail and method == "GET":
            items = [{"BranchName": b["BranchName"], "BranchArn": b["BranchArn"], "CreatedAt": b["CreatedAt"]}
                     for _, b in sorted(env["branches"].items())]
            return _json(_page(items, query, "Branches"))
        if len(tail) == 1:
            branch = env["branches"].get(tail[0])
            if not branch:
                return _branch_missing()
            if method == "GET":
                return _json(_branch_view(app, env, branch))
            if method == "DELETE":
                env["branches"].pop(tail[0])
                return _json({})
    return None


def _app_route(method, parts, body, query, query_params, host):
    app_name = parts[0]
    rest = parts[1:]
    if not rest:
        return {"GET": lambda: _get_app(app_name)[1] or _json(_app_view(_apps[app_name])),
                "PATCH": lambda: _update_app(app_name, body), "DELETE": lambda: _delete_app(app_name)}.get(method, lambda: None)()
    head = rest[0]
    if head == "environments":
        if len(rest) == 1:
            if method == "POST":
                return _create_env(app_name, body)
            if method == "GET":
                return _list_envs(app_name, query)
            return None
        return _env_route(method, app_name, rest[1], rest[2:], body, query, query_params)
    if head == "deployments" and len(rest) == 1 and method == "GET":
        app, err = _get_app(app_name)
        return err or _list_deployments(app, list(app["envs"].values()), query)
    if head == "backend":
        if len(rest) == 1 and method == "DELETE":
            return _delete_backend(app_name)
        if rest[1:] == ["resume"] and method == "POST":
            return _resume_backend(app_name)
    if head == "identity-provider-config":
        if rest[1:] == ["secret"] and method == "PATCH":
            return _rotate_secret(app_name)
        if len(rest) == 1:
            if method == "GET":
                return _get_idp(app_name)
            if method == "DELETE":
                return _delete_idp(app_name)
            if method == "PUT":
                app, err = _get_app(app_name)
                return err or _validation(_PLAN_ACCESS)
    if head == "access-controls" and len(rest) == 1 and method == "GET":
        app, err = _get_app(app_name)
        if err:
            return err
        items = [_access_view(e, e["access"]) for _, e in sorted(app["envs"].items()) if e["access"]]
        return _json(_page(items, query, "AccessControls"))
    if head == "domains":
        if len(rest) == 1:
            if method == "POST":
                return _create_domain(app_name, body)
            if method == "GET":
                app, err = _get_app(app_name)
                return err or _json(_page([copy.deepcopy(d) for _, d in sorted(app.get("domains", {}).items())], query, "DomainAssociations"))
            return None
        return _domain_route(method, app_name, "/".join(rest[1:]), body, query)
    if head == "fork-pr-authorizations" and method == "POST":
        app, err = _get_app(app_name)
        return err or _json({"Outcome": "ACCEPTED"})
    return None


async def handle_request(method, path, headers, body_bytes, query_params):
    try:
        body = json.loads(body_bytes) if body_bytes else {}
    except json.JSONDecodeError:
        body = {}
    query = {k: (v[0] if isinstance(v, list) and len(v) == 1 else v) for k, v in query_params.items()}
    host = headers.get("host") or headers.get("Host") or "localhost:4566"
    parts = [unquote(p) for p in path.split("/") if p]
    head = parts[0] if parts else ""
    rest = parts[1:]
    response = None
    if head == "apps":
        if not rest:
            response = _create_app(body) if method == "POST" else _list_apps(query) if method == "GET" else None
        else:
            response = _app_route(method, rest, body, query, query_params, host)
    elif head == "tags" and rest:
        response = _tags_route(method, unquote(path[len("/tags/"):]), body, query_params)
    elif head == "source-uploads":
        if not rest:
            response = _create_upload(body, host) if method == "POST" else _list_uploads(query) if method == "GET" else None
        elif len(rest) == 1:
            response = _get_upload(rest[0]) if method == "GET" else _delete_upload(rest[0]) if method == "DELETE" else None
    elif head == "violations" and method == "GET":
        response = _json({"Violations": []})
    elif head == "runtime" and rest and method == "POST":
        response = _cache_call(body)
    elif head == "integration-types" and method == "GET":
        response = _json(_page(copy.deepcopy(_INTEGRATION_TYPES), query, "IntegrationTypes"))
    elif head == "integration-configurations":
        if not rest:
            if method == "POST":
                response = _create_integration(body)
            elif method == "GET":
                response = _json(_page([_integration_view(i) for i in sorted(_integrations.values(), key=lambda i: i["CreatedAt"])],
                                       query, "IntegrationConfigurations"))
        else:
            integ = _integrations.get(rest[0])
            if method == "GET":
                response = _json(_integration_view(integ)) if integ else _integration_missing(rest[0])
            elif method == "PATCH":
                response = _update_integration(rest[0], body)
            elif method == "DELETE":
                response = _delete_integration(rest[0])
    elif head == "integration-connections":
        if not rest:
            if method == "POST":
                response = _create_connection(body)
            elif method == "GET":
                items = [dict(c) for c in sorted(_connections.values(), key=lambda c: c["CreatedAt"])
                         if (not query.get("integrationArn") or c["IntegrationArn"] == query["integrationArn"])
                         and (not query.get("environmentArn") or c["EnvironmentArn"] == query["environmentArn"])]
                response = _json(_page(items, query, "IntegrationConnections"))
        else:
            conn = _connections.get(rest[0])
            if method == "GET":
                response = _json(dict(conn)) if conn else _connection_missing(rest[0])
            elif method == "DELETE":
                response = (_connections.pop(rest[0]) and _json({})) if conn else _connection_missing(rest[0])
    elif head == "network-connectors":
        if not rest:
            if method == "POST":
                response = _create_connector(body)
            elif method == "GET":
                items = [{k: n[k] for k in ("NetworkConnectorName", "NetworkConnectorArn", "Status")}
                         for n in sorted(_connectors.values(), key=lambda n: n["CreatedAt"])
                         if not query.get("status") or n["Status"] == query["status"]]
                response = _json(_page(items, query, "NetworkConnectors"))
        else:
            response = _connector_route(method, rest[0], "/".join(rest[1:]), body, query)
    elif head == "branches":
        if rest[:1] == ["api-keys"]:
            response = _api_keys_route(method, rest[1] if len(rest) > 1 else None, rest[2] if len(rest) > 2 else None, body, query)
        elif rest == ["restore-window"] and method == "GET":
            response = _restore_window(query.get("branchArn") or "")
        elif rest == ["restore"] and method == "POST":
            app, env, branch = _branch_by_arn(body.get("BranchArn") or "")
            response = _validation(_PLAN_RESTORE)
    elif head == "domains" and method == "GET":
        response = _json(_page([copy.deepcopy(d) for _, a in sorted(_apps.items()) for _, d in sorted(a.get("domains", {}).items())],
                               query, "DomainAssociations"))
    elif head == "git-connections":
        response = _git_route(method, "/".join(rest), body, query)
    if response is None:
        return _err("UnknownOperationException", 404, f"Unknown operation {method} {path}")
    return response


# ---------------------------------------------------------------------------
# Hosting data plane
# ---------------------------------------------------------------------------

def parse_site(host, path):
    """(host, path) for a request to a deployment or alias hostname, or None."""
    bare = (host or "").split(":")[0].lower()
    if _HOST_RE.match(bare):
        return bare, path or "/"
    if path.startswith(_SITE_PREFIX):
        site, _, rest = path[len(_SITE_PREFIX):].partition("/")
        if _HOST_RE.match(site.lower()):
            return site.lower(), "/" + rest
    return None


def _resolve_site(site):
    m = _HOST_RE.match(site)
    app_name, dep_id = m.group("app"), m.group("dep")
    for (account, region, name), app in _apps.all_items():
        if name.lower() != app_name.lower():
            continue
        for env in app["envs"].values():
            if dep_id:
                dep = env["deployments"].get(dep_id)
                if dep and _state(dep)[0] == "SUCCEEDED":
                    return account, region, dep
            elif "production" in env["aliases"]:
                set_request_account_id(account)
                set_request_region(region)
                routed, _ = _routed(env, env["aliases"]["production"])
                if routed:
                    return account, region, env["deployments"][routed]
    return None


def handle_site_request(site, method, path):
    found = _resolve_site(site)
    if not found:
        return 404, {"Content-Type": "text/html"}, b"<html><body>Not Found</body></html>"
    account, region, dep = found
    files = dep["files"]
    clean = unquote(path.split("?", 1)[0]).lstrip("/")
    candidates = [clean] if clean and not clean.endswith("/") else []
    candidates += [f"{clean}index.html" if clean.endswith("/") or not clean else f"{clean}/index.html", f"{clean}.html"]
    name = next((c for c in candidates if c in files), None)
    if name is None:
        return 404, {"Content-Type": "text/html"}, b"<html><body>Not Found</body></html>"
    data = base64.b64decode(files[name])
    headers = {"Content-Type": mimetypes.guess_type(name)[0] or "application/octet-stream", "Content-Length": str(len(data)),
               "ETag": f'"{hashlib.md5(data).hexdigest()}"', "Cache-Control": _CACHE_CONTROL, "Accept-Ranges": "bytes",
               "X-Content-Type-Options": "nosniff", "Strict-Transport-Security": "max-age=47304000"}
    return 200, headers, b"" if method == "HEAD" else data
