# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""Amazon EventBridge Schemas: registries, schemas, schema versions and tags (REST-JSON, signing name `schemas`)."""

import base64
import copy
import json
import re
import time
from urllib.parse import unquote

from ministack.core.responses import AccountRegionScopedDict, get_account_id, get_region

_registries = AccountRegionScopedDict()    # name -> {"Description"?, "Tags", "schemas": {name: schema}}

_AWS_EVENTS = {"RegistryName": "aws.events",
               "Description": "Registry for managing schemas supported by EventBridge. Schemas and associated code bindings "
                              "under this registry are readonly.", "Tags": {}}
_NAME_RE = re.compile(r"^[a-zA-Z0-9_.\-@]+$")
_VERSION_RE = re.compile(r"^([1-9][0-9]*)*$")
_TYPES = ("OpenApi3", "JSONSchemaDraft4")


def reset():
    _registries.clear()


def get_state():
    return {"registries": copy.deepcopy(_registries)}


def load_persisted_state(data):
    if data:
        _registries.update(data.get("registries", {}))


# ---------------------------------------------------------------------------
# Wire helpers
# ---------------------------------------------------------------------------

def _json(status, body=None):
    return status, {"Content-Type": "application/json"}, (b"" if body is None else json.dumps(body).encode())


def _err(error_type, status, code, message, style="pretty"):
    if style == "pretty":
        body = '{\n  "Code" : %s,\n  "Message" : %s\n}' % (json.dumps(code), json.dumps(message))
    elif style == "tags":
        body = '{\n     "Message": %s,\n     "Code": %s\n}' % (json.dumps(message), json.dumps(code))
    else:
        body = json.dumps({"Code": code, "Message": message}, separators=(",", ":")) + "\n"
    return status, {"Content-Type": "application/json", "x-amzn-ErrorType": error_type}, body.encode()


def _malformed(message="Malformed request."):
    return _err("BadRequestException", 400, "MalformedRequest", message)


def _bad_body(message):
    return _err("BadRequestException", 400, "BadRequestBody", message)


def _registry_missing(name, style="pretty"):
    return _err("NotFoundException", 404, "ResourceNotFound", f"Registry with name {name} does not exist.", style)


def _schema_missing(name, style="pretty"):
    return _err("NotFoundException", 404, "ResourceNotFound", f"Schema with name {name} does not exist.", style)


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _registry_arn(name):
    return f"arn:aws:schemas:{get_region()}:{get_account_id()}:registry/{name}"


def _schema_arn(registry, name):
    return f"arn:aws:schemas:{get_region()}:{get_account_id()}:schema/{registry}/{name}"


def _page(items, query, key):
    token = query.get("nextToken")
    start = 0
    if token:
        try:
            start = int(json.loads(base64.urlsafe_b64decode(token.encode()))["o"])
        except Exception:
            return None, _malformed()
    limit = query.get("limit")
    if limit is not None:
        try:
            limit = int(limit)
        except ValueError:
            return None, _malformed()
        if limit < 1:
            return None, _malformed("Parameter Limit value cannot be less than 1")
    size = limit or 100
    out = {key: items[start:start + size]}
    if start + size < len(items):
        out["NextToken"] = base64.urlsafe_b64encode(json.dumps({"o": start + size}).encode()).decode()
    return out, None


# ---------------------------------------------------------------------------
# Registries
# ---------------------------------------------------------------------------

def _registry_name_error(name):
    if len(name) > 64:
        return _malformed("Parameter RegistryName length can not exceed 64 characters")
    if not _NAME_RE.match(name):
        return _malformed("Unsupported operation.")
    if name.startswith("aws."):
        return _err("ForbiddenException", 403, "Forbidden",
                    "You do not have the permission to create/modify an AWS managed registry with name prefixed with 'aws.'.")
    return None


def _registry_view(name, reg):
    out = {}
    if reg.get("Description") is not None:
        out["Description"] = reg["Description"]
    out.update({"RegistryArn": _registry_arn(name), "RegistryName": name, "tags": dict(reg["Tags"])})
    return out


def _create_registry(name, body):
    err = _registry_name_error(name)
    if err:
        return err
    if len(body.get("Description") or "") > 256:
        return _malformed()
    if name in _registries:
        return _err("ConflictException", 409, "ResourceAlreadyExist", f"Registry with name {name} already exists.")
    reg = {"Tags": dict(body.get("tags") or {}), "schemas": {}}
    if body.get("Description") is not None:
        reg["Description"] = body["Description"]
    _registries[name] = reg
    return _json(201, _registry_view(name, reg))


def _describe_registry(name):
    if name == "aws.events":
        out = dict(_AWS_EVENTS)
        out["tags"] = out.pop("Tags")
        return _json(200, out)
    reg = _registries.get(name)
    if not reg:
        return _registry_missing(name)
    return _json(200, _registry_view(name, reg))


def _update_registry(name, body):
    if name.startswith("aws."):
        return _registry_name_error(name)
    if body.get("Description") is None:
        return _bad_body("Invalid request. Please provide at least one field to update.")
    if len(body["Description"]) > 256:
        return _malformed()
    reg = _registries.get(name)
    if not reg:
        return _registry_missing(name)
    reg["Description"] = body["Description"]
    return _json(200, _registry_view(name, reg))


def _delete_registry(name):
    reg = _registries.get(name)
    if not reg:
        return _registry_missing(name, "compact")
    if reg["schemas"]:
        return _err("ConflictException", 409, "Conflict", "The registry you tried to delete is not empty.", "compact")
    _registries.pop(name)
    return _json(204)


def _list_registries(query):
    scope = query.get("scope") or "ALL"
    if scope not in ("LOCAL", "AWS", "ALL"):
        return _bad_body("Invalid Scope in ListRegistries request, valid scopes are LOCAL, AWS and ALL.")
    prefix = query.get("registryNamePrefix") or ""
    items = []
    if scope in ("LOCAL", "ALL"):
        items += [{"RegistryArn": _registry_arn(n), "RegistryName": n, "tags": dict(r["Tags"])}
                  for n, r in sorted(_registries.items()) if n.startswith(prefix)]
    if scope in ("AWS", "ALL") and "aws.events".startswith(prefix):
        items.append({"RegistryName": "aws.events", "tags": {}})
    out, err = _page(items, query, "Registries")
    return err or _json(200, out)


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

def _go_json_error(content, exc):
    pos = exc.pos
    if pos >= len(content):
        return "unexpected end of JSON input"
    ch = content[pos]
    if exc.msg.startswith("Expecting property name"):
        return f"invalid character '{ch}' looking for beginning of object key string at offset {pos + 1}"
    if exc.msg.startswith("Expecting value"):
        return f"invalid character '{ch}' looking for beginning of value at offset {pos + 1}"
    return f"invalid character '{ch}' at offset {pos + 1}"


def _content_error(content, schema_type):
    try:
        doc = json.loads(content)
    except json.JSONDecodeError as e:
        return _malformed(f"Content is not valid JSON: {_go_json_error(content, e)}")
    if schema_type == "OpenApi3":
        missing = [k for k in ("openapi", "info", "paths") if not isinstance(doc, dict) or k not in doc]
        if missing:
            return _malformed("Content is not valid OpenAPI 3.0: missing properties " + ", ".join(f"'{k}'" for k in missing))
    return None


def _type_error(schema_type):
    if schema_type not in _TYPES:
        return _bad_body(f"Invalid schema type: {schema_type}. Schema type must be one of: [OpenApi3 JSONSchemaDraft4].")
    return None


def _schema_view(registry, name, schema, version=None, content=False):
    v = schema["versions"][str(version or schema["latest"])]
    out = {}
    if content:
        out["Content"] = v["Content"]
    if schema.get("Description") is not None:
        out["Description"] = schema["Description"]
    out.update({"LastModified": schema["LastModified"], "SchemaArn": _schema_arn(registry, name), "SchemaName": name,
                "SchemaVersion": str(v["SchemaVersion"]), "tags": dict(schema["Tags"]), "Type": v["Type"],
                "VersionCreatedDate": v["VersionCreatedDate"]})
    return out


def _schema_name_error(name):
    if not _NAME_RE.match(name):
        return _malformed("Parameter SchemaName doesn't match pattern ^[a-zA-Z0-9_\\.\\-\\@]+$")
    return None


def _create_schema(registry, name, body):
    err = _schema_name_error(name)
    if err:
        return err
    reg = _registries.get(registry)
    if not reg:
        return _registry_missing(registry)
    err = _type_error(body.get("Type")) or _content_error(body.get("Content") or "", body.get("Type"))
    if err:
        return err
    if len(body.get("Description") or "") > 256:
        return _malformed()
    if name in reg["schemas"]:
        return _err("ConflictException", 409, "ResourceAlreadyExist", f"Schema with name {name} already exists.")
    now = _now()
    schema = {"Tags": dict(body.get("tags") or {}), "LastModified": now, "latest": 1, "next": 2,
              "versions": {"1": {"SchemaVersion": 1, "Content": body["Content"], "Type": body["Type"], "VersionCreatedDate": now}}}
    if body.get("Description") is not None:
        schema["Description"] = body["Description"]
    reg["schemas"][name] = schema
    return _json(201, _schema_view(registry, name, schema))


def _lookup(registry, name, style="pretty"):
    reg = _registries.get(registry)
    if not reg:
        return None, _registry_missing(registry, style)
    schema = reg["schemas"].get(name)
    if not schema:
        return None, _schema_missing(name, style)
    return schema, None


def _describe_schema(registry, name, query):
    version = query.get("schemaVersion")
    if version is not None and not _VERSION_RE.match(version):
        return _malformed("Parameter SchemaVersion doesn't match pattern ^([1-9][0-9]*)*$")
    schema, err = _lookup(registry, name)
    if err:
        return err
    if version and version not in schema["versions"]:
        return _err("NotFoundException", 404, "ResourceNotFound", f"Schema with name {name} and version {version} does not exist.")
    return _json(200, _schema_view(registry, name, schema, version, content=True))


def _update_schema(registry, name, body):
    schema, err = _lookup(registry, name)
    if err:
        return err
    content, schema_type = body.get("Content"), body.get("Type")
    if content is not None or schema_type is not None:
        if content is None or schema_type is None:
            return _bad_body("Invalid request. Please provide both Content and Type fields to update schema content.")
        err = _type_error(schema_type)
        if err:
            return err
        latest = schema["versions"][str(schema["latest"])]
        if schema_type != latest["Type"]:
            return _bad_body("Updating schema type across different specifications is not allowed.")
        err = _content_error(content, schema_type)
        if err:
            return err
        if content == latest["Content"]:
            return _err("ConflictException", 409, "Conflict", "The request processing has failed. No change since the previous schema version.")
    if body.get("Description") is not None:
        schema["Description"] = body["Description"]
    if content is not None:
        now = _now()
        number = schema["next"]
        schema["versions"][str(number)] = {"SchemaVersion": number, "Content": content, "Type": schema_type, "VersionCreatedDate": now}
        schema["latest"], schema["next"], schema["LastModified"] = number, number + 1, now
    return _json(200, _schema_view(registry, name, schema))


def _delete_schema(registry, name):
    schema, err = _lookup(registry, name, "compact")
    if err:
        return err
    _registries[registry]["schemas"].pop(name)
    return _json(204)


def _delete_schema_version(registry, name, version):
    if not _VERSION_RE.match(version) or not version:
        return _malformed("Parameter SchemaVersion doesn't match pattern ^([1-9][0-9]*)*$")
    schema, err = _lookup(registry, name, "compact")
    if err:
        return err
    if version not in schema["versions"]:
        return _err("NotFoundException", 404, "ResourceNotFound", f"Schema with name {name} and version {version} does not exist.", "compact")
    schema["versions"].pop(version)
    if not schema["versions"]:
        _registries[registry]["schemas"].pop(name)
    elif int(version) == schema["latest"]:
        schema["latest"] = max(int(v) for v in schema["versions"])
    return _json(204)


def _list_schemas(registry, query):
    reg = _registries.get(registry)
    if not reg:
        return _registry_missing(registry)
    prefix = query.get("schemaNamePrefix") or ""
    items = [{"LastModified": s["LastModified"], "SchemaArn": _schema_arn(registry, n), "SchemaName": n,
              "tags": dict(s["Tags"]), "VersionCount": len(s["versions"])}
             for n, s in sorted(reg["schemas"].items()) if n.startswith(prefix)]
    out, err = _page(items, query, "Schemas")
    return err or _json(200, out)


def _list_versions(registry, name, query):
    schema, err = _lookup(registry, name, "compact")
    if err:
        return err
    items = [{"SchemaArn": _schema_arn(registry, name), "SchemaName": name, "SchemaVersion": str(v["SchemaVersion"]), "Type": v["Type"]}
             for v in sorted(schema["versions"].values(), key=lambda v: v["SchemaVersion"], reverse=True)]
    out, err = _page(items, query, "SchemaVersions")
    return err or _json(200, out)


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def _tag_target(arn):
    parts = arn.split(":", 5)
    if len(parts) != 6 or parts[0] != "arn" or parts[2] != "schemas":
        return None, _err("BadRequestException", 400, "BadRequest", "Invalid input resource arn: bad syntax", "tags")
    resource = parts[5].split("/")
    if resource[0] == "registry" and len(resource) == 2:
        reg = _registries.get(resource[1])
        return (reg if reg else None), (None if reg else _err("NotFoundException", 404, "BadRequest", "Resource was not found", "tags"))
    if resource[0] == "schema" and len(resource) == 3:
        reg = _registries.get(resource[1])
        schema = reg["schemas"].get(resource[2]) if reg else None
        return schema, (None if schema else _err("NotFoundException", 404, "BadRequest", "Resource was not found", "tags"))
    return None, _err("BadRequestException", 400, "BadRequest", "Invalid input resource arn", "tags")


def _tags_route(method, arn, body, query_params):
    target, err = _tag_target(arn)
    if err:
        return err
    if method == "GET":
        return _json(200, {"tags": dict(target["Tags"])})
    if method == "POST":
        tags = body.get("tags") or {}
        if not tags:
            return _err("BadRequestException", 400, "BadRequest", "Invalid request input, expected non-empty tags map", "tags")
        if any(k.lower().startswith("aws:") for k in tags):
            return _err("BadRequestException", 400, "BadRequest",
                        "Invalid tag key. Customers cannot set tag keys starting with aws: (case insensitive)", "tags")
        target["Tags"].update(tags)
        return _json(204)
    if method == "DELETE":
        keys = query_params.get("tagKeys") or []
        keys = keys if isinstance(keys, list) else [keys]
        for k in keys:
            target["Tags"].pop(k, None)
        return _json(204)
    return None


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------

async def handle_request(method, path, headers, body_bytes, query_params):
    try:
        body = json.loads(body_bytes) if body_bytes else {}
    except json.JSONDecodeError:
        return _malformed()
    query = {k: (v[0] if isinstance(v, list) and len(v) == 1 else v) for k, v in query_params.items()}
    if path.startswith("/tags/"):
        response = _tags_route(method, unquote(path[len("/tags/"):]), body, query_params)
        if response:
            return response
    if path.rstrip("/") == "/v1/registries" and method == "GET":
        return _list_registries(query)
    m = re.match(r"^/v1/registries/name/([^/]+)(?:/schemas(?:/name/([^/]+)(?:/(versions|version/([^/]+)))?)?)?/?$", path)
    if m:
        registry = unquote(m.group(1))
        schema = unquote(m.group(2)) if m.group(2) else None
        if schema is None and "/schemas" not in path:
            handler = {"POST": lambda: _create_registry(registry, body), "GET": lambda: _describe_registry(registry),
                       "PUT": lambda: _update_registry(registry, body), "DELETE": lambda: _delete_registry(registry)}.get(method)
        elif schema is None:
            handler = (lambda: _list_schemas(registry, query)) if method == "GET" else None
        elif m.group(3) == "versions":
            handler = (lambda: _list_versions(registry, schema, query)) if method == "GET" else None
        elif m.group(4):
            handler = (lambda: _delete_schema_version(registry, schema, unquote(m.group(4)))) if method == "DELETE" else None
        else:
            handler = {"POST": lambda: _create_schema(registry, schema, body), "GET": lambda: _describe_schema(registry, schema, query),
                       "PUT": lambda: _update_schema(registry, schema, body), "DELETE": lambda: _delete_schema(registry, schema)}.get(method)
        if handler:
            return handler()
    return _err("BadRequestException", 400, "MalformedRequest", "Unsupported operation.")
