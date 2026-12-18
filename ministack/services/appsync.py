# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
AWS AppSync Service Emulator.

GraphQL API management service — REST/JSON protocol via /v1/apis/* paths.

Supports:
  GraphQL APIs:  CreateGraphQLApi, GetGraphQLApi, ListGraphQLApis,
                 UpdateGraphQLApi, DeleteGraphQLApi
  API Keys:      CreateApiKey, ListApiKeys, DeleteApiKey
  Data Sources:  CreateDataSource, GetDataSource, ListDataSources, DeleteDataSource
  Resolvers:     CreateResolver, GetResolver, ListResolvers, DeleteResolver
  Types:         CreateType, ListTypes, GetType
  Tags:          TagResource, UntagResource, ListTagsForResource

Wire protocol:
  REST/JSON — path-based routing under /v1/apis.
  Credential scope: appsync
"""

from __future__ import annotations

import asyncio
import base64
import copy
import json
import logging
import os
import re
import threading
import time

from graphql import (
    GraphQLError,
    GraphQLSchema,
    build_schema,
    execute_sync,
    parse,
    validate,
)
from graphql.execution import ExecutionResult
from graphql.language import FieldNode, InlineFragmentNode, VariableNode
from graphql.validation import MaxIntrospectionDepthRule, specified_rules

from ministack.core import node_pool
from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    _request_account_id,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
    new_uuid,
    set_request_region,
    to_output_shape,
)

logger = logging.getLogger("appsync")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")

# ---------------------------------------------------------------------------
# In-memory state
# ---------------------------------------------------------------------------

_apis = AccountRegionScopedDict()            # apiId -> api record
_api_keys = AccountRegionScopedDict()        # apiId -> {keyId -> key record}
_data_sources = AccountRegionScopedDict()    # apiId -> {name -> data source record}
_resolvers = AccountRegionScopedDict()       # apiId -> {typeName -> {fieldName -> resolver record}}
_types = AccountRegionScopedDict()           # apiId -> {typeName -> type record}
_functions = AccountRegionScopedDict()       # apiId -> {functionId -> function record}
_schemas = AccountRegionScopedDict()         # apiId -> {"definition": str, "status": str, "details": str}
_caches = AccountRegionScopedDict()           # apiId -> ApiCache record
# apiId -> {cache key -> (expires_at, value)}. Separate from _caches, which holds
# the ApiCache configuration; this is the cached data itself. Not persisted: a
# restart is a cold cache, as replacing the cache instance would be on AWS.
# Read and written from the worker threads resolver execution runs on, so every
# access takes the lock — the expiry check-then-pop is not atomic without it.
_cache_entries: dict = {}
_cache_entries_lock = threading.Lock()
_tags = AccountScopedDict()            # resource_arn -> {key: value}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now():
    return int(time.time())


def _api_arn(api_id):
    return f"arn:aws:appsync:{get_region()}:{get_account_id()}:apis/{api_id}"


def _api_id_from_local_arn(arn):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None
    if spec.service != "appsync" or spec.account_id != get_account_id() or spec.region != get_region():
        return None

    prefix = "apis/"
    if not spec.resource.startswith(prefix):
        return None
    api_id = spec.resource[len(prefix):]
    return api_id if api_id and "/" not in api_id else None


def _validate_tag_resource_arn(arn):
    api_id = _api_id_from_local_arn(arn)
    api = _apis.get(api_id) if api_id else None
    if not api or api.get("arn") != arn:
        return error_response_json("NotFoundException", f"GraphQL API {api_id or arn} not found", 404)
    return None


def _select_api_owner(account_id, region):
    """Run the rest of an unsigned data request as the API's own account and region."""
    _request_account_id.set(account_id)
    set_request_region(region)


def _select_api_region(api_id):
    """Select the API's account and region for an unsigned GraphQL data request.

    An unsigned request carries no account, and an API key or API ID reaches its API whatever account owns it,
    so every account is searched."""
    if api_id in _apis:
        return True
    matches = [
        (stored_account, region)
        for (stored_account, region, stored_api_id), _api in _apis.all_items()
        if stored_api_id == api_id
    ]
    if len(matches) != 1:
        return False
    _select_api_owner(*matches[0])
    return True


# {apiId}.appsync-api[.{region}].{host}, the endpoint uris.GRAPHQL reports.
_GRAPHQL_HOST_RE = re.compile(r"^([a-z0-9]+)\.appsync-api(?:\.([a-z0-9]+(?:-[a-z0-9]+)+-\d+))?(?:[.:]|$)")


def _api_from_graphql_host(headers, query_params):
    """Return the API named by the request host's first label and select its region, or None."""
    m = _GRAPHQL_HOST_RE.match(str(headers.get("host") or "").lower())
    if not m:
        return None
    api_id, host_region = m.groups()
    if _has_sigv4_credentials(headers, query_params):
        return api_id if api_id in _apis else None
    if host_region is None:
        return api_id if _select_api_region(api_id) else None
    for (stored_account, region, stored_api_id), _api in _apis.all_items():
        if region == host_region and stored_api_id == api_id:
            _select_api_owner(stored_account, region)
            return api_id
    return None


def _graphql_host_names_event_api(headers):
    """Whether the request host's first label is an AppSync Events API of this account."""
    m = _GRAPHQL_HOST_RE.match(str(headers.get("host") or "").lower())
    if not m:
        return False
    from ministack.services import appsync_events
    return appsync_events._discover_api_scope(m.group(1), get_account_id()) is not None


def _has_sigv4_credentials(headers, query_params):
    """Return whether the data request carries an explicit SigV4 region."""
    query_params = query_params or {}
    auth = headers.get("authorization") or headers.get("Authorization") or ""
    if auth.startswith("AWS4-HMAC-SHA256") and "Credential=" in auth:
        return True

    credential = (
        query_params.get("X-Amz-Credential")
        or query_params.get("x-amz-credential")
    )
    if isinstance(credential, (list, tuple)):
        credential = credential[0] if credential else ""
    return bool(credential)


def _json(status, body):
    return json_response(body, status)


# ---------------------------------------------------------------------------
# GraphQL APIs
# ---------------------------------------------------------------------------

def _create_graphql_api(body):
    api_id = new_uuid().replace("-", "")[:26]
    name = body.get("name", "")
    auth_type = body.get("authenticationType", "API_KEY")
    additional_auth = body.get("additionalAuthenticationProviders", [])
    log_config = body.get("logConfig")
    user_pool_config = body.get("userPoolConfig")
    openid_config = body.get("openIDConnectConfig")
    xray = body.get("xrayEnabled", False)
    tags = body.get("tags", {})
    lambda_auth = body.get("lambdaAuthorizerConfig")

    arn = _api_arn(api_id)
    now = _now()

    record = {
        "apiId": api_id,
        "name": name,
        "authenticationType": auth_type,
        "arn": arn,
        "uris": {
            "GRAPHQL": f"https://{api_id}.appsync-api.{get_region()}.amazonaws.com/graphql",
            "REALTIME": f"wss://{api_id}.appsync-realtime-api.{get_region()}.amazonaws.com/graphql",
        },
        "additionalAuthenticationProviders": additional_auth,
        "xrayEnabled": xray,
        # Fields with server-side defaults. Omitting them makes a Terraform plan
        # see api_type and visibility as newly set, and both force replacement —
        # so every plan wanted to recreate the API and all of its children.
        "apiType": body.get("apiType", "GRAPHQL"),
        "visibility": body.get("visibility", "GLOBAL"),
        "introspectionConfig": body.get("introspectionConfig", "ENABLED"),
        "queryDepthLimit": body.get("queryDepthLimit", 0),
        "resolverCountLimit": body.get("resolverCountLimit", 0),
        "wafWebAclArn": body.get("wafWebAclArn"),
        "createdAt": now,
        "lastUpdatedAt": now,
    }
    if log_config:
        record["logConfig"] = log_config
    if user_pool_config:
        record["userPoolConfig"] = user_pool_config
    if openid_config:
        record["openIDConnectConfig"] = openid_config
    if lambda_auth:
        record["lambdaAuthorizerConfig"] = lambda_auth
    for member in ("ownerContact", "mergedApiExecutionRoleArn", "enhancedMetricsConfig"):
        if body.get(member):
            record[member] = body[member]

    _apis[api_id] = record
    _api_keys[api_id] = {}
    _data_sources[api_id] = {}
    _resolvers[api_id] = {}
    _types[api_id] = {}

    if tags:
        _tags[arn] = tags

    return _json(200, {"graphqlApi": _api_with_tags(record)})


def _api_with_tags(api):
    """AWS returns tags on the GraphqlApi itself, which is where the Terraform
    provider reads them. Merged in on read rather than copied onto the record so
    TagResource and UntagResource stay reflected without a second write."""
    return _drop_none(to_output_shape("appsync", "GraphqlApi", {**api, "tags": dict(_tags.get(api.get("arn", ""), {}))}))


def _drop_none(value):
    """AWS omits unset members; it never sends null."""
    if isinstance(value, dict):
        return {k: _drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_drop_none(v) for v in value]
    return value


def _out(shape, record):
    return _drop_none(to_output_shape("appsync", shape, record))


def _get_graphql_api(api_id):
    api = _apis.get(api_id)
    if not api:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    return _json(200, {"graphqlApi": _api_with_tags(api)})


def _list_graphql_apis(query_params):
    apis = [_api_with_tags(a) for a in _apis.values()]
    return _json(200, {"graphqlApis": apis})


def _update_graphql_api(api_id, body):
    api = _apis.get(api_id)
    if not api:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    if "name" in body:
        api["name"] = body["name"]
    if "authenticationType" in body:
        api["authenticationType"] = body["authenticationType"]
    if "additionalAuthenticationProviders" in body:
        api["additionalAuthenticationProviders"] = body["additionalAuthenticationProviders"]
    if "logConfig" in body:
        api["logConfig"] = body["logConfig"]
    if "userPoolConfig" in body:
        api["userPoolConfig"] = body["userPoolConfig"]
    if "openIDConnectConfig" in body:
        api["openIDConnectConfig"] = body["openIDConnectConfig"]
    if "xrayEnabled" in body:
        api["xrayEnabled"] = body["xrayEnabled"]
    if "lambdaAuthorizerConfig" in body:
        api["lambdaAuthorizerConfig"] = body["lambdaAuthorizerConfig"]
    for member in ("introspectionConfig", "queryDepthLimit", "resolverCountLimit"):
        if member in body:
            api[member] = body[member]
    for member in ("ownerContact", "mergedApiExecutionRoleArn", "enhancedMetricsConfig"):
        if member in body:
            if body[member]:
                api[member] = body[member]
            else:
                api.pop(member, None)

    api["lastUpdatedAt"] = _now()
    return _json(200, {"graphqlApi": _api_with_tags(api)})


def _delete_graphql_api(api_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    arn = _apis[api_id]["arn"]
    del _apis[api_id]
    _api_keys.pop(api_id, None)
    _data_sources.pop(api_id, None)
    _resolvers.pop(api_id, None)
    _types.pop(api_id, None)
    _functions.pop(api_id, None)
    _schemas.pop(api_id, None)
    _caches.pop(api_id, None)
    forget_schema(api_id)
    with _cache_entries_lock:
        _cache_entries.pop(api_id, None)
    _tags.pop(arn, None)

    return _json(200, {})


# ---------------------------------------------------------------------------
# API Keys
# ---------------------------------------------------------------------------

def _create_api_key(api_id, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    key_id = "da2-" + new_uuid()[:26]
    now = _now()
    expires = body.get("expires", now + 604800)  # default 7 days
    description = body.get("description", "")

    record = {
        "id": key_id,
        "description": description,
        "expires": expires,
        "createdAt": now,
        "lastUpdatedAt": now,
        "deletes": expires + 5184000,  # 60 days after expiry
    }

    _api_keys.setdefault(api_id, {})[key_id] = record
    return _json(200, {"apiKey": _out("ApiKey", record)})


def _list_api_keys(api_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    keys = list(_api_keys.get(api_id, {}).values())
    return _json(200, {"apiKeys": [_out("ApiKey", k) for k in keys]})


def _delete_api_key(api_id, key_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    keys = _api_keys.get(api_id, {})
    if key_id not in keys:
        return error_response_json("NotFoundException", f"API key {key_id} not found", 404)

    del keys[key_id]
    return _json(200, {})


# ---------------------------------------------------------------------------
# Data Sources
# ---------------------------------------------------------------------------

def _create_data_source(api_id, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    name = body.get("name", "")
    ds_type = body.get("type", "NONE")

    arn = f"{_apis[api_id]['arn']}/datasources/{name}"

    record = {
        "dataSourceArn": arn,
        "name": name,
        "type": ds_type,
        "createdAt": _now(),
        "lastUpdatedAt": _now(),
    }
    # Members the caller left out are absent from the data source.
    for member in ("description", "serviceRoleArn", "metricsConfig"):
        if body.get(member):
            record[member] = body[member]

    if ds_type == "AMAZON_DYNAMODB":
        record["dynamodbConfig"] = {"useCallerCredentials": False, "versioned": False,
                                    **body.get("dynamodbConfig", {})}
    elif ds_type == "AWS_LAMBDA":
        record["lambdaConfig"] = body.get("lambdaConfig", {})
    elif ds_type == "AMAZON_ELASTICSEARCH":
        record["elasticsearchConfig"] = body.get("elasticsearchConfig", {})
    elif ds_type == "AMAZON_OPENSEARCH_SERVICE":
        record["openSearchServiceConfig"] = body.get("openSearchServiceConfig", {})
    elif ds_type == "HTTP":
        record["httpConfig"] = body.get("httpConfig", {})
    elif ds_type == "RELATIONAL_DATABASE":
        record["relationalDatabaseConfig"] = body.get("relationalDatabaseConfig", {})
    elif ds_type == "AMAZON_EVENTBRIDGE":
        record["eventBridgeConfig"] = body.get("eventBridgeConfig", {})

    _data_sources.setdefault(api_id, {})[name] = record
    return _json(200, {"dataSource": _out("DataSource", record)})


def _get_data_source(api_id, name):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    ds = _data_sources.get(api_id, {}).get(name)
    if not ds:
        return error_response_json("NotFoundException", f"Data source {name} not found", 404)

    return _json(200, {"dataSource": _out("DataSource", ds)})


def _list_data_sources(api_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    sources = list(_data_sources.get(api_id, {}).values())
    return _json(200, {"dataSources": [_out("DataSource", d) for d in sources]})


def _delete_data_source(api_id, name):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    sources = _data_sources.get(api_id, {})
    if name not in sources:
        return error_response_json("NotFoundException", f"Data source {name} not found", 404)

    del sources[name]
    return _json(200, {})


# ---------------------------------------------------------------------------
# Resolvers
# ---------------------------------------------------------------------------

def _create_resolver(api_id, type_name, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    field_name = body.get("fieldName", "")
    data_source_name = body.get("dataSourceName")
    request_template = body.get("requestMappingTemplate", "")
    response_template = body.get("responseMappingTemplate", "")
    kind = body.get("kind", "UNIT")
    pipeline_config = body.get("pipelineConfig")
    caching_config = body.get("cachingConfig")
    runtime = body.get("runtime")
    code = body.get("code")

    arn = f"{_apis[api_id]['arn']}/types/{type_name}/resolvers/{field_name}"

    record = {
        "typeName": type_name,
        "fieldName": field_name,
        "dataSourceName": data_source_name,
        "resolverArn": arn,
        "kind": kind,
        "maxBatchSize": body.get("maxBatchSize", 0),
        "createdAt": _now(),
        "lastUpdatedAt": _now(),
    }
    if request_template:
        record["requestMappingTemplate"] = request_template
    if response_template:
        record["responseMappingTemplate"] = response_template
    if pipeline_config:
        record["pipelineConfig"] = pipeline_config
    if caching_config:
        record["cachingConfig"] = caching_config
    if runtime:
        record["runtime"] = runtime
    if code:
        record["code"] = code
    for optional in ("syncConfig", "metricsConfig"):
        if body.get(optional) is not None:
            record[optional] = body[optional]

    _resolvers.setdefault(api_id, {}).setdefault(type_name, {})[field_name] = record
    return _json(200, {"resolver": _out("Resolver", record)})


def _get_resolver(api_id, type_name, field_name):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    resolver = _resolvers.get(api_id, {}).get(type_name, {}).get(field_name)
    if not resolver:
        return error_response_json("NotFoundException",
                                   f"Resolver {type_name}.{field_name} not found", 404)

    return _json(200, {"resolver": _out("Resolver", resolver)})


def _list_resolvers(api_id, type_name):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    resolvers = list(_resolvers.get(api_id, {}).get(type_name, {}).values())
    return _json(200, {"resolvers": [_out("Resolver", r) for r in resolvers]})


def _delete_resolver(api_id, type_name, field_name):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    type_resolvers = _resolvers.get(api_id, {}).get(type_name, {})
    if field_name not in type_resolvers:
        return error_response_json("NotFoundException",
                                   f"Resolver {type_name}.{field_name} not found", 404)

    del type_resolvers[field_name]
    return _json(200, {})


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------

def _create_type(api_id, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    definition = body.get("definition", "")
    fmt = body.get("format", "SDL")

    # Extract type name from SDL definition (e.g. "type Query { ... }" -> "Query")
    name_match = re.search(r"(?:type|input|enum|interface|union|scalar)\s+(\w+)", definition)
    type_name = name_match.group(1) if name_match else "Unknown"

    arn = f"{_apis[api_id]['arn']}/types/{type_name}"

    record = {
        "name": type_name,
        "description": body.get("description", ""),
        "arn": arn,
        "definition": definition,
        "format": fmt,
        "createdAt": _now(),
        "lastUpdatedAt": _now(),
    }

    _types.setdefault(api_id, {})[type_name] = record
    return _json(200, {"type": _out("Type", record)})


def _get_type(api_id, type_name, query_params):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    t = _types.get(api_id, {}).get(type_name)
    if not t:
        return error_response_json("NotFoundException", f"Type {type_name} not found", 404)

    return _json(200, {"type": _out("Type", t)})


def _list_types(api_id, query_params):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    types = list(_types.get(api_id, {}).values())
    return _json(200, {"types": [_out("Type", t) for t in types]})


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

def _start_schema_creation(api_id, body):
    """StartSchemaCreation.

    AWS accepts the SDL, validates and compiles it asynchronously, and the caller
    polls GetSchemaCreationStatus until SUCCESS or FAILED. The definition arrives
    base64-encoded because it is a blob member.

    The SDL is stored verbatim rather than parsed: nothing here consumes a type
    graph — resolvers are addressed by type and field name, and _execute_graphql
    resolves fields against the registered resolvers — so parsing would add a
    dependency and a new failure mode without changing any behaviour. Compilation
    is therefore synchronous and always succeeds, and the status is reported the
    way a completed creation reports it.
    """
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    definition = body.get("definition", "")
    if not definition:
        return error_response_json("BadRequestException", "definition is required", 400)

    if isinstance(definition, str):
        try:
            definition = base64.b64decode(definition).decode("utf-8")
        except Exception:
            # Already-plain SDL: accept it rather than refusing a readable schema.
            pass
    elif isinstance(definition, (bytes, bytearray)):
        definition = definition.decode("utf-8", "replace")

    forget_schema(api_id)
    _schemas[api_id] = {
        "definition": definition,
        "status": "SUCCESS",
        "details": "Schema creation successful.",
    }
    logger.info("AppSync: schema created for %s (%d bytes)", api_id, len(definition))
    return _json(200, {"status": "PROCESSING"})


def _get_schema_creation_status(api_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    schema = _schemas.get(api_id)
    if not schema:
        return _json(200, {"status": "NOT_APPLICABLE", "details": ""})
    return _json(200, {"status": schema["status"], "details": schema["details"]})


def _get_introspection_schema(api_id, query_params):
    """GetIntrospectionSchema — the response body is the schema blob itself.

    `format` is a required parameter with two values: SDL serves the stored
    definition verbatim, JSON serves the introspection query result built from
    it — the document `aws appsync get-introspection-schema --format JSON`
    hands to codegen tooling.
    """
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    schema = _schemas.get(api_id)
    if not schema:
        return error_response_json("GraphQLSchemaException", "No schema found for this API", 404)

    fmt = query_params.get("format")
    fmt = (fmt[0] if isinstance(fmt, list) else fmt or "").upper()
    if not fmt:
        return error_response_json("BadRequestException", "format is required", 400)
    if fmt not in ("SDL", "JSON"):
        return error_response_json("BadRequestException", f"Unsupported format: {fmt}", 400)

    if fmt == "JSON":
        from graphql.utilities import introspection_from_schema

        try:
            built = build_api_schema(api_id, schema["definition"])
        except SchemaUnavailable as exc:
            return error_response_json("GraphQLSchemaException", str(exc), 400)
        document = introspection_from_schema(built)
        return 200, {"Content-Type": "application/json"}, json.dumps(document).encode("utf-8")

    return 200, {"Content-Type": "application/octet-stream"}, schema["definition"].encode("utf-8")


def _is_ok(response):
    """True when a handler tuple carries a 2xx status."""
    return isinstance(response, tuple) and 200 <= response[0] < 300


def _update_data_source(api_id, name, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    if name not in _data_sources.get(api_id, {}):
        return error_response_json("NotFoundException", f"Data source {name} not found", 404)
    created_at = _data_sources[api_id][name].get("createdAt")
    body = dict(body)
    body["name"] = name
    response = _create_data_source(api_id, body)
    if not _is_ok(response):
        return response
    # AWS keeps the original creation time across an update, so restore it on the
    # stored record and answer with that rather than the freshly stamped one.
    record = _data_sources[api_id][name]
    if created_at:
        record["createdAt"] = created_at
    return _json(200, {"dataSource": _out("DataSource", record)})


def _update_resolver(api_id, type_name, field_name, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    if field_name not in _resolvers.get(api_id, {}).get(type_name, {}):
        return error_response_json(
            "NotFoundException", f"Resolver {type_name}.{field_name} not found", 404)
    created_at = _resolvers[api_id][type_name][field_name].get("createdAt")
    body = dict(body)
    body["fieldName"] = field_name
    response = _create_resolver(api_id, type_name, body)
    if not _is_ok(response):
        return response
    record = _resolvers[api_id][type_name][field_name]
    if created_at:
        record["createdAt"] = created_at
    return _json(200, {"resolver": _out("Resolver", record)})


def _update_type(api_id, type_name, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    if type_name not in _types.get(api_id, {}):
        return error_response_json("NotFoundException", f"Type {type_name} not found", 404)
    if not body.get("format"):
        return error_response_json("BadRequestException", "format is required", 400)
    body = dict(body)
    body.setdefault("name", type_name)
    return _create_type(api_id, body)


def _update_api_key(api_id, key_id, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    key = _api_keys.get(api_id, {}).get(key_id)
    if not key:
        return error_response_json("NotFoundException", f"API key {key_id} not found", 404)
    if body.get("description") is not None:
        key["description"] = body["description"]
    if body.get("expires") is not None:
        key["expires"] = int(body["expires"])
    return _json(200, {"apiKey": _out("ApiKey", key)})


def _put_environment_variables(api_id, body):
    """PutGraphqlApiEnvironmentVariables — replaces the whole map, as AWS does."""
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    env = body.get("environmentVariables")
    if env is None:
        return error_response_json("BadRequestException", "environmentVariables is required", 400)
    if not isinstance(env, dict):
        return error_response_json("BadRequestException", "environmentVariables must be a map", 400)
    _apis[api_id]["environmentVariables"] = env
    return _json(200, {"environmentVariables": env})


def _get_environment_variables(api_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    return _json(200, {"environmentVariables": _apis[api_id].get("environmentVariables", {})})


# ---------------------------------------------------------------------------
# Pipeline functions
# ---------------------------------------------------------------------------

def _function_record(api_id, function_id, body):
    arn = f"{_apis[api_id]['arn']}/functions/{function_id}"
    record = {
        "functionId": function_id,
        "functionArn": arn,
        "name": body.get("name", ""),
        "description": body.get("description", ""),
        "dataSourceName": body.get("dataSourceName", ""),
        "requestMappingTemplate": body.get("requestMappingTemplate", ""),
        "responseMappingTemplate": body.get("responseMappingTemplate", ""),
        "functionVersion": body.get("functionVersion", "2018-05-29"),
    }
    for optional in ("syncConfig", "maxBatchSize", "runtime", "code"):
        if body.get(optional) is not None:
            record[optional] = body[optional]
    return record


def _create_function(api_id, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)

    name = body.get("name")
    if not name:
        return error_response_json("BadRequestException", "name is required", 400)
    if not body.get("dataSourceName"):
        return error_response_json("BadRequestException", "dataSourceName is required", 400)

    function_id = new_uuid().replace("-", "")[:26]
    record = _function_record(api_id, function_id, body)
    _functions.setdefault(api_id, {})[function_id] = record
    return _json(200, {"functionConfiguration": _out("FunctionConfiguration", record)})


def _get_function(api_id, function_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    record = _functions.get(api_id, {}).get(function_id)
    if not record:
        return error_response_json("NotFoundException", f"Function {function_id} not found", 404)
    return _json(200, {"functionConfiguration": _out("FunctionConfiguration", record)})


def _list_functions(api_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    return _json(200, {"functions": [_out("FunctionConfiguration", f) for f in _functions.get(api_id, {}).values()]})


def _update_function(api_id, function_id, body):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    if function_id not in _functions.get(api_id, {}):
        return error_response_json("NotFoundException", f"Function {function_id} not found", 404)
    if not body.get("name"):
        return error_response_json("BadRequestException", "name is required", 400)
    if not body.get("dataSourceName"):
        return error_response_json("BadRequestException", "dataSourceName is required", 400)
    record = _function_record(api_id, function_id, body)
    _functions[api_id][function_id] = record
    return _json(200, {"functionConfiguration": _out("FunctionConfiguration", record)})


def _delete_function(api_id, function_id):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    if _functions.get(api_id, {}).pop(function_id, None) is None:
        return error_response_json("NotFoundException", f"Function {function_id} not found", 404)
    return _json(200, {})


def _tag_resource(body):
    arn = body.get("resourceArn", "")
    tags = body.get("tags", {})
    validation_error = _validate_tag_resource_arn(arn)
    if validation_error:
        return validation_error
    _tags.setdefault(arn, {}).update(tags)
    return _json(200, {})


def _untag_resource(arn, query_params):
    validation_error = _validate_tag_resource_arn(arn)
    if validation_error:
        return validation_error
    tag_keys = query_params.get("tagKeys", [])
    if isinstance(tag_keys, str):
        tag_keys = [tag_keys]
    existing = _tags.get(arn, {})
    for k in tag_keys:
        existing.pop(k, None)
    return _json(200, {})


def _list_tags_for_resource(arn):
    validation_error = _validate_tag_resource_arn(arn)
    if validation_error:
        return validation_error
    tags = _tags.get(arn, {})
    return _json(200, {"tags": tags})


# Enum values from the AppSync API reference (CreateApiCache).
_API_CACHING_BEHAVIORS = ("FULL_REQUEST_CACHING", "PER_RESOLVER_CACHING",
                          "OPERATION_LEVEL_CACHING")
_API_CACHE_TYPES = ("T2_SMALL", "T2_MEDIUM", "R4_LARGE", "R4_XLARGE", "R4_2XLARGE",
                    "R4_4XLARGE", "R4_8XLARGE", "SMALL", "MEDIUM", "LARGE", "XLARGE",
                    "LARGE_2X", "LARGE_4X", "LARGE_8X", "LARGE_12X")
_CACHE_HEALTH_METRICS = ("ENABLED", "DISABLED")


def _validate_cache_request(data):
    """ttl, apiCachingBehavior and type are required on create AND update, ttl
    within 1-3600, enums closed — AWS refuses rather than defaulting. Returns an
    error response, or None when the request is valid."""
    for member in ("ttl", "apiCachingBehavior", "type"):
        if data.get(member) is None:
            return error_response_json("BadRequestException", f"{member} is required", 400)
    try:
        ttl = int(data["ttl"])
    except (TypeError, ValueError):
        return error_response_json("BadRequestException", "ttl must be a number", 400)
    if not 1 <= ttl <= 3600:
        return error_response_json(
            "BadRequestException", "ttl must be between 1 and 3600 seconds", 400)
    if data["apiCachingBehavior"] not in _API_CACHING_BEHAVIORS:
        return error_response_json(
            "BadRequestException",
            f"Unknown apiCachingBehavior: {data['apiCachingBehavior']}", 400)
    if data["type"] not in _API_CACHE_TYPES:
        return error_response_json(
            "BadRequestException", f"Unknown cache type: {data['type']}", 400)
    if data.get("healthMetricsConfig") is not None \
            and data["healthMetricsConfig"] not in _CACHE_HEALTH_METRICS:
        return error_response_json(
            "BadRequestException",
            f"Unknown healthMetricsConfig: {data['healthMetricsConfig']}", 400)
    return None


def _cache_record(data, existing=None):
    """Build an ApiCache from a validated create or update request.

    atRestEncryptionEnabled and transitEncryptionEnabled are set at create time
    and cannot be changed afterwards, so an update carries them forward from the
    existing cache rather than defaulting them back to false.
    """
    base = existing or {}
    return {
        "ttl": int(data["ttl"]),
        "apiCachingBehavior": data["apiCachingBehavior"],
        "type": data["type"],
        "transitEncryptionEnabled": bool(
            base.get("transitEncryptionEnabled",
                     data.get("transitEncryptionEnabled", False))
        ),
        "atRestEncryptionEnabled": bool(
            base.get("atRestEncryptionEnabled",
                     data.get("atRestEncryptionEnabled", False))
        ),
        "healthMetricsConfig": data.get(
            "healthMetricsConfig", base.get("healthMetricsConfig", "DISABLED")),
        "status": "AVAILABLE",
    }


def _create_api_cache(api_id, data):
    if api_id not in _apis:
        return error_response_json("NotFoundException", f"GraphQL API {api_id} not found", 404)
    if _caches.get(api_id) is not None:
        return error_response_json(
            "BadRequestException", f"Cache already exists for API {api_id}", 400)
    invalid = _validate_cache_request(data)
    if invalid:
        return invalid
    record = _cache_record(data)
    _caches[api_id] = record
    return _json(200, {"apiCache": record})


def _get_api_cache(api_id):
    cache = _caches.get(api_id)
    if cache is None:
        return error_response_json(
            "NotFoundException", f"Cache not found for API {api_id}", 404)
    return _json(200, {"apiCache": cache})


def _update_api_cache(api_id, data):
    existing = _caches.get(api_id)
    if existing is None:
        return error_response_json(
            "NotFoundException", f"Cache not found for API {api_id}", 404)
    invalid = _validate_cache_request(data)
    if invalid:
        return invalid
    record = _cache_record(data, existing)
    _caches[api_id] = record
    return _json(200, {"apiCache": record})


def _delete_api_cache(api_id):
    if _caches.get(api_id) is None:
        return error_response_json(
            "NotFoundException", f"Cache not found for API {api_id}", 404)
    _caches.pop(api_id, None)
    with _cache_entries_lock:
        _cache_entries.pop(api_id, None)
    return _json(200, {})


def _flush_api_cache(api_id):
    if _caches.get(api_id) is None:
        return error_response_json(
            "NotFoundException", f"Cache not found for API {api_id}", 404)
    with _cache_entries_lock:
        _cache_entries.pop(api_id, None)
    return _json(200, {})


def _evaluate_code(body):
    """EvaluateCode — run a handler against a supplied context, without deploying.

    This is how AWS lets a resolver be tested before it exists on an API, and it
    is the operation a CI conformance check calls. Errors come back in the
    response rather than as a fault, because a resolver raising is a normal
    outcome of an evaluation.
    """
    runtime = body.get("runtime") or {}
    if runtime.get("name") != "APPSYNC_JS":
        return error_response_json(
            "BadRequestException",
            f"Unsupported runtime {runtime.get('name')!r}; only APPSYNC_JS is evaluated",
            400)
    code = body.get("code")
    if not code:
        return error_response_json("BadRequestException", "code is required", 400)

    raw_ctx = body.get("context")
    try:
        ctx = json.loads(raw_ctx) if isinstance(raw_ctx, str) else (raw_ctx or {})
    except (TypeError, ValueError):
        return error_response_json("BadRequestException", "context must be JSON", 400)
    if not isinstance(ctx, dict):
        return error_response_json("BadRequestException", "context must be an object", 400)
    # AppSync's ctx exposes arguments under both names.
    ctx.setdefault("arguments", ctx.get("args") or {})
    ctx.setdefault("args", ctx.get("arguments") or {})
    ctx.setdefault("stash", {})

    fn = body.get("function") or "request"
    try:
        status, value, appended, _stash, _skip = evaluate(code, fn, ctx)
    except AppSyncJsError as exc:
        return _json(200, {"error": {"message": str(exc),
                                     "codeErrors": []},
                           "logs": []})
    except AppSyncJsTimeout as exc:
        # A stuck evaluation is a result of the code under test, not a fault of
        # the service — report it in the response's error detail.
        return _json(200, {"error": {"message": str(exc), "codeErrors": []},
                           "logs": []})
    except RuntimeError as exc:
        return error_response_json("InternalFailureException", str(exc), 500)

    if status == "missing":
        return _json(200, {"error": {
            "message": f"code does not export {fn}()", "codeErrors": []}, "logs": []})
    return _json(200, {
        "evaluationResult": json.dumps(value),
        "logs": [f"appendError: {a.get('message')}" for a in appended],
    })


# ---------------------------------------------------------------------------
# Request router
# ---------------------------------------------------------------------------

# Path patterns for routing
_PATH_RE = re.compile(r"^/v1/apis(?:/([^/]+))?(?:/([^/]+))?(?:/([^/]+))?(?:/([^/]+))?(?:/([^/]+))?")
# /v1/apis                          -> groups: (None, None, None, None, None)
# /v1/apis/{apiId}                  -> groups: (apiId, None, None, None, None)
# /v1/apis/{apiId}/apikeys          -> groups: (apiId, "apikeys", None, None, None)
# /v1/apis/{apiId}/apikeys/{id}     -> groups: (apiId, "apikeys", id, None, None)
# /v1/apis/{apiId}/datasources      -> groups: (apiId, "datasources", None, None, None)
# /v1/apis/{apiId}/datasources/{n}  -> groups: (apiId, "datasources", name, None, None)
# /v1/apis/{apiId}/types            -> groups: (apiId, "types", None, None, None)
# /v1/apis/{apiId}/types/{t}/resolvers          -> (apiId, "types", t, "resolvers", None)
# /v1/apis/{apiId}/types/{t}/resolvers/{field}  -> (apiId, "types", t, "resolvers", field)


async def handle_request(method, path, headers, body, query_params):
    """Main entry point — route AppSync REST requests."""

    # AppSync Events Event APIs live under /v2/apis and share the
    # "appsync" credential scope with GraphQL, so delegate here instead of
    # teaching the central router to differentiate by credential scope.
    if path.startswith("/v2/apis") or path.startswith("/v2/tags"):
        from ministack.services import appsync_events
        return await appsync_events.handle_request(method, path, headers, body, query_params)

    # Tags endpoint: /v1/tags/{resourceArn}
    if path.startswith("/v1/tags/"):
        from urllib.parse import unquote
        arn = unquote(path[len("/v1/tags/"):])
        if method == "POST":
            data = json.loads(body) if body else {}
            data["resourceArn"] = arn
            return _tag_resource(data)
        elif method == "DELETE":
            return _untag_resource(arn, query_params)
        else:  # GET
            return _list_tags_for_resource(arn)

    if path == "/v1/dataplane-evaluatecode" and method == "POST":
        # Evaluation blocks on the Node worker; keep it off the event loop for
        # the same reason resolver execution runs on a thread.
        return await asyncio.to_thread(_evaluate_code, json.loads(body) if body else {})

    # GraphQL data plane: POST /graphql or POST /v1/apis/{apiId}/graphql
    if path == "/graphql" and method == "POST":
        api_id = _api_from_graphql_host(headers, query_params)
        if not api_id and _graphql_host_names_event_api(headers):
            return _graphql_error(404, "ResourceNotFoundException", "Unable to find the Api.")
        if not api_id:
            api_id = _resolve_api_by_key(
                headers.get("x-api-key", ""),
                allow_cross_region=not _has_sigv4_credentials(headers, query_params),
            )
        if not api_id:
            return _unauthorized_response()
        authorize = _iam_field_authorizer(api_id, headers, query_params)
        if isinstance(authorize, tuple):
            return authorize
        data = _graphql_request(body)
        if data is None:
            return _malformed_graphql_request("Invalid JSON payload in GraphQLAuth POST request.")
        # Resolver execution blocks — an HTTP or Lambda data source may call
        # back into ministack, and a nested request cannot be served while
        # the event loop waits on it. Run it on a worker thread.
        return await asyncio.to_thread(_execute_graphql, api_id, data, headers, authorize)

    if path.startswith("/v1/apis/") and path.endswith("/graphql") and method == "POST":
        parts = path.split("/")
        if len(parts) >= 5:
            api_id = parts[3]
            if not _has_sigv4_credentials(headers, query_params):
                _select_api_region(api_id)
            authorize = _iam_field_authorizer(api_id, headers, query_params)
            if isinstance(authorize, tuple):
                return authorize
            data = _graphql_request(body)
            if data is None:
                return _malformed_graphql_request("Invalid JSON payload in GraphQLAuth POST request.")
            # Resolver execution blocks — an HTTP or Lambda data source may call
            # back into ministack, and a nested request cannot be served while
            # the event loop waits on it. Run it on a worker thread.
            return await asyncio.to_thread(_execute_graphql, api_id, data, headers, authorize)

    m = _PATH_RE.match(path)
    if not m:
        return error_response_json("NotFoundException", f"Unknown path: {path}", 404)

    api_id, sub1, sub2, sub3, sub4 = m.groups()

    data = {}
    if body:
        try:
            data = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            data = {}

    # POST /v1/apis — CreateGraphQLApi
    if api_id is None and sub1 is None:
        if method == "POST":
            return _create_graphql_api(data)
        elif method == "GET":
            return _list_graphql_apis(query_params)

    # /v1/apis/{apiId}
    if api_id and sub1 is None:
        if method == "GET":
            return _get_graphql_api(api_id)
        elif method == "POST":
            return _update_graphql_api(api_id, data)
        elif method == "DELETE":
            return _delete_graphql_api(api_id)

    # /v1/apis/{apiId}/apikeys
    # ApiCaches: /v1/apis/{apiId}/ApiCaches[/update], and the separate
    # /FlushCache path. UpdateApiCache is a POST to .../ApiCaches/update, not a
    # PUT on the collection, so it has to be matched before the bare form.
    if sub1 == "ApiCaches":
        if sub2 == "update" and method == "POST":
            return _update_api_cache(api_id, data)
        if sub2 is None:
            if method == "POST":
                return _create_api_cache(api_id, data)
            if method == "GET":
                return _get_api_cache(api_id)
            if method == "DELETE":
                return _delete_api_cache(api_id)

    if sub1 == "FlushCache" and method == "DELETE":
        return _flush_api_cache(api_id)

    if sub1 == "apikeys":
        # Real SDKs route AppSync API key operations through the v1 path even
        # for Event APIs. If the id is not a GraphQL API but is an Event API,
        # hand the request to the Events service.
        if api_id and api_id not in _apis:
            from ministack.services import appsync_events
            if api_id in appsync_events._apis:
                if sub2 is None:
                    if method == "POST":
                        return appsync_events._create_api_key(api_id, body or b"{}")
                    elif method == "GET":
                        return appsync_events._list_api_keys(api_id, query_params)
                elif method == "DELETE":
                    return appsync_events._delete_api_key(api_id, sub2)
        if sub2 is None:
            if method == "POST":
                return _create_api_key(api_id, data)
            elif method == "GET":
                return _list_api_keys(api_id)
        else:
            # /v1/apis/{apiId}/apikeys/{keyId}
            if method == "POST":
                return _update_api_key(api_id, sub2, data)
            elif method == "DELETE":
                return _delete_api_key(api_id, sub2)

    # /v1/apis/{apiId}/environmentVariables
    if sub1 == "environmentVariables" and sub2 is None:
        if method == "PUT":
            return _put_environment_variables(api_id, data)
        elif method == "GET":
            return _get_environment_variables(api_id)

    # /v1/apis/{apiId}/schemacreation
    if sub1 == "schemacreation" and sub2 is None:
        if method == "POST":
            return _start_schema_creation(api_id, data)
        elif method == "GET":
            return _get_schema_creation_status(api_id)

    # /v1/apis/{apiId}/schema
    if sub1 == "schema" and sub2 is None and method == "GET":
        return _get_introspection_schema(api_id, query_params)

    # /v1/apis/{apiId}/functions
    if sub1 == "functions":
        if sub2 is None:
            if method == "POST":
                return _create_function(api_id, data)
            elif method == "GET":
                return _list_functions(api_id)
        else:
            # /v1/apis/{apiId}/functions/{functionId}
            if method == "GET":
                return _get_function(api_id, sub2)
            elif method == "POST":
                return _update_function(api_id, sub2, data)
            elif method == "DELETE":
                return _delete_function(api_id, sub2)

    # /v1/apis/{apiId}/datasources
    if sub1 == "datasources":
        if sub2 is None:
            if method == "POST":
                return _create_data_source(api_id, data)
            elif method == "GET":
                return _list_data_sources(api_id)
        else:
            # /v1/apis/{apiId}/datasources/{name}
            if method == "GET":
                return _get_data_source(api_id, sub2)
            elif method == "POST":
                return _update_data_source(api_id, sub2, data)
            elif method == "DELETE":
                return _delete_data_source(api_id, sub2)

    # /v1/apis/{apiId}/types
    if sub1 == "types":
        if sub2 is None:
            if method == "POST":
                return _create_type(api_id, data)
            elif method == "GET":
                return _list_types(api_id, query_params)
        elif sub3 == "resolvers":
            # /v1/apis/{apiId}/types/{typeName}/resolvers
            type_name = sub2
            if sub4 is None:
                if method == "POST":
                    return _create_resolver(api_id, type_name, data)
                elif method == "GET":
                    return _list_resolvers(api_id, type_name)
            else:
                # /v1/apis/{apiId}/types/{typeName}/resolvers/{fieldName}
                field_name = sub4
                if method == "GET":
                    return _get_resolver(api_id, type_name, field_name)
                elif method == "POST":
                    return _update_resolver(api_id, type_name, field_name, data)
                elif method == "DELETE":
                    return _delete_resolver(api_id, type_name, field_name)
        else:
            # /v1/apis/{apiId}/types/{typeName}
            if sub3 is None and method == "GET":
                return _get_type(api_id, sub2, query_params)
            if sub3 is None and method == "POST":
                return _update_type(api_id, sub2, data)

    return error_response_json("BadRequestException", f"Unsupported route: {method} {path}")


# ---------------------------------------------------------------------------
# State management
# ---------------------------------------------------------------------------

def reset():
    """Clear all in-memory state."""
    _apis.clear()
    _api_keys.clear()
    _data_sources.clear()
    _resolvers.clear()
    _types.clear()
    _functions.clear()
    _schemas.clear()
    _caches.clear()
    with _cache_entries_lock:
        _cache_entries.clear()
    # Drop the JS workers so their compiled-module cache does not outlive a
    # reset, and the built-schema cache with them.
    reset_js_workers()
    forget_schema()
    _tags.clear()


def get_state():
    """Return a deep copy of all state for persistence."""
    return copy.deepcopy({
        "apis": _apis,
        "api_keys": _api_keys,
        "data_sources": _data_sources,
        "resolvers": _resolvers,
        "types": _types,
        "functions": _functions,
        "schemas": _schemas,
        "caches": _caches,
        "tags": _tags,
    })


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    """Restore state from persisted data."""
    reset()
    _apis.update(data.get("apis", {}))
    api_regions = {
        (account_id, api_id): region
        for (account_id, region, api_id), _api in _apis.all_items()
    }
    for store, key in (
        (_api_keys, "api_keys"),
        (_data_sources, "data_sources"),
        (_resolvers, "resolvers"),
        (_types, "types"),
        (_functions, "functions"),
        (_schemas, "schemas"),
        (_caches, "caches"),
    ):
        _restore_api_child_store(store, data.get(key, {}), api_regions)
    _tags.update(data.get("tags", {}))


def _restore_api_child_store(store, restored, api_regions):
    """Adopt legacy API children into their parent GraphQL API's region."""
    if isinstance(restored, AccountRegionScopedDict):
        store.update(restored)
        return

    if isinstance(restored, AccountScopedDict):
        items = restored._data.items()
    else:
        account_id = get_account_id()
        items = (((account_id, api_id), value) for api_id, value in restored.items())

    for (account_id, api_id), value in items:
        region = api_regions.get(
            (account_id, api_id),
            store._region_for_legacy_value(api_id, value),
        )
        store.set_scoped(account_id, region, api_id, value)


# ---------------------------------------------------------------------------
# GraphQL Data Plane — parse and execute queries against DynamoDB
# ---------------------------------------------------------------------------

import re as _re

# Simple GraphQL parser — handles queries/mutations that Amplify generates
# An operation may be anonymous and still declare variables, in which case the
# parenthesis follows the keyword with no space — `mutation($x: T!) { ... }`.
# That is what every SDK and generated client sends, so the whitespace after the
# keyword has to be optional; requiring it made the pattern miss, and the bare
# field fallback then read the whole document as one field named "mutation".
_GQL_OP_RE = _re.compile(
    r'\b(?:query|mutation|subscription)\b\s*(\w+)?\s*(?:\(([^)]*)\))?\s*\{(.*)\}',
    _re.DOTALL,
)
_GQL_FIELD_RE = _re.compile(r'(\w+)\s*(?:\(([^)]*)\))?\s*(?:\{([^}]*)\})?')


def _resolve_api_by_key(api_key_value, allow_cross_region=True):
    """Find the API ID that owns this API key."""
    for api_id, keys in _api_keys.items():
        for kid, key in keys.items():
            if kid == api_key_value or key.get("id") == api_key_value:
                return api_id

    if not allow_cross_region:
        # Signed requests may use the sole API in their credential region,
        # but must not discover an API stored in another region.
        if len(_apis) == 1:
            return next(iter(_apis))
        return None

    for (stored_account, region, api_id), keys in _api_keys.all_items():
        for kid, key in keys.items():
            if kid == api_key_value or key.get("id") == api_key_value:
                _select_api_owner(stored_account, region)
                return api_id

    # Fallback: if only one API exists in this account, use its region.
    account_id = get_account_id()
    matches = [
        (region, api_id)
        for (stored_account, region, api_id), _api in _apis.all_items()
        if stored_account == account_id
    ]
    if len(matches) == 1:
        region, api_id = matches[0]
        set_request_region(region)
        return api_id
    return None


class _AuthorizerRejected(Exception):
    """Sentinel raised when the Lambda authorizer denies a request.

    AWS docs are explicit: an authorizer returning `isAuthorized:false`, an
    authorizer Lambda that's unreachable, or an authorizer that raises must all
    surface to the client as `UnauthorizedException` (HTTP 401). Callers catch
    this and emit the standard AppSync error envelope.
    """


def _invoke_lambda_authorizer(
    api_id, authorizer_config, request_headers,
    *,
    query: str = "",
    variables: dict | None = None,
    operation_name: str | None = None,
):
    """Invoke the Lambda authorizer.

    Returns the identity dict (`{}` when authorized with no `resolverContext`,
    or `{"resolverContext": {...}}` when present). Raises ``_AuthorizerRejected``
    for any failure mode AWS treats as unauthorized: missing authorizer Lambda,
    invocation error, malformed response, or ``isAuthorized:false``.

    AWS stores the authorizer Lambda under ``lambdaAuthorizerConfig.authorizerUri``
    (which ``_create_graphql_api`` persists verbatim). ministack's AppSync Events
    authorizer reads the same key.
    """
    func_arn = authorizer_config.get("authorizerUri") or authorizer_config.get("authorizer_uri")
    if not func_arn:
        # Misconfigured API (lambdaAuthorizerConfig present but no Uri). Treat
        # as authorized — this is a config error surface, not a per-request
        # rejection signal.
        return {}

    import ministack.services.lambda_svc as _lambda_svc

    func, func_config, func_name = _lambda_svc._get_func_record_for_ref(func_arn)
    if not func or not func_config:
        logger.warning("Lambda authorizer %s not found in ministack", func_arn)
        raise _AuthorizerRejected("authorizer Lambda not found")

    # AWS-verified authorizer event shape — apiId / accountId / requestId /
    # queryString / operationName / variables / requestHeaders all present per
    # the AppSync Developer Guide AWS_LAMBDA authorization section.
    authorizer_event = {
        "authorizationToken": request_headers.get("authorization", ""),
        "requestContext": {
            "apiId": api_id,
            "accountId": get_account_id(),
            "requestId": new_uuid(),
            "queryString": query,
            "operationName": operation_name or "unknown",
            "variables": variables or {},
        },
        "requestHeaders": request_headers,
    }

    try:
        exec_record = _lambda_svc._execution_record_for_config(func, func_config)
        result = _lambda_svc._execute_function_with_config_scope(exec_record, authorizer_event)
    except Exception as e:
        logger.warning("Lambda authorizer invocation failed: %s", e)
        raise _AuthorizerRejected("authorizer invocation failed") from e

    if not isinstance(result, dict) or result.get("error"):
        logger.warning("Lambda authorizer execution error")
        raise _AuthorizerRejected("authorizer execution error")

    body = result.get("body")
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except Exception:
            raise _AuthorizerRejected("authorizer returned non-JSON body")
    if not isinstance(body, dict):
        raise _AuthorizerRejected("authorizer returned non-dict body")

    if not body.get("isAuthorized", False):
        logger.warning("Lambda authorizer rejected request")
        raise _AuthorizerRejected("isAuthorized=false")

    resolver_context = body.get("resolverContext")
    if resolver_context:
        return {"resolverContext": resolver_context}
    return {}


def _graphql_error(status, error_type, message):
    """A GraphQL endpoint refusal: an `errors` envelope plus the `x-amzn-ErrorType` header."""
    status, headers, body = _json(status, {"errors": [{"errorType": error_type, "message": message}]})
    return status, {**headers, "x-amzn-errortype": error_type}, body


def _graphql_request(body):
    """The decoded GraphQL request body, or None when it is not a JSON object."""
    if not body:
        return {}
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _malformed_graphql_request(message):
    return _graphql_error(400, "MalformedHttpRequestException", message)


def _unauthorized_response(message="You are not authorized to make this call."):
    """AppSync's wire-shape for an authorizer rejection: HTTP 401 with a
    GraphQL `errors` envelope carrying `UnauthorizedException`."""
    return _graphql_error(401, "UnauthorizedException", message)


def _auth_modes(api):
    """Every authentication type the API accepts."""
    modes = {api.get("authenticationType") or "API_KEY"}
    for extra in api.get("additionalAuthenticationProviders") or []:
        t = extra.get("authenticationType") if isinstance(extra, dict) else extra
        if t:
            modes.add(t)
    return modes


def _request_is_authenticated(api_id, api, request_headers):
    """Whether the request satisfies any of the API's configured providers.

    AppSync accepts a request if any one provider accepts it. Credentials are
    not verified here — ministack issued these tokens and does not check
    signatures — but a request carrying nothing at all matches no provider, and
    that is the case worth refusing: it is the one that makes an authorization
    test pass no matter what the resolvers do.
    """
    headers = {str(k).lower(): v for k, v in (request_headers or {}).items()}
    modes = _auth_modes(api)
    auth = str(headers.get("authorization") or "")

    if "API_KEY" in modes:
        supplied = headers.get("x-api-key")
        if supplied and supplied in (_api_keys.get(api_id) or {}):
            return True
    if {"AMAZON_COGNITO_USER_POOLS", "OPENID_CONNECT"} & modes:
        # A bearer token, as distinct from a SigV4 credential.
        if auth and not auth.startswith("AWS4-HMAC-SHA256"):
            return True
    if "AWS_IAM" in modes and auth.startswith("AWS4-HMAC-SHA256"):
        from ministack.app import AUTH
        if not AUTH:
            return True
        from ministack.core.iam_evaluator import caller_verified
        from ministack.core.router import extract_access_key_id
        # Under AUTH a SigV4 header counts only once its signature checks out.
        if caller_verified(extract_access_key_id(headers, {}), get_account_id()):
            return True
    if "AWS_LAMBDA" in modes and api.get("lambdaAuthorizerConfig"):
        # The authorizer runs below and may still reject.
        return True
    return False


def _iam_field_authorizer(api_id, headers, query_params):
    """Under AUTH, authenticate a SigV4 request to an API that accepts AWS_IAM: its per-field check or a refusal."""
    from ministack.app import AUTH

    api = _apis.get(api_id)
    if not AUTH or not api or "AWS_IAM" not in _auth_modes(api) or not _has_sigv4_credentials(headers, query_params):
        return None
    from ministack.core.iam_evaluator import AuthError, authenticate, enforce, resolve_principal
    from ministack.core.router import extract_access_key_id

    access_key, account_id, region = extract_access_key_id(headers, query_params), get_account_id(), get_region()
    caller = authenticate(access_key, account_id)
    if not isinstance(caller, AuthError):
        caller = resolve_principal(access_key, account_id, caller)
    if isinstance(caller, AuthError):
        status, error_type = (400, "BadRequestException") if caller.code == "SignatureDoesNotMatch" else (
            403, caller.code)
        return _graphql_error(status, error_type, caller.message)
    arn = _api_arn(api_id)

    def authorize(type_name, field_name):
        return enforce(access_key, "appsync:GraphQL", "appsync", region,
                       resource_arn=f"{arn}/types/{type_name}/fields/{field_name}") is None

    return authorize


def _unauthorized_field(type_name, field_name):
    """The error of a top-level field the IAM caller may not access."""
    return _AppSyncResolverError(f"Not Authorized to access {field_name} on type {type_name}", "Unauthorized")


def _execute_with_schema(api_id, sdl, query, variables, operation_name, request_headers, authorize=None):
    """Execute against the API's schema with the real GraphQL algorithm."""

    api = _apis.get(api_id, {})
    identity = None
    if api.get("userPoolConfig"):
        identity = _cognito_identity(api, request_headers)
    if api.get("lambdaAuthorizerConfig"):
        try:
            identity = _invoke_lambda_authorizer(
                api_id, api["lambdaAuthorizerConfig"], request_headers,
                query=query, variables=variables, operation_name=operation_name)
        except _AuthorizerRejected:
            return _unauthorized_response()

    appended = []
    checked = []  # whether the IAM caller may access each top-level field it asked for

    def field_resolver(source, info, **args):
        """Called for every field graphql-core resolves."""
        type_name = info.parent_type.name
        field_name = info.field_name
        if authorize is not None and info.path.prev is None:
            checked.append(authorize(type_name, field_name))
            if not checked[-1]:
                raise _unauthorized_field(type_name, field_name)

        resolver = (_resolvers.get(api_id) or {}).get(type_name, {}).get(field_name)
        if resolver is None:
            # No resolver on this field: read it off the parent, which is how
            # AppSync resolves a plain attribute of a returned object.
            if isinstance(source, dict):
                return source.get(field_name)
            return getattr(source, field_name, None)

        return _resolve_field(
            api_id, resolver, args, [], variables,
            field_name=field_name,
            identity=identity,
            request_headers=request_headers,
            source=source if isinstance(source, dict) else {},
            appended_errors=appended,
            type_name=type_name,
        )

    try:
        data, errors = execute(
            api_id, sdl, query, variables, operation_name, field_resolver, None,
            query_depth_limit=int(api.get("queryDepthLimit") or 0))
    except SchemaUnavailable as exc:
        return _json(200, {"data": None, "errors": [{"message": str(exc)}]})
    except QuerySyntaxError:
        return _malformed_graphql_request("Unable to parse GraphQL query.")
    # An IAM caller allowed none of the top-level fields it asked for is refused as a whole;
    # a request for nothing but __typename needs that field of the root type.
    if authorize is not None and data is not None and not checked:
        checked.append(authorize("Mutation" if query.lstrip().startswith("mutation") else "Query", "__typename"))
    if authorize is not None and checked and not any(checked):
        return _unauthorized_response("Permission denied")

    # util.appendError is non-fatal and rides alongside the data.
    for a in appended:
        errors.append({"message": a.get("message"), "errorType": a.get("errorType")})

    body = {"data": data}
    if errors:
        body["errors"] = errors
    return _json(200, body)


def _execute_graphql(api_id, data, request_headers=None, authorize=None):
    """Execute a GraphQL query/mutation against the configured resolvers."""
    query = data.get("query", "")
    variables = data.get("variables", {})
    operation_name = data.get("operationName")

    if data.get("query") is None:
        return _malformed_graphql_request("Invalid request, `query` can't be null.")
    if not isinstance(query, str) or (variables is not None and not isinstance(variables, dict)):
        return _malformed_graphql_request("Invalid JSON payload in GraphQLAuth POST request.")
    variables = variables or {}
    if not query.strip():
        return _malformed_graphql_request("Invalid request, `query` can't be empty.")

    if api_id not in _apis:
        return _graphql_error(404, "ResourceNotFoundException", "Unable to find the Api.")

    # Applied before either execution path, so it does not depend on whether
    # the API has a schema. AWS refuses a request that satisfies none of the
    # API's configured auth providers; matching that is what makes an
    # authorization test against ministack meaningful.
    if not _request_is_authenticated(
            api_id, _apis.get(api_id, {}), request_headers or {}):
        return _unauthorized_response()

    # A schema means the real engine: parse, validate, execute. The regex path
    # below is kept only for an API that has no schema yet, where there is
    # nothing to validate against.
    sdl = (_schemas.get(api_id) or {}).get("definition")
    if sdl:
        return _execute_with_schema(
            api_id, sdl, query, variables, operation_name, request_headers or {}, authorize)

    # Parse the top-level operation
    # Strip __typename fields — Amplify adds these everywhere
    query_clean = _re.sub(r'__typename\s*', '', query)

    m = _GQL_OP_RE.search(query_clean)
    if not m:
        # Try bare field query: { getUser(id: "1") { name } }
        inner = query_clean.strip().strip("{}")
        fields = _parse_fields(inner, variables)
    else:
        op_name, op_args, body = m.groups()
        fields = _parse_fields(body, variables)

    # Determine operation type
    is_mutation = query_clean.strip().startswith("mutation")

    # Determine identity from the Lambda authorizer (AWS_LAMBDA auth mode).
    # AWS contract: a rejected authorizer must surface as UnauthorizedException
    # (HTTP 401), not as a HTTP 200 with identity=null.
    identity = None
    api = _apis.get(api_id, {})
    # A Cognito-authenticated API populates identity from the caller's token.
    # Resolvers read identity.sub to decide what the caller may see, so leaving
    # it null makes every permission check fail against an API that works on AWS.
    if api.get("userPoolConfig"):
        identity = _cognito_identity(api, request_headers or {})
    if api.get("lambdaAuthorizerConfig"):
        try:
            identity = _invoke_lambda_authorizer(
                api_id, api["lambdaAuthorizerConfig"], request_headers or {},
                query=query,
                variables=variables,
                operation_name=operation_name,
            )
        except _AuthorizerRejected:
            return _unauthorized_response()

    results = {}
    errors = []
    allowed = []
    for field_name, args, sub_fields in fields:
        if authorize is not None:
            root_type = "Mutation" if is_mutation else "Query"
            if not authorize(root_type, field_name):
                e = _unauthorized_field(root_type, field_name)
                errors.append({"message": str(e), "errorType": e.error_type, "path": [field_name]})
                results[field_name] = None
                continue
            allowed.append(field_name)
        resolver = _find_resolver(api_id, "Mutation" if is_mutation else "Query", field_name)
        if resolver:
            # A mutation is never served from cache, and never populates it.
            cache_hit = None if is_mutation else _cache_key_for(
                api_id, resolver, field_name, args, identity, {})
            if cache_hit:
                cached = _cache_get(api_id, cache_hit[0])
                if cached is not None:
                    results[field_name] = cached
                    continue
            try:
                appended = []
                result = _resolve_field(
                    api_id, resolver, args, sub_fields, variables,
                    field_name=field_name,
                    identity=identity,
                    request_headers=request_headers or {},
                    source={},
                    appended_errors=appended,
                )
                # Resolve the fields of whatever this field returned — the
                # resolvers attached to its own type, with it as ctx.source.
                field_types = _schema_field_types(api_id)
                child_type = field_types.get(
                    f"{'Mutation' if is_mutation else 'Query'}.{field_name}")
                if child_type and sub_fields:
                    result = _resolve_selection(
                        api_id, child_type, result, sub_fields, variables,
                        identity, request_headers or {}, errors)
                results[field_name] = result
                # util.appendError is non-fatal: the field still resolves and
                # the errors ride alongside the data, as AppSync does.
                for a in appended:
                    errors.append({"message": a.get("message"),
                                   "errorType": a.get("errorType"),
                                   "path": [field_name]})
                # Only a successful result is cached; caching an error would
                # make a transient failure stick for the whole ttl.
                if cache_hit and result is not None:
                    _cache_put(api_id, cache_hit[0], cache_hit[1], result)
            except _AppSyncResolverError as e:
                # util.error and the executor's own refusals carry an errorType,
                # which clients switch on.
                errors.append({"message": str(e), "errorType": e.error_type,
                               "path": [field_name],
                               **({"data": e.data} if e.data is not None else {})})
                results[field_name] = None
            except Exception as e:
                errors.append({"message": str(e), "path": [field_name]})
                results[field_name] = None
        else:
            # No resolver — return mock empty result
            results[field_name] = None

    # A request for nothing but __typename needs that field of the root type.
    if authorize is not None and not allowed and (
            fields or not authorize("Mutation" if is_mutation else "Query", "__typename")):
        return _unauthorized_response("Permission denied")
    response = {"data": results}
    if errors:
        response["errors"] = errors
    return _json(200, response)


def _parse_fields(body, variables):
    """Parse GraphQL field selections into (name, args_dict, sub_fields) tuples."""
    fields = []
    for m in _GQL_FIELD_RE.finditer(body.strip()):
        name = m.group(1)
        args_str = m.group(2) or ""
        sub = m.group(3) or ""
        args = _parse_args(args_str, variables)
        sub_fields = [s.strip() for s in sub.split() if s.strip() and s.strip() != "__typename"]
        fields.append((name, args, sub_fields))
    return fields


def _parse_args(args_str, variables):
    """Parse GraphQL arguments like (id: "1") or (id: $id) into a dict."""
    args = {}
    if not args_str.strip():
        return args
    # Match key: value pairs
    for pair in _re.finditer(r'(\w+)\s*:\s*("(?:[^"\\]|\\.)*"|\$\w+|\d+(?:\.\d+)?|true|false|null|\{[^}]*\}|\[[^\]]*\])', args_str):
        key = pair.group(1)
        val = pair.group(2)
        if val.startswith("$"):
            val = variables.get(val[1:], val)
        elif val.startswith('"') and val.endswith('"'):
            val = val[1:-1]
        elif val == "true":
            val = True
        elif val == "false":
            val = False
        elif val == "null":
            val = None
        elif val.startswith("{") and val.endswith("}"):
            val = _parse_args(val[1:-1], variables)
        elif val.startswith("[") and val.endswith("]"):
            val = val  # Keep as string for now
        elif val.replace(".", "").isdigit():
            val = float(val) if "." in val else int(val)
        args[key] = val
    return args


def _cache_key_for(api_id, resolver, field_name, args, identity, source):
    """Build a cache key for this field call, or None when it must not be cached.

    Mirrors AppSync: under PER_RESOLVER_CACHING only a resolver carrying a
    cachingConfig ttl is cached; under FULL_REQUEST_CACHING every resolver is,
    using the cache's own ttl. A caching key that cannot be resolved disables
    caching for the call rather than collapsing to a shared entry — two callers
    sharing an entry they should not is worse than not caching.
    """
    cache_cfg = _caches.get(api_id)
    if not cache_cfg:
        return None
    behavior = cache_cfg.get("apiCachingBehavior", "FULL_REQUEST_CACHING")
    resolver_cfg = (resolver or {}).get("cachingConfig") or {}

    if behavior == "PER_RESOLVER_CACHING":
        ttl = resolver_cfg.get("ttl")
        if not ttl:
            return None
    else:
        ttl = cache_cfg.get("ttl")
        if not ttl:
            return None

    ctx = {"arguments": args or {}, "args": args or {},
           "identity": identity or {}, "source": source or {}}
    parts = []
    for expr in resolver_cfg.get("cachingKeys") or []:
        path = expr.split(".")
        if path and path[0].lstrip("$") in ("context", "ctx"):
            path = path[1:]
        cur = ctx
        for seg in path:
            if not isinstance(cur, dict) or seg not in cur:
                return None
            cur = cur[seg]
        parts.append(f"{expr}={json.dumps(cur, sort_keys=True, default=str)}")
    return f"{field_name}|" + "&".join(parts), int(ttl)


def _cache_get(api_id, key):
    with _cache_entries_lock:
        entry = _cache_entries.get(api_id, {}).get(key)
        if not entry:
            return None
        expires_at, value = entry
        if expires_at <= time.time():
            _cache_entries.get(api_id, {}).pop(key, None)
            return None
        return copy.deepcopy(value)


def _cache_put(api_id, key, ttl, value):
    with _cache_entries_lock:
        _cache_entries.setdefault(api_id, {})[key] = (time.time() + ttl, copy.deepcopy(value))


def _find_resolver(api_id, type_name, field_name):
    """Find a resolver for Query.fieldName or Mutation.fieldName."""
    resolvers = _resolvers.get(api_id, {})
    # Try exact match
    if type_name in resolvers and field_name in resolvers[type_name]:
        return resolvers[type_name][field_name]
    # Try generic match (some setups use "Query" or "Mutation" type)
    for tn in resolvers:
        if field_name in resolvers[tn]:
            return resolvers[tn][field_name]
    return None


# ---------------------------------------------------------------------------
# Resolver execution
#
# Two registries rather than an elif chain, so a new runtime or data source type
# is a new entry rather than a new branch in the middle of the executor.
# ---------------------------------------------------------------------------


def _ds_none(api_id, data_source, request_obj, ctx):
    """A NONE data source echoes the request's payload — this is how AppSync
    supports resolvers that compute their whole answer locally."""
    if isinstance(request_obj, dict):
        return request_obj.get("payload")
    return None


def _ds_http(api_id, data_source, request_obj, ctx):
    """An HTTP data source performs the request the resolver described.

    AppSync puts {statusCode, headers, body} into ctx.result, with body as a
    string — a resolver parses it itself, so it must not be decoded here.
    """
    import urllib.error
    import urllib.request

    cfg = data_source.get("httpConfig", {})
    endpoint = (cfg.get("endpoint") or "").rstrip("/")
    req = request_obj if isinstance(request_obj, dict) else {}
    params = req.get("params") or {}
    url = f"{endpoint}{req.get('resourcePath', '/')}"
    body = params.get("body")
    if isinstance(body, str):
        body = body.encode()

    http_req = urllib.request.Request(
        url, data=body, method=req.get("method", "POST"),
        headers={k: str(v) for k, v in (params.get("headers") or {}).items()})
    try:
        with urllib.request.urlopen(http_req, timeout=15) as resp:
            return {"statusCode": resp.status,
                    "headers": dict(resp.headers.items()),
                    "body": resp.read().decode("utf-8", errors="replace")}
    except urllib.error.HTTPError as exc:
        # A non-2xx is a result the resolver inspects, not a failure — AppSync
        # hands the status back rather than raising.
        return {"statusCode": exc.code, "headers": dict(exc.headers.items()),
                "body": exc.read().decode("utf-8", errors="replace")}
    except Exception as exc:
        raise _AppSyncResolverError(f"HTTP data source request failed: {exc}",
                                    "HttpDataSourceError") from exc


def _ds_dynamodb(api_id, data_source, request_obj, ctx):
    """Run the operation the resolver asked for.

    The non-JS path infers an operation from the field name because it has no
    request object to read; here the resolver said what it wanted, so honour it.
    Runs in the data source's declared region, as the non-JS path does — the
    table lives where dynamodbConfig.awsRegion says, not where the request came
    in.
    """
    cfg = data_source.get("dynamodbConfig", {})
    request_region = get_region()
    data_source_region = cfg.get("awsRegion") or request_region
    set_request_region(data_source_region)
    try:
        return _ds_dynamodb_in_region(api_id, data_source, request_obj, ctx)
    finally:
        set_request_region(request_region)


def _ds_dynamodb_in_region(api_id, data_source, request_obj, ctx):
    import ministack.services.dynamodb as _ddb

    cfg = data_source.get("dynamodbConfig", {})
    table_name = cfg.get("tableName", "")
    table = _ddb._tables.get(table_name) if table_name else None
    if table is None:
        return None

    req = request_obj if isinstance(request_obj, dict) else {}
    op = req.get("operation", "GetItem")
    # AppSync's DynamoDB helpers emit AttributeValue-shaped keys and values.
    key = _ddb_plain(req.get("key") or {})
    if op == "GetItem":
        return _ddb_get_item(table, table_name, key, None)
    if op in ("PutItem", "UpdateItem"):
        item = {**key, **_ddb_plain(req.get("attributeValues") or {})}
        return (_ddb_put_item if op == "PutItem" else _ddb_update_item)(
            table, table_name, item)
    if op == "DeleteItem":
        return _ddb_delete_item(table, table_name, key)
    if op in ("Scan", "Query"):
        return _ddb_scan(table, table_name, key, None)
    raise _AppSyncResolverError(
        f"DynamoDB operation {op} is not supported yet", "NotImplemented")


def _ddb_plain(value):
    """Unwrap AttributeValue shapes ({"S": "x"}) into plain JSON.

    A resolver may hand back either form — the @aws-appsync/utils dynamodb
    helpers produce the wrapped one, hand-written request objects usually do
    not — so accept both.
    """
    if isinstance(value, dict):
        if len(value) == 1:
            (tag, inner), = value.items()
            if tag in ("S", "BOOL", "B"):
                return inner
            if tag == "N":
                return _ddb_number(inner)
            if tag == "NULL":
                return None
            if tag == "M":
                return {k: _ddb_plain(v) for k, v in inner.items()}
            if tag == "L":
                return [_ddb_plain(v) for v in inner]
            if tag in ("SS", "BS"):
                return list(inner or [])
            if tag == "NS":
                return [_ddb_number(v) for v in (inner or [])]
        return {k: _ddb_plain(v) for k, v in value.items()}
    return value


def _ddb_number(inner):
    """DynamoDB's N is a string; floats and negatives are numbers too."""
    text = str(inner)
    try:
        return int(text)
    except (TypeError, ValueError):
        try:
            return float(text)
        except (TypeError, ValueError):
            return inner


def _ds_lambda(api_id, data_source, request_obj, ctx):
    """Invoke the Lambda with what the resolver's request() returned.

    A JS resolver returning {operation: "Invoke", payload} sends that payload as
    the event, verbatim — AppSync does not wrap it. Wrapping it in the standard
    resolver event means a function expecting its own shape receives something
    else entirely, and the failure surfaces back in the resolver rather than
    where it was caused.

    Without an explicit payload there is nothing the resolver has shaped, so the
    standard resolver event is the right thing to send, which is what a data
    source with no JS code has always received.
    """
    req = request_obj if isinstance(request_obj, dict) else {}
    if isinstance(req, dict) and "payload" in req:
        return _invoke_lambda_with_event(data_source, req["payload"])
    return _resolve_lambda(
        api_id=api_id,
        resolver={"fieldName": (ctx.get("info") or {}).get("fieldName", "")},
        data_source=data_source,
        args=(ctx.get("args") or {}),
        field_name=(ctx.get("info") or {}).get("fieldName", ""),
        identity=ctx.get("identity"),
        request_headers=(ctx.get("request") or {}).get("headers") or {},
        source=ctx.get("source") or {},
        variables=(ctx.get("info") or {}).get("variables") or {},
    )


def _invoke_lambda_with_event(data_source, event):
    """Invoke a data source's Lambda with an exact event, and unwrap its body."""
    config = data_source.get("lambdaConfig", {})
    func_arn = config.get("lambdaFunctionArn", "")
    if not func_arn:
        raise _AppSyncResolverError(
            "Lambda data source has no lambdaFunctionArn", "InvalidDataSource")

    import ministack.services.lambda_svc as _lambda_svc
    func, func_config, func_name = _lambda_svc._get_func_record_for_ref(func_arn)
    if not func or not func_config:
        raise _AppSyncResolverError(
            f"Lambda function {func_arn} not found", "FunctionNotFound")

    try:
        exec_record = _lambda_svc._execution_record_for_config(func, func_config)
        result = _lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as exc:
        raise _AppSyncResolverError(
            f"Lambda invocation error: {exc}", "LambdaExecutionError") from exc

    if not isinstance(result, dict) or result.get("error"):
        body = result.get("body") if isinstance(result, dict) else None
        msg = body.get("errorMessage") if isinstance(body, dict) else "Lambda execution error"
        raise _AppSyncResolverError(msg or "Lambda execution error", "LambdaExecutionError")

    body = result.get("body")
    if isinstance(body, (str, bytes)):
        try:
            return json.loads(body)
        except (json.JSONDecodeError, ValueError):
            return body
    return body


# type -> handler. RELATIONAL_DATABASE and AMAZON_OPENSEARCH_SERVICE are
# accepted by the control plane and have no handler yet; a resolver over one
# refuses clearly rather than silently answering a mock.
_DATA_SOURCE_HANDLERS = {
    "NONE": _ds_none,
    "HTTP": _ds_http,
    "AMAZON_DYNAMODB": _ds_dynamodb,
    "AWS_LAMBDA": _ds_lambda,
}


class _AppSyncResolverError(Exception):
    def __init__(self, message, error_type="UnknownError", data=None, error_info=None):
        super().__init__(message)
        self.error_type = error_type
        self.data = data
        self.error_info = error_info


_SDL_TYPE_RE = _re.compile(r"\btype\s+(\w+)\s*(?:implements[^{]*)?\{([^}]*)\}", _re.S)
_SDL_FIELD_RE = _re.compile(r"^\s*(\w+)\s*(?:\([^)]*\))?\s*:\s*([\[\]\w!]+)", _re.M)


def _schema_field_types(api_id):
    """Map "Type.field" -> the field's type name, parsed from the API's SDL.

    Nested resolution needs to know what type a field returns so it can look up
    the resolvers attached to that type. Parsed from the stored schema rather
    than inferred, and cached per API — the alternative is a GraphQL parser,
    which is a dependency for something this small.
    """
    schema = _schemas.get(api_id) or {}
    sdl = schema.get("definition") or ""
    if not sdl:
        return {}
    cached = schema.get("_field_types")
    if cached is not None and schema.get("_field_types_for") == len(sdl):
        return cached

    out = {}
    for type_name, body in _SDL_TYPE_RE.findall(sdl):
        for field, ftype in _SDL_FIELD_RE.findall(body):
            out[f"{type_name}.{field}"] = ftype.strip("[]!")
    schema["_field_types"] = out
    schema["_field_types_for"] = len(sdl)
    return out


def _resolve_selection(api_id, type_name, value, sub_fields, variables,
                       identity, request_headers, errors, depth=0):
    """Run the resolvers attached to a resolved value's own type.

    AppSync resolves a field, then resolves the fields of whatever that field
    returned, passing the parent as ctx.source. Without this only the top-level
    Query/Mutation fields ever run.
    """
    if depth > 10 or not sub_fields or not isinstance(value, dict):
        return value
    field_types = _schema_field_types(api_id)
    type_resolvers = (_resolvers.get(api_id) or {}).get(type_name) or {}
    if not type_resolvers:
        return value

    for sub in sub_fields:
        name = sub if isinstance(sub, str) else sub.get("name")
        nested = None if isinstance(sub, str) else sub.get("sub_fields")
        resolver = type_resolvers.get(name)
        if not resolver:
            continue
        try:
            child = _resolve_field(
                api_id, resolver, {}, nested or [], variables,
                field_name=name, identity=identity,
                request_headers=request_headers, source=value,
                appended_errors=errors, type_name=type_name)
        except _AppSyncResolverError as exc:
            errors.append({"message": str(exc), "errorType": exc.error_type,
                           "path": [name]})
            child = None
        child_type = field_types.get(f"{type_name}.{name}")
        if child_type and nested:
            child = _resolve_selection(
                api_id, child_type, child, nested, variables, identity,
                request_headers, errors, depth + 1)
        value[name] = child
    return value


def _cognito_identity(api, request_headers):
    """Build ctx.identity from a Cognito token on the request.

    The token's claims are read, not verified — ministack has no auth by design
    and its own Cognito issues these tokens. What matters for a resolver is that
    sub, username, groups and the claim set are present and consistent with the
    pool that issued them.
    """
    auth = request_headers.get("authorization") or request_headers.get("Authorization") or ""
    token = auth[7:] if auth[:7].lower() == "bearer " else auth
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        padded = parts[1] + "=" * (-len(parts[1]) % 4)
        claims = json.loads(base64.urlsafe_b64decode(padded))
    except Exception:
        return None
    if not isinstance(claims, dict) or not claims.get("sub"):
        return None
    return {
        "sub": claims.get("sub"),
        "username": claims.get("cognito:username") or claims.get("username") or claims.get("sub"),
        "claims": claims,
        "sourceIp": ["127.0.0.1"],
        "defaultAuthStrategy": (api.get("userPoolConfig") or {}).get("defaultAction", "ALLOW"),
        "groups": claims.get("cognito:groups"),
        "issuer": claims.get("iss"),
    }


def _api_env(api_id):
    """The API's environment variables, which resolvers read as ctx.env."""
    return (_apis.get(api_id) or {}).get("environmentVariables") or {}


def _js_ctx(args, identity, source, request_headers, variables, field_name,
            type_name, stash, prev, result=None, api_env=None, error=None):
    """The ctx an APPSYNC_JS resolver sees."""
    ctx = {
        "arguments": args or {},
        "args": args or {},
        "identity": identity,
        "source": source or {},
        "stash": stash if stash is not None else {},
        "prev": {"result": prev},
        "request": {"headers": request_headers or {}},
        "info": {
            "fieldName": field_name,
            "parentTypeName": type_name,
            "variables": variables or {},
            "selectionSetList": [],
        },
    }
    if result is not None:
        ctx["result"] = result
    if api_env:
        ctx["env"] = api_env
    if error is not None:
        # AppSync sets ctx.error when the data source failed, and still runs
        # response() so the resolver can turn it into its own error or a value.
        ctx["error"] = error
    return ctx


def _js_evaluate(code, fn, ctx, errors):
    """Evaluate one handler, translating a resolver error into the executor's."""
    try:
        status, value, appended, stash, skip_to = evaluate(code, fn, ctx)
    except AppSyncJsError as exc:
        raise _AppSyncResolverError(str(exc), exc.error_type, exc.data,
                                    exc.error_info) from exc
    errors.extend(appended)
    # Carry the mutated stash back into the ctx the caller holds, so the next
    # stage of a pipeline sees what this one stashed.
    if isinstance(ctx.get("stash"), dict) and isinstance(stash, dict):
        ctx["stash"].clear()
        ctx["stash"].update(stash)
    return status, value, skip_to


def _run_js_stage(api_id, unit, args, identity, source, request_headers,
                  variables, field_name, type_name, stash, prev, errors):
    """Run one APPSYNC_JS unit — a resolver or a pipeline function.

    Returns (status, value): "ok" with the response value, or "earlyReturn"
    with the value the caller must return immediately.
    """
    code = unit.get("code") or ""
    ds_name = unit.get("dataSourceName", "")
    data_source = _data_sources.get(api_id, {}).get(ds_name)

    ctx = _js_ctx(args, identity, source, request_headers, variables,
                  field_name, type_name, stash, prev, api_env=_api_env(api_id))
    status, request_obj, skip_to = _js_evaluate(code, "request", ctx, errors)
    if status == "earlyReturn":
        # AWS: the data source and this handler's response are skipped, and the
        # value becomes the result the next stage sees. skipTo "END" ends the
        # pipeline instead; anything else continues.
        return ("earlyReturnEnd" if skip_to == "END" else "earlyReturn"), request_obj
    if status == "missing":
        raise _AppSyncResolverError(
            f"{type_name}.{field_name}: APPSYNC_JS code exports no request()",
            "InvalidResolver")

    ds_error = None
    if data_source is None:
        result = None
    else:
        ds_type = data_source.get("type", "NONE")
        handler = _DATA_SOURCE_HANDLERS.get(ds_type)
        if handler is None:
            raise _AppSyncResolverError(
                f"Data source type {ds_type} is not executable yet", "NotImplemented")
        try:
            result = handler(api_id, data_source, request_obj, ctx)
        except _AppSyncResolverError as exc:
            # AppSync hands a data source failure to response() as ctx.error
            # rather than skipping it, so the resolver can map it to its own.
            result = None
            ds_error = {"message": str(exc), "type": exc.error_type}

    ctx = _js_ctx(args, identity, source, request_headers, variables,
                  field_name, type_name, stash, prev, result=result,
                  api_env=_api_env(api_id), error=ds_error)
    status, value, skip_to = _js_evaluate(code, "response", ctx, errors)
    if status == "earlyReturn":
        return ("earlyReturnEnd" if skip_to == "END" else "earlyReturn"), value
    if status == "missing":
        # AppSync requires response() on a JS resolver, but returning the raw
        # result is more useful than failing the field outright.
        return "ok", result
    return "ok", value


def _resolve_appsync_js(api_id, resolver, args, variables, field_name,
                        type_name, identity, request_headers, source, errors):
    """Execute an APPSYNC_JS resolver — unit, or pipeline with its functions."""
    stash = {}
    if resolver.get("kind") == "PIPELINE":
        # The resolver's own request() is the "before" step; it may stash values
        # or end the whole pipeline.
        ctx = _js_ctx(args, identity, source, request_headers, variables,
                      field_name, type_name, stash, None)
        status, _before, _skip = _js_evaluate(
            resolver.get("code") or "", "request", ctx, errors)
        stash = ctx["stash"]
        prev = None
        if status == "earlyReturn":
            # AWS: the pipeline is skipped and the resolver's response handler
            # runs immediately — it is not bypassed, so a resolver that shapes
            # its answer there still gets to.
            prev = _before
        else:
            for fn_id in (resolver.get("pipelineConfig") or {}).get("functions") or []:
                fn = (_functions.get(api_id) or {}).get(fn_id)
                if not fn:
                    raise _AppSyncResolverError(
                        f"Pipeline function {fn_id} not found", "InvalidResolver")
                status, value = _run_js_stage(
                    api_id, fn, args, identity, source, request_headers, variables,
                    fn.get("name", field_name), type_name, stash, prev, errors)
                prev = value
                if status == "earlyReturnEnd":
                    break

        # The resolver's response handler sees both: ctx.prev.result is the last
        # function's result, and ctx.result is the resolver's own result, which
        # for a pipeline is the same value. AWS provides both, and resolvers use
        # either — a template returning ctx.result got null without this.
        ctx = _js_ctx(args, identity, source, request_headers, variables,
                      field_name, type_name, stash, prev, result=prev)
        status, value, _ = _js_evaluate(
            resolver.get("code") or "", "response", ctx, errors)
        return prev if status == "missing" else value

    status, value = _run_js_stage(
        api_id, resolver, args, identity, source, request_headers, variables,
        field_name, type_name, stash, None, errors)
    return value


def _resolve_field(api_id, resolver, args, sub_fields, variables,
                   field_name=None, identity=None, request_headers=None, source=None,
                   appended_errors=None, type_name=None):
    """Execute a resolver against its data source.

    An APPSYNC_JS resolver runs its own code; anything else keeps the previous
    behaviour of dispatching on the data source type and inferring an operation
    from the field arguments.
    """
    runtime_name = (resolver.get("runtime") or {}).get("name")
    if runtime_name == "APPSYNC_JS" and resolver.get("code"):
        return _resolve_appsync_js(
            api_id, resolver, args or {}, variables or {},
            field_name or resolver.get("fieldName", ""),
            type_name or resolver.get("typeName", "Query"),
            identity, request_headers or {}, source or {},
            appended_errors if appended_errors is not None else [])

    ds_name = resolver.get("dataSourceName", "")
    data_source = _data_sources.get(api_id, {}).get(ds_name)

    if not data_source:
        # No data source — return args as mock
        return args or {}

    ds_type = data_source.get("type", "NONE")

    if ds_type == "AMAZON_DYNAMODB":
        return _resolve_dynamodb(data_source, resolver, args, sub_fields)
    elif ds_type == "AWS_LAMBDA":
        return _resolve_lambda(
            api_id=api_id,
            resolver=resolver,
            data_source=data_source,
            args=args,
            field_name=field_name or resolver.get("fieldName", ""),
            identity=identity,
            request_headers=request_headers or {},
            source=source or {},
            variables=variables or {},
        )
    else:
        return args or {}


def _resolve_dynamodb(data_source, resolver, args, sub_fields):
    """Execute a DynamoDB resolver in the data source's configured region."""
    config = data_source.get("dynamodbConfig", {})
    request_region = get_region()
    data_source_region = config.get("awsRegion") or request_region
    set_request_region(data_source_region)
    try:
        return _resolve_dynamodb_in_region(data_source, resolver, args, sub_fields)
    finally:
        set_request_region(request_region)


def _resolve_dynamodb_in_region(data_source, resolver, args, sub_fields):
    """Execute a DynamoDB resolver — auto-detect operation from field name and args."""
    import ministack.services.dynamodb as _ddb

    config = data_source.get("dynamodbConfig", {})
    table_name = config.get("tableName", "")
    if not table_name:
        return None

    table = _ddb._tables.get(table_name)
    if not table:
        return None

    field_name = resolver.get("fieldName", "")

    # Auto-detect: get* → GetItem, list* → Scan, create*/update*/put* → PutItem, delete* ��� DeleteItem
    if field_name.startswith("get") or "id" in args:
        return _ddb_get_item(table, table_name, args, sub_fields)
    elif field_name.startswith("list"):
        return _ddb_scan(table, table_name, args, sub_fields)
    elif field_name.startswith("create") or field_name.startswith("put"):
        return _ddb_put_item(table, table_name, args)
    elif field_name.startswith("update"):
        return _ddb_update_item(table, table_name, args)
    elif field_name.startswith("delete"):
        return _ddb_delete_item(table, table_name, args)
    else:
        # Default: try scan
        return _ddb_scan(table, table_name, args, sub_fields)


def _ddb_get_item(table, table_name, args, sub_fields):
    """Get a single item by primary key."""
    pk_name = table["pk_name"]
    sk_name = table.get("sk_name")

    pk_val = args.get("id") or args.get(pk_name) or next(iter(args.values()), None)
    if pk_val is None:
        return None

    items = table["items"]
    pk_bucket = items.get(str(pk_val), {})

    if sk_name:
        sk_val = args.get(sk_name, "")
        item = pk_bucket.get(str(sk_val))
    else:
        # No sort key — get the single item
        item = next(iter(pk_bucket.values()), None) if pk_bucket else None

    if not item:
        return None

    return _strip_ddb_types(item, sub_fields)


def _ddb_scan(table, table_name, args, sub_fields):
    """Scan/list items, optionally with filters and pagination."""
    items = []
    limit = args.get("limit", 100)

    count = 0
    for pk in sorted(table["items"].keys()):
        for sk in sorted(table["items"][pk].keys()):
            if count >= limit:
                break
            items.append(_strip_ddb_types(table["items"][pk][sk], sub_fields))
            count += 1

    # Filter if filter arg provided
    filter_arg = args.get("filter", {})
    if filter_arg and isinstance(filter_arg, dict):
        filtered = []
        for item in items:
            match = True
            for fk, fv in filter_arg.items():
                if isinstance(fv, dict) and "eq" in fv:
                    if item.get(fk) != fv["eq"]:
                        match = False
                elif item.get(fk) != fv:
                    match = False
            if match:
                filtered.append(item)
        items = filtered

    return {"items": items}


def _ddb_put_item(table, table_name, args):
    """Create/put an item."""
    from collections import defaultdict

    import ministack.services.dynamodb as _ddb

    input_data = args.get("input", args)
    pk_name = table["pk_name"]
    sk_name = table.get("sk_name")

    # Build DynamoDB-typed item
    ddb_item = {}
    for k, v in input_data.items():
        if isinstance(v, str):
            ddb_item[k] = {"S": v}
        elif isinstance(v, (int, float)):
            ddb_item[k] = {"N": str(v)}
        elif isinstance(v, bool):
            ddb_item[k] = {"BOOL": v}
        elif isinstance(v, list):
            ddb_item[k] = {"L": [{"S": str(i)} for i in v]}
        elif v is None:
            ddb_item[k] = {"NULL": True}
        else:
            ddb_item[k] = {"S": str(v)}

    # Auto-generate ID if not provided
    if pk_name not in ddb_item and "id" not in ddb_item:
        ddb_item["id" if pk_name == "id" else pk_name] = {"S": new_uuid()}

    pk_val = _ddb._extract_key_val(ddb_item.get(pk_name, {}))
    sk_val = _ddb._extract_key_val(ddb_item.get(sk_name, {})) if sk_name else ""

    if not isinstance(table["items"], defaultdict):
        table["items"] = defaultdict(dict, table["items"])

    _ddb._set_item(table, pk_val, sk_val, ddb_item)

    return _strip_ddb_types(ddb_item, [])


def _ddb_update_item(table, table_name, args):
    """Update an existing item — merge input fields."""
    import ministack.services.dynamodb as _ddb
    input_data = args.get("input", args)
    pk_name = table["pk_name"]
    pk_val = str(input_data.get("id") or input_data.get(pk_name, ""))

    if pk_val in table["items"]:
        sk = next(iter(table["items"][pk_val]), "")
        existing = dict(table["items"][pk_val].get(sk, {}))
        for k, v in input_data.items():
            if isinstance(v, str):
                existing[k] = {"S": v}
            elif isinstance(v, (int, float)):
                existing[k] = {"N": str(v)}
            elif isinstance(v, bool):
                existing[k] = {"BOOL": v}
        if sk in table["items"][pk_val]:
            _ddb._set_item(table, pk_val, sk, existing)
        return _strip_ddb_types(existing, [])
    return None


def _ddb_delete_item(table, table_name, args):
    """Delete an item and return it."""
    import ministack.services.dynamodb as _ddb
    input_data = args.get("input", args)
    pk_name = table["pk_name"]
    pk_val = str(input_data.get("id") or input_data.get(pk_name, ""))

    if pk_val in table["items"]:
        sk = next(iter(table["items"][pk_val]), "")
        item = _ddb._remove_item(table, pk_val, sk)
        if item:
            return _strip_ddb_types(item, [])
    return None


def _strip_ddb_types(item, sub_fields):
    """Convert DynamoDB typed attributes to plain values for GraphQL response."""
    if not item:
        return None
    result = {}
    for k, v in item.items():
        if isinstance(v, dict):
            if "S" in v:
                result[k] = v["S"]
            elif "N" in v:
                val = v["N"]
                result[k] = int(val) if "." not in val else float(val)
            elif "BOOL" in v:
                result[k] = v["BOOL"]
            elif "NULL" in v:
                result[k] = None
            elif "L" in v:
                result[k] = [_strip_ddb_types(i, []) if isinstance(i, dict) and not any(t in i for t in ("S", "N", "BOOL")) else (i.get("S") or i.get("N") or i.get("BOOL")) for i in v["L"]]
            elif "M" in v:
                result[k] = _strip_ddb_types(v["M"], [])
            else:
                result[k] = v
        else:
            result[k] = v
    if sub_fields:
        result = {k: v for k, v in result.items() if k in sub_fields or k == "id" or k == "__typename"}
    return result


def _resolve_lambda(api_id, resolver, data_source, args,
                    field_name, identity, request_headers, source, variables=None):
    """Execute a Lambda resolver by building the standard AWS AppSync resolver event."""
    config = data_source.get("lambdaConfig", {})
    func_arn = config.get("lambdaFunctionArn", "")
    if not func_arn:
        logger.warning("No lambdaFunctionArn in data source")
        return args or {}

    import ministack.services.lambda_svc as _lambda_svc
    func, func_config, func_name = _lambda_svc._get_func_record_for_ref(func_arn)
    if not func or not func_config:
        logger.warning("Lambda function %s not found", func_arn)
        return args or {}

    # AWS-standard AppSync resolver event — fieldName lives only under info.
    event = {
        "arguments": args,
        "source": source,
        "request": {"headers": request_headers},
        "prev": None,
        "stash": {},
        "info": {
            "fieldName": field_name,
            "parentTypeName": resolver.get("typeName", "Query"),
            "variables": variables or {},
        },
    }
    if identity is not None:
        # Generic pass-through of the authorizer's resolverContext. Omitted for
        # API_KEY auth; a consumer detects API-key auth via request.headers.
        event["identity"] = identity

    try:
        exec_record = _lambda_svc._execution_record_for_config(func, func_config)
        result = _lambda_svc._execute_function_with_config_scope(exec_record, event)
    except Exception as e:
        logger.error("Lambda %s invocation failed: %s", func_name, e)
        return {"errors": [f"Lambda invocation error: {str(e)}"]}

    # RIE catches an unhandled Lambda exception and returns a normal dict with
    # error=True (no Python exception bubbles up), so the try/except above does
    # not cover it. Surface execution errors as GraphQL errors, not as data.
    if not isinstance(result, dict) or result.get("error"):
        err_body = result.get("body") if isinstance(result, dict) else None
        msg = err_body.get("errorMessage") if isinstance(err_body, dict) else "Lambda execution error"
        logger.error("Lambda %s returned error: %s", func_name, msg)
        return {"errors": [msg or "Lambda execution error"]}

    body = result.get("body")
    if body is None:
        return None
    if isinstance(body, dict):
        return body
    if isinstance(body, (str, bytes)):
        try:
            return json.loads(body)
        except (json.JSONDecodeError, ValueError):
            logger.error("Invalid JSON from Lambda %s", func_name)
            return {"errors": ["Invalid response format"]}
    return {"errors": ["Unexpected response type"]}


# AppSync's own scalars and auth directives are not in the GraphQL spec, so a
# schema using them will not build without declarations. Declaring them is the
# only accommodation the real engine needs.
APPSYNC_PRELUDE = """
scalar AWSDate
scalar AWSTime
scalar AWSDateTime
scalar AWSTimestamp
scalar AWSEmail
scalar AWSJSON
scalar AWSURL
scalar AWSPhone
scalar AWSIPAddress

directive @aws_subscribe(mutations: [String!]!) on FIELD_DEFINITION
directive @aws_auth(cognito_groups: [String!]) on FIELD_DEFINITION | OBJECT
directive @aws_cognito_user_pools(cognito_groups: [String!]) on FIELD_DEFINITION | OBJECT
directive @aws_api_key on FIELD_DEFINITION | OBJECT
directive @aws_iam on FIELD_DEFINITION | OBJECT
directive @aws_oidc on FIELD_DEFINITION | OBJECT
directive @aws_lambda on FIELD_DEFINITION | OBJECT
"""

# api_id -> (sdl_fingerprint, schema)
_schema_cache: dict = {}


class SchemaUnavailable(Exception):
    """The API has no usable schema, so nothing can be validated or executed."""


class QuerySyntaxError(Exception):
    """The request's query is not a parseable GraphQL document."""


def build_api_schema(api_id: str, sdl: str) -> GraphQLSchema:
    """Build (and cache) the executable schema for an API."""
    key = (len(sdl), hash(sdl))
    cached = _schema_cache.get(api_id)
    if cached and cached[0] == key:
        return cached[1]
    try:
        schema = build_schema(APPSYNC_PRELUDE + sdl, assume_valid_sdl=True)
    except GraphQLError as exc:
        raise SchemaUnavailable(f"Schema could not be built: {exc.message}") from exc
    _schema_cache[api_id] = (key, schema)
    return schema


def forget_schema(api_id: str | None = None):
    """Drop a cached schema — on schema replacement, API deletion, or reset."""
    if api_id is None:
        _schema_cache.clear()
    else:
        _schema_cache.pop(api_id, None)


# graphql-core's wording for these failures, rewritten to AppSync's (graphql-java); the bool keeps locations.
_APPSYNC_WORDING = [
    (re.compile(r"^Unknown argument '(\w+)' on field '\w+\.\w+'\.$"),
     "Validation error of type UnknownArgument: Unknown field argument {0} @ '{path}'", True),
    (re.compile(r"^Cannot query field '(\w+)' on type '(\w+)'\..*$", re.S),
     "Validation error of type FieldUndefined: Field '{0}' in type '{1}' is undefined @ '{path}'", True),
    (re.compile(r"^Variable '\$\w+' got invalid value .*; Field '\w+' is not defined by type '(\w+)'\.$", re.S),
     "The variables input contains a field that is not defined for input object type '{0}' ", False),
]


def _field_path(document, target):
    """The names of the fields from the operation root down to the field `target` is or is an argument of."""
    def walk(selection_set, prefix):
        for selection in selection_set.selections if selection_set else ():
            if isinstance(selection, FieldNode):
                path = prefix + [selection.name.value]
                if selection is target or any(arg is target for arg in selection.arguments or ()):
                    return path
                found = walk(selection.selection_set, path)
            elif isinstance(selection, InlineFragmentNode):
                found = walk(selection.selection_set, prefix)
            else:
                continue
            if found:
                return found
        return None

    for definition in document.definitions if document else ():
        found = walk(getattr(definition, "selection_set", None), [])
        if found:
            return "/".join(found)
    return None


def _appsync_wording(err, document):
    """AppSync's message for `err` and whether it keeps its locations, or None when AppSync's wording is not known."""
    for pattern, template, locations in _APPSYNC_WORDING:
        match = pattern.match(err.message)
        if match:
            path = _field_path(document, err.nodes[0]) if err.nodes else None
            return template.format(*match.groups(), path=path or match.group(1)), locations
    return None


def _as_appsync_errors(errors, document=None):
    """Render graphql-core errors the way AppSync renders them."""
    out = []
    for err in errors or []:
        original = getattr(err, "original_error", None)
        message, locations = _appsync_wording(err, document) or (err.message, True)
        entry = {"message": message}
        if err.path:
            entry["path"] = list(err.path)
        if err.locations and locations:
            entry["locations"] = [
                {"line": loc.line, "column": loc.column} for loc in err.locations
            ]
        # A resolver that raised through util.error carries its own type, which
        # clients switch on; keep it rather than flattening to a message.
        error_type = getattr(original, "error_type", None)
        if error_type:
            entry["errorType"] = error_type
        data = getattr(original, "data", None)
        if data is not None:
            entry["data"] = data
        out.append(entry)
    return out


def _unset_arguments_as_null(resolver, variables):
    """AppSync gives an argument bound to an unsent variable as null; inside an input object it stays absent."""
    def resolve(source, info, **args):
        for arg in info.field_nodes[0].arguments:
            if (isinstance(arg.value, VariableNode) and arg.value.name.value not in variables
                    and arg.name.value not in args):
                args[arg.name.value] = None
        return resolver(source, info, **args)
    return resolve


# AppSync has no introspection-depth rule, only queryDepthLimit.
_VALIDATION_RULES = [rule for rule in specified_rules if rule is not MaxIntrospectionDepthRule]

# What AppSync appends once when it cuts a selection at queryDepthLimit.
_DEPTH_LIMIT_ERROR = {
    "path": [],
    "data": None,
    "errorType": "QueryDepthLimitReached",
    "errorInfo": None,
    "locations": [],
    "message": "Query depth limit reached.",
}


class _DepthLimit:
    """Middleware: a field more than `limit` field names deep resolves to null and flags the error."""

    def __init__(self, limit):
        self.limit = limit
        self.reached = False

    def resolve(self, next_, root, info, **args):
        if sum(isinstance(key, str) for key in info.path.as_list()) > self.limit:
            self.reached = True
            return None
        return next_(root, info, **args)


def execute(api_id, sdl, query, variables, operation_name, field_resolver, context, query_depth_limit=0):
    """Parse, validate and execute one operation.

    `field_resolver(source, info, **args)` is called for every field, and is
    where AppSync's resolvers are dispatched. Returns (data, errors) with errors
    already in AppSync's shape.
    """
    schema = build_api_schema(api_id, sdl)

    try:
        document = parse(query)
    except GraphQLError as exc:
        raise QuerySyntaxError(exc.message) from exc

    # Validation is the step the regex could never do: an unknown field or a
    # mistyped variable is refused here instead of resolving to null.
    errors = validate(schema, document, _VALIDATION_RULES)
    if errors:
        return None, _as_appsync_errors(errors, document)

    depth_limit = _DepthLimit(query_depth_limit) if query_depth_limit else None
    result: ExecutionResult = execute_sync(
        schema,
        document,
        variable_values=variables or {},
        operation_name=operation_name,
        context_value=context,
        field_resolver=_unset_arguments_as_null(field_resolver, variables or {}),
        middleware=[depth_limit] if depth_limit else None,
    )
    errors = _as_appsync_errors(result.errors)
    if depth_limit and depth_limit.reached:
        errors.insert(0, copy.deepcopy(_DEPTH_LIMIT_ERROR))
    return result.data, errors


# AppSync ends a request after 30 seconds, so no single evaluation may outlive
# that. An infinite loop cannot be interrupted from inside Node (vm timeouts do
# not cover async continuations); on expiry the process is killed and respawned.
_EVAL_TIMEOUT = 30.0
# Heap ceiling per worker (MB), so a runaway resolver is contained rather than
# taking the host's memory with it.
_MAX_OLD_SPACE_MB = 256
# Evaluations a worker serves before its process is recycled.
_RECYCLE_AFTER = 1000
# Idle workers kept warm beyond the first; a burst's surplus is folded on release.
_MAX_IDLE = 2

# stdout carries the protocol, so anything the resolver logs goes to stderr.
_WORKER_SCRIPT = r"""
const readline = require("readline");
const vm = require("vm");
const crypto = require("crypto");

const _stderrWrite = process.stderr.write.bind(process.stderr);
const _stdoutWrite = process.stdout.write.bind(process.stdout);
process.stdout.write = (chunk, enc, cb) => _stderrWrite(chunk, enc, cb);

// Everything resolver code can reach is created inside its vm context: this
// function's source is evaluated there, never called here. Only `host` crosses
// over, kept in this closure, and it trades strings alone (#3019).
function realmLib(host) {
  "use strict";
  // Signals a resolver raised through util.error / util.appendError, and the
  // early return that ends a pipeline. Carried back to Python as structured
  // results rather than thrown, so the caller can tell them apart from a bug.
  class AppSyncError extends Error {
    constructor(message, errorType, data, errorInfo) {
      super(message);
      this.errorType = errorType || "UnknownError";
      this.data = data ?? null;
      this.errorInfo = errorInfo ?? null;
    }
  }
  class EarlyReturn extends Error {
    // skipTo is 'NEXT' (skip this function, run the next) or 'END' (skip the rest
    // of the pipeline and go to the resolver's response handler).
    constructor(value, skipTo) { super("early return"); this.value = value; this.skipTo = skipTo; }
  }

  function makeGlobals(state) {
    // AWS's util surface, from @aws-appsync/utils' own type definitions. What is
    // not implemented throws naming itself, rather than returning undefined and
    // failing somewhere later in the resolver.
    const notImplemented = (name) => () => {
      throw new Error(`util.${name} is not implemented by ministack yet`);
    };
    const bytes = (n) => {
      const hex = host.randomHex(n);
      const out = [];
      for (let i = 0; i < hex.length; i += 2) out.push(parseInt(hex.slice(i, i + 2), 16));
      return out;
    };

    const util = {
      error(message, errorType, data, errorInfo) {
        throw new AppSyncError(message, errorType, data, errorInfo);
      },
      appendError(message, errorType, data, errorInfo) {
        state.appended.push({ message, errorType: errorType || "UnknownError",
                             data: data ?? null, errorInfo: errorInfo ?? null });
      },
      unauthorized() { throw new AppSyncError("Unauthorized", "Unauthorized"); },

      autoId: () => host.uuid(),
      // ULID and KSUID are sortable ids with their own alphabets — a UUID would
      // be the wrong shape for anything that parses or orders them.
      autoUlid: () => {
        const A = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
        let t = Date.now(), time = "";
        for (let i = 9; i >= 0; i--) { time = A[t % 32] + time; t = Math.floor(t / 32); }
        let rand = "";
        const r = bytes(16);
        for (let i = 0; i < 16; i++) rand += A[r[i] % 32];
        return time + rand;
      },
      autoKsuid: () => {
        const A = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        const ts = (Math.floor(Date.now() / 1000) - 1400000000) >>> 0;
        let n = BigInt("0x" + ts.toString(16).padStart(8, "0") + host.randomHex(16)), out = "";
        while (n > 0n) { out = A[Number(n % 62n)] + out; n /= 62n; }
        return out.padStart(27, "0");
      },

      base64Encode: (v) => host.b64encode(typeof v === "string" ? v : String(v)),
      base64Decode: (v) => host.b64decode(String(v)),
      urlEncode: (v) => encodeURIComponent(String(v)).replace(/[!'()*]/g,
        (c) => "%" + c.charCodeAt(0).toString(16).toUpperCase()),
      urlDecode: (v) => decodeURIComponent(String(v)),
      escapeJavaScript: (v) => String(v)
        .replace(/\\/g, "\\\\").replace(/'/g, "\\'").replace(/"/g, '\\"')
        .replace(/\n/g, "\\n").replace(/\r/g, "\\r").replace(/\t/g, "\\t"),
      matches: (pattern, value) => new RegExp(pattern).test(String(value)),
      authType: () => state.authType || "API Key Authorization",

      str: { normalize: (s2, form) => String(s2).normalize(form || "NFC") },

      math: {
        roundNum: (n) => Math.round(n),
        minVal: (a, b) => Math.min(a, b),
        maxVal: (a, b) => Math.max(a, b),
        randomDouble: () => Math.random(),
        randomWithinRange: (start, end) =>
          Math.floor(Math.random() * (end - start)) + start,
      },

      time: {
        nowISO8601: () => new Date().toISOString(),
        nowEpochSeconds: () => Math.floor(Date.now() / 1000),
        nowEpochMilliSeconds: () => Date.now(),
        nowFormatted: (fmt) => _fmt(new Date(), fmt),
        epochMilliSecondsToSeconds: (ms) => Math.floor(ms / 1000),
        epochMilliSecondsToISO8601: (ms) => new Date(ms).toISOString(),
        epochMilliSecondsToFormatted: (ms, fmt) => _fmt(new Date(ms), fmt),
        parseISO8601ToEpochMilliSeconds: (v) => Date.parse(v),
        parseFormattedToEpochMilliSeconds: (v) => Date.parse(v),
      },

      dynamodb: {
        toString: (v) => ({ S: String(v) }),
        toStringSet: (v) => ({ SS: (v || []).map(String) }),
        toNumber: (v) => ({ N: String(v) }),
        toNumberSet: (v) => ({ NS: (v || []).map(String) }),
        toBinary: (v) => ({ B: v }),
        toBinarySet: (v) => ({ BS: v || [] }),
        toBoolean: (v) => ({ BOOL: Boolean(v) }),
        toNull: () => ({ NULL: true }),
        toList: (v) => ({ L: (v || []).map(util.dynamodb.toDynamoDB) }),
        toMap: (v) => ({ M: util.dynamodb.toMapValues(v) }),
        toMapValues: (v) => Object.fromEntries(
          Object.entries(v || {}).map(([k, x]) => [k, util.dynamodb.toDynamoDB(x)])),
        toDynamoDB: (v) => {
          if (v === null || v === undefined) return { NULL: true };
          if (typeof v === "string") return { S: v };
          if (typeof v === "number") return { N: String(v) };
          if (typeof v === "boolean") return { BOOL: v };
          if (Array.isArray(v)) return { L: v.map(util.dynamodb.toDynamoDB) };
          return { M: util.dynamodb.toMapValues(v) };
        },
        toS3Object: (key, bucket, region, version) => ({
          s3: { key, bucket, region, ...(version ? { version } : {}) } }),
        fromS3ObjectJson: (v) => {
          const o = typeof v === "string" ? JSON.parse(v) : v;
          return (o && o.s3) || null;
        },
      },

      rds: {
        // The shape RDS Data API returns, flattened the way AppSync flattens it.
        toJsonObject: (result) => {
          const out = [];
          for (const set of (result && result.sqlStatementResults) || []) {
            const cols = ((set.resultFrame || {}).resultSetMetadata || {}).columnMetadata || [];
            const rows = ((set.resultFrame || {}).records) || [];
            out.push(rows.map((r) => Object.fromEntries(
              (r.values || []).map((cell, i) => {
                const name = (cols[i] || {}).name || String(i);
                const [, value] = Object.entries(cell || {})[0] || [null, null];
                return [name, value];
              }))));
          }
          return out;
        },
      },

      // Response headers need the response AppSync is building, which the
      // evaluator does not own; xml and transform need a parser and a DynamoDB
      // expression builder. Refuse by name rather than silently do nothing.
      http: {
        addResponseHeader: notImplemented("http.addResponseHeader"),
        addResponseHeaders: notImplemented("http.addResponseHeaders"),
        copyHeaders: (headers) => ({ ...(headers || {}) }),
      },
      xml: {
        toJsonString: notImplemented("xml.toJsonString"),
        toMap: notImplemented("xml.toMap"),
      },
      transform: {
        toDynamoDBFilterExpression: (filter) => _ddbExpression(filter),
        // A condition expression is the same grammar; DynamoDB just applies it to
        // the item being written rather than to the items being read.
        toDynamoDBConditionExpression: (filter) => _ddbExpression(filter),
        toElasticsearchQueryDSL: notImplemented("transform.toElasticsearchQueryDSL"),
        toSubscriptionFilter: notImplemented("transform.toSubscriptionFilter"),
      },
    };

    const runtime = {
      earlyReturn(value, returnOptions) {
        throw new EarlyReturn(value, returnOptions && returnOptions.skipTo);
      },
    };

    // `extensions` is the third global AppSync injects, alongside util and
    // runtime. Its calls are side effects on AppSync's own machinery, so they are
    // recorded and handed back rather than executed here — the cache lives in the
    // service, not in this worker.
    const extensions = {
      evictFromApiCache(typeName, fieldName, keys) {
        state.extensions.push({ op: "evictFromApiCache", typeName, fieldName, keys });
        return {};
      },
      setSubscriptionFilter(filter) {
        state.extensions.push({ op: "setSubscriptionFilter", filter });
      },
      setSubscriptionInvalidationFilter(filter) {
        state.extensions.push({ op: "setSubscriptionInvalidationFilter", filter });
      },
      invalidateSubscriptions(payload) {
        state.extensions.push({ op: "invalidateSubscriptions", payload });
      },
    };
    return { util, runtime, extensions };
  }

  // @aws-appsync/utils/dynamodb — unlike the root package, this one is not
  // types-only: its helpers build the request objects a resolver returns. They
  // are pure functions over their arguments, so they are reimplemented here
  // rather than resolved from node_modules the resolver does not ship with.
  function makeDdbHelpers() {
    const cond = (c) => (c === undefined ? undefined : c);
    return {
      get: ({ key }) => ({ operation: "GetItem", key }),
      put: ({ key, item, condition }) => ({
        operation: "PutItem", key, attributeValues: item || {},
        ...(cond(condition) ? { condition } : {}),
      }),
      update: ({ key, update, condition }) => ({
        operation: "UpdateItem", key, update: update || {},
        ...(cond(condition) ? { condition } : {}),
      }),
      remove: ({ key, condition }) => ({
        operation: "DeleteItem", key,
        ...(cond(condition) ? { condition } : {}),
      }),
      scan: ({ filter, index, limit, nextToken, consistentRead, segment, totalSegments } = {}) => ({
        operation: "Scan",
        ...(filter ? { filter } : {}), ...(index ? { index } : {}),
        ...(limit ? { limit } : {}), ...(nextToken ? { nextToken } : {}),
        ...(consistentRead ? { consistentRead } : {}),
        ...(segment !== undefined ? { segment } : {}),
        ...(totalSegments !== undefined ? { totalSegments } : {}),
      }),
      query: ({ query, filter, index, limit, nextToken, scanIndexForward, consistentRead, select } = {}) => ({
        operation: "Query", query,
        ...(filter ? { filter } : {}), ...(index ? { index } : {}),
        ...(limit ? { limit } : {}), ...(nextToken ? { nextToken } : {}),
        ...(scanIndexForward !== undefined ? { scanIndexForward } : {}),
        ...(consistentRead ? { consistentRead } : {}),
        ...(select ? { select } : {}),
      }),
      sync: (args = {}) => ({ operation: "Sync", ...args }),
      // Condition/update expression builders.
      operations: {
        add: (value) => ({ __op: "add", value }),
        append: (value) => ({ __op: "append", value }),
        prepend: (value) => ({ __op: "prepend", value }),
        increment: (by) => ({ __op: "increment", by }),
        decrement: (by) => ({ __op: "decrement", by }),
        replace: (value) => ({ __op: "replace", value }),
        updateListItem: (value, index) => ({ __op: "updateListItem", value, index }),
        remove: () => ({ __op: "remove" }),
      },
    };
  }

  // util.transform.toDynamoDB{Filter,Condition}Expression
  //
  // Turns the filter object a GraphQL argument carries into the
  // {expression, expressionNames, expressionValues} triple DynamoDB wants.
  // DynamoDB is the data source most AppSync APIs use, so this is the transform
  // function that actually gets called.
  function _ddbExpression(filter) {
    const names = {};
    const values = {};

    const toAttr = (v) => {
      if (v === null || v === undefined) return { NULL: true };
      if (typeof v === "string") return { S: v };
      if (typeof v === "number") return { N: String(v) };
      if (typeof v === "boolean") return { BOOL: v };
      if (Array.isArray(v)) return { L: v.map(toAttr) };
      return { M: Object.fromEntries(Object.entries(v).map(([k, x]) => [k, toAttr(x)])) };
    };
    const nameRef = (field) => { names[`#${field}`] = field; return `#${field}`; };
    const valueRef = (field, op, v, suffix) => {
      const k = `:${field}_${op}${suffix === undefined ? "" : "_" + suffix}`;
      values[k] = toAttr(v);
      return k;
    };

    // AppSync's documented operator set.
    const OPS = {
      eq: (n, f, v) => `${n} = ${valueRef(f, "eq", v)}`,
      ne: (n, f, v) => `${n} <> ${valueRef(f, "ne", v)}`,
      lt: (n, f, v) => `${n} < ${valueRef(f, "lt", v)}`,
      le: (n, f, v) => `${n} <= ${valueRef(f, "le", v)}`,
      gt: (n, f, v) => `${n} > ${valueRef(f, "gt", v)}`,
      ge: (n, f, v) => `${n} >= ${valueRef(f, "ge", v)}`,
      contains: (n, f, v) => `contains(${n}, ${valueRef(f, "contains", v)})`,
      notContains: (n, f, v) => `NOT contains(${n}, ${valueRef(f, "notContains", v)})`,
      beginsWith: (n, f, v) => `begins_with(${n}, ${valueRef(f, "beginsWith", v)})`,
      between: (n, f, v) =>
        `${n} BETWEEN ${valueRef(f, "between", v[0], 0)} AND ${valueRef(f, "between", v[1], 1)}`,
      in: (n, f, v) =>
        `${n} IN (${v.map((x, i) => valueRef(f, "in", x, i)).join(",")})`,
      attributeExists: (n, _f, v) => (v ? `attribute_exists(${n})` : `attribute_not_exists(${n})`),
      attributeType: (n, f, v) => `attribute_type(${n}, ${valueRef(f, "attributeType", v)})`,
    };

    const walk = (node) => {
      const parts = [];
      for (const [key, value] of Object.entries(node || {})) {
        if (value === null || value === undefined) continue;
        if (key === "and" || key === "or") {
          const list = Array.isArray(value) ? value : [value];
          const sub = list.map(walk).filter(Boolean);
          if (sub.length) parts.push(`(${sub.join(key === "and" ? " AND " : " OR ")})`);
          continue;
        }
        if (key === "not") {
          const sub = walk(value);
          if (sub) parts.push(`NOT (${sub})`);
          continue;
        }
        const n = nameRef(key);
        for (const [op, operand] of Object.entries(value || {})) {
          if (operand === null || operand === undefined) continue;
          const build = OPS[op];
          if (!build) {
            throw new Error(`util.transform: unsupported operator ${op!==undefined?op:""}`);
          }
          parts.push(build(n, key, operand));
        }
      }
      return parts.join(" AND ");
    };

    return { expression: walk(filter), expressionNames: names, expressionValues: values };
  }

  function _fmt(d, fmt) {
    // AppSync uses Java's DateTimeFormatter patterns; the handful that appear in
    // practice are supported and anything else falls back to ISO-8601.
    if (!fmt) return d.toISOString();
    const p = (n, w = 2) => String(n).padStart(w, "0");
    return fmt
      .replace(/yyyy/g, d.getUTCFullYear())
      .replace(/MM/g, p(d.getUTCMonth() + 1))
      .replace(/dd/g, p(d.getUTCDate()))
      .replace(/HH/g, p(d.getUTCHours()))
      .replace(/mm/g, p(d.getUTCMinutes()))
      .replace(/ss/g, p(d.getUTCSeconds()))
      .replace(/SSS/g, p(d.getUTCMilliseconds(), 3));
  }

  const state = { appended: [], extensions: [] };
  const fmtArg = (v) => (typeof v === "string" ? v : (() => {
    try { return JSON.stringify(v); } catch (_e) { return String(v); } })());
  const log = (level) => (...args) => host.log(level, args.map(fmtArg).join(" "));
  globalThis.console = { log: log("log"), info: log("info"), warn: log("warn"),
                         error: log("error"), debug: log("debug") };
  Object.assign(globalThis, makeGlobals(state));
  globalThis.__ddb = makeDdbHelpers();
  globalThis.__exports = {};

  return function call(fn, ctxJson) {
    state.appended = [];
    state.extensions = [];
    const appended = state.appended;
    const ctx = JSON.parse(ctxJson);
    const handler = globalThis.__exports[fn];
    let out;
    if (typeof handler !== "function") {
      // A resolver may legitimately omit response(); the caller decides.
      out = { status: "missing", appended, stash: ctx.stash ?? {} };
    } else {
      try {
        const value = handler(ctx) ?? null;
        // ctx.stash mutations have to travel back or a pipeline loses them.
        out = { status: "ok", value, appended, stash: ctx.stash ?? {},
                extensions: state.extensions };
      } catch (e) {
        if (e instanceof EarlyReturn) {
          out = { status: "earlyReturn", value: e.value ?? null, appended,
                  skipTo: e.skipTo ?? null, stash: ctx.stash ?? {} };
        } else if (e instanceof AppSyncError) {
          out = { status: "error", error: {
            message: e.message, errorType: e.errorType,
            data: e.data, errorInfo: e.errorInfo }, appended };
        } else {
          out = { status: "error", error: {
            message: String(e && e.message || e), errorType: "InternalError",
            data: null, errorInfo: null }, appended };
        }
      }
    }
    return JSON.stringify(out);
  };
}

// Host side of the bridge: strings in, strings out, never a throw, so no host
// object or host Error ever reaches the context.
const _guard = (f) => (...a) => { try { return String(f(...a)); } catch (_e) { return ""; } };
const hostBridge = Object.freeze({
  uuid: _guard(() => crypto.randomUUID()),
  randomHex: _guard((n) => crypto.randomBytes(Math.min(Math.max(Number(n) | 0, 0), 64)).toString("hex")),
  b64encode: _guard((v) => Buffer.from(String(v)).toString("base64")),
  b64decode: _guard((v) => Buffer.from(String(v), "base64").toString("utf8")),
  log: _guard((level, line) => { _stderrWrite(`[${String(level)}] ${String(line)}\n`); }),
});
const REALM_LIB_SRC = "(" + realmLib.toString() + ")";

const compiled = new Map();

/**
 * Turn a resolver's ES module source into { request, response }.
 *
 * The `@aws-appsync/utils` import is stripped rather than resolved: AppSync
 * injects util/runtime natively, and the npm package is types-only — its
 * functions are undefined at runtime — so importing it would break a resolver
 * that runs correctly on AWS.
 */
function compile(code) {
  const key = crypto.createHash("sha256").update(code).digest("hex");
  const hit = compiled.get(key);
  if (hit) return hit;

  // Imports are stripped because AppSync injects util/runtime natively and the
  // npm package is types-only. The dynamodb sub-module is the exception — its
  // helpers are real — so whatever name it was bound to is declared instead.
  const ddbBindings = [];
  const stripped = code.replace(
    /^\s*import\s+(?:(\*\s*as\s*\w+)|\{([^}]*)\}|(\w+))?\s*(?:from\s*)?['"]([^'"]+)['"]\s*;?\s*$/gm,
    (_m, star, named, deflt, source) => {
      // The root package: util and runtime are injected as globals, but a
      // bundler renames on collision — esbuild emits `import { util as util2 }`
      // when several modules import it — so an alias has to be bound or the
      // resolver dies with "util2 is not defined".
      if (/@aws-appsync\/utils$/.test(source)) {
        if (named) {
          for (const part of named.split(",")) {
            const [orig, alias] = part.split(/\s+as\s+/).map((x) => x.trim());
            if (orig && alias && alias !== orig) {
              ddbBindings.push(`const ${alias} = ${orig};`);
            }
          }
        }
        return "";
      }
      if (!/@aws-appsync\/utils\/dynamodb$/.test(source)) return "";
      if (star) {
        ddbBindings.push(`const ${star.replace(/^\*\s*as\s*/, "")} = __ddb;`);
      } else if (named) {
        for (const part of named.split(",")) {
          const [orig, alias] = part.split(/\s+as\s+/).map((x) => x.trim());
          if (orig) ddbBindings.push(`const ${alias || orig} = __ddb.${orig};`);
        }
      } else if (deflt) {
        ddbBindings.push(`const ${deflt} = __ddb;`);
      }
      return "";
    },
  ).replace(/^\s*export\s+/gm, "");

  const src = `${ddbBindings.join("\n")}
${stripped}
;__exports.request = typeof request === "function" ? request : null;
;__exports.response = typeof response === "function" ? response : null;`;

  // A fresh context per resolver: its builtins are the context's own, and the
  // globals come from realmLib evaluated there. Only the `call` closure leaves.
  // eval/Function are off in the context. import() can't be refused from
  // inside it (Node rejects with a host Error), so it is refused here.
  if (/(?<![.\w$])import\s*(?:\/\*[\s\S]*?\*\/\s*|\/\/[^\n]*\n\s*)*\(/.test(stripped)) {
    throw new Error("import() is not supported");
  }
  const context = vm.createContext({}, { codeGeneration: { strings: false, wasm: false } });
  const call = vm.runInContext(REALM_LIB_SRC, context)(hostBridge);
  new vm.Script(src, { filename: "resolver.js" }).runInContext(context);
  compiled.set(key, call);
  return call;
}

function run(req) {
  const { code, fn, ctx } = req;
  return JSON.parse(compile(code)(fn, JSON.stringify(ctx ?? {})));
}

const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => {
  if (!line.trim()) return;
  let out;
  try {
    out = run(JSON.parse(line));
  } catch (e) {
    out = { status: "error", appended: [], error: {
      message: String(e && e.message || e), errorType: "WorkerError",
      data: null, errorInfo: null } };
  }
  _stdoutWrite(JSON.stringify(out) + "\n");
});
"""


class AppSyncJsError(Exception):
    """A resolver raised through util.error, or failed to evaluate."""

    def __init__(self, message, error_type="UnknownError", data=None, error_info=None):
        super().__init__(message)
        self.error_type = error_type
        self.data = data
        self.error_info = error_info


class AppSyncJsTimeout(RuntimeError):
    """An evaluation outlived its deadline; the worker process was killed."""


# Concurrency is bounded upstream by the asyncio.to_thread pool the data
# plane runs on, so the pool's unbounded spawn-when-busy cannot run away; see
# core/node_pool.py for the re-entrancy reasoning.
_pool = node_pool.NodeWorkerPool(
    _WORKER_SCRIPT, log_prefix="appsync-js", logger=logger, timeout=_EVAL_TIMEOUT,
    max_old_space_mb=_MAX_OLD_SPACE_MB, recycle_after=_RECYCLE_AFTER, max_idle=_MAX_IDLE,
)


def evaluate(code, fn, ctx, timeout=None):
    """Run `fn` (request/response) from `code` against `ctx`.

    Returns (status, value, appended_errors, stash, skip_to) where status is
    "ok", "earlyReturn" or "missing". Raises AppSyncJsError on a resolver
    error, AppSyncJsTimeout when the evaluation outlives `timeout` (the
    worker is killed — an infinite loop cannot be interrupted from inside
    Node — and a fresh process spawns on the next call), and RuntimeError
    when the worker cannot be used at all.
    """
    eval_timeout = _EVAL_TIMEOUT if timeout is None else timeout
    try:
        out = _pool.call({"code": code, "fn": fn, "ctx": ctx}, timeout=eval_timeout)
    except node_pool.NodeWorkerTimeout as exc:
        raise AppSyncJsTimeout(
            f"APPSYNC_JS evaluation exceeded {int(eval_timeout)} seconds and was cancelled"
        ) from exc
    except node_pool.NodeWorkerError as exc:
        if exc.reason == "missing_node":
            raise RuntimeError(
                "APPSYNC_JS resolvers need Node, which was not found") from exc
        if exc.reason == "closed":
            raise RuntimeError("APPSYNC_JS worker closed unexpectedly") from exc
        raise RuntimeError(f"APPSYNC_JS worker failed: {exc.cause_text}") from exc

    if out["status"] == "error":
        err = out["error"]
        raise AppSyncJsError(err["message"], err.get("errorType"),
                             err.get("data"), err.get("errorInfo"))
    return (out["status"], out.get("value"), out.get("appended") or [],
            out.get("stash") or {}, out.get("skipTo"))


def reset_js_workers():
    """Drop every worker, so a reset leaves no compiled-module cache behind."""
    _pool.reset()


def available():
    """Whether APPSYNC_JS can be evaluated at all in this environment."""
    return node_pool.available()
