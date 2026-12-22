# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
S3 Tables Service Emulator.

Provides the ``s3tables`` control plane: table buckets, namespaces, and tables
in Apache Iceberg format.  Data files are stored in MiniStack's S3 service;
table metadata (schemas, snapshots, manifests) is held in memory.

Also exposes an **Iceberg REST catalog** endpoint at ``/iceberg`` so that Spark
jobs configured with ``spark.sql.catalog.*.type=rest`` and
``spark.sql.catalog.*.uri=http://<ministack>/iceberg`` can create, load, and
commit Iceberg tables without any external catalog server.

REST API paths from botocore s3tables service model:
  PUT    /buckets                                          CreateTableBucket
  GET    /buckets                                          ListTableBuckets
  GET    /buckets/{arn}                                    GetTableBucket
  DELETE /buckets/{arn}                                    DeleteTableBucket
  PUT    /namespaces/{arn}                                 CreateNamespace
  GET    /namespaces/{arn}                                 ListNamespaces
  GET    /namespaces/{arn}/{namespace}                     GetNamespace
  DELETE /namespaces/{arn}/{namespace}                     DeleteNamespace
  PUT    /tables/{arn}/{namespace}                         CreateTable
  GET    /tables/{arn}                                     ListTables
  GET    /get-table?tableBucketARN=&namespace=&name=       GetTable
  DELETE /tables/{arn}/{namespace}/{name}                  DeleteTable
  GET    /tables/{arn}/{namespace}/{name}/metadata-location GetTableMetadataLocation
  PUT    /tables/{arn}/{namespace}/{name}/metadata-location UpdateTableMetadataLocation
"""

import base64
import copy
import json
import logging
import os
import re
import time
from urllib.parse import quote, unquote

from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
    new_uuid,
    now_iso,
    to_output_shape,
)

logger = logging.getLogger("s3tables")

_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")
_GATEWAY_PORT = os.environ.get("GATEWAY_PORT", "4566")
_SIGV4_CREDENTIAL_REGION_RE = re.compile(r"Credential=[^/]+/[^/]+/([^/]+)/")


def _gateway_url() -> str:
    from ministack.core import tls as _tls

    scheme = "https" if _tls.use_ssl_enabled() else "http"
    return f"{scheme}://{_MINISTACK_HOST}:{_GATEWAY_PORT}"


# ── In-memory state ────────────────────────────────────────

_table_buckets = AccountRegionScopedDict()
_namespaces = AccountRegionScopedDict()  # "bucket_arn\x00namespace" -> ns dict
_tables = AccountRegionScopedDict()  # "bucket_arn\x00namespace\x00table" -> table dict


# ── Persistence ────────────────────────────────────────────


def get_state():
    return {
        "table_buckets": copy.deepcopy(_table_buckets),
        "namespaces": copy.deepcopy(_namespaces),
        "tables": copy.deepcopy(_tables),
    }


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    _table_buckets.update(data.get("table_buckets", {}))
    _namespaces.update(data.get("namespaces", {}))
    _tables.update(data.get("tables", {}))


def reset():
    _table_buckets.clear()
    _namespaces.clear()
    _tables.clear()




# ── Helpers ────────────────────────────────────────────────


def _bucket_arn(name):
    return f"arn:aws:s3tables:{get_region()}:{get_account_id()}:bucket/{name}"


def _table_arn(bucket_arn, namespace, table_name):
    return f"{bucket_arn}/table/{namespace}/{table_name}"


def _bucket_name_from_arn(bucket_arn):
    try:
        spec = parse_arn(bucket_arn)
    except ArnParseError:
        return None
    if (
        spec.partition != "aws"
        or spec.service != "s3tables"
        or spec.region != get_region()
        or spec.account_id != get_account_id()
    ):
        return None
    prefix = "bucket/"
    if not spec.resource.startswith(prefix):
        return None
    name = spec.resource[len(prefix) :]
    if not name or "/" in name:
        return None
    return name


def _canonical_bucket_arn(bucket_ref):
    if not isinstance(bucket_ref, str) or not bucket_ref:
        return None
    if not bucket_ref.startswith("arn:"):
        return _bucket_arn(bucket_ref)
    name = _bucket_name_from_arn(bucket_ref)
    return _bucket_arn(name) if name else None


def _ns_key(bucket_arn, namespace):
    return f"{bucket_arn}\x00{namespace}"


def _table_key(bucket_arn, namespace, table_name):
    return f"{bucket_arn}\x00{namespace}\x00{table_name}"


def _find_bucket_by_arn(arn):
    arn = _canonical_bucket_arn(arn)
    if not arn:
        return None
    for b in _table_buckets.values():
        if b["arn"] == arn:
            return b
    return None


def _existing_bucket_arn(bucket_ref):
    arn = _canonical_bucket_arn(bucket_ref)
    if not arn or not _find_bucket_by_arn(arn):
        return None
    return arn


def _bucket_not_found(bucket_ref):
    return error_response_json("NotFoundException", f"Table bucket not found: {bucket_ref}", 404)


def _account_values(store):
    return [value for key, value in store.all_items() if key[0] == get_account_id()]


def _iceberg_values(store, predicate, allow_cross_region):
    values = _account_values(store) if allow_cross_region else store.values()
    return [value for value in values if predicate(value)]


def _namespace_name(value):
    return value["namespace"][0] if isinstance(value.get("namespace"), list) else value.get("namespace", "")


def _set_bucket_region_value(store, bucket_arn, key, value):
    spec = parse_arn(bucket_arn)
    store.set_scoped(spec.account_id, spec.region, key, value)


def _pop_bucket_region_value(store, bucket_arn, key):
    spec = parse_arn(bucket_arn)
    store.pop_scoped(spec.account_id, spec.region, key, None)


_ICEBERG_V2_PRIMITIVES = {
    "boolean", "int", "long", "float", "double", "date", "time", "timestamp", "timestamptz", "string", "uuid", "binary",
}
_DECIMAL_TYPE_RE = re.compile(r"decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)")
_FIXED_TYPE_RE = re.compile(r"fixed\[\s*(\d+)\s*\]")


def _iceberg_field_type(kind):
    """An Iceberg v2 type as the table metadata stores it; ValueError when invalid."""
    if isinstance(kind, dict):
        nested = dict(kind)
        if kind.get("type") == "struct" and isinstance(kind.get("fields"), list):
            nested["fields"] = [{**f, "type": _iceberg_field_type(f.get("type"))} for f in kind["fields"]]
        elif kind.get("type") == "list" and "element" in kind:
            nested["element"] = _iceberg_field_type(kind["element"])
        elif kind.get("type") == "map" and "key" in kind and "value" in kind:
            nested["key"] = _iceberg_field_type(kind["key"])
            nested["value"] = _iceberg_field_type(kind["value"])
        else:
            raise ValueError(kind)
        return nested
    if not isinstance(kind, str):
        raise ValueError(kind)
    lowered = kind.strip().lower()
    if lowered in _ICEBERG_V2_PRIMITIVES:
        return lowered
    if match := _DECIMAL_TYPE_RE.fullmatch(lowered):
        precision, scale = int(match.group(1)), int(match.group(2))
        if precision > 38:
            raise ValueError(kind)
        return f"decimal({precision}, {scale})"
    if match := _FIXED_TYPE_RE.fullmatch(lowered):
        return f"fixed[{int(match.group(1))}]"
    raise ValueError(kind)


def _highest_field_id(fields):
    """Highest Iceberg field id in a list of struct fields, nested ids included:
    a struct's fields, a list's element-id, a map's key-id and value-id."""
    highest = 0

    def visit(kind):
        nonlocal highest
        if not isinstance(kind, dict):
            return
        if kind.get("type") == "struct":
            for f in kind.get("fields", []):
                highest = max(highest, f.get("id", 0))
                visit(f.get("type"))
        elif kind.get("type") == "list":
            highest = max(highest, kind.get("element-id", 0))
            visit(kind.get("element"))
        elif kind.get("type") == "map":
            highest = max(highest, kind.get("key-id", 0), kind.get("value-id", 0))
            visit(kind.get("key"))
            visit(kind.get("value"))

    visit({"type": "struct", "fields": fields})
    return highest


def _assign_fresh_ids(fields):
    """Renumber field ids from 1 as Iceberg's assignFreshIds does: a struct's fields first, then
    their nested types. Returns the new fields and the old-to-new id map."""
    counter, ids = [0], {}

    def fresh(old):
        counter[0] += 1
        ids.setdefault(old, counter[0])
        return counter[0]

    def struct(old_fields):
        new_fields = [{**f, "id": fresh(f.get("id"))} for f in old_fields]
        for new, old in zip(new_fields, old_fields):
            new["type"] = nested(old.get("type"))
        return new_fields

    def nested(kind):
        if not isinstance(kind, dict):
            return kind
        if kind.get("type") == "struct":
            return {**kind, "fields": struct(kind.get("fields", []))}
        if kind.get("type") == "list":
            element_id = fresh(kind.get("element-id"))
            return {**kind, "element-id": element_id, "element": nested(kind.get("element"))}
        if kind.get("type") == "map":
            key_id, value_id = fresh(kind.get("key-id")), fresh(kind.get("value-id"))
            return {**kind, "key-id": key_id, "value-id": value_id,
                    "key": nested(kind.get("key")), "value": nested(kind.get("value"))}
        return kind

    return struct(fields), ids


def _initial_iceberg_metadata(table_name, schema_fields, location):
    table_uuid = new_uuid()
    fields = []
    for i, f in enumerate(schema_fields):
        fields.append(
            {
                "id": i + 1,
                "name": f["name"],
                "required": f.get("required", False),
                "type": f.get("type", "string"),
            }
        )
    schema = {"type": "struct", "schema-id": 0, "fields": fields}
    return {
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": int(time.time() * 1000),
        "last-column-id": len(schema_fields),
        "current-schema-id": 0,
        "schemas": [schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "statistics": [],
        "snapshot-log": [],
        "metadata-log": [],
        "next-row-id": 0,
    }


def _created_table_metadata(table_name, schema_fields, location, iceberg_meta):
    """The first metadata file CreateTable writes, as captured on AWS."""
    metadata = _initial_iceberg_metadata(table_name, schema_fields, location)
    metadata.pop("next-row-id", None)
    metadata["properties"] = {"write.parquet.compression-codec": "zstd"}
    metadata["partition-statistics"] = []
    spec = iceberg_meta.get("partitionSpec")
    if spec and spec.get("fields"):
        fields = [{"name": f["name"], "transform": f["transform"], "source-id": f["source-id"],
                   "field-id": f.get("field-id", 1000 + i)} for i, f in enumerate(spec["fields"])]
        spec_id = spec.get("spec-id", 0)
        metadata["partition-specs"] = [{"spec-id": spec_id, "fields": fields}]
        metadata["default-spec-id"] = spec_id
        metadata["last-partition-id"] = max(999, *(f["field-id"] for f in fields))
    order = iceberg_meta.get("writeOrder")
    if order and order.get("fields"):
        fields = [{"transform": f["transform"], "source-id": f["source-id"], "direction": f["direction"],
                   "null-order": f["null-order"]} for f in order["fields"]]
        metadata["sort-orders"] = [{"order-id": order["order-id"], "fields": fields}]
        metadata["default-sort-order-id"] = order["order-id"]
    return metadata


def _write_metadata_file(location, metadata):
    """Store a metadata.json at its s3:// location so readers by location (DuckDB, Spark) see it."""
    bucket_name, key = location[len("s3://"):].split("/", 1)
    try:
        import ministack.services.s3 as _s3

        _s3._buckets.setdefault(bucket_name, {"created": now_iso(), "objects": {}, "region": get_region()})
        _s3._put_object(bucket_name, key, json.dumps(metadata).encode("utf-8"), {"content-type": "application/json"})
    except Exception as exc:
        logger.debug("s3tables: failed to write %s: %s", location, exc)


# ── S3 Tables control plane ───────────────────────────────


def _create_table_bucket(data):
    name = data.get("name", "")
    if not name:
        return error_response_json("ValidationException", "name is required", 400)
    if name in _table_buckets:
        return error_response_json("ConflictException", f"Table bucket {name} already exists", 409)
    arn = _bucket_arn(name)
    _table_buckets[name] = {
        "arn": arn,
        "name": name,
        "ownerAccountId": get_account_id(),
        "createdAt": now_iso(),
        "tableBucketId": new_uuid(),
        "type": "customer",
        "tableCount": 0,
        "_encryption": data.get("encryptionConfiguration"),
        "_storageClass": data.get("storageClassConfiguration"),
        "_tags": dict(data.get("tags") or {}),
    }
    # Provision the backing S3 bucket so data-plane writes (Parquet, manifests)
    # have somewhere to land — mirrors real AWS where S3 Tables manages its own
    # underlying storage transparently.
    import ministack.services.s3 as _s3

    _s3._buckets.setdefault(name, {"created": now_iso(), "objects": {}, "region": get_region()})
    logger.info("S3Tables: created table bucket %s", name)
    return json_response({"arn": arn})


_BUCKET_FIELDS = ("arn", "name", "ownerAccountId", "createdAt", "tableBucketId", "type")


def _bucket_view(bucket):
    return {k: bucket[k] for k in _BUCKET_FIELDS if k in bucket}


def _continuation_page(query_params, items, limit_key, key):
    """``limit_key`` / continuationToken over a list; builds the list response."""
    def first(name):
        value = (query_params or {}).get(name, "")
        return (value[0] if value else "") if isinstance(value, list) else value
    try:
        start = max(int(base64.urlsafe_b64decode(first("continuationToken").encode()).decode()), 0)
    except (ValueError, UnicodeDecodeError):
        start = 0
    try:
        end = start + max(int(first(limit_key)), 1)
    except (TypeError, ValueError):
        end = len(items)
    out = {key: items[start:end]}
    if end < len(items):
        out["continuationToken"] = base64.urlsafe_b64encode(str(end).encode()).decode()
    return json_response(out)


def _list_table_buckets(query_params=None):
    return _continuation_page(
        query_params, [_bucket_view(b) for b in _table_buckets.values()], "maxBuckets", "tableBuckets")


def _get_table_bucket(arn):
    bucket = _find_bucket_by_arn(arn)
    if not bucket:
        return _bucket_not_found(arn)
    return json_response(_bucket_view(bucket))


def _delete_table_bucket(arn):
    raw_arn = arn
    arn = _canonical_bucket_arn(arn)
    if not arn:
        return _bucket_not_found(raw_arn)
    name = None
    for n, b in _table_buckets.items():
        if b["arn"] == arn:
            name = n
            break
    if not name:
        return _bucket_not_found(arn)
    for key in list(_tables.keys()):
        if key.startswith(arn + "\x00"):
            del _tables[key]
    for key in list(_namespaces.keys()):
        if key.startswith(arn + "\x00"):
            del _namespaces[key]
    del _table_buckets[name]
    import ministack.services.s3 as _s3

    _s3._buckets.pop(name, None)
    return 204, {}, b""  # AWS answers 204 No Content on the deletes


def _create_namespace(bucket_arn, data):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    ns_list = data.get("namespace", [])
    namespace = ns_list[0] if isinstance(ns_list, list) and ns_list else ns_list
    if not namespace:
        return error_response_json("ValidationException", "namespace is required", 400)
    key = _ns_key(bucket_arn, namespace)
    if key in _namespaces:
        return error_response_json("ConflictException", f"Namespace {namespace} already exists", 409)
    _namespaces[key] = {
        "namespace": [namespace],
        "createdAt": now_iso(),
        "createdBy": get_account_id(),
        "ownerAccountId": get_account_id(),
        "tableBucketARN": bucket_arn,
    }
    logger.info("S3Tables: created namespace %s", namespace)
    return json_response({"namespace": [namespace], "tableBucketARN": bucket_arn})


def _list_namespaces(bucket_arn, query_params=None):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    result = [to_output_shape("s3tables", "NamespaceSummary", ns)
              for ns in _namespaces.values() if ns.get("tableBucketARN") == bucket_arn]
    return _continuation_page(query_params, result, "maxNamespaces", "namespaces")


def _get_namespace(bucket_arn, namespace):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    key = _ns_key(bucket_arn, namespace)
    ns = _namespaces.get(key)
    if not ns:
        return error_response_json("NotFoundException", f"Namespace {namespace} not found", 404)
    return json_response(to_output_shape("s3tables", "GetNamespaceResponse", ns))


def _delete_namespace(bucket_arn, namespace):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    key = _ns_key(bucket_arn, namespace)
    if key not in _namespaces:
        return error_response_json("NotFoundException", f"Namespace {namespace} not found", 404)
    del _namespaces[key]
    return 204, {}, b""  # AWS answers 204 No Content on the deletes


def _create_table(bucket_arn, namespace, data):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    table_name = data.get("name", "")
    fmt = data.get("format", "ICEBERG")
    if not table_name:
        return error_response_json("ValidationException", "name is required", 400)
    key = _table_key(bucket_arn, namespace, table_name)
    if key in _tables:
        return error_response_json("ConflictException", f"Table {table_name} already exists", 409)

    schema_fields = []
    metadata = data.get("metadata", {})
    iceberg_meta = metadata.get("iceberg", {})
    schema_def = iceberg_meta.get("schema", iceberg_meta.get("schemaV2", {}))
    try:
        for f in schema_def.get("field", schema_def.get("fields", [])):
            schema_fields.append({"name": f["name"], "type": _iceberg_field_type(f.get("type", "string")),
                                  "required": f.get("required", False)})
    except ValueError:
        return error_response_json("BadRequestException", "The specified metadata is not valid", 400)
    logger.debug(
        "S3Tables: create_table %s/%s schema_fields=%d metadata_keys=%s",
        namespace,
        table_name,
        len(schema_fields),
        list(metadata.keys()) if metadata else "none",
    )

    bucket_name = bucket_arn.rsplit("/", 1)[-1]
    location = f"s3://{bucket_name}/{namespace}/{table_name}"
    iceberg_metadata = _created_table_metadata(table_name, schema_fields, location, iceberg_meta)
    # Preserve field names from the input but ensure the schema has the
    # Iceberg-required structure: {"type": "struct", "schema-id": 0, "fields": [
    #   {"id": 1, "name": "...", "type": "string", "required": false}, ...]}
    raw_schema = iceberg_meta.get("schema", iceberg_meta.get("schemaV2"))
    if raw_schema and raw_schema.get("fields"):
        fields = []
        for i, f in enumerate(raw_schema["fields"]):
            fields.append(
                {
                    "id": f.get("id", i + 1),
                    "name": f["name"],
                    "type": schema_fields[i]["type"],
                    "required": f.get("required", False),
                }
            )
        iceberg_metadata["schemas"] = [{"type": "struct", "schema-id": 0, "fields": fields}]
        iceberg_metadata["last-column-id"] = len(fields)
    # A table created without metadata has no metadata file until its first commit.
    metadata_location = (f"s3://{bucket_name}/{namespace}/{table_name}/metadata/v0.metadata.json"
                         if iceberg_meta else None)
    arn = _table_arn(bucket_arn, namespace, table_name)

    bucket_record = _find_bucket_by_arn(bucket_arn) or {}
    _tables[key] = {
        "name": table_name,
        "type": "customer",
        "tableARN": arn,
        "namespace": [namespace],
        "tableBucketARN": bucket_arn,
        "tableBucketId": bucket_record.get("tableBucketId"),
        "versionToken": new_uuid()[:8],
        "format": fmt,
        "createdAt": now_iso(),
        "createdBy": get_account_id(),
        "modifiedAt": now_iso(),
        "modifiedBy": get_account_id(),
        "ownerAccountId": get_account_id(),
        "metadataLocation": metadata_location,
        "warehouseLocation": location,
        "_encryption": data.get("encryptionConfiguration"),
        "_storageClass": data.get("storageClassConfiguration"),
        "_tags": dict(data.get("tags") or {}),
        "_iceberg_metadata": iceberg_metadata,
        "_metadata_version": 0,
        "_schema_fields": schema_fields,
    }
    if metadata_location:
        _write_metadata_file(metadata_location, iceberg_metadata)

    for b in _table_buckets.values():
        if b["arn"] == bucket_arn:
            b["tableCount"] = b.get("tableCount", 0) + 1
            break

    logger.info("S3Tables: created table %s/%s", namespace, table_name)
    return json_response({"tableARN": arn, "versionToken": _tables[key]["versionToken"]})


def _list_tables(bucket_arn, namespace=None, query_params=None):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    result = []
    for key, table in _tables.items():
        if not key.startswith(bucket_arn + "\x00"):
            continue
        table_ns = table["namespace"][0] if isinstance(table["namespace"], list) else table["namespace"]
        if namespace and table_ns != namespace:
            continue
        result.append(
            {
                "name": table["name"],
                "type": table.get("type", "customer"),
                "tableARN": table["tableARN"],
                "namespace": table["namespace"],
                "createdAt": table["createdAt"],
                "modifiedAt": table.get("modifiedAt", table["createdAt"]),
                "tableBucketId": table.get("tableBucketId"),
            }
        )
    return _continuation_page(query_params, result, "maxTables", "tables")


_TABLE_FIELDS = (
    "name", "type", "tableARN", "namespace", "namespaceId", "versionToken", "metadataLocation",
    "warehouseLocation", "createdAt", "createdBy", "managedByService", "modifiedAt", "modifiedBy",
    "ownerAccountId", "format", "tableBucketId",
)


def _get_table(bucket_arn, namespace, table_name):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    key = _table_key(bucket_arn, namespace, table_name)
    table = _tables.get(key)
    if not table:
        return error_response_json("NotFoundException", f"Table {table_name} not found", 404)
    return json_response({k: table[k] for k in _TABLE_FIELDS if table.get(k) is not None})


def _delete_table(bucket_arn, namespace, table_name):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    key = _table_key(bucket_arn, namespace, table_name)
    if key not in _tables:
        return error_response_json("NotFoundException", f"Table {table_name} not found", 404)
    del _tables[key]
    return 204, {}, b""  # AWS answers 204 No Content on the deletes


def _get_table_metadata_location(bucket_arn, namespace, table_name):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    key = _table_key(bucket_arn, namespace, table_name)
    table = _tables.get(key)
    if not table:
        return error_response_json("NotFoundException", f"Table {table_name} not found", 404)
    # Tables made before tokens were kept (or by CloudFormation) get one on first read.
    out = {"versionToken": table.setdefault("versionToken", new_uuid()[:8]), "metadataLocation": table.get("metadataLocation"),
           "warehouseLocation": table.get("warehouseLocation")}
    return json_response({k: v for k, v in out.items() if v is not None})


def _update_table_metadata_location(bucket_arn, namespace, table_name, data):
    raw_bucket_arn = bucket_arn
    bucket_arn = _existing_bucket_arn(bucket_arn)
    if not bucket_arn:
        return _bucket_not_found(raw_bucket_arn)
    key = _table_key(bucket_arn, namespace, table_name)
    table = _tables.get(key)
    if not table:
        return error_response_json("NotFoundException", f"Table {table_name} not found", 404)
    if data.get("versionToken") != table.setdefault("versionToken", new_uuid()[:8]):
        return error_response_json("ConflictException", "The version token does not match the current version", 409)
    new_loc = data.get("metadataLocation", "")
    table["metadataLocation"] = new_loc
    table["modifiedAt"], table["modifiedBy"] = now_iso(), get_account_id()
    table["versionToken"] = new_uuid()[:8]
    return json_response({
        "name": table_name,
        "tableARN": table["tableARN"],
        "namespace": table["namespace"],
        "versionToken": table["versionToken"],
        "metadataLocation": new_loc,
    })


# ── Iceberg REST catalog (data plane for Spark) ───────────


_TABLE_BUCKET_ARN_RE = re.compile(r"arn:aws[\w-]*:s3tables:[\w-]+:\d{12}:bucket/[a-z0-9-]+")


def _iceberg_config(query_params=None, headers=None):
    warehouse = ""
    if query_params:
        warehouse = query_params.get("warehouse", "")
        if isinstance(warehouse, list):
            warehouse = warehouse[0] if warehouse else ""
    s3_endpoint = _reachable_s3_endpoint(headers)
    # S3 connection properties go in ``defaults`` so a client that already
    # supplies them (e.g. a Spark job with its own s3.endpoint pointing at
    # host.docker.internal) is not overridden. Iceberg REST spec: ``defaults``
    # are used only when the client has no value; ``overrides`` always win.
    defaults = {
        "client.region": get_region(),
        "s3.endpoint": s3_endpoint,
        "s3.access-key-id": _vended_access_key(),
        "s3.secret-access-key": "test",
        "s3.path-style-access": "true",
    }
    overrides = {}
    if ":s3tablescatalog/" in warehouse:
        overrides["prefix"] = warehouse
    elif _TABLE_BUCKET_ARN_RE.fullmatch(warehouse):
        defaults.update({
            "write.object-storage.partitioned-paths": "false",
            "s3.delete-enabled": "false",
            "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            "write.object-storage.enabled": "true",
            "prefix": quote(warehouse, safe=""),
            "rest-metrics-reporting-enabled": "false",
        })
    else:
        return _iceberg_error("The specified table bucket ARN is not valid.", "bad_request", 400)
    return json_response({"defaults": defaults, "overrides": overrides})


def _resolve_container_ip():
    """Return our own container IP on the Docker network, or None.

    This is the address a sibling container (e.g. a Glue Spark job) can use
    to reach MiniStack. Cached after the first successful resolution.
    """
    if hasattr(_resolve_container_ip, "_cached"):
        return _resolve_container_ip._cached
    ip = os.environ.get("MINISTACK_HOST", "")
    if ip and ip not in ("localhost", "127.0.0.1", "host.docker.internal"):
        _resolve_container_ip._cached = ip
        return ip
    try:
        import docker
        client = docker.from_env()
        hostname = os.environ.get("HOSTNAME", "")
        if hostname:
            container = client.containers.get(hostname)
            container.reload()
            nets = container.attrs.get("NetworkSettings", {}).get("Networks", {})
            for net_info in nets.values():
                addr = net_info.get("IPAddress", "")
                if addr:
                    _resolve_container_ip._cached = addr
                    return addr
    except Exception:
        pass
    _resolve_container_ip._cached = None
    return None


def _vended_access_key():
    """The caller's account as the vended access key, so a client's data reads and
    writes stay in that account; the default account keeps ``test``."""
    account = get_account_id()
    return "test" if account == os.environ.get("MINISTACK_ACCOUNT_ID", "000000000000") else account


def _reachable_s3_endpoint(headers=None):
    """The S3 endpoint handed to Iceberg clients in /v1/config and LoadTable (S3FileIO builds its client from it):
    the address the caller reached MiniStack at, so a host client gets localhost:<published port> and a sibling
    container its in-network name; without a Host header, the container IP, else the gateway URL."""
    from ministack.core import tls as _tls
    scheme = "https" if _tls.use_ssl_enabled() else "http"
    host = (headers or {}).get("host", "")
    if host and "amazonaws.com" not in host:
        return f"{scheme}://{host}"
    resolved = _resolve_container_ip()
    if resolved:
        return f"{scheme}://{resolved}:{_GATEWAY_PORT}"
    return _gateway_url()


def _iceberg_error(message, exc_type, code):
    """Iceberg REST catalog error envelope, per the Iceberg REST OpenAPI
    ``ErrorModel`` (``{"error": {"message", "type", "code"}}``). This is the
    shape spec-compliant REST clients (DuckDB, Spark, Trino) require, and is
    distinct from the AWS ``{"__type", "message"}`` shape the S3 Tables control
    plane returns. Clients decide on the 404, so loadTable and loadNamespace can
    answer AWS's own types (``no_such_table``, ``no_such_namespace``)."""
    body = json.dumps({"error": {"message": message, "type": exc_type, "code": code}}).encode("utf-8")
    return code, {"Content-Type": "application/json"}, body


def _bucket_scope_from_prefix(prefix: str):
    """The table bucket a REST {prefix} names. "For S3 Tables the REST path
    {prefix} is always your url-encoded table bucket ARN"; the Glue form is
    ``{account}:s3tablescatalog/{bucket}``. Anything else is unscoped."""
    if prefix.startswith("arn:") and ":bucket/" in prefix:
        return prefix
    if ":s3tablescatalog/" in prefix:
        return prefix.split(":s3tablescatalog/", 1)[1]
    return None


def _in_bucket(bucket_arn: str, bucket_filter) -> bool:
    if not bucket_filter:
        return True
    if bucket_filter.startswith("arn:"):
        return bucket_arn == bucket_filter
    return bucket_arn.endswith("/" + bucket_filter)


def _iceberg_allows_cross_region(headers, query_params=None):
    """Whether a call names no signing region; under AUTH any call that names a key is held to its region, as checks are."""
    from ministack.app import AUTH
    from ministack.core.router import extract_access_key_id

    if AUTH and extract_access_key_id(headers, query_params or {}):
        return False
    return _SIGV4_CREDENTIAL_REGION_RE.search(headers.get("authorization", "")) is None


def _iceberg_list_namespaces(allow_cross_region, bucket_filter=None):
    result = []
    for ns in _iceberg_values(
            _namespaces, lambda ns: _in_bucket(ns.get("tableBucketARN", ""), bucket_filter), allow_cross_region):
        result.append(ns.get("namespace", []))
    return json_response({"namespaces": result})


def _iceberg_create_namespace(data, allow_cross_region, bucket_filter=None):
    """POST /iceberg/v1/namespaces — Iceberg REST createNamespace.

    Delegates to the control-plane CreateNamespace, which stores the record.
    The Iceberg REST spec returns the namespace and its properties on success,
    and AlreadyExistsException (409) when the namespace exists.
    """
    ns_list = data.get("namespace", [])
    ns_name = ns_list[0] if isinstance(ns_list, list) and ns_list else data.get("namespace", "")
    if not ns_name:
        return _iceberg_error("namespace is required", "BadRequestException", 400)
    # Find the table bucket to create the namespace in. When the prefix
    # carries a bucket filter (from the /v1/config warehouse), use that;
    # otherwise fall back to the first visible bucket.
    buckets = _iceberg_values(
        _table_buckets, lambda b: _in_bucket(b.get("arn", ""), bucket_filter), allow_cross_region)
    if not buckets:
        return _iceberg_error("No table bucket found", "NoSuchNamespaceException", 404)
    bucket = buckets[0]
    bucket_arn = bucket.get("arn", "")
    # Check if namespace already exists.
    existing = _iceberg_values(
        _namespaces,
        lambda ns: _namespace_name(ns) == ns_name and ns.get("tableBucketARN") == bucket_arn,
        allow_cross_region)
    if existing:
        return _iceberg_error(
            f"Namespace already exists: {ns_name}", "AlreadyExistsException", 409)
    _create_namespace(bucket_arn, {"namespace": [ns_name]})
    return json_response({"namespace": [ns_name], "properties": data.get("properties", {})})


def _iceberg_namespaces(namespace, allow_cross_region, bucket_filter=None):
    return _iceberg_values(
        _namespaces,
        lambda ns: _namespace_name(ns) == namespace and _in_bucket(ns.get("tableBucketARN", ""), bucket_filter),
        allow_cross_region)


def _iceberg_tables(namespace, table_name, allow_cross_region, bucket_filter=None):
    return _iceberg_values(
        _tables,
        lambda table: (_namespace_name(table) == namespace and table["name"] == table_name
                       and _in_bucket(table.get("tableBucketARN", ""), bucket_filter)),
        allow_cross_region)


def _iceberg_get_namespace(namespace, allow_cross_region, bucket_filter=None):
    if _iceberg_namespaces(namespace, allow_cross_region, bucket_filter):
        return json_response({"namespace": [namespace], "properties": {}})
    return _iceberg_error("The specified namespace does not exist.", "no_such_namespace", 404)


# dropTable, dropNamespace and HEAD below follow responses recorded on AWS (us-east-1, an
# Organizations member account, 2026-10-30).
def _iceberg_head_namespace(namespace, allow_cross_region, bucket_filter=None):
    return (204 if _iceberg_namespaces(namespace, allow_cross_region, bucket_filter) else 404), {}, b""


def _iceberg_drop_namespace(namespace, allow_cross_region, bucket_filter=None):
    """DELETE .../namespaces/{ns}: AWS refuses a namespace that still holds tables."""
    matches = _iceberg_namespaces(namespace, allow_cross_region, bucket_filter)
    if not matches:
        return _iceberg_error("The specified namespace does not exist.", "no_such_namespace", 404)
    bucket_arn = matches[0]["tableBucketARN"]
    if _iceberg_values(
            _tables,
            lambda table: _namespace_name(table) == namespace and table.get("tableBucketARN") == bucket_arn,
            allow_cross_region):
        return _iceberg_error("The namespace that you tried to delete is not empty.", "namespace_not_empty", 400)
    _pop_bucket_region_value(_namespaces, bucket_arn, _ns_key(bucket_arn, namespace))
    return 204, {}, b""


def _iceberg_drop_table(namespace, table_name, purge, allow_cross_region, bucket_filter=None):
    """DELETE .../namespaces/{ns}/tables/{table}: S3 Tables only drops a table with a purge, and says so
    before it looks the table up. A purge removes the table's files, so a table created again under the
    same name starts empty."""
    if not purge:
        return _iceberg_error(
            "DropTable operation failed. S3 Tables only supports dropping tables with purge enabled.",
            "purge_enabled", 400)
    if not _iceberg_namespaces(namespace, allow_cross_region, bucket_filter):
        return _iceberg_error("The specified namespace does not exist.", "no_such_namespace", 404)
    matches = _iceberg_tables(namespace, table_name, allow_cross_region, bucket_filter)
    if not matches:
        return _iceberg_error("The specified table does not exist.", "no_such_table", 404)
    bucket_arn = matches[0]["tableBucketARN"]
    _pop_bucket_region_value(_tables, bucket_arn, _table_key(bucket_arn, namespace, table_name))
    # The metadata and data files live under the table's prefix in the bucket that commits write to.
    import ministack.services.s3 as _s3

    bucket_name = bucket_arn.rsplit("/", 1)[-1]
    bucket = _s3._ensure_bucket(bucket_name)
    if bucket:
        prefix = f"{namespace}/{table_name}/"
        for key in [k for k in bucket.get("objects", {}) if k.startswith(prefix)]:
            _s3._delete_object(bucket_name, key)
    return 204, {}, b""


def _iceberg_list_tables(namespace, allow_cross_region, bucket_filter=None):
    def _pred(table):
        if _namespace_name(table) != namespace:
            return False
        return _in_bucket(table.get("tableBucketARN", ""), bucket_filter)

    result = []
    for table in _iceberg_values(_tables, _pred, allow_cross_region):
        result.append({"namespace": [namespace], "name": table["name"]})
    return json_response({"identifiers": result})


def _current_iceberg_metadata(table):
    """(metadata, location) as a reader sees it: the newest metadata.json in
    the table's metadata directory on S3, else the in-memory copy. Writers
    like DuckDB commit by writing metadata.json straight to S3, so both
    LoadTable and a REST commit must start from this, or a commit lands on a
    stale base."""
    metadata = table.get("_iceberg_metadata", {})
    meta_loc = table.get("metadataLocation")
    # A table created without metadata has no location yet; writers still put files under its warehouse.
    probe = meta_loc or f"{table.get('warehouseLocation', '')}/metadata/"
    if probe.startswith("s3://"):
        try:
            import ministack.services.s3 as _s3

            rest = probe[len("s3://") :]
            bkt, key = rest.split("/", 1)
            meta_dir = "/".join(key.split("/")[:-1]) + "/"
            bucket_data = _s3._ensure_bucket(bkt)
            if bucket_data:
                meta_files = [
                    k for k in bucket_data.get("objects", {})
                    if k.startswith(meta_dir) and k.endswith(".metadata.json")
                ]
                if meta_files:
                    # Order vN.metadata.json numerically: lexically v10 sorts
                    # before v2. Spark-style zero-padded names all map to -1
                    # and keep their lexical order.
                    from ministack.services.glue import _metadata_version_from_location

                    meta_files.sort()
                    meta_files.sort(key=_metadata_version_from_location)
                    latest_key = meta_files[-1]
                    raw = _s3._get_object_data(bkt, latest_key)
                    if raw:
                        return json.loads(raw), f"s3://{bkt}/{latest_key}"
        except Exception:
            pass  # fall back to in-memory
    return metadata, meta_loc


class IcebergCommitFailed(Exception):
    """An Iceberg REST commit requirement did not hold (HTTP 409)."""


def _iceberg_main_ref(metadata, name):
    refs = metadata.get("refs") or {}
    if name in refs:
        return refs[name]
    current = metadata.get("current-snapshot-id")
    if name == "main" and current not in (None, -1):
        return {"snapshot-id": current, "type": "branch"}
    return None


def _check_iceberg_requirements(metadata, requirements, staged=False):
    """Iceberg UpdateRequirement semantics; messages as in the reference
    implementation (org.apache.iceberg.UpdateRequirement)."""
    def check(actual, expected, what):
        if expected != actual:
            raise IcebergCommitFailed(f"Requirement failed: {what} changed: expected id {expected} != {actual}")

    for req in requirements or []:
        kind = req.get("type", "")
        if kind == "assert-create":
            if not staged:
                raise IcebergCommitFailed("Requirement failed: table already exists")
        if kind == "assert-table-uuid":
            uuid = req.get("uuid", "")
            if uuid.lower() != str(metadata.get("table-uuid", "")).lower():
                raise IcebergCommitFailed(
                    f"Requirement failed: UUID does not match: expected {metadata.get('table-uuid')} != {uuid}")
        elif kind == "assert-ref-snapshot-id":
            name, expected = req.get("ref", "main"), req.get("snapshot-id")
            ref = _iceberg_main_ref(metadata, name)
            if ref is not None:
                kind_name = "tag" if ref.get("type") == "tag" else "branch"
                if expected is None:
                    raise IcebergCommitFailed(f"Requirement failed: {kind_name} {name} was created concurrently")
                if expected != ref.get("snapshot-id"):
                    raise IcebergCommitFailed(
                        f"Requirement failed: {kind_name} {name} has changed: "
                        f"expected id {expected} != {ref.get('snapshot-id')}")
            elif expected is not None:
                raise IcebergCommitFailed(
                    f"Requirement failed: branch or tag {name} is missing, expected {expected}")
        elif kind == "assert-last-assigned-field-id":
            check(metadata.get("last-column-id"), req.get("last-assigned-field-id"), "last assigned field id")
        elif kind == "assert-current-schema-id":
            check(metadata.get("current-schema-id"), req.get("current-schema-id"), "current schema")
        elif kind == "assert-last-assigned-partition-id":
            check(metadata.get("last-partition-id"), req.get("last-assigned-partition-id"),
                  "last assigned partition id")
        elif kind == "assert-default-spec-id":
            check(metadata.get("default-spec-id"), req.get("default-spec-id"), "default partition spec")
        elif kind == "assert-default-sort-order-id":
            check(metadata.get("default-sort-order-id"), req.get("default-sort-order-id"), "default sort order")


def _iceberg_load_table(namespace, table_name, allow_cross_region, bucket_filter=None, headers=None):
    def _pred(table):
        if _namespace_name(table) != namespace or table["name"] != table_name:
            return False
        return _in_bucket(table.get("tableBucketARN", ""), bucket_filter)

    matches = _iceberg_values(_tables, _pred, allow_cross_region)
    if matches:
        table = matches[0]
        metadata, meta_loc = _current_iceberg_metadata(table)
        return json_response(
            {
                "metadata-location": meta_loc,
                "metadata": metadata,
                "config": {
                    "s3.endpoint": _reachable_s3_endpoint(headers),
                    "s3.access-key-id": _vended_access_key(),
                    "s3.secret-access-key": "test",
                    "s3.path-style-access": "true",
                    "s3.region": get_region(),
                    "client.region": get_region(),
                },
            }
        )
    return _iceberg_error("The specified table does not exist.", "no_such_table", 404)


def _apply_iceberg_updates(metadata, updates):
    """Apply a list of Iceberg REST commit ``updates`` to a table ``metadata``
    dict in place. Shared by the S3 Tables and Glue Data Catalog Iceberg REST
    catalogs so both apply commits (from DuckDB, Spark, ...) identically."""
    for update in updates:
        action = update.get("action", "")
        if action == "add-snapshot":
            snapshot = update.get("snapshot", {})
            snapshots = metadata.setdefault("snapshots", [])
            if any(s.get("snapshot-id") == snapshot.get("snapshot-id") for s in snapshots):
                raise ValueError(f"Snapshot already exists for id: {snapshot.get('snapshot-id')}")
            last = metadata.get("last-sequence-number", 0)
            seq = snapshot.get("sequence-number")
            # Iceberg TableMetadata.addSnapshot: on v2+ a snapshot with a
            # parent must be newer than the table, and the table's
            # last-sequence-number becomes the snapshot's own number.
            if (int(metadata.get("format-version", 2)) > 1 and seq is not None
                    and seq <= last and snapshot.get("parent-snapshot-id") is not None):
                raise ValueError(
                    f"Cannot add snapshot with sequence number {seq} older than last sequence number {last}")
            snapshots.append(snapshot)
            metadata["current-snapshot-id"] = snapshot.get("snapshot-id", -1)
            metadata["last-updated-ms"] = int(time.time() * 1000)
            metadata["last-sequence-number"] = seq if seq is not None else last + 1
        elif action == "set-snapshot-ref":
            metadata.setdefault("refs", {})[update.get("ref-name", "main")] = {
                "snapshot-id": update.get("snapshot-id", -1),
                "type": update.get("type", "branch"),
            }
        elif action == "add-schema":
            new_schema = update.get("schema", {})
            existing = metadata.setdefault("schemas", [])
            # Idempotent by schema-id: a client re-declaring its current,
            # unchanged schema on every write (Spark does this) must not pile
            # up a second entry with the same id -- Iceberg's schemasById()
            # crashes on load with "Multiple entries with same key" if it does.
            if not any(s.get("schema-id") == new_schema.get("schema-id") for s in existing):
                existing.append(new_schema)
            # Advance last-column-id to the highest field ID in the new
            # schema, nested ids included, so a client allocating the next
            # column's ID (e.g. DuckDB or Trino ADD COLUMN) doesn't collide.
            metadata["last-column-id"] = max(
                metadata.get("last-column-id", 0), _highest_field_id(new_schema.get("fields", []))
            )
        elif action == "set-current-schema":
            schema_id = update.get("schema-id", 0)
            if schema_id == -1:
                # -1 means "the schema added earlier in this commit".
                ids = [s.get("schema-id", 0) for s in metadata.get("schemas", [])]
                schema_id = max(ids) if ids else 0
            metadata["current-schema-id"] = schema_id
        elif action in ("add-spec", "add-partition-spec"):
            # "add-spec" is the Iceberg REST spec's action name (what
            # duckdb-iceberg sends); "add-partition-spec" is a non-standard
            # alias some hand-rolled callers use. Accept both.
            new_spec = update.get("spec", {})
            specs = metadata.setdefault("partition-specs", [])
            # Idempotent by spec-id, for the same reason as add-schema above.
            if not any(s.get("spec-id") == new_spec.get("spec-id") for s in specs):
                specs.append(new_spec)
        elif action == "set-default-spec":
            spec_id = update.get("spec-id", 0)
            if spec_id == -1:
                ids = [s.get("spec-id", 0) for s in metadata.get("partition-specs", [])]
                spec_id = max(ids) if ids else 0
            metadata["default-spec-id"] = spec_id
        elif action == "add-sort-order":
            new_order = update.get("sort-order", {})
            orders = metadata.setdefault("sort-orders", [])
            # Idempotent by order-id, for the same reason as add-schema above.
            if not any(o.get("order-id") == new_order.get("order-id") for o in orders):
                orders.append(new_order)
        elif action == "set-default-sort-order":
            order_id = update.get("sort-order-id", 0)
            if order_id == -1:
                ids = [o.get("order-id", 0) for o in metadata.get("sort-orders", [])]
                order_id = max(ids) if ids else 0
            metadata["default-sort-order-id"] = order_id
        elif action == "upgrade-format-version":
            # Iceberg REST UpgradeFormatVersionUpdate (what Spark commits for
            # a format-version table property on an existing table). Upgrades
            # only: Iceberg refuses downgrades, and S3 Tables supports the
            # format up to v3. Re-asserting the current version is a no-op.
            requested = int(update.get("format-version", 0))
            current = int(metadata.get("format-version", 2))
            if requested < current:
                raise ValueError(f"Cannot downgrade v{current} table to v{requested}")
            if requested > 3:
                raise ValueError(
                    f"Cannot upgrade table to unsupported format version: v{requested} (supported: v3)")
            metadata["format-version"] = requested
        elif action == "set-properties":
            metadata.setdefault("properties", {}).update(update.get("updates", {}))
        elif action == "remove-properties":
            for r in update.get("removals", []):
                metadata.get("properties", {}).pop(r, None)
        elif action == "set-location":
            metadata["location"] = update.get("location", "")


def _iceberg_commit_table(namespace, table_name, data, allow_cross_region, bucket_filter=None):
    def _pred(table):
        if _namespace_name(table) != namespace or table["name"] != table_name:
            return False
        return _in_bucket(table.get("tableBucketARN", ""), bucket_filter)

    matches = _iceberg_values(_tables, _pred, allow_cross_region)
    if matches:
        table = matches[0]
        # Stage the commit on a copy of the metadata a reader sees: a refused
        # update must not leave the earlier updates applied (an Iceberg
        # commit is atomic), and a stale base would desynchronize sequence
        # numbers from what LoadTable served.
        base, _ = _current_iceberg_metadata(table)
        metadata = copy.deepcopy(base)
        try:
            _check_iceberg_requirements(metadata, data.get("requirements", []), staged=table.get("_staged", False))
            _apply_iceberg_updates(metadata, data.get("updates", []))
        except IcebergCommitFailed as exc:
            return _iceberg_error(str(exc), "CommitFailedException", 409)
        except ValueError as exc:
            return _iceberg_error(str(exc), "BadRequestException", 400)
        table["_staged"] = False
        table["_iceberg_metadata"] = metadata

        table["_metadata_version"] = table.get("_metadata_version", 0) + 1
        v = table["_metadata_version"]
        bucket_name = table.get("tableBucketARN", "").rsplit("/", 1)[-1]
        new_loc = f"s3://{bucket_name}/{namespace}/{table_name}/metadata/v{v}.metadata.json"
        table["metadataLocation"] = new_loc
        table["modifiedAt"] = now_iso()
        _write_metadata_file(new_loc, metadata)
        return json_response({"metadata-location": new_loc, "metadata": metadata})

    return _iceberg_error(f"Table {namespace}.{table_name} not found", "NoSuchTableException", 404)


def _iceberg_create_table(namespace, data, allow_cross_region, bucket_filter=None):
    # S3 Tables requires stage-create, which the Iceberg REST spec leaves optional.
    if data.get("stage-create") is None:
        return _iceberg_error("stage-create is a required field and cannot be null", "required_field_is_null", 400)
    table_name = data.get("name", "")
    schema = data.get("schema", {})
    bucket_arn = None
    matches = _iceberg_values(
        _namespaces,
        lambda ns: _namespace_name(ns) == namespace and _in_bucket(ns.get("tableBucketARN", ""), bucket_filter),
        allow_cross_region)
    if matches:
        bucket_arn = matches[0].get("tableBucketARN")
    if not bucket_arn:
        return _iceberg_error(f"Namespace {namespace} not found", "NoSuchNamespaceException", 404)

    # createTable is not idempotent: a create for a table that already exists is
    # a 409, matching the Iceberg REST spec and the S3 Tables control plane. A
    # resent create must not silently replace the table (wiping its snapshots).
    key = _table_key(bucket_arn, namespace, table_name)
    if key in _tables:
        return _iceberg_error(f"Table already exists: {namespace}.{table_name}", "AlreadyExistsException", 409)

    schema_fields = [
        {
            "name": f.get("name", ""),
            "type": f.get("type", "string") if isinstance(f.get("type"), str) else "string",
            "required": f.get("required", False),
        }
        for f in schema.get("fields", [])
    ]

    bucket_name = bucket_arn.rsplit("/", 1)[-1]
    # S3 Tables assigns the location; a client's, null or not, is ignored.
    location = f"s3://{bucket_name}/{namespace}/{table_name}"
    iceberg_metadata = _initial_iceberg_metadata(table_name, schema_fields, location)
    # Honor a format-version from the client's request or properties.
    fmt_ver = data.get("format-version") or data.get("properties", {}).get("format-version")
    if fmt_ver is not None:
        iceberg_metadata["format-version"] = int(fmt_ver)
    ids = {}
    if schema:
        # Field ids are renumbered from 1, and the partition spec and sort order follow.
        fields, ids = _assign_fresh_ids(schema.get("fields", []))
        iceberg_metadata["schemas"] = [{**schema, "fields": fields}]
        iceberg_metadata["last-column-id"] = _highest_field_id(fields)

    def remap(spec_fields):
        return [{**f, "source-id": ids.get(f.get("source-id"), f.get("source-id"))} for f in spec_fields]

    partition_spec = data.get("partition-spec")
    if partition_spec:
        partition_spec = {**partition_spec, "fields": remap(partition_spec.get("fields", []))}
        iceberg_metadata["partition-specs"] = [partition_spec]
        iceberg_metadata["default-spec-id"] = partition_spec.get("spec-id", 0)
        iceberg_metadata["last-partition-id"] = max(
            [999, *(f.get("field-id", 0) for f in partition_spec["fields"])])
    write_order = data.get("write-order")
    if write_order and write_order.get("fields"):
        write_order = {**write_order, "fields": remap(write_order["fields"])}
        iceberg_metadata["sort-orders"] = [write_order]
        iceberg_metadata["default-sort-order-id"] = write_order.get("order-id", 1)
    metadata_location = f"s3://{bucket_name}/{namespace}/{table_name}/metadata/v0.metadata.json"
    arn = _table_arn(bucket_arn, namespace, table_name)

    table = {
        "name": table_name,
        "tableARN": arn,
        "namespace": [namespace],
        "tableBucketARN": bucket_arn,
        "format": "ICEBERG",
        "createdAt": now_iso(),
        "modifiedAt": now_iso(),
        "ownerAccountId": get_account_id(),
        "metadataLocation": metadata_location,
        "warehouseLocation": location,
        "_iceberg_metadata": iceberg_metadata,
        "_metadata_version": 0,
        "_schema_fields": schema_fields,
        # A staged create (stage-create) exists only once its first commit,
        # which carries assert-create, lands.
        "_staged": bool(data.get("stage-create")),
    }
    _set_bucket_region_value(_tables, bucket_arn, key, table)
    return json_response({"metadata-location": metadata_location, "metadata": iceberg_metadata})


# ── Iceberg REST router ───────────────────────────────────


def _unknown_operation():
    return 404, {"Content-Type": "application/xml"}, b"<UnknownOperationException/>"


# Iceberg REST calls on a namespace or table -> the s3tables actions they need, in order.
_ICEBERG_NAMESPACE_ACTIONS = {
    (0, "GET"): "ListNamespaces",
    (0, "POST"): "CreateNamespace",
    (1, "GET"): "GetNamespace",
    (1, "HEAD"): "GetNamespace",
    (1, "DELETE"): "DeleteNamespace",
}
_ICEBERG_TABLE_ACTIONS = {
    (2, "GET"): ("ListTables",),
    (2, "POST"): ("CreateTable", "PutTableData"),
    (3, "GET"): ("GetTableMetadataLocation", "GetTableData"),
    (3, "POST"): ("UpdateTableMetadataLocation", "PutTableData", "GetTableData"),
    (3, "DELETE"): ("DeleteTable",),
    (3, "HEAD"): ("GetTable",),
}
_ICEBERG_BUCKET_ACTIONS = frozenset({"ListTables", "CreateTable"})
_TABLE_BUCKET_CATALOG_RE = re.compile(r"\d{12}:s3tablescatalog/([a-z0-9-]+)")


def _iceberg_route(method, path):
    """The route the Iceberg REST router reads from a path: (route, raw {prefix} segments, raw segments after it)."""
    parts = [p for p in path.strip("/").split("/") if p]
    if parts[1:2] == ["v1"] and parts[2:] == ["config"] and method == "GET":
        return "config", [], []
    if parts[1:2] == ["v1"] and method == "POST" and "transactions" in parts[2:]:
        index = parts.index("transactions", 2)
        return "transactions", parts[2:index], parts[index + 1:]
    if "namespaces" in parts[2:]:
        index = parts.index("namespaces", 2)
        return "namespaces", parts[2:index], parts[index + 1:]
    if method == "POST" and len(parts) > 3 and parts[-2:] == ["tables", "rename"]:
        return "rename", parts[2:-2], []
    return None


def _iceberg_change_identifier(change):
    """The namespace and table name a transactions/commit table change names, read as the commit reads them."""
    ident = change.get("identifier", {})
    ns = ident.get("namespace", [""])
    return (ns[0] if isinstance(ns, list) else ns), ident.get("name", "")


def iceberg_iam_checks(method, path, body, query_params):
    """The s3tables actions an Iceberg REST call on a table bucket needs, with resources, in AWS's order; else None."""
    route = _iceberg_route(method, path)
    if not route:
        return None
    kind, prefix, rest = route
    if kind == "config":
        warehouse = query_params.get("warehouse", "") if query_params else ""
        warehouse = (warehouse[0] if warehouse else "") if isinstance(warehouse, list) else warehouse
        bucket_arn = _iceberg_bucket_arn(warehouse)
        # getConfig serves any account:s3tablescatalog/ warehouse; one that names no bucket needs it on every bucket.
        if bucket_arn != "*" or ":s3tablescatalog/" in warehouse:
            return [("s3tables:GetTableBucket", bucket_arn)]
        return None
    bucket_arn = _iceberg_bucket_arn(unquote("/".join(prefix)))
    if bucket_arn == "*":
        return None
    if kind == "rename":
        try:
            source = json.loads(body or b"{}").get("source") or {}
            namespace, name = source.get("namespace") or [""], source.get("name", "")
        except (ValueError, AttributeError):
            namespace, name = [""], ""
        namespace = namespace[0] if isinstance(namespace, list) else namespace
        return [("s3tables:RenameTable", _iceberg_table_arn(bucket_arn, namespace, name))]
    if kind == "transactions":
        # Each table change is an updateTable; a body whose changes cannot be read needs them on every resource.
        try:
            data = json.loads(body) if body else {}
            tables = [_iceberg_change_identifier(change) for change in data.get("table-changes", [])]
        except (ValueError, TypeError, AttributeError, IndexError):
            tables = []
        arns = [_iceberg_table_arn(bucket_arn, ns, name) for ns, name in tables] or ["*"]
        return [(f"s3tables:{name}", arn) for arn in arns for name in _ICEBERG_TABLE_ACTIONS[3, "POST"]]
    if len(rest) < 2:
        action = _ICEBERG_NAMESPACE_ACTIONS.get((len(rest), method))
        return [(f"s3tables:{action}", bucket_arn)] if action else None
    if rest[1] != "tables" or len(rest) > 3:
        return None
    table_arn = _iceberg_table_arn(bucket_arn, rest[0], rest[2] if len(rest) == 3 else "")
    names = _ICEBERG_TABLE_ACTIONS.get((len(rest), method), ())
    return [(f"s3tables:{name}", bucket_arn if name in _ICEBERG_BUCKET_ACTIONS else table_arn)
            for name in names] or None


def iceberg_lacks_prefix(method, path):
    """Whether an Iceberg REST route leaves out the table bucket {prefix}, which the router answers 404 unread."""
    route = _iceberg_route(method, path)
    return bool(route) and route[0] != "config" and not route[1]


def iceberg_prefix_error(method, path):
    """The 400 for a route whose {prefix} names no table bucket, which AWS answers before any policy check."""
    route = _iceberg_route(method, path)
    if not route or route[0] == "config" or not route[1]:
        return None
    prefix = unquote("/".join(route[1]))
    if _iceberg_bucket_arn(prefix) != "*":
        return None
    if _TABLE_BUCKET_ARN_RE.match(prefix):
        message = "The specified bucket name isn't valid. Specify a different bucket name, and then try again."
    else:
        message = "The specified table bucket ARN is not valid."
    status, headers, body = _iceberg_error(message, "bad_request", 400)
    return status, headers, b"" if method == "HEAD" else body


def _iceberg_bucket_arn(prefix):
    """The table bucket a {prefix} or warehouse names by its ARN or as account:s3tablescatalog/bucket, or '*'."""
    if _TABLE_BUCKET_ARN_RE.fullmatch(prefix):
        return prefix
    named = _TABLE_BUCKET_CATALOG_RE.fullmatch(prefix)
    return _bucket_arn(named.group(1)) if named else "*"


def _iceberg_table_arn(bucket_arn, namespace, name):
    """A table's ARN; AWS names table/* for a table that does not exist."""
    if bucket_arn == "*":
        return "*"
    table = _tables.get(_table_key(bucket_arn, namespace, name))
    return table["tableARN"] if table else f"{bucket_arn}/table/*"


async def _handle_iceberg_request(method, path, headers, body, query_params):
    parts = [p for p in path.strip("/").split("/") if p]
    allow_cross_region = _iceberg_allows_cross_region(headers, query_params)
    # parts: ["iceberg", "v1", ...]
    if len(parts) < 2:
        return None

    route = _iceberg_route(method, path)
    if route and route[0] == "config":
        return _iceberg_config(query_params, headers)

    # POST /iceberg/v1/transactions/commit — DuckDB atomic multi-table commit.
    # DuckDB prepends the /v1/config prefix (the warehouse) to every path, so
    # this arrives as /iceberg/v1/{prefix}/transactions/commit. Match on the
    # `transactions` segment wherever it lands, not a fixed position — otherwise
    # a prefixed commit is silently dropped and the delivery writes nothing.
    if route and route[0] == "transactions":
        data = json.loads(body) if body else {}
        if not route[1]:
            return _unknown_operation()
        tx_filter = _bucket_scope_from_prefix(unquote("/".join(route[1])))
        for change in data.get("table-changes", []):
            ns, tbl = _iceberg_change_identifier(change)
            result = _iceberg_commit_table(ns, tbl, change, allow_cross_region, tx_filter)
            if result and result[0] not in (200, 204):
                return result
        return json_response({})

    # Every route but /v1/config takes the {prefix}, which "for S3 Tables is
    # always your url-encoded table bucket ARN"; it can span several segments.
    if not route or route[0] != "namespaces":
        return None
    prefix, rest = route[1], route[2]  # rest: segments after "namespaces"
    if not prefix:
        return _unknown_operation()
    bucket_filter = _bucket_scope_from_prefix(unquote("/".join(prefix)))

    if len(rest) == 0 and method == "GET":
        return _iceberg_list_namespaces(allow_cross_region, bucket_filter)
    if len(rest) == 0 and method == "POST":
        data = json.loads(body) if body else {}
        return _iceberg_create_namespace(data, allow_cross_region, bucket_filter)
    if len(rest) == 1 and method == "GET":
        return _iceberg_get_namespace(rest[0], allow_cross_region, bucket_filter)
    if len(rest) == 1 and method == "HEAD":
        return _iceberg_head_namespace(rest[0], allow_cross_region, bucket_filter)
    if len(rest) == 1 and method == "DELETE":
        return _iceberg_drop_namespace(rest[0], allow_cross_region, bucket_filter)
    if len(rest) >= 2 and rest[1] == "tables":
        namespace = rest[0]
        table_rest = rest[2:]
        if len(table_rest) == 0:
            if method == "GET":
                return _iceberg_list_tables(namespace, allow_cross_region, bucket_filter)
            if method == "POST":
                data = json.loads(body) if body else {}
                return _iceberg_create_table(namespace, data, allow_cross_region, bucket_filter)
        if len(table_rest) == 1:
            table_name = table_rest[0]
            if method == "GET":
                return _iceberg_load_table(namespace, table_name, allow_cross_region, bucket_filter, headers)
            if method == "POST":
                data = json.loads(body) if body else {}
                return _iceberg_commit_table(namespace, table_name, data, allow_cross_region, bucket_filter)
            if method == "HEAD":
                found = _iceberg_tables(namespace, table_name, allow_cross_region, bucket_filter)
                return (204 if found else 404), {}, b""
            if method == "DELETE":
                purge = (query_params or {}).get("purgeRequested") or [""]
                purge = (purge[0] if isinstance(purge, list) else purge).lower() == "true"
                return _iceberg_drop_table(namespace, table_name, purge, allow_cross_region, bucket_filter)
    return None


# ── S3 Tables control plane REST router ────────────────────


async def handle_request(method, path, headers, body, query_params):
    # Iceberg REST catalog
    if path.startswith("/iceberg"):
        return await _handle_iceberg_request(method, path, headers, body, query_params)

    data = json.loads(body) if body else {}
    clean = path.rstrip("/")
    parts = [unquote(p) for p in clean.split("/") if p]

    # PUT /buckets -> CreateTableBucket
    # GET /buckets -> ListTableBuckets
    if parts == ["buckets"]:
        if method == "PUT":
            return _create_table_bucket(data)
        if method == "GET":
            return _list_table_buckets(query_params)

    # GET|DELETE /buckets/{arn...} -> GetTableBucket|DeleteTableBucket
    if len(parts) >= 2 and parts[0] == "buckets":
        arn = "/".join(parts[1:])
        if not arn.startswith("arn:"):
            arn = f"arn:aws:s3tables:{get_region()}:{get_account_id()}:bucket/{arn}"
        bucket_arn, sub = _split_arn_and_suffix("/".join(parts[1:]), "bucket")
        if sub:
            return _bucket_subresource(method, bucket_arn, sub.split("/"), data)
        if method == "GET":
            return _get_table_bucket(arn)
        if method == "DELETE":
            return _delete_table_bucket(arn)

    # PUT /namespaces/{arn...} -> CreateNamespace
    # GET /namespaces/{arn...} -> ListNamespaces
    # GET /namespaces/{arn...}/{namespace} -> GetNamespace
    # DELETE /namespaces/{arn...}/{namespace} -> DeleteNamespace
    if len(parts) >= 2 and parts[0] == "namespaces":
        # The ARN is URL-encoded and contains slashes, so we need to reconstruct it
        # Pattern: /namespaces/arn:aws:s3tables:region:account:bucket/name[/namespace]
        remaining = "/".join(parts[1:])
        # Try to split ARN from namespace: ARN ends at "bucket/name"
        # arn:aws:s3tables:region:account:bucket/bucketname
        arn, namespace = _split_arn_and_suffix(remaining, "bucket")
        if namespace:
            if method == "GET":
                return _get_namespace(arn, namespace)
            if method == "DELETE":
                return _delete_namespace(arn, namespace)
        else:
            if method == "PUT":
                return _create_namespace(arn, data)
            if method == "GET":
                return _list_namespaces(arn, query_params)

    # PUT /tables/{arn...}/{namespace} -> CreateTable
    # GET /tables/{arn...} -> ListTables
    # DELETE /tables/{arn...}/{namespace}/{name} -> DeleteTable
    # GET /tables/{arn...}/{namespace}/{name}/metadata-location -> GetTableMetadataLocation
    # PUT /tables/{arn...}/{namespace}/{name}/metadata-location -> UpdateTableMetadataLocation
    if len(parts) >= 2 and parts[0] == "tables":
        remaining = "/".join(parts[1:])
        arn, suffix = _split_arn_and_suffix(remaining, "bucket")
        if not suffix:
            # GET /tables/{arn} -> ListTables
            namespace = (
                query_params.get("namespace", [""])[0]
                if isinstance(query_params.get("namespace"), list)
                else query_params.get("namespace", "")
            )
            return _list_tables(arn, namespace or None, query_params)
        # suffix could be "namespace", "namespace/table", or "namespace/table/metadata-location"
        suffix_parts = suffix.split("/")
        if len(suffix_parts) == 1:
            # PUT /tables/{arn}/{namespace} -> CreateTable
            if method == "PUT":
                return _create_table(arn, suffix_parts[0], data)
        elif len(suffix_parts) == 2:
            # DELETE /tables/{arn}/{namespace}/{name}
            if method == "DELETE":
                return _delete_table(arn, suffix_parts[0], suffix_parts[1])
        elif len(suffix_parts) == 3 and suffix_parts[2] == "metadata-location":
            if method == "GET":
                return _get_table_metadata_location(arn, suffix_parts[0], suffix_parts[1])
            if method == "PUT":
                return _update_table_metadata_location(arn, suffix_parts[0], suffix_parts[1], data)
        elif len(suffix_parts) >= 3:
            return _table_subresource(method, arn, suffix_parts[0], suffix_parts[1], suffix_parts[2:], data)

    # POST|GET|DELETE /tag/{resourceArn} -> TagResource|ListTagsForResource|UntagResource
    if len(parts) >= 2 and parts[0] == "tag":
        return _tags_request(method, "/".join(parts[1:]), data, query_params)

    # GET /get-table?tableBucketARN=&namespace=&name= -> GetTable
    if parts == ["get-table"] and method == "GET":

        def _qp(name):
            v = (
                query_params.get(name, [""])[0]
                if isinstance(query_params.get(name), list)
                else query_params.get(name, "")
            )
            return v

        return _get_table(_qp("tableBucketARN"), _qp("namespace"), _qp("name"))

    return error_response_json("UnknownOperationException", f"Unknown S3Tables operation: {method} {path}", 400)


# ── Bucket and table sub-resources ──────────────────────────
# Defaults are the documented ones: SSE-S3, STANDARD storage, unreferenced file
# removal 3/10 days, compaction at 512 MB with the auto strategy, and snapshot
# management keeping 1 snapshot for up to 120 hours, all enabled.

_DEFAULT_ENCRYPTION = {"sseAlgorithm": "AES256"}
_DEFAULT_STORAGE_CLASS = {"storageClass": "STANDARD"}
_BUCKET_MAINTENANCE_DEFAULTS = {
    "icebergUnreferencedFileRemoval": {
        "status": "enabled",
        "settings": {"icebergUnreferencedFileRemoval": {"unreferencedDays": 3, "nonCurrentDays": 10}},
    },
}
_TABLE_MAINTENANCE_DEFAULTS = {
    "icebergCompaction": {
        "status": "enabled",
        "settings": {"icebergCompaction": {"targetFileSizeMB": 512, "strategy": "auto"}},
    },
    "icebergSnapshotManagement": {
        "status": "enabled",
        "settings": {"icebergSnapshotManagement": {"minSnapshotsToKeep": 1, "maxSnapshotAgeHours": 120}},
    },
}


def _no_content():
    return 204, {}, b""


def _maintenance_view(defaults, stored):
    view = copy.deepcopy(defaults)
    for kind, value in (stored or {}).items():
        merged = copy.deepcopy(view.get(kind, {}))
        if "status" in value:
            merged["status"] = value["status"]
        for setting, fields in (value.get("settings") or {}).items():
            merged.setdefault("settings", {}).setdefault(setting, {}).update(fields or {})
        view[kind] = merged
    return view


def _bucket_subresource(method, bucket_arn, sub, data):
    bucket = _find_bucket_by_arn(bucket_arn)
    if not bucket:
        return _bucket_not_found(bucket_arn)
    kind = sub[0]
    if kind == "encryption":
        if method == "GET":
            return json_response({"encryptionConfiguration": bucket.get("_encryption") or _DEFAULT_ENCRYPTION})
        if method == "PUT":
            bucket["_encryption"] = data.get("encryptionConfiguration")
            return json_response({})
        if method == "DELETE":
            bucket["_encryption"] = None
            return _no_content()
    if kind == "maintenance":
        if method == "GET":
            return json_response({
                "tableBucketARN": bucket["arn"],
                "configuration": _maintenance_view(_BUCKET_MAINTENANCE_DEFAULTS, bucket.get("_maintenance")),
            })
        if method == "PUT" and len(sub) == 2:
            bucket.setdefault("_maintenance", {})[sub[1]] = data.get("value") or {}
            return _no_content()
    if kind == "policy":
        if method == "GET":
            if not bucket.get("_policy"):
                return error_response_json("NotFoundException", "The specified bucket policy does not exist", 404)
            return json_response({"resourcePolicy": bucket["_policy"]})
        if method == "PUT":
            bucket["_policy"] = data.get("resourcePolicy")
            return json_response({})
        if method == "DELETE":
            bucket.pop("_policy", None)
            return _no_content()
    if kind == "storage-class":
        if method == "GET":
            return json_response({"storageClassConfiguration": bucket.get("_storageClass") or _DEFAULT_STORAGE_CLASS})
        if method == "PUT":
            bucket["_storageClass"] = data.get("storageClassConfiguration")
            return json_response({})
    if kind == "metrics":
        if method == "GET":
            if not bucket.get("_metricsId"):
                return error_response_json("NotFoundException", "The specified metrics configuration does not exist", 404)
            return json_response({"tableBucketARN": bucket["arn"], "id": bucket["_metricsId"]})
        if method == "PUT":
            bucket.setdefault("_metricsId", new_uuid())
            return _no_content()
        if method == "DELETE":
            bucket.pop("_metricsId", None)
            return _no_content()
    return error_response_json("UnknownOperationException", f"Unknown S3Tables operation: {method} {kind}", 400)


def _table_record(bucket_arn, namespace, name):
    existing = _existing_bucket_arn(bucket_arn)
    if not existing:
        return None, _bucket_not_found(bucket_arn)
    table = _tables.get(_table_key(existing, namespace, name))
    if not table:
        return None, error_response_json("NotFoundException", f"Table {name} not found", 404)
    return table, None


def _table_subresource(method, bucket_arn, namespace, name, sub, data):
    table, error = _table_record(bucket_arn, namespace, name)
    if error:
        return error
    bucket = _find_bucket_by_arn(table["tableBucketARN"]) or {}
    kind = sub[0]
    if kind == "encryption" and method == "GET":
        return json_response({"encryptionConfiguration": table.get("_encryption")
                              or bucket.get("_encryption") or _DEFAULT_ENCRYPTION})
    if kind == "storage-class" and method == "GET":
        return json_response({"storageClassConfiguration": table.get("_storageClass")
                              or bucket.get("_storageClass") or _DEFAULT_STORAGE_CLASS})
    if kind == "maintenance":
        if method == "GET":
            return json_response({
                "tableARN": table["tableARN"],
                "configuration": _maintenance_view(_TABLE_MAINTENANCE_DEFAULTS, table.get("_maintenance")),
            })
        if method == "PUT" and len(sub) == 2:
            table.setdefault("_maintenance", {})[sub[1]] = data.get("value") or {}
            return _no_content()
    if kind == "maintenance-job-status" and method == "GET":
        return json_response({"tableARN": table["tableARN"], "status": {
            job: {"status": "Not_Yet_Run"}
            for job in ("icebergCompaction", "icebergSnapshotManagement", "icebergUnreferencedFileRemoval")
        }})
    if kind == "policy":
        if method == "GET":
            if not table.get("_policy"):
                return error_response_json("NotFoundException", "The specified table policy does not exist", 404)
            return json_response({"resourcePolicy": table["_policy"]})
        if method == "PUT":
            table["_policy"] = data.get("resourcePolicy")
            return json_response({})
        if method == "DELETE":
            table.pop("_policy", None)
            return _no_content()
    if kind == "rename" and method == "PUT":
        return _rename_table(table, namespace, name, data)
    return error_response_json("UnknownOperationException", f"Unknown S3Tables operation: {method} {kind}", 400)


def _rename_table(table, namespace, name, data):
    bucket_arn = table["tableBucketARN"]
    new_namespace = data.get("newNamespaceName") or namespace
    new_name = data.get("newName") or name
    if not _namespaces.get(_ns_key(bucket_arn, new_namespace)):
        return error_response_json("NotFoundException", f"Namespace {new_namespace} not found", 404)
    new_key = _table_key(bucket_arn, new_namespace, new_name)
    if new_key in _tables:
        return error_response_json("ConflictException", f"Table {new_name} already exists", 409)
    token = data.get("versionToken")
    if token and token != table.get("versionToken"):
        return error_response_json("ConflictException", "The version token does not match the current version", 409)
    del _tables[_table_key(bucket_arn, namespace, name)]
    table["name"], table["namespace"] = new_name, [new_namespace]
    table["modifiedAt"], table["modifiedBy"] = now_iso(), get_account_id()
    table["versionToken"] = new_uuid()[:8]
    _tables[new_key] = table
    return _no_content()


def _tagged_record(resource_arn):
    bucket = _find_bucket_by_arn(resource_arn)
    if bucket and bucket["arn"] == resource_arn:
        return bucket
    for table in _tables.values():
        if table.get("tableARN") == resource_arn:
            return table
    return None


def _tags_request(method, resource_arn, data, query_params):
    record = _tagged_record(unquote(resource_arn))
    if record is None:
        return error_response_json("NotFoundException", f"Resource not found: {resource_arn}", 404)
    tags = record.setdefault("_tags", {})
    if method == "GET":
        return json_response({"tags": tags})
    if method == "POST":
        tags.update(data.get("tags") or {})
        return json_response({})
    if method == "DELETE":
        keys = query_params.get("tagKeys") or []
        for key in keys if isinstance(keys, list) else [keys]:
            tags.pop(key, None)
        return _no_content()
    return error_response_json("UnknownOperationException", f"Unknown S3Tables operation: {method} tag", 400)


def _split_arn_and_suffix(path_str, resource_type):
    """Split 'arn:aws:s3tables:region:account:bucket/name/extra/stuff' into (arn, 'extra/stuff').

    The ARN pattern is: arn:aws:s3tables:{region}:{account}:{resource_type}/{name}
    Everything after the resource name is the suffix.
    """
    # Find the ARN prefix pattern
    idx = path_str.find(f":{resource_type}/")
    if idx == -1:
        # Maybe the whole thing is an ARN with no suffix
        if f":{resource_type}/" in path_str or path_str.endswith(f":{resource_type}"):
            return path_str, ""
        return path_str, ""

    # arn:...:bucket/name — find the end of the bucket name
    after_type = path_str[idx + len(f":{resource_type}/") :]
    # The bucket name is the next segment before any '/'
    slash_idx = after_type.find("/")
    if slash_idx == -1:
        # No suffix, whole thing is the ARN
        return path_str, ""
    arn = path_str[: idx + len(f":{resource_type}/") + slash_idx]
    suffix = after_type[slash_idx + 1 :]
    return arn, suffix
