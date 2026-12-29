# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
RDS Data API Service Emulator.
REST-style JSON API (POST /Execute, /BeginTransaction, etc.)
Routes SQL to real database containers managed by the RDS service emulator.
"""

import asyncio
import json
import logging
import math
import re
import threading
import uuid

from ministack.core.arn import ArnParseError, is_arn, parse_arn
from ministack.core.concurrency import run_reentrant
from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
)

logger = logging.getLogger("rds-data")

_PG_ENGINES = ("postgres", "aurora-postgresql")

# Active transactions: txn_id -> {conn, engine, resourceArn, database, lock}
_transactions: dict = {}
_lock = threading.Lock()

# AWS documents 45 seconds, but on Aurora PostgreSQL pg_sleep(46) succeeds and longer calls end after 49.
STATEMENT_TIMEOUT_SECONDS = 49

# In-memory tracking for stub mode: remember databases/users created via SQL.
# Keyed by cluster identifier.
_stub_databases = AccountRegionScopedDict()   # cluster_id -> set of database names
_stub_users = AccountRegionScopedDict()       # cluster_id -> set of usernames
_stub_grants = AccountRegionScopedDict()      # cluster_id -> {username -> list of grant strings}


class _UnsupportedResult(Exception):
    """A result set the Data API refuses to return."""


def _error(code, message, status=400):
    return error_response_json(code, message, status)


def _transient_database_error(message):
    return _error("DatabaseUnavailableException", message, 504)


def _has_real_endpoint(instance):
    """Return true when RDS assigned an endpoint backed by a real container."""
    endpoint = instance.get("Endpoint", {})
    return (
        isinstance(endpoint, dict)
        and bool(endpoint.get("Port"))
        and bool(instance.get("_docker_container_id"))
    )


def _is_connection_error(exc):
    err_str = str(exc)
    return any(
        marker in err_str
        for marker in (
            "Can't connect",
            "Connection refused",
            "Connection reset",
            "timed out",
            "Name or service not known",
            "Temporary failure in name resolution",
        )
    )


def _stub_success():
    """Return a minimal successful ExecuteStatement response for mock environments."""
    return json_response({
        "numberOfRecordsUpdated": 0,
        "generatedFields": [],
        "records": [],
    })


def _stub_unsupported_sql_error(sql):
    return _error(
        "BadRequestException",
        f"Unsupported SQL in RDS Data API stub mode: {sql}",
    )


def _cluster_id_from_arn(resource_arn):
    """Return a stable, region-qualified key for per-cluster stub state."""
    try:
        spec = parse_arn(resource_arn)
    except ArnParseError:
        return resource_arn
    if spec.service == "rds":
        return f"{spec.account_id}:{spec.region}:{spec.resource}"
    return resource_arn


_CREATE_DB_RE = re.compile(
    r"CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)`?", re.IGNORECASE)
_CREATE_USER_RE = re.compile(
    r"CREATE\s+USER\s+(?:IF\s+NOT\s+EXISTS\s+)?'([^']+)'", re.IGNORECASE)
_DROP_USER_RE = re.compile(
    r"DROP\s+USER\s+(?:IF\s+EXISTS\s+)?'([^']+)'", re.IGNORECASE)
_DROP_DB_RE = re.compile(
    r"DROP\s+DATABASE\s+(?:IF\s+EXISTS\s+)?`?(\w+)`?", re.IGNORECASE)
_GRANT_RE = re.compile(
    r"(GRANT\s+.+?\s+TO\s+'([^']+)'.*)", re.IGNORECASE | re.DOTALL)
_REVOKE_RE = re.compile(
    r"REVOKE\s+.+?\s+FROM\s+'([^']+)'", re.IGNORECASE | re.DOTALL)
_SHOW_DATABASES_RE = re.compile(
    r"SHOW\s+DATABASES", re.IGNORECASE)
_SELECT_SCHEMATA_RE = re.compile(
    r"SELECT\s+schema_name\s+FROM\s+information_schema\.schemata", re.IGNORECASE)
_SELECT_USER_RE = re.compile(
    r"SELECT\s+.*FROM\s+mysql\.user\s+WHERE\s+User\s*=\s*'([^']+)'", re.IGNORECASE)
_SHOW_GRANTS_RE = re.compile(
    r"SHOW\s+GRANTS\s+FOR\s+'([^']+)'", re.IGNORECASE)


def _stub_execute(resource_arn, sql):
    """Handle SQL in stub mode: track creates, respond to queries."""
    cid = _cluster_id_from_arn(resource_arn)

    # Track CREATE DATABASE
    m = _CREATE_DB_RE.search(sql)
    if m:
        _stub_databases.setdefault(cid, set()).add(m.group(1))
        logger.info("Stub: tracked CREATE DATABASE %s on %s", m.group(1), cid)
        return _stub_success()

    # Track CREATE USER
    m = _CREATE_USER_RE.search(sql)
    if m:
        _stub_users.setdefault(cid, set()).add(m.group(1))
        logger.info("Stub: tracked CREATE USER %s on %s", m.group(1), cid)
        return _stub_success()

    # Track DROP USER
    m = _DROP_USER_RE.search(sql)
    if m:
        _stub_users.get(cid, set()).discard(m.group(1))
        _stub_grants.get(cid, {}).pop(m.group(1), None)
        logger.info("Stub: tracked DROP USER %s on %s", m.group(1), cid)
        return _stub_success()

    # Track DROP DATABASE
    m = _DROP_DB_RE.search(sql)
    if m:
        _stub_databases.get(cid, set()).discard(m.group(1))
        logger.info("Stub: tracked DROP DATABASE %s on %s", m.group(1), cid)
        return _stub_success()

    # Track GRANT
    m = _GRANT_RE.search(sql)
    if m:
        grant_str, username = m.group(1).strip(), m.group(2)
        _stub_grants.setdefault(cid, {}).setdefault(username, []).append(grant_str)
        logger.info("Stub: tracked GRANT for %s on %s", username, cid)
        return _stub_success()

    # Track REVOKE
    m = _REVOKE_RE.search(sql)
    if m:
        username = m.group(1)
        _stub_grants.get(cid, {}).pop(username, None)
        logger.info("Stub: tracked REVOKE for %s on %s", username, cid)
        return _stub_success()

    # Respond to SHOW DATABASES
    if _SHOW_DATABASES_RE.search(sql):
        dbs = _stub_databases.get(cid, set())
        # Always include system databases
        all_dbs = {"information_schema", "mysql", "performance_schema", "sys"} | dbs
        records = [[{"stringValue": db}] for db in sorted(all_dbs)]
        return json_response({
            "numberOfRecordsUpdated": 0,
            "generatedFields": [],
            "records": records,
        })

    # Respond to SELECT schema_name FROM information_schema.schemata ...
    if _SELECT_SCHEMATA_RE.search(sql):
        dbs = _stub_databases.get(cid, set())
        all_dbs = {"information_schema", "mysql", "performance_schema", "sys"} | dbs
        # Filter by WHERE clause if present
        in_match = re.search(r"WHERE\s+schema_name\s+IN\s*\(([^)]+)\)", sql, re.IGNORECASE)
        eq_match = re.search(r"WHERE\s+schema_name\s*=\s*'([^']+)'", sql, re.IGNORECASE)
        if in_match:
            requested = {s.strip().strip("'\"") for s in in_match.group(1).split(",")}
            matching = all_dbs & requested
        elif eq_match:
            name = eq_match.group(1)
            matching = {name} if name in all_dbs else set()
        else:
            matching = all_dbs
        records = [[{"stringValue": db}] for db in sorted(matching)]
        return json_response({
            "numberOfRecordsUpdated": 0,
            "generatedFields": [],
            "records": records,
        })

    # Respond to SELECT ... FROM mysql.user WHERE User = '...'
    m = _SELECT_USER_RE.search(sql)
    if m:
        username = m.group(1)
        users = _stub_users.get(cid, set())
        if username in users:
            # Check if it's asking for a specific column (privilege check)
            col_match = re.match(r"SELECT\s+(\w+)\s+FROM", sql, re.IGNORECASE)
            if col_match and col_match.group(1).lower() != "user":
                # Privilege column query — return "Y" for any privilege
                return json_response({
                    "numberOfRecordsUpdated": 0,
                    "generatedFields": [],
                    "records": [[{"stringValue": "Y"}]],
                })
            return json_response({
                "numberOfRecordsUpdated": 0,
                "generatedFields": [],
                "records": [[{"stringValue": username}]],
            })
        return _stub_success()

    # Respond to SHOW GRANTS FOR '...'
    m = _SHOW_GRANTS_RE.search(sql)
    if m:
        username = m.group(1)
        grants = _stub_grants.get(cid, {}).get(username, [])
        records = [[{"stringValue": g}] for g in grants]
        return json_response({
            "numberOfRecordsUpdated": 0,
            "generatedFields": [],
            "records": records,
        })

    return _stub_unsupported_sql_error(sql)


def _resolve_target(resource_arn):
    """Find RDS cluster metadata and a SQL target from a resourceArn.

    Standalone DB instance ARNs remain a deliberate local-development
    divergence from AWS's cluster-only Data API; they have no cluster
    metadata to return or endpoint setting to enforce.
    """
    from ministack.services import rds

    parsed = rds._parse_rds_arn(resource_arn)
    if not parsed:
        return None, None, None

    spec, resource_type, resource_id = parsed
    if resource_type == "db":
        if spec.account_id != get_account_id():
            return None, None, None
        instance = rds._instances.get_scoped(spec.account_id, spec.region, resource_id)
        if instance:
            cluster = None
            cluster_id = instance.get("DBClusterIdentifier")
            if cluster_id:
                cluster = rds._clusters.get_scoped(
                    spec.account_id,
                    spec.region,
                    cluster_id,
                )
            return instance, instance.get("Engine", "postgres"), cluster
        return None, None, None

    if resource_type != "cluster":
        return None, None, None

    cluster = rds._resolve_cluster(resource_arn)
    if not cluster:
        return None, None, None

    engine = cluster.get("Engine", "postgres")
    cluster_id = cluster["DBClusterIdentifier"]

    # Aurora Serverless has no customer-managed DB instances and retains its
    # intentional in-memory Data API stub. Provisioned clusters, however, must
    # have an available member before SQL can run.
    if cluster.get("EngineMode") == "serverless":
        return cluster, engine, cluster

    member_ids = {
        member.get("DBInstanceIdentifier")
        for member in cluster.get("DBClusterMembers", [])
        if member.get("DBInstanceIdentifier")
    }
    if not member_ids or not cluster.get("_shared_container_ready", True):
        return None, engine, cluster

    # Find an instance belonging to this cluster
    for inst in rds._instances.values_scoped(spec.account_id, spec.region):
        if (
            inst.get("DBClusterIdentifier") == cluster_id
            and inst.get("DBInstanceIdentifier") in member_ids
            and inst.get("DBInstanceStatus") == "available"
        ):
            # Aurora members intentionally share one backing container. During
            # creation, recover its endpoint from the cluster if this member's
            # control-plane record has not been stamped yet.
            if not inst.get("Endpoint") and cluster.get("_shared_endpoint"):
                inst["Endpoint"] = dict(cluster["_shared_endpoint"])
                inst["_docker_container_id"] = cluster.get("_shared_container_id")
                inst["_internal_address"] = cluster.get("_shared_internal_address")
                inst["_internal_port"] = cluster.get("_shared_internal_port")
            return inst, engine, cluster

    # The cluster exists, but it has no available compute to accept SQL.
    return None, engine, cluster


def _resolve_cluster(resource_arn):
    """Find RDS cluster and a member instance from a resourceArn."""
    instance, engine, _cluster = _resolve_target(resource_arn)
    return instance, engine


def _cluster_resolution_error(resource_arn, engine):
    if engine:
        return _transient_database_error(
            f"Database cluster has no available DB instances: {resource_arn}",
        )
    return _error(
        "BadRequestException",
        f"Database cluster not found for ARN: {resource_arn}",
    )


def _missing_target_error(resource_arn, engine, cluster):
    from ministack.services import rds

    # A same-account, same-Region cluster ARN that names no cluster.
    parsed = rds._parse_rds_arn(resource_arn) if cluster is None else None
    if (parsed and parsed[1] == "cluster" and parsed[0].account_id == get_account_id()
            and parsed[0].region == get_region()):
        return _http_endpoint_not_enabled_error(resource_arn)
    return _cluster_resolution_error(resource_arn, engine)


def _is_rds_cluster_arn(resource_arn):
    from ministack.services import rds

    parsed = rds._parse_rds_arn(resource_arn)
    return bool(parsed) and parsed[1] == "cluster"


def _http_endpoint_not_enabled_error(resource_arn):
    return _error(
        "HttpEndpointNotEnabledException",
        f"HttpEndpoint is not enabled for resource {resource_arn}.",
    )


def _transaction_not_found_error(txn_id):
    return _error(
        "TransactionNotFoundException",
        f"Transaction {txn_id} not found",
        404,
    )


def _transaction_completion_not_found_error(txn_id):
    return _error(
        "NotFoundException",
        f"Transaction {txn_id} not found",
        404,
    )


def _validate_http_endpoint_enabled(cluster, resource_arn):
    if cluster is not None and not cluster.get("HttpEndpointEnabled", False):
        return _http_endpoint_not_enabled_error(resource_arn)
    return None


def _is_statement_timeout_error(exc):
    err_str = str(exc).lower()
    return any(
        marker in err_str
        for marker in (
            "statement timeout",
            "statement timed out",
            "max_statement_time",
            "maximum statement execution time",
        )
    )


def _sql_execution_error(exc):
    if _is_statement_timeout_error(exc):
        diag = getattr(exc, "diag", None)
        message = getattr(diag, "message_primary", None) or str(exc).strip()
        return _coral_error("StatementTimeoutException", dbConnectionId=0, message=message)
    if isinstance(exc, _UnsupportedResult):
        return _error("UnsupportedResultException", str(exc))
    if getattr(exc, "pgcode", None):  # psycopg2: PostgreSQL itself refused the statement
        message = f"{exc.diag.severity}: {exc.diag.message_primary}"
        if exc.diag.statement_position:
            message += f"; Position: {exc.diag.statement_position}"
        return _error("DatabaseErrorException", f"{message}; SQLState: {exc.pgcode}")
    if _is_connection_error(exc):
        logger.warning("DB connection failed for real endpoint: %s", exc)
        return _transient_database_error(f"Database endpoint is not available: {exc}")
    return _error("BadRequestException", f"Database error: {exc}")


def _get_secret_credentials(secret_arn):
    """Extract username and password from a Secrets Manager secret.

    Returns (username, password) where username may be None if the secret
    doesn't contain one.
    """
    from ministack.services import secretsmanager

    _name, secret = secretsmanager._resolve(secret_arn, use_arn_scope=True)
    if not secret:
        return None, None
    return _credentials_from_secret(secret)


def _require_secret_credentials(secret_arn, engine=None):
    from ministack.services import secretsmanager

    _name, secret = secretsmanager._resolve(secret_arn, use_arn_scope=True)
    if not secret:
        return None, None, _error(
            "SecretsErrorException",
            f"The secret {secret_arn} wasn't found." if engine in _PG_ENGINES
            else f"Secret not found for ARN: {secret_arn}",
        )
    if secret.get("DeletedDate"):
        return None, None, _error(
            "SecretsErrorException",
            f"Secret is scheduled for deletion for ARN: {secret_arn}",
        )
    user, password = _credentials_from_secret(secret)
    if not password:
        return None, None, _error(
            "InvalidSecretException",
            f"Secret does not contain a password for ARN: {secret_arn}",
        )
    return user, password, None


def _credentials_from_secret_string(secret_string):
    try:
        parsed = json.loads(secret_string)
    except (json.JSONDecodeError, TypeError):
        return None, secret_string
    if isinstance(parsed, dict):
        return parsed.get("username"), parsed.get("password")
    return None, secret_string


def _credentials_from_secret(secret):
    # Find the AWSCURRENT version
    for _vid, ver in secret.get("Versions", {}).items():
        if "AWSCURRENT" in ver.get("Stages", []):
            secret_string = ver.get("SecretString")
            if secret_string:
                return _credentials_from_secret_string(secret_string)
    # Fallback to any version
    for _vid, ver in secret.get("Versions", {}).items():
        secret_string = ver.get("SecretString")
        if secret_string:
            return _credentials_from_secret_string(secret_string)
    return None, None


def _connect(instance, engine, database=None, password=None,
             username=None):
    """Create a database connection to the real container."""
    # Prefer the internal (Docker-network) address when available so the
    # Data API can reach sibling containers.  Fall back to the public
    # endpoint for host-mode or non-Docker setups.
    host = (instance.get("_internal_address")
            or instance.get("Endpoint", {}).get("Address", "localhost"))
    port = (instance.get("_internal_port")
            or instance.get("Endpoint", {}).get("Port", 5432))
    db = database or ""
    pw = "password" if password is None else password

    if "mysql" in engine or "aurora-mysql" in engine or "mariadb" in engine:
        try:
            import pymysql
        except ImportError:
            raise ImportError(
                "pymysql is required for MySQL/Aurora MySQL rds-data support. "
                "Install with: pip install pymysql"
            )
        # In Docker MySQL, 'root' has full privileges. Map the master
        # user (or absent username) to root. Non-master usernames pass
        # through for user-level operations.
        master = instance.get("MasterUsername", "admin")
        if not username or username == master:
            connect_user = "root"
        else:
            connect_user = username
        return pymysql.connect(
            host=host, port=int(port), user=connect_user,
            password=pw, database=db or None, autocommit=True,
        )
    else:
        try:
            import psycopg2
            import psycopg2.extras
        except ImportError:
            raise ImportError(
                "psycopg2 is required for PostgreSQL/Aurora PostgreSQL rds-data support. "
                "Install with: pip install psycopg2-binary"
            )
        pg_user = username or instance.get("MasterUsername", "admin")
        conn = psycopg2.connect(
            host=host, port=int(port), user=pg_user,
            password=pw, dbname=db or "postgres",
        )
        # Parity with the pymysql branch: a non-transactional ExecuteStatement
        # must commit, otherwise psycopg2's implicit transaction is rolled back
        # when the connection closes and the write is lost.
        conn.autocommit = True
        # Aurora Data API returns json/jsonb as its stored JSON *text*. Stop
        # psycopg2 from auto-parsing it into a dict/list (which _field_value
        # would then emit as an invalid single-quoted Python repr). Scoped to
        # this connection so other psycopg2 users are unaffected.
        psycopg2.extras.register_default_json(conn_or_curs=conn, loads=lambda x: x)
        psycopg2.extras.register_default_jsonb(conn_or_curs=conn, loads=lambda x: x)
        return conn


def _generated_fields(cursor, engine):
    """The AUTO_INCREMENT value MySQL assigned; Aurora PostgreSQL returns none (use RETURNING)."""
    if engine in _PG_ENGINES or not cursor.lastrowid:
        return []
    return [{"longValue": cursor.lastrowid}]


def _field_value(val, type_name=None):
    """Convert a Python value to an RDS Data API Field object."""
    if val is None:
        return {"isNull": True}
    if isinstance(val, bool):
        return {"booleanValue": val}
    if isinstance(val, int):
        return {"longValue": val}
    if isinstance(val, float):
        return {"doubleValue": val}
    if isinstance(val, bytes):
        import base64
        return {"blobValue": base64.b64encode(val).decode()}
    return {"stringValue": str(val)}


def _column_metadata(description, engine):
    """Convert DB-API cursor.description to RDS Data API columnMetadata."""
    if not description:
        return []
    metadata = []
    for col in description:
        name = col[0]
        type_code = col[1]
        metadata.append({
            "arrayBaseColumnType": 0,
            "isAutoIncrement": False,
            "isCaseSensitive": True,
            "isCurrency": False,
            "isSigned": True,
            "label": name,
            "name": name,
            "nullable": 1,
            "precision": col[4] if col[4] else 0,
            "scale": col[5] if col[5] else 0,
            "schemaName": "",
            "tableName": "",
            "type": type_code if isinstance(type_code, int) else 12,
            "typeName": "VARCHAR",
        })
    return metadata


_MAX_PRECISION = 2147483647
# PostgreSQL type OID -> the JDBC type, typeName, isSigned, isCaseSensitive,
# precision and scale the Data API reports. None: taken from the column.
_PG_COLUMN_TYPES = {
    16: (-7, "bool", False, False, 1, 0),
    17: (-2, "bytea", False, True, _MAX_PRECISION, 0),
    19: (1111, "name", False, True, _MAX_PRECISION, 0),
    20: (-5, "int8", True, False, 19, 0),
    21: (5, "int2", True, False, 5, 0),
    23: (4, "int4", True, False, 10, 0),
    25: (12, "text", False, True, _MAX_PRECISION, 0),
    26: (1111, "oid", False, True, _MAX_PRECISION, 0),
    114: (1111, "json", False, True, _MAX_PRECISION, 0),
    700: (7, "float4", True, False, 8, 8),
    701: (8, "float8", True, False, 17, 17),
    869: (1111, "inet", False, True, _MAX_PRECISION, 0),
    1007: (2003, "_int4", True, False, 10, 0),
    1009: (2003, "_text", False, True, _MAX_PRECISION, 0),
    1042: (1, "bpchar", False, True, None, 0),
    1043: (12, "varchar", False, True, None, 0),
    1082: (91, "date", False, False, 13, 0),
    1083: (92, "time", False, False, 15, 6),
    1114: (93, "timestamp", False, False, 29, 6),
    1184: (1111, "timestamptz", False, False, 35, 6),
    1700: (2, "numeric", True, False, None, None),
    2950: (1111, "uuid", False, True, _MAX_PRECISION, 0),
    3802: (1111, "jsonb", False, True, _MAX_PRECISION, 0),
}
_PG_ARRAY_FIELDS = {1007: "longValues", 1009: "stringValues"}
_PG_INTERVAL = 1186
_RE_JSON_WHITESPACE = re.compile(r'("(?:[^"\\]|\\.)*")|\s+')


def _pg_column_metadata(description, engine):
    metadata = _column_metadata(description, engine)
    for entry, (_name, oid, _display, size, precision, scale, _null) in zip(metadata, description):
        if oid not in _PG_COLUMN_TYPES:
            continue
        keys = ("type", "typeName", "isSigned", "isCaseSensitive", "precision", "scale")
        entry.update(zip(keys, _PG_COLUMN_TYPES[oid]))
        if oid == 1700:
            # psycopg2 reports 65535 for a numeric declared without a precision.
            declared = precision not in (None, 65535)
            entry.update(precision=precision if declared else 0, scale=scale if declared else 0)
        elif entry["precision"] is None:
            entry["precision"] = size if size and size > 0 else _MAX_PRECISION
    return metadata


def _pg_value(val, oid):
    """The value the Data API reads from a PostgreSQL column of this type."""
    if val is None:
        return None
    if oid == 17:
        import base64
        return base64.b64encode(val).decode()
    if oid in (114, 3802):
        return _RE_JSON_WHITESPACE.sub(lambda m: m.group(1) or "", val)
    if oid in (1083, 1114, 1184):
        text = str(val.replace(tzinfo=None))
        return text.rstrip("0") if "." in text else text
    if oid == 26:
        return str(val)
    if oid == 869 and "/" not in val and ":" not in val:
        return f"{val}/32"
    if isinstance(val, float) and not math.isfinite(val):
        return json.dumps(val)
    return val


def _pg_field(val, oid):
    if isinstance(val, float) and not math.isfinite(val):
        raise _UnsupportedResult("NaN and Infinity values are not supported")
    value = _pg_value(val, oid)
    if oid == 17 and value is not None:
        return {"blobValue": value}
    if oid in _PG_ARRAY_FIELDS and value and not any(v is None or isinstance(v, list) for v in value):
        return {"arrayValue": {_PG_ARRAY_FIELDS[oid]: value}}
    return _field_value(value)


def _pg_result_set(cursor, engine, as_json, include_metadata):
    """The ExecuteStatement members that carry a PostgreSQL result set."""
    names = [col[0] for col in cursor.description]
    oids = [col[1] for col in cursor.description]
    if _PG_INTERVAL in oids:
        raise _UnsupportedResult("The result contains the unsupported data type INTERVAL.")
    rows = cursor.fetchall()
    if as_json:
        if len(set(names)) < len(names):
            raise _UnsupportedResult("The result can't be converted to JSON because it has a duplicate column.")
        formatted = [dict(zip(names, map(_pg_value, row, oids))) for row in rows]
        return {"formattedRecords": json.dumps(formatted, ensure_ascii=False, separators=(",", ":"), default=str)}
    result = {"records": [list(map(_pg_field, row, oids)) for row in rows]}
    if include_metadata:
        result["columnMetadata"] = _pg_column_metadata(cursor.description, engine)
    return result


# A :name placeholder: a colon (not part of a "::" cast) followed by a word
# token. Greedy \w+ consumes the whole name in one match, so ":1" and ":10"
# are distinct tokens rather than one being a substring shadow of the other.
_RE_NAMED_PARAM = re.compile(r"(?<!:):(\w+)")


def _substitute_named_params(sql, param_names):
    """Rewrite :name placeholders to DB-API %(name)s in a single pass.

    AWS treats each :name as a distinct token, so a naive substring replace of
    ":1" corrupts ":10" (the repro in #957). Matching whole tokens once, left to
    right, makes them distinct regardless of length or order, leaves a "::type"
    cast intact, and passes through any ":word" that is not a supplied parameter
    (so it reaches the engine unchanged instead of becoming a bad placeholder).
    When parameters are supplied the driver renders the placeholders with %
    formatting, so every % already in the SQL is escaped first and reaches the
    engine as written.
    """
    if not param_names:
        return sql
    names = set(param_names)

    def _repl(match):
        name = match.group(1)
        return f"%({name})s" if name in names else match.group(0)

    return _RE_NAMED_PARAM.sub(_repl, sql.replace("%", "%%"))


def _convert_parameters(parameters):
    """Convert RDS Data API parameters to DB-API named params dict."""
    if not parameters:
        return {}
    result = {}
    for param in parameters:
        name = param.get("name")
        if not name:
            continue
        value = param.get("value", {})
        if "isNull" in value and value["isNull"]:
            result[name] = None
        elif "stringValue" in value:
            result[name] = value["stringValue"]
        elif "longValue" in value:
            result[name] = value["longValue"]
        elif "doubleValue" in value:
            result[name] = value["doubleValue"]
        elif "booleanValue" in value:
            result[name] = value["booleanValue"]
        elif "blobValue" in value:
            import base64
            result[name] = base64.b64decode(value["blobValue"])
        else:
            result[name] = None
    return result


async def handle_request(method, path, headers, body, query_params):
    """Route RDS Data API requests by path."""
    try:
        data = json.loads(body) if body else {}
    except (json.JSONDecodeError, TypeError):
        return _error("BadRequestException", "Invalid JSON in request body")

    handlers = {
        "/Execute": _execute_statement,
        "/BeginTransaction": _begin_transaction,
        "/CommitTransaction": _commit_transaction,
        "/RollbackTransaction": _rollback_transaction,
        "/BatchExecute": _batch_execute_statement,
    }

    handler = handlers.get(path)
    if not handler:
        return _error("BadRequestException", f"Unknown RDS Data API path: {path}")
    if handler in (_execute_statement, _batch_execute_statement):
        return await _run_with_deadline(handler, data)
    return await _run(handler, data)


async def _run(handler, data, *args):
    """Run a call on its own thread: a statement can wait on a row lock that only another request releases."""
    def _call():
        txn = _transactions.get(data.get("transactionId"))
        if not txn:
            return handler(data, *args)
        if not txn["lock"].acquire(blocking=False):
            return _coral_error("DatabaseErrorException", message="Transaction is still running a query")
        try:
            return handler(data, *args)
        finally:
            txn["lock"].release()

    return await run_reentrant(_call, thread_name="ministack-rds-data")


async def _run_with_deadline(handler, data):
    running = {}  # set by the handler once a PostgreSQL statement starts; other engines have no deadline
    work = asyncio.ensure_future(_run(handler, data, running))
    while not running:
        await asyncio.wait({work}, timeout=STATEMENT_TIMEOUT_SECONDS)
        if work.done():
            return work.result()

    if handler is _execute_statement and data.get("continueAfterTimeout"):
        return _coral_error("StatementTimeoutException", dbConnectionId=running["pid"], message="Request timed out")
    running["timed_out"] = True
    try:
        await asyncio.to_thread(running["conn"].cancel)
    except Exception as e:
        logger.warning("Cancelling a timed-out statement failed: %s", e)
    response = await work
    if response[0] == 200:
        return response  # it finished before the cancel reached it
    return _coral_error("StatementTimeoutException", dbConnectionId=0,
                        message="canceling statement due to statement timeout")


def _coral_error(code, **body):
    """An error as AWS sends it for a running statement: no __type, the type in the header only."""
    return 400, {
        "Content-Type": "application/json",
        "x-amzn-errortype": f"{code}:http://internal.amazon.com/coral/com.amazon.rdsdataservice/",
    }, json.dumps(body, separators=(",", ":")).encode("utf-8")


def _execute_statement(data, running=None):
    resource_arn = data.get("resourceArn")
    secret_arn = data.get("secretArn")
    sql = data.get("sql")
    database = data.get("database")
    txn_id = data.get("transactionId")
    parameters = data.get("parameters", [])
    include_metadata = data.get("includeResultMetadata", False)

    if not resource_arn:
        return _error("BadRequestException", "resourceArn is required")
    if not secret_arn:
        return _error("BadRequestException", "secretArn is required")
    if not sql:
        return _error("BadRequestException", "sql is required")

    instance, engine, cluster = _resolve_target(resource_arn)
    endpoint_error = _validate_http_endpoint_enabled(cluster, resource_arn)
    if endpoint_error:
        return endpoint_error
    if not instance:
        if not is_arn(resource_arn):
            return _error("ValidationException", f"Invalid cluster arn: {resource_arn}")
        if not _is_rds_cluster_arn(resource_arn):
            return _error("ValidationException", "Invalid cluster arn.")
        return _missing_target_error(resource_arn, engine, cluster)
    secret_user, password, secret_error = _require_secret_credentials(secret_arn, engine)
    if secret_error:
        return secret_error

    conn = None
    if txn_id:
        with _lock:
            txn = _transactions.get(txn_id)
            if not txn or txn.get("resourceArn") != resource_arn:
                return _transaction_not_found_error(txn_id)
            conn = txn["conn"]

    # Keep stub mode for intentional mock environments only. Once RDS has a
    # real container-backed endpoint, connection failures must surface as
    # transient errors instead of acknowledging writes that never reached MySQL.
    # A supplied transactionId is validated first and always uses its bound
    # connection; stub mode is only available to non-transactional requests.
    if not txn_id and not _has_real_endpoint(instance):
        logger.info("No endpoint for %s, using stub mode", resource_arn)
        return _stub_execute(resource_arn, sql)

    # Convert :name placeholders to %(name)s for DB-API
    params = _convert_parameters(parameters)
    exec_sql = _substitute_named_params(sql, params)

    own_conn = False
    try:
        if conn is None:
            with _lock:
                conn = _connect(instance, engine, database, password,
                                username=secret_user)
                own_conn = True

        if running is not None and engine in _PG_ENGINES:
            running.update(conn=conn, pid=conn.get_backend_pid())
        cursor = conn.cursor()
        cursor.execute(exec_sql, params or None)

        updated = max(cursor.rowcount, 0)
        pg_result_set = False
        if engine in _PG_ENGINES:
            status = getattr(cursor, "statusmessage", None)
            command = status.split()[:1] if isinstance(status, str) else []
            # psycopg2 counts returned rows for SELECT, SHOW and EXPLAIN, not affected rows.
            # Use the command tag, not SQL text or description: DML RETURNING
            # also returns rows. This is not an audit of side effects in CTEs.
            if command in (["SELECT"], ["SHOW"], ["EXPLAIN"]):
                updated = 0
                pg_result_set = bool(cursor.description)
        mysql_result_set = engine not in _PG_ENGINES and cursor.description
        if mysql_result_set:
            # PyMySQL counts returned rows; AWS reports 0 for a SELECT.
            updated = 0

        response = {
            "numberOfRecordsUpdated": updated,
            "generatedFields": _generated_fields(cursor, engine),
        }
        if pg_result_set or (mysql_result_set and not response["generatedFields"]):
            del response["generatedFields"]

        if pg_result_set:
            response.update(_pg_result_set(
                cursor, engine, data.get("formatRecordsAs") == "JSON", include_metadata))
        elif cursor.description:
            rows = cursor.fetchall()
            records = []
            for row in rows:
                record = [_field_value(val) for val in row]
                records.append(record)
            response["records"] = records

            if include_metadata:
                response["columnMetadata"] = _column_metadata(
                    cursor.description, engine)
        else:
            response["records"] = []

        cursor.close()
        if own_conn:
            conn.close()

        return json_response(response)

    except ImportError as e:
        if own_conn and conn:
            conn.close()
        return _error("BadRequestException", str(e))
    except Exception as e:
        if own_conn and conn:
            conn.close()
        return _sql_execution_error(e)


def _begin_transaction(data):
    resource_arn = data.get("resourceArn")
    secret_arn = data.get("secretArn")
    database = data.get("database")

    if not resource_arn:
        return _error("BadRequestException", "resourceArn is required")
    if not secret_arn:
        return _error("BadRequestException", "secretArn is required")

    instance, engine, cluster = _resolve_target(resource_arn)
    endpoint_error = _validate_http_endpoint_enabled(cluster, resource_arn)
    if endpoint_error:
        return endpoint_error
    if not instance:
        if not is_arn(resource_arn):
            return _error("ValidationException", "Invalid cluster arn.")
        return _missing_target_error(resource_arn, engine, cluster)

    secret_user, password, secret_error = _require_secret_credentials(secret_arn, engine)
    if secret_error:
        return secret_error

    try:
        conn = _connect(instance, engine, database, password,
                        username=secret_user)
        if "mysql" in engine or "aurora-mysql" in engine:
            conn.autocommit(False)
        else:
            conn.autocommit = False
    except ImportError as e:
        return _error("BadRequestException", str(e))
    except Exception as e:
        return _sql_execution_error(e)

    txn_id = str(uuid.uuid4())
    with _lock:
        _transactions[txn_id] = {
            "conn": conn,
            "engine": engine,
            "resourceArn": resource_arn,
            "database": database,
            "lock": threading.Lock(),
        }

    return json_response({"transactionId": txn_id})


def _commit_transaction(data):
    txn_id = data.get("transactionId")
    if not txn_id:
        return _error("BadRequestException", "transactionId is required")
    resource_arn = data.get("resourceArn")
    secret_arn = data.get("secretArn")
    if not resource_arn:
        return _error("BadRequestException", "resourceArn is required")
    if not secret_arn:
        return _error("BadRequestException", "secretArn is required")

    instance, engine, cluster = _resolve_target(resource_arn)
    endpoint_error = _validate_http_endpoint_enabled(cluster, resource_arn)
    if endpoint_error:
        return endpoint_error
    if not instance:
        return _missing_target_error(resource_arn, engine, cluster)
    _secret_user, _password, secret_error = _require_secret_credentials(secret_arn, engine)
    if secret_error:
        return secret_error

    with _lock:
        txn = _transactions.get(txn_id)
        if txn and txn.get("resourceArn") != resource_arn:
            return _transaction_completion_not_found_error(txn_id)
        if txn:
            _transactions.pop(txn_id)
    if not txn:
        return _transaction_completion_not_found_error(txn_id)

    try:
        txn["conn"].commit()
        txn["conn"].close()
    except Exception as e:
        return _error("BadRequestException", f"Commit failed: {e}")

    return json_response({"transactionStatus": "Transaction Committed"})


def _rollback_transaction(data):
    txn_id = data.get("transactionId")
    if not txn_id:
        return _error("BadRequestException", "transactionId is required")
    resource_arn = data.get("resourceArn")
    secret_arn = data.get("secretArn")
    if not resource_arn:
        return _error("BadRequestException", "resourceArn is required")
    if not secret_arn:
        return _error("BadRequestException", "secretArn is required")

    instance, engine, cluster = _resolve_target(resource_arn)
    endpoint_error = _validate_http_endpoint_enabled(cluster, resource_arn)
    if endpoint_error:
        return endpoint_error
    if not instance:
        return _missing_target_error(resource_arn, engine, cluster)
    _secret_user, _password, secret_error = _require_secret_credentials(secret_arn, engine)
    if secret_error:
        return secret_error

    with _lock:
        txn = _transactions.get(txn_id)
        if txn and txn.get("resourceArn") != resource_arn:
            return _transaction_completion_not_found_error(txn_id)
        if txn:
            _transactions.pop(txn_id)
    if not txn:
        return _transaction_completion_not_found_error(txn_id)

    try:
        txn["conn"].rollback()
        txn["conn"].close()
    except Exception as e:
        return _error("BadRequestException", f"Rollback failed: {e}")

    return json_response({"transactionStatus": "Rollback complete"})


def _batch_execute_statement(data, running=None):
    resource_arn = data.get("resourceArn")
    secret_arn = data.get("secretArn")
    sql = data.get("sql")
    parameter_sets = data.get("parameterSets", [])
    database = data.get("database")
    txn_id = data.get("transactionId")

    if not resource_arn:
        return _error("BadRequestException", "resourceArn is required")
    if not secret_arn:
        return _error("BadRequestException", "secretArn is required")
    if not sql:
        return _error("BadRequestException", "sql is required")

    instance, engine, cluster = _resolve_target(resource_arn)
    endpoint_error = _validate_http_endpoint_enabled(cluster, resource_arn)
    if endpoint_error:
        return endpoint_error
    if not instance:
        if not is_arn(resource_arn):
            return _error("ValidationException", "Invalid cluster arn.")
        return _missing_target_error(resource_arn, engine, cluster)

    secret_user, password, secret_error = _require_secret_credentials(secret_arn, engine)
    if secret_error:
        return secret_error

    own_conn = False
    conn = None
    try:
        with _lock:
            if txn_id:
                txn = _transactions.get(txn_id)
                if not txn or txn.get("resourceArn") != resource_arn:
                    return _transaction_not_found_error(txn_id)
                conn = txn["conn"]
            else:
                conn = _connect(instance, engine, database, password,
                                username=secret_user)
                own_conn = True

        if running is not None and engine in _PG_ENGINES:
            running.update(conn=conn, pid=conn.get_backend_pid())
        cursor = conn.cursor()
        update_results = []

        if not parameter_sets:
            cursor.execute(sql)
            update_results.append({"generatedFields": _generated_fields(cursor, engine)})
        else:
            # Convert :name placeholders to %(name)s for DB-API
            sample = _convert_parameters(parameter_sets[0])
            exec_sql = _substitute_named_params(sql, sample)

            for param_set in parameter_sets:
                # A cancel that arrives between two statements does nothing, so stop here too.
                if running and "timed_out" in running:
                    raise TimeoutError("statement timeout")
                params = _convert_parameters(param_set)
                cursor.execute(exec_sql, params or None)
                update_results.append({"generatedFields": _generated_fields(cursor, engine)})

        cursor.close()
        if own_conn:
            conn.close()

        return json_response({"updateResults": update_results})

    except ImportError as e:
        if own_conn and conn:
            conn.close()
        return _error("BadRequestException", str(e))
    except Exception as e:
        if own_conn and conn:
            conn.close()
        return _sql_execution_error(e)


def reset():
    with _lock:
        for txn in _transactions.values():
            try:
                txn["conn"].close()
            except Exception:
                pass
        _transactions.clear()
    _stub_databases.clear()
    _stub_users.clear()
    _stub_grants.clear()


def get_state() -> dict:
    return {}


def load_persisted_state(data: dict) -> None:
    pass
