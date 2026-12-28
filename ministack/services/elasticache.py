# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
ElastiCache Service Emulator.
Query API (Action=...) for control plane.
Supports: CreateCacheCluster, DeleteCacheCluster, DescribeCacheClusters,
          ModifyCacheCluster, RebootCacheCluster,
          CreateReplicationGroup, DeleteReplicationGroup, DescribeReplicationGroups,
          ModifyReplicationGroup, IncreaseReplicaCount, DecreaseReplicaCount,
          CreateCacheSubnetGroup, DescribeCacheSubnetGroups, DeleteCacheSubnetGroup,
          ModifyCacheSubnetGroup,
          CreateCacheParameterGroup, DescribeCacheParameterGroups, DeleteCacheParameterGroup,
          DescribeCacheParameters, ModifyCacheParameterGroup, ResetCacheParameterGroup,
          CreateUser, DescribeUsers, DeleteUser, ModifyUser,
          CreateUserGroup, DescribeUserGroups, DeleteUserGroup, ModifyUserGroup,
          DescribeCacheEngineVersions,
          ListTagsForResource, AddTagsToResource, RemoveTagsFromResource,
          CreateSnapshot, DeleteSnapshot, DescribeSnapshots,
          CreateServerlessCache, DescribeServerlessCaches, ModifyServerlessCache,
          DeleteServerlessCache,
          DescribeEvents.

When Docker is available, CreateCacheCluster spins up a real Redis/Valkey/Memcached
container. Otherwise returns localhost:6379 (assumes Redis sidecar in docker-compose).
A serverless cache gets its own Valkey/Redis container that, like AWS's, only
speaks TLS and runs in cluster mode as a single shard announcing the cache's
endpoint; its certificate chains to the CA served at
``GET /_ministack/elasticache/ca.pem``.
"""

import base64
import binascii
import contextvars
import copy
import hashlib
import io
import ipaddress
import logging
import os
import re
import secrets
import ssl
import tarfile
import tempfile
import time
from urllib.parse import parse_qs
from xml.sax.saxutils import escape as xml_escape

from ministack.core import container_reaper
from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import resource_lock, run_offloop, spawn_background
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    apply_image_prefix,
    get_account_id,
    get_region,
    new_uuid,
)

logger = logging.getLogger("elasticache")

REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")
REDIS_DEFAULT_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_DEFAULT_PORT = int(os.environ.get("REDIS_PORT", "6379"))
BASE_PORT = int(os.environ.get("ELASTICACHE_BASE_PORT", "16379"))
DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "")

# Opt-in: when NumNodeGroups>1 and this is set, spawn a real redis cluster
# (cluster-enabled containers + redis-cli --cluster create bootstrap) instead
# of falling through to the single-shard fan-out. Requires DOCKER_NETWORK so
# nodes can reach each other on the cluster bus. Disabled by default to keep
# CI/dev deterministic; flip to "1" to exercise sharded discovery.
ELASTICACHE_CLUSTER_MODE_REAL = os.environ.get("ELASTICACHE_CLUSTER_MODE_REAL", "") == "1"

# All default parameter group names verified against the AWS ElastiCache console.
_DEFAULT_PARAM_GROUP_FAMILIES = [
    ("default.memcached1.4", "memcached1.4", "Default parameter group for memcached1.4"),
    ("default.memcached1.5", "memcached1.5", "Default parameter group for memcached1.5"),
    ("default.memcached1.6", "memcached1.6", "Default parameter group for memcached1.6"),
    ("default.redis2.6", "redis2.6", "Default parameter group for redis2.6"),
    ("default.redis2.8", "redis2.8", "Default parameter group for redis2.8"),
    ("default.redis3.2", "redis3.2", "Default parameter group for redis3.2"),
    ("default.redis3.2.cluster.on", "redis3.2", "Customized default parameter group for redis3.2 with cluster mode on"),
    ("default.redis4.0", "redis4.0", "Default parameter group for redis4.0"),
    ("default.redis4.0.cluster.on", "redis4.0", "Customized default parameter group for redis4.0 with cluster mode on"),
    ("default.redis5.0", "redis5.0", "Default parameter group for redis5.0"),
    ("default.redis5.0.cluster.on", "redis5.0", "Customized default parameter group for redis5.0 with cluster mode on"),
    ("default.redis6.x", "redis6.x", "Default parameter group for redis6.x"),
    ("default.redis6.x.cluster.on", "redis6.x", "Customized default parameter group for redis6.x with cluster mode on"),
    ("default.redis7", "redis7", "Default parameter group for redis7"),
    ("default.redis7.cluster.on", "redis7", "Customized default parameter group for redis7 with cluster mode on"),
    ("default.valkey7", "valkey7", "Default parameter group for valkey7"),
    ("default.valkey7.cluster.on", "valkey7", "Customized default parameter group for valkey7 with cluster mode on"),
    ("default.valkey8", "valkey8", "Default parameter group for valkey8"),
    ("default.valkey8.cluster.on", "valkey8", "Customized default parameter group for valkey8 with cluster mode on"),
]
_DEFAULT_PARAM_GROUP_NAMES = {name for name, _family, _desc in _DEFAULT_PARAM_GROUP_FAMILIES}

_clusters = AccountRegionScopedDict()
_replication_groups = AccountRegionScopedDict()
_subnet_groups = AccountRegionScopedDict()
_param_groups = AccountRegionScopedDict()
_param_group_params = AccountRegionScopedDict()  # group_name -> {param_name -> param_dict}
_tags = AccountScopedDict()  # arn -> [{"Key": ..., "Value": ...}, ...]
_snapshots = AccountRegionScopedDict()
_users = AccountRegionScopedDict()
_user_groups = AccountRegionScopedDict()
_serverless_caches = AccountRegionScopedDict()
# Per-account+region event log under key "entries" so the list manipulation
# stays simple and DescribeEvents never leaks cross-tenant or cross-region rows.
_events = AccountRegionScopedDict()


def _events_list() -> list:
    lst = _events.get("entries")
    if lst is None:
        lst = []
        _events["entries"] = lst
    return lst


_port_counter = [BASE_PORT]

_docker = None


# ── Persistence ────────────────────────────────────────────

def get_state():
    rgs = AccountRegionScopedDict()
    for (account_id, region, name), rg in _replication_groups.all_items():
        r = copy.deepcopy(rg)
        r.pop("_docker_container_ids", None)
        rgs.set_scoped(account_id, region, name, r)
    state = {
        "replication_groups": rgs,
        "subnet_groups": copy.deepcopy(_subnet_groups),
        "param_groups": copy.deepcopy(_param_groups),
        "param_group_params": copy.deepcopy(_param_group_params),
        "tags": copy.deepcopy(_tags),
        "snapshots": copy.deepcopy(_snapshots),
        "users": copy.deepcopy(_users),
        "user_groups": copy.deepcopy(_user_groups),
        "events": copy.deepcopy(_events),
        "port_counter": _port_counter[0],
        "serverless_ca": (
            {"ca_cert_pem": _serverless_ca[0], "ca_key_pem": _serverless_ca[1]}
            if _serverless_ca else {}
        ),
    }
    clusters = AccountRegionScopedDict()
    for (account_id, region, name), cl in _clusters.all_items():
        c = copy.deepcopy(cl)
        c.pop("_docker_container_id", None)
        clusters.set_scoped(account_id, region, name, c)
    state["clusters"] = clusters
    serverless = AccountRegionScopedDict()
    for (account_id, region, name), cache in _serverless_caches.all_items():
        c = copy.deepcopy(cache)
        c.pop("_docker_container_id", None)
        serverless.set_scoped(account_id, region, name, c)
    state["serverless_caches"] = serverless
    return state


# Issue #853: after restart the persisted Docker container ids reference
# containers that no longer exist. Metadata says "available" but no Redis
# is running, so Terraform / SDKs see a healthy cluster they can't connect
# to. We can't respawn at _restore_state time because that runs during
# module-import (before _spawn_redis_container is defined). Instead, mark
# resources as pending and respawn lazily on the first dispatcher call —
# Terraform's typical flow is DescribeCacheClusters → connect, so the
# container is healthy by the time the SDK reaches the endpoint.
_pending_cluster_respawn: set = set()
_pending_rg_respawn: set = set()
_pending_serverless_respawn: set = set()
# Serialize lazy respawn so two concurrent first-requests after restart
# don't both spawn a container for the same cluster.
import threading as _threading

_respawn_lock = _threading.Lock()


def _as_region_scoped(incoming):
    scoped = AccountRegionScopedDict()
    scoped.update({} if incoming is None else incoming)
    return scoped


def _restore_replication_groups(incoming):
    restored = _as_region_scoped(incoming)
    for (account_id, region, name), rg in restored.all_items():
        # Wipe stale container ids — the old Docker containers are dead.
        # _ensure_live_containers will refill this list lazily.
        record = copy.deepcopy(rg)
        record["_docker_container_ids"] = []
        _replication_groups.set_scoped(account_id, region, name, record)
        _pending_rg_respawn.add((account_id, region, name))


def _param_group_region(account_id, group_name):
    for (pg_account_id, pg_region, pg_name), _pg in _param_groups.all_items():
        if pg_account_id == account_id and pg_name == group_name:
            return pg_region
    return get_region()


def _restore_param_group_params(incoming):
    if isinstance(incoming, AccountRegionScopedDict):
        _param_group_params.update(incoming)
        return

    if isinstance(incoming, AccountScopedDict):
        items = [
            (account_id, group_name, params)
            for (account_id, group_name), params in incoming._data.items()
        ]
    else:
        items = [
            (get_account_id(), group_name, params)
            for group_name, params in (incoming or {}).items()
        ]

    for account_id, group_name, params in items:
        region = _param_group_region(account_id, group_name)
        _param_group_params.set_scoped(account_id, region, group_name, params)


def _restore_clusters(incoming):
    restored = _as_region_scoped(incoming)
    for (account_id, region, name), cl in restored.all_items():
        record = copy.deepcopy(cl)
        record["_docker_container_id"] = None
        record["CacheClusterStatus"] = "available"
        _clusters.set_scoped(account_id, region, name, record)
        _pending_cluster_respawn.add((account_id, region, name))


def _restore_serverless_caches(incoming):
    restored = _as_region_scoped(incoming)
    for (account_id, region, name), cache in restored.all_items():
        record = copy.deepcopy(cache)
        record["_docker_container_id"] = None
        _serverless_caches.set_scoped(account_id, region, name, record)
        _pending_serverless_respawn.add((account_id, region, name))


def load_persisted_state(data):
    return _restore_state(data)


def _restore_state(data):
    global _serverless_ca
    if not data:
        return
    _restore_replication_groups(data.get("replication_groups", {}))
    _subnet_groups.update(data.get("subnet_groups", {}))
    _param_groups.update(data.get("param_groups", {}))
    _restore_param_group_params(data.get("param_group_params", {}))
    _tags.update(data.get("tags", {}))
    _snapshots.update(data.get("snapshots", {}))
    _users.update(data.get("users", {}))
    _user_groups.update(data.get("user_groups", {}))
    _events.update(data.get("events", {}))
    if "port_counter" in data:
        _port_counter[0] = data["port_counter"]
    ca_data = data.get("serverless_ca")
    if ca_data and ca_data.get("ca_cert_pem") and ca_data.get("ca_key_pem"):
        with _serverless_ca_lock:
            _serverless_ca = (ca_data["ca_cert_pem"], ca_data["ca_key_pem"])
    _restore_clusters(data.get("clusters", {}))
    _restore_serverless_caches(data.get("serverless_caches", {}))
    default_state()


def _ensure_live_containers():
    """Lazy respawn of containers for clusters/replication-groups restored
    from disk. Called from the top of handle_request, runs once per pending
    resource. Failures are logged and the pending flag is cleared so we
    don't retry on every request — the cluster's metadata is still served
    but the endpoint won't be reachable (matches the old behavior, just no
    longer silent)."""
    # Cheap fast path — no lock needed when nothing's pending.
    if not (_pending_cluster_respawn or _pending_rg_respawn or _pending_serverless_respawn):
        return
    # Serialize concurrent first-requests so we don't double-spawn.
    with _respawn_lock:
        if not (_pending_cluster_respawn or _pending_rg_respawn or _pending_serverless_respawn):
            return
        _ensure_live_containers_locked()


def _ensure_live_containers_locked():
    import logging
    log = logging.getLogger(__name__)
    for pending in list(_pending_cluster_respawn):
        account_id, region, name = pending
        _pending_cluster_respawn.discard(pending)
        cl = _clusters.get_scoped(account_id, region, name)
        if cl is None:
            continue
        try:
            engine = cl.get("Engine", "redis")
            version = cl.get("EngineVersion", "7.1")
            host, port, cid = _spawn_redis_container(
                name=f"ministack-elasticache-{account_id}-{region}-{name}",
                engine=engine, engine_version=version,
                transit=cl.get("TransitEncryptionEnabled", False), auth_token=_record_auth(cl),
                labels={
                    **container_reaper.own_labels("elasticache"),
                    "cluster_id": name,
                    "account_id": account_id,
                    "region": region,
                },
            )
            cl["_docker_container_id"] = cid
            for node in cl.get("CacheNodes") or []:
                node["Endpoint"] = {"Address": host, "Port": port}
            if cl.get("ConfigurationEndpoint"):
                cl["ConfigurationEndpoint"] = {"Address": host, "Port": port}
            if cid:
                log.info("elasticache: respawned container for cluster %s after restart", name)
            else:
                log.warning("elasticache: failed to respawn container for cluster %s on restart; "
                            "endpoint will be unreachable", name)
        except Exception:
            log.warning(
                "elasticache: failed to respawn container for cluster %s on restart; "
                "endpoint will be unreachable", name, exc_info=True)
    for pending in list(_pending_rg_respawn):
        account_id, region, rg_id = pending
        _pending_rg_respawn.discard(pending)
        rg = _replication_groups.get_scoped(account_id, region, rg_id)
        if rg is None:
            continue
        try:
            engine = rg.get("Engine", "redis")
            engine_version = rg.get("EngineVersion") or rg.get("CacheNodeType") or "7.1"
            node_groups = rg.get("NodeGroups") or []
            failed = []
            for ng in node_groups:
                ng_id = ng.get("NodeGroupId", "0001")
                host, port, cid = _spawn_redis_container(
                    name=f"ministack-elasticache-rg-{account_id}-{region}-{rg_id}-{ng_id}",
                    engine=engine, engine_version=engine_version,
                    transit=rg.get("TransitEncryptionEnabled", False), auth_token=_record_auth(rg),
                    acl=_engine_acl(rg, account_id, region),
                    labels={
                        **container_reaper.own_labels("elasticache"), "rg_id": rg_id,
                        "node_group": ng_id, "account_id": account_id,
                        "region": region,
                    },
                )
                if cid:
                    rg["_docker_container_ids"].append(cid)
                else:
                    failed.append(ng_id)
                # Report the new container's address, or the fallback endpoint when the spawn failed, as the cache
                # cluster respawn above does: the old address may now belong to another container.
                old, new = dict(ng.get("PrimaryEndpoint") or {}), {"Address": host, "Port": port}
                ng["PrimaryEndpoint"], ng["ReaderEndpoint"] = dict(new), dict(new)
                for member in ng.get("NodeGroupMembers") or []:
                    member["ReadEndpoint"] = dict(new)
                if rg.get("ConfigurationEndpoint") == old:
                    rg["ConfigurationEndpoint"] = dict(new)
            if failed:
                log.warning("elasticache: failed to respawn node group(s) %s of replication group %s on restart; "
                            "endpoint will be unreachable", ", ".join(failed), rg_id)
            else:
                log.info("elasticache: respawned containers for replication group %s after restart", rg_id)
        except Exception:
            log.warning(
                "elasticache: failed to respawn containers for replication group %s "
                "on restart; endpoint will be unreachable", rg_id, exc_info=True)
    for pending in list(_pending_serverless_respawn):
        account_id, region, name = pending
        _pending_serverless_respawn.discard(pending)
        cache = _serverless_caches.get_scoped(account_id, region, name)
        if cache is None or _get_docker() is None:
            continue
        try:
            _start_serverless_container(cache, account_id, region, wait=False)
            log.info("elasticache: respawned container for serverless cache %s after restart", name)
        except Exception:
            log.warning(
                "elasticache: failed to respawn container for serverless cache %s on restart; "
                "endpoint will be unreachable", name, exc_info=True)


# ── Seed default ElastiCache parameter groups ─────────────────
# AWS always provides built-in "default.*" parameter groups.  Seed any that
# are not already present (e.g. from restored state or user creation).
def _seed_default_param_groups():
    for _name, _family, _desc in _DEFAULT_PARAM_GROUP_FAMILIES:
        if _name not in _param_groups:
            _param_groups[_name] = {
                "CacheParameterGroupName": _name,
                "CacheParameterGroupFamily": _family,
                "Description": _desc,
                "IsGlobal": False,
                "ARN": _arn_param_group(_name),
            }
            _param_group_params[_name] = _default_params_for_family(_family)


def _seed_default_user():
    """The account's built-in `default` user (real AWS, us-east-1)."""
    if "default" not in _users:
        _users["default"] = {
            "UserId": "default", "UserName": "default", "Engine": "redis", "Status": "active",
            "AccessString": "on ~* +@all", "UserGroupIds": [], "Authentication": {"Type": "no-password"},
            "ARN": _arn_user("default"), "_PasswordHashes": [], "_builtin": True,
        }


def _stamp_replication_group_on_user_groups(rg_id, user_group_ids):
    for group_id in user_group_ids:
        group = _user_groups.get(group_id)
        if not group:
            continue
        replication_groups = group.setdefault("ReplicationGroups", [])
        if rg_id not in replication_groups:
            replication_groups.append(rg_id)


def _unstamp_replication_group_from_user_groups(rg_id, user_group_ids):
    for group_id in user_group_ids:
        group = _user_groups.get(group_id)
        if not group:
            continue
        replication_groups = group.get("ReplicationGroups", [])
        if rg_id in replication_groups:
            replication_groups.remove(rg_id)


def default_state():
    _seed_default_param_groups()


def _param_group_family_for_engine(engine, version):
    engine = (engine or "redis").lower()
    version = version or ""
    parts = version.split(".")
    major = parts[0] if parts and parts[0] else ""
    minor = parts[1] if len(parts) > 1 else ""

    if engine == "redis":
        if major in {"2", "3", "4", "5"} and minor:
            return f"redis{major}.{minor}"
        if major == "6":
            return "redis6.x"
        if major == "7":
            return "redis7"
    elif engine == "memcached":
        if major and minor:
            return f"memcached{major}.{minor}"
    elif engine == "valkey" and major:
        return f"valkey{major}"

    return f"{engine}{major}" if major else engine


def _default_param_group_for_engine(engine, version, cluster_enabled=False):
    family = _param_group_family_for_engine(engine, version)
    name = f"default.{family}"
    cluster_name = f"{name}.cluster.on"
    if cluster_enabled and (cluster_name in _DEFAULT_PARAM_GROUP_NAMES or cluster_name in _param_groups):
        return cluster_name
    return name


def _is_default_param_group(name):
    return name in _DEFAULT_PARAM_GROUP_NAMES


def _validate_create_replication_group_request(p):
    for user_group_id in _extract_configs(p, "UserGroupIds", ("member", "UserGroupId")):
        if user_group_id not in _user_groups:
            return _error("UserGroupNotFound",
                          "The user group was not found or does not exist", 404)
    return None


def _validate_modify_replication_group_request(p):
    user_group_ids = (
        _extract_configs(p, "UserGroupIdsToAdd", ("member",)) +
        _extract_configs(p, "UserGroupIdsToRemove", ("member",))
    )
    for user_group_id in user_group_ids:
        if user_group_id not in _user_groups:
            return _error("UserGroupNotFound",
                          "The user group was not found or does not exist", 404)
    return None


# Actions whose implementation talks to the Docker daemon (container run/get/
# stop). Kept explicit so a new action is off-loop by decision, not by accident.
_DOCKER_BACKED_ACTIONS = {
    "CreateCacheCluster", "DeleteCacheCluster", "ModifyCacheCluster",
    "RebootCacheCluster", "CreateReplicationGroup", "DeleteReplicationGroup",
    "ModifyReplicationGroup", "IncreaseReplicaCount", "DecreaseReplicaCount",
    "DescribeCacheClusters", "DescribeReplicationGroups",
    "CreateServerlessCache", "DeleteServerlessCache", "ModifyServerlessCache",
    "ModifyUser", "DeleteUser", "ModifyUserGroup", "DeleteUserGroup",  # configure attached engines
}


# Cap any single Docker daemon call. docker-py defaults to 60s, which turns a
# slow or wedged daemon into a minutes-long stall on a request path.
_DOCKER_TIMEOUT = float(os.environ.get("MINISTACK_DOCKER_TIMEOUT", "10"))


def _get_docker():
    global _docker
    if _docker is None:
        try:
            import docker
            _docker = docker.from_env(timeout=_DOCKER_TIMEOUT)
        except Exception:
            pass
    return _docker




def _engine_image_and_port(engine, engine_version):
    """Docker image and in-container port for a cache engine.

    Valkey images live under the ``valkey/`` Docker Hub org and tag by
    major.minor (AWS engine versions are two-part: 7.2, 8.0, 8.1); redis tags
    by major. The official valkey image ships ``redis-*`` compatibility
    symlinks, so the redis-cli readiness/bootstrap probes work unchanged.
    """
    if engine == "valkey":
        parts = [p for p in (engine_version or "").split(".") if p]
        tag = ".".join(parts[:2]) if len(parts) >= 2 else (parts[0] if parts else "8.0")
        return apply_image_prefix(f"valkey/valkey:{tag}-alpine"), 6379
    if engine == "redis":
        return apply_image_prefix(f"redis:{engine_version.split('.')[0]}-alpine"), 6379
    return apply_image_prefix(f"memcached:{engine_version}-alpine"), 11211


def _image_is_local(docker_client, image: str) -> bool:
    """True when the image is already pulled.

    ``containers.run`` auto-pulls on ImageNotFound, so calling it with a cold
    cache blocks the request for as long as the pull takes. AWS returns
    ``creating`` in milliseconds and provisions asynchronously.
    """
    try:
        docker_client.images.get(image)
        return True
    except Exception:
        return False


_NODE_TLS_DIR = "/ministack-elasticache-tls"
# The certificate names the container's address, known only once it runs, so the
# server waits for the material; `ready` is the archive's last member.
_NODE_TLS_WRAPPER = (
    f"d={_NODE_TLS_DIR}; "
    'while [ ! -e "$d/ready" ]; do sleep 0.1; done; '
    'chown -R "$(stat -c %u:%g /data)" "$d"; '
    'exec docker-entrypoint.sh "$@"'
)


# A replication group's engine users, `default` included: written before the engine starts and
# whenever they change, then the engine is restarted to read it.
_ACL_FILE = "/ministack-elasticache.acl"


def _node_server_args(port, transit, auth_token, acl=False):
    args = ["--aclfile", _ACL_FILE] if acl else []
    if transit:
        args += ["--port", "0", "--tls-port", str(port),
                 "--tls-cert-file", f"{_NODE_TLS_DIR}/server.crt",
                 "--tls-key-file", f"{_NODE_TLS_DIR}/server.key",
                 "--tls-ca-cert-file", f"{_NODE_TLS_DIR}/ca.crt",
                 "--tls-auth-clients", "no", "--tls-replication", "yes"]
    if auth_token:
        args += (["--masterauth", auth_token] if acl else ["--requirepass", auth_token, "--masterauth", auth_token])
    return args


def _node_cli_args(transit, auth_token):
    args = ["--tls", "--cacert", f"{_NODE_TLS_DIR}/ca.crt", "-h", "127.0.0.1"] if transit else []
    if auth_token:
        args += ["-a", auth_token, "--no-auth-warning"]
    return args


def _install_node_tls(container, name, container_ip):
    from ministack.core.x509_utils import sign_leaf_certificate

    candidates = ("localhost", _MINISTACK_HOST, name, "127.0.0.1", "::1", container_ip)
    dns_names = [n for n in dict.fromkeys(candidates) if n and not _is_ip(n)]
    ips = [n for n in dict.fromkeys(candidates) if n and _is_ip(n)]
    ca_pem, ca_key = _ensure_serverless_ca()
    cert_pem, key_pem, _public = sign_leaf_certificate(
        ca_pem, ca_key, common_name=dns_names[0], san_dns=dns_names, san_ips=ips)
    if not container.put_archive("/", _serverless_tls_archive(ca_pem, cert_pem, key_pem, "")):
        raise RuntimeError("Docker rejected the TLS material")


def _record_auth(record):
    """The token a node starts with: the required one, or none while it is optional."""
    tokens = record.get("_auth_tokens") or []
    return tokens[-1] if tokens and not record.get("_auth_optional") else None


_port_counter_lock = _threading.Lock()


def _next_host_port():
    """The next host port from the counter that no other process holds, so a docker run
    does not fail with "port is already allocated"."""
    from ministack.services.rds import _is_host_port_free

    with _port_counter_lock:
        port = _port_counter[0]
        for _ in range(1000):
            if _is_host_port_free(port):
                break
            port += 1
        _port_counter[0] = port + 1
        return port


def _write_acl_file(container, acl):
    archive, data = io.BytesIO(), acl.encode()
    with tarfile.open(fileobj=archive, mode="w") as bundle:
        entry = tarfile.TarInfo(_ACL_FILE.lstrip("/"))
        entry.mode, entry.size = 0o644, len(data)
        bundle.addfile(entry, io.BytesIO(data))
    if not container.put_archive("/", archive.getvalue()):
        raise RuntimeError("Docker rejected the ACL file")


def _run_with_acl(docker_client, run_kwargs, acl):
    """containers.run, with the ACL file in place before the engine starts: it refuses to start without it."""
    if not acl:
        return docker_client.containers.run(**run_kwargs)
    if not _image_is_local(docker_client, run_kwargs["image"]):
        docker_client.images.pull(run_kwargs["image"])  # as containers.run would
    container = docker_client.containers.create(**run_kwargs)
    try:
        _write_acl_file(container, acl)
        container.start()
    except Exception:
        container.remove(force=True, v=True)
        raise
    return container


def _spawn_redis_container(name, engine, engine_version, labels, transit=False, auth_token=None, acl=None):
    """Start a redis/valkey/memcached container.

    Returns ``(host, port, container_id)``. On any failure (docker unavailable,
    image pull failed, etc.) returns ``(REDIS_DEFAULT_HOST, default_port, None)``
    so callers always have a usable endpoint shape — same fallback contract as
    the original inline spawn block.
    """
    default_port = REDIS_DEFAULT_PORT if engine in ("redis", "valkey") else 11211
    docker_client = _get_docker()
    if not docker_client:
        return REDIS_DEFAULT_HOST, default_port, None

    host_port = _next_host_port()
    endpoint_host = _MINISTACK_HOST
    endpoint_port = host_port

    image, container_port = _engine_image_and_port(engine, engine_version)
    redis_like = engine in ("redis", "valkey")
    tls = transit and redis_like
    acl = acl if redis_like else None
    container = None

    try:
        run_kwargs = dict(
            image=image, detach=True,
            ports={f"{container_port}/tcp": container_reaper.published_port(host_port)},
            name=name,
            labels=labels,
            volumes={},
        )
        server_args = _node_server_args(container_port, tls, auth_token if redis_like else None, bool(acl))
        if server_args:
            run_kwargs["command"] = server_args
        if tls:
            run_kwargs["entrypoint"] = ["sh", "-c", _NODE_TLS_WRAPPER, "ministack-elasticache-tls"]
        if DOCKER_NETWORK:
            run_kwargs["network"] = DOCKER_NETWORK
        container, host_port = container_reaper.run_on_free_port(
            docker_client, lambda kwargs: _run_with_acl(docker_client, kwargs, acl), run_kwargs, _next_host_port)
        endpoint_port = host_port
        container_ip = ""
        if DOCKER_NETWORK:
            container.reload()
            networks = container.attrs.get("NetworkSettings", {}).get("Networks", {})
            container_ip = networks.get(DOCKER_NETWORK, {}).get("IPAddress", "")
        if tls:
            _install_node_tls(container, name, container_ip)
        if DOCKER_NETWORK:
            if container_ip:
                endpoint_host = container_ip
                endpoint_port = container_port
                logger.info("ElastiCache: started %s container %s at %s:%s (network %s)",
                            engine, name, container_ip, container_port, DOCKER_NETWORK)
            else:
                logger.info("ElastiCache: started %s container %s on port %s", engine, name, host_port)
        else:
            logger.info("ElastiCache: started %s container %s on port %s", engine, name, host_port)
        return endpoint_host, endpoint_port, container.id
    except Exception as e:
        logger.warning("ElastiCache: Docker failed for %s: %s", name, e)
        if container is not None:
            _teardown_containers(docker_client, [container.id])
        return REDIS_DEFAULT_HOST, default_port, None


def _spawn_redis_cluster_node(name, engine, engine_version, labels, transit=False, auth_token=None, acl=None):
    """Spawn a redis/valkey container with cluster-mode enabled.

    Requires DOCKER_NETWORK to be set so nodes can reach each other on the
    cluster bus. Returns ``(container_ip, port, container_id)`` on success;
    ``(None, None, None)`` if docker is unavailable, DOCKER_NETWORK isn't set,
    or the spawn fails.
    """
    if not DOCKER_NETWORK:
        return None, None, None
    docker_client = _get_docker()
    if not docker_client:
        return None, None, None

    image, port = _engine_image_and_port(engine, engine_version)
    cmd = [
        "redis-server",
        "--cluster-enabled", "yes",
        "--cluster-config-file", "nodes.conf",
        "--cluster-node-timeout", "5000",
        "--port", str(port),
        "--appendonly", "no",
        "--protected-mode", "no",
        *_node_server_args(port, transit, auth_token, bool(acl)),
    ]
    if transit:
        cmd += ["--tls-cluster", "yes"]
    try:
        run_kwargs = dict(
            image=image,
            command=cmd,
            detach=True,
            name=name,
            labels=labels,
            network=DOCKER_NETWORK,
        )
        if transit:
            run_kwargs["entrypoint"] = ["sh", "-c", _NODE_TLS_WRAPPER, "ministack-elasticache-tls"]
        container = _run_with_acl(docker_client, run_kwargs, acl)
        container.reload()
        networks = container.attrs.get("NetworkSettings", {}).get("Networks", {})
        container_ip = networks.get(DOCKER_NETWORK, {}).get("IPAddress", "")
        if not container_ip:
            try:
                container.stop(timeout=2)
                container.remove(v=True)
            except Exception:
                pass
            logger.warning("ElastiCache: cluster node %s has no IP on network %s", name, DOCKER_NETWORK)
            return None, None, None
        if transit:
            try:
                _install_node_tls(container, name, container_ip)
            except Exception:
                _teardown_containers(docker_client, [container.id])
                raise
        logger.info("ElastiCache: started cluster node %s at %s:%s", name, container_ip, port)
        return container_ip, port, container.id
    except Exception as e:
        logger.warning("ElastiCache: cluster node spawn failed for %s: %s", name, e)
        return None, None, None


def _wait_redis_ready(container, timeout=15, cli_args=()):
    """Poll PING via docker exec until the node responds, up to ``timeout`` s.

    ``cli_args`` go before the command, e.g. the ``--tls`` flags a TLS-only
    server needs.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            result = container.exec_run(["redis-cli", *cli_args, "-p", "6379", "PING"])
            # Answered, as `default` may be off or unable to PING.
            if result.exit_code == 0 and any(r in result.output for r in (b"PONG", b"NOAUTH", b"NOPERM")):
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def _bootstrap_redis_cluster(bootstrap_container, node_addrs, replicas_per_shard, cli_args=()):
    """Run ``redis-cli --cluster create`` inside one of the nodes.

    ``node_addrs`` is a list of ``"ip:port"`` strings with primaries first,
    then replicas (which is the order ``redis-cli`` expects when
    ``--cluster-replicas N`` is set).
    """
    cmd = (
        ["redis-cli", *cli_args, "--cluster", "create"]
        + node_addrs
        + ["--cluster-replicas", str(replicas_per_shard), "--cluster-yes"]
    )
    try:
        result = bootstrap_container.exec_run(cmd, demux=False)
        if result.exit_code != 0:
            logger.warning("ElastiCache: cluster bootstrap failed (exit=%s): %s",
                           result.exit_code, result.output[:500] if result.output else "")
            return False
        return True
    except Exception as e:
        logger.warning("ElastiCache: cluster bootstrap exec failed: %s", e)
        return False


def _wait_cluster_ok(container, timeout=15, cli_args=()):
    """Poll ``CLUSTER INFO`` until ``cluster_state:ok`` is reported.

    ``cli_args`` are as for ``_wait_redis_ready``.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            result = container.exec_run(["redis-cli", *cli_args, "-p", "6379", "CLUSTER", "INFO"])
            if result.exit_code == 0 and b"cluster_state:ok" in result.output:
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def _teardown_containers(docker_client, container_ids):
    """Best-effort stop+remove for a list of container ids."""
    if not docker_client:
        return
    for cid in container_ids:
        try:
            c = docker_client.containers.get(cid)
            c.stop(timeout=2)
            c.remove(v=True)
        except Exception as e:
            logger.warning("ElastiCache: cleanup failed for %s: %s", cid, e)


def _build_real_cluster_rg(rg_id, engine, engine_version, num_node_groups, replicas_per_shard,
                           transit=False, auth_token=None, acl=None):
    """Spawn cluster-enabled nodes and run ``redis-cli --cluster create``.

    Returns ``(node_groups, container_ids)`` on success, or
    ``(None, container_ids)`` on failure (caller is responsible for tearing
    down ``container_ids`` in that case).

    Layout: N primaries first, then N×R replicas. ``redis-cli --cluster create``
    with ``--cluster-replicas R`` consumes that ordering and assigns shards.

    Caveat: cluster-mode containers are NOT persistent across ministack
    restarts. ``get_state`` strips ``_docker_container_ids`` from snapshots,
    and the boot-time reaper removes any pre-existing cluster containers,
    because the cluster bus state in each container is tied to ephemeral
    network identities. If persistence + cluster-mode are both required,
    that's a follow-up: re-spawn + re-bootstrap on restore.
    """
    docker_client = _get_docker()
    account_id = get_account_id()
    region = get_region()
    primaries = []        # list of {ng_id, ip, port, cid}
    replicas = []         # list of {ng_id, replica_idx, ip, port, cid}
    container_ids = []

    common_labels = {
        **container_reaper.own_labels("elasticache"),
        "rg_id": rg_id,
        "account_id": account_id,
        "region": region,
    }

    # Primary nodes first
    for ng_idx in range(1, num_node_groups + 1):
        ng_id = f"{ng_idx:04d}"
        name = f"ministack-elasticache-rg-{account_id}-{region}-{rg_id}-{ng_id}-p"
        ip, port, cid = _spawn_redis_cluster_node(
            name=name,
            engine=engine,
            engine_version=engine_version,
            labels={**common_labels, "node_group": ng_id, "role": "primary"},
            transit=transit, auth_token=auth_token, acl=acl,
        )
        if not cid:
            return None, container_ids
        container_ids.append(cid)
        primaries.append({"ng_id": ng_id, "ip": ip, "port": port, "cid": cid})

    # Replicas
    for ng_idx in range(1, num_node_groups + 1):
        ng_id = f"{ng_idx:04d}"
        for r in range(1, replicas_per_shard + 1):
            name = f"ministack-elasticache-rg-{account_id}-{region}-{rg_id}-{ng_id}-r{r}"
            ip, port, cid = _spawn_redis_cluster_node(
                name=name,
                engine=engine,
                engine_version=engine_version,
                labels={
                    **common_labels,
                    "node_group": ng_id,
                    "role": "replica",
                    "replica_idx": str(r),
                },
                transit=transit, auth_token=auth_token, acl=acl,
            )
            if not cid:
                return None, container_ids
            container_ids.append(cid)
            replicas.append({"ng_id": ng_id, "replica_idx": r, "ip": ip, "port": port, "cid": cid})

    cli_args = _node_cli_args(transit, auth_token)
    # Wait for every node to accept connections before bootstrapping.
    for node in primaries + replicas:
        try:
            container = docker_client.containers.get(node["cid"])
            if not _wait_redis_ready(container, cli_args=cli_args):
                logger.warning("ElastiCache: cluster node %s never reported PONG", node["cid"])
                return None, container_ids
        except Exception as e:
            logger.warning("ElastiCache: cluster node %s readiness check failed: %s", node["cid"], e)
            return None, container_ids

    # redis-cli --cluster create primary1:port primary2:port ... replica1:port ...
    addrs = [f"{n['ip']}:{n['port']}" for n in primaries] + [f"{n['ip']}:{n['port']}" for n in replicas]
    try:
        bootstrap = docker_client.containers.get(primaries[0]["cid"])
    except Exception as e:
        logger.warning("ElastiCache: bootstrap container lookup failed: %s", e)
        return None, container_ids

    if not _bootstrap_redis_cluster(bootstrap, addrs, replicas_per_shard, cli_args=cli_args):
        return None, container_ids

    if not _wait_cluster_ok(bootstrap, cli_args=cli_args):
        logger.warning("ElastiCache: cluster %s did not reach state:ok", rg_id)
        return None, container_ids

    # Build NodeGroups response shape.
    node_groups = []
    for primary in primaries:
        ng_id = primary["ng_id"]
        members = [{
            "CacheClusterId": f"{rg_id}-{ng_id}-001",
            "CacheNodeId": "0001",
            "CurrentRole": "primary",
            "PreferredAvailabilityZone": f"{get_region()}a",
            "ReadEndpoint": {"Address": primary["ip"], "Port": primary["port"]},
        }]
        shard_replicas = [r for r in replicas if r["ng_id"] == ng_id]
        for r in shard_replicas:
            members.append({
                "CacheClusterId": f"{rg_id}-{ng_id}-{r['replica_idx'] + 1:03d}",
                "CacheNodeId": "0001",
                "CurrentRole": "replica",
                "PreferredAvailabilityZone": f"{get_region()}{'abcdef'[r['replica_idx'] % 6]}",
                "ReadEndpoint": {"Address": r["ip"], "Port": r["port"]},
            })
        # ReaderEndpoint conventionally points at one of the replicas; pick first
        # if present, else the primary.
        reader = shard_replicas[0] if shard_replicas else primary
        node_groups.append({
            "NodeGroupId": ng_id,
            "Status": "available",
            "PrimaryEndpoint": {"Address": primary["ip"], "Port": primary["port"]},
            "ReaderEndpoint": {"Address": reader["ip"], "Port": reader["port"]},
            "NodeGroupMembers": members,
        })

    logger.info("ElastiCache: real cluster bootstrap succeeded for %s (%d shards, %d replicas/shard)",
                rg_id, num_node_groups, replicas_per_shard)
    return node_groups, container_ids


def _arn_cluster(cluster_id):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:cluster:{cluster_id}"


def _arn_replication_group(rg_id):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:replicationgroup:{rg_id}"


def _arn_subnet_group(name):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:subnetgroup:{name}"


def _arn_param_group(name):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:parametergroup:{name}"


def _arn_snapshot(name):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:snapshot:{name}"


def _resolve_taggable_elasticache_arn(arn):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None, _error("InvalidParameterValue", f"Invalid resource ARN: {arn}", 400)

    if (
        spec.partition != "aws"
        or spec.service != "elasticache"
        or spec.region != get_region()
        or spec.account_id != get_account_id()
    ):
        return None, _error("InvalidParameterValue", f"Invalid resource ARN: {arn}", 400)

    resource_type, sep, name = spec.resource.partition(":")
    if not sep or not name:
        return None, _error("InvalidParameterValue", f"Invalid resource ARN: {arn}", 400)

    resources = {
        "cluster": (_clusters, "CacheClusterNotFound", f"Cluster {name} not found", "CacheClusterArn"),
        "replicationgroup": (
            _replication_groups,
            "ReplicationGroupNotFoundFault",
            f"Replication group {name} not found",
            "ARN",
        ),
        "subnetgroup": (
            _subnet_groups,
            "CacheSubnetGroupNotFoundFault",
            f"Cache subnet group {name} not found.",
            "ARN",
        ),
        "parametergroup": (
            _param_groups,
            "CacheParameterGroupNotFound",
            f"Cache parameter group {name} not found.",
            "ARN",
        ),
        "snapshot": (_snapshots, "SnapshotNotFoundFault", f"Snapshot {name} not found", "ARN"),
        "user": (_users, "UserNotFound", f"User {name} not found", "ARN"),
        "usergroup": (_user_groups, "UserGroupNotFound", f"User group {name} not found", "ARN"),
        "serverlesscache": (
            _serverless_caches,
            "ServerlessCacheNotFoundFault",
            f"Serverless cache {name} not found.",
            "ARN",
        ),
    }
    entry = resources.get(resource_type)
    if not entry:
        return None, _error("InvalidParameterValue", f"Invalid resource ARN: {arn}", 400)

    store, code, message, arn_key = entry
    record = store.get(name)
    if not record or record.get(arn_key) != arn:
        # botocore: every one of these faults is 404 except CacheSubnetGroupNotFoundFault (400).
        return None, _error(code, message, 400 if code == "CacheSubnetGroupNotFoundFault" else 404)
    return arn, None


def _record_event(source_id, source_type, message):
    lst = _events_list()
    lst.append({
        "Seq": lst[-1].get("Seq", len(lst) - 1) + 1 if lst else 0,
        "SourceIdentifier": source_id,
        "SourceType": source_type,
        "Message": message,
        "Date": time.time(),
    })
    if len(lst) > 500:
        lst[:] = lst[-500:]


async def handle_request(method, path, headers, body, query_params):
    # Lazy-respawn any clusters / replication groups that were restored
    # from disk (issue #853). Cheap fast-path when nothing's pending.
    _ensure_live_containers()
    _seed_default_param_groups()
    _seed_default_user()
    params = dict(query_params)
    if method == "POST" and body:
        form_params = parse_qs(body.decode("utf-8", errors="replace"))
        for k, v in form_params.items():
            params[k] = v

    action = _p(params, "Action")

    handlers = {
        "CreateCacheCluster": _create_cache_cluster,
        "DeleteCacheCluster": _delete_cache_cluster,
        "DescribeCacheClusters": _describe_cache_clusters,
        "ModifyCacheCluster": _modify_cache_cluster,
        "RebootCacheCluster": _reboot_cache_cluster,
        "CreateReplicationGroup": _create_replication_group,
        "DeleteReplicationGroup": _delete_replication_group,
        "DescribeReplicationGroups": _describe_replication_groups,
        "ModifyReplicationGroup": _modify_replication_group,
        "IncreaseReplicaCount": _increase_replica_count,
        "DecreaseReplicaCount": _decrease_replica_count,
        "CreateCacheSubnetGroup": _create_subnet_group,
        "DescribeCacheSubnetGroups": _describe_subnet_groups,
        "DeleteCacheSubnetGroup": _delete_subnet_group,
        "ModifyCacheSubnetGroup": _modify_subnet_group,
        "CreateCacheParameterGroup": _create_param_group,
        "DescribeCacheParameterGroups": _describe_param_groups,
        "DeleteCacheParameterGroup": _delete_param_group,
        "DescribeCacheParameters": _describe_cache_parameters,
        "ModifyCacheParameterGroup": _modify_cache_parameter_group,
        "ResetCacheParameterGroup": _reset_cache_parameter_group,
        "DescribeCacheEngineVersions": _describe_engine_versions,
        "CreateUser": _create_user,
        "DescribeUsers": _describe_users,
        "DeleteUser": _delete_user,
        "ModifyUser": _modify_user,
        "CreateUserGroup": _create_user_group,
        "DescribeUserGroups": _describe_user_groups,
        "DeleteUserGroup": _delete_user_group,
        "ModifyUserGroup": _modify_user_group,
        "ListTagsForResource": _list_tags,
        "AddTagsToResource": _add_tags,
        "RemoveTagsFromResource": _remove_tags,
        "CreateSnapshot": _create_snapshot,
        "DeleteSnapshot": _delete_snapshot,
        "DescribeSnapshots": _describe_snapshots,
        "CreateServerlessCache": _create_serverless_cache,
        "DescribeServerlessCaches": _describe_serverless_caches,
        "ModifyServerlessCache": _modify_serverless_cache,
        "DeleteServerlessCache": _delete_serverless_cache,
        "DescribeEvents": _describe_events,
    }

    handler = handlers.get(action)
    if not handler:
        return _error("InvalidAction", f"Unknown ElastiCache action: {action}", 400)
    # Docker-backed actions block on the daemon — a cold image pull is minutes —
    # and would hold the event loop for every other service. Shared pool, not a
    # dedicated thread: a Redis/Valkey container never calls back into MiniStack.
    if action in _DOCKER_BACKED_ACTIONS:
        return await run_offloop(handler, params)
    return handler(params)


# ---- Cache Clusters ----

def _create_cache_cluster(p):
    cluster_id = _p(p, "CacheClusterId")
    engine = _p(p, "Engine") or "redis"
    engine_version = _p(p, "EngineVersion") or {"redis": "7.0.12", "valkey": "8.0"}.get(engine, "1.6.17")
    node_type = _p(p, "CacheNodeType") or "cache.t3.micro"
    num_nodes = int(_p(p, "NumCacheNodes") or "1")

    if cluster_id in _clusters:
        return _error("CacheClusterAlreadyExists", f"Cluster {cluster_id} already exists", 400)
    transit = _p(p, "TransitEncryptionEnabled", "false").lower() == "true"
    auth_token = _p(p, "AuthToken")
    if auth_token and not transit:
        return _error("InvalidParameterValue",
                      "The AUTH token is only supported when encryption-in-transit is enabled", 400)

    arn = _arn_cluster(cluster_id)
    account_id = get_account_id()
    region = get_region()
    _spawn_kwargs = dict(
        name=f"ministack-elasticache-{account_id}-{region}-{cluster_id}",
        engine=engine,
        engine_version=engine_version,
        transit=transit,
        auth_token=auth_token or None,
        labels={
            **container_reaper.own_labels("elasticache"),
            "cluster_id": cluster_id,
            "account_id": account_id,
            "region": region,
        },
    )
    _image, _port = _engine_image_and_port(engine, engine_version)
    _dc = _get_docker()
    _deferred = bool(_dc) and not _image_is_local(_dc, _image)
    if _deferred:
        # Cold image cache: pulling inside CreateCacheCluster would block the
        # API for as long as the pull takes. AWS returns `creating` at once, so
        # spawn in the background and flip to `available` when it lands.
        endpoint_host, endpoint_port, docker_container_id = "localhost", _port, None
    else:
        endpoint_host, endpoint_port, docker_container_id = _spawn_redis_container(**_spawn_kwargs)

    subnet_group = _p(p, "CacheSubnetGroupName") or "default"
    param_group_name = _p(p, "CacheParameterGroupName") or _default_param_group_for_engine(engine, engine_version)

    _clusters[cluster_id] = {
        "CacheClusterId": cluster_id,
        "CacheClusterArn": arn,
        "CacheClusterStatus": "creating" if _deferred else "available",
        "Engine": engine,
        "EngineVersion": engine_version,
        "CacheNodeType": node_type,
        "NumCacheNodes": num_nodes,
        "CacheClusterCreateTime": time.time(),
        "PreferredAvailabilityZone": _p(p, "PreferredAvailabilityZone") or f"{get_region()}a",
        "CacheParameterGroup": {
            "CacheParameterGroupName": param_group_name,
            "ParameterApplyStatus": "in-sync",
        },
        "CacheSubnetGroupName": subnet_group,
        "AutoMinorVersionUpgrade": _p(p, "AutoMinorVersionUpgrade", "true").lower() == "true",
        "SecurityGroups": _security_group_memberships(p),
        "LogDeliveryConfigurations": _extract_log_delivery_configs(p),
        **_sent_members(p),
        "ReplicationGroupId": _p(p, "ReplicationGroupId") or "",
        "SnapshotRetentionLimit": int(_p(p, "SnapshotRetentionLimit") or "0"),
        "SnapshotWindow": _p(p, "SnapshotWindow") or "05:00-06:00",
        "PreferredMaintenanceWindow": _p(p, "PreferredMaintenanceWindow") or "sun:05:00-sun:06:00",
        "AuthTokenEnabled": bool(auth_token),
        "TransitEncryptionEnabled": transit,
        "TransitEncryptionMode": (_p(p, "TransitEncryptionMode") or "required") if transit else None,
        "AtRestEncryptionEnabled": False,
        "_auth_tokens": [auth_token] if auth_token else [],
        "CacheNodes": [
            {
                "CacheNodeId": f"{i:04d}",
                "CacheNodeStatus": "available",
                "CacheNodeCreateTime": time.time(),
                "Endpoint": {"Address": endpoint_host, "Port": endpoint_port},
                "ParameterGroupStatus": "in-sync",
                "SourceCacheNodeId": "",
            }
            for i in range(1, num_nodes + 1)
        ],
        "_docker_container_id": docker_container_id,
        "_endpoint": {"Address": endpoint_host, "Port": endpoint_port},
    }

    if _deferred:
        # Pull + start off the request path; the cluster reports `creating`
        # until this lands, exactly as AWS does.
        created_record = _clusters[cluster_id]

        def _finish_cluster_start():
            try:
                host, port, cid = _spawn_redis_container(**_spawn_kwargs)
            except Exception:
                with resource_lock("elasticache", cluster_id):
                    rec = _clusters.get(cluster_id)
                    if rec is created_record:
                        rec["CacheClusterStatus"] = "create-failed"
                return
            # Publish under the lock so a DeleteCacheCluster cannot land between
            # the "is it still there" check and the write. Identity, not
            # truthiness: a same-named cluster created after a delete is a
            # different resource and must not adopt this container.
            with resource_lock("elasticache", cluster_id):
                rec = _clusters.get(cluster_id)
                orphaned = rec is not created_record or rec.get("_deleting")
                if not orphaned:
                    rec["_docker_container_id"] = cid
                    _publish_endpoint(rec, host, port)
                    rec["CacheClusterStatus"] = "available"
            if orphaned:
                # Deleted while the image was pulling. Nothing references this
                # container and the periodic reaper only touches created / dead
                # / exited, never a *running* one — so it would run forever.
                # Torn down outside the lock: Docker calls never hold it.
                _teardown_containers(_get_docker(), [cid])

        spawn_background(contextvars.copy_context().run, _finish_cluster_start,
                         thread_name=f"ministack-elasticache-start-{cluster_id}")

    if _p(p, "NotificationTopicArn"):
        _clusters[cluster_id]["NotificationConfiguration"] = {
            "TopicArn": _p(p, "NotificationTopicArn"), "TopicStatus": "active"}
    _tags[arn] = _extract_tags(p)

    _record_event(cluster_id, "cache-cluster", "Cache cluster created")
    return _xml_cluster_response("CreateCacheClusterResponse", "CreateCacheClusterResult", _clusters[cluster_id])


def _publish_endpoint(rec: dict, host: str, port: int) -> None:
    """Write the cluster's endpoint everywhere a reader looks for it.

    The deferred-start bug was two writers disagreeing about the key: create
    recorded ``_endpoint`` and ``CacheNodes[].Endpoint`` (with the *engine
    default* port, since no container existed yet), while the finisher updated
    only ``ConfigurationEndpoint``. Every Describe path reads the first two, so a
    cold-image create reported ``localhost:6379`` for the rest of its life while
    the container was on the allocated host port. One writer, so they cannot
    drift apart again.
    """
    endpoint = {"Address": host, "Port": port}
    rec["_endpoint"] = dict(endpoint)
    for node in rec.get("CacheNodes") or []:
        node["Endpoint"] = dict(endpoint)
    if rec.get("ConfigurationEndpoint") is not None or "ConfigurationEndpoint" in rec:
        rec["ConfigurationEndpoint"] = dict(endpoint)


def _delete_cache_cluster(p):
    cluster_id = _p(p, "CacheClusterId")
    # Claim the record under the lock and leave a tombstone, so a deferred
    # start still in flight sees the delete and reclaims what it started
    # instead of publishing a container nobody references.
    with resource_lock("elasticache", cluster_id):
        cluster = _clusters.get(cluster_id)
        if not cluster:
            return _error("CacheClusterNotFound", f"Cluster {cluster_id} not found", 404)
        cluster["_deleting"] = True
        cluster["CacheClusterStatus"] = "deleting"
        container_id = cluster.get("_docker_container_id")
        del _clusters[cluster_id]

    docker_client = _get_docker()
    if docker_client:
        # By id *or* by the deterministic name. The id alone is not enough: a
        # delete can arrive before the deferred start has published one, and
        # then nothing would ever reclaim the container. Two independent
        # handles, so a leak needs both to miss.
        for locate in (
            (lambda: docker_client.containers.get(container_id)) if container_id else None,
            lambda: docker_client.containers.get(
                f"ministack-elasticache-{get_account_id()}-{get_region()}-{cluster_id}"),
        ):
            if locate is None:
                continue
            try:
                container = locate()
            except Exception:
                continue
            try:
                container.stop(timeout=5)
                container.remove(v=True)
            except Exception as e:
                logger.warning("ElastiCache: failed to remove container for %s: %s", cluster_id, e)
            break
    _tags.pop(cluster.get("CacheClusterArn", ""), None)
    _record_event(cluster_id, "cache-cluster", "Cache cluster deleted")
    return _xml_cluster_response("DeleteCacheClusterResponse", "DeleteCacheClusterResult", cluster)


def _describe_cache_clusters(p):
    cluster_id = _p(p, "CacheClusterId")
    if cluster_id:
        cluster = _clusters.get(cluster_id)
        if not cluster:
            return _error("CacheClusterNotFound", f"Cluster {cluster_id} not found", 404)
        clusters = [cluster]
    else:
        clusters = list(_clusters.values())
    clusters, marker, err = _marker_page(p, clusters, 100)
    if err:
        return err
    members = "".join(_cluster_xml(c) for c in clusters)
    return _xml(200, "DescribeCacheClustersResponse",
        f"<DescribeCacheClustersResult>{marker}<CacheClusters>{members}</CacheClusters></DescribeCacheClustersResult>")


def _security_group_memberships(p):
    return [{"SecurityGroupId": sg_id, "Status": "active"}
            for sg_id in _extract_configs(p, "SecurityGroupIds", ("SecurityGroupId", "member"))]


def _sent_members(p, members=("NetworkType", "IpDiscovery")):
    return {m: _p(p, m) for m in members if _p(p, m)}


def _modified_log_delivery_configs(p, current):
    """The log deliveries after a Modify: each LogType sent replaces its entry, Enabled=false removes it."""
    configs = {c.get("LogType"): c for c in current or []}
    sent = False
    for prefix in ("LogDeliveryConfigurations.LogDeliveryConfigurationRequest", "LogDeliveryConfigurations.member"):
        idx = 1
        while _p(p, f"{prefix}.{idx}.LogType"):
            sent = True
            if _p(p, f"{prefix}.{idx}.Enabled", "true").lower() != "true":
                configs.pop(_p(p, f"{prefix}.{idx}.LogType"), None)
            idx += 1
    for config in _extract_log_delivery_configs(p):
        configs[config["LogType"]] = config
    return list(configs.values()) if sent else None


def _apply_common_modify(record, p):
    """The ModifyCacheCluster / ModifyReplicationGroup members a cache cluster stores."""
    if _p(p, "AutoMinorVersionUpgrade"):
        record["AutoMinorVersionUpgrade"] = _p(p, "AutoMinorVersionUpgrade").lower() == "true"
    if _security_group_memberships(p):
        record["SecurityGroups"] = _security_group_memberships(p)
    configs = _modified_log_delivery_configs(p, record.get("LogDeliveryConfigurations"))
    if configs is not None:
        record["LogDeliveryConfigurations"] = configs
    record.update(_sent_members(p, ("IpDiscovery",)))
    if _p(p, "NotificationTopicArn") or _p(p, "NotificationTopicStatus"):
        notification = record.setdefault("NotificationConfiguration", {"TopicStatus": "active"})
        if _p(p, "NotificationTopicArn"):
            notification["TopicArn"] = _p(p, "NotificationTopicArn")
        if _p(p, "NotificationTopicStatus"):
            notification["TopicStatus"] = _p(p, "NotificationTopicStatus")


def _modify_cache_cluster(p):
    cluster_id = _p(p, "CacheClusterId")
    cluster = _clusters.get(cluster_id)
    if not cluster:
        return _error("CacheClusterNotFound", f"Cluster {cluster_id} not found", 404)

    if _p(p, "NumCacheNodes"):
        new_count = int(_p(p, "NumCacheNodes"))
        old_count = cluster["NumCacheNodes"]
        cluster["NumCacheNodes"] = new_count
        ep = cluster.get("_endpoint", {})
        if new_count > old_count:
            for i in range(old_count + 1, new_count + 1):
                cluster["CacheNodes"].append({
                    "CacheNodeId": f"{i:04d}",
                    "CacheNodeStatus": "available",
                    "CacheNodeCreateTime": time.time(),
                    "Endpoint": {"Address": ep.get("Address", "localhost"), "Port": ep.get("Port", 6379)},
                    "ParameterGroupStatus": "in-sync",
                    "SourceCacheNodeId": "",
                })
        elif new_count < old_count:
            cluster["CacheNodes"] = cluster["CacheNodes"][:new_count]
    if _p(p, "CacheNodeType"):
        cluster["CacheNodeType"] = _p(p, "CacheNodeType")
    if _p(p, "EngineVersion"):
        cluster["EngineVersion"] = _p(p, "EngineVersion")
    if _p(p, "SnapshotRetentionLimit"):
        cluster["SnapshotRetentionLimit"] = int(_p(p, "SnapshotRetentionLimit"))
    if _p(p, "SnapshotWindow"):
        cluster["SnapshotWindow"] = _p(p, "SnapshotWindow")
    if _p(p, "PreferredMaintenanceWindow"):
        cluster["PreferredMaintenanceWindow"] = _p(p, "PreferredMaintenanceWindow")
    if _p(p, "CacheParameterGroupName"):
        cluster["CacheParameterGroup"]["CacheParameterGroupName"] = _p(p, "CacheParameterGroupName")
    _apply_common_modify(cluster, p)

    _record_event(cluster_id, "cache-cluster", "Cache cluster modified")
    return _xml_cluster_response("ModifyCacheClusterResponse", "ModifyCacheClusterResult", cluster)


def _reboot_cache_cluster(p):
    cluster_id = _p(p, "CacheClusterId")
    cluster = _clusters.get(cluster_id)
    if not cluster:
        return _error("CacheClusterNotFound", f"Cluster {cluster_id} not found", 404)
    _record_event(cluster_id, "cache-cluster", "Cache cluster rebooted")
    return _xml_cluster_response("RebootCacheClusterResponse", "RebootCacheClusterResult", cluster)


# ---- Replication Groups ----

def _create_replication_group(p):
    rg_id = _p(p, "ReplicationGroupId")
    desc = _p(p, "ReplicationGroupDescription") or ""
    node_type = _p(p, "CacheNodeType") or "cache.t3.micro"
    engine = _p(p, "Engine") or "redis"
    engine_version = _p(p, "EngineVersion") or ("8.0" if engine == "valkey" else "7.0.12")
    num_node_groups = int(_p(p, "NumNodeGroups") or "1")
    num_cache_clusters = int(_p(p, "NumCacheClusters") or "1")
    replicas_per_node_group = int(_p(p, "ReplicasPerNodeGroup") or max(num_cache_clusters - 1, 0))
    arn = _arn_replication_group(rg_id)

    if rg_id in _replication_groups:
        return _error("ReplicationGroupAlreadyExists",
                       f"Replication group {rg_id} already exists", 400)

    validation_error = _validate_create_replication_group_request(p)
    if validation_error:
        return validation_error
    transit = _p(p, "TransitEncryptionEnabled", "false").lower() == "true"
    transit_mode = (_p(p, "TransitEncryptionMode") or "required") if transit else None
    auth_token = _p(p, "AuthToken")
    if auth_token and not transit:
        return _error("InvalidParameterValue",
                      "The AUTH token is only supported when encryption-in-transit is enabled", 400)
    if auth_token and transit_mode == "preferred":
        return _error("InvalidParameterCombination",
                      "Transit encryption preferred is not supported with access control enabled clusters.", 400)
    at_rest = _p(p, "AtRestEncryptionEnabled", "true" if engine == "valkey" else "false").lower() == "true"

    # AWS rejects NumNodeGroups=2: cluster-mode-enabled requires the redis-
    # cluster minimum of 3 masters; cluster-mode-disabled requires 1.
    if num_node_groups == 2:
        return _error(
            "InvalidParameterValue",
            "NumNodeGroups must be either 1 (cluster-mode disabled) or "
            "at least 3 (cluster-mode enabled).",
            400,
        )

    # Three paths for the spawn step:
    #   (a) Real cluster-mode bootstrap — only when ALL of: num_node_groups>1,
    #       engine=redis/valkey, ELASTICACHE_CLUSTER_MODE_REAL=1, DOCKER_NETWORK
    #       set, docker reachable. Spawns N×(1+R) cluster-enabled nodes and runs
    #       ``redis-cli --cluster create`` so CLUSTER SLOTS is real.
    #   (b) Per-shard fan-out — num_node_groups>=1 but cluster-mode prerequisites
    #       not met. One container per shard, members within a shard share the
    #       endpoint. Replication is faked, but PrimaryEndpoint is live.
    #   (c) Fallback — docker unavailable; endpoints point at the shared sidecar.
    container_ids = []
    node_groups = []
    ng_configs = _node_group_configs(p)

    use_real_cluster = (
        num_node_groups > 1
        and engine in ("redis", "valkey")
        and ELASTICACHE_CLUSTER_MODE_REAL
        and DOCKER_NETWORK
        and _get_docker() is not None
    )

    if num_node_groups > 1 and not use_real_cluster:
        logger.warning(
            "ElastiCache: NumNodeGroups=%d on RG %s — running per-shard fan-out "
            "(cluster-mode discovery not enabled). Set ELASTICACHE_CLUSTER_MODE_REAL=1 "
            "and DOCKER_NETWORK to enable real CLUSTER SLOTS routing.",
            num_node_groups, rg_id,
        )

    # The engines start without the user groups, which are applied once the group is recorded:
    # a real cluster is bootstrapped through `default`.
    acl = _engine_acl({"Engine": engine, "EngineVersion": engine_version,
                       "_auth_tokens": [auth_token] if auth_token else []}, None, None)
    if use_real_cluster:
        node_groups, container_ids = _build_real_cluster_rg(
            rg_id, engine, engine_version, num_node_groups, replicas_per_node_group,
            transit=transit, auth_token=auth_token or None, acl=acl,
        )
        if node_groups is None:
            # Bootstrap failed — clean up partial state and fall back.
            _teardown_containers(_get_docker(), container_ids)
            container_ids = []
            node_groups = []
            logger.warning("ElastiCache: real cluster bootstrap failed for %s — "
                           "falling back to per-shard fan-out.", rg_id)

    if not node_groups:
        # Path (b) or (c): per-shard fan-out / fallback.
        account_id = get_account_id()
        region = get_region()
        for ng_idx in range(1, num_node_groups + 1):
            cfg = ng_configs[ng_idx - 1] if ng_idx <= len(ng_configs) else {}
            ng_id = cfg.get("NodeGroupId") or f"{ng_idx:04d}"
            shard_host, shard_port, cid = _spawn_redis_container(
                name=f"ministack-elasticache-rg-{account_id}-{region}-{rg_id}-{ng_id}",
                engine=engine,
                engine_version=engine_version,
                transit=transit,
                auth_token=auth_token or None,
                acl=acl,
                labels={
                    **container_reaper.own_labels("elasticache"),
                    "rg_id": rg_id,
                    "node_group": ng_id,
                    "account_id": account_id,
                    "region": region,
                },
            )
            if cid:
                container_ids.append(cid)
            members = []
            replica_count = int(cfg.get("ReplicaCount") or replicas_per_node_group)
            for r in range(replica_count + 1):
                role = "primary" if r == 0 else "replica"
                members.append({
                    "CacheClusterId": f"{rg_id}-{ng_id}-{r + 1:03d}",
                    "CacheNodeId": "0001",
                    "CurrentRole": role,
                    "PreferredAvailabilityZone": f"{get_region()}{'abcdef'[r % 6]}",
                    "ReadEndpoint": {"Address": shard_host, "Port": shard_port},
                })
            node_groups.append({
                "NodeGroupId": ng_id,
                "Status": "available",
                "PrimaryEndpoint": {"Address": shard_host, "Port": shard_port},
                "ReaderEndpoint": {"Address": shard_host, "Port": shard_port},
                "NodeGroupMembers": members,
            })

    for ng, cfg in zip(node_groups, ng_configs):
        if cfg.get("NodeGroupId"):
            ng["NodeGroupId"] = cfg["NodeGroupId"]
        if cfg.get("Slots"):
            ng["Slots"] = cfg["Slots"]
        azs = [cfg.get("PrimaryAvailabilityZone")] + cfg.get("ReplicaAvailabilityZones", [])
        for m, az in zip(ng.get("NodeGroupMembers", []), azs):
            if az:
                m["PreferredAvailabilityZone"] = az

    # Configuration endpoint (cluster-mode-enabled): point at the first shard's
    # primary. With real cluster bootstrap, clients use this to discover full
    # topology via CLUSTER SLOTS; without it, this is a single-target endpoint.
    config_ep = None
    if num_node_groups > 1 and node_groups:
        config_ep = node_groups[0]["PrimaryEndpoint"]

    user_group_ids = _extract_configs(p, "UserGroupIds", ("member", "UserGroupId"))
    subnet_group = _p(p, "CacheSubnetGroupName") or "default"
    cluster_mode = _p(p, "ClusterMode") or ("enabled" if num_node_groups > 1 else "disabled")
    cluster_enabled = cluster_mode == "enabled"
    param_group_name = _p(p, "CacheParameterGroupName") or _default_param_group_for_engine(
        engine, engine_version, cluster_enabled=cluster_enabled)
    maintenance_window = _p(p, "PreferredMaintenanceWindow") or "sun:05:00-sun:06:00"
    snapshot_retention_limit = int(_p(p, "SnapshotRetentionLimit") or "0")
    snapshot_window = _p(p, "SnapshotWindow") or "05:00-06:00"
    security_groups = []
    for sg_id in _extract_configs(p, "SecurityGroupIds", ("SecurityGroupId", "member")):
        security_groups.append({"SecurityGroupId": sg_id, "Status": "active"})
    log_delivery_configs = _extract_log_delivery_configs(p)
    member_cluster_ids = []
    for ng in node_groups:
        for m in ng.get("NodeGroupMembers", []):
            member_cluster_ids.append(m["CacheClusterId"])

    _replication_groups[rg_id] = {
        "ReplicationGroupId": rg_id,
        "Description": desc,
        "Status": "available",
        "MemberClusters": member_cluster_ids,
        "NodeGroups": node_groups,
        "SnapshottingClusterId": "",
        "SnapshotRetentionLimit": snapshot_retention_limit,
        "SnapshotWindow": snapshot_window,
        "Engine": engine,
        "EngineVersion": engine_version,
        "ClusterEnabled": num_node_groups > 1,
        "ClusterMode": cluster_mode,
        "CacheNodeType": node_type,
        "CacheParameterGroupName": param_group_name,
        "CacheSubnetGroupName": subnet_group,
        "PreferredMaintenanceWindow": maintenance_window,
        "SecurityGroups": security_groups,
        "AuthTokenEnabled": bool(auth_token),
        "TransitEncryptionEnabled": transit,
        "TransitEncryptionMode": transit_mode,
        "AtRestEncryptionEnabled": at_rest,
        "_auth_tokens": [auth_token] if auth_token else [],
        "AutoMinorVersionUpgrade": _p(p, "AutoMinorVersionUpgrade", "true").lower() == "true",
        "AutomaticFailover": "enabled" if _p(p, "AutomaticFailoverEnabled", "false").lower() == "true" else "disabled",
        "MultiAZ": "enabled" if _p(p, "MultiAZEnabled", "false").lower() == "true" else "disabled",
        "LogDeliveryConfigurations": log_delivery_configs,
        "UserGroupIds": user_group_ids,
        **_sent_members(p, ("KmsKeyId", "NetworkType", "IpDiscovery", "Durability")),
        "ConfigurationEndpoint": config_ep,
        "ARN": arn,
        "_num_node_groups": num_node_groups,
        "_replicas_per_node_group": replicas_per_node_group,
        "_docker_container_ids": container_ids,
    }
    if _p(p, "DataTieringEnabled"):
        _replication_groups[rg_id]["DataTiering"] = (
            "enabled" if _p(p, "DataTieringEnabled").lower() == "true" else "disabled")

    _tags[arn] = _extract_tags(p)

    for ng in node_groups:
        for m in ng.get("NodeGroupMembers", []):
            cluster_id = m["CacheClusterId"]
            cluster_arn = _arn_cluster(cluster_id)
            endpoint = m.get("ReadEndpoint", {}) or ng.get("PrimaryEndpoint", {})
            _clusters[cluster_id] = {
                "CacheClusterId": cluster_id,
                "CacheClusterArn": cluster_arn,
                "CacheClusterStatus": "available",
                "Engine": engine,
                "EngineVersion": engine_version,
                "CacheNodeType": node_type,
                "NumCacheNodes": 1,
                "CacheClusterCreateTime": time.time(),
                "PreferredAvailabilityZone": m.get("PreferredAvailabilityZone", f"{get_region()}a"),
                "CacheParameterGroup": {
                    "CacheParameterGroupName": param_group_name,
                    "ParameterApplyStatus": "in-sync",
                },
                "CacheSubnetGroupName": subnet_group,
                "AutoMinorVersionUpgrade": _p(p, "AutoMinorVersionUpgrade", "true").lower() == "true",
                "SecurityGroups": security_groups,
                "ReplicationGroupId": rg_id,
                "SnapshotRetentionLimit": snapshot_retention_limit,
                "SnapshotWindow": snapshot_window,
                "PreferredMaintenanceWindow": maintenance_window,
                "LogDeliveryConfigurations": log_delivery_configs,
                "AtRestEncryptionEnabled": at_rest,
                "AuthTokenEnabled": bool(auth_token),
                "TransitEncryptionEnabled": transit,
                "TransitEncryptionMode": transit_mode,
                **_sent_members(p),
                **({"NotificationConfiguration": {"TopicArn": _p(p, "NotificationTopicArn"), "TopicStatus": "active"}}
                   if _p(p, "NotificationTopicArn") else {}),
                "CacheNodes": [
                    {
                        "CacheNodeId": m.get("CacheNodeId", "0001"),
                        "CacheNodeStatus": "available",
                        "CacheNodeCreateTime": time.time(),
                        "Endpoint": endpoint,
                        "ParameterGroupStatus": "in-sync",
                        "SourceCacheNodeId": "",
                    }
                ],
                "_docker_container_id": None,
                "_endpoint": endpoint,
            }
            _tags[cluster_arn] = _copy_tag_list(_tags[arn])

    _record_event(rg_id, "replication-group", "Replication group created")
    _stamp_replication_group_on_user_groups(rg_id, user_group_ids)
    if user_group_ids:
        _apply_user_groups(_replication_groups[rg_id], get_account_id(), get_region())
    return _xml(200, "CreateReplicationGroupResponse",
        f"<CreateReplicationGroupResult><ReplicationGroup>{_rg_xml(_replication_groups[rg_id])}</ReplicationGroup></CreateReplicationGroupResult>")


def _delete_replication_group(p):
    rg_id = _p(p, "ReplicationGroupId")
    rg = _replication_groups.pop(rg_id, None)
    if not rg:
        return _error("ReplicationGroupNotFoundFault", f"Replication group {rg_id} not found", 404)

    docker_client = _get_docker()
    if docker_client:
        for cid in rg.get("_docker_container_ids") or []:
            try:
                container = docker_client.containers.get(cid)
                container.stop(timeout=5)
                container.remove(v=True)
            except Exception as e:
                logger.warning("ElastiCache: failed to remove RG container %s for %s: %s", cid, rg_id, e)

    _tags.pop(rg.get("ARN", ""), None)
    for cluster_id in rg.get("MemberClusters") or []:
        cluster = _clusters.pop(cluster_id, None)
        if cluster:
            _tags.pop(cluster.get("CacheClusterArn", ""), None)
    _record_event(rg_id, "replication-group", "Replication group deleted")
    _unstamp_replication_group_from_user_groups(rg_id, rg.get("UserGroupIds", []))
    return _xml(200, "DeleteReplicationGroupResponse",
        f"<DeleteReplicationGroupResult><ReplicationGroup>{_rg_xml(rg)}</ReplicationGroup></DeleteReplicationGroupResult>")


def _describe_replication_groups(p):
    rg_id = _p(p, "ReplicationGroupId")
    if rg_id:
        rg = _replication_groups.get(rg_id)
        if not rg:
            return _error("ReplicationGroupNotFoundFault", f"Replication group {rg_id} not found", 404)
        groups = [rg]
    else:
        groups = list(_replication_groups.values())
    groups, marker, err = _marker_page(p, groups, 100)
    if err:
        return err
    # AWS shape: ReplicationGroupList.member.locationName = "ReplicationGroup".
    # Strict SDKs (aws-sdk-go-v2, Java/Rust v2) parse a <member>-wrapped list as empty.
    members = "".join(f"<ReplicationGroup>{_rg_xml(g)}</ReplicationGroup>" for g in groups)
    return _xml(200, "DescribeReplicationGroupsResponse",
        f"<DescribeReplicationGroupsResult>{marker}<ReplicationGroups>{members}</ReplicationGroups></DescribeReplicationGroupsResult>")


def _modify_replication_group(p):
    rg_id = _p(p, "ReplicationGroupId")
    rg = _replication_groups.get(rg_id)
    if not rg:
        return _error("ReplicationGroupNotFoundFault", f"Replication group {rg_id} not found", 404)

    validation_error = _validate_modify_replication_group_request(p)
    if validation_error:
        return validation_error

    if _p(p, "ReplicationGroupDescription"):
        rg["Description"] = _p(p, "ReplicationGroupDescription")
    if _p(p, "CacheNodeType"):
        rg["CacheNodeType"] = _p(p, "CacheNodeType")
    if _p(p, "SnapshotRetentionLimit"):
        rg["SnapshotRetentionLimit"] = int(_p(p, "SnapshotRetentionLimit"))
    if _p(p, "SnapshotWindow"):
        rg["SnapshotWindow"] = _p(p, "SnapshotWindow")
    if _p(p, "AutomaticFailoverEnabled"):
        rg["AutomaticFailover"] = "enabled" if _p(p, "AutomaticFailoverEnabled").lower() == "true" else "disabled"
    if _p(p, "MultiAZEnabled"):
        rg["MultiAZ"] = "enabled" if _p(p, "MultiAZEnabled").lower() == "true" else "disabled"
    if _p(p, "EngineVersion"):
        rg["EngineVersion"] = _p(p, "EngineVersion")
    if _p(p, "CacheParameterGroupName"):
        rg["CacheParameterGroupName"] = _p(p, "CacheParameterGroupName")
    if _p(p, "AuthToken") or _p(p, "AuthTokenUpdateStrategy") == "DELETE":
        if not rg.get("TransitEncryptionEnabled"):
            return _error("InvalidParameterValue",
                          "The AUTH token modification is only supported when encryption-in-transit is enabled", 400)
        _update_auth_token(rg, _p(p, "AuthToken"), _p(p, "AuthTokenUpdateStrategy") or "ROTATE")
    if _p(p, "ClusterMode"):
        rg["ClusterMode"] = _p(p, "ClusterMode")
    if _p(p, "TransitEncryptionEnabled"):
        rg["TransitEncryptionEnabled"] = _p(p, "TransitEncryptionEnabled").lower() == "true"
    if _p(p, "TransitEncryptionMode"):
        rg["TransitEncryptionMode"] = _p(p, "TransitEncryptionMode")
    elif _p(p, "TransitEncryptionEnabled"):
        rg["TransitEncryptionMode"] = (rg.get("TransitEncryptionMode") or "preferred") if rg["TransitEncryptionEnabled"] else None
    _apply_common_modify(rg, p)
    for cluster_id in rg.get("MemberClusters") or []:
        cluster = _clusters.get(cluster_id)
        if cluster:
            _apply_common_modify(cluster, p)
            for member in ("TransitEncryptionEnabled", "TransitEncryptionMode"):
                cluster[member] = rg.get(member)

    user_group_ids_to_add = _extract_configs(p, "UserGroupIdsToAdd", ("member",))
    user_group_ids_to_remove = _extract_configs(p, "UserGroupIdsToRemove", ("member",))

    rg_user_group_ids = rg.setdefault("UserGroupIds", [])
    groups_before = list(rg_user_group_ids)
    for group_id in user_group_ids_to_add:
        if group_id not in rg_user_group_ids:
            rg_user_group_ids.append(group_id)
        _stamp_replication_group_on_user_groups(rg_id, [group_id])

    for group_id in user_group_ids_to_remove:
        if group_id in rg_user_group_ids:
            rg_user_group_ids.remove(group_id)
        _unstamp_replication_group_from_user_groups(rg_id, [group_id])

    _record_event(rg_id, "replication-group", "Replication group modified")
    shown = rg
    if groups_before != rg_user_group_ids:
        _apply_user_groups(rg, get_account_id(), get_region())
        # AWS answers with the group still modifying and the change pending (real AWS, us-west-2);
        # MiniStack settles at once.
        shown = {**rg, "Status": "modifying", "UserGroupIds": groups_before, "PendingModifiedValues": {"UserGroups": {
            "UserGroupIdsToAdd": [g for g in rg_user_group_ids if g not in groups_before],
            "UserGroupIdsToRemove": [g for g in groups_before if g not in rg_user_group_ids]}}}
    return _xml(200, "ModifyReplicationGroupResponse",
        f"<ModifyReplicationGroupResult><ReplicationGroup>{_rg_xml(shown)}</ReplicationGroup></ModifyReplicationGroupResult>")


def _update_auth_token(rg, token, strategy):
    """ROTATE keeps the newest previous token beside the new one (none before: the
    token is optional), SET leaves only the new one, DELETE removes AUTH."""
    tokens = rg.get("_auth_tokens") or []
    login = tokens[-1] if tokens else None
    if strategy == "DELETE":
        rg["_auth_tokens"], rg["_auth_optional"] = [], False
        rules = ["resetpass", "nopass"]
    elif strategy == "SET":
        rg["_auth_tokens"], rg["_auth_optional"] = [token], False
        rules = ["resetpass", f">{token}"]
    else:
        optional = rg.get("_auth_optional") or not rg.get("AuthTokenEnabled")
        rg["_auth_tokens"], rg["_auth_optional"] = tokens[-1:] + [token], optional
        rules = ["resetpass", "nopass"] if optional else ["resetpass", *(f">{t}" for t in rg["_auth_tokens"])]
    rg["AuthTokenEnabled"] = strategy != "DELETE"
    for cluster_id in rg.get("MemberClusters") or []:
        if cluster_id in _clusters:
            _clusters[cluster_id]["AuthTokenEnabled"] = rg["AuthTokenEnabled"]
    docker_client = _get_docker()
    if not docker_client:
        return
    new_login = rg["_auth_tokens"][-1] if rg["_auth_tokens"] else None
    acl = _engine_acl(rg, get_account_id(), get_region())
    for cid in rg.get("_docker_container_ids") or []:
        try:
            container = docker_client.containers.get(cid)
            if acl:
                _write_acl_file(container, acl)  # for the next start; the engine changes below
            container.exec_run(["redis-cli", *_node_cli_args(True, login), "-p", "6379",
                                "ACL", "SETUSER", "default", "on", *rules])
            container.exec_run(["redis-cli", *_node_cli_args(True, new_login), "-p", "6379",
                                "CONFIG", "SET", "masterauth", new_login or ""])
        except Exception as e:
            logger.warning("ElastiCache: AUTH token update failed on %s: %s", cid, e)


def _increase_replica_count(p):
    rg_id = _p(p, "ReplicationGroupId")
    rg = _replication_groups.get(rg_id)
    if not rg:
        return _error("ReplicationGroupNotFoundFault", f"Replication group {rg_id} not found", 404)

    new_count = int(_p(p, "NewReplicaCount") or "0")
    if new_count <= 0:
        return _error("InvalidParameterValue", "NewReplicaCount must be positive", 400)

    endpoint_host = REDIS_DEFAULT_HOST
    endpoint_port = REDIS_DEFAULT_PORT
    for ng in rg["NodeGroups"]:
        current = len(ng.get("NodeGroupMembers", []))
        target = new_count + 1  # +1 for primary
        while current < target:
            current += 1
            ng["NodeGroupMembers"].append({
                "CacheClusterId": f"{rg_id}-{ng['NodeGroupId']}-{current:03d}",
                "CacheNodeId": "0001",
                "CurrentRole": "replica",
                "PreferredAvailabilityZone": f"{get_region()}a",
                "ReadEndpoint": {"Address": endpoint_host, "Port": endpoint_port},
            })
    rg["_replicas_per_node_group"] = new_count

    _record_event(rg_id, "replication-group", "Replica count increased")
    return _xml(200, "IncreaseReplicaCountResponse",
        f"<IncreaseReplicaCountResult><ReplicationGroup>{_rg_xml(rg)}</ReplicationGroup></IncreaseReplicaCountResult>")


def _decrease_replica_count(p):
    rg_id = _p(p, "ReplicationGroupId")
    rg = _replication_groups.get(rg_id)
    if not rg:
        return _error("ReplicationGroupNotFoundFault", f"Replication group {rg_id} not found", 404)

    new_count = int(_p(p, "NewReplicaCount") or "0")
    if new_count < 0:
        return _error("InvalidParameterValue", "NewReplicaCount must be non-negative", 400)

    for ng in rg["NodeGroups"]:
        target = new_count + 1
        members = ng.get("NodeGroupMembers", [])
        if len(members) > target:
            ng["NodeGroupMembers"] = members[:target]
    rg["_replicas_per_node_group"] = new_count

    _record_event(rg_id, "replication-group", "Replica count decreased")
    return _xml(200, "DecreaseReplicaCountResponse",
        f"<DecreaseReplicaCountResult><ReplicationGroup>{_rg_xml(rg)}</ReplicationGroup></DecreaseReplicaCountResult>")


# ---- Subnet Groups ----

def _resolve_subnets(p):
    """Subnets and VPC of the SubnetIds in the request, or None when one is unknown or they span VPCs."""
    from ministack.services import ec2

    ec2._ensure_defaults_initialized()
    subnets, vpc_ids = [], set()
    for subnet_id in _extract_configs(p, "SubnetIds", ("SubnetIdentifier", "member")):
        subnet = ec2._subnets.get(subnet_id)
        if not subnet:
            return None
        vpc_ids.add(subnet["VpcId"])
        subnets.append({
            "SubnetIdentifier": subnet_id,
            "SubnetAvailabilityZone": {"Name": subnet.get("AvailabilityZone", f"{get_region()}a")},
        })
    if len(vpc_ids) != 1:
        return None
    return subnets, vpc_ids.pop()


def _subnet_group_xml(sg):
    subnets_xml = "".join(
        f"<Subnet><SubnetIdentifier>{xml_escape(str(s['SubnetIdentifier']))}</SubnetIdentifier>"
        f"<SubnetAvailabilityZone><Name>{xml_escape(str(s['SubnetAvailabilityZone']['Name']))}</Name></SubnetAvailabilityZone></Subnet>"
        for s in sg.get("Subnets", [])
    )
    return (
        f"<CacheSubnetGroupName>{xml_escape(str(sg['CacheSubnetGroupName']))}</CacheSubnetGroupName>"
        f"<CacheSubnetGroupDescription>{xml_escape(sg.get('CacheSubnetGroupDescription', ''))}</CacheSubnetGroupDescription>"
        f"<VpcId>{xml_escape(str(sg.get('VpcId', '')))}</VpcId>"
        f"<Subnets>{subnets_xml}</Subnets>"
        f"<ARN>{xml_escape(str(sg.get('ARN', '')))}</ARN>"
    )


def _create_subnet_group(p):
    name = _p(p, "CacheSubnetGroupName")
    if name in _subnet_groups:
        return _error("CacheSubnetGroupAlreadyExists", f"Cache subnet group {name} already exists.", 400)
    resolved = _resolve_subnets(p)
    if resolved is None:
        return _error("InvalidSubnet", "The requested subnet is invalid, or multiple subnets were requested "
                      "that are not all in a common VPC.", 400)
    subnets, vpc_id = resolved
    arn = _arn_subnet_group(name)
    _subnet_groups[name] = {
        "CacheSubnetGroupName": name,
        "CacheSubnetGroupDescription": _p(p, "CacheSubnetGroupDescription") or "",
        "VpcId": vpc_id,
        "Subnets": subnets,
        "ARN": arn,
    }
    _tags[arn] = _extract_tags(p)
    return _xml(200, "CreateCacheSubnetGroupResponse",
        f"<CreateCacheSubnetGroupResult><CacheSubnetGroup>{_subnet_group_xml(_subnet_groups[name])}"
        f"</CacheSubnetGroup></CreateCacheSubnetGroupResult>")


def _describe_subnet_groups(p):
    name = _p(p, "CacheSubnetGroupName")
    if name and name not in _subnet_groups:
        return _error("CacheSubnetGroupNotFoundFault", f"Cache subnet group {name} not found.", 400)
    groups = [_subnet_groups[name]] if name else list(_subnet_groups.values())
    groups, marker, err = _marker_page(p, groups, 100)
    if err:
        return err
    members = "".join(f"<CacheSubnetGroup>{_subnet_group_xml(g)}</CacheSubnetGroup>" for g in groups)
    return _xml(200, "DescribeCacheSubnetGroupsResponse",
        f"<DescribeCacheSubnetGroupsResult>{marker}<CacheSubnetGroups>{members}</CacheSubnetGroups></DescribeCacheSubnetGroupsResult>")


def _delete_subnet_group(p):
    name = _p(p, "CacheSubnetGroupName")
    if name not in _subnet_groups:
        return _error("CacheSubnetGroupNotFoundFault", f"Cache subnet group {name} not found.", 400)
    in_use = any(r.get("CacheSubnetGroupName") == name
                 for r in list(_clusters.values()) + list(_replication_groups.values()))
    if in_use:
        return _error("CacheSubnetGroupInUse", f"Cache subnet group {name} is currently in use.", 400)
    sg = _subnet_groups.pop(name, None)
    if sg:
        _tags.pop(sg.get("ARN", ""), None)
    return _xml(200, "DeleteCacheSubnetGroupResponse", "")


def _modify_subnet_group(p):
    name = _p(p, "CacheSubnetGroupName")
    sg = _subnet_groups.get(name)
    if not sg:
        return _error("CacheSubnetGroupNotFoundFault", f"Cache subnet group {name} not found.", 400)
    if _extract_configs(p, "SubnetIds", ("SubnetIdentifier", "member")):
        resolved = _resolve_subnets(p)
        if resolved is None:
            return _error("InvalidSubnet", "The requested subnet is invalid, or multiple subnets were requested "
                          "that are not all in a common VPC.", 400)
        sg["Subnets"], sg["VpcId"] = resolved
    if _p(p, "CacheSubnetGroupDescription"):
        sg["CacheSubnetGroupDescription"] = _p(p, "CacheSubnetGroupDescription")
    return _xml(200, "ModifyCacheSubnetGroupResponse",
        f"<ModifyCacheSubnetGroupResult><CacheSubnetGroup>{_subnet_group_xml(sg)}"
        f"</CacheSubnetGroup></ModifyCacheSubnetGroupResult>")


# ---- Parameter Groups ----

def _create_param_group(p):
    name = _p(p, "CacheParameterGroupName")
    family = _p(p, "CacheParameterGroupFamily") or _param_group_family_for_engine("redis", "7.0")
    desc = _p(p, "Description") or ""
    if name in _param_groups:
        return _error("CacheParameterGroupAlreadyExists",
                      f"Cache parameter group {name} already exists.", 400)
    arn = _arn_param_group(name)
    _param_groups[name] = {
        "CacheParameterGroupName": name,
        "CacheParameterGroupFamily": family,
        "Description": desc,
        "IsGlobal": False,
        "ARN": arn,
    }
    _param_group_params[name] = _default_params_for_family(family)

    _tags[arn] = _extract_tags(p)

    return _xml(200, "CreateCacheParameterGroupResponse",
        f"<CreateCacheParameterGroupResult><CacheParameterGroup>"
        f"<CacheParameterGroupName>{xml_escape(str(name))}</CacheParameterGroupName>"
        f"<CacheParameterGroupFamily>{xml_escape(str(family))}</CacheParameterGroupFamily>"
        f"<Description>{xml_escape(str(desc))}</Description>"
        f"<ARN>{xml_escape(str(arn))}</ARN>"
        f"</CacheParameterGroup></CreateCacheParameterGroupResult>")


def _describe_param_groups(p):
    name = _p(p, "CacheParameterGroupName")
    if name and name not in _param_groups:
        return _error("CacheParameterGroupNotFound", f"Cache parameter group {name} not found.", 404)
    groups = [_param_groups[name]] if name and name in _param_groups else list(_param_groups.values())
    groups, marker, err = _marker_page(p, groups, 100)
    if err:
        return err
    # CacheParameterGroupList.member.locationName = "CacheParameterGroup"
    members = "".join(
        f"<CacheParameterGroup><CacheParameterGroupName>{xml_escape(str(g['CacheParameterGroupName']))}</CacheParameterGroupName>"
        f"<CacheParameterGroupFamily>{xml_escape(str(g.get('CacheParameterGroupFamily', '')))}</CacheParameterGroupFamily>"
        f"<Description>{xml_escape(str(g.get('Description', '')))}</Description>"
        f"<ARN>{xml_escape(str(g.get('ARN', '')))}</ARN></CacheParameterGroup>"
        for g in groups
    )
    return _xml(200, "DescribeCacheParameterGroupsResponse",
        f"<DescribeCacheParameterGroupsResult>{marker}<CacheParameterGroups>{members}</CacheParameterGroups></DescribeCacheParameterGroupsResult>")


def _delete_param_group(p):
    name = _p(p, "CacheParameterGroupName")
    if name not in _param_groups:
        return _error("CacheParameterGroupNotFound", f"Cache parameter group {name} not found.", 404)
    if _is_default_param_group(name):
        return _error("InvalidCacheParameterGroupState",
                      "Default cache parameter groups cannot be deleted.", 400)
    pg = _param_groups.pop(name, None)
    _param_group_params.pop(name, None)
    if pg:
        _tags.pop(pg.get("ARN", ""), None)
    return _xml(200, "DeleteCacheParameterGroupResponse", "")


def _describe_cache_parameters(p):
    name = _p(p, "CacheParameterGroupName")
    if name not in _param_groups:
        return _error("CacheParameterGroupNotFound",
                       f"Parameter group {name} not found", 404)
    params, marker, err = _marker_page(p, list(_param_group_params.get(name, {}).items()), 100)
    if err:
        return err
    members = ""
    # ParametersList.member.locationName = "Parameter"
    for pname, pval in params:
        members += (
            f"<Parameter>"
            f"<ParameterName>{xml_escape(str(pname))}</ParameterName>"
            f"<ParameterValue>{xml_escape(str(pval.get('Value', '')))}</ParameterValue>"
            f"<Description>{xml_escape(str(pval.get('Description', '')))}</Description>"
            f"<Source>{xml_escape(str(pval.get('Source', 'system')))}</Source>"
            f"<DataType>{xml_escape(str(pval.get('DataType', 'string')))}</DataType>"
            f"<AllowedValues>{xml_escape(str(pval.get('AllowedValues', '')))}</AllowedValues>"
            f"<IsModifiable>{xml_escape(str(str(pval.get('IsModifiable', True)).lower()))}</IsModifiable>"
            f"<MinimumEngineVersion>{xml_escape(str(pval.get('MinimumEngineVersion', '5.0.0')))}</MinimumEngineVersion>"
            f"</Parameter>"
        )
    return _xml(200, "DescribeCacheParametersResponse",
        f"<DescribeCacheParametersResult>{marker}<Parameters>{members}</Parameters></DescribeCacheParametersResult>")


def _modify_cache_parameter_group(p):
    name = _p(p, "CacheParameterGroupName")
    if name not in _param_groups:
        return _error("CacheParameterGroupNotFound",
                       f"Parameter group {name} not found", 404)
    if _is_default_param_group(name):
        return _error("InvalidCacheParameterGroupState",
                      "Default cache parameter groups cannot be modified.", 400)
    params = _param_group_params.setdefault(name, {})

    idx = 1
    while _p(p, f"ParameterNameValues.ParameterNameValue.{idx}.ParameterName"):
        pname = _p(p, f"ParameterNameValues.ParameterNameValue.{idx}.ParameterName")
        pvalue = _p(p, f"ParameterNameValues.ParameterNameValue.{idx}.ParameterValue")
        if pname in params:
            params[pname]["Value"] = pvalue
            params[pname]["Source"] = "user"
        else:
            params[pname] = {"Value": pvalue, "Source": "user", "DataType": "string",
                             "Description": "", "IsModifiable": True}
        idx += 1

    return _xml(200, "ModifyCacheParameterGroupResponse",
        f"<ModifyCacheParameterGroupResult>"
        f"<CacheParameterGroupName>{xml_escape(str(name))}</CacheParameterGroupName>"
        f"</ModifyCacheParameterGroupResult>")


def _reset_cache_parameter_group(p):
    name = _p(p, "CacheParameterGroupName")
    if name not in _param_groups:
        return _error("CacheParameterGroupNotFound",
                       f"Parameter group {name} not found", 404)
    if _is_default_param_group(name):
        return _error("InvalidCacheParameterGroupState",
                      "Default cache parameter groups cannot be modified.", 400)

    reset_all = _p(p, "ResetAllParameters", "false").lower() == "true"
    family = _param_groups[name].get("CacheParameterGroupFamily", _param_group_family_for_engine("redis", "7.0"))

    if reset_all:
        _param_group_params[name] = _default_params_for_family(family)
    else:
        defaults = _default_params_for_family(family)
        params = _param_group_params.get(name, {})
        idx = 1
        while _p(p, f"ParameterNameValues.ParameterNameValue.{idx}.ParameterName"):
            pname = _p(p, f"ParameterNameValues.ParameterNameValue.{idx}.ParameterName")
            if pname in defaults:
                params[pname] = dict(defaults[pname])
            idx += 1

    return _xml(200, "ResetCacheParameterGroupResponse",
        f"<ResetCacheParameterGroupResult>"
        f"<CacheParameterGroupName>{xml_escape(str(name))}</CacheParameterGroupName>"
        f"</ResetCacheParameterGroupResult>")


def _default_params_for_family(family):
    """Seed with commonly queried Redis/Memcached default parameters."""
    if family.startswith(("redis", "valkey")):
        return {
            "maxmemory-policy": {"Value": "volatile-lru", "Description": "Eviction policy",
                                 "Source": "system", "DataType": "string",
                                 "AllowedValues": "volatile-lru,allkeys-lru,volatile-random,allkeys-random,volatile-ttl,noeviction",
                                 "IsModifiable": True, "MinimumEngineVersion": "2.8.6"},
            "maxmemory-samples": {"Value": "5", "Description": "Number of keys to sample",
                                  "Source": "system", "DataType": "integer",
                                  "AllowedValues": "1-", "IsModifiable": True, "MinimumEngineVersion": "2.8.6"},
            "timeout": {"Value": "0", "Description": "Close connection after N seconds idle",
                        "Source": "system", "DataType": "integer",
                        "AllowedValues": "0-", "IsModifiable": True, "MinimumEngineVersion": "2.6.13"},
            "tcp-keepalive": {"Value": "300", "Description": "TCP keepalive",
                              "Source": "system", "DataType": "integer",
                              "AllowedValues": "0-", "IsModifiable": True, "MinimumEngineVersion": "2.6.13"},
            "databases": {"Value": "16", "Description": "Number of databases",
                          "Source": "system", "DataType": "integer",
                          "AllowedValues": "1-1200000", "IsModifiable": True, "MinimumEngineVersion": "2.6.13"},
        }
    return {
        "max_simultaneous_connections_per_server": {"Value": "8", "Source": "system",
            "DataType": "integer", "Description": "Max connections", "IsModifiable": True},
    }


# The default parameter groups exist on a fresh AWS account, so they are seeded
# at import rather than from the restore path — the central loader only calls
# load_persisted_state when a state file exists, and a boot without one still
# has to answer DescribeCacheParameterGroups.
default_state()


# ---- Engine Versions ----

def _describe_engine_versions(p):
    engine = _p(p, "Engine") or "redis"
    versions = {
        "redis": ["7.1.0", "7.0.12", "6.2.14", "5.0.6"],
        "valkey": ["8.1", "8.0", "7.2"],
        "memcached": ["1.6.22", "1.6.17", "1.6.12"],
    }
    page, marker, err = _marker_page(p, versions.get(engine, ["7.0.12"]), 100)
    if err:
        return err
    # CacheEngineVersionList.member.locationName = "CacheEngineVersion"
    members = "".join(
        f"<CacheEngineVersion><Engine>{xml_escape(str(engine))}</Engine><EngineVersion>{xml_escape(str(v))}</EngineVersion>"
        f"<CacheParameterGroupFamily>{xml_escape(str(_param_group_family_for_engine(engine, v)))}</CacheParameterGroupFamily></CacheEngineVersion>"
        for v in page
    )
    return _xml(200, "DescribeCacheEngineVersionsResponse",
        f"<DescribeCacheEngineVersionsResult>{marker}<CacheEngineVersions>{members}</CacheEngineVersions></DescribeCacheEngineVersionsResult>")


# ---- Tags ----

def _extract_tags(p):
    """Extract Tags.member.N or Tags.Tag.N format from query params."""
    tags = []
    for prefix in ("Tags.member", "Tags.Tag"):
        idx = 1
        while _p(p, f"{prefix}.{idx}.Key"):
            tags.append({
                "Key": _p(p, f"{prefix}.{idx}.Key"),
                "Value": _p(p, f"{prefix}.{idx}.Value") or "",
            })
            idx += 1
        if tags:
            break
    return tags


def _extract_configs(p, container, item_names):
    values = []
    for item_name in item_names:
        idx = 1
        while _p(p, f"{container}.{item_name}.{idx}"):
            values.append(_p(p, f"{container}.{item_name}.{idx}"))
            idx += 1
        if values:
            break
    return values


def _node_group_configs(p):
    for prefix in ("NodeGroupConfiguration.NodeGroupConfiguration", "NodeGroupConfiguration.member"):
        configs = []
        idx = 1
        while any(k.startswith(f"{prefix}.{idx}.") for k in p):
            base = f"{prefix}.{idx}"
            cfg = {k: _p(p, f"{base}.{k}") for k in
                   ("NodeGroupId", "Slots", "ReplicaCount", "PrimaryAvailabilityZone") if _p(p, f"{base}.{k}")}
            cfg["ReplicaAvailabilityZones"] = _extract_configs(
                p, f"{base}.ReplicaAvailabilityZones", ("AvailabilityZone", "member"))
            configs.append(cfg)
            idx += 1
        if configs:
            return configs
    return []


def _extract_log_delivery_configs(p):
    configs = []
    for prefix in (
        "LogDeliveryConfigurations.LogDeliveryConfigurationRequest",
        "LogDeliveryConfigurations.member",
    ):
        idx = 1
        while (
            _p(p, f"{prefix}.{idx}.LogType")
            or _p(p, f"{prefix}.{idx}.Enabled")
            or _p(p, f"{prefix}.{idx}.DestinationType")
        ):
            enabled = _p(p, f"{prefix}.{idx}.Enabled", "true").lower() == "true"
            if enabled:
                log_type = _p(p, f"{prefix}.{idx}.LogType")
                log_group = _p(
                    p,
                    f"{prefix}.{idx}.DestinationDetails.CloudWatchLogsDetails.LogGroup",
                )
                configs.append({
                    "DestinationDetails": {
                        "CloudWatchLogsDetails": {"LogGroup": log_group},
                    },
                    "DestinationType": _p(p, f"{prefix}.{idx}.DestinationType") or "cloudwatch-logs",
                    "LogFormat": _p(p, f"{prefix}.{idx}.LogFormat") or "text",
                    "LogType": log_type,
                    "Status": "active",
                    "Message": "",
                })
            idx += 1
        if configs:
            break
    return configs


def _tag_list_to_map(tags):
    return {t["Key"]: t.get("Value", "") for t in (tags or [])}


def _tag_map_to_list(tag_map):
    return [{"Key": k, "Value": v} for k, v in tag_map.items()]


def _copy_tag_list(tags):
    return [{"Key": t["Key"], "Value": t.get("Value", "")} for t in (tags or [])]


def _replication_group_for_arn(arn):
    parts = arn.split(":", 5)
    if len(parts) < 6:
        return None
    resource_type, sep, resource_id = parts[5].partition(":")
    if sep and resource_type == "replicationgroup":
        return _replication_groups.get(resource_id)
    return None


def _propagate_replication_group_tags(arn):
    rg = _replication_group_for_arn(arn)
    if not rg:
        return
    tags = _copy_tag_list(_tags.get(arn, []))
    for cluster_id in rg.get("MemberClusters") or []:
        cluster = _clusters.get(cluster_id)
        cluster_arn = cluster.get("CacheClusterArn") if cluster else _arn_cluster(cluster_id)
        _tags[cluster_arn] = _copy_tag_list(tags)


def _merge_tags_for_arn(arn, tags):
    existing = _tag_list_to_map(_tags.get(arn, []))
    existing.update(_tag_list_to_map(tags))
    _tags[arn] = _tag_map_to_list(existing)
    _propagate_replication_group_tags(arn)
    return _tags[arn]


def _remove_tag_keys_for_arn(arn, keys):
    keys = set(keys or [])
    _tags[arn] = [t for t in _tags.get(arn, []) if t["Key"] not in keys]
    _propagate_replication_group_tags(arn)
    return _tags[arn]


def _list_tags(p):
    arn = _p(p, "ResourceName")
    arn, err = _resolve_taggable_elasticache_arn(arn)
    if err:
        return err
    tags = _tags.get(arn, [])
    # TagList.member.locationName = "Tag"
    tag_xml = "".join(f"<Tag><Key>{xml_escape(str(t['Key']))}</Key><Value>{xml_escape(str(t['Value']))}</Value></Tag>" for t in tags)
    return _xml(200, "ListTagsForResourceResponse",
        f"<ListTagsForResourceResult><TagList>{tag_xml}</TagList></ListTagsForResourceResult>")


def _add_tags(p):
    arn = _p(p, "ResourceName")
    arn, err = _resolve_taggable_elasticache_arn(arn)
    if err:
        return err
    new_tags = _extract_tags(p)
    tags = _merge_tags_for_arn(arn, new_tags)

    tag_xml = "".join(f"<Tag><Key>{xml_escape(str(t['Key']))}</Key><Value>{xml_escape(str(t['Value']))}</Value></Tag>" for t in tags)
    return _xml(200, "AddTagsToResourceResponse",
        f"<AddTagsToResourceResult><TagList>{tag_xml}</TagList></AddTagsToResourceResult>")


def _remove_tags(p):
    arn = _p(p, "ResourceName")
    arn, err = _resolve_taggable_elasticache_arn(arn)
    if err:
        return err
    keys_to_remove = set()
    idx = 1
    while _p(p, f"TagKeys.member.{idx}"):
        keys_to_remove.add(_p(p, f"TagKeys.member.{idx}"))
        idx += 1
    tags = _remove_tag_keys_for_arn(arn, keys_to_remove)
    tag_xml = "".join(f"<Tag><Key>{xml_escape(str(t['Key']))}</Key><Value>{xml_escape(str(t['Value']))}</Value></Tag>" for t in tags)
    return _xml(200, "RemoveTagsFromResourceResponse",
        f"<RemoveTagsFromResourceResult><TagList>{tag_xml}</TagList></RemoveTagsFromResourceResult>")


# ---- Snapshots ----

def _create_snapshot(p):
    snapshot_name = _p(p, "SnapshotName")
    cluster_id = _p(p, "CacheClusterId")
    rg_id = _p(p, "ReplicationGroupId")

    if snapshot_name in _snapshots:
        return _error("SnapshotAlreadyExistsFault", f"Snapshot {snapshot_name} already exists", 400)

    source_id = cluster_id or rg_id
    arn = _arn_snapshot(snapshot_name)
    _snapshots[snapshot_name] = {
        "SnapshotName": snapshot_name,
        "SnapshotStatus": "available",
        "SnapshotSource": "manual",
        "CacheClusterId": cluster_id,
        "ReplicationGroupId": rg_id,
        "CacheNodeType": "cache.t3.micro",
        "Engine": "redis",
        "EngineVersion": "7.0.12",
        "SnapshotRetentionLimit": 0,
        "SnapshotWindow": "05:00-06:00",
        "NodeSnapshots": [{"CacheNodeId": "0001", "SnapshotCreateTime": time.time(),
                           "CacheSize": "0 MB"}],
        "ARN": arn,
        "CreateTime": time.time(),
    }

    if source_id:
        cluster = _clusters.get(source_id) or {}
        rg = _replication_groups.get(source_id) or {}
        src = cluster or rg
        if src:
            _snapshots[snapshot_name]["CacheNodeType"] = src.get("CacheNodeType", "cache.t3.micro")
            _snapshots[snapshot_name]["Engine"] = src.get("Engine", "redis")
            _snapshots[snapshot_name]["EngineVersion"] = src.get("EngineVersion", "7.0.12")

    _tags[arn] = []
    _record_event(snapshot_name, "snapshot", "Snapshot created")
    return _xml(200, "CreateSnapshotResponse",
        f"<CreateSnapshotResult><Snapshot>{_snapshot_xml(_snapshots[snapshot_name])}</Snapshot></CreateSnapshotResult>")


def _delete_snapshot(p):
    snapshot_name = _p(p, "SnapshotName")
    snap = _snapshots.pop(snapshot_name, None)
    if not snap:
        return _error("SnapshotNotFoundFault", f"Snapshot {snapshot_name} not found", 404)
    _tags.pop(snap.get("ARN", ""), None)
    snap["SnapshotStatus"] = "deleting"
    _record_event(snapshot_name, "snapshot", "Snapshot deleted")
    return _xml(200, "DeleteSnapshotResponse",
        f"<DeleteSnapshotResult><Snapshot>{_snapshot_xml(snap)}</Snapshot></DeleteSnapshotResult>")


def _describe_snapshots(p):
    snapshot_name = _p(p, "SnapshotName")
    cluster_id = _p(p, "CacheClusterId")
    rg_id = _p(p, "ReplicationGroupId")

    snaps = list(_snapshots.values())
    if snapshot_name:
        snaps = [s for s in snaps if s["SnapshotName"] == snapshot_name]
    if cluster_id:
        snaps = [s for s in snaps if s.get("CacheClusterId") == cluster_id]
    if rg_id:
        snaps = [s for s in snaps if s.get("ReplicationGroupId") == rg_id]

    snaps, marker, err = _marker_page(p, snaps, 50)
    if err:
        return err
    # SnapshotList.member.locationName = "Snapshot"
    members = "".join(f"<Snapshot>{_snapshot_xml(s)}</Snapshot>" for s in snaps)
    return _xml(200, "DescribeSnapshotsResponse",
        f"<DescribeSnapshotsResult>{marker}<Snapshots>{members}</Snapshots></DescribeSnapshotsResult>")


# ---- Serverless Caches ----

# AWS pins only the major version of a serverless cache and reports the minor it
# runs as FullEngineVersion; the container runs that minor's image.
_SERVERLESS_ENGINE_VERSIONS = {
    "valkey": {"7": "7.2", "8": "8.1", "9": "9.0"},
    "redis": {"7": "7.1"},
}
_SERVERLESS_DEFAULT_MAJOR = {"valkey": "8", "redis": "7"}
_SERVERLESS_TLS_DIR = "/ministack-elasticache-tls"
_SERVERLESS_TLS_CLI_ARGS = ("--tls", "--cacert", f"{_SERVERLESS_TLS_DIR}/ca.crt", "-h", "127.0.0.1")
# The certificate and the announced endpoint name the container's address, which
# is only known once it runs, so the server waits for the material; `ready` is
# the archive's last member. AWS serves a serverless cache as one cluster-mode
# shard, so once the server answers, it takes every slot. The image's entrypoint
# then drops to the uid that owns /data.
_SERVERLESS_TLS_WRAPPER = (
    f"d={_SERVERLESS_TLS_DIR}; "
    'while [ ! -e "$d/ready" ]; do sleep 0.1; done; '
    'chown -R "$(stat -c %u:%g /data)" "$d"; '
    f'(until redis-cli {" ".join(_SERVERLESS_TLS_CLI_ARGS)} PING >/dev/null 2>&1; do sleep 0.1; done; '
    f'redis-cli {" ".join(_SERVERLESS_TLS_CLI_ARGS)} CLUSTER ADDSLOTSRANGE 0 16383 >/dev/null) & '
    'exec docker-entrypoint.sh "$@" $(cat "$d/announce")'
)
_serverless_ca_lock = _threading.Lock()
_serverless_ca = None


def serverless_ca_cert_pem() -> str:
    """The CA that signs serverless cache certificates, minted on first use."""
    return _ensure_serverless_ca()[0]


def _ensure_serverless_ca():
    global _serverless_ca
    if _serverless_ca is None:
        with _serverless_ca_lock:
            if _serverless_ca is None:
                from ministack.core.x509_utils import generate_ca
                _serverless_ca = generate_ca(org_name="MiniStack",
                                             common_name="MiniStack ElastiCache Root CA")
    return _serverless_ca


def _arn_serverless_cache(name):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:serverlesscache:{name}"


def _serverless_container_name(account_id, region, name):
    return f"ministack-elasticache-serverless-{account_id}-{region}-{name}"


def _is_ip(value):
    try:
        ipaddress.ip_address(value)
        return True
    except ValueError:
        return False


def _serverless_announce_flags(address, port):
    """Server flags that make CLUSTER SLOTS name the cache endpoint. A hostname
    Redis refuses (it allows only letters, digits, '-' and '.') is left out, and
    the node then announces its own address."""
    flags = f"--cluster-announce-tls-port {port}"
    if all(c.isascii() and (c.isalnum() or c in "-.") for c in address):
        flags += f" --cluster-announce-hostname {address} --cluster-preferred-endpoint-type hostname"
    return flags


def _serverless_tls_archive(ca_pem, cert_pem, key_pem, announce):
    root = _SERVERLESS_TLS_DIR.lstrip("/")
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as bundle:
        entry = tarfile.TarInfo(root)
        entry.type = tarfile.DIRTYPE
        entry.mode = 0o755
        bundle.addfile(entry)
        for filename, content, mode in (("ca.crt", ca_pem, 0o644), ("server.crt", cert_pem, 0o644),
                                        ("server.key", key_pem, 0o600), ("announce", announce, 0o644),
                                        ("ready", "", 0o644)):
            data = content.encode()
            entry = tarfile.TarInfo(f"{root}/{filename}")
            entry.mode = mode
            entry.size = len(data)
            bundle.addfile(entry, io.BytesIO(data))
    return archive.getvalue()


# Until the cluster is up, `default` can only bootstrap it: no keys, no channels, no data commands.
_SERVERLESS_BOOTSTRAP_DEFAULT = ("user default on nopass resetkeys resetchannels -@all +ping +cluster|addslotsrange "
                                 "+cluster|info +acl|load\n")
_OPEN_DEFAULT_ACL = "user default on nopass ~* &* +@all\n"


def _bootstrap_acl(acl):
    """``acl`` with `default` limited to bringing the cluster up; the open ACL needs no bootstrap."""
    if acl == _OPEN_DEFAULT_ACL:
        return acl
    return "".join(line + "\n" for line in acl.splitlines()
                   if not line.startswith("user default ")) + _SERVERLESS_BOOTSTRAP_DEFAULT


def _finish_serverless_acl(container, name, acl):
    """Once the cluster is up under the bootstrap ACL, load the real one."""
    if acl == _OPEN_DEFAULT_ACL:
        return
    _write_acl_file(container, acl)
    result = container.exec_run(["redis-cli", *_SERVERLESS_TLS_CLI_ARGS, "-p", "6379", "ACL", "LOAD"])
    if result.exit_code != 0 or result.output.strip() != b"OK":
        raise RuntimeError(f"{name}: ACL LOAD answered {result.output[:200]!r}")


def _spawn_serverless_container(name, engine, full_version, host_port, labels, wait=True, acl=_OPEN_DEFAULT_ACL):
    """Start a TLS-only Valkey/Redis container and return ``(address, port, id)``.

    Raises on any failure, after removing what it started: a serverless cache
    has no plaintext listener, so there is no degraded endpoint to fall back to.
    """
    from ministack.core.x509_utils import sign_leaf_certificate

    docker_client = _get_docker()
    if docker_client is None:
        raise RuntimeError("Docker is not available")
    image, container_port = _engine_image_and_port(engine, full_version)
    run_kwargs = dict(
        image=image, detach=True, name=name, labels=labels,
        ports={f"{container_port}/tcp": container_reaper.published_port(host_port)},
        entrypoint=["sh", "-c", _SERVERLESS_TLS_WRAPPER, "ministack-elasticache-tls"],
        command=[
            "--port", "0", "--tls-port", str(container_port),
            "--tls-cert-file", f"{_SERVERLESS_TLS_DIR}/server.crt",
            "--tls-key-file", f"{_SERVERLESS_TLS_DIR}/server.key",
            "--tls-ca-cert-file", f"{_SERVERLESS_TLS_DIR}/ca.crt",
            "--tls-auth-clients", "no",
            "--protected-mode", "no",
            "--cluster-enabled", "yes", "--tls-cluster", "yes",
            "--aclfile", _ACL_FILE,
        ],
    )
    if DOCKER_NETWORK:
        run_kwargs["network"] = DOCKER_NETWORK
    container, host_port = container_reaper.run_on_free_port(
        docker_client, lambda kwargs: docker_client.containers.run(**kwargs), run_kwargs, _next_host_port)
    try:
        address, port, container_ip = _MINISTACK_HOST, host_port, ""
        if DOCKER_NETWORK:
            container.reload()
            networks = container.attrs.get("NetworkSettings", {}).get("Networks", {})
            container_ip = networks.get(DOCKER_NETWORK, {}).get("IPAddress", "")
            if container_ip:
                address, port = container_ip, container_port
        candidates = ("localhost", _MINISTACK_HOST, name, "127.0.0.1", "::1", container_ip)
        dns_names = [n for n in dict.fromkeys(candidates) if n and not _is_ip(n)]
        ips = [n for n in dict.fromkeys(candidates) if n and _is_ip(n)]
        ca_pem, ca_key = _ensure_serverless_ca()
        cert_pem, key_pem, _public = sign_leaf_certificate(
            ca_pem, ca_key, common_name=dns_names[0], san_dns=dns_names, san_ips=ips)
        announce = _serverless_announce_flags(address, port)
        bootstrap = acl != _OPEN_DEFAULT_ACL
        _write_acl_file(container, _bootstrap_acl(acl))
        if not container.put_archive("/", _serverless_tls_archive(ca_pem, cert_pem, key_pem, announce)):
            raise RuntimeError("Docker rejected the TLS material")
        if (wait or bootstrap) and not _wait_cluster_ok(container, timeout=30, cli_args=_SERVERLESS_TLS_CLI_ARGS):
            raise RuntimeError(f"{engine} in {name} never reported cluster_state:ok over TLS")
        _finish_serverless_acl(container, name, acl)
    except Exception:
        _teardown_containers(docker_client, [container.id])
        raise
    logger.info("ElastiCache: started serverless %s container %s at %s:%s (TLS)",
                engine, name, address, port)
    return address, port, container.id


def _auth_enabled():
    from ministack.app import AUTH
    return bool(AUTH)


_serverless_iam_proxies: dict = {}
_serverless_iam_passwords: dict = {}


def _stop_serverless_iam_proxy(account_id, region, name):
    proxy = _serverless_iam_proxies.pop((account_id, region, name), None)
    if proxy is not None:
        proxy.close()


def _serverless_iam_user_names(account_id, region, group_id):
    if not group_id:
        return set()
    group = _user_groups.get_scoped(account_id, region, group_id) or {}
    names = set()
    for uid in group.get("UserIds", []):
        user = _users.get_scoped(account_id, region, uid)
        if user and user.get("Authentication", {}).get("Type") == "iam" and _engine_user_name_ok(user):
            names.add(user.get("UserName") or user["UserId"])
    return names


def _build_serverless_ssl_contexts(address):
    from ministack.core.x509_utils import sign_leaf_certificate

    ca_pem, ca_key = _ensure_serverless_ca()
    candidates = ("localhost", _MINISTACK_HOST, address, "127.0.0.1", "::1")
    dns_names = [n for n in dict.fromkeys(candidates) if n and not _is_ip(n)]
    ips = [n for n in dict.fromkeys(candidates) if n and _is_ip(n)]
    cert_pem, key_pem, _pub = sign_leaf_certificate(
        ca_pem, ca_key, common_name=dns_names[0], san_dns=dns_names, san_ips=ips,
    )
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.NamedTemporaryFile("w", suffix=".pem") as cf, tempfile.NamedTemporaryFile("w", suffix=".pem") as kf:
        cf.write(cert_pem)
        cf.flush()
        kf.write(key_pem)
        kf.flush()
        server_ctx.load_cert_chain(cf.name, kf.name)
    upstream_ctx = ssl.create_default_context(cadata=ca_pem)
    return server_ctx, upstream_ctx


def _acl_setuser(user, deny=(), *, auth_enabled=None, iam_password=None):
    """ACL SETUSER for an ElastiCache user: its access string, then its passwords (stored hashed).
    With AUTH=true, an iam user never gets nopass: it gets the proxy's internal password hash when
    fronted by the IAM auth proxy, or resetpass otherwise (failing closed)."""
    tokens = _acl_split(user.get("AccessString", ""))  # as stored: NBSP stays inside a pattern
    # A string without channel rules gets all channels (real AWS, us-west-2: "on ~* +@all" is
    # "user app on ... ~* &* +@all" on the engine); reset alone would leave none. A string with a
    # selector and no root channel rule gets none outside its selectors (real AWS, us-east-2, every
    # serverless engine: "on ~* +@all (+get ~k)" reads back with root channels "").
    rules, in_selector = ["reset"], False
    if not any(t.startswith(("&", "(")) or t.lower() in ("allchannels", "resetchannels") for t in tokens):
        rules.append("&*")
    for token in tokens:  # each (selector) grants on its own: deny there too
        if _is_credential_rule(token):
            continue
        in_selector = in_selector or token.startswith("(")
        if deny and in_selector and token.endswith(")"):
            rules += [token[:-1], *deny[:-1], deny[-1] + ")"]
            in_selector = False
        else:
            rules.append(token)
    rules += deny
    auth_type = user.get("Authentication", {}).get("Type")
    if auth_type == "password" and user.get("_PasswordHashes"):
        rules += [f"#{h}" for h in user["_PasswordHashes"]]
    elif auth_type == "iam" and (_auth_enabled() if auth_enabled is None else auth_enabled):
        if iam_password:
            rules.append(f"#{hashlib.sha256(iam_password.encode()).hexdigest()}")
        else:
            rules.append("resetpass")
    else:
        rules.append("nopass")
    return ["ACL", "SETUSER", user.get("UserName") or user["UserId"], *rules]


# Credentials come only from the user's authentication mode, never from its access string.
_CREDENTIAL_KEYWORDS = frozenset(("nopass", "resetpass", "reset"))


def _is_credential_rule(token):
    return token[:1] in (">", "<", "#", "!") or token.lower() in _CREDENTIAL_KEYWORDS


def _engine_user_name_ok(user):
    # The ACL file holds one user per line: a name with whitespace or a control character would add lines.
    return bool(re.fullmatch(r"[^\s\x00-\x1f\x7f]+", user.get("UserName") or user.get("UserId") or ""))


def _user_group_acl_commands(account_id, region, group_ids, deny=(), *, auth_enabled=None, iam_password=None):
    """The engine ACL for a cache with user groups: the groups' users, then `default` last. Groups
    without a user named default turn it off (AWS RBAC docs: attaching a Valkey user group disables it)."""
    if not any(group_ids or []):
        return []
    user_ids = dict.fromkeys(uid for gid in group_ids
                             for uid in (_user_groups.get_scoped(account_id, region, gid) or {}).get("UserIds", []))
    users = [u for u in (_users.get_scoped(account_id, region, uid) for uid in user_ids) if u]
    for u in users:
        if not _engine_user_name_ok(u):
            logger.warning("ElastiCache: user %r left off the engine: its name is not a valid engine user name",
                           u.get("UserId"))
    users = [u for u in users if _engine_user_name_ok(u)]
    default = next((u for u in users if u.get("UserName") == "default"), None)
    commands = [_acl_setuser(u, deny, auth_enabled=auth_enabled, iam_password=iam_password)
                for u in users if u.get("UserName") != "default"]
    commands.append(_acl_setuser(default, deny, auth_enabled=auth_enabled, iam_password=iam_password)
                    if default else ["ACL", "SETUSER", "default", "reset", "&*"])
    return commands


# Restricted commands an application user could take over users or the server's auth with
# (AWS docs, "Restricted commands"). Redis below 7 cannot deny a subcommand alone.
_ACL_DENY = ("-acl|setuser", "-acl|deluser", "-acl|load", "-acl|save", "-config")
_ACL_DENY_V6 = ("-acl", "-config")


def _engine_acl(rg, account_id, region, *, auth_enabled=None, iam_password=None):
    """The ACL file of a replication group's engines: the groups' users only, or, with no group
    attached, `default` open or with the AUTH tokens. None for Redis below 6, which has no ACL."""
    major = (rg.get("EngineVersion") or "7").split(".")[0]
    if rg.get("Engine") == "redis" and major.isdigit() and int(major) < 6:
        return None
    deny = _ACL_DENY_V6 if rg.get("Engine") == "redis" and major.isdigit() and int(major) < 7 else _ACL_DENY
    commands = _user_group_acl_commands(
        account_id, region, rg.get("UserGroupIds"), deny,
        auth_enabled=auth_enabled, iam_password=iam_password,
    )
    if not commands:
        tokens = [] if rg.get("_auth_optional") else rg.get("_auth_tokens") or []
        commands = [["ACL", "SETUSER", "default", "reset", "on", "~*", "&*", "+@all",
                     *([f"#{hashlib.sha256(t.encode()).hexdigest()}" for t in tokens] or ["nopass"])]]
    version = tuple(int(n) for n in re.findall(r"\d+", rg.get("EngineVersion") or "7")[:2] + ["0"])[:2]
    lacking = _ACL_MODULE_NAMES | {c for since, names in _ACL_COMMANDS_SINCE if version < since for c in names.split()}
    return "".join(f"user {' '.join(_engine_rules(command[2:], lacking))}\n" for command in commands)


def _engine_rules(rules, lacking):
    """The rules without the commands and categories the engine lacks (the JSON and Bloom modules
    MiniStack's images do not load, commands newer than the engine), which it would refuse; a
    (selector) they open or close is kept."""
    kept, opening = [], ""
    for rule in rules:
        core = rule.strip("()")
        if core[:1] in ("+", "-") and core[1:].lstrip("@").split("|")[0].lower() in lacking:
            opening += rule[:len(rule) - len(rule.lstrip("("))]
            closing = rule[len(rule.rstrip(")")):]
            if closing and opening:
                kept.append(opening + closing)
                opening = ""
            elif closing:
                kept[-1] += closing
            continue
        kept.append(opening + rule)
        opening = ""
    return kept


def _apply_user_groups(rg, account_id, region):
    """Rewrite a replication group's ACL file and restart its engines, which read it on start; the
    data is kept by the default save points. Without a lock: once written, the file is worked out
    again and rewritten until it no longer changes, so an older write landing last is put right."""
    docker_client = _get_docker()
    if not docker_client or _engine_acl(rg, account_id, region) is None:
        return
    containers = []
    for cid in rg.get("_docker_container_ids") or []:
        try:
            containers.append(docker_client.containers.get(cid))
        except Exception as e:
            logger.warning("ElastiCache: user groups not applied on %s: %s", cid, e)
    written = None
    while True:
        acl = _engine_acl(rg, account_id, region)
        if acl is None or acl == written:
            break
        for container in containers:
            try:
                _write_acl_file(container, acl)
            except Exception as e:
                logger.warning("ElastiCache: user groups not applied on %s: %s", container.id, e)
        written = acl
    for container in containers:
        try:
            container.restart(timeout=10)
            if not _wait_redis_ready(container, cli_args=_node_cli_args(rg.get("TransitEncryptionEnabled"), None)):
                logger.warning("ElastiCache: %s did not come back after its users changed", container.id)
        except Exception as e:
            logger.warning("ElastiCache: user groups not applied on %s: %s", container.id, e)


def _apply_user_groups_of(group_ids):
    for rg in list(_replication_groups.values()):
        if set(group_ids) & set(rg.get("UserGroupIds") or []):
            _apply_user_groups(rg, get_account_id(), get_region())
    for cache in list(_serverless_caches.values()):
        if cache.get("UserGroupId") and cache["UserGroupId"] in group_ids:
            _apply_serverless_acl(cache, get_account_id(), get_region())


def _start_serverless_container(record, account_id, region, wait=True):
    """Start ``record``'s container and publish its endpoint, unless the cache
    was deleted meanwhile — then the container is removed instead."""
    name = record["ServerlessCacheName"]
    key = (account_id, region, name)
    use_iam_proxy = _auth_enabled() and bool(record.get("UserGroupId"))
    if use_iam_proxy:
        _serverless_iam_passwords.setdefault(key, secrets.token_urlsafe(32))
    acl = _serverless_acl(record, account_id, region)
    address, port, cid = _spawn_serverless_container(
        name=_serverless_container_name(account_id, region, name),
        engine=record["Engine"],
        full_version=record["FullEngineVersion"],
        host_port=record["_host_port"],
        labels={
            **container_reaper.own_labels("elasticache"),
            "serverless_cache": name,
            "account_id": account_id,
            "region": region,
        },
        wait=wait,
        **({"acl": acl} if acl != _OPEN_DEFAULT_ACL else {}),
    )
    endpoint_port = port
    proxy = None
    if use_iam_proxy:
        from ministack.core.elasticache_iam import ElastiCacheIamAuthProxy

        server_ctx, upstream_ctx = _build_serverless_ssl_contexts(address)
        proxy = ElastiCacheIamAuthProxy(
            upstream_host=address,
            upstream_port=port,
            cache_name=name,
            region=region,
            account_id=account_id,
            iam_users=lambda: _serverless_iam_user_names(account_id, region, record.get("UserGroupId")),
            iam_password=_serverless_iam_passwords[key],
            server_ssl_context=server_ctx,
            upstream_ssl_context=upstream_ctx,
            bind_host="0.0.0.0",
        )
        endpoint_port = proxy.start()
    with resource_lock("elasticache-serverless", f"{account_id}/{region}/{name}"):
        orphaned = _serverless_caches.get_scoped(account_id, region, name) is not record
        if not orphaned:
            if proxy is not None:
                _stop_serverless_iam_proxy(account_id, region, name)
                _serverless_iam_proxies[key] = proxy
            record["_docker_container_id"] = cid
            record["Endpoint"] = {"Address": address, "Port": endpoint_port}
            record["ReaderEndpoint"] = {"Address": address, "Port": endpoint_port}
            record["Status"] = "available"
    if orphaned:
        if proxy is not None:
            proxy.close()
        _teardown_containers(_get_docker(), [cid])
    elif _serverless_acl(record, account_id, region) != acl:  # users or groups changed while it started
        _apply_serverless_acl(record, account_id, region)


def _serverless_acl(record, account_id, region):
    """The ACL file of a serverless cache: its user group's users with the restricted-command deny list, or
    `default` open when no group is attached."""
    if not record.get("UserGroupId"):
        return _OPEN_DEFAULT_ACL
    key = (account_id, region, record["ServerlessCacheName"])
    iam_password = _serverless_iam_passwords.get(key)
    return _engine_acl({"Engine": record["Engine"], "EngineVersion": record.get("FullEngineVersion") or "7",
                        "UserGroupIds": [record["UserGroupId"]]}, account_id, region,
                       iam_password=iam_password) or _OPEN_DEFAULT_ACL


def _apply_serverless_acl(record, account_id, region):
    """Rewrite a running serverless cache's ACL file and restart its engine, which reads it on start."""
    docker_client, cid = _get_docker(), record.get("_docker_container_id")
    if not docker_client or not cid:
        return  # not started yet: the start reads the current users
    try:
        container = docker_client.containers.get(cid)
        acl = _serverless_acl(record, account_id, region)
        _write_acl_file(container, _bootstrap_acl(acl))
        container.restart(timeout=10)
        if not _wait_cluster_ok(container, timeout=30, cli_args=_SERVERLESS_TLS_CLI_ARGS):
            raise RuntimeError("the cluster did not come back after the restart")
        _finish_serverless_acl(container, record["ServerlessCacheName"], acl)
    except Exception as e:
        logger.warning("ElastiCache: users not applied on serverless cache %s: %s", record["ServerlessCacheName"], e)


def _provision_serverless_cache(record, account_id, region, replaced_container_id=None):
    if replaced_container_id:
        _teardown_containers(_get_docker(), [replaced_container_id])
    try:
        _start_serverless_container(record, account_id, region)
    except Exception:
        logger.warning("ElastiCache: serverless cache %s failed to start",
                       record["ServerlessCacheName"], exc_info=True)
        with resource_lock("elasticache-serverless",
                           f"{account_id}/{region}/{record['ServerlessCacheName']}"):
            if _serverless_caches.get_scoped(account_id, region, record["ServerlessCacheName"]) is record:
                record["Status"] = "create-failed"


def _provision_in_background(record, replaced_container_id=None):
    record["Status"] = "creating" if replaced_container_id is None else "modifying"
    record["_docker_container_id"] = None
    spawn_background(_provision_serverless_cache, record, get_account_id(), get_region(),
                     replaced_container_id,
                     thread_name=f"ministack-elasticache-serverless-{record['ServerlessCacheName']}")


def _optional_int(p, key):
    value = _p(p, key)
    return int(value) if value != "" else None


def _extract_cache_usage_limits(p):
    limits = {}
    data_storage = {k: _optional_int(p, f"CacheUsageLimits.DataStorage.{k}") for k in ("Maximum", "Minimum")}
    data_storage = {k: v for k, v in data_storage.items() if v is not None}
    unit = _p(p, "CacheUsageLimits.DataStorage.Unit")
    if data_storage or unit:
        limits["DataStorage"] = {**data_storage, **({"Unit": unit} if unit else {})}
    ecpu = {k: _optional_int(p, f"CacheUsageLimits.ECPUPerSecond.{k}") for k in ("Maximum", "Minimum")}
    ecpu = {k: v for k, v in ecpu.items() if v is not None}
    if ecpu:
        limits["ECPUPerSecond"] = ecpu
    return limits


def _resolve_serverless_engine(engine, major):
    """Return ``(engine, major, full_version)`` or an error response."""
    engine = (engine or "").lower()
    versions = _SERVERLESS_ENGINE_VERSIONS.get(engine)
    if versions is None:
        return None, _error("InvalidParameterValue",
                            f"Engine {engine or '(empty)'} is not supported for serverless caches "
                            f"in MiniStack; use valkey or redis.", 400)
    major = major or _SERVERLESS_DEFAULT_MAJOR[engine]
    if major not in versions:
        return None, _error("InvalidParameterValue",
                            f"Invalid major engine version {major} for engine {engine}.", 400)
    return (engine, major, versions[major]), None


def _validate_serverless_engine_change(cur_engine, cur_major, new_engine, new_major):
    """AWS allows only a same-engine major upgrade, a redis-to-valkey move (any
    supported valkey major), or valkey 7 -> redis 7 — the one documented
    rollback ("ElastiCache only supports rolling back from Valkey 7.2 to
    Redis OSS 7.1", AWS ElastiCache version-management guide). Anything else,
    including a same-engine downgrade or valkey 8/9 -> redis, is rejected."""
    if new_engine == cur_engine:
        if int(new_major) > int(cur_major):
            return None
    elif cur_engine == "redis" and new_engine == "valkey":
        return None
    elif cur_engine == "valkey" and new_engine == "redis" and cur_major == "7" and new_major == "7":
        return None
    return _error("InvalidParameterCombination",
                  f"Cannot change a serverless cache from {cur_engine} {cur_major} to "
                  f"{new_engine} {new_major}.", 400)


def _create_serverless_cache(p):
    name = _p(p, "ServerlessCacheName")
    if not name:
        return _error("InvalidParameterValue", "ServerlessCacheName is required.", 400)
    name = name.lower()
    resolved, err = _resolve_serverless_engine(_p(p, "Engine"), _p(p, "MajorEngineVersion"))
    if err:
        return err
    engine, major, full_version = resolved
    if name in _serverless_caches:
        return _error("ServerlessCacheAlreadyExistsFault",
                      f"Serverless cache {name} already exists.", 400)
    user_group_id = _p(p, "UserGroupId")
    if user_group_id and user_group_id not in _user_groups:
        return _error("UserGroupNotFound", "The user group was not found or does not exist", 404)
    if _extract_configs(p, "SnapshotArnsToRestore", ("SnapshotArn", "member")):
        return _error("InvalidParameterValue",
                      "MiniStack has no serverless cache snapshots to restore from.", 400)
    try:
        limits = _extract_cache_usage_limits(p)
        retention = _optional_int(p, "SnapshotRetentionLimit")
    except ValueError:
        return _error("InvalidParameterValue", "Invalid numeric parameter value.", 400)

    arn = _arn_serverless_cache(name)
    host_port = _next_host_port()
    record = {
        "ServerlessCacheName": name,
        "Description": _p(p, "Description"),
        "CreateTime": time.time(),
        "Status": "creating",
        "Engine": engine,
        "MajorEngineVersion": major,
        "FullEngineVersion": full_version,
        "CacheUsageLimits": limits,
        "KmsKeyId": _p(p, "KmsKeyId"),
        "SecurityGroupIds": _extract_configs(p, "SecurityGroupIds", ("SecurityGroupId", "member")),
        "SubnetIds": _extract_configs(p, "SubnetIds", ("SubnetId", "member")),
        "ARN": arn,
        "UserGroupId": user_group_id,
        "SnapshotRetentionLimit": retention or 0,
        "DailySnapshotTime": _p(p, "DailySnapshotTime"),
        "NetworkType": _p(p, "NetworkType") or "ipv4",
        "ConnectionType": _p(p, "ConnectionType") or "vpc",
        "_host_port": host_port,
        "_docker_container_id": None,
    }
    _serverless_caches[name] = record
    _tags[arn] = _extract_tags(p)
    if _get_docker() is None:
        # Same fallback as every other ElastiCache resource: the shared sidecar,
        # which is plaintext — there is nothing to terminate TLS without Docker.
        logger.warning("ElastiCache: Docker unavailable; serverless cache %s points at the "
                       "plaintext sidecar %s:%s", name, REDIS_DEFAULT_HOST, REDIS_DEFAULT_PORT)
        endpoint = {"Address": REDIS_DEFAULT_HOST, "Port": REDIS_DEFAULT_PORT}
        record["Endpoint"] = dict(endpoint)
        record["ReaderEndpoint"] = dict(endpoint)
        record["Status"] = "available"
    else:
        _provision_in_background(record)
    _record_event(name, "serverless-cache", "Serverless cache created")
    return _xml(200, "CreateServerlessCacheResponse",
                f"<CreateServerlessCacheResult><ServerlessCache>{_serverless_cache_xml(record)}"
                f"</ServerlessCache></CreateServerlessCacheResult>")


def _describe_serverless_caches(p):
    name = _p(p, "ServerlessCacheName").lower()
    if name:
        cache = _serverless_caches.get(name)
        if not cache:
            return _error("ServerlessCacheNotFoundFault", f"Serverless cache {name} not found.", 404)
        caches = [cache]
    else:
        caches = list(_serverless_caches.values())
    try:
        max_results = int(_p(p, "MaxResults") or "50")
        start = int(_p(p, "NextToken") or "0")
    except ValueError:
        return _error("InvalidParameterValue", "Invalid MaxResults or NextToken.", 400)
    page = caches[start:start + max_results]
    token = ""
    if start + max_results < len(caches):
        token = f"<NextToken>{xml_escape(str(start + max_results))}</NextToken>"
    members = "".join(f"<member>{_serverless_cache_xml(c)}</member>" for c in page)
    return _xml(200, "DescribeServerlessCachesResponse",
                f"<DescribeServerlessCachesResult>{token}<ServerlessCaches>{members}</ServerlessCaches>"
                f"</DescribeServerlessCachesResult>")


def _modify_serverless_cache(p):
    name = _p(p, "ServerlessCacheName").lower()
    cache = _serverless_caches.get(name)
    if not cache:
        return _error("ServerlessCacheNotFoundFault", f"Serverless cache {name} not found.", 404)
    if cache["Status"] != "available":
        return _error("InvalidServerlessCacheStateFault",
                      f"Serverless cache {name} is not in available state.", 400)
    remove_user_group = _p(p, "RemoveUserGroup").lower() == "true"
    user_group_id = _p(p, "UserGroupId")
    if remove_user_group and user_group_id:
        return _error("InvalidParameterCombination",
                      "RemoveUserGroup and UserGroupId cannot be specified together.", 400)
    if user_group_id and user_group_id not in _user_groups:
        return _error("UserGroupNotFound", "The user group was not found or does not exist", 404)
    engine_change = None
    if _p(p, "Engine") or _p(p, "MajorEngineVersion"):
        engine = _p(p, "Engine") or cache["Engine"]
        major = _p(p, "MajorEngineVersion")
        if not major and engine == cache["Engine"]:
            major = cache["MajorEngineVersion"]
        resolved, err = _resolve_serverless_engine(engine, major)
        if err:
            return err
        if resolved[:2] != (cache["Engine"], cache["MajorEngineVersion"]):
            err = _validate_serverless_engine_change(
                cache["Engine"], cache["MajorEngineVersion"], resolved[0], resolved[1])
            if err:
                return err
            engine_change = resolved
    try:
        limits = _extract_cache_usage_limits(p)
        retention = _optional_int(p, "SnapshotRetentionLimit")
    except ValueError:
        return _error("InvalidParameterValue", "Invalid numeric parameter value.", 400)
    security_group_ids = _extract_configs(p, "SecurityGroupIds", ("SecurityGroupId", "member"))

    changes = {}
    if "Description" in p:
        changes["Description"] = _p(p, "Description")
    if limits:
        # All-zero limits remove them (AWS "Pre-Scaling" guide).
        values = [v for part in limits.values() for k, v in part.items() if k != "Unit"]
        changes["CacheUsageLimits"] = {} if values and not any(values) else limits
    if retention is not None:
        changes["SnapshotRetentionLimit"] = retention
    if _p(p, "DailySnapshotTime"):
        changes["DailySnapshotTime"] = _p(p, "DailySnapshotTime")
    if security_group_ids:
        changes["SecurityGroupIds"] = security_group_ids
    if user_group_id:
        changes["UserGroupId"] = user_group_id
    if remove_user_group:
        changes["UserGroupId"] = ""
    if not changes and engine_change is None:
        return _error("InvalidParameterCombination", "No modifications were requested", 400)

    cache.update(changes)
    if "UserGroupId" in changes and engine_change is None:
        _apply_serverless_acl(cache, get_account_id(), get_region())
    if engine_change is not None:
        cache["Engine"], cache["MajorEngineVersion"], cache["FullEngineVersion"] = engine_change
        if cache.get("_docker_container_id") or _get_docker() is not None:
            # A different engine is a different image: replace the container on
            # the same host port so the endpoint a client holds stays valid.
            _provision_in_background(cache, replaced_container_id=cache.get("_docker_container_id") or "")
    _record_event(name, "serverless-cache", "Serverless cache modified")
    return _xml(200, "ModifyServerlessCacheResponse",
                f"<ModifyServerlessCacheResult><ServerlessCache>{_serverless_cache_xml(cache)}"
                f"</ServerlessCache></ModifyServerlessCacheResult>")


def _delete_serverless_cache(p):
    name = _p(p, "ServerlessCacheName").lower()
    if _p(p, "FinalSnapshotName"):
        return _error("InvalidParameterValue",
                      "MiniStack does not take serverless cache snapshots; omit FinalSnapshotName.", 400)
    account_id, region = get_account_id(), get_region()
    with resource_lock("elasticache-serverless", f"{account_id}/{region}/{name}"):
        cache = _serverless_caches.get(name)
        if not cache:
            return _error("ServerlessCacheNotFoundFault", f"Serverless cache {name} not found.", 404)
        del _serverless_caches[name]
        cache["Status"] = "deleting"
    _stop_serverless_iam_proxy(account_id, region, name)
    _serverless_iam_passwords.pop((account_id, region, name), None)
    docker_client = _get_docker()
    if docker_client:
        # By id and by name: a delete during provisioning has no id to go on yet.
        ids = [cache["_docker_container_id"]] if cache.get("_docker_container_id") else []
        try:
            ids.append(docker_client.containers.get(
                _serverless_container_name(account_id, region, name)).id)
        except Exception:
            pass
        _teardown_containers(docker_client, list(dict.fromkeys(ids)))
    _tags.pop(cache["ARN"], None)
    _record_event(name, "serverless-cache", "Serverless cache deleted")
    return _xml(200, "DeleteServerlessCacheResponse",
                f"<DeleteServerlessCacheResult><ServerlessCache>{_serverless_cache_xml(cache)}"
                f"</ServerlessCache></DeleteServerlessCacheResult>")


def _serverless_cache_xml(c):
    def endpoint(tag):
        e = c.get(tag)
        if not e:
            return ""
        return f"<{tag}><Address>{xml_escape(e['Address'])}</Address><Port>{xml_escape(str(e['Port']))}</Port></{tag}>"

    def optional(tag, value):
        return f"<{tag}>{xml_escape(str(value))}</{tag}>" if value not in (None, "") else ""

    limits = c.get("CacheUsageLimits") or {}
    limits_xml = ""
    if limits:
        parts = "".join(
            f"<{part}>" + "".join(optional(k, v) for k, v in limits[part].items()) + f"</{part}>"
            for part in ("DataStorage", "ECPUPerSecond") if part in limits)
        limits_xml = f"<CacheUsageLimits>{parts}</CacheUsageLimits>"
    created = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(c["CreateTime"]))
    security_groups = "".join(f"<SecurityGroupId>{xml_escape(g)}</SecurityGroupId>"
                              for g in c.get("SecurityGroupIds") or [])
    subnets = "".join(f"<SubnetId>{xml_escape(s)}</SubnetId>" for s in c.get("SubnetIds") or [])
    return (
        f"<ServerlessCacheName>{xml_escape(c['ServerlessCacheName'])}</ServerlessCacheName>"
        f"{optional('Description', c.get('Description'))}"
        f"<CreateTime>{xml_escape(str(created))}</CreateTime>"
        f"<Status>{xml_escape(str(c['Status']))}</Status>"
        f"<Engine>{xml_escape(str(c['Engine']))}</Engine>"
        f"<MajorEngineVersion>{xml_escape(str(c['MajorEngineVersion']))}</MajorEngineVersion>"
        f"<FullEngineVersion>{xml_escape(str(c['FullEngineVersion']))}</FullEngineVersion>"
        f"{limits_xml}"
        f"{optional('KmsKeyId', c.get('KmsKeyId'))}"
        f"<StorageEncryptionType>{'sse-kms' if c.get('KmsKeyId') else 'sse-elasticache'}</StorageEncryptionType>"
        f"<SecurityGroupIds>{security_groups}</SecurityGroupIds>"
        f"{endpoint('Endpoint')}"
        f"{endpoint('ReaderEndpoint')}"
        f"<ARN>{xml_escape(str(c['ARN']))}</ARN>"
        f"{optional('UserGroupId', c.get('UserGroupId'))}"
        f"<SubnetIds>{subnets}</SubnetIds>"
        f"<SnapshotRetentionLimit>{xml_escape(str(c.get('SnapshotRetentionLimit', 0)))}</SnapshotRetentionLimit>"
        f"{optional('DailySnapshotTime', c.get('DailySnapshotTime'))}"
        f"<NetworkType>{xml_escape(str(c.get('NetworkType', 'ipv4')))}</NetworkType>"
        f"<ConnectionType>{xml_escape(str(c.get('ConnectionType', 'vpc')))}</ConnectionType>"
    )


# ---- Events ----

def _describe_events(p):
    source_id = _p(p, "SourceIdentifier")
    source_type = _p(p, "SourceType")
    marker = _p(p, "Marker")
    try:
        max_records = min(int(_p(p, "MaxRecords") or "100"), 100)
        before = int(marker) if marker else None
    except ValueError:
        return _error("InvalidParameterValue", "Invalid marker.", 400)

    filtered = [dict(e, Seq=e.get("Seq", i)) for i, e in enumerate(_events_list())][::-1]
    if before is not None:
        filtered = [e for e in filtered if e["Seq"] < before]
    if source_id:
        filtered = [e for e in filtered if e["SourceIdentifier"] == source_id]
    if source_type:
        filtered = [e for e in filtered if e["SourceType"] == source_type]

    more = len(filtered) > max_records
    filtered = filtered[:max_records]
    next_marker = f"<Marker>{filtered[-1]['Seq']}</Marker>" if more and filtered else ""
    # EventList.member.locationName = "Event"
    members = "".join(
        f"<Event>"
        f"<SourceIdentifier>{xml_escape(str(e['SourceIdentifier']))}</SourceIdentifier>"
        f"<SourceType>{xml_escape(str(e['SourceType']))}</SourceType>"
        f"<Message>{xml_escape(str(e['Message']))}</Message>"
        f"<Date>{xml_escape(str(e['Date']))}</Date>"
        f"</Event>"
        for e in filtered
    )
    return _xml(200, "DescribeEventsResponse",
        f"<DescribeEventsResult>{next_marker}<Events>{members}</Events></DescribeEventsResult>")


# ---- Users (Redis ACL) ----

def _arn_user(user_id):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:user:{user_id}"


def _arn_user_group(group_id):
    return f"arn:aws:elasticache:{get_region()}:{get_account_id()}:usergroup:{group_id}"


def _user_authentication(p, user_id, user_name, engine):
    """(Authentication, error) from AuthenticationMode or the legacy Passwords / NoPasswordRequired."""
    passwords = [v for k, v in sorted(p.items()) if v and (
        k.startswith("Passwords.member.") or k.startswith("AuthenticationMode.Passwords.member."))]
    mode = _p(p, "AuthenticationMode.Type")
    if mode == "iam":
        if user_name != user_id:
            return None, _error("InvalidParameterCombination",
                                "User Id and User name must be same for authentication type: iam", 400)
        if passwords:
            return None, _error("InvalidParameterCombination",
                                "Password field is not allowed with authentication type: iam", 400)
        return {"Type": "iam"}, None
    if mode == "no-password-required" or _p(p, "NoPasswordRequired") == "true":
        if engine == "valkey":
            return None, _error("InvalidParameterCombination",
                                "No-password-required is not allowed for a user with engine Valkey", 400)
        return {"Type": "no-password", "PasswordCount": 0}, None
    if passwords:
        return {"Type": "password", "PasswordCount": len(passwords)}, None
    return None, None


def _password_hashes(p):
    keys = [k for k in sorted(p) if k.startswith(("Passwords.member.", "AuthenticationMode.Passwords.member."))]
    return [hashlib.sha256(_p(p, k).encode()).hexdigest() for k in keys if _p(p, k)]


# What an access string may name: the commands of the valkey/valkey:8.1 image's `COMMAND LIST`
# with valkey/valkey-bundle:8.1's JSON and Bloom commands and the ones valkey/valkey:9.0 adds, and the categories of the engine's
# `ACL CAT` on AWS (real AWS, us-west-2, Valkey 8.1). `all` is no category but is accepted.
_ACL_COMMANDS = frozenset((
    "acl append asking auth bf.add bf.card bf.exists bf.info bf.insert bf.madd bf.mexists "
    "bf.reserve bgrewriteaof bgsave bitcount bitfield bitfield_ro bitop bitpos blmove blmpop blpop brpop "
    "brpoplpush bzmpop bzpopmax bzpopmin client cluster command commandlog config copy dbsize debug decr "
    "decrby del discard dump echo eval eval_ro evalsha evalsha_ro exec exists expire expireat expiretime "
    "failover fcall fcall_ro flushall flushdb function geoadd geodist geohash geopos georadius "
    "georadius_ro georadiusbymember georadiusbymember_ro geosearch geosearchstore get getbit getdel getex "
    "getrange getset hdel hello hexists hget hgetall hincrby hincrbyfloat hkeys hlen hmget hmset "
    "hrandfield hscan hset hsetnx hstrlen hvals incr incrby incrbyfloat info json.arrappend json.arrindex "
    "json.arrinsert json.arrlen json.arrpop json.arrtrim json.clear json.debug json.del json.forget "
    "json.get json.mget json.mset json.numincrby json.nummultby json.objkeys json.objlen json.resp "
    "json.set json.strappend json.strlen json.toggle json.type keys lastsave latency lcs lindex linsert "
    "llen lmove lmpop lolwut lpop lpos lpush lpushx lrange lrem lset ltrim memory mget migrate module "
    "monitor move mset msetnx multi object persist pexpire pexpireat pexpiretime pfadd pfcount pfdebug "
    "pfmerge pfselftest ping psetex psubscribe psync pttl publish pubsub punsubscribe quit randomkey "
    "readonly readwrite rename renamenx replconf replicaof reset restore restore-asking role rpop "
    "rpoplpush rpush rpushx sadd save scan scard script sdiff sdiffstore select set setbit setex setnx "
    "setrange shutdown sinter sintercard sinterstore sismember slaveof slowlog smembers smismember smove "
    "sort sort_ro spop spublish srandmember srem sscan ssubscribe strlen subscribe substr sunion "
    "sunionstore sunsubscribe swapdb sync time touch ttl type unlink unsubscribe unwatch wait "
    "watch xack xadd xautoclaim xclaim xdel xgroup xinfo xlen xpending xrange xread xreadgroup xrevrange "
    "xsetid xtrim zadd zcard zcount zdiff zdiffstore zincrby zinter zintercard zinterstore zlexcount "
    "zmpop zmscore zpopmax zpopmin zrandmember zrange zrangebylex zrangebyscore zrangestore zrank zrem "
    "zremrangebylex zremrangebyrank zremrangebyscore zrevrange zrevrangebylex zrevrangebyscore zrevrank "
    "zscan zscore zunion zunionstore "
).split())
# Commands an older engine lacks, by the version that added them (the redis:6, redis:7 and
# valkey/valkey:7.2-9.0 images' command lists); they are left out of its ACL, where they couldn't run.
_ACL_COMMANDS_SINCE = (
    ((7, 0), "blmpop bzmpop eval_ro evalsha_ro expiretime fcall fcall_ro function lcs lmpop pexpiretime quit "
             "sintercard sort_ro spublish ssubscribe sunsubscribe zintercard zmpop"),
    ((8, 1), "commandlog"),
    ((9, 0), "delifeq hexpire hexpireat hexpiretime hgetex hpersist hpexpire hpexpireat hpexpiretime hpttl "
             "hsetex httl"),
)
_ACL_COMMANDS |= {c for _since, names in _ACL_COMMANDS_SINCE for c in names.split()}
_ACL_CATEGORIES = frozenset((
    "all keyspace read write set sortedset list hash string bitmap hyperloglog geo stream pubsub admin fast "
    "slow blocking dangerous connection transaction scripting json bloom search").split())
_ACL_MODULE_NAMES = frozenset({"json", "bloom", "search"} | {c for c in _ACL_COMMANDS if c.startswith(("json.", "bf."))})
_ACL_KEYWORDS = frozenset((
    "on off nopass resetpass reset allkeys allchannels resetkeys resetchannels allcommands nocommands "
    "clearselectors").split())


def _access_string_error(access):
    """AWS's refusal of an access string naming an unknown command or category, or of its syntax
    (real AWS, us-west-2); a subcommand is not checked (`+get|nosub` is accepted)."""
    for token in access.split():
        rule = token.strip("()")  # (selector) rules too
        if rule[:2] in ("+@", "-@"):
            if rule[2:].lower() not in _ACL_CATEGORIES:
                return _error("InvalidParameterValue", "Access string contains invalid category(s). "
                              "Please verify the list of available category in user-api.", 400)
        elif rule[:1] in ("+", "-"):
            if rule[1:].split("|")[0].lower() not in _ACL_COMMANDS:
                return _error("InvalidParameterValue", "Access string contains invalid command(s). "
                              "Please verify the list of available commands in user-api.", 400)
        elif rule and rule[0] not in "~%&><#!" and rule.lower() not in _ACL_KEYWORDS:
            return _error("InvalidParameterValue", "The access-string is invalid.", 400)
    return None


def _reported_access_string(access):
    """The access string as AWS reports it, with the `-@all` its command rules build on (real AWS,
    us-west-2: `on ~app:* +@read` is reported as `on ~app:* -@all +@read`)."""
    tokens = access.split()
    if any(t.lower() in ("+@all", "-@all", "allcommands", "nocommands") for t in tokens):
        return access
    i = next((i for i, t in enumerate(tokens) if t[:1] in "+-("), len(tokens))  # before any (selector)
    return " ".join(tokens[:i] + ["-@all"] + tokens[i:])


def _minimum_engine_version(user):
    if user.get("_builtin"):
        return "6.0"
    if user.get("Engine") == "valkey":
        floor = "7.2"
    elif user.get("Authentication", {}).get("Type") == "iam":
        floor = "7.0"
    else:
        floor = "6.0"  # password and no-password Redis users alike (us-east-2, issue #2551)
    # An append's rules can need a later engine (real AWS, issue #2551: +hgetex reports 9.0).
    version = user.get("_AclVersion")
    return version if version and _acl_version_key(version) > _acl_version_key(floor) else floor


def _create_user(p):
    user_id = _p(p, "UserId")
    if not user_id:
        return _error("InvalidParameterValue", "UserId is required", 400)
    if user_id in _users:
        return _error("UserAlreadyExists", f"User {user_id} already exists", 400)

    user_name = _p(p, "UserName") or user_id
    engine = _p(p, "Engine") or "redis"
    auth, err = _user_authentication(p, user_id, user_name, engine)
    err = err or _access_string_error(_p(p, "AccessString"))
    if err:
        return err
    arn = _arn_user(user_id)
    user = {
        "UserId": user_id,
        "UserName": user_name,
        "Engine": engine,
        "Status": "active",
        "AccessString": _reported_access_string(_p(p, "AccessString") or "on ~* +@all"),
        "UserGroupIds": [],
        "Authentication": auth or {"Type": "no-password", "PasswordCount": 0},
        "ARN": arn,
        "_PasswordHashes": _password_hashes(p),
    }
    _users[user_id] = user

    _tags[arn] = _extract_tags(p)

    return _xml(200, "CreateUserResponse", f"<CreateUserResult>{_user_xml(user)}</CreateUserResult>")


def _describe_users(p):
    user_id = _p(p, "UserId")
    engine = _p(p, "Engine")

    if user_id:
        user = _users.get(user_id)
        if not user:
            return _error("UserNotFound", f"User {user_id} not found.", 404)
        users = [user]
    else:
        users = list(_users.values())
        if engine:
            users = [u for u in users if u.get("Engine") == engine]

    users, marker, err = _marker_page(p, users)
    if err:
        return err
    members = "".join(f"<member>{_user_xml(u)}</member>" for u in users)
    return _xml(200, "DescribeUsersResponse",
        f"<DescribeUsersResult>{marker}<Users>{members}</Users></DescribeUsersResult>")


def _delete_user(p):
    user_id = _p(p, "UserId")
    user = _users.get(user_id)
    if not user:
        return _error("UserNotFound", f"User {user_id} not found.", 404)
    if user.get("_builtin"):  # real AWS, us-east-1
        return _error("InvalidParameterValue", "default user can't be deleted.", 400)
    if user.get("UserName") == "default" and user.get("UserGroupIds"):  # real AWS, us-west-2
        return _error("DefaultUserAssociatedToUserGroup",
                      "User is associated to user group(s) as a default user and can't be deleted.", 400)
    if _users.pop(user_id, None) is None:  # deleted meanwhile by a concurrent request
        return _error("UserNotFound", f"User {user_id} not found.", 404)
    _tags.pop(user.get("ARN", ""), None)
    user["Status"] = "deleting"
    for gid in user.get("UserGroupIds", []):  # the groups drop a deleted member (real AWS, us-east-1)
        group = _user_groups.get(gid)
        if group and user_id in group["UserIds"]:
            group["UserIds"].remove(user_id)
    _apply_user_groups_of(user.get("UserGroupIds", []))
    return _xml(200, "DeleteUserResponse", f"<DeleteUserResult>{_user_xml(user)}</DeleteUserResult>")


_ACL_SELECTOR_KEYWORDS = frozenset((
    "allkeys", "resetkeys", "allchannels", "resetchannels", "allcommands", "nocommands"))
_ACL_ROOT_KEYWORDS = _ACL_SELECTOR_KEYWORDS | {"on", "off", "clearselectors"}
_ACL_PATTERN_AFTER_STAR = ("Adding a pattern '{}' after the * pattern (or the '{}' flag) is not valid and does not "
                           "have any effect. Try '{}' to start with an empty list of {}")


# The engine version MinimumEngineVersion reports for each rule (real AWS, us-east-2).
_ACL_RULE_VERSIONS = {
    **dict.fromkeys((
        "@json blmove copy failover geosearch geosearchstore getdel getex hrandfield json.arrappend "
        "json.arrindex json.arrinsert json.arrlen json.arrpop json.arrtrim json.clear json.debug json.del "
        "json.forget json.get json.mget json.numincrby json.nummultby json.objkeys json.objlen json.resp "
        "json.set json.strappend json.strlen json.toggle json.type lmove lpos reset smismember xautoclaim "
        "zdiff zdiffstore zinter zmscore zrandmember zrangestore zunion "
    ).split(), "6.2"),
    **{c: ".".join(map(str, since)) for since, names in _ACL_COMMANDS_SINCE for c in names.split()},
    **dict.fromkeys((
        "@bloom bf.add bf.card bf.exists bf.info bf.insert bf.madd bf.mexists bf.reserve json.mset "
    ).split(), "8.1"),
    **dict.fromkeys((
        "@search "
    ).split(), "8.2"),
}
# The subcommands AWS accepts in a -command|subcommand rule, and those needing more than 7.0 there.
_ACL_SUBCOMMANDS = frozenset((
    "acl|cat acl|deluser acl|dryrun acl|genpass acl|getuser acl|help acl|list acl|load acl|log acl|save "
    "acl|setuser acl|users acl|whoami client|caching client|capa client|getname client|getredir "
    "client|help client|id client|info client|kill client|list client|no-evict client|no-touch "
    "client|pause client|reply client|setinfo client|setname client|tracking client|trackinginfo "
    "client|unblock client|unpause cluster|addslots cluster|addslotsrange cluster|bumpepoch "
    "cluster|count-failure-reports cluster|countkeysinslot cluster|delslots cluster|delslotsrange "
    "cluster|failover cluster|flushslot cluster|flushslots cluster|forget cluster|getkeysinslot "
    "cluster|help cluster|info cluster|keyslot cluster|links cluster|meet cluster|myid cluster|myshardid "
    "cluster|nodes cluster|replicas cluster|replicate cluster|reset cluster|saveconfig "
    "cluster|set-config-epoch cluster|setslot cluster|shards cluster|slaves cluster|slot-stats "
    "cluster|slots commandlog|get commandlog|help commandlog|len commandlog|reset command|count "
    "command|docs command|getkeys command|getkeysandflags command|help command|info command|list "
    "config|get config|help config|resetstat config|rewrite config|set function|delete function|dump "
    "function|flush function|help function|kill function|list function|load function|restore "
    "function|stats latency|doctor latency|graph latency|help latency|histogram latency|history "
    "latency|latest latency|reset memory|doctor memory|help memory|malloc-stats memory|purge memory|stats "
    "memory|usage module|help module|list module|load module|loadex module|unload object|encoding "
    "object|freq object|help object|idletime object|refcount pubsub|channels pubsub|help pubsub|numpat "
    "pubsub|numsub pubsub|shardchannels pubsub|shardnumsub script|debug script|exists script|flush "
    "script|help script|kill script|load script|show slowlog|get slowlog|help slowlog|len slowlog|reset "
    "xgroup|create xgroup|createconsumer xgroup|delconsumer xgroup|destroy xgroup|help xgroup|setid "
    "xinfo|consumers xinfo|groups xinfo|help xinfo|stream "
).split())
_ACL_SUBCOMMAND_VERSIONS = {
    **dict.fromkeys("client|no-touch client|setinfo cluster|myshardid".split(), "7.2"),
    **dict.fromkeys("client|capa cluster|slot-stats script|show".split(), "8.0"),
    **dict.fromkeys("commandlog|get commandlog|help commandlog|len commandlog|reset".split(), "8.1"),
    **dict.fromkeys("cluster|flushslot".split(), "9.0"),
}
# Each category's commands as AWS counts them for subcommand rules (real AWS, us-east-2).
_ACL_CATEGORY_COMMANDS = {
    "admin": frozenset((
        "acl bgrewriteaof bgsave client cluster commandlog config debug failover json.debug lastsave "
        "latency module monitor pfdebug pfselftest psync replconf replicaof save shutdown slaveof "
        "slowlog sync"
    ).split()),
    "bitmap": frozenset("bitcount bitfield bitfield_ro bitop bitpos getbit setbit".split()),
    "blocking": frozenset("blmove blmpop blpop brpop brpoplpush bzmpop bzpopmax bzpopmin xread xreadgroup".split()),
    "bloom": frozenset("bf.add bf.card bf.exists bf.info bf.insert bf.madd bf.mexists bf.reserve".split()),
    "connection": frozenset("auth client command echo hello ping quit reset".split()),
    "dangerous": frozenset((
        "acl bgrewriteaof bgsave client cluster commandlog config debug failover flushall flushdb "
        "info keys lastsave latency migrate module monitor pfdebug pfselftest psync replconf "
        "replicaof restore restore-asking role save shutdown slaveof slowlog sort sort_ro swapdb sync"
    ).split()),
    "fast": frozenset((
        "append asking auth bf.add bf.card bf.exists bf.info bf.insert bf.madd bf.mexists bf.reserve "
        "bitfield_ro bzpopmax bzpopmin dbsize decr decrby delifeq discard echo exists expire expireat "
        "expiretime get getbit getdel getex getset hdel hello hexists hexpire hexpireat hexpiretime "
        "hget hgetex hincrby hincrbyfloat hlen hmget hmset hpersist hpexpire hpexpireat hpexpiretime "
        "hpttl hset hsetex hsetnx hstrlen httl incr incrby incrbyfloat json.arrappend json.arrindex "
        "json.arrinsert json.arrlen json.arrpop json.arrtrim json.clear json.del json.forget json.get "
        "json.mget json.numincrby json.nummultby json.objkeys json.objlen json.resp json.strappend "
        "json.strlen json.toggle json.type lastsave llen lolwut lpop lpush lpushx mget move multi "
        "persist pexpire pexpireat pexpiretime pfadd ping pttl publish quit readonly readwrite "
        "renamenx reset role rpop rpush rpushx sadd scard select setnx sismember smismember smove "
        "spop spublish srem strlen swapdb time touch ttl type unlink unwatch watch xack xadd "
        "xautoclaim xclaim xdel xlen xsetid zadd zcard zcount zincrby zlexcount zmscore zpopmax "
        "zpopmin zrank zrem zrevrank zscore"
    ).split()),
    "geo": frozenset((
        "geoadd geodist geohash geopos georadius georadius_ro georadiusbymember georadiusbymember_ro "
        "geosearch geosearchstore"
    ).split()),
    "hash": frozenset((
        "hdel hexists hexpire hexpireat hexpiretime hget hgetall hgetex hincrby hincrbyfloat hkeys "
        "hlen hmget hmset hpersist hpexpire hpexpireat hpexpiretime hpttl hrandfield hscan hset "
        "hsetex hsetnx hstrlen httl hvals"
    ).split()),
    "hyperloglog": frozenset("pfadd pfcount pfmerge pfselftest".split()),
    "json": frozenset((
        "json.arrappend json.arrindex json.arrinsert json.arrlen json.arrpop json.arrtrim json.clear "
        "json.debug json.del json.forget json.get json.mget json.mset json.numincrby json.nummultby "
        "json.objkeys json.objlen json.resp json.set json.strappend json.strlen json.toggle json.type"
    ).split()),
    "keyspace": frozenset((
        "copy dbsize del dump exists expire expireat expiretime flushall flushdb keys migrate move "
        "object persist pexpire pexpireat pexpiretime pttl randomkey rename renamenx restore "
        "restore-asking scan swapdb touch ttl type unlink"
    ).split()),
    "list": frozenset((
        "blmove blmpop blpop brpop brpoplpush lindex linsert llen lmove lmpop lpop lpos lpush lpushx "
        "lrange lrem lset ltrim rpop rpoplpush rpush rpushx sort sort_ro"
    ).split()),
    "pubsub": frozenset((
        "psubscribe publish pubsub punsubscribe spublish ssubscribe subscribe sunsubscribe "
        "unsubscribe"
    ).split()),
    "read": frozenset((
        "bf.card bf.exists bf.info bf.mexists bitcount bitfield_ro bitpos dbsize dump exists "
        "expiretime geodist geohash geopos georadius_ro georadiusbymember_ro geosearch get getbit "
        "getrange hexists hexpiretime hget hgetall hkeys hlen hmget hpexpiretime hpttl hrandfield "
        "hscan hstrlen httl hvals json.arrindex json.arrlen json.debug json.get json.mget "
        "json.objkeys json.objlen json.resp json.strlen json.type keys lcs lindex llen lolwut lpos "
        "lrange memory mget object pexpiretime pfcount pttl randomkey scan scard sdiff sinter "
        "sintercard sismember smembers smismember sort_ro srandmember sscan strlen substr sunion "
        "touch ttl type xinfo xlen xpending xrange xread xrevrange zcard zcount zdiff zinter "
        "zintercard zlexcount zmscore zrandmember zrange zrangebylex zrangebyscore zrank zrevrange "
        "zrevrangebylex zrevrangebyscore zrevrank zscan zscore zunion"
    ).split()),
    "scripting": frozenset("eval eval_ro evalsha evalsha_ro fcall fcall_ro function script".split()),
    "set": frozenset((
        "sadd scard sdiff sdiffstore sinter sintercard sinterstore sismember smembers smismember "
        "smove sort sort_ro spop srandmember srem sscan sunion sunionstore"
    ).split()),
    "slow": frozenset((
        "acl bgrewriteaof bgsave bitcount bitfield bitop bitpos blmove blmpop blpop brpop brpoplpush "
        "bzmpop client cluster command commandlog config copy debug del dump eval eval_ro evalsha "
        "evalsha_ro exec failover fcall fcall_ro flushall flushdb function geoadd geodist geohash "
        "geopos georadius georadius_ro georadiusbymember georadiusbymember_ro geosearch "
        "geosearchstore getrange hgetall hkeys hrandfield hscan hvals info json.debug json.mset "
        "json.set keys latency lcs lindex linsert lmove lmpop lpos lrange lrem lset ltrim memory "
        "migrate module monitor mset msetnx object pfcount pfdebug pfmerge pfselftest psetex "
        "psubscribe psync pubsub punsubscribe randomkey rename replconf replicaof restore "
        "restore-asking rpoplpush save scan script sdiff sdiffstore set setbit setex setrange "
        "shutdown sinter sintercard sinterstore slaveof slowlog smembers sort sort_ro srandmember "
        "sscan ssubscribe subscribe substr sunion sunionstore sunsubscribe sync unsubscribe wait "
        "xgroup xinfo xpending xrange xread xreadgroup xrevrange xtrim zdiff zdiffstore zinter "
        "zintercard zinterstore zmpop zrandmember zrange zrangebylex zrangebyscore zrangestore "
        "zremrangebylex zremrangebyrank zremrangebyscore zrevrange zrevrangebylex zrevrangebyscore "
        "zscan zunion zunionstore"
    ).split()),
    "sortedset": frozenset((
        "bzmpop bzpopmax bzpopmin sort sort_ro zadd zcard zcount zdiff zdiffstore zincrby zinter "
        "zintercard zinterstore zlexcount zmpop zmscore zpopmax zpopmin zrandmember zrange "
        "zrangebylex zrangebyscore zrangestore zrank zrem zremrangebylex zremrangebyrank "
        "zremrangebyscore zrevrange zrevrangebylex zrevrangebyscore zrevrank zscan zscore zunion "
        "zunionstore"
    ).split()),
    "stream": frozenset((
        "xack xadd xautoclaim xclaim xdel xgroup xinfo xlen xpending xrange xread xreadgroup "
        "xrevrange xsetid xtrim"
    ).split()),
    "string": frozenset((
        "append decr decrby delifeq get getdel getex getrange getset incr incrby incrbyfloat lcs mget "
        "mset msetnx psetex set setex setnx setrange strlen substr"
    ).split()),
    "transaction": frozenset("discard exec multi unwatch watch".split()),
    "write": frozenset((
        "append bf.add bf.insert bf.madd bf.reserve bitfield bitop blmove blmpop blpop brpop "
        "brpoplpush bzmpop bzpopmax bzpopmin copy decr decrby del delifeq expire expireat flushall "
        "flushdb function geoadd georadius georadiusbymember geosearchstore getdel getex getset hdel "
        "hexpire hexpireat hgetex hincrby hincrbyfloat hmset hpersist hpexpire hpexpireat hset hsetex "
        "hsetnx incr incrby incrbyfloat json.arrappend json.arrinsert json.arrpop json.arrtrim "
        "json.clear json.del json.forget json.mset json.numincrby json.nummultby json.set "
        "json.strappend json.toggle linsert lmove lmpop lpop lpush lpushx lrem lset ltrim migrate "
        "move mset msetnx persist pexpire pexpireat pfadd pfdebug pfmerge psetex rename renamenx "
        "restore restore-asking rpop rpoplpush rpush rpushx sadd sdiffstore set setbit setex setnx "
        "setrange sinterstore smove sort spop srem sunionstore swapdb unlink xack xadd xautoclaim "
        "xclaim xdel xgroup xreadgroup xsetid xtrim zadd zdiffstore zincrby zinterstore zmpop zpopmax "
        "zpopmin zrangestore zrem zremrangebylex zremrangebyrank zremrangebyscore zunionstore"
    ).split()),
}
# +command|arg pairs needing a later engine after +@category (real AWS, us-east-2).
_ACL_CATEGORY_ARG_VERSIONS = {
    **dict.fromkeys((("read", c) for c in "echo lastsave role time".split()), "6.2"),
    **dict.fromkeys((("keyspace", c) for c in "asking readonly readwrite select wait".split()), "7.0"),
}
_ACL_WHITESPACE = " \t\n\r\x0b\x0c"  # AWS splits rules on these only; NBSP and other spaces stay in a rule


_XML_QUOTE = {'"': "&quot;"}  # AWS's user bodies escape `"` as well as & < >


def _acl_split(text):
    return [w for w in "".join(" " if c in _ACL_WHITESPACE else c for c in text).split(" ") if w]


def _acl_rules(access):
    """An access string's rules, each selector as a list of its rules; None if a selector is empty or
    unclosed. A selector runs from a `(` that starts a rule to the next `)`, so `(~x +get)(~y +set)`
    is two."""
    rules, word, i = [], "", 0
    while i < len(access):
        if access[i] == "(" and not word:
            end = access.find(")", i)
            inner = _acl_split(access[i + 1:end]) if end >= 0 else []
            if not inner:
                return None
            rules.append(inner)
            i = end + 1
            continue
        if access[i] in _ACL_WHITESPACE:
            rules += [word] if word else []
            word = ""
        else:
            word += access[i]
        i += 1
    return rules + ([word] if word else [])


def _acl_key(rule):
    """A key rule as AWS stores it (`%RW~` becomes `~`), or None if `rule` is not a key pattern."""
    if rule.startswith("~") and len(rule) > 1:
        return rule
    perm, _, pattern = rule[1:].partition("~")
    if rule.startswith("%") and pattern and perm.upper() in ("R", "W", "RW"):
        return f"~{pattern}" if perm.upper() == "RW" else rule
    return None


def _acl_refusal(rule, keywords):
    """The message refusing one rule on its own, before any rule is applied."""
    message = _acl_aws_refusal(rule, keywords)
    if message is None and any(c < " " or c in "\ufffe\uffff" or "\ud800" <= c <= "\udfff" for c in rule):
        # MiniStack-only: XML can't carry these characters.
        return "The access-string is invalid."
    return message


def _acl_aws_refusal(rule, keywords):
    """AWS's message refusing one rule on its own."""
    low = rule.lower()
    if low == "reset":
        return "reset rule is not supported in Elasticache user api."
    if low in ("nopass", "resetpass") or rule[0] in "><#!":
        return ("Password rules are not supported in Elasticache access string. "
                "Please use Passwords parameter to set/modify user password.")
    if low in ("sanitize-payload", "skip-sanitize-payload"):
        return "sanitize-payload and skip-sanitize-payload rules are not supported in user api."
    if rule[0] in "+-" and low[1:2] == "@":
        return None if low[2:] in _ACL_CATEGORIES else (
            "Access string contains invalid category(s). Please verify the list of available category in user-api.")
    if rule[0] in "+-":
        command, bar, subcommand = low[1:].partition("|")
        # -command|subcommand must name a real subcommand; +command|anything only a non-empty one.
        valid = not bar or (low[1:] in _ACL_SUBCOMMANDS if rule[0] == "-" else subcommand)
        return None if command in _ACL_COMMANDS and valid else (
            "Access string contains invalid command(s). Please verify the list of available commands in user-api.")
    if rule.startswith("~") and "\u2028" in rule:  # NBSP and em space stay in a pattern (us-east-2, round 23)
        return "The access-string is invalid."
    if low in keywords or _acl_key(rule) or (rule.startswith("&") and len(rule) > 1):
        return None
    return "The access-string is invalid."


def _acl_apply(scope, rule):
    """Apply one rule to a root or selector scope; AWS's message if it is refused."""
    low = rule.lower()
    key = _acl_key(rule)
    if low in ("on", "off"):
        scope["flag"] = low
    elif low == "allkeys" or key == "~*":
        scope["allkeys"], scope["keys"] = True, []
    elif low == "resetkeys":
        scope["allkeys"], scope["keys"] = False, []
    elif key:
        if scope["allkeys"]:
            return _ACL_PATTERN_AFTER_STAR.format(rule, "allkeys", "resetkeys", "patterns")
        if key not in scope["keys"]:
            scope["keys"].append(key)
    elif low == "allchannels" or rule == "&*":
        scope["channels"], scope["patterns"] = "all", []
    elif low == "resetchannels":
        scope["channels"], scope["patterns"] = "reset", []
    elif rule.startswith("&"):
        if scope["channels"] == "all":
            return _ACL_PATTERN_AFTER_STAR.format(rule, "allchannels", "resetchannels", "channels")
        scope["channels"] = "reset"
        if rule not in scope["patterns"]:
            scope["patterns"].append(rule)
    elif low in ("allcommands", "+@all", "nocommands", "-@all"):
        scope["base"], scope["commands"] = ("+" if low in ("allcommands", "+@all") else "-"), []
    elif low == "clearselectors":
        scope["selectors"] = []
    else:
        sign, name = low[0], low[1:]
        family = name.split("|")[0]
        if "|" in name:
            # +command|sub is refused once the command is granted, -command|sub until something granted it.
            full = granted = scope["base"] == "+"
            version = None
            for command in scope["commands"]:
                if command[1:] == family:
                    full = granted = command[0] == "+"
                    version = None
                elif command[1] == "@" and family in _ACL_CATEGORY_COMMANDS.get(command[2:], ()):
                    full = command[0] == "+"
                    granted = granted or full
                    version = None
                elif command[1] == "@" and (command[2:], family) in _ACL_CATEGORY_ARG_VERSIONS:
                    version = _ACL_CATEGORY_ARG_VERSIONS[command[2:], family] if command[0] == "+" else None
            if sign == "+" and full:
                return (f"Adding a subcommand({low}) of a command already fully added is not allowed. "
                        "Remove the command to start. Example: -DEBUG +DEBUG|DIGEST")
            if sign == "-" and not granted:
                return (f"Removing a subcommand({low}) of a command not fully added is not allowed. "
                        "Add the command to start. Example: +DEBUG -DEBUG|DIGEST")
            if sign == "+" and version:
                scope["versions"].append(version)
        # A rule replaces its earlier one; one repeating the base without touching a remaining rule is dropped.
        scope["commands"] = [c for c in scope["commands"]
                             if c[1:] != name and ("|" in name or not c[1:].startswith(f"{name}|"))]
        if sign != scope["base"] or any(name[0] == "@" or c[1] == "@" or c[1:].split("|")[0] == family
                                        for c in scope["commands"]):
            scope["commands"].append(f"{sign}{name}")
    return None


def _acl_scope(flag=None):
    return {"flag": flag, "allkeys": False, "keys": [], "channels": None, "patterns": [],
            "base": "-", "commands": [], "selectors": [], "versions": []}


def _acl_describe(scope, default_channels):
    parts = [scope["flag"]] if scope["flag"] else []
    parts += ["~*"] if scope["allkeys"] else scope["keys"]
    if scope["channels"] == "all":
        parts.append("&*")
    elif scope["channels"]:
        parts += ["resetchannels", *scope["patterns"]]
    elif default_channels:
        parts.append(default_channels)
    parts += [f"{scope['base']}@all", *scope["commands"], *scope["selectors"]]
    return " ".join(parts)


def _acl_apply_rule(root, rule):
    """Apply a root rule or a selector to ``root``; AWS's message if it is refused."""
    if not isinstance(rule, list):
        return _acl_apply(root, rule)
    selector = _acl_scope()
    for inner in rule:
        message = _acl_apply(selector, inner)
        if message:
            return message
    root["selectors"].append(f"({_acl_describe(selector, 'resetchannels')})")
    root["versions"] += selector["versions"]
    return None


def _acl_version_key(version):
    return tuple(int(part) for part in version.split("."))


def _acl_version(rule):
    """The engine version AWS reports for one rule or selector, or None if it needs no more than the floor."""
    if isinstance(rule, list):
        return max(["7.0", *filter(None, map(_acl_version, rule))], key=_acl_version_key)
    low = rule.lower()
    if rule.startswith("%") or low == "clearselectors" or (rule.startswith("&") and rule != "&*"):
        return "7.0"
    if low in ("resetchannels", "allchannels", "&*"):
        return "6.2"
    if rule[0] not in "+-":
        return None
    command, bar, _ = low[1:].partition("|")
    if bar and rule[0] == "-":
        return _ACL_SUBCOMMAND_VERSIONS.get(low[1:], "7.0")
    return _ACL_RULE_VERSIONS.get(command)


def _acl_refused(rule):
    keywords = _ACL_SELECTOR_KEYWORDS if isinstance(rule, list) else _ACL_ROOT_KEYWORDS
    return next(filter(None, (_acl_refusal(inner, keywords) for inner in (rule if isinstance(rule, list) else [rule]))),
                None)


def _append_access_string(access, append):
    """(AccessString, version, None): the stored AccessString with AppendAccessString's rules applied,
    written as AWS stores it (real-AWS captures in issue #2551), with the engine version its rules need
    (None for the floor); or (None, None, AWS's message) refusing the appended rules."""
    rules = _acl_rules(append)
    if rules is None:
        return None, None, "The access-string is invalid."
    message = next(filter(None, map(_acl_refused, rules)), None)
    if message:
        return None, None, message
    # MiniStack-only: a stored rule AWS would have refused is skipped.
    stored = _acl_rules(access)
    stored = [rule for rule in (_acl_split(access) if stored is None else stored) if not _acl_refused(rule)]
    root = _acl_scope(flag="off")
    for rule in stored:
        _acl_apply_rule(root, rule)  # a refusal returns before changing anything, so the rule is skipped
    for rule in rules:
        message = _acl_apply_rule(root, rule)
        if message:
            return None, None, message
    # Every rule present counts, even one a later rule dropped (real AWS, us-east-2).
    version = max(filter(None, [*map(_acl_version, [*stored, *rules]), *root["versions"]]),
                  key=_acl_version_key, default=None)
    default = None if not version else "&*" if version == "6.2" else "resetchannels"
    return _acl_describe(root, default), version, None


def _modify_user(p):
    user_id = _p(p, "UserId")
    user = _users.get(user_id)
    if not user:
        return _error("UserNotFound", f"User {user_id} not found.", 404)
    if user.get("_builtin"):  # real AWS, us-east-1
        return _error("InvalidParameterValue", "default user can't be modified.", 400)

    auth, err = _user_authentication(p, user_id, user.get("UserName", user_id), user.get("Engine", "redis"))
    if not err and _p(p, "AccessString") and _p(p, "AppendAccessString"):
        err = _error("InvalidParameterCombination",
                     "Both AccessString and AppendAccessString provided together. Pass either one of them.", 400)
    err = err or _access_string_error(_p(p, "AccessString"))
    if err:
        return err
    appended = None
    if _acl_split(_p(p, "AppendAccessString")):
        appended, version, message = _append_access_string(user.get("AccessString", ""), _p(p, "AppendAccessString"))
        if message:
            return _error("InvalidParameterValue", message, 400)
    if _p(p, "AccessString"):
        user["AccessString"] = _reported_access_string(_p(p, "AccessString"))
        user.pop("_AclVersion", None)
    if appended is not None:
        user["AccessString"], user["_AclVersion"] = appended, version
    if auth:
        user["Authentication"] = auth
        user["_PasswordHashes"] = _password_hashes(p)
    _apply_user_groups_of(user.get("UserGroupIds", []))

    # AWS answers a modify with the user still modifying; MiniStack settles at once.
    return _xml(200, "ModifyUserResponse",
                f"<ModifyUserResult>{_user_xml({**user, 'Status': 'modifying'})}</ModifyUserResult>")


def _redis_user(user):
    return bool(user) and (user.get("Engine") or "").lower() == "redis"


def _user_group_needs_default_user(user_ids):
    """Whether these Redis users have none named exactly `default`; False when AWS would refuse them first."""
    users = [_users.get(uid) for uid in user_ids]
    if not all(_redis_user(u) for u in users):
        return False
    names = [u.get("UserName") for u in users]
    return len(set(names)) == len(names) and "default" not in names


def _user_group_input_checked(group_id, p):
    """Whether CreateUserGroup passes the id and tag checks AWS makes before DefaultUserRequired (real AWS)."""
    if len(group_id) > 40 or not re.fullmatch(r"[A-Za-z](?:-?[A-Za-z0-9])*-?", group_id):
        return False
    for key in p:
        tag = re.fullmatch(r"(Tags\.(?:member|Tag)\.\d+\.)(Key|Value)", key)
        if not tag:
            continue
        tag_key, value = _p(p, tag.group(1) + "Key"), _p(p, tag.group(1) + "Value")
        allowed = all(c.isalpha() or c.isdecimal() or c in " _.:/=+-@" for c in tag_key)
        if (not 1 <= len(tag_key) <= 128 or not allowed or tag_key.lower().startswith("aws:")
                or len(value) > 256):
            return False
    return True


def _user_group_attached(group_id):
    group = _user_groups.get(group_id) or {}
    return bool(group.get("ReplicationGroups")) or any(
        c.get("UserGroupId") == group_id for c in _serverless_caches.values())


def _default_user_required():
    return _error("DefaultUserRequired", "Redis user group needs to contain a user with the user name default.", 400)


def _create_user_group(p):
    group_id = _p(p, "UserGroupId")
    if not group_id:
        return _error("InvalidParameterValue", "UserGroupId is required", 400)
    if group_id in _user_groups:
        return _error("UserGroupAlreadyExists", f"User group {group_id} already exists. Please retry with another name.", 400)

    arn = _arn_user_group(group_id)
    user_ids = []
    idx = 1
    while _p(p, f"UserIds.member.{idx}"):
        user_ids.append(_p(p, f"UserIds.member.{idx}"))
        idx += 1
    if len(set(user_ids)) != len(user_ids):  # duplicates before unknown users (real AWS, us-east-1)
        return _error("InvalidParameterValue", "Duplicate user id specified.", 400)
    for uid in user_ids:
        if uid not in _users:
            return _error("UserNotFound", f"User {uid} not found.", 404)
    if (_p(p, "Engine").lower() == "redis" and _user_group_input_checked(group_id, p)
            and _user_group_needs_default_user(user_ids)):
        return _default_user_required()

    group = {
        "UserGroupId": group_id,
        "Status": "active",
        "Engine": _p(p, "Engine") or "redis",
        "UserIds": user_ids,
        "PendingChanges": {},
        "ReplicationGroups": [],
        "ARN": arn,
    }
    _user_groups[group_id] = group

    for uid in user_ids:
        if uid in _users:
            _users[uid].setdefault("UserGroupIds", []).append(group_id)

    _tags[arn] = _extract_tags(p)

    return _xml(200, "CreateUserGroupResponse", f"<CreateUserGroupResult>{_user_group_xml(group)}</CreateUserGroupResult>")


def _describe_user_groups(p):
    group_id = _p(p, "UserGroupId")

    if group_id:
        group = _user_groups.get(group_id)
        if not group:
            return _error("UserGroupNotFound", f"User group {group_id} not found", 404)
        groups = [group]
    else:
        groups = list(_user_groups.values())

    groups, marker, err = _marker_page(p, groups)
    if err:
        return err
    members = "".join(f"<member>{_user_group_xml(g)}</member>" for g in groups)
    return _xml(200, "DescribeUserGroupsResponse",
        f"<DescribeUserGroupsResult>{marker}<UserGroups>{members}</UserGroups></DescribeUserGroupsResult>")


def _delete_user_group(p):
    group_id = _p(p, "UserGroupId")
    group = _user_groups.get(group_id)
    if not group:
        return _error("UserGroupNotFound", f"User group {group_id} not found", 404)
    if group.get("ReplicationGroups") or any(c.get("UserGroupId") == group_id for c in _serverless_caches.values()):
        return _error("InvalidUserGroupState", f"User group {group_id} can't be deleted because it is still "
                      "associated with at least 1 replication group or serverless cache.", 400)  # real AWS, us-west-2
    if _user_groups.pop(group_id, None) is None:  # deleted meanwhile by a concurrent request
        return _error("UserGroupNotFound", f"User group {group_id} not found", 404)
    _tags.pop(group.get("ARN", ""), None)

    for uid in group.get("UserIds", []):
        if uid in _users:
            gids = _users[uid].get("UserGroupIds", [])
            if group_id in gids:
                gids.remove(group_id)

    group["Status"] = "deleting"
    _apply_user_groups_of([group_id])
    return _xml(200, "DeleteUserGroupResponse", f"<DeleteUserGroupResult>{_user_group_xml(group)}</DeleteUserGroupResult>")


def _modify_user_group(p):
    group_id = _p(p, "UserGroupId")
    group = _user_groups.get(group_id)
    if not group:
        return _error("UserGroupNotFound", f"User group {group_id} not found", 404)

    to_add = []
    idx = 1
    while _p(p, f"UserIdsToAdd.member.{idx}"):
        to_add.append(_p(p, f"UserIdsToAdd.member.{idx}"))
        idx += 1

    to_remove = []
    idx = 1
    while _p(p, f"UserIdsToRemove.member.{idx}"):
        to_remove.append(_p(p, f"UserIdsToRemove.member.{idx}"))
        idx += 1

    # Refused before anything changes, in this order, naming the first bad entry (real AWS, us-east-1).
    for uid in to_add:
        if uid in group["UserIds"]:
            return _error("InvalidParameterCombination", f"{uid} is already a member of {group_id}.", 400)
    if len(set(to_add)) != len(to_add):
        return _error("InvalidParameterValue", "Duplicate user id specified.", 400)
    for uid in to_add:
        if uid not in _users:
            return _error("UserNotFound", f"User {uid} not found.", 404)
    for uid in to_remove:
        if uid not in group["UserIds"]:
            return _error("InvalidParameterValue", f"User {uid} is not a member of user group {group_id}.", 400)
    if len(set(to_remove)) != len(to_remove):
        return _error("InvalidParameterValue", "Duplicate user id specified.", 400)

    # The default-user rule and an Engine change (real AWS, us-east-2).
    members = group["UserIds"]
    after = [u for u in members if u not in to_remove] + to_add
    current = group.get("Engine", "").lower()
    sent = _p(p, "Engine").lower()
    # Any Engine but `valkey` keeps the rule, even on a Valkey group; with none, the group's engine decides.
    redis_rule_applies = sent != "valkey" if sent else current == "redis"
    has_default = any(_redis_user(_users.get(u)) and _users[u].get("UserName") == "default" for u in members)
    to_redis = current == "valkey" and _p(p, "Engine") == "redis"  # only lower case was captured
    if redis_rule_applies and (has_default or to_redis) and _user_group_needs_default_user(after):
        return _default_user_required()
    # An Engine change is stored only in the captured shape.
    engine = "valkey" if sent == "valkey" else "redis" if _p(p, "Engine") == "redis" else current
    after_users = [_users.get(u) for u in after]
    names = [u.get("UserName") for u in after_users if u]
    change_engine = (engine != current and not _user_group_attached(group_id)
                     and all(_redis_user(u) for u in after_users) and len(set(names)) == len(names)
                     and (engine == "valkey" or "default" in names))

    before = list(group["UserIds"])
    for uid in to_add:
        group["UserIds"].append(uid)
        if uid in _users and group_id not in _users[uid].setdefault("UserGroupIds", []):
            _users[uid]["UserGroupIds"].append(group_id)

    for uid in to_remove:
        group["UserIds"].remove(uid)
        if uid in _users:
            gids = _users[uid].get("UserGroupIds", [])
            if group_id in gids:
                gids.remove(group_id)

    if change_engine:
        group["Engine"] = engine
    _apply_user_groups_of([group_id])
    # AWS answers with the group still modifying and the change pending (real AWS, us-west-2);
    # MiniStack settles at once.
    pending = {"UserIdsToAdd": [u for u in group["UserIds"] if u not in before],
               "UserIdsToRemove": [u for u in before if u not in group["UserIds"]]}
    shown = {**group, "Status": "modifying", "UserIds": before, "PendingChanges": pending} if group["UserIds"] != before else group
    return _xml(200, "ModifyUserGroupResponse", f"<ModifyUserGroupResult>{_user_group_xml(shown)}</ModifyUserGroupResult>")


def _user_xml(u):
    group_ids_xml = "".join(f"<member>{xml_escape(str(gid))}</member>" for gid in u.get("UserGroupIds", []))
    auth = u.get("Authentication", {})
    return (
        f"<UserId>{xml_escape(str(u['UserId']))}</UserId>"
        f"<UserName>{xml_escape(str(u.get('UserName', '')))}</UserName>"
        f"<Engine>{xml_escape(str(u.get('Engine', 'redis')))}</Engine>"
        f"<Status>{xml_escape(str(u.get('Status', 'active')))}</Status>"
        f"<AccessString>{xml_escape(u.get('AccessString', ''), _XML_QUOTE)}</AccessString>"
        f"<UserGroupIds>{group_ids_xml}</UserGroupIds>"
        + (f"<MinimumEngineVersion>{xml_escape(str(_minimum_engine_version(u)))}</MinimumEngineVersion>"
           if _minimum_engine_version(u) else "")
        + f"<Authentication><Type>{xml_escape(str(auth.get('Type', 'no-password')))}</Type>"
        + (f"<PasswordCount>{xml_escape(str(auth['PasswordCount']))}</PasswordCount>" if "PasswordCount" in auth
           else "" if auth.get("Type") == "iam" or u.get("_builtin") else "<PasswordCount>0</PasswordCount>")
        + "</Authentication>"
        f"<ARN>{xml_escape(str(u.get('ARN', '')))}</ARN>"
    )


def _user_group_xml(g):
    user_ids_xml = "".join(f"<member>{xml_escape(str(uid))}</member>" for uid in g.get("UserIds", []))
    rg_xml = "".join(f"<member>{xml_escape(str(rg))}</member>" for rg in g.get("ReplicationGroups", []))
    pending_xml = "".join(f"<{k}>" + "".join(f"<member>{xml_escape(str(u))}</member>" for u in ids) + f"</{k}>"
                          for k, ids in (g.get("PendingChanges") or {}).items() if ids)
    return (
        f"<UserGroupId>{xml_escape(str(g['UserGroupId']))}</UserGroupId>"
        f"<Status>{xml_escape(str(g.get('Status', 'active')))}</Status>"
        f"<Engine>{xml_escape(str(g.get('Engine', 'redis')))}</Engine>"
        f"<UserIds>{user_ids_xml}</UserIds>"
        + (f"<PendingChanges>{pending_xml}</PendingChanges>" if pending_xml else "")
        + f"<ReplicationGroups>{rg_xml}</ReplicationGroups>"
        f"<ARN>{xml_escape(str(g.get('ARN', '')))}</ARN>"
    )


# ---- XML helpers ----

def _security_groups_xml(groups):
    xml = ""
    for g in groups or []:
        xml += (
            f"<member><SecurityGroupId>{xml_escape(str(g.get('SecurityGroupId', '')))}</SecurityGroupId>"
            f"<Status>{xml_escape(str(g.get('Status', 'active')))}</Status></member>"
        )
    return xml


def _log_delivery_configs_xml(configs):
    items = []
    for config in configs or []:
        destination = config.get("DestinationDetails", {})
        cloudwatch = destination.get("CloudWatchLogsDetails", {})
        log_group = cloudwatch.get("LogGroup", "")
        destination_xml = ""
        if log_group:
            destination_xml = (
                f"<DestinationDetails><CloudWatchLogsDetails>"
                f"<LogGroup>{xml_escape(str(log_group))}</LogGroup>"
                f"</CloudWatchLogsDetails></DestinationDetails>"
            )
        items.append(
            f"<LogDeliveryConfiguration>"
            f"{destination_xml}"
            f"<DestinationType>{xml_escape(str(config.get('DestinationType', 'cloudwatch-logs')))}</DestinationType>"
            f"<LogFormat>{xml_escape(str(config.get('LogFormat', 'text')))}</LogFormat>"
            f"<LogType>{xml_escape(str(config.get('LogType', '')))}</LogType>"
            f"<Status>{xml_escape(str(config.get('Status', 'active')))}</Status>"
            f"<Message>{xml_escape(str(config.get('Message', '')))}</Message>"
            f"</LogDeliveryConfiguration>"
        )
    return "".join(items)


def _cluster_xml_inner(c):
    """Render cluster fields — no wrapping element."""
    nodes_xml = ""
    # CacheNodeList.member.locationName = "CacheNode"
    az = c.get("PreferredAvailabilityZone", "")
    for node in c.get("CacheNodes", []):
        nep = node.get("Endpoint", {})
        # CacheNodeCreateTime is a TStamp (ISO8601); fall back to cluster create if absent.
        created = node.get("CacheNodeCreateTime") or c.get("CacheClusterCreateTime") or time.time()
        if isinstance(created, (int, float)):
            created_iso = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(created))
        else:
            created_iso = str(created)
        node_az = node.get("CustomerAvailabilityZone") or az
        pgs = node.get("ParameterGroupStatus", "in-sync")
        src = node.get("SourceCacheNodeId") or ""
        src_xml = f"<SourceCacheNodeId>{xml_escape(str(src))}</SourceCacheNodeId>" if src else ""
        nodes_xml += (
            f"<CacheNode>"
            f"<CacheNodeId>{xml_escape(str(node['CacheNodeId']))}</CacheNodeId>"
            f"<CacheNodeStatus>{xml_escape(str(node['CacheNodeStatus']))}</CacheNodeStatus>"
            f"<CacheNodeCreateTime>{xml_escape(str(created_iso))}</CacheNodeCreateTime>"
            f"<Endpoint><Address>{xml_escape(str(nep.get('Address', 'localhost')))}</Address>"
            f"<Port>{xml_escape(str(nep.get('Port', 6379)))}</Port></Endpoint>"
            f"<ParameterGroupStatus>{xml_escape(str(pgs))}</ParameterGroupStatus>"
            f"<CustomerAvailabilityZone>{xml_escape(str(node_az))}</CustomerAvailabilityZone>"
            f"{src_xml}"
            f"</CacheNode>"
        )
    parameter_group = c.get("CacheParameterGroup", {})
    security_groups_xml = _security_groups_xml(c.get("SecurityGroups", []))
    log_delivery_configs_xml = _log_delivery_configs_xml(c.get("LogDeliveryConfigurations", []))
    # CacheClusterCreateTime is a TStamp; the store keeps a float epoch, the
    # wire wants ISO8601 (same conversion as CacheNodeCreateTime below).
    cluster_created = c.get("CacheClusterCreateTime") or time.time()
    if isinstance(cluster_created, (int, float)):
        cluster_created_iso = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(cluster_created))
    else:
        cluster_created_iso = str(cluster_created)
    return (
        f"<CacheClusterId>{xml_escape(str(c['CacheClusterId']))}</CacheClusterId>"
        f"<CacheClusterStatus>{xml_escape(str(c['CacheClusterStatus']))}</CacheClusterStatus>"
        f"<CacheClusterCreateTime>{xml_escape(str(cluster_created_iso))}</CacheClusterCreateTime>"
        f"<Engine>{xml_escape(str(c['Engine']))}</Engine>"
        f"<EngineVersion>{xml_escape(str(c['EngineVersion']))}</EngineVersion>"
        f"<CacheNodeType>{xml_escape(str(c['CacheNodeType']))}</CacheNodeType>"
        f"<NumCacheNodes>{xml_escape(str(c['NumCacheNodes']))}</NumCacheNodes>"
        f"<ARN>{xml_escape(str(c.get('CacheClusterArn', '')))}</ARN>"
        f"<PreferredAvailabilityZone>{xml_escape(str(c.get('PreferredAvailabilityZone', '')))}</PreferredAvailabilityZone>"
        f"<PreferredMaintenanceWindow>{xml_escape(str(c.get('PreferredMaintenanceWindow', '')))}</PreferredMaintenanceWindow>"
        f"<CacheParameterGroup><CacheParameterGroupName>{xml_escape(str(parameter_group.get('CacheParameterGroupName', '')))}</CacheParameterGroupName>"
        f"<ParameterApplyStatus>{xml_escape(str(parameter_group.get('ParameterApplyStatus', 'in-sync')))}</ParameterApplyStatus></CacheParameterGroup>"
        f"<CacheSubnetGroupName>{xml_escape(str(c.get('CacheSubnetGroupName', '')))}</CacheSubnetGroupName>"
        f"<SecurityGroups>{security_groups_xml}</SecurityGroups>"
        f"<ReplicationGroupId>{xml_escape(str(c.get('ReplicationGroupId', '')))}</ReplicationGroupId>"
        f"<SnapshotRetentionLimit>{xml_escape(str(c.get('SnapshotRetentionLimit', 0)))}</SnapshotRetentionLimit>"
        f"<SnapshotWindow>{xml_escape(str(c.get('SnapshotWindow', '')))}</SnapshotWindow>"
        f"<LogDeliveryConfigurations>{log_delivery_configs_xml}</LogDeliveryConfigurations>"
        f"<AuthTokenEnabled>{xml_escape(str(str(c.get('AuthTokenEnabled', False)).lower()))}</AuthTokenEnabled>"
        f"<TransitEncryptionEnabled>{xml_escape(str(str(c.get('TransitEncryptionEnabled', False)).lower()))}</TransitEncryptionEnabled>"
        f"{_transit_mode_xml(c)}"
        f"<AtRestEncryptionEnabled>{xml_escape(str(str(c.get('AtRestEncryptionEnabled', False)).lower()))}</AtRestEncryptionEnabled>"
        f"<CacheNodes>{nodes_xml}</CacheNodes>"
        f"<AutoMinorVersionUpgrade>{str(c.get('AutoMinorVersionUpgrade', True)).lower()}</AutoMinorVersionUpgrade>"
        f"{_notification_xml(c)}{_optional_members_xml(c, ('NetworkType', 'IpDiscovery'))}"
    )


def _notification_xml(record):
    n = record.get("NotificationConfiguration")
    if not n:
        return ""
    return (f"<NotificationConfiguration><TopicArn>{xml_escape(str(n.get('TopicArn', '')))}</TopicArn>"
            f"<TopicStatus>{xml_escape(str(n.get('TopicStatus', 'active')))}</TopicStatus></NotificationConfiguration>")


def _optional_members_xml(record, members):
    return "".join(f"<{m}>{xml_escape(str(record[m]))}</{m}>" for m in members if record.get(m))


def _transit_mode_xml(record):
    mode = record.get("TransitEncryptionMode")
    return f"<TransitEncryptionMode>{xml_escape(str(mode))}</TransitEncryptionMode>" if mode else ""


def _cluster_xml(c):
    """For list contexts (DescribeCacheClusters), wrap each item in
    <CacheCluster> — that's the AWS-spec locationName for
    `CacheClusterList.member`. Strict SDKs (aws-sdk-go-v2 / Java v2 /
    Rust v2) parse a <member>-wrapped list as empty (issue #530)."""
    return f"<CacheCluster>{_cluster_xml_inner(c)}</CacheCluster>"


def _rg_xml(rg):
    node_groups_xml = ""
    # NodeGroupList.member.locationName = "NodeGroup",
    # NodeGroupMemberList.member.locationName = "NodeGroupMember".
    for ng in rg.get("NodeGroups", []):
        members_xml = ""
        for m in ng.get("NodeGroupMembers", []):
            rep = m.get("ReadEndpoint", {})
            members_xml += (
                f"<NodeGroupMember>"
                f"<CacheClusterId>{xml_escape(str(m.get('CacheClusterId', '')))}</CacheClusterId>"
                f"<CacheNodeId>{xml_escape(str(m.get('CacheNodeId', '0001')))}</CacheNodeId>"
                f"<CurrentRole>{xml_escape(str(m.get('CurrentRole', 'primary')))}</CurrentRole>"
                f"<PreferredAvailabilityZone>{xml_escape(str(m.get('PreferredAvailabilityZone', '')))}</PreferredAvailabilityZone>"
                f"<ReadEndpoint><Address>{xml_escape(str(rep.get('Address', 'localhost')))}</Address>"
                f"<Port>{xml_escape(str(rep.get('Port', 6379)))}</Port></ReadEndpoint>"
                f"</NodeGroupMember>"
            )
        pep = ng.get("PrimaryEndpoint", {})
        rdr = ng.get("ReaderEndpoint", {})
        node_groups_xml += (
            f"<NodeGroup>"
            f"<NodeGroupId>{xml_escape(str(ng['NodeGroupId']))}</NodeGroupId>"
            f"<Status>{xml_escape(str(ng['Status']))}</Status>"
            f"<PrimaryEndpoint><Address>{xml_escape(str(pep.get('Address', 'localhost')))}</Address>"
            f"<Port>{xml_escape(str(pep.get('Port', 6379)))}</Port></PrimaryEndpoint>"
            f"<ReaderEndpoint><Address>{xml_escape(str(rdr.get('Address', 'localhost')))}</Address>"
            f"<Port>{xml_escape(str(rdr.get('Port', 6379)))}</Port></ReaderEndpoint>"
            f"{_optional_members_xml(ng, ('Slots',))}"
            f"<NodeGroupMembers>{members_xml}</NodeGroupMembers>"
            f"</NodeGroup>"
        )

    config_ep_xml = ""
    cep = rg.get("ConfigurationEndpoint")
    if cep:
        config_ep_xml = (
            f"<ConfigurationEndpoint><Address>{xml_escape(str(cep['Address']))}</Address>"
            f"<Port>{xml_escape(str(cep['Port']))}</Port></ConfigurationEndpoint>"
        )

    member_clusters_xml = ""
    for cluster_id in rg.get("MemberClusters", []):
        member_clusters_xml += f"<ClusterId>{xml_escape(str(cluster_id))}</ClusterId>"
    user_group_ids_xml = ""
    for user_group_id in rg.get("UserGroupIds", []):
        user_group_ids_xml += f"<member>{xml_escape(str(user_group_id))}</member>"
    log_delivery_configs_xml = _log_delivery_configs_xml(rg.get("LogDeliveryConfigurations", []))
    pending_xml = "".join(f"<{k}>" + "".join(f"<member>{xml_escape(str(g))}</member>" for g in ids) + f"</{k}>"
                          for k, ids in (rg.get("PendingModifiedValues") or {}).get("UserGroups", {}).items())
    return (
        f"<ReplicationGroupId>{xml_escape(str(rg['ReplicationGroupId']))}</ReplicationGroupId>"
        f"<Description>{xml_escape(str(rg.get('Description', '')))}</Description>"
        f"<Status>{xml_escape(str(rg['Status']))}</Status>"
        f"<Engine>{xml_escape(str(rg.get('Engine', 'redis')))}</Engine>"
        f"<CacheNodeType>{xml_escape(str(rg.get('CacheNodeType', 'cache.t3.micro')))}</CacheNodeType>"
        f"<AutomaticFailover>{xml_escape(str(rg.get('AutomaticFailover', 'disabled')))}</AutomaticFailover>"
        f"<AutoMinorVersionUpgrade>{xml_escape(str(str(rg.get('AutoMinorVersionUpgrade', False)).lower()))}</AutoMinorVersionUpgrade>"
        f"<MultiAZ>{xml_escape(str(rg.get('MultiAZ', 'disabled')))}</MultiAZ>"
        f"<ClusterEnabled>{xml_escape(str(str(rg.get('ClusterEnabled', False)).lower()))}</ClusterEnabled>"
        f"<ClusterMode>{xml_escape(str(rg.get('ClusterMode', 'enabled' if rg.get('ClusterEnabled', False) else 'disabled')))}</ClusterMode>"
        f"<AuthTokenEnabled>{xml_escape(str(str(rg.get('AuthTokenEnabled', False)).lower()))}</AuthTokenEnabled>"
        f"<TransitEncryptionEnabled>{xml_escape(str(str(rg.get('TransitEncryptionEnabled', False)).lower()))}</TransitEncryptionEnabled>"
        f"{_transit_mode_xml(rg)}"
        f"<AtRestEncryptionEnabled>{xml_escape(str(str(rg.get('AtRestEncryptionEnabled', False)).lower()))}</AtRestEncryptionEnabled>"
        f"<SnapshotRetentionLimit>{xml_escape(str(rg.get('SnapshotRetentionLimit', 0)))}</SnapshotRetentionLimit>"
        f"<SnapshotWindow>{xml_escape(str(rg.get('SnapshotWindow', '')))}</SnapshotWindow>"
        f"{config_ep_xml}"
        f"<MemberClusters>{member_clusters_xml}</MemberClusters>"
        f"<NodeGroups>{node_groups_xml}</NodeGroups>"
        f"<LogDeliveryConfigurations>{log_delivery_configs_xml}</LogDeliveryConfigurations>"
        # AWS leaves UserGroupIds out once none is attached (real AWS, us-west-2).
        + (f"<UserGroupIds>{user_group_ids_xml}</UserGroupIds>" if user_group_ids_xml else "")
        + (f"<PendingModifiedValues><UserGroups>{pending_xml}</UserGroups></PendingModifiedValues>" if pending_xml else "")
        + f"<ARN>{xml_escape(str(rg['ARN']))}</ARN>"
        + _optional_members_xml(rg, ("KmsKeyId", "DataTiering", "NetworkType", "IpDiscovery", "Durability"))
    )


def _snapshot_xml(snap):
    nodes_xml = ""
    # NodeSnapshotList.member.locationName = "NodeSnapshot"
    for ns in snap.get("NodeSnapshots", []):
        nodes_xml += (
            f"<NodeSnapshot>"
            f"<CacheNodeId>{xml_escape(str(ns.get('CacheNodeId', '0001')))}</CacheNodeId>"
            f"<SnapshotCreateTime>{xml_escape(str(ns.get('SnapshotCreateTime', 0)))}</SnapshotCreateTime>"
            f"<CacheSize>{xml_escape(str(ns.get('CacheSize', '0 MB')))}</CacheSize>"
            f"</NodeSnapshot>"
        )
    return (
        f"<SnapshotName>{xml_escape(str(snap['SnapshotName']))}</SnapshotName>"
        f"<SnapshotStatus>{xml_escape(str(snap['SnapshotStatus']))}</SnapshotStatus>"
        f"<SnapshotSource>{xml_escape(str(snap.get('SnapshotSource', 'manual')))}</SnapshotSource>"
        f"<CacheClusterId>{xml_escape(str(snap.get('CacheClusterId', '')))}</CacheClusterId>"
        f"<ReplicationGroupId>{xml_escape(str(snap.get('ReplicationGroupId', '')))}</ReplicationGroupId>"
        f"<CacheNodeType>{xml_escape(str(snap.get('CacheNodeType', 'cache.t3.micro')))}</CacheNodeType>"
        f"<Engine>{xml_escape(str(snap.get('Engine', 'redis')))}</Engine>"
        f"<EngineVersion>{xml_escape(str(snap.get('EngineVersion', '7.0.12')))}</EngineVersion>"
        f"<NodeSnapshots>{nodes_xml}</NodeSnapshots>"
        f"<ARN>{xml_escape(str(snap.get('ARN', '')))}</ARN>"
    )


def _marker_page(p, items, default=None):
    """Return (page, marker_xml, error) for the Marker/MaxRecords contract."""
    marker = _p(p, "Marker")
    try:
        start = int(base64.urlsafe_b64decode(marker.encode()).decode()) if marker else 0
        limit = int(_p(p, "MaxRecords") or default or len(items) or 1)
    except (ValueError, binascii.Error, UnicodeError):
        return None, "", _error("InvalidParameterValue", "Invalid marker.", 400)
    if start < 0 or limit < 1:
        return None, "", _error("InvalidParameterValue", "Invalid marker.", 400)
    end = start + limit
    token = ""
    if end < len(items):
        token = f"<Marker>{base64.urlsafe_b64encode(str(end).encode()).decode()}</Marker>"
    return items[start:end], token, None


def _xml_cluster_response(root_tag, result_tag, cluster):
    return _xml(200, root_tag, f"<{result_tag}><CacheCluster>{_cluster_xml_inner(cluster)}</CacheCluster></{result_tag}>")


def _p(params, key, default=""):
    val = params.get(key, [default])
    return val[0] if isinstance(val, list) else val


def _xml(status, root_tag, inner):
    body = f"""<?xml version="1.0" encoding="UTF-8"?>
<{root_tag} xmlns="http://elasticache.amazonaws.com/doc/2015-02-02/">
    {inner}
    <ResponseMetadata><RequestId>{xml_escape(str(new_uuid()))}</RequestId></ResponseMetadata>
</{root_tag}>""".encode("utf-8")
    return status, {"Content-Type": "application/xml"}, body


def _error(code, message, status):
    # Query error envelope: <Type> in <Error>, no <?xml?> (AWS captures).
    fault_type = "Sender" if 400 <= status < 500 else "Receiver"
    body = f"""<ErrorResponse xmlns="http://elasticache.amazonaws.com/doc/2015-02-02/">
    <Error><Type>{xml_escape(str(fault_type))}</Type><Code>{xml_escape(str(code))}</Code><Message>{xml_escape(str(message))}</Message></Error>
    <RequestId>{xml_escape(str(new_uuid()))}</RequestId>
</ErrorResponse>""".encode("utf-8")
    return status, {"Content-Type": "application/xml"}, body


def reset():
    docker_client = _get_docker()
    if docker_client:
        for cluster in _clusters.all_values():
            cid = cluster.get("_docker_container_id")
            if cid:
                try:
                    c = docker_client.containers.get(cid)
                    c.stop(timeout=2)
                    c.remove(v=True)
                except Exception as e:
                    logger.warning("reset: failed to stop/remove container %s: %s", cid, e)
        for rg in _replication_groups.all_values():
            for cid in rg.get("_docker_container_ids") or []:
                try:
                    c = docker_client.containers.get(cid)
                    c.stop(timeout=2)
                    c.remove(v=True)
                except Exception as e:
                    logger.warning("reset: failed to stop/remove RG container %s: %s", cid, e)
        _teardown_containers(docker_client, [
            c["_docker_container_id"] for c in _serverless_caches.all_values()
            if c.get("_docker_container_id")])
    _clusters.clear()
    _replication_groups.clear()
    _subnet_groups.clear()
    _param_groups.clear()
    _param_group_params.clear()
    _snapshots.clear()
    _users.clear()
    _user_groups.clear()
    _serverless_caches.clear()
    _events.clear()
    _tags.clear()   # was missing from reset() — HIGH-severity gap from audit
    _pending_cluster_respawn.clear()
    _pending_rg_respawn.clear()
    _pending_serverless_respawn.clear()
    _port_counter[0] = BASE_PORT
    default_state()


def _live_container_ids():
    ids = set()
    for _key, rec in _clusters.all_items():
        cid = rec.get("_docker_container_id")
        if cid:
            ids.add(cid)
        for cid2 in rec.get("_docker_container_ids") or []:
            ids.add(cid2)
    for _key, rg in _replication_groups.all_items():
        for cid2 in rg.get("_docker_container_ids") or []:
            ids.add(cid2)
    for _key, cache in _serverless_caches.all_items():
        if cache.get("_docker_container_id"):
            ids.add(cache["_docker_container_id"])
    return ids


container_reaper.register_live_ids("elasticache", _live_container_ids)
