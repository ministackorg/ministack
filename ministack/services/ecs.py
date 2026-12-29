# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
ECS (Elastic Container Service) Emulator.
REST JSON API — X-Amz-Target header routing with path-based fallback.
Supports 62 operations:
  Clusters:     CreateCluster, DeleteCluster, DescribeClusters, ListClusters,
                UpdateCluster, UpdateClusterSettings, PutClusterCapacityProviders
  Task Defs:    RegisterTaskDefinition, DeregisterTaskDefinition, DescribeTaskDefinition,
                ListTaskDefinitions, ListTaskDefinitionFamilies, DeleteTaskDefinitions
  Services:     CreateService, DeleteService, DescribeServices, UpdateService,
                ListServices, ListServicesByNamespace
  Tasks:        RunTask, StopTask, DescribeTasks, ListTasks, ExecuteCommand,
                UpdateTaskProtection, GetTaskProtection
  Capacity:     CreateCapacityProvider, UpdateCapacityProvider, DeleteCapacityProvider,
                DescribeCapacityProviders
  Tags:         TagResource, UntagResource, ListTagsForResource
  Account:      ListAccountSettings, PutAccountSetting, PutAccountSettingDefault,
                DeleteAccountSetting
  Attributes:   PutAttributes, DeleteAttributes, ListAttributes
  Deployments:  DescribeServiceDeployments, ListServiceDeployments, DescribeServiceRevisions
  Agent:        SubmitTaskStateChange, SubmitContainerStateChange,
                SubmitAttachmentStateChanges, DiscoverPollEndpoint
  Gateways:     CreateGateway, DescribeGateway, UpdateGateway, DeleteGateway, ListGateways,
                DescribeGatewayResources, AssociateGatewayWithCluster,
                DisassociateGatewayFromCluster, ListGatewayClusterAssociations,
                ListGatewayRoutes, DescribeGatewayRoute
  Express:      CreateExpressGatewayService, DescribeExpressGatewayService,
                UpdateExpressGatewayService, DeleteExpressGatewayService

Container execution: if Docker socket is available, RunTask actually runs containers.
"""

import base64
import copy
import io
import ipaddress
import json
import logging
import math
import os
import re
import secrets
import tarfile
import threading
import time
import uuid
from collections import Counter

from ministack.core import container_reaper
from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import resource_lock, run_reentrant, spawn_background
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
from ministack.core.tls import use_ssl_enabled
from ministack.services import ecr, ecs_metadata, imds, secretsmanager

logger = logging.getLogger("ecs")

# Cap any single Docker daemon call. docker-py defaults to 60s, which turns a
# slow or wedged daemon into a minutes-long stall on a request path.
_DOCKER_TIMEOUT = float(os.environ.get("MINISTACK_DOCKER_TIMEOUT", "10"))


REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")
_GATEWAY_PORT = os.environ.get("GATEWAY_PORT", "4566")

_clusters = AccountRegionScopedDict()
_task_defs = AccountRegionScopedDict()
_task_def_latest = AccountRegionScopedDict()
_services = AccountRegionScopedDict()
_tasks = AccountRegionScopedDict()
# Account-scoped is deliberate: keys are region-embedding resource ARNs.
_tags = AccountScopedDict()
_account_settings = AccountRegionScopedDict()
_capacity_providers = AccountRegionScopedDict()
_attributes = AccountRegionScopedDict()


def _bump_task_version(task):
    """Count one observable change on the task.

    The Task reference calls ``version`` the counter a consumer compares against
    the version an event carries, to tell a stale copy of the record from the
    current one. A real task counts its whole lifecycle: a Fargate task polled
    through DescribeTasks reported 1 at PROVISIONING, 2 at PENDING, 3 at
    RUNNING, 4 when StopTask set desiredStatus, 5 at DEPROVISIONING, 6 at
    STOPPED. The emulator counts the states it has.
    """
    task["version"] = int(task.get("version") or 1) + 1

_docker = None

# ECS exited-container reaper. Every ministack=ecs container we start via
# RunTask lingers after its command exits (docker-py detach=True without
# auto_remove leaves Exited containers on the daemon). StopTask and reset
# clean what they know about, but short-lived commands (echo, wget probes)
# exit on their own and accumulate indefinitely. A background daemon thread
# sweeps them every ECS_REAP_INTERVAL_SECONDS (default 60).
_ECS_REAP_INTERVAL = int(os.environ.get("ECS_REAP_INTERVAL_SECONDS", "60"))
# Give the process a moment to finish binding before pulling images and starting
# containers for restored services.
_ECS_RESTORE_RECONCILE_DELAY = float(
    os.environ.get("ECS_RESTORE_RECONCILE_DELAY_SECONDS", "2"))
# A container that merely reaches RUNNING is not immediately a steady service
# deployment: it can exit during its process startup.  Keep a short window
# before completing a rollout so the lifecycle watcher can report that exit.
_ECS_DEPLOYMENT_STEADY_DELAY = 1.0
_ecs_reaper_started = False
_ecs_reaper_lock = threading.Lock()


# A task that is registered but not stopped, in task-lifecycle order. A task in
# any starting state already counts against a service's desired capacity, so
# reconciliation must not launch a second one while its images are still
# pulling.
_PRE_STOP_STATUSES = ("PROVISIONING", "PENDING", "ACTIVATING", "RUNNING")


def _live_container_ids():
    """Container ids still owned by a live task.

    Registered with ``core.container_reaper``, which reclaims ECS containers
    that no task references any more. This replaces a service-local reaper that
    removed every exited/dead/created ECS container regardless of ownership —
    correct in practice, but a second implementation of the same rule, and one
    that could race a task between `created` and `running`.
    """
    ids = set()
    for _key, task in _tasks.all_items():
        if task.get("lastStatus") == "STOPPED":
            continue
        for cid in [*(task.get("_docker_ids") or []), *(task.get("_net_holder_ids") or []),
                    task.get("_pause_id"), task.get("_credentials_container_id")]:
            if cid:
                ids.add(cid)
    return ids


container_reaper.register_live_ids("ecs", _live_container_ids)


def _reap_exited_containers():
    """Kept as a no-op shim: reclamation is owned by core.container_reaper."""
    return


def _ensure_ecs_reaper_thread():
    global _ecs_reaper_started
    with _ecs_reaper_lock:
        if _ecs_reaper_started:
            return
        def _loop():
            while True:
                time.sleep(_ECS_REAP_INTERVAL)
                try:
                    _reap_exited_containers()
                except Exception as exc:
                    logger.debug("ECS reaper iteration error: %s", exc)
        threading.Thread(target=_loop, daemon=True, name="ministack-ecs-reaper").start()
        _ecs_reaper_started = True


# ── Persistence ────────────────────────────────────────────

def get_state():
    state = {
        "clusters": copy.deepcopy(_clusters),
        "task_defs": copy.deepcopy(_task_defs),
        "task_def_latest": copy.deepcopy(_task_def_latest),
        "services": copy.deepcopy(_services),
        "tags": copy.deepcopy(_tags),
        "account_settings": copy.deepcopy(_account_settings),
        "capacity_providers": copy.deepcopy(_capacity_providers),
        "attributes": copy.deepcopy(_attributes),
        "gateway": _gateway_state(),
    }
    # Save tasks but strip Docker container IDs.
    # Iterate _data directly to capture ALL accounts and regions.
    tasks = AccountRegionScopedDict()
    for scoped_key, task in _tasks._data.items():
        t = copy.deepcopy(task)
        t.pop("_docker_ids", None)
        t.pop("_pause_id", None)
        t.pop("_metadata_tokens", None)
        t.pop("_credentials_id", None)
        t.pop("_credentials_container_id", None)
        t.pop("_net_holder_ids", None)
        # The container is gone with the process; its address must not outlive it.
        t.pop("_container_ip", None)
        tasks._data[scoped_key] = t
    state["tasks"] = tasks
    return state


def _restore_task_def_latest(latest_data):
    if isinstance(latest_data, AccountRegionScopedDict):
        _task_def_latest.update(latest_data)
        return

    task_defs = _task_defs.all_items()
    for (account_id, region, _key), task_def in task_defs:
        if not isinstance(task_def, dict):
            continue
        family = task_def.get("family")
        revision = task_def.get("revision")
        if not family or not isinstance(revision, int):
            continue
        current_revision = _task_def_latest.get_scoped(
            account_id, region, family
        )
        if current_revision is None or revision > current_revision:
            _task_def_latest.set_scoped(account_id, region, family, revision)

    if not latest_data:
        return

    if isinstance(latest_data, AccountScopedDict):
        latest_items = latest_data._data.items()
    else:
        latest_items = (
            ((get_account_id(), family), revision)
            for family, revision in latest_data.items()
        )

    for (account_id, family), revision in latest_items:
        exact_key = f"{family}:{revision}"
        exact_regions = {
            region
            for (candidate_account, region, key), _task_def in task_defs
            if candidate_account == account_id and key == exact_key
        }
        family_regions = {
            region
            for (candidate_account, region, _key), task_def in task_defs
            if candidate_account == account_id
            and isinstance(task_def, dict)
            and task_def.get("family") == family
        }
        matching_regions = exact_regions or family_regions
        region = next(iter(matching_regions)) if len(matching_regions) == 1 else get_region()
        current_revision = _task_def_latest.get_scoped(account_id, region, family)
        if current_revision is None or revision > current_revision:
            _task_def_latest.set_scoped(account_id, region, family, revision)


def load_persisted_state(data) -> None:
    _restore_state(data)
    if _services.has_any():
        _start_restored_service_reconciler()


def _restore_state(data):
    if not data:
        return
    _clusters.update(data.get("clusters", {}))
    _task_defs.update(data.get("task_defs", {}))
    _restore_task_def_latest(data.get("task_def_latest", {}))
    _services.update(data.get("services", {}))
    _tags.update(data.get("tags", {}))
    _account_settings.update(data.get("account_settings", {}))
    _capacity_providers.update(data.get("capacity_providers", {}))
    _attributes.update(data.get("attributes", {}))
    _gateway_load_state(data.get("gateway"))
    tasks_data = data.get("tasks", {})
    if isinstance(tasks_data, AccountRegionScopedDict):
        for scoped_key, task in tasks_data._data.items():
            restored_task = copy.deepcopy(task)
            restored_task["_docker_ids"] = []
            if restored_task.get("lastStatus") != "STOPPED":
                _bump_task_version(restored_task)
            restored_task["lastStatus"] = "STOPPED"
            _tasks._data[scoped_key] = restored_task
    elif isinstance(tasks_data, AccountScopedDict):
        for (account_id, arn), task in tasks_data._data.items():
            restored_task = copy.deepcopy(task)
            restored_task["_docker_ids"] = []
            if restored_task.get("lastStatus") != "STOPPED":
                _bump_task_version(restored_task)
            restored_task["lastStatus"] = "STOPPED"
            region = _tasks._region_for_legacy_value(arn, restored_task)
            _tasks.set_scoped(account_id, region, arn, restored_task)
    else:
        for arn, task in tasks_data.items():
            restored_task = copy.deepcopy(task)
            restored_task["_docker_ids"] = []
            if restored_task.get("lastStatus") != "STOPPED":
                _bump_task_version(restored_task)
            restored_task["lastStatus"] = "STOPPED"
            region = _tasks._region_for_legacy_value(arn, restored_task)
            _tasks.set_scoped(get_account_id(), region, arn, restored_task)


def _reconcile_restored_services():
    """Relaunch the tasks of every ACTIVE service after a restore.

    _restore_state marks each restored task STOPPED — its container went with the
    process that ran it. Without this the service still reports its persisted
    runningCount while nothing is running, and any load balancer in front of it
    keeps forwarding to addresses nothing is listening on. Real ECS relaunches:
    keeping desiredCount satisfied is the service scheduler's whole job.

    Failures are logged and skipped rather than raised, so one unreachable image
    cannot stop the remaining services from coming back.
    """
    # This runs on a daemon thread with no request scope, so plain .items()
    # would only see the default account and region — a service persisted under
    # any other tenant would never come back. Walk every stored service and pin
    # its own account and region around the relaunch.
    for (account_id, region, svc_key), svc in _services.all_items():
        if not isinstance(svc, dict) or svc.get("status") != "ACTIVE":
            continue
        cluster_name = svc_key.split("/", 1)[0]
        try:
            with request_scope(account_id, region):
                _reconcile_service_tasks(cluster_name, svc_key)
        except Exception as exc:
            logger.warning(
                "ECS: could not relaunch service %s after restore: %s",
                svc.get("serviceName", svc_key), exc)


def _start_restored_service_reconciler():
    """Reconcile restored services on a daemon thread.

    Pulling images and starting containers synchronously would block the
    central persistence loader behind the Docker daemon.
    """
    def _run():
        time.sleep(_ECS_RESTORE_RECONCILE_DELAY)
        try:
            _reconcile_restored_services()
        except Exception:
            logger.exception("ECS: restored-service reconcile failed")

    threading.Thread(
        target=_run, daemon=True, name="ministack-ecs-restore-reconcile"
    ).start()




def _get_docker():
    global _docker
    if _docker is None:
        try:
            import docker
            _docker = docker.from_env(timeout=_DOCKER_TIMEOUT)
        except Exception:
            pass
    return _docker


def _ts():
    return time.time()


def _iso():
    return now_iso()


def _arn(resource):
    return f"arn:aws:ecs:{get_region()}:{get_account_id()}:{resource}"


# ---------------------------------------------------------------------------
# Request routing
# ---------------------------------------------------------------------------

_ECS_TIMESTAMP_FIELDS = {
    "createdAt", "startedAt", "stoppedAt", "stoppingAt", "registeredAt",
    "deregisteredAt", "updatedAt", "lastModified", "runningAt",
    "connectivityAt", "pullStartedAt", "pullStoppedAt", "executionStoppedAt",
    "finishedAt",
}


def _ts_to_epoch(value):
    if not isinstance(value, str):
        return value
    try:
        from datetime import datetime
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
    except (ValueError, TypeError):
        return value


def _normalize_ecs_timestamps(payload, field_name=None):
    if isinstance(payload, dict):
        return {k: _normalize_ecs_timestamps(v, k) for k, v in payload.items()}
    if isinstance(payload, list):
        return [_normalize_ecs_timestamps(item, field_name) for item in payload]
    if field_name in _ECS_TIMESTAMP_FIELDS:
        return _ts_to_epoch(payload)
    return payload


def _finalize_ecs_response(response):
    status, headers_resp, body = response
    if not body:
        return response
    try:
        payload = json.loads(body)
    except (TypeError, ValueError):
        return response
    normalized = _normalize_ecs_timestamps(payload)
    if normalized == payload:
        return response
    return json_response(normalized, status)


async def handle_request(method, path, headers, body, query_params):
    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        data = {}

    if method == "GET":
        for k, v in query_params.items():
            if k not in data:
                data[k] = v[0] if isinstance(v, list) and len(v) == 1 else v

    target = headers.get("x-amz-target", "") or headers.get("X-Amz-Target", "")
    if target:
        action = target.split(".")[-1]
        # ECS mutations such as StopTask and service reconciliation still make
        # blocking Docker calls. RunTask registers first and hands its startup
        # work to a task worker, but this dispatcher must remain off the loop.
        #
        # run_reentrant, not the shared pool: every task container is handed
        # AWS_ENDPOINT_URL pointing back here (see _task_env), so a starting
        # container calls into MiniStack while this call is still in flight. A
        # bounded pool — or a per-service lock — would put that nested request
        # behind the call waiting on it.
        return _finalize_ecs_response(
            await run_reentrant(_dispatch_action, action, data,
                                thread_name="ministack-ecs-dispatch"))

    parts = [p for p in path.strip("/").split("/") if p]
    if not parts:
        return error_response_json("ClientException", "Missing path", 400)

    return _finalize_ecs_response(
        await run_reentrant(_dispatch_path, method, parts, data,
                            thread_name="ministack-ecs-dispatch"))


def _dispatch_action(action, data):
    handler = _ACTION_MAP.get(action)
    if not handler:
        return error_response_json("InvalidAction", f"Unknown ECS action: {action}", 400)
    return handler(data)


def _dispatch_path(method, parts, data):
    resource = parts[0]

    if resource == "clusters":
        if method == "GET" and len(parts) == 1:
            return _list_clusters(data)
        if method == "POST" and len(parts) == 2 and parts[1] == "delete":
            return _delete_cluster(data)
        if method == "POST" and len(parts) == 1:
            if "clusters" in data and isinstance(data["clusters"], list):
                return _describe_clusters(data)
            return _create_cluster(data)

    if resource == "taskdefinitions":
        if method == "POST" and len(parts) == 1:
            return _register_task_definition(data)
        if method == "GET" and len(parts) == 1:
            return _list_task_definitions(data)
        if method == "GET" and len(parts) == 2:
            return _describe_task_definition({"taskDefinition": parts[1]})
        if method == "DELETE" and len(parts) == 2:
            return _deregister_task_definition({"taskDefinition": parts[1]})

    if resource == "tasks":
        if method == "POST" and len(parts) == 1:
            if "taskDefinition" in data:
                return _run_task(data)
            if "tasks" in data:
                return _describe_tasks(data)
        if method == "GET" and len(parts) == 1:
            return _list_tasks(data)

    if resource == "services":
        if method == "GET" and len(parts) == 1:
            return _list_services(data)
        if method == "POST" and len(parts) == 1:
            if "services" in data and isinstance(data["services"], list):
                return _describe_services(data)
            if "serviceName" in data:
                return _create_service(data)
        if method == "PUT" and len(parts) == 2:
            data.setdefault("service", parts[1])
            return _update_service(data)
        if method == "DELETE" and len(parts) == 2:
            data.setdefault("service", parts[1])
            return _delete_service(data)

    if resource == "stoptask":
        return _stop_task(data)

    if resource == "tags":
        if method == "POST":
            return _tag_resource(data)
        if method == "DELETE":
            return _untag_resource(data)
        if method == "GET":
            return _list_tags_for_resource(data)

    return error_response_json("ClientException", f"Unknown ECS path: /{'/'.join(parts)}", 400)


# ---------------------------------------------------------------------------
# Clusters
# ---------------------------------------------------------------------------

def _create_cluster(data):
    name = data.get("clusterName", "default")
    if name in _clusters and _clusters[name]["status"] == "ACTIVE":
        return json_response({"cluster": _clusters[name]})
    return json_response({"cluster": _put_cluster(data)})


def _put_cluster(data):
    """Store a cluster built from CreateCluster fields, replacing one of the same name."""
    name = data.get("clusterName", "default")
    arn = _arn(f"cluster/{name}")
    cluster = {
        "clusterArn": arn,
        "clusterName": name,
        "status": "ACTIVE",
        "registeredContainerInstancesCount": 0,
        "runningTasksCount": 0,
        "pendingTasksCount": 0,
        "activeServicesCount": 0,
        "tags": data.get("tags", []),
        "settings": data.get("settings") or [
            {"name": "containerInsights", "value": "disabled"},
        ],
        "capacityProviders": data.get("capacityProviders", []),
        "defaultCapacityProviderStrategy": _service_strategy(data.get("defaultCapacityProviderStrategy")) or [],
        "statistics": [],
        "attachments": [],
        "attachmentsStatus": "",
    }
    if data.get("configuration"):
        cluster["configuration"] = data["configuration"]
    if "serviceConnectDefaults" in data:
        cluster["serviceConnectDefaults"] = data["serviceConnectDefaults"]
    _clusters[name] = cluster
    if cluster["tags"]:
        _tags[arn] = list(cluster["tags"])
    return cluster


def _delete_cluster(data):
    name = _resolve_cluster_name(data.get("cluster", "default"))
    cluster = _clusters.pop(name, None)
    if not cluster:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    cluster["status"] = "INACTIVE"
    _tags.pop(cluster["clusterArn"], None)
    return json_response({"cluster": cluster})


def _describe_clusters(data):
    names = data.get("clusters", ["default"])
    include = set(data.get("include", []))
    result = []
    failures = []
    for ref in names:
        n = _resolve_cluster_name(ref)
        if n in _clusters:
            _recount_cluster(n)
            result.append(_cluster_view(_clusters[n], include))
        else:
            arn = ref if ref.startswith("arn:") else _arn(f"cluster/{ref}")
            failures.append({"arn": arn, "reason": "MISSING"})
    return json_response({"clusters": result, "failures": failures})


def _cluster_view(cluster, include):
    """Cluster as DescribeClusters returns it for the given include values."""
    c = {k: v for k, v in cluster.items()
         if k not in ("attachments", "attachmentsStatus", "configuration")}
    c["settings"] = cluster["settings"] if "SETTINGS" in include else []
    c["statistics"] = _cluster_statistics(cluster) if "STATISTICS" in include else []
    c["tags"] = _tags.get(cluster["clusterArn"], []) if "TAGS" in include else []
    if "ATTACHMENTS" in include:
        c["attachments"] = cluster.get("attachments", [])
        if cluster.get("attachmentsStatus"):
            c["attachmentsStatus"] = cluster["attachmentsStatus"]
    if "CONFIGURATIONS" in include and "configuration" in cluster:
        c["configuration"] = cluster["configuration"]
    return c


_STATISTICS_LAUNCH_TYPES = (("EC2", "FARGATE"), ("EXTERNAL",), ("MANAGED_INSTANCES",))
_STATISTICS_LABELS = {"EC2": "EC2", "FARGATE": "Fargate", "EXTERNAL": "External",
                      "MANAGED_INSTANCES": "ManagedInstances"}


def _cluster_statistics(cluster):
    """Task and service counters by launch type, in the order AWS lists them."""
    name = cluster["clusterName"]
    counts = Counter((t["lastStatus"], t.get("launchType")) for t in _tasks.values()
                     if t.get("clusterArn") == cluster["clusterArn"])
    counts.update((s["status"], s.get("launchType")) for k, s in _services.items()
                  if k.startswith(f"{name}/"))
    stats = []
    for kind, states in (("Tasks", ("RUNNING", "PENDING")), ("Service", ("ACTIVE", "DRAINING"))):
        for group in _STATISTICS_LAUNCH_TYPES:
            for state in states:
                for launch_type in group:
                    stats.append({
                        "name": f"{state.lower()}{_STATISTICS_LABELS[launch_type]}{kind}Count",
                        "value": str(counts[(state, launch_type)]),
                    })
    return stats


def _list_clusters(data):
    arns = [c["clusterArn"] for c in _clusters.values() if c["status"] == "ACTIVE"]
    return json_response({"clusterArns": arns})


def _recount_cluster(cluster_name):
    """Recompute cluster-level counts from live tasks and services."""
    cluster = _clusters.get(cluster_name)
    if not cluster:
        return
    cluster_arn = cluster["clusterArn"]
    running = 0
    pending = 0
    for t in _tasks.values():
        if t.get("clusterArn") != cluster_arn:
            continue
        if t["lastStatus"] == "RUNNING":
            running += 1
        elif t["lastStatus"] == "PENDING":
            pending += 1
    cluster["runningTasksCount"] = running
    cluster["pendingTasksCount"] = pending
    active_svcs = sum(
        1 for k, s in _services.items()
        if k.startswith(f"{cluster_name}/") and s["status"] == "ACTIVE"
    )
    cluster["activeServicesCount"] = active_svcs


# ---------------------------------------------------------------------------
# Task Definitions
# ---------------------------------------------------------------------------

def _register_task_definition(data):
    family = data.get("family")
    if not family:
        return error_response_json("ClientException", "family is required", 400)

    container_defs = data.get("containerDefinitions", [])
    if not container_defs:
        return error_response_json("ClientException",
            "TaskDefinition must contain at least one container definition.", 400)
    for idx, cdef in enumerate(container_defs):
        if "name" not in cdef:
            return error_response_json("ClientException",
                f"Container definition {idx}: name is required.", 400)
        if "image" not in cdef:
            return error_response_json("ClientException",
                f"Container definition {idx} ({cdef['name']}): image is required.", 400)
        cdef.setdefault("cpu", 0)
        cdef.setdefault("essential", True)

    rev = _next_task_def_revision(family)
    td_key = f"{family}:{rev}"
    arn = _arn(f"task-definition/{td_key}")

    compat = data.get("requiresCompatibilities", ["EC2"])
    network_mode = data.get("networkMode", "awsvpc" if "FARGATE" in compat else "bridge")

    from ministack.core.iam_evaluator import validate_role_arn
    for _role_field in ("executionRoleArn", "taskRoleArn"):
        _rv = data.get(_role_field, "")
        if _rv:
            _role_err = validate_role_arn(_rv)
            if _role_err:
                return error_response_json("ClientException", _role_err, 400)

    td = {
        "taskDefinitionArn": arn,
        "family": family,
        "revision": rev,
        "status": "ACTIVE",
        "containerDefinitions": container_defs,
        "volumes": data.get("volumes", []),
        "placementConstraints": data.get("placementConstraints", []),
        "networkMode": network_mode,
        "executionRoleArn": data.get("executionRoleArn", ""),
        "taskRoleArn": data.get("taskRoleArn", ""),
        "pidMode": data.get("pidMode", ""),
        "ipcMode": data.get("ipcMode", ""),
        "proxyConfiguration": data.get("proxyConfiguration", None),
        "runtimePlatform": data.get("runtimePlatform", None),
        "ephemeralStorage": data.get("ephemeralStorage", None),
        "registeredAt": _iso(),
        "registeredBy": f"arn:aws:iam::{get_account_id()}:root",
        "compatibilities": compat + (["EC2"] if "FARGATE" in compat and "EC2" not in compat else []),
    }
    for field in ("requiresCompatibilities", "cpu", "memory", "inferenceAccelerators"):
        if field in data:
            td[field] = data[field]
    td["enableFaultInjection"] = data.get("enableFaultInjection", False)
    _task_defs[td_key] = td

    req_tags = data.get("tags", [])
    if req_tags:
        _tags[arn] = list(req_tags)
    return json_response({"taskDefinition": td, "tags": req_tags})


def _next_task_def_revision(family):
    """Reserve the family's next revision number; numbers are never reused."""
    rev = _task_def_latest.get(family, 0) + 1
    _task_def_latest[family] = rev
    return rev


def _deregister_task_definition(data):
    td_ref = data.get("taskDefinition", "")
    key = _resolve_td_key(td_ref)
    td = _task_defs.get(key)
    if not td:
        return error_response_json("ClientException",
            f"Unable to describe task definition: {td_ref}", 400)
    td["status"] = "INACTIVE"
    td["deregisteredAt"] = _iso()
    return json_response({"taskDefinition": td})


def _describe_task_definition(data):
    td_ref = data.get("taskDefinition", "") if isinstance(data, dict) else data
    key = _resolve_td_key(td_ref)
    td = _task_defs.get(key)
    if not td:
        return error_response_json("ClientException",
            f"Unable to describe task definition: {td_ref}", 400)
    resp = {"taskDefinition": td}
    resp["tags"] = _tags.get(td["taskDefinitionArn"], [])
    return json_response(resp)


def _list_task_definitions(data):
    family_prefix = data.get("familyPrefix", "")
    status_filter = data.get("status", "ACTIVE")
    sort = data.get("sort", "ASC")
    arns = [
        td["taskDefinitionArn"] for td in _task_defs.values()
        if (not family_prefix or td["family"].startswith(family_prefix))
        and td["status"] == status_filter
    ]
    if sort == "DESC":
        arns.reverse()
    max_results = data.get("maxResults", 100)
    next_token = data.get("nextToken")
    start = int(next_token) if next_token else 0
    page = arns[start:start + max_results]
    resp = {"taskDefinitionArns": page}
    if start + max_results < len(arns):
        resp["nextToken"] = str(start + max_results)
    return json_response(resp)


# ---------------------------------------------------------------------------
# Services
# ---------------------------------------------------------------------------

_DEPLOYMENT_CONFIG_FIELDS = ("serviceConnectConfiguration", "volumeConfigurations",
                             "vpcLatticeConfigurations")


def _make_deployment(task_definition, desired_count, status="PRIMARY"):
    dep_id = f"ecs-svc/{new_uuid().replace('-', '')[:20]}"
    now = _iso()
    return {
        "id": dep_id,
        "status": status,
        "taskDefinition": task_definition,
        "desiredCount": desired_count,
        "runningCount": 0,
        "pendingCount": 0,
        "failedTasks": 0,
        "launchType": "EC2",
        "createdAt": now,
        "updatedAt": now,
        "rolloutState": "COMPLETED" if status == "PRIMARY" else "IN_PROGRESS",
        "rolloutStateReason": "ECS deployment completed." if status == "PRIMARY" else "",
        # A zero-sized deployment cannot establish digests by scaling alone.
        "_image_resolution_disabled": desired_count == 0,
    }


def _requested_subnet(data):
    """The first subnet of a RunTask/CreateService awsvpcConfiguration, if any.

    Nothing else read the request's network configuration until now, so this
    cannot assume the shape the SDK would have sent: a body that names it as
    anything but the documented object has no subnet to report.
    """
    network = data.get("networkConfiguration")
    if not isinstance(network, dict):
        return None
    config = network.get("awsvpcConfiguration")
    if not isinstance(config, dict):
        return None
    subnets = config.get("subnets")
    if not isinstance(subnets, list) or not subnets:
        return None
    return subnets[0] if isinstance(subnets[0], str) else None


def _container_net(container, ecs_network):
    try:
        container.reload()
        nets = container.attrs["NetworkSettings"]["Networks"]
        return nets.get(ecs_network) or next(iter(nets.values()), {})
    except Exception:
        return {}


def _container_ip(container, ecs_network):
    return _container_net(container, ecs_network).get("IPAddress")


def _metadata_networks(net, ecs_network):
    """The v4 `Networks` entry every container of an awsvpc task reports."""
    ip = net.get("IPAddress")
    prefix = net.get("IPPrefixLen")
    cidr = ""
    gateway = net.get("Gateway") or ""
    try:
        if prefix:
            cidr = str(ipaddress.ip_network(f"{ip}/{prefix}", strict=False))
    except ValueError:
        pass
    domain = f"{get_region()}.compute.internal"
    entry = {
        "NetworkMode": "awsvpc",
        "IPv4Addresses": [ip],
        "AttachmentIndex": 0,
        "MACAddress": net.get("MacAddress") or "",
        "IPv4SubnetCIDRBlock": cidr,
        "DomainNameServers": ["127.0.0.11"],
        "DomainNameSearchList": [domain],
        "PrivateDNSName": f"ip-{ip.replace('.', '-')}.{domain}",
        "SubnetGatewayIpv4Address": f"{gateway}/{prefix}" if gateway and prefix else "",
    }
    return [entry]


def _record_task_ip(task, container, ecs_network):
    """Store the container's address on the task.

    The Task reference calls `attachments` "The Elastic Network Adapter that's
    associated with the task if the task uses the `awsvpc` network mode", so a
    bridge or host task has none: its ports are published on the container
    instance and that is where a consumer reads its address. Only an awsvpc task
    gets the attachment, and it carries the subnet the request placed it in
    alongside the address, two of the four members the Attachment reference
    names for an elastic network interface.

    The address is kept on the task in either mode, under an internal key, for
    the target-group sync. The first container to report one owns it: a
    two-container task on AWS reports one attachment and both containers name
    that one address, so the sync must not follow a sidecar around. Each
    container calls this from its own thread, so the guard and the write it
    protects share the task lock; the docker round trip stays outside it.
    """
    if task.get("_container_ip") or task.get("attachments"):
        return
    net = _container_net(container, ecs_network)
    ip = net.get("IPAddress")
    if not ip:
        return
    with resource_lock("ecs-task", task.get("taskArn", "")):
        if task.get("_container_ip") or task.get("attachments"):
            return
        task["_container_ip"] = ip
        if task.get("_network_mode") != "awsvpc":
            return
        details = [{"name": "privateIPv4Address", "value": ip}]
        subnet = task.get("_subnet")
        if subnet:
            details.insert(0, {"name": "subnetId", "value": subnet})
        attachment_id = new_uuid()
        task["attachments"] = [{
            "id": attachment_id,
            "type": "ElasticNetworkInterface",
            "status": "ATTACHED",
            "details": details,
        }]
        for c in task.get("containers") or []:
            c["networkInterfaces"] = [{"attachmentId": attachment_id, "privateIpv4Address": ip}]
    ecs_metadata.set_task_networks(task.get("taskArn", ""), _metadata_networks(net, ecs_network))


def _task_ip(task):
    for att in task.get("attachments") or []:
        for d in att.get("details") or []:
            if d.get("name") == "privateIPv4Address":
                return d.get("value")
    return task.get("_container_ip")


def _sync_service_targets(cluster_name, svc):
    """Register the service's running tasks in its target groups.

    An ECS service owns the membership of the target groups named in its
    loadBalancers block, so this replaces the registration wholesale rather than
    tracking individual add/remove events — that makes it correct for scale-up,
    scale-in, task replacement and service deletion alike.

    Tasks are selected by ``group``, the same predicate _reconcile_service_tasks
    uses for its own recount, so the registered targets cannot disagree with the
    runningCount reported alongside them.

    Collecting the addresses and publishing them is a read-modify-write on shared
    state, and handlers no longer run serialised on the event loop, so it is done
    under resource_lock. There is no Docker call or re-entrant dispatch inside the
    lock, per the rule in ministack.core.concurrency.
    """
    lbs = (svc.get("loadBalancers") or []) + (svc.get("_gateway_lbs") or [])
    if not lbs:
        return
    try:
        from ministack.services import alb
    except Exception:
        return

    svc_name = svc.get("serviceName")
    cluster_arn = svc.get("clusterArn")
    active = svc.get("status") == "ACTIVE"
    group = f"service:{svc_name}"

    for lb in lbs:
        tg_arn = lb.get("targetGroupArn")
        if not tg_arn:
            continue
        port = lb.get("containerPort", 80)
        with resource_lock("elbv2-targets", tg_arn):
            targets = []
            if active:
                for task in list(_tasks.values()):
                    if task.get("group") != group:
                        continue
                    if task.get("clusterArn") != cluster_arn:
                        continue
                    if task.get("lastStatus") != "RUNNING":
                        continue
                    ip = _task_ip(task)
                    if ip:
                        targets.append((ip, port))
            # Only this service's previous publication is withdrawn: a second
            # service sharing the group, or targets registered by hand, stay —
            # real ECS deregisters only its own tasks.
            ledger = svc.setdefault("_published_targets", {})
            published = alb.set_targets_for_group(
                tg_arn, targets, ledger.get(tg_arn, ())
            )
            ledger[tg_arn] = [ip for ip, _ in targets]
        if published:
            logger.debug("ECS: %s -> %d target(s) in %s", svc_name, len(targets), tg_arn)


def _refresh_service_state(cluster_name, group):
    if not group or not group.startswith("service:"):
        return
    svc_name = group.split(":", 1)[1]
    svc = _services.get(f"{cluster_name}/{svc_name}")
    if not svc:
        return
    cluster_arn = svc.get("clusterArn", "")
    running = 0
    pending = 0
    deployment_counts = {
        dep["id"]: {"running": 0, "pending": 0}
        for dep in svc.get("deployments", [])
    }
    for task in _tasks.values():
        if task.get("group") != group or task.get("clusterArn") != cluster_arn:
            continue
        if task.get("lastStatus") == "RUNNING":
            running += 1
            state = "running"
        elif task.get("lastStatus") == "PENDING":
            pending += 1
            state = "pending"
        else:
            continue
        deployment = _deployment_for_task(svc, task)
        deployment_id = deployment.get("id") if deployment else None
        if deployment_id in deployment_counts:
            deployment_counts[deployment_id][state] += 1
    svc["runningCount"] = running
    svc["pendingCount"] = pending
    for dep in svc.get("deployments", []):
        counts = deployment_counts.get(dep["id"], {})
        dep["runningCount"] = counts.get("running", 0)
        dep["pendingCount"] = counts.get("pending", 0)
    primary = _primary_deployment(svc)
    if primary and primary.get("rolloutState") == "COMPLETED":
        # A nested _stop_task refresh runs while a successful rollout is
        # draining its old tasks.  Collapse old deployments here as well as in
        # the completion path so the final response cannot retain a drained
        # ACTIVE deployment merely because that nested refresh won the race.
        _sync_service_deployments(svc)
        svc["deployments"] = [
            dep for dep in svc.get("deployments", [])
            if dep.get("status") == "PRIMARY"
            or dep.get("rolloutState") == "FAILED"
            or deployment_counts.get(dep.get("id"), {}).get("running", 0)
            or deployment_counts.get(dep.get("id"), {}).get("pending", 0)
        ]
    _sync_service_targets(cluster_name, svc)


def _primary_deployment(svc):
    return next(
        (dep for dep in svc.get("deployments", [])
         if dep.get("status") == "PRIMARY"),
        None,
    )


def _deployment_for_task(svc, task):
    deployment_id = task.get("_deployment_id")
    if deployment_id:
        return next(
            (dep for dep in svc.get("deployments", [])
             if dep.get("id") == deployment_id),
            None,
        )
    # Tasks persisted before deployment IDs were recorded still need to be
    # attributed when they stop after a restart.
    deployment = next(
        (dep for dep in svc.get("deployments", [])
         if dep.get("taskDefinition") == task.get("taskDefinitionArn")),
        None,
    )
    if deployment:
        task["_deployment_id"] = deployment["id"]
    return deployment


def _circuit_breaker_threshold(svc):
    """Return the ECS failure threshold for the service's current size."""
    breaker = (svc.get("deploymentConfiguration") or {}).get(
        "deploymentCircuitBreaker") or {}
    config = breaker.get("thresholdConfiguration") or {}
    threshold_type = config.get("type", "BOUNDED_PERCENT")
    value = config.get("value", 50)
    if threshold_type == "COUNT":
        return max(1, int(value))
    calculated = math.ceil(float(value) * int(svc.get("desiredCount", 0)) / 100)
    if threshold_type == "UNBOUNDED_PERCENT":
        return max(1, calculated)
    return min(200, max(3, calculated))


def _complete_service_deployment(cluster_name, svc_key, expected_deployment_id=None):
    """Complete a stable PRIMARY rollout, then drain its old deployment.

    A completed deployment is the rollback point.  Therefore old tasks stay
    alive while the new deployment is IN_PROGRESS; only a stable new deployment
    drains them.  This is also what makes a circuit-breaker rollback able to
    restore the previous revision rather than re-create deleted deployment data.
    """
    svc = _services.get(svc_key)
    if not svc or svc.get("status") != "ACTIVE":
        return

    svc_name = svc["serviceName"]
    with resource_lock("ecs-service", svc_key):
        primary = _primary_deployment(svc)
        if (not primary or primary.get("rolloutState") != "IN_PROGRESS"
                or (expected_deployment_id is not None
                    and primary.get("id") != expected_deployment_id)
                or primary.get("runningCount", 0) < svc.get("desiredCount", 0)):
            return
        # Tasks started during reconciliation are not yet past their startup window.
        stable_count = sum(
            1 for task in _tasks.values()
            if task.get("group") == f"service:{svc_name}"
            and task.get("clusterArn") == svc.get("clusterArn")
            and _deployment_for_task(svc, task) is primary
            and task.get("lastStatus") == "RUNNING"
            and task.get("_startup_stable", False)
        )
        if stable_count < svc.get("desiredCount", 0):
            return
        primary["rolloutState"] = "COMPLETED"
        primary["rolloutStateReason"] = "ECS deployment completed."
        primary["updatedAt"] = _iso()
        stale_task_arns = [
            arn for arn, task in _tasks.items()
            if task.get("group") == f"service:{svc['serviceName']}"
            and task.get("clusterArn") == svc.get("clusterArn")
            and task.get("_deployment_id") != primary.get("id")
            and task.get("lastStatus") in _PRE_STOP_STATUSES
        ]

    for task_arn in stale_task_arns:
        _stop_task({"task": task_arn, "cluster": cluster_name,
                    "reason": "Deployment completed"})

    with resource_lock("ecs-service", svc_key):
        # ECS no longer returns a deployment once it has no live tasks.  Keep
        # a FAILED deployment, however: callers need its failure diagnostics.
        svc = _services.get(svc_key)
        if svc:
            _sync_service_deployments(svc)
            svc["deployments"] = [
                dep for dep in svc.get("deployments", [])
                if dep.get("status") == "PRIMARY"
                or dep.get("rolloutState") == "FAILED"
                or any(task.get("_deployment_id") == dep.get("id")
                       and task.get("lastStatus") in _PRE_STOP_STATUSES
                       for task in _tasks.values())
            ]
    _refresh_service_state(cluster_name, f"service:{svc_name}")


def _record_service_task_healthy(svc_key, task):
    """Apply ``resetOnHealthyTask`` after a task survives startup.

    A Docker container can report RUNNING and then exit a few milliseconds
    later, so RUNNING by itself is not the circuit breaker's healthy signal in
    MiniStack.  The caller invokes this only after the same stability window
    used to complete a rollout.
    """
    with resource_lock("ecs-service", svc_key):
        svc = _services.get(svc_key)
        if not svc or not _task_is_active(task.get("taskArn"), task) or task.get("lastStatus") != "RUNNING":
            return
        deployment = _deployment_for_task(svc, task)
        task["_startup_stable"] = True
        primary = _primary_deployment(svc)
        breaker = (svc.get("deploymentConfiguration") or {}).get(
            "deploymentCircuitBreaker") or {}
        if (deployment is primary and deployment
                and deployment.get("rolloutState") == "IN_PROGRESS"
                and breaker.get("enable", False)
                and breaker.get("resetOnHealthyTask", True)):
            deployment["failedTasks"] = 0
            deployment["updatedAt"] = _iso()


def _schedule_service_deployment_completion(
        cluster_name, svc_key, account_id, region, healthy_task=None):
    """Check a Docker-backed service rollout after its startup grace window."""
    if not cluster_name or "/" not in svc_key:
        return
    group = f"service:{svc_key.split('/', 1)[1]}"
    with resource_lock("ecs-service", svc_key):
        svc = _services.get(svc_key)
        deployment = (
            _deployment_for_task(svc, healthy_task) if svc and healthy_task
            else _primary_deployment(svc) if svc else None
        )
        if not deployment:
            return
        deployment_id = deployment["id"]

    def _check():
        time.sleep(_ECS_DEPLOYMENT_STEADY_DELAY)
        with request_scope(account_id, region):
            if _services.get(svc_key, {}).get("status") == "ACTIVE":
                if (healthy_task and healthy_task.get("lastStatus") == "RUNNING"):
                    _record_service_task_healthy(svc_key, healthy_task)
                _refresh_service_state(cluster_name, group)
                # The first task's digests unblock the remaining tasks and capacity-limited rollouts.
                _reconcile_service_tasks(cluster_name, svc_key)
                # A predecessor's callback cannot certify a replacement deployment.
                _complete_service_deployment(
                    cluster_name, svc_key, expected_deployment_id=deployment_id)

    spawn_background(
        _check,
        thread_name=("ministack-ecs-deployment-"
                     f"{svc_key.rsplit('/', 1)[-1][:8]}"),
    )


def _record_service_task_failure(task, digest_resolution_failed=False):
    """Feed a natural task/startup failure into its deployment circuit breaker."""
    group = task.get("group", "")
    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if not cluster_name or not group.startswith("service:"):
        return
    svc_key = f"{cluster_name}/{group.split(':', 1)[1]}"
    should_reconcile = False
    schedule_completion = False

    with resource_lock("ecs-service", svc_key):
        # A registry lookup can outlive StopTask/reset.
        if digest_resolution_failed and not _task_is_active(task.get("taskArn"), task):
            return
        svc = _services.get(svc_key)
        if not svc or svc.get("status") != "ACTIVE":
            return
        deployment = _deployment_for_task(svc, task)
        primary = _primary_deployment(svc)
        breaker = (svc.get("deploymentConfiguration") or {}).get(
            "deploymentCircuitBreaker") or {}
        is_rolling = (svc.get("deploymentController") or {}).get("type", "ECS") == "ECS"

        # Only the deployment being evaluated is allowed to accumulate task
        # failures.  An old task stopped during a successful drain must never
        # poison the replacement deployment.
        if (deployment is not primary
                or not deployment
                or (deployment.get("rolloutState") != "IN_PROGRESS"
                    and not digest_resolution_failed)
                or not is_rolling
                or not breaker.get("enable", False)):
            should_reconcile = deployment is primary and bool(deployment)
        else:
            if not digest_resolution_failed:
                deployment["failedTasks"] = int(deployment.get("failedTasks", 0)) + 1
            deployment["updatedAt"] = _iso()
            if (not digest_resolution_failed
                    and deployment["failedTasks"] < _circuit_breaker_threshold(svc)):
                should_reconcile = True
            else:
                deployment["rolloutState"] = "FAILED"
                deployment["rolloutStateReason"] = (
                    "ECS deployment circuit breaker was triggered after "
                    "three unsuccessful image digest resolution attempts."
                ) if digest_resolution_failed else (
                    "ECS deployment circuit breaker was triggered after "
                    f"{deployment['failedTasks']} consecutive task failures."
                )
                deployment["desiredCount"] = 0
                deployment["updatedAt"] = _iso()
                svc["events"].insert(0, {
                    "id": new_uuid(),
                    "createdAt": _iso(),
                    "message": (
                        f"(service {svc['serviceName']}) deployment failed: "
                        "deployment circuit breaker was triggered."
                    ),
                })

                if breaker.get("rollback", False):
                    rollback = next(
                        (candidate for candidate in svc.get("deployments", [])
                         if candidate is not deployment
                         and candidate.get("rolloutState") == "COMPLETED"),
                        None,
                    )
                    if rollback:
                        deployment["status"] = "ACTIVE"
                        rollback["status"] = "PRIMARY"
                        rollback["desiredCount"] = svc.get("desiredCount", 0)
                        rollback["rolloutState"] = "IN_PROGRESS"
                        rollback["rolloutStateReason"] = (
                            "ECS deployment rollback in progress."
                        )
                        rollback["updatedAt"] = _iso()
                        svc["taskDefinition"] = rollback["taskDefinition"]
                        schedule_completion = True
                        svc["events"].insert(0, {
                            "id": new_uuid(),
                            "createdAt": _iso(),
                            "message": (
                                f"(service {svc['serviceName']}) rolled back to "
                                "the last completed deployment."
                            ),
                        })
                should_reconcile = True

    if should_reconcile:
        _reconcile_service_tasks(cluster_name, svc_key)
    if schedule_completion:
        _schedule_service_deployment_completion(
            cluster_name, svc_key, get_account_id(), get_region())


def _reconcile_service_tasks(cluster_name, svc_key):
    """Spawn or stop active tasks so desiredCount and task definition match."""
    svc = _services.get(svc_key)
    if not svc or svc["status"] != "ACTIVE":
        return

    svc_name = svc["serviceName"]
    desired = svc.get("desiredCount", 0)
    td_arn = svc.get("taskDefinition", "")
    cluster_arn = svc.get("clusterArn", "")
    launch_type = svc.get("launchType")
    strategy = svc.get("capacityProviderStrategy")
    network_cfg = svc.get("networkConfiguration", {})

    if desired == 0:
        # Empty rollout: no worker will complete it, so stop every deployment's tasks here.
        for task_arn, task in list(_tasks.items()):
            if (task.get("group") == f"service:{svc_name}"
                    and task.get("clusterArn") == cluster_arn
                    and task.get("lastStatus") in _PRE_STOP_STATUSES):
                _stop_task({"task": task_arn, "cluster": cluster_name,
                            "reason": "Service scaling down"})
        _refresh_service_state(cluster_name, f"service:{svc_name}")
        _recount_cluster(cluster_name)
        _complete_service_deployment(cluster_name, svc_key)
        return

    # Resolve the target task definition ARN for comparison
    td_key = _resolve_td_key(td_arn)
    td = _task_defs.get(td_key)
    target_td_arn = td["taskDefinitionArn"] if td else td_arn

    primary = _primary_deployment(svc)
    is_rolling = (svc.get("deploymentController") or {}).get("type", "ECS") == "ECS"
    # Partition by deployment too (a force reuses the definition); PENDING counts as capacity.
    current_tasks = []
    stale_tasks = []
    for arn, t in _tasks.items():
        if (t.get("group") == f"service:{svc_name}"
                and t.get("clusterArn") == cluster_arn
                and t.get("lastStatus") in _PRE_STOP_STATUSES):
            if (t.get("taskDefinitionArn") == target_td_arn
                    and (not is_rolling or not primary
                         or _deployment_for_task(svc, t) is primary)):
                current_tasks.append((arn, t))
            else:
                stale_tasks.append((arn, t))

    # Keep old tasks alive while a replacement deployment establishes itself.
    # They are drained by _complete_service_deployment after the replacement is
    # stable, or retained for _rollback_failed_deployment if it fails.
    drain_stale = not primary or primary.get("rolloutState") != "IN_PROGRESS"
    if drain_stale:
        for task_arn, _ in stale_tasks:
            _stop_task({"task": task_arn, "cluster": cluster_name,
                        "reason": "Task definition updated"})

    # Scale up: spawn tasks to reach desiredCount
    to_spawn = desired - len(current_tasks)
    if primary and primary.get("rolloutState") == "FAILED":
        # A failed deployment must not keep launching replacements.  With
        # rollback enabled _record_service_task_failure makes the old
        # deployment primary before reconciliation reaches this branch.
        to_spawn = 0
    if to_spawn > 0:
        if not td:
            svc["runningCount"] = desired
            if svc["deployments"]:
                svc["deployments"][0]["runningCount"] = desired
            return
        # Replacements fit under maximumPercent; stale tasks are stopped for
        # room only while minimumHealthyPercent stays RUNNING.
        deployment_config = svc.get("deploymentConfiguration") or {}
        maximum_percent = int(deployment_config.get("maximumPercent", 200))
        minimum_percent = int(deployment_config.get("minimumHealthyPercent", 100))
        max_running = max(1, desired * maximum_percent // 100)
        min_running = -(-desired * minimum_percent // 100)
        running = sum(1 for _, t in current_tasks + stale_tasks if t.get("lastStatus") == "RUNNING")
        capacity = max_running - len(current_tasks) - len(stale_tasks)
        if capacity < to_spawn:
            to_stop = min(to_spawn - max(0, capacity), max(0, running - min_running), len(stale_tasks))
            for task_arn, _ in stale_tasks[:to_stop]:
                _stop_task({
                    "task": task_arn,
                    "cluster": cluster_name,
                    "reason": "Deployment capacity limit",
                })
            to_spawn = max(0, capacity) + to_stop
        if to_spawn > 0:
            if (is_rolling and primary and _get_docker()
                    and _deployment_needs_first_task(primary, td, svc)):
                # Only the first task resolves tags; its worker releases the rest of the capacity.
                to_spawn = 0 if current_tasks else min(to_spawn, 1)
        if to_spawn > 0:
            _run_task({
                "cluster": cluster_name,
                "taskDefinition": td_arn,
                "count": to_spawn,
                "group": f"service:{svc_name}",
                "startedBy": svc_name,
                "launchType": launch_type,
                "capacityProviderStrategy": strategy,
                "platformVersion": svc.get("platformVersion", ""),
                "networkConfiguration": network_cfg,
                "enableExecuteCommand": svc.get("enableExecuteCommand", False),
                "_deploymentId": primary.get("id") if primary else None,
            })
    elif to_spawn < 0:
        # Scale down: stop newest tasks first
        excess = -to_spawn
        current_tasks.sort(key=lambda x: x[1].get("createdAt", ""), reverse=True)
        for task_arn, _ in current_tasks[:excess]:
            _stop_task({"task": task_arn, "cluster": cluster_name,
                         "reason": "Service scaling down"})

    _refresh_service_state(cluster_name, f"service:{svc_name}")
    _recount_cluster(cluster_name)

    # In the no-Docker fallback tasks are already RUNNING when registered, so
    # there is no lifecycle watcher to schedule the steady-state transition.
    if primary and primary.get("rolloutState") == "IN_PROGRESS" and not _get_docker():
        _complete_service_deployment(cluster_name, svc_key)


_BOTH_LAUNCH_CHOICES = ("Specifying both a launch type and capacity provider strategy is not supported. "
                        "Remove one and try again.")
_FARGATE_PROVIDERS = ("FARGATE", "FARGATE_SPOT")


def _service_strategy(strategy):
    """A capacityProviderStrategy as AWS returns it (service or cluster default): each item with its base, 0 when not given."""
    if not strategy:
        return None
    return [{**item, "base": item.get("base", 0)} for item in strategy]


def _launch_choice(data, cluster):
    """(launchType, capacityProviderStrategy, error): a strategy omits the launch type, and with
    neither the cluster's default strategy applies, else EC2."""
    strategy = data.get("capacityProviderStrategy") or None
    launch_type = data.get("launchType")
    if strategy and launch_type:
        return None, None, error_response_json("InvalidParameterException", _BOTH_LAUNCH_CHOICES, 400)
    if strategy or launch_type:
        return launch_type, _service_strategy(strategy), None
    default = (cluster or {}).get("defaultCapacityProviderStrategy") or None
    return (None, default, None) if default else ("EC2", None, None)


def _task_capacity(launch_type, strategy):
    """The launch type a task runs on and the capacity provider it was placed with."""
    if not strategy:
        return launch_type or "EC2", None
    provider = max(strategy, key=lambda item: (item.get("base", 0), item.get("weight", 0)))["capacityProvider"]
    return ("FARGATE" if provider in _FARGATE_PROVIDERS else "EC2"), provider


def _create_service(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    if cluster_name not in _clusters:
        _create_cluster({"clusterName": cluster_name})

    name = data.get("serviceName")
    if not name:
        return error_response_json("ClientException", "serviceName is required", 400)

    svc_key = f"{cluster_name}/{name}"
    if svc_key in _services and _services[svc_key]["status"] == "ACTIVE":
        # Per botocore ECS service model there is no ServiceAlreadyExistsException;
        # the documented surface for this case is ClientException with a message.
        return error_response_json("ClientException",
            "Creation of service was not idempotent.", 400)

    td_ref = data.get("taskDefinition", "")
    td_key = _resolve_td_key(td_ref)
    if td_ref.startswith("arn:") and td_key is None:
        return error_response_json("ClientException",
            f"Unable to find task definition: {td_ref}", 400)
    td_arn = _task_defs[td_key]["taskDefinitionArn"] if td_key in _task_defs else td_ref

    err = validate_connectors(_clusters[cluster_name]["clusterArn"], _task_defs.get(td_key),
                                          data.get("gatewayConnectors"))
    if err:
        return err

    desired = data.get("desiredCount", 1)
    arn = _arn(f"service/{cluster_name}/{name}")
    now = _iso()
    launch_type, strategy, err = _launch_choice(data, _clusters[cluster_name])
    if err:
        return err

    deployment = _make_deployment(td_arn, desired)
    deployment["launchType"] = launch_type
    deployment["capacityProviderStrategy"] = strategy
    for field in _DEPLOYMENT_CONFIG_FIELDS:
        if data.get(field) is not None:
            deployment[field] = data[field]

    svc = {
        "serviceArn": arn,
        "serviceName": name,
        "clusterArn": _clusters[cluster_name]["clusterArn"],
        "taskDefinition": td_arn,
        "desiredCount": desired,
        "runningCount": 0,
        "pendingCount": 0,
        "status": "ACTIVE",
        "launchType": launch_type,
        "capacityProviderStrategy": strategy,
        "platformVersion": data.get("platformVersion", ""),
        "platformFamily": data.get("platformFamily", ""),
        "networkConfiguration": data.get("networkConfiguration", {}),
        "loadBalancers": data.get("loadBalancers", []),
        "serviceRegistries": data.get("serviceRegistries", []),
        "placementConstraints": data.get("placementConstraints", []),
        "placementStrategy": data.get("placementStrategy", []),
        "availabilityZoneRebalancing": data.get("availabilityZoneRebalancing", "ENABLED"),
        "healthCheckGracePeriodSeconds": data.get("healthCheckGracePeriodSeconds", 0),
        "schedulingStrategy": data.get("schedulingStrategy", "REPLICA"),
        "deploymentController": data.get("deploymentController", {"type": "ECS"}),
        "deploymentConfiguration": data.get("deploymentConfiguration", {
            "maximumPercent": 200,
            "minimumHealthyPercent": 100,
            "deploymentCircuitBreaker": {"enable": False, "rollback": False},
        }),
        "deployments": [deployment],
        "events": [],
        "roleArn": data.get("role", ""),
        "createdAt": now,
        "createdBy": f"arn:aws:iam::{get_account_id()}:root",
        "enableECSManagedTags": data.get("enableECSManagedTags", False),
        "propagateTags": data.get("propagateTags", "NONE"),
        "enableExecuteCommand": data.get("enableExecuteCommand", False),
        "tags": data.get("tags", []),
    }
    for field in _DEPLOYMENT_CONFIG_FIELDS:
        if data.get(field) is not None:
            svc[f"_{field}"] = data[field]
    if data.get("gatewayConnectors"):
        svc["_gateway_connectors"] = data["gatewayConnectors"]
    _services[svc_key] = svc
    _sync_service_deployments(svc)
    if data.get("gatewayConnectors"):
        sync_service_routes(cluster_name, svc)

    if svc["tags"]:
        _tags[arn] = list(svc["tags"])

    _reconcile_service_tasks(cluster_name, svc_key)
    return json_response({"service": _sanitize(svc)})


def _delete_service(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    service_ref = data.get("service", "")
    svc_ref = _resolve_service_ref(service_ref)
    if svc_ref is None:
        return error_response_json("ServiceNotFoundException",
            "Service not found.", 400)
    svc_name, svc_cluster_name = svc_ref
    if svc_cluster_name is not None and svc_cluster_name != cluster_name:
        return error_response_json("ServiceNotFoundException",
            "Service not found.", 400)
    svc_key = f"{cluster_name}/{svc_name}"
    svc = _services.get(svc_key)
    if not svc:
        return error_response_json("ServiceNotFoundException",
            "Service not found.", 400)

    force = data.get("force", False)
    if not force and svc.get("desiredCount", 0) > 0:
        return error_response_json("InvalidParameterException",
            "The service cannot be stopped while it is scaled above 0.", 400)

    svc["status"] = "DRAINING"
    svc["desiredCount"] = 0

    # Stop all tasks belonging to this service
    cluster_arn = svc.get("clusterArn", "")
    for task_arn in [
        a for a, t in _tasks.items()
        if t.get("group") == f"service:{svc_name}"
        and t.get("clusterArn") == cluster_arn
        and t.get("lastStatus") in _PRE_STOP_STATUSES
    ]:
        _stop_task({"task": task_arn, "cluster": cluster_name, "reason": "Service deleted"})

    svc["runningCount"] = 0
    # AWS DeleteService docs: "After all tasks have transitioned to either
    # STOPPING or STOPPED status, the service status moves from DRAINING to
    # INACTIVE. Services in the DRAINING or INACTIVE status can still be viewed
    # with the DescribeServices API operation." Tasks are stopped synchronously
    # above, so we land in INACTIVE directly. AWS may eventually purge INACTIVE
    # records (no fixed window) — ministack keeps them for the process lifetime.
    # Re-creating with the same name is allowed because _create_service only
    # conflicts on status=ACTIVE.
    svc["status"] = "INACTIVE"
    if svc.get("_gateway_connectors"):
        sync_service_routes(cluster_name, svc)

    # A deleted service leaves nothing registered behind it.
    _sync_service_targets(cluster_name, svc)

    _recount_cluster(cluster_name)
    return json_response({"service": _sanitize(svc)})


def _describe_services(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None or cluster_name not in _clusters:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    refs = data.get("services", [])
    include = set(data.get("include", []))
    result = []
    failures = []
    for ref in refs:
        svc_ref = _resolve_service_ref(ref)
        if svc_ref is None:
            failures.append({"arn": ref, "reason": "MISSING"})
            continue
        svc_name, svc_cluster_name = svc_ref
        if svc_cluster_name is not None and svc_cluster_name != cluster_name:
            failures.append({"arn": ref, "reason": "MISSING"})
            continue
        svc_key = f"{cluster_name}/{svc_name}"
        if svc_key in _services:
            s = dict(_services[svc_key])
            if "TAGS" in include:
                s["tags"] = _tags.get(s["serviceArn"], [])
            result.append(_sanitize(s))
        else:
            arn = ref if ref.startswith("arn:") else \
                _arn(f"service/{cluster_name}/{ref}")
            failures.append({"arn": arn, "reason": "MISSING"})
    return json_response({"services": result, "failures": failures})


def _update_service(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    service_ref = data.get("service", "")
    svc_ref = _resolve_service_ref(service_ref)
    if svc_ref is None:
        return error_response_json("ServiceNotFoundException", "Service not found.", 400)
    svc_name, svc_cluster_name = svc_ref
    if svc_cluster_name is not None and svc_cluster_name != cluster_name:
        return error_response_json("ServiceNotFoundException", "Service not found.", 400)
    svc_key = f"{cluster_name}/{svc_name}"
    svc = _services.get(svc_key)
    if not svc:
        return error_response_json("ServiceNotFoundException", "Service not found.", 400)

    changed = False
    new_td = data.get("taskDefinition")
    new_desired = data.get("desiredCount")
    td_arn = svc["taskDefinition"]

    if new_td is not None:
        td_key = _resolve_td_key(new_td)
        if new_td.startswith("arn:") and td_key is None:
            return error_response_json("ClientException",
                f"Unable to find task definition: {new_td}", 400)
        td_arn = _task_defs[td_key]["taskDefinitionArn"] if td_key in _task_defs else new_td

    if data.get("gatewayConnectors"):
        err = validate_connectors(
            svc["clusterArn"], _task_defs.get(_resolve_td_key(td_arn) or ""), data["gatewayConnectors"])
        if err:
            return err

    is_rolling = (svc.get("deploymentController") or {}).get("type", "ECS") == "ECS"
    config_changed = False
    for field in _DEPLOYMENT_CONFIG_FIELDS:
        if data.get(field) is not None and data[field] != svc.get(f"_{field}"):
            svc[f"_{field}"] = data[field]
            config_changed = True
    if (td_arn != svc["taskDefinition"]
            or (is_rolling and (config_changed or data.get("forceNewDeployment", False)))):
        # Bind legacy tasks to their deployment before a same-definition one is added.
        for task in _tasks.values():
            if (task.get("group") == f"service:{svc_name}"
                    and task.get("clusterArn") == svc.get("clusterArn")):
                _deployment_for_task(svc, task)
        for dep in svc["deployments"]:
            if dep["status"] == "PRIMARY":
                dep["status"] = "ACTIVE"
        new_dep = _make_deployment(
            td_arn, new_desired if new_desired is not None else svc["desiredCount"])
        new_dep["launchType"] = svc.get("launchType")
        new_dep["capacityProviderStrategy"] = svc.get("capacityProviderStrategy")
        for field in _DEPLOYMENT_CONFIG_FIELDS:
            if svc.get(f"_{field}") is not None:
                new_dep[field] = svc[f"_{field}"]
        # A replacement remains IN_PROGRESS until its own tasks stabilize.
        new_dep["rolloutState"] = "IN_PROGRESS"
        new_dep["rolloutStateReason"] = ""
        svc["deployments"].insert(0, new_dep)
        _sync_service_deployments(svc)
        svc["taskDefinition"] = td_arn
        changed = True

    if new_desired is not None:
        svc["desiredCount"] = new_desired
        if svc["deployments"]:
            svc["deployments"][0]["desiredCount"] = new_desired
            svc["deployments"][0]["updatedAt"] = _iso()
        changed = True

    if "networkConfiguration" in data:
        svc["networkConfiguration"] = data["networkConfiguration"]
    if "healthCheckGracePeriodSeconds" in data:
        svc["healthCheckGracePeriodSeconds"] = data["healthCheckGracePeriodSeconds"]
    if "enableExecuteCommand" in data:
        svc["enableExecuteCommand"] = data["enableExecuteCommand"]
    if "deploymentConfiguration" in data:
        svc["deploymentConfiguration"] = data["deploymentConfiguration"]
    if "platformVersion" in data:
        svc["platformVersion"] = data["platformVersion"]
    for field in ("loadBalancers", "placementConstraints", "placementStrategy",
                  "availabilityZoneRebalancing", "enableECSManagedTags", "propagateTags",
                  "serviceRegistries", "deploymentController"):
        if field in data:
            svc[field] = data[field]
    if "capacityProviderStrategy" in data:
        # An empty strategy moves the service back to a launch type.
        strategy = _service_strategy(data["capacityProviderStrategy"])
        svc["capacityProviderStrategy"] = strategy
        svc["launchType"] = None if strategy else (svc.get("launchType") or "EC2")

    if changed:
        svc["events"].insert(0, {
            "id": new_uuid(),
            "createdAt": _iso(),
            "message": f"(service {svc['serviceName']}) has begun draining connections on 1 tasks.",
        })

    if "gatewayConnectors" in data:
        svc["_gateway_connectors"] = data["gatewayConnectors"] or []
        sync_service_routes(cluster_name, svc)

    _reconcile_service_tasks(cluster_name, svc_key)
    return json_response({"service": _sanitize(svc)})


def _list_services(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    launch_type = data.get("launchType")
    scheduling = data.get("schedulingStrategy")
    arns = []
    for k, s in _services.items():
        if not k.startswith(f"{cluster_name}/"):
            continue
        if s["status"] != "ACTIVE":
            continue
        if launch_type and s.get("launchType") != launch_type:
            continue
        if scheduling and s.get("schedulingStrategy") != scheduling:
            continue
        arns.append(s["serviceArn"])
    return json_response({"serviceArns": arns})


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

def _build_task_containers(td, container_overrides):
    """Build the containers list for a task from its task definition."""
    containers = []
    if not td:
        return containers
    for cdef in td.get("containerDefinitions", []):
        env_override = {}
        for ov in container_overrides:
            if ov.get("name") == cdef["name"]:
                for e in ov.get("environment", []):
                    env_override[e["name"]] = e["value"]

        env = {e["name"]: e["value"] for e in cdef.get("environment", [])}
        env.update(env_override)

        containers.append({
            "containerArn": _arn(f"container/{new_uuid()}"),
            "taskArn": "",
            "name": cdef["name"],
            "image": cdef.get("image", ""),
            "lastStatus": "RUNNING",
            "exitCode": None,
            "networkBindings": [],
            "networkInterfaces": [],
            "cpu": str(cdef.get("cpu", 0)),
            "memory": str(cdef.get("memory") or cdef.get("memoryReservation", 0)),
            "runtimeId": new_uuid()[:12],
            "healthStatus": "UNKNOWN",
        })
    return containers


def _metadata_task_limits(td):
    limits = {}
    try:
        if td.get("cpu"):
            cpu = int(td["cpu"]) / 1024
            limits["CPU"] = int(cpu) if cpu.is_integer() else cpu
        if td.get("memory"):
            limits["Memory"] = int(td["memory"])
    except (TypeError, ValueError):
        return {}
    return limits


def _metadata_container_limits(cdef):
    # Docker's minimum CPU shares is 2, which AWS reports for a container with cpu 0.
    limits = {"CPU": max(int(cdef.get("cpu") or 0), 2)}
    if cdef.get("memory"):
        limits["Memory"] = int(cdef["memory"])
    return limits


def _register_metadata(task_arn, cluster_arn, td, cdef, launch_type, env,
                       host_mode, ministack_net_ip, credentials_id=None, relative=False):
    """Inject ECS_CONTAINER_METADATA_URI_V4 into env and register the
    container with the metadata server. Returns the token so the caller can
    record it on the task and update DockerId once the container starts.

    `ministack_net_ip` is Ministack's IP on the shared user-defined network
    (when discoverable). Using it directly is the only reliable address on
    Linux Docker; `host.docker.internal` is a Docker-Desktop-only fallback.
    """
    token = secrets.token_urlsafe(32)
    if host_mode:
        host = "127.0.0.1"
    elif ministack_net_ip:
        host = ministack_net_ip
    else:
        host = "host.docker.internal"
    port = os.environ.get("GATEWAY_PORT") or os.environ.get("EDGE_PORT") or "4566"
    env["ECS_CONTAINER_METADATA_URI_V4"] = f"http://{host}:{port}/v4/{token}"
    if credentials_id and relative:
        # As on AWS: SDKs read it from 169.254.170.2, which the task's holder forwards to us.
        env["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"] = f"/v2/credentials/{credentials_id}"
    elif credentials_id:
        env["AWS_CONTAINER_CREDENTIALS_FULL_URI"] = f"http://{host}:{port}/v2/credentials/{credentials_id}"
        env["AWS_CONTAINER_AUTHORIZATION_TOKEN"] = secrets.token_urlsafe(32)
    env["AWS_ENDPOINT_URL"] = f"http://{host}:{port}"
    # Seeded from the record, not a literal: the task is not RUNNING yet here.
    # Later transitions are pushed by _mark_task_activating/_running/_stopped.
    desired, known, per_container = (
        _task_status_snapshot(task_arn) or ("RUNNING", "PENDING", {})
    )
    container_known = per_container.get(cdef["name"]) or known
    ecs_metadata.register_container(
        token,
        task_arn,
        task_payload={
            "Cluster": cluster_arn,
            "TaskARN": task_arn,
            "Family": td.get("family", ""),
            "Revision": str(td.get("revision", 1)),
            "DesiredStatus": desired,
            "KnownStatus": known,
            "AvailabilityZone": f"{get_region()}a",
            "LaunchType": launch_type,
            **({"Limits": task_limits} if (task_limits := _metadata_task_limits(td)) else {}),
        },
        container_payload={
            "DockerId": "",
            "Name": cdef["name"],
            "Image": cdef["image"],
            "Labels": {
                "com.amazonaws.ecs.task-arn": task_arn,
                "com.amazonaws.ecs.container-name": cdef["name"],
                "com.amazonaws.ecs.task-definition-family": td.get("family", ""),
                "com.amazonaws.ecs.task-definition-version": str(td.get("revision", 1)),
                "com.amazonaws.ecs.cluster": cluster_arn,
            },
            "DesiredStatus": desired,
            "KnownStatus": container_known,
            "Limits": _metadata_container_limits(cdef),
            "Type": "NORMAL",
        },
    )
    return token


def _docker_binds_from_taskdef(td, cdef):
    """Translate task-def `volumes` + container `mountPoints` into Docker
    bind strings. Returns a list (not a dict) so two ECS volume entries
    sharing the same host SourcePath don't collide on dict-key dedup.
    """
    vol_src = {}
    for v in td.get("volumes", []):
        name = v.get("Name") or v.get("name")
        if not name:
            continue
        host = v.get("Host") or v.get("host") or {}
        vol_src[name] = host.get("SourcePath") or host.get("sourcePath")
    binds = []
    for mp in cdef.get("mountPoints", []):
        src = vol_src.get(mp.get("sourceVolume"))
        cp = mp.get("containerPath")
        if src and cp:
            mode = "ro" if mp.get("readOnly", False) else "rw"
            binds.append(f"{src}:{cp}:{mode}")
    return binds


def _container_override_for(container_overrides, container_name):
    for override in container_overrides:
        if override.get("name") == container_name:
            return override
    return {}


def _task_container_labels(td, task_arn, cluster_arn, container_name):
    return {
        **container_reaper.own_labels("ecs"),
        "com.amazonaws.ecs.cluster": cluster_arn,
        "com.amazonaws.ecs.container-name": container_name,
        "com.amazonaws.ecs.task-arn": task_arn,
        "com.amazonaws.ecs.task-definition-family": td.get("family", ""),
        "com.amazonaws.ecs.task-definition-version": str(td.get("revision", 1)),
    }


def _build_run_kwargs(cdef, td, env, port_bindings, ecs_network,
                      host_mode, task_id, task_arn, ministack_net_ip,
                      cluster_arn):
    """Build kwargs for docker_client.containers.run from a container
    definition + task definition (privileged, cap_add, pid_mode, networking,
    bind mounts).
    """
    lp = cdef.get("linuxParameters") or cdef.get("LinuxParameters") or {}
    caps = lp.get("Capabilities") or lp.get("capabilities") or {}
    cap_add = caps.get("Add") or caps.get("add") or []
    binds = _docker_binds_from_taskdef(td, cdef)

    # A task definition's runtimePlatform says which architecture its image is
    # built for, and AWS launches it on that. Docker otherwise picks the host's,
    # so an ARM64 task definition on an x86_64 host produced a container that
    # could not execute its own entrypoint — and the task still reported as
    # started, because creating the container is what succeeds.
    rp = td.get("runtimePlatform") or {}
    cpu_arch = (rp.get("cpuArchitecture") or rp.get("CpuArchitecture") or "").upper()
    docker_platform = (
        "linux/arm64" if cpu_arch == "ARM64"
        else "linux/amd64" if cpu_arch == "X86_64"
        else None
    )

    kwargs = dict(
        detach=True,
        environment=env,
        ports={k: container_reaper.published_port(v) for k, v in port_bindings.items()} or None,
        name=f"ministack-ecs-{task_id[:8]}-{cdef['name']}",
        labels=_task_container_labels(td, task_arn, cluster_arn, cdef["name"]),
        command=cdef.get("command"),
        privileged=bool(cdef.get("privileged") or cdef.get("Privileged")),
    )
    if cdef.get("entryPoint"):
        kwargs["entrypoint"] = cdef["entryPoint"]
    if cdef.get("user"):
        kwargs["user"] = cdef["user"]
    if binds:
        kwargs["volumes"] = binds
    if cap_add:
        kwargs["cap_add"] = cap_add
    if cdef.get("readonlyRootFilesystem"):
        kwargs["read_only"] = True
    if cdef.get("memory"):
        kwargs["mem_limit"] = f"{int(cdef['memory'])}m"
    if (cdef.get("healthCheck") or {}).get("command"):
        kwargs["healthcheck"] = _docker_healthcheck(cdef["healthCheck"])
    if td.get("pidMode") == "host":
        kwargs["pid_mode"] = "host"
    if host_mode:
        kwargs["network_mode"] = "host"
    else:
        kwargs["network"] = ecs_network
        if not ministack_net_ip:
            # Docker-Desktop fallback: when we couldn't discover Ministack's
            # IP on the shared network, route via host.docker.internal.
            kwargs["extra_hosts"] = {"host.docker.internal": "host-gateway"}

    # Only when the task definition asked for one. An absent runtimePlatform
    # means no preference was expressed, and the host default is then correct.
    if docker_platform:
        kwargs["platform"] = docker_platform

    return kwargs


def _docker_healthcheck(check):
    """An ECS healthCheck as Docker's, with ECS's defaults (API_HealthCheck)."""
    seconds = 1_000_000_000
    return {"test": list(check["command"]), "interval": int(check.get("interval") or 30) * seconds,
            "timeout": int(check.get("timeout") or 5) * seconds, "retries": int(check.get("retries") or 3),
            "start_period": int(check.get("startPeriod") or 0) * seconds}


_DOCKER_HEALTH = {"healthy": "HEALTHY", "unhealthy": "UNHEALTHY"}


def _task_health(statuses, essentials):
    """UNHEALTHY if an essential container is, else UNKNOWN if one is, else HEALTHY (API_HealthCheck)."""
    essential = [s for i, s in enumerate(statuses) if i >= len(essentials) or essentials[i]]
    if "UNHEALTHY" in essential:
        return "UNHEALTHY"
    return "UNKNOWN" if not essential or "UNKNOWN" in essential else "HEALTHY"


_PAUSE_IMAGE = "registry.k8s.io/pause:3.10"
# A task with a role reads credentials from 169.254.170.2:80, outside its own network stack as on AWS: the
# holder routes that address to a per-task container that owns it and forwards to us, so the task's ports stay free.
_CREDS_IMAGE = "busybox:1.37"
_CREDS_SCRIPT = "ip addr add 169.254.170.2/32 dev lo && exec nc -lk -s 169.254.170.2 -p 80 -e nc {host} {port}"
_ROUTE_SCRIPT = "ip route add 169.254.170.2/32 via {ip} && exec sleep 2147483647"


def _ensure_image(docker_client, image):
    from docker.errors import ImageNotFound
    try:
        docker_client.images.get(image)
    except ImageNotFound:
        try:
            docker_client.images.pull(image)
        except Exception as exc:
            raise _ImagePullError(f"{image}: {exc}") from exc


def _start_task_credentials(task, td, docker_client, ecs_network, ministack_net_ip, task_id, cluster_arn):
    """Start the container that owns 169.254.170.2 for this task; returns its address on the task network."""
    task_arn = task["taskArn"]
    _ensure_image(docker_client, _CREDS_IMAGE)
    port = os.environ.get("GATEWAY_PORT") or os.environ.get("EDGE_PORT") or "4566"
    if use_ssl_enabled():
        # The task asks over plain http, which a USE_SSL gateway does not answer.
        from ministack.services.lambda_svc import runtime_api_bind_host
        port = imds.plain_credentials_port(runtime_api_bind_host())
    kwargs = dict(
        detach=True,
        name=f"ministack-ecs-{task_id[:8]}-credentials",
        labels=_task_container_labels(td, task_arn, cluster_arn, "~internal~ecs~credentials"),
        network=ecs_network,
        cap_add=["NET_ADMIN"],
        command=["sh", "-c", _CREDS_SCRIPT.format(host=ministack_net_ip or "host.docker.internal", port=port)],
    )
    if not ministack_net_ip:
        kwargs["extra_hosts"] = {"host.docker.internal": "host-gateway"}
    creds = docker_client.containers.run(_CREDS_IMAGE, **kwargs)
    with resource_lock("ecs-task", task_arn):
        active = _task_is_active(task_arn, task)
        if active:
            task["_credentials_container_id"] = creds.id
    if not active:
        _remove_docker_container(docker_client, creds)
        return None
    creds.reload()
    nets = creds.attrs["NetworkSettings"]["Networks"] or {}
    ip = (nets.get(ecs_network) if ecs_network else next(iter(nets.values()), None) or {}) or {}
    if not ip.get("IPAddress"):
        raise RuntimeError("the task credentials endpoint has no address on the task network")
    return ip["IPAddress"]


def _start_container_net_holder(task, td, docker_client, run_kwargs, credentials_ip, task_id, cluster_arn, name):
    """A bridge container's own network stack, carrying its ports, with the route to the credentials address."""
    task_arn = task["taskArn"]
    _ensure_image(docker_client, _CREDS_IMAGE)
    kwargs = dict(
        detach=True,
        name=f"ministack-ecs-{task_id[:8]}-{name}-net",
        labels=_task_container_labels(td, task_arn, cluster_arn, "~internal~ecs~pause"),
        cap_add=["NET_ADMIN"],
        command=["sh", "-c", _ROUTE_SCRIPT.format(ip=credentials_ip)],
    )
    for key in ("network", "ports", "extra_hosts"):
        if run_kwargs.get(key) is not None:
            kwargs[key] = run_kwargs[key]
    net = docker_client.containers.run(_CREDS_IMAGE, **kwargs)
    with resource_lock("ecs-task", task_arn):
        active = _task_is_active(task_arn, task)
        if active:
            task.setdefault("_net_holder_ids", []).append(net.id)
    if not active:
        _remove_docker_container(docker_client, net)
        return None
    return net


def _start_task_holder(task, td, docker_client, ecs_network, ministack_net_ip, task_id, cluster_arn,
                       credentials_ip=None):
    """Start the container whose network stack every container of an awsvpc task joins."""
    task_arn = task["taskArn"]
    image = _CREDS_IMAGE if credentials_ip else _PAUSE_IMAGE
    _ensure_image(docker_client, image)
    kwargs = dict(
        detach=True,
        name=f"ministack-ecs-{task_id[:8]}-pause",
        labels=_task_container_labels(td, task_arn, cluster_arn, "~internal~ecs~pause"),
        network=ecs_network,
    )
    if credentials_ip:
        kwargs["cap_add"] = ["NET_ADMIN"]
        kwargs["command"] = ["sh", "-c", _ROUTE_SCRIPT.format(ip=credentials_ip)]
    if not ministack_net_ip:
        kwargs["extra_hosts"] = {"host.docker.internal": "host-gateway"}
    holder = docker_client.containers.run(image, **kwargs)
    with resource_lock("ecs-task", task_arn):
        active = _task_is_active(task_arn, task)
        if active:
            task["_pause_id"] = holder.id
    if not active:
        _remove_docker_container(docker_client, holder)
        return None
    _record_task_ip(task, holder, ecs_network)
    return holder


def _awslogs_config(cdef, task_id, container_id):
    log_config = cdef.get("logConfiguration") or {}
    if log_config.get("logDriver") != "awslogs":
        return None

    options = log_config.get("options") or {}
    group_name = options.get("awslogs-group")
    if not group_name:
        return None

    stream_prefix = options.get("awslogs-stream-prefix")
    if stream_prefix:
        stream_name = f"{stream_prefix}/{cdef.get('name', 'container')}/{task_id}"
    else:
        # Without a prefix AWS names the stream after the Docker container id.
        stream_name = container_id

    return {
        "group": group_name,
        "stream": stream_name,
        "region": options.get("awslogs-region"),
        "create_group": str(options.get("awslogs-create-group", "")).lower() == "true",
    }


def _ensure_awslogs_stream(config):
    from ministack.services import cloudwatch_logs as _cwl

    group_name = config["group"]
    stream_name = config["stream"]

    if group_name not in _cwl._log_groups:
        if not config["create_group"]:
            logger.warning(
                "ECS: awslogs group %s does not exist; container output is not forwarded",
                group_name,
            )
            return False
        status, _, _ = _cwl._create_log_group({"logGroupName": group_name})
        if status >= 400 and group_name not in _cwl._log_groups:
            return False

    if stream_name not in _cwl._log_groups[group_name]["streams"]:
        status, _, _ = _cwl._create_log_stream({
            "logGroupName": group_name,
            "logStreamName": stream_name,
        })
        if status >= 400 and stream_name not in _cwl._log_groups[group_name]["streams"]:
            return False

    return True


def _emit_awslogs_event(config, message):
    from ministack.services import cloudwatch_logs as _cwl

    _cwl._put_log_events({
        "logGroupName": config["group"],
        "logStreamName": config["stream"],
        "logEvents": [{
            "timestamp": int(time.time() * 1000),
            "message": message,
        }],
    })


def _forward_awslogs(container, config, account_id, region):
    with request_scope(account_id, region):
        if not _ensure_awslogs_stream(config):
            return
        try:
            for chunk in container.logs(
                    stream=True, follow=True, stdout=True, stderr=True):
                if not chunk:
                    continue
                text = chunk.decode("utf-8", errors="replace")
                for line in text.splitlines():
                    _emit_awslogs_event(config, line)
        except Exception as exc:
            logger.debug("ECS: awslogs forwarding stopped: %s", exc)


def _start_awslogs_forwarder(container, cdef, task_id):
    config = _awslogs_config(cdef, task_id, container.id)
    if not config:
        return
    account_id = get_account_id()
    # awslogs-region is where the driver ships the logs, not where the task ran.
    region = config["region"] or get_region()
    thread = threading.Thread(
        target=_forward_awslogs,
        args=(container, config, account_id, region),
        daemon=True,
        name=f"ministack-ecs-awslogs-{task_id[:8]}-{cdef.get('name', 'container')}",
    )
    thread.start()


_FIRELENS_PORT = 24224
_FIRELENS_CONFIG_PATH = "fluent-bit/etc/fluent-bit.conf"


def _firelens_router(td):
    for cdef in td.get("containerDefinitions", []):
        if (cdef.get("firelensConfiguration") or {}).get("type") == "fluentbit":
            return cdef
    return None


def _firelens_router_index(task):
    """The router's container index in *task*: it stops after the containers that log through it."""
    td = _task_defs.get(_resolve_td_key(task.get("taskDefinitionArn", "")) or "") or {}
    router = _firelens_router(td)
    return td["containerDefinitions"].index(router) if router else None


def _firelens_containers(td):
    return [c for c in td.get("containerDefinitions", [])
            if (c.get("logConfiguration") or {}).get("logDriver") == "awsfirelens"]


def _firelens_secret_env(td):
    """The router's variables for the `secretOptions` its generated configuration refers to."""
    env = {}
    for cdef in _firelens_containers(td):
        options = _resolve_container_secrets({"secrets": cdef["logConfiguration"].get("secretOptions") or []})
        env.update({f"{name}_{cdef['name']}": value for name, value in options.items()})
    return env


def _firelens_config(td, task_arn, cluster_arn):
    """The fluent-bit configuration ECS generates for a task's log router."""
    lines = ["[INPUT]", "    Name forward", "    Listen 0.0.0.0", f"    Port {_FIRELENS_PORT}", "",
             "[FILTER]", "    Name record_modifier", "    Match *",
             f"    Record ecs_cluster {cluster_arn.rsplit('/', 1)[-1]}",
             f"    Record ecs_task_arn {task_arn}",
             f"    Record ecs_task_definition {td['family']}:{td['revision']}", ""]
    for cdef in _firelens_containers(td):
        name = cdef["name"]
        options = dict(cdef["logConfiguration"].get("options") or {})
        options.pop("log-driver-buffer-limit", None)
        for option, rule in (("include-pattern", "Regex"), ("exclude-pattern", "Exclude")):
            if option in options:
                lines += ["[FILTER]", "    Name grep", f"    Match {name}-firelens*",
                          f"    {rule} log {options.pop(option)}", ""]
        for secret in cdef["logConfiguration"].get("secretOptions") or []:
            options[secret["name"]] = f"${{{secret['name']}_{name}}}"
        lines += ["[FILTER]", "    Name modify", f"    Match {name}-firelens*", f"    Set container_name {name}", ""]
        if options:
            lines += ["[OUTPUT]", f"    Match {name}-firelens*", *(f"    {k} {v}" for k, v in options.items()), ""]
    return "\n".join(lines)


def _firelens_archive(config):
    """The configuration as a tar for put_archive: no host path is shared with the daemon."""
    data = config.encode()
    entry = tarfile.TarInfo(_FIRELENS_CONFIG_PATH)
    entry.size = len(data)
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as bundle:
        bundle.addfile(entry, io.BytesIO(data))
    return archive.getvalue()


class _SecretResolutionError(Exception):
    """A container secret's ``valueFrom`` could not be resolved.

    AWS fails the whole task to start with a ``ResourceInitializationError``
    rather than launching the container without the variable, so ``_run_task``
    translates this into a STOPPED task.
    """


def _resolve_container_secrets(cdef):
    """Resolve a container definition's ``secrets`` into a {name: value} mapping.

    Each entry's ``valueFrom`` is either a Secrets Manager secret ARN (optionally
    with a ``:json-key`` suffix selecting one field from a JSON ``SecretString``)
    or an SSM Parameter Store name/ARN. A reference that cannot be resolved
    raises ``_SecretResolutionError`` — matching AWS, which fails the task launch
    instead of starting the container without the variable.
    """
    resolved = {}
    for secret in cdef.get("secrets", []):
        name = secret.get("name")
        value_from = secret.get("valueFrom", "")
        if not name or not value_from:
            continue
        json_key = None
        if "secretsmanager" in value_from:
            # A Secrets Manager ARN has 7 colon-separated fields; ECS may append
            # :json-key:version-stage:version-id after it.
            parts = value_from.split(":")
            secret_arn = ":".join(parts[:7])
            json_key = parts[7] if len(parts) > 7 and parts[7] else None
            value = secretsmanager.resolve_secret_string(secret_arn)
        else:
            # SSM Parameter Store reference (ARN or bare name).
            from ministack.services import ssm
            value = ssm.resolve_parameter_value(value_from, decrypt=True)  # ECS injects SecureStrings decrypted
        if value is None:
            raise _SecretResolutionError(
                f"unable to retrieve secret {value_from} for environment "
                f"variable {name}")
        if json_key:
            try:
                value = json.loads(value)[json_key]
            except (ValueError, KeyError, TypeError):
                raise _SecretResolutionError(
                    f"unable to retrieve json key '{json_key}' from secret "
                    f"{value_from} for environment variable {name}")
        resolved[name] = str(value)
    return resolved


def _fill_pull_through(cdef, td, docker_client):
    """Fill this MiniStack's ECR pull-through cache for *cdef*'s image, so it runs from that ECR."""
    try:
        ecr.fill_pull_through(cdef.get("image"),
                              (td or {}).get("executionRoleArn") or f"arn:aws:iam::{get_account_id()}:root",
                              docker_client)
    except ecr.PullThroughMiss as miss:
        if miss.kind == "secret":
            raise _SecretResolutionError(str(miss)) from miss
        raise _ImagePullError(f"{cdef.get('image')}: {miss}") from miss


def _resolve_repository_credentials(cdef):
    repository_credentials = cdef.get("repositoryCredentials")
    if not repository_credentials:
        return None
    secret_id = repository_credentials.get("credentialsParameter", "")
    value = secretsmanager.resolve_secret_string(secret_id) if secret_id else None
    try:
        credentials = json.loads(value) if value is not None else None
    except (TypeError, ValueError):
        credentials = None
    if (not isinstance(credentials, dict)
            or not all(isinstance(credentials.get(key), str) and credentials[key]
                       for key in ("username", "password"))):
        # Never put secret values or JSON parser details in task errors/logs.
        raise _SecretResolutionError("unable to retrieve valid private registry credentials")
    return {key: credentials[key] for key in ("username", "password")}


def _task_status_snapshot(task_arn):
    """``(desiredStatus, lastStatus, {container name: lastStatus})``, or None.

    Seeds the metadata payloads at registration. Scoped by the ARN's account and
    region, not the request's: the endpoint is reached with a path token and no
    SigV4, so the request resolves under the defaults.
    """
    try:
        spec = parse_arn(task_arn)
    except ArnParseError:
        return None
    task = _tasks.get_scoped(spec.account_id, spec.region, task_arn)
    if task is None:
        return None
    return (
        task.get("desiredStatus") or "RUNNING",
        task.get("lastStatus") or "PENDING",
        {
            c["name"]: c.get("lastStatus")
            for c in task.get("containers", [])
            if c.get("name")
        },
    )


def _task_is_active(task_arn, task):
    return (
        _tasks.get(task_arn) is task
        and not task.get("_ecs_resetting")
        and task.get("lastStatus") != "STOPPED"
        and task.get("desiredStatus") != "STOPPED"
    )


def _remove_docker_container(docker_client, container_or_id):
    if not docker_client or container_or_id is None:
        return
    container = container_or_id
    if isinstance(container_or_id, str):
        try:
            container = docker_client.containers.get(container_or_id)
        except Exception:
            return
    try:
        container.stop(timeout=5)
    except Exception:
        pass
    try:
        container.remove(v=True)
    except Exception:
        try:
            container.remove(v=True, force=True)
        except Exception:
            pass


def _cleanup_task_resources(task, docker_client, extra_container=None):
    task_arn = task.get("taskArn", "")
    with resource_lock("ecs-task", task_arn):
        docker_ids = list(task.get("_docker_ids") or [])
        metadata_tokens = list(task.get("_metadata_tokens") or [])
        pause_id = task.pop("_pause_id", None)
        credentials_id = task.pop("_credentials_id", None)
        credentials_container_id = task.pop("_credentials_container_id", None)
        net_holder_ids = task.pop("_net_holder_ids", None) or []
        task["_docker_ids"] = []
        task["_metadata_tokens"] = []

    for token in metadata_tokens:
        ecs_metadata.unregister_token(token)
    if credentials_id:
        imds.unregister_task_credentials(credentials_id)

    seen = set()
    if extra_container is not None:
        extra_id = getattr(extra_container, "id", None)
        if extra_id:
            seen.add(extra_id)
        _remove_docker_container(docker_client, extra_container)
    router = _firelens_router_index(task)
    containers = task.get("containers") or []
    router_id = containers[router].get("runtimeId") if router is not None and router < len(containers) else None
    for docker_id in sorted(docker_ids, key=lambda cid: bool(router_id) and cid.startswith(router_id)):
        if docker_id not in seen:
            _remove_docker_container(docker_client, docker_id)
    if pause_id:
        _remove_docker_container(docker_client or _get_docker(), pause_id)
    for cid in [*net_holder_ids, credentials_container_id]:
        if cid:
            _remove_docker_container(docker_client or _get_docker(), cid)


# The downward half of the lifecycle, and whether each state raises an event.
# A Fargate task polled through DescribeTasks read 4 with lastStatus still
# RUNNING and desiredStatus STOPPED, 5 at DEPROVISIONING and 6 at STOPPED, so
# DEACTIVATING and STOPPING pass through without moving the counter.
_STOP_SEQUENCE = (("DEACTIVATING", False), ("STOPPING", False),
                  ("DEPROVISIONING", True), ("STOPPED", True))


def _mark_task_stopped(task_arn, task, reason, stop_code, exit_code=None):
    with resource_lock("ecs-task", task_arn):
        if not _task_is_active(task_arn, task):
            return False
        now = _iso()
        # desiredStatus flips first and counts, while lastStatus is still what
        # it was: that is the change a consumer polls for to learn the task is
        # being shut down.
        _bump_task_version(task)
        task["desiredStatus"] = "STOPPED"
        task["stoppingAt"] = task.get("stoppingAt") or now
        for state, counts in _STOP_SEQUENCE:
            if counts:
                _bump_task_version(task)
            task["lastStatus"] = state
        task["stoppedAt"] = now
        # "The Unix timestamp for the time when the task execution stopped" —
        # the containers stop before the task reaches STOPPED, so it is set here
        # and never later than stoppedAt.
        task["executionStoppedAt"] = task.get("executionStoppedAt") or now
        task["stoppedReason"] = reason
        task["stopCode"] = stop_code
        for container in task.get("containers", []):
            container["lastStatus"] = "STOPPED"
            if exit_code is not None and container.get("exitCode") is None:
                container["exitCode"] = exit_code

    ecs_metadata.set_task_status(
        task_arn, known_status="STOPPED", desired_status="STOPPED"
    )
    ecs_metadata.set_all_container_status(task_arn, "STOPPED")

    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if cluster_name:
        _recount_cluster(cluster_name)
        _refresh_service_state(cluster_name, task.get("group", ""))
    if stop_code in ("EssentialContainerExited", "TaskFailedToStart"):
        _record_service_task_failure(task)
    return True


def _mark_task_pending(task_arn, task):
    """Move a registered task to PENDING, where it waits on the agent.

    "PENDING: This is a transition state where Amazon ECS is waiting on the
    container agent to take further action" (task-lifecycle): the state between
    PROVISIONING, where the task is placed, and ACTIVATING, where its images
    are pulled.
    """
    with resource_lock("ecs-task", task_arn):
        if not _task_is_active(task_arn, task):
            return False
        _bump_task_version(task)
        task["lastStatus"] = "PENDING"

    ecs_metadata.set_task_status(task_arn, known_status="PENDING")

    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if cluster_name:
        _recount_cluster(cluster_name)
        _refresh_service_state(cluster_name, task.get("group", ""))
    return True


def _mark_task_activating(task_arn, task):
    """Move a registered task to ACTIVATING, where the image pull happens.

    "ACTIVATING: This is a transition state where Amazon ECS has to perform
    additional steps after the task is launched but before the task can
    transition to the RUNNING state. This is the state where Amazon ECS pulls
    the container images, creates the containers, configures the task
    networking, registers load balancer target groups" (task-lifecycle).
    """
    with resource_lock("ecs-task", task_arn):
        if not _task_is_active(task_arn, task):
            return False
        # No version bump: a real task polled through DescribeTasks reads 1 at
        # PROVISIONING, 2 at PENDING and 3 at RUNNING, so ACTIVATING raises no
        # state-change event of its own.
        task["lastStatus"] = "ACTIVATING"
        task["pullStartedAt"] = task.get("pullStartedAt") or _iso()

    ecs_metadata.set_task_status(task_arn, known_status="ACTIVATING")

    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if cluster_name:
        # pendingTasksCount / pendingCount are "the number of tasks in the
        # cluster that are in the PENDING state" per the model, so an
        # ACTIVATING task leaves those counts rather than joining running.
        _recount_cluster(cluster_name)
        _refresh_service_state(cluster_name, task.get("group", ""))
    return True


def _mark_task_running(task_arn, task):
    with resource_lock("ecs-task", task_arn):
        if not _task_is_active(task_arn, task):
            return False
        now = _iso()
        _bump_task_version(task)
        task["lastStatus"] = "RUNNING"
        task["pullStoppedAt"] = task.get("pullStoppedAt") or now
        task["startedAt"] = task.get("startedAt") or now
        task["_startup_stable"] = False

    ecs_metadata.set_task_status(task_arn, known_status="RUNNING")

    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if cluster_name:
        group = task.get("group", "")
        if group.startswith("service:"):
            svc_key = f"{cluster_name}/{group.split(':', 1)[1]}"
            with resource_lock("ecs-service", svc_key):
                svc = _services.get(svc_key)
                deployment = _deployment_for_task(svc, task) if svc else None
                if deployment and "_image_digests" in deployment:
                    deployment["_image_resolution_complete"] = True
        _recount_cluster(cluster_name)
        _refresh_service_state(cluster_name, task.get("group", ""))
    return True


def _attach_started_container(task, container, index, metadata_token, ecs_network, net_container=None):
    task_arn = task["taskArn"]
    container_id = container.id
    with resource_lock("ecs-task", task_arn):
        if not _task_is_active(task_arn, task):
            return False
        position = sum(1 for c in task.get("containers", [])[:index] if c.get("runtimeId"))
        task.setdefault("_docker_ids", []).insert(position, container_id)
        if index < len(task.get("containers", [])):
            task["containers"][index]["runtimeId"] = container_id[:12]
            task["containers"][index]["lastStatus"] = "RUNNING"

    ecs_metadata.set_docker_id(metadata_token, container_id)
    # The container's own KnownStatus, not the task's: AWS reports them apart.
    ecs_metadata.set_container_status(metadata_token, "RUNNING")
    _record_task_ip(task, net_container or container, ecs_network)
    logger.info("ECS: started container %s for task %s", container_id, task_arn[:8])
    return True


def _image_repository(image):
    repository = image.split("@", 1)[0]
    if ":" in repository.rsplit("/", 1)[-1]:
        repository = repository.rsplit(":", 1)[0]
    return repository


def _supports_image_resolution(context, td):
    if context.get("launchType", "EC2") != "FARGATE":
        return True
    platform_version = context.get("platformVersion") or "LATEST"
    if platform_version == "LATEST":
        return True
    try:
        version = tuple(int(part) for part in platform_version.split("."))
    except (AttributeError, ValueError):
        return False
    os_family = (td.get("runtimePlatform") or {}).get("operatingSystemFamily", "LINUX")
    minimum = (1, 0, 0) if os_family.startswith("WINDOWS") else (1, 3, 0)
    return version >= minimum


def _deployment_needs_first_task(deployment, td, context=None):
    if (deployment.get("_image_resolution_disabled")
            or deployment.get("_image_resolution_complete")
            or (context is not None and not _supports_image_resolution(context, td))):
        return False
    return any(cdef.get("versionConsistency", "enabled") != "disabled"
               and "@" not in cdef["image"]
               for cdef in td.get("containerDefinitions", []))


def _prepare_service_images(task, td, docker_client):
    """Establish the first rolling-service task's manifest digests.

    Docker's image ID is a config digest, not a registry manifest digest. Only
    distribution descriptors are pinned. A failed default-policy manifest
    lookup permits cached execution, but does not establish a cached digest.
    Registry/Docker calls run in the task worker, outside resource locks.
    """
    group = task.get("group", "")
    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if not cluster_name or not group.startswith("service:"):
        return None
    svc_key = f"{cluster_name}/{group.split(':', 1)[1]}"
    svc = _services.get(svc_key)
    if not svc or (svc.get("deploymentController") or {}).get("type", "ECS") != "ECS":
        return None
    deployment = _deployment_for_task(svc, task)
    if not deployment:
        return None
    if not _deployment_needs_first_task(deployment, td, task):
        return deployment

    digests = dict(deployment.get("_image_digests", {}))
    unresolved = False
    unresolved_images_cached = True
    for cdef in td.get("containerDefinitions", []):
        name = cdef["name"]
        if cdef.get("versionConsistency", "enabled") == "disabled" or name in digests:
            continue
        try:
            _fill_pull_through(cdef, td, docker_client)
        except _ImagePullError:
            pass  # the run step reports it
        image = cdef["image"]
        digest = image.split("@", 1)[1] if "@" in image else None
        held = not digest and ecr._held_image(image) is not None
        if held:  # this MiniStack's own ECR: never ask the real registry
            principal = td.get("executionRoleArn") or f"arn:aws:iam::{get_account_id()}:root"
            digest = ecr.held_image_digest(image) if ecr.held_image_readable(image, principal) else None
        auth_config = _resolve_repository_credentials(cdef) if not digest else None
        for _ in range(0 if held else 3):
            if not _task_is_active(task["taskArn"], task):
                return None
            if digest:
                break
            try:
                registry_kwargs = {"auth_config": auth_config} if auth_config else {}
                digest = docker_client.images.get_registry_data(image, **registry_kwargs).id
            except Exception:
                pass
        if digest:
            digests[name] = digest
            task.setdefault("_image_resolution_containers", []).append(name)
        else:
            unresolved = True
            # A missing manifest is not a failure while the image is cached locally (offline).
            try:
                docker_client.images.get(image)
            except Exception:
                unresolved_images_cached = False

    with resource_lock("ecs-service", svc_key):
        if (not _task_is_active(task["taskArn"], task)
                or _services.get(svc_key) is not svc
                or deployment not in svc.get("deployments", [])):
            return None
        deployment["_image_digests"] = digests
        if unresolved:
            # Stop resolving after three failures; the breaker still covers uncached images.
            deployment["_image_resolution_disabled"] = True
    if unresolved and not unresolved_images_cached and (svc.get("deploymentConfiguration") or {}).get(
            "deploymentCircuitBreaker", {}).get("enable", False):
        _record_service_task_failure(task, digest_resolution_failed=True)
    return deployment


class _ImagePullError(Exception):
    """An image pull failed and the launch type has no usable cache."""


def _is_pull_failure(exc):
    """Whether a container start failed fetching the image rather than running it."""
    from docker.errors import ImageNotFound
    text = str(exc).lower()
    # Docker's pull endpoint is /images/create; any error there is the registry refusing the image.
    url = getattr(getattr(exc, "response", None), "url", "") or ""
    return isinstance(exc, (_ImagePullError, ImageNotFound)) or "/images/create" in url or any(
        marker in text for marker in ("pull access denied", "no basic auth credentials", "manifest unknown",
                                      "unauthorized", "repository does not exist"))


def _load_held_image(docker_client, image, platform, principal_arn=None):
    """Load an image held in this MiniStack's ECR into the daemon; return the reference to run, or None when
    the image belongs to another registry. Raises _ImagePullError when the repository has no such image."""
    if ecr._held_image(image) is None:
        return None
    if not ecr.held_image_readable(image, principal_arn or f"arn:aws:iam::{get_account_id()}:root"):
        raise _ImagePullError(f"{image}: the repository policy does not allow this account to pull it")
    architecture = platform.rsplit("/", 1)[-1] if platform else None
    loaded = ecr.load_held_image(docker_client, image, architecture)
    if loaded is None:
        raise _ImagePullError(f"{image}: not found in this MiniStack's ECR for {platform or 'the host platform'}")
    return loaded


def _run_container(docker_client, image, run_kwargs, archive=None):
    """`containers.run`, with *archive* unpacked into the container before it starts."""
    if archive is None:
        return docker_client.containers.run(image, **run_kwargs)
    from docker.errors import ImageNotFound
    try:
        container = docker_client.containers.create(image, **run_kwargs)
    except ImageNotFound:
        docker_client.images.pull(image, platform=run_kwargs.get("platform"))
        container = docker_client.containers.create(image, **run_kwargs)
    try:
        container.put_archive("/", archive)
        container.start()
    except Exception:
        _remove_docker_container(docker_client, container)
        raise
    return container


def _run_docker_container(
        docker_client, cdef, run_kwargs, *, refresh_image=False, allow_cached=True,
        cache_image=None, fallback_image=None, auth_config=None, execution_role=None,
        archive=None):
    def run():
        held = _load_held_image(docker_client, cdef["image"], run_kwargs.get("platform"), execution_role)
        if held:
            return _run_container(docker_client, held, run_kwargs, archive)
        create_image = cdef["image"]
        if refresh_image:
            try:
                pull_kwargs = {"platform": run_kwargs["platform"]} if run_kwargs.get("platform") else {}
                if auth_config:
                    pull_kwargs["auth_config"] = auth_config
                pulled = docker_client.images.pull(cdef["image"], **pull_kwargs)
                if cache_image:
                    repository = _image_repository(cache_image)
                    tail = cache_image.rsplit("/", 1)[-1]
                    tag = tail.rsplit(":", 1)[1] if ":" in tail else "latest"
                    # Tag the first-task canonical pull back to its requested URI.
                    if not pulled.tag(repository, tag=tag):
                        raise RuntimeError("unable to tag the pulled container image")
            except Exception as exc:
                if not allow_cached:
                    raise _ImagePullError(str(exc)) from exc
                logger.warning("ECS: image pull failed for %s; trying the local cache", cdef["image"])
                # Pull failed: try the pinned cache entry, then the original tag.
                from docker.errors import ImageNotFound
                for candidate in dict.fromkeys((cache_image or cdef["image"], fallback_image)):
                    if not candidate:
                        continue
                    try:
                        docker_client.images.get(candidate)
                    except ImageNotFound:
                        continue
                    create_image = candidate
                    break
                else:
                    raise _ImagePullError(str(exc)) from exc
        return _run_container(docker_client, create_image, run_kwargs, archive)

    container = None
    try:
        try:
            container = run()
        except Exception as exc:
            # Best-effort platform pin: a host that cannot run the declared
            # runtimePlatform can still use the host architecture, as before.
            pinned = run_kwargs.pop("platform", None)
            if not pinned:
                raise
            if _is_pull_failure(exc):
                logger.warning("ECS: pulling %s for %s failed (%s); trying the host architecture",
                               cdef.get("image"), pinned, exc)
            else:
                logger.warning(
                    "ECS: task definition declares %s but this host cannot "
                    "run it (%s); running %s on the host architecture "
                    "instead. Install a binfmt/qemu handler for real "
                    "cross-architecture execution.",
                    pinned, exc, cdef.get("image"))
            container = run()

        pinned = run_kwargs.get("platform")
        if pinned:
            # Without emulation, Docker can create the container successfully
            # and then fail on its first instruction. Only that failure gets
            # the architecture fallback; other exits belong to the task.
            time.sleep(0.25)
            exec_dead = False
            try:
                container.reload()
                exec_dead = (container.status == "exited"
                             and b"exec format error"
                             in (container.logs(tail=5) or b""))
            except Exception:
                exec_dead = False
            if exec_dead:
                logger.warning(
                    "ECS: task definition declares %s but this host cannot "
                    "execute it; running %s on the host architecture "
                    "instead. Install a binfmt/qemu handler for real "
                    "cross-architecture execution.",
                    pinned, cdef.get("image"))
                try:
                    container.remove(force=True)
                except Exception:
                    _remove_docker_container(docker_client, container)
                run_kwargs.pop("platform", None)
                container = run()
        return container
    except Exception:
        if container is not None:
            _remove_docker_container(docker_client, container)
        raise


def _fail_task_start(task, docker_client, reason):
    try:
        _mark_task_stopped(task["taskArn"], task, reason, "TaskFailedToStart")
    finally:
        _cleanup_task_resources(task, docker_client)


def _start_task_worker(task, td, container_overrides, docker_client):
    task_arn = task["taskArn"]
    task_id = task_arn.rsplit("/", 1)[-1]
    cluster_arn = task["clusterArn"]
    launch_type = task.get("launchType", "EC2")

    if not _mark_task_pending(task_arn, task):
        return
    if not _mark_task_activating(task_arn, task):
        return

    deployment = _prepare_service_images(task, td, docker_client)

    ecs_network = None
    ministack_net_ip = None
    try:
        self_container = docker_client.containers.get(os.environ.get("HOSTNAME", ""))
        nets = self_container.attrs["NetworkSettings"]["Networks"]
        if nets:
            ecs_network = next(iter(nets))
            ministack_net_ip = nets[ecs_network].get("IPAddress") or None
            logger.debug(
                "ECS: detected Ministack network=%s ip=%s",
                ecs_network, ministack_net_ip,
            )
    except Exception:
        logger.debug("ECS: could not detect Ministack network, using default")

    role_arn = (task.get("overrides") or {}).get("taskRoleArn") or td.get("taskRoleArn")
    credentials_id = None
    if role_arn:
        credentials_id = new_uuid()
        with resource_lock("ecs-task", task_arn):
            task["_credentials_id"] = credentials_id
        imds.register_task_credentials(credentials_id, task_arn, role_arn)

    awsvpc = td.get("networkMode") == "awsvpc"
    credentials_ip = None
    if role_arn and td.get("networkMode") != "host":
        credentials_ip = _start_task_credentials(
            task, td, docker_client, ecs_network, ministack_net_ip, task_id, cluster_arn)
        if credentials_ip is None:
            _cleanup_task_resources(task, docker_client)
            return
    holder = None
    if awsvpc and (len(td.get("containerDefinitions", [])) > 1 or credentials_ip):
        holder = _start_task_holder(
            task, td, docker_client, ecs_network, ministack_net_ip, task_id, cluster_arn, credentials_ip)
        if holder is None:
            _cleanup_task_resources(task, docker_client)
            return

    router = _firelens_router(td) if holder is not None else None
    for i, cdef in sorted(enumerate(td.get("containerDefinitions", [])), key=lambda pair: pair[1] is not router):
        with resource_lock("ecs-task", task_arn):
            active = _task_is_active(task_arn, task)
        if not active:
            _cleanup_task_resources(task, docker_client)
            return

        container_override = _container_override_for(
            container_overrides, cdef["name"]
        )
        env_override = {
            e["name"]: e["value"]
            for e in container_override.get("environment", [])
        }
        env = {e["name"]: e["value"] for e in cdef.get("environment", [])}
        env.update(_resolve_container_secrets(cdef))
        if cdef is router:
            env.update(_firelens_secret_env(td))
        env.update(env_override)

        _fill_pull_through(cdef, td, docker_client)
        effective_cdef = dict(cdef)
        digest = deployment.get("_image_digests", {}).get(cdef["name"]) if deployment else None
        if deployment and "@" in cdef["image"]:
            digest = cdef["image"].split("@", 1)[1]
        if digest:
            effective_cdef["image"] = f"{_image_repository(cdef['image'])}@{digest}"
            # Report the resolved digest even when the pull fell back to the cached tag.
            with resource_lock("ecs-task", task_arn):
                if _task_is_active(task_arn, task):
                    task["containers"][i]["imageDigest"] = digest
        if "command" in container_override:
            effective_cdef["command"] = container_override["command"]

        port_bindings = {}
        if td.get("networkMode") != "awsvpc":
            for pm in cdef.get("portMappings", []):
                host_port = pm.get("hostPort", pm.get("containerPort"))
                port_bindings[f"{pm['containerPort']}/tcp"] = host_port

        host_mode = td.get("networkMode") == "host"
        metadata_token = _register_metadata(
            task_arn, cluster_arn, td, cdef, launch_type, env,
            host_mode, ministack_net_ip, credentials_id, credentials_ip is not None,
        )
        with resource_lock("ecs-task", task_arn):
            active = _task_is_active(task_arn, task)
            if active:
                task.setdefault("_metadata_tokens", []).append(metadata_token)
        if not active:
            ecs_metadata.unregister_token(metadata_token)
            _cleanup_task_resources(task, docker_client)
            return

        run_kwargs = _build_run_kwargs(
            effective_cdef, td, env, port_bindings, ecs_network,
            host_mode, task_id, task_arn, ministack_net_ip, cluster_arn,
        )
        net_container = holder
        if holder is None and credentials_ip:
            net_container = _start_container_net_holder(
                task, td, docker_client, run_kwargs, credentials_ip, task_id, cluster_arn, cdef["name"])
            if net_container is None:
                _cleanup_task_resources(task, docker_client)
                return
        if net_container is not None:
            for key in ("network", "ports", "extra_hosts"):
                run_kwargs.pop(key, None)
            run_kwargs["network_mode"] = f"container:{net_container.id}"
        archive = None
        if cdef is router:
            archive = _firelens_archive(_firelens_config(td, task_arn, cluster_arn))
        elif router is not None and cdef in _firelens_containers(td):
            run_kwargs["log_config"] = {"type": "fluentd", "config": {
                "fluentd-address": f"{_task_ip(task)}:{_FIRELENS_PORT}", "fluentd-async": "true",
                "tag": f"{cdef['name']}-firelens-{task_id}"}}

        with resource_lock("ecs-task", task_arn):
            active = _task_is_active(task_arn, task)
        if not active:
            _cleanup_task_resources(task, docker_client)
            return

        container = _run_docker_container(
            docker_client, effective_cdef, run_kwargs,
            refresh_image=deployment is not None,
            cache_image=(cdef["image"] if digest and "@" not in cdef["image"]
                         and cdef["name"] in task.get("_image_resolution_containers", [])
                         else None),
            fallback_image=cdef["image"] if digest and "@" not in cdef["image"] else None,
            auth_config=_resolve_repository_credentials(cdef) if deployment else None,
            execution_role=td.get("executionRoleArn"),
            archive=archive,
        )

        if not _attach_started_container(
                task, container, i, metadata_token, ecs_network,
                net_container if holder is None else None):
            _cleanup_task_resources(task, docker_client, container)
            return
        _start_awslogs_forwarder(container, effective_cdef, task_id)

    if not _mark_task_running(task_arn, task):
        _cleanup_task_resources(task, docker_client)


def _run_task_worker(task, td, container_overrides, docker_client, account_id, region):
    with request_scope(account_id, region):
        try:
            _start_task_worker(task, td, container_overrides, docker_client)
            if task.get("lastStatus") == "RUNNING":
                _watch_task_lifecycle(task, docker_client, account_id, region)
        except _SecretResolutionError as exc:
            _fail_task_start(
                task, docker_client,
                "ResourceInitializationError: unable to pull secrets or "
                "registry auth: execution resource retrieval failed: "
                + str(exc),
            )
        except _ImagePullError as exc:
            logger.warning("ECS: image pull failed for %s: %s", task["taskArn"], exc)
            _fail_task_start(task, docker_client, "CannotPullContainerError: " + str(exc))
        except Exception as exc:
            if _is_pull_failure(exc):
                logger.warning("ECS: image pull failed for %s: %s", task["taskArn"], exc)
                _fail_task_start(task, docker_client, "CannotPullContainerError: " + str(exc))
                return
            logger.warning("ECS: Docker start failed for %s: %s", task["taskArn"], exc)
            _fail_task_start(
                task, docker_client,
                "ResourceInitializationError: unable to pull image or start "
                "container: " + str(exc),
            )


def _watch_task_lifecycle(task, docker_client, account_id, region):
    """Watch real Docker containers after launch, independent of API polls.

    The older on-demand inspection in DescribeTasks/ListTasks is retained as a
    recovery path, but a service scheduler cannot depend on a client polling a
    task that it owns.  This lightweight inspect loop gives a natural exit the
    same task/service transition path as an explicit StopTask.
    """
    task_arn = task["taskArn"]

    def _watch():
        with request_scope(account_id, region):
            while _task_is_active(task_arn, task):
                _maybe_mark_stopped(task, docker_client)
                if task.get("lastStatus") == "STOPPED":
                    return
                time.sleep(0.1)

    spawn_background(
        _watch,
        thread_name=("ministack-ecs-watch-"
                     f"{task_arn.rsplit('/', 1)[-1][:8]}"),
    )
    group = task.get("group", "")
    cluster_name = _cluster_name_from_arn(task.get("clusterArn", ""))
    if cluster_name and group.startswith("service:"):
        _schedule_service_deployment_completion(
            cluster_name, f"{cluster_name}/{group.split(':', 1)[1]}",
            account_id, region, healthy_task=task,
        )


def _run_task(data):
    account_id = get_account_id()
    region = get_region()
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    if cluster_name not in _clusters:
        _create_cluster({"clusterName": cluster_name})

    td_ref = data.get("taskDefinition", "")
    td_key = _resolve_td_key(td_ref)
    td = _task_defs.get(td_key)
    if not td:
        return error_response_json("ClientException",
            f"Unable to find task definition: {td_ref}", 400)

    count = data.get("count", 1)
    overrides = data.get(
        "overrides", {"containerOverrides": [], "inferenceAcceleratorOverrides": []}
    )
    container_overrides = copy.deepcopy(overrides.get("containerOverrides", []))
    launch_type, strategy, err = _launch_choice(data, _clusters[cluster_name])
    if err:
        return err
    launch_type, capacity_provider = _task_capacity(launch_type, strategy)
    platform_version = data.get("platformVersion", "")
    platform_family = ""
    if launch_type == "FARGATE":
        os_family = (td.get("runtimePlatform") or {}).get("operatingSystemFamily", "LINUX")
        if not platform_version or platform_version == "LATEST":
            platform_version = "1.0.0" if os_family.startswith("WINDOWS") else "1.4.0"
        if os_family == "LINUX":
            platform_family = "Linux"
    group = data.get("group") or f"family:{td['family']}"
    started_by = data.get("startedBy", "")
    enable_exec = data.get("enableExecuteCommand", False)
    req_tags = data.get("tags", [])
    deployment_id = data.get("_deploymentId")
    docker_client = _get_docker()
    docker_backed = bool(docker_client)
    # Read when the container comes up, so both ride on the record until then.
    network_mode = td.get("networkMode")
    subnet = _requested_subnet(data)
    # "PROVISIONING: Amazon ECS has to perform additional steps before the task
    # is launched" (task-lifecycle), for every task, whatever its network mode.
    initial_status = "PROVISIONING" if docker_backed else "RUNNING"

    tasks = []
    failures = []
    worker_args = []
    task_definition = copy.deepcopy(td) if docker_backed else td
    if docker_backed:
        _ensure_ecs_reaper_thread()

    for _ in range(count):
        task_id = new_uuid()
        task_arn = f"arn:aws:ecs:{region}:{account_id}:task/{cluster_name}/{task_id}"
        now = _iso()

        containers = _build_task_containers(td, container_overrides)
        if docker_backed:
            for container in containers:
                container["lastStatus"] = "PENDING"
                container["runtimeId"] = None
        for container in containers:
            container["taskArn"] = task_arn

        task = {
            "taskArn": task_arn,
            "clusterArn": _clusters[cluster_name]["clusterArn"],
            "taskDefinitionArn": td["taskDefinitionArn"],
            "containerInstanceArn": (
                f"arn:aws:ecs:{region}:{account_id}:container-instance/"
                f"{cluster_name}/{new_uuid()}"
            ),
            "overrides": overrides,
            "lastStatus": initial_status,
            "desiredStatus": "RUNNING",
            "launchType": launch_type,
            "capacityProviderName": capacity_provider,
            "cpu": td.get("cpu", "256"),
            "memory": td.get("memory", "512"),
            "platformVersion": platform_version,
            "platformFamily": platform_family,
            "connectivity": "CONNECTED",
            "connectivityAt": now,
            "pullStartedAt": now if not docker_backed else None,
            "pullStoppedAt": now if not docker_backed else None,
            "createdAt": now,
            "startedAt": now if not docker_backed else None,
            "stoppingAt": None,
            "stoppedAt": None,
            "stoppedReason": "",
            "stopCode": "",
            "group": group,
            "startedBy": started_by,
            "version": 1,
            "_network_mode": network_mode,
            "_subnet": subnet,
            "containers": containers,
            "attachments": [],
            "availabilityZone": f"{region}a",
            "enableExecuteCommand": enable_exec,
            "tags": req_tags,
            "healthStatus": "UNKNOWN",
            "ephemeralStorage": td.get("ephemeralStorage", {"sizeInGiB": 20}),
            "_docker_ids": [],
            "_deployment_id": deployment_id,
            # Metadata-only tasks have no asynchronous startup window.
            "_startup_stable": not docker_backed,
            "_container_essentials": [
                bool(container.get("essential", True))
                for container in td.get("containerDefinitions", [])
            ],
            "_container_health_checks": [
                index for index, container in enumerate(td.get("containerDefinitions", []))
                if (container.get("healthCheck") or {}).get("command")
            ],
            "_container_stop_timeouts": [
                container.get("stopTimeout") or 30
                for container in td.get("containerDefinitions", [])
            ],
        }

        _tasks[task_arn] = task
        if req_tags:
            _tags[task_arn] = list(req_tags)
        tasks.append(_sanitize(task))
        if docker_backed:
            worker_args.append((task, task_definition, container_overrides))

    _recount_cluster(cluster_name)
    for task, task_definition, overrides in worker_args:
        worker = threading.Thread(
            target=_run_task_worker,
            args=(
                task, task_definition, overrides, docker_client,
                account_id, region,
            ),
            daemon=True,
            name=f"ministack-ecs-task-{task['taskArn'].rsplit('/', 1)[-1][:8]}",
        )
        try:
            worker.start()
        except RuntimeError as exc:
            with request_scope(account_id, region):
                _fail_task_start(
                    task, docker_client,
                    "ResourceInitializationError: unable to start task worker: "
                    + str(exc),
                )
    return json_response({"tasks": tasks, "failures": failures})


def _stop_task(data):
    task_ref = data.get("task", "")
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    reason = data.get("reason", "Task stopped by user")

    task = _resolve_task(task_ref, cluster_name)
    if not task:
        return error_response_json("InvalidParameterException",
            "The referenced task was not found.", 400)

    if task["lastStatus"] == "STOPPED":
        return json_response({"task": _sanitize(task)})

    docker_client = _get_docker()
    was_running = task["lastStatus"] == "RUNNING"
    if _mark_task_stopped(task["taskArn"], task, reason, "UserInitiated") and was_running:
        _record_stop_exit_codes(task, docker_client)
    _cleanup_task_resources(task, docker_client)

    return json_response({"task": _sanitize(task)})


def _record_stop_exit_codes(task, docker_client):
    """A container stopped while running reports its process's exit code: 137
    when SIGKILL ends it after its stopTimeout (default 30 s), its own code when
    it handles SIGTERM. Without a Docker container the code stays 0."""
    task_arn = task.get("taskArn", "")
    with resource_lock("ecs-task", task_arn):
        docker_ids = list(task.get("_docker_ids") or [])
        timeouts = list(task.get("_container_stop_timeouts") or [])
    router = _firelens_router_index(task)
    for index, container in sorted(enumerate(task.get("containers", [])), key=lambda item: item[0] == router):
        code = 0
        if docker_client and index < len(docker_ids):
            try:
                handle = docker_client.containers.get(docker_ids[index])
                handle.stop(timeout=timeouts[index] if index < len(timeouts) else 30)
                handle.reload()
                code = handle.attrs["State"]["ExitCode"]
            except Exception:
                pass
        with resource_lock("ecs-task", task_arn):
            if container.get("exitCode") is None:
                container["exitCode"] = code


def _describe_tasks(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    task_refs = data.get("tasks", [])
    include = set(data.get("include", []))
    result = []
    failures = []
    for ref in task_refs:
        task = _resolve_task(ref, cluster_name)
        if task:
            _maybe_mark_stopped(task)
            with resource_lock("ecs-task", task.get("taskArn", "")):
                t = _sanitize(task)
            if "TAGS" in include:
                t["tags"] = _tags.get(task["taskArn"], [])
            result.append(t)
        else:
            arn = ref if ref.startswith("arn:") else \
                _arn(f"task/{cluster_name}/{ref}")
            failures.append({"arn": arn, "reason": "MISSING"})
    return json_response({"tasks": result, "failures": failures})


def _maybe_mark_stopped(task, docker_client=None):
    """Reflect an essential container exit in the task lifecycle.

    ECS stops the task when an essential container exits; a non-essential
    container can exit without taking its task down.  Docker has no ECS task
    primitive, so inspect each container and map that outcome back to the ECS
    task and container fields.
    """
    task_arn = task.get("taskArn", "")
    with resource_lock("ecs-task", task_arn):
        if (not _task_is_active(task_arn, task)
                or task.get("lastStatus") != "RUNNING"
                or not task.get("_docker_ids")):
            return
        docker_ids = list(task["_docker_ids"])
        essentials = list(task.get("_container_essentials") or [])
        checked = set(task.get("_container_health_checks") or [])

    docker_client = docker_client or _get_docker()
    if not docker_client:
        return

    all_stopped = True
    exit_code = 0
    essential_exited = False
    for index, docker_id in enumerate(docker_ids):
        container_exit_code = None
        try:
            container = docker_client.containers.get(docker_id)
            # docker SDK caches status; refresh before checking lifecycle
            try:
                container.reload()
            except Exception:
                pass
            if getattr(container, "status", None) != "exited":
                all_stopped = False
                health = (container.attrs.get("State") or {}).get("Health") or {}
                with resource_lock("ecs-task", task_arn):
                    if index < len(task.get("containers", [])) and index in checked:
                        task["containers"][index]["healthStatus"] = _DOCKER_HEALTH.get(health.get("Status"), "UNKNOWN")
                continue
            result = container.wait()
            container_exit_code = result.get("StatusCode", 0)
        except Exception:
            # An inspect failure (daemon unavailable, transient transport
            # error) is not evidence that the process exited.  Keep the ECS
            # task live until Docker positively reports an exit; otherwise a
            # temporary Docker outage would manufacture task failures.
            all_stopped = False
            continue

        exit_code = max(exit_code, container_exit_code or 0)
        with resource_lock("ecs-task", task_arn):
            if index < len(task.get("containers", [])):
                task["containers"][index]["lastStatus"] = "STOPPED"
                task["containers"][index]["exitCode"] = container_exit_code
        if index >= len(essentials) or essentials[index]:
            essential_exited = True

    with resource_lock("ecs-task", task_arn):
        if _task_is_active(task_arn, task) and task.get("lastStatus") == "RUNNING":
            task["healthStatus"] = _task_health(
                [c.get("healthStatus", "UNKNOWN") for c in task.get("containers", [])], essentials)
    if not essential_exited and not all_stopped:
        return

    stopped = _mark_task_stopped(
        task_arn, task, "Essential container exited",
        "EssentialContainerExited", exit_code=exit_code,
    )
    if stopped:
        _cleanup_task_resources(task, None)


def _list_tasks(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    cluster_arn = _arn(f"cluster/{cluster_name}")
    status_filter = data.get("desiredStatus", "RUNNING")
    family = data.get("family", "")
    service_name = data.get("serviceName", "")
    started_by = data.get("startedBy", "")

    arns = []
    for arn, t in _tasks.items():
        if t.get("clusterArn") != cluster_arn:
            continue
        # Reconcile lifecycle on the fly: a task whose container has exited
        # naturally (handler returned, process crashed) should report STOPPED
        # — not the stale RUNNING that survives until someone calls
        # DescribeTasks. _maybe_mark_stopped is a no-op for tasks not in
        # RUNNING or without docker ids, so the hot path is cheap.
        _maybe_mark_stopped(t)
        if t.get("desiredStatus") != status_filter:
            continue
        if family:
            td_arn = t.get("taskDefinitionArn", "")
            if f"/{family}:" not in td_arn:
                continue
        if service_name and t.get("group") != f"service:{service_name}":
            if t.get("startedBy") != service_name:
                continue
        if started_by and t.get("startedBy") != started_by:
            continue
        arns.append(arn)

    max_results = data.get("maxResults", 100)
    next_token = data.get("nextToken")
    start = int(next_token) if next_token else 0
    page = arns[start:start + max_results]
    resp = {"taskArns": page}
    if start + max_results < len(arns):
        resp["nextToken"] = str(start + max_results)
    return json_response(resp)


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def _tag_resource(data):
    arn = data.get("resourceArn", "")
    new_tags = data.get("tags", [])
    if not arn:
        return error_response_json("InvalidParameterException", "resourceArn is required", 400)
    # Validate the resource exists by checking all known ARN stores
    found = (
        any(c.get("clusterArn") == arn for c in _clusters.values())
        or any(td.get("taskDefinitionArn") == arn for td in _task_defs.values())
        or any(svc.get("serviceArn") == arn for svc in _services.values())
        or any(t.get("taskArn") == arn for t in _tasks.values())
        or arn in _tags
    )
    if not found:
        return error_response_json("InvalidParameterException", "The specified resource is not valid.", 400)
    existing = _tags.get(arn, [])
    existing_keys = {t["key"]: i for i, t in enumerate(existing)}
    for tag in new_tags:
        k = tag.get("key", "")
        if k in existing_keys:
            existing[existing_keys[k]] = tag
        else:
            existing.append(tag)
            existing_keys[k] = len(existing) - 1
    _tags[arn] = existing
    return json_response({})


def _untag_resource(data):
    arn = data.get("resourceArn", "")
    keys_to_remove = set(data.get("tagKeys", []))
    if not arn:
        return error_response_json("InvalidParameterException", "resourceArn is required", 400)
    existing = _tags.get(arn, [])
    _tags[arn] = [t for t in existing if t.get("key") not in keys_to_remove]
    return json_response({})


def _list_tags_for_resource(data):
    arn = data.get("resourceArn", "")
    if not arn:
        return error_response_json("InvalidParameterException", "resourceArn is required", 400)
    return json_response({"tags": _tags.get(arn, [])})


# ---------------------------------------------------------------------------
# Stubs
# ---------------------------------------------------------------------------

def _execute_command(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    task_ref = data.get("task", "")
    task = _resolve_task(task_ref, cluster_name)
    if not task:
        return error_response_json("InvalidParameterException",
            "The referenced task was not found.", 400)
    container_name = data.get("container", "")
    if not container_name and task.get("containers"):
        container_name = task["containers"][0]["name"]
    return json_response({
        "clusterArn": task["clusterArn"],
        "taskArn": task["taskArn"],
        "containerArn": next(
            (c["containerArn"] for c in task.get("containers", []) if c["name"] == container_name),
            "",
        ),
        "containerName": container_name,
        "interactive": data.get("interactive", True),
        "session": {
            "sessionId": new_uuid(),
            "streamUrl": f"wss://ssmmessages.{get_region()}.amazonaws.com/v1/data-channel/{new_uuid()}",
            "tokenValue": new_uuid(),
        },
    })


def _list_account_settings(data):
    name = data.get("name", "")
    settings = []
    all_names = [
        "serviceLongArnFormat", "taskLongArnFormat",
        "containerInstanceLongArnFormat", "awsvpcTrunking",
        "containerInsights", "fargateTaskRetirementWaitPeriod",
        "dualStackIPv6", "fargateFIPSMode", "tagResourceAuthorization",
        "guardDutyActivate",
    ]
    for setting_name in all_names:
        if name and setting_name != name:
            continue
        settings.append({
            "name": setting_name,
            "value": _account_settings.get(setting_name, "enabled"),
            "principalArn": f"arn:aws:iam::{get_account_id()}:root",
            "type": "user" if setting_name in _account_settings else "aws",
        })
    return json_response({"settings": settings})


def _put_account_setting(data):
    name = data.get("name", "")
    value = data.get("value", "enabled")
    if not name:
        return error_response_json("InvalidParameterException", "name is required", 400)
    _account_settings[name] = value
    return json_response({"setting": {
        "name": name,
        "value": value,
        "principalArn": f"arn:aws:iam::{get_account_id()}:root",
        "type": "user",
    }})


def _describe_capacity_providers(data):
    names = data.get("capacityProviders", [])
    resolved_names = [_resolve_capacity_provider_name(name) for name in names]
    include = data.get("include", [])
    providers = []
    defaults = [
        {"name": "FARGATE", "status": "ACTIVE", "autoScalingGroupProvider": {}},
        {"name": "FARGATE_SPOT", "status": "ACTIVE", "autoScalingGroupProvider": {}},
    ]
    for p in defaults:
        if not names or p["name"] in resolved_names:
            cp = {
                "capacityProviderArn": _arn(f"capacity-provider/{p['name']}"),
                "name": p["name"],
                "status": p["status"],
                "autoScalingGroupProvider": p["autoScalingGroupProvider"],
                "updateStatus": "UPDATE_COMPLETE",
            }
            if "TAGS" in include:
                cp["tags"] = _tags.get(cp["capacityProviderArn"], [])
            providers.append(cp)

    for cp_name, cp in _capacity_providers.items():
        if not names or cp_name in resolved_names:
            entry = dict(cp)
            if "TAGS" in include:
                entry["tags"] = _tags.get(cp["capacityProviderArn"], [])
            providers.append(entry)

    return json_response({"capacityProviders": providers})


def _create_capacity_provider(data):
    name = data.get("name", "")
    if not name:
        return error_response_json("InvalidParameterException", "name is required", 400)
    if name in _capacity_providers:
        return error_response_json("InvalidParameterException",
            f"Capacity provider {name} already exists.", 400)

    arn = _arn(f"capacity-provider/{name}")
    asg_provider = data.get("autoScalingGroupProvider", {})

    cp = {
        "capacityProviderArn": arn,
        "name": name,
        "status": "ACTIVE",
        "autoScalingGroupProvider": {
            "autoScalingGroupArn": asg_provider.get("autoScalingGroupArn", ""),
            "managedScaling": asg_provider.get("managedScaling", {
                "status": "DISABLED",
                "targetCapacity": 100,
                "minimumScalingStepSize": 1,
                "maximumScalingStepSize": 10000,
                "instanceWarmupPeriod": 300,
            }),
            "managedTerminationProtection": asg_provider.get("managedTerminationProtection", "DISABLED"),
        },
        "updateStatus": "UPDATE_COMPLETE",
        "tags": data.get("tags", []),
    }
    if "managedInstancesProvider" in data:
        del cp["autoScalingGroupProvider"]
        cp["managedInstancesProvider"] = data["managedInstancesProvider"]
        cp["type"] = "MANAGED_INSTANCES"
    if "cluster" in data:
        cp["cluster"] = data["cluster"]
    _capacity_providers[name] = cp

    if cp["tags"]:
        _tags[arn] = list(cp["tags"])

    return json_response({"capacityProvider": cp})


def _delete_capacity_provider(data):
    name = _resolve_capacity_provider_name(data.get("capacityProvider", ""))

    cp = _capacity_providers.pop(name, None)
    if not cp:
        return error_response_json("InvalidParameterException",
            f"Capacity provider {name} not found.", 400)

    _tags.pop(cp.get("capacityProviderArn", ""), None)
    cp["status"] = "INACTIVE"
    return json_response({"capacityProvider": cp})


def _put_cluster_capacity_providers(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    cluster = _clusters.get(cluster_name)
    if not cluster:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)

    cluster["capacityProviders"] = data.get("capacityProviders", [])
    cluster["defaultCapacityProviderStrategy"] = _service_strategy(data.get("defaultCapacityProviderStrategy")) or []

    return json_response({"cluster": cluster})


def _update_cluster(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    cluster = _clusters.get(cluster_name)
    if not cluster:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)

    if "configuration" in data:
        cluster["configuration"] = data["configuration"]
    if "settings" in data:
        cluster["settings"] = data["settings"]
    if "serviceConnectDefaults" in data:
        cluster["serviceConnectDefaults"] = data["serviceConnectDefaults"]

    return json_response({"cluster": cluster})


def _update_cluster_settings(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    cluster = _clusters.get(cluster_name)
    if not cluster:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)

    settings = data.get("settings", [])
    if settings:
        cluster["settings"] = settings

    return json_response({"cluster": cluster})


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _resolve_cluster_name(ref):
    if not ref:
        return "default"
    if ref.startswith("arn:"):
        return _ecs_single_resource_tail(ref, "cluster")
    if "/" in ref:
        return ref.split("/")[-1]
    return ref


def _resolve_service_ref(ref):
    if not ref:
        return "", None
    if ref.startswith("arn:"):
        service_tail = _ecs_resource_tail(ref, "service")
        if service_tail is None:
            return None
        parts = service_tail.split("/")
        if len(parts) == 1:
            service_name = parts[0]
            service_cluster_name = None
        elif len(parts) == 2:
            service_cluster_name, service_name = parts
            if not service_cluster_name:
                return None
        else:
            return None
        if not service_name:
            return None
        return service_name, service_cluster_name
    if "/" in ref:
        return None
    return ref, None


def _resolve_td_key(ref):
    if not ref:
        return ""
    if ref.startswith("arn:"):
        ref = _ecs_single_resource_tail(ref, "task-definition")
        if ref is None:
            return None
    elif "task-definition/" in ref:
        ref = ref.split("task-definition/")[-1]
    if ":" not in ref:
        rev = _task_def_latest.get(ref)
        if rev is None:
            return ref
        return f"{ref}:{rev}"
    return ref


def _resolve_td_delete_key(ref):
    if not ref:
        return ""
    if ref.startswith("arn:"):
        ref = _ecs_single_resource_tail(ref, "task-definition")
        if ref is None:
            return None
    elif "task-definition/" in ref:
        ref = ref.split("task-definition/")[-1]
    if ":" not in ref:
        return None
    return ref


def _resolve_task(ref, cluster_name="default"):
    """Look up a task by full ARN or short ID, optionally scoped to a cluster."""
    if cluster_name is None:
        return None
    is_arn = ref.startswith("arn:")
    task_ref = _resolve_task_ref(ref)
    if task_ref is None:
        return None
    task_id, arn_cluster_name = task_ref
    if arn_cluster_name is not None and arn_cluster_name != cluster_name:
        return None
    cluster_arn = _arn(f"cluster/{cluster_name}")
    task = _tasks.get(ref)
    if task and task.get("clusterArn") == cluster_arn:
        return task
    for arn, t in _tasks.items():
        if t.get("clusterArn") != cluster_arn:
            continue
        if arn.endswith(f"/{task_id}") or arn.endswith(task_id):
            return t
    if is_arn:
        return None
    for arn, t in _tasks.items():
        if arn.endswith(f"/{task_id}") or arn.endswith(task_id):
            return t
    return None


def _cluster_name_from_arn(arn):
    if not arn:
        return ""
    if arn.startswith("arn:"):
        return _ecs_single_resource_tail(arn, "cluster") or ""
    return arn.split("/")[-1] if "/" in arn else arn


def _resolve_task_ref(ref):
    if not ref:
        return "", None
    if ref.startswith("arn:"):
        task_tail = _ecs_resource_tail(ref, "task")
        if task_tail is None:
            return None
        parts = task_tail.split("/")
        if len(parts) == 1:
            task_id = parts[0]
            task_cluster_name = None
        elif len(parts) == 2:
            task_cluster_name, task_id = parts
            if not task_cluster_name:
                return None
        else:
            return None
        if not task_id:
            return None
        return task_id, task_cluster_name
    if "/" in ref:
        return None
    return ref, None


def _resolve_capacity_provider_name(ref):
    if not ref:
        return ""
    if ref.startswith("arn:"):
        return _ecs_single_resource_tail(ref, "capacity-provider")
    if "/" in ref:
        return None
    return ref


def _ecs_resource_tail(ref, resource_type):
    try:
        spec = parse_arn(ref)
    except ArnParseError:
        return None
    if (
        spec.partition != "aws"
        or spec.service != "ecs"
        or spec.region != get_region()
        or spec.account_id != get_account_id()
    ):
        return None
    prefix = f"{resource_type}/"
    if not spec.resource.startswith(prefix):
        return None
    tail = spec.resource[len(prefix):]
    return tail or None


def _ecs_single_resource_tail(ref, resource_type):
    tail = _ecs_resource_tail(ref, resource_type)
    if tail is None or "/" in tail:
        return None
    return tail


def _sanitize(obj):
    """Project a stored record onto its wire shape.

    Drops internal keys (prefixed with _) and members with no value: AWS omits
    a member it has nothing for rather than sending an explicit null, and a
    task holds placeholders for the timestamps it has not reached yet
    (startedAt and the pull markers while it is PENDING, stoppedAt until it
    stops). boto3 discards a null member on the way in, so only a client that
    reads the wire sees the difference.
    """
    if isinstance(obj, dict):
        return {
            k: _sanitize(v) for k, v in obj.items()
            if not k.startswith("_") and v is not None
        }
    if isinstance(obj, list):
        return [_sanitize(i) for i in obj]
    return obj


# ---------------------------------------------------------------------------
# ListTaskDefinitionFamilies / DeleteTaskDefinitions
# ---------------------------------------------------------------------------

def _list_task_definition_families(data):
    family_prefix = data.get("familyPrefix", "")
    status_filter = data.get("status", "ACTIVE")
    families = set()
    for td in _task_defs.values():
        if status_filter and td.get("status") != status_filter:
            continue
        fam = td.get("family", "")
        if family_prefix and not fam.startswith(family_prefix):
            continue
        families.add(fam)
    return json_response({"families": sorted(families)})


def _delete_task_definitions(data):
    arns = data.get("taskDefinitions", [])
    failures = []
    task_definitions = []
    for arn in arns:
        key = _resolve_td_delete_key(arn)
        if key in _task_defs:
            _task_defs[key]["status"] = "DELETE_IN_PROGRESS"
            task_definitions.append(_task_defs[key])
        else:
            failures.append({"arn": arn, "reason": "TASK_DEFINITION_NOT_FOUND"})
    return json_response({"taskDefinitions": task_definitions, "failures": failures})


# ---------------------------------------------------------------------------
# ListServicesByNamespace
# ---------------------------------------------------------------------------

def _list_services_by_namespace(data):
    namespace = data.get("namespace", "")
    items = []
    for svc in _services.values():
        if namespace and svc.get("_namespace", "") != namespace:
            continue
        items.append({"serviceArn": svc["serviceArn"], "clusterArn": svc.get("clusterArn", "")})
    return json_response({"serviceArns": [s["serviceArn"] for s in items]})


# ---------------------------------------------------------------------------
# PutAccountSettingDefault / DeleteAccountSetting
# ---------------------------------------------------------------------------

def _put_account_setting_default(data):
    name = data.get("name", "")
    value = data.get("value", "")
    _account_settings[name] = value
    return json_response({"setting": {
        "name": name,
        "value": value,
        "principalArn": f"arn:aws:iam::{get_account_id()}:root",
        "type": "account",
    }})


def _delete_account_setting(data):
    name = data.get("name", "")
    _account_settings.pop(name, None)
    return json_response({"setting": {"name": name, "value": ""}})


# ---------------------------------------------------------------------------
# Attributes (PutAttributes / DeleteAttributes / ListAttributes)
# (state dict `_attributes` is declared at module top with the other
# state — see the comment there for why.)
# ---------------------------------------------------------------------------

def _put_attributes(data):
    attrs = data.get("attributes", [])
    for attr in attrs:
        target_id = attr.get("targetId", "")
        name = attr.get("name", "")
        _attributes[f"{target_id}:{name}"] = attr
    return json_response({"attributes": attrs})


def _delete_attributes(data):
    attrs = data.get("attributes", [])
    for attr in attrs:
        target_id = attr.get("targetId", "")
        name = attr.get("name", "")
        _attributes.pop(f"{target_id}:{name}", None)
    return json_response({"attributes": attrs})


def _list_attributes(data):
    target_type = data.get("targetType", "")
    attr_name = data.get("attributeName", "")
    results = []
    for attr in _attributes.values():
        if target_type and attr.get("targetType", "") != target_type:
            continue
        if attr_name and attr.get("name", "") != attr_name:
            continue
        results.append(attr)
    return json_response({"attributes": results})


# ---------------------------------------------------------------------------
# UpdateCapacityProvider
# ---------------------------------------------------------------------------

def _update_capacity_provider(data):
    name = _resolve_capacity_provider_name(data.get("name", ""))
    cp = _capacity_providers.get(name)
    if not cp:
        return error_response_json("ClientException", f"Capacity provider {name} not found", 400)
    auto_scaling = data.get("autoScalingGroupProvider")
    if auto_scaling and "autoScalingGroupProvider" in cp:
        cp["autoScalingGroupProvider"].update(auto_scaling)
    if data.get("managedInstancesProvider") and "managedInstancesProvider" in cp:
        cp["managedInstancesProvider"].update(data["managedInstancesProvider"])
    cp["updateStatus"] = "UPDATE_COMPLETE"
    return json_response({"capacityProvider": cp})


# ---------------------------------------------------------------------------
# ServiceDeployments
# ---------------------------------------------------------------------------

# Status values ListServiceDeployments accepts, in the order AWS lists them in its
# validation message (real AWS capture, us-east-1).
_SERVICE_DEPLOYMENT_STATUSES = (
    "IN_PROGRESS", "CREATED", "ROLLBACK_IN_PROGRESS", "STOPPED", "STOP_REQUESTED",
    "ROLLBACK_REQUESTED", "ROLLBACK_SUCCESSFUL", "PENDING", "ROLLBACK_FAILED",
    "SUCCESSFUL",
)


def _revision_id(deployment_id):
    return deployment_id.split("/", 1)[-1]


def _sync_service_deployments(svc):
    """Keep one service-deployment record per ECS deployment of a service.

    A service deployment outlives the deployment entry in DescribeServices, which
    is dropped once the old tasks drain, so the records are stored on the service
    (``_serviceDeployments``, oldest first) and brought up to date whenever a
    deployment is added or about to be dropped, and before they are read.
    """
    records = svc.setdefault("_serviceDeployments", [])
    by_deployment = {rec["deploymentId"]: rec for rec in records}
    service_arn = svc["serviceArn"]
    # Oldest first, so each new record can name the revision it replaces.
    for dep in reversed(svc.get("deployments", [])):
        rec = by_deployment.get(dep["id"])
        if rec is None:
            rec = {
                "deploymentId": dep["id"],
                "serviceDeploymentArn": service_arn.replace(":service/", ":service-deployment/", 1)
                + "/" + secrets.token_urlsafe(16)[:21],
                "createdAt": dep["createdAt"],
                "startedAt": dep["createdAt"],
                "status": "IN_PROGRESS",
                "sourceDeploymentId": records[-1]["deploymentId"] if records else None,
            }
            records.append(rec)
            by_deployment[dep["id"]] = rec
        rec["desiredCount"] = dep.get("desiredCount", 0)
        rec["runningCount"] = dep.get("runningCount", 0)
        rec["pendingCount"] = dep.get("pendingCount", 0)
        if dep.get("rolloutState") == "COMPLETED" and rec["status"] != "SUCCESSFUL":
            rec["status"] = "SUCCESSFUL"
            rec["finishedAt"] = dep.get("updatedAt") or _iso()
            rec["updatedAt"] = rec["finishedAt"]
        elif rec["status"] == "IN_PROGRESS":
            rec["updatedAt"] = dep.get("updatedAt") or rec["createdAt"]
    return records


def _revision_arn(svc, deployment_id):
    return (svc["serviceArn"].replace(":service/", ":service-revision/", 1)
            + "/" + _revision_id(deployment_id))


def _service_deployment_brief(svc, rec):
    brief = {
        "serviceDeploymentArn": rec["serviceDeploymentArn"],
        "serviceArn": svc["serviceArn"],
        "clusterArn": svc["clusterArn"],
        "createdAt": rec["createdAt"],
        "startedAt": rec["startedAt"],
        "finishedAt": rec.get("finishedAt"),
        "status": rec["status"],
        "targetServiceRevisionArn": _revision_arn(svc, rec["deploymentId"]),
    }
    return brief


def _service_revision_summary(svc, deployment_id, rec):
    return {
        "arn": _revision_arn(svc, deployment_id),
        "requestedTaskCount": rec["desiredCount"],
        "runningTaskCount": rec["runningCount"],
        "pendingTaskCount": rec["pendingCount"],
    }


def _service_deployment_detail(svc, rec, records):
    detail = _service_deployment_brief(svc, rec)
    del detail["targetServiceRevisionArn"]
    detail["updatedAt"] = rec["updatedAt"]
    detail["targetServiceRevision"] = _service_revision_summary(svc, rec["deploymentId"], rec)
    source = next((r for r in records if r["deploymentId"] == rec.get("sourceDeploymentId")), None)
    if source is not None:
        detail["sourceServiceRevisions"] = [
            _service_revision_summary(svc, source["deploymentId"], source)]
    return detail


def _epoch(iso):
    from datetime import datetime
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def _list_service_deployments(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None or cluster_name not in _clusters:
        return error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    svc_ref = _resolve_service_ref(data.get("service", ""))
    if svc_ref is None or not svc_ref[0] or svc_ref[1] not in (None, cluster_name):
        return error_response_json("ServiceNotFoundException", "Service not found.", 400)
    svc = _services.get(f"{cluster_name}/{svc_ref[0]}")
    if not svc:
        return error_response_json("ServiceNotFoundException", "Service not found.", 400)

    statuses = data.get("status") or []
    invalid = [st for st in statuses if st not in _SERVICE_DEPLOYMENT_STATUSES]
    if invalid:
        return error_response_json(
            "InvalidParameterException",
            f"1 validation error detected: Value '[{', '.join(invalid)}]' at 'statusFilter' "
            "failed to satisfy constraint: Member must satisfy constraint: "
            f"[Member must satisfy enum value set: [{', '.join(_SERVICE_DEPLOYMENT_STATUSES)}]]",
            400)
    created = data.get("createdAt") or {}
    after, before = created.get("after"), created.get("before")

    with resource_lock("ecs-service", f"{cluster_name}/{svc['serviceName']}"):
        records = _sync_service_deployments(svc)
        briefs = []
        for rec in reversed(records):  # newest first
            created_at = _epoch(rec["createdAt"])
            if statuses and rec["status"] not in statuses:
                continue
            if after is not None and created_at < after:
                continue
            if before is not None and created_at > before:
                continue
            briefs.append(_service_deployment_brief(svc, rec))
    return json_response({"serviceDeployments": _sanitize(briefs)})


def _describe_service_deployments(data):
    arns = data.get("serviceDeploymentArns") or []
    if not arns:
        return error_response_json(
            "InvalidParameterException", "The Service ARN provided is invalid.", 400)
    found = []
    for arn in arns:
        tail = _ecs_resource_tail(arn, "service-deployment") if isinstance(arn, str) else None
        parts = tail.split("/") if tail else []
        if len(parts) != 3 or not all(parts):
            return error_response_json(
                "InvalidParameterException", "The Service ARN provided is invalid.", 400)
        cluster_name, service_name, _dep_id = parts
        svc = _services.get(f"{cluster_name}/{service_name}")
        rec = None
        if svc:
            rec = next((r for r in _sync_service_deployments(svc)
                        if r["serviceDeploymentArn"] == arn), None)
        if rec is None:
            return error_response_json(
                "InvalidParameterException", "The ServiceDeployment ARN is invalid.", 400)
        found.append((svc, rec))
    deployments = [
        _service_deployment_detail(svc, rec, svc["_serviceDeployments"]) for svc, rec in found]
    return json_response({"serviceDeployments": _sanitize(deployments), "failures": []})


def _describe_service_revisions(data):
    return json_response({"serviceRevisions": []})


# ---------------------------------------------------------------------------
# Agent stubs
# ---------------------------------------------------------------------------

def _submit_task_state_change(data):
    return json_response({"acknowledgment": "ACCEPT"})


def _submit_container_state_change(data):
    return json_response({"acknowledgment": "ACCEPT"})


def _submit_attachment_state_changes(data):
    return json_response({"acknowledgment": "ACCEPT"})


def _discover_poll_endpoint(data):
    endpoint = f"http://{_MINISTACK_HOST}:{_GATEWAY_PORT}"
    return json_response({"endpoint": endpoint, "telemetryEndpoint": endpoint})


# ---------------------------------------------------------------------------
# Task protection stubs
# ---------------------------------------------------------------------------

def _task_protection_view(task):
    protection = task.get("_protection") or {}
    expires = protection.get("expirationDate")
    if expires is not None and expires <= int(time.time()):
        protection = {}
    view = {"taskArn": task["taskArn"], "protectionEnabled": bool(protection)}
    if protection:
        view["expirationDate"] = expires
    return view


def _task_protection_targets(data):
    cluster_name = _resolve_cluster_name(data.get("cluster", "default"))
    if cluster_name is None or cluster_name not in _clusters:
        return None, error_response_json("ClusterNotFoundException", "Cluster not found.", 400)
    found, failures = [], []
    for ref in data.get("tasks") or []:
        task = _resolve_task(ref, cluster_name)
        if task and str(task.get("group", "")).startswith("service:"):
            found.append(task)
        else:
            arn = task["taskArn"] if task else ref if ref.startswith("arn:") else \
                _arn(f"task/{cluster_name}/{ref}")
            failures.append({"arn": arn, "reason": "TASK_NOT_VALID" if task else "MISSING"})
    return (found, failures), None


def _update_task_protection(data):
    targets, err = _task_protection_targets(data)
    if err:
        return err
    found, failures = targets
    for task in found:
        if data.get("protectionEnabled"):
            minutes = data.get("expiresInMinutes") or 120
            task["_protection"] = {"expirationDate": int(time.time()) + int(minutes) * 60}
        else:
            task.pop("_protection", None)
    return json_response({"protectedTasks": [_task_protection_view(t) for t in found],
                          "failures": failures})


def _get_task_protection(data):
    targets, err = _task_protection_targets(data)
    if err:
        return err
    found, failures = targets
    return json_response({"protectedTasks": [_task_protection_view(t) for t in found],
                          "failures": failures})


# ---------------------------------------------------------------------------
# Container instances (stub — MiniStack runs tasks as Docker containers
# directly, there are no EC2 container instances to register)
# ---------------------------------------------------------------------------

def _list_container_instances(data):
    return json_response({"containerInstanceArns": []})


def _describe_container_instances(data):
    return json_response({"containerInstances": [], "failures": []})


# ---------------------------------------------------------------------------
# Action map (X-Amz-Target dispatch)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Gateways, gateway routes and Express gateway services. A gateway is a
# host-shared ALB; each route and Express service is a host-header rule on it.
# ---------------------------------------------------------------------------

_gateways = AccountRegionScopedDict()      # gateway arn -> record
_tokens = AccountRegionScopedDict()        # clientToken -> gateway arn
_associations = AccountRegionScopedDict()  # "gatewayArn|clusterArn" -> record
_routes = AccountRegionScopedDict()        # route arn -> record
_express = AccountRegionScopedDict()       # service arn -> record

_NO_GATEWAY = "You are not authorized to perform this operation on the specified gateway, or it does not exist."
_GATEWAY_STATUSES = ("ACTIVE", "UPDATE_IN_PROGRESS", "UPDATE_COMPLETE", "UPDATE_FAILED", "DELETED")
_ROUTE_STATUSES = ("ACTIVE", "CREATE_IN_PROGRESS", "CREATE_FAILED", "UPDATE_IN_PROGRESS",
                   "UPDATE_FAILED", "DELETE_IN_PROGRESS", "DELETE_FAILED")
_HTTP_DESYNC = ("monitor", "defensive", "strictest")
_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*$")
_ROUTE_ARN_RE = re.compile(r"^arn:aws[a-z-]*:ecs:[a-z0-9-]+:\d{12}:gateway-route/[^/]+/[^/]+/[^/]+$")
_FARGATE_CPU = ("256", "512", "1024", "2048", "4096", "8192", "16384")
_RULE_PRIORITY = 44990


def _invalid(message):
    return error_response_json("InvalidParameterException", message)


def _gateway_reset():
    _gateways.clear()
    _tokens.clear()
    _associations.clear()
    _routes.clear()
    _express.clear()


def _gateway_state():
    return {"gateways": copy.deepcopy(_gateways), "tokens": copy.deepcopy(_tokens),
            "associations": copy.deepcopy(_associations), "routes": copy.deepcopy(_routes),
            "express": copy.deepcopy(_express)}


def _gateway_load_state(data):
    if not data:
        return
    _gateways.update(data.get("gateways", {}))
    _tokens.update(data.get("tokens", {}))
    _associations.update(data.get("associations", {}))
    _routes.update(data.get("routes", {}))
    _express.update(data.get("express", {}))


# ---------------------------------------------------------------------------
# Paging
# ---------------------------------------------------------------------------

def _page(items, data, token_code="ClientException", max_check=True):
    max_results = data.get("maxResults")
    if max_check and max_results is not None and not 1 <= int(max_results) <= 100:
        return None, None, error_response_json("ClientException", "maxResults must be between 1 and 100")
    start = 0
    token = data.get("nextToken")
    if token:
        try:
            start = int(json.loads(base64.urlsafe_b64decode(token.encode()))["o"])
        except Exception:
            return None, None, error_response_json(token_code, "Invalid nextToken")
    size = int(max_results) if max_results else 100
    page = items[start:start + size]
    nxt = None
    if start + size < len(items):
        nxt = base64.urlsafe_b64encode(json.dumps({"o": start + size}).encode()).decode()
    return page, nxt, None


def _with_token(body, nxt):
    if nxt:
        body["nextToken"] = nxt
    return json_response(body)


# ---------------------------------------------------------------------------
# Gateway lookup
# ---------------------------------------------------------------------------

def _find_gateway(ref):
    """(record, missing_by_arn): record is None when the gateway does not exist."""
    ref = ref or ""
    if ref.startswith("arn:"):
        return _gateways.get(ref), True
    for gw in _gateways.values():
        if gw["name"] == ref:
            return gw, False
    return None, False


def _gateway_or_error(ref, by_arn_error):
    gw, by_arn = _find_gateway(ref)
    if gw:
        return gw, None
    if not by_arn:
        return None, error_response_json("AccessDeniedException", _NO_GATEWAY)
    return None, by_arn_error(ref)


def _gateway_not_found(ref):
    return error_response_json("GatewayNotFoundException", f"Gateway not found: {ref}")


def _cluster(ref):
    """(cluster name, cluster record) or (name, None) when it does not exist."""
    name = _resolve_cluster_name(ref or "default")
    return name, _clusters.get(name) if name else None


def _gateway_view(gw):
    out = {k: copy.deepcopy(v) for k, v in gw.items() if not k.startswith("_")}
    out["tags"] = copy.deepcopy(_tags.get(gw["gatewayArn"], []))
    return out


def _gateway_summary(gw, status=None):
    return {"gatewayArn": gw["gatewayArn"], "name": gw["name"], "status": status or gw["status"]}


def _validate_shared(shared):
    if "maxAlbCount" in shared and int(shared["maxAlbCount"]) < 1:
        return _invalid(f"maxAlbCount must be at least 1, got {shared['maxAlbCount']}")
    if "httpDesync" in shared and shared["httpDesync"] not in _HTTP_DESYNC:
        return _invalid(f"Invalid httpDesync '{shared['httpDesync']}'. Valid values are: [monitor, defensive, strictest]")
    return None


def _subnet_records(subnets):
    """The EC2 records of the subnets, or None when any subnet is unknown here."""
    from ministack.services import ec2
    records = [ec2._subnets.get(sid) for sid in subnets or []]
    return None if None in records else records


# ---------------------------------------------------------------------------
# Gateways
# ---------------------------------------------------------------------------

def create_gateway(data):
    cfg = data.get("configuration")
    if cfg is None:
        return error_response_json("ServerException", "Service Unavailable. Please try again later.", 500)
    shared = cfg.get("hostSharedAlb") if isinstance(cfg, dict) else None
    if not isinstance(shared, dict):
        return _invalid("configuration.hostSharedAlb is required; HOST_SHARED_ALB is the only supported configuration type")
    name = data.get("name") or ""
    if len(name) > 255:
        return _invalid("gatewayName must not exceed 255 characters")
    if not _NAME_RE.match(name):
        return _invalid("gatewayName must start with a letter and contain only alphanumeric characters, hyphens, and underscores")
    tags = data.get("tags") or []
    if len(tags) > 49:
        return _invalid(f"Number of tags must be less than or equal to 49, but {len(tags)} were provided")
    protocol, port = shared.get("protocol", "HTTPS"), shared.get("port", 443)
    if (protocol, port) != ("HTTPS", 443):
        return _invalid(f"Only HTTPS on port 443 is currently supported, got protocol '{protocol}', port {port}")
    err = _validate_shared(shared)
    if err:
        return err
    network = shared.get("networkConfiguration") or {}
    subnets = list(network.get("subnets") or [])
    records = _subnet_records(subnets)
    zones = [r.get("AvailabilityZone") for r in records or []]
    if records is not None and len(set(zones)) == 1:
        return _invalid("At least two subnets in two different Availability Zones must be specified, "
                        f"but the provided subnets are in only one: '{zones[0]}'")

    token = data.get("clientToken")
    if token and token in _tokens and _tokens[token] in _gateways:
        return json_response(_gateway_summary(_gateways[_tokens[token]]))
    existing, _ = _find_gateway(name)
    if existing:
        return _invalid("The provided clientToken is not idempotent with a previous request. "
                        f"A gateway with name {name} already exists. Resource: {existing['gatewayArn']}")

    arn = _arn(f"gateway/{name}/{uuid.uuid4()}")
    now = _iso()
    net = {}
    if network.get("inboundSecurityGroup"):
        net["inboundSecurityGroup"] = network["inboundSecurityGroup"]
    net["subnets"] = subnets
    net["ipAddressType"] = network.get("ipAddressType", "ipv4")
    scheme = shared.get("scheme", "internet-facing")
    alb = {"networkConfiguration": net, "scheme": scheme}
    for field in ("accessLogs", "webACLArn"):
        if shared.get(field):
            alb[field] = shared[field]
    alb.update({"port": 443, "protocol": "HTTPS", "maxAlbCount": int(shared.get("maxAlbCount", 10)),
                "currentAlbCount": 0, "httpDesync": shared.get("httpDesync", "defensive")})
    if shared.get("testTrafficRules"):
        alb["testTrafficRules"] = shared["testTrafficRules"]
    gw = {
        "gatewayArn": arn,
        "name": name,
        "status": "ACTIVE",
        "infrastructureRoleArn": data.get("infrastructureRoleArn"),
        "deletionProtection": data.get("deletionProtection", True),
        "configuration": {"hostSharedAlb": alb},
        "accessType": "PRIVATE" if scheme == "internal" else "PUBLIC",
        "propagateTags": data.get("propagateTags", "GATEWAY"),
        "createdAt": now,
        "updatedAt": now,
    }
    _gateways[arn] = gw
    if token:
        _tokens[token] = arn
    if tags:
        _tags[arn] = list(tags)
    return json_response(_gateway_summary(gw))


def describe_gateway(data):
    ref = data.get("gateway", "")
    gw, err = _gateway_or_error(ref, lambda r: error_response_json(
        "ClientException", f"No gateway found with name {r.split('/')[1] if r.count('/') >= 2 else r} "
                           f"for account {get_account_id()}"))
    if err:
        return err
    return json_response({"gateway": _gateway_view(gw)})


def update_gateway(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    if not (data.get("infrastructureRoleArn") or "").strip():
        return _invalid("infrastructureRoleArn is required and cannot be blank")
    cfg = data.get("configuration")
    if cfg is None:
        return _invalid("configuration is required")
    shared = cfg.get("hostSharedAlb") if isinstance(cfg, dict) else None
    if not isinstance(shared, dict):
        return _invalid("configuration.hostSharedAlb is required; HOST_SHARED_ALB is the only supported configuration type")
    err = _validate_shared(shared)
    if err:
        return err
    # Every updatable member is replaced; one left out returns to its default.
    alb = gw["configuration"]["hostSharedAlb"]
    net = alb["networkConfiguration"]
    inbound = (shared.get("networkConfiguration") or {}).get("inboundSecurityGroup")
    alb["networkConfiguration"] = {**({"inboundSecurityGroup": inbound} if inbound else {}),
                                   "subnets": net.get("subnets", []), "ipAddressType": net.get("ipAddressType", "ipv4")}
    for field in ("accessLogs", "webACLArn", "testTrafficRules"):
        if shared.get(field):
            alb[field] = shared[field]
        else:
            alb.pop(field, None)
    alb["maxAlbCount"] = int(shared.get("maxAlbCount", 10))
    alb["httpDesync"] = shared.get("httpDesync", "defensive")
    gw["infrastructureRoleArn"] = data["infrastructureRoleArn"]
    if "deletionProtection" in data:
        gw["deletionProtection"] = bool(data["deletionProtection"])
    gw["propagateTags"] = data.get("propagateTags", "GATEWAY")
    gw["status"] = "UPDATE_COMPLETE"
    gw["updatedAt"] = _iso()
    return json_response(_gateway_summary(gw, "UPDATE_IN_PROGRESS"))


def delete_gateway(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    if gw.get("deletionProtection"):
        return error_response_json("ClientException", "Gateway has deletion protection enabled. Disable it before deleting.")
    if any(a["gatewayArn"] == gw["gatewayArn"] for a in _associations.values()):
        return error_response_json("ClientException", "Cannot delete gateway with active cluster associations. Disassociate all clusters first.")
    _teardown_gateway_alb(gw)
    _gateways.pop(gw["gatewayArn"], None)
    for token, arn in list(_tokens.items()):
        if arn == gw["gatewayArn"]:
            _tokens.pop(token, None)
    _tags.pop(gw["gatewayArn"], None)
    return json_response(_gateway_summary(gw, "DELETED"))


def list_gateways(data):
    names = data.get("names") or []
    if len(names) > 10:
        return _invalid("Names filter exceeds maximum length of 10")
    statuses = data.get("status") or []
    for s in statuses:
        if s not in _GATEWAY_STATUSES:
            return error_response_json("ClientException", f"Invalid status filter value: {s}")
    items = sorted(_gateways.values(), key=lambda g: g["createdAt"])
    if names:
        items = [g for g in items if g["name"] in names or g["gatewayArn"] in names]
    if statuses:
        items = [g for g in items if g["status"] in statuses]
    page, nxt, err = _page(items, data)
    if err:
        return err
    return _with_token({"gateways": [{**_gateway_summary(g), "createdAt": g["createdAt"]} for g in page]}, nxt)


def describe_gateway_resources(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), lambda r: error_response_json(
        "ServerException", "Service Unavailable. Please try again later.", 500))
    if err:
        return err
    resources = []
    lb = gw.get("_alb")
    if lb:
        resources.append({"loadBalancerArn": lb["loadBalancerArn"], "listenerArn": lb["listenerArn"],
                          "gatewayRouteArns": [r["gatewayRouteArn"] for r in _routes.values()
                                               if r["gatewayArn"] == gw["gatewayArn"]]})
    page, nxt, err = _page(resources, data, token_code="InvalidParameterException", max_check=False)
    if err:
        return err
    return _with_token({"gatewayResources": {"gatewayArn": gw["gatewayArn"], "resources": {"hostSharedAlb": page}}}, nxt)


# ---------------------------------------------------------------------------
# Cluster associations
# ---------------------------------------------------------------------------

def _assoc_key(gateway_arn, cluster_arn):
    return f"{gateway_arn}|{cluster_arn}"


def associate_gateway_with_cluster(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    cluster_name, cluster = _cluster(data.get("cluster"))
    if not cluster:
        return error_response_json("ClusterNotFoundException", "Cluster not found.")
    key = _assoc_key(gw["gatewayArn"], cluster["clusterArn"])
    if key not in _associations:
        _associations[key] = {"gatewayArn": gw["gatewayArn"], "clusterArn": cluster["clusterArn"], "status": "ACTIVE"}
        _sync_cluster_routes(cluster_name)
    return json_response(dict(_associations[key]))


def disassociate_gateway_from_cluster(data):
    gw, err = _gateway_or_error(data.get("gateway", ""), _gateway_not_found)
    if err:
        return err
    cluster_name, cluster = _cluster(data.get("cluster"))
    cluster_arn = cluster["clusterArn"] if cluster else _arn(f"cluster/{cluster_name or data.get('cluster')}")
    key = _assoc_key(gw["gatewayArn"], cluster_arn)
    if key not in _associations:
        return json_response({"gatewayArn": gw["gatewayArn"], "clusterArn": cluster_arn, "status": "INACTIVE"})
    _associations.pop(key)
    had_routes = any(r["gatewayArn"] == gw["gatewayArn"] and r["clusterArn"] == cluster_arn for r in _routes.values())
    _sync_cluster_routes(cluster_name)
    return json_response({"gatewayArn": gw["gatewayArn"], "clusterArn": cluster_arn,
                          "status": "DISASSOCIATING" if had_routes else "INACTIVE"})


def list_gateway_cluster_associations(data):
    items = list(_associations.values())
    if data.get("gateway"):
        gw, err = _gateway_or_error(data["gateway"], lambda r: error_response_json("AccessDeniedException", _NO_GATEWAY))
        if err:
            return err
        items = [a for a in items if a["gatewayArn"] == gw["gatewayArn"]]
    if data.get("cluster"):
        _name, cluster = _cluster(data["cluster"])
        items = [a for a in items if cluster and a["clusterArn"] == cluster["clusterArn"]]
    if data.get("status"):
        items = [a for a in items if a["status"] in data["status"]]
    page, nxt, err = _page(items, data)
    if err:
        return err
    return _with_token({"gatewayClusterAssociations": [dict(a) for a in page]}, nxt)


# ---------------------------------------------------------------------------
# Gateway routes (CreateService / UpdateService gatewayConnectors)
# ---------------------------------------------------------------------------

def validate_connectors(cluster_arn, task_def, connectors):
    """The error CreateService / UpdateService answers for these gatewayConnectors, or None."""
    if not connectors:
        return None
    if not any(a["clusterArn"] == cluster_arn and a["status"] == "ACTIVE" for a in _associations.values()):
        return _invalid(f"gatewayConnectors were specified but no gateways are associated with cluster {cluster_arn}")
    names = {pm.get("name") for c in (task_def or {}).get("containerDefinitions", [])
             for pm in c.get("portMappings", []) if pm.get("name")}
    for connector in connectors:
        if connector.get("portName") not in names:
            return _invalid(f"portName '{connector.get('portName')}' not found in task definition portMappings")
    return None


def _container_port(svc, port_name):
    td = _task_defs.get(_resolve_td_key(svc.get("taskDefinition", "")) or "", {})
    for c in td.get("containerDefinitions", []):
        for pm in c.get("portMappings", []):
            if pm.get("name") == port_name:
                return int(pm.get("containerPort", 80))
    return 80


def _url_prefix(name):
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())[:2] or "sv"


def _sync_cluster_routes(cluster_name):
    for key, svc in list(_services.items()):
        if key.startswith(f"{cluster_name}/") and svc.get("_gateway_connectors") is not None:
            sync_service_routes(cluster_name, svc)


def sync_service_routes(cluster_name, svc):
    """Bring the service's gateway routes in line with its connectors and the cluster's gateways."""
    connectors = (svc.get("_gateway_connectors") or []) if svc.get("status") == "ACTIVE" else []
    gateways = [a["gatewayArn"] for a in _associations.values()
                if a["clusterArn"] == svc["clusterArn"] and a["status"] == "ACTIVE" and a["gatewayArn"] in _gateways]
    wanted = {(g, c["portName"]) for g in gateways for c in connectors}
    have = {(r["gatewayArn"], r["serviceContainerPortName"]): r for r in _routes.values()
            if r["serviceArn"] == svc["serviceArn"]}
    for key, route in have.items():
        if key not in wanted:
            _remove_route(svc, route)
    for gateway_arn, port_name in sorted(wanted - set(have)):
        _add_route(svc, _gateways[gateway_arn], port_name)
    _sync_service_targets(cluster_name, svc)


def _add_route(svc, gw, port_name):
    lb = _ensure_gateway_alb(gw)
    host = f"{_url_prefix(svc['serviceName'])}-{uuid.uuid4().hex}.ecs.{get_region()}.on.aws"
    port = _container_port(svc, port_name)
    tg_arn = _alb_target_group(gw["configuration"]["hostSharedAlb"]["networkConfiguration"]["subnets"], port)
    rule_arn = _alb_rule(lb["listenerArn"], _free_rule_priority(lb["listenerArn"]), host, tg_arn)
    route_arn = _arn(f"gateway-route/{gw['name']}/{gw['gatewayArn'].rsplit('/', 1)[1]}/{uuid.uuid4()}")
    _routes[route_arn] = {
        "gatewayRouteArn": route_arn,
        "gatewayArn": gw["gatewayArn"],
        "clusterArn": svc["clusterArn"],
        "serviceArn": svc["serviceArn"],
        "serviceContainerPortName": port_name,
        "status": "ACTIVE",
        "_serviceUrl": f"https://{host}",
        "_listenerRuleArn": rule_arn,
        "_targetGroupArn": tg_arn,
    }
    svc.setdefault("_gateway_lbs", []).append({"targetGroupArn": tg_arn, "containerPort": port})


def _remove_route(svc, route):
    from ministack.services import alb
    _routes.pop(route["gatewayRouteArn"], None)
    svc["_gateway_lbs"] = [lb for lb in svc.get("_gateway_lbs") or [] if lb["targetGroupArn"] != route["_targetGroupArn"]]
    alb._delete_rule({"RuleArn": route["_listenerRuleArn"]})
    alb._delete_tg({"TargetGroupArn": route["_targetGroupArn"]})
    gw = _gateways.get(route["gatewayArn"])
    if gw and not any(r["gatewayArn"] == gw["gatewayArn"] for r in _routes.values()):
        _teardown_gateway_alb(gw)


def _route_summary(route):
    return {k: v for k, v in route.items() if not k.startswith("_")}


def list_gateway_routes(data):
    statuses = data.get("status") or []
    for s in statuses:
        if s not in _ROUTE_STATUSES:
            return error_response_json("ClientException", f"Invalid status filter value: {s}")
    items = list(_routes.values())
    if data.get("gateway"):
        gw, err = _gateway_or_error(data["gateway"], _gateway_not_found)
        if err:
            return err
        items = [r for r in items if r["gatewayArn"] == gw["gatewayArn"]]
    if data.get("cluster"):
        _name, cluster = _cluster(data["cluster"])
        items = [r for r in items if cluster and r["clusterArn"] == cluster["clusterArn"]]
    if data.get("service"):
        ref = data["service"]
        items = [r for r in items if r["serviceArn"] == ref or r["serviceArn"].rsplit("/", 1)[1] == ref]
    if data.get("serviceContainerPortName"):
        items = [r for r in items if r["serviceContainerPortName"] == data["serviceContainerPortName"]]
    if statuses:
        items = [r for r in items if r["status"] in statuses]
    page, nxt, err = _page(items, data)
    if err:
        return err
    return _with_token({"gatewayRoutes": [_route_summary(r) for r in page]}, nxt)


def describe_gateway_route(data):
    arn = data.get("gatewayRouteArn") or ""
    if not _ROUTE_ARN_RE.match(arn):
        return _invalid("The gateway route ARN is invalid")
    route = _routes.get(arn)
    if not route:
        return error_response_json("ResourceNotFoundException", "Gateway route not found.")
    gw = _gateways.get(route["gatewayArn"]) or {}
    lb = gw.get("_alb") or {}
    return json_response({"gatewayRoute": {
        "gatewayRouteArn": arn,
        "serviceArn": route["serviceArn"],
        "serviceContainerPortName": route["serviceContainerPortName"],
        "status": route["status"],
        "serviceUrl": route["_serviceUrl"],
        "resources": {"hostSharedAlb": [{"loadBalancerArn": lb.get("loadBalancerArn"),
                                         "listenerArn": lb.get("listenerArn"),
                                         "listenerRuleArn": route["_listenerRuleArn"]}]},
    }})


# ---------------------------------------------------------------------------
# Load balancer plumbing (built in the ALB emulator)
# ---------------------------------------------------------------------------

def _vpc_of(subnets):
    from ministack.services import ec2
    return next((r["VpcId"] for r in (ec2._subnets.get(sid) for sid in subnets or []) if r and r.get("VpcId")), None)


def _alb_create(name, scheme, ip_type, subnets, tags):
    from ministack.services import alb
    params = {"Name": name, "Type": "application", "Scheme": scheme, "IpAddressType": ip_type}
    vpc = _vpc_of(subnets)
    if vpc:
        params["VpcId"] = vpc
    for i, sid in enumerate(subnets or [], 1):
        params[f"Subnets.member.{i}"] = sid
    for i, (k, v) in enumerate(tags, 1):
        params[f"Tags.member.{i}.Key"] = k
        params[f"Tags.member.{i}.Value"] = v
    alb._create_lb(params)
    lb_arn = next(lb["LoadBalancerArn"] for lb in alb._lbs.values() if lb["LoadBalancerName"] == name)
    alb._create_listener({
        "LoadBalancerArn": lb_arn, "Protocol": "HTTPS", "Port": "443",
        "DefaultActions.member.1.Type": "fixed-response",
        "DefaultActions.member.1.FixedResponseConfig.StatusCode": "404",
        "DefaultActions.member.1.FixedResponseConfig.ContentType": "text/plain",
        "DefaultActions.member.1.FixedResponseConfig.MessageBody": "Not Found",
    })
    listener_arn = next(l["ListenerArn"] for l in alb._listeners.values() if l["LoadBalancerArn"] == lb_arn)
    return {"loadBalancerArn": lb_arn, "listenerArn": listener_arn}


def _alb_target_group(subnets, port):
    from ministack.services import alb
    name = f"ecs-gateway-tg-{secrets.token_hex(9)[:17]}"
    params = {"Name": name, "Protocol": "HTTP", "Port": str(port), "TargetType": "ip"}
    vpc = _vpc_of(subnets)
    if vpc:
        params["VpcId"] = vpc
    alb._create_tg(params)
    return next(tg["TargetGroupArn"] for tg in alb._tgs.values() if tg["TargetGroupName"] == name)


def _free_rule_priority(listener_arn):
    from ministack.services import alb
    used = {r["Priority"] for r in alb._rules.values() if r.get("ListenerArn") == listener_arn}
    return next(p for p in range(_RULE_PRIORITY, 0, -1) if str(p) not in used)


def _alb_rule(listener_arn, priority, host, tg_arn):
    from ministack.services import alb
    before = {r["RuleArn"] for r in alb._rules.values()}
    alb._create_rule({
        "ListenerArn": listener_arn, "Priority": str(priority),
        "Conditions.member.1.Field": "host-header",
        "Conditions.member.1.Values.member.1": host,
        "Actions.member.1.Type": "forward",
        "Actions.member.1.TargetGroupArn": tg_arn,
    })
    return next(r["RuleArn"] for r in alb._rules.values() if r["RuleArn"] not in before)


def _alb_delete(lb):
    from ministack.services import alb
    listener_arn = lb.get("listenerArn")
    for rule_arn in [r["RuleArn"] for r in alb._rules.values() if r.get("ListenerArn") == listener_arn]:
        alb._rules.pop(rule_arn, None)
        alb._tags.pop(rule_arn, None)
    alb._delete_listener({"ListenerArn": listener_arn})
    alb._delete_lb({"LoadBalancerArn": lb["loadBalancerArn"]})


def _ensure_gateway_alb(gw):
    if gw.get("_alb"):
        return gw["_alb"]
    alb_cfg = gw["configuration"]["hostSharedAlb"]
    tags = [("aws:ecs:gateway-arn", gw["gatewayArn"]), ("AmazonECSManaged", "true")]
    if gw.get("propagateTags") == "GATEWAY":
        tags += [(t["key"], t["value"]) for t in _tags.get(gw["gatewayArn"], [])]
    gw["_alb"] = _alb_create(f"ecs-gateway-alb-{str(uuid.uuid4())[:16]}", alb_cfg["scheme"],
                             alb_cfg["networkConfiguration"].get("ipAddressType", "ipv4"),
                             alb_cfg["networkConfiguration"].get("subnets"), tags)
    alb_cfg["currentAlbCount"] = 1
    return gw["_alb"]


def _teardown_gateway_alb(gw):
    lb = gw.pop("_alb", None)
    if lb:
        _alb_delete(lb)
    gw["configuration"]["hostSharedAlb"]["currentAlbCount"] = 0


# ---------------------------------------------------------------------------
# Express gateway services
# ---------------------------------------------------------------------------

def _service_arn_error(arn):
    if not (arn or "").startswith("arn:"):
        return _invalid(f"ServiceArn is not valid: ARNs must start with 'arn:': {arn}")
    return None


def _cpu_error(cpu):
    if cpu is None or str(cpu) in _FARGATE_CPU:
        return None
    try:
        return _invalid(f"Invalid vCPU {float(cpu) / 1024}")
    except (TypeError, ValueError):
        return _invalid(f"Invalid vCPU {cpu}")


def _express_task_definition(rec, cfg):
    container = cfg["primaryContainer"]
    logs = container.get("awsLogsConfiguration") or {}
    cdef = {
        "name": "Main",
        "image": container["image"],
        "essential": True,
        "portMappings": [{"name": "http", "containerPort": container.get("containerPort", 80), "protocol": "tcp"}],
        "environment": container.get("environment") or [],
        "logConfiguration": {"logDriver": "awslogs", "options": {
            "awslogs-group": logs.get("logGroup"), "awslogs-region": get_region(),
            "awslogs-stream-prefix": logs.get("logStreamPrefix", "ecs")}},
    }
    for field in ("command", "secrets", "repositoryCredentials"):
        if container.get(field):
            cdef[field] = container[field]
    td = {
        "family": f"{rec['_clusterName']}-{rec['serviceName']}",
        "requiresCompatibilities": ["FARGATE"],
        "networkMode": "awsvpc",
        "cpu": cfg["cpu"],
        "memory": cfg["memory"],
        "runtimePlatform": {"cpuArchitecture": cfg["cpuArchitecture"], "operatingSystemFamily": "LINUX"},
        "containerDefinitions": [cdef],
    }
    if cfg.get("executionRoleArn"):
        td["executionRoleArn"] = cfg["executionRoleArn"]
    if cfg.get("taskRoleArn"):
        td["taskRoleArn"] = cfg["taskRoleArn"]
    status, _h, body = _register_task_definition(td)
    return json.loads(body)["taskDefinition"]["taskDefinitionArn"]


def _express_revision_arn(rec, svc):
    deployment = (svc.get("deployments") or [{}])[0].get("id", "")
    rid = "".join(ch for ch in deployment.split("/")[-1] if ch.isdigit()) or str(secrets.randbits(62))
    return _arn(f"service-revision/{rec['_clusterName']}/{rec['serviceName']}/{rid}")


def _express_primary(given, default_logs):
    primary = {"image": given["image"], "containerPort": given.get("containerPort", 80),
               "awsLogsConfiguration": given.get("awsLogsConfiguration") or default_logs}
    for field in ("repositoryCredentials", "command", "environment", "secrets"):
        if given.get(field):
            primary[field] = given[field]
    return primary


def _express_view(rec, include_tags):
    out = {"cluster": rec["cluster"], "serviceName": rec["serviceName"], "serviceArn": rec["serviceArn"]}
    if rec["status"]["statusCode"] == "ACTIVE":
        out["infrastructureRoleArn"] = rec["infrastructureRoleArn"]
    out["status"] = dict(rec["status"])
    out["activeConfigurations"] = copy.deepcopy(rec["activeConfigurations"])
    if include_tags:
        out["tags"] = copy.deepcopy(_tags.get(rec["serviceArn"], []))
    out["createdAt"] = rec["createdAt"]
    if rec["status"]["statusCode"] == "ACTIVE":
        out["updatedAt"] = rec["updatedAt"]
    return out


def create_express_gateway_service(data):
    container = data.get("primaryContainer") or {}
    if not container.get("image"):
        return _invalid("PrimaryContainer Image must be provided.")
    cluster_ref = data.get("cluster") or "default"
    cluster_name, cluster = _cluster(cluster_ref)
    if not cluster and cluster_ref == "default":
        _create_cluster({"clusterName": "default"})
        cluster_name, cluster = _cluster("default")
    if not cluster:
        return error_response_json("ClusterNotFoundException", "Cluster not found.")
    err = _cpu_error(data.get("cpu"))
    if err:
        return err
    name = data.get("serviceName") or f"express-{secrets.token_hex(4)}"
    existing = _services.get(f"{cluster_name}/{name}")
    if existing and existing.get("status") == "ACTIVE":
        return _invalid("Creation of service was not idempotent.")

    service_arn = _arn(f"service/{cluster_name}/{name}")
    host = f"{_url_prefix(name)}-{uuid.uuid4().hex}.ecs.{get_region()}.on.aws"
    primary = _express_primary(container, {"logGroup": f"/aws/ecs/{cluster_name}/{name}-{secrets.token_hex(2)}",
                                            "logStreamPrefix": "ecs"})
    network = data.get("networkConfiguration") or {}
    cfg = {"executionRoleArn": data.get("executionRoleArn")}
    if data.get("taskRoleArn"):
        cfg["taskRoleArn"] = data["taskRoleArn"]
    cfg.update({"cpu": str(data.get("cpu") or "256"), "memory": str(data.get("memory") or "512"),
                "cpuArchitecture": data.get("cpuArchitecture", "X86_64"),
                "networkConfiguration": {k: network[k] for k in ("securityGroups", "subnets") if k in network},
                "healthCheckPath": data.get("healthCheckPath", "/"), "primaryContainer": primary})
    if data.get("scalingTarget"):
        cfg["scalingTarget"] = data["scalingTarget"]
    cfg["ingressPaths"] = [{"accessType": "PUBLIC", "endpoint": f"https://{host}"}]
    rec = {"serviceArn": service_arn, "cluster": cluster["clusterArn"], "serviceName": name,
           "infrastructureRoleArn": data.get("infrastructureRoleArn"), "status": {"statusCode": "ACTIVE"},
           "_clusterName": cluster_name, "_host": host}
    td_arn = _express_task_definition(rec, cfg)
    min_tasks = (data.get("scalingTarget") or {}).get("minTaskCount", 1)
    tags = data.get("tags") or []
    status, _h, body = _create_service({
        "cluster": cluster_name, "serviceName": name, "taskDefinition": td_arn, "desiredCount": min_tasks,
        "launchType": "FARGATE", "propagateTags": "SERVICE", "enableECSManagedTags": True, "tags": tags,
        "networkConfiguration": {"awsvpcConfiguration": {"subnets": network.get("subnets", []),
                                                         "securityGroups": network.get("securityGroups", []),
                                                         "assignPublicIp": "ENABLED"}},
    })
    if status >= 300:
        return status, _h, body
    svc = _services[f"{cluster_name}/{name}"]
    now = svc["createdAt"]
    lb = _alb_create(f"ecs-express-gateway-alb-{secrets.token_hex(4)}", "internet-facing", "ipv4",
                     network.get("subnets"), [("AmazonECSManaged", "true")] + [(t["key"], t["value"]) for t in tags])
    tg_arn = _alb_target_group(network.get("subnets"), primary["containerPort"])
    _alb_rule(lb["listenerArn"], _RULE_PRIORITY, host, tg_arn)
    rec["_alb"] = {**lb, "targetGroupArn": tg_arn}
    svc["_gateway_lbs"] = [{"targetGroupArn": tg_arn, "containerPort": primary["containerPort"]}]
    _sync_service_targets(cluster_name, svc)

    rec["activeConfigurations"] = [{"serviceRevisionArn": _express_revision_arn(rec, svc), **cfg, "createdAt": now}]
    rec["activeConfigurations"][0]["_taskDefinitionArn"] = td_arn
    rec["createdAt"] = rec["updatedAt"] = now
    _express[service_arn] = rec
    view = _express_view(rec, include_tags=bool(tags))
    view.pop("updatedAt", None)
    for c in view["activeConfigurations"]:
        c.pop("_taskDefinitionArn", None)
    return json_response({"service": view})


def _public_configs(rec):
    out = []
    for c in copy.deepcopy(rec["activeConfigurations"]):
        td = c.pop("_taskDefinitionArn", None)
        ordered = {"serviceRevisionArn": c.pop("serviceRevisionArn")}
        for field in ("executionRoleArn", "taskRoleArn"):
            if field in c:
                ordered[field] = c.pop(field)
        ordered["taskDefinitionArn"] = td
        ordered.update(c)
        out.append(ordered)
    return out


def describe_express_gateway_service(data):
    arn = data.get("serviceArn")
    err = _service_arn_error(arn)
    if err:
        return err
    rec = _express.get(arn)
    if not rec:
        return error_response_json("ResourceNotFoundException", "Service not found")
    view = _express_view(rec, include_tags="TAGS" in (data.get("include") or []))
    view["activeConfigurations"] = _public_configs(rec)
    return json_response({"service": view})


def update_express_gateway_service(data):
    arn = data.get("serviceArn")
    err = _service_arn_error(arn)
    if err:
        return err
    rec = _express.get(arn)
    if not rec or rec["status"]["statusCode"] != "ACTIVE":
        return _invalid(f"Resource not found: {arn}")
    err = _cpu_error(data.get("cpu"))
    if err:
        return err
    current = {k: v for k, v in rec["activeConfigurations"][0].items()
               if k not in ("serviceRevisionArn", "createdAt", "_taskDefinitionArn")}
    cfg = copy.deepcopy(current)
    for field in ("executionRoleArn", "taskRoleArn", "cpu", "memory", "cpuArchitecture",
                  "healthCheckPath", "scalingTarget", "networkConfiguration"):
        if data.get(field) is not None:
            cfg[field] = str(data[field]) if field in ("cpu", "memory") else data[field]
    if data.get("primaryContainer"):
        given = data["primaryContainer"]
        if not given.get("image"):
            return _invalid("PrimaryContainer Image must be provided.")
        cfg["primaryContainer"] = _express_primary(given, cfg["primaryContainer"]["awsLogsConfiguration"])
    td_arn = _express_task_definition(rec, cfg)
    svc = _services[f"{rec['_clusterName']}/{rec['serviceName']}"]
    update = {"cluster": rec["_clusterName"], "service": rec["serviceName"], "taskDefinition": td_arn}
    if data.get("scalingTarget"):
        update["desiredCount"] = data["scalingTarget"].get("minTaskCount", svc.get("desiredCount", 1))
    _update_service(update)
    now = _iso()
    new = {"serviceRevisionArn": _express_revision_arn(rec, svc), **cfg, "createdAt": now, "_taskDefinitionArn": td_arn}
    rec["activeConfigurations"] = [new]
    target = {k: copy.deepcopy(v) for k, v in new.items() if k != "_taskDefinitionArn"}
    target["networkConfiguration"] = {"securityGroups": cfg["networkConfiguration"].get("securityGroups", []),
                                      "subnets": cfg["networkConfiguration"].get("subnets", [])}
    target["primaryContainer"].setdefault("secrets", [])
    return json_response({"service": {
        "serviceArn": arn, "cluster": rec["cluster"], "serviceName": rec["serviceName"],
        "status": dict(rec["status"]), "targetConfiguration": target,
        "createdAt": rec["createdAt"], "updatedAt": rec["updatedAt"],
    }})


def delete_express_gateway_service(data):
    arn = data.get("serviceArn")
    err = _service_arn_error(arn)
    if err:
        return err
    rec = _express.get(arn)
    if not rec:
        return error_response_json("ServiceNotFoundException", "Service not found")
    if rec["status"]["statusCode"] != "ACTIVE":
        return _invalid(f"Resource not found: {arn}")
    svc = _services.get(f"{rec['_clusterName']}/{rec['serviceName']}")
    if svc:
        svc["_gateway_lbs"] = []
        _delete_service({"cluster": rec["_clusterName"], "service": rec["serviceName"], "force": True})
    lb = rec.pop("_alb", None)
    if lb:
        from ministack.services import alb
        _alb_delete(lb)
        alb._delete_tg({"TargetGroupArn": lb["targetGroupArn"]})
    rec["status"] = {"statusCode": "DRAINING"}
    return json_response({"service": {
        "cluster": rec["_clusterName"], "serviceName": rec["serviceName"], "serviceArn": arn,
        "status": {}, "activeConfigurations": [{"primaryContainer": {}}], "createdAt": rec["createdAt"],
    }})


_GATEWAY_ACTIONS = {
    "CreateGateway": create_gateway,
    "DescribeGateway": describe_gateway,
    "UpdateGateway": update_gateway,
    "DeleteGateway": delete_gateway,
    "ListGateways": list_gateways,
    "DescribeGatewayResources": describe_gateway_resources,
    "AssociateGatewayWithCluster": associate_gateway_with_cluster,
    "DisassociateGatewayFromCluster": disassociate_gateway_from_cluster,
    "ListGatewayClusterAssociations": list_gateway_cluster_associations,
    "ListGatewayRoutes": list_gateway_routes,
    "DescribeGatewayRoute": describe_gateway_route,
    "CreateExpressGatewayService": create_express_gateway_service,
    "DescribeExpressGatewayService": describe_express_gateway_service,
    "UpdateExpressGatewayService": update_express_gateway_service,
    "DeleteExpressGatewayService": delete_express_gateway_service,
}


_ACTION_MAP = {
    "CreateCluster": _create_cluster,
    "DeleteCluster": _delete_cluster,
    "DescribeClusters": _describe_clusters,
    "ListClusters": _list_clusters,
    "UpdateCluster": _update_cluster,
    "UpdateClusterSettings": _update_cluster_settings,
    "RegisterTaskDefinition": _register_task_definition,
    "DeregisterTaskDefinition": _deregister_task_definition,
    "DescribeTaskDefinition": _describe_task_definition,
    "ListTaskDefinitions": _list_task_definitions,
    "CreateService": _create_service,
    "DeleteService": _delete_service,
    "DescribeServices": _describe_services,
    "UpdateService": _update_service,
    "ListServices": _list_services,
    "RunTask": _run_task,
    "StopTask": _stop_task,
    "DescribeTasks": _describe_tasks,
    "ListTasks": _list_tasks,
    "TagResource": _tag_resource,
    "UntagResource": _untag_resource,
    "ListTagsForResource": _list_tags_for_resource,
    "ExecuteCommand": _execute_command,
    "ListAccountSettings": _list_account_settings,
    "PutAccountSetting": _put_account_setting,
    "CreateCapacityProvider": _create_capacity_provider,
    "DeleteCapacityProvider": _delete_capacity_provider,
    "DescribeCapacityProviders": _describe_capacity_providers,
    "PutClusterCapacityProviders": _put_cluster_capacity_providers,
    "ListTaskDefinitionFamilies": _list_task_definition_families,
    "DeleteTaskDefinitions": _delete_task_definitions,
    "ListServicesByNamespace": _list_services_by_namespace,
    "PutAccountSettingDefault": _put_account_setting_default,
    "DeleteAccountSetting": _delete_account_setting,
    "PutAttributes": _put_attributes,
    "DeleteAttributes": _delete_attributes,
    "ListAttributes": _list_attributes,
    "UpdateCapacityProvider": _update_capacity_provider,
    "DescribeServiceDeployments": _describe_service_deployments,
    "ListServiceDeployments": _list_service_deployments,
    "DescribeServiceRevisions": _describe_service_revisions,
    "SubmitTaskStateChange": _submit_task_state_change,
    "SubmitContainerStateChange": _submit_container_state_change,
    "SubmitAttachmentStateChanges": _submit_attachment_state_changes,
    "DiscoverPollEndpoint": _discover_poll_endpoint,
    "ListContainerInstances": _list_container_instances,
    "DescribeContainerInstances": _describe_container_instances,
    "UpdateTaskProtection": _update_task_protection,
    "GetTaskProtection": _get_task_protection,
    **_GATEWAY_ACTIONS,
}


def reset():
    for _key, task in _tasks.all_items():
        with resource_lock("ecs-task", task.get("taskArn", "")):
            task["_ecs_resetting"] = True

    docker_client = _get_docker()
    if docker_client:
        # Stop + remove this instance's ministack=ecs containers (running OR exited).
        # Including exited ones matters because short-lived commands
        # (echo, wget probes) leave Exited containers behind that otherwise
        # only the background reaper would remove.
        try:
            from ministack.core import container_reaper
            # Concurrently: reset holds the global reset lock, and stopping a
            # run's worth of tasks one at a time is tens of seconds during which
            # every other request is blocked.
            container_reaper.drop_containers(
                docker_client.containers.list(all=True, filters={"label": [
                    "ministack=ecs",
                    f"{container_reaper.INSTANCE_LABEL}={container_reaper.instance_id()}",
                ]}),
                stop_timeout=2, force=True)
        except Exception:
            pass
    _clusters.clear()
    _task_defs.clear()
    _task_def_latest.clear()
    _services.clear()
    _tasks.clear()
    _tags.clear()
    _account_settings.clear()
    _capacity_providers.clear()
    _attributes.clear()
    _gateway_reset()
    ecs_metadata.reset()
