# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
Amazon OpenSearch Service emulator.

Management plane: rest-json on /2021-01-01/* (botocore service-2.json).
Data plane: in-memory by default (stub endpoint), optional real
``opensearchproject/opensearch`` container per domain when
``OPENSEARCH_DATAPLANE=1`` (same pattern as ElastiCache and RDS).
Optional ``opensearchproject/opensearch-dashboards`` sidecar per domain when
``OPENSEARCH_DASHBOARDS=1``.

Operations:
- CreateDomain, DescribeDomain, DescribeDomains, DeleteDomain, ListDomainNames
- UpdateDomainConfig, DescribeDomainConfig, DescribeDomainChangeProgress, DescribeDryRunProgress
- ListVersions, GetCompatibleVersions
- UpgradeDomain, GetUpgradeStatus, GetUpgradeHistory
- AddTags, ListTags, RemoveTags

State is account- and region-scoped via AccountRegionScopedDict, except tags
which stay account-scoped because their ARN keys embed region.
"""

import contextvars
import copy
import hashlib
import http.client
import json
import logging
import os
import re
import threading
import time
from dataclasses import dataclass, replace

from ministack.core import container_reaper, persistence
from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import resource_lock, run_offloop, spawn_background
from ministack.core.responses import (
    AccountRegionScopedDict,
    AccountScopedDict,
    apply_image_prefix,
    get_account_id,
    get_region,
    new_uuid,
    set_request_account_id,
    set_request_region,
)

logger = logging.getLogger("opensearch")

_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "")
DATAPLANE_ENABLED = os.environ.get("OPENSEARCH_DATAPLANE", "0") == "1"
OPENSEARCH_PERSIST = os.environ.get("OPENSEARCH_PERSIST", "0").lower() in ("1", "true", "yes")
DASHBOARDS_ENABLED = os.environ.get("OPENSEARCH_DASHBOARDS", "0") == "1"
BASE_PORT = int(os.environ.get("OPENSEARCH_BASE_PORT", "14571"))
DASHBOARDS_BASE_PORT = int(os.environ.get("OPENSEARCH_DASHBOARDS_BASE_PORT", "15601"))
_OPENSEARCH_IMAGE_OVERRIDE = os.environ.get("OPENSEARCH_IMAGE", "")
DEFAULT_IMAGE = _OPENSEARCH_IMAGE_OVERRIDE or "opensearchproject/opensearch:2.15.0"
_OPENSEARCH_DASHBOARDS_IMAGE_OVERRIDE = os.environ.get("OPENSEARCH_DASHBOARDS_IMAGE", "")
DASHBOARDS_IMAGE = _OPENSEARCH_DASHBOARDS_IMAGE_OVERRIDE or "opensearchproject/opensearch-dashboards:2.15.0"
ENDPOINT_OVERRIDE = os.environ.get("MINISTACK_OPENSEARCH_ENDPOINT", "")
_PROCESSING_WAIT_SECONDS = 900
_UPGRADE_READY_TIMEOUT = float(os.environ.get("OPENSEARCH_UPGRADE_READY_TIMEOUT", "60"))

# Versions returned by ListVersions (captured from real AWS us-east-1, 2026-12-28).
_SUPPORTED_VERSIONS = [
    "OpenSearch_3.9", "OpenSearch_3.7",
    "OpenSearch_3.5", "OpenSearch_3.3", "OpenSearch_3.1",
    "OpenSearch_2.19", "OpenSearch_2.17", "OpenSearch_2.15",
    "OpenSearch_2.13", "OpenSearch_2.11", "OpenSearch_2.9",
    "OpenSearch_2.7", "OpenSearch_2.5", "OpenSearch_2.3", "OpenSearch_1.3",
    "OpenSearch_1.2", "OpenSearch_1.1", "OpenSearch_1.0",
    "Elasticsearch_7.10", "Elasticsearch_7.9", "Elasticsearch_7.8",
    "Elasticsearch_7.7", "Elasticsearch_7.4", "Elasticsearch_7.1",
    "Elasticsearch_6.8", "Elasticsearch_6.7", "Elasticsearch_6.5",
    "Elasticsearch_6.4", "Elasticsearch_6.3", "Elasticsearch_6.2",
    "Elasticsearch_6.0", "Elasticsearch_5.6", "Elasticsearch_5.5",
    "Elasticsearch_5.3", "Elasticsearch_5.1",
    "Elasticsearch_2.3", "Elasticsearch_1.5",
]

# Forward-only upgrade compatibility matrix captured from real AWS us-east-1
# GetCompatibleVersions() (2026-12-28).
_ES_6X_TARGETS = (
    "Elasticsearch_6.3", "Elasticsearch_6.4", "Elasticsearch_6.5",
    "Elasticsearch_6.7", "Elasticsearch_6.8",
)
_ES_7X = (
    "Elasticsearch_7.1", "Elasticsearch_7.4", "Elasticsearch_7.7",
    "Elasticsearch_7.8", "Elasticsearch_7.9", "Elasticsearch_7.10",
)
_OS_1X = ("OpenSearch_1.0", "OpenSearch_1.1", "OpenSearch_1.2", "OpenSearch_1.3")
_OS_2X = (
    "OpenSearch_2.3", "OpenSearch_2.5", "OpenSearch_2.7", "OpenSearch_2.9",
    "OpenSearch_2.11", "OpenSearch_2.13", "OpenSearch_2.15", "OpenSearch_2.17",
    "OpenSearch_2.19",
)
_OS_3X = (
    "OpenSearch_3.1", "OpenSearch_3.3", "OpenSearch_3.5", "OpenSearch_3.7", "OpenSearch_3.9",
)


def _build_compatible_versions() -> dict[str, tuple[str, ...]]:
    matrix: dict[str, tuple[str, ...]] = {
        "Elasticsearch_5.1": ("Elasticsearch_5.6",),
        "Elasticsearch_5.3": ("Elasticsearch_5.6",),
        "Elasticsearch_5.5": ("Elasticsearch_5.6",),
        "Elasticsearch_5.6": _ES_6X_TARGETS,
        "Elasticsearch_6.0": _ES_6X_TARGETS,
        "Elasticsearch_6.2": _ES_6X_TARGETS,
        "Elasticsearch_6.8": _ES_7X + _OS_1X,
        "OpenSearch_1.3": _OS_2X,
        "OpenSearch_2.19": _OS_3X,
    }
    for track, tail in (
        (_ES_6X_TARGETS, ()),
        (_ES_7X, _OS_1X),
        (_OS_1X, ()),
        (_OS_2X, ()),
        (_OS_3X, ()),
    ):
        for idx, version in enumerate(track):
            targets = track[idx + 1:] + tail
            if targets:
                matrix[version] = targets
    return matrix


_COMPATIBLE_VERSIONS = _build_compatible_versions()

_DEFAULT_VERSION = "OpenSearch_3.5"
_OPENSEARCH_VERSION_RE = re.compile(r"^OpenSearch_(\d+\.\d+)$")

_MODELED_DOMAIN_PROPERTIES = (
    "EngineVersion",
    "ClusterConfig",
    "EBSOptions",
    "AccessPolicies",
    "SnapshotOptions",
    "CognitoOptions",
    "EncryptionAtRestOptions",
    "NodeToNodeEncryptionOptions",
    "AdvancedOptions",
    "DomainEndpointOptions",
    "AdvancedSecurityOptions",
    "VPCOptions",
    "AutoTuneOptions",
    "OffPeakWindowOptions",
    "SoftwareUpdateOptions",
)

_OPTIONAL_DOMAIN_OPTIONS = (
    "IPAddressType",
    "LogPublishingOptions",
    "IdentityCenterOptions",
    "AIMLOptions",
    "DeploymentStrategyOptions",
    "AutomatedSnapshotPauseOptions",
    "UseCase",
    "EngineMode",
)

_UPDATABLE_DOMAIN_OPTIONS = frozenset({
    "ClusterConfig",
    "EBSOptions",
    "AccessPolicies",
    "SnapshotOptions",
    "VPCOptions",
    "CognitoOptions",
    "AdvancedOptions",
    "DomainEndpointOptions",
    "AdvancedSecurityOptions",
    "EncryptionAtRestOptions",
    "NodeToNodeEncryptionOptions",
    "AutoTuneOptions",
    "OffPeakWindowOptions",
    "SoftwareUpdateOptions",
    *_OPTIONAL_DOMAIN_OPTIONS,
})

# Options whose modification triggers a Blue/Green deployment on AWS OpenSearch.
_ALWAYS_BLUE_GREEN_OPTIONS = frozenset({
    "VPCOptions",
    "CognitoOptions",
    "EncryptionAtRestOptions",
    "NodeToNodeEncryptionOptions",
    "AdvancedSecurityOptions",
    "AdvancedOptions",
    "IPAddressType",
    "IdentityCenterOptions",
    "AIMLOptions",
    "DeploymentStrategyOptions",
})

_DYNAMIC_CLUSTER_CONFIG_KEYS = frozenset({
    "InstanceCount",
    "WarmCount",
    "DedicatedMasterCount",
    "DedicatedMasterType",
})

# AWS allows lowercase letters, digits, hyphens; first character must be
# lowercase letter; 3-28 chars.
_NAME_RE = re.compile(r"^[a-z][a-z0-9\-]{2,27}$")

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

_domains = AccountRegionScopedDict()        # name -> DomainStatus dict (+ private _* fields)
_tags = AccountScopedDict()                 # ARN key embeds region; account scoping is sufficient.
_change_progress = AccountRegionScopedDict()  # name -> change progress record
_packages = AccountRegionScopedDict()       # PackageID -> PackageDetails (+ private _* fields)
_domain_packages = AccountRegionScopedDict()  # "PackageID:DomainName" -> DomainPackageDetails

# Port counter and Docker handle are process-global (data plane is shared).
_port_counter = [BASE_PORT]
_dashboards_port_counter = [DASHBOARDS_BASE_PORT]
_state_lock = threading.Lock()
_docker_client = None


class OpenSearchServiceError(ValueError):
    """Actionable service error shared by HTTP and internal callers."""

    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def _collect_domain_volumes() -> set[str]:
    volume_names = set()
    for (account_id, region, name), rec in list(_domains.all_items()):
        scope = hashlib.sha1(f"{account_id}:{region}".encode()).hexdigest()[:12]
        volume_names.add(f"ministack-opensearch-data-{scope}-{name}")
        if rec.get("_DataVolumeName"):
            volume_names.add(rec["_DataVolumeName"])
    return volume_names


def reset():
    volume_names = _collect_domain_volumes()
    _domains.clear()
    _tags.clear()
    _change_progress.clear()
    _packages.clear()
    _domain_packages.clear()
    docker = _get_docker()
    if docker is None:
        return
    for c in docker.containers.list(all=True, filters={"label": [
        "com.ministack.service=opensearch",
        f"{container_reaper.INSTANCE_LABEL}={container_reaper.instance_id()}",
    ]}):
        try:
            c.stop(timeout=2)
            c.remove(force=True, v=True)
        except Exception:
            pass
    container_reaper.reap_volumes(docker, "opensearch")
    for vol in volume_names:
        _remove_volume_by_name(vol)


def get_state():
    return {
        "domains": copy.deepcopy(_domains),
        "tags": copy.deepcopy(_tags),
        "change_progress": copy.deepcopy(_change_progress),
        "packages": copy.deepcopy(_packages),
        "domain_packages": copy.deepcopy(_domain_packages),
    }


def load_persisted_state(data) -> None:
    _restore_state(data)
    _restore_domain_dataplanes()


def _restore_state(data):
    if not data:
        return
    # No `or {}` on any of these: a scoped dict holding only other accounts'
    # entries is falsy, and the loader runs at boot with no request scope, so
    # the guard would drop every account's state but the default one's.
    _domains.update(data.get("domains", {}))
    domain_regions = {
        (account_id, name): region
        for (account_id, region, name), _rec in _domains.all_items()
    }
    _restore_domain_child_store(
        _change_progress,
        data.get("change_progress", {}),
        domain_regions,
        key_to_domain=lambda key: key,
    )
    domain_packages = data.get("domain_packages", {})
    _restore_domain_child_store(
        _domain_packages,
        domain_packages,
        domain_regions,
        key_to_domain=lambda key: key.split(":", 1)[-1],
    )
    package_regions = _package_regions_from_domain_packages(
        domain_packages, domain_regions
    )
    _restore_package_store(_packages, data.get("packages", {}), package_regions)
    _tags.update(data.get("tags", {}))
    _recover_interrupted_upgrades()


def _fail_interrupted_upgrade(name: str, rec: dict) -> None:
    rec["Processing"] = False
    rec["UpgradeProcessing"] = False
    rec["DomainProcessingStatus"] = "Active"
    status = rec.get("_UpgradeStatus")
    if isinstance(status, dict) and status.get("StepStatus") == "IN_PROGRESS":
        status["StepStatus"] = "FAILED"
    history = rec.get("_UpgradeHistory")
    if history and history[-1].get("UpgradeStatus") == "IN_PROGRESS":
        history[-1]["UpgradeStatus"] = "FAILED"
        history[-1]["StepsList"] = _upgrade_steps(
            False, "FAILED", issues=["Upgrade interrupted by restart"]
        )
    cpd = rec.get("ChangeProgressDetails")
    if not isinstance(cpd, dict):
        return
    if cpd.get("ConfigChangeStatus") == "Pending" and cpd.get("ChangeId"):
        _fail_change(name, rec, cpd["ChangeId"])


def _recover_interrupted_upgrades() -> None:
    original_account = get_account_id()
    original_region = get_region()
    try:
        for (account_id, region, name), rec in list(_domains.all_items()):
            in_flight = rec.get("UpgradeProcessing") or (
                isinstance(rec.get("_UpgradeStatus"), dict)
                and rec["_UpgradeStatus"].get("StepStatus") == "IN_PROGRESS"
            )
            if not in_flight:
                continue
            set_request_account_id(account_id)
            set_request_region(region)
            _fail_interrupted_upgrade(name, rec)
    finally:
        set_request_account_id(original_account)
        set_request_region(original_region)


def _legacy_items(restored):
    if isinstance(restored, AccountScopedDict):
        return restored._data.items()
    if isinstance(restored, dict):
        account_id = get_account_id()
        return [((account_id, key), value) for key, value in restored.items()]
    return ()


def _package_regions_from_domain_packages(restored, domain_regions):
    package_regions = {}
    if isinstance(restored, AccountRegionScopedDict):
        for (account_id, region, key), value in restored.all_items():
            package_id = value.get("PackageID") or key.split(":", 1)[0]
            package_regions.setdefault((account_id, package_id), set()).add(region)
        return package_regions

    for (account_id, key), value in _legacy_items(restored):
        domain_name = value.get("DomainName") or key.split(":", 1)[-1]
        package_id = value.get("PackageID") or key.split(":", 1)[0]
        region = domain_regions.get((account_id, domain_name))
        if region:
            package_regions.setdefault((account_id, package_id), set()).add(region)
    return package_regions


def _restore_package_store(store, restored, package_regions):
    if isinstance(restored, AccountRegionScopedDict):
        store.update(restored)
        return

    boot_region = get_region()
    for (account_id, key), value in _legacy_items(restored):
        regions = package_regions.get((account_id, key)) or {boot_region}
        for region in regions:
            store.set_scoped(account_id, region, key, copy.deepcopy(value))


def _restore_domain_child_store(store, restored, domain_regions, key_to_domain):
    if isinstance(restored, AccountRegionScopedDict):
        store.update(restored)
        return

    for (account_id, key), value in _legacy_items(restored):
        domain_name = key_to_domain(key)
        region = domain_regions.get(
            (account_id, domain_name),
            store._region_for_legacy_value(key, value),
        )
        store.set_scoped(account_id, region, key, value)


# ---------------------------------------------------------------------------
# Wire helpers
# ---------------------------------------------------------------------------

def _json(status, body, extra_headers=None):
    headers = {"Content-Type": "application/json"}
    if extra_headers:
        headers.update(extra_headers)
    return status, headers, json.dumps(body).encode()


def _error(status, code, message):
    return _json(status, {"__type": code, "Message": message}, {"x-amzn-errortype": code})


def _arn(name):
    return f"arn:aws:es:{get_region()}:{get_account_id()}:domain/{name}"


def _resolve_taggable_opensearch_arn(arn):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        return None, _error(400, "ValidationException", "Invalid ARN format.")

    expected_scope = ("aws", "es", get_region(), get_account_id())
    actual_scope = (spec.partition, spec.service, spec.region, spec.account_id)
    prefix = "domain/"
    if actual_scope != expected_scope or not spec.resource.startswith(prefix):
        return None, _error(400, "ValidationException", "Invalid ARN provided.")

    name = spec.resource[len(prefix):]
    rec = _domains.get(name)
    if not rec or rec.get("ARN") != arn:
        return None, _error(400, "ValidationException", "Invalid ARN. Domain not found.")
    return arn, None


def _engine_type(version: str) -> str:
    return "Elasticsearch" if version.lower().startswith("elasticsearch") else "OpenSearch"


def _default_processing_status(rec: dict) -> str:
    if rec.get("Deleted"):
        return "Deleting"
    return "Creating" if rec.get("Processing") else "Active"


def _public(d: dict) -> dict:
    """Strip internal _-prefixed bookkeeping fields before serialising."""
    out = copy.deepcopy({k: v for k, v in d.items() if not k.startswith("_")})
    # MasterUserOptions is an input-only shape and may contain a plaintext
    # password. AWS does not return it from DescribeDomain, and neither should
    # MiniStack's raw JSON response.
    advanced_security = out.get("AdvancedSecurityOptions")
    if isinstance(advanced_security, dict):
        advanced_security.pop("MasterUserOptions", None)
    if not out.get("VPCOptions"):
        out.pop("VPCOptions", None)
    out.setdefault("DomainProcessingStatus", _default_processing_status(out))
    return out


def _now() -> int:
    return int(time.time())


def _auto_tune_input(rec: dict) -> dict:
    stored = rec.get("_AutoTuneInput")
    if stored is None:
        stored = {"DesiredState": (rec.get("AutoTuneOptions") or {}).get("State", "DISABLED")}
    return stored


def _set_auto_tune(rec: dict, options) -> None:
    """Store AutoTuneOptions(Input) and derive the DomainStatus AutoTuneOptionsOutput."""
    merged = {**_auto_tune_input(rec), **copy.deepcopy(options or {})}
    merged.setdefault("DesiredState", "DISABLED")
    rec["_AutoTuneInput"] = merged
    output = {"State": merged["DesiredState"]}
    if "UseOffPeakWindow" in merged:
        output["UseOffPeakWindow"] = merged["UseOffPeakWindow"]
    rec["AutoTuneOptions"] = output


# ---------------------------------------------------------------------------
# Docker container management
# ---------------------------------------------------------------------------

# Cap any single Docker daemon call. docker-py defaults to 60s, which turns a
# slow or wedged daemon into a minutes-long stall on a request path.
_DOCKER_TIMEOUT = float(os.environ.get("MINISTACK_DOCKER_TIMEOUT", "10"))


def _get_docker():
    global _docker_client
    if _docker_client is None:
        try:
            import docker
            _docker_client = docker.from_env(timeout=_DOCKER_TIMEOUT)
        except Exception:
            pass
    return _docker_client


def _scope() -> str:
    # A short account+region hash, as RDS names its containers: Dashboards reaches
    # the data container by name, a single DNS label of at most 63 characters.
    return hashlib.sha1(f"{get_account_id()}:{get_region()}".encode()).hexdigest()[:12]


def _container_name(domain_name: str) -> str:
    return f"ministack-opensearch-{_scope()}-{domain_name}"


_ENGINE_DATA_DIR = "/usr/share/opensearch/data"


def _dashboards_container_name(domain_name: str) -> str:
    return f"ministack-opensearch-dashboards-{_scope()}-{domain_name}"


@dataclass(frozen=True)
class _SpawnOptions:
    volume_name: str = ""
    host_port: int | None = None
    dash_port: int | None = None


_spawn_options_var: contextvars.ContextVar[_SpawnOptions] = contextvars.ContextVar(
    "_opensearch_spawn_options", default=_SpawnOptions()
)


def _endpoint_port(endpoint: str | None) -> int | None:
    if not endpoint or ":" not in endpoint:
        return None
    _, _, port_s = endpoint.rpartition(":")
    return int(port_s) if port_s.isdigit() else None


def _data_volume_name(domain_name: str, generation: str = "") -> str:
    base = f"ministack-opensearch-data-{_scope()}-{domain_name}"
    return f"{base}-{generation}" if generation else base


def _initial_data_volume_name(domain_name: str) -> str:
    return _data_volume_name(domain_name) if OPENSEARCH_PERSIST else _data_volume_name(domain_name, new_uuid()[:8])


def _ensure_data_volume(docker, volume_name: str, domain_name: str) -> None:
    """Create a labelled named volume so boot/shutdown sweeps can reap it."""
    try:
        docker.volumes.get(volume_name)
    except Exception:
        try:
            docker.volumes.create(
                name=volume_name,
                labels=container_reaper.own_labels("opensearch", domain=domain_name),
            )
        except Exception as exc:
            logger.warning("OpenSearch: could not create volume %s: %s", volume_name, exc)


def _copy_data_volume(docker, source_volume: str, target_volume: str, image: str) -> bool:
    """Clone ``source_volume`` into ``target_volume`` while keeping the source read-only."""
    try:
        docker.containers.run(
            image=image,
            name=f"{target_volume}-copy",
            user="0",
            entrypoint=["/bin/sh", "-c"],
            command=[f"cp -a /tmp/src-data/. {_ENGINE_DATA_DIR}/"],
            volumes={
                source_volume: {"bind": "/tmp/src-data", "mode": "ro"},
                target_volume: {"bind": _ENGINE_DATA_DIR, "mode": "rw"},
            },
            labels=container_reaper.own_labels("opensearch"),
            remove=True,
            detach=False,
        )
        return True
    except Exception as exc:
        logger.warning("OpenSearch: failed to copy volume %s -> %s: %s", source_volume, target_volume, exc)
        return False


def _image_is_local(docker_client, image: str) -> bool:
    """True when the image is already pulled.

    ``containers.run`` auto-pulls on ImageNotFound, so a cold cache would block
    CreateDomain for the length of the pull — the OpenSearch image is ~1 GB.
    AWS reports ``Processing`` and provisions asynchronously.
    """
    try:
        docker_client.images.get(image)
        return True
    except Exception:
        return False


def _ensure_image_local(docker_client, image: str) -> bool:
    if _image_is_local(docker_client, image):
        return True
    try:
        docker_client.images.pull(image)
        return True
    except Exception as exc:
        logger.warning("OpenSearch: failed to pull %s: %s", image, exc)
        return False


def _remove_volume_by_name(volume_name: str) -> None:
    docker = _get_docker()
    if not docker or not volume_name:
        return
    try:
        docker.volumes.get(volume_name).remove()
    except Exception:
        pass


def _remove_container_by_id(cid: str) -> None:
    """Best-effort teardown of a container we started but no longer own."""
    docker = _get_docker()
    if not docker or not cid:
        return
    try:
        c = docker.containers.get(cid)
        c.stop(timeout=2)
        c.remove(force=True, v=True)
    except Exception:
        pass


def _next_free_port(counter):
    from ministack.services.rds import _is_host_port_free
    with _state_lock:
        port = counter[0]
        while not _is_host_port_free(port):  # another container may already publish it
            port += 1
        counter[0] = port + 1
        return port


def _image_for_engine_version(engine_version: str) -> str:
    """Resolve the Docker image for an OpenSearch EngineVersion."""
    if _OPENSEARCH_IMAGE_OVERRIDE:
        return DEFAULT_IMAGE
    match = _OPENSEARCH_VERSION_RE.match(engine_version or "")
    if match:
        return f"opensearchproject/opensearch:{match.group(1)}.0"
    return DEFAULT_IMAGE


def _dashboards_image_for_engine_version(engine_version: str) -> str:
    """Resolve the Docker image for OpenSearch Dashboards matching EngineVersion."""
    if _OPENSEARCH_DASHBOARDS_IMAGE_OVERRIDE:
        return DASHBOARDS_IMAGE
    match = _OPENSEARCH_VERSION_RE.match(engine_version or "")
    if match:
        return f"opensearchproject/opensearch-dashboards:{match.group(1)}.0"
    return DASHBOARDS_IMAGE


def _container_has_exited(docker, cid: str) -> bool:
    try:
        container = docker.containers.get(cid)
        container.reload()
        return getattr(container, "status", "") in ("exited", "dead")
    except Exception:
        return False


def _engine_http_ready(host: str, port: int) -> bool:
    conn = None
    try:
        conn = http.client.HTTPConnection(host, port, timeout=2)
        conn.request("GET", "/")
        return conn.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _wait_for_engine_ready(docker, cid: str, host: str, port: int) -> bool:
    deadline = time.monotonic() + _UPGRADE_READY_TIMEOUT
    while time.monotonic() < deadline:
        if _container_has_exited(docker, cid):
            return False
        if _engine_http_ready(host, port):
            return True
        time.sleep(0.5)
    return False


@dataclass(frozen=True)
class _EngineContainerSpec:
    name: str
    labels: dict
    host_port: int | None = None
    volumes: dict | None = None
    image: str = DEFAULT_IMAGE


def _container_run_kwargs(spec: _EngineContainerSpec) -> dict:
    run_kwargs = dict(
        image=apply_image_prefix(spec.image or DEFAULT_IMAGE), detach=True,
        ports={"9200/tcp": container_reaper.published_port(spec.host_port)},
        name=spec.name,
        labels=spec.labels,
        environment={
            "discovery.type": "single-node",
            # Disable security plugin so test code can talk to the cluster
            # without bootstrapping a CA chain. Real AWS requires HTTPS+IAM;
            # matching that here would block every smoke test.
            "DISABLE_SECURITY_PLUGIN": "true",
            "OPENSEARCH_INITIAL_ADMIN_PASSWORD": "MinIstack-Admin-1!",
            # The heap OpenSearch's own sample docker-compose uses, instead of the image's 1 GB per container.
            "OPENSEARCH_JAVA_OPTS": "-Xms512m -Xmx512m",
        },
        ulimits=[{"Name": "memlock", "Soft": -1, "Hard": -1}],
    )
    if spec.volumes is not None:
        run_kwargs["volumes"] = spec.volumes
    if DOCKER_NETWORK:
        run_kwargs["network"] = DOCKER_NETWORK
    return run_kwargs


def _resolve_container_endpoint(container, host_port):
    host, port = _MINISTACK_HOST, host_port
    settings = {}
    if DOCKER_NETWORK or host_port is None:
        container.reload()
        settings = container.attrs.get("NetworkSettings", {})
    if DOCKER_NETWORK:
        ip = settings.get("Networks", {}).get(DOCKER_NETWORK, {}).get("IPAddress", "")
        if ip:
            host, port = ip, 9200
    if port is None:
        bindings = (settings.get("Ports") or {}).get("9200/tcp") or []
        port = int(bindings[0]["HostPort"])
    return host, port


def _start_container(docker, spec: _EngineContainerSpec):
    run_kwargs = _container_run_kwargs(spec)
    container, host_port = container_reaper.run_on_free_port(
        docker, lambda kwargs: docker.containers.run(**kwargs), run_kwargs, lambda: _next_free_port(_port_counter))
    try:
        host, port = _resolve_container_endpoint(container, host_port)
    except Exception:
        _remove_container_by_id(container.id)
        raise
    return container.id, host, port


def start_engine_container(docker, name: str, labels: dict, host_port=None, volumes=None):
    """Run one single-node OpenSearch engine container.

    Returns ``(container_id, host, port)`` for reaching its HTTP API. With
    ``host_port=None`` Docker picks the published port. ``volumes``, if given,
    is passed through to ``containers.run`` unchanged (a named volume bound to
    the data dir, so data survives a container restart). Raises on failure.
    Shared with the OpenSearch Serverless data plane.
    """
    return _start_container(
        docker,
        _EngineContainerSpec(name=name, labels=labels, host_port=host_port, volumes=volumes),
    )


def _resolve_spawn_volume(domain_name: str, volume_name: str | None) -> str:
    return volume_name or _spawn_options_var.get().volume_name or _data_volume_name(domain_name)


def _resolve_spawn_port() -> int:
    return _spawn_options_var.get().host_port or _next_free_port(_port_counter)


def _spawn_dataplane_with_options(domain_name: str, engine_version: str, options: _SpawnOptions) -> tuple:
    token = _spawn_options_var.set(options)
    try:
        return _spawn_dataplane(domain_name, engine_version)
    finally:
        _spawn_options_var.reset(token)


def _spawn_dashboards_container(docker, domain_name: str, engine_version: str, labels: dict) -> tuple:
    dash_host_port = _spawn_options_var.get().dash_port or _next_free_port(_dashboards_port_counter)
    try:
        dash_kwargs = dict(
            image=apply_image_prefix(_dashboards_image_for_engine_version(engine_version)),
            detach=True,
            ports={"5601/tcp": container_reaper.published_port(dash_host_port)},
            name=_dashboards_container_name(domain_name),
            labels={**labels, "com.ministack.role": "dashboards"},
            environment={
                "OPENSEARCH_HOSTS": f"http://{_container_name(domain_name)}:9200",
                "DISABLE_SECURITY_DASHBOARDS_PLUGIN": "true",
            },
        )
        if DOCKER_NETWORK:
            dash_kwargs["network"] = DOCKER_NETWORK
        dash_container, dash_host_port = container_reaper.run_on_free_port(
            docker, lambda kwargs: docker.containers.run(**kwargs), dash_kwargs,
            lambda: _next_free_port(_dashboards_port_counter))
        logger.info("OpenSearch Dashboards: started %s on port %s", domain_name, dash_host_port)
        return f"{_MINISTACK_HOST}:{dash_host_port}", dash_container.id
    except Exception as e:
        logger.warning("OpenSearch Dashboards: failed for %s: %s", domain_name, e)
        return None, None


def _spawn_dataplane(domain_name: str, engine_version: str, volume_name: str | None = None):
    """Spawn an OpenSearch container.

    Returns ``(host, port, container_id, dashboards_endpoint, dashboards_cid)``.
    On any failure returns the stub endpoint shape so the management plane
    still works without a real cluster.
    """
    stub_host = f"{domain_name}.{get_region()}.ministack.local"
    stub_port = 9200
    if ENDPOINT_OVERRIDE:
        host, _, port_s = ENDPOINT_OVERRIDE.partition(":")
        return host or stub_host, int(port_s or stub_port), None, None, None

    if not DATAPLANE_ENABLED:
        return stub_host, stub_port, None, None, None

    docker = _get_docker()
    if docker is None:
        logger.warning(
            "OpenSearch: OPENSEARCH_DATAPLANE=1 but Docker unavailable; "
            "falling back to stub endpoint"
        )
        return stub_host, stub_port, None, None, None

    host_port = _resolve_spawn_port()
    vol_name = _resolve_spawn_volume(domain_name, volume_name)
    _ensure_data_volume(docker, vol_name, domain_name)

    labels = {
        # Standard label so the boot/shutdown orphan reap finds these; the
        # com.ministack.* keys below are what the service's own lookups use.
        **container_reaper.own_labels("opensearch"),
        "com.ministack.service": "opensearch",
        "com.ministack.domain": domain_name,
        "com.ministack.region": get_region(),
        "com.docker.compose.project": "ministack",
    }
    try:
        cid, endpoint_host, endpoint_port = _start_container(
            docker,
            _EngineContainerSpec(
                name=_container_name(domain_name),
                labels=labels,
                host_port=host_port,
                volumes={vol_name: {"bind": _ENGINE_DATA_DIR, "mode": "rw"}},
                image=_image_for_engine_version(engine_version),
            ),
        )
        logger.info(
            "OpenSearch: started container %s at %s:%s",
            domain_name, endpoint_host, endpoint_port,
        )
    except Exception as e:
        logger.warning("OpenSearch: Docker failed for %s: %s", domain_name, e)
        return stub_host, stub_port, None, None, None

    dash_endpoint, dash_cid = (
        _spawn_dashboards_container(docker, domain_name, engine_version, labels)
        if DASHBOARDS_ENABLED
        else (None, None)
    )
    return endpoint_host, endpoint_port, cid, dash_endpoint, dash_cid


def _teardown_dataplane(rec: dict) -> None:
    docker = _get_docker()
    if docker is None:
        return
    for cid in (rec.get("_ContainerId"), rec.get("_DashboardsContainerId")):
        if not cid:
            continue
        try:
            c = docker.containers.get(cid)
            c.stop(timeout=2)
            c.remove(force=True, v=True)
        except Exception:
            pass


def _teardown_named_dataplane(domain_name: str) -> None:
    """Best-effort cleanup for a create that failed before returning a record."""
    docker = _get_docker()
    if docker is None:
        return
    for name in (_container_name(domain_name), _dashboards_container_name(domain_name)):
        try:
            c = docker.containers.get(name)
            c.stop(timeout=2)
            c.remove(force=True, v=True)
        except Exception:
            pass


def _restore_domain_dataplanes() -> None:
    original_account = get_account_id()
    original_region = get_region()
    try:
        for (account_id, region, name), rec in list(_domains.all_items()):
            if rec.get("Deleted"):
                continue
            set_request_account_id(account_id)
            set_request_region(region)
            _teardown_dataplane(rec)
            _teardown_named_dataplane(name)
            rec.pop("_ContainerId", None)
            rec.pop("_DashboardsContainerId", None)
            rec.pop("DashboardEndpoint", None)
            vol_name = rec.get("_DataVolumeName") or _initial_data_volume_name(name)
            rec["_DataVolumeName"] = vol_name
            host, port, cid, dash_endpoint, dash_cid = _spawn_dataplane_with_options(
                name, rec.get("EngineVersion", _DEFAULT_VERSION), _SpawnOptions(volume_name=vol_name)
            )
            rec["_Endpoint"] = f"{host}:{port}"
            rec["_ContainerId"] = cid
            rec["_DashboardsContainerId"] = dash_cid
            if cid:
                rec["_DataplaneOwned"] = True
            if dash_endpoint:
                rec["DashboardEndpoint"] = dash_endpoint
            _set_vpc_options(rec, rec.get("VPCOptions"))
    finally:
        set_request_account_id(original_account)
        set_request_region(original_region)


# ---------------------------------------------------------------------------
# DomainStatus / DomainConfig builders
# ---------------------------------------------------------------------------

def _default_cluster_config(override=None):
    base = {
        "InstanceType": "m5.large.search",
        "InstanceCount": 1,
        "DedicatedMasterEnabled": False,
        "ZoneAwarenessEnabled": False,
        "WarmEnabled": False,
        "ColdStorageOptions": {"Enabled": False},
        "MultiAZWithStandbyEnabled": False,
    }
    if override:
        base.update(override)
    return base


def _default_ebs_options(override=None):
    base = {"EBSEnabled": True, "VolumeType": "gp3", "VolumeSize": 10}
    if override:
        base.update(override)
    return _normalise_ebs_options(base)


def _normalise_ebs_options(ebs):
    """gp3 carries its 3000 IOPS / 125 MiB/s baseline; other types drop what they don't use."""
    volume_type = ebs.get("VolumeType")
    if volume_type == "gp3":
        ebs.setdefault("Iops", 3000)
        ebs.setdefault("Throughput", 125)
    elif volume_type in ("gp2", "standard"):
        ebs.pop("Iops", None)
        ebs.pop("Throughput", None)
    elif volume_type in ("io1", "io2"):
        ebs.pop("Throughput", None)
    return ebs


# Instance type -> (min GiB, max gp2 GiB, max gp3 GiB), OpenSearch Service EBS volume size quotas.
_EBS_VOLUME_LIMITS = {
    "t2.micro": (10, 35, None), "t2.small": (10, 35, None), "t2.medium": (10, 35, None),
    "t3.small": (10, 100, 100), "t3.medium": (10, 200, 200), "m3.medium": (10, 100, None),
    "m3.large": (10, 512, None), "m3.xlarge": (10, 512, None), "m3.2xlarge": (10, 512, None),
    "m4.large": (10, 512, None), "m4.xlarge": (10, 1024, None), "m4.2xlarge": (10, 1536, None),
    "m4.4xlarge": (10, 1536, None), "m4.10xlarge": (10, 1536, None), "m5.large": (10, 512, 1024),
    "m5.xlarge": (10, 1024, 2048), "m5.2xlarge": (10, 1536, 3072), "m5.4xlarge": (10, 3072, 6144),
    "m5.12xlarge": (10, 9216, 18432), "m6g.large": (10, 512, 1024), "m6g.xlarge": (10, 1024, 2048),
    "m6g.2xlarge": (10, 1536, 3072), "m6g.4xlarge": (10, 3072, 6144),
    "m6g.8xlarge": (10, 6144, 12288), "m6g.12xlarge": (10, 9216, 18432),
    "c4.large": (10, 100, None), "c4.xlarge": (10, 512, None), "c4.2xlarge": (10, 1024, None),
    "c4.4xlarge": (10, 1536, None), "c4.8xlarge": (10, 1536, None), "c5.large": (10, 256, 256),
    "c5.xlarge": (10, 512, 512), "c5.2xlarge": (10, 1024, 1024), "c5.4xlarge": (10, 1536, 1536),
    "c5.9xlarge": (10, 3584, 3584), "c5.18xlarge": (10, 7168, 7168), "c6g.large": (10, 256, 256),
    "c6g.xlarge": (10, 512, 512), "c6g.2xlarge": (10, 1024, 1024), "c6g.4xlarge": (10, 1536, 1536),
    "c6g.8xlarge": (10, 3072, 3072), "c6g.12xlarge": (10, 4608, 4608), "r3.large": (10, 512, None),
    "r3.xlarge": (10, 512, None), "r3.2xlarge": (10, 512, None), "r3.4xlarge": (10, 512, None),
    "r3.8xlarge": (10, 512, None), "r4.large": (10, 1024, None), "r4.xlarge": (10, 1536, None),
    "r4.2xlarge": (10, 1536, None), "r4.4xlarge": (10, 1536, None), "r4.8xlarge": (10, 1536, None),
    "r4.16xlarge": (10, 1536, None), "r5.large": (10, 1024, 2048), "r5.xlarge": (10, 1536, 3072),
    "r5.2xlarge": (10, 3072, 6144), "r5.4xlarge": (10, 6144, 12288),
    "r5.12xlarge": (10, 12288, 24576), "r6g.large": (10, 1024, 2048),
    "r6g.xlarge": (10, 1536, 3072), "r6g.2xlarge": (10, 3072, 6144),
    "r6g.4xlarge": (10, 6144, 12288), "r6g.8xlarge": (10, 8192, 16384),
    "r6g.12xlarge": (10, 12288, 24576), "i2.xlarge": (10, 512, None), "i2.2xlarge": (10, 512, None),
    "or1.medium": (20, None, 768), "or1.large": (20, None, 1532), "or1.xlarge": (20, None, 3072),
    "or1.2xlarge": (20, None, 6144), "or1.4xlarge": (20, None, 12288),
    "or1.8xlarge": (20, None, 16384), "or1.12xlarge": (20, None, 24576),
    "or1.16xlarge": (20, None, 36864), "or2.medium": (20, None, 768), "or2.large": (20, None, 1532),
    "or2.xlarge": (20, None, 3072), "or2.2xlarge": (20, None, 6144),
    "or2.4xlarge": (20, None, 12288), "or2.8xlarge": (20, None, 16384),
    "or2.12xlarge": (20, None, 24576), "or2.16xlarge": (20, None, 36864),
    "om2.large": (20, None, 768), "om2.xlarge": (20, None, 2048), "om2.2xlarge": (20, None, 3072),
    "om2.4xlarge": (20, None, 6144), "om2.8xlarge": (20, None, 12288),
    "om2.12xlarge": (20, None, 18432), "om2.16xlarge": (20, None, 24576),
    "C7g.large": (10, None, 256), "C7g.xlarge": (10, None, 512), "C7g.2xlarge": (10, None, 1024),
    "C7g.4xlarge": (10, None, 1536), "C7g.8xlarge": (10, None, 3072),
    "C7g.12xlarge": (10, None, 4608), "C7g.16xlarge": (10, None, 6144),
    "M7g.medium": (10, None, 512), "M7g.large": (10, None, 768), "M7g.xlarge": (10, None, 2048),
    "M7g.2xlarge": (10, None, 3072), "M7g.4xlarge": (10, None, 6144),
    "M7g.8xlarge": (10, None, 12288), "M7g.12xlarge": (10, None, 18432),
    "M7g.16xlarge": (10, None, 24576), "R7g.medium": (10, None, 768), "R7g.large": (10, None, 1536),
    "R7g.xlarge": (10, None, 3072), "R7g.2xlarge": (10, None, 6144),
    "R7g.4xlarge": (10, None, 12288), "R7g.8xlarge": (10, None, 16384),
    "R7g.12xlarge": (10, None, 24576), "R7g.16xlarge": (10, None, 36864),
    "c7i.large": (10, None, 256), "c7i.xlarge": (10, None, 512), "c7i.2xlarge": (10, None, 1024),
    "c7i.4xlarge": (10, None, 1536), "c7i.8xlarge": (10, None, 3072),
    "c7i.12xlarge": (10, None, 4608), "c7i.16xlarge": (10, None, 6144),
    "m7i.large": (10, None, 768), "m7i.xlarge": (10, None, 2048), "m7i.2xlarge": (10, None, 3072),
    "m7i.4xlarge": (10, None, 6144), "m7i.8xlarge": (10, None, 12288),
    "m7i.12xlarge": (10, None, 18432), "m7i.16xlarge": (10, None, 24576),
    "r7i.large": (10, None, 1536), "r7i.xlarge": (10, None, 3072), "r7i.2xlarge": (10, None, 6144),
    "r7i.4xlarge": (10, None, 12288), "r7i.8xlarge": (10, None, 16384),
    "r7i.12xlarge": (10, None, 24576),
    "c8g.large": (10, None, 256), "c8g.xlarge": (10, None, 512), "c8g.2xlarge": (10, None, 1024),
    "c8g.4xlarge": (10, None, 1536), "c8g.8xlarge": (10, None, 3072),
    "c8g.12xlarge": (10, None, 4608), "c8g.16xlarge": (10, None, 6144),
    "m8g.medium": (10, None, 512), "m8g.large": (10, None, 768), "m8g.xlarge": (10, None, 2048),
    "m8g.2xlarge": (10, None, 3072), "m8g.4xlarge": (10, None, 6144),
    "m8g.8xlarge": (10, None, 12288), "m8g.12xlarge": (10, None, 18432),
    "m8g.16xlarge": (10, None, 24576), "r8g.medium": (10, None, 768), "r8g.large": (10, None, 1532),
    "r8g.xlarge": (10, None, 3072), "r8g.2xlarge": (10, None, 6144),
    "r8g.4xlarge": (10, None, 12288), "r8g.8xlarge": (10, None, 16384),
    "r8g.12xlarge": (10, None, 24576), "r8g.16xlarge": (10, None, 36864),
}


def _validate_ebs_volume(rec: dict) -> None:
    ebs = rec.get("EBSOptions") or {}
    if not ebs.get("EBSEnabled") or not isinstance(ebs.get("VolumeSize"), int):
        return
    instance_type = (rec.get("ClusterConfig") or {}).get("InstanceType", "")
    limits = _EBS_VOLUME_LIMITS.get(instance_type.removesuffix(".search"))
    column = {"gp2": 1, "gp3": 2}.get(ebs.get("VolumeType"))
    if not limits or column is None or limits[column] is None:
        return
    low, high = limits[0], limits[column]
    if not low <= ebs["VolumeSize"] <= high:
        raise OpenSearchServiceError(
            409, "LimitExceededException",
            f"Volume size must be between {low} and {high} for {instance_type} "
            f"instance type and version {rec.get('EngineVersion')}",
        )


_DEFAULT_ADVANCED_OPTIONS = {
    "override_main_response_version": "false",
    "rest.action.multi.allow_explicit_index": "true",
}


def _default_advanced_options(override=None):
    return {**_DEFAULT_ADVANCED_OPTIONS, **(override or {})}


def _default_endpoint_options(override=None):
    base = dict(override) if override is not None else {
        "EnforceHTTPS": True, "TLSSecurityPolicy": "Policy-Min-TLS-1-2-2019-07"}
    base.setdefault("CustomEndpointEnabled", False)
    return base


def _default_software_update_options(override=None):
    base = dict(override) if override is not None else {"AutoSoftwareUpdateEnabled": False}
    base.setdefault("UseLatestServiceSoftwareForBlueGreen", True)
    return base


def _normalise_access_policies(policy):
    """AWS stores the policy document as compact JSON."""
    if not isinstance(policy, str) or not policy.strip():
        return policy
    try:
        return json.dumps(json.loads(policy), separators=(",", ":"))
    except ValueError:
        return policy


def _normalise_vpc_options(options):
    if not isinstance(options, dict):
        return None

    subnet_ids = list(options.get("SubnetIds") or [])
    security_group_ids = list(options.get("SecurityGroupIds") or [])
    if not subnet_ids and not security_group_ids:
        return None

    out = dict(options)
    out["SubnetIds"] = subnet_ids
    out["SecurityGroupIds"] = security_group_ids
    out.setdefault("VPCId", "vpc-ministack")
    out.setdefault(
        "AvailabilityZones",
        [f"{get_region()}{chr(ord('a') + idx)}" for idx, _ in enumerate(subnet_ids or ["default"])],
    )
    return out


def _set_vpc_options(rec: dict, options) -> None:
    vpc_options = _normalise_vpc_options(options)
    endpoint = rec.get("_Endpoint") or rec.get("Endpoint")
    endpoints = rec.get("Endpoints") or {}
    endpoint = endpoint or endpoints.get("vpc")

    if vpc_options:
        rec["VPCOptions"] = vpc_options
        if endpoint:
            rec["_Endpoint"] = endpoint
            rec["Endpoints"] = {"vpc": endpoint}
        rec.pop("Endpoint", None)
        return

    rec.pop("VPCOptions", None)
    rec.pop("Endpoints", None)
    if endpoint:
        rec["_Endpoint"] = endpoint
        rec["Endpoint"] = endpoint


def _publish_deferred_start(name, created_record, spawned):
    host, port, cid, dash_endpoint, dash_cid = spawned
    # Publish under the lock: a DeleteDomain must not land between the
    # existence check and the write. Identity, not truthiness — a domain
    # recreated under the same name is a different resource.
    with resource_lock("opensearch", name):
        live = _domains.get(name)
        orphaned = live is not created_record or live.get("_deleting")
        if not orphaned:
            if host:
                # Both `_Endpoint` and the public endpoint key (`Endpoints["vpc"]`
                # for VPC domains, `Endpoint` otherwise). Create left the
                # placeholder address, so updating only `Endpoint` left VPC
                # domains with a stale `Endpoints["vpc"]` and a stray `Endpoint`.
                endpoint = f"{host}:{port}"
                live["_Endpoint"] = endpoint
                live["_ContainerId"] = cid
                if live.get("VPCOptions"):
                    live["Endpoints"] = {"vpc": endpoint}
                    live.pop("Endpoint", None)
                else:
                    live["Endpoint"] = endpoint
            if dash_endpoint:
                live["DashboardEndpoint"] = dash_endpoint
            if dash_cid:
                live["_DashboardsContainerId"] = dash_cid
            live["Processing"] = False
            live["DomainProcessingStatus"] = "Active"
    if orphaned:
        # Nothing references it and the reaper never touches a running
        # container. Outside the lock: Docker calls never hold it.
        _remove_container_by_id(cid)
        _remove_container_by_id(dash_cid)
        _remove_volume_by_name(created_record.get("_DataVolumeName", ""))


def _new_domain_record(name, payload):
    engine_version = payload.get("EngineVersion", _DEFAULT_VERSION)
    cluster_cfg = _default_cluster_config(payload.get("ClusterConfig"))
    ebs_opts = _default_ebs_options(payload.get("EBSOptions"))
    access_policies = _normalise_access_policies(payload.get("AccessPolicies", ""))
    data_volume = _initial_data_volume_name(name)

    _dc = _get_docker() if DATAPLANE_ENABLED else None
    _target_image = _image_for_engine_version(engine_version)
    _deferred = bool(_dc) and not _image_is_local(_dc, apply_image_prefix(_target_image))
    if _deferred:
        # Cold image cache: the OpenSearch image is ~1 GB and pulling it inside
        # CreateDomain would block the API for minutes. AWS reports
        # Processing=True and provisions asynchronously; do the same.
        host, port, cid, dash_endpoint, dash_cid = "localhost", BASE_PORT, None, None, None
    else:
        host, port, cid, dash_endpoint, dash_cid = _spawn_dataplane_with_options(
            name, engine_version, _SpawnOptions(volume_name=data_volume)
        )
    endpoint = f"{host}:{port}"

    rec = {
        "DomainId": f"{get_account_id()}/{name}",
        "DomainName": name,
        "ARN": _arn(name),
        "Created": True,
        "Deleted": False,
        "Endpoint": endpoint,
        "Processing": _deferred,
        "DomainProcessingStatus": "Creating" if _deferred else "Active",
        "UpgradeProcessing": False,
        "EngineVersion": engine_version,
        "ClusterConfig": cluster_cfg,
        "EBSOptions": ebs_opts,
        "AccessPolicies": access_policies,
        "SnapshotOptions": payload.get(
            "SnapshotOptions", {"AutomatedSnapshotStartHour": 0}
        ),
        "CognitoOptions": payload.get("CognitoOptions", {"Enabled": False}),
        "EncryptionAtRestOptions": payload.get(
            "EncryptionAtRestOptions", {"Enabled": False}
        ),
        "NodeToNodeEncryptionOptions": payload.get(
            "NodeToNodeEncryptionOptions", {"Enabled": False}
        ),
        "AdvancedOptions": _default_advanced_options(payload.get("AdvancedOptions")),
        "ServiceSoftwareOptions": {
            "CurrentVersion": engine_version,
            "NewVersion": "",
            "UpdateAvailable": False,
            "Cancellable": False,
            "UpdateStatus": "COMPLETED",
            "Description": "",
            "AutomatedUpdateDate": 0,
            "OptionalDeployment": True,
        },
        "DomainEndpointOptions": _default_endpoint_options(payload.get("DomainEndpointOptions")),
        "AdvancedSecurityOptions": payload.get(
            "AdvancedSecurityOptions",
            {"Enabled": False, "InternalUserDatabaseEnabled": False},
        ),
        "ChangeProgressDetails": {},
        "OffPeakWindowOptions": payload.get(
            "OffPeakWindowOptions", {"Enabled": False}
        ),
        "SoftwareUpdateOptions": _default_software_update_options(
            payload.get("SoftwareUpdateOptions")
        ),
        "_Endpoint": endpoint,
        "_CreatedTime": _now(),
        "_UpdatedTime": _now(),
        "_ContainerId": cid,
        "_DashboardsContainerId": dash_cid,
        "_DataVolumeName": data_volume,
        "_DataplaneOwned": any((cid, _deferred)),
    }
    _set_vpc_options(rec, payload.get("VPCOptions"))
    rec["_AutoTuneInput"] = {}
    _set_auto_tune(rec, payload.get("AutoTuneOptions"))
    for key in _OPTIONAL_DOMAIN_OPTIONS:
        if key in payload:
            rec[key] = copy.deepcopy(payload[key])
    if dash_endpoint:
        rec["DashboardEndpoint"] = dash_endpoint
    if _deferred:
        # Pull + start off the request path. The domain reports Processing=True
        # until this lands, exactly as AWS does.
        created_record = rec

        def _finish_domain_start():
            try:
                spawned = _spawn_dataplane_with_options(
                    name, engine_version, _SpawnOptions(volume_name=data_volume)
                )
            except Exception:
                logger.warning("OpenSearch: deferred dataplane start failed for %s", name)
                spawned = (None, None, None, None, None)
            _publish_deferred_start(name, created_record, spawned)

        # Handed to the caller rather than started here: this function builds
        # the record, and `_domains[name]` is not assigned until afterwards. A
        # finisher started now can win that race, find no record, and tear down
        # the container it just created — the domain then never becomes
        # available. Started once the record is registered.
        rec["_deferred_start"] = _finish_domain_start
    return rec


def _option_status(create_ts, update_ts, version=1, state="Active"):
    return {
        "CreationDate": create_ts,
        "UpdateDate": update_ts,
        "UpdateVersion": version,
        "State": state,
        "PendingDeletion": False,
    }


def _domain_config(rec: dict) -> dict:
    """Wrap each top-level option in {Options, Status} per AWS DomainConfig shape."""
    create = rec.get("_CreatedTime", _now())
    update = rec.get("_UpdatedTime", create)
    status = _option_status(create, update)

    def wrap(value):
        return {"Options": value, "Status": dict(status)}

    config = {
        "EngineVersion": wrap(rec["EngineVersion"]),
        "ClusterConfig": wrap(rec["ClusterConfig"]),
        "EBSOptions": wrap(rec["EBSOptions"]),
        "AccessPolicies": wrap(rec["AccessPolicies"]),
        "SnapshotOptions": wrap(rec["SnapshotOptions"]),
        "CognitoOptions": wrap(rec["CognitoOptions"]),
        "EncryptionAtRestOptions": wrap(rec["EncryptionAtRestOptions"]),
        "NodeToNodeEncryptionOptions": wrap(rec["NodeToNodeEncryptionOptions"]),
        "AdvancedOptions": wrap(rec["AdvancedOptions"]),
        "DomainEndpointOptions": wrap(rec["DomainEndpointOptions"]),
        "AdvancedSecurityOptions": wrap({
            k: copy.deepcopy(v)
            for k, v in rec["AdvancedSecurityOptions"].items()
            if k != "MasterUserOptions"
        }),
        "AutoTuneOptions": {
            "Options": copy.deepcopy(_auto_tune_input(rec)),
            "Status": {"CreationDate": create, "UpdateDate": update, "UpdateVersion": 1,
                       "State": rec["AutoTuneOptions"].get("State", "DISABLED"),
                       "PendingDeletion": False},
        },
        "ChangeProgressDetails": rec.get("ChangeProgressDetails", {}),
        "OffPeakWindowOptions": wrap(rec["OffPeakWindowOptions"]),
        "SoftwareUpdateOptions": wrap(rec["SoftwareUpdateOptions"]),
    }
    if rec.get("VPCOptions"):
        config["VPCOptions"] = wrap(rec["VPCOptions"])
    for key in _OPTIONAL_DOMAIN_OPTIONS:
        if key in rec:
            config[key] = wrap(copy.deepcopy(rec[key]))
    return config


def _normalise_tags(tag_list):
    """Return an exact, detached tag set with the last value winning by key."""
    by_key = {}
    for tag in tag_list or []:
        detached = copy.deepcopy(tag)
        by_key[detached.get("Key", "")] = detached
    return list(by_key.values())


def _desired_modeled_configuration(payload):
    """Expand a full create-shaped payload into the desired domain state."""
    return {
        "EngineVersion": copy.deepcopy(payload.get("EngineVersion", _DEFAULT_VERSION)),
        "ClusterConfig": _default_cluster_config(copy.deepcopy(payload.get("ClusterConfig"))),
        "EBSOptions": _default_ebs_options(copy.deepcopy(payload.get("EBSOptions"))),
        "AccessPolicies": _normalise_access_policies(payload.get("AccessPolicies", "")),
        "SnapshotOptions": copy.deepcopy(payload.get(
            "SnapshotOptions", {"AutomatedSnapshotStartHour": 0}
        )),
        "CognitoOptions": copy.deepcopy(payload.get("CognitoOptions", {"Enabled": False})),
        "EncryptionAtRestOptions": copy.deepcopy(payload.get(
            "EncryptionAtRestOptions", {"Enabled": False}
        )),
        "NodeToNodeEncryptionOptions": copy.deepcopy(payload.get(
            "NodeToNodeEncryptionOptions", {"Enabled": False}
        )),
        "AdvancedOptions": _default_advanced_options(copy.deepcopy(payload.get("AdvancedOptions"))),
        "DomainEndpointOptions": _default_endpoint_options(
            copy.deepcopy(payload.get("DomainEndpointOptions"))
        ),
        "AdvancedSecurityOptions": copy.deepcopy(payload.get(
            "AdvancedSecurityOptions",
            {"Enabled": False, "InternalUserDatabaseEnabled": False},
        )),
        "VPCOptions": _normalise_vpc_options(copy.deepcopy(payload.get("VPCOptions"))),
        "AutoTuneOptions": copy.deepcopy(payload.get("AutoTuneOptions", {"State": "DISABLED"})),
        "OffPeakWindowOptions": copy.deepcopy(payload.get(
            "OffPeakWindowOptions", {"Enabled": False}
        )),
        "SoftwareUpdateOptions": _default_software_update_options(
            copy.deepcopy(payload.get("SoftwareUpdateOptions"))
        ),
    }


def create_domain_record(payload, compatibility_properties=None):
    """Create a domain through the shared management-plane lifecycle.

    Internal callers receive the live private record. HTTP handlers pass it
    through ``_public`` before serialising it.
    """
    detached_payload = copy.deepcopy(payload or {})
    name = detached_payload.get("DomainName")
    if not name:
        raise OpenSearchServiceError(400, "ValidationException", "DomainName is required")
    if not _NAME_RE.match(name):
        raise OpenSearchServiceError(
            400,
            "ValidationException",
            "DomainName must start with a lowercase letter, contain only "
            "lowercase letters, digits, and hyphens, and be 3-28 characters",
        )
    if name in _domains:
        raise OpenSearchServiceError(
            409, "ResourceAlreadyExistsException", f"Domain already exists: {name}"
        )
    _validate_ebs_volume({
        "EBSOptions": _default_ebs_options(detached_payload.get("EBSOptions")),
        "ClusterConfig": _default_cluster_config(detached_payload.get("ClusterConfig")),
        "EngineVersion": detached_payload.get("EngineVersion", _DEFAULT_VERSION),
    })

    rec = None
    try:
        rec = _new_domain_record(name, detached_payload)
        if compatibility_properties is not None:
            rec["_CloudFormationCompatibility"] = copy.deepcopy(
                compatibility_properties
            )
        _domains[name] = rec
        tags = _normalise_tags(detached_payload.get("TagList"))
        if tags:
            _tags[rec["ARN"]] = tags
        else:
            _tags.pop(rec["ARN"], None)
        _record_change(name, rec, [])
        # Only now — the finisher looks the record up by name and reclaims what
        # it started if it is not there, so it must not run before this.
        deferred_start = rec.pop("_deferred_start", None)
        if deferred_start is not None:
            spawn_background(contextvars.copy_context().run, deferred_start,
                             thread_name=f"ministack-opensearch-start-{name}")
        return rec
    except Exception:
        if rec is not None:
            _teardown_dataplane(rec)
        _teardown_named_dataplane(name)
        _domains.pop(name, None)
        _tags.pop(_arn(name), None)
        _change_progress.pop(name, None)
        raise


def wait_until_processed(rec, timeout=_PROCESSING_WAIT_SECONDS, interval=1.0):
    """Block while the domain is Processing: CloudFormation completes it only then, with its endpoint."""
    deadline = time.monotonic() + timeout
    while rec.get("Processing"):
        if time.monotonic() >= deadline:
            raise OpenSearchServiceError(
                500, "InternalException",
                f"Domain {rec.get('DomainName', '')} still processing after {timeout:.0f}s",
            )
        time.sleep(interval)


def update_domain_from_cloudformation(name, payload, compatibility_properties):
    """Apply a complete CloudFormation desired state to an existing domain."""
    rec = _domains.get(name)
    if not rec:
        raise OpenSearchServiceError(
            409, "ResourceNotFoundException", f"Domain not found: {name}"
        )

    detached_payload = copy.deepcopy(payload or {})
    desired = _desired_modeled_configuration(detached_payload)
    detached_compatibility = copy.deepcopy(compatibility_properties or {})
    desired_tags = _normalise_tags(detached_payload.get("TagList"))
    current_tags = _normalise_tags(_tags.get(rec["ARN"]) or [])

    changed_properties = []
    for key in _MODELED_DOMAIN_PROPERTIES:
        wanted = desired[key]
        current = rec.get(key)
        if key == "VPCOptions":
            current = rec.get("VPCOptions")
        if current != wanted:
            changed_properties.append(key)
            if key == "VPCOptions":
                _set_vpc_options(rec, wanted)
            else:
                rec[key] = copy.deepcopy(wanted)
                if key == "AutoTuneOptions":
                    rec.pop("_AutoTuneInput", None)
                if key == "EngineVersion":
                    rec["ServiceSoftwareOptions"]["CurrentVersion"] = wanted

    if rec.get("_CloudFormationCompatibility", {}) != detached_compatibility:
        rec["_CloudFormationCompatibility"] = detached_compatibility
        changed_properties.append("CompatibilityProperties")

    if current_tags != desired_tags:
        if desired_tags:
            _tags[rec["ARN"]] = desired_tags
        else:
            _tags.pop(rec["ARN"], None)

    if changed_properties:
        rec["_UpdatedTime"] = _now()
        _record_change(name, rec, changed_properties)
    return rec


_CHANGE_STAGES = {
    "DomainEndpointOptions": ("Applying endpoint related changes",
                              "Successfully applied endpoint related changes."),
    "EBSOptions": ("Applying volume related changes", "Successfully applied volume related changes."),
}


def _change_property_entries(rec, key):
    """CompletedProperties entries as AWS writes them: "<Name> : <compact JSON>"."""
    value = _option_snapshot(rec, key)
    if value is None:
        return [key]
    if key == "ClusterConfig" and isinstance(value, dict):
        return [f"ClusterConfig.{k} : {json.dumps({k: v}, separators=(',', ':'))}"
                for k, v in sorted(value.items())]
    if isinstance(value, (dict, list)):
        return [f"{key} : {json.dumps(value, sort_keys=True, separators=(',', ':'))}"]
    if isinstance(value, bool):
        return [f"{key} : {json.dumps(value)}"]
    return [f"{key} : {value}"]


def _record_pending_change(name, rec, pending_entries):
    """Register an in-flight change in _Changes and _change_progress so polling
    DescribeDomainChangeProgress with the returned ChangeId reports PENDING."""
    now = _now()
    change_id = new_uuid()
    progress = {
        "ChangeId": change_id,
        "StartTime": now,
        "LastUpdatedTime": now,
        "Status": "PENDING",
        "PendingProperties": list(pending_entries),
        "CompletedProperties": [],
        "TotalNumberOfStages": 0,
        "ConfigChangeStatus": "Pending",
        "InitiatedBy": "CUSTOMER",
    }
    _change_progress[name] = progress
    rec.setdefault("_Changes", {})[change_id] = progress
    rec["ChangeProgressDetails"] = {
        "ChangeId": change_id,
        "ConfigChangeStatus": "Pending",
        "InitiatedBy": "CUSTOMER",
        "StartTime": now,
        "LastUpdatedTime": now,
    }
    return change_id


def _fail_change(name, rec, change_id):
    now = _now()
    existing = (rec.get("_Changes") or {}).get(change_id) or {}
    start_time = existing.get("StartTime", now)
    progress = {
        "ChangeId": change_id,
        "StartTime": start_time,
        "LastUpdatedTime": now,
        "Status": "FAILED",
        "PendingProperties": [],
        "CompletedProperties": [],
        "TotalNumberOfStages": 0,
        "ConfigChangeStatus": "Failed",
        "InitiatedBy": "CUSTOMER",
    }
    _change_progress[name] = progress
    rec.setdefault("_Changes", {})[change_id] = progress
    rec["ChangeProgressDetails"] = {
        "ChangeId": change_id,
        "ConfigChangeStatus": "Failed",
        "InitiatedBy": "CUSTOMER",
        "StartTime": start_time,
        "LastUpdatedTime": now,
    }


def _apply_change_progress(rec, completed_properties, change_id=None):
    """Apply a completed configuration change to `rec` and return its progress record."""
    now = _now()
    change_id = change_id or new_uuid()
    existing = (rec.get("_Changes") or {}).get(change_id) or {}
    start_time = existing.get("StartTime", now)
    entries = []
    for key in completed_properties:
        entries.extend(_change_property_entries(rec, key))
    progress = {
        "ChangeId": change_id,
        "StartTime": start_time,
        "LastUpdatedTime": now,
        "Status": "COMPLETED",
        "PendingProperties": [],
        "CompletedProperties": entries,
        "TotalNumberOfStages": 0,
        "ConfigChangeStatus": "Completed",
        "InitiatedBy": "CUSTOMER",
    }
    if len(completed_properties) == 1 and completed_properties[0] in _CHANGE_STAGES:
        stage_name, description = _CHANGE_STAGES[completed_properties[0]]
        progress["ChangeProgressStages"] = [
            {"Name": "Validation", "Status": "COMPLETED", "Description": "Validation Succeeded.",
             "LastUpdated": now},
            {"Name": stage_name, "Status": "COMPLETED", "Description": description, "LastUpdated": now},
        ]
        progress["TotalNumberOfStages"] = 2
    rec.setdefault("_Changes", {})[change_id] = progress
    rec["ChangeProgressDetails"] = {
        "ChangeId": change_id,
        "ConfigChangeStatus": "Completed",
        "InitiatedBy": "CUSTOMER",
        "StartTime": start_time,
        "LastUpdatedTime": now,
    }
    return progress


def _record_change(name, rec, completed_properties, change_id=None):
    """Record a completed configuration change, reported by DescribeDomainChangeProgress and
    summarized on the domain's ChangeProgressDetails under the same ChangeId. Earlier changes
    stay readable by their ChangeId (real AWS, us-west-2)."""
    _change_progress[name] = _apply_change_progress(rec, completed_properties, change_id=change_id)


def delete_domain_record(name, missing_ok=False):
    """Delete all domain-owned state and containers, optionally idempotently."""
    # Claim under the lock so a deferred start cannot publish into a record we
    # are removing. Teardown itself stays outside — it calls Docker.
    with resource_lock("opensearch", name):
        rec = _domains.pop(name, None)
        if rec:
            rec["_deleting"] = True
    if not rec and not missing_ok:
        raise OpenSearchServiceError(
            404, "ResourceNotFoundException", f"Domain not found: {name}"
        )
    if rec:
        _teardown_dataplane(rec)
        arn = rec.get("ARN", _arn(name))
    else:
        arn = _arn(name)
    _teardown_named_dataplane(name)
    default_vol = _data_volume_name(name)
    tracked_vol = rec.get("_DataVolumeName") if rec else None
    if tracked_vol:
        _remove_volume_by_name(tracked_vol)
    if default_vol != tracked_vol:
        _remove_volume_by_name(default_vol)
    _tags.pop(arn, None)
    _change_progress.pop(name, None)
    return rec


# ---------------------------------------------------------------------------
# Path matching
# ---------------------------------------------------------------------------

_DOMAIN_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?domain(?:/(?P<name>[^/]+))?/?$")
_DOMAIN_INFO_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?domain-info/?$")
_DOMAIN_CONFIG_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?domain/(?P<name>[^/]+)/config/?$")
_DOMAIN_PROGRESS_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?domain/(?P<name>[^/]+)/progress/?$")
_DOMAIN_DRY_RUN_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?domain/(?P<name>[^/]+)/dryRun/?$")
_UPGRADE_DOMAIN_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?upgradeDomain/?$")
_UPGRADE_STATUS_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?upgradeDomain/(?P<name>[^/]+)/status/?$")
_UPGRADE_HISTORY_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?upgradeDomain/(?P<name>[^/]+)/history/?$")
_VERSIONS_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?versions/?$")
_COMPAT_RE = re.compile(r"^/2021-01-01/(?:opensearch/)?compatibleVersions/?$")
_TAGS_RE = re.compile(r"^/2021-01-01/tags/?$")
_TAGS_REMOVAL_RE = re.compile(r"^/2021-01-01/tags-removal/?$")
# Package management. The literal sub-paths (update/describe/associate/
# dissociate) are matched before the generic ``packages/{PackageID}`` so those
# segments aren't captured as an id.
_PACKAGES_RE = re.compile(r"^/2021-01-01/packages/?$")
_PACKAGES_UPDATE_RE = re.compile(r"^/2021-01-01/packages/update/?$")
_PACKAGES_DESCRIBE_RE = re.compile(r"^/2021-01-01/packages/describe/?$")
_PACKAGES_ASSOCIATE_RE = re.compile(
    r"^/2021-01-01/packages/associate/(?P<pid>[^/]+)/(?P<domain>[^/]+)/?$")
_PACKAGES_DISSOCIATE_RE = re.compile(
    r"^/2021-01-01/packages/dissociate/(?P<pid>[^/]+)/(?P<domain>[^/]+)/?$")
_PACKAGE_RE = re.compile(r"^/2021-01-01/packages/(?P<pid>[^/]+)/?$")
_DOMAIN_PACKAGES_RE = re.compile(
    r"^/2021-01-01/(?:opensearch/)?domain/(?P<name>[^/]+)/packages/?$")


def _qp(query_params, key) -> str:
    if not query_params:
        return ""
    v = query_params.get(key)
    if isinstance(v, list):
        return v[0] if v else ""
    return v or ""


# ---------------------------------------------------------------------------
# Operation handlers
# ---------------------------------------------------------------------------

def _create_domain(payload):
    try:
        rec = create_domain_record(payload)
    except OpenSearchServiceError as exc:
        return _error(exc.status, exc.code, exc.message)
    return _json(200, {"DomainStatus": _public(rec)})


def _describe_domain(name):
    rec = _domains.get(name)
    if not rec:
        return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
    return _json(200, {"DomainStatus": _public(rec)})


def _delete_domain(name):
    try:
        rec = delete_domain_record(name)
    except OpenSearchServiceError as exc:
        return _error(exc.status, exc.code, exc.message)
    out = dict(rec)
    out["Deleted"] = True
    out["Processing"] = True
    out["DomainProcessingStatus"] = "Deleting"
    return _json(200, {"DomainStatus": _public(out)})


def _list_domain_names(query_params):
    engine_filter = _qp(query_params, "engineType")
    out = []
    for name, rec in _domains.items():
        etype = _engine_type(rec.get("EngineVersion", _DEFAULT_VERSION))
        if engine_filter and etype != engine_filter:
            continue
        out.append({"DomainName": name, "EngineType": etype})
    return _json(200, {"DomainNames": out})


def _describe_domains(payload):
    names = payload.get("DomainNames") or []
    statuses = []
    for n in names:
        rec = _domains.get(n)
        if rec:
            statuses.append(_public(rec))
    return _json(200, {"DomainStatusList": statuses})


def _merge_option_dict(existing, update):
    if not isinstance(existing, dict) or not isinstance(update, dict):
        return copy.deepcopy(update)
    merged = copy.deepcopy(existing)
    for key, value in update.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _merge_option_dict(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _merge_vpc_options(rec: dict, update) -> None:
    existing = rec.get("VPCOptions")
    if not isinstance(existing, dict) or not isinstance(update, dict):
        _set_vpc_options(rec, update)
        return
    if not update:
        _set_vpc_options(rec, update)
        return
    merged = copy.deepcopy(existing)
    if "SubnetIds" in update:
        merged.pop("AvailabilityZones", None)
    merged.update(copy.deepcopy(update))
    _set_vpc_options(rec, merged)


def _option_snapshot(rec: dict, key: str):
    if key == "AutoTuneOptions":
        return copy.deepcopy(_auto_tune_input(rec))
    return copy.deepcopy(rec.get(key))


def _apply_domain_config_updates(rec: dict, payload: dict) -> tuple[list[str], list[str]]:
    requested = []
    changed = []
    for k, v in payload.items():
        if k not in _UPDATABLE_DOMAIN_OPTIONS:
            continue
        requested.append(k)
        before = _option_snapshot(rec, k)
        if k == "VPCOptions":
            _merge_vpc_options(rec, v)
        elif k == "AutoTuneOptions":
            _set_auto_tune(rec, v)
        elif k == "AccessPolicies":
            rec[k] = _normalise_access_policies(v)
        else:
            rec[k] = _merge_option_dict(rec.get(k), v)
            if k == "EBSOptions" and isinstance(rec[k], dict):
                _normalise_ebs_options(rec[k])
        if _option_snapshot(rec, k) != before:
            changed.append(k)
    return requested, changed


def _cluster_config_requires_blue_green(before: dict, after: dict) -> bool:
    two_master_multi_az = (
        bool(before.get("ZoneAwarenessEnabled"))
        and before.get("DedicatedMasterCount") == 2
    )
    if two_master_multi_az and after.get("DedicatedMasterCount") != 2:
        return True
    for key in set(before) | set(after):
        if before.get(key) != after.get(key) and key not in _DYNAMIC_CLUSTER_CONFIG_KEYS:
            return True
    return False


def _ebs_options_requires_blue_green(before: dict, after: dict) -> bool:
    if before.get("EBSEnabled") != after.get("EBSEnabled"):
        return True
    old_size = before.get("VolumeSize")
    new_size = after.get("VolumeSize")
    if isinstance(old_size, int) and isinstance(new_size, int):
        return new_size < old_size
    return False


def _log_publishing_requires_blue_green(before: dict, after: dict) -> bool:
    old_audit = (before.get("AUDIT_LOGS") or {}).get("Enabled", False)
    new_audit = (after.get("AUDIT_LOGS") or {}).get("Enabled", False)
    return not old_audit and bool(new_audit)


def _auto_tune_requires_blue_green(before_rec: dict, after_rec: dict) -> bool:
    before = _auto_tune_input(before_rec)
    after = _auto_tune_input(after_rec)
    if before.get("DesiredState") != "ENABLED":
        return False
    return (
        after.get("DesiredState") == "DISABLED"
        and after.get("RollbackOnDisable") == "DEFAULT_ROLLBACK"
    )


def _option_requires_blue_green(before_rec: dict, after_rec: dict, key: str) -> bool:
    if key in _ALWAYS_BLUE_GREEN_OPTIONS:
        return True
    if key == "AutoTuneOptions":
        return _auto_tune_requires_blue_green(before_rec, after_rec)
    before = before_rec.get(key) or {}
    after = after_rec.get(key) or {}
    if key == "ClusterConfig":
        return _cluster_config_requires_blue_green(before, after)
    if key == "EBSOptions":
        return _ebs_options_requires_blue_green(before, after)
    if key == "LogPublishingOptions":
        return _log_publishing_requires_blue_green(before, after)
    return False


def _evaluate_dry_run(rec: dict, payload: dict) -> tuple[dict, dict]:
    candidate = copy.deepcopy(rec)
    candidate.pop("_DryRuns", None)
    _requested, changed = _apply_domain_config_updates(candidate, payload)
    _validate_ebs_volume(candidate)
    preview = copy.deepcopy(candidate)
    if "ClusterConfig" in changed:
        preview["ClusterConfig"].setdefault(
            "NodeOptions", [{"NodeType": "coordinator", "NodeConfig": {"Enabled": False}}]
        )
    if rec.get("Processing"):
        return preview, {
            "DeploymentType": "Undetermined",
            "Message": (
                "Domain is currently processing other updates. "
                "Please try after the current update is complete."
            ),
        }
    if not changed:
        return preview, {
            "DeploymentType": "None",
            "Message": "No configuration change detected. No deployment action will take place.",
        }
    if any(_option_requires_blue_green(rec, candidate, key) for key in changed):
        return preview, {
            "DeploymentType": "Blue/Green",
            "Message": "This change will require a blue/green deployment.",
        }
    return preview, {
        "DeploymentType": "DynamicUpdate",
        "Message": "This change will be applied dynamically and will not require a blue/green deployment.",
    }


def _update_domain_config(name, payload):
    with resource_lock("opensearch", name):
        rec = _domains.get(name)
        if not rec:
            return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
        if payload.get("DryRun"):
            try:
                preview_rec, dry_run_results = _evaluate_dry_run(rec, payload)
            except OpenSearchServiceError as exc:
                return _error(exc.status, exc.code, exc.message)
            out = {"DomainConfig": _domain_config(preview_rec), "DryRunResults": dry_run_results}
            if payload.get("DryRunMode") == "Verbose":
                out["DryRunProgressStatus"] = _store_dry_run(rec, preview_rec, dry_run_results)
            return _json(200, out)
        candidate = copy.deepcopy(rec)
        requested, changed = _apply_domain_config_updates(candidate, payload)
        try:
            _validate_ebs_volume(candidate)
        except OpenSearchServiceError as exc:
            return _error(exc.status, exc.code, exc.message)
        _apply_domain_config_updates(rec, payload)
        rec["_UpdatedTime"] = _now()

        # Real AWS marks the domain Processing while config rollout happens; we
        # complete immediately because the data plane (if any) doesn't actually
        # re-provision. A snapshot-hour change starts no change on AWS.
        if not requested or any(k != "SnapshotOptions" for k in requested):
            _record_change(name, rec, [k for k in requested if k != "SnapshotOptions"])
        return _json(200, {"DomainConfig": _domain_config(rec)})


def _iso_ms(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ts)) + f".{int(ts * 1000) % 1000:03d}Z"


def _store_dry_run(rec: dict, candidate: dict, results: dict) -> dict:
    """Verbose dry runs are kept for DescribeDryRunProgress; the validation completes at once."""
    stamp = _iso_ms(time.time())
    dry_run_id = new_uuid()
    rec.setdefault("_DryRuns", {})[dry_run_id] = {
        "DryRunProgressStatus": {
            "DryRunId": dry_run_id,
            "DryRunStatus": "succeeded",
            "CreationDate": stamp,
            "UpdateDate": stamp,
        },
        "DryRunConfig": _public(candidate),
        "DryRunResults": copy.deepcopy(results),
    }
    rec["_LastDryRunId"] = dry_run_id
    return {"DryRunId": dry_run_id, "DryRunStatus": "pending", "CreationDate": stamp, "UpdateDate": stamp}


def _describe_dry_run_progress(name, query_params):
    rec = _domains.get(name)
    if not rec:
        return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
    dry_run_id = _qp(query_params, "dryRunId") or rec.get("_LastDryRunId")
    entry = (rec.get("_DryRuns") or {}).get(dry_run_id or "")
    if not entry:
        return _error(404, "ResourceNotFoundException", f"Dry run not found: {dry_run_id}")
    out = {
        "DryRunProgressStatus": copy.deepcopy(entry["DryRunProgressStatus"]),
        "DryRunResults": copy.deepcopy(entry["DryRunResults"]),
    }
    if _qp(query_params, "loadDryRunConfig").lower() == "true":
        out["DryRunConfig"] = copy.deepcopy(entry["DryRunConfig"])
    return _json(200, out)


def _describe_domain_config(name):
    rec = _domains.get(name)
    if not rec:
        return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
    return _json(200, {"DomainConfig": _domain_config(rec)})


def _describe_domain_change_progress(name, query_params):
    rec = _domains.get(name)
    if not rec:
        return _error(400, "BaseException", "No progress information found")
    progress = (rec.get("_Changes") or {}).get(_qp(query_params, "changeid")) or _change_progress.get(name) or {
        "ChangeId": "",
        "StartTime": rec.get("_CreatedTime", _now()),
        "Status": "COMPLETED",
        "PendingProperties": [],
        "CompletedProperties": [],
        "TotalNumberOfStages": 0,
        "ConfigChangeStatus": "Completed",
    }
    return _json(200, {"ChangeProgressStatus": progress})


def _page(items, limit, token):
    try:
        start = max(int(token), 0) if token else 0
    except (TypeError, ValueError):
        start = 0
    try:
        limit = int(limit) if limit else 0
    except (TypeError, ValueError):
        limit = 0
    end = start + limit if limit > 0 else len(items)
    return items[start:end], (str(end) if end < len(items) else None)


def _list_versions(query_params):
    versions, nxt = _page(list(_SUPPORTED_VERSIONS), _qp(query_params, "maxResults"), _qp(query_params, "nextToken"))
    resp = {"Versions": versions}
    if nxt:
        resp["NextToken"] = nxt
    return _json(200, resp)


def _get_compatible_versions(query_params):
    domain = _qp(query_params, "domainName")
    if domain:
        rec = _domains.get(domain)
        if not rec:
            return _error(404, "ResourceNotFoundException", f"Domain not found: {domain}")
        source = rec["EngineVersion"]
        targets = list(_COMPATIBLE_VERSIONS.get(source, ()))
        out = [{"SourceVersion": source, "TargetVersions": targets}] if targets else []
        return _json(200, {"CompatibleVersions": out})
    out = [
        {"SourceVersion": source, "TargetVersions": list(targets)}
        for source, targets in _COMPATIBLE_VERSIONS.items()
    ]
    return _json(200, {"CompatibleVersions": out})


@dataclass
class _UpgradeJob:
    upgrade_id: str
    name: str
    source: str
    target: str
    upgrade_name: str
    perform_check_only: bool = False
    adv_opts: dict | None = None
    history_entry: dict | None = None
    change_id: str = ""
    change_details: dict | None = None
    source_volume: str = ""
    host_port: int | None = None
    dash_port: int | None = None


def _upgrade_steps(perform_check_only: bool, step_status: str, issues=None) -> list[dict]:
    pct = 100.0 if step_status == "SUCCEEDED" else 0.0
    step_issues = list(issues or [])
    if perform_check_only:
        return [{"UpgradeStep": "PRE_UPGRADE_CHECK", "UpgradeStepStatus": step_status, "Issues": step_issues, "ProgressPercent": pct}]
    return [
        {"UpgradeStep": "PRE_UPGRADE_CHECK", "UpgradeStepStatus": "SUCCEEDED", "Issues": [], "ProgressPercent": 100.0},
        {"UpgradeStep": "SNAPSHOT", "UpgradeStepStatus": "SUCCEEDED", "Issues": [], "ProgressPercent": 100.0},
        {"UpgradeStep": "UPGRADE", "UpgradeStepStatus": step_status, "Issues": step_issues, "ProgressPercent": pct},
    ]


def _upgrade_response(job: _UpgradeJob, change_details=None):
    out = {
        "UpgradeId": job.upgrade_id,
        "DomainName": job.name,
        "TargetVersion": job.target,
        "PerformCheckOnly": job.perform_check_only,
    }
    if job.adv_opts:
        out["AdvancedOptions"] = copy.deepcopy(job.adv_opts)
    if change_details is not None:
        out["ChangeProgressDetails"] = copy.deepcopy(change_details)
    return _json(200, out)


def _record_check_only_upgrade(rec: dict, job: _UpgradeJob, now: int) -> None:
    rec["_UpgradeStatus"] = {
        "UpgradeStep": "PRE_UPGRADE_CHECK",
        "StepStatus": "SUCCEEDED",
        "UpgradeName": job.upgrade_name,
    }
    # Real AWS collapses consecutive PerformCheckOnly eligibility checks into
    # the first entry in GetUpgradeHistory (observed by aws-emulator-evaluation-suite).
    if not rec.get("_LastUpgradeWasCheckOnly"):
        rec.setdefault("_UpgradeHistory", []).append({
            "UpgradeName": job.upgrade_name,
            "StartTimestamp": now,
            "UpgradeStatus": "SUCCEEDED",
            "StepsList": _upgrade_steps(True, "SUCCEEDED"),
        })
        rec["_LastUpgradeWasCheckOnly"] = True


def _apply_spawned_dataplane(rec: dict, spawned) -> None:
    host, port, cid, dash_endpoint, dash_cid = spawned
    if host is not None and port is not None:
        endpoint = f"{host}:{port}"
        rec["_Endpoint"] = endpoint
        if rec.get("VPCOptions"):
            rec["Endpoints"] = {"vpc": endpoint}
            rec.pop("Endpoint", None)
        else:
            rec["Endpoint"] = endpoint
            rec.pop("Endpoints", None)
    rec["_ContainerId"] = cid
    rec["_DashboardsContainerId"] = dash_cid
    if dash_endpoint:
        rec["DashboardEndpoint"] = dash_endpoint


def _apply_completed_upgrade(rec: dict, job: _UpgradeJob, now: int, spawned=None) -> dict:
    rec["EngineVersion"] = job.target
    if job.adv_opts:
        rec["AdvancedOptions"] = _merge_option_dict(rec.get("AdvancedOptions"), job.adv_opts)
    if isinstance(rec.get("ServiceSoftwareOptions"), dict):
        rec["ServiceSoftwareOptions"]["CurrentVersion"] = job.target
    rec["_UpdatedTime"] = now
    if spawned is not None:
        _apply_spawned_dataplane(rec, spawned)
    rec["Processing"] = False
    rec["UpgradeProcessing"] = False
    rec["DomainProcessingStatus"] = "Active"
    rec["_UpgradeStatus"] = {
        "UpgradeStep": "UPGRADE",
        "StepStatus": "SUCCEEDED",
        "UpgradeName": job.upgrade_name,
    }
    rec["_LastUpgradeWasCheckOnly"] = False
    completed_steps = _upgrade_steps(False, "SUCCEEDED")
    if job.history_entry is not None:
        job.history_entry["UpgradeStatus"] = "SUCCEEDED"
        job.history_entry["StepsList"] = completed_steps
    else:
        rec.setdefault("_UpgradeHistory", []).append({
            "UpgradeName": job.upgrade_name,
            "StartTimestamp": now,
            "UpgradeStatus": "SUCCEEDED",
            "StepsList": completed_steps,
        })
    return _apply_change_progress(rec, ["EngineVersion"], change_id=job.change_id or None)


def _complete_domain_upgrade(rec: dict, job: _UpgradeJob, now: int, spawned=None) -> None:
    _change_progress[job.name] = _apply_completed_upgrade(rec, job, now, spawned=spawned)


def _fail_domain_upgrade(rec: dict, job: _UpgradeJob, reason: str, restored=None) -> None:
    if restored is not None:
        if restored[2]:
            _apply_spawned_dataplane(rec, restored)
        else:
            rec["_ContainerId"] = None
            rec["_DashboardsContainerId"] = None
            rec.pop("DashboardEndpoint", None)
    rec["Processing"] = False
    rec["UpgradeProcessing"] = False
    rec["DomainProcessingStatus"] = "Active"
    rec["_UpgradeStatus"] = {
        "UpgradeStep": "UPGRADE",
        "StepStatus": "FAILED",
        "UpgradeName": job.upgrade_name,
    }
    rec["_LastUpgradeWasCheckOnly"] = False
    failed_steps = _upgrade_steps(False, "FAILED", issues=[reason])
    if job.history_entry is not None:
        job.history_entry["UpgradeStatus"] = "FAILED"
        job.history_entry["StepsList"] = failed_steps
    if job.change_id:
        _fail_change(job.name, rec, job.change_id)


def _remove_dataplane_containers(cids: tuple) -> None:
    for cid in cids:
        if cid:
            _remove_container_by_id(cid)


def _domain_is_live(name: str, expected_rec: dict) -> bool:
    with resource_lock("opensearch", name):
        return _domains.get(name) is expected_rec


def _spawn_dataplane_safe(domain_name: str, engine_version: str, options: _SpawnOptions) -> tuple:
    try:
        return _spawn_dataplane_with_options(domain_name, engine_version, options)
    except Exception:
        logger.warning("OpenSearch: dataplane spawn failed for %s (%s)", domain_name, engine_version)
        return (None, None, None, None, None)


def _rollback_dataplane(job: _UpgradeJob) -> tuple[tuple, str]:
    docker = _get_docker()
    opts = _SpawnOptions(volume_name=job.source_volume, host_port=job.host_port, dash_port=job.dash_port)
    restored = _spawn_dataplane_safe(job.name, job.source, opts)
    if not restored[2]:
        return restored, f"; rollback spawn failed for {job.source}"
    if docker is not None and _wait_for_engine_ready(docker, restored[2], restored[0], restored[1]):
        return restored, ""
    _remove_dataplane_containers((restored[2], restored[4]))
    return (None, None, None, None, None), f"; rollback engine failed readiness check for {job.source}"


def _finish_failed_upgrade(expected_rec: dict, job: _UpgradeJob, reason: str, rollback: bool) -> None:
    if not _domain_is_live(job.name, expected_rec):
        return
    restored = None
    if rollback:
        restored, suffix = _rollback_dataplane(job)
        reason = f"{reason}{suffix}"
    with resource_lock("opensearch", job.name):
        live = _domains.get(job.name)
        if live is expected_rec:
            _fail_domain_upgrade(live, job, reason, restored=restored)
            return
    if restored is not None:
        _remove_dataplane_containers((restored[2], restored[4]))
        _remove_volume_by_name(job.source_volume)


def _prepare_target_volume(docker, job: _UpgradeJob, target_image: str) -> str | None:
    target_volume = _data_volume_name(job.name, job.upgrade_id[:8])
    _ensure_data_volume(docker, job.source_volume, job.name)
    _ensure_data_volume(docker, target_volume, job.name)
    if _copy_data_volume(docker, job.source_volume, target_volume, target_image):
        return target_volume
    _remove_volume_by_name(target_volume)
    return None


def _snapshot_completed_state(
    expected_rec: dict, job: _UpgradeJob, spawned: tuple, target_volume: str
) -> dict | None:
    """Snapshot service state with the completed upgrade for durable persistence."""
    with resource_lock("opensearch", job.name):
        if _domains.get(job.name) is not expected_rec:
            return None
        state = get_state()
    saved = state["domains"].get(job.name)
    if not isinstance(saved, dict):
        return None
    saved["_DataVolumeName"] = target_volume
    history = saved.get("_UpgradeHistory")
    saved_entry = history[-1] if isinstance(history, list) and history else None
    saved_job = replace(job, history_entry=saved_entry)
    state["change_progress"][job.name] = _apply_completed_upgrade(saved, saved_job, _now(), spawned=spawned)
    return state


def _persist_volume_transition(state: dict, name: str, target_volume: str) -> bool:
    """Persist the active volume swap before deleting the superseded volume."""
    persistence.save_state("opensearch", state)
    persisted = persistence.load_state("opensearch")
    domains = persisted.get("domains") if isinstance(persisted, dict) else None
    if not isinstance(domains, AccountRegionScopedDict):
        return False
    saved = domains.get(name)
    return isinstance(saved, dict) and saved.get("_DataVolumeName") == target_volume


def _cleanup_superseded_volume(
    expected_rec: dict, job: _UpgradeJob, spawned: tuple, target_volume: str
) -> None:
    if not job.source_volume or job.source_volume == target_volume:
        return
    if persistence.PERSIST_STATE and OPENSEARCH_PERSIST:
        state = _snapshot_completed_state(expected_rec, job, spawned, target_volume)
        if state is None or not _persist_volume_transition(state, job.name, target_volume):
            return
    elif not _domain_is_live(job.name, expected_rec):
        return
    _remove_volume_by_name(job.source_volume)


def _publish_completed_upgrade(expected_rec: dict, job: _UpgradeJob, spawned: tuple, target_volume: str) -> None:
    _cleanup_superseded_volume(expected_rec, job, spawned, target_volume)
    with resource_lock("opensearch", job.name):
        live = _domains.get(job.name)
        if live is expected_rec:
            live["_DataVolumeName"] = target_volume
            _complete_domain_upgrade(live, job, _now(), spawned=spawned)
            return
    _remove_dataplane_containers((spawned[2], spawned[4]))
    _remove_volume_by_name(target_volume)


def _run_dataplane_upgrade(expected_rec: dict, old_cids: tuple, job: _UpgradeJob) -> None:
    docker = _get_docker()
    target_image = apply_image_prefix(_image_for_engine_version(job.target))
    if docker is None or not _ensure_image_local(docker, target_image):
        _finish_failed_upgrade(expected_rec, job, f"Failed to pull target image {target_image}", rollback=False)
        return
    if not _domain_is_live(job.name, expected_rec):
        return
    _remove_dataplane_containers(old_cids)
    if not _domain_is_live(job.name, expected_rec):
        return
    target_volume = _prepare_target_volume(docker, job, target_image)
    if target_volume is None:
        _finish_failed_upgrade(expected_rec, job, f"Failed to copy data volume for {job.target}", rollback=True)
        return
    opts = _SpawnOptions(volume_name=target_volume, host_port=job.host_port, dash_port=job.dash_port)
    spawned = _spawn_dataplane_safe(job.name, job.target, opts)
    if not spawned[2] or not _wait_for_engine_ready(docker, spawned[2], spawned[0], spawned[1]):
        _remove_dataplane_containers((spawned[2], spawned[4]))
        _remove_volume_by_name(target_volume)
        _finish_failed_upgrade(expected_rec, job, f"Engine failed readiness check for {job.target}", rollback=True)
        return
    _publish_completed_upgrade(expected_rec, job, spawned, target_volume)


def _validate_upgrade_target(rec: dict | None, name: str, target: str):
    if not rec:
        return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
    source = rec["EngineVersion"]
    if target not in _COMPATIBLE_VERSIONS.get(source, ()):
        return _error(
            400,
            "BaseException",
            f"Failed to submit upgrade. Upgrade from {source.removeprefix('Elasticsearch_')} "
            f"to {target.removeprefix('Elasticsearch_')} not supported.",
        )
    if rec.get("Processing") or rec.get("UpgradeProcessing"):
        return _error(400, "BaseException", "Upgrade failed. Domain has background tasks in progress")
    return None


def _is_dataplane_domain(rec: dict) -> bool:
    if not DATAPLANE_ENABLED or ENDPOINT_OVERRIDE:
        return False
    return bool(rec.get("_ContainerId") or rec.get("_DataplaneOwned"))


def _begin_dataplane_upgrade(rec: dict, job: _UpgradeJob, now: int) -> tuple:
    # Keep _ContainerId pointing at the running container until the target image
    # is ready to swap, so container_reaper and concurrent DeleteDomain see it.
    old_cids = (rec.get("_ContainerId"), rec.get("_DashboardsContainerId"))
    job.source_volume = rec.get("_DataVolumeName") or _data_volume_name(job.name)
    job.host_port = None if DOCKER_NETWORK else _endpoint_port(rec.get("_Endpoint"))
    job.dash_port = _endpoint_port(rec.get("DashboardEndpoint"))
    rec["_DataVolumeName"] = job.source_volume
    rec["Processing"] = True
    rec["UpgradeProcessing"] = True
    rec["DomainProcessingStatus"] = "UpgradingEngineVersion"
    job.history_entry = {
        "UpgradeName": job.upgrade_name,
        "StartTimestamp": now,
        "UpgradeStatus": "IN_PROGRESS",
        "StepsList": _upgrade_steps(False, "IN_PROGRESS"),
    }
    rec.setdefault("_UpgradeHistory", []).append(job.history_entry)
    rec["_UpgradeStatus"] = {
        "UpgradeStep": "UPGRADE",
        "StepStatus": "IN_PROGRESS",
        "UpgradeName": job.upgrade_name,
    }
    rec["_LastUpgradeWasCheckOnly"] = False
    job.change_id = _record_pending_change(job.name, rec, [f"EngineVersion : {job.target}"])
    job.change_details = copy.deepcopy(rec["ChangeProgressDetails"])
    return old_cids


def _upgrade_domain(payload):
    name = payload.get("DomainName")
    target = payload.get("TargetVersion")
    if not name or not target:
        return _error(400, "ValidationException", "DomainName and TargetVersion are required")
    perform_check_only = bool(payload.get("PerformCheckOnly", False))
    adv_opts = payload.get("AdvancedOptions")

    with resource_lock("opensearch", name):
        rec = _domains.get(name)
        err = _validate_upgrade_target(rec, name, target)
        if err:
            return err
        source = rec["EngineVersion"]
        now = _now()
        prefix = "UpgradeDomainCheck" if perform_check_only else "Upgrade"
        job = _UpgradeJob(
            new_uuid(), name, source, target, f"{prefix}_{source}_to_{target}", perform_check_only, adv_opts
        )
        if perform_check_only:
            _record_check_only_upgrade(rec, job, now)
            return _upgrade_response(job)
        if not _is_dataplane_domain(rec):
            _complete_domain_upgrade(rec, job, now)
            return _upgrade_response(job, rec["ChangeProgressDetails"])
        old_cids = _begin_dataplane_upgrade(rec, job, now)
        expected_rec = rec

    spawn_background(_run_dataplane_upgrade, expected_rec, old_cids, job, thread_name=f"opensearch-upgrade-{name}")
    return _upgrade_response(job, job.change_details)


def _get_upgrade_status(name):
    rec = _domains.get(name)
    if not rec:
        return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
    status = rec.get("_UpgradeStatus")
    return _json(200, copy.deepcopy(status) if status else {})


def _get_upgrade_history(name, query_params):
    rec = _domains.get(name)
    if not rec:
        return _error(404, "ResourceNotFoundException", f"Domain not found: {name}")
    entries, nxt = _page(
        list(rec.get("_UpgradeHistory") or []),
        _qp(query_params, "maxResults"),
        _qp(query_params, "nextToken"),
    )
    resp = {"UpgradeHistories": copy.deepcopy(entries)}
    if nxt:
        resp["NextToken"] = nxt
    return _json(200, resp)


def _add_tags(payload):
    arn = payload.get("ARN")
    tag_list = payload.get("TagList") or []
    if not arn:
        return _error(400, "ValidationException", "ARN is required")
    arn, err = _resolve_taggable_opensearch_arn(arn)
    if err:
        return err
    existing = _tags.get(arn) or []
    by_key = {t["Key"]: t for t in existing}
    for t in tag_list:
        by_key[t["Key"]] = t
    _tags[arn] = copy.deepcopy(list(by_key.values()))
    return _json(200, {})


def _list_tags(query_params):
    arn = _qp(query_params, "arn")
    if not arn:
        return _error(400, "ValidationException", "arn query parameter is required")
    arn, err = _resolve_taggable_opensearch_arn(arn)
    if err:
        return err
    return _json(200, {"TagList": copy.deepcopy(list(_tags.get(arn) or []))})


def _remove_tags(payload):
    arn = payload.get("ARN")
    keys = set(payload.get("TagKeys") or [])
    if not arn:
        return _error(400, "ValidationException", "ARN is required")
    arn, err = _resolve_taggable_opensearch_arn(arn)
    if err:
        return err
    existing = _tags.get(arn) or []
    _tags[arn] = [t for t in existing if t["Key"] not in keys]
    return _json(200, {})


# ---------------------------------------------------------------------------
# Packages
# ---------------------------------------------------------------------------
# CRUD + domain association, keyed by the service-generated PackageID. Like the
# domain change-progress model, status transitions complete synchronously:
# a package is AVAILABLE the moment it is created/updated, and an association
# is ACTIVE the moment it is made, so a client's poll succeeds on first call.

def _new_package_id() -> str:
    return f"F{new_uuid().replace('-', '')[:10].upper()}"


def _public_package(rec: dict) -> dict:
    """Strip internal _-prefixed fields. PackageSource is an input-only shape
    (AWS does not echo it from DescribePackages), so it is stored privately."""
    return {k: v for k, v in rec.items() if not k.startswith("_")}


def _create_package(payload):
    name = payload.get("PackageName")
    ptype = payload.get("PackageType")
    source = payload.get("PackageSource")
    if not name:
        return _error(400, "ValidationException", "PackageName is required")
    if not ptype:
        return _error(400, "ValidationException", "PackageType is required")
    if source is None:
        return _error(400, "ValidationException", "PackageSource is required")
    now = _now()
    pid = _new_package_id()
    rec = {
        "PackageID": pid,
        "PackageName": name,
        "PackageType": ptype,
        "PackageDescription": payload.get("PackageDescription", ""),
        "PackageStatus": "AVAILABLE",
        "CreatedAt": now,
        "LastUpdatedAt": now,
        "AvailablePackageVersion": "1",
        "_PackageSource": source,
    }
    _packages[pid] = rec
    return _json(200, {"PackageDetails": _public_package(rec)})


def _update_package(payload):
    pid = payload.get("PackageID")
    rec = _packages.get(pid)
    if not rec:
        return _error(409, "ResourceNotFoundException", f"Package not found: {pid}")
    if "PackageSource" in payload:
        rec["_PackageSource"] = payload["PackageSource"]
    if "PackageDescription" in payload:
        rec["PackageDescription"] = payload["PackageDescription"]
    try:
        rec["AvailablePackageVersion"] = str(int(rec.get("AvailablePackageVersion", "1")) + 1)
    except (TypeError, ValueError):
        rec["AvailablePackageVersion"] = "2"
    rec["LastUpdatedAt"] = _now()
    rec["PackageStatus"] = "AVAILABLE"
    return _json(200, {"PackageDetails": _public_package(rec)})


def _describe_packages(payload):
    results = list(_packages.values())
    for f in payload.get("Filters") or []:
        fname = f.get("Name")
        fvals = f.get("Value") or []
        if not fvals:
            continue
        if fname in ("PackageID", "PackageName", "PackageStatus", "PackageType"):
            results = [p for p in results if p.get(fname) in fvals]
    results = sorted(results, key=lambda p: p["PackageID"])
    start = int(payload["NextToken"]) if payload.get("NextToken") else 0
    max_results = payload.get("MaxResults")
    if max_results:
        page = results[start:start + max_results]
        resp = {"PackageDetailsList": [_public_package(p) for p in page]}
        if start + max_results < len(results):
            resp["NextToken"] = str(start + max_results)
    else:
        resp = {"PackageDetailsList": [_public_package(p) for p in results[start:]]}
    return _json(200, resp)


def _delete_package(pid):
    rec = _packages.pop(pid, None)
    if not rec:
        return _error(409, "ResourceNotFoundException", f"Package not found: {pid}")
    # Cascade: drop any domain associations this package still had.
    for key in [k for k in _domain_packages.keys() if k.split(":", 1)[0] == pid]:
        _domain_packages.pop(key, None)
    out = dict(rec)
    out["PackageStatus"] = "DELETED"
    return _json(200, {"PackageDetails": _public_package(out)})


def _associate_package(pid, domain_name):
    rec = _packages.get(pid)
    if not rec:
        return _error(409, "ResourceNotFoundException", f"Package not found: {pid}")
    if domain_name not in _domains:
        return _error(409, "ResourceNotFoundException", f"Domain not found: {domain_name}")
    detail = {
        "PackageID": pid,
        "PackageName": rec["PackageName"],
        "PackageType": rec["PackageType"],
        "DomainName": domain_name,
        "DomainPackageStatus": "ACTIVE",
        "PackageVersion": rec["AvailablePackageVersion"],
        "LastUpdated": _now(),
        "ReferencePath": f"packages/{rec['PackageName']}",
    }
    _domain_packages[f"{pid}:{domain_name}"] = detail
    return _json(200, {"DomainPackageDetails": detail})


def _dissociate_package(pid, domain_name):
    detail = _domain_packages.pop(f"{pid}:{domain_name}", None)
    if not detail:
        return _error(409, "ResourceNotFoundException",
                      f"Package {pid} is not associated with domain {domain_name}")
    out = dict(detail)
    out["DomainPackageStatus"] = "DISSOCIATING"
    return _json(200, {"DomainPackageDetails": out})


def _list_packages_for_domain(domain_name, query_params):
    if domain_name not in _domains:
        return _error(409, "ResourceNotFoundException", f"Domain not found: {domain_name}")
    details = sorted(
        (v for k, v in _domain_packages.items() if k.split(":", 1)[-1] == domain_name),
        key=lambda d: d["PackageID"],
    )
    start = int(_qp(query_params, "nextToken")) if _qp(query_params, "nextToken") else 0
    mr = _qp(query_params, "maxResults")
    if mr:
        limit = int(mr)
        page = details[start:start + limit]
        resp = {"DomainPackageDetailsList": page}
        if start + limit < len(details):
            resp["NextToken"] = str(start + limit)
    else:
        resp = {"DomainPackageDetailsList": details[start:]}
    return _json(200, resp)


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------

async def _dispatch_upgrade_request(method, path, payload, query_params):
    if method == "POST" and _UPGRADE_DOMAIN_RE.match(path):
        return await run_offloop(_upgrade_domain, payload)
    m = _UPGRADE_STATUS_RE.match(path)
    if method == "GET" and m:
        return _get_upgrade_status(m.group("name"))
    m = _UPGRADE_HISTORY_RE.match(path)
    if method == "GET" and m:
        return _get_upgrade_history(m.group("name"), query_params)
    return None


_PACKAGE_ROUTES = (
    ("POST", _PACKAGES_UPDATE_RE, lambda m, p, q: _update_package(p)),
    ("POST", _PACKAGES_DESCRIBE_RE, lambda m, p, q: _describe_packages(p)),
    ("POST", _PACKAGES_ASSOCIATE_RE, lambda m, p, q: _associate_package(m.group("pid"), m.group("domain"))),
    ("POST", _PACKAGES_DISSOCIATE_RE, lambda m, p, q: _dissociate_package(m.group("pid"), m.group("domain"))),
    ("DELETE", _PACKAGE_RE, lambda m, p, q: _delete_package(m.group("pid"))),
    ("POST", _PACKAGES_RE, lambda m, p, q: _create_package(p)),
    ("GET", _DOMAIN_PACKAGES_RE, lambda m, p, q: _list_packages_for_domain(m.group("name"), q)),
)


def _dispatch_package_request(method, path, payload, query_params):
    for route_method, pattern, handler in _PACKAGE_ROUTES:
        if method == route_method:
            m = pattern.match(path)
            if m:
                return handler(m, payload, query_params)
    return None


async def handle_request(method, path, headers, body_bytes, query_params):
    body_text = body_bytes.decode("utf-8") if body_bytes else ""
    try:
        payload = json.loads(body_text) if body_text else {}
    except json.JSONDecodeError:
        # Botocore opensearch model has no InvalidPayloadException — JSON
        # parsing failures map to the generic ValidationException (400).
        return _error(400, "ValidationException", "Request body is not valid JSON")

    p = path.rstrip("/")

    if method == "GET" and p == "/2021-01-01/domain":
        return _list_domain_names(query_params)
    if method == "GET" and _VERSIONS_RE.match(path):
        return _list_versions(query_params)
    if method == "GET" and _COMPAT_RE.match(path):
        return _get_compatible_versions(query_params)

    res = await _dispatch_upgrade_request(method, path, payload, query_params)
    if res is not None:
        return res

    if _TAGS_REMOVAL_RE.match(path) and method == "POST":
        return _remove_tags(payload)
    if _TAGS_RE.match(path):
        if method == "POST":
            return _add_tags(payload)
        if method == "GET":
            return _list_tags(query_params)

    if method == "POST" and _DOMAIN_INFO_RE.match(path):
        return _describe_domains(payload)

    res = _dispatch_package_request(method, path, payload, query_params)
    if res is not None:
        return res

    m = _DOMAIN_CONFIG_RE.match(path)
    if m:
        name = m.group("name")
        if method == "GET":
            return _describe_domain_config(name)
        if method == "POST":
            return await run_offloop(_update_domain_config, name, payload)

    m = _DOMAIN_PROGRESS_RE.match(path)
    if method == "GET" and m:
        return _describe_domain_change_progress(m.group("name"), query_params)
    m = _DOMAIN_DRY_RUN_RE.match(path)
    if method == "GET" and m:
        return _describe_dry_run_progress(m.group("name"), query_params)

    m = _DOMAIN_RE.match(path)
    if method == "POST" and m and m.group("name") is None:
        # Spawns the OpenSearch (and Dashboards) container: seconds warm,
        # minutes on a cold pull, and it holds the loop for every other
        # service meanwhile. Shared pool — an OpenSearch node never calls
        # back into MiniStack, so this cannot re-enter.
        return await run_offloop(_create_domain, payload)
    if m and m.group("name"):
        name = m.group("name")
        if method == "GET":
            return _describe_domain(name)
        if method == "DELETE":
            return await run_offloop(_delete_domain, name)

    return _error(400, "InvalidAction",
                  f"OpenSearch operation not implemented: {method} {path}")


def _live_container_ids():
    ids = set()
    for _key, rec in _domains.all_items():
        for field in ("_ContainerId", "_DashboardsContainerId"):
            cid = rec.get(field)
            if cid:
                ids.add(cid)
    return ids


container_reaper.register_live_ids("opensearch", _live_container_ids)
