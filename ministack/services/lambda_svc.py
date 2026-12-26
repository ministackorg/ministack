# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
Lambda Service Emulator.
Supports: CreateFunction, DeleteFunction, GetFunction, GetFunctionConfiguration,
          ListFunctions (paginated with Marker/MaxItems), Invoke (RequestResponse / Event / DryRun),
          UpdateFunctionCode, UpdateFunctionConfiguration,
          PublishVersion, ListVersionsByFunction,
          CreateAlias, GetAlias, UpdateAlias, DeleteAlias, ListAliases,
          AddPermission, RemovePermission, GetPolicy,
          ListTags, TagResource, UntagResource,
          PublishLayerVersion, GetLayerVersion, GetLayerVersionByArn,
          ListLayerVersions, DeleteLayerVersion, ListLayers,
          AddLayerVersionPermission, RemoveLayerVersionPermission,
          GetLayerVersionPolicy,
          CreateEventSourceMapping, DeleteEventSourceMapping,
          GetEventSourceMapping, ListEventSourceMappings, UpdateEventSourceMapping,
          GetFunctionEventInvokeConfig, PutFunctionEventInvokeConfig,
          PutFunctionConcurrency, GetFunctionConcurrency, DeleteFunctionConcurrency,
          GetFunctionCodeSigningConfig (stub),
          CreateFunctionUrlConfig, GetFunctionUrlConfig, UpdateFunctionUrlConfig,
          DeleteFunctionUrlConfig, ListFunctionUrlConfigs.

Functions are stored in-memory.  Python functions are executed in a subprocess
with the event piped through stdin (safe from injection).
SQS event source mappings poll the queue in a background thread.
"""

import base64
import contextvars
import copy
import hashlib
import importlib
import io
import json
import logging
import os
import re
import secrets
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import weakref
import zipfile
import zlib
from datetime import datetime, timezone
from functools import wraps
from typing import Any
from urllib.parse import quote, unquote, urlparse

from ministack.core import container_reaper
from ministack.core.arn import ArnParseError, parse_arn
from ministack.core.concurrency import esm_wake, run_reentrant, spawn_background
from ministack.core.lambda_runtime import _PROVIDED_INIT_TIMEOUT as _INIT_PHASE_TIMEOUT
from ministack.core.lambda_runtime import (
    DURABLE_ENV_VARS,
    HOST_PREFIX_ENV,
    INVOKE_DEPTH_BOOTSTRAP,
    INVOKE_DEPTH_ENV,
    INVOKE_DEPTH_HEADER,
    MISSING_BOOTSTRAP_MESSAGE,
    RESPONSE_FD_ENV,
    ContainerRuntimeAPI,
    LambdaServiceError,
    RuntimeExitError,
    acquire_worker,
    ensure_spawned,
    execution_credentials,
    host_process_env,
    invalidate_worker,
    reap_idle_workers,
    release_worker,
    runs_snapstart_in_container,
    runtime_exit_message,
    runtime_exit_reason,
)
from ministack.core.persistence import STATE_DIR
from ministack.core.responses import (
    _12_DIGIT_RE,
    AccountRegionScopedDict,
    AccountScopedDict,
    _request_account_id,
    _request_region,
    apply_image_prefix,
    error_response_json,
    get_account_id,
    get_region,
    get_request_client_ip,
    get_request_id,
    json_response,
    new_uuid,
    to_output_shape,
)
from ministack.core.router import extract_access_key_id

logger = logging.getLogger("lambda")

# Cap any single Docker daemon call. docker-py defaults to 60s, which turns a
# slow or wedged daemon into a minutes-long stall on a request path.
_DOCKER_TIMEOUT = float(os.environ.get("MINISTACK_DOCKER_TIMEOUT", "10"))


_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")


def _emit_lambda_metrics(function_name: str, duration_ms: float,
                         error: bool, throttle: bool) -> None:
    """Publish ``AWS/Lambda`` metrics for a single invocation.

    Mirrors the four headline CloudWatch metrics every Lambda function emits:
    Invocations (count), Errors (count), Duration (ms), Throttles (count).
    Errors are swallowed; instrumentation must never break the primary call.
    """
    try:
        from ministack.services import cloudwatch as _cw
    except Exception:
        return
    dims = {"FunctionName": function_name}
    try:
        _cw.record_metric("AWS/Lambda", "Invocations", 1, "Count", dims)
        _cw.record_metric(
            "AWS/Lambda", "Errors", 1 if error else 0, "Count", dims,
        )
        _cw.record_metric(
            "AWS/Lambda", "Throttles", 1 if throttle else 0, "Count", dims,
        )
        if duration_ms > 0:
            _cw.record_metric(
                "AWS/Lambda", "Duration", duration_ms, "Milliseconds", dims,
            )
    except Exception:
        logger.debug("emit lambda metrics failed", exc_info=True)


def _xray_trace_id_for_invocation(config: dict, inbound_trace_header: str | None = None) -> str | None:
    """Return the value to set as ``_X_AMZN_TRACE_ID`` for an invocation.

    AWS Lambda exposes this env var to the runtime when ``TracingConfig.Mode``
    is ``Active``. Format per AWS X-Ray docs:
    ``Root=1-<8hex_epoch>-<24hex_random>;Parent=<16hex_random>;Sampled=1``.
    If the inbound request already carries an ``X-Amzn-Trace-Id`` header (a
    chained Lambda → Lambda invocation), prefer it so traces stitch across
    hops; otherwise synthesize a fresh root segment. Returns ``None`` when
    tracing is not Active and no inbound header is present, so the caller can
    skip the env-var entirely.
    """
    if inbound_trace_header:
        return inbound_trace_header
    mode = (config.get("TracingConfig") or {}).get("Mode", "PassThrough")
    if mode != "Active":
        return None
    epoch_hex = format(int(time.time()), "08x")
    root_random = secrets.token_hex(12)   # 24 hex chars
    parent = secrets.token_hex(8)          # 16 hex chars
    return f"Root=1-{epoch_hex}-{root_random};Parent={parent};Sampled=1"


# ---------------------------------------------------------------------------
# Recursive-loop detection
# ---------------------------------------------------------------------------
#
# AWS drops an invocation once a request has gone around the same function
# more than 16 times, unless PutFunctionRecursionConfig set RecursiveLoop to
# Allow. It counts *lineage*, not concurrency: the counter rides along with
# the request, so a loop is caught even when every hop finishes before the
# next one starts. That distinction matters here — an async self-invoke
# returns 202 and releases the warm worker immediately, so it loops forever
# with only one execution in flight at a time and no resource ever runs out.
#
# 16 is the number of invocations that *run*: "If your function is invoked
# approximately 16 times in the same chain of requests, then Lambda
# automatically stops the next function invocation in that request chain"
# (Lambda Developer Guide, "Use Lambda recursive loop detection to prevent
# infinite loops"). So hop 17 is the first one dropped, and the depth check
# below is `>`, not `>=`. AWS says "approximately"; ministack counts exactly.
MAX_INVOKE_DEPTH = 16

# Cross-process carrier. The executors put the current depth in the child's
# environment; the bootstrap in ministack's Python children (and the Node
# worker's bundled Lambda stub) stamps it onto outgoing calls, so a nested
# Invoke arrives here carrying its caller's depth. It is a plain request
# header, so a client can forge it: an emulator has no trust boundary to
# defend here, and being able to set the depth by hand is what makes the
# limit testable without running 16 real hops.
_INVOKE_DEPTH_HEADER = INVOKE_DEPTH_HEADER.lower()

# In-process carrier. Set on the request task in `_invoke`; inherited by the
# execution thread and by async-invoke threads (both copy the context), which
# is where the executors read it back to seed the child environment.
_invoke_depth: contextvars.ContextVar[int] = contextvars.ContextVar(
    "ministack_invoke_depth", default=0
)


# The caller's access key, set per request so a layer-policy denial can name
# the calling identity the way AWS does.
_request_access_key: contextvars.ContextVar[str] = contextvars.ContextVar(
    "ministack_lambda_request_access_key", default=""
)


def _inbound_invoke_depth(headers: dict) -> int:
    """How many Lambda hops the incoming request has already been through."""
    raw = headers.get(_INVOKE_DEPTH_HEADER)
    if raw is None:
        return 0
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return 0


def _recursive_loop_drop(name: str, func: dict, depth: int):
    """AWS-shaped drop response when `depth` busts the loop limit, else None.

    `RecursiveLoop: Allow` opts the function out, exactly as on AWS — the
    counter keeps climbing, nothing is dropped.
    """
    if depth <= MAX_INVOKE_DEPTH:
        return None
    if (func.get("recursive_loop") or "Terminate") == "Allow":
        return None
    try:
        from ministack.services import cloudwatch as _cw
        _cw.record_metric(
            "AWS/Lambda", "RecursiveInvocationsDropped", 1, "Count",
            {"FunctionName": name},
        )
    except Exception:
        logger.debug("emit recursive-drop metric failed", exc_info=True)
    logger.warning(
        "Dropped invocation of %s: recursive loop detected at depth %d "
        "(limit %d). Set RecursiveLoop=Allow to opt out.",
        name, depth, MAX_INVOKE_DEPTH,
    )
    return error_response_json(
        "RecursiveInvocationException",
        "Lambda has detected your function being invoked in a recursive loop "
        "with other Amazon Web Services resources and stopped your function's "
        f"invocation: {_func_arn(name)}",
        400,
    )


def _account_from_arn(arn: str) -> str:
    """Extract the 12-digit account ID from a Lambda function ARN.

    Falls back to the host's AWS_ACCESS_KEY_ID if the ARN is malformed."""
    try:
        parts = arn.split(":")
        if len(parts) >= 5 and _12_DIGIT_RE.match(parts[4]):
            return parts[4]
    except (AttributeError, TypeError):
        pass
    return os.environ.get("AWS_ACCESS_KEY_ID", "test")


REGION = os.environ.get("MINISTACK_REGION", os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
LAMBDA_EXECUTOR = os.environ.get("LAMBDA_EXECUTOR", "local").lower()
# Deprecated and ignored (#1205): in-container runs now populate the sibling
# Lambda container via docker cp. Kept defined to avoid breaking any importer.
LAMBDA_DOCKER_VOLUME_MOUNT = os.environ.get("LAMBDA_REMOTE_DOCKER_VOLUME_MOUNT", "")
LAMBDA_DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "") or os.environ.get("LAMBDA_DOCKER_NETWORK", "")
LAMBDA_DOCKER_FLAGS = os.environ.get("LAMBDA_DOCKER_FLAGS", "")
# LAMBDA_STRICT=1 → AWS-fidelity mode: every invocation must run in Docker via
# the AWS RIE image (matching fzonneveld's "docker = docker, no fallbacks"
# rule). When set, the warm-worker / local-subprocess fallbacks are disabled
# and missing Docker is surfaced as a ServiceException (HTTP 500)
# instead of silently degrading to an in-process execution that diverges from
# real AWS semantics.
LAMBDA_STRICT = os.environ.get("LAMBDA_STRICT", "0").lower() in ("1", "true", "yes")

# Lambda proxy mode: invocations are forwarded to a user-managed HTTP
# container instead of running in ministack's worker pool. The container
# receives the Lambda event JSON as the request body and replies with the
# response JSON. Lets users back languages AWS doesn't ship a runtime for
# (PHP, Deno, etc.) with their existing dev container, without bloating
# ministack's image with per-language runtimes.
#
# Configured per-function via the standard CreateFunction API by setting
# Environment.Variables.MINISTACK_LAMBDA_PROXY_URL, or globally per name via
# the env var MINISTACK_LAMBDA_PROXY_<func_name>.
_PROXY_ENV_VAR = "MINISTACK_LAMBDA_PROXY_URL"
_PROXY_PREFIX = "MINISTACK_LAMBDA_PROXY_"


def _proxy_url_for(config: dict) -> str | None:
    env = (config.get("Environment") or {}).get("Variables") or {}
    url = env.get(_PROXY_ENV_VAR)
    if url:
        return url
    name = config.get("FunctionName") or ""
    return os.environ.get(_PROXY_PREFIX + name) or None


try:
    docker_lib: Any = importlib.import_module("docker")
    _docker_available = True
except ImportError:
    docker_lib = None
    _docker_available = False

# docker-py talks to the daemon through requests, so a slow or wedged daemon
# surfaces as a requests timeout or connection error (or a raw socket one on
# attach/archive streams). Those say nothing about the image's architecture.
_DOCKER_TRANSPORT_ERRORS: tuple[type[BaseException], ...] = (TimeoutError, ConnectionError)
try:
    _requests_exc: Any = importlib.import_module("requests.exceptions")
    _DOCKER_TRANSPORT_ERRORS += (_requests_exc.ConnectionError, _requests_exc.Timeout)
except ImportError:
    pass


def _is_docker_transport_error(exc: BaseException) -> bool:
    """True when ``exc`` (or anything it wraps) is a daemon transport failure."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, _DOCKER_TRANSPORT_ERRORS):
            return True
        seen.add(id(exc))
        exc = exc.__cause__ or exc.__context__
    return False

_cached_docker_client = None
_is_in_container: bool | None = None


_own_network: str | None = None


def _lambda_network(client) -> str:
    """The network Lambda containers join: the configured one, else (MiniStack in a container) a user-defined
    network MiniStack's own container is on, as RDS finds its network; empty for the default bridge."""
    global _own_network
    if LAMBDA_DOCKER_NETWORK:
        return LAMBDA_DOCKER_NETWORK
    if _own_network is None:
        _own_network = ""
        if _running_in_container() and client is not None:
            try:
                me = client.containers.get(os.environ.get("HOSTNAME", ""))
                names = list((me.attrs.get("NetworkSettings") or {}).get("Networks") or {})
                _own_network = next((n for n in names if n not in ("bridge", "host", "none")), "")
            except Exception:
                _own_network = ""
    return _own_network


def _running_in_container() -> bool:
    """Detect if we're running inside a Docker/Podman container."""
    global _is_in_container
    if _is_in_container is not None:
        return _is_in_container
    # /.dockerenv is created by Docker; /run/.containerenv by Podman
    if os.path.exists("/.dockerenv") or os.path.exists("/run/.containerenv"):
        _is_in_container = True
        return True
    # Fall back to checking cgroup (works on most Linux container runtimes)
    try:
        with open("/proc/1/cgroup", "r") as f:
            content = f.read()
            if "docker" in content or "containerd" in content or "lxc" in content:
                _is_in_container = True
                return True
    except (OSError, IOError):
        pass
    _is_in_container = False
    return False


def _get_docker_client():
    """Return a cached Docker client, or create one on first call."""
    global _cached_docker_client
    if _cached_docker_client is not None:
        return _cached_docker_client
    if not _docker_available:
        return None
    try:
        _cached_docker_client = docker_lib.from_env(timeout=_DOCKER_TIMEOUT)
        return _cached_docker_client
    except Exception:
        return None

_functions = AccountRegionScopedDict()  # function_name -> FunctionRecord
_layers = AccountRegionScopedDict()  # layer_name -> {"versions": [...], "next_version": int}
_esms = AccountRegionScopedDict()  # uuid -> esm dict
_function_urls = AccountRegionScopedDict()  # function_name -> FunctionUrlConfig dict
_poller_started = False
_poller_lock = threading.Lock()

_RESERVED_RUNTIME_ENV_VARS = {
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_LAMBDA_FUNCTION_NAME",
    "AWS_LAMBDA_FUNCTION_MEMORY_SIZE",
    "AWS_LAMBDA_FUNCTION_TIMEOUT",
    "AWS_LAMBDA_FUNCTION_VERSION",
    "AWS_LAMBDA_LOG_STREAM_NAME",
    "AWS_LAMBDA_RUNTIME_API",
    "_HANDLER",
    "_LAMBDA_CODE_DIR",
    "_LAMBDA_HANDLER_MODULE",
    "_LAMBDA_HANDLER_MODNAME",
    "_LAMBDA_HANDLER_FUNC",
    "_LAMBDA_FUNCTION_ARN",
    "_LAMBDA_LAYERS_DIRS",
    "_LAMBDA_TIMEOUT",
    "LAMBDA_TASK_ROOT",
}


def _runtime_env_vars(config: dict) -> dict:
    env = (config.get("Environment") or {}).get("Variables") or {}
    return {key: value for key, value in env.items() if key not in _RESERVED_RUNTIME_ENV_VARS}


# ── provided.* runtime code cache (#1051) ──────────────────
# Concurrent provided.* invocations used to extract the code zip into a
# fresh TemporaryDirectory per invocation and exec the bootstrap from it.
# While one thread still holds the extraction's write fd on ``bootstrap``,
# another thread's ``Popen`` fork lets the child inherit that fd, and the
# child's ``execve`` then fails with ETXTBSY (CPython bpo-2320). Extraction
# is therefore content-addressed — one shared read-only directory per code
# sha256, matching real Lambda's read-only /var/task — and both extraction
# and every spawn take ``_provided_code_lock`` so no fork can overlap an
# extraction write. Directories accumulate per distinct code sha within
# ``tempfile.gettempdir()``; ``reset()`` removes them. Both caches are named
# for this instance's gateway port: another MiniStack on the host shares the
# temp directory and would otherwise remove a tree that is still in use.
_GATEWAY_PORT = os.environ.get("GATEWAY_PORT") or os.environ.get("EDGE_PORT") or "4566"
_PROVIDED_CODE_CACHE = os.path.join(tempfile.gettempdir(), f"ministack-provided-code-{_GATEWAY_PORT}")
_provided_code_lock = threading.Lock()
_provided_code_dirs: dict[str, str] = {}


def _provided_runtime_code_dir(code_zip: bytes) -> str:
    """Extract ``code_zip`` once into a shared per-sha directory and return it."""
    sha = hashlib.sha256(code_zip).hexdigest()
    with _provided_code_lock:
        cached = _provided_code_dirs.get(sha)
        if cached and os.path.isdir(cached):
            return cached
        code_dir = os.path.join(_PROVIDED_CODE_CACHE, sha)
        if os.path.isdir(code_dir):
            # Leftover from a previous process — contents may be partial.
            import shutil
            shutil.rmtree(code_dir, ignore_errors=True)
        os.makedirs(code_dir, exist_ok=True)
        with zipfile.ZipFile(io.BytesIO(code_zip)) as zf:
            _extract_zip_preserving_mode(zf, code_dir)
        bootstrap_path = os.path.join(code_dir, "bootstrap")
        if os.path.exists(bootstrap_path):
            os.chmod(bootstrap_path, 0o755)
        _provided_code_dirs[sha] = code_dir
        return code_dir


# Content-addressed extraction cache for the docker executor (issue #1600).
# One shared read-only tree per distinct code zip and per distinct layer zip,
# extracted straight from memory once under the lock — which also paces a
# cold-start burst: concurrent first-time extractions queue instead of
# saturating the disk, the collapse mode reported in #1600. Containers
# receive the tree by read-only bind mount or docker cp, so nothing inside a
# container can observe the sharing: real Lambda extracts once per execution
# environment and mounts /var/task and /opt read-only. Directories accumulate
# per distinct blob within ``tempfile.gettempdir()``; ``reset()`` removes
# them, like the provided-runtime cache above.
_DOCKER_EXTRACT_CACHE = os.path.join(tempfile.gettempdir(), f"ministack-lambda-extract-{_GATEWAY_PORT}")
_docker_extract_lock = threading.Lock()
_docker_extract_dirs: dict[str, str] = {}


def _docker_extracted_dir(blob: bytes, kind: str) -> str:
    """Extract ``blob`` once into a shared per-sha directory and return it."""
    key = f"{kind}-{hashlib.sha256(blob).hexdigest()}"
    with _docker_extract_lock:
        cached = _docker_extract_dirs.get(key)
        if cached and os.path.isdir(cached):
            return cached
        target = os.path.join(_DOCKER_EXTRACT_CACHE, key)
        if os.path.isdir(target):
            # Leftover from a previous process — contents may be partial.
            import shutil
            shutil.rmtree(target, ignore_errors=True)
        os.makedirs(target, exist_ok=True)
        try:
            with zipfile.ZipFile(io.BytesIO(blob)) as zf:
                _extract_zip_preserving_mode(zf, target)
            if kind == "code":
                bootstrap = os.path.join(target, "bootstrap")
                if os.path.exists(bootstrap):
                    os.chmod(bootstrap, 0o755)
        except BaseException:
            # A partial tree must not linger (issue #1600) nor ever be served.
            import shutil
            shutil.rmtree(target, ignore_errors=True)
            raise
        _docker_extract_dirs[key] = target
        return target


def _b64_sha_to_hex(b64_sha: str) -> str | None:
    """CodeSha256 as stored on records (base64 of the digest) → the hex the
    extraction cache keys by. Same digest, no re-hashing of blobs."""
    try:
        return base64.b64decode(b64_sha).hex() if b64_sha else None
    except (ValueError, TypeError):
        return None


def _sweep_extract_cache() -> None:
    """Drop cached extraction trees whose blob no longer backs any function,
    function version, or layer version, and reap deleted layer versions once
    no function references them. Called when references disappear (function
    delete, code update, layer detach, layer-version delete, CloudFormation
    deletes) and after a state restore; reset() still clears everything
    wholesale. Runs on stored CodeSha256 values only, so a sweep never hashes
    a byte."""
    live_code: set[str] = set()
    live_layer: set[str] = set()
    attached_layers: set[str] = set()
    for func in _functions._data.values():
        for cfg in [func.get("config") or {}] + [
                (v or {}).get("config") or {} for v in (func.get("versions") or {}).values()]:
            sha = _b64_sha_to_hex(cfg.get("CodeSha256", ""))
            if sha:
                live_code.add(sha)
            for ref in cfg.get("Layers") or []:
                attached_layers.add(ref if isinstance(ref, str) else ref.get("Arn", ""))
    for layer in _layers._data.values():
        versions = layer.get("versions") or []
        # A deleted version survives only while an attached function still
        # needs its bytes. Removed in place, one atomic list.remove at a time,
        # so a version a concurrent publish appends is never lost.
        for ver in [v for v in versions if v.get("_deleted")
                    and v.get("LayerVersionArn") not in attached_layers]:
            versions.remove(ver)
        for ver in versions:
            sha = _b64_sha_to_hex((ver.get("Content") or {}).get("CodeSha256", ""))
            if sha:
                live_layer.add(sha)
    with _docker_extract_lock:
        for key in list(_docker_extract_dirs):
            kind, _, sha = key.partition("-")
            live = live_code if kind == "code" else live_layer
            if sha not in live:
                import shutil
                shutil.rmtree(_docker_extract_dirs.pop(key), ignore_errors=True)


# ── Persistence ────────────────────────────────────────────

# Lambda code zips are stored on disk as content-addressed blob files under
# ${STATE_DIR}/lambda-blobs/{sha256}.zip; ``lambda.json`` only carries the
# sha256 reference. Inline base64 in the state file (the previous shape)
# scales poorly: a single ~30 MB zip multiplied by N functions encodes ~1.3×
# larger as base64 and forces a single-shot JSON parse on every restart,
# which pushes memory to ~2× the encoded size during decode.
#
# Content-addressing means two functions with identical bytes share one
# blob file. The orphan sweep at the end of ``get_state()`` removes blob
# files no longer referenced by any function or version (e.g. previous
# ``UpdateFunctionCode`` generations).
#
# Backward compatibility: ``_restore_state`` accepts the legacy inline
# base64 shape (``"code_zip": "<b64>"``) so an upgrade in place works
# without a one-shot migration step.

CODE_BLOB_DIR = os.path.join(STATE_DIR, "lambda-blobs")
_BLOB_REF_KEY = "code_blob_ref"


def _write_code_blob(code_zip: bytes) -> str:
    """Write ``code_zip`` to a content-addressed file. Returns the sha256
    hex digest used as the file name. Idempotent: an existing file with
    matching content (same sha) is left in place."""
    sha = hashlib.sha256(code_zip).hexdigest()
    os.makedirs(CODE_BLOB_DIR, exist_ok=True)
    path = os.path.join(CODE_BLOB_DIR, f"{sha}.zip")
    if os.path.exists(path):
        return sha
    tmp = path + ".tmp"
    try:
        with open(tmp, "wb") as f:
            f.write(code_zip)
        os.replace(tmp, path)
    except BaseException:
        # Avoid leaving partial writes that would later be picked up as if
        # they were valid blobs.
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    return sha


def _read_code_blob(sha: str) -> bytes | None:
    """Read a blob by sha256. Returns ``None`` and logs an error when the
    file is missing or unreadable — restore should degrade the affected
    function rather than abort the whole load."""
    path = os.path.join(CODE_BLOB_DIR, f"{sha}.zip")
    try:
        with open(path, "rb") as f:
            return f.read()
    except FileNotFoundError:
        logger.error("Lambda persistence: code blob %s missing at %s", sha, path)
        return None
    except OSError as e:
        logger.error("Lambda persistence: failed to read code blob %s: %s", sha, e)
        return None


def _prune_orphan_code_blobs(referenced: set[str]) -> None:
    """Remove blob files whose sha is not in the ``referenced`` set. Called
    at the tail of ``get_state()`` so the on-disk set always reflects the
    current ``_functions`` graph. Logs each removal at debug level; failures
    are non-fatal (best-effort hygiene)."""
    if not os.path.isdir(CODE_BLOB_DIR):
        return
    for entry in os.listdir(CODE_BLOB_DIR):
        if not entry.endswith(".zip"):
            continue
        sha = entry[: -len(".zip")]
        if sha in referenced:
            continue
        try:
            os.remove(os.path.join(CODE_BLOB_DIR, entry))
            logger.debug("Lambda persistence: pruned orphan blob %s", sha)
        except OSError as e:
            logger.warning("Lambda persistence: failed to prune blob %s: %s", sha, e)


def _externalize_code_zip(func: dict, referenced: set[str]) -> None:
    """Replace ``func['code_zip']`` (bytes) with a blob ref in place, and
    record the sha in ``referenced`` so the orphan sweep keeps the file."""
    code = func.get("code_zip")
    if not code:
        return
    if isinstance(code, bytes):
        sha = _write_code_blob(code)
        func["code_zip"] = {_BLOB_REF_KEY: sha}
        referenced.add(sha)
    elif isinstance(code, dict) and _BLOB_REF_KEY in code:
        # Already a ref (e.g. ``get_state`` called twice without a restore
        # in between). Keep the file referenced.
        referenced.add(code[_BLOB_REF_KEY])
    # Legacy inline base64 strings are not re-serialized here — they reach
    # ``get_state`` only if a caller copied them directly into _functions
    # without going through CreateFunction (no real code path does this).


def _internalize_code_zip(func: dict, blobs: dict[str, bytes | None]) -> None:
    """Replace a blob ref or legacy base64 string with bytes, in place. ``blobs``
    holds what this restore has read, so records sharing a blob share its bytes."""
    code = func.get("code_zip")
    if not code:
        return
    if isinstance(code, dict) and _BLOB_REF_KEY in code:
        sha = code[_BLOB_REF_KEY]
        if sha not in blobs:
            blobs[sha] = _read_code_blob(sha)
        func["code_zip"] = blobs[sha]
    elif isinstance(code, str):
        # Legacy persistence shape (inline base64).
        func["code_zip"] = base64.b64decode(code)


def get_state():
    """Return JSON-serializable Lambda state.

    Function code (``code_zip``) is written to disk as content-addressed
    blobs under ``${STATE_DIR}/lambda-blobs/`` and replaced in the returned
    state with ``{"code_blob_ref": "<sha256>"}`` markers. Unreferenced blobs
    from prior generations are pruned. The container is region-scoped so the
    state round-trips per (account, region, name)."""
    funcs = AccountRegionScopedDict()
    referenced: set[str] = set()
    # Iterate _data directly to capture ALL accounts and regions, not just
    # current request context.
    for scoped_key, func in _functions._data.items():
        f = copy.deepcopy(func)
        _externalize_code_zip(f, referenced)
        for ver in f.get("versions", {}).values():
            _externalize_code_zip(ver, referenced)
        funcs._data[scoped_key] = f
    _prune_orphan_code_blobs(referenced)
    return {
        "functions": funcs,
        "layers": copy.deepcopy(_layers),
        "esms": copy.deepcopy(_esms),
        "function_urls": copy.deepcopy(_function_urls),
        # Stream-poll offsets must persist with the ESM record they
        # belong to — without this, every warm-boot replays from the
        # configured StartingPosition (TRIM_HORIZON ⇒ full backlog),
        # violating at-least-once delivery semantics.
        "kinesis_positions": copy.deepcopy(_kinesis_positions),
        "dynamodb_stream_positions": copy.deepcopy(_dynamodb_stream_positions),
        "web": _lambda_web().get_state(),
    }


def _lambda_web():
    from ministack.services import lambda_web
    return lambda_web


def load_persisted_state(data) -> None:
    _restore_state(data)
    _lambda_web().load_persisted_state((data or {}).get("web"))
    if _esms.has_any():
        _ensure_poller()
    _resume_pending_snapstart_versions()


def _restore_state(data):
    if data:
        blobs: dict[str, bytes | None] = {}
        funcs = data.get("functions", {})
        if isinstance(funcs, AccountRegionScopedDict):
            for scoped_key, func in funcs._data.items():
                _internalize_code_zip(func, blobs)
                for ver in func.get("versions", {}).values():
                    _internalize_code_zip(ver, blobs)
                _functions._data[scoped_key] = func
        elif isinstance(funcs, AccountScopedDict):
            # Pre-region state. Code may be a content-addressed blob ref (#947)
            # or legacy inline base64 — _internalize_code_zip handles both.
            for (account_id, name), func in funcs._data.items():
                _internalize_code_zip(func, blobs)
                for ver in func.get("versions", {}).values():
                    _internalize_code_zip(ver, blobs)
                region = _region_from_function_record(func)
                _functions._data[(account_id, region, name)] = func
        else:
            for name, func in funcs.items():
                _internalize_code_zip(func, blobs)
                for ver in func.get("versions", {}).values():
                    _internalize_code_zip(ver, blobs)
                region = _region_from_function_record(func)
                _functions._data[(get_account_id(), region, name)] = func
        _layers.update(data.get("layers", {}))
        # A snapshot may carry a deleted layer version whose last reference
        # did not survive the restore.
        _sweep_extract_cache()
        _restore_esms(data.get("esms", {}))
        _function_urls.update(data.get("function_urls", {}))
        _restore_esm_positions(_kinesis_positions, data.get("kinesis_positions", {}))
        _restore_esm_positions(_dynamodb_stream_positions, data.get("dynamodb_stream_positions", {}))


def _resume_pending_snapstart_versions() -> None:
    """Resume provisioners that cannot survive a process restart."""
    for scoped_key, func in list(_functions._data.items()):
        fn_name = scoped_key[-1]
        for ver_record in (func.get("versions") or {}).values():
            cfg = ver_record.get("config") or {}
            if (
                cfg.get("State") == "Pending"
                and (cfg.get("SnapStart") or {}).get("OptimizationStatus") == "On"
            ):
                _snapstart_provision_version_async(fn_name, ver_record)


def _region_from_function_record(func: dict) -> str:
    arn = (func.get("config") or {}).get("FunctionArn") or func.get("FunctionArn") or ""
    if arn:
        try:
            _account_id, region = _lambda_function_account_region_from_arn(arn)
            return region
        except ArnParseError:
            pass
    return get_region()


def _esm_region_from_record(rec: dict) -> str:
    """An ESM belongs to its function's region. Derive region from FunctionArn,
    NOT from the generic first-ARN field — the latter is the EventSourceArn (the
    source ARN), so legacy migration would file the ESM (and, via esm_scopes,
    its stream offsets) under the source's region. With region-scoped DynamoDB
    (B7) that misfiling makes the stream poller miss the table and replay the
    backlog (U3)."""
    arn = rec.get("FunctionArn") or ""
    if arn:
        try:
            _account_id, region = _lambda_function_account_region_from_arn(arn)
            return region
        except ArnParseError:
            pass
    return get_region()


def _restore_esms(esms) -> None:
    """Restore event-source mappings, deriving each record's region from its
    function (see _esm_region_from_record). New-format state already carries the
    region; only legacy account-scoped / plain-dict state needs derivation."""
    if isinstance(esms, AccountRegionScopedDict):
        _esms._data.update(esms._data)
        return
    if isinstance(esms, AccountScopedDict):
        for (account_id, esm_id), rec in esms._data.items():
            _esms._data[(account_id, _esm_region_from_record(rec), esm_id)] = rec
        return
    if isinstance(esms, dict):
        for esm_id, rec in esms.items():
            _esms._data[(get_account_id(), _esm_region_from_record(rec), esm_id)] = rec


def _restore_esm_positions(store: AccountRegionScopedDict, positions) -> None:
    if isinstance(positions, AccountRegionScopedDict):
        store.update(positions)
        return

    esm_scopes = {
        (account_id, esm_id): region
        for (account_id, region, esm_id) in _esms._data
    }

    if isinstance(positions, AccountScopedDict):
        for (account_id, esm_id), value in positions._data.items():
            region = esm_scopes.get((account_id, esm_id), get_region())
            store._data[(account_id, region, esm_id)] = value
        return

    if isinstance(positions, dict):
        for key, value in positions.items():
            if isinstance(key, tuple) and len(key) == 3:
                store._data[key] = value
            elif isinstance(key, tuple) and len(key) == 2:
                account_id, esm_id = key
                region = esm_scopes.get((account_id, esm_id), get_region())
                store._data[(account_id, region, esm_id)] = value
            else:
                account_id = get_account_id()
                region = esm_scopes.get((account_id, key), get_region())
                store._data[(account_id, region, key)] = value


# ---------------------------------------------------------------------------
# Wrapper script executed inside the subprocess.
# All configuration is passed through env vars; event data arrives on stdin.
# ---------------------------------------------------------------------------
_WRAPPER_SCRIPT = INVOKE_DEPTH_BOOTSTRAP + """\
import sys, os, json

sys.path.insert(0, os.environ["_LAMBDA_CODE_DIR"])

_REAL_STDOUT = os.fdopen(int(os.environ.pop("__RESPONSE_FD_ENV__")), "w", encoding="utf-8")
# Match AWS Lambda semantics: logs go to CloudWatch (stderr here).
sys.stdout = sys.stderr

for _ld in filter(None, os.environ.get("_LAMBDA_LAYERS_DIRS", "").split(os.pathsep)):
    _py = os.path.join(_ld, "python")
    if os.path.isdir(_py):
        sys.path.insert(0, _py)
        # AWS exposes <layer>/python/lib/python<ver>/site-packages as a site
        # directory (processes .pth files / namespace packages), where
        # `pip install -t` dependency layers land (#888).
        _lib = os.path.join(_py, "lib")
        if os.path.isdir(_lib):
            import site as _site
            for _v in os.listdir(_lib):
                _sp = os.path.join(_lib, _v, "site-packages")
                if os.path.isdir(_sp):
                    _site.addsitedir(_sp)
    sys.path.insert(0, _ld)

_mod_path = os.environ["_LAMBDA_HANDLER_MODULE"]
_fn_name  = os.environ["_LAMBDA_HANDLER_FUNC"]

event = json.loads(sys.stdin.read())

class LambdaContext:
    function_name        = os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "")
    memory_limit_in_mb   = int(os.environ.get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", "128"))
    invoked_function_arn = os.environ.get("_LAMBDA_FUNCTION_ARN", "")
    aws_request_id       = os.environ["_LAMBDA_REQUEST_ID"]
    log_group_name       = "/aws/lambda/" + function_name
    log_stream_name      = os.environ.get("AWS_LAMBDA_LOG_STREAM_NAME", "")

    @staticmethod
    def get_remaining_time_in_millis():
        return int(float(os.environ.get("_LAMBDA_TIMEOUT", "3")) * 1000)

# After sys.path is complete (so a function that bundles its own botocore gets
# that one) and before the handler module builds any client.
_ms_install_invoke_depth()

import traceback
_rid = os.environ["_LAMBDA_REQUEST_ID"]
_modname = os.environ.get("_LAMBDA_HANDLER_MODNAME") or _mod_path

def _fail(doc):
    # A handler or init error is the runtime's error document, marked so a process exit stays distinct.
    _REAL_STDOUT.write("\\x1eMINISTACK-ERROR\\x1e" + json.dumps(doc))
    _REAL_STDOUT.flush()
    sys.exit(0)

def _doc(msg, etype, trace, rid=_rid):
    return {"errorMessage": msg, "errorType": etype, "requestId": rid, "stackTrace": trace}

try:
    _mod = __import__(_mod_path)
    for _part in _mod_path.split(".")[1:]:
        _mod = getattr(_mod, _part)
except ImportError as e:
    _fail(_doc("Unable to import module '%s': %s" % (_modname, e), "Runtime.ImportModuleError", [], ""))
except SyntaxError as e:
    _fail(_doc("Syntax error in module '%s': %s" % (_modname, e), "Runtime.UserCodeSyntaxError",
               ['  File "%s" Line %s\\n    %s' % (e.filename, e.lineno, e.text)], ""))
except Exception as e:
    _fail(_doc(str(e), type(e).__name__, traceback.format_list(traceback.extract_tb(e.__traceback__)[1:]), ""))
try:
    _fn = getattr(_mod, _fn_name)
except AttributeError:
    _fail(_doc("Handler '%s' missing on module '%s'" % (_fn_name, _modname), "Runtime.HandlerNotFound", [], ""))
try:
    _result = _fn(event, LambdaContext())
except Exception as e:
    traceback.print_exc()
    _fail(_doc(str(e), type(e).__name__, traceback.format_list(traceback.extract_tb(e.__traceback__)[1:])))
if _result is not None:
    try:
        _out = json.dumps(_result)
    except Exception as e:
        _fail(_doc("Unable to marshal response: %s" % e, "Runtime.MarshalError", []))
    _REAL_STDOUT.write(_out)
    _REAL_STDOUT.flush()
""".replace("__RESPONSE_FD_ENV__", RESPONSE_FD_ENV)

# Docker variant: paths fixed to /var/task (code) and /opt (layers).
_DOCKER_WRAPPER_SCRIPT = """\
import sys, os, json

sys.path.insert(0, "/var/task")

_REAL_STDOUT = sys.__stdout__
# Match AWS Lambda semantics: logs go to CloudWatch (stderr here),
# while the Invoke response payload must be clean JSON on stdout.
sys.stdout = sys.stderr

for _ld in filter(None, os.environ.get("_LAMBDA_LAYERS_DIRS", "").split(":")):
    _py = os.path.join(_ld, "python")
    if os.path.isdir(_py):
        sys.path.insert(0, _py)
        # AWS exposes <layer>/python/lib/python<ver>/site-packages as a site
        # directory (processes .pth files / namespace packages), where
        # `pip install -t` dependency layers land (#888).
        _lib = os.path.join(_py, "lib")
        if os.path.isdir(_lib):
            import site as _site
            for _v in os.listdir(_lib):
                _sp = os.path.join(_lib, _v, "site-packages")
                if os.path.isdir(_sp):
                    _site.addsitedir(_sp)
    sys.path.insert(0, _ld)

_mod_path = os.environ["_LAMBDA_HANDLER_MODULE"]
_fn_name  = os.environ["_LAMBDA_HANDLER_FUNC"]

event = json.loads(sys.stdin.read())

class LambdaContext:
    function_name        = os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "")
    memory_limit_in_mb   = int(os.environ.get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", "128"))
    invoked_function_arn = os.environ.get("_LAMBDA_FUNCTION_ARN", "")
    aws_request_id       = os.environ.get("AWS_LAMBDA_LOG_STREAM_NAME", "")
    log_group_name       = "/aws/lambda/" + function_name
    log_stream_name      = aws_request_id

    @staticmethod
    def get_remaining_time_in_millis():
        return int(float(os.environ.get("_LAMBDA_TIMEOUT", "3")) * 1000)

_mod = __import__(_mod_path)
for _part in _mod_path.split(".")[1:]:
    _mod = getattr(_mod, _part)
_result = getattr(_mod, _fn_name)(event, LambdaContext())
if _result is not None:
    _REAL_STDOUT.write(json.dumps(_result))
    _REAL_STDOUT.flush()
"""


# Node.js wrapper — written to the code dir and executed with `node`.
# Reads event from stdin, calls handler, writes JSON result to stdout.
_NODE_WRAPPER_SCRIPT = """\
const fs = require('fs');
const path = require('path');
const { pathToFileURL } = require('url');

// The Invoke payload goes to its own descriptor; stdout is the function's log.
const responseFd = Number(process.env.__RESPONSE_FD_ENV__);
delete process.env.__RESPONSE_FD_ENV__;
const realStdoutWrite = (text) => fs.writeFileSync(responseFd, text);
process.stdout.write = process.stderr.write.bind(process.stderr);
// Direct fd writes also belong to the log channel (e.g. pino).
const realWriteSync = fs.writeSync.bind(fs);
const realWrite = fs.write.bind(fs);
fs.writeSync = (fd, ...args) => realWriteSync(fd === 1 ? 2 : fd, ...args);
fs.write = (fd, ...args) => realWrite(fd === 1 ? 2 : fd, ...args);
require('module').syncBuiltinESMExports();

const codeDir = process.env._LAMBDA_CODE_DIR || '/var/task';
const modPath  = process.env._LAMBDA_HANDLER_MODULE;
const fnName   = process.env._LAMBDA_HANDLER_FUNC;

// Prepend layer dirs to NODE_PATH
const layerDirs = (process.env._LAMBDA_LAYERS_DIRS || '').split(path.delimiter).filter(Boolean);
const nodePaths = layerDirs.map(d => path.join(d, 'nodejs', 'node_modules'))
                           .concat(layerDirs)
                           .concat([path.join(codeDir, 'node_modules'), codeDir]);
module.paths.unshift(...nodePaths);

const context = {
  functionName:       process.env.AWS_LAMBDA_FUNCTION_NAME || '',
  memoryLimitInMB:    process.env.AWS_LAMBDA_FUNCTION_MEMORY_SIZE || '128',
  invokedFunctionArn: process.env._LAMBDA_FUNCTION_ARN || '',
  awsRequestId:       process.env._LAMBDA_REQUEST_ID || '',
  logGroupName:       '/aws/lambda/' + (process.env.AWS_LAMBDA_FUNCTION_NAME || ''),
  logStreamName:      process.env.AWS_LAMBDA_LOG_STREAM_NAME || '',
  getRemainingTimeInMillis: () => parseFloat(process.env._LAMBDA_TIMEOUT || '3') * 1000,
};

function formatError(error) {
  try {
    if (error instanceof Error) {
      return {
        errorType: error.name?.replaceAll('\\x7F', '%7F'),
        errorMessage: error.message?.replaceAll('\\x7F', '%7F'),
        trace: error.stack?.replaceAll('\\x7F', '%7F').split('\\n') || [],
      };
    }
    return { errorType: typeof error, errorMessage: String(error), trace: [] };
  } catch {
    return { errorType: 'handled', errorMessage: 'callback called with Error argument, but there was a problem while retrieving one or more of its message, name, and stack', trace: [] };
  }
}
function runtimeError(name, message, stack) {
  const e = new Error(message);
  e.name = name;
  e.stack = stack || String(e.stack).replace(/^Error/, name);
  return e;
}
function fail(error) {
  // A handler or init error is the runtime's error document, marked so a process exit stays distinct.
  realStdoutWrite('\\x1eMINISTACK-ERROR\\x1e' + JSON.stringify(formatError(error)));
  process.exit(0);
}

let input = '';
process.stdin.on('data', d => input += d);
process.stdin.on('end', async () => {
  const event = JSON.parse(input);
  const fullPath = path.resolve(codeDir, modPath);
  let mod;
  let resolvedPath;
  try {
  try {
    resolvedPath = require.resolve(fullPath);
    mod = require(resolvedPath);
  } catch (reqErr) {
    if ((reqErr.code === 'ERR_REQUIRE_ESM' || reqErr.code === 'ERR_REQUIRE_ASYNC_MODULE') && resolvedPath) {
      mod = await import(pathToFileURL(resolvedPath).href);
    } else if (reqErr.code === 'MODULE_NOT_FOUND') {
      const mjsPath = fullPath + '.mjs';
      const missingHandlerEntry =
        (reqErr.message && reqErr.message.includes("'" + fullPath + "'")) ||
        (resolvedPath && reqErr.message && reqErr.message.includes("'" + resolvedPath + "'"));
      if (missingHandlerEntry && fs.existsSync(mjsPath)) {
        mod = await import(pathToFileURL(mjsPath).href);
      } else {
        throw reqErr;
      }
    } else {
      throw reqErr;
    }
  }
  } catch (e) {
    if (e instanceof SyntaxError) fail(runtimeError('Runtime.UserCodeSyntaxError', String(e), e.stack));
    if (e instanceof Error && e.code === 'MODULE_NOT_FOUND') fail(runtimeError('Runtime.ImportModuleError', String(e)));
    fail(e);
  }
  const handler = mod[fnName] || (mod.default && mod.default[fnName]) || mod.default;
  if (typeof handler !== 'function') {
    const full = modPath + '.' + fnName;
    fail(runtimeError('Runtime.HandlerNotFound',
      handler === undefined ? full + ' is undefined or not exported' : full + ' is not a function'));
  }
  let pending;
  try {
    pending = Promise.resolve(handler(event, context));
  } catch (err) {
    process.stderr.write(String((err && err.stack) || err));
    fail(err);
  }
  pending.then(result => {
    let out;
    try {
      out = JSON.stringify(result === undefined ? null : result);
    } catch (_e) {
      fail(runtimeError('Runtime.JSONStringifyError', 'Unable to stringify response body'));
    }
    if (result !== undefined) realStdoutWrite(out);
  }).catch(err => {
    process.stderr.write(String((err && err.stack) || err));
    fail(err);
  });
});
""".replace("__RESPONSE_FD_ENV__", RESPONSE_FD_ENV)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


# <account>:function:<name>[:<qualifier>]
_PARTIAL_FUNCTION_ARN_RE = re.compile(r"^(\d{12}):function:([^:]+)(?::([^:]+))?$")


def _resolve_name(name_or_arn: str) -> str:
    """Extract plain function name from a name, partial ARN, or full ARN."""
    return _resolve_name_and_qualifier(name_or_arn)[0]


def _resolve_name_and_qualifier(name_or_arn: str) -> tuple[str, str | None]:
    """Extract (function_name, qualifier) from a name, partial ARN, or full ARN.

    Handles:
      my-function                              -> ("my-function", None)
      my-function:v1                           -> ("my-function", "v1")
      123456789012:function:my-function        -> ("my-function", None)
      123456789012:function:my-function:v1     -> ("my-function", "v1")
      arn:...:function:my-func                 -> ("my-func", None)
      arn:...:function:my-func:3               -> ("my-func", "3")
    """
    if not name_or_arn:
        return "", None
    if name_or_arn.startswith("arn:"):
        name, qualifier = _lambda_function_name_and_qualifier_from_arn(name_or_arn)
        return (name, qualifier) if name else (name_or_arn, None)
    partial = _PARTIAL_FUNCTION_ARN_RE.match(name_or_arn)
    if partial:
        return partial.group(2), partial.group(3)
    if ":" in name_or_arn:
        name, qualifier = name_or_arn.split(":", 1)
        return name, qualifier or None
    return name_or_arn, None


def _lambda_function_name_and_qualifier_from_arn(value: str) -> tuple[str, str | None]:
    try:
        spec = parse_arn(value)
    except ArnParseError:
        return "", None
    if spec.service != "lambda":
        return "", None
    parts = spec.resource.split(":", 2)
    if len(parts) < 2 or parts[0] != "function" or not parts[1]:
        return "", None
    qualifier = parts[2] if len(parts) == 3 and parts[2] else None
    return parts[1], qualifier


def _resolve_request_scoped_name(name_or_arn: str) -> str:
    """Resolve a Lambda API target without crossing account/region scope."""
    name, _qualifier = _resolve_request_scoped_name_and_qualifier(name_or_arn)
    return name


def _resolve_request_scoped_name_and_qualifier(name_or_arn: str) -> tuple[str, str | None]:
    if not name_or_arn:
        return "", None
    # A partial ARN is the full ARN in the caller's region.
    if _PARTIAL_FUNCTION_ARN_RE.match(name_or_arn):
        name_or_arn = f"arn:aws:lambda:{get_region()}:{name_or_arn}"
    if not name_or_arn.startswith("arn:"):
        return _resolve_name_and_qualifier(name_or_arn)
    try:
        spec = parse_arn(name_or_arn)
    except ArnParseError:
        return name_or_arn, None
    if (
        spec.service != "lambda"
        or spec.account_id != get_account_id()
        or spec.region != get_region()
    ):
        return name_or_arn, None
    name, qualifier = _lambda_function_name_and_qualifier_from_arn(name_or_arn)
    return (name, qualifier) if name else (name_or_arn, None)


def _lambda_function_account_region_from_arn(value: str) -> tuple[str, str]:
    spec = parse_arn(value)
    if spec.service != "lambda":
        raise ArnParseError("arn: expected lambda service")
    if not _12_DIGIT_RE.match(spec.account_id):
        raise ArnParseError("arn: expected 12-digit account id")
    if not spec.region:
        raise ArnParseError("arn: expected region")
    name, _qualifier = _lambda_function_name_and_qualifier_from_arn(value)
    if not name:
        raise ArnParseError("arn: expected lambda function resource")
    return spec.account_id, spec.region


def _account_region_from_function_config(config: dict) -> tuple[str, str]:
    arn = config.get("FunctionArn", "")
    if not arn:
        raise ArnParseError("arn: missing lambda function arn")
    return _lambda_function_account_region_from_arn(arn)


def _parse_required_arn(value: str, param_name: str):
    try:
        return parse_arn(value), None
    except ArnParseError:
        return None, error_response_json(
            "ValidationException",
            f"Value '{value}' at '{param_name}' failed to satisfy constraint: Member must satisfy regular expression pattern: arn:",
            400,
        )


def durable_config(config: dict) -> dict:
    """A DurableConfig with RetentionPeriodInDays defaulted to 14 days (API_DurableConfig)."""
    return {"RetentionPeriodInDays": 14, **(config or {})}


def _invalid_parameter_value(message: str):
    return error_response_json("InvalidParameterValueException", message, 400)


def _sqs_queue_name_from_arn_spec(spec) -> str | None:
    if spec.service != "sqs" or not spec.resource or ":" in spec.resource:
        return None
    return spec.resource


def _sns_topic_name_from_arn_spec(spec) -> str | None:
    if spec.service != "sns" or not spec.resource or ":" in spec.resource:
        return None
    return spec.resource


def _kinesis_stream_name_from_arn_spec(spec) -> str | None:
    prefix = "stream/"
    if spec.service != "kinesis" or not spec.resource.startswith(prefix):
        return None
    name = spec.resource[len(prefix):]
    if not name or "/" in name:
        return None
    return name


def _dynamodb_stream_table_from_arn_spec(spec) -> tuple[str, str] | None:
    prefix = "table/"
    marker = "/stream/"
    if spec.service != "dynamodb" or not spec.resource.startswith(prefix) or marker not in spec.resource:
        return None
    table_name, stream_label = spec.resource[len(prefix):].split(marker, 1)
    if not table_name or not stream_label or "/" in table_name:
        return None
    return table_name, stream_label


def _lambda_function_name_from_arn_spec(spec) -> str | None:
    if spec.service != "lambda":
        return None
    parts = spec.resource.split(":", 2)
    if len(parts) < 2 or parts[0] != "function" or not parts[1]:
        return None
    return parts[1]


def _require_same_account_region_arn(spec, target_arn: str, target_kind: str):
    if spec.account_id != get_account_id():
        return _invalid_parameter_value(f"The {target_kind} ARN {target_arn} is invalid.")
    if spec.region != get_region():
        return _invalid_parameter_value(
            f"The {target_kind} ARN {target_arn} must be in the same region as the Lambda function."
        )
    return None


def _validate_event_source_arn(event_source_arn: str):
    spec, err = _parse_required_arn(event_source_arn, "eventSourceArn")
    if err:
        return None, err
    if spec.service not in {"sqs", "kinesis", "dynamodb"}:
        return None, _invalid_parameter_value(f"Unsupported event source ARN: {event_source_arn}")
    if spec.service == "kinesis" and spec.region != get_region():
        return None, _invalid_parameter_value(f"Event source region must match Lambda region {get_region()}")
    if spec.service == "kinesis" and spec.account_id != get_account_id():
        # Another account's stream is read through its resource policy; _create_esm checks it can be read.
        if not _kinesis_stream_name_from_arn_spec(spec):
            return None, _invalid_parameter_value(f"Invalid event source ARN: {event_source_arn}")
        return spec, None
    scope_err = _require_same_account_region_arn(spec, event_source_arn, "event source")
    if scope_err:
        return None, scope_err
    if spec.service == "kinesis" and _kinesis_stream_name_from_arn_spec(spec):
        from ministack.services import kinesis as _kin

        stream = _kin._streams.get(_kinesis_stream_name_from_arn_spec(spec))
        if not stream or stream.get("StreamARN") != event_source_arn:
            return None, _invalid_parameter_value(f"Stream not found: {event_source_arn}")
    if spec.service == "sqs" and not _sqs_queue_name_from_arn_spec(spec):
        return None, _invalid_parameter_value(f"Invalid event source ARN: {event_source_arn}")
    if spec.service == "kinesis" and not _kinesis_stream_name_from_arn_spec(spec):
        return None, _invalid_parameter_value(f"Invalid event source ARN: {event_source_arn}")
    if spec.service == "dynamodb" and not _dynamodb_stream_table_from_arn_spec(spec):
        return None, _invalid_parameter_value(f"Invalid event source ARN: {event_source_arn}")
    return spec, None


def _validate_async_destination_arn(destination_arn: str):
    spec, err = _parse_required_arn(destination_arn, "destinationConfig.destination")
    if err:
        return err
    if spec.service not in {"sqs", "sns", "lambda", "events", "s3"}:
        return _invalid_parameter_value(f"The destination ARN {destination_arn} is invalid.")
    if spec.service in {"sqs", "sns", "lambda"}:
        scope_err = _require_same_account_region_arn(spec, destination_arn, "destination")
        if scope_err:
            return scope_err
    if spec.service == "sqs" and not _sqs_queue_name_from_arn_spec(spec):
        return _invalid_parameter_value(f"The destination ARN {destination_arn} is invalid.")
    if spec.service == "sns" and not _sns_topic_name_from_arn_spec(spec):
        return _invalid_parameter_value(f"The destination ARN {destination_arn} is invalid.")
    if spec.service == "lambda" and not _lambda_function_name_from_arn_spec(spec):
        return _invalid_parameter_value(f"The destination ARN {destination_arn} is invalid.")
    return None


def _validate_destination_config(destination_config: dict | None):
    if not destination_config:
        return None
    for key in ("OnSuccess", "OnFailure"):
        destination_arn = (destination_config.get(key) or {}).get("Destination")
        if not destination_arn:
            continue
        err = _validate_async_destination_arn(destination_arn)
        if err:
            return err
    return None


def _validate_dead_letter_config(dead_letter_config: dict | None):
    target_arn = (dead_letter_config or {}).get("TargetArn")
    if not target_arn:
        return None
    spec, err = _parse_required_arn(target_arn, "deadLetterConfig.targetArn")
    if err:
        return err
    if spec.service not in {"sqs", "sns"}:
        return _invalid_parameter_value(
            "Invalid dead letter queue ARN: The service specified by the TargetArn is not supported."
        )
    scope_err = _require_same_account_region_arn(spec, target_arn, "dead letter queue")
    if scope_err:
        return scope_err
    if spec.service == "sqs" and not _sqs_queue_name_from_arn_spec(spec):
        return _invalid_parameter_value(f"Invalid dead letter queue ARN: {target_arn}")
    if spec.service == "sns" and not _sns_topic_name_from_arn_spec(spec):
        return _invalid_parameter_value(f"Invalid dead letter queue ARN: {target_arn}")
    return None


def _func_arn(name: str) -> str:
    return f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{name}"


def _layer_arn(name: str) -> str:
    return f"arn:aws:lambda:{get_region()}:{get_account_id()}:layer:{name}"


def _esm_arn(esm_id: str) -> str:
    return (
        f"arn:aws:lambda:{get_region()}:{get_account_id()}"
        f":event-source-mapping:{esm_id}"
    )


def _now_iso() -> str:
    now = datetime.now(timezone.utc)
    ms = now.microsecond // 1000
    return now.strftime(f"%Y-%m-%dT%H:%M:%S.{ms:03d}+0000")


def _normalize_endpoint_url(value: str) -> str:
    v = (value or "").strip()
    if not v:
        return ""
    if v.startswith("http://") or v.startswith("https://"):
        return v
    host = v.rstrip("/")
    if ":" not in host:
        host = f"{host}:4566"
    return f"http://{host}"


def _rewrite_host_for_container(url: str) -> str:
    """Rewrite a ``localhost``/``127.0.0.1`` URL to ``host.docker.internal`` so a
    Docker Lambda container can reach ministack on the host. Explicitly
    configured hosts (e.g. a Docker-network name) are left untouched."""
    if not url:
        return url
    for host in ("localhost", "127.0.0.1"):
        url = url.replace(f"://{host}:", "://host.docker.internal:")
        url = url.replace(f"://{host}/", "://host.docker.internal/")
    return url


def s3_code_region_message(bucket: str, layer: bool = False) -> str | None:
    """Lambda reads S3 code from the function's own region. For a bucket homed
    elsewhere, the message AWS returns (observed 2026-10-12); layers word the
    S3 part differently from functions. None when the bucket is local or absent."""
    from ministack.services import s3 as s3_svc

    home = s3_svc._bucket_region_for_caller(bucket)
    if home is None or home == get_region():
        return None
    s3_message = (f"The bucket is in this region: {home}. Please use this region to retry the request" if layer
                  else "The bucket you are attempting to access must be addressed using the specified endpoint. "
                       "Please send all future requests to this endpoint.")
    return f"Error occurred while GetObject. S3 Error Code: PermanentRedirect. S3 Error Message: {s3_message}"


def _s3_code_region_error(bucket: str, layer: bool = False):
    message = s3_code_region_message(bucket, layer)
    return error_response_json("InvalidParameterValueException", message, 400) if message else None


def _fetch_code_from_s3(bucket: str, key: str, version_id: str | None = None) -> bytes | None:
    """Fetch Lambda code zip from the in-memory S3 service.

    `version_id` matches AWS Lambda's `Code.S3ObjectVersion` — when set,
    fetches that specific S3 object version instead of the latest."""
    try:
        from ministack.services import s3 as s3_svc
        obj = s3_svc._get_object_data_for_caller(bucket, key, version_id=version_id)
        if obj is not None:
            return obj
    except Exception as e:
        logger.warning(
            "Failed to fetch Lambda code from s3://%s/%s%s: %s",
            bucket, key, f"?versionId={version_id}" if version_id else "", e,
        )
    return None


_UNZIPPED_LIMIT_BYTES = 262144000  # 250 MiB — AWS hard limit


def _unzipped_size(zip_data: bytes | None) -> int:
    """Total uncompressed size of a zip's members. Empty or unreadable data
    (an image function, or a layer whose bytes we don't hold) contributes 0."""
    if not zip_data:
        return 0
    try:
        with zipfile.ZipFile(io.BytesIO(zip_data)) as zf:
            return sum(info.file_size for info in zf.infolist())
    except zipfile.BadZipFile:
        return 0


def _reject_unreadable_zip(zip_data: bytes | None):
    """A deployment package that is not a zip (an empty file included) is refused; None means no bytes were given."""
    if zip_data is None or zipfile.is_zipfile(io.BytesIO(zip_data)):
        return None
    return error_response_json(
        "InvalidParameterValueException",
        "Could not unzip uploaded file. Please check your file, then try to upload again.",
        400,
    )


def _validate_unzipped_size(zip_data: bytes | None):
    """A single deployment package's unzipped size against the 250 MB quota —
    used when publishing a layer version, whose own content must fit on its own."""
    if _unzipped_size(zip_data) > _UNZIPPED_LIMIT_BYTES:
        return error_response_json(
            "InvalidParameterValueException",
            f"Unzipped size must be smaller than {_UNZIPPED_LIMIT_BYTES} bytes",
            400,
        )
    return None


def _layer_unzipped_size(attachment: str | dict) -> int:
    """Unzipped size of an attached layer version's content. A layer we don't
    hold the bytes for (an external ARN, or content that failed to fetch)
    contributes 0 — it can't be measured, so it isn't counted rather than
    guessed at (never over-rejecting a function that AWS would accept)."""
    return _unzipped_size(_resolve_layer_zip(attachment))


def _validate_total_unzipped_size(code_zip: bytes | None, layers):
    """The 250 MB unzipped quota is the total of the function code plus every
    attached layer, unzipped — not each package on its own. AWS: the limit is
    "the maximum size of the contents of a deployment package, including
    layers and custom runtimes" (unzipped)."""
    total = _unzipped_size(code_zip)
    for layer in layers or []:
        if layer:
            total += _layer_unzipped_size(layer)
    if total > _UNZIPPED_LIMIT_BYTES:
        return error_response_json(
            "InvalidParameterValueException",
            f"Unzipped size must be smaller than {_UNZIPPED_LIMIT_BYTES} bytes",
            400,
        )
    return None
    return None


import contextvars

# Per-invocation durable-execution context, set by `_invoke` and read by the
# executor functions to inject env vars into the Lambda container. Keeps
# the data flow explicit and concurrency-safe (each request has its own
# context — ASGI + asyncio.to_thread both propagate ContextVars).
_durable_ctx: contextvars.ContextVar[dict | None] = contextvars.ContextVar(
    "lambda_durable_ctx", default=None,
)


def _durable_env_overlay() -> dict[str, str]:
    """Return env vars to layer onto the Lambda container when the current
    invocation belongs to a durable execution. Empty dict otherwise."""
    ctx = _durable_ctx.get()
    if not ctx:
        return {}
    return {var: ctx.get(key, "") for var, key in DURABLE_ENV_VARS.items()}


def _is_durable(config: dict) -> bool:
    """AWS's DurableConfig has ExecutionTimeout and RetentionPeriodInDays and no
    on/off switch: a function with a DurableConfig is durable. `Enabled` is
    still honoured for configs written by older ministack versions.
    https://docs.aws.amazon.com/lambda/latest/api/API_DurableConfig.html"""
    dc = (config or {}).get("DurableConfig") or {}
    return bool(dc.get("Enabled") or dc.get("ExecutionTimeout"))


def _settle_durable_invocation(durable_arn: str, result: dict) -> None:
    """Apply one invocation's outcome to its durable execution: PENDING queues
    the next wakeup, SUCCEEDED/FAILED end the execution, and a failed
    invocation (crash, out of memory, timeout) is retried with replay."""
    from ministack.services import lambda_durable
    if result.get("error"):
        lambda_durable.schedule_invocation_retry(durable_arn)
        return
    lambda_durable.note_invocation_succeeded(durable_arn)
    try:
        payload = result.get("body")
        if isinstance(payload, (bytes, bytearray)):
            payload = payload.decode("utf-8", errors="replace")
        if isinstance(payload, str):
            payload = json.loads(payload)
    except (TypeError, ValueError):
        return
    if not isinstance(payload, dict):
        return
    status = payload.get("Status")
    if status == "PENDING":
        lambda_durable.schedule_resume(durable_arn)
    elif status == "SUCCEEDED":
        lambda_durable.mark_execution_completed(
            durable_arn, result_payload=payload.get("Result"), error=None)
    elif status == "FAILED":
        lambda_durable.mark_execution_completed(
            durable_arn, result_payload=None, error=payload.get("Error"))


def invoke_durable_resume(function_name: str, durable_arn: str, original_event: dict,
                          version: str | None = None) -> None:
    """Re-invoke a paused durable function with the existing execution ARN
    and the now-populated operations log. Called by the resume scheduler
    when a WAIT expires. Runs `version`, the version the execution started
    on: Lambda pins an execution to it, so a deploy can't change a run midway
    (https://docs.aws.amazon.com/lambda/latest/dg/durable-invoking.html)."""
    from ministack.services import lambda_durable
    rec = lambda_durable._executions.get(durable_arn)
    if not rec:
        return
    canonical = _resolve_name(function_name)
    func = _functions.get(canonical)
    if not func:
        return
    if version and version != "$LATEST":
        func = func.get("versions", {}).get(version)
        if not func:
            return
    # Set the durable context to the SAME ARN/token so the SDK reads the
    # accumulated operations as InitialExecutionState (replay path).
    _durable_ctx.set({
        "arn": durable_arn,
        "token": rec["CheckpointToken"],
        "name": rec["DurableExecutionName"],
    })
    resume_event = {
        "DurableExecutionArn": durable_arn,
        "CheckpointToken": rec["CheckpointToken"],
        "InitialExecutionState": {
            "Operations": lambda_durable._serialize_operations(rec["Operations"], for_event=True),
            "NextMarker": "",
        },
    }
    try:
        _replay_started = time.time()
        result = _execute_function(func, resume_event)
        lambda_durable.record_invocation_completed(
            durable_arn,
            start_ts=_replay_started,
            request_id=new_uuid(),
            error=(result.get("body") if result.get("error") else None),
        )
        _settle_durable_invocation(durable_arn, result)
    finally:
        _durable_ctx.set(None)


def _durable_arn_lookup(name_or_arn: str) -> str | None:
    """Resolve a function name or ARN to the canonical function ARN, or None
    if the function doesn't exist. Used by lambda_durable.handle_list_by_function."""
    try:
        canonical = _resolve_name(name_or_arn)
    except Exception:
        return None
    func = _functions.get(canonical)
    if not func:
        return None
    return func.get("FunctionArn") or _func_arn(canonical)


# ---------------------------------------------------------------------------
# SnapStart
# ---------------------------------------------------------------------------
# AWS accepts ``SnapStart.ApplyOn`` on CreateFunction and
# UpdateFunctionConfiguration and reports ``{ApplyOn, OptimizationStatus}`` on
# every read. $LATEST always reports OptimizationStatus=Off — a snapshot only
# exists per published version — while a version published with
# ApplyOn=PublishedVersions reports On, sits in State=Pending while the
# snapshot is created, then transitions to Active. Supported runtimes per the
# SnapStart docs: Java 11+, Python 3.12+, .NET 8+, for both Zip and
# container-image packages; incompatible with ephemeral storage above 512 MB.

_SNAPSTART_APPLY_ON_VALUES = ("PublishedVersions", "None")


def _snapstart_runtime_supported(runtime: str) -> bool:
    m = re.match(r"^(java|python|dotnet)(\d+)(?:\.(\d+))?", runtime or "")
    if not m:
        return False
    family, major, minor = m.group(1), int(m.group(2)), int(m.group(3) or 0)
    if family == "java":
        return major >= 11
    if family == "python":
        return (major, minor) >= (3, 12)
    return major >= 8  # dotnet


def _validate_snapstart(snap: dict | None, *, runtime: str, package_type: str,
                        ephemeral_size) -> tuple | None:
    """Validate a SnapStart request block against AWS's documented constraints."""
    if snap is None:
        return None
    apply_on = (snap or {}).get("ApplyOn", "None")
    if apply_on not in _SNAPSTART_APPLY_ON_VALUES:
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{apply_on}' at "
            "'snapStart.applyOn' failed to satisfy constraint: Member must "
            "satisfy enum value set: [PublishedVersions, None]",
            400,
        )
    if apply_on == "None":
        return None
    if package_type != "Image" and not _snapstart_runtime_supported(runtime):
        return error_response_json(
            "InvalidParameterValueException",
            f"SnapStart is not supported for the {runtime} runtime.",
            400,
        )
    try:
        too_big = ephemeral_size is not None and int(ephemeral_size) > 512
    except (TypeError, ValueError):
        too_big = False
    if too_big:
        return error_response_json(
            "InvalidParameterValueException",
            "SnapStart is not supported with ephemeral storage greater than "
            "512 MB.",
            400,
        )
    return None


def _snapstart_response(snap: dict | None) -> dict:
    apply_on = (snap or {}).get("ApplyOn") or "None"
    return {"ApplyOn": apply_on, "OptimizationStatus": "Off"}


def _stamp_snapstart_published_version(ver_config: dict) -> bool:
    """AWS creates the snapshot when a version is published: the version
    reports OptimizationStatus=On and stays Pending until the snapshot is
    ready. Returns True when the version is SnapStart-enabled so the caller
    schedules the Pending→Active transition."""
    if (ver_config.get("SnapStart") or {}).get("ApplyOn") != "PublishedVersions":
        return False
    ver_config["SnapStart"] = {
        "ApplyOn": "PublishedVersions",
        "OptimizationStatus": "On",
    }
    ver_config["State"] = "Pending"
    ver_config["StateReason"] = "The function is being created."
    ver_config["StateReasonCode"] = "Creating"
    for key in ("LastUpdateStatus", "LastUpdateStatusReason", "LastUpdateStatusReasonCode"):
        ver_config.pop(key, None)
    return True


def runtime_api_bind_host() -> str:
    """Where a ContainerWorker's Runtime API listens: only the address its containers reach."""
    if _running_in_container():
        return "0.0.0.0"
    try:
        client = _get_docker_client()
        if "Docker Desktop" in (client.info().get("OperatingSystem") or ""):
            return "127.0.0.1"
        return client.networks.get("bridge").attrs["IPAM"]["Config"][0]["Gateway"]
    except Exception:
        return "0.0.0.0"


def _snapstart_init_in_rie(container, tmpdir, config: dict) -> None:
    """Run init in the pooled RIE container through one invoke the python shim answers itself."""
    env = (container.attrs.get("Config") or {}).get("Env") or []
    token = next((item.split("=", 1)[1] for item in env if item.startswith("_MS_INIT_PROBE=")), "")
    if not token:
        return
    result = _invoke_rie(container, {"_ms_init_probe": token}, int(config.get("Timeout", 3)), new_uuid())
    if result.get("error"):
        _kill_pool_entry({"container": container, "tmpdir": tmpdir})
        body = result.get("body")
        raise RuntimeError(body.get("errorMessage") if isinstance(body, dict) else str(body))


def _snapstart_provision_version_async(name: str, ver_record: dict) -> None:
    """SnapStart moves initialization to PublishVersion: create the version's
    execution environment now — a warm worker for python, a pooled RIE
    container for java/dotnet/Image — instead of at first invoke.

    Success flips the version Pending → Active with the environment already
    warm (the snapshot's observable effect); an init failure — a handler that
    won't import, a before-snapshot/after-restore hook that raises — lands the
    version in State=Failed, as AWS surfaces a failed snapshot. This thread
    owns the version's state transition; the generic Pending flipper skips
    SnapStart versions.
    """
    ver_config = ver_record["config"]
    code_zip = ver_record.get("code_zip")

    def _provision():
        try:
            account_id, region = _account_region_from_function_config(ver_config)
            _request_account_id.set(account_id)
            _request_region.set(region)
        except ArnParseError:
            pass
        try:
            runtime = ver_config.get("Runtime", "")
            package_type = ver_config.get("PackageType", "Zip")
            in_container = runs_snapstart_in_container(ver_config) and _docker_available and _get_docker_client() is not None
            use_docker = not in_container and (
                LAMBDA_STRICT
                or package_type == "Image"
                or LAMBDA_EXECUTOR == "docker"
                or not runtime.startswith("python")
            )
            if use_docker:
                if _docker_available and _get_docker_client() is not None:
                    container, tmpdir = _spawn_lambda_container(ver_config, code_zip)
                    _snapstart_init_in_rie(container, tmpdir, ver_config)
                    key = _warm_pool_key(ver_config["FunctionName"], ver_config)
                    entry = _pool_register(key, container, tmpdir)
                    _pool_release(entry)
                    _ensure_reaper_thread()
                # Docker unreachable: nothing to pre-warm; the invoke path
                # falls back exactly as it always did.
            elif code_zip:
                worker, _reason = acquire_worker(
                    ver_config["FunctionName"], ver_config, code_zip,
                    qualifier=ver_config.get("Version", "$LATEST"),
                )
                try:
                    ensure_spawned(worker)
                finally:
                    release_worker(worker)
                _ensure_reaper_thread()
        except Exception as exc:
            logger.warning("Lambda %s: SnapStart init failed at publish: %s",
                           name, exc)
            ver_config["State"] = "Failed"
            ver_config["StateReason"] = "An error occurred during function initialization."
            ver_config["StateReasonCode"] = "FunctionError"
            return
        ver_config["State"] = "Active"
        ver_config.pop("StateReason", None)
        ver_config.pop("StateReasonCode", None)
        ver_config["LastUpdateStatus"] = "Successful"

    ctx_snapshot = contextvars.copy_context()
    threading.Thread(
        target=ctx_snapshot.run, args=(_provision,), daemon=True,
        name="ministack-lambda-snapstart-init",
    ).start()


def _vpc_config_with_id(request_config: dict | None) -> dict:
    """Add Lambda's read-only VpcId from the configured EC2 subnets."""
    config = copy.deepcopy(request_config) if request_config is not None else {
        "SubnetIds": [], "SecurityGroupIds": [],
    }
    subnet_ids = config.get("SubnetIds") or []
    vpc_ids = set()
    all_found = True
    if subnet_ids:
        from ministack.services import ec2

        ec2._ensure_defaults_initialized()
        for subnet_id in subnet_ids:
            subnet = ec2._subnets.get(subnet_id)
            if subnet is None:
                all_found = False
                break
            vpc_ids.add(subnet["VpcId"])
    # An unknown or mixed-VPC subnet set must not claim a VPC. AWS validates
    # these inputs; MiniStack currently accepts them, so leave VpcId empty.
    config["VpcId"] = vpc_ids.pop() if all_found and len(vpc_ids) == 1 else ""
    return config


def _build_config(name: str, data: dict, code_zip: bytes | None = None) -> dict:
    code_size = len(code_zip) if code_zip else 0
    code_sha = base64.b64encode(hashlib.sha256(code_zip).digest()).decode() if code_zip else ""
    is_image = data.get("PackageType", "Zip") == "Image"

    layers_cfg = []
    for layer in data.get("Layers", []):
        if isinstance(layer, str):
            layers_cfg.append({"Arn": layer, "CodeSize": _layer_codesize_for_arn(layer)})
        elif isinstance(layer, dict):
            layer = dict(layer)
            if "CodeSize" not in layer and "Arn" in layer:
                layer["CodeSize"] = _layer_codesize_for_arn(layer["Arn"])
            layers_cfg.append(layer)

    env = data.get("Environment")
    if env is not None and "Variables" not in env:
        env["Variables"] = {}

    role_arn = data.get("Role", f"arn:aws:iam::{get_account_id()}:role/lambda-role")

    config = {
        "FunctionName": name,
        "FunctionArn": _func_arn(name),
        "Runtime": data.get("Runtime", "" if is_image else "python3.12"),
        "Role": role_arn,
        "Handler": data.get("Handler", "" if is_image else "index.handler"),
        "CodeSize": code_size,
        "CodeSha256": code_sha,
        "Description": data.get("Description", ""),
        "Timeout": data.get("Timeout", 3),
        "MemorySize": data.get("MemorySize", 128),
        "LastModified": _now_iso(),
        "Version": "$LATEST",
        # AWS-match: CreateFunction returns State=Pending, transitions to Active
        # asynchronously once the runtime is ready. Terraform's FunctionActive
        # waiter polls for State=Active before invoking.
        "State": "Pending",
        "StateReason": "The function is being created.",
        "StateReasonCode": "Creating",
        "LastUpdateStatus": "InProgress",
        "LastUpdateStatusReason": "",
        "LastUpdateStatusReasonCode": "",
        "PackageType": data.get("PackageType", "Zip"),
        "Architectures": data.get("Architectures", ["x86_64"]),
        "Layers": layers_cfg,
        "TracingConfig": data.get("TracingConfig", {"Mode": "PassThrough"}),
        "VpcConfig": _vpc_config_with_id(data.get("VpcConfig")),
        "KMSKeyArn": data.get("KMSKeyArn", ""),
        "RevisionId": new_uuid(),
        "EphemeralStorage": data.get("EphemeralStorage", {"Size": 512}),
        "SnapStart": _snapstart_response(data.get("SnapStart")),
        "LoggingConfig": _logging_config(name, data.get("LoggingConfig")),
        "RuntimeVersionConfig": {
            "RuntimeVersionArn": "",
        },
    }
    if env is not None:
        config["Environment"] = env
    dlc = data.get("DeadLetterConfig")
    if dlc and dlc.get("TargetArn"):
        config["DeadLetterConfig"] = dlc
    # 2026-era optional config blocks — stored when provided so DescribeFunction
    # round-trips correctly. Only emitted when explicitly set, matching AWS.
    if "DurableConfig" in data:
        config["DurableConfig"] = durable_config(data["DurableConfig"])
    if "TenancyConfig" in data:
        config["TenancyConfig"] = data["TenancyConfig"]
    if "CapacityProviderConfig" in data:
        config["CapacityProviderConfig"] = data["CapacityProviderConfig"]
    # FileSystemConfigs is opaque at the wire level — historically EFS access
    # points (fsap-*), and as of 2026-04 also S3 bucket ARNs for the S3 mount
    # feature. The emulator doesn't actually mount; it just round-trips the
    # config so SDK/CFN/Terraform reads see what was set.
    if "FileSystemConfigs" in data:
        config["FileSystemConfigs"] = data["FileSystemConfigs"]
    return config


def _lambda_layer_version_name_and_number_from_arn_spec(spec) -> tuple[str, int] | None:
    if spec.service != "lambda":
        return None
    parts = spec.resource.split(":", 2)
    if len(parts) != 3 or parts[0] != "layer" or not parts[1] or not parts[2].isdigit():
        return None
    return parts[1], int(parts[2])


def _invalid_layer_version_arn(layer_arn: str):
    return error_response_json(
        "InvalidParameterValueException",
        f"Layer version ARN {layer_arn} is invalid.",
        400,
    )


def _layer_access_denied(layer_arn: str):
    """The denial AWS returns for a foreign layer, naming the calling identity."""
    from ministack.core.iam_evaluator import resolve_caller_identity

    identity = resolve_caller_identity(_request_access_key.get()) or {}
    caller = identity.get("userArn") or f"arn:aws:iam::{get_account_id()}:root"
    return None, error_response_json(
        "AccessDeniedException",
        f"User: {caller} is not authorized to perform: lambda:GetLayerVersion on "
        f"resource: {layer_arn} because no resource-based policy allows the "
        "lambda:GetLayerVersion action",
        403,
    )


# A layer version ARN that can exist on AWS.
_POSSIBLE_LAYER_VERSION_ARN_RE = re.compile(
    r"arn:aws:lambda:[a-z0-9-]+:[0-9]{12}:layer:[a-zA-Z0-9-_]{1,140}:[1-9][0-9]*"
)


def _resolve_cross_account_layer(layer_arn: str, spec, name_and_version):
    """Another account's layer: through its grant if MiniStack holds it, else an empty version."""
    if spec.region != get_region():
        return _layer_access_denied(layer_arn)
    layer_name, version = name_and_version
    if not _POSSIBLE_LAYER_VERSION_ARN_RE.fullmatch(layer_arn):
        return _layer_access_denied(layer_arn)
    if _layers.get_scoped(spec.account_id, spec.region, layer_name) is not None:
        vc, _ = _find_layer_version(layer_name, version, spec.account_id, spec.region)
        if vc is not None and _layer_policy_allows(vc, get_account_id()):
            return vc, None
        return _layer_access_denied(layer_arn)
    logger.warning(
        "Layer %s is not held by MiniStack: the reference resolves so the stack "
        "deploys, but the bytes are not available offline and the layer will not run",
        layer_arn,
    )
    return {
        "LayerArn": layer_arn.rsplit(":", 1)[0],
        "LayerVersionArn": layer_arn,
        "Version": version,
        "Content": {"CodeSize": 0},
    }, None


def _resolve_layer_version_for_attachment(layer_arn: str):
    try:
        spec = parse_arn(layer_arn)
    except ArnParseError:
        return None, _invalid_layer_version_arn(layer_arn)

    layer_ref = _lambda_layer_version_name_and_number_from_arn_spec(spec)
    if layer_ref is None:
        return None, _invalid_layer_version_arn(layer_arn)

    if spec.account_id != get_account_id():
        return _resolve_cross_account_layer(layer_arn, spec, layer_ref)
    if spec.region != get_region():
        return None, error_response_json(
            "InvalidParameterValueException",
            "Layers are not in the same region as the function. "
            f"Layers are expected to be in region {get_region()}.",
            400,
        )

    layer_name, version = layer_ref
    version_config, _ = _find_layer_version(layer_name, version, spec.account_id, spec.region)
    if version_config is not None:
        return version_config, None
    return None, error_response_json(
        "InvalidParameterValueException",
        f"Layer version {layer_arn} does not exist.",
        400,
    )


def _layer_config_from_version(layer_arn: str, version_config: dict) -> dict:
    return {
        "Arn": layer_arn,
        "CodeSize": version_config.get("Content", {}).get("CodeSize", 0),
    }


def _normalize_layer_attachments(layers: list | None):
    layers_cfg = []
    for layer in layers or []:
        layer_arn = layer if isinstance(layer, str) else (layer or {}).get("Arn")
        if not layer_arn:
            return None, _invalid_layer_version_arn(str(layer_arn or ""))
        version_config, err = _resolve_layer_version_for_attachment(layer_arn)
        if err:
            return None, err
        normalized = _layer_config_from_version(layer_arn, version_config)
        if isinstance(layer, dict):
            normalized.update({k: v for k, v in layer.items() if k not in normalized})
        layers_cfg.append(normalized)
    return layers_cfg, None




def _qp_first(query_params: dict, key: str, default: str = "") -> str:
    """Return the first value for *key* from raw query_params (list or str)."""
    val = query_params.get(key, default)
    if isinstance(val, list):
        return val[0] if val else default
    return val


def _qualifier_from_path_or_query(path_qualifier: str | None, query_params: dict | None) -> str | None:
    return path_qualifier or _qp_first(query_params or {}, "Qualifier") or None


def _get_func_record_for_qualifier(name: str, qualifier: str | None) -> tuple[dict | None, dict | None]:
    """Return (func_record, effective_config) for a given name + qualifier.

    For $LATEST or None, returns the primary record/config.
    For a version number, returns the versioned snapshot.
    For an alias, resolves to the alias target version.
    """
    func = _functions.get(name)
    return _effective_func_record_for_qualifier(func, qualifier)


def _effective_func_record_for_qualifier(func: dict | None, qualifier: str | None) -> tuple[dict | None, dict | None]:
    if func is None:
        return None, None

    if qualifier is None or qualifier == "$LATEST":
        return func, func["config"]

    if qualifier in func.get("aliases", {}):
        target_ver = func["aliases"][qualifier].get("FunctionVersion", "$LATEST")
        if target_ver == "$LATEST":
            return func, func["config"]
        ver = func["versions"].get(target_ver)
        if ver:
            return ver, ver["config"]
        return None, None

    ver = func["versions"].get(qualifier)
    if ver:
        return ver, ver["config"]

    return None, None


def _function_qualifier_exists(func: dict | None, qualifier: str | None) -> bool:
    if func is None:
        return False
    if qualifier is None or qualifier == "$LATEST":
        return True
    return qualifier in func.get("aliases", {}) or qualifier in func.get("versions", {})


def _function_qualifier_not_found(func_name: str, qualifier: str | None):
    suffix = f":{qualifier}" if qualifier else ""
    return error_response_json(
        "ResourceNotFoundException",
        f"Function not found: {_func_arn(func_name)}{suffix}",
        404,
    )


def _validate_function_qualifier_exists(func_name: str, qualifier: str | None):
    if not _function_qualifier_exists(_functions.get(func_name), qualifier):
        return _function_qualifier_not_found(func_name, qualifier)
    return None


def _validate_latest_mutation_qualifier(func_name: str, qualifier: str | None):
    if not qualifier or qualifier == "$LATEST":
        return None
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    return error_response_json(
        "InvalidParameterValueException",
        "Function updates can only target the unqualified function or $LATEST.",
        400,
    )


def _is_rie_sentinel_scope(spec) -> bool:
    """True for the ARN scope the AWS Lambda RIE manufactures.

    Under ``LAMBDA_EXECUTOR=docker`` the handler's
    ``context.invoked_function_arn`` comes from the RIE inside the official
    image, which hardcodes ``arn:aws:lambda:us-east-1:012345678912:function:…``
    — account AND region, with no override (verified in
    aws-lambda-runtime-interface-emulator ``internal/lambda/rie/handlers.go``).
    A function that self-registers that ARN (the textbook
    ``context.invoked_function_arn`` pattern, e.g. into a Cognito
    ``LambdaConfig`` trigger) then points at a scope where nothing exists. An
    ARN carrying exactly that scope is treated as "self": it re-resolves in
    the caller's own account and region. A tenant genuinely running as
    012345678912 in us-east-1 is unaffected — its account matches the caller
    and resolution never reaches this fallback.
    """
    return spec.account_id == "012345678912" and spec.region == "us-east-1"


def _get_func_record_for_ref(function_ref: str) -> tuple[dict | None, dict | None, str]:
    if isinstance(function_ref, str) and function_ref.startswith("arn:"):
        try:
            spec = parse_arn(function_ref)
        except ArnParseError:
            spec = None
        if spec and spec.service == "lambda":
            name, qualifier = _lambda_function_name_and_qualifier_from_arn(function_ref)
            if name:
                if spec.account_id != get_account_id():
                    if not _is_rie_sentinel_scope(spec):
                        return None, None, name
                    spec = None  # RIE self-ARN: resolve in the caller's scope
                region = spec.region if spec else get_region()
                func = _functions.get_scoped(get_account_id(), region, name)
                if not _function_qualifier_exists(func, qualifier):
                    return None, None, name
                record, config = _effective_func_record_for_qualifier(func, qualifier)
                return record, config, name

    name, qualifier = _resolve_name_and_qualifier(function_ref)
    func = _functions.get(name)
    if not _function_qualifier_exists(func, qualifier):
        return None, None, name
    record, config = _effective_func_record_for_qualifier(func, qualifier)
    return record, config, name


def _get_base_func_record_for_ref(function_ref: str) -> tuple[dict | None, dict | None, str]:
    if isinstance(function_ref, str) and function_ref.startswith("arn:"):
        try:
            spec = parse_arn(function_ref)
        except ArnParseError:
            spec = None
        if spec and spec.service == "lambda":
            name, _qualifier = _lambda_function_name_and_qualifier_from_arn(function_ref)
            if name:
                if spec.account_id != get_account_id():
                    if not _is_rie_sentinel_scope(spec):
                        return None, None, name
                    spec = None  # RIE self-ARN: resolve in the caller's scope
                region = spec.region if spec else get_region()
                func = _functions.get_scoped(get_account_id(), region, name)
                return func, (func or {}).get("config"), name

    name, _qualifier = _resolve_name_and_qualifier(function_ref)
    func = _functions.get(name)
    return func, (func or {}).get("config"), name


def _get_func_record_for_ref_in_scope(
    function_ref: str,
    *,
    account_id: str | None = None,
    region: str | None = None,
) -> tuple[dict | None, dict | None, str]:
    account_token = _request_account_id.set(account_id) if account_id else None
    region_token = _request_region.set(region) if region else None
    try:
        return _get_func_record_for_ref(function_ref)
    finally:
        if region_token is not None:
            _request_region.reset(region_token)
        if account_token is not None:
            _request_account_id.reset(account_token)


def _run_with_function_config_scope(func_or_config: dict, callback, *args, **kwargs):
    def _run():
        config = func_or_config.get("config") or func_or_config
        account_id, region = _account_region_from_function_config(config)
        _request_account_id.set(account_id)
        _request_region.set(region)
        return callback(*args, **kwargs)

    return contextvars.copy_context().run(_run)


def _execution_record_for_config(func: dict, config: dict) -> dict:
    record = dict(func or {})
    record["config"] = config
    return record


def _execute_function_with_config_scope(func: dict, event: dict, request_id: str | None = None) -> dict:
    return _run_with_function_config_scope(func, _execute_function, func, event, request_id)


def _function_config_scope_mismatch(config: dict) -> bool:
    try:
        account_id, region = _account_region_from_function_config(config)
    except ArnParseError:
        return False
    return account_id != get_account_id() or region != get_region()


# ---------------------------------------------------------------------------
# Request router
# ---------------------------------------------------------------------------


async def handle_request(method: str, path: str, headers: dict, body: bytes, query_params: dict) -> tuple:
    """Route Lambda REST API requests."""

    path = unquote(path)
    lambda_web = _lambda_web()
    if lambda_web.handles(path):
        return lambda_web.handle_request(method, path, body, query_params) or lambda_web.unknown(method, path)
    parts = path.rstrip("/").split("/")
    _request_access_key.set(extract_access_key_id(headers, query_params))

    # --- Durable Execution surface (preview, API version 2025-12-01) ---
    # Routed first because some paths embed the function ARN as a path segment
    # which can otherwise be misclassified.
    from ministack.services import lambda_durable
    durable_resp = lambda_durable.try_route(method, path, body, query_params,
                                             function_arn_lookup=_durable_arn_lookup)
    if durable_resp is not None:
        return durable_resp

    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        data = {}

    # --- Account Settings: GET /2016-08-19/account-settings ---
    if "/account-settings" in path and method == "GET":
        return _get_account_settings()

    # --- Event Source Mappings: /2015-03-31/event-source-mappings[/{uuid}] ---
    if len(parts) >= 3 and parts[2] == "event-source-mappings":
        esm_id = parts[3] if len(parts) > 3 else None
        if method == "POST" and not esm_id:
            return _create_esm(data)
        if method == "GET" and not esm_id:
            return _list_esms(query_params)
        if method == "GET" and esm_id:
            return _get_esm(esm_id)
        if method == "PUT" and esm_id:
            return _update_esm(esm_id, data)
        if method == "DELETE" and esm_id:
            return _delete_esm(esm_id)

    # --- Resource-based policy: /2026-07-09/resource-policy/{ResourceArn} ---
    if len(parts) >= 4 and parts[1] == "2026-07-09" and parts[2] == "resource-policy":
        resource_arn = "/".join(parts[3:])
        if method == "GET":
            return _get_resource_policy(resource_arn)
        if method == "PUT":
            return _put_resource_policy(resource_arn, data)
        if method == "DELETE":
            return _delete_resource_policy(resource_arn, query_params)

    # --- Tags: /2015-03-31/tags/{arn+} ---
    if len(parts) >= 3 and parts[2] == "tags":
        resource_arn = "/".join(parts[3:]) if len(parts) > 3 else ""
        if method == "GET":
            return _list_tags(resource_arn)
        if method == "POST":
            return _tag_resource(resource_arn, data)
        if method == "DELETE":
            return _untag_resource(resource_arn, query_params)

    # --- Layers: /2015-03-31/layers[/{name}[/versions[/{num}[/policy[/{sid}]]]]] ---
    if len(parts) >= 3 and parts[2] == "layers":
        if len(parts) == 3 and method == "GET":
            # GetLayerVersionByArn: GET /layers?find=LayerVersion&Arn=...
            find = _qp_first(query_params, "find")
            if find == "LayerVersion":
                arn = _qp_first(query_params, "Arn")
                return _get_layer_version_by_arn(arn)
            return _list_layers(query_params)
        layer_name = parts[3] if len(parts) > 3 else None
        if layer_name and len(parts) >= 5 and parts[4] == "versions":
            ver_str = parts[5] if len(parts) > 5 else None
            ver_num = int(ver_str) if ver_str and ver_str.isdigit() else None
            if method == "POST" and ver_num is None:
                return _publish_layer_version(layer_name, data)
            if method == "GET" and ver_num is None:
                return _list_layer_versions(layer_name, query_params)
            if ver_num is not None:
                # Check for policy sub-resource: .../versions/{num}/policy[/{sid}]
                policy_sub = parts[6] if len(parts) > 6 else None
                if policy_sub == "policy":
                    policy_sid = parts[7] if len(parts) > 7 else None
                    if method == "POST" and not policy_sid:
                        return _add_layer_version_permission(
                            layer_name, ver_num, data, query_params
                        )
                    if method == "GET" and not policy_sid:
                        return _get_layer_version_policy(layer_name, ver_num)
                    if method == "DELETE" and policy_sid:
                        return _remove_layer_version_permission(
                            layer_name, ver_num, policy_sid, query_params
                        )
                if method == "GET":
                    return _layer_name_too_long(layer_name) or _get_layer_version(layer_name, ver_num)
                if method == "DELETE":
                    return _delete_layer_version(layer_name, ver_num)

    # --- Event Invoke Config list: GET /2019-09-25/functions/{name}/event-invoke-config/list ---
    if "/event-invoke-config/list" in path:
        m = re.search(r"/functions/([^/]+)/event-invoke-config/list", path)
        fname = _resolve_request_scoped_name(m.group(1)) if m else ""
        if method == "GET":
            return _list_function_event_invoke_configs(fname, query_params)

    # --- Event Invoke Config: /2019-09-25/functions/{name}/event-invoke-config ---
    if "event-invoke-config" in path:
        m = re.search(r"/functions/([^/]+)/event-invoke-config", path)
        fname, path_qualifier = (
            _resolve_request_scoped_name_and_qualifier(m.group(1)) if m else ("", None)
        )
        qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
        if method == "GET":
            return _get_event_invoke_config(fname, qualifier)
        if method == "PUT":
            return _put_event_invoke_config(fname, qualifier, data)
        if method == "POST":
            return _put_event_invoke_config(fname, qualifier, data, update=True)
        if method == "DELETE":
            return _delete_event_invoke_config(fname, qualifier)

    # --- Provisioned Concurrency: /2019-09-30/functions/{name}/provisioned-concurrency ---
    if "provisioned-concurrency" in path:
        m = re.search(r"/functions/([^/]+)/provisioned-concurrency", path)
        fname, path_qualifier = (
            _resolve_request_scoped_name_and_qualifier(m.group(1)) if m else ("", None)
        )
        qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
        if method == "GET":
            return _get_provisioned_concurrency(fname, qualifier)
        if method == "PUT":
            return _put_provisioned_concurrency(fname, qualifier, data)
        if method == "DELETE":
            return _delete_provisioned_concurrency(fname, qualifier)

    # --- Code Signing Config ---
    # Matches real AWS shape: response carries both the function name and the
    # CSC ARN (empty when no config is attached).
    if "code-signing-config" in path:
        m = re.search(r"/functions/([^/]+)/code-signing-config", path)
        fname = _resolve_request_scoped_name(m.group(1)) if m else ""
        if fname and fname in _functions:
            csc_arn = _functions[fname].get("code_signing_config_arn", "") or ""
            if method == "GET":
                return json_response({
                    "FunctionName": fname,
                    "CodeSigningConfigArn": csc_arn,
                })
            if method == "PUT":
                _functions[fname]["code_signing_config_arn"] = data.get("CodeSigningConfigArn", "")
                return json_response({
                    "FunctionName": fname,
                    "CodeSigningConfigArn": _functions[fname]["code_signing_config_arn"],
                })
            if method == "DELETE":
                _functions[fname]["code_signing_config_arn"] = ""
                return 204, {}, b""
        return json_response({"FunctionName": fname, "CodeSigningConfigArn": ""})

    # --- Function URL Config ---
    if "/urls" in path and "/functions/" in path:
        m = re.search(r"/functions/([^/]+)/urls", path)
        fname = _resolve_request_scoped_name(m.group(1)) if m else ""
        if method == "GET":
            return _list_function_url_configs(fname, query_params)
    if "/url" in path and "/functions/" in path:
        m = re.search(r"/functions/([^/]+)/url", path)
        fname, path_qualifier = (
            _resolve_request_scoped_name_and_qualifier(m.group(1)) if m else ("", None)
        )
        qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
        if method == "POST":
            return _create_function_url_config(fname, data, qualifier)
        if method == "GET":
            return _get_function_url_config(fname, qualifier)
        if method == "PUT":
            return _update_function_url_config(fname, data, qualifier)
        if method == "DELETE":
            return _delete_function_url_config(fname, qualifier)

    # --- Functions: /...date.../functions[/{name}[/{sub}[/{sub2}]]] ---
    if len(parts) >= 3 and parts[2] == "functions":
        if method == "POST" and len(parts) == 3:
            return _create_function(data)

        if method == "GET" and len(parts) == 3:
            return _list_functions(query_params)

        raw_name = parts[3] if len(parts) > 3 else None
        if not raw_name:
            return error_response_json("InvalidParameterValueException", "Missing function name", 400)

        func_name, path_qualifier = _resolve_request_scoped_name_and_qualifier(raw_name)
        sub = parts[4] if len(parts) > 4 else None
        sub2 = parts[5] if len(parts) > 5 else None

        # Invoke
        if method == "POST" and sub == "invocations":
            return await _invoke(func_name, data, headers, path_qualifier, query_params)

        # InvokeWithResponseStream: POST .../functions/{name}/response-streaming-invocations
        if method == "POST" and sub == "response-streaming-invocations":
            return await _invoke_with_response_stream(func_name, data, headers, path_qualifier, query_params)

        # PublishVersion
        if method == "POST" and sub == "versions":
            return _publish_version(func_name, data)

        # ListVersionsByFunction: GET .../functions/{name}/versions
        if method == "GET" and sub == "versions" and sub2 is None:
            return _list_versions(func_name, query_params)

        # --- Aliases ---
        if sub == "aliases":
            alias_name = sub2
            if method == "POST" and not alias_name:
                return _create_alias(func_name, data)
            if method == "GET" and not alias_name:
                return _list_aliases(func_name, query_params)
            if method == "GET" and alias_name:
                return _get_alias(func_name, alias_name)
            if method == "PUT" and alias_name:
                return _update_alias(func_name, alias_name, data)
            if method == "DELETE" and alias_name:
                return _delete_alias(func_name, alias_name)

        # --- Policy / Permissions ---
        if sub == "policy":
            sid = sub2
            if method == "GET" and not sid:
                return _get_policy(func_name, query_params, path_qualifier)
            if method == "POST" and not sid:
                return _add_permission(func_name, data, query_params, path_qualifier)
            if method == "DELETE" and sid:
                return _remove_permission(func_name, sid, query_params, path_qualifier)

        # --- Concurrency ---
        if sub == "concurrency":
            if method == "GET":
                return _get_function_concurrency(func_name)
            if method == "PUT":
                return _put_function_concurrency(func_name, data)
            if method == "DELETE":
                return _delete_function_concurrency(func_name)

        # --- Recursion Config ---
        if sub == "recursion-config":
            if method == "GET":
                return _get_function_recursion_config(func_name)
            if method == "PUT":
                return _put_function_recursion_config(func_name, data)

        # GetFunction
        if method == "GET" and not sub:
            qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
            return _get_function(func_name, qualifier)

        # GetFunctionConfiguration
        if method == "GET" and sub == "configuration":
            qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
            return _get_function_config(func_name, qualifier)

        # DeleteFunction
        if method == "DELETE" and not sub:
            return _delete_function(func_name, query_params, path_qualifier)

        # UpdateFunctionCode
        if method == "PUT" and sub == "code":
            qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
            err = _validate_latest_mutation_qualifier(func_name, qualifier)
            if err:
                return err
            return _update_code(func_name, data)

        # UpdateFunctionConfiguration
        if method == "PUT" and sub == "configuration":
            qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
            err = _validate_latest_mutation_qualifier(func_name, qualifier)
            if err:
                return err
            return _update_config(func_name, data)

    return error_response_json("ResourceNotFoundException", f"Function not found: {path}", 404)


# ---------------------------------------------------------------------------
# Function CRUD
# ---------------------------------------------------------------------------


_MAX_MEMORY_SIZE = 10240  # the documented function memory quota; botocore's shape allows up to 32768


def _memory_size_error(data: dict):
    """MemorySize as AWS refuses it (eu-north-1 capture): the model's 128..32768, then the function memory quota."""
    if "MemorySize" not in data:
        return None
    value = data["MemorySize"]
    if isinstance(value, bool) or not isinstance(value, int):
        return error_response_json("SerializationException", "STRING_VALUE can not be converted to an Integer", 400)
    if value < 128 or value > 32768:
        bound = "greater than or equal to 128" if value < 128 else "less than or equal to 32768"
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{value}' at 'memorySize' failed to satisfy constraint: "
            f"Member must have value {bound}", 400)
    if value > _MAX_MEMORY_SIZE:
        return error_response_json(
            "ValidationException",
            f"'MemorySize' value failed to satisfy constraint: Member must have value less than or equal to "
            f"{_MAX_MEMORY_SIZE}", 400)
    return None


def _create_function(data: dict):
    name = data.get("FunctionName")
    if not name:
        return error_response_json(
            "InvalidParameterValueException",
            "FunctionName is required",
            400,
        )
    err = _memory_size_error(data)
    if err:
        return err
    if name in _functions:
        return error_response_json(
            "ResourceConflictException",
            f"Function already exist: {name}",
            409,
        )

    code_zip = None
    image_uri = None
    code_data = data.get("Code", {})
    if "ImageUri" in code_data:
        image_uri = code_data["ImageUri"]
    elif "ZipFile" in code_data:
        code_zip = base64.b64decode(code_data["ZipFile"])
    elif "S3Bucket" in code_data and "S3Key" in code_data:
        err = _s3_code_region_error(code_data["S3Bucket"])
        if err is not None:
            return err
        code_zip = _fetch_code_from_s3(
            code_data["S3Bucket"],
            code_data["S3Key"],
            version_id=code_data.get("S3ObjectVersion"),
        )

    if image_uri:
        data.setdefault("PackageType", "Image")

    is_image = data.get("PackageType", "Zip") == "Image"
    if not is_image and not data.get("Runtime"):
        return error_response_json(
            "InvalidParameterValueException",
            "Runtime is required for .zip deployment packages.",
            400,
        )

    err = _validate_dead_letter_config(data.get("DeadLetterConfig"))
    if err:
        return err
    layers_cfg, err = _normalize_layer_attachments(data.get("Layers"))
    if err:
        return err
    err = _reject_unreadable_zip(code_zip) or _validate_total_unzipped_size(code_zip, layers_cfg)
    if err:
        return err
    if data.get("Layers") is not None:
        data = dict(data)
        data["Layers"] = layers_cfg

    err = _validate_snapstart(
        data.get("SnapStart"),
        runtime=data.get("Runtime", ""),
        package_type=data.get("PackageType", "Zip"),
        ephemeral_size=(data.get("EphemeralStorage") or {}).get("Size", 512),
    )
    if err:
        return err

    # Validate the execution role before building anything: _build_config
    # returns a config dict, so the error has to be raised by the caller, and
    # nothing may be persisted for a function that is going to be refused.
    from ministack.core.iam_evaluator import validate_role_arn
    role_err = validate_role_arn(
        data.get("Role", f"arn:aws:iam::{get_account_id()}:role/lambda-role"))
    if role_err:
        return error_response_json("InvalidParameterValueException", role_err, 400)

    config = _build_config(name, data, code_zip)
    if image_uri:
        config["ImageUri"] = image_uri
        config["PackageType"] = "Image"
        if "ImageConfig" in data:
            config["ImageConfigResponse"] = {"ImageConfig": data["ImageConfig"]}

    # Self-managed code storage (July 2026): S3ObjectStorageMode=REFERENCE keeps
    # the code in the caller's bucket; GetFunction echoes the resolved S3 object
    # and any SourceKMSKeyArn. Stored on the record (not the echoed config) so it
    # does not leak into GetFunctionConfiguration.
    _s3_object_ref = None
    if code_data.get("S3Bucket") and code_data.get("S3Key"):
        _s3_object_ref = {"S3Bucket": code_data["S3Bucket"], "S3Key": code_data["S3Key"]}
        if code_data.get("S3ObjectVersion"):
            _s3_object_ref["S3ObjectVersion"] = code_data["S3ObjectVersion"]

    _functions[name] = {
        "config": config,
        "code_zip": code_zip,
        "s3_object_storage_mode": code_data.get("S3ObjectStorageMode"),
        "source_kms_key_arn": code_data.get("SourceKMSKeyArn"),
        "s3_object_ref": _s3_object_ref,
        # Whether the caller explicitly chose an architecture, as distinct from
        # the stored x86_64 default. The wire shape is identical either way;
        # only the Docker executor reads this, to pin the container platform
        # for functions that actually declared one.
        "architectures_declared": "Architectures" in data,
        "versions": {},
        "next_version": 1,
        "tags": data.get("Tags", {}),
        "policy": {"Version": "2012-10-17", "Id": "default", "Statement": []},
        "event_invoke_config": None,
        "event_invoke_configs": {},
        "aliases": {},
        "concurrency": None,
        "provisioned_concurrency": {},
    }

    # Publishing leaves $LATEST unpublished; the response carries the published number.
    response = config
    if data.get("Publish"):
        ver_num = _functions[name]["next_version"]
        _functions[name]["next_version"] = ver_num + 1
        ver_config = copy.deepcopy(config)
        ver_config["Version"] = str(ver_num)
        ver_record = {
            "config": ver_config,
            "code_zip": code_zip,
        }
        _functions[name]["versions"][str(ver_num)] = ver_record
        if _stamp_snapstart_published_version(ver_config):
            _snapstart_provision_version_async(name, ver_record)
        response = {**config, "Version": str(ver_num)}

    _schedule_state_transition(name, _LAMBDA_STATE_TRANSITION_DELAY)
    runtime_or_image = config.get("Runtime") or ("image=" + image_uri if image_uri else "?")
    logger.info("Lambda function created: %s (%s)", name, runtime_or_image)
    return json_response(_fn_config_out(response), 201)


def _get_function(name: str, qualifier: str | None = None):
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    func = _functions[name]
    _, effective_config = _get_func_record_for_qualifier(name, qualifier)
    if effective_config is None:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )

    if effective_config.get("PackageType") == "Image" and effective_config.get("ImageUri"):
        # AWS resolves ImageUri to a digest for ResolvedImageUri; we echo the
        # configured URI since we don't track image digests.
        code_info = {
            "RepositoryType": "ECR",
            "ImageUri": effective_config["ImageUri"],
            "ResolvedImageUri": effective_config["ImageUri"],
        }
    else:
        # AWS returns a pre-signed S3 URL (expiry ~10 min). We return a URL to
        # a ministack-internal endpoint dressed up with the AWS query params
        # so SDKs + pip-style fetch-and-extract tooling work unchanged.
        code_info = {
            "RepositoryType": "S3",
            "Location": _presigned_code_url(name),
        }
        # Self-managed code storage: echo the resolved S3 object (REFERENCE mode)
        # and any customer key, matching real Lambda's GetFunction code location.
        if func.get("source_kms_key_arn"):
            code_info["SourceKMSKeyArn"] = func["source_kms_key_arn"]
        if func.get("s3_object_storage_mode") == "REFERENCE" and func.get("s3_object_ref"):
            code_info["ResolvedS3Object"] = func["s3_object_ref"]
    result: dict = {
        "Configuration": _fn_config_out(effective_config),
        "Code": code_info,
        "Tags": func.get("tags", {}),
    }
    if func.get("concurrency") is not None:
        result["Concurrency"] = {
            "ReservedConcurrentExecutions": func["concurrency"],
        }
    return json_response(result)


def _get_function_config(name: str, qualifier: str | None = None):
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    _, effective_config = _get_func_record_for_qualifier(name, qualifier)
    if effective_config is None:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    return json_response(_fn_config_out(effective_config))


def _list_function_event_invoke_configs(func_name: str, query_params: dict):
    """AWS `ListFunctionEventInvokeConfigs` — return every qualifier config."""
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}", 404,
        )
    func = _functions[func_name]
    configs = dict(func.get("event_invoke_configs") or {})
    # Backward compatibility for persisted state created before configs were
    # qualifier-aware.
    legacy = func.get("event_invoke_config")
    if legacy and "" not in configs:
        configs[""] = legacy
    items, next_marker = _offset_marker_page(list(configs.values()), query_params)
    result = {"FunctionEventInvokeConfigs": items}
    if next_marker:
        result["NextMarker"] = next_marker
    return json_response(result)


def _offset_marker_page(items: list, query_params: dict, cap: int | None = None):
    """MaxItems / Marker over a list. Returns ``(page, next_marker)``."""
    try:
        start = max(int(base64.urlsafe_b64decode(_qp_first(query_params, "Marker").encode()).decode()), 0)
    except (ValueError, UnicodeDecodeError, AttributeError):
        start = 0
    try:
        limit = max(int(_qp_first(query_params, "MaxItems")), 1)
    except (TypeError, ValueError):
        limit = cap or len(items)
    if cap:
        limit = min(limit, cap)
    end = start + limit
    next_marker = base64.urlsafe_b64encode(str(end).encode()).decode() if end < len(items) else None
    return items[start:end], next_marker


def _presigned_code_url(func_name: str) -> str:
    """AWS returns a pre-signed S3 URL for `Code.Location`. We can't sign a
    real S3 object (the zip lives in memory), but we can serve it from a
    ministack endpoint and dress the URL up with the query params SDKs and
    scripts expect, so `pip-style` pull-and-extract code works unchanged.
    """
    host = _MINISTACK_HOST
    port = os.environ.get("GATEWAY_PORT", os.environ.get("EDGE_PORT", "4566"))
    qs = (
        f"?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        f"&X-Amz-Expires=600"
        f"&X-Amz-Date={datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
        f"&X-Amz-SignedHeaders=host"
        f"&X-Amz-Signature=ministack-local-presigned"
    )
    return (
        f"http://{host}:{port}/_ministack/lambda-code/"
        f"{get_account_id()}/{get_region()}/{func_name}{qs}"
    )


def serve_function_code(func_name: str, account_id: str | None = None, region: str | None = None):
    """Serve the stored zip bytes for a Lambda function. Called by app.py
    when a client follows the pre-signed `Code.Location` URL."""
    if account_id and region:
        func = _functions.get_scoped(account_id, region, func_name)
    else:
        func = _functions.get(func_name)
    if not func:
        return 404, {"Content-Type": "text/plain"}, b"Function not found"
    zip_bytes = func.get("code_zip") or b""
    return 200, {"Content-Type": "application/zip"}, zip_bytes


def _get_account_settings():
    """AWS `GetAccountSettings` — Terraform and some CI tools call this to
    discover the account-level concurrency limits and code size quotas.
    AWS returns:
      { "AccountLimit": {...}, "AccountUsage": {...} }
    """
    # Count across the current request's account scope only.
    total_fns = len(list(_functions.keys()))
    total_code_size = 0
    for _name in _functions.keys():
        fn = _functions[_name]
        cz = fn.get("code_zip")
        if cz:
            total_code_size += len(cz)
    reserved_sum = 0
    for _name in _functions.keys():
        c = _functions[_name].get("concurrency")
        if c:
            reserved_sum += int(c)
    account_cap = _ACCOUNT_CONCURRENCY_CAP or 1000
    return json_response({
        "AccountLimit": {
            "TotalCodeSize": 80530636800,          # AWS default: 75 GiB
            "CodeSizeUnzipped": 262144000,         # 250 MiB
            "CodeSizeZipped": 52428800,            # 50 MiB
            "ConcurrentExecutions": account_cap,
            "UnreservedConcurrentExecutions": max(account_cap - reserved_sum, 0),
        },
        "AccountUsage": {
            "TotalCodeSize": total_code_size,
            "FunctionCount": total_fns,
        },
    })


def _es_encode_message(headers: dict[str, str], payload: bytes) -> bytes:
    """Encode a single AWS vnd.amazon.eventstream message.

    Format (all big-endian):
      prelude  (12 bytes): total_length | headers_length | prelude_crc32
      headers  (variable): repeated (name_len:1 | name | type:1 | value...)
      payload  (variable)
      trailer  (4 bytes):  full-message CRC32

    Header value type 7 = string:  value_len:2 | value_bytes
    Lambda response streams use this with `:message-type=event` plus
    `:event-type=PayloadChunk` or `InvokeComplete`.
    """
    import zlib
    # Encode headers
    hdr_bytes = bytearray()
    for name, value in headers.items():
        name_b = name.encode("utf-8")
        val_b = value.encode("utf-8")
        hdr_bytes.append(len(name_b))
        hdr_bytes.extend(name_b)
        hdr_bytes.append(7)  # type 7 = string
        hdr_bytes.extend(len(val_b).to_bytes(2, "big"))
        hdr_bytes.extend(val_b)

    headers_length = len(hdr_bytes)
    total_length = 12 + headers_length + len(payload) + 4  # prelude + headers + payload + crc

    # Prelude (first 8 bytes) + its CRC
    prelude = total_length.to_bytes(4, "big") + headers_length.to_bytes(4, "big")
    prelude_crc = zlib.crc32(prelude).to_bytes(4, "big")

    # Assemble message without the trailing CRC
    msg_head = prelude + prelude_crc + bytes(hdr_bytes) + payload
    # Full-message CRC covers everything from the start up to (but not including) this CRC
    message_crc = zlib.crc32(msg_head).to_bytes(4, "big")
    return msg_head + message_crc


def _build_response_stream(payload: bytes, is_error: bool, function_error: str | None) -> bytes:
    """Build the full vnd.amazon.eventstream body for InvokeWithResponseStream.

    Real AWS emits one or more PayloadChunk events followed by an InvokeComplete
    (success) or InvokeError (handler failure) event. We always emit:
      PayloadChunk(payload) + InvokeComplete({})
    (or InvokeError if the handler raised), because our execution model is
    atomic — we don't see chunks mid-flight.
    """
    stream = b""
    if payload:
        stream += _es_encode_message({
            ":message-type": "event",
            ":event-type": "PayloadChunk",
            ":content-type": "application/octet-stream",
        }, payload)
    if is_error:
        err_payload = json.dumps({
            "errorCode": 500,
            "errorDetails": function_error or "Unhandled",
        }).encode()
        stream += _es_encode_message({
            ":message-type": "event",
            ":event-type": "InvokeComplete",
            ":content-type": "application/json",
        }, err_payload)
    else:
        # InvokeComplete payload is an empty JSON object per AWS wire traces.
        stream += _es_encode_message({
            ":message-type": "event",
            ":event-type": "InvokeComplete",
            ":content-type": "application/json",
        }, b"{}")
    return stream


async def _invoke_with_response_stream(name: str, event: dict, headers: dict,
                                        path_qualifier: str | None = None,
                                        query_params: dict | None = None):
    """AWS `InvokeWithResponseStream` — streaming invocation.

    Real AWS frames the response using vnd.amazon.eventstream: a sequence of
    binary messages (`PayloadChunk`, then `InvokeComplete`), each with a
    prelude CRC and a message CRC. SDK clients (boto3's EventStream parser,
    AWS SDK for Java v2, etc.) validate both CRCs and will raise on a single
    flipped bit. We emit a single PayloadChunk containing the handler's
    response payload followed by an InvokeComplete — wire-valid framing,
    functionally equivalent to atomic-response handlers.

    Handlers that genuinely stream chunks mid-execution would need a
    streaming RIE, which AWS's public Runtime Interface Emulator does not
    provide — so we cannot do any better without a custom RIE fork.
    """
    status, resp_headers, resp_body = await _invoke(name, event, headers, path_qualifier, query_params)
    # An HTTP-level failure (ResourceNotFoundException 404, throttles, ...)
    # never streams on AWS: the error is a plain JSON response, and wrapping
    # it in an eventstream envelope crashes SDK parsers. Only a 200 —
    # including a handler error, which rides InvokeComplete — is framed.
    if status != 200:
        return status, resp_headers, resp_body
    # Detect handler-level errors from the standard invoke path so we can flip
    # to the InvokeError event type in the stream.
    is_error = bool(resp_headers and resp_headers.get("X-Amz-Function-Error"))
    function_error = (resp_headers or {}).get("X-Amz-Function-Error")
    stream_bytes = _build_response_stream(resp_body or b"", is_error, function_error)
    out_headers = {
        "Content-Type": "application/vnd.amazon.eventstream",
        "X-Amzn-Lambda-Response-Streamed": "true",
    }
    if is_error and function_error:
        out_headers["X-Amz-Function-Error"] = function_error
    return status, out_headers, stream_bytes


def _list_functions(query_params: dict):
    all_names = sorted(_functions.keys())
    marker = _qp_first(query_params, "Marker")
    max_items = int(_qp_first(query_params, "MaxItems", "50"))

    start = 0
    if marker:
        for i, n in enumerate(all_names):
            if n == marker:
                start = i + 1
                break

    page = all_names[start : start + max_items]
    configs = [_fn_config_out(_functions[n]["config"]) for n in page]
    result: dict = {"Functions": configs}
    if start + max_items < len(all_names):
        result["NextMarker"] = page[-1] if page else ""

    return json_response(result)


def _delete_function(name: str, query_params: dict, path_qualifier: str | None = None):
    qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    if qualifier and qualifier != "$LATEST":
        if qualifier not in _functions[name].get("versions", {}):
            return _function_qualifier_not_found(name, qualifier)
        alias_names = [
            alias_name
            for alias_name, alias in _functions[name].get("aliases", {}).items()
            if (
                alias.get("FunctionVersion") == qualifier
                or qualifier in (alias.get("RoutingConfig", {}).get("AdditionalVersionWeights") or {})
            )
        ]
        if alias_names:
            return error_response_json(
                "ResourceConflictException",
                f"Function version {qualifier} cannot be deleted because it is referenced by an alias.",
                409,
            )
        _functions[name]["versions"].pop(qualifier, None)
        # The version's warm worker (SnapStart pre-initialized it at publish,
        # or a past invoke spawned it) has nothing left to serve.
        invalidate_worker(name, qualifier=qualifier,
                          account=get_account_id(), region=get_region())
    else:
        del _functions[name]
        invalidate_worker(name, account=get_account_id(), region=get_region())
        # Docker pool too — otherwise the function's pooled containers leak
        # until _WARM_CONTAINER_TTL eviction.
        _pool_kill_function(get_account_id(), name)
    # The deleted record may have been the last reference to its extracted
    # code tree in the docker executor cache.
    _sweep_extract_cache()
    return 204, {}, b""


# One lock per function (code and configuration share a revision) or alias.
_revision_locks = weakref.WeakValueDictionary()
_revision_locks_guard = threading.Lock()


def _serialized_revision_update(*, alias=False):
    def decorate(operation):
        @wraps(operation)
        def guarded(*args, **kwargs):
            name = args[0] if args else kwargs["func_name" if alias else "name"]
            alias_name = (args[1] if len(args) > 1 else kwargs["alias_name"]) if alias else None
            key = (get_account_id(), get_region(), name, alias_name)
            with _revision_locks_guard:
                lock = _revision_locks.get(key)
                if lock is None:
                    lock = threading.RLock()
                    _revision_locks[key] = lock
            with lock:
                return operation(*args, **kwargs)
        return guarded
    return decorate


def _check_revision(current: dict, data: dict):
    if "RevisionId" in data and data["RevisionId"] != current.get("RevisionId"):
        logger.debug("Rejected Lambda update with a stale RevisionId")
        return error_response_json(
            "PreconditionFailedException",
            "The RevisionId provided does not match the latest RevisionId for the Lambda function or alias. "
            "Call the GetFunction or the GetAlias API to retrieve the latest RevisionId for your resource.",
            412,
        )
    return None


@_serialized_revision_update()
def _update_code(name: str, data: dict):
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    func = _functions[name]
    err = _check_revision(func["config"], data)
    if err is not None:
        return err
    code_zip = None
    # UpdateFunctionCode is where AWS lets the architecture change (the
    # UpdateFunctionConfiguration model has no Architectures member).
    if "Architectures" in data:
        func["config"]["Architectures"] = data["Architectures"]
        func["architectures_declared"] = True
    if "ImageUri" in data:
        func["config"]["ImageUri"] = data["ImageUri"]
        func["config"]["PackageType"] = "Image"
    elif "ZipFile" in data:
        code_zip = base64.b64decode(data["ZipFile"])
    elif "S3Bucket" in data and "S3Key" in data:
        err = _s3_code_region_error(data["S3Bucket"])
        if err is not None:
            return err
        code_zip = _fetch_code_from_s3(
            data["S3Bucket"],
            data["S3Key"],
            version_id=data.get("S3ObjectVersion"),
        )
        if code_zip is None:
            return error_response_json(
                "InvalidParameterValueException",
                f"Failed to fetch code from s3://{data['S3Bucket']}/{data['S3Key']}",
                400,
            )
    err = _reject_unreadable_zip(code_zip) or _validate_total_unzipped_size(code_zip, func["config"].get("Layers"))
    if err is not None:
        return err
    if code_zip:
        func["code_zip"] = code_zip
        func["config"]["CodeSize"] = len(code_zip)
        func["config"]["CodeSha256"] = base64.b64encode(
            hashlib.sha256(code_zip).digest(),
        ).decode()
    # Self-managed code storage (July 2026): track the resolved S3 object / mode.
    if "S3ObjectStorageMode" in data:
        func["s3_object_storage_mode"] = data.get("S3ObjectStorageMode")
    if "SourceKMSKeyArn" in data:
        func["source_kms_key_arn"] = data.get("SourceKMSKeyArn")
    if data.get("S3Bucket") and data.get("S3Key"):
        _ref = {"S3Bucket": data["S3Bucket"], "S3Key": data["S3Key"]}
        if data.get("S3ObjectVersion"):
            _ref["S3ObjectVersion"] = data["S3ObjectVersion"]
        func["s3_object_ref"] = _ref
    func["config"]["LastModified"] = _now_iso()
    # AWS-match: UpdateFunctionCode marks status InProgress while the runtime
    # re-initialises, then flips to Successful. Terraform's FunctionUpdated
    # waiter polls for LastUpdateStatus=Successful.
    func["config"]["LastUpdateStatus"] = "InProgress"
    func["config"]["LastUpdateStatusReason"] = ""
    func["config"]["LastUpdateStatusReasonCode"] = ""
    func["config"]["State"] = "Pending"
    func["config"]["StateReason"] = "The function is being updated."
    func["config"]["StateReasonCode"] = "Updating"
    func["config"]["RevisionId"] = new_uuid()

    # Invalidate only the old $LATEST worker — published version workers stay alive
    invalidate_worker(name, qualifier="$LATEST", account=get_account_id(), region=get_region())
    # The replaced zip's extracted tree may now be unreferenced.
    _sweep_extract_cache()
    # Docker pool: the new CodeSha256 changes the pool key so new invokes
    # spawn fresh containers anyway, but the old containers under the old key
    # would linger until _WARM_CONTAINER_TTL. Reap them now.
    _pool_kill_function(get_account_id(), name)
    _schedule_state_transition(name, _LAMBDA_STATE_TRANSITION_DELAY)

    if data.get("Publish"):
        ver_num = func["next_version"]
        func["next_version"] = ver_num + 1
        ver_config = copy.deepcopy(func["config"])
        ver_config["Version"] = str(ver_num)
        ver_record = {
            "config": ver_config,
            "code_zip": func.get("code_zip"),
        }
        func["versions"][str(ver_num)] = ver_record
        if _stamp_snapstart_published_version(ver_config):
            _snapstart_provision_version_async(name, ver_record)
        return json_response(_fn_config_out({**func["config"], "Version": str(ver_num)}))

    return json_response(_fn_config_out(func["config"]))


@_serialized_revision_update()
def _update_config(name: str, data: dict):
    err = _memory_size_error(data)
    if err:
        return err
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    err = _check_revision(_functions[name]["config"], data)
    if err is not None:
        return err
    err = _validate_dead_letter_config(data.get("DeadLetterConfig"))
    if err:
        return err
    if "Layers" in data:
        layers_cfg, err = _normalize_layer_attachments(data.get("Layers"))
        if err:
            return err
        err = _validate_total_unzipped_size(_functions[name].get("code_zip"), layers_cfg)
        if err:
            return err
        data = dict(data)
        data["Layers"] = layers_cfg
    config = _functions[name]["config"]
    if "SnapStart" in data or "Runtime" in data or "EphemeralStorage" in data:
        # Validate the *effective* combination, so enabling SnapStart, moving
        # to an unsupported runtime, or raising ephemeral storage past 512 MB
        # while SnapStart is on are all refused before any field mutates.
        effective_snap = data.get("SnapStart", config.get("SnapStart"))
        err = _validate_snapstart(
            effective_snap,
            runtime=data.get("Runtime") or config.get("Runtime", ""),
            package_type=config.get("PackageType", "Zip"),
            ephemeral_size=(data.get("EphemeralStorage")
                            or config.get("EphemeralStorage")
                            or {}).get("Size", 512),
        )
        if err:
            return err
    for key in (
        "Runtime",
        "Handler",
        "Description",
        "Timeout",
        "MemorySize",
        "Role",
        "Environment",
        "Layers",
        "TracingConfig",
        "DeadLetterConfig",
        "KMSKeyArn",
        "EphemeralStorage",
        "LoggingConfig",
        "VpcConfig",
        "Architectures",
        "FileSystemConfigs",
        "DurableConfig",
        "TenancyConfig",
        "CapacityProviderConfig",
        "SnapStart",
    ):
        if key in data:
            if key == "Layers":
                layers_cfg = []
                for layer in data["Layers"]:
                    if isinstance(layer, str):
                        layers_cfg.append({"Arn": layer, "CodeSize": _layer_codesize_for_arn(layer)})
                    elif isinstance(layer, dict):
                        layer = dict(layer)
                        if "CodeSize" not in layer and "Arn" in layer:
                            layer["CodeSize"] = _layer_codesize_for_arn(layer["Arn"])
                        layers_cfg.append(layer)
                config["Layers"] = layers_cfg
            elif key == "SnapStart":
                # Request carries only ApplyOn; the stored/echoed shape adds
                # OptimizationStatus, which is always Off on $LATEST.
                config["SnapStart"] = _snapstart_response(data["SnapStart"])
            elif key == "VpcConfig":
                config[key] = _vpc_config_with_id(data[key])
            elif key == "LoggingConfig":
                config[key] = _logging_config(name, data[key])
            else:
                config[key] = data[key]
    if "Architectures" in data:
        _functions[name]["architectures_declared"] = True
    if "ImageConfig" in data:
        config["ImageConfigResponse"] = {"ImageConfig": data["ImageConfig"]}
    config["LastModified"] = _now_iso()
    config["LastUpdateStatus"] = "InProgress"
    config["LastUpdateStatusReason"] = ""
    config["LastUpdateStatusReasonCode"] = ""
    config["State"] = "Pending"
    config["StateReason"] = "The function is being updated."
    config["StateReasonCode"] = "Updating"
    config["RevisionId"] = new_uuid()
    # AWS-match: UpdateFunctionConfiguration recycles the init container when
    # spawn-time inputs change (Runtime/Handler/Timeout/Layers/Env/MemorySize/Arch/
    # VpcConfig/FileSystemConfigs). The ministack warm-pool key is just
    # account:func:qualifier, so a stale worker would keep serving with the
    # pre-update layers/env. Invalidate to force a fresh worker on next invoke,
    # mirroring what _update_code already does. Otherwise PublishLayerVersion +
    # UpdateFunctionConfiguration(Layers=[...]) leaves the previously-warm
    # worker without the new layer extracted on disk (issue #816).
    _WORKER_AFFECTING = {
        "Runtime", "Handler", "Timeout", "Layers", "Environment", "MemorySize",
        "Architectures", "VpcConfig", "FileSystemConfigs",
    }
    if any(k in data for k in _WORKER_AFFECTING):
        invalidate_worker(name, qualifier="$LATEST")
        # Also invalidate the docker warm-container pool: its key is
        # account:func:zip:CodeSha256, so config-only changes (Layers,
        # Environment, MemorySize, etc.) wouldn't otherwise displace a stale
        # pooled container. Without this, LAMBDA_EXECUTOR=docker users hit the
        # same "old container, no new layer mounted" failure mode that the
        # in-process warm worker recycle solved for Python/Node.
        _pool_kill_function(get_account_id(), name)
    _schedule_state_transition(name, _LAMBDA_STATE_TRANSITION_DELAY)
    if "Layers" in data:
        _sweep_extract_cache()
    return json_response(_fn_config_out(config))


# ---------------------------------------------------------------------------
# Invoke
# ---------------------------------------------------------------------------


async def _invoke(name: str, event: dict, headers: dict, path_qualifier: str | None = None,
                  query_params: dict | None = None):
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )

    func = _functions[name]
    invocation_type = headers.get("x-amz-invocation-type") or headers.get("X-Amz-Invocation-Type") or "RequestResponse"
    qualifier = path_qualifier or _qp_first(query_params or {}, "Qualifier") or _qp_first(headers, "x-amz-qualifier") or None
    executed_version = "$LATEST"

    exec_record = func
    if qualifier and qualifier != "$LATEST":
        if qualifier in func.get("aliases", {}):
            target_ver = func["aliases"][qualifier].get("FunctionVersion", "$LATEST")
            executed_version = target_ver
            if target_ver != "$LATEST" and target_ver in func["versions"]:
                exec_record = func["versions"][target_ver]
        elif qualifier in func["versions"]:
            exec_record = func["versions"][qualifier]
            executed_version = qualifier
        else:
            return error_response_json(
                "ResourceNotFoundException",
                f"Function not found: {_func_arn(name)}:{qualifier}",
                404,
            )

    exec_config = exec_record.get("config") or {}
    if (
        executed_version != "$LATEST"
        and (exec_config.get("SnapStart") or {}).get("OptimizationStatus") == "On"
        and exec_config.get("State") == "Pending"
    ):
        # AWS: invoking a SnapStart version while its snapshot is being
        # created answers ResourceConflictException until it goes Active.
        return error_response_json(
            "ResourceConflictException",
            "The operation cannot be performed at this time. "
            "The function is currently in the following state: Pending",
            409,
        )

    # Keep caller identity separate from the resolved version's stored config.
    exec_record = dict(exec_record)
    exec_record["config"] = dict(exec_record.get("config") or exec_record)
    exec_record["config"]["FunctionArn"] = _func_arn(name) + (f":{qualifier}" if qualifier else "")

    if invocation_type == "DryRun":
        return 204, {"X-Amz-Executed-Version": executed_version}, b""

    durable_config = exec_config.get("DurableConfig") or {}
    execution_timeout = durable_config.get("ExecutionTimeout")
    # Configurations using MiniStack's legacy Enabled field may still be stored.
    message = None
    if execution_timeout and "Enabled" not in durable_config:
        if not qualifier:
            message = "You cannot invoke a durable function using an unqualified ARN."
        elif invocation_type == "RequestResponse" and execution_timeout > 1800:
            message = "You cannot synchronously invoke a durable function with an executionTimeout greater than 30 minutes."
    if message:
        return 400, {
            "Content-Type": "application/json",
            "x-amzn-errortype": "InvalidParameterValueException",
        }, json.dumps({"Type": "User", "message": message}, separators=(",", ":")).encode()

    # Recursive-loop guard — one counter check before anything executes, and
    # the only place the depth is established for everything downstream.
    depth = _inbound_invoke_depth(headers) + 1
    dropped = _recursive_loop_drop(name, func, depth)
    if dropped is not None:
        return dropped
    _invoke_depth.set(depth)

    # If the function has DurableConfig.Enabled, spin up a durable execution
    # record so the SDK calls (Checkpoint / GetState) inside the function
    # have a target. The ARN is surfaced back via the X-Amz-Durable-Execution-
    # Arn response header so callers can wire it to follow-up management ops.
    durable_arn = None
    if _is_durable(exec_config):
        from ministack.services import lambda_durable
        try:
            event_payload = json.dumps(event) if not isinstance(event, str) else event
        except (TypeError, ValueError):
            event_payload = ""
        rec = lambda_durable.create_execution_for_invoke(
            function_arn=_func_arn(name),
            version=executed_version,
            input_payload=event_payload,
            execution_timeout=execution_timeout,
        )
        durable_arn = rec["DurableExecutionArn"]
        _durable_ctx.set({
            "arn": durable_arn,
            "token": rec["CheckpointToken"],
            "name": rec["DurableExecutionName"],
        })
        # AWS sends a durable Lambda an event containing ONLY the durable
        # context fields the SDK reads via `from_json_dict`: DurableExecutionArn,
        # CheckpointToken, InitialExecutionState. The user's actual payload
        # lives inside the InitialExecutionState as a synthetic EXECUTION-type
        # operation (see lambda_durable.create_execution_for_invoke); the SDK
        # reads it via execution_state.get_input_payload().
        # We pass back the operations list (with the seeded EXECUTION op) so
        # the SDK has the input on every invocation, including replays.
        # Operations are serialized via lambda_durable._serialize_operations.
        from ministack.services import lambda_durable as _ld
        event = {
            "DurableExecutionArn": durable_arn,
            "CheckpointToken": rec["CheckpointToken"],
            "InitialExecutionState": {
                "Operations": _ld._serialize_operations(rec["Operations"], for_event=True),
                "NextMarker": "",
            },
        }

    invocation_id = get_request_id() or new_uuid()
    if invocation_type == "Event" and durable_arn:
        # Durable async invoke: Lambda retries failed invocations with replay
        # instead of the async MaximumRetryAttempts loop, which "does not apply
        # to durable executions" (durable-execution-sdk-retries.html).
        def _run_durable_async():
            try:
                started = time.time()
                result = _execute_function(exec_record, event, invocation_id)
                lambda_durable.record_invocation_completed(
                    durable_arn, start_ts=started, request_id=invocation_id,
                    error=(result.get("body") if result.get("error") else None))
                _settle_durable_invocation(durable_arn, result)
            except Exception:
                logger.exception("Durable async invocation of %s failed", name)

        ctx_snapshot = contextvars.copy_context()
        threading.Thread(target=ctx_snapshot.run, args=(_run_durable_async,),
                         daemon=True).start()
        _durable_ctx.set(None)
        _emit_lambda_metrics(name, duration_ms=0.0, error=False, throttle=False)
        return 202, {"X-Amz-Executed-Version": executed_version,
                     "X-Amz-Durable-Execution-Arn": durable_arn}, b""

    if invocation_type == "Event":
        # AWS async invocation: retry + DLQ routing handled by the shared
        # helper so event-source fan-out (S3, EventBridge, SNS → Lambda, etc.)
        # gets identical semantics.
        invoke_async_with_retry(exec_record, event, request_id=invocation_id)
        _emit_lambda_metrics(name, duration_ms=0.0, error=False, throttle=False)
        return 202, {"X-Amz-Executed-Version": executed_version}, b""

    # RequestResponse — execute in worker thread so nested SDK calls
    # from the Lambda process can still reach this ASGI server.
    _t_start = time.time()
    result = await run_reentrant(_execute_function_with_config_scope, exec_record, event, invocation_id,
                                 thread_name="ministack-lambda-invoke")
    _duration_ms = (time.time() - _t_start) * 1000.0
    _emit_lambda_metrics(
        name,
        duration_ms=_duration_ms,
        error=bool(result.get("error")) and not result.get("service_error"),
        throttle=bool(result.get("throttle")),
    )

    resp_headers: dict = {
        "Content-Type": "application/json",
        "X-Amz-Executed-Version": executed_version,
    }
    if durable_arn:
        resp_headers["X-Amz-Durable-Execution-Arn"] = durable_arn
        # Real AWS hands the initial CheckpointToken to the runtime via Lambda
        # context; ministack surfaces it on the response header so test clients
        # and SDK-less callers can drive the management ops directly.
        _de_rec = lambda_durable._executions.get(durable_arn)
        if _de_rec:
            resp_headers["X-Amz-Durable-Checkpoint-Token"] = _de_rec["CheckpointToken"]
        # Every handler invocation of a durable execution ends with an
        # InvocationCompleted history event (initial and each replay), before
        # any terminal ExecutionSucceeded/Failed the payload may cause.
        lambda_durable.record_invocation_completed(
            durable_arn,
            start_ts=(_de_rec or {}).get("StartTimestamp") or time.time(),
            request_id=invocation_id,
            error=(result.get("body") if result.get("error") else None),
        )
        _settle_durable_invocation(durable_arn, result)

    log_output = result.get("log", "")
    if log_output:
        logger.info("Lambda %s output:\n%s", name, log_output)
    tail = result.get("tail_log") or log_output
    log_type = headers.get("x-amz-log-type") or headers.get("X-Amz-Log-Type") or "None"
    if tail and log_type.lower() == "tail":
        resp_headers["X-Amz-Log-Result"] = base64.b64encode(tail.encode("utf-8")[-4096:]).decode()

    # Throttling takes a separate status path: HTTP 429 with the error body
    # shaped as a service-level exception, NOT the 200+X-Amz-Function-Error
    # used for in-function failures. AWS also sets a Retry-After HTTP header.
    if result.get("throttle"):
        body = result.get("body") or {}
        throttle_headers = {"Content-Type": "application/json"}
        retry_after = body.get("retryAfterSeconds") if isinstance(body, dict) else None
        if retry_after:
            throttle_headers["Retry-After"] = str(retry_after)
        return 429, throttle_headers, json.dumps(body).encode()

    if result.get("service_error"):
        return error_response_json("ServiceException", (result.get("body") or {}).get("message", ""), 500,
                                   content_type="application/json")

    if result.get("error"):
        # AWS distinguishes Handled (user returned error-shaped payload) from
        # Unhandled (raised uncaught exception). Default to Unhandled when the
        # executor didn't classify.
        resp_headers["X-Amz-Function-Error"] = result.get("function_error") or "Unhandled"

    payload = result.get("body")
    if payload is None:
        return 200, resp_headers, b"null"
    if isinstance(payload, bytes):
        return 200, resp_headers, payload
    if isinstance(payload, str) and (result.get("raw_payload") or result.get("error")):
        return 200, resp_headers, payload.encode("utf-8")
    # A returned string is serialized like any other value: "hello" -> "\"hello\"".
    return 200, resp_headers, json.dumps(payload, ensure_ascii=False).encode("utf-8")


# ---------------------------------------------------------------------------
# Runtime → Docker image mapping
# ---------------------------------------------------------------------------

_RUNTIME_IMAGE_MAP: dict[str, str] = {
    "python3.8": "public.ecr.aws/lambda/python:3.8",
    "python3.9": "public.ecr.aws/lambda/python:3.9",
    "python3.10": "public.ecr.aws/lambda/python:3.10",
    "python3.11": "public.ecr.aws/lambda/python:3.11",
    "python3.12": "public.ecr.aws/lambda/python:3.12",
    "python3.13": "public.ecr.aws/lambda/python:3.13",
    "python3.14": "public.ecr.aws/lambda/python:3.14",
    "nodejs14.x": "public.ecr.aws/lambda/nodejs:14",
    "nodejs16.x": "public.ecr.aws/lambda/nodejs:16",
    "nodejs18.x": "public.ecr.aws/lambda/nodejs:18",
    "nodejs20.x": "public.ecr.aws/lambda/nodejs:20",
    "nodejs22.x": "public.ecr.aws/lambda/nodejs:22",
    "nodejs24.x": "public.ecr.aws/lambda/nodejs:24",
    "nodejs26.x": "public.ecr.aws/lambda/nodejs:26",
    "java25": "public.ecr.aws/lambda/java:25",
    "java21": "public.ecr.aws/lambda/java:21",
    "java17": "public.ecr.aws/lambda/java:17",
    "java11": "public.ecr.aws/lambda/java:11",
    "java8.al2": "public.ecr.aws/lambda/java:8.al2",
    "dotnet10": "public.ecr.aws/lambda/dotnet:10",
    "dotnet8": "public.ecr.aws/lambda/dotnet:8",
    "dotnet6": "public.ecr.aws/lambda/dotnet:6",
    "ruby4.0": "public.ecr.aws/lambda/ruby:4.0",
    "ruby3.4": "public.ecr.aws/lambda/ruby:3.4",
    "ruby3.3": "public.ecr.aws/lambda/ruby:3.3",
    "ruby3.2": "public.ecr.aws/lambda/ruby:3.2",
    "provided.al2023": "public.ecr.aws/lambda/provided:al2023",
    "provided.al2": "public.ecr.aws/lambda/provided:al2",
    "provided": "public.ecr.aws/lambda/provided:latest",
}


def _docker_image_for_runtime(runtime: str) -> str | None:
    if runtime in _RUNTIME_IMAGE_MAP:
        return apply_image_prefix(_RUNTIME_IMAGE_MAP[runtime])
    if runtime.startswith("python"):
        ver = runtime.replace("python", "")
        return apply_image_prefix(f"public.ecr.aws/lambda/python:{ver}")
    if runtime.startswith("nodejs"):
        ver = runtime.replace("nodejs", "").rstrip(".x")
        return apply_image_prefix(f"public.ecr.aws/lambda/nodejs:{ver}")
    if runtime.startswith("java"):
        ver = runtime.replace("java", "")
        return apply_image_prefix(f"public.ecr.aws/lambda/java:{ver}")
    if runtime.startswith("dotnet"):
        ver = runtime.replace("dotnet", "")
        return apply_image_prefix(f"public.ecr.aws/lambda/dotnet:{ver}")
    if runtime.startswith("ruby"):
        ver = runtime.replace("ruby", "")
        return apply_image_prefix(f"public.ecr.aws/lambda/ruby:{ver}")
    if runtime.startswith("provided"):
        return apply_image_prefix("public.ecr.aws/lambda/provided:al2023")
    return None


# ---------------------------------------------------------------------------
# Function execution – Docker mode (RIE with warm container pool)
# ---------------------------------------------------------------------------
#
# AWS Lambda model: each function version has a pool of execution environments.
# Concurrent invocations take separate environments from the pool, up to
# ReservedConcurrentExecutions (or the account-level cap — we default to 10).
# Idle environments stay warm ~5-15 minutes before eviction.
# Both Zip and Image package types follow the same lifecycle; only the image
# source and CMD differ.
#
# _warm_pool structure:
#   {cache_key: [ {container, tmpdir, in_use, last_used, created}, ... ]}
#
# Cache key format keeps multi-tenancy isolation + forces cold start on
# redeploy:
#   "{account}:{fn_name}:zip:{CodeSha256}"
#   "{account}:{fn_name}:image:{ImageUri}"
# ---------------------------------------------------------------------------

_warm_pool: dict[str, list[dict]] = {}
_warm_pool_lock = threading.Lock()
_WARM_CONTAINER_TTL = 300  # seconds idle before eviction. AWS doesn't publish
                           # the exact idle TTL; 5 min matches community
                           # observations. Can be overridden via env var.
_WARM_CONTAINER_TTL = int(os.environ.get("LAMBDA_WARM_TTL_SECONDS", _WARM_CONTAINER_TTL))

# LocalStack-compat (not an AWS behavior): LAMBDA_KEEPALIVE_MS=0 forces a cold
# start after EVERY invocation by tearing the Docker RIE container down on
# release instead of returning it to the warm pool. This is a test-isolation
# lever for suites that must not let a prior invocation's warm container reuse
# in-memory state (e.g. a cached auth token). Any non-zero/unset value keeps the
# warm-pool behavior; idle eviction is still governed by LAMBDA_WARM_TTL_SECONDS.
_KEEPALIVE_KILL_ON_RELEASE = os.environ.get("LAMBDA_KEEPALIVE_MS", "").strip() == "0"

# Per-function concurrency: only applied when ReservedConcurrentExecutions is
# explicitly set on the function. Otherwise the function can consume the
# full account pool, matching AWS.
# Per-invocation memory cost of an in-flight execution, measured: a chain of
# depth 40 took the container to 871 MiB of cgroup memory, depth 20 to 464 MiB.
_INFLIGHT_MIB = 21

# Fraction of the memory budget concurrency may claim, leaving room for the
# server itself, page cache, and whatever the handlers allocate.
_INFLIGHT_BUDGET = 0.5

# AWS's own default account concurrency. Never exceed it: a MiniStack that
# throttled later than AWS would let code through that AWS rejects.
_AWS_DEFAULT_ACCOUNT_CONCURRENCY = 1000


def _memory_budget_bytes() -> int:
    """Total memory this process may plan against — cgroup limit if capped."""
    for path in ("/sys/fs/cgroup/memory.max",                    # cgroup v2
                 "/sys/fs/cgroup/memory/memory.limit_in_bytes"):  # cgroup v1
        try:
            with open(path) as fh:
                raw = fh.read().strip()
            if raw and raw != "max":
                value = int(raw)
                # An uncapped cgroup reports a sentinel near 2**63; ignore it.
                if 0 < value < (1 << 62):
                    return value
        except Exception:
            pass
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except Exception:
        return 2 * 1024 ** 3   # unknowable: assume a small box and stay safe


def _default_account_concurrency() -> int:
    """How many executions may be in flight before we throttle.

    AWS defaults this to 1000 and throttles past it with
    ``TooManyRequestsException``. MiniStack cannot run 1000 Lambda
    subprocesses, and the previous default here was **unbounded** — the
    reasoning being that a laptop can't do 1000 anyway. That is backwards: with
    no bound, one self-recursing handler takes the process down. It is reachable
    because ``MAX_INVOKE_DEPTH`` is enforced from a header that only botocore's
    ``before-call`` hook sets, so a handler whose nested Invoke goes over raw
    urllib or requests never increments the depth and never trips the limit.
    Measured: such a handler OOM-killed a 2 GiB container in 8 seconds, 93
    processes deep, where the depth check never fired once.

    Depth therefore cannot be the safety bound — any transport that bypasses
    botocore evades it. Concurrency has to be, because every executor passes
    through ``_acquire_execution_slot`` regardless of how the caller got here.

    Scales to the box so a big machine is not throttled at a small machine's
    limit, and never exceeds AWS's own 1000. ``LAMBDA_ACCOUNT_CONCURRENCY``
    still overrides, including ``0`` for genuinely unbounded.
    """
    raw = os.environ.get("LAMBDA_ACCOUNT_CONCURRENCY")
    if raw is not None and raw.strip() != "":
        try:
            return int(raw)          # explicit wins, 0 still means unbounded
        except ValueError:
            logger.warning("LAMBDA_ACCOUNT_CONCURRENCY=%r is not an integer; using the default",
                           raw)
    budget_mib = (_memory_budget_bytes() * _INFLIGHT_BUDGET) / (1024 ** 2)
    return max(16, min(_AWS_DEFAULT_ACCOUNT_CONCURRENCY, int(budget_mib // _INFLIGHT_MIB)))


_ACCOUNT_CONCURRENCY_CAP = _default_account_concurrency()  # 0 = unbounded
_reaper_started = False
_reaper_lock = threading.Lock()


def _warm_pool_key(func_name: str, config: dict) -> str:
    acct, region = _account_region_from_function_config(config)
    if config.get("PackageType") == "Image":
        return f"{acct}:{region}:{func_name}:image:{config.get('ImageUri', '')}"
    return f"{acct}:{region}:{func_name}:zip:{config.get('CodeSha256', 'nosha')}"


def _is_container_running(container) -> bool:
    try:
        container.reload()
        return container.status == "running"
    except Exception:
        return False


def _close_image_runtime(container):
    runtime_api = _image_runtime_apis.pop(getattr(container, "id", None), None)
    if runtime_api is not None:
        runtime_api.close()


def _kill_pool_entry(entry: dict) -> None:
    """Stop + remove the container, clean its tmpdir, close its Runtime API."""
    container = entry.get("container")
    _close_image_runtime(container)
    if container is not None:
        try:
            container.stop(timeout=2)
        except Exception:
            pass
        try:
            container.remove(force=True, v=True)
        except Exception as exc:
            logger.warning("Lambda container %s not removed (%s); the reaper reclaims it once it has stopped",
                           getattr(container, "id", "?"), exc)
    tmpdir = entry.get("tmpdir")
    if tmpdir and os.path.exists(tmpdir):
        import shutil
        shutil.rmtree(tmpdir, ignore_errors=True)


def _live_container_ids() -> set:
    """Pooled containers: any other stopped container labelled lambda is garbage for the reaper."""
    with _warm_pool_lock:
        return {getattr(e.get("container"), "id", None) for entries in _warm_pool.values() for e in entries} - {None}


container_reaper.register_live_ids("lambda", _live_container_ids)


def _pool_acquire(key: str, max_concurrency: int | None):
    """Try to reserve a container from the pool.

    `max_concurrency` semantics:
      - int > 0   : per-function cap (ReservedConcurrentExecutions). At cap → (None, False).
      - 0         : function disabled (ReservedConcurrentExecutions=0). Always throttle.
      - None      : no per-function cap. Always spawn a fresh container if no free one.

    Account-level cap (if `_ACCOUNT_CONCURRENCY_CAP > 0`) is enforced globally across all keys.

    Returns (entry, reason):
      - (entry,  "reused")     : free live container reused; marked in_use.
      - (None,   "spawn")      : caller should spawn a new container and _pool_register it.
      - (None,   "func_cap")   : function-level ReservedConcurrentExecutions hit → throttle.
      - (None,   "acct_cap")   : account-level cap hit → throttle.
    """
    with _warm_pool_lock:
        entries = _warm_pool.setdefault(key, [])
        # Prune dead containers inline. container.reload() is a cheap Docker API call.
        alive = [e for e in entries if _is_container_running(e["container"])]
        if len(alive) != len(entries):
            for entry in entries:
                if entry not in alive:
                    _close_image_runtime(entry["container"])
            _warm_pool[key] = alive
            entries = alive
        # Reuse a free live container
        for e in entries:
            if not e["in_use"]:
                e["in_use"] = True
                e["last_used"] = time.time()
                return e, "reused"
        # Function-level cap (0 disables the function — every invoke throttles)
        if max_concurrency is not None and len(entries) >= max_concurrency:
            return None, "func_cap"
        # Account-level cap (count in-use entries across all pools)
        if _ACCOUNT_CONCURRENCY_CAP > 0:
            total_in_use = sum(1 for lst in _warm_pool.values() for e in lst if e["in_use"])
            if total_in_use >= _ACCOUNT_CONCURRENCY_CAP:
                return None, "acct_cap"
        return None, "spawn"


def _pool_register(key: str, container, tmpdir) -> dict:
    entry = {
        "container": container,
        "tmpdir": tmpdir,
        "in_use": True,
        "last_used": time.time(),
        "created": time.time(),
    }
    with _warm_pool_lock:
        _warm_pool.setdefault(key, []).append(entry)
    return entry


def _pool_release(entry: dict) -> None:
    # LAMBDA_KEEPALIVE_MS=0: tear the container down instead of pooling it, so
    # the next invocation is a guaranteed cold start (INIT re-runs).
    if _KEEPALIVE_KILL_ON_RELEASE:
        _pool_remove(entry)
        return
    with _warm_pool_lock:
        entry["in_use"] = False
        entry["last_used"] = time.time()


def _pool_remove(entry: dict) -> None:
    """Force-remove an entry (container died or invocation exploded)."""
    with _warm_pool_lock:
        for entries in _warm_pool.values():
            if entry in entries:
                entries.remove(entry)
                break
    _kill_pool_entry(entry)


def _pool_evict_idle() -> None:
    """Reap idle+not-in-use containers past TTL."""
    cutoff = time.time() - _WARM_CONTAINER_TTL
    to_kill = []
    with _warm_pool_lock:
        for key, entries in list(_warm_pool.items()):
            keep = []
            for e in entries:
                if not e["in_use"] and e["last_used"] < cutoff:
                    to_kill.append(e)
                else:
                    keep.append(e)
            if keep:
                _warm_pool[key] = keep
            else:
                _warm_pool.pop(key, None)
    for e in to_kill:
        _kill_pool_entry(e)


def _pool_clear_all() -> None:
    """reset()/shutdown — kill every pooled container across all accounts."""
    with _warm_pool_lock:
        all_entries = [e for lst in _warm_pool.values() for e in lst]
        _warm_pool.clear()
    for e in all_entries:
        _kill_pool_entry(e)


def _pool_kill_function(account: str, func_name: str) -> None:
    """Kill every pooled docker container for a function across all qualifiers.

    The pool key is ``{account}:{region}:{func_name}:zip:{CodeSha256}`` (or
    ``:image:{ImageUri}``). UpdateFunctionConfiguration changes attributes that
    don't show up in the key (Layers / Environment / MemorySize / VpcConfig /
    Architectures / FileSystemConfigs / Runtime / Handler), so the same key
    would otherwise hand back a stale container that was spawned before the
    config change.

    The region segment sits between ``account`` and ``func_name`` (added when the
    warm-pool key became region-scoped). Match on the account and func_name
    positions rather than a leading ``{account}:{func_name}:`` prefix -- that
    prefix stopped matching any key after regionalization and left the old
    container running with stale config after every UpdateFunctionConfiguration
    (issue #1118). Issue #816 docker-executor follow-up: a layer attached after
    the first invoke was never mounted on the reused warm container.
    """
    to_kill = []
    with _warm_pool_lock:
        for key in list(_warm_pool.keys()):
            # key == "{account}:{region}:{func_name}:{zip|image}:{...}"
            parts = key.split(":")
            if len(parts) >= 3 and parts[0] == account and parts[2] == func_name:
                to_kill.extend(_warm_pool.pop(key))
    for e in to_kill:
        _kill_pool_entry(e)


def _ensure_reaper_thread() -> None:
    global _reaper_started
    with _reaper_lock:
        if _reaper_started:
            return
        def _loop():
            while True:
                time.sleep(30)
                try:
                    _pool_evict_idle()
                except Exception as exc:
                    logger.debug("Lambda pool reaper iteration error: %s", exc)
                try:
                    # Local executor: surplus warm *subprocesses* left behind by
                    # a concurrency burst. Without this the per-function pools
                    # only grow.
                    reap_idle_workers()
                except Exception as exc:
                    logger.debug("Lambda worker reaper iteration error: %s", exc)
        threading.Thread(target=_loop, daemon=True, name="ministack-lambda-reaper").start()
        _reaper_started = True


# AWS-match: CreateFunction / UpdateFunctionCode / UpdateFunctionConfiguration
# set State=Pending and LastUpdateStatus=InProgress, then transition to
# Active / Successful asynchronously when the runtime is ready. Real AWS takes
# seconds to tens of seconds (image pull time for Image type); we use a short
# delay so local integration tests see the transition without spinning.
_LAMBDA_STATE_TRANSITION_DELAY = 0.5


def _schedule_state_transition(func_name: str, delay: float) -> None:
    """Flip State and LastUpdateStatus to the post-ready values after `delay`."""
    def _flip():
        time.sleep(delay)
        # Re-fetch under the request's account and region context so
        # multi-tenant, multi-region cases update the function that was just
        # created or modified.
        fn = _functions.get(func_name)
        if not fn:
            return
        configs = [fn.get("config", {})]
        configs.extend(ver.get("config", {}) for ver in fn.get("versions", {}).values())
        for cfg in configs:
            if not cfg:
                continue
            if (
                cfg.get("State") not in (None, "", "Pending")
                and cfg.get("LastUpdateStatus") not in (None, "", "InProgress")
            ):
                continue
            # A pending SnapStart version is mid-initialization: its
            # provisioning thread owns the Pending → Active/Failed decision.
            if (
                cfg.get("Version") not in (None, "", "$LATEST")
                and (cfg.get("SnapStart") or {}).get("OptimizationStatus") == "On"
            ):
                continue
            cfg["State"] = "Active"
            cfg["LastUpdateStatus"] = "Successful"
            for key in ("StateReason", "StateReasonCode", "LastUpdateStatusReason", "LastUpdateStatusReasonCode"):
                cfg.pop(key, None)

    ctx_snapshot = contextvars.copy_context()
    threading.Thread(target=ctx_snapshot.run, args=(_flip,), daemon=True).start()


# AWS-match: real Lambda async retry spacing is exponential backoff
# starting at 1 minute between attempts, capped at ~5 minutes. For local
# iteration we scale way down; the shape is right, the wall-clock is not.
_LAMBDA_ASYNC_RETRY_BASE_SECONDS = float(os.environ.get("LAMBDA_ASYNC_RETRY_BASE_SECONDS", "1"))
_LAMBDA_ASYNC_RETRY_MAX_SECONDS = float(os.environ.get("LAMBDA_ASYNC_RETRY_MAX_SECONDS", "30"))


def invoke_async_with_retry(func: dict, event: dict, request_id: str | None = None) -> None:
    """Fire-and-forget async Lambda invocation matching AWS's Event semantics:
    retries on failure up to `MaximumRetryAttempts` (default 2), with
    exponential backoff between attempts, then routes the final failure to the
    DLQ or `DestinationConfig.OnFailure` target.

    Entry point for internal event-source fan-out (S3 notifications,
    EventBridge rule targets, SNS → Lambda, etc.) — anything that matches
    real AWS's async-invocation path. Runs the retry loop in a background
    thread so callers stay non-blocking.
    """
    invocation_id = request_id or new_uuid()

    def _run():
        config = func.get("config") or func
        account_id, region = _account_region_from_function_config(config)
        _request_account_id.set(account_id)
        _request_region.set(region)
        fn_name = config.get("FunctionName", "unknown")
        eic = (
            func.get("event_invoke_config")
            or (func.get("event_invoke_configs") or {}).get("$LATEST")
            or {}
        )
        max_retries = eic.get("MaximumRetryAttempts")
        if max_retries is None:
            max_retries = 2
        # `MaximumEventAgeInSeconds` bounds the total time a failed event can
        # hang around across retries. AWS default = 21600 (6h). We honour it
        # as a ceiling on total retry wall-clock.
        max_event_age = int(eic.get("MaximumEventAgeInSeconds", 21600))
        on_failure_arn = (
            (eic.get("DestinationConfig") or {}).get("OnFailure", {}).get("Destination")
            or (config.get("DeadLetterConfig") or {}).get("TargetArn")
            or ""
        )
        started = time.time()
        last_result = None
        attempt = 0
        throttles = 0
        while True:
            last_result = _execute_function(func, event, invocation_id)
            if last_result.get("throttle"):
                # A throttled event goes back on the queue and is retried until it ages out, with a backoff that
                # grows from the base; throttles do not count against MaximumRetryAttempts (Lambda async docs).
                delay = min(_LAMBDA_ASYNC_RETRY_BASE_SECONDS * (2 ** throttles), _LAMBDA_ASYNC_RETRY_MAX_SECONDS)
                throttles += 1
            else:
                log_output = last_result.get("log", "")
                if log_output:
                    logger.info("Lambda %s async output (attempt %d):\n%s", fn_name, attempt + 1, log_output)
                if not last_result.get("error"):
                    return
                attempt += 1
                if attempt > int(max_retries):
                    break
                # Exponential backoff: base, base*2, base*4, …, capped.
                delay = min(_LAMBDA_ASYNC_RETRY_BASE_SECONDS * (2 ** (attempt - 1)),
                            _LAMBDA_ASYNC_RETRY_MAX_SECONDS)
            # Age-gate: if retrying would push us past MaximumEventAgeInSeconds,
            # give up now and route to DLQ (matches AWS's event-age expiry).
            if (time.time() - started) + delay > max_event_age:
                break
            time.sleep(delay)
        if on_failure_arn and last_result is not None:
            _route_async_failure(on_failure_arn, fn_name, event, last_result)

    ctx_snapshot = contextvars.copy_context()
    threading.Thread(target=ctx_snapshot.run, args=(_run,), daemon=True).start()


def _match_esm_filter(record: dict, pattern: dict) -> bool:
    """Recursive match of a pattern dict against a record, mirroring AWS's
    EventBridge-style content-filter semantics used by Lambda ESM FilterCriteria.
    Pattern leaves are always lists of allowed values. Nested dicts recurse."""
    if not isinstance(pattern, dict):
        return False
    for key, pat in pattern.items():
        rec_val = record.get(key)
        if isinstance(pat, dict):
            if not isinstance(rec_val, dict) or not _match_esm_filter(rec_val, pat):
                return False
        elif isinstance(pat, list):
            # Each entry can be a scalar equality check or a content-filter dict
            # (e.g. {"exists": True}, {"prefix": "foo"}, {"anything-but": [...]}).
            matched_any = False
            for p in pat:
                if isinstance(p, dict):
                    if "exists" in p:
                        if p["exists"] and key in record:
                            matched_any = True; break
                        if not p["exists"] and key not in record:
                            matched_any = True; break
                    elif "prefix" in p:
                        if isinstance(rec_val, str) and rec_val.startswith(p["prefix"]):
                            matched_any = True; break
                    elif "suffix" in p:
                        if isinstance(rec_val, str) and rec_val.endswith(p["suffix"]):
                            matched_any = True; break
                    elif "anything-but" in p:
                        banned = p["anything-but"]
                        if not isinstance(banned, list):
                            banned = [banned]
                        if rec_val not in banned:
                            matched_any = True; break
                    elif "numeric" in p:
                        ops = p["numeric"]
                        try:
                            v = float(rec_val)
                            ok = True
                            for i in range(0, len(ops), 2):
                                op, cmp_val = ops[i], float(ops[i + 1])
                                if op == "=" and v != cmp_val: ok = False
                                elif op == ">" and not v > cmp_val: ok = False
                                elif op == ">=" and not v >= cmp_val: ok = False
                                elif op == "<" and not v < cmp_val: ok = False
                                elif op == "<=" and not v <= cmp_val: ok = False
                            if ok:
                                matched_any = True; break
                        except (TypeError, ValueError):
                            pass
                elif p == rec_val:
                    matched_any = True; break
            if not matched_any:
                return False
        else:
            if rec_val != pat:
                return False
    return True


def _kinesis_record_for_match(rec: dict) -> dict:
    """The record a Kinesis filter pattern is matched against. AWS filters on
    the metadata fields (``partitionKey``, ``sequenceNumber``, ...) next to the
    event fields and on ``data`` as decoded JSON (AWS Lambda developer guide,
    "Using event filtering with a Kinesis event source"). Data that isn't JSON
    is left out, so a ``data`` pattern can't match it but metadata ones still can."""
    flat = {k: v for k, v in rec.items() if k != "kinesis"}
    flat.update(rec["kinesis"])
    flat.pop("data", None)
    try:
        flat["data"] = json.loads(base64.b64decode(rec["kinesis"].get("data") or "", validate=True))
    except (ValueError, TypeError):
        pass
    return flat


def _apply_filter_criteria(records: list[dict], esm: dict) -> list[dict]:
    """Apply an ESM's FilterCriteria.Filters (OR across patterns) to a batch
    of records, returning only those matching at least one filter. If no
    FilterCriteria configured, pass through unchanged — matches AWS behaviour.
    Filter patterns are JSON strings matched against each record's body JSON."""
    fc = esm.get("FilterCriteria") or {}
    filters = fc.get("Filters") or []
    if not filters:
        return records
    compiled: list[dict] = []
    for f in filters:
        pat = f.get("Pattern") if isinstance(f, dict) else None
        if not pat:
            continue
        try:
            compiled.append(json.loads(pat))
        except (json.JSONDecodeError, TypeError):
            continue
    if not compiled:
        return records
    kept = []
    for rec in records:
        # For SQS records the body is a string; AWS parses JSON bodies
        # automatically when the filter pattern targets `body.*` fields.
        rec_for_match = _kinesis_record_for_match(rec) if isinstance(rec.get("kinesis"), dict) else dict(rec)
        body = rec.get("body")
        if isinstance(body, str):
            try:
                rec_for_match["body"] = json.loads(body)
            except json.JSONDecodeError:
                pass
        if any(_match_esm_filter(rec_for_match, pat) for pat in compiled):
            kept.append(rec)
    return kept


def _route_async_failure(target_arn: str, func_name: str, event: dict, result: dict) -> None:
    """Send the original event + error metadata to DLQ (SQS/SNS) or OnFailure
    destination after all async retries are exhausted — matching AWS behaviour.
    """
    err_body = result.get("body") if isinstance(result.get("body"), dict) else {}
    envelope = {
        "requestContext": {
            "functionArn": _functions.get(func_name, {}).get("config", {}).get("FunctionArn", ""),
            "condition": "RetriesExhausted",
            "approximateInvokeCount": 3,
        },
        "requestPayload": event,
        "responseContext": {
            "statusCode": 200,
            "functionError": result.get("function_error") or "Unhandled",
        },
        "responsePayload": err_body,
    }
    try:
        body = json.dumps(envelope)
        try:
            spec = parse_arn(target_arn)
        except ArnParseError:
            logger.warning("Lambda %s DLQ target is not a valid ARN: %s", func_name, target_arn)
            return
        if spec.account_id != get_account_id() or spec.region != get_region():
            logger.warning("Lambda %s DLQ target not in function scope: %s", func_name, target_arn)
            return

        if spec.service == "sqs":
            import ministack.services.sqs as _sqs
            qname = _sqs_queue_name_from_arn_spec(spec)
            if not qname:
                logger.warning("Lambda %s DLQ target is not a valid SQS ARN: %s", func_name, target_arn)
                return
            target_q = _sqs._queue_by_arn(target_arn)
            if target_q is not None:
                now = time.time()
                target_q["messages"].append({
                    "id": new_uuid(),
                    "body": body,
                    "md5_body": hashlib.md5(body.encode()).hexdigest(),
                    "md5_attrs": "",
                    "receipt_handle": None,
                    "sent_at": now,
                    "visible_at": now + _sqs.queue_delay(target_q),
                    "receive_count": 0,
                    "first_receive_at": None,
                    "message_attributes": {},
                    "sys": {
                        "SenderId": get_account_id(),
                        "SentTimestamp": str(int(now * 1000)),
                    },
                    "group_id": None, "dedup_id": None,
                    "dedup_cache_key": None, "seq": None,
                })
                esm_wake.set()
                return
        elif spec.service == "sns":
            import ministack.services.sns as _sns
            if _sns_topic_name_from_arn_spec(spec) and target_arn in _sns._topics:
                _sns._fanout(target_arn, new_uuid(), body, "Lambda async failure", "", {})
                return
        elif spec.service == "lambda":
            if not _lambda_function_name_from_arn_spec(spec):
                logger.warning("Lambda %s destination target is not a valid Lambda ARN: %s", func_name, target_arn)
                return
            dest_func, _dest_config, dest_name = _get_func_record_for_ref(target_arn)
            if dest_func:
                threading.Thread(
                    target=_execute_function_with_config_scope,
                    args=(dest_func, envelope),
                    daemon=True,
                ).start()
                return
        logger.warning("Lambda %s DLQ target not found: %s", func_name, target_arn)
    except Exception as exc:
        logger.error("Lambda %s DLQ/OnFailure dispatch failed: %s", func_name, exc)


def _service_error_response(message: str) -> dict:
    """MiniStack's own machinery failed: Invoke answers 500 ServiceException, not a function error."""
    return {
        "service_error": True,
        "body": {"__type": "ServiceException", "message": message},
        "error": True,
        "log": "",
    }


def _throttle_response(reason_code: str, msg: str, retry_after: int = 1) -> dict:
    """Shape a throttle result for the Invoke handler to translate into HTTP 429.

    AWS returns TooManyRequestsException with a `Reason` field distinguishing
    function-level from account-level limits, and a `retryAfterSeconds` hint.
    """
    return {
        "throttle": True,
        "body": {
            "__type": "TooManyRequestsException",
            "message": msg,
            "Reason": reason_code,
            "retryAfterSeconds": str(retry_after),
        },
        "error": True,
        "log": "",
    }


def _extract_zip_preserving_mode(zf, dest_dir: str):
    """Extract a ZipFile, restoring the unix permission bits that
    ``ZipFile.extractall`` silently drops.

    AWS preserves the file modes baked into a layer / function zip — most
    importantly the ``+x`` on ``/opt/bin`` tools and bundled binaries. zipfile
    stores the mode in the high 16 bits of ``external_attr``; it's 0 for
    Windows-created zips (PowerShell ``Compress-Archive``), in which case we
    leave the platform default untouched.
    """
    for info in zf.infolist():
        target = zf.extract(info, dest_dir)
        mode = (info.external_attr >> 16) & 0o7777
        if mode:
            os.chmod(target, mode)


def _docker_cp_dir(container, src_dir: str, dest_dir: str, arcname: str = "."):
    """Copy a local directory into a Docker container using a tar archive.

    Docker's ``put_archive`` requires ``dest_dir`` to already exist in the
    container — all the base-image paths we target (``/var/task``,
    ``/var/runtime``, ``/opt``) do. ``arcname`` controls how the source is laid
    out inside ``dest_dir``: the default ``"."`` merges ``src_dir``'s contents
    straight into ``dest_dir`` (e.g. a layer's ``python/`` lands at
    ``/opt/python``, matching AWS), while a named ``arcname`` would nest it
    under that subdir.
    """
    import tarfile
    # Closed on return: tarfile's TarInfo -> TarFile reference cycle keeps the
    # buffer object alive until a full garbage collection.
    with io.BytesIO() as buf:
        with tarfile.open(fileobj=buf, mode="w") as tar:
            tar.add(src_dir, arcname=arcname)
        buf.seek(0)
        container.put_archive(dest_dir, buf)


def _docker_cp_file(container, src_path: str, dest_path: str):
    """Copy one local file (symlinks followed) into a container at ``dest_path``."""
    import tarfile
    with io.BytesIO() as buf:
        with tarfile.open(fileobj=buf, mode="w", dereference=True) as tar:
            tar.add(src_path, arcname=dest_path.lstrip("/"))
        buf.seek(0)
        container.put_archive("/", buf)


# Bare-text body the RIE answers with (HTTP 200) when a run hits the function
# timeout (#1845); it is not a JSON error payload.
_RIE_TIMEOUT_TEXT_RE = re.compile(r"Task timed out after \d+\.\d\d seconds")


def _classify_function_error(parsed, err_header: str) -> str | None:
    """Classify an RIE response body/header as a function error.

    Returns ``"Unhandled"``, ``"Handled"``, or ``None`` when the response is
    not an error at all. If 'X-Amz-Function-Error' /
    'Lambda-Runtime-Function-Error-Type' is set the error flag passes
    through as Unhandled. Observed on the RIE bundled with the current
    public.ecr.aws/lambda/{python:3.12,nodejs:22,provided:al2023} images, no
    error header is returned on the invocation response — not for a raised
    handler exception, and not even when a custom runtime POSTs to
    /runtime/invocation/<id>/error with its own error-type header — so
    classification falls back to the payload shape.

    The runtime's own error serialization is {errorType, errorMessage} plus
    a per-runtime traceback field whose key and presence vary: Python sends
    "stackTrace", empty for init failures such as Runtime.ImportModuleError;
    Node.js sends "trace"; Go and the provided.* runtimes send neither. So
    any error-shaped payload counts as the runtime's (→ Unhandled, matching
    real AWS) unless it also carries a statusCode, which marks an HTTP-style
    envelope the handler returned itself (→ Handled). A handler that returns
    a bare {errorType, errorMessage} dict is indistinguishable from a
    Go-style runtime error over this wire and is reported Unhandled; the
    misreport that actually breaks consumers is the other direction, since
    API Gateway keys its 502 contract off Unhandled.
    """
    if err_header:
        return "Unhandled"
    if isinstance(parsed, str) and _RIE_TIMEOUT_TEXT_RE.fullmatch(parsed):
        return "Unhandled"
    if not (isinstance(parsed, dict) and parsed.get("errorType")):
        return None
    return "Handled" if "statusCode" in parsed else "Unhandled"


# A container that never answers is a failed cold start, not a slow one: RIE
# starts listening within a second or two. Cap the reconnect phase so a
# function with a long Timeout (900s is legal) cannot hold its caller for
# fifteen minutes. A request that is actually in flight is bounded separately
# by urlopen(timeout=timeout).
_RIE_CONNECT_RETRY_SECONDS = 30.0

# RIE logs the error it answers a failed invoke with ("Invoke failed error=<err> InvokeID=<id>", or
# "Init failed ... error=<err>") and its type ("First fatal error stored in appctx: <type>").
_RIE_FAILED_RE = re.compile(r"\b(Invoke|Init) failed\b.*?\berror=(.+?)(?= InvokeID=|[\"\n]|$)", re.M)
_RIE_FATAL_TYPE_RE = re.compile(r"First fatal error stored in appctx: ([\w.]+)")


def _rie_failure_is_retryable(exc: BaseException) -> bool:
    """Is a failed RIE request worth retrying while the container comes up?

    Only a connection-level failure means "not listening yet". The two
    terminal cases both look like `OSError` and used to be retried:

    * `HTTPError` — the runtime answered. RIE reports a failed INIT (a handler
      module that will not import, a stale layer) as a 502 carrying the error
      payload, and every retry runs INIT again and fails the same way.
    * a bare `TimeoutError` — the request was accepted and the handler ran past
      the function's timeout. `URLError` wrapping a timeout is the connect
      phase, so that one stays retryable.
    """
    if isinstance(exc, urllib.error.HTTPError):
        return False
    if isinstance(exc, urllib.error.URLError):
        return True
    return not isinstance(exc, TimeoutError)


def _rie_terminal_result(exc: BaseException, timeout: int, logs: str, request_id: str = "") -> dict:
    """Shape a terminal RIE failure as AWS shapes it: a function error.

    AWS answers `Invoke` with HTTP 200, `X-Amz-Function-Error: Unhandled` and
    the error payload in the body; `function_error` here is what makes the
    caller emit that header.

    The timeout case carries an extra `timeout` key — an internal signal to
    `_execute_function_docker` that this container must not go back in the warm
    pool. It is popped there and never reaches a caller's result.
    """
    if isinstance(exc, urllib.error.HTTPError):
        raw = ""
        try:
            raw = exc.read().decode("utf-8", errors="replace")
        except Exception:
            pass
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = None
        failures = {m.group(1): m.group(2) for m in _RIE_FAILED_RE.finditer(logs or "")}
        failed = failures.get("Invoke") or failures.get("Init")
        fatal = _RIE_FATAL_TYPE_RE.search(logs or "")
        if isinstance(parsed, dict) and parsed.get("errorMessage"):
            body = parsed
        elif failed:
            # RIE answers a failed init or invoke with 502 and no body: AWS reports the error RIE logged.
            body = {"errorMessage": runtime_exit_message(request_id, failed),
                    "errorType": fatal.group(1) if fatal else "Runtime.Unknown"}
        else:
            err_type = exc.headers.get("Lambda-Runtime-Function-Error-Type") if exc.headers else None
            body = {
                "errorMessage": f"Lambda RIE returned HTTP {exc.code}: {raw[:500]}",
                "errorType": err_type or "Runtime.ExitError",
            }
        return {"body": body, "error": True, "function_error": "Unhandled", "log": logs}
    # Read timeout on an accepted POST: the handler ran past its Timeout. The
    # message and errorType are what the local (~`_execute_function_local`) and
    # catch-all docker paths already emit for a timeout, so every executor
    # agrees on one shape.
    body = {
        "errorMessage": f"Task timed out after {timeout}.00 seconds",
        "errorType": "Sandbox.Timedout",
    }
    return {
        "body": body, "error": True, "function_error": "Unhandled",
        "log": logs, "timeout": True,
    }


def _invoke_rie(container, event: dict, timeout: int, request_id: str) -> dict:
    """POST event to a running RIE container's HTTP endpoint."""
    import urllib.request
    # A CloudFormation custom-resource ResponseURL points at ministack on the
    # host; rewrite localhost/127.0.0.1 to host.docker.internal so the callback
    # is reachable from inside the container (issue #1149), consistent with the
    # AWS_ENDPOINT_URL rewrite. Without this the PUT fails with ConnectionRefused
    # and the stack hangs on the custom resource until ServiceTimeout.
    if isinstance(event, dict) and event.get("ResponseURL"):
        event = {**event, "ResponseURL": _rewrite_host_for_container(event["ResponseURL"])}
    max_attempts = int(timeout * 10) + 20
    dialed = None
    connect_deadline = time.time() + min(timeout + 2.0, _RIE_CONNECT_RETRY_SECONDS)
    for _attempt in range(max_attempts):
        if time.time() > connect_deadline:
            break
        container.reload()
        if container.status != "running":
            break
        attempt_start = time.time()
        try:
            networks = container.attrs.get("NetworkSettings", {}).get("Networks", {})
            # Try Docker network first (container-to-container)
            container_ip = None
            network = _lambda_network(_get_docker_client())
            if network:
                container_ip = networks.get(network, {}).get("IPAddress", "")
            if not container_ip and _running_in_container():
                # DinD: host-mapped ports aren't reachable from inside this container.
                # Use the Lambda container's IP on any available Docker network.
                for net_info in networks.values():
                    ip = net_info.get("IPAddress", "")
                    if ip:
                        container_ip = ip
                        break
            if container_ip:
                rie_url = f"http://{container_ip}:8080/2015-03-31/functions/function/invocations"
                dialed = (container_ip, next((n for n, i in networks.items() if i.get("IPAddress") == container_ip), ""))
            else:
                ports = container.ports.get("8080/tcp") or []
                if not ports:
                    continue
                rie_url = f"http://127.0.0.1:{ports[0]['HostPort']}/2015-03-31/functions/function/invocations"
            invoke_time = time.time()
            req = urllib.request.Request(
                rie_url, data=json.dumps(event).encode(),
                headers={"Content-Type": "application/json", "X-Amzn-RequestId": request_id},
            )
            resp = urllib.request.urlopen(req, timeout=timeout)
            body = resp.read().decode("utf-8", errors="replace")
            raw_payload = False
            try:
                parsed = json.loads(body)
            except json.JSONDecodeError:
                parsed, raw_payload = body, True
            # The REPORT line can reach the container log after RIE has answered.
            deadline = time.monotonic() + 0.25
            while (f"REPORT RequestId: {request_id}" not in (logs := container.logs(
                    stdout=True, stderr=True, since=invoke_time).decode("utf-8", errors="replace").strip())
                   and time.monotonic() < deadline):
                time.sleep(0.05)
            err_header = (resp.headers.get("X-Amz-Function-Error")
                          or resp.headers.get("Lambda-Runtime-Function-Error-Type") or "")
            # RIE owns the platform lines, including handler errors returned as HTTP 200.
            # Carry provenance separately so user output never controls log wrapping.
            result = {"body": parsed, "log": logs, "log_source": "rie"}
            if raw_payload:
                result["raw_payload"] = True
            function_error = _classify_function_error(parsed, err_header)
            if function_error is not None:
                result["error"] = True
                result["function_error"] = function_error
                if isinstance(parsed, str) and _RIE_TIMEOUT_TEXT_RE.fullmatch(parsed):
                    # A bare timeout string: same shape as _rie_terminal_result.
                    result["body"] = {"errorMessage": parsed, "errorType": "Sandbox.Timedout"}
                    result["timeout"] = True
            return result
        except (urllib.error.URLError, ConnectionRefusedError, OSError) as exc:
            delivered = f"START RequestId: {request_id}" in container.logs(
                stdout=True, stderr=True, since=attempt_start).decode("utf-8", errors="replace")
            if delivered or not _rie_failure_is_retryable(exc):
                # Once RIE logged START the runtime has the event: it exited
                # mid-invoke. Re-sending would run the handler a second time
                # (for a durable function, with a stale CheckpointToken).
                logs = container.logs(
                    stdout=True, stderr=True, since=attempt_start
                ).decode("utf-8", errors="replace").strip()
                if delivered and _rie_failure_is_retryable(exc):
                    # The connection dropped after delivery: report the exit
                    # RIE logged, as AWS does ("Runtime exited with error").
                    failures = {m.group(1): m.group(2) for m in _RIE_FAILED_RE.finditer(logs)}
                    fatal = _RIE_FATAL_TYPE_RE.search(logs)
                    result = {
                        "body": {
                            "errorMessage": runtime_exit_message(
                                request_id, failures.get("Invoke") or "Runtime exited during the invocation"),
                            "errorType": fatal.group(1) if fatal else "Runtime.ExitError",
                        },
                        "error": True, "function_error": "Unhandled", "log": logs,
                    }
                else:
                    result = _rie_terminal_result(exc, timeout, logs, request_id)
                result["log_source"] = "rie"
                return result
            time.sleep(0.1)
            continue
    # Never became reachable
    stdout = container.logs(stdout=True, stderr=True).decode("utf-8", errors="replace").strip()
    if dialed and container.status == "running":
        # The runtime is up but MiniStack cannot reach it: say where, not what the runtime last logged.
        return _service_error_response(
            f"Lambda container at {dialed[0]}:8080 (network {dialed[1] or 'unknown'}) is not reachable "
            "from MiniStack; set DOCKER_NETWORK (or LAMBDA_DOCKER_NETWORK) to a network MiniStack is on")
    return {
        "body": {"errorMessage": f"Lambda RIE failed: {stdout[:500]}", "errorType": "Runtime.ExitError"},
        "error": True, "log": stdout,
    }


def _invoke_runtime_api(container, runtime_api, event, timeout: int, request_id: str, config: dict) -> dict:
    """Allow extra time for Init until the runtime takes the event."""
    if isinstance(event, dict) and event.get("ResponseURL"):
        # As in _invoke_rie: the custom-resource callback must reach MiniStack from the container.
        event = {**event, "ResponseURL": _rewrite_host_for_container(event["ResponseURL"])}
    started = time.time()
    since = runtime_api.logs_since or started
    runtime_api.submit(request_id, json.dumps(event).encode(), deadline_ms=int((started + timeout) * 1000),
                       function_arn=config.get("FunctionArn", ""), trace_id=_xray_trace_id_for_invocation(config))

    def _logs() -> str:
        runtime_api.logs_since = time.time()
        try:
            return container.logs(stdout=True, stderr=True, since=since).decode("utf-8", errors="replace").strip()
        except Exception:
            return ""

    next_check = 0.0
    while True:
        outcome = runtime_api.wait(0.1)
        if outcome is not None:
            break
        now = time.time()
        taken = runtime_api.taken_at
        if now >= (taken + timeout if taken else started + _INIT_PHASE_TIMEOUT + timeout):
            runtime_api.abandon()
            return {"body": {"errorMessage": f"Task timed out after {timeout}.00 seconds",
                             "errorType": "Sandbox.Timedout"},
                    "error": True, "function_error": "Unhandled", "log": _logs(), "timeout": True}
        if now >= next_check:
            next_check = now + 0.5
            container.reload()
            if container.status != "running":
                runtime_api.abandon()
                code = int((container.attrs.get("State") or {}).get("ExitCode") or 0)
                return {"body": {"errorMessage": runtime_exit_message(request_id, runtime_exit_reason(code)),
                                 "errorType": RuntimeExitError.error_type},
                        "error": True, "function_error": "Unhandled", "log": _logs()}

    kind, payload, error_type = outcome
    if kind == "response":
        result = {"body": payload, "log": _logs()}
        if isinstance(payload, str):
            result["raw_payload"] = True
        return result
    if not isinstance(payload, (dict, str)):
        payload = {"errorMessage": str(payload), "errorType": error_type or "Runtime.Unknown"}
    return {"body": payload, "error": True, "function_error": "Unhandled", "log": _logs(),
            "init_error": kind == "init_error"}


def _parse_docker_flags(flags: str) -> dict:
    """Parse a LAMBDA_DOCKER_FLAGS string into docker-py ``containers.run()`` kwargs.

    Supports the same flags as ``docker run`` by mapping CLI flags to their
    docker-py keyword equivalents.  Uses argparse so both ``--flag value`` and
    ``--flag=value`` work.  Unknown flags are silently ignored.
    """
    import argparse
    import shlex

    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("-e", "--env", action="append", default=[])
    parser.add_argument("-v", "--volume", action="append", default=[])
    parser.add_argument("--dns", action="append", default=[])
    parser.add_argument("--network")
    parser.add_argument("--cap-add", action="append", default=[])
    parser.add_argument("-m", "--memory")
    parser.add_argument("--shm-size")
    parser.add_argument("--tmpfs", action="append", default=[])
    parser.add_argument("--add-host", action="append", default=[])
    parser.add_argument("--security-opt", action="append", default=[])
    parser.add_argument("--privileged", action="store_true")
    parser.add_argument("--read-only", action="store_true")
    parser.add_argument("--platform")
    args, _ = parser.parse_known_args(shlex.split(flags))

    kwargs: dict = {}

    if args.env:
        env = {}
        for entry in args.env:
            k, _, v = entry.partition("=")
            env[k] = v
        kwargs["environment"] = env

    if args.volume:
        mounts = []
        for vol in args.volume:
            parts = vol.split(":")
            host = parts[0]
            container = parts[1] if len(parts) > 1 else parts[0]
            ro = len(parts) > 2 and parts[2] == "ro"
            mounts.append(docker_lib.types.Mount(container, host, type="bind", read_only=ro))
        kwargs["mounts"] = mounts

    if args.dns:
        kwargs["dns"] = args.dns
    if args.network:
        kwargs["network"] = args.network
    if args.cap_add:
        kwargs["cap_add"] = args.cap_add
    if args.memory:
        kwargs["mem_limit"] = args.memory
    if args.shm_size:
        kwargs["shm_size"] = args.shm_size
    if args.security_opt:
        kwargs["security_opt"] = args.security_opt
    if args.privileged:
        kwargs["privileged"] = True
    if args.read_only:
        kwargs["read_only"] = True
    if args.platform:
        kwargs["platform"] = args.platform

    if args.tmpfs:
        tmpfs = {}
        for entry in args.tmpfs:
            path, _, opts = entry.partition(":")
            tmpfs[path] = opts
        kwargs["tmpfs"] = tmpfs

    if args.add_host:
        extra_hosts = {}
        for entry in args.add_host:
            name, _, ip = entry.partition(":")
            extra_hosts[name] = ip
        kwargs["extra_hosts"] = extra_hosts

    return kwargs


_CONTAINER_CA_PATH = "/var/ministack/ministack-ca.pem"
_CONTAINER_BUNDLE_PATH = "/var/ministack/ca-bundle.pem"
_CONTAINER_TRUSTSTORE_PATH = "/var/ministack/truststore.p12"


def _wire_cognito_issuer_host(run_kwargs, container_env, mounts, runtime="", copies=None):
    """Under USE_SSL=1, resolve the Cognito issuer hosts to the gateway and trust its cert.

    With ``copies`` (MiniStack in a container) the trust files are listed for docker cp, not bind-mounted.
    """
    from ministack.core import tls as _tls

    if not _tls.use_ssl_enabled():
        return
    try:
        cert_path, _key_path = _tls.resolve_tls_material()
    except SystemExit:
        return
    extra_hosts = run_kwargs.setdefault("extra_hosts", {})
    for host in _tls.cognito_idp_hosts():
        extra_hosts.setdefault(host, "host-gateway")
    if not os.path.exists(cert_path):
        return
    # NODE_EXTRA_CA_CERTS adds to node's roots; the others replace the store.
    bundle = _tls.ca_bundle_path(cert_path)

    def trust(target, source):
        if copies is not None:
            copies.append((target, source))
        else:
            mounts.append(docker_lib.types.Mount(target, source, type="bind", read_only=True))

    trust(_CONTAINER_CA_PATH, cert_path)
    container_env.setdefault("NODE_EXTRA_CA_CERTS", _CONTAINER_CA_PATH)
    if bundle:
        trust(_CONTAINER_BUNDLE_PATH, bundle)
        for var in ("AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "SSL_CERT_FILE"):
            container_env.setdefault(var, _CONTAINER_BUNDLE_PATH)
    # A JVM reads none of the above, and announces JAVA_TOOL_OPTIONS on stderr.
    if runtime.startswith("java"):
        store = _tls.java_truststore_path(cert_path)
        if store:
            trust(_CONTAINER_TRUSTSTORE_PATH, store)
            container_env.setdefault("JAVA_TOOL_OPTIONS", " ".join((
                f"-Djavax.net.ssl.trustStore={_CONTAINER_TRUSTSTORE_PATH}",
                "-Djavax.net.ssl.trustStoreType=pkcs12",
                f"-Djavax.net.ssl.trustStorePassword={_tls.JAVA_TRUSTSTORE_PASSWORD}",
            )))


_host_docker_arch_cache: list = []


def _host_docker_arch(client):
    """The Docker daemon's architecture as image metadata names it (amd64, arm64), or None."""
    if not _host_docker_arch_cache:
        try:
            arch = (client.info() or {}).get("Architecture", "")
        except Exception:
            arch = ""
        _host_docker_arch_cache.append({"x86_64": "amd64", "aarch64": "arm64"}.get(arch, arch) or None)
    return _host_docker_arch_cache[0]


# Declared platforms this host failed to run (no qemu/Rosetta): later spawns use the host's at once.
_unrunnable_docker_platforms: set = set()
# What a container whose runtime image is the wrong architecture logs as it dies.
_ENTRYPOINT_EXEC_FORMAT_ERROR = "exec /lambda-entrypoint.sh: exec format error"


def _declared_docker_platform(config: dict):
    """The linux/* platform to pin, or None when the function never declared one.

    Every stored config carries ``Architectures`` because AWS's x86_64 default
    is echoed on the wire — so the config alone cannot say whether the caller
    chose an architecture. The function record tracks that at create/update
    time, and only an explicit choice pins the container platform: pinning the
    stored default onto undeclared functions would break arm64 hosts with no
    amd64 binfmt handler, whose functions ran natively before.
    """
    func = _functions.get(config.get("FunctionName") or "")
    if not func or not func.get("architectures_declared"):
        return None
    arch = (config.get("Architectures") or ["x86_64"])[0]
    return "linux/arm64" if arch == "arm64" else "linux/amd64"


# Container ID -> the Runtime API MiniStack serves that Image environment (closed with the container).
_image_runtime_apis: dict[str, ContainerRuntimeAPI] = {}


def _runtime_api_address(client, network: str) -> tuple[str, str]:
    """Return the listener IP and the host name visible inside the image."""
    if _running_in_container():
        try:
            me = client.containers.get(os.environ.get("HOSTNAME", ""))
            networks = (me.attrs.get("NetworkSettings") or {}).get("Networks") or {}
            ip = ((networks.get(network or "bridge") or {}).get("IPAddress")
                  or next((n.get("IPAddress") for n in networks.values() if n.get("IPAddress")), ""))
            if isinstance(ip, str) and _is_ip_literal(ip) and ip != "0.0.0.0":
                return ip, ip
        except Exception as exc:
            logger.debug("Lambda Runtime API: MiniStack's own container address not found: %s", exc)
    gateway = runtime_api_bind_host()
    if gateway == "0.0.0.0":  # In a container on the host's network, the bridge gateway is a local address.
        try:
            gateway = client.networks.get("bridge").attrs["IPAM"]["Config"][0]["Gateway"]
        except Exception as exc:
            logger.debug("Lambda Runtime API: bridge gateway not found: %s", exc)
    if isinstance(gateway, str) and _is_ip_literal(gateway) and gateway != "0.0.0.0":
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind((gateway, 0))
            return gateway, "host.docker.internal"
        except OSError:
            pass
    return "127.0.0.1", "host.docker.internal"


def _spawn_lambda_container(config: dict, code_zip: bytes | None,
                            _pin_platform: bool = True):
    """Create and start a Lambda container.

    Extraction happens into the shared content-addressed cache
    (``_docker_extracted_dir``), which owns its directories — a failure
    anywhere in the spawn leaks nothing per cold start (issue #1600), and
    ``reset()`` clears the cache itself.
    """
    return _spawn_lambda_container_impl(config, code_zip, _pin_platform)


_PY_CTX_ARN_SHIM = '''\
"""MiniStack shim: hand user code the control-plane ARN in its context."""
import importlib
import os

_real = os.environ.get("_MS_REAL_HANDLER", "index.handler")
_mod_name, _, _fn_name = _real.rpartition(".")
_target = getattr(importlib.import_module(_mod_name.replace("/", ".")), _fn_name)
_ARN = os.environ.get("_LAMBDA_FUNCTION_ARN", "")
_INIT_PROBE = os.environ.get("_MS_INIT_PROBE", "")


def handler(event, context):
    if _INIT_PROBE and isinstance(event, dict) and event.get("_ms_init_probe") == _INIT_PROBE:
        return None
    if _ARN:
        try:
            context.invoked_function_arn = _ARN
        except Exception:
            pass
    return _target(event, context)
'''

_JS_CTX_ARN_SHIM = '''\
// MiniStack shim: hand user code the control-plane ARN in its context, and
// reach the gateway port when a library insists on HTTPS (over plain HTTP without USE_SSL).
const path = require("path");
const fs = require("fs");
const http = require("http");
const https = require("https");
const REAL = process.env._MS_REAL_HANDLER || "index.handler";
const ARN = process.env._LAMBDA_FUNCTION_ARN || "";
const TASK_ROOT = process.env.LAMBDA_TASK_ROOT || "/var/task";
// Without USE_SSL the container talks to MiniStack over http://<gateway host>:<port>, but the
// response submitters the CDK bundles into its custom-resource handlers
// (nodejs-entrypoint, the provider framework, AwsCustomResource) build the
// ResponseURL PUT from the URL's hostname and path only and hand it to
// https.request, so it goes out over TLS to port 443 whatever the URL says,
// and a Node custom resource never signalled its stack. Downgrade https to
// http for the gateway hosts only; the https default 443 becomes the gateway
// port, any other explicit port is kept.
try {
  const EP = new URL(process.env.AWS_ENDPOINT_URL || "http://host.docker.internal:4566");
  const EP_PORT = EP.port || (EP.protocol === "https:" ? "443" : "80");
  const PLAIN_HOSTS = new Set(
    [EP.hostname, "localhost", "127.0.0.1", "host.docker.internal"]
      .concat((process.env._MS_GATEWAY_HOSTS || "").split(","))
      .filter(Boolean));
  const origHttpsRequest = https.request;
  https.request = function (input, options, callback) {
    // Keep the caller's own arguments for the pass-through below: Node's
    // ClientRequest reads (input, options, cb) positionally and, for a
    // non-string input, takes cb from the SECOND argument — so replaying a
    // normalised (input, undefined, callback) would drop the callback and the
    // handler would never see its response. A copy, not `arguments` itself:
    // this file is not in strict mode, so `arguments` stays aliased to the
    // parameters and the normalisation below would rewrite it too.
    const original = Array.prototype.slice.call(arguments);
    if (typeof options === "function") { callback = options; options = undefined; }
    let opts;
    if (typeof input === "string" || input instanceof URL) {
      const u = new URL(String(input));
      opts = Object.assign({ hostname: u.hostname, port: u.port, path: u.pathname + u.search,
                             protocol: u.protocol }, options || {});
    } else {
      opts = Object.assign({}, input, options || {});
    }
    const host = opts.hostname || String(opts.host || "").split(":")[0];
    const rawPort = opts.port ? String(opts.port) : "";
    // Only the gateway hosts, and only the https default port or the gateway
    // port itself: a handler that dials its own TLS sidecar on another port
    // of localhost keeps TLS.
    if (!PLAIN_HOSTS.has(host) || (rawPort && rawPort !== "443" && rawPort !== EP_PORT)) {
      return origHttpsRequest.apply(https, original);
    }
    // USE_SSL: the gateway serves only HTTPS, so a request to it keeps TLS and
    // only the https default port becomes the gateway port.
    if (EP.protocol === "https:") {
      if (rawPort && rawPort !== "443") return origHttpsRequest.apply(https, original);
      opts.protocol = "https:";
      opts.hostname = host;
      opts.port = EP_PORT;
      return origHttpsRequest.call(https, opts, callback);
    }
    opts.protocol = "http:";
    opts.hostname = host;
    opts.host = host + ":" + EP_PORT;
    opts.port = EP_PORT;
    // Node's default http agent (keep-alive with an idle timeout) replaces
    // whatever https agent the caller set.
    opts.agent = undefined;
    delete opts._defaultAgent;
    return http.request(opts, callback);
  };
  https.get = function () {
    // Same argument shapes as request(), forwarded untouched.
    const req = https.request.apply(https, arguments);
    req.end();
    return req;
  };
  // A handler that did `import { request } from "node:https"` holds a live
  // binding that only refreshes on request; refresh it now.
  require("module").syncBuiltinESMExports();
} catch (e) {
  // A bad AWS_ENDPOINT_URL costs the downgrade, not the function.
}
const dot = REAL.lastIndexOf(".");
const modPart = REAL.slice(0, dot);
const fnName = REAL.slice(dot + 1);
let cached = null;
async function load() {
  if (cached) return cached;
  const base = path.join(TASK_ROOT, modPart);
  for (const ext of [".mjs", ".js", ".cjs"]) {
    const p = base + ext;
    if (fs.existsSync(p)) {
      const m = await import("file://" + p);
      cached = m[fnName] || (m.default && m.default[fnName]);
      if (cached) return cached;
    }
  }
  throw new Error("ministack context shim: handler not found: " + REAL);
}
exports.handler = async (event, context) => {
  if (ARN) { try { context.invokedFunctionArn = ARN; } catch (e) {} }
  const fn = await load();
  // The runtime refuses this itself, but the shim's own signature hides the handler's.
  const major = /^AWS_Lambda_nodejs(\\d+)/.exec(process.env.AWS_EXECUTION_ENV || "");
  if (major && Number(major[1]) >= 24 && fn.length >= 3
      && !fn[Symbol.for("aws.lambda.runtime.handler.streaming")]) {
    const err = new Error("ERROR: AWS Lambda has removed support for callback-based function handlers starting with "
      + "Node.js 24. You need to modify this function to use a supported handler signature to use Node.js 24 or "
      + "later. For more information see https://docs.aws.amazon.com/lambda/latest/dg/nodejs-handler.html.");
    err.name = "Runtime.CallbackHandlerDeprecated";
    throw err;
  }
  if (fn.length >= 3) {
    return await new Promise((resolve, reject) =>
      fn(event, context, (err, res) => (err ? reject(err) : resolve(res))));
  }
  return fn(event, context);
};
'''


def _write_context_arn_shim(code_dir: str, runtime: str, handler: str) -> str | None:
    """Drop a context-ARN shim into the code dir; return its handler string.

    Returns None (no shim, original handler runs directly) for runtimes we
    can't wrap, a handler already pointing at the shim's name, or a code dir
    that already contains a same-named file.
    """
    if handler.rpartition(".")[0].replace("/", ".") == "_msctx_shim":
        return None
    if runtime.startswith("python"):
        name, shim_handler, source = "_msctx_shim.py", "_msctx_shim.handler", _PY_CTX_ARN_SHIM
    elif runtime.startswith("nodejs"):
        # .cjs: Node loads it as CommonJS even when the package's package.json
        # says "type": "module", where a .js shim would fail on `require`.
        name, shim_handler, source = "_msctx_shim.cjs", "_msctx_shim.handler", _JS_CTX_ARN_SHIM
        # The runtime tries .js and .mjs before .cjs, so a user's module of
        # either name would be loaded in place of the shim.
        if any(os.path.exists(os.path.join(code_dir, "_msctx_shim" + ext)) for ext in (".js", ".mjs")):
            return None
    else:
        return None
    shim_path = os.path.join(code_dir, name)
    if os.path.exists(shim_path):
        # On a shared cached code dir an earlier cold start of the same code
        # already wrote the shim: ours by content means use it. A same-named
        # file that came from the user's own zip is left alone.
        try:
            with open(shim_path) as f:
                if f.read() == source:
                    return shim_handler
        except OSError:
            pass
        return None
    try:
        # Another container of the same code may already hold the dir as a
        # read-only mount; a rename lands the file whole rather than truncated.
        tmp_path = f"{shim_path}.{os.getpid()}.{threading.get_ident()}.tmp"  # concurrent cold starts of one function
        with open(tmp_path, "w") as f:
            f.write(source)
        os.replace(tmp_path, shim_path)
    except OSError as exc:
        logger.warning("Lambda context-ARN shim not written (%s); "
                       "container will report the RIE default ARN", exc)
        return None
    return shim_handler


_S3_VHOST_BUCKET_RE = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_s3_hosts_containers: dict = {}
_s3_hosts_lock = threading.Lock()


def _s3_vhost_buckets(account_id: str) -> list[str]:
    from ministack.services import s3 as s3_svc
    names = {k[-1] for k in list(s3_svc._buckets._data) if isinstance(k, tuple) and k[0] == account_id}
    return sorted(n for n in names if _S3_VHOST_BUCKET_RE.fullmatch(n) and ".." not in n)


def _is_ip_literal(host: str) -> bool:
    import ipaddress

    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


def _plumb_s3_regional_endpoint(run_kwargs, container_env, env_vars, endpoint):
    from urllib.parse import urlparse

    if "AWS_ENDPOINT_URL_S3" in env_vars:
        return None, None
    host = urlparse(endpoint).hostname or ""
    target = (run_kwargs.get("extra_hosts") or {}).get(host)
    if not host or not target or _is_ip_literal(host):
        return None, None
    s3_host = f"s3.{container_env['AWS_REGION']}.{host}"
    buckets = _s3_vhost_buckets(get_account_id())
    hosts = run_kwargs["extra_hosts"]
    hosts.setdefault(s3_host, target)
    for name in buckets:
        hosts.setdefault(f"{name}.{s3_host}", target)
    container_env["AWS_ENDPOINT_URL_S3"] = endpoint.replace(f"//{host}", f"//{s3_host}", 1)
    return s3_host, buckets


def _write_s3_bucket_hosts(container, s3_host: str, buckets: list[str]) -> bool:
    current = container.exec_run(["cat", "/etc/hosts"]).output.decode("utf-8", "replace")
    suffix = "." + s3_host
    listed, ips = set(), []
    for line in current.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[1].endswith(suffix):
            listed.add(fields[1][:-len(suffix)])
        elif len(fields) >= 2 and fields[1] == s3_host:
            ips.append(fields[0])
    missing = [name for name in buckets if name not in listed]
    if not ips or not missing:
        return True
    lines = current.splitlines() + [f"{ip}\t{name}{suffix}" for name in missing for ip in ips]
    result = container.exec_run(["sh", "-c", 'printf "%s\\n" "$H" > /etc/hosts'],
                                environment={"H": "\n".join(lines)}, user="root")
    return result.exit_code == 0


def _register_s3_hosts_container(container, s3_host: str, buckets: list[str]) -> None:
    account_id = get_account_id()
    with _s3_hosts_lock:
        _s3_hosts_containers[container.id] = (container, s3_host, account_id)
        current = _s3_vhost_buckets(account_id)
        if set(current) - set(buckets):
            try:
                _write_s3_bucket_hosts(container, s3_host, current)
            except Exception as exc:
                logger.debug("Lambda container %s: S3 bucket hosts not updated: %s", container.id, exc)


def refresh_s3_bucket_hosts() -> None:
    with _s3_hosts_lock:
        if not _s3_hosts_containers:
            return
        by_account: dict = {}
        for cid, (container, s3_host, account_id) in list(_s3_hosts_containers.items()):
            if account_id not in by_account:
                by_account[account_id] = _s3_vhost_buckets(account_id)
            try:
                _write_s3_bucket_hosts(container, s3_host, by_account[account_id])
            except Exception as exc:
                if "No such container" in str(exc) or "is not running" in str(exc):
                    _s3_hosts_containers.pop(cid, None)
                else:
                    logger.debug("Lambda container %s: S3 bucket hosts not updated: %s", cid, exc)


def _spawn_lambda_container_impl(config: dict, code_zip: bytes | None,
                                 _pin_platform: bool):
    """Create and start a Lambda container for the given config.

    A function that explicitly declared an architecture is pinned to it — but
    only best-effort: a host that cannot run the declared platform (no qemu or
    Rosetta for the emulation) logs the mismatch and retries on the host's own
    architecture instead of failing an invoke that worked before the pin
    existed. `_pin_platform=False` is that retry.

    Returns (container, tmpdir). The caller is responsible for pool registration
    and for `_kill_pool_entry` on cleanup (tmpdir is None for Image-type).

    Handles both Zip and Image PackageType, provided runtimes (bootstrap), Lambda
    Layers (Zip only), DinD (docker cp), LAMBDA_DOCKER_NETWORK, ImageConfig
    overrides (EntryPoint/Command/WorkingDirectory), and AWS_ENDPOINT_URL.
    """
    client = _get_docker_client()
    if client is None:
        raise RuntimeError("Docker daemon unreachable")

    package_type = config.get("PackageType", "Zip")
    runtime = config.get("Runtime", "python3.12")
    handler = config.get("Handler", "index.handler")
    timeout = int(config.get("Timeout", 30 if package_type == "Image" else 3))
    env_vars = _runtime_env_vars(config)
    image_config = ((config.get("ImageConfigResponse") or {}).get("ImageConfig")
                    or config.get("ImageConfig") or {})

    if package_type == "Image":
        image = config.get("ImageUri", "")
        if not image:
            raise ValueError("Image PackageType requires ImageUri")
        is_provided = False
        layers_list = []
    else:
        image = _docker_image_for_runtime(runtime)
        if image is None:
            raise ValueError(f"No Docker image available for runtime '{runtime}'")
        is_provided = runtime.startswith("provided")
        layers_list = config.get("Layers", []) or []

    tmpdir = None
    code_dir = None
    layers_dirs: list[str] = []

    if package_type == "Zip":
        if not code_zip:
            raise ValueError("Zip PackageType requires code_zip bytes")
        code_dir = _docker_extracted_dir(code_zip, "code")
        for layer_ref in layers_list:
            layer_zip = _resolve_layer_zip(layer_ref)
            if not layer_zip:
                continue
            layers_dirs.append(_docker_extracted_dir(layer_zip, "layer"))

    image_runtime = package_type == "Image" and not config.get("_ms_runtime_api")

    # Shared environment
    container_env: dict[str, str] = {
        "AWS_DEFAULT_REGION": get_region(),
        "AWS_REGION": get_region(),
        "AWS_LAMBDA_FUNCTION_NAME": config["FunctionName"],
        "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": str(config.get("MemorySize", 128)),
        "AWS_LAMBDA_FUNCTION_VERSION": config.get("Version", "$LATEST"),
        "AWS_LAMBDA_LOG_STREAM_NAME": new_uuid(),
        "_LAMBDA_FUNCTION_ARN": config.get("FunctionArn", ""),
        "_LAMBDA_TIMEOUT": str(timeout),
        # AWS RIE uses this name and otherwise limits invocations to 300s.
        "AWS_LAMBDA_FUNCTION_TIMEOUT": str(timeout),
    }
    container_env.update(execution_credentials(config))
    if image_runtime:
        container_env.update({
            "AWS_ACCOUNT_ID": get_account_id(),
            "AWS_LAMBDA_INITIALIZATION_TYPE": "on-demand",
            "AWS_LAMBDA_LOG_GROUP_NAME": (config.get("LoggingConfig") or {}).get("LogGroup")
            or f"/aws/lambda/{config['FunctionName']}",
        })
    if is_provided or image_runtime:
        container_env["LAMBDA_TASK_ROOT"] = "/var/task"
    container_env["_HANDLER"] = handler
    # Layers are merged into /opt directly (see the spawn below), so the docker
    # RIE finds them on the standard /opt search paths (/opt/python, /opt/lib,
    # /opt/bin) — no _LAMBDA_LAYERS_DIRS shim here (the official RIE bootstrap
    # ignores it anyway).
    container_env.update(env_vars)
    container_env.setdefault(HOST_PREFIX_ENV, "true")
    # Per-invocation durable-execution overlay (no-op when the call isn't
    # inside a durable function).
    container_env.update(_durable_env_overlay())
    # Recursive-loop depth of the invocation that cold-started this container.
    # Same staleness-on-reuse caveat as the durable overlay above: the pool
    # hands the container to later invocations without re-baking its env. And
    # unlike the warm/local executors, nothing inside an RIE container stamps
    # this onto outgoing calls — ministack owns no bootstrap in there — so a
    # docker-executor function's nested Invoke arrives without lineage unless
    # the function forwards the variable itself.
    container_env[INVOKE_DEPTH_ENV] = str(_invoke_depth.get())
    # NOTE: X-Ray active tracing is NOT supported in the docker RIE
    # executor. AWS RIE explicitly does not implement X-Ray
    # (https://github.com/aws/aws-lambda-runtime-interface-emulator —
    # "The component does not support X-ray and other Lambda integrations
    # locally") and the RIE container is pooled and reused, so baking
    # ``_X_AMZN_TRACE_ID`` into ``container_env`` here would be stale on
    # every reuse anyway. Functions that need X-Ray must use the warm
    # Python/Node executor (default for those runtimes), the provided
    # runtime, or the local subprocess executor.
    if not image_runtime and (config.get("TracingConfig") or {}).get("Mode") == "Active":
        logger.warning(
            "Lambda %s: TracingConfig.Mode=Active is not supported in the "
            "docker RIE executor (AWS RIE limitation). _X_AMZN_TRACE_ID will "
            "not be set in the runtime. Set LAMBDA_EXECUTOR= (empty) to use "
            "the warm worker, which supports X-Ray.",
            config.get("FunctionName", "?"),
        )
    # AWS_ENDPOINT_URL set *after* function env so it always points at ministack.
    # Replace localhost/127.0.0.1 with host.docker.internal so the container
    # can reach the host where ministack is running.
    endpoint = _normalize_endpoint_url(os.environ.get("AWS_ENDPOINT_URL", ""))
    if not endpoint:
        endpoint = _normalize_endpoint_url(env_vars.get("AWS_ENDPOINT_URL", ""))
    if not endpoint:
        endpoint = _normalize_endpoint_url(env_vars.get("LOCALSTACK_HOSTNAME", ""))
    if not endpoint:
        from ministack.core import tls as _tls

        port = os.environ.get("GATEWAY_PORT", os.environ.get("EDGE_PORT", "4566"))
        scheme = "https" if _tls.use_ssl_enabled() else "http"
        endpoint = f"{scheme}://host.docker.internal:{port}"
    else:
        # Rewrite localhost/127.0.0.1 → host.docker.internal for container access
        endpoint = _rewrite_host_for_container(endpoint)
    container_env["AWS_ENDPOINT_URL"] = endpoint
    if config.get("_ms_runtime_api"):
        # ContainerWorker: the runtime talks to MiniStack's Runtime API, not RIE, and inits as SnapStart does.
        api_host = urlparse(endpoint).hostname if _running_in_container() else "host.docker.internal"
        container_env["AWS_LAMBDA_RUNTIME_API"] = f"{api_host}:{config['_ms_runtime_api']}"
        container_env["AWS_LAMBDA_INITIALIZATION_TYPE"] = "snap-start"
    # The host MiniStack advertises for itself (custom-resource ResponseURLs
    # carry it); the Node shim downgrades https to http for it.
    advertised_host = os.environ.get("MINISTACK_HOST", "").split(":")[0]
    if advertised_host:
        container_env["_MS_GATEWAY_HOSTS"] = advertised_host

    # Mounts (Zip only — Image bakes code in). Layers are NEVER bind-mounted:
    # AWS merges every layer's contents into /opt (so /opt/python, /opt/lib,
    # /opt/bin land on the runtime's standard search paths). Bind-mounting each
    # layer to /opt/layer_N puts the code where the RIE bootstrap can't see it
    # (it searches /opt/python, not /opt/layer_N), which is issue #888. So
    # layers always go in via docker cp merged into /opt, below.
    _use_docker_cp = False
    _cp_layers = bool(layers_dirs)
    mounts: list = []
    if package_type == "Zip":
        if _running_in_container():
            # DinD: the host Docker daemon can't see our tmpfs, so populate the
            # runtime container's /var/task (and /var/runtime for provided) via
            # docker cp after create. This supersedes the legacy
            # LAMBDA_REMOTE_DOCKER_VOLUME_MOUNT named-volume mount, which is now
            # a deprecated no-op: it mounted the volume name as a bind path,
            # which Docker rejects with "mount path must be absolute" (#1205).
            _use_docker_cp = True
        else:
            mounts.append(docker_lib.types.Mount("/var/task", code_dir, type="bind", read_only=True))
            if is_provided:
                mounts.append(docker_lib.types.Mount("/var/runtime", code_dir, type="bind", read_only=True))

    # CMD / EntryPoint
    run_kwargs: dict = {
        "image": image,
        "environment": container_env,
        "detach": True,
        "stdin_open": False,
        "labels": container_reaper.own_labels("lambda"),
    }
    # The function's MemorySize is the container's memory, with no swap on top (AWS's sandbox has none).
    memory = f"{int(config.get('MemorySize') or 128)}m"
    run_kwargs["mem_limit"] = run_kwargs["memswap_limit"] = memory
    if package_type == "Image":
        # User image brings its own entrypoint. ImageConfig can override.
        if image_config.get("EntryPoint"):
            run_kwargs["entrypoint"] = image_config["EntryPoint"]
        if image_config.get("Command"):
            run_kwargs["command"] = image_config["Command"]
        if image_config.get("WorkingDirectory"):
            run_kwargs["working_dir"] = image_config["WorkingDirectory"]
    else:
        # Zip: RIE expects handler as CMD (or "bootstrap" for provided)
        run_kwargs["command"] = ["bootstrap"] if is_provided else [handler]
        # The RIE inside the official images hardcodes
        # arn:aws:lambda:us-east-1:012345678912:function:{name} as the
        # context's invoked_function_arn — account AND region, no override —
        # so a handler that self-registers its own ARN (the textbook
        # ``context.invoked_function_arn`` pattern) stores a scope where
        # nothing exists. For the runtimes whose code dir we own, run the
        # handler through a shim that overwrites the context ARN with the
        # control-plane FunctionArn (already in ``_LAMBDA_FUNCTION_ARN``)
        # before user code sees it. ``provided`` bootstraps and Image-type
        # functions own their code path end-to-end and cannot be shimmed.
        shim_cmd = _write_context_arn_shim(code_dir, runtime, handler)
        if shim_cmd:
            container_env["_MS_REAL_HANDLER"] = handler
            run_kwargs["command"] = [shim_cmd]
            if runtime.startswith("python"):
                container_env["_MS_INIT_PROBE"] = secrets.token_hex(16)

    trust_copies = [] if _running_in_container() else None
    _wire_cognito_issuer_host(run_kwargs, container_env, mounts, runtime, trust_copies)

    if mounts:
        run_kwargs["mounts"] = mounts
    network = _lambda_network(client)
    if network:
        run_kwargs["network"] = network
    elif not image_runtime:
        # The runtime is reached on its network address when there is one; otherwise on loopback only.
        run_kwargs["ports"] = {"8080/tcp": ("127.0.0.1", None)}

    # AWS runs a function on the architecture it declares. Docker otherwise
    # picks the host's, so an arm64 function on an x86_64 host quietly ran as
    # x86_64 — fine until a layer carries a native wheel, at which point the
    # handler dies at import naming the library rather than the mismatch
    # ("no pq wrapper available" from psycopg, for instance). Set it before the
    # flags merge so an explicit --platform in LAMBDA_DOCKER_FLAGS still wins.
    # Only a function whose creator explicitly chose an architecture is pinned:
    # every stored record carries the x86_64 default, and pinning that onto
    # functions that never declared one would break arm64 hosts without a
    # binfmt handler that ran those functions natively before.
    docker_platform = _declared_docker_platform(config) if _pin_platform else None
    if docker_platform in _unrunnable_docker_platforms:
        logger.debug("Lambda %s declares %s, which this host cannot run; using the host architecture",
                     config.get("FunctionName"), docker_platform)
        docker_platform = None
    # An explicit --platform in LAMBDA_DOCKER_FLAGS wins over the declaration and never falls back.
    flag_platform = _parse_docker_flags(LAMBDA_DOCKER_FLAGS).get("platform") if LAMBDA_DOCKER_FLAGS else None
    docker_platform = flag_platform or docker_platform
    docker_arch = docker_platform.rsplit("/", 1)[1] if docker_platform else None
    if docker_platform:
        run_kwargs["platform"] = docker_platform

    def _platform_fallback(reason):
        """The declared platform cannot run here: log it, run on the host's (only an exec format error is remembered)."""
        if flag_platform:
            raise RuntimeError(f"LAMBDA_DOCKER_FLAGS --platform {flag_platform} cannot run here: {reason}")
        if _ENTRYPOINT_EXEC_FORMAT_ERROR in reason:
            _unrunnable_docker_platforms.add(docker_platform)
        logger.warning(
            "Lambda %s declares %s but this host cannot run it (%s); "
            "running on the host architecture instead until MiniStack is reset "
            "or restarted. Install a binfmt/qemu handler (or Rosetta) for real "
            "cross-architecture execution.",
            config.get("FunctionName"), docker_platform, reason)
        return _spawn_lambda_container(config, code_zip, _pin_platform=False)

    # Apply LAMBDA_DOCKER_FLAGS — merge parsed kwargs into run_kwargs
    if LAMBDA_DOCKER_FLAGS:
        df_kwargs = _parse_docker_flags(LAMBDA_DOCKER_FLAGS)
        df_env = df_kwargs.pop("environment", {})
        if df_env:
            container_env.update(df_env)
        df_mounts = df_kwargs.pop("mounts", [])
        if df_mounts:
            run_kwargs.setdefault("mounts", []).extend(df_mounts)
        run_kwargs.update(df_kwargs)

    # `host.docker.internal` only resolves out of the box on Docker Desktop
    # (macOS/Windows). On a native Linux engine the name is undefined inside
    # containers unless it is mapped to the special `host-gateway` address, so
    # every nested SDK call a handler makes against AWS_ENDPOINT_URL dies on
    # DNS before reaching this server. Map it whenever the container is pointed
    # at that name, as the ECS and EKS container paths already do. After the
    # flags merge, and setdefault twice over, so an explicit
    # `--add-host host.docker.internal:...` in LAMBDA_DOCKER_FLAGS still wins.
    if "host.docker.internal" in endpoint or "host.docker.internal" in container_env.get("AWS_LAMBDA_RUNTIME_API", ""):
        run_kwargs.setdefault("extra_hosts", {}).setdefault(
            "host.docker.internal", "host-gateway"
        )
    s3_host, s3_buckets = _plumb_s3_regional_endpoint(run_kwargs, container_env, env_vars, endpoint)

    from ministack.services import ecr
    if package_type == "Image" and ecr._held_image(image) is not None:
        # An image in this MiniStack's ECR is loaded from it, never pulled from the real registry.
        architecture = docker_arch or _host_docker_arch(client)
        held = ecr.load_held_image(client, image, architecture)
        if held is None:
            reason = f"{image}: not found in this MiniStack's ECR for linux/{architecture}"
            if docker_platform:
                return _platform_fallback(reason)
            raise RuntimeError(f"Failed to pull image {reason}")
        image = run_kwargs["image"] = held

    # Pull the image on first use (both Zip RIE images and user Image types)
    try:
        local_image = client.images.get(image)
        # A cached image of the wrong architecture is as unusable as no image:
        # docker refuses to start it, and without this check the refusal arrives
        # as an opaque run error rather than a pull. Only checked when the
        # function pinned a platform — with no declaration any cached image is
        # the host's, which is what will run.
        if docker_arch and local_image.attrs.get("Architecture") not in (None, docker_arch):
            raise docker_lib.errors.ImageNotFound("cached image is the wrong architecture")
        # An undeclared function runs on the host's platform, but the tag may hold another
        # architecture's image, pulled for a function that declared one: get the host's back.
        host_arch = None if docker_platform else _host_docker_arch(client)
        if host_arch and local_image.attrs.get("Architecture") not in (None, host_arch):
            try:
                client.images.pull(image, platform=f"linux/{host_arch}")
                run_kwargs["platform"] = f"linux/{host_arch}"
            except Exception as exc:
                logger.info("Lambda image %s is %s and the host's could not be pulled (%s); running it as is",
                            image, local_image.attrs.get("Architecture"), exc)
    except docker_lib.errors.ImageNotFound:
        logger.info("Pulling Lambda image: %s (%s)", image, docker_platform or "host platform")
        try:
            client.images.pull(image, platform=docker_platform)
        except Exception as exc:
            if docker_platform and not _is_docker_transport_error(exc):
                return _platform_fallback(f"pull failed: {exc}")
            raise RuntimeError(f"Failed to pull image {image}: {exc}")

    runtime_api = None
    if image_runtime:
        bind_host, api_host = _runtime_api_address(client, network)
        # Desktop forwards every container through loopback. Require a private Host
        # alias there because the peer address no longer identifies the container.
        alias = f"runtime-{new_uuid()}" if bind_host == "127.0.0.1" else None
        if alias:
            api_host = alias
        if api_host != bind_host:
            run_kwargs.setdefault("extra_hosts", {}).setdefault(api_host, "host-gateway")
        runtime_api = ContainerRuntimeAPI(bind_host, alias)
        container_env["AWS_LAMBDA_RUNTIME_API"] = f"{api_host}:{runtime_api.port}"

    def _close_runtime_api():
        if runtime_api is not None:
            runtime_api.close()

    # Always create then start, never containers.run(): run() creates the
    # container before starting it and drops the handle when start raises, so
    # a failed start (a daemon read timeout, say) would leave it behind.
    create_kwargs = {k: v for k, v in run_kwargs.items()
                     if k not in ("detach", "stdin_open")}
    try:
        try:
            container = client.containers.create(**create_kwargs)
        except Exception as exc:
            if not (code_dir and not _use_docker_cp and "bind source path does not exist" in str(exc)):
                raise
            # Docker Desktop can refuse a just-extracted directory for a few seconds: copy the code in instead.
            create_kwargs["mounts"] = [m for m in create_kwargs.get("mounts") or [] if m.get("Source") != code_dir]
            _use_docker_cp = True
            container = client.containers.create(**create_kwargs)
    except Exception as exc:
        _close_runtime_api()
        if docker_platform and not _is_docker_transport_error(exc):
            return _platform_fallback(f"container create failed: {exc}")
        raise
    try:
        if _use_docker_cp or _cp_layers or trust_copies:
            # Code: cp'd only in DinD mode (otherwise it's bind-mounted above).
            if _use_docker_cp:
                _docker_cp_dir(container, code_dir, "/var/task")
                if is_provided:
                    _docker_cp_dir(container, code_dir, "/var/runtime")
            # Layers: merge each layer's contents directly into /opt, exactly as
            # AWS does — so /opt/python, /opt/lib, /opt/bin land on the runtime's
            # standard search paths and the RIE bootstrap finds them with no
            # shims. arcname="." so the tar carries ./python/... (not
            # ./layer_N/...); later layers overlay earlier ones, matching AWS
            # layer ordering. Fixes issue #888.
            for ld in layers_dirs:
                _docker_cp_dir(container, ld, "/opt", arcname=".")
            for target, source in trust_copies or ():
                _docker_cp_file(container, source, target)
        container.start()
        if runtime_api is not None:
            if runtime_api.bind_host == "127.0.0.1":
                runtime_api.allow({"127.0.0.1"})
            else:
                container.reload()
                networks = (container.attrs.get("NetworkSettings") or {}).get("Networks") or {}
                runtime_api.allow({n["IPAddress"] for n in networks.values() if isinstance(n.get("IPAddress"), str)})
        if s3_host:
            _register_s3_hosts_container(container, s3_host, s3_buckets)
    except Exception as exc:
        try:
            container.remove(force=True, v=True)
        except Exception as rm_exc:
            logger.warning("Lambda %s: could not remove container %s after a failed start: %s",
                           config.get("FunctionName"), getattr(container, "id", "?"), rm_exc)
        _close_runtime_api()
        if docker_platform and not _is_docker_transport_error(exc):
            return _platform_fallback(f"container start failed: {exc}")
        raise

    if docker_platform:
        # A host with no emulation handler starts the container fine and its
        # entrypoint dies instantly with an exec-format error — docker raises
        # nothing, and without this check the failure surfaces later as an
        # opaque invoke timeout. An immediate exit while pinned means the host
        # cannot run the declared platform: fall back to the host's.
        time.sleep(0.25)
        try:
            container.reload()
            died = container.status == "exited"
        except Exception:
            died = False
        if died:
            try:
                tail = container.logs(tail=5).decode(errors="replace").strip()
            except Exception:
                tail = ""
            try:
                container.remove(force=True, v=True)
            except Exception:
                pass
            _close_runtime_api()
            return _platform_fallback(
                f"container exited immediately: {tail or 'no output'}")

    if runtime_api is not None:
        _image_runtime_apis[container.id] = runtime_api
    return container, tmpdir


def _execute_function_docker(func: dict, event: dict, request_id: str) -> dict:
    """Pool warm containers serving Zip via RIE and Image via the Runtime API."""
    config = func.get("config") or func
    package_type = config.get("PackageType", "Zip")
    runtime = config.get("Runtime", "python3.12")

    # Docker availability. Image-type always hard-fails when Docker is absent
    # (there's no meaningful fallback). For Zip, strict mode hard-fails too;
    # permissive mode falls back to the in-process executors.
    if not _docker_available:
        if package_type == "Image" or LAMBDA_STRICT:
            return _service_error_response(
                "MiniStack could not run the function: Docker is required and the docker SDK is not installed")
        if runtime.startswith(("python", "nodejs")):
            logger.warning("docker SDK unavailable - falling back to warm executor")
            return _execute_function_warm(func, event, request_id)
        logger.warning("docker SDK unavailable - falling back to local subprocess")
        return _execute_function_local(func, event, request_id)

    if _get_docker_client() is None:
        if package_type == "Image" or LAMBDA_STRICT:
            return _service_error_response(
                "MiniStack could not run the function: cannot connect to the Docker daemon")
        logger.warning("Docker daemon unreachable – falling back")
        if runtime.startswith(("python", "nodejs")):
            return _execute_function_warm(func, event, request_id)
        return _execute_function_local(func, event, request_id)

    # Zip needs code (Image brings it in the image)
    code_zip = func.get("code_zip")
    if package_type == "Zip" and not code_zip:
        return {"body": {"statusCode": 200, "body": "Mock response - no code deployed"}}

    if package_type != "Image" and _docker_image_for_runtime(runtime) is None:
        return _service_error_response(f"MiniStack has no container image for runtime {runtime}")

    fn_name = config["FunctionName"]
    timeout = int(config.get("Timeout", 30 if package_type == "Image" else 3))
    # ReservedConcurrentExecutions — explicit cap, else unbounded (matching AWS
    # "function can use the full account pool" default).
    reserved = func.get("concurrency")
    if isinstance(reserved, dict):
        reserved = reserved.get("ReservedConcurrentExecutions")
    # None = unbounded per-function; 0 disables the function (throttle-all).
    max_conc = None if reserved is None else int(reserved)

    _ensure_reaper_thread()
    key = _warm_pool_key(fn_name, config)

    # Acquire or spawn. The only wait loop is for account-cap contention; a
    # function-cap rejection throttles immediately (matching real AWS behaviour
    # — AWS returns 429 on burst, doesn't queue).
    entry = None
    wait_deadline = time.time() + 5  # only used if blocked by account cap
    while True:
        entry, reason = _pool_acquire(key, max_conc)
        if entry is not None:
            break
        if reason == "spawn":
            try:
                container, tmpdir = _spawn_lambda_container(config, code_zip)
            except Exception as exc:
                logger.error("Lambda %s spawn error: %s", fn_name, exc)
                return _service_error_response(f"MiniStack could not start the function's container: {exc}")
            entry = _pool_register(key, container, tmpdir)
            logger.info("Lambda %s: cold-start container added to pool", fn_name)
            break
        if reason == "func_cap":
            return _throttle_response(
                reason_code="ReservedFunctionConcurrentInvocationLimitExceeded",
                msg=f"Rate Exceeded: function {fn_name} at ReservedConcurrentExecutions={max_conc}",
            )
        # acct_cap: the account-level soft limit may free up as other invocations
        # complete, so wait briefly before throttling.
        if time.time() >= wait_deadline:
            return _throttle_response(
                reason_code="ConcurrentInvocationLimitExceeded",
                msg=f"Rate Exceeded: account concurrency cap {_ACCOUNT_CONCURRENCY_CAP} reached",
            )
        time.sleep(0.05)

    try:
        runtime_api = _image_runtime_apis.get(getattr(entry["container"], "id", None))
        if runtime_api is not None:
            result = _invoke_runtime_api(entry["container"], runtime_api, event, timeout, request_id, config)
        else:
            result = _invoke_rie(entry["container"], event, timeout, request_id)
        # `timeout` is _invoke_rie's internal signal to this function; pop it so
        # only the caller-facing keys survive into the invoke response.
        if result.pop("timeout", False):
            # Task timed out: AWS terminates the execution environment. Ours
            # still has the handler running inside the RIE, so returning the
            # container to the pool would queue the next invocation behind a
            # zombie handler. Recycle it — off the response path, because the
            # stop (SIGTERM grace + SIGKILL) takes seconds and the caller
            # should see the timeout at the timeout mark, as on AWS.
            threading.Thread(
                target=_pool_remove, args=(entry,), daemon=True,
                name="ministack-lambda-timeout-reaper",
            ).start()
            entry = None
        elif result.pop("init_error", False) or (result.get("error") and not _is_container_running(entry["container"])):
            # A failed initialization or a dead runtime needs a fresh environment.
            _pool_remove(entry)
            entry = None
        return result
    except Exception as exc:
        msg = str(exc).lower()
        logger.error("Lambda %s invocation error: %s", fn_name, exc)
        _pool_remove(entry)
        entry = None
        if "timed out" in msg or "read timed out" in msg:
            return {"body": {"errorMessage": f"Task timed out after {timeout}.00 seconds",
                             "errorType": "Sandbox.Timedout"}, "error": True, "log": ""}
        return _service_error_response(f"MiniStack could not invoke the function's container: {exc}")
    finally:
        if entry is not None:
            _pool_release(entry)


# ---------------------------------------------------------------------------
# Function execution (subprocess, stdin-piped, no string interpolation)
# ---------------------------------------------------------------------------


def _probe_peak_memory_mb(func: dict) -> int:
    """Best-effort peak RSS in MB for the last invocation.

    - Docker path: read the most-recently-cached pool entry's container stats
      (`memory_stats.max_usage` on Linux; `memory_stats.usage` as fallback).
    - Non-docker paths: use `resource.getrusage(RUSAGE_CHILDREN).ru_maxrss`.
      On Linux ru_maxrss is in KB, on macOS in bytes — normalise.
    - Returns 0 if nothing available (matches AWS's fallback when metrics
      aren't collected).
    """
    try:
        # Docker path — try to fetch stats from the warm-pool container that
        # just served this invocation. The pool key is derived the same way
        # as in _warm_pool_key so we don't need to track per-invocation state.
        config = func.get("config") or func
        fn_name = config.get("FunctionName", "")
        key = _warm_pool_key(fn_name, config)
        entries = _warm_pool.get(key) or []
        if entries:
            container = entries[-1].get("container")
            if container is not None and _docker_available:
                try:
                    stats = container.stats(stream=False, one_shot=True)
                    mem = stats.get("memory_stats", {}) or {}
                    peak = mem.get("max_usage") or mem.get("usage") or 0
                    if peak:
                        return int(peak / (1024 * 1024))
                except Exception:
                    pass
    except Exception:
        pass
    # Non-docker fallback
    try:
        import resource
        ru = resource.getrusage(resource.RUSAGE_CHILDREN)
        # macOS: bytes; Linux: KB. Normalise by sniffing sys.platform.
        import sys
        if sys.platform == "darwin":
            return int(ru.ru_maxrss / (1024 * 1024))
        return int(ru.ru_maxrss / 1024)
    except Exception:
        return 0


def _platform_log_lines(func: dict, request_id: str, log_text: str, duration_ms: int,
                        log_source: str | None) -> list[str]:
    """The invocation's log as AWS writes it: the handler output between START, and END and REPORT."""
    config = func.get("config") or func
    start = f"START RequestId: {request_id} Version: {config.get('Version', '$LATEST')}"
    end = f"END RequestId: {request_id}"

    def _report():
        return (f"REPORT RequestId: {request_id}\tDuration: {duration_ms} ms\t"
                f"Billed Duration: {duration_ms} ms\tMemory Size: "
                f"{config.get('MemorySize', 128)} MB\tMax Memory Used: {_probe_peak_memory_mb(func)} MB")

    if log_source == "rie" and log_text:
        lines = log_text.splitlines()
        # RIE prints START on every invoke but no END/REPORT when init or the invoke fails (502).
        if not any(line.startswith(f"START RequestId: {request_id}") for line in lines):
            lines.insert(0, start)
        if not any(line.startswith(end) for line in lines):
            lines.append(end)
        if not any(line.startswith(f"REPORT RequestId: {request_id}") for line in lines):
            lines.append(_report())
        return lines
    return [start, *(log_text.splitlines() if log_text else []), end, _report()]


def _emit_lambda_logs(func: dict, request_id: str, log_text: str,
                      error: bool, duration_ms: int, *, log_source: str | None = None,
                      lines: list[str] | None = None) -> None:
    """Write handler output to CloudWatch Logs under /aws/lambda/{name}, matching AWS.

    - Log group `/aws/lambda/{FunctionName}` is auto-created on first write.
    - Stream name follows AWS's format: `{yyyy}/{mm}/{dd}/[{qualifier}]{uuid}`.
    - RIE output already contains platform lines; other executors get a wrapper.
    - Empty RIE output falls back to the synthetic wrapper so logs remain visible.
    Best-effort: a failure to write logs must never break the invocation.
    """
    try:
        from ministack.services import cloudwatch_logs as _cwl
        config = func.get("config") or func
        fn_name = config.get("FunctionName", "unknown")
        qualifier = config.get("Version", "$LATEST")
        # Honor LoggingConfig.LogGroup (advanced logging controls) so logs land
        # in a caller-specified / shared log group, matching AWS. Falls back to
        # the default per-function group when unset (#895).
        logging_cfg = config.get("LoggingConfig") or {}
        group_name = logging_cfg.get("LogGroup") or f"/aws/lambda/{fn_name}"
        now = datetime.now(timezone.utc)
        stream_name = f"{now.year:04d}/{now.month:02d}/{now.day:02d}/[{qualifier}]{new_uuid().replace('-', '')}"
        now_ms = int(time.time() * 1000)

        if group_name not in _cwl._log_groups:
            _cwl._log_groups[group_name] = {
                "arn": _cwl._make_group_arn(group_name),
                "creationTime": now_ms,
                "retentionInDays": None,
                "tags": {},
                "subscriptionFilters": {},
                "streams": {},
            }
        group = _cwl._log_groups[group_name]
        if stream_name not in group["streams"]:
            group["streams"][stream_name] = {
                "events": [],
                "uploadSequenceToken": "1",
                "creationTime": now_ms,
                "firstEventTimestamp": None,
                "lastEventTimestamp": None,
                "lastIngestionTime": None,
            }
        stream = group["streams"][stream_name]
        lines = lines or _platform_log_lines(func, request_id, log_text, duration_ms, log_source)
        _cwl._append_log_events(stream, [
            {"timestamp": now_ms, "message": line, "ingestionTime": now_ms}
            for line in lines
        ])
        # Forward to any subscription filters on this group (e.g. Lambda log
        # processor pattern), matching AWS (#896).
        _cwl._fanout_to_subscription_filters(
            group_name, stream_name,
            [{"timestamp": now_ms, "message": line} for line in lines])
    except Exception as exc:
        logger.debug("CW Logs emit failed for %s: %s", func.get("config", {}).get("FunctionName"), exc)


# ---------------------------------------------------------------------------
# Concurrency accounting — executor-agnostic
# ---------------------------------------------------------------------------
#
# AWS model: concurrent invocations of a function each occupy one unit of
# concurrency. ReservedConcurrentExecutions caps a single function; the account
# limit caps every function together. Neither queues — at the limit AWS returns
# ConcurrentInvocationLimitExceeded (429).
#
# This lives at _execute_function rather than in any executor's worker pool
# because MiniStack has six executors (warm subprocess, docker RIE, provided
# runtime, proxy, one-off subprocess, and the ESM/WebSocket path) and only some
# of them own a pool. Counting per pool undercounts every other path, so a
# mixed deployment would silently never hit the cap.
_inflight: dict[str, int] = {}
_inflight_total = 0
_inflight_lock = threading.Lock()


def _inflight_key(config: dict) -> str:
    try:
        account, region = _account_region_from_function_config(config)
    except Exception:
        account, region = get_account_id(), get_region()
    # Reserved concurrency is shared across all versions and aliases.
    return f"{account}:{region}:{config.get('FunctionName', '?')}"


def _reserved_concurrency(func: dict, config: dict) -> int | None:
    reserved = (func or {}).get("concurrency")
    if isinstance(reserved, dict):
        reserved = reserved.get("ReservedConcurrentExecutions")
    if reserved is None:
        reserved = config.get("ReservedConcurrentExecutions")
    return None if reserved is None else int(reserved)


def _acquire_execution_slot(func: dict, config: dict):
    """Reserve one unit of concurrency, or None when a cap is reached.

    Never blocks. Waiting for a unit held by your own caller is precisely the
    deadlock this module exists to avoid: a handler that invokes itself would
    wait forever on its own slot.

    ``ReservedConcurrentExecutions`` is stored as a bare int on the *function
    record* under "concurrency" (see _get_function_response), not on the config,
    so both are consulted rather than assuming either shape.
    """
    global _inflight_total
    reserved = _reserved_concurrency(func, config)
    key = _inflight_key(config)
    with _inflight_lock:
        if reserved is not None and _inflight.get(key, 0) >= reserved:
            return None, "function"
        if _ACCOUNT_CONCURRENCY_CAP > 0 and _inflight_total >= _ACCOUNT_CONCURRENCY_CAP:
            return None, "account"
        _inflight[key] = _inflight.get(key, 0) + 1
        _inflight_total += 1
    return key, None


def _release_execution_slot(key: str) -> None:
    global _inflight_total
    if key is None:
        return
    with _inflight_lock:
        remaining = _inflight.get(key, 0) - 1
        if remaining > 0:
            _inflight[key] = remaining
        else:
            _inflight.pop(key, None)
        _inflight_total = max(0, _inflight_total - 1)


def executions_in_flight() -> tuple[int, dict]:
    """(total, per-function) invocations currently executing, any executor."""
    with _inflight_lock:
        return _inflight_total, dict(_inflight)


def _execute_function(func: dict, event: dict, request_id: str | None = None) -> dict:
    """Dispatch an invocation to the right executor and emit CloudWatch Logs.

    - Image PackageType uses the Docker pool with a per-container Runtime API.
    - LAMBDA_EXECUTOR=docker routes Zip functions through the same pool.
    - provided runtimes use the in-process Runtime API (Go/Rust binaries).
    - python/nodejs use the subprocess warm worker pool.
    - Anything else falls back to a one-off subprocess.

    Every invocation — regardless of executor — writes a START/body/END/REPORT
    sequence to `/aws/lambda/{FunctionName}`, matching AWS's log shape so
    Metric Filters, subscription filters, and CloudWatch alarms all work.
    """
    config = func.get("config") or func
    if _function_config_scope_mismatch(config):
        # Re-entered below under the right scope; counting here would double-book
        # the slot for a single invocation.
        return _run_with_function_config_scope(config, _execute_function, func, event, request_id)

    # One invocation identity for the context, Runtime API and platform logs.
    request_id = request_id or new_uuid()
    started = time.time()

    # Concurrency is accounted here, the one point every executor passes
    # through, so warm / docker / provided / proxy / one-off all draw on the
    # same denominator. Accounting inside an executor's own worker pool would
    # only ever see that executor's share.
    slot, limit = _acquire_execution_slot(func, config)
    if slot is None:
        fn_name = config.get("FunctionName", "unknown")
        _emit_lambda_metrics(fn_name, duration_ms=0.0, error=False, throttle=True)
        # AWS models exactly one throttle shape for Invoke —
        # TooManyRequestsException with a Reason distinguishing the function
        # limit from the account limit. Anything else is a code string AWS does
        # not use, which boto3 surfaces as a bare ClientError that
        # `except lambda.exceptions.TooManyRequestsException` will not catch.
        if limit == "function":
            return _throttle_response(
                reason_code="ReservedFunctionConcurrentInvocationLimitExceeded",
                msg=f"Rate Exceeded: function {fn_name} at ReservedConcurrentExecutions",
            )
        return _throttle_response(
            reason_code="ConcurrentInvocationLimitExceeded",
            msg=f"Rate Exceeded: account concurrency cap {_ACCOUNT_CONCURRENCY_CAP} reached",
        )
    try:
        return _execute_function_dispatch(func, config, event, request_id, started)
    finally:
        _release_execution_slot(slot)


def _execute_function_dispatch(func: dict, config: dict, event: dict,
                               request_id: str, started: float) -> dict:
    """Executor selection for a single accounted invocation."""

    # Proxy mode wins over every other executor: the function is bound to a
    # user-managed container, ministack only forwards the event.
    proxy_url = _proxy_url_for(config)
    if proxy_url:
        result = _execute_function_proxy(func, event, proxy_url, request_id)
    elif runs_snapstart_in_container(config) and _docker_available and _get_docker_client() is not None:
        result = _execute_function_provided_warm(func, event, request_id)
    elif LAMBDA_STRICT:
        result = _execute_function_docker(func, event, request_id)
    elif config.get("PackageType") == "Image" and config.get("ImageUri"):
        result = _execute_function_docker(func, event, request_id)
    elif LAMBDA_EXECUTOR == "docker":
        result = _execute_function_docker(func, event, request_id)
    else:
        runtime = config.get("Runtime", "python3.12")
        if runtime.startswith("provided"):
            # A durable invocation needs a per-call environment (the
            # DurableExecutionArn and CheckpointToken change every invoke) and a
            # pooled worker's env is fixed at spawn, so provided.* durable
            # invocations keep the one-shot executor. python and nodejs carry
            # that context in the event instead, which is why they can be pooled.
            if _durable_ctx.get():
                result = _execute_function_provided(func, event, request_id)
            else:
                result = _execute_function_provided_warm(func, event, request_id)
        elif runtime.startswith(("python", "nodejs")):
            # Durable invocations included: their per-call context rides in
            # the event, so the pooled worker can serve them.
            result = _execute_function_warm(func, event, request_id)
        else:
            # java*/dotnet*/ruby* need the real RIE image — there's no
            # in-process executor that can run JVM bytecode or .NET IL.
            result = _execute_function_docker(func, event, request_id)

    duration_ms = int((time.time() - started) * 1000)
    if isinstance(result, dict) and result.get("service_error"):
        return result  # the function never ran: no platform log lines
    if not isinstance(result, dict):
        _emit_lambda_logs(func, request_id, "", False, duration_ms)
        return result
    lines = _platform_log_lines(func, request_id, result.get("log", ""), duration_ms, result.get("log_source"))
    _emit_lambda_logs(func, request_id, result.get("log", ""), bool(result.get("error")), duration_ms,
                      log_source=result.get("log_source"), lines=lines)
    # LogType=Tail returns the same lines CloudWatch gets, START to REPORT (AWS capture).
    result["tail_log"] = "\n".join(lines) + "\n"
    return result


def lambda_execute_result_to_api_proxy_response(exec_result: dict) -> tuple[dict | None, str | None]:
    """Convert :func:`_execute_function` output into an API Gateway AWS_PROXY-shaped dict.

    Shared by REST (v1) and HTTP API (v2) execute paths so ``provided.*`` / Image
    Lambdas match ``lambda invoke`` instead of returning a canned mock.
    """
    if exec_result.get("throttle"):
        tb = exec_result.get("body") or {}
        body_str = json.dumps(tb) if isinstance(tb, dict) else str(tb)
        return {
            "statusCode": 429,
            "headers": {"Content-Type": "application/json"},
            "body": body_str,
        }, None

    if exec_result.get("error"):
        err_body = exec_result.get("body")
        if isinstance(err_body, dict) and "statusCode" in err_body:
            return err_body, None
        payload = json.dumps(err_body) if isinstance(err_body, dict) else str(err_body)
        return {
            "statusCode": 502,
            "headers": {"Content-Type": "application/json"},
            "body": payload,
        }, None

    payload = exec_result.get("body")
    if payload is None:
        return {"statusCode": 200, "body": ""}, None
    if isinstance(payload, dict) and "statusCode" in payload:
        return payload, None
    if isinstance(payload, (str, bytes)):
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8", errors="replace")
        stripped = payload.strip()
        if stripped.startswith("{"):
            try:
                obj = json.loads(stripped)
                if isinstance(obj, dict) and "statusCode" in obj:
                    return obj, None
            except json.JSONDecodeError:
                pass
        return {"statusCode": 200, "body": payload}, None
    return {"statusCode": 200, "body": json.dumps(payload, ensure_ascii=False)}, None


def _execute_function_proxy(func: dict, event: dict, url: str, request_id: str) -> dict:
    """Forward a Lambda invocation to a user-managed HTTP container.

    The container receives the Lambda event JSON as the request body and is
    expected to reply with the response JSON. Errors (timeout, connection
    refused, non-2xx, malformed JSON) are returned in Lambda's standard
    {"errorMessage", "errorType"} shape so async-invoke retry, DLQ,
    destinations, and CloudWatch error metrics behave the same as for any
    other executor.
    """
    config = func.get("config") or func
    func_name = config.get("FunctionName", "")
    timeout = int(config.get("Timeout") or 3)

    payload = json.dumps(event, ensure_ascii=False).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "X-Amzn-Lambda-Function-Name": func_name,
        "X-Amzn-Lambda-Function-Version": config.get("Version", "$LATEST"),
        "X-Amzn-Lambda-Function-Arn": config.get("FunctionArn", ""),
        "X-Amzn-Lambda-Request-Id": request_id,
        "X-Amzn-Lambda-Deadline-Ms": str(int((time.time() + timeout) * 1000)),
    }
    # X-Ray active tracing — pass the trace header to the proxy. The user's
    # container can translate it to ``_X_AMZN_TRACE_ID`` if their code reads
    # X-Ray traces. Proxy mode is by definition not a Lambda runtime
    # emulation, so this is best-effort header forwarding only.
    _xray_trace_id = _xray_trace_id_for_invocation(config)
    if _xray_trace_id:
        headers["X-Amzn-Trace-Id"] = _xray_trace_id
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body_bytes = resp.read()
            status = resp.getcode()
    except urllib.error.HTTPError as e:
        body_bytes = e.read() or b""
        status = e.code
    except (urllib.error.URLError, TimeoutError, socket.timeout) as e:
        is_timeout = isinstance(e, (TimeoutError, socket.timeout)) or (
            isinstance(e, urllib.error.URLError) and isinstance(e.reason, (TimeoutError, socket.timeout))
        )
        return {
            "body": {
                "errorMessage": f"Task timed out after {timeout}.00 seconds" if is_timeout
                else f"Proxy target {url} unreachable: {e}",
                "errorType": "Sandbox.Timedout" if is_timeout else "Runtime.HandlerError",
            },
            "error": True,
        }
    except Exception as e:  # pragma: no cover - defensive
        return {
            "body": {"errorMessage": str(e), "errorType": "Runtime.HandlerError"},
            "error": True,
        }

    if status < 200 or status >= 300:
        return {
            "body": {
                "errorMessage": f"Proxy target returned HTTP {status}: "
                                f"{body_bytes[:512].decode('utf-8', 'replace')}",
                "errorType": "Runtime.HandlerError",
            },
            "error": True,
        }

    text = body_bytes.decode("utf-8", "replace")
    if not text:
        return {"body": None}
    try:
        return {"body": json.loads(text)}
    except json.JSONDecodeError:
        return {"body": text, "raw_payload": True}


def _execute_function_warm(func: dict, event: dict, request_id: str) -> dict:
    """Execute a Lambda function using the warm worker pool (Python + Node.js)."""
    config = func.get("config") or func
    code_zip = func.get("code_zip")
    if not code_zip:
        return {"body": {"statusCode": 200, "body": "Mock response - no code deployed"}}

    func_name = config.get("FunctionName", "unknown")
    qualifier = config.get("Version", "$LATEST")
    # Concurrent invocations take separate execution environments, as on AWS.
    # ReservedConcurrentExecutions caps the function; the account cap is checked
    # across every function. Both report a throttle rather than queueing —
    # blocking for a free worker would deadlock a handler that invokes itself.
    # Concurrency (ReservedConcurrentExecutions / account cap) is already
    # accounted upstream in _execute_function, for every executor. What is left
    # here is purely the warm-subprocess resource ceiling.
    _ensure_reaper_thread()
    worker, reason = acquire_worker(func_name, config, code_zip, qualifier=qualifier)
    if worker is None and reason == "func_cap":
        return _throttle_response(
            reason_code="ReservedFunctionConcurrentInvocationLimitExceeded",
            msg=f"Rate Exceeded: function {func_name} warm-worker ceiling reached",
        )
    try:
        # Inject X-Ray trace header into the event so the worker bootstrap
        # can set ``_X_AMZN_TRACE_ID`` in os.environ before calling the
        # handler. Per-invocation, not bake-time, so it can't live in the
        # worker's spawn env.
        # The per-invocation values travel beside the payload, never inside
        # it: on AWS the trace header is a reserved environment variable that
        # "changes with each invocation", the request id is on the context
        # object, and the payload the handler receives is the caller's, of
        # whatever JSON type. A pooled worker's spawn environment is fixed, so
        # the values ride the envelope and the bootstrap applies them per call.
        result = worker.invoke(
            event,
            request_id,
            trace_id=_xray_trace_id_for_invocation(config),
            invoked_function_arn=config.get("FunctionArn", ""),
            depth=_invoke_depth.get(),
            durable=_durable_env_overlay(),
        )
        if result.get("status") == "ok":
            return {"body": result.get("result"), "log": result.get("log", "")}
        if result.get("service_error"):
            return _service_error_response(f"MiniStack's worker for the function failed: {result.get('error')}")
        if isinstance(result.get("payload"), dict):
            # The runtime's own error document, as AWS's runtime client posts it.
            return {"body": result["payload"], "error": True,
                    "log": "\n".join(filter(None, [result.get("log", ""), result.get("trace", "")]))}
        else:
            error_msg = result.get("error", "Unknown error")
            error_type = result.get("error_type") or "Runtime.HandlerError"
            if _RIE_TIMEOUT_TEXT_RE.fullmatch(error_msg):
                error_type = "Sandbox.Timedout"
            return {
                "body": {
                    "errorMessage": error_msg,
                    "errorType": error_type,
                },
                "error": True,
                "log": "\n".join(filter(None, [result.get("log", ""), result.get("trace", result.get("error", ""))])),
            }
    except Exception as e:
        logger.error("Warm worker execution error for %s: %s", func_name, e)
        invalidate_worker(func_name, qualifier=qualifier, account=get_account_id(), region=get_region())
        worker = None  # invalidate_worker already dropped it from the pool
        if isinstance(e, RuntimeExitError):
            return {"body": {"errorMessage": runtime_exit_message(request_id, e.reason), "errorType": e.error_type},
                    "error": True, "log": e.log}
        if isinstance(getattr(e, "payload", None), dict):
            return {"body": e.payload, "error": True, "log": ""}
        if getattr(e, "error_type", "") and not isinstance(e, LambdaServiceError):
            return {"body": {"errorMessage": str(e), "errorType": e.error_type}, "error": True, "log": ""}
        return _service_error_response(f"MiniStack's worker for the function failed: {e}")
    finally:
        release_worker(worker)


def _provided_worker_env(config: dict, code_dir: str, port: int) -> dict:
    """Build the process environment for a ``provided.*`` bootstrap binary.

    Shared by the one-shot executor and the warm ``ProvidedWorker`` so the two
    paths cannot drift. Per-invocation values (X-Ray trace ID) are deliberately
    absent: a reused environment cannot carry them in env, and the Runtime API
    has headers for exactly that. The one-shot executor adds its per-call
    overlays after calling this helper. Custom runtimes have no Python/Node
    shim to propagate MiniStack's per-call recursion depth; the one-shot path
    retains its legacy spawn-time depth overlay instead of freezing it here.
    """
    env_vars = _runtime_env_vars(config)
    proc_env = host_process_env()
    proc_env.update({
        "AWS_LAMBDA_RUNTIME_API": f"127.0.0.1:{port}",
        "AWS_DEFAULT_REGION": get_region(),
        "AWS_REGION": get_region(),
        "AWS_LAMBDA_FUNCTION_NAME": config.get("FunctionName", "unknown"),
        "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": str(config.get("MemorySize", 128)),
        "AWS_LAMBDA_FUNCTION_VERSION": config.get("Version", "$LATEST"),
        "AWS_LAMBDA_LOG_STREAM_NAME": new_uuid(),
        "LAMBDA_TASK_ROOT": code_dir,
        "_HANDLER": config.get("Handler", "bootstrap"),
    })
    proc_env.update(execution_credentials(config))
    proc_env.update(env_vars)
    proc_env.setdefault(HOST_PREFIX_ENV, "true")
    proc_env.update(_durable_env_overlay())
    # Override AWS_ENDPOINT_URL *after* function env vars so Lambda binaries
    # always call back to this MiniStack instance.
    endpoint = os.environ.get("AWS_ENDPOINT_URL", "")
    if not endpoint:
        hostname = os.environ.get("LOCALSTACK_HOSTNAME", "")
        if hostname:
            endpoint = _normalize_endpoint_url(hostname)
    if endpoint:
        proc_env["AWS_ENDPOINT_URL"] = endpoint
    return proc_env


def _execute_function_provided_warm(func: dict, event: dict,
                                    request_id: str) -> dict:
    """Execute a ``provided.*`` Lambda on a pooled, reused environment."""
    config = func.get("config") or func
    code_zip = func.get("code_zip")
    if not code_zip:
        return {"body": {"statusCode": 200, "body": "Mock response - no code deployed"}}

    func_name = config.get("FunctionName", "unknown")
    qualifier = config.get("Version", "$LATEST")
    _ensure_reaper_thread()
    worker, reason = acquire_worker(func_name, config, code_zip, qualifier=qualifier)
    if worker is None and reason == "func_cap":
        return _throttle_response(
            reason_code="ReservedFunctionConcurrentInvocationLimitExceeded",
            msg=f"Rate Exceeded: function {func_name} warm-worker ceiling reached",
        )
    try:
        # Invocation metadata belongs in Runtime API headers, not in the user
        # payload (which need not be a dict and may contain similarly named keys).
        result = worker.invoke(
            event, request_id,
            trace_id=_xray_trace_id_for_invocation(config),
            invoked_function_arn=config.get("FunctionArn", ""),
        )
        if result.get("status") == "ok":
            return {"body": result.get("result"), "log": result.get("log", "")}
        payload = result.get("error_payload")
        if isinstance(payload, dict):
            return {"body": payload, "error": True, "log": result.get("log", "")}
        error_msg = result.get("error", "Unknown error")
        error_type = ("Sandbox.Timedout" if _RIE_TIMEOUT_TEXT_RE.fullmatch(error_msg)
                      else "Runtime.HandlerError")
        return {
            "body": {"errorMessage": error_msg, "errorType": error_type},
            "error": True,
            "log": result.get("log", ""),
        }
    except Exception as e:
        logger.error("Warm provided-runtime execution error for %s: %s", func_name, e)
        account, region = _account_region_from_function_config(config)
        invalidate_worker(func_name, qualifier=qualifier, account=account, region=region)
        worker = None  # invalidation already removed and reaped the worker
        # A missing or unexecutable bootstrap is `Runtime.InvalidEntrypoint`;
        # the runtime failures AWS names carry their own type. Anything
        # untyped is MiniStack's own machinery failing.
        error_type = getattr(e, "error_type", "")
        if not error_type:
            return _service_error_response(f"MiniStack could not run the function's bootstrap: {e}")
        # Do not transparently invoke again: the handler may already have
        # performed side effects before its environment failed.
        if isinstance(e, RuntimeExitError):
            return {"body": {"errorMessage": runtime_exit_message(request_id, e.reason), "errorType": error_type},
                    "error": True, "log": e.log}
        return {
            "body": {"errorMessage": str(e), "errorType": error_type},
            "error": True,
            "log": "",
        }
    finally:
        release_worker(worker)


def _execute_function_provided(func: dict, event: dict, request_id: str) -> dict:
    """Execute a provided-runtime Lambda (Go/Rust binary) via a minimal Lambda Runtime API."""
    config = func.get("config") or func
    code_zip = func.get("code_zip")
    if not code_zip:
        return {"body": {"statusCode": 200, "body": "Mock response - no code deployed"}}

    timeout = config.get("Timeout", 30)

    try:
        import http.server
        import socketserver
        code_dir = _provided_runtime_code_dir(code_zip)
        bootstrap_path = os.path.join(code_dir, "bootstrap")
        if not os.path.exists(bootstrap_path):
            return {"body": {"errorMessage": MISSING_BOOTSTRAP_MESSAGE, "errorType": "Runtime.InvalidEntrypoint"},
                    "error": True, "log": ""}

        # Shared state for the Runtime API
        result_holder = {"response": None, "error": None}
        event_json = json.dumps(event)
        event_served = threading.Event()
        response_received = threading.Event()
        server_ready = threading.Event()

        class RuntimeAPIHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass  # Suppress logs

            def _read_body(self):
                """Read request body, handling both Content-Length and chunked transfer encoding."""
                transfer_encoding = self.headers.get("Transfer-Encoding", "")
                if "chunked" in transfer_encoding.lower():
                    chunks = []
                    while True:
                        line = self.rfile.readline().strip()
                        chunk_size = int(line, 16)
                        if chunk_size == 0:
                            self.rfile.readline()  # trailing CRLF
                            break
                        chunks.append(self.rfile.read(chunk_size))
                        self.rfile.readline()  # trailing CRLF
                    return b"".join(chunks)
                content_length = int(self.headers.get("Content-Length", 0))
                return self.rfile.read(content_length) if content_length else b""

            def do_GET(self):
                # GET /2018-06-01/runtime/invocation/next
                if "/runtime/invocation/next" in self.path:
                    self.send_response(200)
                    self.send_header("Lambda-Runtime-Aws-Request-Id", request_id)
                    self.send_header("Lambda-Runtime-Deadline-Ms",
                                     str(int((time.time() + timeout) * 1000)))
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(event_json.encode())
                    event_served.set()
                else:
                    self.send_response(404)
                    self.end_headers()

            def do_POST(self):
                body = self._read_body()
                if f"/runtime/invocation/{request_id}/response" in self.path:
                    try:
                        result_holder["response"] = json.loads(body)
                    except json.JSONDecodeError:
                        result_holder["response"] = body.decode("utf-8", errors="replace")
                        result_holder["raw_payload"] = True
                    self.send_response(202)
                    self.end_headers()
                    response_received.set()
                elif f"/runtime/invocation/{request_id}/error" in self.path:
                    try:
                        result_holder["error"] = json.loads(body)
                    except json.JSONDecodeError:
                        result_holder["error"] = body.decode("utf-8", errors="replace")
                    self.send_response(202)
                    self.end_headers()
                    response_received.set()
                elif "/runtime/init/error" in self.path:
                    try:
                        result_holder["error"] = json.loads(body)
                    except json.JSONDecodeError:
                        result_holder["error"] = body.decode("utf-8", errors="replace")
                    self.send_response(202)
                    self.end_headers()
                    response_received.set()
                else:
                    self.send_response(404)
                    self.end_headers()

        # Bind to port 0 — OS assigns a free port atomically, no race window
        class _QuietTCPServer(socketserver.TCPServer):
            def handle_error(self, request, client_address):
                import sys
                _, exc, _ = sys.exc_info()
                if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)):
                    return
                super().handle_error(request, client_address)

        server = _QuietTCPServer(("127.0.0.1", 0), RuntimeAPIHandler)
        port = server.server_address[1]

        def _serve():
            server_ready.set()
            server.serve_forever()

        server_thread = threading.Thread(target=_serve, daemon=True)
        server_thread.start()
        server_ready.wait(timeout=5)
        log_file = tempfile.TemporaryFile()

        def _log():
            log_file.seek(0)
            return log_file.read().decode("utf-8", errors="replace").strip()

        try:
            proc_env = _provided_worker_env(config, code_dir, port)
            # X-Ray active tracing. ``_execute_function_provided`` builds
            # ``proc_env`` per-invocation, so a per-call trace ID is safe
            # here (unlike the RIE pool). aws-xray-sdk reads this env var
            # per-segment via ``os.getenv``, so the runtime sees it.
            _xray_trace_id = _xray_trace_id_for_invocation(config)
            if _xray_trace_id:
                proc_env["_X_AMZN_TRACE_ID"] = _xray_trace_id
            proc_env[INVOKE_DEPTH_ENV] = str(_invoke_depth.get())
            # Spawn under the code lock: no fork may overlap an extraction
            # write elsewhere, or the child inherits the open write fd and
            # execve fails with ETXTBSY (#1051).
            with _provided_code_lock:
                try:
                    proc = subprocess.Popen(
                        [bootstrap_path],
                        cwd=code_dir,
                        env=proc_env,
                        # A file, not a pipe: nothing reads the log before the reply.
                        stdout=log_file,
                        stderr=subprocess.STDOUT,
                    )
                except OSError as exc:
                    return {"body": {"errorMessage": f"Couldn't execute the bootstrap binary: {exc}",
                                     "errorType": "Runtime.InvalidEntrypoint"}, "error": True, "log": ""}

            deadline = time.monotonic() + timeout
            while not response_received.wait(min(0.05, max(0.0, deadline - time.monotonic()))):
                if time.monotonic() >= deadline:
                    break
                if proc.poll() is not None and not response_received.wait(0.05):
                    # The bootstrap died before answering: AWS reports how it exited, not a timeout.
                    return {"body": {"errorMessage": runtime_exit_message(request_id, runtime_exit_reason(proc.returncode)),
                                     "errorType": "Runtime.ExitError"}, "error": True, "log": _log()}
            if response_received.is_set():
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                if result_holder["error"]:
                    err = result_holder["error"]
                    if isinstance(err, dict):
                        return {"body": err, "error": True, "log": _log()}
                    return {"body": {"errorMessage": str(err), "errorType": "Runtime.HandlerError"}, "error": True, "log": _log()}
                return {"body": result_holder["response"],
                        "raw_payload": result_holder.get("raw_payload", False), "log": _log()}
            else:
                proc.kill()
                proc.wait(timeout=5)
                return {"body": {"errorMessage": f"Task timed out after {timeout}.00 seconds", "errorType": "Sandbox.Timedout"}, "error": True, "log": _log()}
        finally:
            server.shutdown()
            log_file.close()

    except Exception as e:
        logger.error("provided runtime execution error: %s", e)
        return _service_error_response(f"MiniStack could not run the function's bootstrap: {e}")


def _execute_function_local(func: dict, event: dict, request_id: str) -> dict:
    """Execute a Lambda function in a one-shot subprocess (fallback for unsupported runtimes)."""
    config = func.get("config") or func
    code_zip = func.get("code_zip")
    if not code_zip:
        return {"body": {"statusCode": 200, "body": "Mock response - no code deployed"}}

    handler = config["Handler"]
    runtime = config["Runtime"]
    timeout = config.get("Timeout", 3)
    env_vars = _runtime_env_vars(config)

    is_node = runtime.startswith("nodejs")
    if not runtime.startswith("python") and not is_node:
        return _service_error_response(f"MiniStack cannot run runtime {runtime} without Docker")

    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            zip_path = os.path.join(tmpdir, "code.zip")
            with open(zip_path, "wb") as f:
                f.write(code_zip)
            code_dir = os.path.join(tmpdir, "code")
            os.makedirs(code_dir)
            with zipfile.ZipFile(zip_path) as zf:
                _extract_zip_preserving_mode(zf, code_dir)

            layers_dirs: list[str] = []
            for layer_ref in config.get("Layers", []):
                layer_zip = _resolve_layer_zip(layer_ref)
                if layer_zip:
                    layer_dir = os.path.join(tmpdir, f"layer_{len(layers_dirs)}")
                    os.makedirs(layer_dir)
                    lzip_path = os.path.join(tmpdir, f"layer_{len(layers_dirs)}.zip")
                    with open(lzip_path, "wb") as lf:
                        lf.write(layer_zip)
                    with zipfile.ZipFile(lzip_path) as lzf:
                        _extract_zip_preserving_mode(lzf, layer_dir)
                    layers_dirs.append(layer_dir)

            # Symlink layer node_modules packages into the code directory so that
            # Node.js ESM import() can resolve them via ancestor-tree lookup.
            if layers_dirs and is_node:
                code_nm = os.path.join(code_dir, "node_modules")
                os.makedirs(code_nm, exist_ok=True)
                for ld in layers_dirs:
                    layer_nm = os.path.join(ld, "nodejs", "node_modules")
                    if os.path.isdir(layer_nm):
                        for pkg in os.listdir(layer_nm):
                            src = os.path.join(layer_nm, pkg)
                            dst = os.path.join(code_nm, pkg)
                            if not os.path.exists(dst):
                                os.symlink(src, dst)

            if "." not in handler:
                return {"body": {"errorMessage": f"Invalid handler format: {handler}", "errorType": "Runtime.InvalidEntrypoint"}, "error": True}
            module_name, func_name = handler.rsplit(".", 1)
            # AWS Python Lambda accepts both dot (``pkg.mod.fn``) and slash
            # (``pkg/mod.fn``) in nested handler paths; ``__import__`` only
            # takes dot. Other runtimes (Node.js, etc.) keep the raw string
            # because they don't use Python module resolution.
            if runtime.startswith("python"):
                module_name = module_name.replace("/", ".")

            if is_node:
                wrapper_path = os.path.join(tmpdir, "_wrapper.js")
                with open(wrapper_path, "w") as wf:
                    wf.write(_NODE_WRAPPER_SCRIPT)
            else:
                wrapper_path = os.path.join(tmpdir, "_wrapper.py")
                with open(wrapper_path, "w") as wf:
                    wf.write(_WRAPPER_SCRIPT)

            env = host_process_env()
            env.update(
                {
                    "AWS_DEFAULT_REGION": get_region(),
                    "AWS_REGION": get_region(),
                    "AWS_LAMBDA_FUNCTION_NAME": config["FunctionName"],
                    "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": str(config["MemorySize"]),
                    "AWS_LAMBDA_FUNCTION_VERSION": config.get("Version", "$LATEST"),
                    "AWS_LAMBDA_LOG_STREAM_NAME": new_uuid(),
                    "_LAMBDA_CODE_DIR": code_dir,
                    "_LAMBDA_HANDLER_MODULE": module_name,
                    "_LAMBDA_HANDLER_MODNAME": handler.rsplit(".", 1)[0],
                    "_LAMBDA_HANDLER_FUNC": func_name,
                    "_LAMBDA_FUNCTION_ARN": config["FunctionArn"],
                    "_LAMBDA_TIMEOUT": str(timeout),
                    "_LAMBDA_LAYERS_DIRS": os.pathsep.join(layers_dirs),
                }
            )
            env.update(execution_credentials(config))
            endpoint = _normalize_endpoint_url(os.environ.get("AWS_ENDPOINT_URL", ""))
            if not endpoint:
                endpoint = _normalize_endpoint_url(env_vars.get("AWS_ENDPOINT_URL", ""))
            if not endpoint:
                endpoint = _normalize_endpoint_url(env_vars.get("LOCALSTACK_HOSTNAME", ""))
            if not endpoint:
                # Subprocess runs on the same host as ministack — point it at
                # ourselves so boto3 calls land back here, not at real AWS.
                from ministack.core import tls as _tls

                gateway_port = os.environ.get("GATEWAY_PORT", "4566")
                scheme = "https" if _tls.use_ssl_enabled() else "http"
                endpoint = f"{scheme}://{_MINISTACK_HOST}:{gateway_port}"
                if scheme == "https":
                    _tls.trust_gateway_cert(env)
            if endpoint:
                env["AWS_ENDPOINT_URL"] = endpoint
            env.update(env_vars)
            env.setdefault(HOST_PREFIX_ENV, "true")
            env.update(_durable_env_overlay())
            # X-Ray active tracing — one-shot subprocess, env is per-invocation
            # so a fresh trace ID per call is safe (unlike the pooled RIE).
            _xray_trace_id = _xray_trace_id_for_invocation(config)
            if _xray_trace_id:
                env["_X_AMZN_TRACE_ID"] = _xray_trace_id
            env[INVOKE_DEPTH_ENV] = str(_invoke_depth.get())
            env["_LAMBDA_REQUEST_ID"] = request_id

            cmd = ["node", wrapper_path] if is_node else ["python3", wrapper_path]
            # Files, not pipes: a process the handler starts can keep them open after it exits.
            with tempfile.TemporaryFile(dir=tmpdir) as reply, tempfile.TemporaryFile(dir=tmpdir) as log:
                env[RESPONSE_FD_ENV] = str(reply.fileno())
                try:
                    proc = subprocess.run(
                        cmd,
                        input=json.dumps(event),
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        pass_fds=(reply.fileno(),),
                        text=True,
                        timeout=timeout,
                        env=env,
                        cwd=code_dir,
                    )
                except subprocess.TimeoutExpired as exc:
                    log.seek(0)
                    exc.stdout = log.read()
                    raise
                reply.seek(0)
                log.seek(0)
                payload = reply.read().decode("utf-8")
                log_tail = log.read().decode("utf-8", errors="replace").strip()

            marker = "\x1eMINISTACK-ERROR\x1e"
            if proc.returncode == 0 and payload.startswith(marker):
                return {"body": json.loads(payload[len(marker):]), "error": True, "log": log_tail}
            if proc.returncode != 0:
                # The wrapper reports handler errors itself, so any other exit is the runtime dying.
                return {
                    "body": {"errorMessage": runtime_exit_message(request_id, runtime_exit_reason(proc.returncode)),
                             "errorType": "Runtime.ExitError"},
                    "error": True,
                    "log": log_tail,
                }
            payload = payload.strip()
            if not payload:
                return {"body": None, "log": log_tail}
            try:
                return {"body": json.loads(payload), "log": log_tail}
            except json.JSONDecodeError:
                return {"body": payload, "log": log_tail, "raw_payload": True}

    except subprocess.TimeoutExpired as exc:
        try:
            _stdout = getattr(exc, "stdout", None) or ""
            if isinstance(_stdout, bytes):
                _stdout = _stdout.decode("utf-8", errors="replace")
            _stdout = str(_stdout).strip()
        except Exception:
            _stdout = ""
        try:
            _stderr = getattr(exc, "stderr", None) or ""
            if isinstance(_stderr, bytes):
                _stderr = _stderr.decode("utf-8", errors="replace")
            _stderr = str(_stderr).strip()
        except Exception:
            _stderr = ""
        _log = "\n".join([p for p in (_stderr, _stdout) if p])
        if not _log:
            _log = "Lambda timed out (no stderr/stdout captured)."
        return {
            "body": {
                "errorMessage": f"Task timed out after {timeout}.00 seconds",
                "errorType": "Sandbox.Timedout",
            },
            "error": True,
            "log": _log,
        }
    except Exception as e:
        logger.error("Lambda execution error: %s", e)
        return _service_error_response(f"MiniStack could not run the function: {e}")


def _resolve_layer_zip(attachment: str | dict) -> bytes | None:
    """Return attached content, including versions deleted since attachment."""
    if isinstance(attachment, dict):
        if attachment.get("CodeSize") == 0:
            # An empty layer never loads content published under its ARN later.
            return None
        attachment = attachment.get("Arn", "")
    try:
        spec = parse_arn(attachment)
    except ArnParseError:
        return None
    ref = _lambda_layer_version_name_and_number_from_arn_spec(spec)
    if ref is None or spec.region != get_region():
        return None
    # Attachment checks permission. Cold starts must still work after revocation.
    vc, _ = _find_layer_version(
        *ref, spec.account_id, spec.region, include_deleted=True
    )
    return vc.get("_zip_data") if vc else None


def _layer_codesize_for_arn(layer_arn_str: str) -> int:
    """Look up the stored layer version's CodeSize, or 0 if the layer
    version can't be resolved. Real AWS surfaces the actual layer code size on
    `GetFunctionConfiguration.Layers[*].CodeSize` so callers can sanity-check
    against quotas (250 MB unzipped function + layers)."""
    version_config, err = _resolve_layer_version_for_attachment(layer_arn_str)
    if err:
        return 0
    return version_config.get("Content", {}).get("CodeSize", 0)


# ---------------------------------------------------------------------------
# Versioning
# ---------------------------------------------------------------------------


def _publish_version(name: str, data: dict):
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    func = _functions[name]
    # "Lambda doesn't publish a version if the function's configuration and code
    # haven't changed since the last version": the latest version comes back.
    latest = max(func["versions"], key=int, default=None)
    if latest and func["versions"][latest].get("function_revision") == func["config"].get("RevisionId"):
        return json_response(_fn_config_out(func["versions"][latest]["config"]), 201)
    ver_num = func["next_version"]
    func["next_version"] = ver_num + 1

    ver_config = copy.deepcopy(func["config"])
    ver_config["Version"] = str(ver_num)
    ver_config["FunctionArn"] = f"{_func_arn(name)}:{ver_num}"
    ver_config["RevisionId"] = new_uuid()
    if data.get("Description"):
        ver_config["Description"] = data["Description"]

    ver_record = {
        "config": ver_config,
        "code_zip": func.get("code_zip"),
        "function_revision": func["config"].get("RevisionId"),
    }
    func["versions"][str(ver_num)] = ver_record
    if _stamp_snapstart_published_version(ver_config):
        _snapstart_provision_version_async(name, ver_record)
    return json_response(_fn_config_out(ver_config), 201)


def _list_versions(name: str, query_params: dict):
    if name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(name)}",
            404,
        )
    func = _functions[name]
    versions = [func["config"]]
    for vnum in sorted(func["versions"].keys(), key=int):
        versions.append(func["versions"][vnum]["config"])

    marker = _qp_first(query_params, "Marker")
    max_items = int(_qp_first(query_params, "MaxItems", "50"))
    start = 0
    if marker:
        for i, v in enumerate(versions):
            if v["Version"] == marker:
                start = i + 1
                break

    page = versions[start : start + max_items]
    result: dict = {"Versions": [_fn_config_out(v) for v in page]}
    if start + max_items < len(versions):
        result["NextMarker"] = page[-1]["Version"] if page else ""
    return json_response(result)


# ---------------------------------------------------------------------------
# Aliases
# ---------------------------------------------------------------------------


def _create_alias(func_name: str, data: dict):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    alias_name = data.get("Name", "")
    if not alias_name:
        return error_response_json(
            "InvalidParameterValueException",
            "Alias name is required",
            400,
        )
    func = _functions[func_name]
    if alias_name in func["aliases"]:
        return error_response_json(
            "ResourceConflictException",
            f"Alias already exists: {alias_name}",
            409,
        )

    alias: dict = {
        "AliasArn": f"{_func_arn(func_name)}:{alias_name}",
        "Name": alias_name,
        "FunctionVersion": data.get("FunctionVersion", "$LATEST"),
        "Description": data.get("Description", ""),
        "RevisionId": new_uuid(),
    }
    # #440: Terraform sends RoutingConfig={"AdditionalVersionWeights": {}} even
    # when no weighted routing is declared. Only store (and echo back) when
    # the weights map is non-empty — real AWS omits RoutingConfig from
    # responses when no weights are configured.
    rc = data.get("RoutingConfig")
    if rc and rc.get("AdditionalVersionWeights"):
        alias["RoutingConfig"] = rc
    func["aliases"][alias_name] = alias
    return json_response(alias, 201)


def _get_alias(func_name: str, alias_name: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    alias = _functions[func_name]["aliases"].get(alias_name)
    if not alias:
        return error_response_json(
            "ResourceNotFoundException",
            f"Alias not found: {_func_arn(func_name)}:{alias_name}",
            404,
        )
    return json_response(alias)


@_serialized_revision_update(alias=True)
def _update_alias(func_name: str, alias_name: str, data: dict):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    alias = _functions[func_name]["aliases"].get(alias_name)
    if not alias:
        return error_response_json(
            "ResourceNotFoundException",
            f"Alias not found: {_func_arn(func_name)}:{alias_name}",
            404,
        )
    err = _check_revision(alias, data)
    if err is not None:
        return err
    for key in ("FunctionVersion", "Description"):
        if key in data:
            alias[key] = data[key]
    # #440: same rule as CreateAlias — empty AdditionalVersionWeights means
    # "no weighted routing"; store only when non-empty, and remove an existing
    # RoutingConfig if the caller clears it.
    if "RoutingConfig" in data:
        rc = data["RoutingConfig"]
        if rc and rc.get("AdditionalVersionWeights"):
            alias["RoutingConfig"] = rc
        else:
            alias.pop("RoutingConfig", None)
    alias["RevisionId"] = new_uuid()
    return json_response(alias)


def _delete_alias(func_name: str, alias_name: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    if alias_name not in _functions[func_name]["aliases"]:
        return error_response_json(
            "ResourceNotFoundException",
            f"Alias not found: {_func_arn(func_name)}:{alias_name}",
            404,
        )
    del _functions[func_name]["aliases"][alias_name]
    return 204, {}, b""


def _list_aliases(func_name: str, query_params: dict):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    aliases = list(_functions[func_name]["aliases"].values())

    marker = _qp_first(query_params, "Marker")
    max_items = int(_qp_first(query_params, "MaxItems", "50"))
    start = 0
    if marker:
        for i, a in enumerate(aliases):
            if a["Name"] == marker:
                start = i + 1
                break
    page = aliases[start : start + max_items]
    result: dict = {"Aliases": page}
    if start + max_items < len(aliases):
        result["NextMarker"] = page[-1]["Name"] if page else ""
    return json_response(result)


# ---------------------------------------------------------------------------
# Permissions / Policy  (required by Terraform aws_lambda_permission)
# ---------------------------------------------------------------------------


def _policy_resource_arn(func_name: str, qualifier: str | None) -> str:
    resource_arn = _func_arn(func_name)
    if qualifier:
        resource_arn = f"{resource_arn}:{qualifier}"
    return resource_arn


_POLICY_RESOURCE_ARN_PATTERN = (
    r"arn:(aws[a-zA-Z-]*)?:lambda:(eusc-)?[a-z]{2}((-gov)|(-iso([a-z]?)))?-[a-z]+-\d{1}:\d{12}:"
    r"(function:[a-zA-Z0-9-_]+(:(\$LATEST(\.PUBLISHED)?|[a-zA-Z0-9-_])+)?|runtime/[a-zA-Z0-9-_./]+)"
)
_POLICY_RESOURCE_ARN_RE = re.compile(_POLICY_RESOURCE_ARN_PATTERN)
_STATEMENT_KEY_ORDER = ("Sid", "Effect", "Principal", "NotPrincipal", "Action", "NotAction",
                        "Resource", "NotResource", "Condition")


def _empty_policy() -> dict:
    return {"Version": "2012-10-17", "Id": "default", "Statement": []}


def _policy_slots(func: dict) -> dict:
    """Lambda keeps one resource policy per function, version and alias, keyed by qualifier ("" = unqualified)."""
    slots = func.get("qualified_policies")
    if slots is None:
        # State from before per-qualifier policies kept qualified statements in the function's policy.
        slots = func["qualified_policies"] = {}
        base = func["config"]["FunctionArn"] + ":"
        kept = []
        for stmt in func["policy"]["Statement"]:
            resource = stmt.get("Resource")
            if isinstance(resource, str) and resource.startswith(base):
                slots.setdefault(resource[len(base):], _empty_policy())["Statement"].append(stmt)
            else:
                kept.append(stmt)
        func["policy"]["Statement"] = kept
    return slots


def _policy_for(func: dict, qualifier: str | None, create: bool = False) -> dict | None:
    if not qualifier:
        _policy_slots(func)
        return func["policy"]
    slots = _policy_slots(func)
    if create and qualifier not in slots:
        slots[qualifier] = _empty_policy()
    return slots.get(qualifier)


def _store_policy(func: dict, qualifier: str | None, policy: dict) -> None:
    if qualifier:
        _policy_slots(func)[qualifier] = policy
    else:
        _policy_slots(func)
        func["policy"] = policy


def _policy_revision(func: dict, qualifier: str | None, bump: bool = False) -> str:
    revisions = func.setdefault("policy_revisions", {})
    if bump or (qualifier or "") not in revisions:
        revisions[qualifier or ""] = new_uuid()
    return revisions[qualifier or ""]


def _add_permission(
    func_name: str,
    data: dict,
    query_params: dict | None = None,
    path_qualifier: str | None = None,
):
    qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    func = _functions[func_name]
    sid = data.get("StatementId", new_uuid())
    policy = _policy_for(func, qualifier, create=True)

    for stmt in policy["Statement"]:
        if stmt.get("Sid") == sid:
            return error_response_json(
                "ResourceConflictException",
                f"The statement id ({sid}) provided already exists. "
                "Please provide a new statement id, or remove the existing statement.",
                409,
            )

    principal_raw = data.get("Principal", "")
    if "amazonaws.com" in principal_raw:
        principal = {"Service": principal_raw}
    elif principal_raw == "*":
        principal = "*"
    else:
        principal = {"AWS": principal_raw}

    resource_arn = _policy_resource_arn(func_name, qualifier)

    statement: dict = {
        "Sid": sid,
        "Effect": "Allow",
        "Principal": principal,
        "Action": data.get("Action", "lambda:InvokeFunction"),
        "Resource": resource_arn,
    }
    condition: dict = {}
    if "SourceArn" in data:
        condition["ArnLike"] = {"AWS:SourceArn": data["SourceArn"]}
    if "SourceAccount" in data:
        condition["StringEquals"] = {"AWS:SourceAccount": data["SourceAccount"]}
    if "PrincipalOrgID" in data:
        condition.setdefault("StringEquals", {})["aws:PrincipalOrgID"] = data["PrincipalOrgID"]
    if "FunctionUrlAuthType" in data:
        condition.setdefault("StringEquals", {})["lambda:FunctionUrlAuthType"] = data["FunctionUrlAuthType"]
    if "EventSourceToken" in data:
        condition.setdefault("StringEquals", {})["lambda:EventSourceToken"] = data["EventSourceToken"]
    if "InvokedViaFunctionUrl" in data:
        # Lambda writes this one as a Bool condition with a string value
        # (https://docs.aws.amazon.com/lambda/latest/dg/urls-auth.html).
        invoked = data["InvokedViaFunctionUrl"]
        if not isinstance(invoked, bool):
            invoked = str(invoked).lower() == "true"
        condition["Bool"] = {"lambda:InvokedViaFunctionUrl": "true" if invoked else "false"}
    if condition:
        statement["Condition"] = condition

    policy["Statement"].append(statement)
    _policy_revision(func, qualifier, bump=True)
    return json_response({"Statement": json.dumps(statement, separators=(",", ":"))}, 201)


def _remove_permission(
    func_name: str,
    sid: str,
    query_params: dict,
    path_qualifier: str | None = None,
):
    qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    func = _functions[func_name]
    policy = _policy_for(func, qualifier) or _empty_policy()
    before = len(policy["Statement"])
    policy["Statement"] = [s for s in policy["Statement"] if s.get("Sid") != sid]
    if len(policy["Statement"]) == before:
        return error_response_json(
            "ResourceNotFoundException",
            "No policy is associated with the given resource.",
            404,
        )
    _policy_revision(func, qualifier, bump=True)
    return 204, {}, b""


def function_policy_for_arn(resource_arn: str) -> tuple[dict, str] | None:
    """The function's resource policy and owner account, for the identity check."""
    _, sep, ref = resource_arn.partition(":function:")
    if not sep:
        return None
    name, _, qualifier = unquote(ref).partition(":")
    func = _functions.get(_resolve_request_scoped_name(name))
    if func is None:
        return None
    return _policy_for(func, qualifier) or _empty_policy(), get_account_id()


_RESOURCE_NOT_FOUND_MSG = "The resource you requested does not exist."
_POLICY_SYNTAX_MSG = "Policy has syntax errors."
_POLICY_REVISION_MSG = (
    "The value of RevisionId provided doesn't match the policy's latest revision ID. "
    "Use the GetResourcePolicy API action to retrieve the current revision ID and try again."
)


def _resource_arn_error(resource_arn: str):
    if _POLICY_RESOURCE_ARN_RE.fullmatch(resource_arn or ""):
        return None
    return error_response_json(
        "ValidationException",
        f"1 validation error detected: Value '{resource_arn}' at 'resourceArn' failed to satisfy constraint: "
        f"Member must satisfy regular expression pattern: {_POLICY_RESOURCE_ARN_PATTERN}",
        400,
    )


def _resource_policy_target(resource_arn: str):
    func_name, qualifier = _resolve_request_scoped_name_and_qualifier(resource_arn)
    if func_name not in _functions or (qualifier and _validate_function_qualifier_exists(func_name, qualifier)):
        return None, None, error_response_json("ResourceNotFoundException", _RESOURCE_NOT_FOUND_MSG, 404)
    return func_name, qualifier, None


def _normalized_policy(raw, resource_arn: str, qualified: bool) -> dict | None:
    """The document as Lambda stores it, or None when Lambda answers "Policy has syntax errors."."""
    try:
        policy = json.loads(raw) if isinstance(raw, str) else None
    except json.JSONDecodeError:
        return None
    if not isinstance(policy, dict) or not isinstance(policy.get("Statement"), list) or not policy["Statement"]:
        return None
    allowed = {resource_arn} if qualified else {resource_arn, f"{resource_arn}:*"}
    statements = []
    for stmt in policy["Statement"]:
        if not isinstance(stmt, dict):
            return None
        resources = stmt.get("Resource")
        resources = [resources] if isinstance(resources, str) else resources
        if not isinstance(resources, list) or not resources or any(r not in allowed for r in resources):
            return None
        ordered = {k: stmt[k] for k in _STATEMENT_KEY_ORDER if k in stmt}
        ordered.update({k: v for k, v in stmt.items() if k not in ordered})
        statements.append(copy.deepcopy(ordered))
    out = {"Version": policy.get("Version", "2012-10-17")}
    if "Id" in policy:
        out["Id"] = policy["Id"]
    out["Statement"] = statements
    return out


def _get_resource_policy(resource_arn: str):
    err = _resource_arn_error(resource_arn)
    if err:
        return err
    func_name, qualifier, err = _resource_policy_target(resource_arn)
    if err:
        return err
    return _get_policy(func_name, None, qualifier)


def _put_resource_policy(resource_arn: str, data: dict):
    """PutResourcePolicy replaces the resource policy of that one function, version or alias."""
    err = _resource_arn_error(resource_arn)
    if err:
        return err
    _, _, ref = resource_arn.partition(":function:")
    policy = _normalized_policy(data.get("Policy"), resource_arn, ":" in ref)
    if policy is None:
        return error_response_json("InvalidParameterValueException", _POLICY_SYNTAX_MSG, 400)
    func_name, qualifier, err = _resource_policy_target(resource_arn)
    if err:
        return err
    func = _functions[func_name]
    expected = data.get("RevisionId")
    if expected and expected != _policy_revision(func, qualifier):
        return error_response_json("PreconditionFailedException", _POLICY_REVISION_MSG, 412)
    _store_policy(func, qualifier, policy)
    return json_response({"Policy": json.dumps(policy, separators=(",", ":")),
                          "RevisionId": _policy_revision(func, qualifier, bump=True)})


def _delete_resource_policy(resource_arn: str, query_params: dict | None = None):
    err = _resource_arn_error(resource_arn)
    if err:
        return err
    func_name, qualifier, err = _resource_policy_target(resource_arn)
    if err:
        return err
    func = _functions[func_name]
    expected = _qp_first(query_params or {}, "RevisionId")
    if expected and expected != _policy_revision(func, qualifier):
        return error_response_json("PreconditionFailedException", _POLICY_REVISION_MSG, 412)
    _store_policy(func, qualifier, _empty_policy())
    _policy_revision(func, qualifier, bump=True)
    return 204, {}, b""


def _get_policy(
    func_name: str,
    query_params: dict | None = None,
    path_qualifier: str | None = None,
):
    qualifier = _qualifier_from_path_or_query(path_qualifier, query_params)
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    func = _functions[func_name]
    policy = _policy_for(func, qualifier)
    if not policy or not policy["Statement"]:
        return error_response_json("ResourceNotFoundException", _RESOURCE_NOT_FOUND_MSG, 404)
    return json_response(
        {
            "Policy": json.dumps(policy, separators=(",", ":")),
            "RevisionId": _policy_revision(func, qualifier),
        }
    )


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------


def _esm_id_from_arn(resource_arn: str) -> str | None:
    """Return the ESM UUID if the ARN points to an event-source-mapping, else None."""
    try:
        spec = parse_arn(resource_arn)
    except ArnParseError:
        return None
    if (
        spec.service != "lambda"
        or spec.account_id != get_account_id()
        or spec.region != get_region()
    ):
        return None
    prefix = "event-source-mapping:"
    if not spec.resource.startswith(prefix):
        return None
    esm_id = spec.resource[len(prefix):]
    return esm_id or None


def _list_tags(resource_arn: str):
    esm_id = _esm_id_from_arn(resource_arn)
    if esm_id is not None:
        esm = _esms.get(esm_id)
        if not esm:
            return error_response_json(
                "ResourceNotFoundException",
                "The resource you requested does not exist.",
                404,
            )
        return json_response({"Tags": esm.get("Tags", {})})
    func_name = _resolve_request_scoped_name(resource_arn)
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {resource_arn}",
            404,
        )
    return json_response({"Tags": _functions[func_name].get("tags", {})})


def _tag_resource(resource_arn: str, data: dict):
    esm_id = _esm_id_from_arn(resource_arn)
    if esm_id is not None:
        esm = _esms.get(esm_id)
        if not esm:
            return error_response_json(
                "ResourceNotFoundException",
                "The resource you requested does not exist.",
                404,
            )
        esm.setdefault("Tags", {}).update(data.get("Tags", {}))
        return 204, {}, b""
    func_name = _resolve_request_scoped_name(resource_arn)
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {resource_arn}",
            404,
        )
    _functions[func_name].setdefault("tags", {}).update(data.get("Tags", {}))
    return 204, {}, b""


def _untag_resource(resource_arn: str, query_params: dict):
    raw = query_params.get("tagKeys", query_params.get("TagKeys", []))
    if isinstance(raw, list):
        tag_keys = raw
    elif isinstance(raw, str):
        tag_keys = [raw]
    else:
        tag_keys = []

    esm_id = _esm_id_from_arn(resource_arn)
    if esm_id is not None:
        esm = _esms.get(esm_id)
        if not esm:
            return error_response_json(
                "ResourceNotFoundException",
                "The resource you requested does not exist.",
                404,
            )
        tags = esm.setdefault("Tags", {})
        for k in tag_keys:
            tags.pop(k.strip(), None)
        return 204, {}, b""

    func_name = _resolve_request_scoped_name(resource_arn)
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {resource_arn}",
            404,
        )
    tags = _functions[func_name].setdefault("tags", {})
    for k in tag_keys:
        tags.pop(k.strip(), None)
    return 204, {}, b""


# ---------------------------------------------------------------------------
# Layers
# ---------------------------------------------------------------------------

def _layer_content_url(layer_name: str, version: int) -> str:
    port = os.environ.get("GATEWAY_PORT", "4566")
    return (
        f"http://{_MINISTACK_HOST}:{port}/_ministack/lambda-layers/"
        f"{get_account_id()}/{get_region()}/{layer_name}/{version}/content"
    )   

def _publish_layer_version(layer_name: str, data: dict):
    runtimes = data.get("CompatibleRuntimes", [])
    architectures = data.get("CompatibleArchitectures", [])
    if len(runtimes) > 15:
        return error_response_json(
            "InvalidParameterValueException",
            "CompatibleRuntimes list length exceeds maximum allowed length of 15.",
            400,
        )
    if len(architectures) > 2:
        return error_response_json(
            "InvalidParameterValueException",
            "CompatibleArchitectures list length exceeds maximum allowed length of 2.",
            400,
        )
    content = data.get("Content", {})
    if "S3Bucket" in content and "S3Key" in content:
        err = _s3_code_region_error(content["S3Bucket"], layer=True)
        if err is not None:
            return err

    if layer_name not in _layers:
        _layers[layer_name] = {"versions": [], "next_version": 1}
    layer = _layers[layer_name]
    ver = layer["next_version"]
    layer["next_version"] = ver + 1

    zip_data = None
    content = data.get("Content", {})
    if "ZipFile" in content:
        zip_data = base64.b64decode(content["ZipFile"])
    elif "S3Bucket" in content and "S3Key" in content:
        zip_data = _fetch_code_from_s3(
            content["S3Bucket"],
            content["S3Key"],
            version_id=content.get("S3ObjectVersion"),
        )

    err = _reject_unreadable_zip(zip_data) or _validate_unzipped_size(zip_data)
    if err is not None:
        return err

    ver_config: dict = {
        "LayerArn": _layer_arn(layer_name),
        "LayerVersionArn": f"{_layer_arn(layer_name)}:{ver}",
        "Version": ver,
        "Description": data.get("Description", ""),
        "CompatibleRuntimes": runtimes,
        "CompatibleArchitectures": architectures,
        "LicenseInfo": data.get("LicenseInfo", ""),
        "CreatedDate": _now_iso(),
        "Content": {
            "Location": _layer_content_url(layer_name, ver),
            "CodeSha256": (base64.b64encode(hashlib.sha256(zip_data).digest()).decode() if zip_data else ""),
            "CodeSize": len(zip_data) if zip_data else 0,
        },
        "_zip_data": zip_data,
        "_policy": {"Version": "2012-10-17", "Id": "default", "Statement": []},
        "_policy_revision_id": new_uuid(),
    }
    layer["versions"].append(ver_config)
    out = {k: v for k, v in ver_config.items() if not k.startswith("_")}
    return json_response(out, 201)


def _match_layer_version(vc: dict, runtime: str, arch: str) -> bool:
    if runtime and runtime not in vc.get("CompatibleRuntimes", []):
        return False
    if arch and arch not in vc.get("CompatibleArchitectures", []):
        return False
    return True


def _list_layer_versions(layer_name: str, query_params: dict):
    layer = _layers.get(layer_name)
    if not layer:
        return json_response({"LayerVersions": []})

    runtime = _qp_first(query_params, "CompatibleRuntime")
    arch = _qp_first(query_params, "CompatibleArchitecture")

    all_versions = [
        {k: v for k, v in vc.items() if not k.startswith("_")}
        for vc in layer["versions"]
        if not vc.get("_deleted") and _match_layer_version(vc, runtime, arch)
    ]
    all_versions.sort(key=lambda v: v["Version"], reverse=True)

    marker = _qp_first(query_params, "Marker")
    max_items = int(_qp_first(query_params, "MaxItems", "50"))
    start = 0
    if marker:
        for i, v in enumerate(all_versions):
            if str(v["Version"]) == marker:
                start = i + 1
                break

    page = all_versions[start : start + max_items]
    result: dict = {"LayerVersions": [to_output_shape("lambda", "LayerVersionsListItem", v) for v in page]}
    if start + max_items < len(all_versions):
        result["NextMarker"] = str(page[-1]["Version"]) if page else ""
    return json_response(result)


def _layer_name_too_long(layer_name: str):
    """GetLayerVersion's 140-character LayerName limit, checked before the version."""
    if len(layer_name) <= 140:
        return None
    return error_response_json(
        "ValidationException",
        f"1 validation error detected: Value '{layer_name}' at 'layerName' failed to "
        "satisfy constraint: Member must have length less than or equal to 140",
        400,
    )


def _get_layer_version(layer_name: str, version: int):
    if version < 1:
        return error_response_json(
            "InvalidParameterValueException",
            "Layer Version Cannot be less than 1.",
            400,
        )
    if layer_name.startswith("arn:"):
        return _get_layer_version_by_arn(f"{layer_name}:{version}")
    layer = _layers.get(layer_name)
    if not layer:
        return error_response_json(
            "ResourceNotFoundException",
            "The resource you requested does not exist.",
            404,
        )
    for vc in layer["versions"]:
        if vc["Version"] == version and not vc.get("_deleted"):
            out = {k: v for k, v in vc.items() if not k.startswith("_")}
            return json_response(out)
    return error_response_json(
        "ResourceNotFoundException",
        "The resource you requested does not exist.",
        404,
    )


def _get_layer_version_by_arn(arn: str):
    try:
        spec = parse_arn(arn)
    except ArnParseError:
        spec = None
    if spec and spec.service == "lambda":
        parts = spec.resource.split(":", 2)
    else:
        parts = []
    if len(parts) != 3 or parts[0] != "layer" or not parts[2].isdigit():
        return error_response_json(
            "ValidationException",
            f"Value '{arn}' at 'arn' failed to satisfy constraint: "
            "Member must satisfy regular expression pattern: "
            "arn:(aws[a-zA-Z-]*)?:lambda:[a-z]{2}((-gov)|(-iso([a-z]?)))?-[a-z]+-\\d{{1}}:\\d{{12}}:layer:[a-zA-Z0-9-_]+:[0-9]+",
            400,
        )
    layer_name = parts[1]
    version = int(parts[2])
    if spec.account_id != get_account_id():
        vc, err = _resolve_cross_account_layer(arn, spec, (layer_name, version))
        if err:
            return err
        return json_response({k: v for k, v in vc.items() if not k.startswith("_")})
    if spec.region != get_region():
        return error_response_json(
            "ResourceNotFoundException",
            "The resource you requested does not exist.",
            404,
        )
    return _get_layer_version(layer_name, version)


def _delete_layer_version(layer_name: str, version: int):
    if version < 1:
        return error_response_json(
            "InvalidParameterValueException",
            "Layer Version Cannot be less than 1.",
            400,
        )
    layer = _layers.get(layer_name)
    if not layer:
        return 204, {}, b""
    for vc in layer["versions"]:
        if vc["Version"] == version:
            vc["_deleted"] = True
    # The removed version may have been the last reference to its extracted
    # layer tree in the docker executor cache.
    _sweep_extract_cache()
    return 204, {}, b""


def _list_layers(query_params: dict):
    runtime = _qp_first(query_params, "CompatibleRuntime")
    arch = _qp_first(query_params, "CompatibleArchitecture")

    result = []
    for name, layer in _layers.items():
        matching = [vc for vc in layer["versions"]
                    if not vc.get("_deleted") and _match_layer_version(vc, runtime, arch)]
        if matching:
            latest = matching[-1]
            result.append(
                {
                    "LayerName": name,
                    "LayerArn": _layer_arn(name),
                    "LatestMatchingVersion": to_output_shape("lambda", "LayerVersionsListItem", latest),
                }
            )

    marker = _qp_first(query_params, "Marker")
    max_items = int(_qp_first(query_params, "MaxItems", "50"))
    start = 0
    if marker:
        for i, item in enumerate(result):
            if item["LayerName"] == marker:
                start = i + 1
                break

    page = result[start : start + max_items]
    resp: dict = {"Layers": page}
    if start + max_items < len(result):
        resp["NextMarker"] = page[-1]["LayerName"] if page else ""
    return json_response(resp)


# ---------------------------------------------------------------------------
# Layer Version Permissions
# ---------------------------------------------------------------------------


def _find_layer_version(
    layer_name: str,
    version: int,
    account_id: str | None = None,
    region: str | None = None,
    *,
    include_deleted: bool = False,
):
    """Return (layer_version_config, error_response) — one will be None."""
    if account_id and region:
        layer = _layers.get_scoped(account_id, region, layer_name)
    else:
        layer = _layers.get(layer_name)
    lv_arn = f"{_layer_arn(layer_name)}:{version}"
    if not layer:
        return None, error_response_json(
            "ResourceNotFoundException",
            f"Layer version {lv_arn} does not exist.",
            404,
        )
    for vc in layer["versions"]:
        if vc["Version"] == version and (include_deleted or not vc.get("_deleted")):
            return vc, None
    return None, error_response_json(
        "ResourceNotFoundException",
        f"Layer version {lv_arn} does not exist.",
        404,
    )


# A layer version's permission policy carries its own revision id, bumped on
# every successful mutation. Callers pass the one they last read back as the
# ``RevisionId`` query parameter to get optimistic concurrency; a stale one is
# rejected with PreconditionFailedException (412) rather than silently
# clobbering a policy that changed underneath them.
_LAYER_PRINCIPAL_RE = re.compile(r"^(\d{12}|\*|arn:aws[a-zA-Z-]*:iam::\d{12}:root)$")
# The other two modeled constraints on AddLayerVersionPermission.
_LAYER_ORG_ID_RE = re.compile(r"^o-[a-z0-9]{10,32}$")
_LAYER_STATEMENT_ID_RE = re.compile(r"^[a-zA-Z0-9\-_]{1,100}$")


def _layer_policy_revision_id(vc: dict) -> str:
    """Return the layer version policy's current revision id, minting one for
    layer versions published before revision ids were tracked."""
    revision_id = vc.get("_policy_revision_id")
    if not revision_id:
        revision_id = new_uuid()
        vc["_policy_revision_id"] = revision_id
    return revision_id


def _layer_policy_revision_mismatch(vc: dict, query_params: dict | None):
    """Return a 412 response when the caller's RevisionId is not the current one."""
    requested = _qp_first(query_params or {}, "RevisionId")
    if requested and requested != _layer_policy_revision_id(vc):
        return error_response_json(
            "PreconditionFailedException",
            "The RevisionId provided does not match the latest RevisionId for the layer "
            "version policy. Call the GetLayerVersionPolicy API to retrieve the latest "
            "RevisionId for your resource.",
            412,
        )
    return None


def _layer_statement_principal(principal: str):
    """Render an AddLayerVersionPermission principal the way the policy document
    reports it: an account id becomes that account's root user ARN, ``*`` stays
    the bare wildcard."""
    if principal == "*":
        return "*"
    if principal.isdigit():
        return {"AWS": f"arn:aws:iam::{principal}:root"}
    return {"AWS": principal}


def _layer_policy_allows(version_config: dict, account_id: str) -> bool:
    """Whether the layer version's resource policy grants the calling account
    lambda:GetLayerVersion. The caller is the account root, the way an
    AddLayerVersionPermission grant names it; aws:PrincipalOrgID and every
    other condition key resolve inside the evaluator."""
    from ministack.core.iam_evaluator import EvalContext, evaluate_resource_policy

    ctx = EvalContext(
        principal_arn=f"arn:aws:iam::{account_id}:root",
        principal_type="Root",
        principal_account=account_id,
        action="lambda:GetLayerVersion",
        resource_arn=version_config["LayerVersionArn"],
        region=get_region(),
    )
    result = evaluate_resource_policy(version_config.get("_policy"), ctx)
    return result.decision == "Allow"


def _add_layer_version_permission(
    layer_name: str,
    version: int,
    data: dict,
    query_params: dict | None = None,
):
    vc, err = _find_layer_version(layer_name, version)
    if err:
        return err

    action = data.get("Action", "")
    if action != "lambda:GetLayerVersion":
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{action}' at 'action' failed to satisfy "
            "constraint: Member must satisfy regular expression pattern: lambda:GetLayerVersion",
            400,
        )

    principal = data.get("Principal", "")
    if not _LAYER_PRINCIPAL_RE.match(principal):
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{principal}' at 'principal' failed to "
            "satisfy constraint: Member must satisfy regular expression pattern: "
            r"\d{12}|\*|arn:(aws[a-zA-Z-]*):iam::\d{12}:root",
            400,
        )

    org_id = data.get("OrganizationId")
    if org_id and principal != "*":
        return error_response_json(
            "InvalidParameterValueException",
            "The principal must be * when an organization id is provided.",
            400,
        )
    if org_id and not _LAYER_ORG_ID_RE.match(org_id):
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{org_id}' at 'organizationId' failed to "
            "satisfy constraint: Member must satisfy regular expression pattern: "
            r"o-[a-z0-9]{10,32}",
            400,
        )

    err = _layer_policy_revision_mismatch(vc, query_params)
    if err:
        return err

    sid = data.get("StatementId", "")
    if not _LAYER_STATEMENT_ID_RE.match(sid):
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{sid}' at 'statementId' failed to satisfy "
            "constraint: Member must satisfy regular expression pattern: "
            r"([a-zA-Z0-9-_]+)",
            400,
        )
    policy = vc.setdefault("_policy", {"Version": "2012-10-17", "Id": "default", "Statement": []})
    for s in policy["Statement"]:
        if s.get("Sid") == sid:
            return error_response_json(
                "ResourceConflictException",
                f"The statement id ({sid}) provided already exists. "
                "Please provide a new statement id, or remove the existing statement.",
                409,
            )

    statement = {
        "Sid": sid,
        "Effect": "Allow",
        "Principal": _layer_statement_principal(principal),
        "Action": action,
        "Resource": vc["LayerVersionArn"],
    }
    if org_id:
        statement["Condition"] = {"StringEquals": {"aws:PrincipalOrgID": org_id}}

    policy["Statement"].append(statement)
    vc["_policy_revision_id"] = new_uuid()
    return json_response(
        {
            "Statement": json.dumps(statement),
            "RevisionId": vc["_policy_revision_id"],
        },
        201,
    )


def _remove_layer_version_permission(
    layer_name: str,
    version: int,
    sid: str,
    query_params: dict | None = None,
):
    vc, err = _find_layer_version(layer_name, version)
    if err:
        return err

    err = _layer_policy_revision_mismatch(vc, query_params)
    if err:
        return err

    policy = vc.get("_policy", {"Statement": []})
    before = len(policy["Statement"])
    policy["Statement"] = [s for s in policy["Statement"] if s.get("Sid") != sid]
    if len(policy["Statement"]) == before:
        return error_response_json(
            "ResourceNotFoundException",
            f"Statement {sid} is not found in resource policy.",
            404,
        )
    vc["_policy_revision_id"] = new_uuid()
    return 204, {}, b""


def _get_layer_version_policy(layer_name: str, version: int):
    vc, err = _find_layer_version(layer_name, version)
    if err:
        return err

    policy = vc.get("_policy", {"Statement": []})
    if not policy.get("Statement"):
        return error_response_json(
            "ResourceNotFoundException",
            "No policy is associated with the given resource.",
            404,
        )
    return json_response(
        {
            "Policy": json.dumps(policy),
            "RevisionId": _layer_policy_revision_id(vc),
        }
    )


def serve_layer_content(
    layer_name: str,
    version: int,
    account_id: str | None = None,
    region: str | None = None,
):
    """Serve raw zip bytes for a layer version (called from app.py)."""
    vc, err = _find_layer_version(layer_name, version, account_id=account_id, region=region)
    if err:
        return err
    zip_data = vc.get("_zip_data")
    if not zip_data:
        return 404, {}, b""
    return 200, {"Content-Type": "application/zip"}, zip_data


# ---------------------------------------------------------------------------
# Event Invoke Config
# ---------------------------------------------------------------------------


def _event_invoke_config(func: dict, qualifier: str | None) -> dict | None:
    configs = func.get("event_invoke_configs") or {}
    key = qualifier or ""
    if key in configs:
        return configs[key]
    # Read legacy unqualified state written by older MiniStack versions.
    if not qualifier:
        return func.get("event_invoke_config")
    return None


def _event_invoke_config_arn(func_name: str, qualifier: str | None) -> str:
    return f"{_func_arn(func_name)}:{qualifier or '$LATEST'}"


def _no_event_invoke_config(func_name: str, qualifier: str | None):
    return error_response_json(
        "ResourceNotFoundException",
        f"The function {_event_invoke_config_arn(func_name, qualifier)} doesn't have an EventInvokeConfig",
        404,
    )


def _get_event_invoke_config(func_name: str, qualifier: str | None = None):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    if not _function_qualifier_exists(_functions[func_name], qualifier):
        return _function_qualifier_not_found(func_name, qualifier)
    eic = _event_invoke_config(_functions[func_name], qualifier)
    if not eic:
        return _no_event_invoke_config(func_name, qualifier)
    return json_response(eic)


_EVENT_INVOKE_SETTINGS = ("MaximumRetryAttempts", "MaximumEventAgeInSeconds", "DestinationConfig")


def _put_event_invoke_config(func_name: str, qualifier: str | None, data: dict, *, update: bool = False):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    if not _function_qualifier_exists(_functions[func_name], qualifier):
        return _function_qualifier_not_found(func_name, qualifier)
    if not any(data.get(k) is not None for k in _EVENT_INVOKE_SETTINGS):
        return _invalid_parameter_value("You must specify at least one of error handling or destination setting.")
    err = _validate_destination_config(data.get("DestinationConfig"))
    if err:
        return err
    func = _functions[func_name]
    current = _event_invoke_config(func, qualifier)
    if update and not current:
        return _no_event_invoke_config(func_name, qualifier)
    # Put replaces the configuration and Update merges into it; a setting never given is left out (AWS capture).
    base = {k: v for k, v in (current or {}).items() if k in _EVENT_INVOKE_SETTINGS} if update else {}
    base.update({k: data[k] for k in _EVENT_INVOKE_SETTINGS if data.get(k) is not None})
    eic = {
        "LastModified": int(time.time()),
        "FunctionArn": _event_invoke_config_arn(func_name, qualifier),
        **{k: base[k] for k in ("MaximumRetryAttempts", "MaximumEventAgeInSeconds") if k in base},
        "DestinationConfig": base.get("DestinationConfig") or {"OnSuccess": {}, "OnFailure": {}},
    }
    func.setdefault("event_invoke_configs", {})[qualifier or ""] = eic
    if not qualifier:
        func["event_invoke_config"] = eic
    return json_response(eic)


def _delete_event_invoke_config(func_name: str, qualifier: str | None = None):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    if not _function_qualifier_exists(_functions[func_name], qualifier):
        return _function_qualifier_not_found(func_name, qualifier)
    func = _functions[func_name]
    configs = func.setdefault("event_invoke_configs", {})
    key = qualifier or ""
    if key not in configs and not (not qualifier and func.get("event_invoke_config")):
        return _no_event_invoke_config(func_name, qualifier)
    configs.pop(key, None)
    if not qualifier:
        func["event_invoke_config"] = None
    return 204, {}, b""


# ---------------------------------------------------------------------------
# Concurrency (reserved)
# ---------------------------------------------------------------------------


def _get_function_concurrency(func_name: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    conc = _functions[func_name].get("concurrency")
    if conc is None:
        return json_response({})
    return json_response({"ReservedConcurrentExecutions": conc})


def _put_function_concurrency(func_name: str, data: dict):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    value = data.get("ReservedConcurrentExecutions", 0)
    _functions[func_name]["concurrency"] = value
    return json_response({"ReservedConcurrentExecutions": value})


def _delete_function_concurrency(func_name: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    _functions[func_name]["concurrency"] = None
    return 204, {}, b""


# ---------------------------------------------------------------------------
# Recursion Config
# ---------------------------------------------------------------------------


def _get_function_recursion_config(func_name: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    loop = _functions[func_name].get("recursive_loop", "Terminate")
    return json_response({"RecursiveLoop": loop})


def _put_function_recursion_config(func_name: str, data: dict):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    value = data.get("RecursiveLoop")
    if value not in ("Allow", "Terminate"):
        return error_response_json(
            "InvalidParameterValueException",
            "RecursiveLoop must be one of: Allow, Terminate",
            400,
        )
    _functions[func_name]["recursive_loop"] = value
    return json_response({"RecursiveLoop": value})


# ---------------------------------------------------------------------------
# Provisioned Concurrency (stubs)
# ---------------------------------------------------------------------------


def _get_provisioned_concurrency(func_name: str, qualifier: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    key = qualifier or "$LATEST"
    pc = _functions[func_name].get("provisioned_concurrency", {}).get(key)
    if not pc:
        return error_response_json(
            "ProvisionedConcurrencyConfigNotFoundException",
            f"No Provisioned Concurrency Config found for function: {_func_arn(func_name)}",
            404,
        )
    return json_response(pc)


def _put_provisioned_concurrency(func_name: str, qualifier: str, data: dict):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    key = qualifier or "$LATEST"
    requested = data.get("ProvisionedConcurrentExecutions", 0)
    pc = {
        "RequestedProvisionedConcurrentExecutions": requested,
        "AvailableProvisionedConcurrentExecutions": requested,
        "AllocatedProvisionedConcurrentExecutions": requested,
        "Status": "READY",
        "LastModified": _now_iso(),
    }
    _functions[func_name].setdefault("provisioned_concurrency", {})[key] = pc
    return json_response(pc, 202)


def _delete_provisioned_concurrency(func_name: str, qualifier: str):
    if func_name not in _functions:
        return error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {_func_arn(func_name)}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    key = qualifier or "$LATEST"
    _functions[func_name].get("provisioned_concurrency", {}).pop(key, None)
    return 204, {}, b""


# ---------------------------------------------------------------------------
# Event Source Mappings
# ---------------------------------------------------------------------------


def esm_source_defaults(is_sqs: bool) -> dict:
    """What AWS reports for a new mapping by source: a stream mapping has its retry,
    age, batching and destination settings; an SQS one has none of them and no
    LastProcessingResult."""
    if is_sqs:
        return {"StateTransitionReason": "USER_INITIATED", "BatchSize": 10}
    return {
        "StateTransitionReason": "User action",
        "BatchSize": 100,
        "LastProcessingResult": "No records processed",
        "MaximumRetryAttempts": -1,
        "MaximumRecordAgeInSeconds": -1,
        "BisectBatchOnFunctionError": False,
        "ParallelizationFactor": 1,
        "TumblingWindowInSeconds": 0,
        "DestinationConfig": {"OnFailure": {}},
    }


def _logging_config(name: str, sent) -> dict:
    """LoggingConfig as sent, over the default Text format and /aws/lambda/<name> group."""
    out = {"LogFormat": "Text", "LogGroup": f"/aws/lambda/{name}"}
    if isinstance(sent, dict):
        out.update({k: v for k, v in sent.items() if v})
    return out


def _fn_config_out(config: dict) -> dict:
    return to_output_shape("lambda", "FunctionConfiguration", config)


def _esm_response(esm: dict, state: str | None = None, modified_now: bool = False) -> dict:
    """Return ESM dict without internal-only fields.

    *state* is the transitional state a create, update or delete answers with
    (``Creating``, ``Updating``, ``Enabling``, ``Disabling``, ``Deleting``); the
    record keeps the settled one. AWS reports a stream mapping's LastModified in
    whole seconds except in the answer to the call that changed it.

    EventSourceMappingArn is derived here rather than stored on the record so
    that mappings created before it existed — restored state included — report
    it too. Callers cannot construct this ARN themselves, and ListTags is keyed
    on it, so omitting it leaves tags unreadable.
    """
    out = {k: v for k, v in esm.items() if k not in ("FunctionName", "Enabled", "Qualifier", "Tags")}
    if state:
        out["State"] = state
    if (not modified_now and isinstance(out.get("LastModified"), float)
            and not str(esm.get("EventSourceArn", "")).startswith("arn:aws:sqs:")):
        out["LastModified"] = int(out["LastModified"])
    esm_id = esm.get("UUID")
    if esm_id:
        out["EventSourceMappingArn"] = _esm_arn(esm_id)
    return out


def _resolve_existing_esm_function(function_ref: str):
    func_name, qualifier = _resolve_request_scoped_name_and_qualifier(function_ref)
    if not func_name or func_name not in _functions:
        return None, None, error_response_json(
            "ResourceNotFoundException",
            f"Function not found: {function_ref}",
            404,
        )
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return None, None, err
    return func_name, qualifier, None


def _validate_scaling_config(data: dict, source_arn: str = ""):
    scaling = data.get("ScalingConfig")
    if not scaling:
        return None
    max_conc = scaling.get("MaximumConcurrency")
    if max_conc is None:
        return None
    # ScalingConfig (MaximumConcurrency) is Amazon SQS-only per the AWS API.
    if ":sqs:" not in source_arn:
        return error_response_json(
            "InvalidParameterValueException",
            "ScalingConfig is only supported for Amazon SQS event sources.",
            400,
        )
    # MaximumConcurrency is an integer; a non-int would otherwise raise on the
    # comparisons below and surface as a 500 instead of a validation error.
    if isinstance(max_conc, bool) or not isinstance(max_conc, int):
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{max_conc}' at 'scalingConfig.maximumConcurrency' "
            "failed to satisfy constraint: Member must be an integer",
            400,
        )
    if max_conc < 2:
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{max_conc}' at 'scalingConfig.maximumConcurrency' "
            "failed to satisfy constraint: Member must have value greater than or equal to 2",
            400,
        )
    if max_conc > 1000:
        return error_response_json(
            "ValidationException",
            f"1 validation error detected: Value '{max_conc}' at 'scalingConfig.maximumConcurrency' "
            "failed to satisfy constraint: Member must have value less than or equal to 1000",
            400,
        )
    return None


def _cross_account_stream_read_error(stream_arn: str, func_name: str, qualifier: str | None):
    """Why a mapping cannot read another account's stream, as AWS answers CreateEventSourceMapping, or
    None. A missing stream is refused in both modes; the stream's policy only under AUTH=true."""
    from ministack.app import AUTH
    from ministack.services import kinesis as _kin

    spec = parse_arn(stream_arn)
    if not _kin._account_exists(spec.account_id):
        return _invalid_parameter_value(
            "Received Exception while reading from provided stream. No account found for the given parameters")
    name = _kinesis_stream_name_from_arn_spec(spec)
    stream = _kin._streams.get_scoped(spec.account_id, spec.region, name)
    func_rec, _cfg = _get_func_record_for_qualifier(func_name, qualifier)
    role = ((func_rec or {}).get("config") or {}).get("Role", "")
    if (not stream or stream.get("StreamARN") != stream_arn
            or (AUTH and _kin.mapping_read_denied(stream_arn, role, func_name, get_account_id()))):
        return _invalid_parameter_value(
            f"Cannot access stream {stream_arn}. Please ensure the role can perform the GetRecords, "
            "GetShardIterator, DescribeStream, DescribeStreamSummary, ListShards, and ListStreams Actions "
            "on your stream.")
    return None


def _validate_esm_batch_size(data: dict):
    """As captured on AWS: BatchSize outside the model's 1 to 10000, on create and update."""
    size = data.get("BatchSize")
    if isinstance(size, bool) or not isinstance(size, int):
        return None
    if size < 1:
        constraint = "greater than or equal to 1"
    elif size > 10000:
        constraint = "less than or equal to 10000"
    else:
        return None
    return error_response_json(
        "ValidationException",
        f"1 validation error detected: Value '{size}' at 'batchSize' failed to satisfy constraint: "
        f"Member must have value {constraint}",
        400,
    )


def _sqs_visibility_error(source_arn, func_name, qualifier):
    """Lambda refuses an SQS mapping whose queue visibility timeout is below the function timeout."""
    from ministack.services import sqs as _sqs
    try:
        spec = parse_arn(source_arn or "")
    except ArnParseError:
        return None
    queue_name = _sqs_queue_name_from_arn_spec(spec)
    if not queue_name or spec.account_id != get_account_id() or spec.region != get_region():
        return None
    queue = _sqs._queues.get(_sqs._queue_url(queue_name))
    _rec, cfg = _get_func_record_for_qualifier(func_name, qualifier)
    if not queue or not cfg:
        return None
    visibility = int(queue["attributes"].get("VisibilityTimeout", "30"))
    timeout = int(cfg.get("Timeout", 3))
    if visibility >= timeout:
        return None
    return error_response_json(
        "InvalidParameterValueException",
        f"Queue visibility timeout: {visibility} seconds is less than Function timeout: {timeout} seconds", 400)


def _create_esm(data: dict):
    err = _validate_esm_batch_size(data) or _validate_scaling_config(data, data.get("EventSourceArn", ""))
    if err:
        return err
    # As captured on AWS: an SQS mapping over 10 records needs a batching window.
    if (":sqs:" in (data.get("EventSourceArn") or "") and isinstance(data.get("BatchSize"), int)
            and data["BatchSize"] > 10 and not data.get("MaximumBatchingWindowInSeconds")):
        return error_response_json(
            "InvalidParameterValueException",
            "Maximum batch window in seconds must be greater than 0 if maximum batch size is greater than 10",
            400,
        )
    esm_id = new_uuid()
    # Preserve the alias/version qualifier if the caller supplied one so
    # poller invocations route to the correct target (#407).
    func_name, qualifier, err = _resolve_existing_esm_function(
        data.get("FunctionName", ""),
    )
    if err:
        return err
    event_source_arn = data.get("EventSourceArn", "")
    event_source_spec, err = _validate_event_source_arn(event_source_arn)
    if err:
        return err
    if event_source_spec.service == "kinesis" and event_source_spec.account_id != get_account_id():
        err = _cross_account_stream_read_error(event_source_arn, func_name, qualifier)
        if err:
            return err

    is_sqs = event_source_spec.service == "sqs"
    if is_sqs:
        err = _sqs_visibility_error(event_source_arn, func_name, qualifier)
        if err:
            return err
    for other in _esms.values():
        if other["EventSourceArn"] == event_source_arn and other["FunctionName"] == func_name:
            message = (
                f'An event source mapping with SQS arn (" {event_source_arn} ") and function (" {func_name} ") '
                f'already exists. Please update or delete the existing mapping with UUID {other["UUID"]}'
                if is_sqs else
                f'The event source arn (" {event_source_arn} ") and function (" {func_name} ") provided mapping '
                f'already exists. Please update or delete the existing mapping with UUID {other["UUID"]}'
            )
            return error_response_json("ResourceConflictException", message, 409)

    enabled = data.get("Enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.lower() != "false"
    esm = {
        "UUID": esm_id,
        "EventSourceArn": event_source_arn,
        "FunctionArn": _func_arn(func_name) + (f":{qualifier}" if qualifier else ""),
        "FunctionName": func_name,
        "Qualifier": qualifier,
        "State": "Enabled" if enabled else "Disabled",
        **esm_source_defaults(is_sqs),
        "MaximumBatchingWindowInSeconds": data.get("MaximumBatchingWindowInSeconds", 0),
        "LastModified": time.time(),
        "Enabled": enabled,
        "FunctionResponseTypes": data.get("FunctionResponseTypes", []),
    }
    if "BatchSize" in data:
        esm["BatchSize"] = data["BatchSize"]
    # Optional stream/poll settings — stored on create (previously only picked
    # up on UpdateEventSourceMapping), so GetEventSourceMapping echoes them and
    # the poller can honor MaximumRecordAgeInSeconds + the OnFailure destination.
    for _opt in ("MaximumRetryAttempts", "MaximumRecordAgeInSeconds",
                 "BisectBatchOnFunctionError", "ParallelizationFactor",
                 "DestinationConfig", "TumblingWindowInSeconds", "KMSKeyArn",
                 "MetricsConfig", "LoggingConfig", "ProvisionedPollerConfig",
                 "StartingPositionTimestamp", "Topics", "Queues",
                 "SourceAccessConfigurations", "SelfManagedEventSource",
                 "AmazonManagedKafkaEventSourceConfig", "SelfManagedKafkaEventSourceConfig",
                 "DocumentDBEventSourceConfig"):
        if _opt in data:
            esm[_opt] = data[_opt]
    if event_source_spec.service != "sqs":
        esm["StartingPosition"] = data.get("StartingPosition", "LATEST")
        _init_stream_position(esm_id, event_source_arn, esm["StartingPosition"])
    if data.get("FilterCriteria"):
        esm["FilterCriteria"] = data.get("FilterCriteria")
    if data.get("ScalingConfig"):
        esm["ScalingConfig"] = data["ScalingConfig"]
    # #442: Tags are accepted on CreateEventSourceMapping. Stored inline on
    # the ESM record; surfaced via _list_tags for the ESM ARN.
    tags = data.get("Tags") or {}
    if tags:
        esm["Tags"] = dict(tags)
    _esms[esm_id] = esm
    _ensure_poller()
    creating = "Creating" if (enabled or not is_sqs) else "Disabled"
    return json_response(_esm_response(esm, state=creating, modified_now=True), 202)


def _get_esm(esm_id: str):
    esm = _esms.get(esm_id)
    if not esm:
        return error_response_json(
            "ResourceNotFoundException",
            "The resource you requested does not exist.",
            404,
        )
    return json_response(_esm_response(esm))


def _list_esms(query_params: dict):
    func = _resolve_request_scoped_name(_qp_first(query_params, "FunctionName"))
    source_arn = _qp_first(query_params, "EventSourceArn")
    marker = _qp_first(query_params, "Marker")
    max_items = int(_qp_first(query_params, "MaxItems", "100"))

    result = list(_esms.values())
    if func:
        result = [e for e in result if e["FunctionName"] == func]
    if source_arn:
        result = [e for e in result if e["EventSourceArn"] == source_arn]

    start = 0
    if marker:
        for i, e in enumerate(result):
            if e["UUID"] == marker:
                start = i + 1
                break

    page = result[start : start + max_items]
    resp: dict = {"EventSourceMappings": [_esm_response(e) for e in page]}
    if start + max_items < len(result):
        resp["NextMarker"] = page[-1]["UUID"] if page else ""
    return json_response(resp)


def _update_esm(esm_id: str, data: dict):
    err = _validate_esm_batch_size(data)
    if err:
        return err
    esm = _esms.get(esm_id)
    if not esm:
        return error_response_json(
            "ResourceNotFoundException",
            f"Event source mapping not found: {esm_id}",
            404,
        )
    err = (_validate_scaling_config(data, esm.get("EventSourceArn", ""))
           or _sqs_visibility_error(esm.get("EventSourceArn"), esm["FunctionName"], esm.get("Qualifier")))
    if err:
        return err
    for key in (
        "BatchSize",
        "MaximumBatchingWindowInSeconds",
        "FunctionResponseTypes",
        "MaximumRetryAttempts",
        "MaximumRecordAgeInSeconds",
        "BisectBatchOnFunctionError",
        "ParallelizationFactor",
        "DestinationConfig",
        "FilterCriteria",
        "ScalingConfig",
        "TumblingWindowInSeconds",
        "KMSKeyArn",
        "MetricsConfig",
        "LoggingConfig",
        "ProvisionedPollerConfig",
        "SourceAccessConfigurations",
        "AmazonManagedKafkaEventSourceConfig",
        "SelfManagedKafkaEventSourceConfig",
        "DocumentDBEventSourceConfig",
    ):
        if key in data:
            esm[key] = data[key]
    was_enabled = esm.get("State") == "Enabled"
    if "Enabled" in data:
        esm["Enabled"] = data["Enabled"]
        esm["State"] = "Enabled" if data["Enabled"] else "Disabled"
    if "FunctionName" in data:
        new_name, qualifier, err = _resolve_existing_esm_function(data["FunctionName"])
        if err:
            return err
        esm["FunctionName"] = new_name
        esm["Qualifier"] = qualifier
        esm["FunctionArn"] = _func_arn(new_name) + (f":{qualifier}" if qualifier else "")
    esm["LastModified"] = time.time()
    now_enabled = esm.get("State") == "Enabled"
    if now_enabled != was_enabled:
        state = "Enabling" if now_enabled else "Disabling"
    elif now_enabled or not str(esm.get("EventSourceArn", "")).startswith("arn:aws:sqs:"):
        state = "Updating"
    else:
        state = "Disabled"  # an SQS mapping that stays disabled
    return json_response(_esm_response(esm, state=state, modified_now=True), 202)


def _delete_esm(esm_id: str):
    esm = _esms.pop(esm_id, None)
    if not esm:
        return error_response_json(
            "ResourceNotFoundException",
            f"Event source mapping not found: {esm_id}",
            404,
        )
    _release_esm_poll_state(esm_id)
    return json_response(_esm_response(esm, state="Deleting"), 202)


def _release_esm_poll_state(esm_id: str) -> None:
    """Drop the poller bookkeeping a deleted ESM leaves behind, so a long-lived
    container does not accumulate one entry per create/delete cycle."""
    with _dynamodb_stream_positions_lock:
        _dynamodb_stream_positions.pop(esm_id, None)
        _dynamodb_stream_retries.pop(esm_id, None)
    _kinesis_positions.pop(esm_id, None)
    _kinesis_retry_segments.pop(esm_id, None)
    _esm_backoff_until.pop(esm_id, None)
    _sqs_esm_pending.pop(esm_id, None)


# ---------------------------------------------------------------------------
# ESM Poller (SQS + Kinesis + DynamoDB Streams)
# ---------------------------------------------------------------------------

# Per-ESM Kinesis iterator tracking: esm_uuid -> {shard_id: position}
_kinesis_positions = AccountRegionScopedDict()
# Failed Kinesis batches still being retried (bisect halves, partial-failure rest):
# esm_uuid -> {shard_id: [sizes of the pieces still to deliver, in order]}
_kinesis_retry_segments = AccountRegionScopedDict()
# Per-ESM DynamoDB stream tracking: esm_uuid -> {shard_id: position}
_dynamodb_stream_positions = AccountRegionScopedDict()
# Failed DynamoDB batches: esm_uuid -> (stream position, raw batch size, invoke count).
# Transient, like the stream records the batches refer to.
_dynamodb_stream_retries = AccountRegionScopedDict()
_dynamodb_stream_positions_lock = threading.Lock()
# Per-ESM invoke-failure cooldown: esm_uuid -> monotonic time before which the
# poller skips this ESM. Keeps a broken ESM's retries paced even while other
# ESMs are busy and keep _poll_loop from sleeping between passes. Not
# persisted — a warm boot simply starts with no cooldowns in effect.
_esm_backoff_until = AccountRegionScopedDict()
_ESM_BACKOFF_SECONDS = 1.0
# SQS records an ESM has received and holds until its batch is full, its
# MaximumBatchingWindowInSeconds ends or the payload reaches 6 MB (Lambda SQS
# batching docs): esm_uuid -> {"started": time, "msgs": [...]}.
_sqs_esm_pending = AccountRegionScopedDict()
_ESM_PAYLOAD_LIMIT = 6 * 1024 * 1024

# SQS batches run off the poll thread so a slow handler can't stall other ESMs.
# Per-ESM limit is ScalingConfig.MaximumConcurrency, else this default.
_ESM_SQS_DEFAULT_CONCURRENCY = 5
# esm_uuid -> dispatched batches not yet finished.
_esm_inflight: dict[str, int] = {}
_esm_inflight_lock = threading.Lock()
# Set when a dispatched batch finishes or a source gains work, so _poll_loop acts at once.
_esm_wake = esm_wake


def _sqs_esm_concurrency(esm: dict, func_rec: dict, config: dict, queue: dict | None = None) -> int:
    """In-flight batches allowed for one SQS event source mapping.

    FIFO is 1: "Amazon SQS ensures that messages in the same group are
    delivered to Lambda in order", and a batch here spans groups, so two in
    flight reorder one. Serial until the poller splits batches by
    MessageGroupId.
    """
    if (queue or {}).get("is_fifo"):
        return 1
    limit = (esm.get("ScalingConfig") or {}).get("MaximumConcurrency") or _ESM_SQS_DEFAULT_CONCURRENCY
    reserved = _reserved_concurrency(func_rec, config)
    return min(limit, reserved) if reserved is not None else limit


def _dispatch_esm_batch(esm_id: str, fn, *args) -> None:
    with _esm_inflight_lock:
        _esm_inflight[esm_id] = _esm_inflight.get(esm_id, 0) + 1

    def _task():
        try:
            fn(*args)
        finally:
            with _esm_inflight_lock:
                remaining = _esm_inflight.get(esm_id, 0) - 1
                if remaining > 0:
                    _esm_inflight[esm_id] = remaining
                else:
                    _esm_inflight.pop(esm_id, None)
            _esm_wake.set()

    spawn_background(_task, thread_name="ministack-esm")


def _init_stream_position(esm_id, source_arn, starting):
    """Anchor a DynamoDB-stream ESM's read position at subscription time so
    LATEST does not depend on when the poller thread first ticks. No-op if the
    position was already set."""
    if ":dynamodb:" not in source_arn or "/stream/" not in source_arn:
        return
    from ministack.services import dynamodb as _ddb

    stream_records = getattr(_ddb, "_stream_records", None)
    if stream_records is None:
        return
    table_name = source_arn.split("/stream/")[0].split("/")[-1]
    with _dynamodb_stream_positions_lock:
        if esm_id in _dynamodb_stream_positions:
            return
        if starting == "TRIM_HORIZON":
            _dynamodb_stream_positions[esm_id] = _ddb.stream_start_position(table_name)
        else:
            _dynamodb_stream_positions[esm_id] = _ddb.stream_end_position(table_name)


def _ensure_poller():
    global _poller_started
    with _poller_lock:
        if not _poller_started:
            t = threading.Thread(target=_poll_loop, daemon=True)
            t.start()
            _poller_started = True


# A wake that found nothing (another tenant's traffic, an unmapped source) delays the next wake by this much.
_ESM_IDLE_WAKE_GAP_SECONDS = 0.05


def _poll_loop():
    """Background thread: polls SQS/Kinesis/DynamoDB for active ESMs and invokes Lambda."""
    idle_wake = False
    while True:
        processed = False
        _esm_wake.clear()
        try:
            processed = _poll_sqs() or processed
        except Exception as e:
            logger.error("ESM SQS poller error: %s", e)
        try:
            processed = _poll_kinesis() or processed
        except Exception as e:
            logger.error("ESM Kinesis poller error: %s", e)
        try:
            processed = _poll_dynamodb_streams() or processed
        except Exception as e:
            logger.error("ESM DynamoDB streams poller error: %s", e)
        # A pass that found work likely left more behind it - loop again 
        # immediately rather than waiting out the idle cadence below, so
        # throughput isn't throttled to batch_size-per-tick.
        if not processed:
            if idle_wake:
                time.sleep(_ESM_IDLE_WAKE_GAP_SECONDS)
            idle_wake = bool(_esm_wake.wait(1 if _esms.has_any() else 5))
        else:
            idle_wake = False


def _iter_all_esms():
    for scoped_key, esm in list(_esms._data.items()):
        if len(scoped_key) == 3:
            acct_id, region, _esm_key = scoped_key
        else:
            acct_id, _esm_key = scoped_key
            region = REGION
        yield acct_id, region, esm


def _sqs_message_attributes_to_camel_case(attrs: dict) -> dict:
    """SQS stores attributes with the PascalCase inner keys its API uses on
    the wire (StringValue/DataType/BinaryValue/...). The Lambda ESM
    re-serializes them to camelCase before invoking the function; typed
    handler bindings (e.g. Java's SQSEvent.MessageAttribute) reject the
    PascalCase form. First-char lowercasing also covers StringListValues/
    BinaryListValues without an allowlist."""
    return {
        name: {(k[0].lower() + k[1:] if k else k): v for k, v in inner.items()}
        for name, inner in (attrs or {}).items()
    }


def _poll_sqs():
    """Returns True if any ESM took a batch this pass (dispatched for invoke,
    or filtered out entirely)."""
    from ministack.services import sqs as _sqs

    processed_any = False

    for acct_id, region, esm in _iter_all_esms():
        account_token = _request_account_id.set(acct_id)
        region_token = _request_region.set(region)
        try:
            if not esm.get("Enabled", True):
                continue
            source_arn = esm.get("EventSourceArn", "")
            try:
                source_spec = parse_arn(source_arn)
            except ArnParseError:
                continue
            if (
                source_spec.service != "sqs"
                or source_spec.account_id != get_account_id()
                or source_spec.region != get_region()
            ):
                continue
            queue_name = _sqs_queue_name_from_arn_spec(source_spec)
            if not queue_name:
                continue

            func_name = esm["FunctionName"]
            qualifier = esm.get("Qualifier")
            func_rec, _cfg = _get_func_record_for_qualifier(func_name, qualifier)
            if func_rec is None:
                continue

            queue_url = _sqs._queue_url(queue_name)
            queue = _sqs._queues.get(queue_url)
            if not queue or queue.get("attributes", {}).get("QueueArn") != source_arn:
                continue

            esm_id = esm["UUID"]
            if _esm_backoff_until.get(esm_id, 0) > time.time():
                continue
            # Only this thread increments, so the count can't rise before dispatch.
            if _esm_inflight.get(esm_id, 0) >= _sqs_esm_concurrency(esm, func_rec, _cfg, queue):
                continue

            batch_size = esm.get("BatchSize", 10)
            window = esm.get("MaximumBatchingWindowInSeconds") or 0
            now = time.time()

            pending = _sqs_esm_pending.pop(esm_id, None) or {"started": now, "msgs": []}
            batch = _fill_sqs_esm_batch(_sqs, queue_url, pending["msgs"], batch_size)
            if not batch:
                continue
            if (window and len(batch) < batch_size and _sqs_batch_bytes(batch) < _ESM_PAYLOAD_LIMIT
                    and now - pending["started"] < window):
                _sqs_esm_pending[esm_id] = {"started": pending["started"], "msgs": batch}
                continue

            records = []
            for msg in batch:
                first_recv = msg.get("first_receive_at") or now
                attributes = {
                    "ApproximateReceiveCount": str(msg.get("receive_count", 1)),
                    "SentTimestamp": str(int(msg["sent_at"] * 1000)),
                    "SenderId": get_account_id(),
                    "ApproximateFirstReceiveTimestamp": str(int(first_recv * 1000)),
                }
                # AWSTraceHeader carries X-Ray / OpenTelemetry trace context
                # through SQS into the consumer; AWS delivers it inside the
                # record's attributes map when the producer set it.
                trace_header = (msg.get("sys") or {}).get("AWSTraceHeader")
                if trace_header:
                    attributes["AWSTraceHeader"] = trace_header
                # FIFO records carry their sequencing attributes, per the
                # documented FIFO event shape.
                if msg.get("group_id"):
                    attributes["MessageGroupId"] = msg["group_id"]
                if msg.get("dedup_id"):
                    attributes["MessageDeduplicationId"] = msg["dedup_id"]
                if msg.get("seq") is not None:
                    attributes["SequenceNumber"] = str(msg["seq"])
                records.append({
                    "messageId": msg["id"],
                    "receiptHandle": msg["receipt_handle"],
                    "body": msg["body"],
                    "attributes": attributes,
                    "messageAttributes": _sqs_message_attributes_to_camel_case(
                        msg.get("message_attributes", {})
                    ),
                    "md5OfBody": msg.get("md5_body") or msg.get("md5") or "",
                    "eventSource": "aws:sqs",
                    "eventSourceARN": source_arn,
                    "awsRegion": get_region(),
                })

            # Apply FilterCriteria before invoking — AWS filters records out
            # *before* the handler runs, so non-matching records are silently
            # dropped (and immediately deleted from the queue like successful ones).
            records = _apply_filter_criteria(records, esm)
            if not records:
                # All records filtered out — treat the batch as processed.
                for msg in batch:
                    queue["messages"].remove(msg)
                processed_any = True
                continue

            _dispatch_esm_batch(
                esm_id, _run_sqs_batch, esm, func_rec, {"Records": records}, batch, queue_url, queue_name
            )
            processed_any = True
        finally:
            _request_account_id.reset(account_token)
            _request_region.reset(region_token)

    return processed_any


def _sqs_batch_bytes(batch):
    return sum(len(m.get("body") or "") for m in batch)


def _fill_sqs_esm_batch(_sqs, queue_url, batch, batch_size):
    """Receive into ``batch``, 10 at a time, until it holds batch_size records, the queue has none
    to hand out, or the payload reaches 6 MB. A held record received again keeps its newest copy."""
    batch = list(batch)
    while len(batch) < batch_size and _sqs_batch_bytes(batch) < _ESM_PAYLOAD_LIMIT:
        got = _sqs._receive_messages_for_esm(queue_url, min(10, batch_size - len(batch)))
        fresh = {m["id"] for m in got}
        held = {m["id"] for m in batch}
        batch = [m for m in batch if m["id"] not in fresh] + got
        if not fresh - held:
            break
    return batch


def _batch_item_failures(esm, result):
    """The itemIdentifier values of a ReportBatchItemFailures response, as returned (None for a
    missing or misnamed key). Empty when the mapping doesn't report item failures."""
    if "ReportBatchItemFailures" not in esm.get("FunctionResponseTypes", []):
        return []
    body = result.get("body")
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except json.JSONDecodeError:
            return []
    failures = body.get("batchItemFailures") if isinstance(body, dict) else None
    if not isinstance(failures, list):
        return []
    return [f.get("itemIdentifier") if isinstance(f, dict) else None for f in failures]


def _run_sqs_batch(esm, func_rec, event, batch, queue_url, queue_name):
    from ministack.services import sqs as _sqs

    esm_id = esm["UUID"]
    func_name = esm["FunctionName"]
    result = _execute_function(func_rec, event)

    if result.get("error"):
        err_body = result.get("body") or {}
        err_type = err_body.get("errorType") if isinstance(err_body, dict) else None
        err_msg = err_body.get("errorMessage") if isinstance(err_body, dict) else None
        logger.warning(
            "ESM: Lambda %s failed processing SQS batch from %s (errorType=%s errorMessage=%s)\n%s",
            func_name, queue_name, err_type, err_msg, result.get("log", ""),
        )
        # Failed messages stay invisible for their visibility timeout; pace
        # retries so the poll loop doesn't spin on a broken ESM.
        _esm_backoff_until[esm_id] = time.time() + _ESM_BACKOFF_SECONDS
        return

    _esm_backoff_until.pop(esm_id, None)
    failed_ids = {fid for fid in _batch_item_failures(esm, result) if fid}

    # Delete only the messages that succeeded (not in failed_ids)
    succeeded = [msg for msg in batch if msg["id"] not in failed_ids]
    receipt_handles = {msg["receipt_handle"] for msg in succeeded if msg.get("receipt_handle")}
    if receipt_handles:
        _sqs._delete_messages_for_esm(queue_url, receipt_handles)

    n_failed = len(batch) - len(succeeded)
    if n_failed:
        logger.info("ESM: Lambda %s processed %d SQS messages from %s (%d partial failures)",
                    func_name, len(succeeded), queue_name, n_failed)
    else:
        logger.info("ESM: Lambda %s processed %d SQS messages from %s", func_name, len(batch), queue_name)
    log_output = result.get("log", "")
    if log_output:
        logger.info("ESM: Lambda %s output:\n%s", func_name, log_output)


def _cross_account_read_problem(stream_arn, func_rec):
    """LastProcessingResult while a running mapping cannot read another account's stream (AUTH=true), or None."""
    from ministack.app import AUTH
    from ministack.services import kinesis as _kin

    if not AUTH:
        return None
    role = (func_rec.get("config") or {}).get("Role", "")
    return _kin.running_mapping_read_problem(stream_arn, role, get_account_id())


def _poll_kinesis():
    """Returns True if any shard advanced past a batch this pass (successfully
    invoked, or filtered out entirely)."""
    from ministack.services import kinesis as _kin

    processed_any = False

    for acct_id, region, esm in _iter_all_esms():
        account_token = _request_account_id.set(acct_id)
        region_token = _request_region.set(region)
        try:
            if not esm.get("Enabled", True):
                continue
            source_arn = esm.get("EventSourceArn", "")
            try:
                source_spec = parse_arn(source_arn)
            except ArnParseError:
                continue
            if source_spec.service != "kinesis" or source_spec.region != get_region():
                continue
            stream_name = _kinesis_stream_name_from_arn_spec(source_spec)
            if not stream_name:
                continue

            func_name = esm["FunctionName"]
            qualifier = esm.get("Qualifier")
            func_rec, _cfg = _get_func_record_for_qualifier(func_name, qualifier)
            if func_rec is None:
                continue

            # A cross-account mapping reads the stream in its owner's account, while its policy allows it.
            stream = _kin._streams.get_scoped(source_spec.account_id, source_spec.region, stream_name)
            if not stream or stream.get("StreamARN") != source_arn or stream["StreamStatus"] != "ACTIVE":
                continue
            if source_spec.account_id != get_account_id():
                problem = _cross_account_read_problem(source_arn, func_rec)
                if problem:
                    esm["LastProcessingResult"] = problem
                    continue

            esm_id = esm["UUID"]
            if _esm_backoff_until.get(esm_id, 0) > time.time():
                continue

            if esm_id not in _kinesis_positions:
                starting = esm.get("StartingPosition", "LATEST")
                _kinesis_positions[esm_id] = {}
                for shard_id, shard in stream["shards"].items():
                    if starting == "TRIM_HORIZON":
                        _kinesis_positions[esm_id][shard_id] = 0
                    else:
                        _kinesis_positions[esm_id][shard_id] = len(shard["records"])

            batch_size = esm.get("BatchSize", 100)
            positions = _kinesis_positions[esm_id]

            for shard_id, shard in stream["shards"].items():
                if shard_id not in positions:
                    positions[shard_id] = len(shard["records"])
                    continue

                pos = positions[shard_id]
                halves = _kinesis_retry_segments.get(esm_id, {}).get(shard_id)
                raw_records = shard["records"][pos:pos + (halves[0] if halves else batch_size)]
                if not raw_records:
                    continue

                records = []
                for r in raw_records:
                    data_val = r["Data"]
                    if isinstance(data_val, bytes):
                        data_b64 = base64.b64encode(data_val).decode("ascii")
                    elif isinstance(data_val, str):
                        try:
                            base64.b64decode(data_val, validate=True)
                            data_b64 = data_val
                        except Exception:
                            data_b64 = base64.b64encode(data_val.encode("utf-8")).decode("ascii")
                    else:
                        data_b64 = base64.b64encode(str(data_val).encode("utf-8")).decode("ascii")

                    records.append({
                        "kinesis": {
                            "kinesisSchemaVersion": "1.0",
                            "partitionKey": r["PartitionKey"],
                            "sequenceNumber": r["SequenceNumber"],
                            "data": data_b64,
                            "approximateArrivalTimestamp": r["ApproximateArrivalTimestamp"],
                        },
                        "eventSource": "aws:kinesis",
                        "eventVersion": "1.0",
                        "eventID": f"{shard_id}:{r['SequenceNumber']}",
                        "eventName": "aws:kinesis:record",
                        "invokeIdentityArn": f"arn:aws:iam::{get_account_id()}:role/lambda-role",
                        "awsRegion": get_region(),
                        "eventSourceARN": source_arn,
                    })

                # AWS drops records that don't match FilterCriteria before invoke.
                # Advance past the raw batch we consumed — filtered records are
                # treated as "successfully processed" (same semantics as the
                # normal success path below, which adds len(raw_records)).
                records = _apply_filter_criteria(records, esm)
                if not records:
                    _kinesis_positions[esm_id][shard_id] = pos + len(raw_records)
                    _kinesis_retry_done(esm_id, shard_id)
                    processed_any = True
                    continue

                event = {"Records": records}
                result = _execute_function(func_rec, event)

                if not result.get("error"):
                    failed = _batch_item_failures(esm, result)
                    seqs = [r["SequenceNumber"] for r in raw_records]
                    if failed and all(f in seqs for f in failed):
                        first = min(seqs.index(f) for f in failed)
                        positions[shard_id] = pos + first
                        # AWS capture: the retry holds only the rest of this batch, bisect on or off.
                        _kinesis_retry_segments.setdefault(esm_id, {})[shard_id] = (
                            [len(raw_records) - first] + (halves or [])[1:])
                        _esm_backoff_until[esm_id] = time.time() + _ESM_BACKOFF_SECONDS
                        esm["LastProcessingResult"] = "OK"
                        processed_any = True
                        continue
                    if failed:
                        result = {**result, "error": True}

                if result.get("error"):
                    if esm.get("BisectBatchOnFunctionError") and len(raw_records) > 1:
                        n = len(raw_records)
                        _kinesis_retry_segments.setdefault(esm_id, {})[shard_id] = [n // 2, n - n // 2] + (halves or [])[1:]
                    err_body = result.get("body") or {}
                    err_type = err_body.get("errorType") if isinstance(err_body, dict) else None
                    err_msg = err_body.get("errorMessage") if isinstance(err_body, dict) else None
                    esm["LastProcessingResult"] = "PROBLEM: Function call failed"
                    logger.warning(
                        "ESM: Lambda %s failed processing Kinesis batch from %s/%s (errorType=%s errorMessage=%s)\n%s",
                        func_name, stream_name, shard_id, err_type, err_msg, result.get("log", ""),
                    )
                    # Position doesn't advance on failure, so the next pass
                    # would refetch this exact batch — don't report it as
                    # processed.
                    _esm_backoff_until[esm_id] = time.time() + _ESM_BACKOFF_SECONDS
                else:
                    processed_any = True
                    _esm_backoff_until.pop(esm_id, None)
                    positions[shard_id] = pos + len(raw_records)
                    _kinesis_retry_done(esm_id, shard_id)
                    esm["LastProcessingResult"] = "OK"
                    log_output = result.get("log", "")
                    if log_output:
                        logger.info("ESM: Lambda %s output:\n%s", func_name, log_output)
                    logger.info(
                        "ESM: Lambda %s processed %d Kinesis records from %s/%s",
                        func_name, len(raw_records), stream_name, shard_id,
                    )
        finally:
            _request_account_id.reset(account_token)
            _request_region.reset(region_token)

    return processed_any


def _kinesis_retry_done(esm_id, shard_id):
    """Drop the retry piece a Kinesis shard just finished; the next piece is fetched next."""
    halves = _kinesis_retry_segments.get(esm_id, {}).get(shard_id)
    if halves:
        halves.pop(0)
        if not halves:
            _kinesis_retry_segments[esm_id].pop(shard_id, None)


def _send_ddb_stream_failure_record(esm, func_rec, batch, stream_arn, result, condition, invoke_count):
    """July 2026: send a DynamoDB-stream ESM on-failure invocation record to the
    configured `DestinationConfig.OnFailure` target (SQS/SNS) when a batch ages
    past `MaximumRecordAgeInSeconds` (`MaxRecordAgeExceeded`) or exhausts its
    retries (`RetryAttemptsExhausted`). Matches the AWS `DDBStreamBatchInfo`
    destination-record shape; the records themselves are not included."""
    from ministack.services import dynamodb as _ddb
    dest = ((esm.get("DestinationConfig") or {}).get("OnFailure") or {}).get("Destination")
    if not dest:
        return
    config = func_rec.get("config") or func_rec
    first = (batch[0] or {}).get("dynamodb", {}) if batch else {}
    last = (batch[-1] or {}).get("dynamodb", {}) if batch else {}

    def _iso(ts):
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(ts)))

    now = time.time()
    envelope = {
        "requestContext": {
            "requestId": new_uuid(),
            "functionArn": config.get("FunctionArn", ""),
            "condition": condition,
            "approximateInvokeCount": invoke_count,
        },
        "responseContext": {
            "statusCode": 200,
            "executedVersion": "$LATEST",
            "functionError": result.get("function_error") or "Unhandled",
        },
        "version": "1.0",
        "timestamp": _iso(now),
        "DDBStreamBatchInfo": {
            "shardId": _ddb.stream_shard_id(stream_arn),
            "startSequenceNumber": str(first.get("SequenceNumber", "")),
            "endSequenceNumber": str(last.get("SequenceNumber", "")),
            "approximateArrivalOfFirstRecord": _iso(first.get("ApproximateCreationDateTime", now)),
            "approximateArrivalOfLastRecord": _iso(last.get("ApproximateCreationDateTime", now)),
            "batchSize": len(batch),
            "streamArn": stream_arn,
        },
    }
    body = json.dumps(envelope)
    try:
        spec = parse_arn(dest)
    except ArnParseError:
        return
    try:
        if spec.service == "sqs":
            import ministack.services.sqs as _sqs
            target_q = _sqs._queue_by_arn(dest)
            if target_q is not None:
                target_q["messages"].append({
                    "id": new_uuid(), "body": body,
                    "md5_body": hashlib.md5(body.encode()).hexdigest(), "md5_attrs": "",
                    "receipt_handle": None, "sent_at": now, "visible_at": now + _sqs.queue_delay(target_q),
                    "receive_count": 0, "first_receive_at": None, "message_attributes": {},
                    "sys": {"SenderId": get_account_id(), "SentTimestamp": str(int(now * 1000))},
                    "group_id": None, "dedup_id": None, "dedup_cache_key": None, "seq": None,
                })
                esm_wake.set()
        elif spec.service == "sns":
            import ministack.services.sns as _sns
            if dest in _sns._topics:
                _sns._fanout(dest, new_uuid(), body, "Lambda ESM failure", "", {})
    except Exception as exc:
        logger.error("DynamoDB ESM on-failure dispatch failed: %s", exc)


def _poll_dynamodb_streams():
    """Returns True if any table advanced past a batch this pass (successfully
    invoked, or filtered out entirely)."""
    from ministack.services import dynamodb as _ddb

    stream_records = getattr(_ddb, "_stream_records", None)
    if stream_records is None:
        return False

    processed_any = False

    for acct_id, region, esm in _iter_all_esms():
        account_token = _request_account_id.set(acct_id)
        region_token = _request_region.set(region)
        try:
            if not esm.get("Enabled", True):
                continue
            source_arn = esm.get("EventSourceArn", "")
            try:
                source_spec = parse_arn(source_arn)
            except ArnParseError:
                continue
            if (
                source_spec.service != "dynamodb"
                or source_spec.account_id != get_account_id()
                or source_spec.region != get_region()
            ):
                continue
            table_stream = _dynamodb_stream_table_from_arn_spec(source_spec)
            if table_stream is None:
                continue
            table_name, _stream_label = table_stream

            func_name = esm["FunctionName"]
            qualifier = esm.get("Qualifier")
            func_rec, _cfg = _get_func_record_for_qualifier(func_name, qualifier)
            if func_rec is None:
                continue

            table = _ddb._tables.get(table_name)
            if not table or table.get("LatestStreamArn") != source_arn:
                continue
            horizon = _ddb.stream_start_position(table_name)
            end = _ddb.stream_end_position(table_name)
            if end == horizon:
                continue

            esm_id = esm["UUID"]
            if _esm_backoff_until.get(esm_id, 0) > time.time():
                continue

            with _dynamodb_stream_positions_lock:
                if esm_id not in _dynamodb_stream_positions:
                    starting = esm.get("StartingPosition", "LATEST")
                    if starting == "TRIM_HORIZON":
                        _dynamodb_stream_positions[esm_id] = horizon
                    else:
                        _dynamodb_stream_positions[esm_id] = end
                # Records that expired since the last pass are gone; resume at
                # the trim horizon rather than replaying from a stale offset.
                pos = max(_dynamodb_stream_positions[esm_id], horizon)
                _dynamodb_stream_positions[esm_id] = pos
                retry_pos, batch_size, invoke_count = _dynamodb_stream_retries.get(
                    esm_id, (pos, esm.get("BatchSize", 100), 0)
                )
                if retry_pos != pos:
                    # The failed records have moved behind the trim horizon.
                    _dynamodb_stream_retries.pop(esm_id, None)
                    batch_size, invoke_count = esm.get("BatchSize", 100), 0

            batch = _ddb.stream_records_since(table_name, pos, batch_size)
            if not batch:
                continue
            # GetRecords keys userIdentity PrincipalId/Type; the Lambda event keys it principalId/type.
            batch = [{**r, "userIdentity": {k[0].lower() + k[1:]: v for k, v in r["userIdentity"].items()}}
                     if r.get("userIdentity") else r for r in batch]

            raw_len = len(batch)
            batch = _apply_filter_criteria(batch, esm)
            if not batch:
                # All records filtered — advance position so we don't re-evaluate.
                with _dynamodb_stream_positions_lock:
                    _dynamodb_stream_positions[esm_id] = pos + raw_len
                    _dynamodb_stream_retries.pop(esm_id, None)
                processed_any = True
                continue

            event = {"Records": batch}
            result = _execute_function(func_rec, event)

            if result.get("error"):
                err_body = result.get("body") or {}
                err_type = err_body.get("errorType") if isinstance(err_body, dict) else None
                err_msg = err_body.get("errorMessage") if isinstance(err_body, dict) else None
                esm["LastProcessingResult"] = "PROBLEM: Function call failed"
                logger.warning(
                    "ESM: Lambda %s failed processing DynamoDB stream batch from %s (errorType=%s errorMessage=%s)\n%s",
                    func_name, table_name, err_type, err_msg, result.get("log", ""),
                )
                if not (result.get("throttle") or result.get("service_error")):
                    invoke_count += 1
                condition = None
                max_age = esm.get("MaximumRecordAgeInSeconds")
                if max_age and int(max_age) > 0:
                    oldest = min(
                        (float((r.get("dynamodb") or {}).get("ApproximateCreationDateTime", time.time()))
                         for r in batch),
                        default=time.time(),
                    )
                    if (time.time() - oldest) > int(max_age):
                        condition = "MaxRecordAgeExceeded"
                max_retries = esm.get("MaximumRetryAttempts", -1)
                if condition is None and isinstance(max_retries, int) and 0 <= max_retries < invoke_count:
                    condition = "RetryAttemptsExhausted"
                if condition is None:
                    # Keep the original batch boundary even if newer records arrive.
                    with _dynamodb_stream_positions_lock:
                        if esm_id in _esms:
                            _dynamodb_stream_retries[esm_id] = (pos, raw_len, invoke_count)
                            _esm_backoff_until[esm_id] = time.time() + _ESM_BACKOFF_SECONDS
                    continue
                _send_ddb_stream_failure_record(esm, func_rec, batch, source_arn, result, condition, invoke_count)
            else:
                esm["LastProcessingResult"] = "OK"
                log_output = result.get("log", "")
                if log_output:
                    logger.info("ESM: Lambda %s output:\n%s", func_name, log_output)
                logger.info(
                    "ESM: Lambda %s processed %d DynamoDB stream records from %s",
                    func_name, len(batch), table_name,
                )
            processed_any = True
            with _dynamodb_stream_positions_lock:
                _esm_backoff_until.pop(esm_id, None)
                _dynamodb_stream_retries.pop(esm_id, None)
                if esm_id in _esms:
                    _dynamodb_stream_positions[esm_id] = pos + raw_len
        finally:
            _request_account_id.reset(account_token)
            _request_region.reset(region_token)

    return processed_any


# ---------------------------------------------------------------------------
# Function URL Config
# ---------------------------------------------------------------------------


def _url_config_key(func_name: str, qualifier: str | None) -> str:
    return f"{func_name}:{qualifier}" if qualifier and qualifier != "$LATEST" else func_name


def _validate_function_url_qualifier(func_name: str, qualifier: str | None):
    err = _validate_function_qualifier_exists(func_name, qualifier)
    if err:
        return err
    if qualifier and qualifier != "$LATEST" and qualifier not in _functions[func_name].get("aliases", {}):
        return error_response_json(
            "InvalidParameterValueException",
            "Function URLs can only be configured for an unqualified function or an alias.",
            400,
        )
    return None


def _create_function_url_config(func_name: str, data: dict, qualifier: str | None):
    if func_name not in _functions:
        return error_response_json("ResourceNotFoundException", f"Function not found: {_func_arn(func_name)}", 404)
    err = _validate_function_url_qualifier(func_name, qualifier)
    if err:
        return err
    key = _url_config_key(func_name, qualifier)
    if key in _function_urls:
        return error_response_json(
            "ResourceConflictException", f"Function URL config already exists for {func_name}", 409
        )
    cfg = {
        "FunctionUrl": f"https://{_new_function_url_id()}.lambda-url.{get_region()}.on.aws/",
        "FunctionArn": _func_arn(func_name),
        "AuthType": data.get("AuthType", "NONE"),
        "InvokeMode": data.get("InvokeMode", "BUFFERED"),
        "CreationTime": _now_iso(),
        "LastModifiedTime": _now_iso(),
    }
    if data.get("Cors"):
        cfg["Cors"] = data["Cors"]
    _function_urls[key] = cfg
    return json_response({k: v for k, v in cfg.items() if k != "LastModifiedTime"}, status=201)


def _get_function_url_config(func_name: str, qualifier: str | None):
    err = _validate_function_url_qualifier(func_name, qualifier)
    if err:
        return err
    key = _url_config_key(func_name, qualifier)
    cfg = _function_urls.get(key)
    if not cfg:
        return error_response_json("ResourceNotFoundException", f"Function URL config not found for {func_name}", 404)
    return json_response(cfg)


def _update_function_url_config(func_name: str, data: dict, qualifier: str | None):
    err = _validate_function_url_qualifier(func_name, qualifier)
    if err:
        return err
    key = _url_config_key(func_name, qualifier)
    cfg = _function_urls.get(key)
    if not cfg:
        return error_response_json("ResourceNotFoundException", f"Function URL config not found for {func_name}", 404)
    if "AuthType" in data:
        cfg["AuthType"] = data["AuthType"]
    if "Cors" in data:
        cfg["Cors"] = data["Cors"]
    if "InvokeMode" in data:
        cfg["InvokeMode"] = data["InvokeMode"]
    cfg["LastModifiedTime"] = _now_iso()
    return json_response(cfg)


def _delete_function_url_config(func_name: str, qualifier: str | None):
    key = _url_config_key(func_name, qualifier)
    if key in _function_urls:
        del _function_urls[key]
        return 204, {}, b""
    err = _validate_function_url_qualifier(func_name, qualifier)
    if err:
        return err
    return error_response_json("ResourceNotFoundException", f"Function URL config not found for {func_name}", 404)


def _list_function_url_configs(func_name: str, query_params: dict):
    configs = [v for k, v in _function_urls.items() if k == func_name or k.startswith(f"{func_name}:")]
    configs, next_marker = _offset_marker_page(configs, query_params, cap=50)
    result = {"FunctionUrlConfigs": configs}
    if next_marker:
        result["NextMarker"] = next_marker
    return json_response(result)


# ---------------------------------------------------------------------------
# Function URL data plane
# ---------------------------------------------------------------------------

# `awslambda.HttpResponseStream.from()` frames a RESPONSE_STREAM reply as the
# JSON prelude (status + headers), eight NUL bytes, then the body. Real Function
# URLs consume that framing at the edge; so do we.
_STREAM_PRELUDE_SEPARATOR = b"\x00" * 8

# Content types a Function URL delivers to the handler as a UTF-8 string rather
# than base64. Function URLs use payload format 2.0, same rule as HTTP API v2.
_FUNCTION_URL_TEXT_TYPES = ("application/json", "application/xml", "application/javascript")


def _new_function_url_id() -> str:
    # AWS's URL ids are 32 lowercase letters and digits.
    return "".join(secrets.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(32))


def _function_url_trace_root() -> str:
    return "Root=1-%08x-%s" % (int(time.time()), secrets.token_hex(12))


def _function_url_id(function_url: str) -> str:
    """Return the URL id (first host label) of a stored ``FunctionUrl``."""
    return function_url.split("://", 1)[-1].split(".", 1)[0]


def resolve_function_url(url_id: str) -> tuple[str, str, str, str | None, dict] | None:
    """Resolve a Function URL id to ``(account, region, func_name, qualifier, config)``.

    The scan spans every account/region scope: a data-plane request carries no
    credentials to scope the lookup by, and the URL id is globally unique.
    """
    for (account_id, region, key), cfg in _function_urls.all_items():
        if _function_url_id(cfg.get("FunctionUrl", "")) == url_id:
            name, _, qualifier = key.partition(":")
            return account_id, region, name, (qualifier or None), cfg
    return None


def _function_url_cors_headers(cfg: dict, request_headers: dict) -> dict:
    """Build CORS response headers from a Function URL's ``Cors`` config.

    Returns an empty dict when the URL has no CORS config — real Function URLs
    send no CORS headers at all in that case, so a browser blocks the response
    exactly as it would against AWS.
    """
    cors = cfg.get("Cors") or {}
    if not cors:
        return {}
    origin = request_headers.get("origin", "")
    allowed = cors.get("AllowOrigins") or []
    if "*" in allowed:
        allow_origin = "*"
    elif origin and origin in allowed:
        allow_origin = origin
    else:
        return {}
    cors_headers = {"Access-Control-Allow-Origin": allow_origin}
    if allow_origin != "*":
        cors_headers["Vary"] = "Origin"
    if cors.get("AllowMethods"):
        cors_headers["Access-Control-Allow-Methods"] = ",".join(cors["AllowMethods"])
    if cors.get("AllowHeaders"):
        cors_headers["Access-Control-Allow-Headers"] = ",".join(cors["AllowHeaders"])
    if cors.get("ExposeHeaders"):
        cors_headers["Access-Control-Expose-Headers"] = ",".join(cors["ExposeHeaders"])
    if cors.get("AllowCredentials"):
        cors_headers["Access-Control-Allow-Credentials"] = "true"
    if cors.get("MaxAge") is not None:
        cors_headers["Access-Control-Max-Age"] = str(cors["MaxAge"])
    return cors_headers


def _function_url_is_signed(headers: dict, query_params: dict) -> bool:
    """Whether a request carries SigV4 material, header-signed or presigned."""
    auth = headers.get("authorization", "")
    if auth.startswith("AWS4-HMAC-SHA256"):
        return True
    return "X-Amz-Signature" in query_params or "x-amz-signature" in query_params


def _split_stream_prelude(payload: bytes) -> tuple[dict | None, bytes]:
    """Split a RESPONSE_STREAM payload into its prelude and body.

    A handler that writes to the response stream without calling
    ``HttpResponseStream.from()`` sends no prelude; the whole payload is then
    the body and the caller falls back to ``200``.
    """
    index = payload.find(_STREAM_PRELUDE_SEPARATOR)
    if index <= 0:
        return None, payload
    try:
        prelude = json.loads(payload[:index])
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, payload
    if not isinstance(prelude, dict):
        return None, payload
    return prelude, payload[index + len(_STREAM_PRELUDE_SEPARATOR) :]


def _build_function_url_event(
    url_id: str,
    account_id: str,
    region: str,
    method: str,
    path: str,
    headers: dict,
    body: bytes,
    query_params: dict,
    source_ip: str = "127.0.0.1",
    anonymous: bool = False,
    trace_root: str = "",
) -> dict:
    """Build the payload-format-2.0 event a Function URL delivers.

    Differs from the HTTP API v2 event in that ``routeKey`` and ``stage`` are
    always ``$default`` and there are no ``pathParameters``.
    """
    raw_qs = "&".join(
        f"{quote(k, safe='')}={quote(val, safe='')}" for k, vals in query_params.items() for val in vals
    )
    if body:
        content_type = (headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        if content_type.startswith("text/") or content_type in _FUNCTION_URL_TEXT_TYPES:
            req_body, is_base64 = body.decode("utf-8", errors="replace"), False
        else:
            req_body, is_base64 = base64.b64encode(body).decode("ascii"), True
    else:
        req_body, is_base64 = None, False

    domain_name = f"{url_id}.lambda-url.{region}.on.aws"
    # The fields the Function URL front end sets: X-Forwarded-For keeps only the
    # first address it was sent, or names the caller.
    event_headers = {k.lower(): v for k, v in headers.items()}
    first_hop = (event_headers.get("x-forwarded-for") or "").split(",", 1)[0].strip()
    event_headers.update({
        "host": domain_name,
        "x-amzn-tls-cipher-suite": "TLS_AES_128_GCM_SHA256",
        "x-amzn-tls-version": "TLSv1.3",
        "x-amzn-trace-id": trace_root or _function_url_trace_root(),
        "x-forwarded-for": first_hop or source_ip,
        "x-forwarded-port": "443",
        "x-forwarded-proto": "https",
    })
    event = {
        "version": "2.0",
        "routeKey": "$default",
        "rawPath": path,
        "rawQueryString": raw_qs,
        "headers": event_headers,
        "requestContext": {
            # A URL with AuthType NONE reports the caller's account as "anonymous".
            "accountId": "anonymous" if anonymous else account_id,
            "apiId": url_id,
            "domainName": domain_name,
            "domainPrefix": url_id,
            "http": {
                "method": method,
                "path": path,
                "protocol": "HTTP/1.1",
                "sourceIp": source_ip,
                "userAgent": headers.get("user-agent", ""),
            },
            "requestId": new_uuid(),
            "routeKey": "$default",
            "stage": "$default",
            "time": time.strftime("%d/%b/%Y:%H:%M:%S +0000"),
            "timeEpoch": int(time.time() * 1000),
        },
        "isBase64Encoded": is_base64,
    }
    # Real AWS omits these keys entirely rather than sending null; strict event
    # validators reject a present-but-null value (same reason as apigateway.py).
    if req_body is not None:
        event["body"] = req_body
    if query_params:
        event["queryStringParameters"] = {k: ",".join(v) for k, v in query_params.items()}
    return event


async def handle_function_url_request(
    url_id: str, method: str, path: str, headers: dict, body: bytes, query_params: dict,
    resolved: tuple | None = None, source_ip: str | None = None,
) -> tuple:
    """Serve a Lambda Function URL data-plane request.

    ``resolved`` is the tuple the IAM check in ``app.py`` already looked up
    for ``url_id``, which spares a second scan over the Function URL config.
    ``None`` falls back to resolving here.
    """
    if resolved is None:
        resolved = resolve_function_url(url_id)
    if resolved is None:
        return error_response_json("ResourceNotFoundException", "Not Found", 404)
    account_id, region, func_name, qualifier, cfg = resolved

    cors_headers = _function_url_cors_headers(cfg, headers)
    if method == "OPTIONS" and cfg.get("Cors"):
        return 200, cors_headers, b""

    request_id = new_uuid()
    if cfg.get("AuthType") == "AWS_IAM" and not _function_url_is_signed(headers, query_params):
        return 403, {"Content-Type": "application/json", "x-amzn-RequestId": request_id,
                     "x-amzn-ErrorType": "AccessDeniedException", **cors_headers}, b'{"Message":"Forbidden"}'

    function_ref = f"{func_name}:{qualifier}" if qualifier else func_name
    func_data, func_config, _ = _get_func_record_for_ref_in_scope(function_ref, account_id=account_id, region=region)
    if func_data is None or func_config is None:
        return error_response_json("ResourceNotFoundException", f"Function not found: {func_name}", 404)

    trace_root = _function_url_trace_root()
    event = _build_function_url_event(url_id, account_id, region, method, path, headers, body, query_params,
                                      source_ip=source_ip or get_request_client_ip(),
                                      anonymous=cfg.get("AuthType") == "NONE", trace_root=trace_root)
    event["requestContext"]["requestId"] = request_id
    exec_record = _execution_record_for_config(func_data, func_config)
    result = await run_reentrant(_execute_function_with_config_scope, exec_record, event, request_id,
                                 thread_name="ministack-lambda-url")

    lineage = "%08x" % zlib.crc32(func_config.get("FunctionArn", func_name).encode())
    invoke_headers = {"x-amzn-RequestId": request_id,
                      "X-Amzn-Trace-Id": f"{trace_root};Parent={secrets.token_hex(8)};Sampled=0;Lineage=1:{lineage}:0"}
    if cfg.get("InvokeMode") == "RESPONSE_STREAM" and not result.get("error") and not result.get("throttle"):
        status, resp_headers, data = _function_url_stream_response(result, cors_headers)
    else:
        proxy_response, _ = lambda_execute_result_to_api_proxy_response(result)
        status, resp_headers, data = _function_url_proxy_response(proxy_response, cors_headers)
    _apply_headers_case_insensitively(resp_headers, invoke_headers)
    return status, resp_headers, data


def _apply_headers_case_insensitively(base: dict, overrides: dict) -> None:
    """Merge ``overrides`` into ``base``, replacing any case-insensitive match.

    HTTP field names are case-insensitive (RFC 9110 §5.1), so a lowercase
    ``content-type`` returned by a handler must replace a seeded
    ``Content-Type`` rather than ship alongside it — the same handling #750
    applied to the API Gateway v1 multiValueHeaders merge.
    """
    for key, value in overrides.items():
        lower_key = key.lower()
        for existing in [header for header in base if header.lower() == lower_key]:
            del base[existing]
        base[key] = str(value)


def _function_url_stream_response(result: dict, cors_headers: dict) -> tuple:
    """Shape a RESPONSE_STREAM result by consuming its prelude framing."""
    payload = result.get("body")
    if payload is None:
        payload = b""
    elif isinstance(payload, str):
        payload = payload.encode("utf-8")
    elif not isinstance(payload, bytes):
        payload = json.dumps(payload, ensure_ascii=False).encode("utf-8")

    prelude, stream_body = _split_stream_prelude(payload)
    status = int(prelude.get("statusCode", 200)) if prelude else 200
    # Real Function URLs default a streamed response to application/octet-stream
    # unless the prelude names a content type.
    resp_headers = {"Content-Type": "application/octet-stream"}
    if prelude:
        _apply_headers_case_insensitively(resp_headers, prelude.get("headers") or {})
    _apply_headers_case_insensitively(resp_headers, cors_headers)
    return status, resp_headers, stream_body


def _function_url_proxy_response(proxy_response: dict | None, cors_headers: dict) -> tuple:
    """Shape a BUFFERED result from its AWS_PROXY-style return value."""
    if proxy_response is None:
        return 502, {"Content-Type": "application/json", **cors_headers}, b'{"message":"Internal Server Error"}'

    status = int(proxy_response.get("statusCode", 200))
    resp_headers = {"Content-Type": "application/json"}
    _apply_headers_case_insensitively(resp_headers, proxy_response.get("headers") or {})
    _apply_headers_case_insensitively(resp_headers, cors_headers)
    # Payload format 2.0 delivers cookies via a top-level `cookies` array, which
    # AWS emits as one Set-Cookie header per entry; _send_response expands a list.
    cookies = proxy_response.get("cookies")
    if cookies:
        for existing in [header for header in resp_headers if header.lower() == "set-cookie"]:
            del resp_headers[existing]
        resp_headers["Set-Cookie"] = list(cookies)

    payload = proxy_response.get("body", "")
    if proxy_response.get("isBase64Encoded"):
        try:
            body_bytes = base64.b64decode(payload)
        except (ValueError, TypeError):
            body_bytes = b""
    else:
        body_bytes = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload or b"")
    return status, resp_headers, body_bytes


def reset():
    import shutil

    from ministack.core import lambda_runtime

    _functions.clear()
    _layers.clear()
    _esms.clear()
    _function_urls.clear()
    _kinesis_positions.clear()
    _kinesis_retry_segments.clear()
    with _dynamodb_stream_positions_lock:
        _dynamodb_stream_positions.clear()
        _dynamodb_stream_retries.clear()
    _esm_backoff_until.clear()
    _sqs_esm_pending.clear()
    _pool_clear_all()
    # A binfmt/qemu handler installed since takes effect from here.
    _unrunnable_docker_platforms.clear()
    lambda_runtime.reset()
    _lambda_web().reset()
    with _provided_code_lock:
        _provided_code_dirs.clear()
    shutil.rmtree(_PROVIDED_CODE_CACHE, ignore_errors=True)
    with _docker_extract_lock:
        _docker_extract_dirs.clear()
    shutil.rmtree(_DOCKER_EXTRACT_CACHE, ignore_errors=True)
