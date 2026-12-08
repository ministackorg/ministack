# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""ECS Task Metadata V4 emulator.

Real ECS injects ECS_CONTAINER_METADATA_URI_V4=http://169.254.170.2/v4/<token>
per container; ministack instead serves the same routes off the gateway port,
keyed by tokens registered from services/ecs.py. State is volatile by design
(stripped on persistence; reset() called by /_ministack/reset).
"""

import logging
import re
import threading

from ministack.core.responses import json_response

logger = logging.getLogger("ecs_metadata")

# task_arn -> task_payload (Containers list shared by all sibling tokens)
_TASKS: dict[str, dict] = {}
# token -> task_arn
_TOKEN_TO_TASK: dict[str, str] = {}
# token -> container_payload (an entry inside _TASKS[arn]["Containers"])
_TOKEN_TO_CONTAINER: dict[str, dict] = {}
# task_arn -> Networks list every container of an awsvpc task reports
_TASK_NETWORKS: dict[str, list] = {}
_LOCK = threading.Lock()

_PATH_RE = re.compile(r"^/v4/(?P<token>[A-Za-z0-9_-]{8,})(?P<rest>/.*)?$")


def register_container(
    token: str, task_arn: str, task_payload: dict, container_payload: dict
) -> None:
    """Register a container under a task. The first call for a task_arn seeds
    the task payload; subsequent calls just append to its Containers list, so
    /task returns every sibling container regardless of which token was used.
    """
    with _LOCK:
        task = _TASKS.get(task_arn)
        if task is None:
            task = dict(task_payload)
            task.setdefault("Containers", [])
            _TASKS[task_arn] = task
        if task_arn in _TASK_NETWORKS:
            container_payload["Networks"] = _TASK_NETWORKS[task_arn]
        task["Containers"].append(container_payload)
        _TOKEN_TO_TASK[token] = task_arn
        _TOKEN_TO_CONTAINER[token] = container_payload
    logger.debug(
        "registered metadata token for task=%s container=%s",
        task_arn,
        container_payload.get("Name"),
    )


def unregister_token(token: str) -> None:
    with _LOCK:
        arn = _TOKEN_TO_TASK.pop(token, None)
        container = _TOKEN_TO_CONTAINER.pop(token, None)
        if not arn:
            return
        task = _TASKS.get(arn)
        if task and container is not None:
            try:
                task["Containers"].remove(container)
            except ValueError:
                pass
        if task is not None and not task.get("Containers"):
            _TASKS.pop(arn, None)
            _TASK_NETWORKS.pop(arn, None)
    logger.debug("unregistered metadata token for task=%s", arn)


def set_task_networks(task_arn: str, networks: list) -> None:
    with _LOCK:
        _TASK_NETWORKS[task_arn] = networks
        for container in (_TASKS.get(task_arn) or {}).get("Containers", []):
            container["Networks"] = networks


def set_docker_id(token: str, docker_id: str) -> None:
    with _LOCK:
        if container := _TOKEN_TO_CONTAINER.get(token):
            container["DockerId"] = docker_id


def set_task_status(task_arn: str, known_status=None, desired_status=None) -> None:
    """Task-level status for the V4 endpoint, pushed at each transition.

    KnownStatus is task-level only; a container's own is pushed separately,
    because AWS reports the two independently (a Fargate task serves
    "KnownStatus": "NONE" for itself and "RUNNING" for the container in one
    payload). DesiredStatus is the task's on every payload.
    """
    with _LOCK:
        task = _TASKS.get(task_arn)
        if task is None:
            return
        if known_status is not None:
            task["KnownStatus"] = known_status
        if desired_status is not None:
            task["DesiredStatus"] = desired_status
            for container in task.get("Containers", []):
                container["DesiredStatus"] = desired_status


def set_container_status(token: str, known_status: str) -> None:
    """Push one container's own KnownStatus onto its payload."""
    with _LOCK:
        if container := _TOKEN_TO_CONTAINER.get(token):
            container["KnownStatus"] = known_status


def set_all_container_status(task_arn: str, known_status: str) -> None:
    """One KnownStatus onto every container. Only the stop path moves them together."""
    with _LOCK:
        task = _TASKS.get(task_arn)
        if task is None:
            return
        for container in task.get("Containers", []):
            container["KnownStatus"] = known_status


def reset() -> None:
    with _LOCK:
        _TASKS.clear()
        _TOKEN_TO_TASK.clear()
        _TOKEN_TO_CONTAINER.clear()
        _TASK_NETWORKS.clear()


async def handle_request(method, path, headers, body, query_params):
    m = _PATH_RE.match(path)
    if not m:
        return json_response({"message": "not found"}, status=404)
    token = m.group("token")
    with _LOCK:
        arn = _TOKEN_TO_TASK.get(token)
        if not arn:
            return json_response({"message": "unknown token"}, status=404)
        container = _TOKEN_TO_CONTAINER[token]
        task = _TASKS[arn]

    rest = (m.group("rest") or "").rstrip("/")
    if rest == "":
        return json_response(container)
    if rest == "/task":
        return json_response(task)
    if rest in ("/stats", "/task/stats"):
        return json_response({})
    return json_response({"message": "not found"}, status=404)


def get_state() -> dict:
    return {}


def load_persisted_state(data: dict) -> None:
    pass
