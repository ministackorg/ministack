# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
CloudFormation stacks — async stack lifecycle (deploy, delete, update, diff).
"""

import asyncio
import contextvars
import copy
import json
import logging
from contextlib import contextmanager

from ministack.core.concurrency import run_reentrant
from ministack.core.responses import get_region, new_uuid, now_iso, set_request_region

from .custom_resource import _normalise_resource_properties
from .engine import (
    _NO_VALUE,
    _evaluate_conditions,
    _extract_deps,
    _intrinsic_references,
    _resolve_dynamic_references,
    _resolve_refs,
    _topological_sort,
)
from .provisioners import (
    _DEFERRED_PREDECESSOR_DELETES,
    _NAME_SEED,
    _PROPERTY_ENUMS,
    _RETAIN_REPLACED,
    _RETAINING_POLICIES,
    _custom_named_replacement_error,
    _delete_resource,
    _import_resource,
    _lambda_alias_codedeploy,
    _property_enum_errors,
    _property_recreation,
    _provision_resource,
    _replacing_change,
    _snapshot_resource,
    _tag_map,
    _update_resource,
    _with_stack_tags,
)

logger = logging.getLogger("cloudformation")


def _region_from_stack_id(stack_id: str | None) -> str | None:
    if not stack_id:
        return None
    parts = stack_id.split(":")
    if len(parts) > 3 and parts[3]:
        return parts[3]
    return None


def _stack_region(stack: dict | None, stack_id: str | None = None) -> str:
    if stack:
        return stack.get("_region") or _region_from_stack_id(stack.get("StackId")) or get_region()
    return _region_from_stack_id(stack_id) or get_region()


@contextmanager
def _stack_region_context(stack: dict | None, stack_id: str | None = None):
    previous_region = get_region()
    set_request_region(_stack_region(stack, stack_id))
    try:
        yield
    finally:
        set_request_region(previous_region)


def _create_stack_task_in_region(coro, stack: dict | None, stack_id: str | None = None):
    """Schedule a stack lifecycle coroutine in the stack's owning region."""
    with _stack_region_context(stack, stack_id):
        asyncio.get_event_loop().create_task(coro)


def _runs_on_worker_thread(resource_type: str) -> bool:
    """The types whose provisioning blocks, so they run on a worker thread:
    custom resources wait for the ResponseURL PUT, a WaitCondition for the
    signals on its handle, and a nested stack or a StackSet's instance
    deploys inline and may contain either. ElastiCache clusters and replication groups start and stop their
    containers through the Docker daemon, the calls elasticache.py itself
    keeps off the event loop, and an OpenSearch domain waits for its engine. An IoT certificate
    is registered through the async IoT handler, which a worker thread can
    wait for."""
    return (resource_type.startswith("Custom::")
            or resource_type in ("AWS::CloudFormation::CustomResource",
                                 "AWS::CloudFormation::WaitCondition",
                                 "AWS::CloudFormation::Stack",
                                 "AWS::CloudFormation::StackSet",
                                 "AWS::ElastiCache::CacheCluster",
                                 "AWS::ElastiCache::ReplicationGroup",
                                 "AWS::IoT::Certificate",
                                 "AWS::OpenSearchService::Domain"))


def _update_keeping_seed(*args):
    """_update_resource's result and the name seed it left."""
    return _update_resource(*args), _NAME_SEED.get()


def _provision_keeping_seed(*args):
    """_provision_resource's result and the name seed a create drew (an
    AWS::S3::Bucket auto-name), starting from none."""
    token = _NAME_SEED.set("")
    try:
        return _provision_resource(*args), _NAME_SEED.get()
    finally:
        _NAME_SEED.reset(token)


# ===========================================================================
# Stack Events helper
# ===========================================================================


def _default_resource_policy(res_def, attribute) -> str:
    """``Delete``, except where AWS documents ``Snapshot`` as the default."""
    if attribute != "DeletionPolicy":
        return "Delete"
    rtype = (res_def or {}).get("Type")
    props = (res_def or {}).get("Properties") or {}
    if rtype == "AWS::RDS::DBCluster":
        return "Snapshot"
    if rtype == "AWS::RDS::DBInstance" and not props.get("DBClusterIdentifier"):
        return "Snapshot"
    return "Delete"


def _resource_policy(res_def, attribute, resources, params, conditions, mappings,
                     stack_name, stack_id):
    """A resource's ``DeletionPolicy`` / ``UpdateReplacePolicy`` as a string,
    ``Delete`` when the template sets none, with one documented exception: AWS
    defaults ``DeletionPolicy`` to ``Snapshot`` for ``AWS::RDS::DBCluster`` and
    for ``AWS::RDS::DBInstance`` without ``DBClusterIdentifier``
    (aws-attribute-deletionpolicy.html; captured eu-north-1 2026-09-19, the
    stack delete left a manual snapshot behind).

    An intrinsic (``Fn::If``) is resolved like a property; one that does not
    resolve counts as ``Delete`` and is logged, since that is the destructive
    reading."""
    value = (res_def or {}).get(attribute)
    if value is None:
        return _default_resource_policy(res_def, attribute)
    if isinstance(value, dict):
        try:
            value = _resolve_refs(copy.deepcopy(value), resources, params, conditions,
                                  mappings, stack_name, stack_id)
        except Exception as exc:
            logger.warning("%s of %s in %s did not resolve (%s); treating it as Delete",
                           attribute, stack_name, value, exc)
            return "Delete"
    return str(value)


# The ClientRequestToken of the stack operation that is running. The request
# handler sets it around the operation's handler; the background task of the
# operation copies the context when it is scheduled, so every event the
# operation records carries the token ("All events triggered by a given stack
# operation are assigned the same client request token", API reference).
CLIENT_REQUEST_TOKEN = contextvars.ContextVar("cfn_client_request_token", default="")


def _add_event(stack_id, stack_name, logical_id, resource_type, status,
               reason="", physical_id="", detailed_status="", properties=None):
    """Record a stack event; ``properties`` are the resolved template properties
    the operation uses for the resource, reported as the event's ResourceProperties
    in CloudFormation's wire form (every primitive a string)."""
    from ministack.services.cloudformation import _stack_events
    event = {
        "StackId": stack_id,
        "StackName": stack_name,
        "EventId": new_uuid(),
        "LogicalResourceId": logical_id,
        "PhysicalResourceId": physical_id,
        "ResourceType": resource_type,
        "ResourceStatus": status,
        "ResourceStatusReason": reason,
        "Timestamp": now_iso(),
    }
    token = CLIENT_REQUEST_TOKEN.get()
    if token:
        event["ClientRequestToken"] = token
    if detailed_status:
        event["DetailedStatus"] = detailed_status
    if properties is not None:
        event["ResourceProperties"] = json.dumps(
            _mask_no_echo(_normalise_resource_properties(properties), _no_echo_values(stack_name, stack_id)),
            separators=(",", ":"), default=str)
    if stack_id not in _stack_events:
        _stack_events[stack_id] = []
    _stack_events[stack_id].append(event)


def _no_echo_values(stack_name, stack_id) -> list:
    """The values of the stack's NoEcho parameters."""
    from ministack.services.cloudformation import _stacks
    stack = _stacks.get(stack_name)
    if not stack or stack.get("StackId") != stack_id:
        return []
    return [str(p["ParameterValue"]) for p in stack.get("Parameters", [])
            if p.get("NoEcho") and p.get("ParameterValue")]


def _mask_no_echo(node, secrets):
    """AWS shows a NoEcho parameter's value as **** in an event's ResourceProperties (capture 2026-11-18);
    a value written in the template is shown as is."""
    if not secrets:
        return node
    if isinstance(node, dict):
        return {k: _mask_no_echo(v, secrets) for k, v in node.items()}
    if isinstance(node, list):
        return [_mask_no_echo(v, secrets) for v in node]
    if isinstance(node, str):
        for secret in secrets:
            node = node.replace(secret, "****")
    return node


# The reasons AWS gives the events of an imported resource.
_IMPORT_STARTED = "Resource import started."
_IMPORT_COMPLETED = "Resource import completed."
_IMPORT_TAGS = "Apply stack-level tags to imported resource if applicable."
_IMPORT_UNTAG = "Remove stack-level tags from imported resource if applicable."


def _adopt_resource(stack_id, stack_name, logical_id, resource_type, identifier):
    """Import an existing resource during a create or update, with AWS's events."""
    from .changesets import _import_not_found
    _add_event(stack_id, stack_name, logical_id, resource_type, "IMPORT_IN_PROGRESS",
               _IMPORT_STARTED)
    missing = _import_not_found([{"ResourceType": resource_type, "ResourceIdentifier": identifier}])
    if missing is not None:
        raise ValueError(missing)
    physical_id, attrs = _import_resource(resource_type, identifier)
    for status, reason in (("IMPORT_IN_PROGRESS", ""), ("IMPORT_COMPLETE", _IMPORT_COMPLETED),
                           ("UPDATE_IN_PROGRESS", _IMPORT_TAGS), ("UPDATE_COMPLETE", "")):
        _add_event(stack_id, stack_name, logical_id, resource_type, status, reason, physical_id)
    return physical_id, attrs


# ===========================================================================
# Stack Deploy / Delete / Update Logic
# ===========================================================================

def _resolve_stack_outputs(outputs_defs, conditions, resources, param_values,
                           mappings, stack_name, stack_id):
    """Resolve the Outputs section against the provisioned resources.

    Returns ``(outputs, exports)``. Nothing is written to the export table here,
    so an output that fails to resolve leaves no half-registered exports behind.
    """
    resolved_outputs = []
    exports = {}
    for out_name, out_def in outputs_defs.items():
        cond = out_def.get("Condition")
        if cond and not conditions.get(cond, True):
            continue
        out_value = _resolve_refs(
            copy.deepcopy(out_def.get("Value", "")),
            resources, param_values, conditions,
            mappings, stack_name, stack_id
        )
        if isinstance(out_value, (bool, list, dict)):
            raise ValueError("Template format error: The Value field of every "
                             "Outputs member must evaluate to a String.")
        output = {
            "OutputKey": out_name,
            "OutputValue": str(out_value),
            "Description": out_def.get("Description", ""),
        }
        export_def = out_def.get("Export", {})
        if export_def:
            export_name = _resolve_refs(
                copy.deepcopy(export_def.get("Name", "")),
                resources, param_values, conditions,
                mappings, stack_name, stack_id
            )
            output["ExportName"] = str(export_name)
            exports[str(export_name)] = {
                "StackId": stack_id,
                "Name": str(export_name),
                "Value": str(out_value),
            }
        resolved_outputs.append(output)
    return resolved_outputs, exports


def _rollback_failure_reason(failed_records: dict) -> str:
    """The reason of a rollback that could not finish: failed reverts, then failed deletes."""
    reverts = sorted(k for k, v in failed_records.items() if "RevertTo" in v)
    deletes = sorted(k for k, v in failed_records.items() if "RevertTo" not in v)
    parts = []
    if reverts:
        parts.append(f"The following resource(s) failed to update: [{', '.join(reverts)}].")
    if deletes:
        parts.append(f"The following resource(s) failed to delete: [{', '.join(deletes)}].")
    return " ".join(parts)


def _sends_back_failed_update(resource_type: str) -> bool:
    """Whether the resource whose own update failed is sent back too: a provider
    or a child stack (a StackSet's instance is one) may have changed state before
    failing; a type's handler did not."""
    return (resource_type.startswith("Custom::")
            or resource_type in ("AWS::CloudFormation::CustomResource",
                                 "AWS::CloudFormation::Stack",
                                 "AWS::CloudFormation::StackSet"))


def _mark_rolled_back(record):
    """The restored record of a resource the rollback updated reports UPDATE_COMPLETE."""
    if record is not None:
        record["ResourceStatus"] = "UPDATE_COMPLETE"
        record["Timestamp"] = now_iso()


async def _revert_update(stack_id, stack_name, logical_id, rtype, physical_id,
                         applied_props, previous_props, attrs, record=None):
    """Send an in-place update back to the previous properties through the
    type's update handler; ``record`` takes the attributes it answers."""
    _add_event(stack_id, stack_name, logical_id, rtype, "UPDATE_IN_PROGRESS",
               physical_id=physical_id, properties=previous_props)
    seed_token = _NAME_SEED.set((record or {}).get("_name_seed", ""))
    try:
        if _runs_on_worker_thread(rtype):
            new_pid, new_attrs = await run_reentrant(
                _update_resource, rtype, physical_id, applied_props,
                previous_props, stack_name, logical_id, attrs)
        else:
            new_pid, new_attrs = _update_resource(
                rtype, physical_id, applied_props, previous_props,
                stack_name, logical_id, attrs)
    except Exception as exc:
        logger.error("Rollback update of %s failed: %s", logical_id, exc)
        _add_event(stack_id, stack_name, logical_id, rtype, "UPDATE_FAILED",
                   str(exc), physical_id, properties=previous_props)
        raise
    finally:
        _NAME_SEED.reset(seed_token)
    if record is not None:
        if new_pid != physical_id:
            logger.warning("Rollback update of %s moved it from %s to %s",
                           logical_id, physical_id, new_pid)
            record["PhysicalResourceId"] = new_pid
        if new_attrs:
            record["Attributes"] = {**record.get("Attributes", {}), **new_attrs}
    _mark_rolled_back(record)
    _add_event(stack_id, stack_name, logical_id, rtype, "UPDATE_COMPLETE",
               physical_id=new_pid, properties=previous_props)


async def _continue_update_rollback_async(stack_name: str, stack_id: str,
                                          resources_to_skip):
    """ContinueUpdateRollback: retry the failed reverts and deletes; a skipped
    resource is set to UPDATE_COMPLETE and left as it is."""
    from ministack.services.cloudformation import _stacks
    stack = _stacks.get(stack_name)
    if not stack:
        return
    pending = dict(stack.get("_rollback_failed", {}))
    stack["StackStatus"] = "UPDATE_ROLLBACK_IN_PROGRESS"
    _add_event(stack_id, stack_name, stack_name, "AWS::CloudFormation::Stack",
               "UPDATE_ROLLBACK_IN_PROGRESS", "User Initiated", stack_id)
    still_failed = {}
    for logical_id, res in pending.items():
        rtype = res.get("ResourceType", "")
        pid = res.get("PhysicalResourceId", "")
        if logical_id in resources_to_skip:
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "UPDATE_COMPLETE", "Resource rollback skipped by user", pid)
            continue
        if "RevertTo" in res:
            try:
                await _revert_update(
                    stack_id, stack_name, logical_id, rtype, pid,
                    res["RevertFrom"], res["RevertTo"], res.get("Attributes"),
                    stack.get("_resources", {}).get(logical_id))
            except Exception:
                still_failed[logical_id] = res
            continue
        try:
            if _runs_on_worker_thread(rtype):
                await run_reentrant(_delete_resource, rtype, pid,
                                    res.get("Properties", {}), stack_name, logical_id)
            else:
                _delete_resource(rtype, pid, res.get("Properties", {}),
                                 stack_name, logical_id)
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_COMPLETE", physical_id=pid)
        except Exception as exc:
            logger.error("Continue rollback delete of %s failed: %s", logical_id, exc)
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_FAILED", str(exc), pid)
            still_failed[logical_id] = res
    await asyncio.sleep(0)
    if still_failed:
        stack["_rollback_failed"] = still_failed
        reason = _rollback_failure_reason(still_failed)
        stack["StackStatus"] = "UPDATE_ROLLBACK_FAILED"
        stack["StackStatusReason"] = reason
        _add_event(stack_id, stack_name, stack_name, "AWS::CloudFormation::Stack",
                   "UPDATE_ROLLBACK_FAILED", reason, stack_id)
        return
    stack.pop("_rollback_failed", None)
    stack["StackStatus"] = "UPDATE_ROLLBACK_COMPLETE"
    stack["StackStatusReason"] = ""
    _add_event(stack_id, stack_name, stack_name, "AWS::CloudFormation::Stack",
               "UPDATE_ROLLBACK_COMPLETE", physical_id=stack_id)


def _failed_operation(is_update, previous_stack, created, failed_update,
                      failed_logical_id, replaced_ids, cancelled, template,
                      param_values, retain_except_on_create, stack_tags,
                      previous_tags, imports=None) -> dict:
    """What the rollback of a failed operation needs, kept on the stack record
    of a ``*_FAILED`` stack (``DisableRollback``) until ``RollbackStack`` runs
    it. Lists only, so the record survives the JSON persistence round trip."""
    return {
        "is_update": bool(is_update),
        "previous_stack": previous_stack,
        "created": list(created),
        "failed_update": list(failed_update) if failed_update is not None else None,
        "failed_logical_id": failed_logical_id,
        "replaced_ids": list(replaced_ids),
        "cancelled": bool(cancelled),
        "template": template,
        "param_values": param_values,
        "retain_except_on_create": bool(retain_except_on_create),
        "stack_tags": list(stack_tags or []),
        "previous_tags": list(previous_tags or []),
        "imports": dict(imports or {}),
    }


async def _roll_back_operation(stack_name: str, stack_id: str, stack: dict,
                               operation: dict, reason_override: str = ""):
    """Roll a failed create or update back: in-place changes are sent back to
    their previous properties, what the operation created is deleted (subject
    to ``DeletionPolicy`` and ``RetainExceptOnCreate``), and an update restores
    the previous template, parameters, tags and outputs. Runs right after the
    failure, or later from ``RollbackStack`` for a ``*_FAILED`` stack."""
    is_update = operation.get("is_update", False)
    previous_stack = operation.get("previous_stack")
    created_in_this_run = operation.get("created", [])
    failed_update = operation.get("failed_update")
    failed_logical_id = operation.get("failed_logical_id")
    replaced_ids = set(operation.get("replaced_ids", []))
    cancelled = operation.get("cancelled", False)
    template = operation.get("template") or {}
    param_values = operation.get("param_values") or {}
    retain_except_on_create = operation.get("retain_except_on_create", False)
    stack_tags = operation.get("stack_tags") or []
    previous_tags = operation.get("previous_tags") or []
    imports = operation.get("imports") or {}
    mappings = template.get("Mappings", {})
    conditions = _evaluate_conditions(template, param_values)
    resources_defs = template.get("Resources", {})
    provisioned_resources = stack.setdefault("_resources", {})
    stack.pop("_failed_operation", None)

    # Rollback: delete resources created in this run in reverse order
    stack["StackStatus"] = "ROLLBACK_IN_PROGRESS" if not is_update else "UPDATE_ROLLBACK_IN_PROGRESS"
    if reason_override:
        rollback_reason = reason_override
    elif cancelled:
        rollback_reason = "User Initiated"
    elif is_update and failed_logical_id:
        verb = "update" if failed_update is not None else "create"
        rollback_reason = (f"The following resource(s) failed to {verb}: "
                           f"[{failed_logical_id}]. ")
    else:
        rollback_reason = "Rollback requested"
    _add_event(stack_id, stack_name, stack_name,
               "AWS::CloudFormation::Stack", stack["StackStatus"],
               rollback_reason, stack_id)

    rollback_failed_records = {}
    previous_resources = (
        previous_stack.get("_resources", {})
        if is_update and previous_stack else {}
    )

    async def revert(logical_id, rtype, pid, applied, previous, attrs):
        # A failed revert is kept for ContinueUpdateRollback.
        try:
            await _revert_update(stack_id, stack_name, logical_id, rtype,
                                 pid, applied, previous, attrs,
                                 previous_resources.get(logical_id))
        except Exception:
            rollback_failed_records[logical_id] = {
                "PhysicalResourceId": pid, "ResourceType": rtype,
                "RevertFrom": applied, "RevertTo": previous,
                "Attributes": attrs,
            }

    # In-place changes go back first; what the update created is deleted in cleanup.
    to_delete = []
    for logical_id in created_in_this_run:
        res = provisioned_resources.get(logical_id, {})
        pid = res.get("PhysicalResourceId", "")
        prev = previous_resources.get(logical_id)
        if (prev is None or prev.get("PhysicalResourceId") != pid
                or logical_id in replaced_ids):
            to_delete.append(logical_id)
            continue
        # Pre-existing and same identity: sent back with the tags each side was called with.
        rtype = res.get("ResourceType", "")
        applied = _with_stack_tags(rtype, res.get("Properties", {}), stack_tags,
                                   stack_name, stack_id, logical_id)
        previous = _with_stack_tags(rtype, prev.get("Properties", {}),
                                    previous_tags, stack_name, stack_id,
                                    logical_id)
        if applied != previous:
            await revert(logical_id, rtype, pid, applied, previous,
                         res.get("Attributes", {}))
    if failed_update is not None:
        logical_id, rtype, pid, applied, previous, attrs = failed_update
        if (applied is not None and applied != previous
                and _sends_back_failed_update(rtype)):
            await revert(logical_id, rtype, pid, applied, previous, attrs)
        else:
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "UPDATE_COMPLETE", physical_id=pid)
            _mark_rolled_back(previous_resources.get(logical_id))
    # "rolled back to its previous working state ... still deleting any new
    # resources" (view-stack-events): a cleanup delete failure does not fail it.
    cleanup_phase = bool(is_update and previous_stack
                         and not rollback_failed_records)

    def release():
        # An imported resource leaves the stack as it came; one that failed never got tags.
        if failed_logical_id in imports:
            for status in ("IMPORT_ROLLBACK_IN_PROGRESS", "IMPORT_ROLLBACK_COMPLETE"):
                _add_event(stack_id, stack_name, failed_logical_id,
                           resources_defs[failed_logical_id].get("Type", ""), status)
        for logical_id in reversed([lid for lid in to_delete if lid in imports]):
            res = provisioned_resources.pop(logical_id, {})
            for status, reason in (("UPDATE_IN_PROGRESS", _IMPORT_UNTAG), ("UPDATE_COMPLETE", ""),
                                   ("IMPORT_ROLLBACK_IN_PROGRESS", ""),
                                   ("IMPORT_ROLLBACK_COMPLETE", "")):
                _add_event(stack_id, stack_name, logical_id, res.get("ResourceType", ""),
                           status, reason, res.get("PhysicalResourceId", ""))

    # An update releases them before its cleanup, a create after its deletes.
    if is_update and previous_stack:
        release()
    if cleanup_phase:
        stack["StackStatus"] = "UPDATE_ROLLBACK_COMPLETE_CLEANUP_IN_PROGRESS"
        _add_event(stack_id, stack_name, stack_name,
                   "AWS::CloudFormation::Stack", stack["StackStatus"],
                   physical_id=stack_id)
    for logical_id in reversed([lid for lid in to_delete if lid not in imports]):
        res = provisioned_resources.get(logical_id, {})
        rtype = res.get("ResourceType", "")
        pid = res.get("PhysicalResourceId", "")
        res_props = res.get("Properties", {})
        policy = _resource_policy(
            resources_defs.get(logical_id), "DeletionPolicy",
            provisioned_resources, param_values, conditions, mappings,
            stack_name, stack_id)
        if policy == "Retain" and not retain_except_on_create:
            # ``Retain`` survives even the rollback of the operation
            # that created it; ``RetainExceptOnCreate`` and the API
            # parameter of that name are exactly the exception.
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_SKIPPED", physical_id=pid)
            provisioned_resources.pop(logical_id, None)
            continue
        _add_event(stack_id, stack_name, logical_id, rtype,
                   "DELETE_IN_PROGRESS", physical_id=pid, properties=res_props)
        try:
            if _runs_on_worker_thread(rtype):
                await run_reentrant(
                    _delete_resource, rtype, pid, res_props,
                    stack_name, logical_id
                )
            else:
                _delete_resource(rtype, pid, res_props, stack_name, logical_id)
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_COMPLETE", physical_id=pid, properties=res_props)
        except Exception as del_exc:
            logger.error("Rollback delete of %s failed: %s",
                         logical_id, del_exc)
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_FAILED", str(del_exc), pid, properties=res_props)
            if cleanup_phase:
                provisioned_resources.pop(logical_id, None)
                continue
            rollback_failed_records[logical_id] = {
                "PhysicalResourceId": pid, "ResourceType": rtype,
                "Properties": res_props,
            }
        provisioned_resources.pop(logical_id, None)
    if not (is_update and previous_stack):
        release()

    if is_update and previous_stack:
        # Restore previous resources
        stack["_resources"] = previous_stack.get("_resources", {})
        stack["_template"] = previous_stack.get("_template", {})
        stack["_resolved_params"] = previous_stack.get("_resolved_params", {})
        # What the API reports has to follow: GetTemplate serves
        # _template_body and DescribeStacks the Parameters and Tags,
        # and a rolled-back stack reports what it ran before the
        # update, not what failed.
        stack["_template_body"] = previous_stack.get(
            "_template_body", stack.get("_template_body", ""))
        stack["Parameters"] = previous_stack.get(
            "Parameters", stack.get("Parameters", []))
        stack["Tags"] = previous_stack.get("Tags", stack.get("Tags", []))
        stack["Outputs"] = previous_stack.get("Outputs", [])
        stack["StackStatus"] = "UPDATE_ROLLBACK_COMPLETE"
    else:
        stack["StackStatus"] = "ROLLBACK_COMPLETE"
    if rollback_failed_records:
        # A rollback that could not undo what it created or changed
        # must not report success — real CloudFormation lands the stack
        # in (UPDATE_)ROLLBACK_FAILED and keeps the failure visible.
        stack["StackStatus"] = (
            "UPDATE_ROLLBACK_FAILED" if is_update and previous_stack
            else "ROLLBACK_FAILED"
        )
        reason = _rollback_failure_reason(rollback_failed_records)
        stack["StackStatusReason"] = reason
        # What ContinueUpdateRollback retries (or skips).
        stack["_rollback_failed"] = rollback_failed_records
        _add_event(stack_id, stack_name, stack_name,
                   "AWS::CloudFormation::Stack", stack["StackStatus"],
                   reason, stack_id)
        return
    _add_event(stack_id, stack_name, stack_name,
               "AWS::CloudFormation::Stack", stack["StackStatus"],
               "" if is_update and previous_stack else "Rollback complete",
               stack_id)


# AWS's reasons for a create that fails its pre-deployment validation.
_VALIDATION_FAILED = (
    "Validation failed with {count} error(s). Call DescribeEvents to retrieve the "
    "full list of issues with resource and property details, resolve each error, "
    "then retry the operation.")
_VALIDATION_ROLLBACK = "Validation failure detected. See the operation's FAILED event for details."
# The update wording, observed on AWS 2026-10-16.
_UPDATE_VALIDATION_ROLLBACK = "Validation failure detected. See operation's FAILED event for details."


def _static_property(raw, resources_defs, param_values, conditions, mappings, stack_name, stack_id):
    """A property value resolved before deployment, or None when it references
    another resource and so only resolves at deploy time."""
    if any(name in resources_defs for name, _ in _intrinsic_references(raw)):
        return None
    return _resolve_refs(copy.deepcopy(raw), {}, param_values, conditions, mappings, stack_name, stack_id)


def _validation_errors(resources_defs, ordered, param_values, conditions, mappings, stack_name, stack_id,
                       previous_stack=None):
    """Pre-deployment validation errors as ``(logical_id, type, validation name,
    path, reason)``: properties outside their schema enum, ListenerRule
    Transforms, AWS::Events::Archive and AWS::Scheduler::Schedule properties that
    break the resource schema, and AWS::S3::Bucket, AWS::Events::Archive and
    AWS::Scheduler::Schedule names the stack can't take (NAME_CONFLICT_VALIDATION,
    observed on AWS). A bucket the stack already owns is not a conflict for its
    update, and an archive or schedule name is only checked for one new to the
    stack: AWS lets a replacement onto a taken name through to the handler, which
    refuses it."""
    from ministack.services.cloudformation.provisioners import (
        eb_archive_name_conflict,
        eb_archive_schema_errors,
        listener_rule_transforms_schema_errors,
        s3_bucket_name_conflict,
        scheduler_schedule_name_conflict,
        scheduler_schedule_schema_errors,
    )

    previous = (previous_stack or {}).get("_resources", {})
    owned_buckets = {r.get("PhysicalResourceId") for r in previous.values()
                     if r.get("ResourceType") == "AWS::S3::Bucket"}

    def static(raw):
        # A value that does not resolve yet, such as a missing export, is left to deploy time.
        try:
            return _static_property(raw, resources_defs, param_values, conditions, mappings, stack_name, stack_id)
        except ValueError:
            return None

    def property_path(logical_id, path):
        return f"/Resources/{logical_id}/Properties" + (f"/{path}" if path else "")

    errors = []
    # In logical id order, whatever the template's (measured); an archive's
    # name conflict comes before its property errors.
    for logical_id in sorted(ordered):
        res_def = resources_defs[logical_id]
        cond = res_def.get("Condition")
        if cond and not conditions.get(cond, True):
            continue
        rtype = res_def.get("Type", "")
        raw_props = res_def.get("Properties") if isinstance(res_def.get("Properties"), dict) else {}
        props = {}
        for prop in _PROPERTY_ENUMS.get(rtype, {}):
            if any(name in resources_defs for name, _ in _intrinsic_references(raw_props.get(prop))):
                continue
            props[prop] = static(raw_props.get(prop))
        # The enum check's validation name is not observed; PROPERTY_VALIDATION is inferred.
        errors += [(logical_id, rtype, "PROPERTY_VALIDATION", property_path(logical_id, prop), reason)
                   for prop, reason in _property_enum_errors(rtype, props)]
        if (rtype == "AWS::ElasticLoadBalancingV2::ListenerRule" and "Transforms" in raw_props
                and not any(name in resources_defs for name, _ in _intrinsic_references(raw_props["Transforms"]))):
            transforms = static(raw_props["Transforms"])
            errors += [(logical_id, rtype, "PROPERTY_VALIDATION", property_path(logical_id, path), reason)
                       for path, reason in listener_rule_transforms_schema_errors(transforms)]
        if rtype == "AWS::ElastiCache::UserGroup" and "UserIds" in raw_props:
            user_ids = static(raw_props["UserIds"])
            if isinstance(user_ids, list) and len({repr(u) for u in user_ids}) != len(user_ids):
                errors.append((logical_id, rtype, "PROPERTY_VALIDATION", property_path(logical_id, "UserIds"),
                               "#/UserIds: array items are not unique"))
        if rtype == "AWS::Events::Archive":
            archive_props = {key: static(value) for key, value in raw_props.items()}
            archive_props = {key: value for key, value in archive_props.items() if value is not _NO_VALUE}
            name = archive_props.get("ArchiveName")
            conflict = (eb_archive_name_conflict(name)
                        if isinstance(name, str) and logical_id not in previous else None)
            if conflict:
                errors.append((logical_id, rtype, "NAME_CONFLICT_VALIDATION", f"/Resources/{logical_id}", conflict))
            errors += [(logical_id, rtype, "PROPERTY_VALIDATION", property_path(logical_id, path), reason)
                       for path, reason in eb_archive_schema_errors(archive_props)]
        if rtype == "AWS::Scheduler::Schedule":
            schedule_props = {key: static(value) for key, value in raw_props.items()}
            target = raw_props.get("Target")
            if isinstance(target, dict) and not any(key == "Ref" or key.startswith("Fn::") for key in target):
                # An Arn that refers to another resource must not hide a missing RoleArn.
                schedule_props["Target"] = {key: value for key, raw in target.items()
                                            if (value := static(raw)) is not _NO_VALUE}
            schedule_props = {key: value for key, value in schedule_props.items() if value is not _NO_VALUE}
            name, group = schedule_props.get("Name"), schedule_props.get("GroupName", "default")
            conflict = (scheduler_schedule_name_conflict(name, group)
                        if isinstance(name, str) and logical_id not in previous else None)
            if conflict:
                errors.append((logical_id, rtype, "NAME_CONFLICT_VALIDATION", f"/Resources/{logical_id}", conflict))
            errors += [(logical_id, rtype, "PROPERTY_VALIDATION", property_path(logical_id, path), reason)
                       for path, reason in scheduler_schedule_schema_errors(
                           schedule_props, creating=logical_id not in previous)]
        if rtype == "AWS::S3::Bucket" and raw_props.get("BucketName"):
            name = static(raw_props["BucketName"])
            conflict = (s3_bucket_name_conflict(name)
                        if isinstance(name, str) and name not in owned_buckets else None)
            if conflict:
                errors.append((logical_id, rtype, "NAME_CONFLICT_VALIDATION", f"/Resources/{logical_id}", conflict))
    return errors


def change_set_validation_errors(template, param_values, stack_name, stack_id, logical_ids, previous_stack=None):
    """``_validation_errors`` for the resources a change set adds or modifies;
    ``previous_stack`` is the stack an UPDATE change set changes."""
    conditions = _evaluate_conditions(template, param_values)
    resources_defs = template.get("Resources", {})
    return _validation_errors(resources_defs, [r for r in resources_defs if r in logical_ids], param_values,
                              conditions, template.get("Mappings", {}), stack_name, stack_id, previous_stack)


def _operation_event(stack_id, operation_id, event_type, operation_type="CREATE_STACK", **fields):
    return {"EventId": new_uuid(), "StackId": stack_id, "OperationId": operation_id,
            "OperationType": operation_type, "OperationStatus": "FAILED", "EventType": event_type,
            "Timestamp": now_iso(), **fields}


def _fail_property_validation(stack, stack_id, stack_name, resources_defs, ordered,
                              param_values, conditions, mappings, disable_rollback,
                              previous_stack=None):
    """Fail a create or update that doesn't pass pre-deployment validation
    before provisioning anything. The errors themselves are kept on the stack
    for DescribeEvents, which the stack event points the caller to. A failed
    update rolls back to ``previous_stack`` (observed on AWS 2026-10-16)."""
    is_update = previous_stack is not None
    errors = _validation_errors(resources_defs, ordered, param_values, conditions, mappings,
                                stack_name, stack_id, previous_stack)
    if not errors:
        return False
    operation_id = new_uuid()
    operation_type = "UPDATE_STACK" if is_update else "CREATE_STACK"
    operation_events = []
    for logical_id, rtype, validation_name, path, reason in errors:
        logger.warning("Stack %s validation: %s: %s", stack_name, path, reason)
        operation_events.append(_operation_event(
            stack_id, operation_id, "VALIDATION_ERROR", operation_type, OperationStatus=None,
            LogicalResourceId=logical_id, ResourceType=rtype,
            ValidationFailureMode="FAIL", ValidationName=validation_name, ValidationStatus="FAILED",
            ValidationStatusReason=reason, ValidationPath=path))

    def stack_event(status, reason, detailed_status=""):
        _add_event(stack_id, stack_name, stack_name, "AWS::CloudFormation::Stack", status, reason, stack_id,
                   detailed_status=detailed_status)
        operation_events.append(_operation_event(
            stack_id, operation_id, "PROVISIONING_ERROR", operation_type, OperationStatus=None,
            LogicalResourceId=stack_name,
            PhysicalResourceId=stack_id, ResourceType="AWS::CloudFormation::Stack", ResourceStatus=status,
            ResourceStatusReason=reason, **({"DetailedStatus": detailed_status} if detailed_status else {})))

    if is_update:
        stack_event("UPDATE_FAILED", _VALIDATION_FAILED.format(count=len(errors)), "VALIDATION_FAILED")
        for key in ("_template", "_resolved_params", "_template_body", "Parameters", "Tags", "Outputs",
                    "_conditions"):
            if key in previous_stack:
                stack[key] = previous_stack[key]
        if disable_rollback:
            stack["StackStatus"] = "UPDATE_FAILED"
        else:
            stack_event("UPDATE_ROLLBACK_IN_PROGRESS", _UPDATE_VALIDATION_ROLLBACK)
            stack_event("UPDATE_ROLLBACK_COMPLETE_CLEANUP_IN_PROGRESS", "")
            stack_event("UPDATE_ROLLBACK_COMPLETE", "")
            stack["StackStatus"] = "UPDATE_ROLLBACK_COMPLETE"
        stack["_operation_events"] = operation_events
        return True
    stack_event("CREATE_FAILED", _VALIDATION_FAILED.format(count=len(errors)), "VALIDATION_FAILED")
    if disable_rollback:
        stack_event("CREATE_FAILED", _VALIDATION_ROLLBACK)
        stack["StackStatus"] = "CREATE_FAILED"
    else:
        stack_event("ROLLBACK_IN_PROGRESS", _VALIDATION_ROLLBACK)
        stack_event("ROLLBACK_COMPLETE", "")
        stack["StackStatus"] = "ROLLBACK_COMPLETE"
    stack["_operation_events"] = operation_events
    return True


async def _deploy_stack_async(stack_name: str, stack_id: str, template: dict,
                              param_values: dict, disable_rollback: bool,
                              tags: list, is_update: bool = False,
                              previous_stack: dict | None = None,
                              retain_except_on_create: bool = False,
                              imports: dict | None = None):
    """Background task: provision resources and set final stack status.

    ``retain_except_on_create`` is the API parameter of the same name: a
    rollback of this operation then deletes what the operation created even
    when the template says ``DeletionPolicy: Retain``."""
    # The identifiers of the resources ImportExistingResources adopts, by logical id.
    imports = imports or {}
    from ministack.services.cloudformation import _exports, _stacks
    status_prefix = "UPDATE" if is_update else "CREATE"
    stack = _stacks[stack_name]
    stack.pop("_failed_operation", None)
    validation_scope = stack.pop("_validation_scope", None)

    mappings = template.get("Mappings", {})
    conditions = _evaluate_conditions(template, param_values)
    resources_defs = template.get("Resources", {})
    outputs_defs = template.get("Outputs", {})

    # Topological sort
    try:
        ordered = _topological_sort(resources_defs, conditions)
    except ValueError as exc:
        stack["StackStatus"] = f"{status_prefix}_FAILED"
        stack["StackStatusReason"] = str(exc)
        stack["_failed_operation"] = _failed_operation(
            is_update, previous_stack, [], None, None, [], False, template,
            param_values, retain_except_on_create, stack.get("Tags") or [],
            (previous_stack or {}).get("Tags") or [])
        _add_event(stack_id, stack_name, stack_name,
                   "AWS::CloudFormation::Stack", f"{status_prefix}_FAILED",
                   str(exc), stack_id)
        return

    validated = [r for r in ordered if r not in imports and (validation_scope is None or r in validation_scope)]
    if not stack.get("_disable_validation") and _fail_property_validation(
            stack, stack_id, stack_name, resources_defs, validated, param_values,
            conditions, mappings, disable_rollback,
            previous_stack=(previous_stack or {}) if is_update else None):
        return

    provisioned_resources: dict = stack.get("_resources", {})
    created_in_this_run = []
    # Stack-level tags reach the resources through their own tag property;
    # the stack record keeps the template's properties (below), so the
    # change-set diff and the next update compare templates, not tags.
    stack_tags = stack.get("Tags") or []
    previous_tags = (previous_stack or {}).get("Tags") or []

    # If update: figure out what to add/modify/remove
    if is_update and previous_stack:
        old_resource_names = set(previous_stack.get("_resources", {}).keys())
        new_resource_names = set(ordered)
        to_remove = old_resource_names - new_resource_names
    else:
        to_remove = set()

    failed = False
    fail_reason = ""
    cancelled = False
    replaced_resources = []
    # (logical id, type, pid, applied, previous, attrs) of a pre-existing resource that failed.
    failed_update = None
    failed_logical_id = None
    stack.pop("_cancel_requested", None)
    stack.pop("_cancel_token", None)

    for logical_id in ordered:
        if is_update and stack.pop("_cancel_requested", False):
            # CancelUpdateStack: stop before the next resource and roll the
            # update back, as on AWS ("User Initiated"). The rollback events
            # are the cancel's, so they carry its ClientRequestToken.
            CLIENT_REQUEST_TOKEN.set(stack.pop("_cancel_token", ""))
            failed = cancelled = True
            fail_reason = "User Initiated"
            break
        res_def = resources_defs[logical_id]
        cond = res_def.get("Condition")
        if cond and not conditions.get(cond, True):
            continue

        resource_type = res_def.get("Type", "AWS::CloudFormation::CustomResource")
        raw_props = res_def.get("Properties", {})
        update_attempt = None
        name_seed = ""
        resolved_props = None

        try:
            # Resolve properties
            resolved_props = _resolve_refs(
                copy.deepcopy(raw_props), provisioned_resources, param_values,
                conditions, mappings, stack_name, stack_id
            )
            # Filter out _NO_VALUE properties at top level
            if isinstance(resolved_props, dict):
                resolved_props = {
                    k: v for k, v in resolved_props.items() if v is not _NO_VALUE
                }
            # Dynamic references, after the intrinsics: an `ssm` reference
            # re-resolves on an update that changed the template or its
            # parameters (an identical update keeps what the stack has), a
            # `secretsmanager` reference only when this resource's definition
            # changed. The per-resource map of resolved values is what the
            # next update reuses. (measured on AWS 2026-09-02)
            prev_for_dynamic = (
                previous_stack.get("_resources", {}).get(logical_id)
                if is_update and previous_stack else None
            )
            stack_unchanged = bool(
                is_update and previous_stack
                and template == previous_stack.get("_template")
                and param_values == previous_stack.get("_resolved_params"))
            resource_unchanged = bool(
                prev_for_dynamic is not None and previous_stack
                and (previous_stack.get("_template", {}).get("Resources", {})
                     .get(logical_id) == res_def))
            resolved_props, dynamic_values = _resolve_dynamic_references(
                resolved_props,
                (prev_for_dynamic or {}).get("_dynamic"),
                reuse_ssm=stack_unchanged,
                reuse_secrets=resource_unchanged,
            )

            if logical_id not in imports:
                _add_event(stack_id, stack_name, logical_id, resource_type,
                           f"{status_prefix}_IN_PROGRESS", properties=resolved_props)

            # On stack update, route previously-provisioned resources through
            # the type's update handler when one exists; otherwise fall back
            # to (idempotent) create. New resources go straight to create.
            prev_resource = (
                previous_stack.get("_resources", {}).get(logical_id)
                if is_update and previous_stack else None
            )
            if prev_resource:
                old_pid = prev_resource.get("PhysicalResourceId", logical_id)
                old_props = prev_resource.get("Properties", {})
                old_attrs = prev_resource.get("Attributes", {})
                # A handler that replaces the resource itself (the name-keyed
                # ones) must leave the predecessor alone when the template
                # retains it; the cleanup below then records DELETE_SKIPPED.
                retain_replaced = _resource_policy(
                    res_def, "UpdateReplacePolicy", provisioned_resources,
                    param_values, conditions, mappings, stack_name, stack_id,
                ) in _RETAINING_POLICIES
                token = _RETAIN_REPLACED.set(retain_replaced)
                old_tagged = _with_stack_tags(
                    resource_type, old_props, previous_tags,
                    stack_name, stack_id, logical_id)
                new_tagged = _with_stack_tags(
                    resource_type, resolved_props, stack_tags,
                    stack_name, stack_id, logical_id)
                pending_deletes = []
                deferred_token = _DEFERRED_PREDECESSOR_DELETES.set(pending_deletes)
                seed_token = _NAME_SEED.set(prev_resource.get("_name_seed", ""))
                # A refusal or a replacement leaves the resource as it was: nothing to send back.
                refused = _custom_named_replacement_error(resource_type, old_tagged, new_tagged)
                if not refused and _replacing_change(resource_type, old_tagged, new_tagged):
                    _add_event(stack_id, stack_name, logical_id, resource_type,
                               "UPDATE_IN_PROGRESS",
                               "Requested update requires the creation of a new "
                               "physical resource; hence creating one.", old_pid,
                               properties=resolved_props)
                elif not refused:
                    update_attempt = (old_pid, new_tagged, old_tagged, old_attrs)
                alias_policy = ((res_def or {}).get("UpdatePolicy") or {}).get("CodeDeployLambdaAliasUpdate")
                try:
                    if (alias_policy and update_attempt and resource_type == "AWS::Lambda::Alias"
                            and old_tagged.get("FunctionVersion") != new_tagged.get("FunctionVersion")):
                        def _deployment_started(deployment_id):
                            for _ in range(2):  # AWS records the start twice (capture)
                                _add_event(stack_id, stack_name, logical_id, resource_type, "UPDATE_IN_PROGRESS",
                                           f"CodeDeploy deployment started: {deployment_id}", old_pid,
                                           properties=resolved_props)
                        await _lambda_alias_codedeploy(
                            _resolve_refs(copy.deepcopy(alias_policy), provisioned_resources, param_values,
                                          conditions, mappings, stack_name, stack_id),
                            old_tagged, new_tagged, stack_id, _deployment_started)
                    if _runs_on_worker_thread(resource_type):
                        (physical_id, attrs), name_seed = await run_reentrant(
                            _update_keeping_seed, resource_type, old_pid, old_tagged,
                            new_tagged, stack_name, logical_id, old_attrs
                        )
                    else:
                        (physical_id, attrs), name_seed = _update_keeping_seed(
                            resource_type, old_pid, old_tagged, new_tagged,
                            stack_name, logical_id, old_attrs
                        )
                finally:
                    _NAME_SEED.reset(seed_token)
                    _DEFERRED_PREDECESSOR_DELETES.reset(deferred_token)
                    _RETAIN_REPLACED.reset(token)
                if physical_id != old_pid or pending_deletes:
                    # A changed physical id, or a predecessor delete the
                    # handler queued, is a replacement. Real CloudFormation
                    # deletes the predecessor in the UPDATE_COMPLETE_CLEANUP
                    # phase and keeps it when the update rolls back.
                    replaced_resources.append(
                        (logical_id, resource_type, old_pid, physical_id,
                         old_props, pending_deletes))
            else:
                new_tagged = _with_stack_tags(
                    resource_type, resolved_props, stack_tags,
                    stack_name, stack_id, logical_id)
                if logical_id in imports:
                    physical_id, attrs = _adopt_resource(
                        stack_id, stack_name, logical_id, resource_type, imports[logical_id])
                elif _runs_on_worker_thread(resource_type):
                    (physical_id, attrs), name_seed = await run_reentrant(
                        _provision_keeping_seed, resource_type, logical_id, new_tagged, stack_name
                    )
                else:
                    (physical_id, attrs), name_seed = _provision_keeping_seed(
                        resource_type, logical_id, new_tagged, stack_name
                    )
        except Exception as exc:
            logger.error("Failed to provision %s (%s): %s",
                         logical_id, resource_type, exc)
            _add_event(stack_id, stack_name, logical_id, resource_type,
                       "IMPORT_FAILED" if logical_id in imports else f"{status_prefix}_FAILED",
                       str(exc), properties=resolved_props)
            failed = True
            fail_reason = f"Resource {logical_id} failed: {exc}"
            failed_logical_id = logical_id
            if update_attempt is not None:
                failed_update = (logical_id, resource_type, *update_attempt)
            elif is_update and previous_stack and logical_id in previous_stack.get(
                    "_resources", {}):
                failed_update = (
                    logical_id, resource_type,
                    previous_stack["_resources"][logical_id].get(
                        "PhysicalResourceId", logical_id),
                    None, None, None)
            break

        provisioned_resources[logical_id] = {
            "PhysicalResourceId": physical_id,
            "ResourceType": resource_type,
            "ResourceStatus": ("UPDATE_COMPLETE" if logical_id in imports
                               else f"{status_prefix}_COMPLETE"),
            "LogicalResourceId": logical_id,
            "Properties": resolved_props,
            "Attributes": attrs,
            "Timestamp": now_iso(),
        }
        if dynamic_values:
            provisioned_resources[logical_id]["_dynamic"] = dynamic_values
        if name_seed:
            provisioned_resources[logical_id]["_name_seed"] = name_seed
        created_in_this_run.append(logical_id)

        if logical_id not in imports:
            _add_event(stack_id, stack_name, logical_id, resource_type,
                       f"{status_prefix}_COMPLETE", physical_id=physical_id,
                       properties=resolved_props)

    resolved_outputs: list = []
    new_exports: dict = {}
    if not failed:
        try:
            # A resource the update removes is still recorded here (its delete
            # runs below); an output that reads it must fail, as on AWS.
            surviving = {k: v for k, v in provisioned_resources.items() if k not in to_remove}
            resolved_outputs, new_exports = _resolve_stack_outputs(
                outputs_defs, conditions, surviving, param_values,
                mappings, stack_name, stack_id)
        except Exception as exc:
            # An output that cannot be resolved -- typically Fn::GetAtt to an
            # attribute the resource does not expose -- fails the operation
            # after every resource was created. Real CloudFormation rolls back
            # at exactly this point, with the resolution error as the reason.
            logger.error("Failed to resolve outputs of %s: %s", stack_name, exc)
            failed = True
            fail_reason = str(exc)
            _add_event(stack_id, stack_name, stack_name,
                       "AWS::CloudFormation::Stack", f"{status_prefix}_FAILED",
                       fail_reason, stack_id)

    # Replacement cleanup (update case): delete each replaced resource's
    # predecessor, as real CloudFormation does after UPDATE_COMPLETE, in
    # reverse order so a dependent goes before what it depends on. Nothing
    # is deleted before this point, so a rollback keeps the old resources.
    if not failed and replaced_resources:
        for (logical_id, rtype, old_pid, new_pid, old_props,
             pending_deletes) in reversed(replaced_resources):
            policy = _resource_policy(
                resources_defs.get(logical_id), "UpdateReplacePolicy",
                provisioned_resources, param_values, conditions, mappings,
                stack_name, stack_id)
            if policy in _RETAINING_POLICIES:
                # The predecessor leaves CloudFormation's scope and keeps
                # existing, as on AWS (a DELETE_SKIPPED event, no delete call).
                if new_pid != old_pid:
                    _add_event(stack_id, stack_name, logical_id, rtype,
                               "DELETE_SKIPPED", physical_id=old_pid)
                continue
            try:
                # The handler's own delete first: it knows the old record's
                # key where the physical id does not carry it.
                for delete_fn, args, kwargs in pending_deletes:
                    delete_fn(*args, **kwargs)
                if new_pid == old_pid:
                    continue
                if _runs_on_worker_thread(rtype):
                    await run_reentrant(
                        _delete_resource, rtype, old_pid, old_props,
                        stack_name, logical_id
                    )
                else:
                    _delete_resource(rtype, old_pid, old_props, stack_name, logical_id)
            except Exception as exc:
                logger.error("Failed to delete replaced resource %s (%s): %s",
                             logical_id, old_pid, exc)
                _add_event(stack_id, stack_name, logical_id, rtype,
                           "DELETE_FAILED", str(exc), old_pid)

    # Delete removed resources (update case)
    if not failed and to_remove:
        old_resources = previous_stack.get("_resources", {})
        old_template = previous_stack.get("_template", {}) or {}
        old_defs = old_template.get("Resources", {}) or {}
        # Dependents first, as the stack delete orders it.
        try:
            removal_order = [lid for lid in _topological_sort(
                old_defs, previous_stack.get("_conditions", conditions)) if lid in to_remove]
        except ValueError:
            removal_order = []
        removal_order += [lid for lid in to_remove if lid not in removal_order]
        for logical_id in reversed(removal_order):
            old_res = old_resources.get(logical_id, {})
            rtype = old_res.get("ResourceType", "")
            pid = old_res.get("PhysicalResourceId", "")
            old_props = old_res.get("Properties", {})
            policy = _resource_policy(
                old_defs.get(logical_id), "DeletionPolicy", old_resources,
                previous_stack.get("_resolved_params", {}),
                previous_stack.get("_conditions", conditions),
                old_template.get("Mappings", {}), stack_name, stack_id)
            if policy in _RETAINING_POLICIES:
                _add_event(stack_id, stack_name, logical_id, rtype,
                           "DELETE_SKIPPED", physical_id=pid)
                provisioned_resources.pop(logical_id, None)
                continue
            try:
                if policy == "Snapshot":
                    _snapshot_resource(rtype, pid, old_props)
                if _runs_on_worker_thread(rtype):
                    await run_reentrant(
                        _delete_resource, rtype, pid, old_props,
                        stack_name, logical_id
                    )
                else:
                    _delete_resource(rtype, pid, old_props, stack_name, logical_id)
            except Exception as exc:
                # A cleanup miss doesn't fail the update — real CloudFormation
                # reports the resource DELETE_FAILED during the
                # UPDATE_COMPLETE_CLEANUP phase and still lands the stack in
                # UPDATE_COMPLETE. The resource stays in the stack with that
                # status (it still exists in the service), so the next update
                # or the stack delete tries the delete again.
                logger.error("Failed to delete old resource %s: %s",
                             logical_id, exc)
                _add_event(stack_id, stack_name, logical_id, rtype,
                           "DELETE_FAILED", str(exc), pid)
                leftover = provisioned_resources.get(logical_id)
                if leftover is not None:
                    leftover["ResourceStatus"] = "DELETE_FAILED"
                    leftover["ResourceStatusReason"] = str(exc)
                    leftover["Timestamp"] = now_iso()
                continue
            provisioned_resources.pop(logical_id, None)

    await asyncio.sleep(0)

    if failed:
        operation = _failed_operation(
            is_update, previous_stack, created_in_this_run, failed_update,
            failed_logical_id, [entry[0] for entry in replaced_resources],
            cancelled, template, param_values, retain_except_on_create,
            stack_tags, previous_tags, imports)
        if disable_rollback:
            stack["StackStatus"] = f"{status_prefix}_FAILED"
            stack["StackStatusReason"] = fail_reason
            # RollbackStack picks this up (the "last known stable state").
            stack["_failed_operation"] = operation
            _add_event(stack_id, stack_name, stack_name,
                       "AWS::CloudFormation::Stack", f"{status_prefix}_FAILED",
                       fail_reason, stack_id)
        else:
            await _roll_back_operation(stack_name, stack_id, stack, operation)
        return

    # Success: publish outputs and exports
    stack["_resources"] = provisioned_resources
    stack["_template"] = template
    stack["_resolved_params"] = param_values
    _exports.update(new_exports)
    stack["Outputs"] = resolved_outputs
    stack["StackStatus"] = f"{status_prefix}_COMPLETE"
    _add_event(stack_id, stack_name, stack_name,
               "AWS::CloudFormation::Stack", f"{status_prefix}_COMPLETE",
               physical_id=stack_id)


def _with_dependencies(logical_ids, res_defs, remaining):
    """``logical_ids`` plus every resource of ``remaining`` they depend on,
    directly or through another one (Ref, Fn::GetAtt, Fn::Sub, DependsOn)."""
    result = set(logical_ids)
    pending = list(logical_ids)
    while pending:
        res_def = res_defs.get(pending.pop())
        if not res_def:
            continue
        for dep in _extract_deps(res_def, remaining):
            if dep not in result:
                result.add(dep)
                pending.append(dep)
    return result


async def _delete_stack_async(stack_name: str, stack_id: str,
                              retain_resources=(), force=False):
    """Background task: delete all resources and mark stack DELETE_COMPLETE.

    A resource whose ``DeletionPolicy`` is ``Retain`` or
    ``RetainExceptOnCreate``, or whose logical id is in ``retain_resources``
    (the ``RetainResources`` parameter of a DeleteStack on a ``DELETE_FAILED``
    stack), is skipped with a ``DELETE_SKIPPED`` event and keeps existing.

    ``force`` is ``DeletionMode=FORCE_DELETE_STACK``: the console's "Force
    delete this entire stack" "retains all resources that failed to delete,
    and retains dependencies of those resources" (cfn-console-delete-stack),
    and the retained ones show ``DELETE_SKIPPED``. A resource that fails to
    delete during the forced delete is retained the same way, so the stack
    reaches ``DELETE_COMPLETE``."""
    from ministack.services.cloudformation import _exports, _stacks
    stack = _stacks.get(stack_name)
    if not stack:
        return

    stack["StackStatus"] = "DELETE_IN_PROGRESS"
    _add_event(stack_id, stack_name, stack_name,
               "AWS::CloudFormation::Stack", "DELETE_IN_PROGRESS",
               physical_id=stack_id)

    # Export-in-use check already done synchronously in _delete_stack

    resources = stack.get("_resources", {})
    template = stack.get("_template", {})
    res_defs = template.get("Resources", {}) if template else {}
    conditions = stack.get("_conditions", {})

    # Delete in reverse dependency order
    try:
        ordered = _topological_sort(res_defs, conditions) if res_defs else list(resources.keys())
    except ValueError:
        ordered = list(resources.keys())
    # A resource the template no longer declares but the stack still holds
    # (its cleanup delete failed on an earlier update) has no dependents left;
    # it goes first, so a retried delete reaches it.
    ordered += [lid for lid in resources if lid not in ordered]

    forced_retain = set()
    if force:
        forced_retain = _with_dependencies(
            [lid for lid, res in resources.items()
             if res.get("ResourceStatus") == "DELETE_FAILED"],
            res_defs, set(resources))

    delete_failures = []
    for logical_id in reversed(ordered):
        res = resources.get(logical_id)
        if not res:
            continue
        rtype = res.get("ResourceType", "")
        pid = res.get("PhysicalResourceId", "")
        res_props = res.get("Properties", {})

        policy = _resource_policy(
            res_defs.get(logical_id), "DeletionPolicy", resources,
            stack.get("_resolved_params", {}), conditions,
            template.get("Mappings", {}) if template else {}, stack_name, stack_id)
        if (policy in _RETAINING_POLICIES or logical_id in retain_resources
                or logical_id in forced_retain):
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_SKIPPED", physical_id=pid)
            resources.pop(logical_id, None)
            continue

        _add_event(stack_id, stack_name, logical_id, rtype,
                   "DELETE_IN_PROGRESS", physical_id=pid)
        try:
            if policy == "Snapshot":
                _snapshot_resource(rtype, pid, res_props)
            if _runs_on_worker_thread(rtype):
                await run_reentrant(
                    _delete_resource, rtype, pid, res_props,
                    stack_name, logical_id
                )
            else:
                _delete_resource(rtype, pid, res_props, stack_name, logical_id)
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_COMPLETE", physical_id=pid)
            resources.pop(logical_id, None)
        except Exception as exc:
            logger.error("Delete of %s (%s) failed: %s", logical_id, pid, exc)
            if force:
                # A forced delete retains the resource, and what it depends on.
                _add_event(stack_id, stack_name, logical_id, rtype,
                           "DELETE_SKIPPED", str(exc), pid)
                resources.pop(logical_id, None)
                forced_retain |= _with_dependencies([logical_id], res_defs, set(resources))
                continue
            _add_event(stack_id, stack_name, logical_id, rtype,
                       "DELETE_FAILED", str(exc), pid)
            res["ResourceStatus"] = "DELETE_FAILED"
            res["ResourceStatusReason"] = str(exc)
            delete_failures.append(logical_id)

    await asyncio.sleep(0)

    if delete_failures:
        # Real CloudFormation keeps deleting the other resources, then lands
        # the stack in DELETE_FAILED: the failed resources stay in the stack
        # (a retried DeleteStack picks them up again), everything that did
        # delete is gone, and the exports stay with the still-existing stack.
        reason = ("The following resource(s) failed to delete: "
                  f"[{', '.join(sorted(delete_failures))}].")
        stack["StackStatus"] = "DELETE_FAILED"
        stack["StackStatusReason"] = reason
        _add_event(stack_id, stack_name, stack_name,
                   "AWS::CloudFormation::Stack", "DELETE_FAILED",
                   reason, stack_id)
        return

    # Remove exports
    for out in stack.get("Outputs", []):
        export_name = out.get("ExportName")
        if export_name:
            _exports.pop(export_name, None)

    stack["StackStatus"] = "DELETE_COMPLETE"
    _add_event(stack_id, stack_name, stack_name,
               "AWS::CloudFormation::Stack", "DELETE_COMPLETE",
               physical_id=stack_id)


# The states a stack create ends in when it failed, rolled back or not.
_FAILED_CREATE_STATUSES = frozenset({"CREATE_FAILED", "ROLLBACK_COMPLETE", "ROLLBACK_FAILED"})


async def _create_then_delete_on_failure(stack_name: str, stack_id: str, deploy_coro):
    """``OnFailure=DELETE`` (CreateStack) and ``OnStackFailure=DELETE``
    (CreateChangeSet of type CREATE): run the create, and when it fails,
    delete the stack once the rollback is over. The stack ends
    ``DELETE_COMPLETE``, or ``DELETE_FAILED`` when a resource does not delete
    ("If the deletion of the stack fails, the status of the stack is
    DELETE_FAILED", API_CreateChangeSet)."""
    from ministack.services.cloudformation import _change_sets, _stacks
    await deploy_coro
    stack = _stacks.get(stack_name)
    if not stack or stack.get("StackId") != stack_id:
        return
    if stack.get("StackStatus") not in _FAILED_CREATE_STATUSES:
        return
    await _delete_stack_async(stack_name, stack_id)
    # A deleted stack takes its change sets with it, as DeleteStack does.
    for cs_id in [c for c, v in _change_sets.items() if v.get("StackId") == stack_id]:
        _change_sets.pop(cs_id, None)


# ===========================================================================
# Change Set Helpers
# ===========================================================================

# The resource attributes a change set compares next to Properties; each is
# also the ResourceTargetDefinition Attribute value it reports. A change to one
# of them alone is a Modify with Replacement False (measured: an
# UpdateReplacePolicy edit lists `Modify / False / UpdateReplacePolicy`). A Type
# change is handled apart (a replacement). DependsOn and Condition are absent on
# purpose: a DependsOn-only edit did not show up as a change on AWS.
_DIFFED_ATTRIBUTES = (
    "Metadata",
    "CreationPolicy",
    "UpdatePolicy",
    "DeletionPolicy",
    "UpdateReplacePolicy",
)

# Types a stack-tag change leaves out of a change set (measured).
_UNTAGGED_TYPES = (
    "AWS::CloudFormation::CustomResource",
    "AWS::CloudFormation::WaitCondition",
    "AWS::CloudFormation::WaitConditionHandle",
)


def _stack_tags_changed(stack: dict, tags: list, tags_given: bool) -> bool:
    """True when a request's stack tags differ from the stack's, order aside."""
    return bool(tags or tags_given) and _tag_map(tags) != _tag_map(stack.get("Tags"))


_POLICY_ACTIONS = {"Delete": "Delete", "Retain": "Retain", "RetainExceptOnCreate": "Retain",
                   "Snapshot": "Snapshot"}


def _policy_action(res_def: dict, attribute: str, prefix: str = "") -> dict:
    """The PolicyAction member for the policy in effect on the old resource."""
    policy = res_def.get(attribute, _default_resource_policy(res_def, attribute))
    action = _POLICY_ACTIONS.get(policy) if isinstance(policy, str) else None
    return {"PolicyAction": prefix + action} if action else {}


def _replacement(details: list, type_changed: bool) -> str:
    """The Replacement of a Modify that carries these details."""
    recreation = {(d["Target"]["RequiresRecreation"], d["Evaluation"]) for d in details}
    if type_changed or ("Always", "Static") in recreation:
        return "True"
    if any(r != "Never" for r, _ in recreation):
        return "Conditional"
    return "False"


def _reference_details(res_def: dict, replacements: dict, changed_params) -> dict:
    """Details per property for its references to changed parameters and resources."""
    rtype = res_def.get("Type", "")
    found: dict = {}
    for name, value in (res_def.get("Properties") or {}).items():
        for ref, attr in _intrinsic_references(value):
            if ref in changed_params and attr is None:
                source, entity, evaluation = "ParameterReference", ref, "Static"
            elif ref in replacements and (attr or replacements[ref] != "False"):
                source = "ResourceAttribute" if attr else "ResourceReference"
                entity = f"{ref}.{attr}" if attr else ref
                evaluation = "Static" if replacements[ref] == "True" else "Dynamic"
            else:
                continue
            detail = {
                "Target": {"Attribute": "Properties", "Name": name,
                           "RequiresRecreation": _property_recreation(rtype, name)},
                "Evaluation": evaluation,
                "ChangeSource": source,
                "CausingEntity": entity,
            }
            if detail not in found.setdefault(name, []):
                found[name].append(detail)
    return found


def _diff_resources(old_template: dict, new_template: dict, resources: dict | None = None,
                    template: dict | None = None, changed_params=(), retag=()) -> list:
    """Diff two templates and return a list of change dicts.

    A resource is a ``Modify`` when its ``Properties`` differ or when one of the
    attributes in ``_DIFFED_ATTRIBUTES`` differs; each changed attribute becomes
    a ``Details`` entry (``Target.Attribute``, plus the property name for
    ``Properties``) and is listed in ``Scope``, as the API reference defines them.
    References in ``template`` (unresolved) to changed parameters or resources add their own details.
    ``resources`` are the stack's provisioned resources, whose physical ids a
    ``Remove`` or ``Modify`` reports.
    Each resource in ``retag`` (the stack's resources when its tags change)
    outside ``_UNTAGGED_TYPES`` also gets a ``Tags`` entry.
    """
    old_res = old_template.get("Resources", {})
    new_res = new_template.get("Resources", {})
    raw_res = (template or new_template).get("Resources", {})
    changes = []

    common = old_res.keys() & new_res.keys()
    changed_props, attr_details, type_changed = {}, {}, {}
    for key in common:
        old_props = old_res[key].get("Properties", {}) or {}
        new_props = new_res[key].get("Properties", {}) or {}
        changed_props[key] = {name for name in set(old_props) | set(new_props)
                              if old_props.get(name) != new_props.get(name)}
        attr_details[key] = [
            {"Target": {"Attribute": attr, "RequiresRecreation": "Never"},
             "Evaluation": "Static", "ChangeSource": "DirectModification"}
            for attr in _DIFFED_ATTRIBUTES
            if old_res[key].get(attr) != new_res[key].get(attr)
        ]
        type_changed[key] = old_res[key].get("Type") != new_res[key].get("Type")

    def _modify_details(key, refs):
        details = []
        rtype = new_res[key].get("Type", "")
        for name in sorted(changed_props[key] | set(refs)):
            if name in changed_props[key]:
                details.append({
                    "Target": {"Attribute": "Properties", "Name": name,
                               "RequiresRecreation": _property_recreation(rtype, name)},
                    "Evaluation": "Dynamic" if refs.get(name) else "Static",
                    "ChangeSource": "DirectModification",
                })
            details.extend(refs.get(name, []))
        return details + attr_details[key]

    # Repeat until no reference adds a detail: a change can cascade to its referrers.
    refs: dict = {}
    while True:
        details = {key: _modify_details(key, refs.get(key, {})) for key in common}
        replacements = {key: _replacement(d, type_changed[key])
                        for key, d in details.items() if d or type_changed[key]}
        found = {key: _reference_details(raw_res.get(key, {}), replacements, changed_params)
                 for key in common}
        if found == refs:
            break
        refs = found

    for key in sorted(old_res.keys() | new_res.keys()):
        pid = (resources or {}).get(key, {}).get("PhysicalResourceId")
        physical = {"PhysicalResourceId": pid} if pid else {}
        if key not in old_res:
            changes.append({
                "ResourceChange": {
                    "Action": "Add",
                    "LogicalResourceId": key,
                    "ResourceType": new_res[key].get("Type", ""),
                }
            })
        elif key not in new_res:
            changes.append({
                "ResourceChange": {
                    "Action": "Remove",
                    "LogicalResourceId": key,
                    "ResourceType": old_res[key].get("Type", ""),
                    **physical,
                    **_policy_action(old_res[key], "DeletionPolicy"),
                }
            })
        else:
            rtype = new_res[key].get("Type", "")
            retagged = key in retag and not (
                rtype.startswith("Custom::") or rtype in _UNTAGGED_TYPES)
            if key not in replacements and not retagged:
                continue
            scope = []
            for d in details[key]:
                if d["Target"]["Attribute"] not in scope:
                    scope.append(d["Target"]["Attribute"])
            replacement = replacements.get(key, "False")
            if retagged:
                # First in Details, last in Scope, no ChangeSource (measured).
                details[key].insert(0, {
                    "Target": {"Attribute": "Tags", "RequiresRecreation": "Never"},
                    "Evaluation": "Static",
                })
                scope.append("Tags")
            changes.append({
                "ResourceChange": {
                    "Action": "Modify",
                    "LogicalResourceId": key,
                    "ResourceType": new_res[key].get("Type", ""),
                    **physical,
                    "Replacement": replacement,
                    **(_policy_action(new_res[key], "UpdateReplacePolicy", "ReplaceAnd")
                       if replacement == "True" else {}),
                    "Scope": scope,
                    "Details": details[key],
                }
            })
    return changes
