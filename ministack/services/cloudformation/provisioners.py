# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
CloudFormation provisioners — resource create/delete handlers for each AWS resource type.
"""

import base64
import contextvars
import copy
import datetime
import hashlib
import html
import io
import json
import logging
import math
import os
import random
import re
import string
import threading
import time
import zipfile
from collections import defaultdict

import ministack.services.acm as _acm
import ministack.services.alb as _alb
import ministack.services.apigateway as _apigw_v2
import ministack.services.apigateway_v1 as _apigw_v1
import ministack.services.appconfig as _appconfig
import ministack.services.application_autoscaling as _aas
import ministack.services.appsync as _appsync
import ministack.services.athena as _athena
import ministack.services.autoscaling as _asg
import ministack.services.backup as _backup
import ministack.services.budgets as _budgets_svc
import ministack.services.cloudfront as _cf
import ministack.services.cloudwatch as _cw
import ministack.services.cloudwatch_logs as _cw_logs
import ministack.services.codebuild as _codebuild
import ministack.services.codedeploy as _codedeploy
import ministack.services.cognito as _cognito
import ministack.services.documentdb as _docdb
import ministack.services.dynamodb as _dynamodb
import ministack.services.ec2 as _ec2
import ministack.services.ecr as _ecr
import ministack.services.ecs as _ecs
import ministack.services.efs as _efs
import ministack.services.elasticache as _ec
import ministack.services.eventbridge as _eb
import ministack.services.firehose as _firehose
import ministack.services.glue as _glue
import ministack.services.iam as _iam
import ministack.services.iot as _iot
import ministack.services.kinesis as _kinesis
import ministack.services.kinesisanalyticsv2 as _kda
import ministack.services.kms as _kms
import ministack.services.lambda_svc as _lambda_svc
import ministack.services.opensearch as _opensearch
import ministack.services.pipes as _pipes
import ministack.services.rds as _rds
import ministack.services.route53 as _r53
import ministack.services.s3 as _s3
import ministack.services.s3tables as _s3tables
import ministack.services.secretsmanager as _sm
import ministack.services.servicediscovery as _sd
import ministack.services.ses as _ses
import ministack.services.ses_v2 as _ses_v2
import ministack.services.sns as _sns
import ministack.services.sqs as _sqs
import ministack.services.ssm as _ssm
import ministack.services.stepfunctions as _sfn
import ministack.services.waf as _waf
from ministack.core.responses import get_account_id, get_region, new_uuid, now_iso

from .helpers import _sdk_error

logger = logging.getLogger("cloudformation")

# Module-level REGION kept for legacy imports; new code must use get_region()
# so AWS::Region / ARNs reflect the caller's request region (#398).
REGION = os.environ.get("MINISTACK_REGION", "us-east-1")
_MINISTACK_HOST = os.environ.get("MINISTACK_HOST", "localhost")
# Mixed into generated names; a replacement draws a new one, kept on the resource record.
_NAME_SEED = contextvars.ContextVar("cfn_name_seed", default="")


def _physical_name(stack_name: str, logical_id: str, *,
                   lowercase: bool = False, max_len: int = 128,
                   seeded: bool = True) -> str:
    """Generate an AWS-style physical resource name: {stack}-{logicalId}-{SUFFIX}.

    Matches the pattern AWS CloudFormation uses for auto-named resources so that
    local testing with CDK (which omits explicit names) produces names that are
    immediately traceable back to the stack and logical resource.

    The suffix is a deterministic hash of (stack_name, logical_id), not a fresh
    random value per call — matching real CloudFormation, where an auto-named
    resource's physical name is stable across updates for the same logical
    resource, only changing on a genuine replacement. Most resource types have
    no explicit update handler here and fall back to calling create again on
    every stack update (see _update_resource's own doc comment, "provisioners
    are expected to implement idempotently") — a random suffix defeated that
    for any type whose create doesn't separately guard against re-creating an
    existing name (unlike e.g. SQS, which happens to just overwrite): every
    update silently produced a brand new, empty resource under a new name,
    orphaning the real one — and anything referencing it via Ref/Fn::GetAtt
    picked up that new (wrong) identity the moment it was reprocessed later in
    the same update. A replacement changes the suffix through ``_NAME_SEED``,
    unless ``seeded`` is false.

    Truncates the `{stack}-{logicalId}-` prefix, never the suffix: a naive
    `base[:max_len]` on the full concatenated string drops whatever falls past
    max_len, and for a deeply-nested CDK stack the auto-generated stack_name
    alone (parent-nested-name plus a CloudFormation-assigned resource-id
    segment) can already exceed max_len on its own — e.g. a 64-char Lambda
    FunctionName limit against a >100-char nested-stack name. When that
    happens, every resource in that stack truncates to an identical string
    regardless of logical_id, since the part that would have disambiguated
    them (logical_id, then the hash) never survives the slice — collapsing
    every Lambda in the nested stack onto one physical function, so only one
    of them ever actually runs regardless of which the caller invokes.
    Reserving room for the suffix keeps it intact even when the prefix must be
    cut, since the suffix alone (hashed from stack_name *and* logical_id) is
    what actually guarantees uniqueness here.
    """
    seed = _NAME_SEED.get() if seeded else ""
    key = f"{stack_name}:{logical_id}:{seed}" if seed else f"{stack_name}:{logical_id}"
    suffix = hashlib.sha256(key.encode()).hexdigest()[:13].upper()
    prefix = f"{stack_name}-{logical_id}-"
    available = max(max_len - len(suffix), 0)
    base = prefix[:available] + suffix
    if lowercase:
        base = base.lower()
    return base[:max_len]


# ---------------------------------------------------------------------------
# CloudFront policies, functions and origin access controls
#
# The CloudFront APIs for these five types are fully implemented; only their
# CloudFormation provisioners were missing, so a CDK app that declares a cache
# policy or a viewer function rolled back with "Unsupported resource type" while
# the same objects could be created over the API.
#
# Rather than re-implement the property mapping (ResponseHeadersPolicyConfig
# alone is CORS, six security headers, server-timing, custom and removed
# headers), each provisioner converts its CFN property dict to the XML element
# the service's own parser already accepts and calls that parser. The property
# names are identical — both are generated from the same AWS model — so the only
# real difference is how lists are wrapped, which `_cf_props_to_element` handles.
# Validation, defaults and the stored record shape are then exactly what the API
# produces.
# ---------------------------------------------------------------------------

# XML wraps every list as <Field><Quantity>n</Quantity><Items><Tag>..; the item
# tag varies by field and JSON does not carry it.
_CF_LIST_ITEM_TAGS = {
    "Headers": "Name",
    "Cookies": "Name",
    "QueryStrings": "Name",
    "AccessControlAllowOrigins": "Origin",
    "AccessControlAllowHeaders": "Header",
    "AccessControlExposeHeaders": "Header",
    "AccessControlAllowMethods": "Method",
    "KeyValueStoreAssociations": "KeyValueStoreAssociation",
    # These two break the pattern at both ends: the CFN property carrying the
    # list is the *Config wrapper rather than the bare field name, and
    # `_parse_rhp_config` matches the fully qualified item tag. Getting either
    # half wrong drops every custom and removed header silently.
    "CustomHeadersConfig": "ResponseHeadersPolicyCustomHeader",
    "RemoveHeadersConfig": "ResponseHeadersPolicyRemoveHeader",
}


def _cf_props_to_element(tag, value):
    """Render a CloudFormation property dict as the XML element CloudFront parses."""
    from xml.etree.ElementTree import Element, SubElement

    el = Element(tag)

    def fill(parent, data):
        for key, item in (data or {}).items():
            if item is None:
                continue
            # CFN writes a list either bare (`Headers: [..]`) or wrapped
            # (`AccessControlAllowHeaders: {Items: [..]}`); XML wants both as a
            # counted Items block.
            listed = None
            if isinstance(item, list):
                listed = item
            elif isinstance(item, dict) and set(item) <= {"Items", "Quantity"} and isinstance(item.get("Items"), list):
                listed = item["Items"]

            if listed is not None:
                block = SubElement(parent, key)
                SubElement(block, "Quantity").text = str(len(listed))
                if listed:
                    items_el = SubElement(block, "Items")
                    item_tag = _CF_LIST_ITEM_TAGS.get(key, "Name")
                    for entry in listed:
                        child = SubElement(items_el, item_tag)
                        if isinstance(entry, dict):
                            fill(child, entry)
                        else:
                            child.text = str(entry)
            elif isinstance(item, dict):
                fill(SubElement(parent, key), item)
            elif isinstance(item, bool):
                SubElement(parent, key).text = "true" if item else "false"
            else:
                SubElement(parent, key).text = str(item)

    fill(el, value)
    return el


def _cf_policy_create(store, parse, label, props, config_key, logical_id, stack_name):
    """Create one of the three CloudFront policy families from CFN properties.

    `parse` is the service's own config parser — the generic `_ORP_SPEC`/`_RHP_SPEC`
    ones, or `_parse_cache_policy_config`, which predates that framework and has
    no spec entry.
    """
    cfg_props = dict(props.get(config_key) or {})
    cfg_props.setdefault("Name", _physical_name(stack_name, logical_id, max_len=128))
    cfg, err = parse(_cf_props_to_element(config_key, cfg_props))
    if err is not None:
        # `parse` returns an HTTP error tuple; CFN needs an exception so the
        # stack rolls back with the reason attached rather than half-created.
        raise ValueError(f"{label}: {cfg_props.get('Name')} is not valid")
    for existing in store.values():
        if existing["Config"]["Name"] == cfg["Name"]:
            return existing["Id"], {"Id": existing["Id"],
                                    "LastModifiedTime": existing["LastModifiedTime"]}
    pid = new_uuid()
    record = {"Id": pid, "ETag": new_uuid(), "LastModifiedTime": now_iso(), "Config": cfg}
    store[pid] = record
    # Ref resolves to the Id for all three families, which is what a
    # DistributionConfig references.
    return pid, {"Id": pid, "LastModifiedTime": record["LastModifiedTime"]}


def _cf_refuse_taken_name(store, physical_id, name, label, name_of):
    """Refuse a rename onto a name another object of the store already holds.

    The service refuses it (UpdateCachePolicy and its siblings answer
    CachePolicyAlreadyExists and the like), so the update handler must as well,
    or the store ends up with two objects under one name.
    """
    for existing in store.values():
        if existing["Id"] != physical_id and name_of(existing) == name:
            raise ValueError(f"{label}: {name} already exists")


def _cf_policy_update(store, parse, label, create_fn, physical_id, new_props,
                      config_key, logical_id, stack_name):
    """Update one of the three CloudFront policy families in place.

    Every property of all three types is "Update requires: No interruption" in
    the resource references, the config's `Name` included, so there is no
    replacement path here: the policy keeps its Id (which is its physical id,
    and what `Ref` hands to a distribution) across every change.

    The whole config is re-parsed from the template and swapped in, the way
    UpdateCachePolicy replaces the config it is sent, so a property the
    template drops falls back to the parser's create default rather than
    lingering from the previous version.
    """
    record = store.get(physical_id)
    if record is None:
        # The policy is gone (deleted through the API between updates); create
        # it again so the stack converges on what the template asks for.
        return create_fn(logical_id or physical_id, new_props, stack_name)
    cfg_props = dict(new_props.get(config_key) or {})
    cfg_props.setdefault("Name", _physical_name(stack_name, logical_id or physical_id,
                                                max_len=128))
    cfg, err = parse(_cf_props_to_element(config_key, cfg_props))
    if err is not None:
        raise ValueError(f"{label}: {cfg_props.get('Name')} is not valid")
    _cf_refuse_taken_name(store, physical_id, cfg["Name"], label,
                          lambda existing: existing["Config"]["Name"])
    record["Config"] = cfg
    record["ETag"] = new_uuid()
    record["LastModifiedTime"] = now_iso()
    return physical_id, {"Id": physical_id,
                         "LastModifiedTime": record["LastModifiedTime"]}


def _cf_cache_policy_create(logical_id, props, stack_name):
    return _cf_policy_create(_cf._cache_policies, _cf._parse_cache_policy_config,
                             "AWS::CloudFront::CachePolicy", props,
                             "CachePolicyConfig", logical_id, stack_name)


def _cf_cache_policy_update(physical_id, old_props, new_props, stack_name,
                            logical_id=None):
    return _cf_policy_update(_cf._cache_policies, _cf._parse_cache_policy_config,
                             "AWS::CloudFront::CachePolicy", _cf_cache_policy_create,
                             physical_id, new_props, "CachePolicyConfig",
                             logical_id, stack_name)


def _cf_cache_policy_delete(physical_id, props):
    _cf._cache_policies.pop(physical_id, None)


def _cf_origin_request_policy_create(logical_id, props, stack_name):
    return _cf_policy_create(_cf._origin_request_policies, _cf._ORP_SPEC["parse"],
                             "AWS::CloudFront::OriginRequestPolicy", props,
                             "OriginRequestPolicyConfig", logical_id, stack_name)


def _cf_origin_request_policy_update(physical_id, old_props, new_props, stack_name,
                                     logical_id=None):
    return _cf_policy_update(_cf._origin_request_policies, _cf._ORP_SPEC["parse"],
                             "AWS::CloudFront::OriginRequestPolicy",
                             _cf_origin_request_policy_create,
                             physical_id, new_props, "OriginRequestPolicyConfig",
                             logical_id, stack_name)


def _cf_origin_request_policy_delete(physical_id, props):
    _cf._origin_request_policies.pop(physical_id, None)


def _cf_response_headers_policy_create(logical_id, props, stack_name):
    return _cf_policy_create(_cf._response_headers_policies, _cf._RHP_SPEC["parse"],
                             "AWS::CloudFront::ResponseHeadersPolicy", props,
                             "ResponseHeadersPolicyConfig", logical_id, stack_name)


def _cf_response_headers_policy_update(physical_id, old_props, new_props, stack_name,
                                       logical_id=None):
    return _cf_policy_update(_cf._response_headers_policies, _cf._RHP_SPEC["parse"],
                             "AWS::CloudFront::ResponseHeadersPolicy",
                             _cf_response_headers_policy_create,
                             physical_id, new_props, "ResponseHeadersPolicyConfig",
                             logical_id, stack_name)


def _cf_response_headers_policy_delete(physical_id, props):
    _cf._response_headers_policies.pop(physical_id, None)


def _cf_oac_record_fields(cfg, name):
    """The OAC record fields an OriginAccessControlConfig carries.

    The reference marks every field but Description "Required: Yes"; the
    fallbacks here are MiniStack's own, for a template that leaves one out.
    They live in one place so that a create and an update of the same template
    cannot come to disagree about what an absent field means.
    """
    return {
        "Name": name,
        "Description": cfg.get("Description", ""),
        "OriginAccessControlOriginType": cfg.get("OriginAccessControlOriginType", "s3"),
        "SigningBehavior": cfg.get("SigningBehavior", "always"),
        "SigningProtocol": cfg.get("SigningProtocol", "sigv4"),
    }


def _cf_oac_create(logical_id, props, stack_name):
    cfg = dict(props.get("OriginAccessControlConfig") or {})
    name = cfg.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    for existing in _cf._oacs.values():
        if existing.get("Name") == name:
            return existing["Id"], {"Id": existing["Id"]}
    oac_id = _cf._dist_id()
    _cf._oacs[oac_id] = {
        "Id": oac_id,
        **_cf_oac_record_fields(cfg, name),
        "ETag": new_uuid(),
    }
    return oac_id, {"Id": oac_id}


def _cf_oac_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an origin access control in place.

    The reference marks OriginAccessControlConfig and all five fields under it
    "Update requires: No interruption" — `Name` included, which UpdateOriginAccessControl
    also accepts — so the OAC keeps the Id a distribution's origin refers to.
    The record is rebuilt through the same `_cf_oac_record_fields` the create
    handler uses, so a property the template drops reverts to its create default.
    """
    record = _cf._oacs.get(physical_id)
    if record is None:
        # Deleted through the API between updates; converge by creating it again.
        return _cf_oac_create(logical_id or physical_id, new_props, stack_name)
    cfg = dict(new_props.get("OriginAccessControlConfig") or {})
    name = cfg.get("Name") or _physical_name(stack_name, logical_id or physical_id,
                                             max_len=64)
    _cf_refuse_taken_name(_cf._oacs, physical_id, name,
                          "AWS::CloudFront::OriginAccessControl",
                          lambda existing: existing.get("Name"))
    record.update(_cf_oac_record_fields(cfg, name))
    record["ETag"] = new_uuid()
    return physical_id, {"Id": physical_id}


def _cf_oac_delete(physical_id, props):
    _cf._oacs.pop(physical_id, None)


def _cf_function_live_body(cfg, code):
    """The snapshot PublishFunction freezes for the LIVE stage."""
    return {
        "comment": cfg["comment"],
        "runtime": cfg["runtime"],
        "kvs_arns": list(cfg["kvs_arns"]),
        "code": code,
    }


def _cf_function_tags(name, props):
    """`Tags` on the type is an array of Tag and is "No interruption" on an
    update, so the template's list replaces whatever the function carried."""
    tags = [
        {"Key": str(t.get("Key", "")), "Value": str(t.get("Value", ""))}
        for t in (props.get("Tags") or [])
        if isinstance(t, dict) and t.get("Key")
    ]
    arn = _cf._func_arn(name)
    if tags:
        _cf._tags[arn] = tags
    else:
        _cf._tags.pop(arn, None)


def _cf_function_body(name, props):
    """The FunctionConfig, source and AutoPublish flag a template carries."""
    cfg_el = _cf_props_to_element("FunctionConfig", props.get("FunctionConfig") or {})
    cfg, err = _cf._cf_parse_function_config(cfg_el)
    if err is not None:
        raise ValueError(f"AWS::CloudFront::Function {name}: FunctionConfig is not valid")

    # CFN carries the source verbatim; the API takes it base64-encoded.
    code = props.get("FunctionCode") or ""
    if isinstance(code, str):
        code = code.encode("utf-8")

    # "By default, when you create a function, it's in the DEVELOPMENT stage"
    # (AWS::CloudFront::Function reference) — publishing to LIVE happens only
    # when the template sets AutoPublish to true, which CDK emits explicitly.
    auto_publish = props.get("AutoPublish", False)
    if isinstance(auto_publish, str):
        auto_publish = auto_publish.lower() == "true"
    return cfg, code, auto_publish


def _cf_function_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    if name in _cf._functions:
        # CreateFunction answers FunctionAlreadyExists; a stack must not write
        # over a function it does not own, on a create or on a rename.
        raise ValueError(f"AWS::CloudFront::Function: {name} already exists")
    cfg, code, auto_publish = _cf_function_body(name, props)

    now = now_iso()
    dev_etag = new_uuid()

    _cf._functions[name] = {
        "name": name,
        "arn": _cf._func_arn(name),
        "comment": cfg["comment"],
        "runtime": cfg["runtime"],
        "kvs_arns": cfg["kvs_arns"],
        "code": code,
        "created": now,
        "last_modified_dev": now,
        "last_modified_live": now if auto_publish else None,
        "dev_etag": dev_etag,
        "live_etag": new_uuid() if auto_publish else None,
        "live_body": _cf_function_live_body(cfg, code) if auto_publish else None,
    }
    _cf_function_tags(name, props)
    # The reference lists only FunctionARN and FunctionMetadata.FunctionARN as
    # GetAtt attributes — no Stage.
    arn = _cf._func_arn(name)
    return name, {"FunctionARN": arn, "FunctionMetadata.FunctionARN": arn}


def _cf_function_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a CloudFront function in place.

    `Name` is the type's one "Update requires: Replacement" property; AutoPublish,
    FunctionCode, FunctionConfig, FunctionMetadata and Tags are "No interruption".
    A renamed function is therefore created under the new name and the old one
    removed, while everything else keeps the physical id — the function name,
    which is what its ARN is built from — and its creation time.

    The new source lands in DEVELOPMENT and the published body keeps serving
    LIVE, as UpdateFunction does ("The changes are made only to the version of
    the function that is in the DEVELOPMENT stage"). `AutoPublish: true`
    republishes right after, which is what the reference means by "updating the
    AWS::CloudFront::Function resource with the AutoPublish property set to
    true".
    """
    name = new_props.get("Name") or _physical_name(stack_name,
                                                   logical_id or physical_id, max_len=64)
    record = _cf._functions.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, record.get("name") if record else None,
        _cf_function_create, _cf_function_delete,
    )
    if replaced is not None:
        return replaced

    cfg, code, auto_publish = _cf_function_body(name, new_props)
    now = now_iso()
    record["comment"] = cfg["comment"]
    record["runtime"] = cfg["runtime"]
    record["kvs_arns"] = cfg["kvs_arns"]
    record["code"] = code
    record["last_modified_dev"] = now
    record["dev_etag"] = new_uuid()
    if auto_publish:
        record["last_modified_live"] = now
        record["live_etag"] = new_uuid()
        record["live_body"] = _cf_function_live_body(cfg, code)
    _cf_function_tags(name, new_props)
    arn = _cf._func_arn(name)
    return physical_id, {"FunctionARN": arn, "FunctionMetadata.FunctionARN": arn}


def _cf_function_delete(physical_id, props):
    _cf._functions.pop(physical_id, None)
    _cf._tags.pop(_cf._func_arn(physical_id), None)


# ===========================================================================
# Resource Provisioner Framework
# ===========================================================================

def _provision_resource(resource_type: str, logical_id: str, props: dict,
                        stack_name: str) -> tuple:
    """Provision a resource. Returns (physical_id, attributes)."""
    handler = _RESOURCE_HANDLERS.get(resource_type)
    if handler and "create" in handler:
        return handler["create"](logical_id, props, stack_name)
    # Custom resource types (Custom::* handled here; AWS::CloudFormation::CustomResource goes through handler)
    if resource_type.startswith("Custom::"):
        return _custom_resource_create(logical_id, props, stack_name, resource_type)
    # CloudFormation internal types are no-ops
    if resource_type.startswith("AWS::CloudFormation::"):
        logger.warning(
            "CloudFormation type %s (%s) has no provisioner -- recorded as a "
            "no-op placeholder, nothing is created", resource_type, logical_id)
        noop_id = f"{stack_name}-{logical_id}-noop-{new_uuid()[:8]}"
        return noop_id, {}
    raise ValueError(f"Unsupported resource type: {resource_type}")


def _import_resource(resource_type: str, identifier: dict) -> tuple:
    """Adopt an existing resource by its ResourceIdentifier. Returns (physical_id, attributes)."""
    return _RESOURCE_HANDLERS[resource_type]["import"](identifier)


def _snapshot_id(physical_id: str) -> str:
    """Name for a `DeletionPolicy: Snapshot` snapshot. AWS generates one too;
    its format is not documented, so this is the emulator's."""
    return f"{physical_id}-final-snapshot"


def _snapshot_resource(resource_type: str, physical_id: str, props: dict) -> None:
    """Snapshot a resource before its stack deletes it. A type that does not
    support snapshots has no handler, and `Snapshot` is a plain delete there."""
    handler = _RESOURCE_HANDLERS.get(resource_type)
    if handler and "snapshot" in handler:
        handler["snapshot"](physical_id, props)


def _delete_resource(resource_type: str, physical_id: str, props: dict,
                     stack_name: str | None = None, logical_id: str | None = None):
    """Delete a provisioned resource."""
    handler = _RESOURCE_HANDLERS.get(resource_type)
    if handler and "delete" in handler:
        if handler.get("delete_with_logical_id"):
            handler["delete"](physical_id, props, logical_id)
        else:
            handler["delete"](physical_id, props)
        return
    # Custom resource types
    if resource_type.startswith("Custom::") or resource_type == "AWS::CloudFormation::CustomResource":
        _custom_resource_delete(
            physical_id, props,
            stack_name=stack_name, logical_id=logical_id,
            resource_type=resource_type,
        )
        return
    # CloudFormation internal types went through the no-op branch of
    # _provision_resource, so there is nothing real to delete. (The registered
    # internal types carry their own explicit no-op delete handlers above.)
    if resource_type.startswith("AWS::CloudFormation::"):
        logger.info("CloudFormation internal type %s for %s -- noop", resource_type, physical_id)
        return
    # Anything else was genuinely provisioned — a create handler ran for it, or
    # _provision_resource would have refused the type — so a missing delete
    # handler means the resource leaks. Fail the delete instead of logging a
    # warning nobody sees.
    raise ValueError(f"No delete handler for resource type {resource_type} (id={physical_id})")


def _requires_replacement_dynamodb(old_props, new_props):
    """AWS::DynamoDB::Table requires replacement when an existing attribute's
    type changes (AWS docs: "Changing the type of an existing
    AttributeDefinition requires replacement of the table")."""
    old_types = {
        a.get("AttributeName"): a.get("AttributeType")
        for a in old_props.get("AttributeDefinitions", [])
        if isinstance(a, dict) and a.get("AttributeName")
    }
    for a in new_props.get("AttributeDefinitions", []):
        if not isinstance(a, dict):
            continue
        name = a.get("AttributeName")
        if name in old_types and old_types[name] != a.get("AttributeType"):
            return True
    return False


def _requires_replacement_sfn(old_props, new_props):
    """AWS::StepFunctions::StateMachine requires replacement when
    StateMachineType changes (the resource reference marks the property
    "Update requires: Replacement")."""
    return (old_props.get("StateMachineType", "STANDARD")
            != new_props.get("StateMachineType", "STANDARD"))


def _requires_replacement_cognito_user_pool_group(old_props, new_props):
    """AWS::Cognito::UserPoolGroup requires replacement when UserPoolId
    changes (the resource reference marks the property "Update requires:
    Replacement")."""
    return old_props.get("UserPoolId") != new_props.get("UserPoolId")


def _requires_replacement_cognito_resource_server(old_props, new_props):
    """AWS::Cognito::UserPoolResourceServer requires replacement when
    UserPoolId changes (the resource reference marks the property "Update
    requires: Replacement"). Identifier is "Replacement" as well, but it is
    also the physical name, so a change to it is a replacement under a new
    name, which the custom-name guard does not block; only the pool move is
    a replacement under an unchanged name."""
    return old_props.get("UserPoolId") != new_props.get("UserPoolId")


# The SourceParameters members of AWS::Pipes::Pipe that are create-only.
_PIPES_SOURCE_CREATE_ONLY = {
    "DynamoDBStreamParameters": ("StartingPosition",),
    "KinesisStreamParameters": ("StartingPosition", "StartingPositionTimestamp"),
    "ActiveMQBrokerParameters": ("QueueName",),
    "RabbitMQBrokerParameters": ("QueueName", "VirtualHost"),
    "ManagedStreamingKafkaParameters": ("TopicName", "StartingPosition", "ConsumerGroupID"),
    "SelfManagedKafkaParameters": (
        "TopicName", "StartingPosition", "AdditionalBootstrapServers", "ConsumerGroupID",
    ),
}


def _requires_replacement_pipes(old_props, new_props):
    """Whether Source or a create-only SourceParameters member changed."""
    if old_props.get("Source") != new_props.get("Source"):
        return True
    old_params = old_props.get("SourceParameters") or {}
    new_params = new_props.get("SourceParameters") or {}
    return any(
        (old_params.get(group) or {}).get(member) != (new_params.get(group) or {}).get(member)
        for group, members in _PIPES_SOURCE_CREATE_ONLY.items() for member in members
    )


# Resource types that carry a user-supplied physical name AND can require
# replacement. Real CloudFormation refuses an update that would replace a
# custom-named resource (you must rename it first), so MiniStack must fail the
# update instead of silently executing the replacement and destroying data
# (issue #1433).
# An ``exists`` entry is not refused up front: the replacement's create fails on the name.
_CUSTOM_NAME_REPLACEMENT = {
    "AWS::DynamoDB::Table": {
        "name": "TableName",
        "requires_replacement": _requires_replacement_dynamodb,
    },
    "AWS::StepFunctions::StateMachine": {
        "name": "StateMachineName",
        "requires_replacement": _requires_replacement_sfn,
    },
    "AWS::Cognito::UserPoolGroup": {
        "name": "GroupName",
        "requires_replacement": _requires_replacement_cognito_user_pool_group,
    },
    "AWS::Cognito::UserPoolResourceServer": {
        # Identifier is the physical id of the resource server and the prefix
        # of every scope string it vends, so it is always a custom name.
        "name": "Identifier",
        "requires_replacement": _requires_replacement_cognito_resource_server,
    },
    # Domain is required, so a pool move under the same Domain fails on the
    # name, as the replacement's CreateUserPoolDomain does.
    "AWS::Cognito::UserPoolDomain": {"name": "Domain", "exists": "Domain already exists"},
    "AWS::Events::Archive": {"name": "ArchiveName"},
    # A replacement under a kept name fails in the Budgets handler (AWS capture).
    "AWS::Budgets::Budget": {
        "name": ["Budget", "BudgetName"],
        "exists": ('Resource handler returned message: "A budget or resource with the same name but a '
                   'different internalId already exists. (Service: Budgets, Status Code: 400, '
                   'Request ID: {request_id}) (SDK Attempt Count: 1)" '
                   "(RequestToken: {request_token}, HandlerErrorCode: AlreadyExists)"),
    },
    "AWS::Pipes::Pipe": {
        "name": "Name",
        "requires_replacement": _requires_replacement_pipes,
    },
    "AWS::IoT::ThingGroup": {
        "name": "ThingGroupName",
        "requires_replacement": lambda old, new: old.get("ParentGroupName") != new.get("ParentGroupName"),
    },
    # Measured on an account: a ThingTypeDescription or SearchableAttributes
    # change under an explicit, unchanged ThingTypeName fails the update with
    # the custom-named-resource sentence, while an Mqtt5Configuration change
    # updates in place ("After a thing type is created, you can only update
    # Mqtt5Configuration").
    "AWS::IoT::ThingType": {
        "name": "ThingTypeName",
        "requires_replacement": lambda old, new: any(
            (old.get("ThingTypeProperties") or {}).get(p)
            != (new.get("ThingTypeProperties") or {}).get(p)
            for p in ("ThingTypeDescription", "SearchableAttributes")
        ),
    },
    "AWS::IoT::DomainConfiguration": {"name": "DomainConfigurationName"},
    "AWS::KinesisAnalyticsV2::Application": {"name": "ApplicationName"},
    # BackupVaultName is required, so every vault is custom-named. Measured on
    # an account: adding EncryptionKeyArn fails with the refusal sentence.
    "AWS::Backup::BackupVault": {
        "name": "BackupVaultName",
        "requires_replacement": lambda old, new: (
            old.get("EncryptionKeyArn", "") != new.get("EncryptionKeyArn", "")
        ),
    },
    # KmsKeyId is "Update requires: Replacement" in the resource reference.
    "AWS::Location::Tracker": {
        "name": "TrackerName",
        "requires_replacement": lambda old, new: old.get("KmsKeyId") != new.get("KmsKeyId"),
    },
    # Every property of these two types is create-only.
    "AWS::S3::MultiRegionAccessPoint": {
        "name": "Name",
        "requires_replacement": lambda old, new: old != new,
    },
    "AWS::AutoScaling::LaunchConfiguration": {
        "name": "LaunchConfigurationName",
        "requires_replacement": lambda old, new: old != new,
    },
    "AWS::S3::AccessPoint": {
        "name": "Name",
        "requires_replacement": lambda old, new: any(
            old.get(p) != new.get(p) for p in ("Bucket", "BucketAccountId", "Name", "VpcConfiguration")),
    },
    "AWS::IAM::InstanceProfile": {
        "name": "InstanceProfileName",
        "requires_replacement": lambda old, new: old.get("Path", "/") != new.get("Path", "/"),
    },
    "AWS::IAM::Role": {"name": "RoleName"},
    "AWS::IAM::User": {"name": "UserName"},
    "AWS::IAM::ManagedPolicy": {
        "name": "ManagedPolicyName",
        "exists": "A policy called {name} already exists. Duplicate names are not allowed.",
    },
    "AWS::ECR::Repository": {"name": "RepositoryName"},
    "AWS::ECR::RepositoryCreationTemplate": {"name": "Prefix"},
    "AWS::ECR::PullThroughCacheRule": {
        "name": "EcrRepositoryPrefix",
        "requires_replacement": lambda old, new: old != new,
    },
    "AWS::IoT::ProvisioningTemplate": {
        "name": "TemplateName",
        "requires_replacement": lambda old, new: (
            old.get("TemplateType", "FLEET_PROVISIONING")
            != new.get("TemplateType", "FLEET_PROVISIONING")
        ),
    },
    "AWS::IoT::JobTemplate": {"name": "JobTemplateId"},
    # DurableConfig is "Update requires: Replacement"; its members update in place.
    "AWS::Lambda::Function": {
        "name": "FunctionName",
        "requires_replacement": lambda old, new: bool(old.get("DurableConfig")) != bool(new.get("DurableConfig")),
    },
    "AWS::SQS::Queue": {
        "name": "QueueName",
        "exists": "Queue creation failed because the queue already exists",
    },
    "AWS::SNS::Topic": {
        "name": "TopicName",
        "exists": "Topic creation failed because the topic already exists",
    },
    # A permission's identity is StatementId + ProfileName.
    "AWS::Signer::SigningProfile": {"name": "ProfileName"},
    "AWS::Signer::ProfilePermission": {"name": ("StatementId", "ProfileName")},
    # "If you specify a name, you cannot perform updates that require
    # replacement of this resource, but you can perform other updates"
    # (aws-resource-elasticloadbalancingv2-loadbalancer), which is this rule
    # written out on the type's own page. Scheme and Type are its two
    # replacing properties.
    "AWS::ElasticLoadBalancingV2::LoadBalancer": {
        "name": "Name",
        "requires_replacement": lambda old, new: (
            old.get("Scheme", "internet-facing") != new.get("Scheme", "internet-facing")
            or old.get("Type", "application") != new.get("Type", "application")
        ),
    },
    # A target group name "must be unique per region per account"; Port,
    # Protocol, ProtocolVersion, TargetType, VpcId and IpAddressType are
    # "Update requires: Replacement".
    "AWS::ElasticLoadBalancingV2::TargetGroup": {
        "name": "Name",
        "requires_replacement": lambda old, new: any(
            old.get(p) != new.get(p) for p in (
                "Port", "Protocol", "ProtocolVersion", "TargetType", "VpcId",
                "IpAddressType",
            )
        ),
    },
    # A web ACL name is unique per scope per account and cannot be changed
    # after creation; Scope is the other replacing property.
    "AWS::WAFv2::WebACL": {
        "name": "Name",
        "requires_replacement": lambda old, new: (
            old.get("Scope", "REGIONAL") != new.get("Scope", "REGIONAL")
        ),
    },
    "AWS::WAFv2::IPSet": {
        "name": "Name",
        "requires_replacement": lambda old, new: (
            old.get("Scope", "REGIONAL") != new.get("Scope", "REGIONAL")
        ),
    },
    "AWS::EKS::Cluster": {
        "name": "Name",
        "requires_replacement": lambda old, new: (
            _eks_cluster_create_only(old) != _eks_cluster_create_only(new)
        ),
    },
    # "Update requires: Replacement" in the template reference, the name
    # itself aside.
    "AWS::ElastiCache::CacheCluster": {
        "name": "ClusterName",
        "requires_replacement": lambda old, new: _ec_cluster_requires_replacement(old, new),
    },
    "AWS::ElastiCache::ReplicationGroup": {
        "name": "ReplicationGroupId",
        "requires_replacement": lambda old, new: _ec_rg_requires_replacement(old, new),
    },
    "AWS::ElastiCache::User": {
        "name": "UserId",
        "requires_replacement": lambda old, new: old.get("UserName") != new.get("UserName"),
    },
    # The schemas' createOnlyProperties, plus Engine: only conditionally
    # create-only there, yet a change of engine replaces the resource.
    "AWS::RDS::DBCluster": {
        "name": "DBClusterIdentifier",
        "requires_replacement": lambda old, new: any(
            old.get(p) != new.get(p) for p in _RDS_DB_CLUSTER_CREATE_ONLY + ("Engine",)),
    },
    "AWS::RDS::DBInstance": {
        "name": "DBInstanceIdentifier",
        "requires_replacement": lambda old, new: any(
            old.get(p) != new.get(p) for p in _RDS_DB_INSTANCE_CREATE_ONLY + ("Engine",)),
    },
    "AWS::RDS::DBParameterGroup": {"name": "DBParameterGroupName"},
    "AWS::RDS::DBClusterParameterGroup": {"name": "DBClusterParameterGroupName"},
    "AWS::DocDB::DBCluster": {"name": "DBClusterIdentifier"},
    "AWS::DocDB::DBInstance": {"name": "DBInstanceIdentifier"},
    "AWS::DocDB::DBSubnetGroup": {"name": "DBSubnetGroupName"},
    "AWS::DocDB::DBClusterParameterGroup": {"name": "Name"},
    # Type and WorkflowName are "Update requires: Replacement" in the
    # aws-resource-glue-trigger reference.
    "AWS::Glue::Trigger": {
        "name": "Name",
        "requires_replacement": lambda old, new: (
            old.get("Type") != new.get("Type")
            or old.get("WorkflowName", "") != new.get("WorkflowName", "")
        ),
    },
}


def _custom_named_replacement_error(resource_type, old_props, new_props,
                                    physical_id=None):
    """Return the real-AWS error when a stack update would replace a
    custom-named resource, else None.

    Only an explicit, unchanged physical name is blocked: renaming is AWS's
    sanctioned escape hatch (the replacement proceeds under the new name), and
    an auto-generated name can always be replaced.
    """
    name = _kept_custom_name(resource_type, old_props, new_props)
    if not name or "exists" in _CUSTOM_NAME_REPLACEMENT[resource_type]:
        return None
    if _requires_replacement(resource_type, old_props, new_props):
        return (
            "CloudFormation cannot update a stack when a custom-named resource "
            f"requires replacing. Rename {physical_id or name} and update "
            "the stack again."
        )
    return None


def _nested_get(props, path):
    for key in path:
        props = props.get(key) if isinstance(props, dict) else None
    return props


def _kept_custom_name(resource_type, old_props, new_props):
    """The explicit name (or tuple of names) an update keeps unchanged, else None."""
    spec = _CUSTOM_NAME_REPLACEMENT.get(resource_type)
    if not spec:
        return None
    if isinstance(spec["name"], list):
        # The name sits inside a nested property: a path of keys.
        old_name, new_name = (_nested_get(props, spec["name"]) for props in (old_props, new_props))
        return old_name if old_name and old_name == new_name else None
    if isinstance(spec["name"], tuple):
        names = [old_props.get(p) for p in spec["name"]]
        kept = all(names) and names == [new_props.get(p) for p in spec["name"]]
        return "|".join(str(n) for n in names) if kept else None
    name = old_props.get(spec["name"])
    return name if name and name == new_props.get(spec["name"]) else None


def _requires_replacement(resource_type, old_props, new_props):
    """Whether a create-only property or an entry's extra predicate changed."""
    extra = _CUSTOM_NAME_REPLACEMENT.get(resource_type, {}).get("requires_replacement")
    return (_replacing_change(resource_type, old_props, new_props)
            or bool(extra and extra(old_props, new_props)))


# Set by the stack engine around an update whose resource carries
# ``UpdateReplacePolicy: Retain`` (or ``RetainExceptOnCreate``): a handler that
# replaces the resource must then leave the predecessor in place; the engine
# records the DELETE_SKIPPED event.
_RETAIN_REPLACED = contextvars.ContextVar("cfn_retain_replaced", default=False)
# Set by the stack engine to a list around an update handler: a predecessor
# delete is then queued there and run in the cleanup phase after the update
# succeeds, so a rollback still finds the old resource. Unset (None), the
# delete runs at once.
_DEFERRED_PREDECESSOR_DELETES = contextvars.ContextVar(
    "cfn_deferred_predecessor_deletes", default=None)
# The DeletionPolicy / UpdateReplacePolicy values that keep a resource; the
# engine reads the same tuple for the cleanup phase and the stack delete.
# Snapshot is not among them: the emulator takes no snapshots, so a Snapshot
# resource is deleted like a Delete one.
_RETAINING_POLICIES = ("Retain", "RetainExceptOnCreate")


def _rename_replacement(physical_id, old_props, new_props, stack_name, logical_id,
                        declared_name, current_name, create_fn, delete_fn,
                        delete_when_id_unchanged=False):
    """Shared prologue for the name-keyed update handlers: when the resource
    record is gone (current_name is None) or its create-only name property
    changed, the update is a replacement — create the new resource first, then
    delete the old one, in CloudFormation's replacement order (unless the
    resource's UpdateReplacePolicy retains it). Returns the create result, or
    None when the update can proceed in place.

    The predecessor is normally left alone when the create returns the same
    physical id, because then it IS the predecessor. A type whose physical id
    does not carry its whole identity (a subscription filter keyed by group
    and name, a resource server keyed by pool and identifier) replaces under
    an unchanged id and has to delete the old record itself: those pass
    ``delete_when_id_unchanged``.
    """
    if current_name is not None and declared_name == current_name:
        return None
    created = create_fn(logical_id or physical_id, new_props, stack_name)
    replaced = created[0] != physical_id or delete_when_id_unchanged
    if current_name is not None and replaced:
        # Through the shared helper, so the retaining policy has one reader:
        # a second copy of the check here is the drift _delete_predecessor
        # exists to prevent.
        _delete_predecessor(delete_fn, physical_id, old_props)
    return created


def _delete_predecessor(delete_fn, *args, **kwargs):
    """Delete the resource a handler-side replacement has just superseded,
    unless the template retains it (an UpdateReplacePolicy in the engine's
    retaining set): the engine then records the DELETE_SKIPPED event and the
    predecessor stays, as on AWS. Every update handler that creates the
    replacement itself removes the old resource through this, so the policy
    cannot be forgotten at one site.
    """
    if _RETAIN_REPLACED.get():
        return
    deferred = _DEFERRED_PREDECESSOR_DELETES.get()
    if deferred is not None:
        deferred.append((delete_fn, args, kwargs))
        return
    delete_fn(*args, **kwargs)


def _seeded_create(create_fn, logical_id, props, stack_name):
    """Create a handler's replacement under a new generated name."""
    _NAME_SEED.set(new_uuid()[:8])
    return create_fn(logical_id, props, stack_name)


def _replace_resource(resource_type, physical_id, old_props, new_props,
                      stack_name, logical_id):
    """Create the resource anew under a new generated name."""
    name = _kept_custom_name(resource_type, old_props, new_props)
    if name:
        raise ValueError(_CUSTOM_NAME_REPLACEMENT[resource_type]["exists"].format(
            name=name, request_id=new_uuid(), request_token=new_uuid()))
    # Not reset: the caller keeps the seed on the resource record.
    _NAME_SEED.set(new_uuid()[:8])
    created = _provision_resource(resource_type, logical_id or physical_id,
                                  new_props, stack_name)
    # A stack deletes the predecessor in its cleanup phase; a nested stack has none.
    if created[0] != physical_id and _DEFERRED_PREDECESSOR_DELETES.get() is None:
        _delete_predecessor(_delete_resource, resource_type, physical_id,
                            old_props, stack_name, logical_id)
    return created


def _update_resource(resource_type: str, physical_id: str, old_props: dict,
                     new_props: dict, stack_name: str,
                     logical_id: str | None = None,
                     old_attrs: dict | None = None) -> tuple:
    """Update a provisioned resource in place when the type provides an ``update``
    handler. Falls back to ``create`` (which provisioners are expected to
    implement idempotently) when no explicit update handler is registered.
    Returns (physical_id, attributes).
    """
    if old_props == new_props:
        # Nothing about this resource actually changed — real CloudFormation
        # doesn't touch a resource at all in this case. Matters most for
        # types with no update handler (see the create-fallback below):
        # without this, every such resource was re-provisioned on *every*
        # stack update regardless of whether anything about it changed, and
        # a create that isn't perfectly idempotent (most aren't, once a
        # property actually needs a fresh value like DynamoDB's TableId, or
        # simply forgets to guard against re-creating its own prior name,
        # like EventBus once did) silently produced a new, empty resource
        # under a new identity — orphaning the real one, which anything
        # still referencing it via Ref/Fn::GetAtt would then pick up the
        # instant it was reprocessed later in the same update.
        return physical_id, old_attrs or {}
    handler = _RESOURCE_HANDLERS.get(resource_type)
    tag_spec = _STACK_TAG_PROPERTY.get(resource_type)
    if tag_spec and not (handler and "update" in handler):
        # Only the tag property differs (a stack-tag change reaches every
        # tagged resource): without an update handler the fallback below
        # would re-create the resource under a new physical id. The tags
        # stay as they are rather than that.
        tag_prop = tag_spec[0]
        if ({k: v for k, v in old_props.items() if k != tag_prop}
                == {k: v for k, v in new_props.items() if k != tag_prop}):
            logger.debug("Tag-only change on %s %s ignored: no update handler",
                         resource_type, physical_id)
            return physical_id, old_attrs or {}
    replacement_error = _custom_named_replacement_error(
        resource_type, old_props, new_props, physical_id
    )
    if replacement_error:
        raise ValueError(replacement_error)
    if _replacing_change(resource_type, old_props, new_props):
        return _replace_resource(resource_type, physical_id, old_props,
                                 new_props, stack_name, logical_id)
    if handler and "update" in handler:
        if handler.get("update_with_logical_id"):
            return handler["update"](
                physical_id, old_props, new_props, stack_name, logical_id
            )
        return handler["update"](physical_id, old_props, new_props, stack_name)
    # Custom resource types
    if resource_type.startswith("Custom::") or resource_type == "AWS::CloudFormation::CustomResource":
        return _custom_resource_update(
            physical_id, old_props, new_props, stack_name,
            logical_id=logical_id,
            resource_type=resource_type,
        )
    # No update handler — fall through to create, passing the *logical* id
    # (not physical_id, unused here) so a name-less resource's create call
    # derives the same _physical_name() it did originally: same
    # (stack_name, logical_id) in, same deterministic name out. Most
    # resource types make their create idempotent on that stable name;
    # real CloudFormation never presents a fresh physical id this way.
    return _provision_resource(resource_type, logical_id or physical_id, new_props, stack_name)


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def _cfn_bool(value) -> bool:
    """A template boolean, which YAML can carry as the string "false"."""
    return str(value).lower() == "true"


def _tag_map(tags) -> dict:
    """The ``{Key: Value}`` view of a CloudFormation ``Tags`` property; a map
    (the shape SSM and API Gateway v2 use) passes through."""
    if isinstance(tags, dict):
        return {str(k): str(v) for k, v in tags.items()}
    return {
        str(t["Key"]): str(t.get("Value", ""))
        for t in (tags or [])
        if isinstance(t, dict) and "Key" in t
    }


def _reconcile_tag_map(store: dict, old_props: dict, new_props: dict,
                       prop: str = "Tags") -> None:
    """Apply a tag property change to a service's ``{key: value}`` tag
    store: keys the template dropped are removed, the rest set. Tags added
    through the service's own tagging API stay untouched, as on AWS."""
    old_tags = _tag_map(old_props.get(prop))
    new_tags = _tag_map(new_props.get(prop))
    if old_tags == new_tags:
        return
    for key in old_tags.keys() - new_tags.keys():
        store.pop(key, None)
    store.update(new_tags)


def _reconcile_tag_list(store: list, old_props: dict, new_props: dict,
                        key: str = "Key", value: str = "Value",
                        prop: str = "Tags") -> None:
    """The list-store twin of ``_reconcile_tag_map``: entries the template
    dropped are removed, the new ones set, entries from elsewhere kept. The
    list is changed in place; ``key``/``value`` name the entry fields and
    ``prop`` the template property that carries the tags."""
    old_tags = _tag_map(old_props.get(prop))
    new_tags = _tag_map(new_props.get(prop))
    if old_tags == new_tags:
        return
    store[:] = [
        t for t in store
        if t.get(key) not in old_tags and t.get(key) not in new_tags
    ] + [{key: k, value: v} for k, v in new_tags.items()]


# The types whose provisioner stores a tag property, with that property's name
# and shape. Stack-level tags and the three ``aws:cloudformation:`` tags are
# merged into the property before the resource is created or updated; a type
# outside this table has no tag store to merge them into.
_STACK_TAG_PROPERTY: dict[str, tuple[str, str]] = {
    "AWS::ApiGateway::ApiKey": ("Tags", "list"),
    "AWS::ApiGateway::DomainName": ("Tags", "list"),
    "AWS::ApiGateway::RestApi": ("Tags", "list"),
    "AWS::ApiGateway::Stage": ("Tags", "list"),
    "AWS::ApiGateway::UsagePlan": ("Tags", "list"),
    "AWS::ApiGatewayV2::Api": ("Tags", "map"),
    "AWS::ApiGatewayV2::Stage": ("Tags", "map"),
    "AWS::ApiGatewayV2::DomainName": ("Tags", "map"),
    "AWS::AppConfig::Application": ("Tags", "list"),
    "AWS::AppConfig::ConfigurationProfile": ("Tags", "list"),
    "AWS::AppConfig::Deployment": ("Tags", "list"),
    "AWS::AppConfig::DeploymentStrategy": ("Tags", "list"),
    "AWS::AppConfig::Environment": ("Tags", "list"),
    "AWS::AppSync::GraphQLApi": ("Tags", "list"),
    "AWS::AutoScaling::AutoScalingGroup": ("Tags", "list"),
    "AWS::Backup::BackupPlan": ("BackupPlanTags", "map"),
    "AWS::Backup::BackupVault": ("BackupVaultTags", "map"),
    "AWS::CertificateManager::Certificate": ("Tags", "list"),
    "AWS::CloudFormation::Stack": ("Tags", "list"),
    "AWS::CloudFront::Distribution": ("Tags", "list"),
    "AWS::CloudWatch::Alarm": ("Tags", "list"),
    "AWS::CodeBuild::Project": ("Tags", "list"),
    "AWS::Cognito::IdentityPool": ("IdentityPoolTags", "map"),
    "AWS::Cognito::UserPool": ("UserPoolTags", "map"),
    "AWS::DynamoDB::Table": ("Tags", "list"),
    "AWS::EC2::InternetGateway": ("Tags", "list"),
    "AWS::EC2::RouteTable": ("Tags", "list"),
    "AWS::EC2::SecurityGroup": ("Tags", "list"),
    "AWS::EC2::Subnet": ("Tags", "list"),
    "AWS::EC2::VPC": ("Tags", "list"),
    "AWS::EC2::VPCEndpoint": ("Tags", "list"),
    "AWS::ECR::Repository": ("Tags", "list"),
    "AWS::ECS::Cluster": ("Tags", "list"),
    "AWS::ECS::Service": ("Tags", "list"),
    "AWS::EFS::AccessPoint": ("AccessPointTags", "list"),
    "AWS::EFS::FileSystem": ("FileSystemTags", "list"),
    "AWS::EKS::Cluster": ("Tags", "list"),
    "AWS::EKS::Nodegroup": ("Tags", "map"),
    "AWS::ElasticLoadBalancingV2::Listener": ("Tags", "list"),
    "AWS::ElasticLoadBalancingV2::LoadBalancer": ("Tags", "list"),
    "AWS::ElasticLoadBalancingV2::TargetGroup": ("Tags", "list"),
    "AWS::Events::EventBus": ("Tags", "list"),
    "AWS::IAM::Role": ("Tags", "list"),
    "AWS::IAM::User": ("Tags", "list"),
    "AWS::IoT::CACertificate": ("Tags", "list"),
    "AWS::IoT::Policy": ("Tags", "list"),
    "AWS::IoT::ProvisioningTemplate": ("Tags", "list"),
    "AWS::IoT::ThingGroup": ("Tags", "list"),
    "AWS::IoT::ThingType": ("Tags", "list"),
    "AWS::IoT::TopicRule": ("Tags", "list"),
    "AWS::KMS::Key": ("Tags", "list"),
    "AWS::Kinesis::Stream": ("Tags", "list"),
    "AWS::KinesisAnalyticsV2::Application": ("Tags", "list"),
    "AWS::Lambda::Function": ("Tags", "list"),
    "AWS::Location::Tracker": ("Tags", "list"),
    "AWS::Logs::LogGroup": ("Tags", "list"),
    "AWS::OpenSearchService::Domain": ("Tags", "list"),
    "AWS::RDS::DBInstance": ("Tags", "list"),
    "AWS::RDS::DBClusterParameterGroup": ("Tags", "list"),
    "AWS::RDS::DBParameterGroup": ("Tags", "list"),
    "AWS::RDS::DBSubnetGroup": ("Tags", "list"),
    "AWS::DocDB::DBCluster": ("Tags", "list"),
    "AWS::DocDB::DBInstance": ("Tags", "list"),
    "AWS::DocDB::DBSubnetGroup": ("Tags", "list"),
    "AWS::DocDB::DBClusterParameterGroup": ("Tags", "list"),
    "AWS::S3::Bucket": ("Tags", "list"),
    "AWS::SES::ConfigurationSet": ("Tags", "list"),
    "AWS::SNS::Topic": ("Tags", "list"),
    "AWS::SQS::Queue": ("Tags", "list"),
    "AWS::SSM::Parameter": ("Tags", "map"),
    "AWS::Scheduler::ScheduleGroup": ("Tags", "list"),
    "AWS::SecretsManager::Secret": ("Tags", "list"),
    "AWS::ServiceDiscovery::HttpNamespace": ("Tags", "list"),
    "AWS::ServiceDiscovery::PrivateDnsNamespace": ("Tags", "list"),
    "AWS::ServiceDiscovery::PublicDnsNamespace": ("Tags", "list"),
    "AWS::ServiceDiscovery::Service": ("Tags", "list"),
    "AWS::Signer::SigningProfile": ("Tags", "list"),
    "AWS::StepFunctions::StateMachine": ("Tags", "list"),
}


def _with_stack_tags(resource_type: str, props: dict, stack_tags: list,
                     stack_name: str, stack_id: str, logical_id: str) -> dict:
    """The properties a resource is provisioned with: the template's own tag
    property plus the stack-level tags and the three ``aws:cloudformation:``
    tags CloudFormation adds, for the types in ``_STACK_TAG_PROPERTY``. A key
    the template sets wins over the stack-level tag of the same name. Returns
    ``props`` itself for every other type, and a copy otherwise: the stack
    record keeps the template's properties."""
    spec = _STACK_TAG_PROPERTY.get(resource_type)
    if spec is None:
        return props
    prop, shape = spec
    extra = _tag_map(stack_tags)
    # IoT refuses aws: tag keys and lists none of these on its resources.
    if not resource_type.startswith("AWS::IoT::"):
        extra["aws:cloudformation:stack-name"] = stack_name
        extra["aws:cloudformation:stack-id"] = stack_id
        extra["aws:cloudformation:logical-id"] = logical_id
    own = props.get(prop)
    if shape == "map":
        merged = {**extra, **(own if isinstance(own, dict) else _tag_map(own))}
    else:
        if isinstance(own, dict):
            own = [{"Key": key, "Value": value} for key, value in own.items()]
        own_list = [t for t in (own or []) if isinstance(t, dict) and "Key" in t]
        present = {t["Key"] for t in own_list}
        merged = own_list + [
            {"Key": key, "Value": value}
            for key, value in extra.items() if key not in present
        ]
    out = dict(props)
    out[prop] = merged
    return out


# ===========================================================================
# Resource Provisioners
# ===========================================================================

# --- OpenSearch Domain ---

_OPENSEARCH_MODELED_PROPERTIES = {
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
}


def _opensearch_physical_name(stack_name, logical_id):
    """Generate a valid 28-character OpenSearch name without losing its suffix."""
    source = f"{stack_name}-{logical_id}".lower()
    prefix = re.sub(r"[^a-z0-9-]", "-", source).strip("-")
    if not prefix or not prefix[0].isalpha():
        prefix = f"d-{prefix}"
    suffix = new_uuid().replace("-", "")[:8]
    prefix = prefix[:19].rstrip("-") or "domain"
    return f"{prefix}-{suffix}"


def _opensearch_create_payload(props, domain_name):
    desired = copy.deepcopy(props or {})
    tags = desired.pop("Tags", [])
    desired["DomainName"] = domain_name
    desired["TagList"] = copy.deepcopy(tags)
    if isinstance(desired.get("AccessPolicies"), (dict, list)):
        desired["AccessPolicies"] = json.dumps(
            desired["AccessPolicies"], sort_keys=True, separators=(",", ":")
        )
    compatibility = {
        key: copy.deepcopy(value)
        for key, value in (props or {}).items()
        if key not in _OPENSEARCH_MODELED_PROPERTIES
        and key not in {"DomainName", "Tags"}
    }
    return desired, compatibility


def _opensearch_attributes(rec):
    endpoint = rec.get("Endpoint") or (rec.get("Endpoints") or {}).get("vpc")
    if not endpoint:
        raise ValueError(f"OpenSearch domain {rec.get('DomainName', '')} has no endpoint")
    arn = rec["ARN"]
    return {
        "Arn": arn,
        "DomainArn": arn,
        "DomainEndpoint": endpoint,
        "Id": rec["DomainId"],
    }


def _opensearch_domain_create(logical_id, props, stack_name):
    name = props.get("DomainName") or _opensearch_physical_name(stack_name, logical_id)
    payload, compatibility = _opensearch_create_payload(props, name)
    rec = None
    try:
        rec = _opensearch.create_domain_record(payload, compatibility)
        _opensearch.wait_until_processed(rec)
        return name, _opensearch_attributes(rec)
    except Exception:
        # Only delete if this call actually allocated the record. In
        # particular, a duplicate-name error must not delete the pre-existing
        # domain that caused it.
        if rec is not None:
            _opensearch.delete_domain_record(name, missing_ok=True)
        raise


def _opensearch_domain_update(physical_id, old_props, new_props, stack_name,
                              logical_id=None):
    old_was_explicit = "DomainName" in old_props
    new_is_explicit = "DomainName" in new_props
    replacement_required = (
        (new_is_explicit and new_props.get("DomainName") != physical_id)
        or (old_was_explicit and not new_is_explicit)
    )

    if replacement_required:
        replacement_logical_id = logical_id or physical_id
        new_id, attrs = _opensearch_domain_create(
            replacement_logical_id, new_props, stack_name
        )
        try:
            _delete_predecessor(_opensearch.delete_domain_record, physical_id, missing_ok=True)
        except Exception:
            _opensearch.delete_domain_record(new_id, missing_ok=True)
            raise
        return new_id, attrs

    payload, compatibility = _opensearch_create_payload(new_props, physical_id)
    rec = _opensearch.update_domain_from_cloudformation(
        physical_id, payload, compatibility
    )
    return physical_id, _opensearch_attributes(rec)


def _opensearch_domain_delete(physical_id, props):
    _opensearch.delete_domain_record(physical_id, missing_ok=True)

# --- S3 Bucket ---

def _s3_notification_json_to_xml(notif: dict) -> bytes:
    """Serialize an ``AWS::S3::Bucket`` ``NotificationConfiguration`` (CloudFormation
    JSON) into the S3 REST XML that ``_put_bucket_notification`` parses. The property
    names differ between the CloudFormation resource and the S3 API:
    ``Function``→``LambdaFunctionArn``, ``Event`` (single string)→``Event``,
    ``Filter.S3Key.Rules``→``Filter.S3Key.FilterRule``; ``Queue``/``Topic`` keep their
    names. ``EventBridgeConfiguration.EventBridgeEnabled`` (bool) becomes the S3 API's
    presence-only empty element."""
    from xml.etree.ElementTree import Element, SubElement, tostring

    root = Element("NotificationConfiguration", xmlns=_s3.S3_NS)

    def _events(entry):
        ev = entry.get("Event")
        if isinstance(ev, list):
            return [str(e) for e in ev if e]
        return [str(ev)] if ev else []

    def _add_common(cfg_el, entry):
        if entry.get("Id"):
            SubElement(cfg_el, "Id").text = str(entry["Id"])
        for ev in _events(entry):
            SubElement(cfg_el, "Event").text = ev
        s3key = ((entry.get("Filter") or {}).get("S3Key") or {})
        rules = s3key.get("Rules") or []
        if rules:
            s3key_el = SubElement(SubElement(cfg_el, "Filter"), "S3Key")
            for rule in rules:
                rule_el = SubElement(s3key_el, "FilterRule")
                SubElement(rule_el, "Name").text = str(rule.get("Name", ""))
                SubElement(rule_el, "Value").text = str(rule.get("Value", ""))

    for entry in notif.get("LambdaConfigurations") or []:
        cfg = SubElement(root, "LambdaFunctionConfiguration")
        SubElement(cfg, "LambdaFunctionArn").text = str(entry.get("Function", ""))
        _add_common(cfg, entry)
    for entry in notif.get("QueueConfigurations") or []:
        cfg = SubElement(root, "QueueConfiguration")
        SubElement(cfg, "Queue").text = str(entry.get("Queue", ""))
        _add_common(cfg, entry)
    for entry in notif.get("TopicConfigurations") or []:
        cfg = SubElement(root, "TopicConfiguration")
        SubElement(cfg, "Topic").text = str(entry.get("Topic", ""))
        _add_common(cfg, entry)

    eb = notif.get("EventBridgeConfiguration")
    if eb is not None:
        enabled = eb.get("EventBridgeEnabled", True) if isinstance(eb, dict) else bool(eb)
        if enabled:
            SubElement(root, "EventBridgeConfiguration")

    return tostring(root, encoding="utf-8")


def _s3_apply_notification(name, notif):
    """Route a CloudFormation ``NotificationConfiguration`` through the same S3 API
    path a ``PutBucketNotificationConfiguration`` call takes — validation, the
    ``s3:TestEvent``, storage, and the delivery wiring — so the two paths cannot
    drift. An invalid destination fails the stack loudly instead of silently, which
    is the whole point of the bug report."""
    xml = _s3_notification_json_to_xml(notif or {})
    result = _s3._put_bucket_notification(name, xml)
    if result[0] >= 400:
        raise ValueError(
            f"AWS::S3::Bucket NotificationConfiguration rejected: {result[2]!r}"
        )


def _s3_cors_xml(cors):
    """A ``CorsConfiguration`` as the PutBucketCors body."""
    from xml.etree.ElementTree import Element, SubElement, tostring

    root = Element("CORSConfiguration", xmlns=_s3.S3_NS)
    for rule in cors.get("CorsRules") or []:
        rule_el = SubElement(root, "CORSRule")
        if rule.get("Id"):
            SubElement(rule_el, "ID").text = str(rule["Id"])
        for prop, tag in (("AllowedHeaders", "AllowedHeader"), ("AllowedMethods", "AllowedMethod"),
                          ("AllowedOrigins", "AllowedOrigin"), ("ExposedHeaders", "ExposeHeader")):
            for value in rule.get(prop) or []:
                SubElement(rule_el, tag).text = str(value)
        # CloudFormation stores 0 when the rule has no MaxAge.
        SubElement(rule_el, "MaxAgeSeconds").text = str(int(rule.get("MaxAge") or 0))
    return tostring(root, encoding="utf-8")


def _s3_public_access_block_xml(pab):
    """A ``PublicAccessBlockConfiguration`` as the PutPublicAccessBlock body; absent settings are off."""
    from xml.etree.ElementTree import Element, SubElement, tostring

    root = Element("PublicAccessBlockConfiguration", xmlns=_s3.S3_NS)
    for field in ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"):
        SubElement(root, field).text = str(_cfn_bool(pab.get(field, False))).lower()
    return tostring(root, encoding="utf-8")


def _s3_website_xml(website):
    """A ``WebsiteConfiguration`` as the PutBucketWebsite body."""
    from xml.etree.ElementTree import Element, SubElement, tostring

    def _fields(parent, tag, source, names):
        el = SubElement(parent, tag)
        for name in names:
            if source.get(name) is not None:
                SubElement(el, name).text = str(source[name])
        return el

    root = Element("WebsiteConfiguration", xmlns=_s3.S3_NS)
    if website.get("RedirectAllRequestsTo"):
        _fields(root, "RedirectAllRequestsTo", website["RedirectAllRequestsTo"], ("HostName", "Protocol"))
    if website.get("IndexDocument"):
        SubElement(SubElement(root, "IndexDocument"), "Suffix").text = str(website["IndexDocument"])
    if website.get("ErrorDocument"):
        SubElement(SubElement(root, "ErrorDocument"), "Key").text = str(website["ErrorDocument"])
    rules = website.get("RoutingRules") or []
    if rules:
        rules_el = SubElement(root, "RoutingRules")
        for rule in rules:
            rule_el = SubElement(rules_el, "RoutingRule")
            if rule.get("RoutingRuleCondition"):
                _fields(rule_el, "Condition", rule["RoutingRuleCondition"],
                        ("HttpErrorCodeReturnedEquals", "KeyPrefixEquals"))
            _fields(rule_el, "Redirect", rule.get("RedirectRule") or {},
                    ("HostName", "HttpRedirectCode", "Protocol", "ReplaceKeyPrefixWith", "ReplaceKeyWith"))
    return tostring(root, encoding="utf-8")


def _s3_default_public_access_block(name):
    """A removed PublicAccessBlockConfiguration leaves the settings of a new bucket (all four on under AUTH=true)."""
    default = _s3._new_bucket_public_access_block()
    if default:
        _s3._put_public_access_block(name, default["_public_access_block"].encode())
    else:
        _s3._delete_public_access_block(name)


def _s3_object_lock_xml(props):
    """The PutObjectLockConfiguration body for the template's Object Lock, or None when it is off."""
    from xml.etree.ElementTree import Element, SubElement, tostring

    config = props.get("ObjectLockConfiguration") or {}
    if not (_cfn_bool(props.get("ObjectLockEnabled", False)) or config.get("ObjectLockEnabled") == "Enabled"):
        return None
    root = Element("ObjectLockConfiguration", xmlns=_s3.S3_NS)
    SubElement(root, "ObjectLockEnabled").text = "Enabled"
    retention = (config.get("Rule") or {}).get("DefaultRetention")
    if retention:
        retention_el = SubElement(SubElement(root, "Rule"), "DefaultRetention")
        for field in ("Mode", "Days", "Years"):
            if retention.get(field) is not None:
                SubElement(retention_el, field).text = str(retention[field])
    return tostring(root, encoding="utf-8")


def _s3_apply_object_lock(name, props):
    """Turn Object Lock on with its default retention; it can't be turned off, dropping the Rule clears retention."""
    body = _s3_object_lock_xml(props)
    if body is None:
        return
    if _cfn_bool(props.get("ObjectLockEnabled", False)):
        _s3._bucket_versioning[name] = "Enabled"
    _s3_check_object_lock_versioning(_s3._bucket_versioning.get(name))
    status, _headers, response = _s3._put_object_lock_configuration(name, body)
    if status >= 400:
        raise ValueError(f"AWS::S3::Bucket ObjectLockConfiguration rejected: {response!r}")


def _s3_check_object_lock_versioning(status):
    if status != "Enabled":
        message = (
            f"{_s3._OBJECT_LOCK_VERSIONING_REQUIRED} (Service: S3, Status Code: 409, "
            f"Request ID: {new_uuid()}, Extended Request ID: {new_uuid()}) (SDK Attempt Count: 1)"
        )
        raise ValueError(f'Resource handler returned message: "{message}" '
                         f"(RequestToken: {new_uuid()}, HandlerErrorCode: GeneralServiceException)")


_S3_LIFECYCLE_ACTIONS = ("ExpirationDate", "ExpirationInDays", "AbortIncompleteMultipartUpload", "Transition",
                         "Transitions", "NoncurrentVersionExpirationInDays", "NoncurrentVersionTransition",
                         "NoncurrentVersionTransitions", "NoncurrentVersionExpiration", "ExpiredObjectDeleteMarker")


def _s3_handler_error(message, s3_status=None):
    """A failed S3 handler call as CloudFormation reports it (eu-north-1 captures)."""
    if s3_status:
        message = (f"{message} (Service: S3, Status Code: {s3_status}, Request ID: {new_uuid()}, "
                   f"Extended Request ID: {new_uuid()}) (SDK Attempt Count: 1)")
    return ValueError(f'Resource handler returned message: "{message}" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: InvalidRequest)")


def _s3_lifecycle_date(value):
    import datetime

    stamp = datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.timezone.utc)
    return stamp.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _s3_lifecycle_xml(lifecycle):
    """A ``LifecycleConfiguration`` as the PutBucketLifecycleConfiguration body, mapped as AWS stores it."""
    from xml.etree.ElementTree import Element, SubElement, tostring

    def add(parent, tag, value):
        SubElement(parent, tag).text = str(value).lower() if isinstance(value, bool) else str(value)

    root = Element("LifecycleConfiguration", xmlns=_s3.S3_NS)
    for rule in lifecycle.get("Rules") or []:
        if not any(rule.get(action) not in (None, [], {}) for action in _S3_LIFECYCLE_ACTIONS):
            raise _s3_handler_error("Invalid request provided: At least one of ["
                                    + ",".join(_S3_LIFECYCLE_ACTIONS) + "] needs to be specified")
        tags = rule.get("TagFilters") or []
        if tags and rule.get("AbortIncompleteMultipartUpload"):
            raise _s3_handler_error("AbortIncompleteMultipartUpload cannot be specified with Tags.", 400)
        rule_el = SubElement(root, "Rule")
        add(rule_el, "ID", rule.get("Id") or base64.b64encode(new_uuid().encode()).decode())
        filter_el = SubElement(rule_el, "Filter")
        sizes = [(k, rule[k]) for k in ("ObjectSizeGreaterThan", "ObjectSizeLessThan") if rule.get(k) is not None]
        if tags or sizes:
            and_el = SubElement(filter_el, "And")
            add(and_el, "Prefix", rule.get("Prefix") or "")
            for tag in tags:
                tag_el = SubElement(and_el, "Tag")
                add(tag_el, "Key", tag.get("Key", ""))
                add(tag_el, "Value", tag.get("Value", ""))
            for key, value in sizes:
                add(and_el, key, value)
        else:
            add(filter_el, "Prefix", rule.get("Prefix") or "")
        add(rule_el, "Status", rule.get("Status", ""))
        for t in ([rule["Transition"]] if rule.get("Transition") else []) + (rule.get("Transitions") or []):
            t_el = SubElement(rule_el, "Transition")
            if t.get("TransitionInDays") is not None:
                add(t_el, "Days", t["TransitionInDays"])
            if t.get("TransitionDate"):
                add(t_el, "Date", _s3_lifecycle_date(t["TransitionDate"]))
            add(t_el, "StorageClass", t.get("StorageClass", ""))
        expiration = [("Days", rule.get("ExpirationInDays")),
                      ("Date", rule.get("ExpirationDate") and _s3_lifecycle_date(rule["ExpirationDate"])),
                      ("ExpiredObjectDeleteMarker", rule.get("ExpiredObjectDeleteMarker") and
                       _cfn_bool(rule["ExpiredObjectDeleteMarker"]))]
        if any(v is not None and v != "" for _, v in expiration):
            exp_el = SubElement(rule_el, "Expiration")
            for tag, value in expiration:
                if value is not None and value != "":
                    add(exp_el, tag, value)
        for t in (([rule["NoncurrentVersionTransition"]] if rule.get("NoncurrentVersionTransition") else [])
                  + (rule.get("NoncurrentVersionTransitions") or [])):
            t_el = SubElement(rule_el, "NoncurrentVersionTransition")
            add(t_el, "NoncurrentDays", t.get("TransitionInDays", ""))
            if t.get("NewerNoncurrentVersions") is not None:
                add(t_el, "NewerNoncurrentVersions", t["NewerNoncurrentVersions"])
            add(t_el, "StorageClass", t.get("StorageClass", ""))
        nve = rule.get("NoncurrentVersionExpiration") or (
            {"NoncurrentDays": rule["NoncurrentVersionExpirationInDays"]}
            if rule.get("NoncurrentVersionExpirationInDays") is not None else None)
        if nve:
            nve_el = SubElement(rule_el, "NoncurrentVersionExpiration")
            add(nve_el, "NoncurrentDays", nve.get("NoncurrentDays", ""))
            if nve.get("NewerNoncurrentVersions") is not None:
                add(nve_el, "NewerNoncurrentVersions", nve["NewerNoncurrentVersions"])
        abort = rule.get("AbortIncompleteMultipartUpload")
        if abort:
            add(SubElement(rule_el, "AbortIncompleteMultipartUpload"), "DaysAfterInitiation",
                abort.get("DaysAfterInitiation", ""))
    return tostring(root, encoding="utf-8")


def _s3_apply_lifecycle(name, props, old_props=None):
    """Store LifecycleConfiguration through PutBucketLifecycleConfiguration; a dropped one is deleted."""
    lifecycle = props.get("LifecycleConfiguration")
    if lifecycle is None:
        if old_props and old_props.get("LifecycleConfiguration") is not None:
            _s3._delete_bucket_lifecycle(name)
        return
    headers = {}
    if lifecycle.get("TransitionDefaultMinimumObjectSize"):
        headers["x-amz-transition-default-minimum-object-size"] = lifecycle["TransitionDefaultMinimumObjectSize"]
    status, _headers, body = _s3._put_bucket_lifecycle(name, _s3_lifecycle_xml(lifecycle), headers)
    if status >= 400:
        text = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
        message = re.search(r"<Message>(.*?)</Message>", text, re.S)
        raise _s3_handler_error(message.group(1) if message else text, status)


_S3_BUCKET_CONFIGURATIONS = (
    ("CorsConfiguration", _s3_cors_xml, _s3._put_bucket_cors, _s3._delete_bucket_cors),
    ("PublicAccessBlockConfiguration", _s3_public_access_block_xml,
     _s3._put_public_access_block, _s3_default_public_access_block),
    ("WebsiteConfiguration", _s3_website_xml, _s3._put_bucket_website, _s3._delete_bucket_website),
)


def _s3_apply_configurations(name, props, old_props=None):
    """Store the CORS, Block Public Access and website properties through the S3 API; a dropped one is deleted."""
    for prop, to_xml, put, delete in _S3_BUCKET_CONFIGURATIONS:
        if prop in props:
            put(name, to_xml(props[prop] or {}))
        elif old_props and prop in old_props:
            delete(name)


# ---------------------------------------------------------------------------
# S3 Multi-Region Access Point
# ---------------------------------------------------------------------------

def _s3_mrap_create(logical_id, props, stack_name):
    """Provision an AWS::S3::MultiRegionAccessPoint.

    On AWS this is asynchronous — `CreateMultiRegionAccessPoint` returns a
    request token you poll — but CloudFormation hides that behind the resource,
    and every attribute a template can read (`Alias`, `CreatedAt`) is known the
    moment the access point exists. So it is created synchronously here.

    `Regions` is a list of `{Bucket}`; the member names are kept so the data
    plane can resolve the alias to one of them.
    """
    name = props.get("Name") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=50)
    buckets = [
        r.get("Bucket") for r in (props.get("Regions") or [])
        if isinstance(r, dict) and r.get("Bucket")
    ]

    existing = _s3.find_mrap(name)
    if existing is not None and existing.get("Name") == name:
        return name, {"Alias": existing["Alias"], "CreatedAt": existing["CreatedAt"]}

    # strict=False: the provisioner has never applied the S3 Control bucket checks.
    record = _s3.create_mrap(name, buckets, props.get("PublicAccessBlockConfiguration") or {}, strict=False)
    logger.info("Created MultiRegionAccessPoint %s alias=%s over %d bucket(s)",
                name, record["Alias"], len(buckets))
    # The physical id is the NAME (what DeleteMultiRegionAccessPoint takes);
    # `Alias` is the attribute a distribution origin is built from.
    return name, {"Alias": record["Alias"], "CreatedAt": record["CreatedAt"]}


def _s3_mrap_delete(physical_id, props):
    _s3.delete_mrap(physical_id)


def _s3_access_point_policy(props) -> str | None:
    policy = props.get("Policy")
    if policy is None:
        return None
    return policy if isinstance(policy, str) else json.dumps(policy)


def _s3_access_point_attrs(record: dict) -> dict:
    return {"Arn": _s3.access_point_arn(record["Name"]), "Alias": record["Alias"],
            "Name": record["Name"], "NetworkOrigin": record["NetworkOrigin"]}


def _s3_access_point_create(logical_id, props, stack_name):
    """Provision an AWS::S3::AccessPoint through the same checks as the S3
    Control API. The physical id (and Ref) is the name."""
    name = props.get("Name") or _physical_name(stack_name, logical_id, lowercase=True, max_len=50)
    try:
        record = _s3.create_access_point(
            name, props.get("Bucket", ""), props.get("VpcConfiguration"),
            props.get("PublicAccessBlockConfiguration"), _s3_access_point_policy(props),
            {t["Key"]: t["Value"] for t in props.get("Tags") or []},
        )
    except _s3.AccessPointError as exc:
        raise ValueError(f"{exc.code}: {exc.message}") from exc
    return name, _s3_access_point_attrs(record)


def _s3_access_point_update(physical_id, old_props, new_props, stack_name):
    """Policy, PublicAccessBlockConfiguration and Tags update in place."""
    record = _s3._access_points.get(physical_id)
    if record is None:
        return _s3_access_point_create(physical_id, new_props, stack_name)
    record["Policy"] = _s3_access_point_policy(new_props)
    pab = {field: True for field in _s3._PAB_FIELDS}
    pab.update({k: bool(v) for k, v in (new_props.get("PublicAccessBlockConfiguration") or {}).items()
                if k in _s3._PAB_FIELDS})
    record["PublicAccessBlockConfiguration"] = pab
    record["Tags"] = {t["Key"]: t["Value"] for t in new_props.get("Tags") or []}
    return physical_id, _s3_access_point_attrs(record)


def _s3_access_point_delete(physical_id, props):
    _s3._access_points.pop(physical_id, None)


def _object_lambda_configuration(props) -> dict:
    """``ObjectLambdaConfiguration`` in the S3 Control record's shape."""
    config = props.get("ObjectLambdaConfiguration") or {}
    transformations = []
    for tc in config.get("TransformationConfigurations") or []:
        aws_lambda = (tc.get("ContentTransformation") or {}).get("AwsLambda") or {}
        transformation = {"Actions": list(tc.get("Actions") or []), "FunctionArn": aws_lambda.get("FunctionArn", "")}
        if "FunctionPayload" in aws_lambda:
            transformation["FunctionPayload"] = aws_lambda["FunctionPayload"]
        transformations.append(transformation)
    return {
        "SupportingAccessPoint": config.get("SupportingAccessPoint", ""),
        "CloudWatchMetricsEnabled": bool(config.get("CloudWatchMetricsEnabled", False)),
        "AllowedFeatures": list(config.get("AllowedFeatures") or []),
        "TransformationConfigurations": transformations,
    }


def _object_lambda_attrs(record: dict) -> dict:
    return {"Arn": _s3.object_lambda_arn(record["Name"]), "Alias.Value": record["Alias"]["Value"],
            "Alias.Status": record["Alias"]["Status"], "CreationDate": record["CreationDate"]}


def _object_lambda_create(logical_id, props, stack_name):
    """AWS::S3ObjectLambda::AccessPoint, through the S3 Control checks."""
    name = props.get("Name") or _physical_name(stack_name, logical_id, lowercase=True, max_len=45)
    try:
        record = _s3.create_object_lambda_access_point(name, _object_lambda_configuration(props))
    except _s3.AccessPointError as exc:
        raise ValueError(f"{exc.code}: {exc.message}") from exc
    return name, _object_lambda_attrs(record)


def _object_lambda_update(physical_id, old_props, new_props, stack_name):
    """Name replaces the access point; the configuration updates in place."""
    record = _s3._object_lambda_access_points.get(physical_id)
    if record is None:
        return _object_lambda_create(physical_id, new_props, stack_name)
    config = _object_lambda_configuration(new_props)
    try:
        _s3.validate_object_lambda_configuration(config)
    except _s3.AccessPointError as exc:
        raise ValueError(f"{exc.code}: {exc.message}") from exc
    record["Configuration"] = config
    return physical_id, _object_lambda_attrs(record)


def _object_lambda_delete(physical_id, props):
    _s3._object_lambda_access_points.pop(physical_id, None)


def _object_lambda_policy_create(logical_id, props, stack_name):
    """AWS::S3ObjectLambda::AccessPointPolicy; its physical id is the access point name."""
    name = props.get("ObjectLambdaAccessPoint", "")
    record = _s3._object_lambda_access_points.get(name)
    if record is None:
        raise ValueError(f"NoSuchAccessPoint: The specified accesspoint does not exist: {name}")
    document = props.get("PolicyDocument")
    record["Policy"] = document if isinstance(document, str) else json.dumps(document)
    return name, {}


def _object_lambda_policy_update(physical_id, old_props, new_props, stack_name):
    if new_props.get("ObjectLambdaAccessPoint") != old_props.get("ObjectLambdaAccessPoint"):
        result = _object_lambda_policy_create(physical_id, new_props, stack_name)
        _delete_predecessor(_object_lambda_policy_delete, physical_id, old_props)
        return result
    return _object_lambda_policy_create(physical_id, new_props, stack_name)


def _object_lambda_policy_delete(physical_id, props):
    record = _s3._object_lambda_access_points.get(physical_id)
    if record is not None:
        record["Policy"] = None


def _s3_attrs(name):
    return {
        "Arn": f"arn:aws:s3:::{name}",
        "DomainName": f"{name}.s3.amazonaws.com",
        "RegionalDomainName": f"{name}.s3.{get_region()}.amazonaws.com",
        "WebsiteURL": f"http://{name}.s3-website-{get_region()}.amazonaws.com",
    }


def s3_bucket_name_conflict(name: str) -> str | None:
    """The NAME_CONFLICT_VALIDATION message for a bucket name that already exists, or None."""
    if _s3._bucket_owner_account(name) is None:
        return None
    return f"Resource of type 'AWS::S3::Bucket' with identifier '{name}' already exists."


def _s3_create(logical_id, props, stack_name):
    if not props.get("BucketName") and not _NAME_SEED.get():
        # AWS draws a new auto-name for each stack instance; the seed travels
        # on the resource record, so updates keep the name.
        _NAME_SEED.set(new_uuid()[:8])
    name = props.get("BucketName") or _physical_name(stack_name, logical_id, lowercase=True, max_len=63)
    if _s3._bucket_owner_account(name) is not None:
        # Reached with DisableValidation: the resource handler refuses the existing name.
        raise ValueError(f"{name} already exists")
    versioning = props.get("VersioningConfiguration", {})
    if (not _cfn_bool(props.get("ObjectLockEnabled", False))
            and (props.get("ObjectLockConfiguration") or {}).get("ObjectLockEnabled") == "Enabled"):
        _s3_check_object_lock_versioning(versioning.get("Status"))
    _s3._buckets.setdefault(name, {
        "created": now_iso(),
        "objects": {},
        "region": get_region(),
        **_s3._new_bucket_public_access_block(),
    })
    if versioning.get("Status") == "Enabled":
        _s3._bucket_versioning[name] = "Enabled"
    if "NotificationConfiguration" in props:
        _s3_apply_notification(name, props["NotificationConfiguration"])
    _s3_apply_configurations(name, props)
    _s3_apply_object_lock(name, props)
    try:
        _s3_apply_lifecycle(name, props)
    except ValueError:
        _s3._buckets.pop(name, None)
        _s3._bucket_versioning.pop(name, None)
        raise
    tags = _tag_map(props.get("Tags"))
    if tags:
        _s3._bucket_tags[name] = tags
    # As CreateBucket does: a running Docker Lambda container needs the new bucket's virtual host.
    _s3._refresh_lambda_bucket_hosts()
    return name, _s3_attrs(name)


def _s3_update(physical_id, old_props, new_props, stack_name):
    """Update an S3 bucket in place. Real AWS CloudFormation preserves the
    physical bucket (and its name) when only mutable properties change.
    Auto-named buckets (no explicit ``BucketName``) must keep their existing
    physical resource id so that ``Ref`` keeps resolving to the same bucket
    where artifacts were uploaded."""
    new_name = new_props.get("BucketName")
    if new_name and new_name != physical_id:
        return _s3_create(new_name, new_props, stack_name)
    name = physical_id
    if name in _s3._buckets:
        versioning = new_props.get("VersioningConfiguration", {})
        if versioning.get("Status") == "Enabled":
            _s3._bucket_versioning[name] = "Enabled"
        if "NotificationConfiguration" in new_props:
            _s3_apply_notification(name, new_props["NotificationConfiguration"])
        elif "NotificationConfiguration" in old_props:
            # Property removed on update — clear the configuration, as AWS does.
            _s3._bucket_notifications.pop(name, None)
        _s3_apply_configurations(name, new_props, old_props)
        _s3_apply_object_lock(name, new_props)
        _s3_apply_lifecycle(name, new_props, old_props)
        tags = dict(_s3._bucket_tags.get(name) or {})
        _reconcile_tag_map(tags, old_props, new_props)
        if tags:
            _s3._bucket_tags[name] = tags
        else:
            _s3._bucket_tags.pop(name, None)
    else:
        return _s3_create(name, new_props, stack_name)
    return name, _s3_attrs(name)


def _s3_bucket_policy_create(logical_id, props, stack_name):
    bucket = props.get("Bucket", "")
    if bucket and props.get("PolicyDocument"):
        _s3._bucket_policies[bucket] = _policy_document_json(props)
    return f"{bucket}-policy", {}


def _s3_bucket_policy_update(physical_id, old_props, new_props, stack_name):
    if new_props.get("Bucket") != old_props.get("Bucket"):
        # Bucket is create-only on AWS — the policy is replaced onto the new
        # bucket and removed from the old one.
        result = _s3_bucket_policy_create(physical_id, new_props, stack_name)
        _delete_predecessor(_s3_bucket_policy_delete, physical_id, old_props)
        return result
    return _s3_bucket_policy_create(physical_id, new_props, stack_name)


def _s3_bucket_policy_delete(physical_id, props):
    bucket = props.get("Bucket", "")
    _s3._bucket_policies.pop(bucket, None)


def _s3_import(identifier):
    return identifier["BucketName"], _s3_attrs(identifier["BucketName"])


def _s3_delete(physical_id, props):
    _s3._buckets.pop(physical_id, None)
    _s3._bucket_versioning.pop(physical_id, None)
    _s3._bucket_policies.pop(physical_id, None)
    _s3._bucket_tags.pop(physical_id, None)
    _s3._bucket_encryption.pop(physical_id, None)
    _s3._bucket_lifecycle.pop(physical_id, None)
    _s3._bucket_cors.pop(physical_id, None)
    _s3._bucket_websites.pop(physical_id, None)
    _s3._bucket_acl.pop(physical_id, None)
    _s3._bucket_notifications.pop(physical_id, None)


# --- SQS Queue ---

_SQS_QUEUE_DEFAULTS = {
    "VisibilityTimeout": "30",
    "MaximumMessageSize": "1048576",
    "MessageRetentionPeriod": "345600",
    "DelaySeconds": "0",
    "ReceiveMessageWaitTimeSeconds": "0",
}
_SQS_QUEUE_OPTIONAL = (
    "KmsMasterKeyId", "KmsDataKeyReusePeriodSeconds", "SqsManagedSseEnabled",
    "RedrivePolicy", "RedriveAllowPolicy",
)
_SQS_FIFO_OPTIONAL = ("ContentBasedDeduplication", "DeduplicationScope", "FifoThroughputLimit")


def _sqs_queue_fields(props, is_fifo):
    """The queue attributes of the properties, validated as SetQueueAttributes does."""
    fields = {key: str(props.get(key, default)) for key, default in _SQS_QUEUE_DEFAULTS.items()}
    for key in _SQS_QUEUE_OPTIONAL + (_SQS_FIFO_OPTIONAL if is_fifo else ()):
        value = props.get(key)
        if isinstance(value, dict):
            fields[key] = json.dumps(value, separators=(",", ":"))
        elif isinstance(value, bool):
            fields[key] = str(value).lower()
        elif value is not None:
            fields[key] = str(value)
    if "KmsMasterKeyId" not in fields and "SqsManagedSseEnabled" not in fields:
        fields["SqsManagedSseEnabled"] = "true"  # SSE-SQS unless the template sets encryption
    if "RedrivePolicy" in fields:
        _sqs._validate_redrive_policy(fields["RedrivePolicy"])
    _sqs._validate_numeric_attrs(fields)
    return fields


def _sqs_queue_name(props, stack_name, logical_id):
    """The queue name, which ends in .fifo exactly when FifoQueue is true."""
    is_fifo = _cfn_bool(props.get("FifoQueue"))
    name = props.get("QueueName")
    if not name:
        name = _physical_name(stack_name, logical_id, max_len=75 if is_fifo else 80)
        name += ".fifo" if is_fifo else ""
    elif name.endswith(".fifo") != is_fifo:
        raise _sqs._Err("InvalidParameterValue", (
            "The name of a FIFO queue can only include alphanumeric characters, hyphens, or "
            "underscores, must end with .fifo suffix and be 1 to 80 in length." if is_fifo else
            "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length"))
    return name, is_fifo


def _sqs_create(logical_id, props, stack_name):
    name, is_fifo = _sqs_queue_name(props, stack_name, logical_id)
    attributes = _sqs_queue_fields(props, is_fifo)
    url = _sqs._queue_url_for_account(get_account_id(), name)
    arn = f"arn:aws:sqs:{get_region()}:{get_account_id()}:{name}"
    now_ts = str(int(time.time()))
    attributes.update(QueueArn=arn, CreatedTimestamp=now_ts, LastModifiedTimestamp=now_ts)
    if is_fifo:
        attributes["FifoQueue"] = "true"

    queue = {
        "name": name,
        "url": url,
        "is_fifo": is_fifo,
        "attributes": attributes,
        "messages": [],
        "tags": _tag_map(props.get("Tags")),
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    _sqs._queues[url] = queue
    _sqs._queue_name_to_url[name] = url
    return url, _sqs_attrs(queue)


def _sqs_attrs(queue):
    return {"Arn": queue["attributes"]["QueueArn"], "QueueName": queue["name"],
            "QueueUrl": queue["url"]}


def _sqs_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a queue's attributes in place, keeping its messages.

    QueueName and FifoQueue are create-only on AWS: a change is a
    replacement, so the new queue is created and the old one removed.
    Everything else maps onto SetQueueAttributes semantics — the
    queue record (URL, messages, dedup state) survives.
    """
    name, _ = _sqs_queue_name(new_props, stack_name, logical_id or physical_id)
    queue = _sqs._queues.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, queue.get("name") if queue else None, _sqs_create, _sqs_delete,
    )
    if replaced is not None:
        return replaced
    fields = _sqs_queue_fields(new_props, queue["is_fifo"])
    attributes = queue["attributes"]
    for key in _SQS_QUEUE_OPTIONAL + _SQS_FIFO_OPTIONAL:
        if key in old_props and key not in fields:
            attributes.pop(key, None)
    attributes.update(fields)
    _reconcile_tag_map(queue.setdefault("tags", {}), old_props, new_props)
    attributes["LastModifiedTimestamp"] = str(int(time.time()))
    return physical_id, _sqs_attrs(queue)


def _sqs_import(identifier):
    queue = _sqs._get_q(identifier["QueueUrl"])
    return queue["url"], _sqs_attrs(queue)


def _sqs_delete(physical_id, props):
    queue = _sqs._queues.pop(physical_id, None)
    if queue:
        _sqs._queue_name_to_url.pop(queue.get("name", ""), None)


# --- SNS Topic ---

def _sns_create(logical_id, props, stack_name):
    name = props.get("TopicName") or _physical_name(stack_name, logical_id, max_len=256)
    arn = f"arn:aws:sns:{get_region()}:{get_account_id()}:{name}"
    default_policy = json.dumps({
        "Version": "2008-10-17",
        "Id": "__default_policy_ID",
        "Statement": [{
            "Sid": "__default_statement_ID",
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": ["SNS:Publish", "SNS:Subscribe", "SNS:Receive"],
            "Resource": arn,
        }],
    })
    _sns._topics[arn] = {
        "name": name,
        "arn": arn,
        "attributes": {
            "TopicArn": arn,
            "DisplayName": props.get("DisplayName", name),
            "Owner": get_account_id(),
            "Policy": default_policy,
            "SubscriptionsConfirmed": "0",
            "SubscriptionsPending": "0",
            "SubscriptionsDeleted": "0",
            "EffectiveDeliveryPolicy": json.dumps({
                "http": {
                    "defaultHealthyRetryPolicy": {
                        "minDelayTarget": 20,
                        "maxDelayTarget": 20,
                        "numRetries": 3,
                    }
                }
            }),
        },
        "subscriptions": [],
        "tags": _tag_map(props.get("Tags")),
    }

    # Handle Subscription property. The private _cfn_inline marker is what
    # lets _sns_update's reconcile tell these records apart from standalone
    # AWS::SNS::Subscription resources (and plain Subscribe calls) carrying
    # the same protocol and endpoint.
    subscriptions = props.get("Subscription", [])
    for sub_def in subscriptions:
        protocol = sub_def.get("Protocol", "")
        endpoint = sub_def.get("Endpoint", "")
        sub_arn = f"{arn}:{new_uuid()}"
        sub = {
            "arn": sub_arn,
            "topic_arn": arn,
            "protocol": protocol,
            "endpoint": endpoint,
            "confirmed": protocol not in ("http", "https"),
            "owner": get_account_id(),
            "attributes": {},
            "_cfn_inline": True,
        }
        _sns._topics[arn]["subscriptions"].append(sub)
        _sns._sub_arn_to_topic[sub_arn] = arn

    return arn, _sns_topic_attrs(arn)


def _sns_topic_attrs(arn):
    return {"TopicArn": arn, "TopicName": arn.rsplit(":", 1)[-1]}


def _sns_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a topic in place. TopicName is create-only on AWS (a change is a
    replacement); DisplayName and the inline Subscription list are mutable, so
    the topic ARN — and any standalone subscriptions attached to it — survive.
    """
    name = new_props.get("TopicName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=256
    )
    topic = _sns._topics.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, topic.get("name") if topic else None, _sns_create, _sns_delete,
    )
    if replaced is not None:
        return replaced
    topic["attributes"]["DisplayName"] = new_props.get("DisplayName", name)
    _reconcile_tag_map(topic.setdefault("tags", {}), old_props, new_props)
    # Reconcile the template-inline subscriptions by (Protocol, Endpoint).
    # Only records carrying the _cfn_inline marker are eligible for removal:
    # a standalone AWS::SNS::Subscription resource (or a plain Subscribe call)
    # can hold the same protocol and endpoint and must not be touched here.
    def _sub_key(sub_def):
        return (sub_def.get("Protocol", ""), sub_def.get("Endpoint", ""))
    old_subs = {_sub_key(s) for s in old_props.get("Subscription", [])}
    new_subs = {_sub_key(s) for s in new_props.get("Subscription", [])}
    for sub in [s for s in topic["subscriptions"]
                if s.get("_cfn_inline")
                and (s.get("protocol"), s.get("endpoint")) in old_subs - new_subs]:
        topic["subscriptions"].remove(sub)
        _sns._sub_arn_to_topic.pop(sub.get("arn", ""), None)
    # Additions dedupe against every existing subscription, as Subscribe does.
    existing = {(s.get("protocol"), s.get("endpoint")) for s in topic["subscriptions"]}
    for protocol, endpoint in sorted(new_subs - existing):
        sub_arn = f"{physical_id}:{new_uuid()}"
        sub = {
            "arn": sub_arn,
            "topic_arn": physical_id,
            "protocol": protocol,
            "endpoint": endpoint,
            "confirmed": protocol not in ("http", "https"),
            "owner": get_account_id(),
            "attributes": {},
            "_cfn_inline": True,
        }
        topic["subscriptions"].append(sub)
        _sns._sub_arn_to_topic[sub_arn] = physical_id
    return physical_id, _sns_topic_attrs(physical_id)


def _sns_import(identifier):
    return identifier["TopicArn"], _sns_topic_attrs(identifier["TopicArn"])


def _sns_delete(physical_id, props):
    topic = _sns._topics.pop(physical_id, None)
    if topic:
        for sub in topic.get("subscriptions", []):
            _sns._sub_arn_to_topic.pop(sub.get("arn", ""), None)


# --- SNS Subscription (standalone) ---

# The properties of the type that are subscription attributes, with the value
# the create stores when the template leaves the property out. They are the
# No-interruption properties of the resource reference
# (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-sns-subscription.html),
# minus ReplayPolicy, which the service does not store.
_SNS_SUBSCRIPTION_ATTRIBUTE_DEFAULTS = {
    "DeliveryPolicy": "",
    "FilterPolicy": "",
    "FilterPolicyScope": "MessageAttributes",
    "RawMessageDelivery": False,
    "RedrivePolicy": "",
    "SubscriptionRoleArn": "",
}

# The properties whose change replaces the subscription (Update requires:
# Replacement on the resource reference).
_SNS_SUBSCRIPTION_IDENTITY = ("TopicArn", "Protocol", "Endpoint")


def _sns_sub_attributes(props):
    """The subscription attributes ``props`` declares, as the strings the
    service stores: a JSON property rendered, RawMessageDelivery normalised
    to ``true``/``false``."""
    attrs = {}
    for name in _SNS_SUBSCRIPTION_ATTRIBUTE_DEFAULTS:
        if name not in props:
            continue
        value = props[name]
        if name == "RawMessageDelivery":
            value = "true" if (value is True or str(value).lower() == "true") else "false"
        elif isinstance(value, (dict, list)):
            value = json.dumps(value)
        attrs[name] = "" if value is None else str(value)
    return attrs


def _sns_sub_create(logical_id, props, stack_name):
    topic_arn = props.get("TopicArn", "")
    protocol = props.get("Protocol", "")
    endpoint = props.get("Endpoint", "")
    topic = _sns._topics.get(topic_arn)
    if not topic:
        sub_arn = f"{topic_arn}:{new_uuid()}"
        return sub_arn, {"Arn": sub_arn}

    sub_arn = f"{topic_arn}:{new_uuid()}"
    attributes = {
        "FilterPolicyScope": "MessageAttributes",
        "FilterPolicy": "",
        "RawMessageDelivery": "false",
    }
    attributes.update(_sns_sub_attributes(props))
    sub = {
        "arn": sub_arn,
        "topic_arn": topic_arn,
        "protocol": protocol,
        "endpoint": endpoint,
        "confirmed": protocol not in ("http", "https"),
        "owner": get_account_id(),
        "attributes": attributes,
    }
    topic["subscriptions"].append(sub)
    _sns._sub_arn_to_topic[sub_arn] = topic_arn
    return sub_arn, {"Arn": sub_arn}


def _sns_sub_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a subscription in place through SetSubscriptionAttributes,
    keeping its ARN, for the No-interruption properties of the resource
    reference (DeliveryPolicy, FilterPolicy, FilterPolicyScope,
    RawMessageDelivery, RedrivePolicy, SubscriptionRoleArn). A property the
    template drops reverts to what the create stores without it. TopicArn,
    Protocol and Endpoint require replacement: the new subscription is
    created before the old one is removed, so the ARN changes there, as on
    AWS. Region (Some interruptions) and ReplayPolicy are not stored by the
    service and are ignored."""
    topic_arn = _sns._sub_arn_to_topic.get(physical_id, "")
    sub = _sns._find_subscription(topic_arn, physical_id) if topic_arn else None
    identity = tuple(new_props.get(key, "") for key in _SNS_SUBSCRIPTION_IDENTITY)
    current = (sub["topic_arn"], sub["protocol"], sub["endpoint"]) if sub else None
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        identity, current, _sns_sub_create, _sns_sub_delete,
    )
    if replaced is not None:
        return replaced

    attributes = _sns_sub_attributes(
        _declared_or_default(old_props, new_props, _SNS_SUBSCRIPTION_ATTRIBUTE_DEFAULTS)
    )
    for name, value in attributes.items():
        resp = _sns._set_subscription_attributes({
            "SubscriptionArn": physical_id,
            "AttributeName": name,
            "AttributeValue": value,
        })
        if resp[0] >= 400:
            raise ValueError(f"AWS::SNS::Subscription update failed: {resp[2]!r}")
    return physical_id, {"Arn": physical_id}


def _sns_sub_delete(physical_id, props):
    topic_arn = _sns._sub_arn_to_topic.pop(physical_id, None)
    if topic_arn:
        topic = _sns._topics.get(topic_arn)
        if topic:
            topic["subscriptions"] = [
                s for s in topic["subscriptions"] if s["arn"] != physical_id
            ]


# --- DynamoDB Table ---

def _ddb_create(logical_id, props, stack_name):
    name = props.get("TableName") or _physical_name(stack_name, logical_id, max_len=255)
    arn = f"arn:aws:dynamodb:{get_region()}:{get_account_id()}:table/{name}"

    key_schema = props.get("KeySchema", [])
    pk_name = None
    sk_name = None
    for ks in key_schema:
        if ks.get("KeyType") == "HASH":
            pk_name = ks.get("AttributeName")
        elif ks.get("KeyType") == "RANGE":
            sk_name = ks.get("AttributeName")

    attr_defs = props.get("AttributeDefinitions", [])
    gsis = props.get("GlobalSecondaryIndexes", [])
    lsis = props.get("LocalSecondaryIndexes", [])

    stream_spec = props.get("StreamSpecification", {})
    if stream_spec.get("StreamViewType") and "StreamEnabled" not in stream_spec:
        stream_spec = {**stream_spec, "StreamEnabled": True}
    stream_enabled = stream_spec.get("StreamEnabled", False)
    from ministack.services.dynamodb import _stream_label
    stream_label = _stream_label() if stream_enabled else None
    stream_arn = f"{arn}/stream/{stream_label}" if stream_enabled else None

    billing = props.get("BillingMode", "PROVISIONED")

    table = {
        "TableName": name,
        "TableArn": arn,
        "TableId": new_uuid(),
        "TableStatus": "ACTIVE",
        "CreationDateTime": int(time.time()),
        "KeySchema": key_schema,
        "AttributeDefinitions": attr_defs,
        "ProvisionedThroughput": props.get("ProvisionedThroughput", {
            "ReadCapacityUnits": 5,
            "WriteCapacityUnits": 5,
        }),
        "BillingModeSummary": {"BillingMode": billing},
        "pk_name": pk_name,
        "sk_name": sk_name,
        "items": defaultdict(dict),
        "ItemCount": 0,
        "TableSizeBytes": 0,
        "GlobalSecondaryIndexes": gsis,
        "LocalSecondaryIndexes": lsis,
        "StreamSpecification": stream_spec if stream_enabled else None,
        "LatestStreamArn": stream_arn,
        "LatestStreamLabel": stream_label,
        "DeletionProtectionEnabled": props.get("DeletionProtectionEnabled", False),
        "SSEDescription": None,
        "Tags": [],
    }
    _dynamodb._tables[name] = table
    if props.get("Tags"):
        _dynamodb._tags[arn] = [
            {"Key": k, "Value": v} for k, v in _tag_map(props["Tags"]).items()
        ]

    try:
        _ddb_apply_ttl(name, None, props.get("TimeToLiveSpecification"))
    except ValueError:
        _ddb_delete(name, props)
        raise

    attrs = {"Arn": arn}
    if stream_arn:
        attrs["StreamArn"] = stream_arn
    return name, attrs


def _ddb_apply_ttl(name, old_spec, new_spec):
    """Bring the table's TTL from ``old_spec`` to ``new_spec`` through UpdateTimeToLive."""
    old_on = bool(old_spec and old_spec.get("Enabled"))
    new_on = bool(new_spec and new_spec.get("Enabled"))
    calls = []
    if old_on and (not new_on or old_spec.get("AttributeName") != new_spec.get("AttributeName")):
        calls.append({"Enabled": False, "AttributeName": old_spec.get("AttributeName")})
    if new_on and not (old_on and old_spec.get("AttributeName") == new_spec.get("AttributeName")):
        calls.append({"Enabled": True, "AttributeName": new_spec.get("AttributeName")})
    for spec in calls:
        resp = _dynamodb._update_ttl({"TableName": name, "TimeToLiveSpecification": spec})
        if resp[0] >= 400:
            raise ValueError(f"AWS::DynamoDB::Table TimeToLiveSpecification failed: {resp[2]!r}")


def _ddb_delete(physical_id, props):
    _dynamodb._ttl_settings.pop(physical_id, None)
    _dynamodb.drop_stream_records(physical_id, _dynamodb._tables.pop(physical_id, None))


def _ddb_update_call(data):
    resp = _dynamodb._update_table(data)
    if resp[0] >= 400:
        raise ValueError(f"AWS::DynamoDB::Table update failed: {resp[2]!r}")
    # CloudFormation completes the update only once an added index is ACTIVE.
    _dynamodb.finish_gsi_builds(_dynamodb._tables.get(data["TableName"]) or {})


def _ddb_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a table in place through UpdateTable, keeping its items.

    KeySchema and LocalSecondaryIndexes are treated as create-only, following
    the CloudFormation registry: changing them replaces the table. With an
    explicit, unchanged TableName that replacement is refused (the
    _CUSTOM_NAME_REPLACEMENT rule for attribute-type changes, extended to the
    other immutable shapes); an auto-named table is re-created under its
    deterministic physical name.
    """
    name = new_props.get("TableName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=255
    )
    table = _dynamodb._tables.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if table is not None else None, _ddb_create, _ddb_delete,
    )
    if replaced is not None:
        return replaced

    if (old_props.get("KeySchema") != new_props.get("KeySchema")
            or old_props.get("LocalSecondaryIndexes") != new_props.get("LocalSecondaryIndexes")):
        if old_props.get("TableName"):
            raise ValueError(
                "CloudFormation cannot update a stack when a custom-named "
                f"resource requires replacing. Rename {name} and update the "
                "stack again."
            )
        # Not routed through _delete_predecessor: the emulator's generated
        # name is deterministic, so the table comes back under the same name
        # and the old one is lost even under UpdateReplacePolicy Retain (AWS
        # would mint a new name and keep the old table).
        _ddb_delete(physical_id, old_props)
        return _ddb_create(logical_id or physical_id, new_props, stack_name)

    _reconcile_tag_list(
        _dynamodb._tags.setdefault(table["TableArn"], []), old_props, new_props)

    data = {"TableName": name}
    old_billing = old_props.get("BillingMode", "PROVISIONED")
    new_billing = new_props.get("BillingMode", "PROVISIONED")
    if old_billing != new_billing:
        data["BillingMode"] = new_billing
    if (new_billing == "PROVISIONED"
            and old_props.get("ProvisionedThroughput") != new_props.get("ProvisionedThroughput")
            and new_props.get("ProvisionedThroughput")):
        data["ProvisionedThroughput"] = new_props["ProvisionedThroughput"]
    old_stream = old_props.get("StreamSpecification")
    new_stream = new_props.get("StreamSpecification")
    if old_stream != new_stream:
        if new_stream:
            if new_stream.get("StreamViewType") and "StreamEnabled" not in new_stream:
                new_stream = {**new_stream, "StreamEnabled": True}
            data["StreamSpecification"] = new_stream
        elif (table.get("StreamSpecification") or {}).get("StreamEnabled"):
            # AWS refuses to disable a stream the table doesn't have.
            data["StreamSpecification"] = {"StreamEnabled": False}
    if old_props.get("SSESpecification") != new_props.get("SSESpecification"):
        data["SSESpecification"] = new_props.get("SSESpecification") or {"Enabled": False}
    if old_props.get("DeletionProtectionEnabled") != new_props.get("DeletionProtectionEnabled"):
        data["DeletionProtectionEnabled"] = new_props.get("DeletionProtectionEnabled", False)
    if len(data) > 1:
        _ddb_update_call(data)
    _ddb_apply_ttl(name, old_props.get("TimeToLiveSpecification"), new_props.get("TimeToLiveSpecification"))

    # GSIs reconcile through GlobalSecondaryIndexUpdates, one action per call
    # as on AWS (and as _update_table's duplicate-index guard expects). A GSI
    # whose definition changed is deleted and re-created.
    old_gsis = {g["IndexName"]: g for g in old_props.get("GlobalSecondaryIndexes", [])}
    new_gsis = {g["IndexName"]: g for g in new_props.get("GlobalSecondaryIndexes", [])}
    for idx_name in sorted(old_gsis.keys() - new_gsis.keys()):
        _ddb_update_call({"TableName": name, "GlobalSecondaryIndexUpdates": [
            {"Delete": {"IndexName": idx_name}}]})
    for idx_name in sorted(new_gsis.keys() & old_gsis.keys()):
        if old_gsis[idx_name] != new_gsis[idx_name]:
            _ddb_update_call({"TableName": name, "GlobalSecondaryIndexUpdates": [
                {"Delete": {"IndexName": idx_name}}]})
            _ddb_update_call({
                "TableName": name,
                "AttributeDefinitions": new_props.get("AttributeDefinitions", []),
                "GlobalSecondaryIndexUpdates": [{"Create": new_gsis[idx_name]}],
            })
    for idx_name in sorted(new_gsis.keys() - old_gsis.keys()):
        _ddb_update_call({
            "TableName": name,
            "AttributeDefinitions": new_props.get("AttributeDefinitions", []),
            "GlobalSecondaryIndexUpdates": [{"Create": new_gsis[idx_name]}],
        })

    return name, _ddb_attrs(table)


def _ddb_attrs(table):
    attrs = {"Arn": table["TableArn"]}
    if table.get("LatestStreamArn") and (table.get("StreamSpecification") or {}).get("StreamEnabled"):
        attrs["StreamArn"] = table["LatestStreamArn"]
    return attrs


def _ddb_import(identifier):
    name = identifier["TableName"]
    return name, _ddb_attrs(_dynamodb._tables[name])


def _ddb_global_table_create(logical_id, props, stack_name):
    """Provision an AWS::DynamoDB::GlobalTable.

    GlobalTable's CFN schema diverges from Table's in three places that affect
    a single-process emulator:
      * No `ProvisionedThroughput` — capacity comes from
        `WriteProvisionedThroughputSettings` and `ReadProvisionedThroughputSettings`,
        each wrapping a `<Read|Write>CapacityAutoScalingSettings.MinCapacity`.
      * `Replicas` is required (one entry per region). Cross-region replication
        has no meaning here, so we accept the field and ignore its contents.
      * Multi-region settings (`MultiRegionConsistency`, `GlobalTableWitnesses`,
        `GlobalTableSourceArn`, `WarmThroughput`) are accepted and ignored.

    Everything else (`KeySchema`, `AttributeDefinitions`, `BillingMode`, GSIs,
    LSIs, `StreamSpecification`, `SSESpecification`, `TimeToLiveSpecification`,
    `TableName`) routes through the regular Table provisioner.
    """
    translated = dict(props)
    translated.pop("Replicas", None)
    translated.pop("MultiRegionConsistency", None)
    translated.pop("GlobalTableWitnesses", None)
    translated.pop("GlobalTableSourceArn", None)
    translated.pop("WarmThroughput", None)
    translated.pop("WriteOnDemandThroughputSettings", None)
    translated.pop("ReadOnDemandThroughputSettings", None)

    write = (props.get("WriteProvisionedThroughputSettings") or {})
    read = (props.get("ReadProvisionedThroughputSettings") or {})
    write_cap = (write.get("WriteCapacityAutoScalingSettings") or {}).get("MinCapacity")
    read_cap = (read.get("ReadCapacityAutoScalingSettings") or {}).get("MinCapacity")
    if write_cap is not None or read_cap is not None:
        translated["ProvisionedThroughput"] = {
            "WriteCapacityUnits": int(write_cap) if write_cap is not None else 5,
            "ReadCapacityUnits": int(read_cap) if read_cap is not None else 5,
        }
    translated.pop("WriteProvisionedThroughputSettings", None)
    translated.pop("ReadProvisionedThroughputSettings", None)

    return _ddb_create(logical_id, translated, stack_name)


def _ddb_global_table_delete(physical_id, props):
    _ddb_delete(physical_id, props)


# --- Lambda Function ---

def _zip_inline(source: str | None, handler: str, runtime: str = "python3.12") -> bytes | None:
    """Wrap inline ZipFile source code into a real zip archive."""
    if not source:
        return None
    module = handler.split(".")[0] if handler and "." in handler else "index"
    ext = ".js" if runtime.startswith("nodejs") else ".py"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{module}{ext}", source)
    return buf.getvalue()


def _lambda_create(logical_id, props, stack_name):
    name = props.get("FunctionName") or _physical_name(stack_name, logical_id, max_len=64)
    arn = f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{name}"
    code = props.get("Code", {})
    image_uri = code.get("ImageUri")
    # An Image-package function carries no Runtime/Handler on AWS — both are
    # empty, exactly as the Lambda API's _build_config sets them. Only a Zip
    # package gets the python3.12/index.handler defaults.
    is_image = props.get("PackageType") == "Image" or bool(image_uri)
    runtime = props.get("Runtime", "" if is_image else "python3.12")
    handler = props.get("Handler", "" if is_image else "index.handler")
    role = props.get("Role", f"arn:aws:iam::{get_account_id()}:role/dummy-role")
    timeout = int(props.get("Timeout", 3))
    memory = int(props.get("MemorySize", 128))
    err = _lambda_svc._memory_size_error({"MemorySize": memory})
    if err:
        raise ValueError(f"AWS::Lambda::Function create failed: {err[2]!r}")
    env_vars = props.get("Environment", {}).get("Variables", {})
    description = props.get("Description", "")
    # The Lambda API's own resolution, so a template cannot attach a foreign
    # layer the API would refuse.
    layers, err = _lambda_svc._normalize_layer_attachments(props.get("Layers"))
    if err:
        raise ValueError(f"AWS::Lambda::Function layer attachment failed: {err[2]!r}")

    # Resolve the actual code bytes:
    #  - inline ZipFile is wrapped to a real zip archive
    #  - S3{Bucket,Key,ObjectVersion} fetches from the in-memory S3
    #    service so AWS::Lambda::Function deployments backed by S3 work
    #    end-to-end (matching real CFN). Falls back to inline if S3
    #    fetch fails.
    code_zip = _zip_inline(code.get("ZipFile"), handler, runtime)
    if code_zip is None and code.get("S3Bucket") and code.get("S3Key"):
        region_error = _lambda_svc.s3_code_region_message(code["S3Bucket"])
        if region_error:
            raise ValueError(region_error)
        code_zip = _lambda_svc._fetch_code_from_s3(
            code["S3Bucket"],
            code["S3Key"],
            version_id=code.get("S3ObjectVersion"),
        )

    code_size = len(code_zip) if code_zip else 0
    code_sha = (
        base64.b64encode(hashlib.sha256(code_zip).digest()).decode()
        if code_zip else "cfn-deployed"
    )

    func = {
        "config": {
            "FunctionName": name,
            "FunctionArn": arn,
            "Runtime": runtime,
            "Role": role,
            "Handler": handler,
            "CodeSize": code_size,
            "Description": description,
            "Timeout": timeout,
            "MemorySize": memory,
            "LastModified": now_iso(),
            "CodeSha256": code_sha,
            "Version": "$LATEST",
            "Environment": {"Variables": env_vars},
            "Layers": layers,
            "State": "Active",
            "LastUpdateStatus": "Successful",
            "PackageType": "Image" if is_image else "Zip",
            "Architectures": props.get("Architectures", ["x86_64"]),
            "EphemeralStorage": {"Size": props.get("EphemeralStorage", {}).get("Size", 512)},
            "TracingConfig": props.get("TracingConfig", {"Mode": "PassThrough"}),
            "LoggingConfig": props.get("LoggingConfig", {"LogFormat": "Text", "LogGroup": f"/aws/lambda/{name}"}),
            "SnapStart": _lambda_svc._snapstart_response(props.get("SnapStart")),
            "VpcConfig": _lambda_svc._vpc_config_with_id(props.get("VpcConfig")),
            "RevisionId": new_uuid(),
        },
        "code_zip": code_zip,
        "code_s3_bucket": code.get("S3Bucket"),
        "code_s3_key": code.get("S3Key"),
        "code_s3_object_version": code.get("S3ObjectVersion"),
        "versions": {},
        "next_version": 1,
        "tags": _tag_map(props.get("Tags")),
        "policy": {"Version": "2012-10-17", "Id": "default", "Statement": []},
        "event_invoke_config": None,
        "event_invoke_configs": {},
        "aliases": {},
        "concurrency": None,
        "provisioned_concurrency": {},
        # As CreateFunction: only a template naming an architecture pins the container platform.
        "architectures_declared": "Architectures" in props,
    }
    if is_image:
        # Mirror the Lambda API's image response: ImageUri echoed on the config,
        # plus ImageConfigResponse when an ImageConfig (Command/EntryPoint/
        # WorkingDirectory) is supplied. GetFunction reads these back.
        func["config"]["ImageUri"] = image_uri
        if props.get("ImageConfig"):
            func["config"]["ImageConfigResponse"] = {"ImageConfig": props["ImageConfig"]}
    if props.get("CapacityProviderConfig"):
        func["config"]["CapacityProviderConfig"] = props["CapacityProviderConfig"]
    if "DurableConfig" in props:
        func["config"]["DurableConfig"] = _lambda_svc.durable_config(props["DurableConfig"])
    replaced = name in _lambda_svc._functions
    _lambda_svc._functions[name] = func
    # On a stack UPDATE this re-provisions over an existing function; recycle the
    # warm worker + docker pool so the new code/config load on the next invoke
    # (#897). No-op on first create (no worker spawned yet).
    _lambda_svc.invalidate_worker(name)
    _lambda_svc._pool_kill_function(get_account_id(), name)
    if replaced:
        _lambda_svc._sweep_extract_cache()
    return name, {"Arn": arn}


def _lambda_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a function in place via UpdateFunctionCode/-Configuration.

    The create fallback used to rebuild the whole function record on every
    stack update, wiping everything CloudFormation doesn't own on AWS either:
    published versions, aliases, the resource policy, tags, event invoke
    configs. Going through the Lambda module's own update paths keeps them.

    FunctionName, PackageType and TenancyConfig are replaced in ``_update_resource``;
    adding or removing DurableConfig replaces the function, changing its members does not.
    """
    name = new_props.get("FunctionName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=64
    )
    func = _lambda_svc._functions.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if func is not None else None, _lambda_create, _lambda_delete,
    )
    if replaced is not None:
        return replaced

    if _requires_replacement("AWS::Lambda::Function", old_props, new_props):
        created = _seeded_create(_lambda_create, logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_lambda_delete, physical_id, old_props)
        return created

    code = new_props.get("Code", {})
    image_uri = code.get("ImageUri")
    is_image = new_props.get("PackageType") == "Image" or bool(image_uri)
    replacing = is_image != (func["config"].get("PackageType") == "Image")
    if replacing:
        # The re-provision replaces the whole function record under the same
        # name — a stale warm worker or pooled container would keep serving
        # the old package. Invalidate both, the way _update_code does.
        _lambda_svc.invalidate_worker(
            name, account=get_account_id(), region=get_region()
        )
        _lambda_svc._pool_kill_function(get_account_id(), name)
        return _lambda_create(logical_id or physical_id, new_props, stack_name)

    runtime = new_props.get("Runtime", "" if is_image else "python3.12")
    handler = new_props.get("Handler", "" if is_image else "index.handler")

    if code != old_props.get("Code", {}):
        if is_image:
            code_data = {"ImageUri": image_uri}
        elif code.get("ZipFile"):
            code_data = {
                "ZipFile": base64.b64encode(
                    _zip_inline(code["ZipFile"], handler, runtime)
                ).decode()
            }
        else:
            code_data = {
                "S3Bucket": code.get("S3Bucket"),
                "S3Key": code.get("S3Key"),
                "S3ObjectVersion": code.get("S3ObjectVersion"),
            }
        resp = _lambda_svc._update_code(name, code_data)
        if resp[0] >= 400:
            raise ValueError(f"AWS::Lambda::Function code update failed: {resp[2]!r}")

    # The same property-to-config mapping (defaults included) the create path
    # applies, so a property removed from the template reverts to its default,
    # as it does on AWS.
    config_data = {
        "Runtime": runtime,
        "Handler": handler,
        "Role": new_props.get("Role", f"arn:aws:iam::{get_account_id()}:role/dummy-role"),
        "Timeout": int(new_props.get("Timeout", 3)),
        "MemorySize": int(new_props.get("MemorySize", 128)),
        "Description": new_props.get("Description", ""),
        "Environment": {"Variables": new_props.get("Environment", {}).get("Variables", {})},
        "Layers": new_props.get("Layers", []),
        "TracingConfig": new_props.get("TracingConfig", {"Mode": "PassThrough"}),
        "EphemeralStorage": {"Size": new_props.get("EphemeralStorage", {}).get("Size", 512)},
        "LoggingConfig": new_props.get(
            "LoggingConfig", {"LogFormat": "Text", "LogGroup": f"/aws/lambda/{name}"}
        ),
        "Architectures": new_props.get("Architectures", ["x86_64"]),
        "SnapStart": new_props.get("SnapStart", {"ApplyOn": "None"}),
        "VpcConfig": new_props.get("VpcConfig"),
    }
    if new_props.get("ImageConfig"):
        config_data["ImageConfig"] = new_props["ImageConfig"]
    if new_props.get("DurableConfig"):
        config_data["DurableConfig"] = _lambda_svc.durable_config(new_props["DurableConfig"])
    resp = _lambda_svc._update_config(name, config_data)
    if resp[0] >= 400:
        raise ValueError(f"AWS::Lambda::Function configuration update failed: {resp[2]!r}")
    # The template is the whole desired state: an update declares what a create of it would.
    func["architectures_declared"] = "Architectures" in new_props
    if not func["architectures_declared"]:
        # A container spawned while the flag read True would stay pooled pinned.
        _lambda_svc.invalidate_worker(name, qualifier="$LATEST")
        _lambda_svc._pool_kill_function(get_account_id(), name)
    _reconcile_tag_map(func.setdefault("tags", {}), old_props, new_props)
    return name, {"Arn": func["config"]["FunctionArn"]}


def _lambda_import(identifier):
    name = identifier["FunctionName"]
    return name, {"Arn": _lambda_svc._functions[name]["config"]["FunctionArn"]}


def _lambda_delete(physical_id, props):
    _lambda_svc._functions.pop(physical_id, None)
    # As DeleteFunction: a warm container would otherwise outlive the function.
    _lambda_svc.invalidate_worker(physical_id, account=get_account_id(), region=get_region())
    _lambda_svc._pool_kill_function(get_account_id(), physical_id)
    # The function may have held the last reference to a deleted layer version.
    _lambda_svc._sweep_extract_cache()


def _lambda_url_target(props):
    func, func_name, _resource_arn, target_qualifier = _lambda_function_for_cfn_ref(
        props.get("TargetFunctionArn", "")
    )
    qualifier = props.get("Qualifier") or target_qualifier
    return func, func_name, qualifier


def _lambda_url_config_data(props):
    data = {
        "AuthType": props.get("AuthType", "NONE"),
        "InvokeMode": props.get("InvokeMode", "BUFFERED"),
    }
    if "Cors" in props:
        data["Cors"] = props["Cors"]
    return data


def _lambda_url_attributes(config):
    return {
        "FunctionArn": config["FunctionArn"],
        "FunctionUrl": config["FunctionUrl"],
    }


def _lambda_url_create(logical_id, props, stack_name):
    func, func_name, qualifier = _lambda_url_target(props)
    if not func:
        raise ValueError(f"Lambda function not found: {props.get('TargetFunctionArn', '')}")
    status, _headers, body = _lambda_svc._create_function_url_config(
        func_name, _lambda_url_config_data(props), qualifier,
    )
    if status >= 400:
        raise ValueError(f"AWS::Lambda::Url create failed: {body!r}")
    config = json.loads(body)
    resource_name = _lambda_svc._url_config_key(func_name, qualifier)
    return resource_name, _lambda_url_attributes(config)


def _lambda_url_update(physical_id, old_props, new_props, stack_name):
    if any(
        new_props.get(key) != old_props.get(key)
        for key in ("TargetFunctionArn", "Qualifier")
    ):
        new_id, attrs = _lambda_url_create(physical_id, new_props, stack_name)
        _delete_predecessor(_lambda_url_delete, physical_id, old_props)
        return new_id, attrs

    _func, func_name, qualifier = _lambda_url_target(new_props)
    data = _lambda_url_config_data(new_props)
    if "Cors" not in new_props and "Cors" in old_props:
        data["Cors"] = {}
    status, _headers, body = _lambda_svc._update_function_url_config(
        func_name, data, qualifier,
    )
    if status >= 400:
        raise ValueError(f"AWS::Lambda::Url update failed: {body!r}")
    return physical_id, _lambda_url_attributes(json.loads(body))


def _lambda_url_delete(physical_id, props):
    _lambda_svc._function_urls.pop(physical_id, None)


# --- IAM Role ---

def _validate_iam_identity_tag_keys(resource_type, tags):
    """IAM's refusal of user/role tag keys that repeat without case, before any state changes."""
    if _iam._identity_tags_have_duplicate_keys([{"Key": t.get("Key", "")} for t in tags]):
        raise ValueError(_iam.DUPLICATE_IDENTITY_TAG_KEYS)


def _validate_iam_role_trust_policy(props):
    """IAM's refusal of a NotPrincipal trust policy, before any state changes."""
    trust_err = _iam._trust_policy_not_principal_error(props.get("AssumeRolePolicyDocument"))
    if trust_err:
        raise ValueError(trust_err)


def _iam_role_boundary(props, action):
    """The template's permissions boundary, refused as CreateRole and PutRolePermissionsBoundary refuse it."""
    boundary = props.get("PermissionsBoundary")
    error = boundary and _iam._boundary_policy_error(boundary)
    if error:
        _rds_raise(error[0], error[2], "AWS::IAM::Role", action)
    return boundary or None


def _iam_role_create(logical_id, props, stack_name):
    _validate_iam_identity_tag_keys("AWS::IAM::Role", props.get("Tags") or [])
    _validate_iam_role_trust_policy(props)
    name = props.get("RoleName") or _physical_name(stack_name, logical_id, max_len=64)
    arn = f"arn:aws:iam::{get_account_id()}:role{props.get('Path', '/')}{name}"
    role_id = "AROA" + new_uuid().replace("-", "")[:17].upper()
    assume_doc = props.get("AssumeRolePolicyDocument", {})
    if isinstance(assume_doc, dict):
        assume_doc = json.dumps(assume_doc)

    role = {
        "RoleName": name,
        "Arn": arn,
        "RoleId": role_id,
        "CreateDate": now_iso(),
        "Path": props.get("Path", "/"),
        "AssumeRolePolicyDocument": assume_doc,
        "Description": props.get("Description", ""),
        "MaxSessionDuration": int(props.get("MaxSessionDuration", 3600)),
        "PermissionsBoundary": _iam_role_boundary(props, "create"),
        "AttachedPolicies": [],
        "InlinePolicies": {},
        "Tags": [],
    }

    # ManagedPolicyArns. Attach through the IAM module so the record carries the
    # bare ARN every reader expects and AttachmentCount tracks, exactly as
    # AttachRolePolicy would: a dict here made GetAccountAuthorizationDetails
    # and ListAttachedRolePolicies fail on _policies.get(<dict>), and left the
    # attachment invisible to ListEntitiesForPolicy.
    for policy_arn in props.get("ManagedPolicyArns", []):
        _iam.attach_managed_policy(role, policy_arn)

    # Inline Policies
    policies = props.get("Policies", [])
    for pol in policies:
        pol_name = pol.get("PolicyName", "")
        pol_doc = pol.get("PolicyDocument", {})
        if isinstance(pol_doc, dict):
            pol_doc = json.dumps(pol_doc)
        role["InlinePolicies"][pol_name] = pol_doc

    # Tags
    tags = props.get("Tags", [])
    for t in tags:
        role["Tags"].append({"Key": t.get("Key", ""), "Value": t.get("Value", "")})

    _iam._roles[name] = role
    return name, {"Arn": arn, "RoleId": role_id}


def _iam_role_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a role in place, keeping its ARN and RoleId.

    RoleName and Path are replaced in ``_update_resource``; the rest updates
    in place, so policies attached from outside the template survive.
    """
    _validate_iam_identity_tag_keys("AWS::IAM::Role", new_props.get("Tags") or [])
    _validate_iam_role_trust_policy(new_props)
    name = new_props.get("RoleName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=64
    )
    role = _iam._roles.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if role is not None else None,
        _iam_role_create, _iam_role_delete,
    )
    if replaced is not None:
        return replaced

    if new_props.get("PermissionsBoundary") != old_props.get("PermissionsBoundary"):
        role["PermissionsBoundary"] = _iam_role_boundary(new_props, "update")
    assume_doc = new_props.get("AssumeRolePolicyDocument", {})
    if isinstance(assume_doc, dict):
        assume_doc = json.dumps(assume_doc)
    role["AssumeRolePolicyDocument"] = assume_doc
    role["Description"] = new_props.get("Description", "")
    role["MaxSessionDuration"] = int(new_props.get("MaxSessionDuration", 3600))

    old_managed = set(old_props.get("ManagedPolicyArns", []))
    new_managed = set(new_props.get("ManagedPolicyArns", []))
    for policy_arn in sorted(old_managed - new_managed):
        _iam.detach_managed_policy(role, policy_arn)
    for policy_arn in sorted(new_managed - old_managed):
        _iam.attach_managed_policy(role, policy_arn)

    # Reconcile only the template's own inline policies — one added with
    # PutRolePolicy outside the stack survives an update, as on AWS.
    old_inline = {p.get("PolicyName", "") for p in old_props.get("Policies", [])}
    new_inline = {}
    for pol in new_props.get("Policies", []):
        pol_doc = pol.get("PolicyDocument", {})
        if isinstance(pol_doc, dict):
            pol_doc = json.dumps(pol_doc)
        new_inline[pol.get("PolicyName", "")] = pol_doc
    for pol_name in old_inline - new_inline.keys():
        role["InlinePolicies"].pop(pol_name, None)
    role["InlinePolicies"].update(new_inline)
    role["Tags"] = [
        {"Key": t.get("Key", ""), "Value": t.get("Value", "")}
        for t in new_props.get("Tags", [])
    ]
    return name, {"Arn": role["Arn"], "RoleId": role["RoleId"]}


def _iam_role_import(identifier):
    name = identifier["RoleName"]
    role = _iam._roles[name]
    return name, {"Arn": role["Arn"], "RoleId": role["RoleId"]}


def _iam_role_delete(physical_id, props):
    role = _iam._roles.pop(physical_id, None)
    if role:
        # DeleteRole requires the managed policies detached first; going
        # through the helper keeps each policy's AttachmentCount honest
        # instead of leaking the attachment on the surviving policy record.
        for policy_arn in list(role.get("AttachedPolicies", [])):
            _iam.detach_managed_policy(role, policy_arn)


# --- IAM User ---

def _iam_user_call(fn, params, action):
    status, _headers, body = fn(params)
    if status >= 400:
        _rds_raise(status, body, "AWS::IAM::User", action)


def _iam_user_policies(props):
    out = {}
    for pol in props.get("Policies") or []:
        doc = pol.get("PolicyDocument", {})
        out[pol.get("PolicyName", "")] = doc if isinstance(doc, str) else json.dumps(doc)
    return out


def _iam_user_login_profile(name, old, new, action):
    if old == new:
        return
    if not new:
        _iam_user_call(_iam._delete_login_profile, {"UserName": name}, action)
        return
    params = {"UserName": name, "Password": new.get("Password", ""),
              "PasswordResetRequired": str(_cfn_bool(new.get("PasswordResetRequired", False))).lower()}
    _iam_user_call(_iam._update_login_profile if old else _iam._create_login_profile, params, action)


def _iam_user_reconcile(name, old_props, new_props, action):
    """Bring groups, managed and inline policies, boundary and login profile to the template."""
    old_groups, new_groups = set(old_props.get("Groups") or []), set(new_props.get("Groups") or [])
    for group in sorted(old_groups - new_groups):
        _iam_user_call(_iam._remove_user_from_group, {"UserName": name, "GroupName": group}, action)
    for group in sorted(new_groups - old_groups):
        _iam_user_call(_iam._add_user_to_group, {"UserName": name, "GroupName": group}, action)
    old_managed = set(old_props.get("ManagedPolicyArns") or [])
    new_managed = set(new_props.get("ManagedPolicyArns") or [])
    for arn in sorted(old_managed - new_managed):
        _iam_user_call(_iam._detach_user_policy, {"UserName": name, "PolicyArn": arn}, action)
    for arn in sorted(new_managed - old_managed):
        _iam_user_call(_iam._attach_user_policy, {"UserName": name, "PolicyArn": arn}, action)
    old_inline, new_inline = _iam_user_policies(old_props), _iam_user_policies(new_props)
    for policy_name in sorted(old_inline.keys() - new_inline.keys()):
        _iam_user_call(_iam._delete_user_policy, {"UserName": name, "PolicyName": policy_name}, action)
    for policy_name, doc in new_inline.items():
        if old_inline.get(policy_name) != doc:
            _iam_user_call(_iam._put_user_policy,
                           {"UserName": name, "PolicyName": policy_name, "PolicyDocument": doc}, action)
    old_boundary, new_boundary = old_props.get("PermissionsBoundary"), new_props.get("PermissionsBoundary")
    if new_boundary and new_boundary != old_boundary:
        _iam_user_call(_iam._put_user_permissions_boundary,
                       {"UserName": name, "PermissionsBoundary": new_boundary}, action)
    elif old_boundary and not new_boundary:
        _iam_user_call(_iam._delete_user_permissions_boundary, {"UserName": name}, action)
    _iam_user_login_profile(name, old_props.get("LoginProfile"), new_props.get("LoginProfile"), action)


def _iam_user_create(logical_id, props, stack_name):
    name = props.get("UserName") or _physical_name(stack_name, logical_id, max_len=64)
    _iam_user_call(_iam._create_user, {"UserName": name, **_ec_query({
        k: props[k] for k in ("Path", "PermissionsBoundary", "Tags") if props.get(k)})}, "create")
    try:
        _iam_user_reconcile(name, {"PermissionsBoundary": props.get("PermissionsBoundary")}, props, "create")
    except ValueError:
        _iam_user_delete(name, props)
        raise
    return name, {"Arn": _iam._users[name]["Arn"]}


def _iam_user_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    _validate_iam_identity_tag_keys("AWS::IAM::User", new_props.get("Tags") or [])
    user = _iam._users.get(physical_id)
    if user is None:
        return _iam_user_create(logical_id or physical_id, new_props, stack_name)
    path = new_props.get("Path") or "/"
    if path != user["Path"]:
        user["Path"] = path
        user["Arn"] = f"arn:aws:iam::{get_account_id()}:user{path}{physical_id}"
    _iam_user_reconcile(physical_id, old_props, new_props, "update")
    old_tags, new_tags = [
        {_iam._identity_tag_key(k): (k, v) for k, v in _tag_map(props.get("Tags")).items()}
        for props in (old_props, new_props)
    ]
    removed = [old_tags[k][0] for k in sorted(old_tags.keys() - new_tags.keys())]
    if removed:
        _iam_user_call(_iam._untag_user, {"UserName": physical_id, **_ec_query({"TagKeys": removed})}, "update")
    changed = [{"Key": key, "Value": value} for k, (key, value) in new_tags.items()
               if old_tags.get(k) != (key, value)]
    if changed:
        _iam_user_call(_iam._tag_user, {"UserName": physical_id, **_ec_query({"Tags": changed})}, "update")
    return physical_id, {"Arn": user["Arn"]}


def _iam_user_delete(physical_id, props):
    user = _iam._users.get(physical_id)
    if user is None:
        return
    for group in _iam._groups.values():
        if physical_id in group.get("Users", []):
            group["Users"].remove(physical_id)
    for arn in list(user.get("AttachedPolicies", [])):
        _iam.detach_managed_policy(user, arn)
    _iam._user_inline_policies.pop(physical_id, None)
    _iam._login_profiles.pop(physical_id, None)
    _iam_user_call(_iam._delete_user, {"UserName": physical_id}, "delete")


# --- IAM Policy ---
#
# AWS::IAM::ManagedPolicy creates a managed policy and attaches it;
# AWS::IAM::Policy embeds an inline policy on every Role, User and Group it
# names, as PutRolePolicy / PutUserPolicy / PutGroupPolicy do. Both carry the
# same Roles / Users / Groups properties, which is why they are easy to
# confuse. The helpers below serve the managed policy; the inline ones follow.

def _attach_policy_to_entities(arn, props):
    """Attach an AWS::IAM::ManagedPolicy to the Roles / Users / Groups it names.

    Attaching through the IAM module keeps AttachedPolicies a list of bare ARNs
    and AttachmentCount in step, exactly as AttachRolePolicy does.
    """
    for prop, store in (("Roles", _iam._roles),
                        ("Users", _iam._users),
                        ("Groups", _iam._groups)):
        for entity_name in props.get(prop, []) or []:
            entity = store.get(entity_name)
            if entity is not None:
                _iam.attach_managed_policy(entity, arn)


def _iam_policy_set_document(arn, record, document, resource_type):
    """A new PolicyDocument becomes a new default policy version through the
    IAM module's own CreatePolicyVersion (pruning the oldest non-default
    version at the five-version cap first, like the CFN handler), so the
    policy id, the creation date and the attachments stay. Managed policies
    only: an inline policy has no versions."""
    versions = record["Versions"]
    surplus = len(versions) - _IAM_POLICY_VERSION_LIMIT + 1
    if surplus > 0:
        prunable = sorted(
            (v["VersionId"] for v in versions.values() if not v["IsDefaultVersion"]),
            key=lambda vid: int(vid.lstrip("v")),
        )
        for version_id in prunable[:surplus]:
            _iam._delete_policy_version({"PolicyArn": arn, "VersionId": version_id})
    if not isinstance(document, str):
        document = json.dumps(document)
    resp = _iam._create_policy_version({
        "PolicyArn": arn,
        "PolicyDocument": document,
        "SetAsDefault": "true",
    })
    if resp[0] >= 400:
        raise ValueError(f"{resource_type} update failed: {resp[2]!r}")


def _iam_policy_reconcile_entities(arn, old_props, new_props):
    """Attach the managed policy to the Roles / Users / Groups the new template
    names and detach it from the ones the old template named, through the IAM
    helpers so AttachmentCount stays in step."""
    for prop, store in (("Roles", _iam._roles),
                        ("Users", _iam._users),
                        ("Groups", _iam._groups)):
        old_names = set(old_props.get(prop, []) or [])
        new_names = set(new_props.get(prop, []) or [])
        for entity_name in sorted(old_names - new_names):
            entity = store.get(entity_name)
            if entity is not None:
                _iam.detach_managed_policy(entity, arn)
        for entity_name in sorted(new_names - old_names):
            entity = store.get(entity_name)
            if entity is not None:
                _iam.attach_managed_policy(entity, arn)


def _iam_policy_remove(arn, props):
    """Detach the managed policy from every Role / User / Group the template
    named, through the IAM helpers so AttachmentCount follows, then drop the
    record."""
    _iam_policy_reconcile_entities(arn, props, {})
    _iam._policies.pop(arn, None)


# The AWS::IAM::Policy (inline) handlers.

def _iam_inline_policy_targets(props):
    """The entities an AWS::IAM::Policy names, with the IAM handlers for each.

    Through the handlers, not the stores: a role keeps its inline policies on
    the role record, users and groups in the _user_inline_policies /
    _group_inline_policies sidecars. A named entity that does not exist is
    skipped, as attaching did before.
    """
    for prop, param, store, put, remove in (
        ("Roles", "RoleName", _iam._roles,
         _iam._put_role_policy, _iam._delete_role_policy),
        ("Users", "UserName", _iam._users,
         _iam._put_user_policy, _iam._delete_user_policy),
        ("Groups", "GroupName", _iam._groups,
         _iam._put_group_policy, _iam._delete_group_policy),
    ):
        for entity_name in props.get(prop, []) or []:
            if store.get(entity_name) is not None:
                yield param, entity_name, put, remove


def _iam_policy_require_entities(props):
    """Raise the sentence IAM answers for the first entity the props name that
    does not exist.

    Measured: a stack whose AWS::IAM::Policy names a role, user or group that
    is not there reports CREATE_FAILED for the resource, with "The <kind> with
    name <name> cannot be found." from IAM as the reason. Called before the
    first document is written, so a failed resource leaves no half written
    policy behind.
    """
    for prop, kind, store in (("Roles", "role", _iam._roles),
                              ("Users", "user", _iam._users),
                              ("Groups", "group", _iam._groups)):
        for entity_name in props.get(prop, []) or []:
            if store.get(entity_name) is None:
                raise ValueError(f"The {kind} with name {entity_name} cannot be found.")


def _iam_policy_require_valid_document(props):
    """Raise the MalformedPolicyDocument sentence for a PolicyDocument that
    does not validate.

    _iam_policy_put only sees a malformed document at the first entity's put,
    which on an update runs after the old policies came off. Called ahead of
    create and update, after the entities are resolved, so a malformed
    document never reaches the drops or the writes.
    """
    from ministack.core.iam_evaluator import validate_policy_document
    validation_err = validate_policy_document(props.get("PolicyDocument", {}))
    if validation_err:
        raise ValueError(validation_err)


def _iam_policy_put(props, name):
    """Embed the PolicyDocument on every entity the resource names.

    The document is stored as a JSON string, the shape AWS::IAM::Role's own
    Policies property already writes and the shape
    GetAccountAuthorizationDetails URL-quotes when it renders these.
    """
    document = props.get("PolicyDocument", {})
    if not isinstance(document, str):
        document = json.dumps(document)
    for param, entity_name, put, _remove in _iam_inline_policy_targets(props):
        resp = put({param: entity_name,
                    "PolicyName": name,
                    "PolicyDocument": document})
        if resp[0] >= 400:
            raise ValueError(
                f"AWS::IAM::Policy {name} could not be put on {entity_name}: {resp[2]!r}"
            )


def _iam_policy_drop(props, name):
    """Remove the named inline policy from every entity the props name.

    A not-found answer is ignored on purpose: the entity may already have been
    deleted earlier in the same stack teardown, and the policy may already have
    been removed under this name by a rename earlier in the same update.
    """
    for param, entity_name, _put, remove in _iam_inline_policy_targets(props):
        remove({param: entity_name, "PolicyName": name})


def _iam_policy_create(logical_id, props, stack_name):
    """Embed the inline policy on every entity the resource names.

    The physical id is generated, not the PolicyName: measured, a stack with an
    explicit PolicyName answers Ref with an opaque id. _physical_name hashes the
    stack and logical id, so it is stable across updates and two stacks sharing
    a PolicyName still get ids of their own.
    """
    physical_id = _physical_name(stack_name, logical_id, max_len=128)
    _iam_policy_require_entities(props)
    _iam_policy_require_valid_document(props)
    _iam_policy_put(props, props.get("PolicyName") or physical_id)
    return physical_id, {"Id": physical_id}


def _iam_policy_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update the inline policy in place, as PutRolePolicy / PutUserPolicy /
    PutGroupPolicy do on AWS: every property of AWS::IAM::Policy, PolicyName
    included, updates with no interruption
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-iam-policy.html).

    The physical id comes back unchanged: the engine reads a changed one as a
    replacement and deletes the predecessor, which for an inline policy keyed by
    entity and name would delete what this update just wrote.
    """
    old_name = old_props.get("PolicyName") or physical_id
    new_name = new_props.get("PolicyName") or physical_id

    # Validated before anything comes off: the rollback does not resend a failed update.
    _iam_policy_require_entities(new_props)
    _iam_policy_require_valid_document(new_props)

    # Whatever the old template left behind has to come off first: everything
    # under the old name if the name changed, and the entities this template
    # no longer lists.
    if new_name != old_name:
        _iam_policy_drop(old_props, old_name)
    departed = {
        prop: [name for name in (old_props.get(prop) or [])
               if name not in (new_props.get(prop) or [])]
        for prop in ("Roles", "Users", "Groups")
    }
    _iam_policy_drop(departed, new_name)

    _iam_policy_put(new_props, new_name)
    return physical_id, {"Id": physical_id}


def _iam_policy_delete(physical_id, props):
    """The physical id is not consulted: an inline policy has no record of its
    own to resolve, it lives on its entities under its PolicyName."""
    _iam_policy_drop(props, props.get("PolicyName") or physical_id)


# --- IAM InstanceProfile ---

def _iam_ip_roles(props):
    """The role names of the Roles property that exist, the shape the
    service keeps on the record (its XML resolves them against the role
    store); a role the template names that does not exist is skipped."""
    return [rname for rname in props.get("Roles", []) if rname in _iam._roles]


def _iam_ip_create(logical_id, props, stack_name):
    name = props.get("InstanceProfileName") or _physical_name(stack_name, logical_id, max_len=128)
    path = props.get("Path", "/")
    # A generated name is this stack's to take over; a custom one meets EntityAlreadyExists.
    if not props.get("InstanceProfileName"):
        _iam._instance_profiles.pop(name, None)
    resp = _iam._create_instance_profile({"InstanceProfileName": [name], "Path": [path]})
    if resp[0] >= 400:
        raise ValueError(f"AWS::IAM::InstanceProfile create failed: {resp[2]!r}")
    profile = _iam._instance_profiles[name]
    profile["Roles"] = _iam_ip_roles(props)
    return profile["Arn"], {"Arn": profile["Arn"]}


def _iam_ip_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an instance profile in place: Roles is No interruption on the
    resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-iam-instanceprofile.html),
    so the role list is replaced on the record, which keeps its ARN, id,
    creation date and the tags set through TagInstanceProfile (the create
    rebuilt the record with no tags). InstanceProfileName and Path require
    replacement: the profile under the new ARN is created before the old
    one is removed; a custom-named profile whose Path changes was already
    refused by _custom_named_replacement_error, as CloudFormation refuses
    to replace a custom-named resource."""
    name = new_props.get("InstanceProfileName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=128)
    profile = next(
        (ip for ip in _iam._instance_profiles.values() if ip.get("Arn") == physical_id), None)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        _iam.instance_profile_arn(name, new_props.get("Path", "/")),
        profile["Arn"] if profile else None,
        _iam_ip_create, _iam_ip_delete,
    )
    if replaced is not None:
        return replaced
    profile["Roles"] = _iam_ip_roles(new_props)
    return physical_id, {"Arn": physical_id}


def _iam_ip_delete(physical_id, props):
    # physical_id is the ARN -- find the name
    for name, ip in list(_iam._instance_profiles.items()):
        if ip.get("Arn") == physical_id:
            _iam._instance_profiles.pop(name, None)
            return


# --- SSM Parameter ---

# CloudFormation supports only these two parameter types; `SecureString` in
# particular is not supported (aws-resource-ssm-parameter reference).
_SSM_CFN_PARAMETER_TYPES = ("String", "StringList")


def _ssm_check_type(props, logical_id):
    if isinstance(props.get("Value"), list):
        raise ValueError(f"Properties validation failed for resource {logical_id} with message: "
                         "[#/Value: expected type: String, found: JSONArray]")
    ptype = props.get("Type", "String")
    if ptype not in _SSM_CFN_PARAMETER_TYPES:
        raise ValueError(
            f"AWS::SSM::Parameter Type '{ptype}' is not supported by "
            "CloudFormation (allowed values: String, StringList)")


def _ssm_put_data(name, props):
    """PutParameter payload for an ``AWS::SSM::Parameter`` resource.

    CloudFormation ``Tags`` is a map; the SSM API wants a ``[{Key, Value}]`` list.
    """
    data = {
        "Name": name,
        "Type": props.get("Type", "String"),
        "Value": props.get("Value", ""),
        "Description": props.get("Description", ""),
        "Tier": props.get("Tier", "Standard"),
        "AllowedPattern": props.get("AllowedPattern", ""),
        "DataType": props.get("DataType", "text"),
    }
    if props.get("Policies"):
        data["Policies"] = props["Policies"]
    tags = props.get("Tags")
    if isinstance(tags, dict):
        data["Tags"] = [{"Key": k, "Value": v} for k, v in tags.items()]
    return data


def _ssm_attrs(name, data):
    # Ref returns the parameter name; Fn::GetAtt exposes Arn / Type / Value.
    return {"Arn": _ssm._param_arn(name), "Type": data["Type"], "Value": data["Value"]}


def _ssm_create(logical_id, props, stack_name):
    # Go through PutParameter rather than writing the SSM store directly, so the
    # two doors into the same store behave alike: a create over an existing
    # parameter fails as real CloudFormation does (`ParameterAlreadyExists`), and
    # Version/history stay consistent with the API path.
    _ssm_check_type(props, logical_id)
    name = props.get("Name") or f"/{stack_name}/{logical_id}"
    data = _ssm_put_data(name, props)
    status, _headers, body = _ssm._put_parameter(data)
    if status >= 400:
        raise ValueError(f"AWS::SSM::Parameter create failed: {body!r}")
    return name, _ssm_attrs(name, data)


def _ssm_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    _ssm_check_type(new_props, logical_id or physical_id)
    new_name = new_props.get("Name")
    if new_name and new_name != physical_id:
        # Name is Update requires: Replacement — create the new parameter and
        # drop the old one, returning the new physical id.
        data = _ssm_put_data(new_name, new_props)
        status, _headers, body = _ssm._put_parameter(data)
        if status >= 400:
            raise ValueError(f"AWS::SSM::Parameter replace failed: {body!r}")
        # Drop the old parameter through the SSM path so its history and tags go
        # with it (a bare store pop orphaned both).
        _delete_predecessor(_ssm._delete_parameter, {"Name": physical_id})
        return new_name, _ssm_attrs(new_name, data)
    # Every other property is No interruption: overwrite in place through
    # PutParameter, so Version increments and history grows (a bare store write
    # pinned Version at 1 forever).
    data = _ssm_put_data(physical_id, new_props)
    data["Overwrite"] = True
    # PutParameter replaces the parameter's tag set; reconcile it instead so
    # tags added through AddTagsToResource stay.
    data.pop("Tags", None)
    status, _headers, body = _ssm._put_parameter(data)
    if status >= 400:
        raise ValueError(f"AWS::SSM::Parameter update failed: {body!r}")
    _reconcile_tag_map(
        _ssm._tags.setdefault(_ssm._param_arn(physical_id), {}), old_props, new_props
    )
    return physical_id, _ssm_attrs(physical_id, data)


def _ssm_import(identifier):
    name = identifier["Name"]
    return name, _ssm_attrs(name, _ssm._lookup_parameter(name)[1])


def _ssm_delete(physical_id, props):
    # Delete through the SSM path (not a bare store pop) so history and tags are
    # cleaned too; a missing parameter is a no-op, so repeated/post-reset deletes
    # converge.
    _ssm._delete_parameter({"Name": physical_id})


# --- AppConfig Application ---

def _appconfig_reconcile_tags(arn, old_props, new_props):
    """Reconcile the per-ARN tag map; tags from TagResource stay."""
    if not old_props.get("Tags") and not new_props.get("Tags"):
        return
    _reconcile_tag_map(_appconfig._tags.setdefault(arn, {}), old_props, new_props)


def _appconfig_application_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id)
    app_id = _appconfig._gen_id()
    _appconfig._applications[app_id] = {
        "Id": app_id,
        "Name": name,
        "Description": props.get("Description", ""),
    }
    cfn_tags = props.get("Tags") or []
    if cfn_tags:
        _appconfig._apply_tags(
            _appconfig._app_arn(app_id),
            {t["Key"]: t["Value"] for t in cfn_tags if "Key" in t},
        )
    return app_id, {"ApplicationId": app_id}


def _appconfig_application_update(physical_id, old_props, new_props, stack_name,
                                  logical_id=None):
    """Every property is No interruption (aws-resource-appconfig-application)."""
    app = _appconfig._applications.get(physical_id)
    if app is None:
        return _appconfig_application_create(
            logical_id or physical_id, new_props, stack_name)
    if new_props.get("Name"):
        app["Name"] = new_props["Name"]
    app["Description"] = new_props.get("Description", "")
    _appconfig_reconcile_tags(_appconfig._app_arn(physical_id), old_props, new_props)
    return physical_id, {"ApplicationId": physical_id}


def _appconfig_application_delete(physical_id, props):
    _appconfig._applications.pop(physical_id, None)
    _appconfig._tags.pop(_appconfig._app_arn(physical_id), None)
    _appconfig._drop_deployments(f"{physical_id}/")


# --- AppConfig Environment ---

def _appconfig_environment_fields(props):
    return {
        "Description": props.get("Description", ""),
        "Monitors": props.get("Monitors", []),
        "DeletionProtectionCheck": props.get("DeletionProtectionCheck", "ACCOUNT_DEFAULT"),
    }


def _appconfig_environment_create(logical_id, props, stack_name):
    app_id = props.get("ApplicationId")
    if not app_id:
        raise ValueError("AWS::AppConfig::Environment requires ApplicationId")
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    env_id = _appconfig._gen_id()
    _appconfig._environments[f"{app_id}/{env_id}"] = {
        "ApplicationId": app_id,
        "Id": env_id,
        "Name": name,
        "State": "READY_FOR_DEPLOYMENT",
        **_appconfig_environment_fields(props),
    }
    cfn_tags = props.get("Tags") or []
    if cfn_tags:
        _appconfig._apply_tags(
            _appconfig._env_arn(app_id, env_id),
            {t["Key"]: t["Value"] for t in cfn_tags if "Key" in t},
        )
    # Ref → environment ID; GetAtt EnvironmentId per AWS CFN reference.
    return env_id, {"EnvironmentId": env_id}


def _appconfig_environment_update(physical_id, old_props, new_props, stack_name,
                                  logical_id=None):
    """ApplicationId replaces; the rest is in place (aws-resource-appconfig-environment)."""
    app_id = new_props.get("ApplicationId", "")
    # Looked up under the old ApplicationId, so a move still deletes the predecessor.
    env = _appconfig._environments.get(
        f"{old_props.get('ApplicationId', '')}/{physical_id}")
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        app_id, env["ApplicationId"] if env else None,
        _appconfig_environment_create, _appconfig_environment_delete,
    )
    if replaced is not None:
        return replaced
    if new_props.get("Name"):
        env["Name"] = new_props["Name"]
    env.update(_appconfig_environment_fields(new_props))
    _appconfig_reconcile_tags(
        _appconfig._env_arn(app_id, physical_id), old_props, new_props)
    return physical_id, {"EnvironmentId": physical_id}


def _appconfig_environment_delete(physical_id, props):
    app_id = props.get("ApplicationId", "")
    _appconfig._environments.pop(f"{app_id}/{physical_id}", None)
    _appconfig._tags.pop(_appconfig._env_arn(app_id, physical_id), None)
    _appconfig._drop_deployments(f"{app_id}/{physical_id}/")


# --- AppConfig ConfigurationProfile ---

def _appconfig_configuration_profile_fields(props):
    return {
        "Description": props.get("Description", ""),
        "RetrievalRoleArn": props.get("RetrievalRoleArn", ""),
        "Validators": props.get("Validators", []),
        "KmsKeyIdentifier": props.get("KmsKeyIdentifier", ""),
        "DeletionProtectionCheck": props.get("DeletionProtectionCheck", "ACCOUNT_DEFAULT"),
    }


def _appconfig_configuration_profile_create(logical_id, props, stack_name):
    app_id = props.get("ApplicationId")
    if not app_id:
        raise ValueError("AWS::AppConfig::ConfigurationProfile requires ApplicationId")
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=128)
    profile_id = _appconfig._gen_id()
    _appconfig._config_profiles[f"{app_id}/{profile_id}"] = {
        "ApplicationId": app_id,
        "Id": profile_id,
        "Name": name,
        "LocationUri": props.get("LocationUri", "hosted"),
        "Type": props.get("Type", "AWS.Freeform"),
        **_appconfig_configuration_profile_fields(props),
    }
    cfn_tags = props.get("Tags") or []
    if cfn_tags:
        _appconfig._apply_tags(
            _appconfig._profile_arn(app_id, profile_id),
            {t["Key"]: t["Value"] for t in cfn_tags if "Key" in t},
        )
    # Ref → configuration profile ID; GetAtt ConfigurationProfileId, KmsKeyArn.
    # KmsKeyArn is only populated when a KMS key was supplied; CDK reads it as
    # an empty string in that case.
    return profile_id, {
        "ConfigurationProfileId": profile_id,
        "KmsKeyArn": props.get("KmsKeyIdentifier", ""),
    }


def _appconfig_configuration_profile_update(physical_id, old_props, new_props,
                                            stack_name, logical_id=None):
    """ApplicationId, LocationUri and Type replace; the rest is in place (aws-resource-appconfig-configurationprofile)."""
    app_id = new_props.get("ApplicationId", "")
    # Looked up under the old ApplicationId, so a move still deletes the predecessor.
    profile = _appconfig._config_profiles.get(
        f"{old_props.get('ApplicationId', '')}/{physical_id}")
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (app_id,
         new_props.get("LocationUri", "hosted"),
         new_props.get("Type", "AWS.Freeform")),
        (profile["ApplicationId"], profile["LocationUri"], profile["Type"])
        if profile else None,
        _appconfig_configuration_profile_create,
        _appconfig_configuration_profile_delete,
    )
    if replaced is not None:
        return replaced
    if new_props.get("Name"):
        profile["Name"] = new_props["Name"]
    profile.update(_appconfig_configuration_profile_fields(new_props))
    _appconfig_reconcile_tags(
        _appconfig._profile_arn(app_id, physical_id), old_props, new_props)
    return physical_id, {
        "ConfigurationProfileId": physical_id,
        "KmsKeyArn": new_props.get("KmsKeyIdentifier", ""),
    }


def _appconfig_configuration_profile_delete(physical_id, props):
    app_id = props.get("ApplicationId", "")
    _appconfig._config_profiles.pop(f"{app_id}/{physical_id}", None)
    _appconfig._hosted_version_counters.pop(f"{app_id}/{physical_id}", None)
    _appconfig._tags.pop(_appconfig._profile_arn(app_id, physical_id), None)


# --- AppConfig HostedConfigurationVersion ---

def _appconfig_hosted_version_create(logical_id, props, stack_name):
    app_id = props.get("ApplicationId")
    profile_id = props.get("ConfigurationProfileId")
    if not app_id or not profile_id:
        raise ValueError(
            "AWS::AppConfig::HostedConfigurationVersion requires "
            "ApplicationId and ConfigurationProfileId"
        )
    content = props.get("Content", "")
    # CDK / Fn::ToJsonString may pass parsed JSON; AWS wire shape is a string.
    if isinstance(content, (dict, list)):
        content = json.dumps(content)
    # AWS optimistic-concurrency: if LatestVersionNumber is supplied, it must
    # match the most-recent existing version — otherwise reject with a
    # ConflictException-shape error (mirrors real AppConfig's lock check).
    latest = _appconfig._latest_hosted_version_number(app_id, profile_id)
    latest_lock = props.get("LatestVersionNumber")
    if latest_lock is not None and int(latest_lock) != latest:
        raise ValueError(
            f"Expected latest version {latest_lock} does not match actual latest version {latest}"
        )
    version_number = _appconfig._next_hosted_version_number(app_id, profile_id)
    _appconfig._hosted_versions[f"{app_id}/{profile_id}/{version_number}"] = {
        "ApplicationId": app_id,
        "ConfigurationProfileId": profile_id,
        "VersionNumber": version_number,
        "ContentType": props.get("ContentType", "application/json"),
        "Content": content,
        "Description": props.get("Description", ""),
        "VersionLabel": props.get("VersionLabel", ""),
    }
    # Ref → version number; GetAtt VersionNumber.
    return str(version_number), {"VersionNumber": version_number}


def _appconfig_hosted_version_delete(physical_id, props):
    app_id = props.get("ApplicationId", "")
    profile_id = props.get("ConfigurationProfileId", "")
    _appconfig._hosted_versions.pop(
        f"{app_id}/{profile_id}/{physical_id}", None
    )


# --- AppConfig DeploymentStrategy ---

def _appconfig_deployment_strategy_fields(props):
    return {
        "Description": props.get("Description", ""),
        "DeploymentDurationInMinutes": props.get("DeploymentDurationInMinutes", 0),
        "GrowthType": props.get("GrowthType", "LINEAR"),
        "GrowthFactor": props.get("GrowthFactor", 100.0),
        "FinalBakeTimeInMinutes": props.get("FinalBakeTimeInMinutes", 0),
    }


def _appconfig_deployment_strategy_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    strategy_id = _appconfig._gen_id()
    _appconfig._deployment_strategies[strategy_id] = {
        "Id": strategy_id,
        "Name": name,
        **_appconfig_deployment_strategy_fields(props),
        "ReplicateTo": props.get("ReplicateTo", "NONE"),
    }
    cfn_tags = props.get("Tags") or []
    if cfn_tags:
        _appconfig._apply_tags(
            _appconfig._strategy_arn(strategy_id),
            {t["Key"]: t["Value"] for t in cfn_tags if "Key" in t},
        )
    # Ref → deployment strategy ID; GetAtt is `Id` (singular) per AWS reference.
    return strategy_id, {"Id": strategy_id}


def _appconfig_deployment_strategy_update(physical_id, old_props, new_props,
                                          stack_name, logical_id=None):
    """Name and ReplicateTo replace; the rest is in place (aws-resource-appconfig-deploymentstrategy)."""
    strategy = _appconfig._deployment_strategies.get(physical_id)
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=64)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (name, new_props.get("ReplicateTo", "NONE")),
        (strategy["Name"], strategy["ReplicateTo"]) if strategy else None,
        _appconfig_deployment_strategy_create,
        _appconfig_deployment_strategy_delete,
    )
    if replaced is not None:
        return replaced
    strategy.update(_appconfig_deployment_strategy_fields(new_props))
    _appconfig_reconcile_tags(
        _appconfig._strategy_arn(physical_id), old_props, new_props)
    return physical_id, {"Id": physical_id}


def _appconfig_deployment_strategy_delete(physical_id, props):
    _appconfig._deployment_strategies.pop(physical_id, None)
    _appconfig._tags.pop(_appconfig._strategy_arn(physical_id), None)


# --- AppConfig Deployment ---

def _appconfig_deployment_create(logical_id, props, stack_name):
    app_id = props.get("ApplicationId")
    env_id = props.get("EnvironmentId")
    strategy_id = props.get("DeploymentStrategyId")
    profile_id = props.get("ConfigurationProfileId")
    if not all([app_id, env_id, strategy_id, profile_id]):
        raise ValueError(
            "AWS::AppConfig::Deployment requires ApplicationId, EnvironmentId, "
            "DeploymentStrategyId, and ConfigurationProfileId"
        )
    strategy = _appconfig._find_deployment_strategy(strategy_id)
    if not strategy:
        raise ValueError(f"DeploymentStrategy with Id {strategy_id} could not be found.")
    existing = [
        v for k, v in _appconfig._deployments.items()
        if k.startswith(f"{app_id}/{env_id}/")
    ]
    deploy_num = len(existing) + 1
    now = _appconfig._now_iso()
    _appconfig._deployments[f"{app_id}/{env_id}/{deploy_num}"] = {
        "ApplicationId": app_id,
        "EnvironmentId": env_id,
        "DeploymentStrategyId": strategy_id,
        "ConfigurationProfileId": profile_id,
        "DeploymentNumber": deploy_num,
        "ConfigurationName": _appconfig._config_profiles.get(
            f"{app_id}/{profile_id}", {}
        ).get("Name", ""),
        "ConfigurationLocationUri": "hosted",
        "ConfigurationVersion": props.get("ConfigurationVersion", ""),
        "Description": props.get("Description", ""),
        **_appconfig._deployment_params_from_strategy(strategy),
        "State": "COMPLETE",
        "PercentageComplete": 100.0,
        "StartedAt": now,
        "CompletedAt": now,
        "KmsKeyIdentifier": props.get("KmsKeyIdentifier", ""),
        "DynamicExtensionParameters": props.get("DynamicExtensionParameters", []),
    }
    cfn_tags = props.get("Tags") or []
    if cfn_tags:
        # Deployment doesn't have its own ARN helper; use the standard AppConfig
        # ARN shape so ListTagsForResource keeps working post-create.
        deploy_arn = (
            f"arn:aws:appconfig:{_appconfig.get_region()}:"
            f"{_appconfig.get_account_id()}:application/{app_id}/"
            f"environment/{env_id}/deployment/{deploy_num}"
        )
        _appconfig._apply_tags(
            deploy_arn,
            {t["Key"]: t["Value"] for t in cfn_tags if "Key" in t},
        )
    # GetAtt DeploymentNumber, State. Ref is documented as having no return
    # value on the AWS CFN page; we return the deploy_num as the physical id
    # so CDK templates that Ref a Deployment still resolve.
    return str(deploy_num), {"DeploymentNumber": deploy_num, "State": "COMPLETE"}


# --- CloudWatch Logs LogGroup ---

def _cwlogs_create(logical_id, props, stack_name):
    name = props.get("LogGroupName") or f"/aws/cloudformation/{stack_name}/{logical_id}"
    arn = f"arn:aws:logs:{get_region()}:{get_account_id()}:log-group:{name}:*"
    retention = props.get("RetentionInDays")

    _cw_logs._log_groups[name] = {
        "arn": arn,
        "creationTime": int(time.time() * 1000),
        "retentionInDays": int(retention) if retention else None,
        # DescribeLogGroups reports the class on every group; the API's
        # default when the template names none is STANDARD.
        "logGroupClass": props.get("LogGroupClass") or "STANDARD",
        "kmsKeyId": props.get("KmsKeyId") or None,
        "tags": _tag_map(props.get("Tags")),
        "streams": {},
        "subscriptionFilters": {},
    }
    _cwlogs_sync_resource_policy(name, arn, props)
    return name, {"Arn": arn}


def _cwlogs_policy_document(props):
    document = props.get("ResourcePolicyDocument")
    if document is None or isinstance(document, str):
        return document
    return json.dumps(document, separators=(",", ":"))


def _cwlogs_sync_resource_policy(name, arn, props, old_props=None):
    """Put or delete the group's own resource policy when ResourcePolicyDocument changes."""
    document = _cwlogs_policy_document(props)
    if document == (_cwlogs_policy_document(old_props) if old_props else None):
        return
    current = _cw_logs._log_group_policies.get(name)
    request = {"resourceArn": arn.removesuffix(":*")}
    if current:
        request["expectedRevisionId"] = current["revisionId"]
    if document is None:
        _cw_logs._delete_resource_policy(request)
        return
    resp = _cw_logs._put_resource_policy({**request, "policyDocument": document})
    if resp[0] >= 400:
        raise ValueError(f"AWS::Logs::LogGroup ResourcePolicyDocument failed: {resp[2]!r}")


def _cwlogs_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a log group in place — retention is the mutable property; the
    LogGroupName is create-only, so a change replaces the group. Keeping the
    record keeps its streams and events, which the create fallback wiped."""
    name = new_props.get("LogGroupName") or f"/aws/cloudformation/{stack_name}/{logical_id or physical_id}"
    group = _cw_logs._log_groups.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if group is not None else None,
        _cwlogs_create, _cwlogs_delete,
    )
    if replaced is not None:
        return replaced
    retention = new_props.get("RetentionInDays")
    group["retentionInDays"] = int(retention) if retention else None
    # LogGroupClass and KmsKeyId are Mutable on the resource reference; the
    # API refuses a class change after creation, so the record keeps the one
    # it was created with and only the key moves.
    group["kmsKeyId"] = new_props.get("KmsKeyId") or None
    _reconcile_tag_map(group.setdefault("tags", {}), old_props, new_props)
    _cwlogs_sync_resource_policy(name, group["arn"], new_props, old_props)
    return name, {"Arn": group["arn"]}


def _cwlogs_import(identifier):
    name = identifier["LogGroupName"]
    return name, {"Arn": _cw_logs._log_groups[name]["arn"]}


def _cwlogs_delete(physical_id, props):
    """Delete through DeleteLogGroup, which also drops the group's metric filters, policy and records."""
    _cw_logs._delete_log_group({"logGroupName": physical_id})


# --- Managed Service for Apache Flink (kinesisanalyticsv2) ---

def _kda_call(fn, data, resource_type):
    """Run a kinesisanalyticsv2 operation and raise its error message."""
    status, _, body = fn(data)
    payload = json.loads(body) if body else {}
    if status >= 400:
        raise ValueError(f"{resource_type}: {payload.get('message') or payload.get('Message') or payload}")
    return payload


def _kda_application_create(logical_id, props, stack_name):
    name = props.get("ApplicationName") or _physical_name(stack_name, logical_id)
    data = {key: props[key] for key in (
        "RuntimeEnvironment", "ServiceExecutionRole", "ApplicationConfiguration",
        "ApplicationDescription", "ApplicationMode", "Tags") if props.get(key) is not None}
    data["ApplicationName"] = name
    _kda_call(_kda.create_application, data, "AWS::KinesisAnalyticsV2::Application")
    if props.get("RunConfiguration"):
        # Stored for the next StartApplication; CloudFormation does not start the application.
        _kda._applications[name]["_RunConfiguration"] = copy.deepcopy(props["RunConfiguration"])
    # Ref returns the application name (aws-resource-kinesisanalyticsv2-application).
    return name, {}


def _kda_application_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    _kda.replace_from_template(physical_id, new_props)
    arn = _kda._applications[physical_id]["ApplicationARN"]
    tags = _tag_map(new_props.get("Tags"))
    if tags:
        _kda._tags[arn] = tags
    else:
        _kda._tags.pop(arn, None)
    return physical_id, {}


def _kda_application_delete(physical_id, props):
    if physical_id in _kda._applications:
        _kda_call(lambda data: _kda.delete_application(data, check_timestamp=False),
                  {"ApplicationName": physical_id}, "AWS::KinesisAnalyticsV2::Application")


def _kda_logging_option_create(logical_id, props, stack_name):
    option = props.get("CloudWatchLoggingOption") or {}
    payload = _kda_call(_kda.add_logging_option, {
        "ApplicationName": props.get("ApplicationName"), "CloudWatchLoggingOption": option,
    }, "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption")
    option_id = next(o["CloudWatchLoggingOptionId"] for o in payload["CloudWatchLoggingOptionDescriptions"]
                     if o["LogStreamARN"] == option.get("LogStreamARN"))
    # The physical id is the logging option id the service assigns.
    return option_id, {}


def _kda_logging_option_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    stream = (new_props.get("CloudWatchLoggingOption") or {}).get("LogStreamARN")
    if stream != (old_props.get("CloudWatchLoggingOption") or {}).get("LogStreamARN"):
        _kda_call(_kda.update_application, {
            "ApplicationName": new_props.get("ApplicationName"),
            "CloudWatchLoggingOptionUpdates": [
                {"CloudWatchLoggingOptionId": physical_id, "LogStreamARNUpdate": stream}],
        }, "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption")
    return physical_id, {}


def _kda_logging_option_delete(physical_id, props):
    name = props.get("ApplicationName")
    if name in _kda._applications:
        _kda.delete_logging_option({"ApplicationName": name, "CloudWatchLoggingOptionId": physical_id})


# --- CloudWatch Logs LogStream ---

def _cwlogs_stream_create(logical_id, props, stack_name):
    group = props.get("LogGroupName")
    if not group:
        raise ValueError("AWS::Logs::LogStream requires LogGroupName")
    name = props.get("LogStreamName") or _physical_name(stack_name, logical_id, max_len=512)
    status, _, body = _cw_logs._create_log_stream({"logGroupName": group, "logStreamName": name})
    if status >= 400:
        raise ValueError(f"AWS::Logs::LogStream: {json.loads(body).get('message')}")
    # Ref returns the log stream name (aws-resource-logs-logstream).
    return name, {}


def _cwlogs_stream_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    return physical_id, {}


def _cwlogs_stream_delete(physical_id, props):
    group = _cw_logs._log_groups.get(props.get("LogGroupName"))
    if group:
        group["streams"].pop(physical_id, None)

# --- CloudWatch Logs ResourcePolicy ---

def _cwlogs_resource_policy_create(logical_id, props, stack_name):
    policy_name = props.get("PolicyName")
    if not policy_name:
        raise ValueError("AWS::Logs::ResourcePolicy requires PolicyName")
    document = props.get("PolicyDocument")
    if not isinstance(document, str):
        document = json.dumps(document)
    resp = _cw_logs._put_resource_policy({"policyName": policy_name, "policyDocument": document})
    if resp[0] >= 400:
        raise ValueError(f"AWS::Logs::ResourcePolicy create failed: {resp[2]!r}")
    return policy_name, {}


def _cwlogs_resource_policy_update(physical_id, old_props, new_props, stack_name):
    return _cwlogs_resource_policy_create(physical_id, new_props, stack_name)


def _cwlogs_resource_policy_delete(physical_id, props):
    _cw_logs._delete_resource_policy({"policyName": physical_id})


# --- CloudWatch Logs SubscriptionFilter (#896) ---

def _cwlogs_subfilter_payload(group, filter_name, props):
    """The PutSubscriptionFilter request a template's properties describe.
    PutSubscriptionFilter creates or updates, so the create and the
    in-place update send the same mapping through the same service call."""
    return {
        "logGroupName": group,
        "filterName": filter_name,
        "filterPattern": props.get("FilterPattern", ""),
        "destinationArn": props.get("DestinationArn", ""),
        "roleArn": props.get("RoleArn", ""),
        "distribution": props.get("Distribution", "ByLogStream"),
    }


def _cwlogs_subfilter_create(logical_id, props, stack_name):
    group = props.get("LogGroupName")
    if not group:
        raise ValueError("AWS::Logs::SubscriptionFilter requires LogGroupName")
    # Ref returns the filter name; CFN auto-generates one when FilterName is omitted.
    filter_name = props.get("FilterName") or _physical_name(stack_name, logical_id, max_len=512)
    grp = _cw_logs._log_groups.get(group)
    if grp is None:
        # The referenced group should already exist (via Ref/DependsOn); create a
        # minimal entry if not so the filter is still recorded and queryable.
        grp = _cw_logs._log_groups[group] = {
            "arn": f"arn:aws:logs:{get_region()}:{get_account_id()}:log-group:{group}:*",
            "creationTime": int(time.time() * 1000),
            "retentionInDays": None,
            "tags": {},
            "streams": {},
            "subscriptionFilters": {},
        }
    resp = _cw_logs._put_subscription_filter(_cwlogs_subfilter_payload(group, filter_name, props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::Logs::SubscriptionFilter create failed: {resp[2]!r}")
    return filter_name, {}


def _cwlogs_subfilter_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a subscription filter in place through PutSubscriptionFilter,
    keeping its name (what Ref returns), for the No-interruption properties
    of the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-logs-subscriptionfilter.html):
    FilterPattern, DestinationArn, RoleArn and Distribution. The record is
    put whole, so a property the template drops reverts to what the create
    stores without it (empty pattern and role, ByLogStream). FilterName and
    LogGroupName require replacement: the new filter is created before the
    old one is removed.

    The replacement is spelled out rather than going through
    _rename_replacement, because a filter is keyed by (group, name): a move
    to another group under the same name keeps the physical id, so the
    engine records no replacement and the helper would see none either,
    leaving the old filter behind in the old group. ApplyOnTransformedLogs,
    EmitSystemFields and FieldSelectionCriteria are not stored by the
    service and are ignored.
    """
    old_group = old_props.get("LogGroupName")
    new_group = new_props.get("LogGroupName")
    if not new_group:
        raise ValueError("AWS::Logs::SubscriptionFilter requires LogGroupName")
    filter_name = new_props.get("FilterName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=512)
    grp = _cw_logs._log_groups.get(old_group)
    current = grp.get("subscriptionFilters", {}).get(physical_id) if grp else None
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (new_group, filter_name), (old_group, physical_id) if current else None,
        _cwlogs_subfilter_create, _cwlogs_subfilter_delete,
        delete_when_id_unchanged=True,
    )
    if replaced is not None:
        return replaced

    resp = _cw_logs._put_subscription_filter(
        _cwlogs_subfilter_payload(new_group, physical_id, new_props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::Logs::SubscriptionFilter update failed: {resp[2]!r}")
    return physical_id, {}


def _cwlogs_subfilter_delete(physical_id, props):
    grp = _cw_logs._log_groups.get(props.get("LogGroupName"))
    if grp:
        grp.get("subscriptionFilters", {}).pop(physical_id, None)


# --- CloudWatch Logs MetricFilter ---

def _cwlogs_metric_filter_payload(group, filter_name, props):
    """The PutMetricFilter request for a template's properties, for create and update alike."""
    transformations = []
    for t in props.get("MetricTransformations") or []:
        entry = {
            "metricName": t.get("MetricName"),
            "metricNamespace": t.get("MetricNamespace"),
            "metricValue": t.get("MetricValue"),
        }
        if t.get("DefaultValue") is not None:
            entry["defaultValue"] = float(t["DefaultValue"])
        if t.get("Dimensions"):
            entry["dimensions"] = {d["Key"]: d["Value"] for d in t["Dimensions"]}
        if t.get("Unit"):
            entry["unit"] = t["Unit"]
        transformations.append(entry)
    return {
        "logGroupName": group,
        "filterName": filter_name,
        "filterPattern": props.get("FilterPattern", ""),
        "metricTransformations": transformations,
    }


def _cwlogs_metric_filter_create(logical_id, props, stack_name):
    """Ref is the filter name; a generated name is <LogicalId>- + 12 random letters and digits."""
    suffix = "".join(random.choices(string.ascii_letters + string.digits, k=12))
    filter_name = props.get("FilterName") or f"{logical_id}-{suffix}"
    resp = _cw_logs._put_metric_filter(
        _cwlogs_metric_filter_payload(props.get("LogGroupName"), filter_name, props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::Logs::MetricFilter create failed: {resp[2]!r}")
    return filter_name, {}


def _cwlogs_metric_filter_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a metric filter in place; a FilterName or LogGroupName change replaces it."""
    old_group = old_props.get("LogGroupName")
    new_group = new_props.get("LogGroupName")
    # A filter is keyed by group and name, so a kept FilterName on another
    # group replaces under the same physical id.
    name_kept = old_props.get("FilterName") == new_props.get("FilterName")
    current = _cw_logs._metric_filters.get((old_group, physical_id))
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (new_group, physical_id if name_kept else new_props.get("FilterName")),
        (old_group, physical_id) if current else None,
        _cwlogs_metric_filter_create, _cwlogs_metric_filter_delete,
        delete_when_id_unchanged=True,
    )
    if replaced is not None:
        return replaced
    resp = _cw_logs._put_metric_filter(
        _cwlogs_metric_filter_payload(new_group, physical_id, new_props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::Logs::MetricFilter update failed: {resp[2]!r}")
    return physical_id, {}


def _cwlogs_metric_filter_delete(physical_id, props):
    _cw_logs._delete_metric_filter(
        {"logGroupName": props.get("LogGroupName"), "filterName": physical_id})


# --- EventBridge Rule ---


def _eb_rule_bus_name(props):
    # CloudFormation accepts a name or ARN, while the service stores names.
    bus, error = _eb._event_bus_name_from_ref(props.get("EventBusName", "default"))
    if error:
        code, message = error
        raise ValueError(f"AWS::Events::Rule EventBusName: {code}: {message}")
    return bus


def _eb_rule_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    bus = _eb_rule_bus_name(props)
    key = _eb._rule_key(name, bus)
    # The service's own ARN shape: a default-bus rule has no bus segment.
    arn = _eb._rule_arn(name, bus)
    targets = props.get("Targets", []) or []
    for resp in (*map(_eb._validate_target_arn, targets), _eb._validate_event_bus_targets(bus, targets)):
        if resp:
            raise ValueError(f"AWS::Events::Rule PutTargets failed: {resp[2]!r}")

    _eb._rules[key] = {
        "Name": name,
        "Arn": arn,
        "EventBusName": bus,
        "State": props.get("State", "ENABLED"),
        "Description": props.get("Description", ""),
        "ScheduleExpression": props.get("ScheduleExpression", ""),
        "EventPattern": json.dumps(props["EventPattern"]) if isinstance(props.get("EventPattern"), dict) else props.get("EventPattern", ""),
        "RoleArn": props.get("RoleArn", ""),
    }

    _eb._targets[key] = []
    for t in targets:
        _eb._targets[key].append(t)

    _eb_rule_apply_tags(arn, [], props.get("Tags") or [])
    return name, {"Arn": arn, "RuleName": name}


def _eb_rule_apply_tags(arn, old_tags, new_tags):
    """Reconcile the template's tags on a rule through TagResource /
    UntagResource: a key the template dropped is removed, the declared ones
    are written, and a tag added outside the stack is left alone.
    """
    declared = {t["Key"] for t in new_tags}
    dropped = sorted({t["Key"] for t in old_tags} - declared)
    if dropped:
        _eb._untag_resource({"ResourceARN": arn, "TagKeys": dropped})
    if new_tags:
        resp = _eb._tag_resource({"ResourceARN": arn, "Tags": new_tags})
        if resp[0] >= 400:
            raise ValueError(f"AWS::Events::Rule TagResource failed: {resp[2]!r}")


def _eb_rule_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a rule in place through PutRule / PutTargets / RemoveTargets, so
    the rule keeps its name and ARN and any target added outside the
    template survives. Name is the one create-only property
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-events-rule.html):
    a rename is a replacement, the new rule created before the old one is
    removed. EventBusName updates with "some interruptions": the rule moves
    to the other bus under the same name, carrying its targets and tags
    along. Tags update without interruption: the template's tag set is
    reconciled the same way the targets are.
    """
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=64
    )
    old_bus = _eb_rule_bus_name(old_props)
    new_bus = _eb_rule_bus_name(new_props)
    old_key = _eb._rule_key(physical_id, old_bus)
    rule = _eb._rules.get(old_key)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, rule.get("Name") if rule else None, _eb_rule_create, _eb_rule_delete,
    )
    if replaced is not None:
        return replaced

    _eb._ensure_default_bus()
    pattern = new_props.get("EventPattern", "")
    resp = _eb._put_rule({
        "Name": name,
        "EventBusName": new_bus,
        "State": new_props.get("State", "ENABLED"),
        "Description": new_props.get("Description", ""),
        "ScheduleExpression": new_props.get("ScheduleExpression", ""),
        "EventPattern": json.dumps(pattern) if isinstance(pattern, dict) else pattern,
        "RoleArn": new_props.get("RoleArn", ""),
    })
    if resp[0] >= 400:
        raise ValueError(f"AWS::Events::Rule update failed: {resp[2]!r}")
    new_key = _eb._rule_key(name, new_bus)
    if new_bus != old_bus:
        # PutRule accepted the new bus, so the rule exists there now: the
        # old record goes, and its targets (the template's and any added
        # outside the stack, reconciled below) and tags move over. A move
        # onto a bus that does not exist fails above, leaving the rule as
        # it was.
        old_rule = _eb._rules.pop(old_key, None) or {}
        _eb._targets[new_key] = list(_eb._targets.pop(old_key, []))
        if old_rule.get("Arn") in _eb._tags:
            _eb._tags[_eb._rules[new_key]["Arn"]] = _eb._tags.pop(old_rule["Arn"])

    old_ids = {t.get("Id") for t in old_props.get("Targets", []) or []}
    new_targets = new_props.get("Targets", []) or []
    new_ids = {t.get("Id") for t in new_targets}
    if old_ids - new_ids:
        _eb._remove_targets({
            "Rule": name, "EventBusName": new_bus, "Ids": sorted(old_ids - new_ids),
        })
    if new_targets:
        resp = _eb._put_targets({
            "Rule": name, "EventBusName": new_bus, "Targets": new_targets,
        })
        if resp[0] >= 400:
            raise ValueError(f"AWS::Events::Rule PutTargets failed: {resp[2]!r}")
    arn = _eb._rules[new_key]["Arn"]
    _eb_rule_apply_tags(arn, old_props.get("Tags") or [], new_props.get("Tags") or [])
    return name, {"Arn": arn, "RuleName": name}


def _eb_rule_delete(physical_id, props):
    bus = _eb_rule_bus_name(props)
    key = _eb._rule_key(physical_id, bus)
    rule = _eb._rules.pop(key, None)
    _eb._targets.pop(key, None)
    if rule:
        _eb._tags.pop(rule["Arn"], None)


# --- IoT Topic Rule (AWS::IoT::TopicRule) ---


def _pascal_to_camel(obj):
    """Recursively lower-case the first letter of every dict key.

    CloudFormation PascalCases the IoT API's camelCase TopicRulePayload fields
    (Sql, Actions, Lambda, FunctionArn, ...); this reverses that so the stored
    rule matches the control-plane / routing shape.
    """
    if isinstance(obj, dict):
        return {(k[:1].lower() + k[1:] if k else k): _pascal_to_camel(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_pascal_to_camel(v) for v in obj]
    return obj


def _iot_topic_rule_create(logical_id, props, stack_name):
    name = props.get("RuleName") or _physical_name(stack_name, logical_id).replace("-", "_")
    payload = _pascal_to_camel(props.get("TopicRulePayload", {}))
    tags = _iot_tags(props)
    err = _iot._tags_error(tags, required=False)
    if err:
        raise ValueError(f"AWS::IoT::TopicRule create failed: {err[2]!r}")
    _iot.put_topic_rule(name, payload)
    _iot._set_created_tags(_iot._topic_rule_arn(name), tags)
    return name, {"Arn": _iot._topic_rule_arn(name)}


def _iot_topic_rule_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Replace the rule payload in place, as ReplaceTopicRule does. RuleName
    is create-only on AWS, so a change is a replacement."""
    name = new_props.get("RuleName") or _physical_name(
        stack_name, logical_id or physical_id
    ).replace("-", "_")
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id, _iot_topic_rule_create, _iot_topic_rule_delete,
    )
    if replaced is not None:
        return replaced
    payload = _pascal_to_camel(new_props.get("TopicRulePayload", {}))
    existing = _iot._topic_rules.get(name)
    _iot.put_topic_rule(
        name, payload,
        created_at=existing.get("createdAt") if existing else None,
    )
    _iot_update_tags(_iot._topic_rule_arn(name), old_props, new_props)
    return name, {"Arn": _iot._topic_rule_arn(name)}


def _iot_topic_rule_delete(physical_id, props):
    _iot.delete_topic_rule(physical_id)


# --- EventBridge Scheduler (AWS::Scheduler::Schedule) ---


# The resource's properties. AWS's schema has no ActionAfterCompletion.
_SCHEDULE_PROPERTIES = frozenset({
    "Description", "EndDate", "FlexibleTimeWindow", "GroupName", "KmsKeyArn", "Name", "ScheduleExpression",
    "ScheduleExpressionTimezone", "StartDate", "State", "Target",
})


def scheduler_schedule_schema_errors(props, creating):
    """(path, reason) for each unsupported or missing AWS::Scheduler::Schedule property. In an update,
    AWS leaves an unsupported one to the resource itself, see ``_scheduler_schedule_update``."""
    errors = [(key, f"Unsupported property [{key}]") for key in props if creating and key not in _SCHEDULE_PROPERTIES]
    errors += [("", f"Required property [{key}] not found")
               for key in ("FlexibleTimeWindow", "ScheduleExpression", "Target") if key not in props]
    if isinstance(props.get("Target"), dict):
        errors += [("Target", f"Required property [{key}] not found")
                   for key in ("Arn", "RoleArn") if key not in props["Target"]]
    return errors


def scheduler_schedule_name_conflict(name, group):
    """The NAME_CONFLICT_VALIDATION message for a schedule that already exists, or None."""
    import ministack.services.scheduler as _sched
    if f"{group}/{name}" not in _sched._schedules:
        return None
    return f"Resource of type 'AWS::Scheduler::Schedule' with identifier '{name}' already exists."


def _scheduler_raise_for(resp, resource_type, name):
    """Fail the resource with the handler's message for a Scheduler error (AWS capture)."""
    if resp is None or resp[0] < 400:
        return
    body = json.loads(resp[2])
    identifier = f"Resource of type '{resource_type}' with identifier '{name}'"
    if body["__type"] == "ConflictException":
        raise _eb_archive_handler_error(f"{identifier} already exists.", "AlreadyExists")
    if body["__type"] == "ResourceNotFoundException":
        raise _eb_archive_handler_error(f"{identifier} was not found.", "NotFound")
    raise _eb_archive_handler_error(
        _sdk_error(f"Invalid request provided: {body['Message']}", "Scheduler", resp[0]))


def _scheduler_dates(props):
    """StartDate and EndDate as the epoch seconds UpdateSchedule sends; a template gives UTC ISO-8601."""
    from datetime import datetime, timezone
    dates = {}
    for prop in ("StartDate", "EndDate"):
        value = props.get(prop)
        if value in (None, ""):
            dates[prop] = None
            continue
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            raise ValueError(f"{prop} must be an ISO-8601 timestamp for AWS::Scheduler::Schedule")
        dates[prop] = int((parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp())
    return dates


def _scheduler_schedule_apply(operation, name, props):
    """Send a template's properties to CreateSchedule or UpdateSchedule."""
    import ministack.services.scheduler as _sched
    body = {k: v for k, v in props.items() if k != "Name"}
    body.update(_scheduler_dates(props))
    _scheduler_raise_for(_sched._constraint_error(body) or operation(name, body), "AWS::Scheduler::Schedule", name)
    return name, {"Arn": _sched._schedule_arn(props.get("GroupName", "default"), name)}


def _scheduler_schedule_create(logical_id, props, stack_name):
    import ministack.services.scheduler as _sched
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    return _scheduler_schedule_apply(_sched._create_schedule, name, props)


def _scheduler_schedule_delete(physical_id, props):
    import ministack.services.scheduler as _sched
    group = props.get("GroupName", "default")
    key = f"{group}/{physical_id}"
    sched = _sched._schedules.pop(key, None)
    if sched:
        _sched._tags.pop(sched.get("Arn", ""), None)


def _scheduler_group_create(logical_id, props, stack_name):
    import ministack.services.scheduler as _sched
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    _scheduler_raise_for(_sched._create_schedule_group(name, {"Tags": props.get("Tags", [])}),
                         "AWS::Scheduler::ScheduleGroup", name)
    arn = _sched._group_arn(name)
    return name, {"Arn": arn}


def _scheduler_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Name replaces; Tags is the only in-place property."""
    import ministack.services.scheduler as _sched
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=64)
    group = _sched._schedule_groups.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if group else None,
        _scheduler_group_create, _scheduler_group_delete,
    )
    if replaced is not None:
        return replaced
    tags = _sched._tags.get(group["Arn"], {})
    _reconcile_tag_map(tags, old_props, new_props)
    _sched._tags[group["Arn"]] = tags
    return physical_id, {"Arn": group["Arn"]}


def _scheduler_group_delete(physical_id, props):
    import ministack.services.scheduler as _sched
    # Cascade delete child schedules (matches REST API behavior)
    keys_to_delete = [k for k, v in _sched._schedules.items() if v["GroupName"] == physical_id]
    for k in keys_to_delete:
        arn = _sched._schedules[k]["Arn"]
        del _sched._schedules[k]
        _sched._tags.pop(arn, None)
    group = _sched._schedule_groups.pop(physical_id, None)
    if group:
        _sched._tags.pop(group.get("Arn", ""), None)


# --- EKS Cluster ---

_EKS_LOG_TYPES = ("api", "audit", "authenticator", "controllerManager", "scheduler")


def _eks_cluster_create_only(props):
    """The cluster's createOnlyProperties other than Name."""
    network = props.get("KubernetesNetworkConfig") or {}
    return (
        props.get("RoleArn"), props.get("EncryptionConfig"), props.get("OutpostConfig"),
        props.get("BootstrapSelfManagedAddons"), network.get("IpFamily"),
        network.get("ServiceIpv4Cidr"),
        (props.get("AccessConfig") or {}).get("BootstrapClusterCreatorAdminPermissions"),
    )


def _eks_cluster_fields(props):
    """The cluster members UpdateClusterConfig and UpdateClusterVersion change."""
    vpc = _pascal_to_camel(props.get("ResourcesVpcConfig") or {})
    for key in ("endpointPublicAccess", "endpointPrivateAccess"):
        if key in vpc:
            vpc[key] = _cfn_bool(vpc[key])
    logging = ((props.get("Logging") or {}).get("ClusterLogging") or {}).get("EnabledTypes") or []
    enabled = [t.get("Type") for t in logging]
    disabled = [t for t in _EKS_LOG_TYPES if t not in enabled]
    mode = (props.get("AccessConfig") or {}).get("AuthenticationMode")
    fields = {
        "resourcesVpcConfig": vpc,
        "logging": {"clusterLogging": [
            {"types": types, "enabled": on}
            for types, on in ((enabled, True), (disabled, False)) if types
        ]},
        "accessConfig": {"authenticationMode": mode} if mode else {},
    }
    if props.get("Version"):
        fields["version"] = str(props["Version"])
    return fields


def _eks_cluster_create(logical_id, props, stack_name):
    import ministack.services.eks as _eks
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=100)
    body = {
        "name": name,
        "roleArn": props.get("RoleArn", f"arn:aws:iam::{get_account_id()}:role/eks-role"),
        "tags": _tag_map(props.get("Tags")),
        **_eks_cluster_fields(props),
    }
    resp = _eks._create_cluster(body)
    if resp[0] >= 400:
        raise ValueError(f"AWS::EKS::Cluster create failed: {resp[2]!r}")
    return name, _eks_cluster_attrs(_eks._clusters[name])


def _eks_cluster_attrs(cluster):
    return {
        "Arn": cluster["arn"],
        "Endpoint": cluster.get("endpoint", ""),
        "CertificateAuthorityData": cluster.get("certificateAuthority", {}).get("data", ""),
        "ClusterSecurityGroupId": cluster.get("resourcesVpcConfig", {}).get("clusterSecurityGroupId", ""),
        "OpenIdConnectIssuerUrl": cluster.get("identity", {}).get("oidc", {}).get("issuer", ""),
    }


def _eks_cluster_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Version, Logging, ResourcesVpcConfig, AuthenticationMode and Tags are in place."""
    import ministack.services.eks as _eks
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=100)
    cluster = _eks._clusters.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if cluster else None,
        _eks_cluster_create, _eks_cluster_delete,
    )
    if replaced is not None:
        return replaced
    if _requires_replacement("AWS::EKS::Cluster", old_props, new_props):
        created = _seeded_create(_eks_cluster_create, logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_eks_cluster_delete, physical_id, old_props)
        return created
    fields = _eks_cluster_fields(new_props)
    if "Logging" not in new_props:
        # A rollback to a template without Logging leaves the logging as it is.
        del fields["logging"]
    # Omitted endpoint access and AuthenticationMode stay; dropped SecurityGroupIds go.
    cluster["resourcesVpcConfig"].update({"securityGroupIds": [], **fields.pop("resourcesVpcConfig")})
    cluster.setdefault("accessConfig", {}).update(fields.pop("accessConfig"))
    cluster.update(fields)
    for store in (cluster["tags"], _eks._tags.setdefault(cluster["arn"], {})):
        _reconcile_tag_map(store, old_props, new_props)
    return physical_id, _eks_cluster_attrs(cluster)


def _eks_cluster_delete(physical_id, props):
    import ministack.services.eks as _eks
    _eks._delete_cluster(physical_id)


def _eks_nodegroup_fields(props):
    """The node group members UpdateNodegroupConfig and UpdateNodegroupVersion change."""
    fields = {
        "labels": dict(props.get("Labels") or {}),
        "taints": _pascal_to_camel(props.get("Taints") or []),
    }
    if props.get("ScalingConfig"):
        fields["scalingConfig"] = {
            key: int(value) for key, value in _pascal_to_camel(props["ScalingConfig"]).items()}
    for prop in ("UpdateConfig", "LaunchTemplate", "Version", "ReleaseVersion"):
        if props.get(prop):
            fields[prop[:1].lower() + prop[1:]] = _pascal_to_camel(props[prop])
    return fields


def _eks_nodegroup_attrs(ng):
    return {"ClusterName": ng["clusterName"], "NodegroupName": ng["nodegroupName"],
            "Arn": ng["nodegroupArn"]}


def _eks_nodegroup_create(logical_id, props, stack_name):
    import ministack.services.eks as _eks
    cluster_name = props.get("ClusterName", "")
    ng_name = props.get("NodegroupName") or _physical_name(
        stack_name, logical_id, max_len=63)
    body = {
        "nodegroupName": ng_name,
        "instanceTypes": props.get("InstanceTypes", ["t3.medium"]),
        "subnets": props.get("Subnets", []),
        "nodeRole": props.get("NodeRole", f"arn:aws:iam::{get_account_id()}:role/eks-node-role"),
        "amiType": props.get("AmiType", "AL2_x86_64"),
        "diskSize": props.get("DiskSize", 20),
        "tags": _tag_map(props.get("Tags")),
        **_eks_nodegroup_fields(props),
    }
    resp = _eks._create_nodegroup(cluster_name, body)
    if resp[0] >= 400:
        raise ValueError(f"AWS::EKS::Nodegroup create failed: {resp[2]!r}")
    ng = _eks._nodegroups[f"{cluster_name}/{ng_name}"]
    ng.update(_eks_nodegroup_fields(props))
    return ng_name, _eks_nodegroup_attrs(ng)


def _eks_nodegroup_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """ScalingConfig, Labels, Taints, UpdateConfig, LaunchTemplate, versions and Tags are in place."""
    import ministack.services.eks as _eks
    cluster_name = new_props.get("ClusterName", "")
    ng_name = new_props.get("NodegroupName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=63)
    ng = _eks._nodegroups.get(f"{old_props.get('ClusterName', '')}/{physical_id}")
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        f"{cluster_name}/{ng_name}", f"{ng['clusterName']}/{physical_id}" if ng else None,
        _eks_nodegroup_create, _eks_nodegroup_delete, delete_when_id_unchanged=True,
    )
    if replaced is not None:
        return replaced
    if any(old_props.get(p) != new_props.get(p) for p in (
            "NodeRole", "Subnets", "InstanceTypes", "AmiType", "CapacityType", "DiskSize",
            "RemoteAccess")):
        if not new_props.get("NodegroupName"):
            created = _seeded_create(
                _eks_nodegroup_create, logical_id or physical_id, new_props, stack_name)
            _delete_predecessor(_eks_nodegroup_delete, physical_id, old_props)
            return created
        # The replacement's create meets the name still in use and fails, as on AWS.
        return _eks_nodegroup_create(logical_id or physical_id, new_props, stack_name)
    fields = _eks_nodegroup_fields(new_props)
    for key in ("updateConfig", "launchTemplate"):
        if key not in fields:
            ng.pop(key, None)
    ng.update(fields)
    ng["modifiedAt"] = _eks._now()
    for store in (ng["tags"], _eks._tags.setdefault(ng["nodegroupArn"], {})):
        _reconcile_tag_map(store, old_props, new_props)
    return physical_id, _eks_nodegroup_attrs(ng)


def _eks_nodegroup_delete(physical_id, props):
    import ministack.services.eks as _eks
    cluster_name = props.get("ClusterName", "")
    _eks._delete_nodegroup(cluster_name, physical_id)


# --- EventBridge EventBus ---

def _eb_event_bus_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=256)
    if name in _eb._event_buses:
        raise ValueError(f"EventBus already exists: {name}")
    data = {
        "Name": name,
        "Description": props.get("Description", ""),
        "Tags": props.get("Tags", []),
    }
    _eb._create_event_bus(data)
    arn = f"arn:aws:events:{get_region()}:{get_account_id()}:event-bus/{name}"
    return name, {"Arn": arn, "Name": name}


def _eb_event_bus_delete(physical_id, props):
    if physical_id == "default" or physical_id not in _eb._event_buses:
        return
    _eb._delete_event_bus({"Name": physical_id})



# --- EventBridge Archive ---

_EB_ARCHIVE_SETTINGS = ("Description", "EventPattern", "RetentionDays")


def _java_hash_map_order(value):
    """``value`` with its keys in java.util.HashMap order, as CloudFormation hands EventBridge an EventPattern."""
    if isinstance(value, list):
        return [_java_hash_map_order(item) for item in value]
    if not isinstance(value, dict):
        return value
    capacity = 16
    while len(value) > capacity * 3 // 4:
        capacity *= 2

    def bucket(key):
        h = 0
        units = key.encode("utf-16-be")
        for i in range(0, len(units), 2):
            h = (31 * h + int.from_bytes(units[i:i + 2], "big")) & 0xFFFFFFFF
        return (h ^ (h >> 16)) & (capacity - 1)

    ordered = sorted(enumerate(value), key=lambda item: (bucket(item[1]), item[0]))
    return {key: _java_hash_map_order(value[key]) for _, key in ordered}


def _eb_archive_settings(props):
    """The archive settings the template sets, in the API's shapes. A setting
    left out of the template keeps the archive's value, KmsKeyIdentifier too;
    an empty KmsKeyIdentifier clears the key (measured)."""
    data = {}
    if "Description" in props:
        data["Description"] = _template_string(props["Description"])
    if "EventPattern" in props:
        # Compact, with non-ASCII characters as written, as DescribeArchive returns it.
        data["EventPattern"] = json.dumps(_java_hash_map_order(props["EventPattern"]),
                                          separators=(",", ":"), ensure_ascii=False)
    if "RetentionDays" in props:
        data["RetentionDays"] = int(props["RetentionDays"])
    if "KmsKeyIdentifier" in props:
        data["KmsKeyIdentifier"] = _template_string(props["KmsKeyIdentifier"])
    return data


# The resource schema's properties, as CloudFormation's validation checks them:
# (JSON type, minLength, maxLength, pattern). Its "pattern" is unanchored there.
_EB_ARCHIVE_SCHEMA = {
    "ArchiveName": ("string", 1, 48, r"[\.\-_A-Za-z0-9]+"),
    "SourceArn": ("string", None, None, None),
    "Description": ("string", None, None, None),
    "EventPattern": ("object", None, None, None),
    "RetentionDays": ("integer", None, None, None),
    "KmsKeyIdentifier": ("string", 0, 2048, None),
}
_EB_ARCHIVE_SOURCE_ARN_PATTERN = r"^arn:aws([a-z]|\-)*:events:([a-z]|\d|\-)*:([0-9]{12})?:.+\/.+$"


def eb_archive_schema_errors(props):
    """(path, reason) for each AWS::Events::Archive schema error, in Early Validation's order; None is unchecked."""
    errors = [(key, f"Unsupported property [{key}]") for key in props if key not in _EB_ARCHIVE_SCHEMA]
    if "SourceArn" not in props:
        errors.append(("", "Required property [SourceArn] not found"))
    for key, value in props.items():
        if key not in _EB_ARCHIVE_SCHEMA or value is None:
            continue
        kind, min_length, max_length, pattern = _EB_ARCHIVE_SCHEMA[key]
        if kind == "object":
            if not isinstance(value, dict):
                errors.append((key, f"Property [{key}] expected type: JSONObject, found: {_schema_type(value)}"))
        elif kind == "integer":
            found = _schema_integer_type(value)
            if found:
                errors.append((key, f"Property [{key}] expected type: Integer, found: {found}"))
        elif isinstance(value, (dict, list)):
            errors.append((key, f"Property [{key}] expected type: String, found: {_schema_type(value)}"))
        else:
            text = _template_string(value)
            if min_length is not None and len(text) < min_length:
                errors.append((key, f"#/{key}: expected minLength: {min_length}, actual: {len(text)}"))
            if max_length is not None and len(text) > max_length:
                errors.append((key, f"#/{key}: expected maxLength: {max_length}, actual: {len(text)}"))
            if pattern and not re.search(pattern, text):
                errors.append((key, f"Property value [{text}] does not match pattern: {pattern}"))
    return errors


def eb_archive_name_conflict(name):
    """The NAME_CONFLICT_VALIDATION message for an archive name that already exists, or None."""
    if name not in _eb._archives:
        return None
    return f"Resource of type 'AWS::Events::Archive' with identifier '{name}' already exists."


def _eb_archive_handler_error(message, code="InvalidRequest"):
    return ValueError(f'Resource handler returned message: "{message}" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: {code})")


# The handler's codes for the EventBridge errors it relays (measured); any other is InvalidRequest.
_EB_ARCHIVE_HANDLER_CODES = {"ResourceAlreadyExistsException": "AlreadyExists",
                             "ResourceNotFoundException": "NotFound"}


def _eb_archive_service_error(resp):
    """The handler's message for an EventBridge error response: the service's
    message with the SDK's suffix."""
    body = json.loads(resp[2])
    code = _EB_ARCHIVE_HANDLER_CODES.get(body.get("__type"), "InvalidRequest")
    return _eb_archive_handler_error(_sdk_error(body.get("message", ""), "EventBridge", resp[0]), code)


def _eb_archive_check_request(props, creating):
    """The checks the handler makes before it calls EventBridge, with its
    messages and in its order (measured). The name and source are checked on
    create only: an update cannot change them."""
    violations = []
    retention = props.get("RetentionDays")
    if _schema_integer_type(retention) is None and int(retention) < 0:
        violations.append(f"Value '{int(retention)}' at 'retentionDays' failed to satisfy "
                          f"constraint: Member must have value greater than or equal to 0")
    source = _template_string(props.get("SourceArn", ""))
    if creating and not re.fullmatch(_EB_ARCHIVE_SOURCE_ARN_PATTERN, source):
        violations.append(f"Value '{source}' at 'eventSourceArn' failed to satisfy constraint: Member must "
                          f"satisfy regular expression pattern: {_EB_ARCHIVE_SOURCE_ARN_PATTERN}")
    name = _template_string(props.get("ArchiveName", ""))
    if creating and not re.fullmatch(_EB_ARCHIVE_SCHEMA["ArchiveName"][3], name):
        violations.append(f"Value '{name}' at 'archiveName' failed to satisfy constraint: Member must satisfy "
                          f"regular expression pattern: {_EB_ARCHIVE_SCHEMA['ArchiveName'][3]}")
    if violations:
        count = f"{len(violations)} validation error{'s' if len(violations) > 1 else ''} detected"
        raise _eb_archive_handler_error(f"Invalid request provided: {count}: {'; '.join(violations)}")
    if props.get("KmsKeyIdentifier") and _kms._resolve_key(_template_string(props["KmsKeyIdentifier"])) is None:
        raise _eb_archive_handler_error(
            "Invalid request provided: The provided KMS key does not exist. Please ensure that the key "
            "identifier is correct and your key exists in the same region as the event source.")


def _eb_archive_attrs(name):
    return {"Arn": _eb._archives[name]["ArchiveArn"]}


def _eb_archive_create(logical_id, props, stack_name):
    """Ref is the archive name. A generated name is the logical id, cut to 35
    characters, then - and 12 random letters and digits: 48, the API's limit."""
    suffix = "".join(random.choices(string.ascii_letters + string.digits, k=12))
    name = _template_string(props.get("ArchiveName") or f"{logical_id[:35]}-{suffix}")
    _eb_archive_check_request({**props, "ArchiveName": name}, creating=True)
    resp = _eb._create_archive({
        "ArchiveName": name,
        "EventSourceArn": _template_string(props.get("SourceArn", "")),
        **_eb_archive_settings(props),
    })
    if resp[0] >= 400:
        raise _eb_archive_service_error(resp)
    return name, _eb_archive_attrs(name)


def _eb_archive_update(physical_id, old_props, new_props, stack_name):
    if not any(key in new_props for key in _EB_ARCHIVE_SETTINGS):
        raise _eb_archive_handler_error(
            "Invalid request provided: At least one of EventPattern, RetentionDays or Description must be provided.")
    _eb_archive_check_request(new_props, creating=False)
    resp = _eb._update_archive({"ArchiveName": physical_id, **_eb_archive_settings(new_props)})
    if resp[0] >= 400:
        raise _eb_archive_service_error(resp)
    return physical_id, _eb_archive_attrs(physical_id)


def _eb_archive_delete(physical_id, props):
    if physical_id in _eb._archives:
        _eb._delete_archive({"ArchiveName": physical_id})


# --- Kinesis Stream ---

def _kinesis_stream_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, lowercase=True, max_len=128)
    smd = props.get("StreamModeDetails") or {}
    stream_mode = smd.get("StreamMode", "PROVISIONED") if isinstance(smd, dict) else "PROVISIONED"
    if stream_mode == "ON_DEMAND":
        shard_count = 4
    else:
        shard_count = int(props.get("ShardCount", 1))
    if shard_count < 1:
        shard_count = 1

    retention = int(props.get("RetentionPeriodHours", 24))
    if retention < 24:
        retention = 24
    if retention > 8760:
        retention = 8760

    arn = f"arn:aws:kinesis:{get_region()}:{get_account_id()}:stream/{name}"
    stream_id = new_uuid()

    _kinesis._streams[name] = {
        "StreamName": name,
        "StreamARN": arn,
        "StreamStatus": "ACTIVE",
        "StreamModeDetails": {"StreamMode": stream_mode},
        "RetentionPeriodHours": retention,
        "shards": _kinesis._build_shards(shard_count),
        "tags": _tag_map(props.get("Tags")),
        "CreationTimestamp": int(time.time()),
        "EncryptionType": "NONE",
    }
    _kinesis_stream_apply_encryption(name, props)
    return name, {"Arn": arn, "StreamId": stream_id}


def _kinesis_stream_apply_encryption(name, props):
    """StreamEncryption is applied in place, the KeyId kept as written (key ARN, key id or alias);
    a stream without it has encryption stopped."""
    encryption = props.get("StreamEncryption")
    if encryption:
        _kinesis._start_stream_encryption({"StreamName": name, "EncryptionType": encryption.get("EncryptionType"),
                                           "KeyId": encryption.get("KeyId")})
    else:
        _kinesis._stop_stream_encryption({"StreamName": name})


def _kinesis_stream_delete(physical_id, props):
    stream = _kinesis._streams.pop(physical_id, None)
    if not stream:
        return
    for tok in [t for t, s in _kinesis._shard_iterators.items() if s["stream"] == physical_id]:
        del _kinesis._shard_iterators[tok]
    for carn in [a for a, c in _kinesis._consumers.items() if c["StreamARN"] == stream["StreamARN"]]:
        del _kinesis._consumers[carn]


# --- Kinesis ResourcePolicy ---

def _kinesis_resource_policy_put(props):
    """PutResourcePolicy with the template's document, sent compact as the handler sends it (Kinesis's
    error positions count from it); the ARN is the physical id and the type has no Fn::GetAtt attributes.
    A string document is sent as a JSON string, which Kinesis refuses; AWS refuses the template."""
    arn = props.get("ResourceArn")
    policy = json.dumps(props.get("ResourcePolicy"), separators=(",", ":"))
    resp = _kinesis._put_resource_policy({"ResourceARN": arn, "Policy": policy}, {})
    if resp[0] >= 400:
        # Recorded on AWS (us-east-1): NotFound for a missing stream, InvalidRequest for a refused policy.
        body = json.loads(resp[2])
        code = "NotFound" if body.get("__type") == "ResourceNotFoundException" else "InvalidRequest"
        extended_id = base64.b64encode(os.urandom(57)).decode()
        raise ValueError(
            f'Resource handler returned message: "{body.get("message", "")} (Service: Kinesis, '
            f"Status Code: {resp[0]}, Request ID: {new_uuid()}, Extended Request ID: {extended_id}) "
            f'(SDK Attempt Count: 1)" (RequestToken: {new_uuid()}, HandlerErrorCode: {code})')
    return arn, {}


def _kinesis_resource_policy_create(logical_id, props, stack_name):
    arn = props.get("ResourceArn")
    if _kinesis._resource_policies.get(arn):
        raise ValueError(
            "Resource handler returned message: \"Resource of type 'AWS::Kinesis::ResourcePolicy' with "
            f"identifier '{arn}' already exists.\" (RequestToken: {new_uuid()}, HandlerErrorCode: AlreadyExists)")
    return _kinesis_resource_policy_put(props)


def _kinesis_resource_policy_update(physical_id, old_props, new_props, stack_name):
    return _kinesis_resource_policy_put(new_props)


def _kinesis_resource_policy_delete(physical_id, props):
    # A policy already gone with its stream counts as deleted.
    _kinesis._delete_resource_policy({"ResourceARN": physical_id}, {})


# --- Lambda Permission ---

def _lambda_function_for_cfn_ref(function_ref: str) -> tuple[dict | None, str, str, str | None]:
    if isinstance(function_ref, str) and function_ref.startswith("arn:"):
        name, qualifier = _lambda_svc._resolve_request_scoped_name_and_qualifier(function_ref)
        if name == function_ref:
            return None, function_ref, function_ref, None
        func = _lambda_svc._functions.get(name)
        if not _lambda_svc._function_qualifier_exists(func, qualifier):
            return None, function_ref, function_ref, qualifier
    else:
        name, qualifier = _lambda_svc._resolve_name_and_qualifier(function_ref)
        func = _lambda_svc._functions.get(name)
        if func is not None and not _lambda_svc._function_qualifier_exists(func, qualifier):
            return None, function_ref, function_ref, qualifier

    if func is None:
        return None, function_ref, function_ref, qualifier

    resource_arn = func["config"]["FunctionArn"]
    if qualifier:
        resource_arn = f"{resource_arn}:{qualifier}"
    return func, name, resource_arn, qualifier


# Every property of the type, all create-only
# (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-lambda-permission.html),
# forwarded to AddPermission under the same names.
_LAMBDA_PERMISSION_PROPERTIES = (
    "Action",
    "Principal",
    "SourceArn",
    "SourceAccount",
    "PrincipalOrgID",
    "FunctionUrlAuthType",
    "InvokedViaFunctionUrl",
    "EventSourceToken",
)


def _lambda_permission_sids(props, logical_id, physical_id):
    """The candidate Sids a permission resource may have written.

    An explicit ``Id`` (ministack-legacy property, not on the AWS reference)
    is the Sid verbatim. Otherwise the Sid is the generated physical id, the
    shape real CloudFormation mints (``<stack>-<LogicalId>-XXXXXXXX``); the
    bare logical id is kept as a fallback candidate so stacks persisted by
    earlier releases (whose default Sid was the logical id) still delete
    their statement.
    """
    if props.get("Id"):
        return [props["Id"]]
    return [sid for sid in (physical_id, logical_id) if sid]


def _lambda_permission_create(logical_id, props, stack_name):
    pid = f"{stack_name}-{logical_id}-{new_uuid()[:8]}"
    func, func_name, _resource_arn, qualifier = _lambda_function_for_cfn_ref(props.get("FunctionName", ""))
    if func:
        # Real CloudFormation generates the statement id — it is the
        # resource's physical id, unique per instance, which is what lets a
        # replacement's predecessor be deleted by Sid without touching the
        # successor. ``Id`` overrides it for templates written against
        # earlier MiniStack releases.
        data = {"StatementId": props.get("Id") or pid, "Principal": "*"}
        data.update({key: props[key] for key in _LAMBDA_PERMISSION_PROPERTIES if props.get(key) is not None})
        status, _headers, body = _lambda_svc._add_permission(func_name, data, path_qualifier=qualifier)
        if status >= 400:
            raise ValueError(
                f"AWS::Lambda::Permission AddPermission failed: {body.decode() if isinstance(body, bytes) else body}"
            )
    return pid, {}


def _lambda_permission_remove_statement(props, sids):
    func, func_name, _resource_arn, qualifier = _lambda_function_for_cfn_ref(props.get("FunctionName", ""))
    if func:
        # A statement already gone (removed by hand, or the function policy
        # rewritten) is nothing to fail a stack delete over.
        for sid in sids:
            _lambda_svc._remove_permission(func_name, sid, {}, path_qualifier=qualifier)


def _lambda_permission_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Every AWS::Lambda::Permission property requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-lambda-permission.html),
    so any change is AddPermission under a fresh physical id followed by
    RemovePermission of the old statement, the order CloudFormation replaces
    in, unless the template retains the old one. The fresh generated Sid is
    what keeps the engine's predecessor cleanup (which deletes by the OLD
    resource's Sid) and the rollback of a failed later resource (which
    deletes by the NEW one) on their own statements.

    The one degenerate case is an explicit legacy ``Id`` that names the Sid
    the old resource wrote: the Sid then cannot change, AddPermission would
    refuse the duplicate, so the statement is removed and re-put under it and
    the physical id is kept (not a replacement). That is the FIRST candidate
    only, the Sid the old resource actually used; the second is the
    persisted-by-an-earlier-release fallback, and a new ``Id`` naming it is a
    real Sid change and so a real replacement.
    """
    old_sids = _lambda_permission_sids(old_props, logical_id, physical_id)
    if new_props.get("Id") and old_sids and new_props["Id"] == old_sids[0]:
        # The Sid cannot change, so the statement is re-put under it and the
        # physical id is kept: not a replacement.
        _lambda_permission_remove_statement(old_props, old_sids)
        _new_pid, attrs = _lambda_permission_create(logical_id or physical_id, new_props, stack_name)
        return physical_id, attrs
    new_pid, attrs = _lambda_permission_create(logical_id or physical_id, new_props, stack_name)
    _delete_predecessor(_lambda_permission_remove_statement, old_props, old_sids)
    return new_pid, attrs


def _lambda_permission_delete(physical_id, props, logical_id=None):
    # The Sid candidates mirror create exactly (explicit Id, the generated
    # physical id, or the pre-upgrade logical-id default), so the statement
    # this resource added is removed — on stack delete, on the engine's
    # predecessor cleanup after a replacement, and on the rollback of one.
    _lambda_permission_remove_statement(
        props, _lambda_permission_sids(props, logical_id, physical_id))


# --- Lambda Version ---

def _lambda_version_function(props):
    """The target function and its name; FunctionScalingConfig needs a capacity provider."""
    func, func_name, _resource_arn, _qualifier = _lambda_function_for_cfn_ref(props.get("FunctionName", ""))
    if func and props.get("FunctionScalingConfig") and not func["config"].get("CapacityProviderConfig"):
        raise ValueError("FunctionScalingConfig can't be specified for this Lambda function type.")
    return func, func_name


def _lambda_version_create(logical_id, props, stack_name):
    func, func_name = _lambda_version_function(props)
    if func:
        latest = max(func["versions"], key=int, default=None)
        if latest and func["versions"][latest].get("function_revision") == func["config"]["RevisionId"]:
            raise ValueError(
                f"A version for this Lambda function exists ( {latest} ). "
                "Modify the function to create a new version."
            )
        status, _headers, body = _lambda_svc._publish_version(
            func_name, {"Description": props.get("Description")})
        if status >= 400:
            raise ValueError(f"AWS::Lambda::Version PublishVersion failed: {body.decode()}")
        # Ref on AWS::Lambda::Version returns the *qualified* ARN
        # (arn:...:function:name:version) — that qualifier is also what lets
        # the delete handler find the version it published.
        config = json.loads(body)
        return config["FunctionArn"], {"Version": config["Version"]}
    ver_arn = f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{func_name}:1"
    return ver_arn, {"Version": "1"}


def _lambda_version_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """FunctionScalingConfig updates in place; every other property publishes a new version."""
    if ({k: v for k, v in old_props.items() if k != "FunctionScalingConfig"}
            != {k: v for k, v in new_props.items() if k != "FunctionScalingConfig"}):
        return _lambda_version_create(logical_id or physical_id, new_props, stack_name)
    _lambda_version_function(new_props)
    return physical_id, {"Version": physical_id.rsplit(":", 1)[-1]}


def _lambda_version_delete(physical_id, props):
    """Remove the published version, as DeleteFunction with a qualifier does.

    Idempotent when the function (or the version itself) is already gone —
    the usual case when the same stack also owns the function and deletes it
    first in reverse dependency order.
    """
    func, _func_name, _resource_arn, _qualifier = _lambda_function_for_cfn_ref(
        props.get("FunctionName", "")
    )
    if func is None:
        return
    version = physical_id.rsplit(":", 1)[-1]
    if version.isdigit():
        func["versions"].pop(version, None)


# --- CloudFormation WaitCondition / WaitConditionHandle ---

def _cfn_wait_condition_definition(stack_name: str, logical_id: str) -> dict:
    """The resource definition as the running operation sees it: the stack
    record's ``_template_body`` is the template being deployed (create,
    update and change-set execution set it before the run starts)."""
    from ministack.services.cloudformation import _stacks
    from ministack.services.cloudformation.engine import _parse_template
    stack = _stacks.get(stack_name) or {}
    template = None
    body = stack.get("_template_body")
    if body:
        try:
            template = _parse_template(body)
        except Exception:
            template = None
    if not isinstance(template, dict):
        template = stack.get("_template") or {}
    res_def = (template.get("Resources") or {}).get(logical_id) or {}
    return res_def if isinstance(res_def, dict) else {}


def _cfn_wait_condition_create(logical_id, props, stack_name):
    """WaitCondition: block the stack until ``Count`` SUCCESS signals arrived,
    a FAILURE signal arrived, or the timeout passed. With a ``CreationPolicy``
    the signals come through SignalResource only; otherwise through the
    handle's URL (and SignalResource). Runs on a worker thread (see
    ``_runs_on_worker_thread`` in stacks.py)."""
    from ministack.services.cloudformation import wait_conditions as _wc
    stack_id = _cr_stack_id(stack_name)
    res_def = _cfn_wait_condition_definition(stack_name, logical_id)
    if "CreationPolicy" in res_def:
        creation_policy = res_def.get("CreationPolicy")
        if not isinstance(creation_policy, dict):
            raise ValueError(f"WaitCondition {logical_id!r}: CreationPolicy must be an object")
        signal = creation_policy.get("ResourceSignal")
        if signal is None:
            signal = {}
        if not isinstance(signal, dict):
            raise ValueError(f"WaitCondition {logical_id!r}: CreationPolicy ResourceSignal must be an object")
        count = _wc.validate_count(signal.get("Count"), logical_id)
        timeout_s = _wc.validate_resource_signal_timeout(signal.get("Timeout"), logical_id)
        token = _wc.register_slot(stack_id)
    else:
        token = _wc.token_from_url(props.get("Handle"))
        if token is None or _wc.handle_owner(token) != stack_id:
            raise ValueError(
                f"WaitCondition {logical_id!r}: Handle must be the Ref of an "
                "AWS::CloudFormation::WaitConditionHandle of this stack"
            )
        if props.get("Timeout") in (None, ""):
            raise ValueError(f"WaitCondition {logical_id!r}: Timeout is required")
        count = _wc.validate_count(props.get("Count"), logical_id)
        timeout_s = _wc.validate_timeout_seconds(props.get("Timeout"), logical_id)
    data = _wc.wait_for(token, stack_id, stack_name, logical_id,
                        "AWS::CloudFormation::WaitCondition", count, timeout_s)
    pid = f"{stack_name}-{logical_id}-{new_uuid()[:8]}"
    return pid, {"Data": json.dumps(data), "Id": pid}


def _cfn_wait_condition_update(physical_id, old_props, new_props, stack_name):
    """AWS refuses the update outright: UPDATE_FAILED with "Update to resource
    type AWS::CloudFormation::WaitCondition is not supported", then a rollback
    (captured eu-north-1 2026-09-19). Succeeding silently hid that."""
    raise ValueError(
        "Update to resource type AWS::CloudFormation::WaitCondition is not supported."
    )


def _cfn_wait_condition_handle_create(logical_id, props, stack_name):
    """WaitConditionHandle: the physical id (and ``Ref``) is the URL a signal
    is PUT to, served under ``/_ministack/cfn-signal/``; ``Id`` is its token."""
    from ministack.services.cloudformation import wait_conditions as _wc
    url, token = _wc.register_handle(_cr_stack_id(stack_name))
    return url, {"Ref": url, "Id": token}


def _cfn_wait_condition_handle_delete(physical_id, props):
    """Forget the handle: a later PUT to its URL is a 404."""
    from ministack.services.cloudformation import wait_conditions as _wc
    _wc.discard_handle(physical_id)


def _cfn_noop_delete(physical_id, props):
    """Explicit no-op delete for the intentionally stateless internal types,
    so that _delete_resource's missing-handler check stays reserved for types
    that really do leak state."""


# --- CloudFormation Nested Stack (AWS::CloudFormation::Stack) ---

def _check_nested_stack_capabilities(parent_stack_name, template, capabilities=None):
    """Refuse a nested stack's template whose IAM resources the parent did
    not acknowledge. AWS asks for the capabilities on the parent ("For nested
    stacks that contain IAM resources, you must acknowledge IAM capabilities",
    using-cfn-nested-stacks), so the set the parent stored covers the child
    and, through the child's own record, every level below it. Like the
    parent's check it runs under AUTH=true only. A
    child template with a macro needs CAPABILITY_AUTO_EXPAND on the parent.
    """
    from ministack.services.cloudformation.handlers import (
        _capabilities_enforced,
        _insufficient_capabilities_message,
        _missing_capabilities,
        _required_iam_capabilities,
        _uses_macro,
    )
    if not _capabilities_enforced():
        return
    required = _required_iam_capabilities(template)
    if _uses_macro(template):
        required.append("CAPABILITY_AUTO_EXPAND")
    if capabilities is None:
        capabilities = _parent_capabilities(parent_stack_name)
    missing = _missing_capabilities(set(capabilities), required)
    if missing:
        raise ValueError(_insufficient_capabilities_message(missing))


def _parent_capabilities(parent_stack_name):
    """The capabilities the parent stack acknowledged on its last operation."""
    from ministack.services.cloudformation import _stacks
    return list((_stacks.get(parent_stack_name) or {}).get("Capabilities", []))


def _inherited_capabilities(parent_stack_name):
    """What a child stack's record carries, which is the parent's set where
    the check runs and nothing elsewhere. The set exists to be read by the
    check on the level below, so recording it where no check runs would only
    change what DescribeStacks reports on a child.
    """
    from ministack.services.cloudformation.handlers import _capabilities_enforced
    return _parent_capabilities(parent_stack_name) if _capabilities_enforced() else []


def _cfn_nested_stack_deploy(logical_id, props, parent_stack_name, *,
                             previous_physical_id=None, previous_props=None,
                             template_body=None, child_name=None, capabilities=None):
    """Provision an `AWS::CloudFormation::Stack` nested-stack resource, or a
    StackSet's instance (its own ``template_body``, ``child_name`` and ``capabilities``).

    Mirrors the synchronous core of `stacks._deploy_stack_async` but runs
    inline so the parent's deploy loop can read the child's Outputs (exposed
    as `Outputs.<Name>` keys on the returned attrs dict so `Fn::GetAtt:
    [Nested, Outputs.X]` resolves natively).

    Returns ``(child_stack_id, attrs)`` where ``attrs["Outputs.<Name>"]``
    carries each output value. ``Outputs.<Name>`` keys match the dotted
    sub-attribute form CDK and console-built templates emit.
    """
    import copy

    from ministack.core.responses import get_account_id, get_region, new_uuid
    from ministack.services.cloudformation import (
        _stack_events,
        _stacks,
    )
    from ministack.services.cloudformation.engine import (
        _evaluate_conditions,
        _parse_template,
        _resolve_parameters,
        _resolve_refs,
        _topological_sort,
    )
    from ministack.services.cloudformation.helpers import _resolve_template
    from ministack.services.cloudformation.stacks import _add_event, _resource_policy

    template_url = props.get("TemplateURL")
    if template_body is None and not template_url:
        raise ValueError(
            "AWS::CloudFormation::Stack requires TemplateURL "
            "(inline TemplateBody is not supported by real AWS either)"
        )

    err = None
    if template_body is None:
        template_body, err = _resolve_template({"TemplateURL": [template_url]})
    if err is not None:
        raise ValueError(f"Failed to fetch nested-stack template: {template_url}")
    if not template_body:
        raise ValueError(f"Nested-stack template empty at {template_url}")

    template = _parse_template(template_body)
    _check_nested_stack_capabilities(parent_stack_name, template, capabilities)

    raw_param_props = props.get("Parameters") or {}
    if isinstance(raw_param_props, dict):
        if any(isinstance(v, list) for v in raw_param_props.values()):
            # AWS fails a list here, for example a Ref to a CommaDelimitedList
            raise ValueError("Value of property Parameters must be an object with String (or simple type) properties")
        provided_params = [
            {"Key": k, "Value": "" if v is None else str(v)}
            for k, v in raw_param_props.items()
        ]
    else:
        provided_params = []
    param_values = _resolve_parameters(template, provided_params)

    is_update = previous_physical_id is not None
    if is_update and previous_physical_id in _stacks:
        child_name = previous_physical_id
        previous_stack_snapshot = copy.deepcopy(_stacks[child_name])
    else:
        child_name = child_name or f"{parent_stack_name}-{logical_id}-{new_uuid()[:12]}"
        previous_stack_snapshot = None

    child_stack_id = (
        f"arn:aws:cloudformation:{get_region()}:{get_account_id()}:"
        f"stack/{child_name}/{new_uuid()}"
    )
    if previous_stack_snapshot:
        child_stack_id = previous_stack_snapshot.get("StackId", child_stack_id)

    status_prefix = "UPDATE" if is_update else "CREATE"
    child_stack = {
        "StackName": child_name,
        "StackId": child_stack_id,
        "StackStatus": f"{status_prefix}_IN_PROGRESS",
        "StackStatusReason": "",
        "CreationTime": now_iso(),
        "LastUpdatedTime": now_iso(),
        "Description": template.get("Description", ""),
        "Parameters": [
            {"ParameterKey": k, "ParameterValue": v["Value"], "NoEcho": v["NoEcho"]}
            for k, v in param_values.items()
        ],
        "Tags": [
            {"Key": key, "Value": value}
            for key, value in _tag_map(props.get("Tags")).items()
            if not key.startswith("aws:")
        ],
        "Outputs": [],
        "DisableRollback": True,
        "_resources": (previous_stack_snapshot.get("_resources", {})
                       if previous_stack_snapshot else {}),
        "_template": template,
        "_template_body": template_body,
        "_resolved_params": param_values,
        "_conditions": _evaluate_conditions(template, param_values),
        "_parent_stack_name": parent_stack_name,
        # AWS: ParentId is the direct parent, RootId the top-level stack at every depth.
        "RootId": _nested_root_id(parent_stack_name),
        "ParentId": _cr_stack_id(parent_stack_name),
        # The parent's acknowledgement covers every level of nesting, so a
        # child of this child reads the same set. Only the check needs it, so
        # it is recorded only where the check runs: elsewhere a child's
        # DescribeStacks reports what it reported before, nothing.
        "Capabilities": (_inherited_capabilities(parent_stack_name)
                         if capabilities is None else list(capabilities)),
    }
    _stacks[child_name] = child_stack
    _stack_events.setdefault(child_stack_id, [])

    _add_event(child_stack_id, child_name, child_name,
               "AWS::CloudFormation::Stack", f"{status_prefix}_IN_PROGRESS",
               physical_id=child_stack_id)

    mappings = template.get("Mappings", {})
    conditions = child_stack["_conditions"]
    resources_defs = template.get("Resources", {})
    outputs_defs = template.get("Outputs", {})

    try:
        ordered = _topological_sort(resources_defs, conditions)
    except ValueError as exc:
        child_stack["StackStatus"] = f"{status_prefix}_FAILED"
        child_stack["StackStatusReason"] = str(exc)
        _add_event(child_stack_id, child_name, child_name,
                   "AWS::CloudFormation::Stack", f"{status_prefix}_FAILED",
                   str(exc), child_stack_id)
        raise

    provisioned: dict = child_stack["_resources"]
    prev_resources = (previous_stack_snapshot.get("_resources", {})
                      if previous_stack_snapshot else {})

    for child_logical_id in ordered:
        res_def = resources_defs[child_logical_id]
        cond = res_def.get("Condition")
        if cond and not conditions.get(cond, True):
            continue
        resource_type = res_def.get("Type", "AWS::CloudFormation::CustomResource")
        raw_props = res_def.get("Properties", {})
        resolved_props = _resolve_refs(
            copy.deepcopy(raw_props), provisioned, param_values,
            conditions, mappings, child_name, child_stack_id,
        )
        if isinstance(resolved_props, dict):
            resolved_props = {k: v for k, v in resolved_props.items()
                              if v is not _NO_VALUE_SENTINEL()}

        _add_event(child_stack_id, child_name, child_logical_id, resource_type,
                   f"{status_prefix}_IN_PROGRESS", properties=resolved_props)
        name_seed = ""
        try:
            prev = prev_resources.get(child_logical_id)
            new_tagged = _with_stack_tags(
                resource_type, resolved_props, child_stack["Tags"],
                child_name, child_stack_id, child_logical_id)
            if prev:
                old_tagged = _with_stack_tags(
                    resource_type, prev.get("Properties", {}),
                    (previous_stack_snapshot or {}).get("Tags") or [],
                    child_name, child_stack_id, child_logical_id)
                # The child's own UpdateReplacePolicy decides whether a
                # handler-side replacement keeps the predecessor; without
                # this the parent's policy leaked into the child's handlers.
                token = _RETAIN_REPLACED.set(_resource_policy(
                    res_def, "UpdateReplacePolicy", provisioned, param_values,
                    conditions, mappings, child_name, child_stack_id,
                ) in _RETAINING_POLICIES)
                # The child has no cleanup phase of its own: its handlers
                # delete the predecessor at once, not into the parent's queue.
                deferred_token = _DEFERRED_PREDECESSOR_DELETES.set(None)
                seed_token = _NAME_SEED.set(prev.get("_name_seed", ""))
                try:
                    physical_id, attrs = _update_resource(
                        resource_type, prev.get("PhysicalResourceId", child_logical_id),
                        old_tagged, new_tagged, child_name, child_logical_id,
                        prev.get("Attributes"),
                    )
                    name_seed = _NAME_SEED.get()
                finally:
                    _NAME_SEED.reset(seed_token)
                    _DEFERRED_PREDECESSOR_DELETES.reset(deferred_token)
                    _RETAIN_REPLACED.reset(token)
            else:
                physical_id, attrs = _provision_resource(
                    resource_type, child_logical_id, new_tagged, child_name,
                )
        except Exception as exc:
            child_stack["StackStatus"] = f"{status_prefix}_FAILED"
            child_stack["StackStatusReason"] = (
                f"Resource {child_logical_id} failed: {exc}"
            )
            _add_event(child_stack_id, child_name, child_logical_id, resource_type,
                       f"{status_prefix}_FAILED", str(exc), properties=resolved_props)
            raise

        provisioned[child_logical_id] = {
            "PhysicalResourceId": physical_id,
            "ResourceType": resource_type,
            "ResourceStatus": f"{status_prefix}_COMPLETE",
            "LogicalResourceId": child_logical_id,
            "Properties": resolved_props,
            "Attributes": attrs,
            "Timestamp": now_iso(),
        }
        if name_seed:
            provisioned[child_logical_id]["_name_seed"] = name_seed
        _add_event(child_stack_id, child_name, child_logical_id, resource_type,
                   f"{status_prefix}_COMPLETE", physical_id=physical_id,
                   properties=resolved_props)

    if is_update:
        snapshot = previous_stack_snapshot or {}
        old_template = snapshot.get("_template", {}) or {}
        old_defs = old_template.get("Resources", {}) or {}
        old_conditions = snapshot.get("_conditions", conditions)
        stale_ids = set(prev_resources) - set(ordered)
        # Dependents first, as the top-level update removes them.
        try:
            removal_order = [lid for lid in _topological_sort(old_defs, old_conditions)
                             if lid in stale_ids]
        except ValueError:
            removal_order = []
        removal_order += [lid for lid in stale_ids if lid not in removal_order]
        for stale_id in reversed(removal_order):
            old = prev_resources[stale_id]
            provisioned.pop(stale_id, None)
            policy = _resource_policy(
                old_defs.get(stale_id), "DeletionPolicy", provisioned,
                snapshot.get("_resolved_params", {}), old_conditions,
                old_template.get("Mappings", {}), child_name, child_stack_id,
            )
            if policy in _RETAINING_POLICIES:
                _add_event(child_stack_id, child_name, stale_id, old.get("ResourceType", ""),
                           "DELETE_SKIPPED", physical_id=old.get("PhysicalResourceId", ""))
                continue
            try:
                if policy == "Snapshot":
                    _snapshot_resource(old.get("ResourceType", ""),
                                       old.get("PhysicalResourceId", ""),
                                       old.get("Properties", {}))
                _delete_resource(old.get("ResourceType", ""),
                                 old.get("PhysicalResourceId", ""),
                                 old.get("Properties", {}),
                                 child_name, stale_id)
            except Exception as exc:
                # As for a top-level stack: the resource stays in the child
                # stack as DELETE_FAILED so a later delete retries it.
                logger.error("Nested-stack %s: failed to delete pruned %s: %s",
                             child_name, stale_id, exc)
                stale = provisioned.setdefault(stale_id, dict(old))
                stale["ResourceStatus"] = "DELETE_FAILED"
                stale["ResourceStatusReason"] = str(exc)
                stale["Timestamp"] = now_iso()

    resolved_outputs = []
    output_attrs: dict[str, str] = {}
    for out_name, out_def in outputs_defs.items():
        cond = out_def.get("Condition")
        if cond and not conditions.get(cond, True):
            continue
        out_value = _resolve_refs(
            copy.deepcopy(out_def.get("Value", "")),
            provisioned, param_values, conditions,
            mappings, child_name, child_stack_id,
        )
        resolved_outputs.append({
            "OutputKey": out_name,
            "OutputValue": str(out_value),
            "Description": out_def.get("Description", ""),
        })
        output_attrs[f"Outputs.{out_name}"] = str(out_value)

    child_stack["Outputs"] = resolved_outputs
    child_stack["StackStatus"] = f"{status_prefix}_COMPLETE"
    _add_event(child_stack_id, child_name, child_name,
               "AWS::CloudFormation::Stack", f"{status_prefix}_COMPLETE",
               physical_id=child_stack_id)

    # Real AWS: Ref of AWS::CloudFormation::Stack returns the child StackId
    # (ARN), not the stack name. DescribeStacks/_delete handlers below accept
    # either form for lookup so callers using Ref->DescribeStacks keep working.
    return child_stack_id, output_attrs


def _NO_VALUE_SENTINEL():
    from ministack.services.cloudformation.engine import _NO_VALUE
    return _NO_VALUE


def _cfn_nested_stack_create(logical_id, props, stack_name):
    return _cfn_nested_stack_deploy(logical_id, props, stack_name)


def _cfn_nested_stack_update(physical_id, old_props, new_props, stack_name):
    return _cfn_nested_stack_deploy(
        physical_id, new_props, stack_name,
        previous_physical_id=_nested_stack_lookup_name(physical_id),
        previous_props=old_props,
    )


def _nested_stack_lookup_name(physical_id_or_arn):
    """Resolve a nested-stack physical id (StackId ARN or stack name) to its
    `_stacks` dict key. Returns the input if no ARN match is found."""
    from ministack.services.cloudformation import _stacks
    if physical_id_or_arn in _stacks:
        return physical_id_or_arn
    for name, stk in _stacks.items():
        if stk.get("StackId") == physical_id_or_arn:
            return name
    return physical_id_or_arn


def _cfn_nested_stack_delete(physical_id, props):
    from ministack.services.cloudformation import _exports, _stacks
    child_name = _nested_stack_lookup_name(physical_id)
    child_stack = _stacks.get(child_name)
    if not child_stack:
        return

    resources = child_stack.get("_resources", {})
    template = child_stack.get("_template", {})
    res_defs = template.get("Resources", {}) if template else {}
    conditions = child_stack.get("_conditions", {})
    try:
        from ministack.services.cloudformation.engine import _topological_sort
        ordered = (_topological_sort(res_defs, conditions)
                   if res_defs else list(resources.keys()))
    except Exception:
        ordered = list(resources.keys())

    for child_logical_id in reversed(ordered):
        res = resources.get(child_logical_id)
        if not res:
            continue
        try:
            _delete_resource(
                res.get("ResourceType", ""),
                res.get("PhysicalResourceId", ""),
                res.get("Properties", {}),
                child_name, child_logical_id,
            )
        except Exception as exc:
            logger.warning("Nested-stack %s: delete of %s failed: %s",
                           child_name, child_logical_id, exc)

    for out in child_stack.get("Outputs", []):
        export_name = out.get("ExportName")
        if export_name:
            _exports.pop(export_name, None)

    child_stack["StackStatus"] = "DELETE_COMPLETE"
    child_stack["_resources"] = {}
    # Leave the stack entry in _stacks so DescribeStacks on the child id still
    # returns DELETE_COMPLETE, matching real AWS behaviour for nested stacks
    # whose parents are torn down.


# --- CloudFormation StackSet: one SELF_MANAGED instance in the stack's own account and Region, as a nested stack ---

_STACK_SET_PROPERTIES = frozenset({
    "StackSetName", "PermissionModel", "StackInstancesGroup", "TemplateBody", "Parameters",
    "Capabilities", "Description", "Tags", "AdministrationRoleARN", "ExecutionRoleName",
    "ManagedExecution", "OperationPreferences"})
_STACK_SET_NAMES = threading.Lock()


def _stack_set_instance(props):
    """The instance's nested-stack properties; refuses a StackSet MiniStack does not deploy."""
    from ministack.core.responses import get_account_id, get_region
    local = [{"DeploymentTargets": {"Accounts": [get_account_id()]}, "Regions": [get_region()]}]
    unsupported = sorted(set(props) - _STACK_SET_PROPERTIES)
    if (unsupported or not isinstance(props.get("StackSetName"), str)
            or props.get("PermissionModel") != "SELF_MANAGED"
            or props.get("StackInstancesGroup") != local
            or not isinstance(props.get("TemplateBody"), str)):
        raise ValueError(
            "MiniStack does not emulate this AWS::CloudFormation::StackSet: it deploys only one with a "
            "StackSetName, PermissionModel SELF_MANAGED, an inline TemplateBody and one StackInstancesGroup "
            "whose DeploymentTargets.Accounts and Regions are this stack's own account and Region"
            + (f"; unsupported properties: {', '.join(unsupported)}" if unsupported else ""))
    return {"Parameters": {p["ParameterKey"]: p["ParameterValue"] for p in props.get("Parameters") or []},
            "Tags": props.get("Tags") or []}


def _stack_set_create(logical_id, props, stack_name):
    from ministack.core.responses import new_uuid
    from ministack.services.cloudformation import _stack_sets
    instance = _stack_set_instance(props)
    name = props["StackSetName"]
    stack_set_id = f"{name}:{new_uuid()}"
    record = {"StackSetId": stack_set_id, "StackSetName": name, "Status": "ACTIVE",
              "Properties": props, "InstanceStack": f"StackSet-{name}-{new_uuid()}"}
    with _STACK_SET_NAMES:  # held only to reserve the name, not across the deploy
        if any(r["StackSetName"] == name and r["Status"] == "ACTIVE" for r in _stack_sets.values()):
            raise ValueError(f"StackSet {name} already exists")
        _stack_sets[stack_set_id] = record
    try:
        _cfn_nested_stack_deploy(logical_id, instance, stack_name, template_body=props["TemplateBody"],
                                 child_name=record["InstanceStack"], capabilities=props.get("Capabilities") or [])
    except Exception:
        # The failed resource is not recorded, so the stack's rollback cannot delete it.
        _cfn_nested_stack_delete(record["InstanceStack"], {})
        _stack_sets.pop(stack_set_id, None)
        raise
    return stack_set_id, {"StackSetId": stack_set_id}


def _stack_set_update(physical_id, old_props, new_props, stack_name):
    from ministack.services.cloudformation import _stack_sets
    instance = _stack_set_instance(new_props)
    record = _stack_sets[physical_id]
    # AWS stores the new properties before the instance is updated.
    record["Properties"] = new_props
    _cfn_nested_stack_deploy(physical_id, instance, stack_name, previous_physical_id=record["InstanceStack"],
                             template_body=new_props["TemplateBody"],
                             capabilities=new_props.get("Capabilities") or [])
    return physical_id, {"StackSetId": physical_id}


def _stack_set_delete(physical_id, props):
    from ministack.services.cloudformation import _stack_sets
    record = _stack_sets.get(physical_id)
    if record:
        _cfn_nested_stack_delete(record["InstanceStack"], props)
        record["Status"] = "DELETED"


# --- CloudFormation Custom Resource ---

def _nested_root_id(parent_stack_name: str) -> str:
    """The top-level stack's id: the parent's RootId when the parent is itself nested."""
    from ministack.services.cloudformation import _stacks
    return (_stacks.get(parent_stack_name) or {}).get("RootId") or _cr_stack_id(parent_stack_name)


def _cr_stack_id(stack_name: str) -> str:
    """Return the StackId for stack_name, falling back to a synthesised ARN."""
    from ministack.services.cloudformation import _stacks
    stack = _stacks.get(stack_name) or {}
    return stack.get(
        "StackId",
        f"arn:aws:cloudformation:{get_region()}:{get_account_id()}:stack/{stack_name}/unknown",
    )


def _custom_resource_create(logical_id, props, stack_name, resource_type="AWS::CloudFormation::CustomResource"):
    from ministack.services.cloudformation import custom_resource as _cr
    return _cr.invoke_custom_resource(
        "Create", logical_id, props, stack_name, _cr_stack_id(stack_name), resource_type,
    )


def _custom_resource_update(physical_id, old_props, new_props, stack_name,
                             logical_id=None, resource_type="AWS::CloudFormation::CustomResource"):
    from ministack.services.cloudformation import custom_resource as _cr
    return _cr.invoke_custom_resource(
        "Update", logical_id or physical_id, new_props, stack_name,
        _cr_stack_id(stack_name), resource_type,
        physical_id=physical_id, old_props=old_props,
    )


def _custom_resource_delete(physical_id, props, stack_name=None, logical_id=None,
                             resource_type="AWS::CloudFormation::CustomResource"):
    # CDK uses a marker physical ID when Create failed — treat as no-op
    if not physical_id or physical_id == "FAILED_CREATE_MARKER":
        return
    sname = stack_name or ""
    from ministack.services.cloudformation import custom_resource as _cr
    _cr.invoke_custom_resource(
        "Delete", logical_id or physical_id, props, sname,
        _cr_stack_id(sname), resource_type,
        physical_id=physical_id,
    )


# --- API Gateway REST API ---

def _apigw_rest_api_create(logical_id, props, stack_name):
    data = {
        "description": props.get("Description", ""),
        "endpointConfiguration": props.get("EndpointConfiguration", {"types": ["REGIONAL"]}),
        "binaryMediaTypes": props.get("BinaryMediaTypes", []),
        "minimumCompressionSize": props.get("MinimumCompressionSize"),
        "policy": props.get("Policy"),
        "tags": {t["Key"]: t["Value"] for t in props.get("Tags", [])},
    }
    if props.get("Name"):
        data["name"] = props["Name"]

    body_spec = props.get("Body")
    if isinstance(body_spec, dict):
        api_id = _apigw_v1._import_rest_api(body_spec, data)
    else:
        data.setdefault("name", _physical_name(stack_name, logical_id, max_len=64))
        status, headers, body = _apigw_v1._create_rest_api(data)
        api = json.loads(body) if isinstance(body, bytes) else json.loads(body)
        api_id = api.get("id", "")

    return api_id, _apigw_rest_api_attrs(api_id)


def _apigw_rest_api_attrs(api_id):
    root_id = next((rid for rid, res in _apigw_v1._resources.get(api_id, {}).items()
                    if res.get("path") == "/"), "")
    return {
        "RestApiId": api_id,
        "RootResourceId": root_id,
        "Arn": f"arn:aws:apigateway:{get_region()}::/restapis/{api_id}",
    }


def _apigw_rest_api_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a REST API in place. A changed OpenAPI Body re-imports the API
    (real CloudFormation applies it with PutRestApi mode=overwrite; the local
    import path only creates, so this is a replacement — the new id propagates
    to the dependent resources as the same update reprocesses them)."""
    if new_props.get("Body") != old_props.get("Body"):
        created = _apigw_rest_api_create(logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_apigw_rest_api_delete, physical_id, old_props)
        return created

    patch_ops = []
    # Name falls back to the deterministic physical name create used, so
    # removing Name from the template never patches the name to None.
    name_default = _physical_name(stack_name, logical_id or physical_id, max_len=64)
    if new_props.get("Name", name_default) != old_props.get("Name", name_default):
        patch_ops.append({
            "op": "replace", "path": "/name",
            "value": new_props.get("Name") or name_default,
        })
    for prop, path, default in (
        ("Description", "/description", ""),
        ("Policy", "/policy", None),
        ("MinimumCompressionSize", "/minimumCompressionSize", None),
        ("BinaryMediaTypes", "/binaryMediaTypes", []),
        ("ApiKeySourceType", "/apiKeySource", "HEADER"),
        ("DisableExecuteApiEndpoint", "/disableExecuteApiEndpoint", False),
        ("EndpointConfiguration", "/endpointConfiguration", {"types": ["REGIONAL"]}),
    ):
        if new_props.get(prop, default) != old_props.get(prop, default):
            patch_ops.append({
                "op": "replace", "path": path,
                "value": new_props.get(prop, default),
            })
    if patch_ops:
        resp = _apigw_v1._update_rest_api(physical_id, {"patchOperations": patch_ops})
        if resp[0] >= 400:
            raise ValueError(f"AWS::ApiGateway::RestApi update failed: {resp[2]!r}")
    if new_props.get("Tags") != old_props.get("Tags"):
        api = _apigw_v1._rest_apis.get(physical_id)
        if api is not None:
            api["tags"] = {t["Key"]: t["Value"] for t in new_props.get("Tags", [])}
    return physical_id, _apigw_rest_api_attrs(physical_id)


def _apigw_rest_api_import(identifier):
    return identifier["RestApiId"], _apigw_rest_api_attrs(identifier["RestApiId"])


def _apigw_rest_api_delete(physical_id, props):
    _apigw_v1._delete_rest_api(physical_id)


# --- API Gateway Resource ---

def _apigw_resource_create(logical_id, props, stack_name):
    api_id = props.get("RestApiId", "")
    parent_id = props.get("ParentId", "")
    path_part = props.get("PathPart", "")
    data = {"pathPart": path_part}
    status, headers, body = _apigw_v1._create_resource(api_id, parent_id, data)
    resource = json.loads(body) if isinstance(body, bytes) else json.loads(body)
    resource_id = resource.get("id", "")
    return resource_id, {"ResourceId": resource_id}


def _apigw_resource_update(physical_id, old_props, new_props, stack_name):
    # All three properties (RestApiId, ParentId, PathPart) are create-only on
    # AWS — any change is a replacement.
    created = _apigw_resource_create(physical_id, new_props, stack_name)
    _delete_predecessor(_apigw_resource_delete, physical_id, old_props)
    return created


def _apigw_resource_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    _apigw_v1._delete_resource(api_id, physical_id)


# --- API Gateway Method ---

def _apigw_method_create(logical_id, props, stack_name):
    api_id = props.get("RestApiId", "")
    resource_id = props.get("ResourceId", "")
    http_method = props.get("HttpMethod", "ANY")
    data = {
        "authorizationType": props.get("AuthorizationType", "NONE"),
        "authorizerId": props.get("AuthorizerId"),
        "authorizationScopes": props.get("AuthorizationScopes", []),
        "apiKeyRequired": props.get("ApiKeyRequired", False),
        "operationName": props.get("OperationName", ""),
        "requestParameters": props.get("RequestParameters", {}),
        "requestModels": props.get("RequestModels", {}),
    }
    _apigw_v1._put_method(api_id, resource_id, http_method, data)

    # apigateway_v1 stores these in dicts keyed by the status code as a string,
    # and a template may legitimately carry StatusCode as an integer.
    for method_response in props.get("MethodResponses", []) or []:
        _apigw_v1._put_method_response(
            api_id,
            resource_id,
            http_method,
            str(method_response.get("StatusCode", "200")),
            {
                "responseParameters": method_response.get("ResponseParameters", {}),
                "responseModels": method_response.get("ResponseModels", {}),
            },
        )

    # Also set Integration if provided
    integration = props.get("Integration")
    if integration:
        int_data = {
            "type": integration.get("Type", "AWS_PROXY"),
            "httpMethod": integration.get("IntegrationHttpMethod", "POST"),
            "uri": integration.get("Uri", ""),
            "connectionType": integration.get("ConnectionType", "INTERNET"),
            "credentials": integration.get("Credentials"),
            "requestParameters": integration.get("RequestParameters", {}),
            "requestTemplates": integration.get("RequestTemplates", {}),
            "passthroughBehavior": integration.get("PassthroughBehavior", "WHEN_NO_MATCH"),
            "timeoutInMillis": integration.get("TimeoutInMillis", 29000),
            "cacheKeyParameters": integration.get("CacheKeyParameters", []),
        }
        _apigw_v1._put_integration(api_id, resource_id, http_method, int_data)

        for integration_response in integration.get("IntegrationResponses", []) or []:
            _apigw_v1._put_integration_response(
                api_id,
                resource_id,
                http_method,
                str(integration_response.get("StatusCode", "200")),
                {
                    "selectionPattern": integration_response.get("SelectionPattern", ""),
                    "responseParameters": integration_response.get("ResponseParameters", {}),
                    "responseTemplates": integration_response.get("ResponseTemplates", {}),
                    "contentHandling": integration_response.get("ContentHandling"),
                },
            )

    pid = f"{api_id}-{resource_id}-{http_method}"
    return pid, {}


def _apigw_method_update(physical_id, old_props, new_props, stack_name):
    """Re-put the method under its identity, PutMethod/PutIntegration being
    overwrites. RestApiId, ResourceId and HttpMethod are create-only on AWS —
    a change replaces the method."""
    if any(
        new_props.get(key) != old_props.get(key)
        for key in ("RestApiId", "ResourceId", "HttpMethod")
    ):
        created = _apigw_method_create(physical_id, new_props, stack_name)
        _delete_predecessor(_apigw_method_delete, physical_id, old_props)
        return created
    if old_props.get("Integration") and not new_props.get("Integration"):
        _apigw_v1._delete_integration(
            new_props.get("RestApiId", ""),
            new_props.get("ResourceId", ""),
            new_props.get("HttpMethod", "ANY"),
        )
    return _apigw_method_create(physical_id, new_props, stack_name)


def _apigw_method_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    resource_id = props.get("ResourceId", "")
    http_method = props.get("HttpMethod", "ANY")
    _apigw_v1._delete_method(api_id, resource_id, http_method)


# --- API Gateway Model ---

def _apigw_model_schema(schema):
    """Convert CFN's Json-valued Schema to API Gateway's string shape."""
    if schema is None:
        return ""
    if isinstance(schema, str):
        return schema
    return json.dumps(schema, separators=(",", ":"), ensure_ascii=False)


def _apigw_model_create(logical_id, props, stack_name):
    api_id = props.get("RestApiId", "")
    model_name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=128)
    data = {
        "name": model_name,
        "description": props.get("Description", ""),
        "contentType": props.get("ContentType", "application/json"),
        "schema": _apigw_model_schema(props.get("Schema")),
    }
    status, headers, body = _apigw_v1._create_model(api_id, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::Model create failed: {body!r}")
    model = json.loads(body)
    # AWS CloudFormation Ref returns the model name, not the API-generated id.
    return model.get("name", model_name), {}


def _apigw_model_update(physical_id, old_props, new_props, stack_name):
    old_api_id = old_props.get("RestApiId", "")
    new_api_id = new_props.get("RestApiId", "")
    old_content_type = old_props.get("ContentType", "application/json")
    new_content_type = new_props.get("ContentType", "application/json")
    new_name = new_props.get("Name") or physical_id

    # CloudFormation replaces models when their API, name, or content type
    # changes. The stack engine delegates that replacement lifecycle here.
    if (old_api_id != new_api_id or physical_id != new_name
            or old_content_type != new_content_type):
        # The replacement is created first; the emulator's CreateModel path
        # overwrites a model of the same name on the same API, so the
        # predecessor is deleted only when its (api, name) key differs.
        created = _apigw_model_create(physical_id, new_props, stack_name)
        if (old_api_id, physical_id) != (new_api_id, created[0]):
            _delete_predecessor(_apigw_v1._delete_model, old_api_id, physical_id)
        return created

    patch_operations = []
    old_description = old_props.get("Description", "")
    new_description = new_props.get("Description", "")
    if old_description != new_description:
        patch_operations.append({"op": "replace", "path": "/description", "value": new_description})

    old_schema = _apigw_model_schema(old_props.get("Schema"))
    new_schema = _apigw_model_schema(new_props.get("Schema"))
    if old_schema != new_schema:
        patch_operations.append({"op": "replace", "path": "/schema", "value": new_schema})

    if patch_operations:
        status, headers, body = _apigw_v1._update_model(new_api_id, physical_id, {
            "patchOperations": patch_operations,
        })
        if status >= 400:
            raise ValueError(f"AWS::ApiGateway::Model update failed: {body!r}")
    return physical_id, {}


def _apigw_model_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    # Stack deletion is idempotent, including when its RestApi was already
    # removed or a replacement cleaned up the prior model.
    if physical_id in _apigw_v1._models.get(api_id, {}):
        _apigw_v1._delete_model(api_id, physical_id)


# --- API Gateway Authorizer ---

# (CFN property, authorizer field, value the create fills in when the template
# omits the property — the defaults of the resource reference: a 300 s result
# TTL and the Authorization header as identity source). Name is required on
# AWS and defaults to the logical id here; RestApiId is the one property that
# requires replacement.
_APIGW_AUTHORIZER_PROPERTIES = (
    ("Type", "type", "TOKEN"),
    ("AuthorizerUri", "authorizerUri", ""),
    ("AuthorizerCredentials", "authorizerCredentials", None),
    ("IdentitySource", "identitySource", "method.request.header.Authorization"),
    ("IdentityValidationExpression", "identityValidationExpression", ""),
    ("AuthorizerResultTtlInSeconds", "authorizerResultTtlInSeconds", 300),
    ("ProviderARNs", "providerARNs", []),
    ("AuthType", "authType", None),
)


def _apigw_authorizer_create(logical_id, props, stack_name):
    """Provision an AWS::ApiGateway::Authorizer through the apigateway_v1
    authorizer store: Name, Type (TOKEN / REQUEST / COGNITO_USER_POOLS),
    AuthorizerUri, AuthorizerCredentials, IdentitySource,
    IdentityValidationExpression, AuthorizerResultTtlInSeconds, ProviderARNs,
    AuthType (informational, kept as GetAuthorizer reports it), RestApiId."""
    api_id = props.get("RestApiId", "")
    data = {"name": props.get("Name", logical_id)}
    for prop, field, default in _APIGW_AUTHORIZER_PROPERTIES:
        value = props.get(prop, default)
        if prop == "AuthType" and value is None:
            continue
        data[field] = value
    status, _headers, body = _apigw_v1._create_authorizer(api_id, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::Authorizer create failed: {body!r}")
    authorizer_id = json.loads(body).get("id", "")
    return authorizer_id, {"AuthorizerId": authorizer_id}


def _apigw_authorizer_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an authorizer in place through UpdateAuthorizer, keeping its id
    (what Ref and AuthorizerId return): every property but RestApiId is No
    interruption on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigateway-authorizer.html).
    A property the new template drops reverts to the value the create fills
    in. A changed RestApiId, or an authorizer deleted behind the stack's back,
    is a replacement: the new authorizer is created and the engine removes
    the old one."""
    api_id = new_props.get("RestApiId", "")
    record = _apigw_v1._authorizers_v1.get(api_id, {}).get(physical_id)
    if record is None or new_props.get("RestApiId") != old_props.get("RestApiId"):
        return _apigw_authorizer_create(logical_id or physical_id, new_props, stack_name)
    default_name = logical_id or physical_id
    patch_ops = []
    if new_props.get("Name", default_name) != old_props.get("Name", default_name):
        patch_ops.append({"op": "replace", "path": "/name",
                          "value": new_props.get("Name", default_name)})
    for prop, field, default in _APIGW_AUTHORIZER_PROPERTIES:
        value = new_props.get(prop, default)
        if value == old_props.get(prop, default):
            continue
        if prop == "AuthType" and value is None:
            patch_ops.append({"op": "remove", "path": f"/{field}"})
        else:
            patch_ops.append({"op": "replace", "path": f"/{field}", "value": value})
    if patch_ops:
        status, _headers, body = _apigw_v1._update_authorizer(
            api_id, physical_id, {"patchOperations": patch_ops})
        if status >= 400:
            raise ValueError(f"AWS::ApiGateway::Authorizer update failed: {body!r}")
    return physical_id, {"AuthorizerId": physical_id}


def _apigw_authorizer_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    authorizers = _apigw_v1._authorizers_v1.get(api_id, {})
    authorizers.pop(physical_id, None)


# --- API Gateway Deployment ---

def _apigw_deployment_stage(props):
    """The stage a deployment declares: StageName plus the StageDescription
    object's Description and Variables (a plain string is taken as the
    description, for templates written against earlier releases)."""
    stage_description = props.get("StageDescription") or {}
    if isinstance(stage_description, dict):
        description = stage_description.get("Description", "")
        variables = stage_description.get("Variables") or {}
    else:
        description, variables = str(stage_description), {}
    return props.get("StageName"), description, variables


def _apigw_deployment_create(logical_id, props, stack_name):
    api_id = props.get("RestApiId", "")
    stage_name, stage_description, variables = _apigw_deployment_stage(props)
    data = {
        "description": props.get("Description", ""),
        "stageName": stage_name,
        "stageDescription": stage_description,
        "variables": variables,
    }
    status, _headers, body = _apigw_v1._create_deployment(api_id, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::Deployment create failed: {body!r}")
    deployment_id = json.loads(body).get("id", "")
    return deployment_id, {"DeploymentId": deployment_id}


def _apigw_deployment_update(physical_id, old_props, new_props, stack_name):
    """Update a deployment in place, keeping its id (what Ref and DeploymentId
    return): Description, StageName and StageDescription are No interruption
    on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigateway-deployment.html),
    so a changed description patches the deployment and a changed stage name
    or stage description deploys the same deployment to that stage, as the
    create does. RestApiId and DeploymentCanarySettings require replacement:
    a new deployment is created and the engine removes the old one. A stage
    the template stops naming is left standing, as on AWS.

    Not modelled: DeploymentCanarySettings is accepted without effect (the
    create does not store it; a change still replaces), and of the
    StageDescription object only Description and Variables reach the stage."""
    api_id = new_props.get("RestApiId", "")
    record = _apigw_v1._deployments_v1.get(api_id, {}).get(physical_id)
    if record is None or any(
        new_props.get(key) != old_props.get(key)
        for key in ("RestApiId", "DeploymentCanarySettings")
    ):
        return _apigw_deployment_create(physical_id, new_props, stack_name)
    if new_props.get("Description", "") != old_props.get("Description", ""):
        status, _headers, body = _apigw_v1._update_deployment(api_id, physical_id, {
            "patchOperations": [{"op": "replace", "path": "/description",
                                 "value": new_props.get("Description", "")}]})
        if status >= 400:
            raise ValueError(f"AWS::ApiGateway::Deployment update failed: {body!r}")
    stage = _apigw_deployment_stage(new_props)
    if stage[0] and stage != _apigw_deployment_stage(old_props):
        _apigw_v1._deploy_to_stage(api_id, physical_id, *stage)
    return physical_id, {"DeploymentId": physical_id}


def _apigw_deployment_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    _apigw_v1._delete_deployment(api_id, physical_id)


# --- API Gateway Stage ---

_APIGW_METHOD_SETTING_FIELDS = (
    ("CacheDataEncrypted", "cacheDataEncrypted"),
    ("CacheTtlInSeconds", "cacheTtlInSeconds"),
    ("CachingEnabled", "cachingEnabled"),
    ("DataTraceEnabled", "dataTraceEnabled"),
    ("LoggingLevel", "loggingLevel"),
    ("MetricsEnabled", "metricsEnabled"),
    ("ThrottlingBurstLimit", "throttlingBurstLimit"),
    ("ThrottlingRateLimit", "throttlingRateLimit"),
)


def _apigw_method_settings(raw):
    """Map a CFN MethodSettings list to the map GetStage returns.

    CloudFormation takes a list of method-setting objects; the service keys
    them ``"<resourcePath>/<httpMethod>"``, with ``"*/*"`` for the stage-wide
    entry, over the account-level defaults."""
    if isinstance(raw, dict):
        return raw
    settings = {}
    for item in raw or []:
        if not isinstance(item, dict):
            continue
        resource_path = item.get("ResourcePath", "/*")
        http_method = item.get("HttpMethod", "*")
        if resource_path == "/*" and http_method == "*":
            key = "*/*"
        else:
            key = f"{resource_path}/{http_method}"
        entry = _apigw_v1._default_method_setting_entry()
        for prop, field in _APIGW_METHOD_SETTING_FIELDS:
            if item.get(prop) is not None:
                entry[field] = _apigw_v1._parse_stage_method_setting_value(
                    field, item[prop]
                )
        settings[key] = entry
    return settings


def _apigw_stage_create(logical_id, props, stack_name):
    api_id = props.get("RestApiId", "")
    stage_name = props.get("StageName", "")
    data = {
        "stageName": stage_name,
        "deploymentId": props.get("DeploymentId", ""),
        "description": props.get("Description", ""),
        "variables": props.get("Variables", {}),
        "methodSettings": _apigw_method_settings(props.get("MethodSettings")),
        "tracingEnabled": props.get("TracingEnabled", False),
        "tags": {t["Key"]: t["Value"] for t in props.get("Tags", [])},
    }
    _apigw_v1._create_stage(api_id, data)
    # AWS::ApiGateway::Stage Ref returns the stage name. The physical ID feeds
    # MiniStack's generic Ref resolver, so it must not include the REST API ID.
    return stage_name, {"StageName": stage_name}


def _apigw_stage_update(physical_id, old_props, new_props, stack_name):
    """Update a stage in place through UpdateStage. RestApiId and StageName
    are create-only on AWS — a change replaces the stage."""
    if any(
        new_props.get(key) != old_props.get(key)
        for key in ("RestApiId", "StageName")
    ):
        created = _apigw_stage_create(physical_id, new_props, stack_name)
        _delete_predecessor(_apigw_stage_delete, physical_id, old_props)
        return created
    api_id = new_props.get("RestApiId", "")
    stage_name = new_props.get("StageName", "")
    patch_ops = []
    for prop, path, default in (
        ("DeploymentId", "/deploymentId", ""),
        ("Description", "/description", ""),
        ("Variables", "/variables", {}),
        ("MethodSettings", "/methodSettings", []),
        ("TracingEnabled", "/tracingEnabled", False),
    ):
        if new_props.get(prop, default) != old_props.get(prop, default):
            value = new_props.get(prop, default)
            if prop == "MethodSettings":
                value = _apigw_method_settings(value)
            patch_ops.append({"op": "replace", "path": path, "value": value})
    if patch_ops:
        resp = _apigw_v1._update_stage(api_id, stage_name, {"patchOperations": patch_ops})
        if resp[0] >= 400:
            raise ValueError(f"AWS::ApiGateway::Stage update failed: {resp[2]!r}")
    if new_props.get("Tags") != old_props.get("Tags"):
        stage = _apigw_v1._stages_v1.get(api_id, {}).get(stage_name)
        if stage is not None:
            stage["tags"] = {t["Key"]: t["Value"] for t in new_props.get("Tags", [])}
    return stage_name, {"StageName": stage_name}


def _apigw_stage_import(identifier):
    return identifier["StageName"], {"StageName": identifier["StageName"]}


def _apigw_stage_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    stage_name = props.get("StageName", "")
    _apigw_v1._delete_stage(api_id, stage_name)


# --- API Gateway ApiKey / UsagePlan (v1) ---

def _apigw_throttle(raw):
    """Map a CFN ThrottleSettings block to the API Gateway wire shape."""
    if not raw:
        return {}
    out = {}
    if "BurstLimit" in raw:
        out["burstLimit"] = raw["BurstLimit"]
    if "RateLimit" in raw:
        out["rateLimit"] = raw["RateLimit"]
    return out


def _apigw_quota(raw):
    """Map a CFN QuotaSettings block to the API Gateway wire shape."""
    if not raw:
        return {}
    out = {}
    for cfn_key, api_key in (("Limit", "limit"), ("Offset", "offset"), ("Period", "period")):
        if cfn_key in raw:
            out[api_key] = raw[cfn_key]
    return out


def _apigw_api_key_create(logical_id, props, stack_name):
    """Provision an ``AWS::ApiGateway::ApiKey``.

    Ref returns the generated key id; ``Fn::GetAtt APIKeyId`` returns the same
    id, matching the AWS CloudFormation resource contract.
    """
    data = {
        "name": props.get("Name") or _physical_name(stack_name, logical_id),
        "description": props.get("Description", ""),
        "enabled": props.get("Enabled", True),
        "stageKeys": [
            {"restApiId": sk.get("RestApiId", ""), "stageName": sk.get("StageName", "")}
            for sk in props.get("StageKeys", [])
        ],
        "tags": _tag_map(props.get("Tags")),
        "value": props.get("Value"),
        "customerId": props.get("CustomerId"),
    }
    status, _headers, body = _apigw_v1._create_api_key(data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::ApiKey create failed: {body!r}")
    key_id = json.loads(body).get("id", "")
    return key_id, {"APIKeyId": key_id}


def _apigw_api_key_update(physical_id, old_props, new_props, stack_name):
    # Value and Name are both Replacement in CloudFormation; changing either
    # replaces the key. Everything else updates the existing record in place.
    if (old_props.get("Value") != new_props.get("Value")
            or old_props.get("Name") != new_props.get("Name")):
        created = _apigw_api_key_create(physical_id, new_props, stack_name)
        _delete_predecessor(_apigw_v1._delete_api_key, physical_id)
        return created
    key = _apigw_v1._api_keys.get(physical_id)
    if key is None:
        return _apigw_api_key_create(physical_id, new_props, stack_name)
    key["description"] = new_props.get("Description", "")
    key["enabled"] = new_props.get("Enabled", True)
    key["customerId"] = new_props.get("CustomerId", key.get("customerId", ""))
    key["lastUpdatedDate"] = _apigw_v1._now_unix()
    _reconcile_tag_map(key.setdefault("tags", {}), old_props, new_props)
    return physical_id, {"APIKeyId": physical_id}


def _apigw_api_key_delete(physical_id, props):
    # _delete_api_key is idempotent — a missing key returns a 404 tuple that we
    # ignore, so repeated or post-reset deletes converge cleanly.
    _apigw_v1._delete_api_key(physical_id)


def _apigw_usage_plan_body(props):
    return {
        "description": props.get("Description", ""),
        "apiStages": [
            {
                "apiId": stage.get("ApiId", ""),
                "stage": stage.get("Stage", ""),
                "throttle": stage.get("Throttle", {}),
            }
            for stage in props.get("ApiStages", [])
        ],
        "throttle": _apigw_throttle(props.get("Throttle")),
        "quota": _apigw_quota(props.get("Quota")),
        "tags": _tag_map(props.get("Tags")),
    }


def _apigw_usage_plan_create(logical_id, props, stack_name):
    """Provision an ``AWS::ApiGateway::UsagePlan``.

    Ref and ``Fn::GetAtt Id`` both return the generated usage plan id.
    """
    data = {"name": props.get("UsagePlanName") or _physical_name(stack_name, logical_id)}
    data.update(_apigw_usage_plan_body(props))
    status, _headers, body = _apigw_v1._create_usage_plan(data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::UsagePlan create failed: {body!r}")
    plan = json.loads(body)
    plan_id = plan.get("id", "")
    return plan_id, {"Id": plan_id}


def _apigw_usage_plan_update(physical_id, old_props, new_props, stack_name):
    plan = _apigw_v1._usage_plans.get(physical_id)
    if plan is None:
        return _apigw_usage_plan_create(physical_id, new_props, stack_name)
    if new_props.get("UsagePlanName"):
        plan["name"] = new_props["UsagePlanName"]
    body = _apigw_usage_plan_body(new_props)
    body["tags"] = dict(plan.get("tags") or {})
    _reconcile_tag_map(body["tags"], old_props, new_props)
    plan.update(body)
    return physical_id, {"Id": physical_id}


def _apigw_usage_plan_delete(physical_id, props):
    _apigw_v1._delete_usage_plan(physical_id)


def _apigw_usage_plan_key_create(logical_id, props, stack_name):
    """Provision an ``AWS::ApiGateway::UsagePlanKey`` (associate a key with a plan).

    Ref returns ``{keyId}:{usagePlanId}`` — the physical id AWS assigns this
    resource — and the delete handler reads both ids back from the resource's
    own properties.
    """
    plan_id = props.get("UsagePlanId", "")
    key_id = props.get("KeyId", "")
    data = {"keyId": key_id, "keyType": props.get("KeyType", "API_KEY")}
    status, _headers, body = _apigw_v1._create_usage_plan_key(plan_id, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::UsagePlanKey create failed: {body!r}")
    return f"{key_id}:{plan_id}", {}


def _apigw_usage_plan_key_delete(physical_id, props):
    _apigw_v1._delete_usage_plan_key(props.get("UsagePlanId", ""), props.get("KeyId", ""))


# --- API Gateway BasePathMapping ---

def _apigw_base_path_mapping_identity(props):
    domain_name = props.get("DomainName", "")
    base_path = props.get("BasePath") or "(none)"
    return domain_name, base_path, f"{domain_name}/{base_path}"


def _apigw_base_path_mapping_create(logical_id, props, stack_name):
    domain_name, base_path, physical_id = _apigw_base_path_mapping_identity(props)
    data = {
        "basePath": base_path,
        "restApiId": props.get("RestApiId", ""),
        "stage": props.get("Stage", ""),
    }
    status, _headers, body = _apigw_v1._create_base_path_mapping(domain_name, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::BasePathMapping create failed: {body!r}")
    return physical_id, {}


def _apigw_base_path_mapping_update(physical_id, old_props, new_props, stack_name):
    old_domain, old_base_path, _old_id = _apigw_base_path_mapping_identity(old_props)
    new_domain, new_base_path, _new_id = _apigw_base_path_mapping_identity(new_props)

    # BasePath and DomainName require replacement; RestApiId and Stage update
    # without interruption. The in-memory API Gateway implementation treats a
    # create against an existing key as an upsert, which gives both paths the
    # same atomic create-before-delete behavior here.
    new_id, attrs = _apigw_base_path_mapping_create(physical_id, new_props, stack_name)
    if (new_domain, new_base_path) != (old_domain, old_base_path):
        _delete_predecessor(_apigw_v1._delete_base_path_mapping, old_domain, old_base_path)
    return new_id, attrs


def _apigw_base_path_mapping_delete(physical_id, props):
    domain_name, base_path, _mapping_id = _apigw_base_path_mapping_identity(props)
    _apigw_v1._delete_base_path_mapping(domain_name, base_path)


def _apigw_account_create(logical_id, props, stack_name):
    """``AWS::ApiGateway::Account`` is a singleton per AWS account storing the
    IAM role API Gateway uses to push logs to CloudWatch. CDK's
    ``RestApi({ cloudWatchRole: true })`` generates this automatically.

    We persist ``CloudWatchRoleArn`` into the same store the runtime
    ``UpdateAccount`` API writes to, so a subsequent ``GetAccount`` call
    round-trips the value. No real side effect — the role isn't used.
    """
    role_arn = props.get("CloudWatchRoleArn")
    settings = dict(_apigw_v1._account_settings.get("settings") or {})
    if role_arn is not None:
        settings["cloudwatchRoleArn"] = role_arn
    _apigw_v1._account_settings["settings"] = settings
    return logical_id, {}


def _apigw_account_delete(physical_id, props):
    settings = dict(_apigw_v1._account_settings.get("settings") or {})
    settings.pop("cloudwatchRoleArn", None)
    _apigw_v1._account_settings["settings"] = settings


def _apigw_account_update(physical_id, old_props, new_props, stack_name,
                          logical_id=None):
    """Update the account settings in place. ``CloudWatchRoleArn`` is the
    type's only property and is "Update requires: No interruption"
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigateway-account.html).
    The create handler only ever wrote a declared role, so a template that
    dropped the property left the old role in the settings the ``GetAccount``
    call answers; here it is removed, as ``UpdateAccount`` with a null value
    does."""
    settings = dict(_apigw_v1._account_settings.get("settings") or {})
    role_arn = new_props.get("CloudWatchRoleArn")
    if role_arn is None:
        settings.pop("cloudwatchRoleArn", None)
    else:
        settings["cloudwatchRoleArn"] = role_arn
    _apigw_v1._account_settings["settings"] = settings
    return physical_id, {}


# --- API Gateway DomainName ---

def _apigw_domain_name_create(logical_id, props, stack_name):
    """Provision an ``AWS::ApiGateway::DomainName`` through API Gateway v1."""
    endpoint = props.get("EndpointConfiguration") or {}
    endpoint_configuration = {
        "types": endpoint.get("Types", ["REGIONAL"]),
    }
    if "IpAddressType" in endpoint:
        endpoint_configuration["ipAddressType"] = endpoint["IpAddressType"]
    if "VpcEndpointIds" in endpoint:
        endpoint_configuration["vpcEndpointIds"] = endpoint["VpcEndpointIds"]

    mutual_tls = props.get("MutualTlsAuthentication") or {}
    mutual_tls_configuration = {}
    if "TruststoreUri" in mutual_tls:
        mutual_tls_configuration["truststoreUri"] = mutual_tls["TruststoreUri"]
    if "TruststoreVersion" in mutual_tls:
        mutual_tls_configuration["truststoreVersion"] = mutual_tls["TruststoreVersion"]

    data = {
        "domainName": props.get("DomainName", ""),
        "endpointConfiguration": endpoint_configuration,
        "tags": {tag["Key"]: tag["Value"] for tag in props.get("Tags", [])},
    }
    property_map = {
        "CertificateArn": "certificateArn",
        "EndpointAccessMode": "endpointAccessMode",
        "OwnershipVerificationCertificateArn": "ownershipVerificationCertificateArn",
        "RegionalCertificateArn": "regionalCertificateArn",
        "RoutingMode": "routingMode",
        "SecurityPolicy": "securityPolicy",
    }
    for cfn_name, api_name in property_map.items():
        if cfn_name in props:
            data[api_name] = props[cfn_name]
    if mutual_tls_configuration:
        data["mutualTlsAuthentication"] = mutual_tls_configuration

    status, _headers, body = _apigw_v1._create_domain_name(data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::DomainName create failed: {body!r}")
    domain = json.loads(body)
    domain_name = domain["domainName"]
    record = _apigw_v1._domain_names[domain_name]
    attrs = {
        "DistributionDomainName": record["distributionDomainName"],
        "DistributionHostedZoneId": record["distributionHostedZoneId"],
        "DomainNameArn": domain["domainNameArn"],
        "RegionalDomainName": record["regionalDomainName"],
        "RegionalHostedZoneId": record["regionalHostedZoneId"],
    }
    return domain_name, attrs


def _apigw_domain_name_update(physical_id, old_props, new_props, stack_name):
    existing_mappings = _apigw_v1._base_path_mappings.get(physical_id)
    new_domain_name = new_props.get("DomainName", "")
    new_id, attrs = _apigw_domain_name_create(physical_id, new_props, stack_name)
    if new_domain_name != physical_id:
        _delete_predecessor(_apigw_domain_name_delete, physical_id, old_props)
    elif existing_mappings is not None:
        # The native create helper initializes this collection. Preserve
        # dependent mappings while mutable domain properties update in place.
        _apigw_v1._base_path_mappings[physical_id] = existing_mappings
    return new_id, attrs


def _apigw_domain_name_delete(physical_id, props):
    # Rollback and repeated stack deletion should remain harmless when the
    # underlying custom domain has already been removed.
    if physical_id in _apigw_v1._domain_names:
        _apigw_v1._delete_domain_name(physical_id)


# --- API Gateway GatewayResponse ---

def _apigw_gateway_response_create(logical_id, props, stack_name):
    """Provision an ``AWS::ApiGateway::GatewayResponse`` customization."""
    api_id = props.get("RestApiId", "")
    response_type = props.get("ResponseType", "")
    data = {
        "responseParameters": props.get("ResponseParameters", {}),
        "responseTemplates": props.get("ResponseTemplates", {}),
    }
    if "StatusCode" in props:
        data["statusCode"] = props["StatusCode"]

    status, _headers, body = _apigw_v1._put_gateway_response(api_id, response_type, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::GatewayResponse create failed: {body!r}")

    physical_id = f"{api_id}/{response_type}"
    return physical_id, {"Id": physical_id}


def _apigw_gateway_response_update(physical_id, old_props, new_props, stack_name):
    # RestApiId and ResponseType require replacement in the AWS CFN resource
    # specification. Create the replacement first, then reset the old
    # customization so a failed create cannot destroy the working resource.
    if any(new_props.get(key) != old_props.get(key) for key in ("RestApiId", "ResponseType")):
        new_id, attrs = _apigw_gateway_response_create(physical_id, new_props, stack_name)
        _delete_predecessor(_apigw_gateway_response_delete, physical_id, old_props)
        return new_id, attrs

    _new_id, attrs = _apigw_gateway_response_create(physical_id, new_props, stack_name)
    return physical_id, attrs


def _apigw_gateway_response_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    response_type = props.get("ResponseType", "")
    # Deletion resets the customization to API Gateway's generated default.
    # Keep CloudFormation cleanup idempotent when the parent REST API has
    # already gone away during rollback.
    if api_id in _apigw_v1._rest_apis:
        _apigw_v1._delete_gateway_response(api_id, response_type)


# --- API Gateway DocumentationPart ---

def _apigw_documentation_part_create(logical_id, props, stack_name):
    """Provision an ``AWS::ApiGateway::DocumentationPart``."""
    api_id = props.get("RestApiId", "")
    cfn_location = props.get("Location", {})
    location_keys = {
        "Type": "type",
        "Path": "path",
        "Method": "method",
        "StatusCode": "statusCode",
        "Name": "name",
    }
    data = {
        "location": {
            api_key: cfn_location[cfn_key]
            for cfn_key, api_key in location_keys.items()
            if cfn_key in cfn_location
        },
        "properties": props.get("Properties"),
    }
    status, _headers, body = _apigw_v1._create_documentation_part(api_id, data)
    if status >= 400:
        raise ValueError(f"AWS::ApiGateway::DocumentationPart create failed: {body!r}")

    part = json.loads(body) if isinstance(body, (bytes, bytearray)) else json.loads(body)
    part_id = part.get("id", "")
    # AWS exposes only DocumentationPartId via Fn::GetAtt for this resource.
    return part_id, {"DocumentationPartId": part_id}


def _apigw_documentation_part_update(physical_id, old_props, new_props, stack_name):
    # RestApiId and Location require replacement in the AWS CFN resource
    # specification; Properties is mutable in place.
    if any(new_props.get(key) != old_props.get(key) for key in ("RestApiId", "Location")):
        new_id, attrs = _apigw_documentation_part_create(physical_id, new_props, stack_name)
        _delete_predecessor(_apigw_documentation_part_delete, physical_id, old_props)
        return new_id, attrs

    if new_props.get("Properties") != old_props.get("Properties"):
        api_id = new_props.get("RestApiId", "")
        data = {
            "patchOperations": [
                {
                    "op": "replace",
                    "path": "/properties",
                    "value": new_props.get("Properties", ""),
                },
            ],
        }
        status, _headers, body = _apigw_v1._update_documentation_part(
            api_id, physical_id, data,
        )
        if status >= 400:
            raise ValueError(f"AWS::ApiGateway::DocumentationPart update failed: {body!r}")
    return physical_id, {"DocumentationPartId": physical_id}


def _apigw_documentation_part_delete(physical_id, props):
    api_id = props.get("RestApiId", "")
    parts = _apigw_v1._documentation_parts.get(api_id, {})
    # Keep rollback and parent-first cleanup idempotent.
    if physical_id in parts:
        _apigw_v1._delete_documentation_part(api_id, physical_id)


# --- API Gateway RequestValidator ---

def _apigw_request_validator_create(logical_id, props, stack_name):
    validator_id = new_uuid().replace("-", "")[:8]
    return validator_id, {"RequestValidatorId": validator_id}


def _apigw_request_validator_update(physical_id, old_props, new_props, stack_name):
    # RestApiId and Name require replacement. Validation flags update in place;
    # request handling remains deliberately permissive in the local data plane.
    if any(new_props.get(key) != old_props.get(key) for key in ("RestApiId", "Name")):
        return _apigw_request_validator_create(physical_id, new_props, stack_name)
    return physical_id, {"RequestValidatorId": physical_id}


def _apigw_request_validator_delete(physical_id, props):
    pass


# --- API Gateway DocumentationVersion ---

def _apigw_documentation_version_identity(props):
    return f"{props.get('RestApiId', '')}/{props.get('DocumentationVersion', '')}"


def _apigw_documentation_version_create(logical_id, props, stack_name):
    # Documentation snapshots do not affect MiniStack's permissive local API
    # request handling. A native CFN identity is sufficient for templates and
    # dependent resources to complete their lifecycle.
    return _apigw_documentation_version_identity(props), {}


def _apigw_documentation_version_update(physical_id, old_props, new_props, stack_name):
    return _apigw_documentation_version_identity(new_props), {}


def _apigw_documentation_version_delete(physical_id, props):
    pass


# --- Lambda EventSourceMapping ---

def _lambda_esm_attrs(esm_id: str) -> dict:
    """``Id`` and ``EventSourceMappingArn`` are the type's documented attributes;
    ``UUID`` is kept for templates written against earlier releases. The ARN
    shape is botocore's ``EventSourceMappingArn`` pattern."""
    return {
        "Id": esm_id,
        "EventSourceMappingArn": (
            f"arn:aws:lambda:{get_region()}:{get_account_id()}:"
            f"event-source-mapping:{esm_id}"
        ),
        "UUID": esm_id,
    }


def _lambda_esm_create(logical_id, props, stack_name):
    func, func_name, resource_arn, qualifier = _lambda_function_for_cfn_ref(props.get("FunctionName", ""))
    esm_id = new_uuid()
    func_arn = resource_arn if func else f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{func_name}"

    source_arn = props.get("EventSourceArn", "")
    is_sqs = source_arn.startswith("arn:") and source_arn.split(":")[2:3] == ["sqs"]
    enabled = _cfn_bool(props.get("Enabled", True))
    esm = {
        "UUID": esm_id,
        "EventSourceArn": source_arn,
        # resource_arn from _lambda_function_for_cfn_ref already carries the
        # qualifier — do not re-append it (that double-suffixed ":live:live").
        "FunctionArn": func_arn,
        "FunctionName": func_name,
        "Qualifier": qualifier,
        "State": "Enabled" if enabled else "Disabled",
        **_lambda_svc.esm_source_defaults(is_sqs),
        "MaximumBatchingWindowInSeconds": int(props.get("MaximumBatchingWindowInSeconds", 0)),
        "LastModified": time.time(),
        "Enabled": enabled,
        "FunctionResponseTypes": props.get("FunctionResponseTypes", []),
    }
    if props.get("BatchSize") is not None:
        esm["BatchSize"] = int(props["BatchSize"])
    if not is_sqs:
        esm["StartingPosition"] = props.get("StartingPosition", "LATEST")
    # Preserve every optional ESM property the API create/update path round-trips,
    # so a CloudFormation-created mapping reads back without drift. Previously only
    # FilterCriteria was kept; DestinationConfig, ParallelizationFactor, the retry/age
    # knobs, and ScalingConfig were silently dropped -> perpetual Terraform/CDK diffs.
    # `is not None` (not truthiness) so explicit falsy values round-trip: 0 retries,
    # BisectBatchOnFunctionError=false; absent props stay absent (no spurious attrs).
    for _opt in (
        "FilterCriteria",
        "DestinationConfig",
        "ParallelizationFactor",
        "MaximumRetryAttempts",
        "MaximumRecordAgeInSeconds",
        "BisectBatchOnFunctionError",
        "ScalingConfig",
        "TumblingWindowInSeconds",
    ):
        if props.get(_opt) is not None:
            esm[_opt] = props[_opt]
    _lambda_svc._esms[esm_id] = esm
    # Anchor a DynamoDB-stream ESM's LATEST position at create time, matching the
    # API CreateEventSourceMapping path; no-op for SQS/Kinesis sources (#936).
    if not is_sqs:
        _lambda_svc._init_stream_position(esm_id, esm["EventSourceArn"], esm["StartingPosition"])
    _lambda_svc._ensure_poller()
    return esm_id, _lambda_esm_attrs(esm_id)


def _lambda_esm_delete(physical_id, props):
    _lambda_svc._esms.pop(physical_id, None)
    _lambda_svc._release_esm_poll_state(physical_id)


def _lambda_esm_update(physical_id, old_props, new_props, stack_name):
    # Mutate the existing mapping in place, same as the API UpdateEventSourceMapping
    # path (_update_esm): keep the same UUID and copy the changed mutable props.
    # An immutable prop (EventSourceArn / StartingPosition[Timestamp]) forces a
    # CloudFormation replacement: create the new mapping, delete the old one.
    esm = _lambda_svc._esms.get(physical_id)
    if esm is None:
        return _lambda_esm_create(physical_id, new_props, stack_name)
    for immutable in ("EventSourceArn", "StartingPosition", "StartingPositionTimestamp"):
        if new_props.get(immutable) != old_props.get(immutable):
            new_id, attrs = _lambda_esm_create(physical_id, new_props, stack_name)
            _delete_predecessor(_lambda_esm_delete, physical_id, old_props)
            return new_id, attrs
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
    ):
        if key in new_props:
            esm[key] = new_props[key]
    if "Enabled" in new_props:
        esm["Enabled"] = _cfn_bool(new_props["Enabled"])
        esm["State"] = "Enabled" if esm["Enabled"] else "Disabled"
    if "FunctionName" in new_props:
        func_name, qualifier = _lambda_svc._resolve_name_and_qualifier(new_props["FunctionName"])
        func = _lambda_svc._functions.get(func_name)
        func_arn = func["config"]["FunctionArn"] if func else f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{func_name}"
        esm["FunctionName"] = func_name
        esm["FunctionArn"] = func_arn + (f":{qualifier}" if qualifier else "")
    esm["LastModified"] = time.time()
    return physical_id, _lambda_esm_attrs(physical_id)


# --- Lambda EventInvokeConfig ---

def _lambda_event_invoke_config_create(logical_id, props, stack_name):
    func, func_name, _resource_arn, _embedded_qualifier = _lambda_function_for_cfn_ref(
        props.get("FunctionName", "")
    )
    qualifier = props.get("Qualifier", "")
    if func is None:
        raise ValueError(f"Lambda function not found: {props.get('FunctionName', '')}")
    if not qualifier or not _lambda_svc._function_qualifier_exists(func, qualifier):
        raise ValueError(f"Lambda function qualifier not found: {func_name}:{qualifier}")

    data = {
        key: props[key]
        for key in (
            "DestinationConfig",
            "MaximumEventAgeInSeconds",
            "MaximumRetryAttempts",
        )
        if key in props
    }
    status, _headers, body = _lambda_svc._put_event_invoke_config(
        func_name, qualifier, data
    )
    if status >= 400:
        raise ValueError(
            f"AWS::Lambda::EventInvokeConfig create failed: {body.decode('utf-8')}"
        )
    return f"{func_name}:{qualifier}", {}


def _lambda_event_invoke_config_update(physical_id, old_props, new_props, stack_name):
    replacement = any(
        old_props.get(key) != new_props.get(key)
        for key in ("FunctionName", "Qualifier")
    )
    new_id, attrs = _lambda_event_invoke_config_create(
        physical_id, new_props, stack_name
    )
    if replacement:
        # FunctionName written in another form (name vs ARN) resolves to the
        # same config; deleting the predecessor would delete the new one.
        if new_id != physical_id:
            _delete_predecessor(_lambda_event_invoke_config_delete, physical_id, old_props)
        return new_id, attrs
    return physical_id, attrs


def _lambda_event_invoke_config_delete(physical_id, props):
    func, func_name, _resource_arn, _embedded_qualifier = _lambda_function_for_cfn_ref(
        props.get("FunctionName", "")
    )
    if func is None:
        return
    qualifier = props.get("Qualifier", "") or None
    status, _headers, _body = _lambda_svc._delete_event_invoke_config(
        func_name, qualifier
    )
    # Stack rollback/delete is idempotent when the config has already gone.
    if status not in (204, 404):
        raise ValueError(
            f"AWS::Lambda::EventInvokeConfig delete failed with status {status}"
        )


# --- EventBridge Pipes ---

_PIPES_OPTIONAL_PROPERTIES = (
    "SourceParameters", "TargetParameters", "Enrichment", "EnrichmentParameters",
    "LogConfiguration", "KmsKeyIdentifier",
)


def _pipes_pipe_fields(props):
    """The UpdatePipe body for the template's in-place properties."""
    fields = {
        "Description": props.get("Description", ""),
        "RoleArn": props.get("RoleArn", ""),
        "Target": props.get("Target", ""),
        "DesiredState": props.get("DesiredState", "RUNNING"),
    }
    fields.update((key, copy.deepcopy(props[key])) for key in _PIPES_OPTIONAL_PROPERTIES if props.get(key))
    return fields


def _pipes_handler_error(status, body):
    """The resource status reason AWS's AWS::Pipes::Pipe handler reports for a refused request (measured)."""
    message = json.loads(body).get("message", "")
    return ValueError(f'Resource handler returned message: "{_sdk_error(message, "Pipes", status)}" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: InvalidRequest)")


def _pipes_pipe_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    body = {**_pipes_pipe_fields(props), "Source": props.get("Source", ""), "Tags": _tag_map(props.get("Tags"))}
    status, _headers, response = _pipes._create_pipe(name, body)
    if status >= 400:
        raise _pipes_handler_error(status, response)
    pipe = _pipes._pipes[name]
    return name, {"Arn": pipe["Arn"], "Name": name}


def _pipes_pipe_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Name and the source replace; the rest is in place and keeps the stream position."""
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=64)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if physical_id in _pipes._pipes else None,
        _pipes_pipe_create, _pipes_pipe_delete,
    )
    if replaced is not None:
        return replaced
    if _requires_replacement("AWS::Pipes::Pipe", old_props, new_props):
        created = _seeded_create(_pipes_pipe_create, logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_pipes_pipe_delete, physical_id, old_props)
        return created
    fields = _pipes_pipe_fields(new_props)
    # A filter or template taken out of the template comes off the pipe (measured on AWS).
    if (old_props.get("SourceParameters") or {}).get("FilterCriteria"):
        source_params = fields.setdefault("SourceParameters", {})
        source_params.setdefault("FilterCriteria", {"Filters": []})
    if (old_props.get("TargetParameters") or {}).get("InputTemplate"):
        target_params = fields.setdefault("TargetParameters", {})
        target_params.setdefault("InputTemplate", "")
    _pipes.check_same_region(fields["Target"])
    status, _headers, body = _pipes._update_pipe(physical_id, fields)
    if status >= 400:
        raise _pipes_handler_error(status, body)
    pipe = _pipes._pipes[physical_id]
    _reconcile_tag_map(pipe.setdefault("Tags", {}), old_props, new_props)
    return physical_id, {"Arn": pipe["Arn"], "Name": physical_id}


def _pipes_pipe_delete(physical_id, props):
    _pipes.delete_pipe(physical_id)


# --- Lambda Alias ---

def _lambda_alias_routing_config(props):
    """The template's RoutingConfig in the shape the API stores: the
    AliasRoutingConfiguration property type lists AdditionalVersionWeights
    as ``{FunctionVersion, FunctionWeight}`` entries, the API keeps a
    ``{version: weight}`` map, which is what GetAlias returns. None when
    the template declares no routing."""
    rc = props.get("RoutingConfig")
    if not rc:
        return None
    weights = rc.get("AdditionalVersionWeights") or {}
    if isinstance(weights, list):
        try:
            weights = {str(w["FunctionVersion"]): float(w["FunctionWeight"]) for w in weights}
        except (KeyError, TypeError, ValueError):
            raise ValueError(
                "AWS::Lambda::Alias: every AdditionalVersionWeights entry needs a "
                "FunctionVersion and a numeric FunctionWeight") from None
    return {"AdditionalVersionWeights": weights}


def _lambda_alias_provisioned_concurrency(func_name, alias_name, old_props, new_props):
    """Apply the ProvisionedConcurrencyConfig property to the alias
    qualifier through the service's put and delete: declared, it is put;
    dropped since the previous template, it is deleted; never declared,
    a configuration set through the API is left alone."""
    payload = _declared_or_default(old_props, new_props, {"ProvisionedConcurrencyConfig": None})
    if "ProvisionedConcurrencyConfig" not in payload:
        return
    config = payload["ProvisionedConcurrencyConfig"]
    if config:
        resp = _lambda_svc._put_provisioned_concurrency(func_name, alias_name, {
            "ProvisionedConcurrentExecutions": int(config.get("ProvisionedConcurrentExecutions", 0)),
        })
    else:
        resp = _lambda_svc._delete_provisioned_concurrency(func_name, alias_name)
    if resp[0] >= 400:
        raise ValueError(f"AWS::Lambda::Alias ProvisionedConcurrencyConfig failed: {resp[2]!r}")


def _lambda_alias_create(logical_id, props, stack_name):
    func, func_name, _resource_arn, _qualifier = _lambda_function_for_cfn_ref(props.get("FunctionName", ""))
    alias_name = props.get("Name", "")
    func_version = props.get("FunctionVersion", "$LATEST")

    if func:
        if alias_name in func.get("aliases", {}):
            # CreateAlias answers ResourceConflictException; a stack must not
            # write over an alias it does not own, on a create or on a rename.
            raise ValueError(f"AWS::Lambda::Alias: {func_name}:{alias_name} already exists")
        alias = {
            "AliasArn": f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{func_name}:{alias_name}",
            "Name": alias_name,
            "FunctionVersion": func_version,
            "Description": props.get("Description", ""),
            "RevisionId": new_uuid(),
        }
        rc = _lambda_alias_routing_config(props)
        if rc and rc["AdditionalVersionWeights"]:
            alias["RoutingConfig"] = rc
        func["aliases"][alias_name] = alias
        _lambda_alias_provisioned_concurrency(func_name, alias_name, {}, props)
        return alias["AliasArn"], {"AliasArn": alias["AliasArn"]}

    alias_arn = f"arn:aws:lambda:{get_region()}:{get_account_id()}:function:{func_name}:{alias_name}"
    return alias_arn, {"AliasArn": alias_arn}


def _lambda_alias_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an alias in place through UpdateAlias, keeping its ARN, for
    the No-interruption properties of the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-lambda-alias.html):
    FunctionVersion, Description, RoutingConfig and
    ProvisionedConcurrencyConfig. A dropped Description empties, a dropped
    RoutingConfig or ProvisionedConcurrencyConfig is removed. Name and
    FunctionName require replacement: the new alias is created before the
    old one is removed."""
    func, func_name, _resource_arn, _qualifier = _lambda_function_for_cfn_ref(
        old_props.get("FunctionName", ""))
    _new_func, new_func_name, _new_arn, _new_qualifier = _lambda_function_for_cfn_ref(
        new_props.get("FunctionName", ""))
    alias_name = old_props.get("Name", "")
    current = (func_name, alias_name) if func and alias_name in func["aliases"] else None
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (new_func_name, new_props.get("Name", "")), current,
        _lambda_alias_create, _lambda_alias_delete,
    )
    if replaced is not None:
        return replaced

    data = _declared_or_default(old_props, new_props, {
        "FunctionVersion": "$LATEST", "Description": "", "RoutingConfig": None,
    })
    if "RoutingConfig" in data:
        data["RoutingConfig"] = _lambda_alias_routing_config(new_props)
    resp = _lambda_svc._update_alias(func_name, alias_name, data)
    if resp[0] >= 400:
        raise ValueError(f"AWS::Lambda::Alias update failed: {resp[2]!r}")
    _lambda_alias_provisioned_concurrency(func_name, alias_name, old_props, new_props)
    return physical_id, {"AliasArn": physical_id}


async def _lambda_alias_codedeploy(policy, old_props, new_props, stack_id, on_started):
    """Shift an alias to its new FunctionVersion through the CodeDeploy deployment its
    CodeDeployLambdaAliasUpdate update policy names, before the in-place update applies the rest."""
    _func, func_name, _arn, _qualifier = _lambda_function_for_cfn_ref(new_props.get("FunctionName", ""))
    alias_name = new_props.get("Name", "")

    def update_alias(data):
        resp = _lambda_svc._update_alias(func_name, alias_name, data)
        if resp[0] >= 400:
            raise ValueError(f"AWS::Lambda::Alias update failed: {resp[2]!r}")

    await _codedeploy.shift_alias(policy, func_name, alias_name, str(old_props.get("FunctionVersion", "$LATEST")),
                                  str(new_props.get("FunctionVersion", "$LATEST")), stack_id,
                                  on_started=on_started, update_alias=update_alias)


def _lambda_alias_delete(physical_id, props):
    func, _func_name, _resource_arn, _qualifier = _lambda_function_for_cfn_ref(props.get("FunctionName", ""))
    alias_name = props.get("Name", "")
    if func:
        func["aliases"].pop(alias_name, None)
        # The alias qualifier's provisioned concurrency goes with the alias.
        func.get("provisioned_concurrency", {}).pop(alias_name, None)


# --- Resource policy attachments (SQS QueuePolicy, SNS TopicPolicy) ---

def _policy_document_json(props):
    """The PolicyDocument of a policy-attachment resource as the JSON string
    the service stores under the ``Policy`` attribute."""
    policy_doc = props.get("PolicyDocument", {})
    if isinstance(policy_doc, dict):
        policy_doc = json.dumps(policy_doc)
    return policy_doc


def _policy_attachment_update(physical_id, old_props, new_props, members, store):
    """Shared update for the two policy-attachment types, AWS::SQS::QueuePolicy
    and AWS::SNS::TopicPolicy: PolicyDocument and the member list (Queues,
    Topics) are both No interruption on the resource references, so the
    physical id is kept, the new document is written on every member the
    new template names, and it is removed from a member the old template
    named and the new one dropped. ``store`` is the service's record map,
    keyed the way the member list refers to it (queue URL, topic ARN).
    A member dropped from the list loses its policy even when another resource
    put it there: last writer wins, as on AWS.
    """
    policy_doc = _policy_document_json(new_props)
    new_members = new_props.get(members, [])
    for member in old_props.get(members, []):
        record = store.get(member)
        if record and member not in new_members:
            record["attributes"].pop("Policy", None)
    for member in new_members:
        record = store.get(member)
        if record:
            record["attributes"]["Policy"] = policy_doc
    return physical_id, {"Id": physical_id}


def _policy_attachment_create(logical_id, props, stack_name, members, store):
    """Shared create for the two policy-attachment types: the document is
    written on every member the template names, and the physical id is the
    generated one CloudFormation mints for a type with no name of its own."""
    policy_doc = _policy_document_json(props)
    for member in props.get(members, []):
        record = store.get(member)
        if record:
            record["attributes"]["Policy"] = policy_doc
    pid = f"{stack_name}-{logical_id}-{new_uuid()[:8]}"
    return pid, {"Id": pid}


def _policy_attachment_delete(props, members, store):
    """Shared delete for the two policy-attachment types: the member goes
    back to the service's default, which is no Policy attribute at all."""
    for member in props.get(members, []):
        record = store.get(member)
        if record:
            record["attributes"].pop("Policy", None)


# --- SQS QueuePolicy ---

def _sqs_queue_policy_create(logical_id, props, stack_name):
    return _policy_attachment_create(logical_id, props, stack_name, "Queues", _sqs._queues)


def _sqs_queue_policy_update(physical_id, old_props, new_props, stack_name):
    return _policy_attachment_update(physical_id, old_props, new_props, "Queues", _sqs._queues)


def _sqs_queue_policy_delete(physical_id, props):
    _policy_attachment_delete(props, "Queues", _sqs._queues)


# --- SNS TopicPolicy ---

def _sns_topic_policy_create(logical_id, props, stack_name):
    return _policy_attachment_create(logical_id, props, stack_name, "Topics", _sns._topics)


def _sns_topic_policy_update(physical_id, old_props, new_props, stack_name):
    return _policy_attachment_update(physical_id, old_props, new_props, "Topics", _sns._topics)


def _sns_topic_policy_delete(physical_id, props):
    _policy_attachment_delete(props, "Topics", _sns._topics)


# --- AppSync resource provisioners ---

# Absent from the API unless the template sets them.
_APPSYNC_API_OPTIONAL = (
    "AdditionalAuthenticationProviders", "EnhancedMetricsConfig",
    "LambdaAuthorizerConfig", "LogConfig", "MergedApiExecutionRoleArn",
    "OpenIDConnectConfig", "OwnerContact", "UserPoolConfig",
)


def _appsync_api_members(props):
    """The template's properties as the API's camelCase members, scalars defaulted."""
    members = {
        "authenticationType": props.get("AuthenticationType", "API_KEY"),
        "xrayEnabled": _cfn_bool(props.get("XrayEnabled", False)),
        "apiType": props.get("ApiType", "GRAPHQL"),
        "visibility": props.get("Visibility", "GLOBAL"),
        "introspectionConfig": props.get("IntrospectionConfig", "ENABLED"),
        "queryDepthLimit": int(props.get("QueryDepthLimit", 0)),
        "resolverCountLimit": int(props.get("ResolverCountLimit", 0)),
    }
    for prop in _APPSYNC_API_OPTIONAL:
        if props.get(prop) not in (None, "", [], {}):
            members[prop[:1].lower() + prop[1:]] = _pascal_to_camel(props[prop])
    oidc = members.get("openIDConnectConfig")
    if oidc is not None:
        oidc.setdefault("authTTL", 0)
        oidc.setdefault("iatTTL", 0)
    # The caller's own keys, not converted.
    if props.get("EnvironmentVariables"):
        members["environmentVariables"] = dict(props["EnvironmentVariables"])
    return members


def _appsync_api_tags(props):
    """The template and stack tags, without the aws: ones AppSync does not list."""
    return {"Tags": [t for t in (props.get("Tags") or [])
                     if isinstance(t, dict) and not str(t.get("Key", "")).startswith("aws:")]}


def _appsync_api_create(logical_id, props, stack_name):
    import time as _time
    name = props.get("Name") or _physical_name(stack_name, logical_id)
    # CreateGraphqlApi's 26-character id shape.
    api_id = new_uuid().replace("-", "")[:26]
    arn = f"arn:aws:appsync:{get_region()}:{get_account_id()}:apis/{api_id}"
    now = _time.time()
    _appsync._apis[api_id] = {
        "apiId": api_id, "name": name,
        "arn": arn,
        "uris": {
            "GRAPHQL": f"https://{api_id}.appsync-api.{get_region()}.amazonaws.com/graphql",
            "REALTIME": f"wss://{api_id}.appsync-realtime-api.{get_region()}.amazonaws.com/graphql",
        },
        "createdAt": now, "lastUpdatedAt": now,
        **_appsync_api_members(props),
    }
    tags = _tag_map(_appsync_api_tags(props)["Tags"])
    if tags:
        _appsync._tags[arn] = tags
    _appsync._api_keys[api_id] = {}
    _appsync._data_sources[api_id] = {}
    _appsync._resolvers[api_id] = {}
    _appsync._types[api_id] = {}
    return api_id, {"ApiId": api_id, "Arn": arn, "GraphQLUrl": f"https://{api_id}.appsync-api.{get_region()}.amazonaws.com/graphql"}


def _appsync_api_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Every property is No interruption (aws-resource-appsync-graphqlapi)."""
    api = _appsync._apis.get(physical_id)
    if api is None:
        return _appsync_api_create(logical_id or physical_id, new_props, stack_name)
    members = _appsync_api_members(new_props)
    # visibility "cannot be changed once the API has been created" (appsync service-2.json).
    if members["visibility"] != api.get("visibility", "GLOBAL"):
        raise ValueError(
            "Property Visibility can only be set when creating a GraphQL API. "
            "Rename the resource to force a replacement")
    if new_props.get("Name"):
        api["name"] = new_props["Name"]
    # UpdateGraphqlApi has no apiType member.
    members.pop("apiType")
    for prop in (*_APPSYNC_API_OPTIONAL, "EnvironmentVariables"):
        api.pop(prop[:1].lower() + prop[1:], None)
    api.update(members)
    tags = _appsync._tags.setdefault(api["arn"], {})
    _reconcile_tag_map(tags, _appsync_api_tags(old_props), _appsync_api_tags(new_props))
    if not tags:
        _appsync._tags.pop(api["arn"], None)
    api["lastUpdatedAt"] = time.time()
    return physical_id, {
        "ApiId": physical_id,
        "Arn": api["arn"],
        "GraphQLUrl": api["uris"]["GRAPHQL"],
    }


def _appsync_api_delete(physical_id, props):
    # Route through the service's own delete so every child store the API owns
    # — functions, schema, cache, cache entries, tags, the built-schema cache —
    # is released with it; popping a hand-kept list here is how the newer
    # stores got leaked. A missing API is already the deleted outcome.
    _appsync._delete_graphql_api(physical_id)


# The DataSource properties and the CreateDataSource members they become.
_APPSYNC_DS_MEMBERS = {
    "Description": "description", "ServiceRoleArn": "serviceRoleArn",
    "DynamoDBConfig": "dynamodbConfig", "LambdaConfig": "lambdaConfig",
    "ElasticsearchConfig": "elasticsearchConfig", "OpenSearchServiceConfig": "openSearchServiceConfig",
    "HttpConfig": "httpConfig", "RelationalDatabaseConfig": "relationalDatabaseConfig",
    "EventBridgeConfig": "eventBridgeConfig", "MetricsConfig": "metricsConfig",
}


def _appsync_ds_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    name = props.get("Name") or logical_id
    body = {"name": name, "type": props.get("Type", "NONE")}
    for prop, member in _APPSYNC_DS_MEMBERS.items():
        if props.get(prop) not in (None, ""):
            body[member] = _pascal_to_camel(props[prop])
    resp = _appsync._create_data_source(api_id, body)
    if resp[0] >= 400:
        raise ValueError(f"AWS::AppSync::DataSource create failed: {resp[2]!r}")
    arn = _appsync._data_sources[api_id][name]["dataSourceArn"]
    return f"{api_id}/{name}", {"Name": name, "DataSourceArn": arn}


def _appsync_ds_delete(physical_id, props):
    parts = physical_id.split("/", 1)
    if len(parts) == 2:
        _appsync._data_sources.get(parts[0], {}).pop(parts[1], None)


def _appsync_function_attributes(api_id, function_id, props):
    function_arn = (
        f"arn:aws:appsync:{get_region()}:{get_account_id()}:"
        f"apis/{api_id}/functions/{function_id}"
    )
    return {
        "DataSourceName": props.get("DataSourceName", ""),
        "FunctionArn": function_arn,
        "FunctionId": function_id,
        "Name": props.get("Name", ""),
    }


def _appsync_function_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    function_id = new_uuid().replace("-", "")[:26]
    attrs = _appsync_function_attributes(api_id, function_id, props)
    # Pipeline execution remains permissive; the CFN identity and documented
    # attributes are enough for resolvers to reference the local function.
    return attrs["FunctionArn"], attrs


def _appsync_function_update(physical_id, old_props, new_props, stack_name):
    if new_props.get("ApiId") != old_props.get("ApiId"):
        return _appsync_function_create(physical_id, new_props, stack_name)
    function_id = physical_id.rsplit("/", 1)[-1]
    attrs = _appsync_function_attributes(new_props.get("ApiId", ""), function_id, new_props)
    return physical_id, attrs


def _appsync_function_delete(physical_id, props):
    pass


# The Resolver properties that become CreateResolver members.
_APPSYNC_RESOLVER_MEMBERS = (
    "DataSourceName", "RequestMappingTemplate", "ResponseMappingTemplate", "Kind",
    "PipelineConfig", "CachingConfig", "SyncConfig", "MaxBatchSize", "Runtime", "Code",
    "MetricsConfig",
)


def _appsync_resolver_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    type_name = props.get("TypeName", "Query")
    field_name = props.get("FieldName", logical_id)
    body = {"fieldName": field_name}
    for prop in _APPSYNC_RESOLVER_MEMBERS:
        if props.get(prop) not in (None, ""):
            body[prop[:1].lower() + prop[1:]] = _pascal_to_camel(props[prop])
    if "maxBatchSize" in body:
        body["maxBatchSize"] = int(body["maxBatchSize"])
    resp = _appsync._create_resolver(api_id, type_name, body)
    if resp[0] >= 400:
        raise ValueError(f"AWS::AppSync::Resolver create failed: {resp[2]!r}")
    arn = _appsync._resolvers[api_id][type_name][field_name]["resolverArn"]
    return f"{api_id}/{type_name}/{field_name}", {"ResolverArn": arn}


def _appsync_resolver_delete(physical_id, props):
    parts = physical_id.split("/", 2)
    if len(parts) == 3:
        _appsync._resolvers.get(parts[0], {}).get(parts[1], {}).pop(parts[2], None)


def _appsync_schema_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    definition = props.get("Definition", "")
    _appsync._types.setdefault(api_id, {})["__schema__"] = {
        "typeName": "__schema__", "definition": definition, "format": "SDL",
    }
    # The data plane and GetIntrospectionSchema read the schema from _schemas,
    # not from the "__schema__" type entry — a CFN-provisioned schema has to
    # land in both or the API behaves as if it had none.
    _appsync.forget_schema(api_id)
    _appsync._schemas[api_id] = {
        "definition": definition,
        "status": "SUCCESS",
        "details": "Schema creation successful.",
    }
    return f"{api_id}/schema", {}


def _appsync_schema_delete(physical_id, props):
    # The physical id is "{api_id}/schema" — fall back to parsing it when the
    # stored properties are missing the ApiId.
    api_id = props.get("ApiId") or physical_id.rsplit("/", 1)[0]
    _appsync._types.get(api_id, {}).pop("__schema__", None)
    _appsync._schemas.pop(api_id, None)
    _appsync.forget_schema(api_id)


def _appsync_apikey_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    key_id = new_uuid()[:8]
    import time
    key = {
        "id": key_id, "apiKeyId": key_id,
        "description": props.get("Description", ""),
        "expires": props.get("Expires", int(time.time()) + 604800),
        "createdAt": int(time.time()),
    }
    _appsync._api_keys.setdefault(api_id, {})[key_id] = key
    return key_id, {"ApiKeyId": key_id, "ApiKey": key_id,
                    "Arn": f"arn:aws:appsync:{get_region()}:{get_account_id()}:apis/{api_id}/apikeys/{key_id}"}


def _appsync_apikey_update(physical_id, old_props, new_props, stack_name,
                           logical_id=None):
    """ApiId replaces; Description and Expires are in place (aws-resource-appsync-apikey)."""
    api_id = new_props.get("ApiId", "")
    old_api_id = old_props.get("ApiId", "")
    key = _appsync._api_keys.get(old_api_id, {}).get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        api_id, old_api_id if key else None,
        _appsync_apikey_create, _appsync_apikey_delete,
    )
    if replaced is not None:
        return replaced
    key["description"] = new_props.get("Description", "")
    key["expires"] = new_props.get("Expires", int(time.time()) + 604800)
    return physical_id, {
        "ApiKeyId": physical_id, "ApiKey": physical_id,
        "Arn": f"arn:aws:appsync:{get_region()}:{get_account_id()}:apis/{api_id}/apikeys/{physical_id}",
    }


def _appsync_apikey_delete(physical_id, props):
    api_id = props.get("ApiId", "")
    _appsync._api_keys.get(api_id, {}).pop(physical_id, None)


# --- SecretsManager resource provisioners ---

def _sm_secret_string(props):
    """The secret value a template declares: SecretString verbatim, or one
    generated from GenerateSecretString."""
    import string as _string
    secret_string = props.get("SecretString", "")
    gen = props.get("GenerateSecretString")
    if gen and not secret_string:
        length = gen.get("PasswordLength", 32)
        exclude = gen.get("ExcludeCharacters", "")
        chars = _string.ascii_letters + _string.digits + _string.punctuation
        chars = "".join(c for c in chars if c not in exclude)
        import random
        generated = "".join(random.choices(chars, k=length))
        template = gen.get("SecretStringTemplate")
        gen_key = gen.get("GenerateStringKey", "password")
        if template:
            try:
                obj = json.loads(template)
                obj[gen_key] = generated
                secret_string = json.dumps(obj)
            except Exception:
                secret_string = generated
        else:
            secret_string = generated
    return secret_string


def _sm_secret_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id)
    secret_string = _sm_secret_string(props)

    arn = f"arn:aws:secretsmanager:{get_region()}:{get_account_id()}:secret:{name}-{new_uuid()[:6]}"
    import time as _time
    _sm._secrets[name] = {
        "ARN": arn, "Name": name, "Description": props.get("Description", ""),
        "Tags": props.get("Tags", []),
        "CreatedDate": int(_time.time()), "LastChangedDate": int(_time.time()),
        "LastAccessedDate": None, "DeletedDate": None,
        "RotationEnabled": None, "RotationLambdaARN": None,
        "RotationRules": None, "ReplicationStatus": [],
        "KmsKeyId": props.get("KmsKeyId"),
        "Versions": {
            new_uuid(): {
                "SecretString": secret_string,
                "SecretBinary": None,
                "CreatedDate": int(_time.time()),
                "Stages": ["AWSCURRENT"],
            }
        },
    }
    if props.get("ReplicaRegions"):
        _sm_secret_replicate(name, props["ReplicaRegions"])
    # The physical id, and so what Ref returns, is the secret's ARN: policies
    # built from Ref (Resource: !Ref Secret) name it.
    return arn, {"Id": arn, "Arn": arn}


def _sm_secret_replicate(secret_id, regions):
    """Replicate a secret to the regions a template declares, through the
    service's ReplicateSecretToRegions: a region already replicated keeps its
    replica (the KmsKeyId is refreshed), a new one gets a copy of the secret.
    The template's ReplicaRegion entries carry Region and KmsKeyId, the shape
    AddReplicaRegions expects, so they are passed through as they are."""
    resp = _sm._replicate_secret_to_regions({"SecretId": secret_id, "AddReplicaRegions": list(regions)})
    if resp[0] >= 400:
        raise ValueError(f"AWS::SecretsManager::Secret replication failed: {resp[2]!r}")


def _sm_secret_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a secret in place through UpdateSecret, keeping its ARN and every
    stored version. Name is the one create-only property
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-secretsmanager-secret.html):
    a rename is a replacement, the new secret created before the old one is
    removed. A changed SecretString or GenerateSecretString publishes a new
    AWSCURRENT version, as the reference documents; the previous version
    stays behind as AWSPREVIOUS. ReplicaRegions is applied through
    ReplicateSecretToRegions. Type is not stored by the service and is
    ignored.
    """
    name = new_props.get("Name") or _physical_name(stack_name, logical_id or physical_id)
    # The physical id is the ARN; a stack created before that holds the name.
    _key, secret = _sm._resolve(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, secret.get("Name") if secret else None, _sm_secret_create, _sm_secret_delete,
    )
    if replaced is not None:
        return replaced

    data = {"SecretId": physical_id}
    # Sent only when the template speaks to the property: declared, or
    # dropped since the previous template, which clears it as
    # CloudFormation does. A value set outside the stack on a property
    # the template never declared is left alone.
    data.update(_declared_or_default(old_props, new_props, {"Description": "", "KmsKeyId": None}))
    if (new_props.get("SecretString") != old_props.get("SecretString")
            or new_props.get("GenerateSecretString") != old_props.get("GenerateSecretString")):
        data["SecretString"] = _sm_secret_string(new_props)
    resp = _sm._update_secret(data)
    if resp[0] >= 400:
        raise ValueError(f"AWS::SecretsManager::Secret update failed: {resp[2]!r}")
    # Keys the template dropped go, the rest are set; tags applied through
    # TagResource are not the stack's to clear.
    _reconcile_tag_list(secret.setdefault("Tags", []), old_props, new_props)
    if new_props.get("ReplicaRegions") and new_props["ReplicaRegions"] != old_props.get("ReplicaRegions"):
        # Regions added or re-keyed since the previous template are applied;
        # a region dropped from the template keeps its replica: the update
        # does not call RemoveRegionsFromReplication.
        _sm_secret_replicate(physical_id, new_props["ReplicaRegions"])
    return physical_id, {"Id": secret["ARN"], "Arn": secret["ARN"]}


def _sm_secret_delete(physical_id, props):
    key, secret = _sm._resolve(physical_id)
    if secret is not None:
        # Takes the replicas and the resource policy down with the secret.
        _sm._purge_secret(key, secret)


# --- Cognito UserPool ---

def _cognito_user_pool_name(props, stack_name, logical_id):
    # UserPoolName is the CloudFormation property; PoolName (the API's name for
    # it) stays accepted because earlier templates written against MiniStack
    # used it.
    return (props.get("UserPoolName") or props.get("PoolName")
            or _physical_name(stack_name, logical_id, max_len=128))


# UpdateUserPool's parameters, with the value CloudFormation applies when the
# template drops the property. The resource reference says "If you don't
# specify a value for a parameter, Amazon Cognito sets it to a default value",
# and the defaults here are what the service's CreateUserPool fills in, so a
# dropped property ends up as it would on a pool created without it. A
# property absent from both templates is never touched.
_COGNITO_USER_POOL_UPDATABLE = {
    "Policies": {
        "PasswordPolicy": {
            "MinimumLength": 8,
            "RequireUppercase": True,
            "RequireLowercase": True,
            "RequireNumbers": True,
            "RequireSymbols": True,
            "TemporaryPasswordValidityDays": 7,
        },
        "SignInPolicy": {"AllowedFirstAuthFactors": ["PASSWORD"]},
    },
    "DeletionProtection": "INACTIVE",
    "AutoVerifiedAttributes": [],
    "SmsVerificationMessage": "",
    "EmailVerificationMessage": "",
    "EmailVerificationSubject": "",
    "SmsAuthenticationMessage": "",
    "MfaConfiguration": "OFF",
    "DeviceConfiguration": {},
    "EmailConfiguration": {},
    "SmsConfiguration": {},
    "UserPoolTags": {},
    "AdminCreateUserConfig": {
        "AllowAdminCreateUserOnly": False,
        "UnusedAccountValidityDays": 7,
    },
    "UserPoolAddOns": {},
    "VerificationMessageTemplate": {},
    "AccountRecoverySetting": {},
    "LambdaConfig": {},
    "UserAttributeUpdateSettings": {},
}

# Properties CreateUserPool takes that no later API call changes: the sign-in
# attributes are fixed at creation, and the resource reference says of
# UsernameConfiguration "This configuration is immutable after you set it".
# Schema is create-time too, but AddCustomAttributes can grow it afterwards.
_COGNITO_USER_POOL_CREATE_ONLY = ("Schema", "AliasAttributes", "UsernameAttributes",
                                  "UsernameConfiguration")

# The rest of the AWS::Cognito::UserPool reference (the
# EmailAuthentication* and WebAuthn* properties, IssuerConfiguration,
# KeyConfiguration) has no field on the service's record and is not
# modelled: it is accepted and ignored on create and on update alike.


def _cognito_user_pool_attributes(pid):
    return {
        "Arn": _cognito._pool_arn(pid),
        "ProviderName": f"cognito-idp.{get_region()}.amazonaws.com/{pid}",
        "UserPoolId": pid,
    }


def _cognito_user_pool_create(logical_id, props, stack_name):
    """Create the pool through the service's CreateUserPool so the record
    carries every property the API stores, the same set
    _cognito_user_pool_update applies later."""
    payload = {
        key: props[key]
        for key in (*_COGNITO_USER_POOL_CREATE_ONLY, *_COGNITO_USER_POOL_UPDATABLE, "UserPoolTier")
        if key in props
    }
    payload["PoolName"] = _cognito_user_pool_name(props, stack_name, logical_id)
    status, _, body = _cognito._create_user_pool(payload)
    if status >= 400:
        raise ValueError(f"AWS::Cognito::UserPool create failed: {body!r}")
    pid = json.loads(body)["UserPool"]["Id"]
    _cognito_user_pool_software_token_mfa(pid, {}, props)
    return pid, _cognito_user_pool_attributes(pid)


def _cognito_user_pool_software_token_mfa(pid, old_props, new_props):
    """Apply an EnabledMfas change. EnabledMfas
    (what CDK emits for mfaSecondFactor) maps onto the per method config
    blocks GetUserPoolMfaConfig reports. Only the software token block
    carries an Enabled flag in the API model; SMS and email configs are
    message/role shapes that come from their own properties, so a bare
    SMS_MFA/EMAIL_OTP entry has nothing faithful to invent. SOFTWARE_TOKEN_MFA
    arriving switches the block on, its removal (or the property being
    dropped) switches it off; a pool that never listed it is left without
    the block, since a disabled block nobody asked for reads as drift to a
    client that diffs the config.
    """
    was = "SOFTWARE_TOKEN_MFA" in (old_props.get("EnabledMfas") or [])
    now = "SOFTWARE_TOKEN_MFA" in (new_props.get("EnabledMfas") or [])
    if was == now:
        return
    # Not through SetUserPoolMfaConfig: it replaces the whole MFA configuration.
    pool = _cognito._user_pools[pid]
    pool["SoftwareTokenMfaConfiguration"] = {"Enabled": now}


def _declared_or_default(old_props, new_props, defaults):
    """The API payload for a set of updatable properties: each one the new
    template declares, plus the default for each one the old template
    declared and the new one dropped."""
    payload = {}
    for key, default in defaults.items():
        if key in new_props:
            payload[key] = new_props[key]
        elif key in old_props:
            payload[key] = copy.deepcopy(default)
    return payload


def _cognito_user_pool_add_attributes(physical_id, pool, schema):
    """Send the Schema entries the pool does not carry yet through
    AddCustomAttributes, the one API call that changes a pool's schema after
    CreateUserPool. It adds and never removes or redefines, so an entry the
    pool already has (a standard attribute, or a custom one from an earlier
    template) is left as it is, and it takes at most 25 attributes per call,
    so a larger addition goes in batches. The service validates the rest: a
    Required custom attribute, or more than the pool's custom-attribute
    limit, fails the update.
    """
    known = {a["Name"] for a in _cognito._ensure_schema_attributes(pool)["SchemaAttributes"]}
    additions = [
        raw for raw in schema or []
        if isinstance(raw, dict) and _cognito._schema_attribute_name(raw) not in known
    ]
    for start in range(0, len(additions), 25):
        status, _, body = _cognito._add_custom_attributes({
            "UserPoolId": physical_id, "CustomAttributes": additions[start:start + 25],
        })
        if status >= 400:
            raise ValueError(f"AWS::Cognito::UserPool Schema update failed: {body!r}")


def _cognito_user_pool_update(physical_id, old_props, new_props, stack_name,
                              logical_id=None):
    """Update a user pool in place: no AWS::Cognito::UserPool property
    requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-userpool.html),
    so the pool keeps its generated id, its ARN and its users, clients and
    groups. What UpdateUserPool accepts goes through that path; the name,
    create-only on the API but not in CloudFormation, is applied to the
    record directly. AliasAttributes, UsernameAttributes and
    UsernameConfiguration are fixed at CreateUserPool and no API call
    changes them afterwards, so a change fails the update with a message
    naming the property rather than altering the record behind the
    service's back. A Schema change can only add attributes, through
    AddCustomAttributes.
    """
    pool = _cognito._user_pools.get(physical_id)
    if pool is None:
        raise ValueError(f"AWS::Cognito::UserPool {physical_id} no longer exists")
    for prop in _COGNITO_USER_POOL_CREATE_ONLY[1:]:
        if new_props.get(prop) != old_props.get(prop) and (new_props.get(prop) or old_props.get(prop)):
            raise ValueError(
                f"AWS::Cognito::UserPool {prop} is set at CreateUserPool and no "
                f"API call changes it afterwards, so MiniStack fails the update "
                f"for pool {physical_id} instead of altering the record; declare "
                "a new UserPool resource instead."
            )
    payload = _declared_or_default(old_props, new_props, _COGNITO_USER_POOL_UPDATABLE)
    # A dropped UserPoolTier keeps the pool's plan, as an UpdateUserPool without it does.
    if "UserPoolTier" in new_props:
        payload["UserPoolTier"] = new_props["UserPoolTier"]
    policies = payload.get("Policies")
    if policies is not None and not policies.get("SignInPolicy") and (old_props.get("Policies") or {}).get("SignInPolicy"):
        # UpdateUserPool keeps a sign-in policy the request leaves out.
        default = _COGNITO_USER_POOL_UPDATABLE["Policies"]["SignInPolicy"]
        payload["Policies"] = {**policies, "SignInPolicy": copy.deepcopy(default)}
    if payload:
        payload["UserPoolId"] = physical_id
        # A template can require MFA on an existing pool, and its passkey
        # settings are not modelled, so the API's MFA checks do not apply.
        status, _, body = _cognito._update_user_pool(payload, check_mfa=False)
        if status >= 400:
            raise ValueError(f"AWS::Cognito::UserPool update failed: {body!r}")

    _cognito_user_pool_software_token_mfa(physical_id, old_props, new_props)
    pool["Name"] = _cognito_user_pool_name(new_props, stack_name, logical_id or physical_id)
    if new_props.get("Schema") != old_props.get("Schema"):
        _cognito_user_pool_add_attributes(physical_id, pool, new_props.get("Schema"))
    pool["LastModifiedDate"] = _cognito._now_epoch()
    return physical_id, _cognito_user_pool_attributes(physical_id)


def _cognito_user_pool_import(identifier):
    pool_id = identifier["UserPoolId"]
    return pool_id, _cognito_user_pool_attributes(pool_id)


def _cognito_user_pool_delete(physical_id, props):
    pool = _cognito._user_pools.pop(physical_id, None)
    if pool and pool.get("Domain"):
        _cognito._pool_domain_map.pop(pool["Domain"], None)


# --- Cognito UserPoolClient ---

# UpdateUserPoolClient's parameters, with the value a dropped property
# reverts to: what the service's CreateUserPoolClient fills in when the
# request omits it, since the resource reference says a parameter without a
# value is set to its default. None clears AnalyticsConfiguration and the
# access and ID token validities, which the client record omits on read.
# RefreshTokenRotation is kept when an update leaves it out, so it is not here.
_COGNITO_USER_POOL_CLIENT_UPDATABLE = {
    "ClientName": "",
    "RefreshTokenValidity": 30,
    "AccessTokenValidity": None,
    "IdTokenValidity": None,
    "TokenValidityUnits": {},
    "ReadAttributes": [],
    "WriteAttributes": [],
    "ExplicitAuthFlows": [],
    "SupportedIdentityProviders": [],
    "CallbackURLs": [],
    "LogoutURLs": [],
    "DefaultRedirectURI": "",
    "AllowedOAuthFlows": [],
    "AllowedOAuthScopes": [],
    "AllowedOAuthFlowsUserPoolClient": False,
    "AnalyticsConfiguration": None,
    "PreventUserExistenceErrors": "LEGACY",
    "EnableTokenRevocation": True,
    "EnablePropagateAdditionalUserContextData": False,
    "AuthSessionValidity": 3,
}


def _cognito_refresh_token_rotation(rotation):
    grace = rotation.get("RetryGracePeriodSeconds")
    return {**rotation, **({"RetryGracePeriodSeconds": int(grace)} if grace is not None else {})}


def _cognito_user_pool_client_create(logical_id, props, stack_name):
    """Create the app client through the service's CreateUserPoolClient so
    the record carries every property UpdateUserPoolClient can change
    later, and a replacement (UserPoolId or GenerateSecret changed) carries
    the whole template over."""
    payload = {key: props[key] for key in _COGNITO_USER_POOL_CLIENT_UPDATABLE if key in props}
    if props.get("RefreshTokenRotation"):
        payload["RefreshTokenRotation"] = _cognito_refresh_token_rotation(props["RefreshTokenRotation"])
    payload["UserPoolId"] = props.get("UserPoolId", "")
    payload["GenerateSecret"] = bool(props.get("GenerateSecret", False))
    status, _, body = _cognito._create_user_pool_client(payload)
    if status >= 400:
        raise ValueError(f"AWS::Cognito::UserPoolClient create failed: {body!r}")
    client = json.loads(body)["UserPoolClient"]
    return client["ClientId"], _cognito_user_pool_client_attributes(client)


def _cognito_user_pool_client_attributes(client):
    """The attributes the type reports: ClientId, ClientSecret and Name.
    ClientSecret is a documented Fn::GetAtt attribute of the type and a
    template that reads it (Serverless Framework emits one) failed the stack
    with "does not exist in schema" while the value was right there on the
    record. A client created without GenerateSecret has none, and the
    attribute reads empty rather than failing the template.
    """
    return {
        "ClientId": client.get("ClientId", ""),
        "ClientSecret": client.get("ClientSecret") or "",
        "Name": client.get("ClientName", ""),
    }


def _cognito_user_pool_client_update(physical_id, old_props, new_props, stack_name,
                                     logical_id=None):
    """Update an app client in place through UpdateUserPoolClient, keeping
    its ClientId (what Ref returns) and its secret. UserPoolId and
    GenerateSecret require replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-userpoolclient.html):
    the client id is generated, so the new client is created before the old
    one is removed and Ref moves to the new id, as on AWS.

    The replacement prologue is spelled out here rather than going through
    _rename_replacement because that helper keys on a create-only name
    property, and the two properties that replace a client are not its
    name: ClientName changes in place, while UserPoolId and GenerateSecret
    replace.
    """
    if (new_props.get("UserPoolId") != old_props.get("UserPoolId")
            or bool(new_props.get("GenerateSecret")) != bool(old_props.get("GenerateSecret"))):
        created = _cognito_user_pool_client_create(logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_cognito_user_pool_client_delete, physical_id, old_props)
        return created
    payload = _declared_or_default(
        old_props, new_props, _COGNITO_USER_POOL_CLIENT_UPDATABLE
    )
    if new_props.get("RefreshTokenRotation") and new_props["RefreshTokenRotation"] != old_props.get("RefreshTokenRotation"):
        payload["RefreshTokenRotation"] = _cognito_refresh_token_rotation(new_props["RefreshTokenRotation"])
    if payload:
        payload["UserPoolId"] = new_props.get("UserPoolId", "")
        payload["ClientId"] = physical_id
        status, _, body = _cognito._update_user_pool_client(payload)
        if status >= 400:
            raise ValueError(f"AWS::Cognito::UserPoolClient update failed: {body!r}")
    pool = _cognito._user_pools.get(new_props.get("UserPoolId", "")) or {}
    client = (pool.get("_clients") or {}).get(physical_id) or {"ClientId": physical_id}
    return physical_id, _cognito_user_pool_client_attributes(client)


def _cognito_user_pool_client_import(identifier):
    client = _cognito._user_pools[identifier["UserPoolId"]]["_clients"][identifier["ClientId"]]
    return client["ClientId"], _cognito_user_pool_client_attributes(client)


def _cognito_user_pool_client_delete(physical_id, props):
    pid = props.get("UserPoolId", "")
    pool = _cognito._user_pools.get(pid)
    if pool:
        pool["_clients"].pop(physical_id, None)


# --- Cognito UserPoolResourceServer ---

def _cognito_user_pool_resource_server_create(logical_id, props, stack_name):
    pid = props.get("UserPoolId", "")
    pool = _cognito._user_pools.get(pid)
    if not pool:
        raise ValueError(f"UserPool {pid} not found for UserPoolResourceServer")

    identifier = props.get("Identifier", "")
    server = _cognito._resource_server_dict(
        pid, identifier, props.get("Name", identifier), props.get("Scopes", []),
    )
    # Ref on this resource type returns the Identifier (matches real AWS —
    # see https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-userpoolresourceserver.html#aws-resource-cognito-userpoolresourceserver-return-values).
    _cognito._pool_resource_servers(pool)[identifier] = server
    return identifier, {}


def _cognito_user_pool_resource_server_update(physical_id, old_props, new_props,
                                              stack_name, logical_id=None):
    """Update a resource server in place, keeping its Identifier (what Ref
    returns). Name and Scopes are "Update requires: No interruption" on the
    resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-userpoolresourceserver.html)
    and go through UpdateResourceServer; a dropped Scopes goes back to the
    empty list the call defaults it to ("If you don't provide a value for an
    attribute, it is set to the default value"). Name is "Required: Yes" on
    the reference; a template that leaves it off gets the Identifier as
    MiniStack's own fallback. Identifier and UserPoolId require replacement,
    and the new resource server is created before the old one is removed.

    A resource server is keyed by (pool, identifier) while its physical id is
    the identifier alone, so a move to another pool keeps the id and the
    engine's cleanup never sees the replacement: the handler passes the pair
    as the identity and asks the shared helper to delete under an unchanged
    id. Under a declared Identifier the move is refused before we get here
    (_custom_named_replacement_error, the way CloudFormation refuses to
    replace a custom-named resource); this branch carries the case where the
    template leaves the Identifier off. A resource server the template
    retains on replacement is left where it is, since the engine's own
    cleanup does not see a replacement it can skip when the identifier
    stayed the same.
    """
    identifier = new_props.get("Identifier", "")
    old_pid = old_props.get("UserPoolId", "")
    new_pid = new_props.get("UserPoolId", "")
    pool = _cognito._user_pools.get(old_pid)
    server = _cognito._pool_resource_servers(pool).get(physical_id) if pool else None
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (new_pid, identifier), (old_pid, physical_id) if server else None,
        _cognito_user_pool_resource_server_create,
        _cognito_user_pool_resource_server_delete,
        delete_when_id_unchanged=True,
    )
    if replaced is not None:
        return replaced

    status, _, body = _cognito._update_resource_server({
        "UserPoolId": new_pid,
        "Identifier": identifier,
        "Name": new_props.get("Name", identifier),
        "Scopes": new_props.get("Scopes", []),
    })
    if status >= 400:
        raise ValueError(f"AWS::Cognito::UserPoolResourceServer update failed: {body!r}")
    return identifier, {}


def _cognito_user_pool_resource_server_import(identifier):
    return identifier["Identifier"], {}


def _cognito_user_pool_resource_server_delete(physical_id, props):
    pid = props.get("UserPoolId", "")
    pool = _cognito._user_pools.get(pid)
    if pool:
        _cognito._pool_resource_servers(pool).pop(physical_id, None)


# --- Cognito UserPoolGroup ---

def _cognito_user_pool_group_create(logical_id, props, stack_name):
    pid = props.get("UserPoolId", "")
    pool = _cognito._user_pools.get(pid)
    if not pool:
        raise ValueError(f"UserPool {pid} not found for UserPoolGroup")

    name = props.get("GroupName") or _physical_name(stack_name, logical_id, max_len=128)
    now = _cognito._now_epoch()
    group = {
        "GroupName": name,
        "UserPoolId": pid,
        "Description": props.get("Description", ""),
        "RoleArn": props.get("RoleArn", ""),
        "CreationDate": now,
        "LastModifiedDate": now,
        "_members": [],
    }
    # "The default Precedence value is null" on the resource reference, so a
    # template that does not set it gets a group without one.
    if "Precedence" in props:
        group["Precedence"] = props["Precedence"]
    pool["_groups"][name] = group
    # Ref on this resource type returns the GroupName (matches real AWS —
    # see https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-userpoolgroup.html#aws-resource-cognito-userpoolgroup-return-values).
    return name, {}


def _cognito_user_pool_group_update(physical_id, old_props, new_props, stack_name,
                                    logical_id=None):
    """Update a group in place, keeping its name (what Ref returns) and its
    members. GroupName and UserPoolId changes are replaced in
    ``_update_resource`` before this runs. Description, Precedence and
    RoleArn are what UpdateGroup takes, applied to the record directly since
    the service has no UpdateGroup handler.
    """
    pool = _cognito._user_pools.get(new_props.get("UserPoolId", ""))
    group = pool["_groups"].get(physical_id) if pool else None
    if group is None:
        return _cognito_user_pool_group_create(logical_id or physical_id, new_props, stack_name)

    group["Description"] = new_props.get("Description", "")
    group["RoleArn"] = new_props.get("RoleArn", "")
    if "Precedence" in new_props:
        group["Precedence"] = new_props["Precedence"]
    else:
        group.pop("Precedence", None)
    group["LastModifiedDate"] = _cognito._now_epoch()
    return physical_id, {}


def _cognito_user_pool_group_import(identifier):
    return identifier["GroupName"], {}


def _cognito_user_pool_group_delete(physical_id, props):
    pid = props.get("UserPoolId", "")
    pool = _cognito._user_pools.get(pid)
    if not pool:
        return
    group = pool["_groups"].pop(physical_id, None)
    if not group:
        return
    for username in group.get("_members", []):
        user = pool["_users"].get(username)
        if user and physical_id in user.get("_groups", []):
            user["_groups"].remove(physical_id)


# --- Cognito IdentityPool ---

def _cognito_identity_pool_name(props, stack_name, logical_id):
    return props.get("IdentityPoolName") or _physical_name(stack_name, logical_id, max_len=128)


def _cognito_identity_pool_create(logical_id, props, stack_name):
    name = _cognito_identity_pool_name(props, stack_name, logical_id)
    iid = _cognito._identity_pool_id()
    pool = {
        "IdentityPoolId": iid,
        "IdentityPoolName": name,
        "AllowUnauthenticatedIdentities": props.get("AllowUnauthenticatedIdentities", False),
        "AllowClassicFlow": props.get("AllowClassicFlow", False),
        "SupportedLoginProviders": props.get("SupportedLoginProviders", {}),
        "DeveloperProviderName": props.get("DeveloperProviderName", ""),
        "OpenIdConnectProviderARNs": props.get("OpenIdConnectProviderARNs", []),
        "CognitoIdentityProviders": props.get("CognitoIdentityProviders", []),
        "SamlProviderARNs": props.get("SamlProviderARNs", []),
        "IdentityPoolTags": props.get("IdentityPoolTags", {}),
        "_roles": {},
        "_identities": {},
    }
    _cognito._identity_pools[iid] = pool
    # ListTagsForResource reads the pool's tag store, not the record.
    _cognito._identity_tags[iid] = _tag_map(props.get("IdentityPoolTags"))
    return iid, _cognito_identity_pool_attributes(iid, name)


def _cognito_identity_pool_attributes(iid, name):
    return {"Id": iid, "Name": name}


# UpdateIdentityPool's parameters, with the value a dropped property reverts
# to (the create handler's defaults). CognitoEvents, CognitoStreams and
# PushSync have no field on the record and are not modelled.
_COGNITO_IDENTITY_POOL_UPDATABLE = {
    "AllowUnauthenticatedIdentities": False,
    "AllowClassicFlow": False,
    "SupportedLoginProviders": {},
    "DeveloperProviderName": "",
    "OpenIdConnectProviderARNs": [],
    "CognitoIdentityProviders": [],
    "SamlProviderARNs": [],
    "IdentityPoolTags": {},
}


def _cognito_identity_pool_update(physical_id, old_props, new_props, stack_name,
                                  logical_id=None):
    """Update an identity pool in place through UpdateIdentityPool: no
    AWS::Cognito::IdentityPool property requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-identitypool.html),
    so the pool keeps its generated id, its role mapping, its principal-tag
    mappings and its identities.
    """
    if physical_id not in _cognito._identity_pools:
        raise ValueError(f"AWS::Cognito::IdentityPool {physical_id} no longer exists")
    payload = _declared_or_default(
        old_props, new_props, _COGNITO_IDENTITY_POOL_UPDATABLE
    )
    name = _cognito_identity_pool_name(new_props, stack_name, logical_id or physical_id)
    payload["IdentityPoolId"] = physical_id
    payload["IdentityPoolName"] = name
    status, _, body = _cognito._update_identity_pool(payload)
    if status >= 400:
        raise ValueError(f"AWS::Cognito::IdentityPool update failed: {body!r}")
    _reconcile_tag_map(_cognito._identity_tags.setdefault(physical_id, {}),
                       old_props, new_props, prop="IdentityPoolTags")
    return physical_id, _cognito_identity_pool_attributes(physical_id, name)


def _cognito_identity_pool_import(identifier):
    iid = identifier["Id"]
    return iid, _cognito_identity_pool_attributes(iid, _cognito._identity_pools[iid]["IdentityPoolName"])


def _cognito_identity_pool_delete(physical_id, props):
    _cognito._identity_pools.pop(physical_id, None)
    _cognito._identity_tags.pop(physical_id, None)


# --- Cognito UserPoolDomain ---

def _cognito_user_pool_domain_request(props):
    """The CreateUserPoolDomain / UpdateUserPoolDomain request a template declares."""
    request = {"UserPoolId": props.get("UserPoolId", ""), "Domain": props.get("Domain", "")}
    for key in ("CustomDomainConfig", "Routing"):
        if key in props:
            request[key] = props[key]
    if "ManagedLoginVersion" in props:
        request["ManagedLoginVersion"] = int(props["ManagedLoginVersion"])
    return request


def _cognito_user_pool_domain_attributes(domain):
    _, _, body = _cognito._describe_user_pool_domain({"Domain": domain})
    description = json.loads(body)["DomainDescription"]
    return {"CloudFrontDistribution": description.get("CloudFrontDistribution", "")}


def _cognito_user_pool_domain_create(logical_id, props, stack_name):
    pid = props.get("UserPoolId", "")
    domain = props.get("Domain", "")
    pool = _cognito._user_pools.get(pid)
    if not pool:
        raise ValueError(f"UserPool {pid} not found for UserPoolDomain")
    status, _, body = _cognito._create_user_pool_domain(_cognito_user_pool_domain_request(props))
    if status >= 400:
        raise ValueError(f"AWS::Cognito::UserPoolDomain create failed: {body!r}")
    # Ref returns the domain name.
    return domain, _cognito_user_pool_domain_attributes(domain)


def _cognito_user_pool_domain_update(physical_id, old_props, new_props, stack_name):
    """Apply CustomDomainConfig and ManagedLoginVersion through UpdateUserPoolDomain, which refuses Routing."""
    request = _cognito_user_pool_domain_request(new_props)
    status, _, body = _cognito._update_user_pool_domain(request)
    if status >= 400:
        raise ValueError(f"AWS::Cognito::UserPoolDomain update failed: {body!r}")
    return physical_id, _cognito_user_pool_domain_attributes(request["Domain"])


def _cognito_user_pool_domain_delete(physical_id, props):
    domain = props.get("Domain", "")
    pid = props.get("UserPoolId", "")
    if _cognito._pool_domain_map.get(domain) == pid:
        _cognito._delete_user_pool_domain({"UserPoolId": pid, "Domain": domain})


def _cognito_branding_numbers(settings, defaults):
    """A template's Settings with each string a number or boolean where Cognito's own setting is one,
    as CloudFormation passes a String parameter's "8.0" on as 8.0 and "true" as true."""
    if isinstance(settings, dict) and isinstance(defaults, dict):
        return {k: _cognito_branding_numbers(v, defaults.get(k)) for k, v in settings.items()}
    if not isinstance(settings, str):
        return settings
    if isinstance(defaults, bool):
        return {"true": True, "false": False}.get(settings.lower(), settings)
    if isinstance(defaults, (int, float)):
        try:
            number = float(settings)
        except ValueError:
            return settings
        return number if math.isfinite(number) else settings
    return settings


def _cognito_managed_login_branding_values(props):
    values = {k: props[k] for k in ("Settings", "Assets") if k in props}
    if "Settings" in values:
        values["Settings"] = _cognito_branding_numbers(values["Settings"], _cognito.DEFAULT_SETTINGS)
    if "UseCognitoProvidedValues" in props:
        values["UseCognitoProvidedValues"] = _cfn_bool(props["UseCognitoProvidedValues"])
    return values


def _cognito_managed_login_branding_create(logical_id, props, stack_name):
    """Ref is "{UserPoolId}|{ManagedLoginBrandingId}" and GetAtt
    ManagedLoginBrandingId the id alone, as on AWS."""
    pid = props.get("UserPoolId", "")
    status, _, body = _cognito._create_managed_login_branding({
        "UserPoolId": pid, "ClientId": props.get("ClientId", ""),
        **_cognito_managed_login_branding_values(props),
    })
    if status >= 400:
        raise ValueError(f"AWS::Cognito::ManagedLoginBranding create failed: {body!r}")
    bid = json.loads(body)["ManagedLoginBranding"]["ManagedLoginBrandingId"]
    return f"{pid}|{bid}", {"ManagedLoginBrandingId": bid}


def _cognito_managed_login_branding_update(physical_id, old_props, new_props, stack_name):
    """Update in place; the engine replaces the branding for a new ClientId or UserPoolId."""
    pid, _, bid = physical_id.partition("|")
    status, _, body = _cognito._update_managed_login_branding({
        "UserPoolId": pid, "ManagedLoginBrandingId": bid,
        **_cognito_managed_login_branding_values(new_props),
    })
    if status >= 400:
        raise ValueError(f"AWS::Cognito::ManagedLoginBranding update failed: {body!r}")
    return physical_id, {"ManagedLoginBrandingId": bid}


def _cognito_managed_login_branding_delete(physical_id, props):
    pid, _, bid = physical_id.partition("|")
    _cognito._delete_managed_login_branding({"UserPoolId": pid, "ManagedLoginBrandingId": bid})


def _cognito_cimd_policy_request(props):
    """The template's properties as the API takes them. A CacheDuration left out goes back to the default on an
    update, where UpdateCIMDPolicy would keep it."""
    try:
        duration = int(props.get("CacheDuration", _cognito._CIMD_CACHE_SECONDS[0]))
    except (TypeError, ValueError):
        raise ValueError(f"AWS::Cognito::CIMDPolicy CacheDuration is not an integer: {props['CacheDuration']!r}") from None
    return {
        **{k: props[k] for k in ("UserPoolId", "ClientId", "PolicyName", "URLPatterns") if k in props},
        "CacheDuration": duration,
    }


def _cognito_cimd_policy_checked(action, response):
    status, _, body = response
    if status >= 400:
        raise ValueError(f"AWS::Cognito::CIMDPolicy {action} failed: {body!r}")
    return json.loads(body)["CIMDPolicy"]["CIMDPolicyId"]


def _cognito_cimd_policy_create(logical_id, props, stack_name):
    """Ref is "{UserPoolId}|{CIMDPolicyId}" and GetAtt CIMDPolicyId the id alone, as on AWS."""
    request = _cognito_cimd_policy_request(props)
    pool = _cognito._user_pools.get(request.get("UserPoolId"))
    owner = _cognito._cimd_pattern_owner(pool, request.get("URLPatterns") or []) if pool else None
    if owner:
        raise ValueError(f"CIMD policy {owner} already uses one or more of these URL patterns")
    policy_id = _cognito_cimd_policy_checked("create", _cognito._create_cimd_policy(request))
    return f"{request['UserPoolId']}|{policy_id}", {"CIMDPolicyId": policy_id}


def _cognito_cimd_policy_update(physical_id, old_props, new_props, stack_name):
    """Update in place; the engine replaces the policy for a new UserPoolId."""
    pid, _, policy_id = physical_id.partition("|")
    _cognito_cimd_policy_checked("update", _cognito._update_cimd_policy({
        **_cognito_cimd_policy_request(new_props), "UserPoolId": pid, "CIMDPolicyId": policy_id}))
    return physical_id, {"CIMDPolicyId": policy_id}


def _cognito_cimd_policy_delete(physical_id, props):
    pid, _, policy_id = physical_id.partition("|")
    _cognito._delete_cimd_policy({"UserPoolId": pid, "CIMDPolicyId": policy_id})


# ===========================================================================
# --- ECR resource provisioners ---

def _ecr_cfn_to_api(props):
    """The ``CreateRepository`` members an ``AWS::ECR::Repository`` declares,
    in the API's casing and shapes: the store keeps what the API writes, and
    ``DescribeRepositories`` and ``ListTagsForResource`` answer it verbatim.
    A member the template leaves out takes the API's default."""
    scanning = props.get("ImageScanningConfiguration") or {}
    encryption = props.get("EncryptionConfiguration") or {}
    encryption_config = {"encryptionType": encryption.get("EncryptionType", "AES256")}
    if encryption.get("KmsKey"):
        encryption_config["kmsKey"] = encryption["KmsKey"]
    return {
        "imageTagMutability": props.get("ImageTagMutability", "MUTABLE"),
        "imageScanningConfiguration": {
            "scanOnPush": str(scanning.get("ScanOnPush", False)).lower() == "true",
        },
        "encryptionConfiguration": encryption_config,
        "tags": [{"Key": t["Key"], "Value": t.get("Value", "")}
                 for t in props.get("Tags") or [] if isinstance(t, dict) and "Key" in t],
    }


def _ecr_repo_apply_policies(name, props):
    """Write the lifecycle policy and the repository policy through the ECR
    calls that own them, and remove one the template no longer declares."""
    lifecycle = (props.get("LifecyclePolicy") or {}).get("LifecyclePolicyText")
    if lifecycle:
        _ecr._put_lifecycle_policy({"repositoryName": name, "lifecyclePolicyText": lifecycle})
    else:
        _ecr._lifecycle_policies.pop(name, None)
    policy = props.get("RepositoryPolicyText")
    if policy:
        _ecr._set_repository_policy({
            "repositoryName": name,
            "policyText": policy if isinstance(policy, str) else json.dumps(policy),
        })
    else:
        _ecr._repo_policies.pop(name, None)


def _ecr_repo_create(logical_id, props, stack_name):
    name = props.get("RepositoryName") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=256)
    api = _ecr_cfn_to_api(props)
    if name in _ecr._repositories:
        # The create has always overwritten an existing record; refusing the
        # duplicate is a separate change.
        _ecr._repositories[name].update(api)
    else:
        _ecr._create_repository({"repositoryName": name, **api})
    _ecr_repo_apply_policies(name, props)
    repo = _ecr._repositories[name]
    return name, {"Arn": repo["repositoryArn"], "RepositoryUri": repo["repositoryUri"]}


def _ecr_repo_delete(physical_id, props):
    """Delete through ``DeleteRepository``, which drops the images and both
    policies with the repository and refuses one that still holds images
    unless ``EmptyOnDelete`` is true."""
    if physical_id not in _ecr._repositories:
        return
    status, _, body = _ecr._delete_repository({
        "repositoryName": physical_id,
        "force": str(props.get("EmptyOnDelete", False)).lower() == "true",
    })
    if status >= 400:
        raise ValueError(json.loads(body).get("message", body))


def _ecr_call(handler, data):
    status, _, body = handler(data)
    if status >= 400:
        raise ValueError(json.loads(body).get("message", body))
    return json.loads(body)


_ECR_PTC_PROPS = {
    "EcrRepositoryPrefix": "ecrRepositoryPrefix", "UpstreamRegistryUrl": "upstreamRegistryUrl",
    "CredentialArn": "credentialArn", "CustomRoleArn": "customRoleArn",
    "UpstreamRegistry": "upstreamRegistry", "UpstreamRepositoryPrefix": "upstreamRepositoryPrefix",
}


def _ecr_ptc_rule_create(logical_id, props, stack_name):
    data = {api: props[cfn] for cfn, api in _ECR_PTC_PROPS.items() if props.get(cfn) is not None}
    rule = _ecr_call(_ecr._create_pull_through_cache_rule, data)
    return rule["ecrRepositoryPrefix"], {}


def _ecr_ptc_rule_delete(physical_id, props):
    if physical_id in _ecr._ptc_rules:
        _ecr_call(_ecr._delete_pull_through_cache_rule, {"ecrRepositoryPrefix": physical_id})


def _ecr_rct_to_api(props):
    data = {"prefix": props.get("Prefix"), "appliedFor": props.get("AppliedFor")}
    for cfn, api in (("Description", "description"), ("ImageTagMutability", "imageTagMutability"),
                     ("LifecyclePolicy", "lifecyclePolicy"), ("RepositoryPolicy", "repositoryPolicy"),
                     ("CustomRoleArn", "customRoleArn")):
        if props.get(cfn) is not None:
            value = props[cfn]
            data[api] = value if isinstance(value, str) or cfn not in ("LifecyclePolicy", "RepositoryPolicy") \
                else json.dumps(value)
    encryption = props.get("EncryptionConfiguration")
    if encryption:
        data["encryptionConfiguration"] = {"encryptionType": encryption.get("EncryptionType"),
                                           **({"kmsKey": encryption["KmsKey"]} if encryption.get("KmsKey") else {})}
    filters = props.get("ImageTagMutabilityExclusionFilters")
    if filters:
        data["imageTagMutabilityExclusionFilters"] = [
            {"filterType": f.get("ImageTagMutabilityExclusionFilterType"),
             "filter": f.get("ImageTagMutabilityExclusionFilterValue")} for f in filters]
    if props.get("ResourceTags") is not None:
        data["resourceTags"] = [{"Key": t.get("Key"), "Value": t.get("Value", "")} for t in props["ResourceTags"]]
    return data


def _ecr_rct_attrs(template):
    def iso(epoch):
        return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(epoch))
    return template["prefix"], {"CreatedAt": iso(template["createdAt"]), "UpdatedAt": iso(template["updatedAt"])}


def _ecr_rct_create(logical_id, props, stack_name):
    return _ecr_rct_attrs(_ecr_call(_ecr._create_creation_template, _ecr_rct_to_api(props))
                          ["repositoryCreationTemplate"])


def _ecr_rct_update(physical_id, old_props, new_props, stack_name):
    template = _ecr._creation_templates.get(physical_id)
    if template is None:
        return _ecr_rct_create(None, new_props, stack_name)
    kept = dict(template)
    for key in _ecr._RCT_SETTINGS:
        if key != "appliedFor":
            template.pop(key, None)
    try:
        answer = _ecr_call(_ecr._update_creation_template, _ecr_rct_to_api(new_props))
    except ValueError:
        template.clear()
        template.update(kept)
        raise
    return _ecr_rct_attrs(answer["repositoryCreationTemplate"])


def _ecr_rct_delete(physical_id, props):
    if physical_id in _ecr._creation_templates:
        _ecr_call(_ecr._delete_creation_template, {"prefix": physical_id})


def _ecr_registry_policy_text(props):
    policy = props.get("PolicyText")
    return policy if isinstance(policy, str) else json.dumps(policy)


def _ecr_registry_policy_create(logical_id, props, stack_name):
    registry = _ecr_call(_ecr._put_registry_policy, {"policyText": _ecr_registry_policy_text(props)})
    return registry["registryId"], {"RegistryId": registry["registryId"]}


def _ecr_registry_policy_update(physical_id, old_props, new_props, stack_name):
    return _ecr_registry_policy_create(None, new_props, stack_name)


def _ecr_registry_policy_delete(physical_id, props):
    if _ecr._registry_policies.get(_ecr._REGISTRY_POLICY_KEY) is not None:
        _ecr_call(_ecr._delete_registry_policy, {})


# --- CodeBuild Project provisioner ---

def _codebuild_cfn_to_api(value):
    """Spell a Source, Artifacts or Environment property the way the CodeBuild
    API does. The template PascalCases the API's camelCase members (Type,
    Image, EnvironmentVariables, ...) and calls the inline build spec BuildSpec
    where the API has ``buildspec``; the build runner reads the API names.
    """
    value = _pascal_to_camel(value)
    if isinstance(value, dict) and "buildSpec" in value:
        value["buildspec"] = value.pop("buildSpec")
    return value


def _codebuild_project_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=255)
    
    # Pre-check for duplicates to raise exception (not just return error response)
    if name in _codebuild._projects:
        raise ValueError(f"CodeBuild project already exists: {name}")
    
    data = {
        "name": name,
        "description": props.get("Description", ""),
        "source": _codebuild_cfn_to_api(props.get("Source", {"type": "NO_SOURCE"})),
        "sourceVersion": props.get("SourceVersion", ""),
        "artifacts": _codebuild_cfn_to_api(props.get("Artifacts", {"type": "NO_ARTIFACTS"})),
        "environment": _codebuild_cfn_to_api(props.get("Environment", {
            "type": "LINUX_CONTAINER",
            "image": "aws/codebuild/standard:7.0",
            "computeType": "BUILD_GENERAL1_SMALL",
        })),
        "serviceRole": props.get("ServiceRole", f"arn:aws:iam::{get_account_id()}:role/codebuild-role"),
        "timeoutInMinutes": int(props.get("TimeoutInMinutes", 60)),
        "tags": [{"key": t["Key"], "value": t["Value"]} for t in props.get("Tags", [])],
        "encryptionKey": props.get("EncryptionKey", f"arn:aws:kms:{get_region()}:{get_account_id()}:alias/aws/codebuild"),
    }
    _codebuild._create_project(data)
    arn = _codebuild._project_arn(name)
    return name, {"Arn": arn}


def _codedeploy_application_create(logical_id, props, stack_name):
    name = props.get("ApplicationName") or _physical_name(stack_name, logical_id, max_len=100)
    _codedeploy.create_application(name, props.get("ComputePlatform") or "Server")
    return name, {}


def _codedeploy_application_update(physical_id, old_props, new_props, stack_name):
    return physical_id, {}


def _codedeploy_application_delete(physical_id, props):
    _codedeploy.delete_application(physical_id)


def _codedeploy_group_create(logical_id, props, stack_name):
    name = props.get("DeploymentGroupName") or _physical_name(stack_name, logical_id, max_len=100)
    if name in (_codedeploy._groups.get(props.get("ApplicationName", "")) or {}):
        raise ValueError(f"Deployment group {name} already exists")
    _codedeploy.put_deployment_group(props.get("ApplicationName", ""), name, props)
    return name, {}


def _codedeploy_group_update(physical_id, old_props, new_props, stack_name):
    app = new_props.get("ApplicationName", "")
    current = (_codedeploy._groups.get(app) or {}).get(physical_id)
    _codedeploy.put_deployment_group(app, physical_id, new_props,
                                     group_id=current["deploymentGroupId"] if current else None)
    return physical_id, {}


def _codedeploy_group_delete(physical_id, props):
    _codedeploy.delete_deployment_group(props.get("ApplicationName", ""), physical_id)


def _codebuild_project_delete(physical_id, props):
    _codebuild._projects.pop(physical_id, None)


# --- IAM ManagedPolicy provisioner ---

def _iam_managed_policy_create(logical_id, props, stack_name):
    name = props.get("ManagedPolicyName") or _physical_name(stack_name, logical_id, max_len=128)
    path = props.get("Path", "/")
    arn = f"arn:aws:iam::{get_account_id()}:policy{path}{name}"
    record = _iam.store_policy(arn, name, path, props.get("PolicyDocument", {}),
                               description=props.get("Description", ""))
    _attach_policy_to_entities(arn, props)
    # The eight attributes AWS::IAM::ManagedPolicy documents. Attachments are
    # counted after _attach_policy_to_entities has run, so AttachmentCount
    # reflects the Roles / Users / Groups this same resource named.
    return arn, {
        "PolicyArn": arn,
        "PolicyId": record["PolicyId"],
        "AttachmentCount": record["AttachmentCount"],
        "PermissionsBoundaryUsageCount": 0,
        "DefaultVersionId": record["DefaultVersionId"],
        "IsAttachable": record["IsAttachable"],
        "CreateDate": record["CreateDate"],
        "UpdateDate": record["UpdateDate"],
    }


_IAM_POLICY_VERSION_LIMIT = 5


def _iam_managed_policy_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Apply a policy change the way CloudFormation does: a new PolicyDocument
    becomes a new default policy version (pruning the oldest non-default
    version at the five-version cap first, like the CFN handler), and the
    Roles / Users / Groups lists reconcile through attach/detach. The
    create-only properties (ManagedPolicyName, Path, Description) replace the
    policy in ``_update_resource`` before this runs."""
    record = _iam._policies.get(physical_id)
    if record is None:
        return _iam_managed_policy_create(logical_id or physical_id, new_props, stack_name)

    if new_props.get("PolicyDocument") != old_props.get("PolicyDocument"):
        _iam_policy_set_document(
            physical_id, record, new_props.get("PolicyDocument", {}), "AWS::IAM::ManagedPolicy"
        )
    _iam_policy_reconcile_entities(physical_id, old_props, new_props)

    return physical_id, {
        "PolicyArn": physical_id,
        "PolicyId": record["PolicyId"],
        "AttachmentCount": record["AttachmentCount"],
        "PermissionsBoundaryUsageCount": 0,
        "DefaultVersionId": record["DefaultVersionId"],
        "IsAttachable": record["IsAttachable"],
        "CreateDate": record["CreateDate"],
        "UpdateDate": record["UpdateDate"],
    }


def _iam_managed_policy_delete(physical_id, props):
    _iam_policy_remove(physical_id, props)


# --- KMS resource provisioners ---

# AWS::KMS::Key refuses to update four properties in place: "If you change the
# value of the KeySpec, KeyUsage, Origin, or MultiRegion properties of an
# existing KMS key, the update request fails, regardless of the value of the
# UpdateReplacePolicy attribute." Defaults matter here — omitting KeyUsage and
# spelling out ENCRYPT_DECRYPT are the same key, not a change.
_KMS_IMMUTABLE_PROPS = {
    "KeySpec": "SYMMETRIC_DEFAULT",
    "KeyUsage": "ENCRYPT_DECRYPT",
    "Origin": "AWS_KMS",
    "MultiRegion": False,
}


def _kms_tags(props):
    """CloudFormation tags are {Key, Value}; the KMS API stores {TagKey, TagValue}."""
    return [
        {"TagKey": t.get("Key", ""), "TagValue": t.get("Value", "")}
        for t in (props.get("Tags") or [])
    ]


def _kms_create_key_payload(props):
    """Translate AWS::KMS::Key template properties into a CreateKey request.

    CloudFormation spells the policy ``KeyPolicy`` and accepts it as a JSON
    object; CreateKey takes a ``Policy`` string. The rest share their names.
    """
    payload = {
        "KeySpec": props.get(
            "KeySpec", props.get("CustomerMasterKeySpec", "SYMMETRIC_DEFAULT")
        ),
        "KeyUsage": props.get("KeyUsage", "ENCRYPT_DECRYPT"),
        "Description": props.get("Description", ""),
        "Tags": _kms_tags(props),
    }
    policy = props.get("KeyPolicy")
    if policy is not None:
        payload["Policy"] = policy if isinstance(policy, str) else json.dumps(policy)
    if props.get("Origin"):
        payload["Origin"] = props["Origin"]
    if props.get("MultiRegion"):
        payload["MultiRegion"] = True
    return payload


def _kms_apply_key_props(rec, props):
    """Apply the template properties CreateKey has no parameter for."""
    # "When Enabled is true, the key state of the KMS key is Enabled. When
    # Enabled is false, the key state of the KMS key is Disabled. The default
    # value is true." A key already scheduled for deletion is left alone.
    if rec.get("KeyState") != "PendingDeletion":
        if props.get("Enabled") is False:
            rec["Enabled"] = False
            rec["KeyState"] = "Disabled"
        else:
            rec["Enabled"] = True
            rec["KeyState"] = "Enabled"
    # "By default, automatic key rotation is not enabled." The rotation period
    # defaults to 365 days.
    if props.get("EnableKeyRotation"):
        rec["KeyRotationEnabled"] = True
        rec["RotationPeriodInDays"] = props.get("RotationPeriodInDays", 365)
    else:
        rec["KeyRotationEnabled"] = False


def _kms_key_create(logical_id, props, stack_name):
    status, _headers, body = _kms._create_key(_kms_create_key_payload(props))
    if status != 200:
        # Fail the stack rather than provisioning a key of a different type than
        # the template asked for — a silently symmetric key only surfaces later,
        # as an UnsupportedOperationException from Sign.
        raise Exception(
            f"AWS::KMS::Key {logical_id}: {json.loads(body).get('message')}"
        )
    rec = _kms._resolve_key(json.loads(body)["KeyMetadata"]["KeyId"])
    _kms_apply_key_props(rec, props)
    return rec["KeyId"], _kms_key_attrs(rec)


def _kms_key_attrs(rec):
    return {"Arn": rec["Arn"], "KeyId": rec["KeyId"]}


def _kms_key_update(physical_id, old_props, new_props, stack_name):
    rec = _kms._resolve_key(physical_id)
    if not rec:
        # The key went away outside CloudFormation; provision a replacement
        # rather than failing the stack update.
        return _kms_key_create(physical_id, new_props, stack_name)

    for prop, default in _KMS_IMMUTABLE_PROPS.items():
        if old_props.get(prop, default) != new_props.get(prop, default):
            raise Exception(
                f"AWS::KMS::Key {physical_id}: {prop} cannot be changed after "
                "the KMS key is created"
            )

    rec["Description"] = new_props.get("Description", "")
    policy = new_props.get("KeyPolicy")
    if policy is not None:
        rec["Policy"] = policy if isinstance(policy, str) else json.dumps(policy)
    rec["Tags"] = _kms_tags(new_props)
    _kms_apply_key_props(rec, new_props)
    return physical_id, _kms_key_attrs(rec)


def _kms_key_import(identifier):
    rec = _kms._keys[identifier["KeyId"]]
    return rec["KeyId"], _kms_key_attrs(rec)


def _kms_key_delete(physical_id, props):
    # "When you remove a KMS key from a CloudFormation stack, AWS KMS schedules
    # the KMS key for deletion and starts the mandatory waiting period." The key
    # stays resolvable in PendingDeletion state, where cryptographic operations
    # correctly fail, instead of vanishing.
    if _kms._resolve_key(physical_id):
        _kms._schedule_key_deletion({
            "KeyId": physical_id,
            "PendingWindowInDays": props.get("PendingWindowInDays", 30),
        })


_KMS_ALIAS_NAME = re.compile(r"^alias/[a-zA-Z0-9:/_-]{1,250}$")


def _kms_alias_target(target_key):
    rec = _kms._resolve_key(target_key)
    return rec["KeyId"] if rec else target_key


def _kms_alias_name(props, stack_name, logical_id):
    return props.get("AliasName") or f"alias/{stack_name}-{logical_id}"


def _kms_alias_create(logical_id, props, stack_name):
    alias_name = _kms_alias_name(props, stack_name, logical_id)
    if not _KMS_ALIAS_NAME.match(alias_name) or alias_name.startswith("alias/aws/"):
        # The constraints the resource reference states: the alias/ prefix,
        # alphanumerics plus :/_- up to 256 characters, and alias/aws/
        # reserved for AWS managed keys.
        raise ValueError(
            f"AWS::KMS::Alias AliasName {alias_name!r} must begin with alias/, "
            "contain only alphanumerics, :, /, _ and -, and must not begin "
            "with the reserved alias/aws/ prefix")
    target_key = props.get("TargetKeyId", "")
    if not target_key:
        raise ValueError("AWS::KMS::Alias requires TargetKeyId")
    _kms._aliases[_kms._alias_arn(alias_name)] = _kms_alias_target(target_key)
    _kms._stamp_alias(_kms._alias_arn(alias_name), created=True)
    return alias_name, {}


def _kms_alias_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an alias in place: TargetKeyId is No interruption on the
    resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-kms-alias.html),
    so a changed target re-points the alias under its name (what Ref
    returns), as UpdateAlias does. AliasName requires replacement: the new
    alias is created before the old one is removed."""
    current = physical_id if _kms._alias_arn(physical_id) in _kms._aliases else None
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        _kms_alias_name(new_props, stack_name, logical_id or physical_id), current,
        _kms_alias_create, _kms_alias_delete,
    )
    if replaced is not None:
        return replaced
    target_key = new_props.get("TargetKeyId", "")
    if not target_key:
        raise ValueError("AWS::KMS::Alias requires TargetKeyId")
    _kms._aliases[_kms._alias_arn(physical_id)] = _kms_alias_target(target_key)
    _kms._stamp_alias(_kms._alias_arn(physical_id), created=False)
    return physical_id, {}


def _kms_alias_import(identifier):
    return identifier["AliasName"], {}


def _kms_alias_delete(physical_id, props):
    _kms._aliases.pop(_kms._alias_arn(physical_id), None)
    _kms._alias_dates.pop(_kms._alias_arn(physical_id), None)


# --- EC2 resource provisioners ---

def _ec2_apply_tags(physical_id, props, old_props=None):
    """The template's tags into the EC2 tag store; tags from CreateTags stay."""
    tags = list(_ec2._tags.get(physical_id) or [])
    _reconcile_tag_list(tags, old_props or {}, props)
    if tags:
        _ec2._tags[physical_id] = tags
    else:
        _ec2._tags.pop(physical_id, None)


def _ec2_vpc_dns_attributes(vpc, props, reset_absent=False):
    """The DNS attributes onto the record; on update a removed one goes back to its default."""
    for prop in ("EnableDnsSupport", "EnableDnsHostnames"):
        if prop in props:
            vpc[prop] = _cfn_bool(props[prop])
        elif reset_absent:
            vpc.pop(prop, None)


def _ec2_vpc_attributes(vpc):
    """The Fn::GetAtt values aws-resource-ec2-vpc lists, read from the same record DescribeVpcs renders."""
    return {
        "VpcId": vpc["VpcId"],
        "CidrBlock": vpc["CidrBlock"],
        "CidrBlockAssociations": [a["AssociationId"] for a in _ec2._vpc_cidr_associations(vpc)
                                  if a["State"] != "disassociated"],
        # DescribeVpcs renders no IPv6 association set: no IPv6 CIDR block is modelled.
        "Ipv6CidrBlocks": [],
        "DefaultSecurityGroup": vpc.get("DefaultSecurityGroupId", ""),
        "DefaultNetworkAcl": vpc.get("DefaultNetworkAclId", ""),
    }


def _ec2_vpc_create(logical_id, props, stack_name):
    import random
    import string
    cidr = props.get("CidrBlock", "10.0.0.0/16")
    vpc_id = _ec2._new_vpc_id()
    # Create per-VPC default resources (same as _create_vpc)
    acl_id = "acl-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _ec2._network_acls[acl_id] = {
        "NetworkAclId": acl_id, "VpcId": vpc_id, "IsDefault": True,
        "Entries": [
            {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": False, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": False, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 100, "Protocol": "-1", "RuleAction": "allow", "Egress": True, "CidrBlock": "0.0.0.0/0"},
            {"RuleNumber": 32767, "Protocol": "-1", "RuleAction": "deny", "Egress": True, "CidrBlock": "0.0.0.0/0"},
        ],
        "Associations": [], "Tags": [], "OwnerId": get_account_id(),
    }
    rtb_id = "rtb-" + "".join(random.choices(string.hexdigits[:16], k=17))
    rtb_assoc_id = "rtbassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _ec2._route_tables[rtb_id] = {
        "RouteTableId": rtb_id, "VpcId": vpc_id, "OwnerId": get_account_id(),
        "Routes": [{"DestinationCidrBlock": cidr, "GatewayId": "local", "State": "active", "Origin": "CreateRouteTable"}],
        "Associations": [{"RouteTableAssociationId": rtb_assoc_id, "RouteTableId": rtb_id, "Main": True,
                          "AssociationState": {"State": "associated"}}],
    }
    sg_id = _ec2._new_sg_id()
    _ec2._security_groups[sg_id] = {
        "GroupId": sg_id, "GroupName": "default", "Description": "default VPC security group",
        "VpcId": vpc_id, "OwnerId": get_account_id(), "IpPermissions": [],
        "IpPermissionsEgress": [{"IpProtocol": "-1", "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
             "Ipv6Ranges": [], "PrefixListIds": [], "UserIdGroupPairs": []}],
    }
    _ec2._vpcs[vpc_id] = {
        "VpcId": vpc_id, "CidrBlock": cidr, "State": "available", "IsDefault": False,
        "DhcpOptionsId": "dopt-00000001", "InstanceTenancy": props.get("InstanceTenancy", "default"),
        "OwnerId": get_account_id(), "DefaultNetworkAclId": acl_id,
        "DefaultSecurityGroupId": sg_id, "MainRouteTableId": rtb_id,
    }
    _ec2_vpc_dns_attributes(_ec2._vpcs[vpc_id], props)
    _ec2_apply_tags(vpc_id, props)
    return vpc_id, _ec2_vpc_attributes(_ec2._vpcs[vpc_id])


# Replacement beside CidrBlock (aws-resource-ec2-vpc); not on the record.
_EC2_VPC_CREATE_ONLY = ("Ipv4IpamPoolId", "Ipv4NetmaskLength", "VpcEncryptionControl")


def _ec2_vpc_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a VPC in place (aws-resource-ec2-vpc)."""
    vpc = _ec2._vpcs.get(physical_id)
    tenancy = new_props.get("InstanceTenancy", "default")
    # "Updating InstanceTenancy from default to dedicated requires replacement."
    replaces_tenancy = (
        old_props.get("InstanceTenancy", "default") == "default"
        and tenancy == "dedicated"
    )
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (new_props.get("CidrBlock", "10.0.0.0/16"), replaces_tenancy,
         *(new_props.get(p) for p in _EC2_VPC_CREATE_ONLY)),
        (vpc["CidrBlock"], False, *(old_props.get(p) for p in _EC2_VPC_CREATE_ONLY))
        if vpc else None,
        _ec2_vpc_create, _ec2_vpc_delete,
    )
    if replaced is not None:
        return replaced
    vpc["InstanceTenancy"] = tenancy
    _ec2_vpc_dns_attributes(vpc, new_props, reset_absent=True)
    _ec2_apply_tags(physical_id, new_props, old_props)
    return physical_id, _ec2_vpc_attributes(vpc)


def _ec2_vpc_delete(physical_id, props):
    # DeleteVpc takes the default children and refuses with DependencyViolation.
    children = [
        child_id
        for store in (_ec2._security_groups, _ec2._route_tables, _ec2._network_acls)
        for child_id, child in store.items()
        if child.get("VpcId") == physical_id
    ]
    status, _headers, body = _ec2._delete_vpc({"VpcId": [physical_id]})
    if status >= 400 and b"InvalidVpcID.NotFound" not in body:
        raise ValueError(f"AWS::EC2::VPC delete failed: {body!r}")
    for child_id in children:
        _ec2._tags.pop(child_id, None)
    _ec2._tags.pop(physical_id, None)


def _ec2_vpc_endpoint_attributes(endpoint):
    return {
        "CreationTimestamp": endpoint["CreationTimestamp"],
        "DnsEntries": endpoint.get("DnsEntries", []),
        "Id": endpoint["VpcEndpointId"],
        "NetworkInterfaceIds": endpoint.get("NetworkInterfaceIds", []),
    }


def _ec2_vpc_endpoint_create(logical_id, props, stack_name):
    _ec2._ensure_defaults_initialized()
    endpoint_id = "vpce-" + "".join(random.choices(string.hexdigits[:16], k=17))
    endpoint = {
        "VpcEndpointId": endpoint_id,
        "VpcEndpointType": props.get("VpcEndpointType", "Gateway"),
        "VpcId": props.get("VpcId", _ec2._DEFAULT_VPC_ID),
        "ServiceName": props.get("ServiceName", ""),
        "State": "available",
        "RouteTableIds": list(props.get("RouteTableIds", [])),
        "SubnetIds": list(props.get("SubnetIds", [])),
        "SecurityGroupIds": list(props.get("SecurityGroupIds", [])),
        "NetworkInterfaceIds": [],
        "DnsEntries": [],
        "PrivateDnsEnabled": props.get("PrivateDnsEnabled", False),
        "PolicyDocument": props.get("PolicyDocument"),
        "OwnerId": get_account_id(),
        "CreationTimestamp": now_iso(),
    }
    _ec2._vpc_endpoints[endpoint_id] = endpoint
    tags = [
        {"Key": tag.get("Key", ""), "Value": tag.get("Value", "")}
        for tag in props.get("Tags", [])
    ]
    if tags:
        _ec2._tags[endpoint_id] = tags
    return endpoint_id, _ec2_vpc_endpoint_attributes(endpoint)


def _ec2_vpc_endpoint_update(physical_id, old_props, new_props, stack_name):
    _ec2._ensure_defaults_initialized()
    endpoint = _ec2._vpc_endpoints.get(physical_id)
    if not endpoint:
        return _ec2_vpc_endpoint_create(physical_id, new_props, stack_name)
    endpoint.update({
        "VpcEndpointType": new_props.get("VpcEndpointType", "Gateway"),
        "VpcId": new_props.get("VpcId", _ec2._DEFAULT_VPC_ID),
        "ServiceName": new_props.get("ServiceName", ""),
        "RouteTableIds": list(new_props.get("RouteTableIds", [])),
        "SubnetIds": list(new_props.get("SubnetIds", [])),
        "SecurityGroupIds": list(new_props.get("SecurityGroupIds", [])),
        "PrivateDnsEnabled": new_props.get("PrivateDnsEnabled", False),
        "PolicyDocument": new_props.get("PolicyDocument"),
    })
    tags = [
        {"Key": tag.get("Key", ""), "Value": tag.get("Value", "")}
        for tag in new_props.get("Tags", [])
    ]
    if tags:
        _ec2._tags[physical_id] = tags
    else:
        _ec2._tags.pop(physical_id, None)
    return physical_id, _ec2_vpc_endpoint_attributes(endpoint)


def _ec2_vpc_endpoint_delete(physical_id, props):
    _ec2._vpc_endpoints.pop(physical_id, None)
    _ec2._tags.pop(physical_id, None)


# Replacement beside VpcId, CidrBlock and the zone (aws-resource-ec2-subnet); not on the record.
_EC2_SUBNET_CREATE_ONLY = (
    "Ipv4IpamPoolId", "Ipv4NetmaskLength", "Ipv6IpamPoolId", "Ipv6Native",
    "Ipv6NetmaskLength", "OutpostArn",
)


def _ec2_subnet_zone(props):
    """The zone name from AvailabilityZone or AvailabilityZoneId."""
    if props.get("AvailabilityZone"):
        return props["AvailabilityZone"]
    if props.get("AvailabilityZoneId"):
        zone = _ec2._zone_name_for_az_id(props["AvailabilityZoneId"])
        if zone:
            return zone
    return f"{get_region()}a"


def _ec2_subnet_attributes(subnet, props):
    """The DNS attributes the template sets onto the record; a removed one stays."""
    if _cfn_bool(props.get("EnableDns64", False)) and not (
            props.get("Ipv6CidrBlock") or props.get("Ipv6IpamPoolId")):
        raise ValueError("Invalid request provided: Property Ipv6CidrBlock or "
                         "Ipv6IpamPoolId cannot be empty.")
    if "EnableDns64" in props:
        subnet["EnableDns64"] = _cfn_bool(props["EnableDns64"])
    options = props.get("PrivateDnsNameOptionsOnLaunch")
    if isinstance(options, dict):
        current = dict(_ec2._subnet_dns_name_options(subnet))
        if "HostnameType" in options:
            current["HostnameType"] = options["HostnameType"]
        for member in ("EnableResourceNameDnsARecord", "EnableResourceNameDnsAAAARecord"):
            if member in options:
                current[member] = _cfn_bool(options[member])
        subnet["PrivateDnsNameOptionsOnLaunch"] = current


def _ec2_subnet_create(logical_id, props, stack_name):
    vpc_id = props.get("VpcId", "")
    cidr = props.get("CidrBlock", "10.0.1.0/24")
    az = _ec2_subnet_zone(props)
    subnet_id = _ec2._new_subnet_id()
    _ec2._subnets[subnet_id] = {
        "SubnetId": subnet_id,
        "VpcId": vpc_id,
        "CidrBlock": cidr,
        "AvailabilityZone": az,
        "AvailabilityZoneId": _ec2._az_id_for_zone_name(az),
        "State": "available",
        "AvailableIpAddressCount": 251,
        "DefaultForAz": False,
        "MapPublicIpOnLaunch": _cfn_bool(props.get("MapPublicIpOnLaunch", False)),
        "OwnerId": get_account_id(),
    }
    try:
        _ec2_subnet_attributes(_ec2._subnets[subnet_id], props)
    except ValueError:
        _ec2._subnets.pop(subnet_id, None)
        raise
    _ec2_apply_tags(subnet_id, props)
    return subnet_id, {"SubnetId": subnet_id, "AvailabilityZone": az}


def _ec2_subnet_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a subnet in place (aws-resource-ec2-subnet)."""
    subnet = _ec2._subnets.get(physical_id)
    key = (new_props.get("VpcId", ""),
           new_props.get("CidrBlock", "10.0.1.0/24"),
           _ec2_subnet_zone(new_props),
           *(new_props.get(p) for p in _EC2_SUBNET_CREATE_ONLY))
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        key,
        (subnet["VpcId"], subnet["CidrBlock"], subnet["AvailabilityZone"],
         *(old_props.get(p) for p in _EC2_SUBNET_CREATE_ONLY))
        if subnet else None,
        _ec2_subnet_create, _ec2_subnet_delete,
    )
    if replaced is not None:
        return replaced
    _ec2_subnet_attributes(subnet, new_props)
    if "MapPublicIpOnLaunch" in new_props:
        subnet["MapPublicIpOnLaunch"] = _cfn_bool(new_props["MapPublicIpOnLaunch"])
    _ec2_apply_tags(physical_id, new_props, old_props)
    return physical_id, {"SubnetId": physical_id,
                         "AvailabilityZone": subnet["AvailabilityZone"]}


def _ec2_subnet_delete(physical_id, props):
    _ec2._subnets.pop(physical_id, None)
    _ec2._tags.pop(physical_id, None)


def _ec2_sg_create(logical_id, props, stack_name):
    _ec2._ensure_defaults_initialized()
    name = props.get("GroupName", f"{stack_name}-{logical_id}")
    desc = props.get("GroupDescription", name)
    vpc_id = props.get("VpcId", _ec2._DEFAULT_VPC_ID)
    sg_id = _ec2._new_sg_id()
    _ec2._security_groups[sg_id] = {
        "GroupId": sg_id,
        "GroupName": name,
        "Description": desc,
        "VpcId": vpc_id,
        "OwnerId": get_account_id(),
        "IpPermissions": _ec2_sg_permissions(props.get("SecurityGroupIngress")),
        "IpPermissionsEgress": _ec2_sg_egress_permissions(props.get("SecurityGroupEgress")),
    }
    _ec2_apply_tags(sg_id, props)
    arn = f"arn:aws:ec2:{get_region()}:{get_account_id()}:security-group/{sg_id}"
    return sg_id, {"GroupId": sg_id, "VpcId": vpc_id, "Arn": arn}


def _ec2_sg_permissions(rules):
    """A template's ingress or egress rules in the EC2 store's shape."""
    permissions = []
    for rule in (rules or []):
        if not isinstance(rule, dict):
            continue
        perm = {
            "IpProtocol": rule.get("IpProtocol", "tcp"),
            "IpRanges": [],
            "Ipv6Ranges": [],
            "PrefixListIds": [],
            "UserIdGroupPairs": [],
        }
        if "FromPort" in rule and not _ec2._ignores_ports(perm["IpProtocol"]):
            perm["FromPort"] = int(rule["FromPort"])
        if "ToPort" in rule and not _ec2._ignores_ports(perm["IpProtocol"]):
            perm["ToPort"] = int(rule["ToPort"])
        described = {"Description": rule["Description"]} if rule.get("Description") else {}
        if "CidrIp" in rule:
            perm["IpRanges"].append({"CidrIp": rule["CidrIp"], **described})
        if "CidrIpv6" in rule:
            perm["Ipv6Ranges"].append({"CidrIpv6": rule["CidrIpv6"], **described})
        prefix_list = rule.get("SourcePrefixListId") or rule.get("DestinationPrefixListId")
        if prefix_list:
            perm["PrefixListIds"].append({"PrefixListId": prefix_list, **described})
        group_id = rule.get("SourceSecurityGroupId") or rule.get("DestinationSecurityGroupId")
        group_name = rule.get("SourceSecurityGroupName")
        if group_id or group_name:
            pair = {"GroupId": group_id} if group_id else {"GroupName": group_name}
            if group_id and group_name:
                pair["GroupName"] = group_name
            if rule.get("SourceSecurityGroupOwnerId"):
                pair["UserId"] = str(rule["SourceSecurityGroupOwnerId"])
            perm["UserIdGroupPairs"].append({**pair, **described})
        permissions.append(perm)
    return permissions


def _ec2_sg_egress_permissions(rules):
    """The template's egress rules, or allow-all when it declares none."""
    return _ec2_sg_permissions(rules) or [
        {"IpProtocol": "-1", "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
         "Ipv6Ranges": [], "PrefixListIds": [], "UserIdGroupPairs": []},
    ]


def _ec2_sg_reconcile(store, old_perms, new_perms):
    """Swap the template's old rules for its new ones; rules authorized outside it stay."""
    if old_perms == new_perms:
        return

    def key(perm):
        return json.dumps(_ec2._rule_match_form(perm), sort_keys=True)

    keys = {key(p) for p in old_perms} | {key(p) for p in new_perms}
    store[:] = [p for p in store if key(p) not in keys] + new_perms


def _ec2_sg_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a security group in place (aws-resource-ec2-securitygroup)."""
    _ec2._ensure_defaults_initialized()
    group = _ec2._security_groups.get(physical_id)
    name = new_props.get("GroupName", f"{stack_name}-{logical_id or physical_id}")
    key = (name,
           new_props.get("GroupDescription", name),
           new_props.get("VpcId", _ec2._DEFAULT_VPC_ID))
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        key,
        (group["GroupName"], group["Description"], group["VpcId"]) if group else None,
        _ec2_sg_create, _ec2_sg_delete,
    )
    if replaced is not None:
        return replaced
    _ec2_sg_reconcile(group.setdefault("IpPermissions", []),
                      _ec2_sg_permissions(old_props.get("SecurityGroupIngress")),
                      _ec2_sg_permissions(new_props.get("SecurityGroupIngress")))
    if old_props.get("SecurityGroupEgress") != new_props.get("SecurityGroupEgress"):
        # A dropped egress declaration does not bring allow-all back.
        _ec2_sg_reconcile(group.setdefault("IpPermissionsEgress", []),
                          _ec2_sg_egress_permissions(old_props.get("SecurityGroupEgress")),
                          _ec2_sg_permissions(new_props.get("SecurityGroupEgress")))
    _ec2_apply_tags(physical_id, new_props, old_props)
    arn = f"arn:aws:ec2:{get_region()}:{get_account_id()}:security-group/{physical_id}"
    return physical_id, {"GroupId": physical_id, "VpcId": group["VpcId"], "Arn": arn}


def _ec2_sg_delete(physical_id, props):
    _ec2._security_groups.pop(physical_id, None)
    _ec2._tags.pop(physical_id, None)


def _ec2_sg_id_by_name(name):
    """A default-VPC group named in GroupName or SourceSecurityGroupName (aws-resource-ec2-securitygroupingress)."""
    vpc_id = _ec2._DEFAULT_VPC_ID
    group_id = next((g["GroupId"] for g in _ec2._security_groups.values()
                     if g.get("GroupName") == name and g.get("VpcId") == vpc_id), None)
    if group_id is None:
        raise ValueError(f"InvalidGroup.NotFound: The security group '{name}' does not exist in default VPC '{vpc_id}'")
    return group_id


def _ec2_sg_rule_group(props):
    """The security group a standalone rule belongs to."""
    _ec2._ensure_defaults_initialized()
    group_id = props.get("GroupId") or (_ec2_sg_id_by_name(props["GroupName"]) if props.get("GroupName") else None)
    group = _ec2._security_groups.get(group_id)
    if group is None:
        raise ValueError(f"InvalidGroup.NotFound: The security group '{props.get('GroupId')}' does not exist")
    return group


def _ec2_sg_is_default_egress(perm):
    return (perm["IpProtocol"] == "-1" and [r["CidrIp"] for r in perm["IpRanges"]] == ["0.0.0.0/0"]
            and not (perm["Ipv6Ranges"] or perm["PrefixListIds"] or perm["UserIdGroupPairs"]))


def _ec2_sg_rule_create(is_egress, logical_id, props):
    # AWS::EC2::SecurityGroupIngress/Egress fail at create without IpProtocol; the EC2 error is the reason.
    if not props.get("IpProtocol"):
        raise ValueError('Resource handler returned message: "' + _sdk_error(
            "Invalid value 'null' for protocol. VPC security group rules must specify protocols explicitly.",
            "Ec2", 400) + f'" (RequestToken: {new_uuid()}, HandlerErrorCode: InvalidRequest)')
    group = _ec2_sg_rule_group(props)
    key = "IpPermissionsEgress" if is_egress else "IpPermissions"
    if props.get("SourceSecurityGroupName") and not props.get("SourceSecurityGroupId"):
        props = {**props, "SourceSecurityGroupId": _ec2_sg_id_by_name(props["SourceSecurityGroupName"])}
        props.pop("SourceSecurityGroupName")
    perm = _ec2_sg_permissions([props])[0]
    # Unlike AuthorizeSecurityGroupIngress, CloudFormation accepts a rule the group already has
    # (inline or standalone) and answers the same sgr- id.
    existing = next((e for e in group[key] if _ec2._rules_match(perm, e)), None)
    if existing is not None:
        rule_id = _ec2._sg_rule_id(group["GroupId"], is_egress, existing)
        return rule_id, {"Id": rule_id}
    rule_id = _ec2._sg_rule_id(group["GroupId"], is_egress, perm)
    perm["SecurityGroupRuleId"] = rule_id
    if is_egress:
        # A group with an explicit egress rule no longer has the default allow-all one.
        group[key] = [e for e in group[key] if not _ec2_sg_is_default_egress(e)]
    group[key].append(perm)
    return rule_id, {"Id": rule_id}


def _ec2_sg_ingress_create(logical_id, props, stack_name):
    return _ec2_sg_rule_create(False, logical_id, props)


def _ec2_sg_egress_create(logical_id, props, stack_name):
    return _ec2_sg_rule_create(True, logical_id, props)


def _ec2_sg_rule_update(is_egress, physical_id, old_props, new_props):
    """Description is the only in-place property; the engine replaces the rule for any other change."""
    group = _ec2_sg_rule_group(new_props)
    key = "IpPermissionsEgress" if is_egress else "IpPermissions"
    description = new_props.get("Description")
    for perm in group[key]:
        if perm.get("SecurityGroupRuleId") != physical_id:
            continue
        for ranges in ("IpRanges", "Ipv6Ranges", "PrefixListIds", "UserIdGroupPairs"):
            for entry in perm[ranges]:
                if description:
                    entry["Description"] = description
                else:
                    entry.pop("Description", None)
    return physical_id, {"Id": physical_id}


def _ec2_sg_ingress_update(physical_id, old_props, new_props, stack_name):
    return _ec2_sg_rule_update(False, physical_id, old_props, new_props)


def _ec2_sg_egress_update(physical_id, old_props, new_props, stack_name):
    return _ec2_sg_rule_update(True, physical_id, old_props, new_props)


def _ec2_sg_rule_delete(is_egress, physical_id, props):
    """Revoke the rule; a group already deleted took the rule with it."""
    key = "IpPermissionsEgress" if is_egress else "IpPermissions"
    for group in _ec2._security_groups.values():
        group[key] = [perm for perm in group[key] if perm.get("SecurityGroupRuleId") != physical_id]
    _ec2._tags.pop(physical_id, None)


def _ec2_sg_ingress_delete(physical_id, props):
    _ec2_sg_rule_delete(False, physical_id, props)


def _ec2_sg_egress_delete(physical_id, props):
    _ec2_sg_rule_delete(True, physical_id, props)


def _ec2_igw_create(logical_id, props, stack_name):
    igw_id = _ec2._new_igw_id()
    _ec2._internet_gateways[igw_id] = {
        "InternetGatewayId": igw_id,
        "OwnerId": get_account_id(),
        "Attachments": [],
    }
    _ec2_apply_tags(igw_id, props)
    return igw_id, {"InternetGatewayId": igw_id}


def _ec2_igw_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Tags, the type's only property, is No interruption (aws-resource-ec2-internetgateway)."""
    gateway = _ec2._internet_gateways.get(physical_id)
    if gateway is None:
        return _ec2_igw_create(logical_id or physical_id, new_props, stack_name)
    _ec2_apply_tags(physical_id, new_props, old_props)
    return physical_id, {"InternetGatewayId": physical_id}


def _ec2_igw_delete(physical_id, props):
    _ec2._internet_gateways.pop(physical_id, None)
    _ec2._tags.pop(physical_id, None)


def _ec2_vpc_gw_attachment(props):
    """(gateway record, attachment, physical id) of an attachment's properties."""
    vpc_id = props.get("VpcId", "")
    if props.get("VpnGatewayId"):
        return (_ec2._vpn_gateways.get(props["VpnGatewayId"]),
                {"VpcId": vpc_id, "State": "attached"}, f"VGW|{vpc_id}")
    return (_ec2._internet_gateways.get(props.get("InternetGatewayId", "")),
            {"VpcId": vpc_id, "State": "available"}, f"IGW|{vpc_id}")


def _ec2_vpc_gw_attach_create(logical_id, props, stack_name, replacing=False):
    """Attach the gateway; a replaced attachment stays until its own delete.

    An internet gateway attaches to one VPC at a time. CloudFormation ignores
    AttachInternetGateway's Resource.AlreadyAssociated, so a gateway already on
    another VPC stays there; only this resource's own replacement may briefly
    hold both until the old attachment is deleted.
    """
    gateway, attachment, physical_id = _ec2_vpc_gw_attachment(props)
    if gateway:
        _ec2_vpc_gw_attach_delete(physical_id, props)
        if gateway.get("InternetGatewayId") and gateway["Attachments"] and not replacing:
            return physical_id, {}
        gateway["Attachments"].append(attachment)
    return physical_id, {}


def _ec2_vpc_gw_attach_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Swap the gateway in place; a changed VpcId or gateway type is a replacement."""
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        _ec2_vpc_gw_attachment(new_props)[2], _ec2_vpc_gw_attachment(old_props)[2],
        lambda lid, props, stack: _ec2_vpc_gw_attach_create(lid, props, stack, replacing=True),
        _ec2_vpc_gw_attach_delete,
    )
    if replaced is not None:
        return replaced
    _ec2_vpc_gw_attach_delete(physical_id, old_props)
    _ec2_vpc_gw_attach_create(logical_id or physical_id, new_props, stack_name)
    return physical_id, {}


def _ec2_vpc_gw_attach_delete(physical_id, props):
    gateway, attachment, _ = _ec2_vpc_gw_attachment(props)
    if gateway:
        gateway["Attachments"] = [a for a in gateway.get("Attachments", [])
                                  if a.get("VpcId") != attachment["VpcId"]]


def _ec2_rtb_create(logical_id, props, stack_name):
    _ec2._ensure_defaults_initialized()
    import random
    import string
    vpc_id = props.get("VpcId", _ec2._DEFAULT_VPC_ID)
    rtb_id = "rtb-" + "".join(random.choices(string.hexdigits[:16], k=17))
    _ec2._route_tables[rtb_id] = {
        "RouteTableId": rtb_id,
        "VpcId": vpc_id,
        "OwnerId": get_account_id(),
        "Routes": [
            {"DestinationCidrBlock": _ec2._vpcs.get(vpc_id, {}).get("CidrBlock", "10.0.0.0/16"),
             "GatewayId": "local", "State": "active", "Origin": "CreateRouteTable"},
        ],
        "Associations": [],
    }
    _ec2_apply_tags(rtb_id, props)
    return rtb_id, {"RouteTableId": rtb_id}


def _ec2_rtb_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a route table in place (aws-resource-ec2-routetable)."""
    table = _ec2._route_tables.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("VpcId", _ec2._DEFAULT_VPC_ID),
        table["VpcId"] if table else None,
        _ec2_rtb_create, _ec2_rtb_delete,
    )
    if replaced is not None:
        return replaced
    _ec2_apply_tags(physical_id, new_props, old_props)
    return physical_id, {"RouteTableId": physical_id}


def _ec2_rtb_delete(physical_id, props):
    _ec2._route_tables.pop(physical_id, None)
    _ec2._tags.pop(physical_id, None)


# No interruption (aws-resource-ec2-route).
_EC2_ROUTE_TARGETS = (
    "GatewayId", "NatGatewayId", "InstanceId", "NetworkInterfaceId",
    "TransitGatewayId", "VpcPeeringConnectionId", "EgressOnlyInternetGatewayId",
    "CarrierGatewayId", "LocalGatewayId", "VpcEndpointId", "CoreNetworkArn",
    "OdbNetworkArn",
)
# Replacement, each naming its own route (aws-resource-ec2-route).
_EC2_ROUTE_DESTINATIONS = (
    "DestinationCidrBlock", "DestinationIpv6CidrBlock", "DestinationPrefixListId",
)


def _ec2_route_destination(props):
    """(destination property, value) of a route's properties."""
    for prop in _EC2_ROUTE_DESTINATIONS:
        if props.get(prop):
            return prop, props[prop]
    return "DestinationCidrBlock", "0.0.0.0/0"


def _ec2_route_record(props, dest):
    prop, value = dest
    route = {prop: value, "State": "active", "Origin": "CreateRoute"}
    for target in _EC2_ROUTE_TARGETS:
        if props.get(target):
            route[target] = props[target]
            break
    return route


def _ec2_route_put(rtb, props, dest):
    """Put the route for ``dest``, replacing any route already at that destination."""
    prop, value = dest
    rtb["Routes"] = [
        r for r in rtb["Routes"] if r.get(prop) != value
    ] + [_ec2_route_record(props, dest)]


def _ec2_route_create(logical_id, props, stack_name):
    rtb_id = props.get("RouteTableId", "")
    dest = _ec2_route_destination(props)
    rtb = _ec2._route_tables.get(rtb_id)
    if rtb:
        _ec2_route_put(rtb, props, dest)
    physical_id = f"{rtb_id}|{dest[1]}"
    return physical_id, {}


def _ec2_route_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """A target change is in place; a table or destination change replaces (aws-resource-ec2-route)."""
    rtb_id, _, dest_value = physical_id.partition("|")
    dest = _ec2_route_destination(new_props)
    if (new_props.get("RouteTableId", "") != rtb_id or dest[1] != dest_value
            or dest != _ec2_route_destination(old_props)):
        created = _ec2_route_create(logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_ec2_route_delete, physical_id, old_props)
        return created
    rtb = _ec2._route_tables.get(rtb_id)
    if rtb is None:
        return _ec2_route_create(logical_id or physical_id, new_props, stack_name)
    _ec2_route_put(rtb, new_props, dest)
    return physical_id, {}


def _ec2_route_delete(physical_id, props):
    parts = physical_id.split("|")
    if len(parts) == 2:
        rtb = _ec2._route_tables.get(parts[0])
        if rtb:
            rtb["Routes"] = [r for r in rtb["Routes"]
                             if all(r.get(p) != parts[1] for p in _EC2_ROUTE_DESTINATIONS)]


def _ec2_subnet_rtb_assoc_create(logical_id, props, stack_name):
    import random
    import string
    rtb_id = props.get("RouteTableId", "")
    subnet_id = props.get("SubnetId", "")
    assoc_id = "rtbassoc-" + "".join(random.choices(string.hexdigits[:16], k=17))
    rtb = _ec2._route_tables.get(rtb_id)
    if rtb:
        rtb["Associations"].append({
            "RouteTableAssociationId": assoc_id,
            "RouteTableId": rtb_id,
            "SubnetId": subnet_id,
            "Main": False,
            "AssociationState": {"State": "associated"},
        })
    return assoc_id, {}


def _ec2_subnet_rtb_assoc_delete(physical_id, props):
    for rtb in _ec2._route_tables.values():
        rtb["Associations"] = [a for a in rtb["Associations"] if a["RouteTableAssociationId"] != physical_id]


# --- ECS resource provisioners ---

def _ecs_cluster_create(logical_id, props, stack_name):
    name = props.get("ClusterName", f"{stack_name}-{logical_id}")
    tags = _pascal_to_camel(props.get("Tags") or [])
    # A stack update runs the create again; tags added outside the template stay.
    old = _ecs._clusters.get(name)
    foreign = []
    if old:
        template_keys = {t["key"] for t in old["tags"] + tags}
        foreign = [t for t in _ecs._tags.get(old["clusterArn"], []) if t["key"] not in template_keys]
    cluster = _ecs._put_cluster({
        "clusterName": name,
        "tags": tags,
        "settings": _pascal_to_camel(props.get("ClusterSettings") or []),
        "capacityProviders": props.get("CapacityProviders", []),
        "defaultCapacityProviderStrategy": _ecs._service_strategy(_pascal_to_camel(
            props.get("DefaultCapacityProviderStrategy") or [])) or [],
        "configuration": _pascal_to_camel(props.get("Configuration") or {}),
    })
    if old:
        _ecs._tags[cluster["clusterArn"]] = tags + foreign
    return name, {"Arn": cluster["clusterArn"], "ClusterName": name}


def _ecs_cluster_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """ClusterName replaces; the rest updates in place (aws-resource-ecs-cluster)."""
    name = new_props.get("ClusterName", f"{stack_name}-{logical_id or physical_id}")
    cluster = _ecs._clusters.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, cluster["clusterName"] if cluster else None,
        _ecs_cluster_create, _ecs_cluster_delete,
    )
    if replaced is not None:
        return replaced
    cluster["capacityProviders"] = new_props.get("CapacityProviders", [])
    cluster["defaultCapacityProviderStrategy"] = _ecs._service_strategy(_pascal_to_camel(
        new_props.get("DefaultCapacityProviderStrategy") or [])) or []
    # Settings or configuration dropped from the template stay on the cluster.
    if new_props.get("ClusterSettings"):
        cluster["settings"] = _pascal_to_camel(new_props["ClusterSettings"])
    if new_props.get("Configuration"):
        cluster["configuration"] = _pascal_to_camel(new_props["Configuration"])
    _reconcile_tag_list(_ecs._tags.setdefault(cluster["clusterArn"], []), old_props, new_props,
                        key="key", value="value")
    return physical_id, {"Arn": cluster["clusterArn"], "ClusterName": physical_id}


def _ecs_cluster_delete(physical_id, props):
    _ecs._delete_cluster({"cluster": physical_id})


def _cfn_to_camel(key):
    """Convert a PascalCase CloudFormation key to camelCase."""
    if not key:
        return key
    return key[0].lower() + key[1:]


# ECS API names that are not the template name with a lower-case first letter (botocore ecs model).
_ECS_API_NAMES = {"EFSVolumeConfiguration": "efsVolumeConfiguration", "FilesystemId": "fileSystemId",
                  "IAM": "iam", "FSxWindowsFileServerVolumeConfiguration": "fsxWindowsFileServerVolumeConfiguration",
                  "ProxyConfigurationProperties": "properties"}
# Map-typed fields whose keys are the user's own (dockerLabels, log/firelens options, docker volume opts).
_ECS_USER_MAPS = frozenset(("dockerLabels", "options", "driverOpts", "labels"))


def _ecs_api_form(value):
    """A task definition property in the ECS API's camelCase, at every depth, user-keyed maps untouched."""
    if isinstance(value, list):
        return [_ecs_api_form(v) for v in value]
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            name = _ECS_API_NAMES.get(k) or _cfn_to_camel(k)
            out[name] = v if name in _ECS_USER_MAPS else _ecs_api_form(v)
        return out
    return value


def _normalize_container_defs(cdefs):
    """Convert CF PascalCase container definitions to camelCase for ECS API."""
    return _ecs_api_form(list(cdefs or []))


def _ecs_task_def_create(logical_id, props, stack_name):
    family = props.get("Family", f"{stack_name}-{logical_id}")
    revision = _ecs._next_task_def_revision(family)
    td_key = f"{family}:{revision}"
    arn = f"arn:aws:ecs:{get_region()}:{get_account_id()}:task-definition/{td_key}"
    compat = props.get("RequiresCompatibilities", ["EC2"])
    td = {
        "taskDefinitionArn": arn,
        "family": family,
        "revision": revision,
        "status": "ACTIVE",
        "containerDefinitions": _normalize_container_defs(props.get("ContainerDefinitions", [])),
        "compatibilities": compat + (["EC2"] if "FARGATE" in compat and "EC2" not in compat else []),
        "networkMode": props.get("NetworkMode", "bridge"),
        "executionRoleArn": props.get("ExecutionRoleArn", ""),
        "taskRoleArn": props.get("TaskRoleArn", ""),
        "volumes": _ecs_api_form(props.get("Volumes", [])),
        "pidMode": props.get("PidMode", ""),
        "ipcMode": props.get("IpcMode", ""),
        "placementConstraints": _ecs_api_form(props.get("PlacementConstraints", [])),
        "registeredAt": now_iso(),
        "registeredBy": f"arn:aws:iam::{get_account_id()}:root",
    }
    for prop, key in (("RequiresCompatibilities", "requiresCompatibilities"), ("Cpu", "cpu"),
                      ("Memory", "memory")):
        if prop in props:
            td[key] = props[prop]
    for prop in ("RuntimePlatform", "EphemeralStorage", "ProxyConfiguration", "InferenceAccelerators",
                 "EnableFaultInjection"):
        if prop in props:
            td[_cfn_to_camel(prop)] = _ecs_api_form(props[prop])
    _ecs._task_defs[td_key] = td
    _ecs._tags[arn] = _pascal_to_camel(props.get("Tags") or [])
    return arn, {"TaskDefinitionArn": arn}


def _ecs_task_def_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Tags update in place; any other change registers the next revision."""
    if ({k: v for k, v in old_props.items() if k != "Tags"}
            != {k: v for k, v in new_props.items() if k != "Tags"}):
        return _ecs_task_def_create(logical_id or physical_id, new_props, stack_name)
    _reconcile_tag_list(_ecs._tags.setdefault(physical_id, []), old_props, new_props,
                        key="key", value="value")
    return physical_id, {"TaskDefinitionArn": physical_id}


def _ecs_task_def_delete(physical_id, props):
    _ecs._deregister_task_definition({"taskDefinition": physical_id})


def _ecs_deployment_configuration(props):
    """Translate AWS::ECS::Service deployment configuration to ECS API form."""
    configuration = props.get("DeploymentConfiguration")
    if configuration is None:
        return None
    return _pascal_to_camel(configuration)


def _ecs_service_create(logical_id, props, stack_name):
    name = props.get("ServiceName", f"{stack_name}-{logical_id}")
    cluster = props.get("Cluster", "default")
    request = {
        "serviceName": name,
        "cluster": cluster,
        "taskDefinition": props.get("TaskDefinition", ""),
        "desiredCount": props.get("DesiredCount", 1),
        "launchType": props.get("LaunchType"),
        "capacityProviderStrategy": _pascal_to_camel(props.get("CapacityProviderStrategy") or []),
        "loadBalancers": _pascal_to_camel(props.get("LoadBalancers") or []),
        "networkConfiguration": _pascal_to_camel(props.get("NetworkConfiguration") or {}),
        "tags": [{"key": t["Key"], "value": t["Value"]} for t in props.get("Tags", [])],
    }
    deployment_configuration = _ecs_deployment_configuration(props)
    if deployment_configuration is not None:
        request["deploymentConfiguration"] = deployment_configuration
    response = _ecs._create_service(request)
    if response[0] >= 400:
        raise ValueError(f"AWS::ECS::Service create failed: {response[2]!r}")
    arn = f"arn:aws:ecs:{get_region()}:{get_account_id()}:service/{cluster}/{name}"
    return arn, {"ServiceArn": arn, "Name": name}


def _ecs_service_update(physical_id, old_props, new_props, stack_name):
    """Apply mutable AWS::ECS::Service properties through UpdateService."""
    cluster = new_props.get("Cluster", old_props.get("Cluster", "default"))
    name = new_props.get("ServiceName") or physical_id.rsplit("/", 1)[-1]
    request = {"cluster": cluster, "service": name}
    property_map = {
        "TaskDefinition": "taskDefinition",
        "DesiredCount": "desiredCount",
        "NetworkConfiguration": "networkConfiguration",
        "LoadBalancers": "loadBalancers",
        "HealthCheckGracePeriodSeconds": "healthCheckGracePeriodSeconds",
        "EnableExecuteCommand": "enableExecuteCommand",
        "PlatformVersion": "platformVersion",
        "CapacityProviderStrategy": "capacityProviderStrategy",
    }
    for cf_property, ecs_property in property_map.items():
        if new_props.get(cf_property) != old_props.get(cf_property):
            request[ecs_property] = _pascal_to_camel(new_props.get(cf_property))

    if (new_props.get("DeploymentConfiguration")
            != old_props.get("DeploymentConfiguration")):
        deployment_configuration = _ecs_deployment_configuration(new_props)
        if deployment_configuration is None:
            deployment_configuration = {
                "maximumPercent": 200,
                "minimumHealthyPercent": 100,
                "deploymentCircuitBreaker": {"enable": False, "rollback": False},
            }
        request["deploymentConfiguration"] = deployment_configuration

    # The resource engine only calls us when properties changed.  Some ECS
    # properties are replacement-only and are intentionally left to their
    # existing semantics; these are the fields UpdateService can apply in
    # place and that MiniStack currently models.
    response = _ecs._update_service(request)
    if response[0] >= 400:
        raise ValueError(f"AWS::ECS::Service update failed: {response[2]!r}")
    return physical_id, {"ServiceArn": physical_id, "Name": name}


def _ecs_service_delete(physical_id, props):
    cluster = props.get("Cluster", "default")
    name = props.get("ServiceName", "")
    if not name and "/" in physical_id:
        name = physical_id.split("/")[-1]
    _ecs._delete_service({"cluster": cluster, "service": name, "force": True})


# --- EC2 Launch Template provisioners ---

def _ec2_launch_template_version(lt_id, name, number, props, default):
    return {
        "LaunchTemplateId": lt_id,
        "LaunchTemplateName": name,
        "VersionNumber": number,
        "VersionDescription": props.get("VersionDescription", ""),
        "DefaultVersion": default,
        "CreateTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "LaunchTemplateData": props.get("LaunchTemplateData", {}),
    }


def _ec2_launch_template_create(logical_id, props, stack_name):
    name = props.get("LaunchTemplateName", _physical_name(stack_name, logical_id))
    lt_id = _ec2._new_lt_id()
    version = _ec2_launch_template_version(lt_id, name, 1, props, True)
    lt = {
        "LaunchTemplateId": lt_id,
        "LaunchTemplateName": name,
        "CreateTime": version["CreateTime"],
        "DefaultVersionNumber": 1,
        "LatestVersionNumber": 1,
        "Versions": [version],
    }
    # The type has no Tags property; its own tags are the "launch-template" TagSpecifications entry.
    tags = [
        {"Key": str(t.get("Key", "")), "Value": str(t.get("Value", ""))}
        for spec in (props.get("TagSpecifications") or [])
        if isinstance(spec, dict) and spec.get("ResourceType") == "launch-template"
        for t in (spec.get("Tags") or []) if isinstance(t, dict)
    ]
    if tags:
        lt["Tags"] = tags
        _ec2._tags[lt_id] = tags
    _ec2._launch_templates[lt_id] = lt
    return lt_id, {
        "LaunchTemplateId": lt_id,
        "LaunchTemplateName": name,
        "DefaultVersionNumber": "1",
        "LatestVersionNumber": "1",
    }


def _ec2_launch_template_update(physical_id, old_props, new_props, stack_name,
                                logical_id=None):
    """A change adds a version and leaves the default (aws-resource-ec2-launchtemplate)."""
    template = _ec2._launch_templates.get(physical_id)
    name = new_props.get("LaunchTemplateName", _physical_name(
        stack_name, logical_id or physical_id))
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, template["LaunchTemplateName"] if template else None,
        _ec2_launch_template_create, _ec2_launch_template_delete,
    )
    if replaced is not None:
        return replaced
    version_number = int(template.get("LatestVersionNumber", 1)) + 1
    template.setdefault("Versions", []).append(_ec2_launch_template_version(
        physical_id, template["LaunchTemplateName"], version_number, new_props, False))
    template["LatestVersionNumber"] = version_number
    return physical_id, {
        "LaunchTemplateId": physical_id,
        "LaunchTemplateName": template["LaunchTemplateName"],
        "DefaultVersionNumber": str(template.get("DefaultVersionNumber", 1)),
        "LatestVersionNumber": str(version_number),
    }


def _ec2_launch_template_delete(physical_id, props):
    _ec2._launch_templates.pop(physical_id, None)
    _ec2._tags.pop(physical_id, None)


# --- ELBv2 (Load Balancer + Listener) provisioners ---

def _elbv2_as_list(value):
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        # CloudFormation parameters like CommaDelimitedList are often resolved as CSV strings.
        return [v.strip() for v in value.split(",") if v.strip()]
    return [value]


def _elbv2_tags(tags):
    out = []
    for tag in (tags or []):
        if isinstance(tag, dict) and "Key" in tag:
            out.append({"Key": str(tag["Key"]), "Value": str(tag.get("Value", ""))})
    return out


def _elbv2_merge_attributes(store, declared):
    """Apply the attributes a template declares over the ones the resource
    already carries, which is what the resource reference documents for
    ``LoadBalancerAttributes``, ``TargetGroupAttributes`` and
    ``ListenerAttributes``: "Attributes that you do not modify retain their
    current values". The list is changed in place."""
    declared = [a for a in (declared or []) if isinstance(a, dict) and a.get("Key")]
    if not declared:
        return
    merged = {a.get("Key"): a for a in store if isinstance(a, dict)}
    for attribute in declared:
        merged[attribute["Key"]] = {
            "Key": attribute["Key"], "Value": str(attribute.get("Value", "")),
        }
    store[:] = list(merged.values())


def _elbv2_load_balancer_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(
        stack_name,
        logical_id,
        lowercase=True,
        max_len=32,
    )
    lb_id = _alb._short_id()
    prefix = {"network": "net", "gateway": "gwy"}.get(props.get("Type", "application"), "app")
    arn = (
        f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}:"
        f"loadbalancer/{prefix}/{name}/{lb_id}"
    )
    dns_name = f"{name}-{lb_id[:8]}.{get_region()}.elb.amazonaws.com"
    lb = {
        "LoadBalancerArn": arn,
        "LoadBalancerName": name,
        "DNSName": dns_name,
        "Scheme": props.get("Scheme", "internet-facing"),
        "VpcId": props.get("VpcId", "vpc-00000001"),
        "State": "active",
        "Type": props.get("Type", "application"),
        "Subnets": _elbv2_as_list(props.get("Subnets")),
        "SecurityGroups": _elbv2_as_list(props.get("SecurityGroups")),
        "IpAddressType": props.get("IpAddressType", "ipv4"),
        "CreatedTime": _alb._now_iso(),
    }
    _alb._lbs[arn] = lb
    if lb["Type"] == "network":
        from ministack.services import ec2
        ec2.create_load_balancer_interfaces(f"ELB {prefix}/{name}/{lb_id}", lb["Subnets"], lb["SecurityGroups"])
    _alb._tags[arn] = _elbv2_tags(props.get("Tags"))
    _alb._lb_attrs[arn] = [
        {"Key": a.get("Key", ""), "Value": str(a.get("Value", ""))}
        for a in (props.get("LoadBalancerAttributes") or [])
        if isinstance(a, dict) and a.get("Key")
    ] or [
        {"Key": "access_logs.s3.enabled", "Value": "false"},
        {"Key": "deletion_protection.enabled", "Value": "false"},
        {"Key": "idle_timeout.timeout_seconds", "Value": "60"},
    ]

    attrs = {
        "Arn": arn,
        "LoadBalancerArn": arn,
        "LoadBalancerName": name,
        "DNSName": dns_name,
        "LoadBalancerFullName": f"{prefix}/{name}/{lb_id}",
        "CanonicalHostedZoneID": "Z35SXDOTRQ7X7K",
        "SecurityGroups": lb["SecurityGroups"],
    }
    return arn, attrs


def _elbv2_load_balancer_delete(physical_id, props):
    # Clean up listeners/rules linked to this load balancer.
    listener_arns = [
        l_arn
        for l_arn, listener in list(_alb._listeners.items())
        if listener.get("LoadBalancerArn") == physical_id
    ]
    for l_arn in listener_arns:
        _alb._listeners.pop(l_arn, None)
        _alb._tags.pop(l_arn, None)
        for r_arn in [k for k, v in list(_alb._rules.items()) if v.get("ListenerArn") == l_arn]:
            _alb._rules.pop(r_arn, None)
            _alb._tags.pop(r_arn, None)

    for tg in _alb._tgs.values():
        if physical_id in tg.get("LoadBalancerArns", []):
            tg["LoadBalancerArns"] = [a for a in tg.get("LoadBalancerArns", []) if a != physical_id]

    if _alb._lbs.pop(physical_id, None) and ":loadbalancer/" in physical_id:
        from ministack.services import ec2
        ec2.delete_load_balancer_interfaces("ELB " + physical_id.split(":loadbalancer/", 1)[1])
    _alb._lb_attrs.pop(physical_id, None)
    _alb._tags.pop(physical_id, None)


def _elbv2_load_balancer_update(physical_id, old_props, new_props, stack_name,
                                logical_id=None):
    """Update a load balancer in place, keeping its ARN (what ``Ref``
    returns), its DNS name, its listeners and the targets registered behind
    them. ``IpAddressType``, ``SecurityGroups``, ``Subnets``,
    ``LoadBalancerAttributes`` and ``Tags`` are "Update requires: No
    interruption" on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-elasticloadbalancingv2-loadbalancer.html);
    ``Name``, ``Scheme`` and ``Type`` require replacement, which
    ``_update_resource`` performs before this runs. ``SubnetMappings`` is No
    interruption as well and is modelled on neither path, here or in the
    create.
    """
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, lowercase=True, max_len=32)
    lb = _alb._lbs.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, lb.get("LoadBalancerName") if lb else None,
        _elbv2_load_balancer_create, _elbv2_load_balancer_delete,
    )
    if replaced is not None:
        return replaced

    lb["IpAddressType"] = new_props.get("IpAddressType", "ipv4")
    lb["Subnets"] = _elbv2_as_list(new_props.get("Subnets"))
    lb["SecurityGroups"] = _elbv2_as_list(new_props.get("SecurityGroups"))
    _elbv2_merge_attributes(
        _alb._lb_attrs.setdefault(physical_id, []),
        new_props.get("LoadBalancerAttributes"),
    )
    _reconcile_tag_list(_alb._tags.setdefault(physical_id, []), old_props, new_props)
    lb_id = _alb._load_balancer_id_from_arn(physical_id)
    return physical_id, {
        "Arn": physical_id,
        "LoadBalancerArn": physical_id,
        "LoadBalancerName": lb["LoadBalancerName"],
        "DNSName": lb["DNSName"],
        "LoadBalancerFullName": physical_id.split(":loadbalancer/", 1)[-1],
        "CanonicalHostedZoneID": "Z35SXDOTRQ7X7K",
        "SecurityGroups": lb["SecurityGroups"],
    }


def _elbv2_listener_actions(props, lb_arn, prop="DefaultActions"):
    """The action records an ``AWS::ElasticLoadBalancingV2::Listener`` or
    ``ListenerRule`` stores, in the shape the ALB service keeps. A forward
    action also records the listener's load balancer on the target group, the
    way ``CreateListener`` does; a rule passes no ``lb_arn`` and skips that."""
    actions = []
    for idx, action in enumerate(props.get(prop) or [], start=1):
        if not isinstance(action, dict):
            continue
        entry = {
            "Type": action.get("Type", "fixed-response" if lb_arn else "forward"),
            "Order": int(action.get("Order", idx)),
        }
        tg_arn = action.get("TargetGroupArn")
        if not tg_arn:
            forward_cfg = action.get("ForwardConfig", {})
            tg_list = forward_cfg.get("TargetGroups", []) if isinstance(forward_cfg, dict) else []
            if tg_list and isinstance(tg_list[0], dict):
                tg_arn = tg_list[0].get("TargetGroupArn")
        if tg_arn:
            entry["TargetGroupArn"] = tg_arn
            if (lb_arn and tg_arn in _alb._tgs
                    and lb_arn not in _alb._tgs[tg_arn].get("LoadBalancerArns", [])):
                _alb._tgs[tg_arn].setdefault("LoadBalancerArns", []).append(lb_arn)
        if isinstance(action.get("FixedResponseConfig"), dict):
            entry["FixedResponseConfig"] = dict(action["FixedResponseConfig"])
        if isinstance(action.get("RedirectConfig"), dict):
            entry["RedirectConfig"] = dict(action["RedirectConfig"])
        actions.append(entry)
    return actions


def _elbv2_listener_tls(listener, props):
    """SslPolicy and the default certificate from the template, as CreateListener stores them."""
    certs = [c["CertificateArn"] for c in props.get("Certificates") or []
             if isinstance(c, dict) and c.get("CertificateArn")]
    if len(certs) > 1:
        raise ValueError(f"Up to '1' certificate ARNs can be specified, but '{len(certs)}' were specified")
    listener.pop("SslPolicy", None)
    listener.pop("Certificates", None)
    _alb._apply_tls_settings(listener, certs, props.get("SslPolicy"))


def _elbv2_listener_create(logical_id, props, stack_name):
    lb_arn = props.get("LoadBalancerArn", "")
    lb = _alb._lbs.get(lb_arn)
    if not lb:
        raise ValueError(f"Load balancer not found for Listener: {lb_arn}")

    listener_id = _alb._short_id()
    lb_name = lb["LoadBalancerName"]
    lb_id = _alb._load_balancer_id_from_arn(lb_arn)
    listener_arn = (
        f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}:"
        f"listener/app/{lb_name}/{lb_id}/{listener_id}"
    )

    actions = _elbv2_listener_actions(props, lb_arn)

    listener = {
        "ListenerArn": listener_arn,
        "LoadBalancerArn": lb_arn,
        "Port": int(props.get("Port", 80) or 80),
        "Protocol": props.get("Protocol", "HTTP"),
        "DefaultActions": actions,
    }
    _elbv2_listener_tls(listener, props)
    _alb._listeners[listener_arn] = listener
    _alb._tags[listener_arn] = _elbv2_tags(props.get("Tags"))

    # Match alb service semantics: create a default rule for every listener.
    rule_id = _alb._short_id()
    rule_arn = (
        f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}:"
        f"listener-rule/app/{lb_name}/{lb_id}/{listener_id}/{rule_id}"
    )
    _alb._rules[rule_arn] = {
        "RuleArn": rule_arn,
        "ListenerArn": listener_arn,
        "Priority": "default",
        "Conditions": [],
        "Actions": actions,
        "IsDefault": True,
    }

    return listener_arn, {"ListenerArn": listener_arn, "Arn": listener_arn}


def _elbv2_listener_delete(physical_id, props):
    listener = _alb._listeners.pop(physical_id, None)
    _alb._tags.pop(physical_id, None)
    for rule_arn in [k for k, v in list(_alb._rules.items()) if v.get("ListenerArn") == physical_id]:
        _alb._rules.pop(rule_arn, None)
        _alb._tags.pop(rule_arn, None)
    if listener:
        _alb._sync_target_group_load_balancers(listener.get("LoadBalancerArn"))


def _elbv2_listener_update(physical_id, old_props, new_props, stack_name,
                           logical_id=None):
    """Update a listener in place, keeping its ARN (what ``Ref`` returns) and
    the rules attached to it, which the create handler removes with the
    listener. ``Port``, ``Protocol``, ``DefaultActions``, ``Certificates``,
    ``AlpnPolicy``, ``ListenerAttributes``, ``MutualAuthentication`` and
    ``Tags`` are "Update requires: No interruption" and ``SslPolicy`` is
    "Some interruptions"; only ``LoadBalancerArn`` requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-elasticloadbalancingv2-listener.html),
    and a listener ARN carries its load balancer, so moving one is a
    replacement under a new physical id. The default actions are written on
    the listener's default rule as well, as ``ModifyListener`` does: the data
    plane reads the rule.
    """
    listener = _alb._listeners.get(physical_id)
    if listener is None or listener.get("LoadBalancerArn") != new_props.get("LoadBalancerArn"):
        created = _elbv2_listener_create(
            logical_id or physical_id, new_props, stack_name)
        if listener is not None:
            _delete_predecessor(_elbv2_listener_delete, physical_id, old_props)
        return created

    listener["Port"] = int(new_props.get("Port", 80) or 80)
    listener["Protocol"] = new_props.get("Protocol", "HTTP")
    _elbv2_listener_tls(listener, new_props)
    actions = _elbv2_listener_actions(new_props, listener["LoadBalancerArn"])
    listener["DefaultActions"] = actions
    for rule in _alb._rules.values():
        if rule.get("ListenerArn") == physical_id and rule.get("IsDefault"):
            rule["Actions"] = actions
    _alb._sync_target_group_load_balancers(listener["LoadBalancerArn"])
    _elbv2_merge_attributes(
        _alb._listener_attrs.setdefault(physical_id, []),
        new_props.get("ListenerAttributes"),
    )
    _reconcile_tag_list(_alb._tags.setdefault(physical_id, []), old_props, new_props)
    return physical_id, {"ListenerArn": physical_id, "Arn": physical_id}


# ---------------------------------------------------------------------------
# Lambda LayerVersion
# ---------------------------------------------------------------------------

def _lambda_layer_create(logical_id, props, stack_name):
    # A replacement publishes the next version of the same layer.
    layer_name = props.get("LayerName") or _physical_name(
        stack_name, logical_id, max_len=64, seeded=False)
    runtimes = props.get("CompatibleRuntimes", [])
    architectures = props.get("CompatibleArchitectures", [])

    content = props.get("Content", {})
    s3_bucket = content.get("S3Bucket", "")
    s3_key = content.get("S3Key", "")
    if s3_bucket and s3_key:
        region_error = _lambda_svc.s3_code_region_message(s3_bucket, layer=True)
        if region_error:
            raise ValueError(region_error)

    if layer_name not in _lambda_svc._layers:
        _lambda_svc._layers[layer_name] = {"versions": [], "next_version": 1}
    layer = _lambda_svc._layers[layer_name]
    ver = layer["next_version"]
    layer["next_version"] = ver + 1

    import base64
    import hashlib
    zip_data = None
    if s3_bucket and s3_key:
        zip_data = _s3._get_object_data_for_caller(s3_bucket, s3_key)

    layer_arn = f"arn:aws:lambda:{get_region()}:{get_account_id()}:layer:{layer_name}"
    version_arn = f"{layer_arn}:{ver}"

    ver_config = {
        "LayerArn": layer_arn,
        "LayerVersionArn": version_arn,
        "Version": ver,
        "Description": props.get("Description", ""),
        "CompatibleRuntimes": runtimes,
        "CompatibleArchitectures": architectures,
        "LicenseInfo": props.get("LicenseInfo", ""),
        "CreatedDate": now_iso(),
        "Content": {
            "Location": _lambda_svc._layer_content_url(layer_name, ver),
            "CodeSha256": (base64.b64encode(hashlib.sha256(zip_data).digest()).decode() if zip_data else ""),
            "CodeSize": len(zip_data) if zip_data else 0,
        },
        # Without _zip_data the layer is silently skipped at worker spawn
        # (_resolve_layer_zip returns None), so functions deployed via CDK/CFN
        # can't import their layer packages even though list-layers shows them.
        "_zip_data": zip_data,
        "_policy": {"Version": "2012-10-17", "Id": "default", "Statement": []},
        "_policy_revision_id": new_uuid(),
    }
    layer["versions"].append(ver_config)
    return version_arn, {"LayerVersionArn": version_arn, "Arn": version_arn}


def _lambda_layer_delete(physical_id, props):
    # physical_id is the version ARN like arn:aws:lambda:...:layer:name:1
    parts = physical_id.split(":")
    if len(parts) >= 2:
        layer_name = parts[-2].split("layer:")[-1] if "layer:" in physical_id else ""
        layer = _lambda_svc._layers.get(layer_name)
        if layer:
            # Tombstoned like DeleteLayerVersion: attached functions keep the
            # content until the sweep finds no reference left.
            for v in layer["versions"]:
                if v["LayerVersionArn"] == physical_id:
                    v["_deleted"] = True
            _lambda_svc._sweep_extract_cache()


# ---------------------------------------------------------------------------
# Lambda LayerVersionPermission
# ---------------------------------------------------------------------------

def _split_layer_version_arn(version_arn):
    """Split a layer version ARN into (layer_name, version), or (None, None)."""
    parts = version_arn.split(":")
    # arn:aws:lambda:<region>:<account>:layer:<name>:<version>
    if len(parts) != 8 or parts[5] != "layer" or not parts[7].isdigit():
        return None, None
    return parts[6], int(parts[7])


def _lambda_layer_version_permission_create(logical_id, props, stack_name):
    version_arn = props.get("LayerVersionArn", "")
    layer_name, version = _split_layer_version_arn(version_arn)
    if layer_name is None:
        raise ValueError(f"LayerVersionArn is not a layer version ARN: {version_arn!r}")

    # AWS::Lambda::LayerVersionPermission has no StatementId property — the
    # statement id is generated by the resource provider and surfaces only
    # through the resource's Id. Deriving it from (stack, logical id) keeps it
    # stable across stack updates, so the create-again fallback that stands in
    # for replacement here (every property of this type is create-only) updates
    # the one statement in place instead of orphaning it under a new id.
    statement_id = _physical_name(stack_name, logical_id, max_len=100)

    # Re-creating over an existing statement is how a property change arrives;
    # drop the old one first so the add doesn't hit ResourceConflictException.
    _lambda_svc._remove_layer_version_permission(layer_name, version, statement_id)

    status, _headers, body = _lambda_svc._add_layer_version_permission(
        layer_name,
        version,
        {
            "StatementId": statement_id,
            "Action": props.get("Action", "lambda:GetLayerVersion"),
            "Principal": props.get("Principal", ""),
            **({"OrganizationId": props["OrganizationId"]} if props.get("OrganizationId") else {}),
        },
    )
    if status >= 400:
        raise ValueError(f"AddLayerVersionPermission failed: {body.decode() if isinstance(body, bytes) else body}")

    # Ref/Id is the layer version ARN and the statement id joined by '#',
    # matching the id real CloudFormation returns for this type.
    permission_id = f"{version_arn}#{statement_id}"
    return permission_id, {"Id": permission_id}


def _lambda_layer_version_permission_delete(physical_id, props):
    version_arn, _, statement_id = physical_id.rpartition("#")
    if not version_arn:
        return
    layer_name, version = _split_layer_version_arn(version_arn)
    if layer_name is None:
        return
    # A rollback can reach this after the layer version itself is gone; the
    # service call already answers 404 for that, which is nothing to undo.
    _lambda_svc._remove_layer_version_permission(layer_name, version, statement_id)


# ---------------------------------------------------------------------------
# StepFunctions StateMachine
# ---------------------------------------------------------------------------

def _sfn_definition(props):
    """The Amazon States Language definition a template declares, resolved
    from whichever of the three sources it uses, with DefinitionSubstitutions
    applied."""
    import json as _json

    # Real CFN accepts three mutually-exclusive definition shapes:
    #   DefinitionString       (inline JSON/YAML string — pre-existing)
    #   Definition             (inline JSON object — CDK DefinitionBody.fromString uses this)
    #   DefinitionS3Location   ({Bucket, Key, Version} — CDK DefinitionBody.fromFile uses this)
    # DefinitionSubstitutions is a Map<String, String> applied to whichever
    # source produced the definition; placeholders are `${KEY}` per the AWS spec.
    definition = None
    if props.get("DefinitionS3Location"):
        loc = props["DefinitionS3Location"] or {}
        bucket = loc.get("Bucket") or ""
        key = loc.get("Key") or ""
        version = loc.get("Version")
        if bucket and key:
            from ministack.services import s3 as _s3_svc
            try:
                blob = _s3_svc._get_object_data_for_caller(bucket, key, version_id=version)
            except Exception as e:
                raise ValueError(
                    f"AWS::StepFunctions::StateMachine DefinitionS3Location fetch failed "
                    f"for s3://{bucket}/{key}: {e}"
                )
            if blob is None:
                raise ValueError(
                    f"AWS::StepFunctions::StateMachine DefinitionS3Location object not found: "
                    f"s3://{bucket}/{key}"
                )
            definition = blob.decode("utf-8", errors="replace")
    if definition is None and props.get("Definition") is not None:
        d = props["Definition"]
        definition = _json.dumps(d) if isinstance(d, (dict, list)) else str(d)
    if definition is None:
        definition = props.get("DefinitionString", "{}")
        if isinstance(definition, dict):
            definition = _json.dumps(definition)

    subs = props.get("DefinitionSubstitutions") or {}
    if subs:
        for k, v in subs.items():
            definition = definition.replace("${" + str(k) + "}", str(v))
    return definition


def _sfn_tags(props):
    """CloudFormation ``Tags`` ([{Key, Value}]) in the shape the Step
    Functions tag store keeps ([{key, value}])."""
    return [{"key": t.get("Key", ""), "value": t.get("Value", "")} for t in props.get("Tags") or []]


def _sfn_handler_error(message):
    """The resource status reason AWS's AWS::StepFunctions::StateMachine
    handler reports for a request it refuses."""
    return ValueError(f'Resource handler returned message: "{message}" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: InvalidRequest)")


def _sfn_service_error(resp):
    """The handler error for a refused Step Functions API response, with the
    service's message and the SDK details the handler appends to it."""
    body = json.loads(resp[2])
    return _sfn_handler_error(_sdk_error(body.get("message", body.get("Message", "")), "Sfn", resp[0]))


_SFN_TYPE_PATH = "#/EncryptionConfiguration/Type"
_SFN_KEY_PATH = "#/EncryptionConfiguration/KmsKeyId"
_SFN_PERIOD_PATH = "#/EncryptionConfiguration/KmsDataKeyReusePeriodSeconds"
_SFN_NOT_INTEGER = ("expected type: Integer, found: String. This may occur when a numeric value exceeds "
                    "32-bit integer max (2147483647). Consider using 'number' type or ensure value fits in "
                    "integer range.")


def _sfn_schema_problem(enc):
    """The text after "Model validation failed " for a template block that
    breaks the resource schema, or None. Template scalars reach the handler
    as strings, so a number or boolean block is "found: String". Several
    member violations are listed together in the order Type, KmsKeyId,
    KmsDataKeyReusePeriodSeconds."""
    if isinstance(enc, list):
        return "(#/EncryptionConfiguration: expected type: JSONObject, found: JSONArray)"
    if not isinstance(enc, dict):
        return "(#/EncryptionConfiguration: expected type: JSONObject, found: String)"
    if "Type" not in enc:
        return "(#/EncryptionConfiguration: required key [Type] not found)"
    problems = []
    if enc["Type"] not in _sfn._ENCRYPTION_TYPES:
        problems.append((_SFN_TYPE_PATH, "#: only 1 subschema matches out of 2"))
    key_id = enc.get("KmsKeyId")
    if isinstance(key_id, str) and not key_id:
        problems.append((_SFN_KEY_PATH, "expected minLength: 1, actual: 0"))
    elif isinstance(key_id, str) and len(key_id) > 2048:
        problems.append((_SFN_KEY_PATH, f"expected maxLength: 2048, actual: {len(key_id)}"))
    period = enc.get("KmsDataKeyReusePeriodSeconds")
    if period is not None:
        try:
            period = int(period)
        except (TypeError, ValueError):
            problems.append((_SFN_PERIOD_PATH, _SFN_NOT_INTEGER))
        else:
            if period < 60:
                problems.append((_SFN_PERIOD_PATH, "failed validation constraint for keyword [minimum]"))
            elif period > 900:
                problems.append((_SFN_PERIOD_PATH, "failed validation constraint for keyword [maximum]"))
    if not problems:
        return None
    if len(problems) > 1:
        lines = "\n".join(f"{path}: {text} ({path})" for path, text in problems)
        return f"(#/EncryptionConfiguration: {len(problems)} schema violations found)\n{lines}"
    path, text = problems[0]
    if path == _SFN_TYPE_PATH:
        return (f"({path}: {text})\n{path}: failed validation constraint for keyword [enum] ({path})")
    return f"({path}: {text})"


def _sfn_encryption(cfn_encryption):
    """A template's EncryptionConfiguration ({Type, KmsKeyId,
    KmsDataKeyReusePeriodSeconds}) as the configuration the machine stores,
    refused the way the AWS handler refuses it: the resource schema first,
    then the service's own checks."""
    problem = _sfn_schema_problem(cfn_encryption)
    if problem:
        raise _sfn_handler_error(f"Model validation failed {problem}")
    encryption = {"type": cfn_encryption["Type"]}
    if cfn_encryption.get("KmsKeyId") is not None:
        encryption["kmsKeyId"] = cfn_encryption["KmsKeyId"]
    if cfn_encryption.get("KmsDataKeyReusePeriodSeconds") is not None:
        # The handler takes a numeric string such as "600" as the integer.
        encryption["kmsDataKeyReusePeriodSeconds"] = int(cfn_encryption["KmsDataKeyReusePeriodSeconds"])
    invalid = _sfn._encryption_configuration_error(encryption)
    if invalid:
        raise _sfn_service_error(invalid)
    return _sfn._stored_encryption(encryption)


def _sfn_attrs(arn, name):
    """Ref is the ARN; Fn::GetAtt serves Arn, Name and StateMachineRevisionId,
    the revision the record carries (rotated by every create and update)."""
    attrs = {"Arn": arn, "Name": name}
    sm = _sfn._state_machines.get(arn)
    if sm and sm.get("revisionId"):
        attrs["StateMachineRevisionId"] = sm["revisionId"]
    return attrs


def _sfn_state_machine_create(logical_id, props, stack_name):
    name = props.get("StateMachineName") or _physical_name(stack_name, logical_id, max_len=80)
    role_arn = props.get("RoleArn", f"arn:aws:iam::{get_account_id()}:role/StepFunctionsRole")
    definition = _sfn_definition(props)
    sm_type = props.get("StateMachineType", "STANDARD")
    encryption = (_sfn_encryption(props["EncryptionConfiguration"])
                  if "EncryptionConfiguration" in props else _sfn._default_encryption())

    arn = f"arn:aws:states:{get_region()}:{get_account_id()}:stateMachine:{name}"
    ts = now_iso()
    # The record mirrors what CreateStateMachine writes, revision id and
    # version counter included, so versions published later behave the same
    # for a template-created machine. TracingConfiguration has no field in
    # the store and is accepted without effect.
    _sfn._state_machines[arn] = {
        "stateMachineArn": arn,
        "name": name,
        "definition": definition,
        "roleArn": role_arn,
        "type": sm_type,
        "creationDate": ts,
        "status": "ACTIVE",
        "loggingConfiguration": props.get("LoggingConfiguration", {"level": "OFF", "includeExecutionData": False}),
        "encryptionConfiguration": encryption,
        "revisionId": new_uuid(),
        "lastVersionNumber": 0,
    }
    tags = _sfn_tags(props)
    if tags:
        _sfn._tag_resource({"resourceArn": arn, "tags": tags})
    return arn, _sfn_attrs(arn, name)


def _sfn_state_machine_update(physical_id, old_props, new_props, stack_name,
                              logical_id=None):
    """Update a state machine in place through UpdateStateMachine, keeping
    its ARN (what Ref returns), its executions and its published versions.
    StateMachineName and StateMachineType require replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-stepfunctions-statemachine.html):
    ``_update_resource`` performs it before this runs. Definition,
    DefinitionSubstitutions, RoleArn, LoggingConfiguration,
    EncryptionConfiguration and Tags update without interruption. A template
    that drops EncryptionConfiguration leaves the machine's configuration as
    it is, as AWS does. TracingConfiguration is accepted without effect, the
    store has no field for it.
    """
    name = new_props.get("StateMachineName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=80
    )
    sm = _sfn._state_machines.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, sm.get("name") if sm else None,
        _sfn_state_machine_create, _sfn_state_machine_delete,
    )
    if replaced is not None:
        return replaced

    data = {
        "stateMachineArn": physical_id,
        "definition": _sfn_definition(new_props),
        "roleArn": new_props.get(
            "RoleArn", f"arn:aws:iam::{get_account_id()}:role/StepFunctionsRole"
        ),
    }
    # Sent only when the template speaks to the property: declared, or
    # dropped since the previous template, which reverts it to the default
    # the create applies. A logging configuration set outside the stack on a
    # machine whose template never declared one is left alone.
    logging = _declared_or_default(old_props, new_props, {
        "LoggingConfiguration": {"level": "OFF", "includeExecutionData": False}})
    if logging:
        data["loggingConfiguration"] = logging["LoggingConfiguration"]
    # EncryptionConfiguration is sent only when the new template declares it:
    # on AWS, dropping the block keeps the configuration the machine has.
    if "EncryptionConfiguration" in new_props:
        data["encryptionConfiguration"] = _sfn_encryption(new_props["EncryptionConfiguration"])
    resp = _sfn._update_state_machine(data)
    if resp[0] >= 400:
        raise ValueError(f"AWS::StepFunctions::StateMachine update failed: {resp[2]!r}")

    # Tags reconcile through TagResource / UntagResource as on AWS: keys the
    # template dropped are removed, the rest are written in place.
    old_tags = {t["key"]: t["value"] for t in _sfn_tags(old_props)}
    new_tags = {t["key"]: t["value"] for t in _sfn_tags(new_props)}
    if old_tags != new_tags:
        dropped = sorted(old_tags.keys() - new_tags.keys())
        if dropped:
            _sfn._untag_resource({"resourceArn": physical_id, "tagKeys": dropped})
        changed = [t for t in _sfn_tags(new_props) if old_tags.get(t["key"]) != t["value"]]
        if changed:
            _sfn._tag_resource({"resourceArn": physical_id, "tags": changed})
    return physical_id, _sfn_attrs(physical_id, name)


def _sfn_state_machine_delete(physical_id, props):
    _sfn._state_machines.pop(physical_id, None)
    _sfn._tags.pop(physical_id, None)


# ---------------------------------------------------------------------------
# AWS Certificate Manager (ACM)
# ---------------------------------------------------------------------------

def _acm_certificate_create(logical_id, props, stack_name):
    """Provision an AWS::CertificateManager::Certificate.

    Maps CFN props to acm._request_certificate: DomainName, SubjectAlternativeNames,
    ValidationMethod, Tags. Returns the CertificateArn as the physical id, so
    `Ref` resolves to the ARN (matching real CFN).
    """
    domain = props.get("DomainName", "")
    if not domain:
        raise ValueError(
            "AWS::CertificateManager::Certificate requires DomainName"
        )
    sans = props.get("SubjectAlternativeNames") or [domain]
    if isinstance(sans, str):
        sans = [sans]
    if domain not in sans:
        sans = [domain] + list(sans)
    method = props.get("ValidationMethod", "DNS")

    arn = _acm._cert_arn()
    now = now_iso()
    _acm._certificates[arn] = {
        "CertificateArn": arn,
        "DomainName": domain,
        "SubjectAlternativeNames": sans,
        "Status": "ISSUED",
        "Type": "AMAZON_ISSUED",
        "CreatedAt": now,
        "IssuedAt": now,
        "NotBefore": now,
        "NotAfter": _acm._future_iso(365 * 24 * 3600),
        "DomainValidationOptions": [_acm._validation_options(d, method) for d in sans],
        "ValidationMethod": method,
        "Tags": props.get("Tags", []),
        "Options": {
            "CertificateTransparencyLoggingPreference":
                (props.get("CertificateTransparencyLoggingPreference")
                 or (props.get("Options") or {}).get("CertificateTransparencyLoggingPreference")
                 or "ENABLED"),
        },
        "KeyAlgorithm": props.get("KeyAlgorithm", "RSA_2048"),
        "_pem_body": _acm._synthetic_pem(domain),
        "_pem_chain": "",
        "_private_key": "",
    }
    return arn, {"CertificateArn": arn, "Arn": arn}


def _acm_certificate_delete(physical_id, props):
    _acm._certificates.pop(physical_id, None)


# The properties that require replacing an AWS::CertificateManager::Certificate,
# each "Update requires: Replacement" on the resource reference.
_ACM_REPLACEMENT_PROPERTIES = (
    "CertificateAuthorityArn", "CertificateExport", "DomainName",
    "DomainValidationOptions", "KeyAlgorithm", "SubjectAlternativeNames",
)


def _acm_certificate_update(physical_id, old_props, new_props, stack_name,
                            logical_id=None):
    """Update a certificate in place, keeping its ARN (what ``Ref`` returns),
    its issue and expiry dates and its key material. ``Tags``,
    ``ValidationMethod`` and ``CertificateTransparencyLoggingPreference`` are
    "Update requires: No interruption" on the resource reference, which says
    of the last one: "Changing the certificate transparency logging
    preference will update the existing resource by calling
    UpdateCertificateOptions on the certificate. This action will not create
    a new resource."
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-certificatemanager-certificate.html).
    The create handler instead re-issued the certificate on any change, which
    moved its validity window and replaced the PEM the ACM read paths serve.
    A changed ``DomainName``, ``SubjectAlternativeNames``, ``KeyAlgorithm``,
    ``DomainValidationOptions``, ``CertificateAuthorityArn`` or
    ``CertificateExport`` requires replacement: the new certificate is
    requested before the old one is deleted, CloudFormation's replacement
    order. A ``ValidationMethod`` change regenerates ``DomainValidationOptions``
    the same way ``_acm_certificate_create`` derives them
    (``acm._validation_options`` per SAN); left stale, they kept describing
    the old method after ``describe_certificate`` had already started
    reporting the new one.
    """
    cert = _acm._certificates.get(physical_id)
    if cert is None or any(old_props.get(p) != new_props.get(p)
                           for p in _ACM_REPLACEMENT_PROPERTIES):
        created = _acm_certificate_create(
            logical_id or physical_id, new_props, stack_name)
        if cert is not None:
            _delete_predecessor(_acm_certificate_delete, physical_id, old_props)
        return created

    method = new_props.get("ValidationMethod", "DNS")
    if method != cert.get("ValidationMethod"):
        sans = cert.get("SubjectAlternativeNames") or [cert["DomainName"]]
        cert["DomainValidationOptions"] = [
            _acm._validation_options(d, method) for d in sans
        ]
    cert["ValidationMethod"] = method
    _acm._update_options({
        "CertificateArn": physical_id,
        "Options": {
            "CertificateTransparencyLoggingPreference":
                (new_props.get("CertificateTransparencyLoggingPreference")
                 or (new_props.get("Options") or {}).get(
                     "CertificateTransparencyLoggingPreference")
                 or "ENABLED"),
        },
    })
    _reconcile_tag_list(cert.setdefault("Tags", []), old_props, new_props)
    return physical_id, {"CertificateArn": physical_id, "Arn": physical_id}


# ---------------------------------------------------------------------------
# ELBv2 TargetGroup + ListenerRule
# ---------------------------------------------------------------------------

def _elbv2_target_group_create(logical_id, props, stack_name):
    """Provision an AWS::ElasticLoadBalancingV2::TargetGroup matching what
    `CreateTargetGroup` produces; physical id = TargetGroupArn."""
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=32)
    matcher = props.get("Matcher") or {}
    import random as _random
    import string as _string
    tid = "".join(_random.choices(_string.ascii_lowercase + _string.digits, k=16))
    arn = f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}:targetgroup/{name}/{tid}"
    tg = {
        "TargetGroupArn": arn,
        "TargetGroupName": name,
        "Protocol": props.get("Protocol", "HTTP"),
        "Port": int(props.get("Port", 80) or 80),
        "VpcId": props.get("VpcId", ""),
        "HealthCheckProtocol": props.get("HealthCheckProtocol", "HTTP"),
        "HealthCheckPort": props.get("HealthCheckPort", "traffic-port"),
        "HealthCheckEnabled": (
            props.get("HealthCheckEnabled", True)
            if isinstance(props.get("HealthCheckEnabled"), bool)
            else str(props.get("HealthCheckEnabled", "true")).lower() == "true"
        ),
        "HealthCheckPath": props.get("HealthCheckPath", "/"),
        "HealthCheckIntervalSeconds": int(props.get("HealthCheckIntervalSeconds", 30) or 30),
        "HealthCheckTimeoutSeconds": int(props.get("HealthCheckTimeoutSeconds", 5) or 5),
        "HealthyThresholdCount": int(props.get("HealthyThresholdCount", 5) or 5),
        "UnhealthyThresholdCount": int(props.get("UnhealthyThresholdCount", 2) or 2),
        "Matcher": {"HttpCode": matcher.get("HttpCode", "200")},
        "LoadBalancerArns": [],
        "TargetType": props.get("TargetType", "instance"),
    }
    _alb._tgs[arn] = tg
    _alb._targets[arn] = []
    # The ALB tag store holds a list of {Key, Value} for every resource type,
    # which is what DescribeTags iterates; a map here made that call raise on
    # any CloudFormation-created target group.
    _alb._tags[arn] = _elbv2_tags(props.get("Tags"))
    _alb._tg_attrs[arn] = [
        {"Key": a.get("Key", ""), "Value": a.get("Value", "")}
        for a in (props.get("TargetGroupAttributes") or [])
    ] or [
        {"Key": "deregistration_delay.timeout_seconds", "Value": "300"},
        {"Key": "stickiness.enabled", "Value": "false"},
        {"Key": "stickiness.type", "Value": "lb_cookie"},
    ]
    return arn, {
        "TargetGroupArn": arn,
        "TargetGroupName": name,
        "TargetGroupFullName": _alb._target_group_full_name_from_arn(arn),
    }


def _elbv2_target_group_delete(physical_id, props):
    _alb._tgs.pop(physical_id, None)
    _alb._targets.pop(physical_id, None)
    _alb._tags.pop(physical_id, None)
    _alb._tg_attrs.pop(physical_id, None)


# The health-check properties the target group stores, with the value the
# create applies when the template does not declare one, so a dropped
# property goes back to that default instead of keeping the old value.
_ELBV2_TG_HEALTH_CHECK = {
    "HealthCheckProtocol": ("HealthCheckProtocol", "HTTP", str),
    "HealthCheckPort": ("HealthCheckPort", "traffic-port", str),
    "HealthCheckPath": ("HealthCheckPath", "/", str),
    "HealthCheckIntervalSeconds": ("HealthCheckIntervalSeconds", 30, int),
    "HealthCheckTimeoutSeconds": ("HealthCheckTimeoutSeconds", 5, int),
    "HealthyThresholdCount": ("HealthyThresholdCount", 5, int),
    "UnhealthyThresholdCount": ("UnhealthyThresholdCount", 2, int),
}


def _elbv2_target_group_update(physical_id, old_props, new_props, stack_name,
                               logical_id=None):
    """Update a target group in place, keeping its ARN (what ``Ref`` returns)
    and the targets registered in it. The health-check properties,
    ``Matcher``, ``TargetGroupAttributes`` and ``Tags`` are "Update requires:
    No interruption" on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-elasticloadbalancingv2-targetgroup.html);
    ``Name``, ``Port``, ``Protocol``, ``ProtocolVersion``, ``TargetType``,
    ``VpcId`` and ``IpAddressType`` require replacement, which
    ``_update_resource`` performs before this runs; the registered targets
    go with the old group.
    """
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=32)
    tg = _alb._tgs.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, tg.get("TargetGroupName") if tg else None,
        _elbv2_target_group_create, _elbv2_target_group_delete,
    )
    if replaced is not None:
        return replaced

    for prop, (field, default, cast) in _ELBV2_TG_HEALTH_CHECK.items():
        value = new_props.get(prop, default)
        tg[field] = cast(value if value not in (None, "") else default)
    enabled = new_props.get("HealthCheckEnabled", True)
    tg["HealthCheckEnabled"] = (
        enabled if isinstance(enabled, bool) else str(enabled).lower() == "true")
    tg["Matcher"] = {"HttpCode": (new_props.get("Matcher") or {}).get("HttpCode", "200")}
    _elbv2_merge_attributes(
        _alb._tg_attrs.setdefault(physical_id, []),
        new_props.get("TargetGroupAttributes"),
    )
    _reconcile_tag_list(_alb._tags.setdefault(physical_id, []), old_props, new_props)
    return physical_id, {
        "TargetGroupArn": physical_id,
        "TargetGroupName": tg["TargetGroupName"],
        "TargetGroupFullName": _alb._target_group_full_name_from_arn(physical_id),
    }


def _flatten_listener_rule_conditions(cfn_conditions):
    """CFN ListenerRule Conditions accept both the flat `{Field, Values}` shape
    and the per-field nested config form (`PathPatternConfig.Values`,
    `HostHeaderConfig.Values`, `HttpHeaderConfig`, `HttpRequestMethodConfig`,
    `QueryStringConfig`, `SourceIpConfig`). MS' ALB stores the simple
    `{Field, Values}` form, so collapse the nested form into Values for the
    fields where it makes sense.
    """
    out = []
    for c in cfn_conditions or []:
        field = c.get("Field", "")
        values = c.get("Values") or []
        config_key = {
            "path-pattern": "PathPatternConfig",
            "host-header": "HostHeaderConfig",
            "http-header": "HttpHeaderConfig",
            "http-request-method": "HttpRequestMethodConfig",
            "query-string": "QueryStringConfig",
            "source-ip": "SourceIpConfig",
        }.get(field)
        if not values and config_key and c.get(config_key):
            cfg = c[config_key]
            values = cfg.get("Values") or []
            if not values and field == "query-string" and cfg.get("Values") is None:
                values = [f"{q.get('Key','')}={q.get('Value','')}" for q in (cfg.get("Values") or [])]
        condition = {"Field": field, "Values": list(values)}
        header = c.get("HttpHeaderConfig") if field == "http-header" else None
        if header:
            condition = {"Field": field, "Values": [], "HttpHeaderConfig": {
                "HttpHeaderName": header.get("HttpHeaderName", ""), "Values": list(header.get("Values") or [])}}
        out.append(condition)
    return out


_LISTENER_RULE_TRANSFORM_CONFIGS = ("HostHeaderRewriteConfig", "UrlRewriteConfig")


def _schema_type(value):
    """The type name CloudFormation's schema check reports for a template value."""
    return "JSONArray" if isinstance(value, list) else "JSONObject" if isinstance(value, dict) else "String"


def _schema_integer_type(value):
    """The type CloudFormation's schema check reports for a value that is not
    an integer, or None. A string of digits passes, as a template scalar."""
    if isinstance(value, bool):
        return "Boolean"
    if isinstance(value, int):
        return None
    if isinstance(value, float):
        return "Float"
    if isinstance(value, str):
        return None if re.fullmatch(r"-?\d+", value) else "String"
    return _schema_type(value)


def _schema_string_errors(obj, keys, path):
    """String members holding an object or a list; numbers and booleans reach
    the schema check as strings."""
    return [(f"{path}/{key}", f"Property [{key}] expected type: String, found: {_schema_type(obj[key])}")
            for key in keys if isinstance(obj.get(key), (dict, list))]


def _listener_rule_rewrite_config_errors(config, path):
    errors = []
    if not isinstance(config, dict):
        return [(path, f"Property [{path.rsplit('/', 1)[-1]}] expected type: JSONObject, found: {_schema_type(config)}")]
    errors += [(path, f"Unsupported property [{key}]") for key in config if key != "Rewrites"]
    if "Rewrites" not in config:
        return errors + [(path, "Required property [Rewrites] not found")]
    rewrites = config["Rewrites"]
    if not isinstance(rewrites, list):
        return errors + [(f"{path}/Rewrites",
                          f"Property [Rewrites] expected type: JSONArray, found: {_schema_type(rewrites)}")]
    canonical = [json.dumps(rewrite, sort_keys=True) for rewrite in rewrites]
    if len(set(canonical)) != len(canonical):
        errors.append((f"{path}/Rewrites", f"#/{path}/Rewrites: array items are not unique"))
    for j, rewrite in enumerate(rewrites):
        at = f"{path}/Rewrites/{j}"
        if not isinstance(rewrite, dict):
            errors.append((at, f"Property [{j}] expected type: JSONObject, found: {_schema_type(rewrite)}"))
            continue
        errors += [(at, f"Required property [{key}] not found") for key in ("Regex", "Replace") if key not in rewrite]
        errors += _schema_string_errors(rewrite, ("Regex", "Replace"), at)
        errors += [(at, f"Unsupported property [{key}]") for key in rewrite if key not in ("Regex", "Replace")]
    return errors


def listener_rule_transforms_schema_errors(transforms):
    """(path under Properties, reason) for each way ``Transforms`` breaks the
    AWS::ElasticLoadBalancingV2::ListenerRule resource schema. CloudFormation
    checks the schema before provisioning anything and reports each problem
    as a PROPERTY_VALIDATION event; the reasons are AWS's."""
    if transforms is _NO_VALUE_SENTINEL():
        return []
    if not isinstance(transforms, list):
        return [("Transforms", f"Property [Transforms] expected type: JSONArray, found: {_schema_type(transforms)}")]
    errors = []
    # The schema marks Transforms "insertionOrder": false, and AWS reports the
    # items' indices after sorting them by their JSON with sorted keys.
    for i, item in enumerate(sorted(transforms, key=lambda t: json.dumps(t, sort_keys=True))):
        path = f"Transforms/{i}"
        if not isinstance(item, dict):
            # Neither oneOf branch's "required" applies to a non-object, so both match.
            errors += [(path, f"Property [{i}] expected type: JSONObject, found: {_schema_type(item)}"),
                       (path, f"#/Transforms/{i}: #: 2 subschemas matched instead of one")]
            continue
        if "Type" not in item:
            errors.append((path, "Required property [Type] not found"))
        errors += _schema_string_errors(item, ("Type",), path)
        errors += [(path, f"Unsupported property [{key}]") for key in item
                   if key != "Type" and key not in _LISTENER_RULE_TRANSFORM_CONFIGS]
        configs = [c for c in _LISTENER_RULE_TRANSFORM_CONFIGS if c in item]
        if not configs:
            errors += [(path, f"Required property [{c}] not found") for c in _LISTENER_RULE_TRANSFORM_CONFIGS]
        elif len(configs) > 1:
            errors.append((path, f"#/Transforms/{i}: #: 2 subschemas matched instead of one"))
        for config in configs:
            errors += _listener_rule_rewrite_config_errors(item[config], f"{path}/{config}")
    canonical = [json.dumps(item, sort_keys=True) for item in transforms]
    if len(set(canonical)) != len(canonical):
        errors.append(("Transforms", "#/Transforms: array items are not unique"))
    return errors


def _template_string(value):
    """A template scalar as the handler receives it: booleans as true/false."""
    return str(value).lower() if isinstance(value, bool) else str(value)


def _elbv2_handler_error(message):
    """The resource status reason AWS's ListenerRule handler reports for an
    ELBv2 request it refuses: the service message with the SDK's details."""
    return ValueError(f'Resource handler returned message: "{_sdk_error(message, "ElasticLoadBalancingV2", 400)}" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: InvalidRequest)")


def _elbv2_listener_rule_transforms(props):
    """CFN ``Transforms`` in the API's RuleTransform shape, as the ALB service
    stores CreateRule's. The stack has checked them against the resource
    schema; the handler then sends them to the API, which refuses them with
    its own messages. Template scalars reach it as strings. Transforms built
    from another resource's values are only known here, so the schema is
    checked again."""
    schema = listener_rule_transforms_schema_errors(props.get("Transforms") or [])
    if schema:
        raise ValueError(schema[0][1])
    transforms = []
    for raw in props.get("Transforms") or []:
        transform = {"Type": _template_string(raw["Type"])}
        for config in _alb._TRANSFORM_CONFIG_KEYS.values():
            if config in raw:
                transform[config] = {"Rewrites": [
                    {"Regex": _template_string(r["Regex"]), "Replace": _template_string(r["Replace"])}
                    for r in raw[config]["Rewrites"]
                ]}
        transforms.append(transform)
    problem = _alb._transforms_model_error(transforms) or _alb._transforms_problem(transforms)
    if problem:
        raise _elbv2_handler_error(problem)
    return transforms


def _elbv2_listener_rule_create(logical_id, props, stack_name):
    """Provision an AWS::ElasticLoadBalancingV2::ListenerRule. Conditions and
    Actions match the shape MS' ALB stores in `_alb._rules`.
    """
    l_arn = props.get("ListenerArn", "")
    if not l_arn:
        raise ValueError("AWS::ElasticLoadBalancingV2::ListenerRule requires ListenerArn")
    if l_arn not in _alb._listeners:
        raise ValueError(f"Listener '{l_arn}' not found for ListenerRule {logical_id}")
    listener = _alb._listeners[l_arn]
    lb_arn = listener["LoadBalancerArn"]
    lb_name = _alb._lbs[lb_arn]["LoadBalancerName"]
    lb_id = _alb._load_balancer_id_from_arn(lb_arn)
    l_id = _alb._listener_id_from_arn(l_arn)
    transforms = _elbv2_listener_rule_transforms(props)
    import random as _random
    import string as _string
    rule_id = "".join(_random.choices(_string.ascii_lowercase + _string.digits, k=16))
    rule_arn = (f"arn:aws:elasticloadbalancing:{get_region()}:{get_account_id()}"
                f":listener-rule/app/{lb_name}/{lb_id}/{l_id}/{rule_id}")
    # CFN Actions: list of dicts with Type, Order, TargetGroupArn / RedirectConfig
    # / FixedResponseConfig. MS' native shape matches this directly.
    rule = {
        "RuleArn": rule_arn,
        "ListenerArn": l_arn,
        "Priority": str(props.get("Priority", 1)),
        "Conditions": _flatten_listener_rule_conditions(props.get("Conditions") or []),
        "Actions": _elbv2_listener_actions(props, None, prop="Actions"),
        "IsDefault": False,
        "Transforms": transforms,
    }
    _alb._rules[rule_arn] = rule
    _alb._sync_target_group_load_balancers(lb_arn)
    return rule_arn, {"RuleArn": rule_arn}


def _elbv2_listener_rule_delete(physical_id, props):
    rule = _alb._rules.pop(physical_id, None)
    if rule:
        _alb._sync_target_group_load_balancers(
            _alb._listeners.get(rule.get("ListenerArn"), {}).get("LoadBalancerArn"))


def _elbv2_listener_rule_update(physical_id, old_props, new_props, stack_name,
                                logical_id=None):
    """Update a listener rule in place, keeping its ARN (what ``Ref``
    returns). ``Actions``, ``Conditions``, ``Priority`` and ``Transforms`` are
    "Update requires: No interruption" and only ``ListenerArn`` requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-elasticloadbalancingv2-listenerrule.html);
    a rule ARN carries its listener, so moving one is a replacement under a
    new physical id. ``Tags`` are left alone, because the create handler does
    not store a rule's tags either.
    """
    rule = _alb._rules.get(physical_id)
    if rule is None or rule.get("ListenerArn") != new_props.get("ListenerArn"):
        created = _elbv2_listener_rule_create(
            logical_id or physical_id, new_props, stack_name)
        if rule is not None:
            _delete_predecessor(_elbv2_listener_rule_delete, physical_id, old_props)
        return created

    transforms = _elbv2_listener_rule_transforms(new_props)
    rule["Priority"] = str(new_props.get("Priority", 1))
    rule["Conditions"] = _flatten_listener_rule_conditions(new_props.get("Conditions") or [])
    rule["Actions"] = _elbv2_listener_actions(new_props, None, prop="Actions")
    rule["Transforms"] = transforms
    _alb._sync_target_group_load_balancers(_alb._listeners.get(rule["ListenerArn"], {}).get("LoadBalancerArn"))
    return physical_id, {"RuleArn": physical_id}


# ---------------------------------------------------------------------------
# Cloud Map (AWS::ServiceDiscovery::*)
#
# Every handler goes through the servicediscovery module's own functions, so a
# stack-created namespace gets its Route 53 hosted zone and a service or
# instance the same record the API writes. Ref, Fn::GetAtt and the
# replacement properties follow the CloudFormation Template Reference pages for
# the five types. Tags are "Updates are not supported" on every taggable type,
# so an update leaves them as created.
# ---------------------------------------------------------------------------

_SD_NAMESPACE_TYPES = {
    "HTTP": "AWS::ServiceDiscovery::HttpNamespace",
    "DNS_PRIVATE": "AWS::ServiceDiscovery::PrivateDnsNamespace",
    "DNS_PUBLIC": "AWS::ServiceDiscovery::PublicDnsNamespace",
}


def _sd_result(response, what, missing_ok=False):
    """The parsed body of a servicediscovery call, or ValueError naming
    ``what``. With ``missing_ok`` a 404 (resource already gone) returns None."""
    status, _, body = response
    if status == 404 and missing_ok:
        return None
    if status >= 400:
        raise ValueError(f"{what} failed: {body!r}")
    return json.loads(body) if body else {}


def _sd_soa_ttl(props):
    return ((((props.get("Properties") or {}).get("DnsProperties") or {})
             .get("SOA") or {}).get("TTL"))


def _sd_namespace_attrs(namespace):
    attrs = {"Id": namespace["Id"], "Arn": namespace["Arn"]}
    zone_id = (namespace.get("Properties") or {}).get("DnsProperties", {}).get("HostedZoneId")
    if zone_id:
        attrs["HostedZoneId"] = zone_id
    return attrs


def _sd_namespace_create_for(ns_type):
    """The create handler for one of the three namespace types."""
    resource_type = _SD_NAMESPACE_TYPES[ns_type]

    def create(logical_id, props, stack_name):
        name = props.get("Name")
        if not name:
            raise ValueError(f"{resource_type} requires Name")
        namespace, err = _sd._create_namespace_record(
            name, ns_type, props.get("Description"), props.get("Tags"),
            _sd_soa_ttl(props) if ns_type != "HTTP" else None,
            props.get("Vpc") if ns_type == "DNS_PRIVATE" else None,
        )
        if err:
            raise ValueError(f"{resource_type} create failed: {err[2]!r}")
        return namespace["Id"], _sd_namespace_attrs(namespace)

    return create


def _sd_namespace_update_for(ns_type):
    """The update handler for one of the three namespace types. Name, and Vpc
    on a private namespace, require replacement; the namespace id is
    generated, so the new namespace is created before the old one is
    removed. Description and the SOA TTL change in place."""
    resource_type = _SD_NAMESPACE_TYPES[ns_type]
    create = _sd_namespace_create_for(ns_type)

    def update(physical_id, old_props, new_props, stack_name, logical_id=None):
        namespace = _sd._namespaces.get(physical_id)
        if (namespace is None or new_props.get("Name") != namespace["Name"]
                or new_props.get("Vpc") != old_props.get("Vpc")):
            created = create(logical_id or physical_id, new_props, stack_name)
            if namespace is not None:
                _delete_predecessor(_sd_namespace_delete, physical_id, old_props)
            return created
        change = {}
        if "Description" in new_props or "Description" in old_props:
            change["Description"] = new_props.get("Description")
        ttl = _sd_soa_ttl(new_props)
        if ttl is not None and ns_type != "HTTP":
            change["Properties"] = {"DnsProperties": {"SOA": {"TTL": ttl}}}
        if change:
            _sd_result(_sd._update_namespace({"Id": physical_id, "Namespace": change}),
                       f"{resource_type} update")
        return physical_id, _sd_namespace_attrs(namespace)

    return update


def _sd_namespace_delete(physical_id, props):
    _sd_result(_sd._delete_namespace({"Id": physical_id}),
               "AWS::ServiceDiscovery namespace delete", missing_ok=True)


# UpdateService's members, each reverting to None when the template drops it.
_SD_SERVICE_UPDATABLE = {"Description": None, "DnsConfig": None, "HealthCheckConfig": None}


def _sd_string_map(values):
    """A Cloud Map attribute map: string keys and string values."""
    return {str(k): str(v) for k, v in (values or {}).items()}


def _sd_service_name(props, stack_name, logical_id):
    # Inference: AWS documents no format for a generated service name; a
    # Cloud Map DNS label is at most 63 characters.
    return props.get("Name") or _physical_name(stack_name, logical_id, max_len=63)


def _sd_service_namespace_id(props):
    return props.get("NamespaceId") or (props.get("DnsConfig") or {}).get("NamespaceId")


def _sd_service_attrs(service):
    return {"Id": service["Id"], "Arn": service["Arn"], "Name": service["Name"]}


def _sd_service_create(logical_id, props, stack_name):
    payload = {
        key: props[key]
        for key in ("Description", "DnsConfig", "HealthCheckConfig", "HealthCheckCustomConfig", "Tags")
        if key in props
    }
    payload["Name"] = _sd_service_name(props, stack_name, logical_id)
    payload["NamespaceId"] = _sd_service_namespace_id(props)
    service = _sd_result(_sd._create_service(payload),
                         "AWS::ServiceDiscovery::Service create")["Service"]
    if props.get("ServiceAttributes"):
        _sd_result(_sd._update_service_attributes({
            "ServiceId": service["Id"],
            "Attributes": _sd_string_map(props["ServiceAttributes"]),
        }), "AWS::ServiceDiscovery::Service ServiceAttributes")
    return service["Id"], _sd_service_attrs(service)


def _sd_service_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Name, NamespaceId, Type and HealthCheckCustomConfig require
    replacement; the service id is generated, so the new service is created
    before the old one is removed. Description, DnsConfig, HealthCheckConfig
    and ServiceAttributes change in place."""
    logical_id = logical_id or physical_id
    service = _sd._services.get(physical_id)
    if (service is None
            or _sd_service_name(new_props, stack_name, logical_id) != service["Name"]
            or _sd_service_namespace_id(new_props) != service["NamespaceId"]
            or new_props.get("Type") != old_props.get("Type")
            or new_props.get("HealthCheckCustomConfig") != old_props.get("HealthCheckCustomConfig")):
        created = _sd_service_create(logical_id, new_props, stack_name)
        if service is not None:
            _delete_predecessor(_sd_service_delete, physical_id, old_props)
        return created
    change = _declared_or_default(old_props, new_props, _SD_SERVICE_UPDATABLE)
    if change:
        _sd_result(_sd._update_service({"Id": physical_id, "Service": change}),
                   "AWS::ServiceDiscovery::Service update")
    old_attrs = _sd_string_map(old_props.get("ServiceAttributes"))
    new_attrs = _sd_string_map(new_props.get("ServiceAttributes"))
    dropped = sorted(old_attrs.keys() - new_attrs.keys())
    if dropped:
        _sd_result(_sd._delete_service_attributes({"ServiceId": physical_id, "Attributes": dropped}),
                   "AWS::ServiceDiscovery::Service ServiceAttributes")
    if new_attrs and new_attrs != old_attrs:
        _sd_result(_sd._update_service_attributes({"ServiceId": physical_id, "Attributes": new_attrs}),
                   "AWS::ServiceDiscovery::Service ServiceAttributes")
    return physical_id, _sd_service_attrs(service)


def _sd_service_delete(physical_id, props):
    _sd_result(_sd._delete_service({"Id": physical_id}),
               "AWS::ServiceDiscovery::Service delete", missing_ok=True)


def _sd_instance_id(props, stack_name, logical_id):
    # Inference: AWS documents no format for a generated instance id.
    return props.get("InstanceId") or _physical_name(stack_name, logical_id, max_len=64)


def _sd_register_instance(instance_id, props):
    _sd_result(_sd._register_instance({
        "ServiceId": props.get("ServiceId", ""),
        "InstanceId": instance_id,
        "Attributes": _sd_string_map(props.get("InstanceAttributes")),
    }), "AWS::ServiceDiscovery::Instance register")


def _sd_instance_create(logical_id, props, stack_name):
    """Register the instance. An id already registered in the service is
    refused, so a template cannot take over an instance registered outside
    the stack (inference: RegisterInstance upserts, and AWS documents no
    CloudFormation behaviour for an existing id)."""
    instance_id = _sd_instance_id(props, stack_name, logical_id)
    service_id = props.get("ServiceId", "")
    if instance_id in _sd._instances.get(service_id, {}):
        raise ValueError(
            f"AWS::ServiceDiscovery::Instance {instance_id} is already registered "
            f"in service {service_id}"
        )
    _sd_register_instance(instance_id, props)
    return instance_id, {}


def _sd_instance_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """InstanceId and ServiceId require replacement. A ServiceId change keeps
    a user-chosen InstanceId, so the predecessor delete is queued even when
    the physical id is unchanged; the engine treats that as a replacement.
    InstanceAttributes re-register the instance in place."""
    logical_id = logical_id or physical_id
    instance_id = _sd_instance_id(new_props, stack_name, logical_id)
    if instance_id != physical_id or new_props.get("ServiceId") != old_props.get("ServiceId"):
        created = _sd_instance_create(logical_id, new_props, stack_name)
        _delete_predecessor(_sd_instance_delete, physical_id, old_props)
        return created
    _sd_register_instance(physical_id, new_props)
    return physical_id, {}


def _sd_instance_delete(physical_id, props):
    _sd_result(_sd._deregister_instance({
        "ServiceId": props.get("ServiceId", ""),
        "InstanceId": physical_id,
    }), "AWS::ServiceDiscovery::Instance deregister", missing_ok=True)


# ---------------------------------------------------------------------------
# EFS (AWS::EFS::*) — through efs.py; create-only properties are replaced by the engine.
# ---------------------------------------------------------------------------

def _efs_result(response, what, missing_ok=False):
    """The parsed body of an efs call; a 404 returns None when ``missing_ok``."""
    status, _, body = response
    if status == 404 and missing_ok:
        return None
    if status >= 400:
        raise ValueError(f"{what} failed: {body!r}")
    return json.loads(body) if body else {}


def _efs_policy_json(policy):
    return policy if isinstance(policy, str) else json.dumps(policy)


def _efs_refresh_name(record):
    """``Name`` follows the ``Name`` tag, as at create."""
    record["Name"] = next(
        (t["Value"] for t in record.get("Tags", []) if t.get("Key") == "Name"), "")


def _efs_file_system_attrs(fs):
    return {"Arn": fs["FileSystemArn"], "FileSystemId": fs["FileSystemId"]}


def _efs_put_backup_policy(fs_id, policy):
    _efs_result(_efs._put_backup_policy(fs_id, {"BackupPolicy": policy}),
                "AWS::EFS::FileSystem BackupPolicy")


def _efs_put_lifecycle_policies(fs_id, policies):
    _efs_result(_efs._put_lifecycle_configuration(fs_id, {"LifecyclePolicies": policies}),
                "AWS::EFS::FileSystem LifecyclePolicies")


def _efs_put_file_system_policy(fs_id, props):
    body = {"Policy": _efs_policy_json(props["FileSystemPolicy"])}
    if "BypassPolicyLockoutSafetyCheck" in props:
        body["BypassPolicyLockoutSafetyCheck"] = _cfn_bool(props["BypassPolicyLockoutSafetyCheck"])
    _efs_result(_efs._put_file_system_policy(fs_id, body), "AWS::EFS::FileSystem FileSystemPolicy")


def _efs_put_protection(fs_id, protection):
    _efs_result(_efs._update_file_system_protection(fs_id, dict(protection or {})),
                "AWS::EFS::FileSystem FileSystemProtection")


def _efs_replication_destinations(configuration):
    """The API Destinations, without the read-only Status and StatusMessage."""
    return [
        {k: v for k, v in destination.items() if k not in ("Status", "StatusMessage")}
        for destination in (configuration or {}).get("Destinations") or []
    ]


def _efs_create_replication(fs_id, configuration):
    _efs_result(
        _efs._create_replication_configuration(
            fs_id, {"Destinations": _efs_replication_destinations(configuration)}),
        "AWS::EFS::FileSystem ReplicationConfiguration")


def _efs_delete_replication(fs_id):
    _efs_result(_efs._delete_replication_configuration(fs_id, {}),
                "AWS::EFS::FileSystem ReplicationConfiguration delete", missing_ok=True)


def _efs_file_system_create(logical_id, props, stack_name):
    # No CreationToken: a repeated one would return the predecessor on a replacement.
    body = {
        key: props[key]
        for key in ("PerformanceMode", "ThroughputMode", "KmsKeyId",
                    "ProvisionedThroughputInMibps", "AvailabilityZoneName")
        if key in props
    }
    if "Encrypted" in props:
        body["Encrypted"] = _cfn_bool(props["Encrypted"])
    if "FileSystemTags" in props:
        body["Tags"] = props["FileSystemTags"]
    fs = _efs_result(_efs._create_file_system(body), "AWS::EFS::FileSystem create")
    fs_id = fs["FileSystemId"]
    if props.get("LifecyclePolicies"):
        _efs_put_lifecycle_policies(fs_id, props["LifecyclePolicies"])
    if props.get("BackupPolicy"):
        _efs_put_backup_policy(fs_id, props["BackupPolicy"])
    if props.get("FileSystemPolicy"):
        _efs_put_file_system_policy(fs_id, props)
    if props.get("FileSystemProtection"):
        _efs_put_protection(fs_id, props["FileSystemProtection"])
    if props.get("ReplicationConfiguration"):
        _efs_create_replication(fs_id, props["ReplicationConfiguration"])
    return fs_id, _efs_file_system_attrs(fs)


def _efs_file_system_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """The in-place properties; the create-only ones are replaced by the engine."""
    fs = _efs._file_systems.get(physical_id)
    if fs is None:
        return _efs_file_system_create(logical_id or physical_id, new_props, stack_name)
    throughput = {}
    for key, default in (("ThroughputMode", "bursting"), ("ProvisionedThroughputInMibps", None)):
        if new_props.get(key) != old_props.get(key):
            if key in new_props:
                throughput[key] = new_props[key]
            elif default is not None:
                throughput[key] = default
    if throughput:
        _efs_result(_efs._update_file_system(physical_id, throughput),
                    "AWS::EFS::FileSystem update")
    if new_props.get("LifecyclePolicies") != old_props.get("LifecyclePolicies"):
        _efs_put_lifecycle_policies(physical_id, new_props.get("LifecyclePolicies") or [])
    if new_props.get("BackupPolicy") != old_props.get("BackupPolicy"):
        _efs_put_backup_policy(physical_id, new_props.get("BackupPolicy") or {"Status": "DISABLED"})
    if new_props.get("FileSystemPolicy") != old_props.get("FileSystemPolicy"):
        if new_props.get("FileSystemPolicy"):
            _efs_put_file_system_policy(physical_id, new_props)
        else:
            _efs_result(_efs._delete_file_system_policy(physical_id),
                        "AWS::EFS::FileSystem FileSystemPolicy")
    if new_props.get("FileSystemProtection") != old_props.get("FileSystemProtection"):
        _efs_put_protection(physical_id, new_props.get("FileSystemProtection")
                            or {"ReplicationOverwriteProtection": "ENABLED"})
    if new_props.get("ReplicationConfiguration") != old_props.get("ReplicationConfiguration"):
        _efs_delete_replication(physical_id)
        if new_props.get("ReplicationConfiguration"):
            _efs_create_replication(physical_id, new_props["ReplicationConfiguration"])
    _reconcile_tag_list(fs.setdefault("Tags", []), old_props, new_props, prop="FileSystemTags")
    _efs_refresh_name(fs)
    return physical_id, _efs_file_system_attrs(fs)


def _efs_file_system_delete(physical_id, props):
    # A replicating file system cannot be deleted; the destination stays, as on AWS.
    _efs_delete_replication(physical_id)
    _efs_result(_efs._delete_file_system(physical_id),
                "AWS::EFS::FileSystem delete", missing_ok=True)


def _efs_mount_target_attrs(mount_target):
    # Id is the file system id (template reference); IPV6_ONLY has no IpAddress.
    attrs = {"Id": mount_target["FileSystemId"]}
    if "IpAddress" in mount_target:
        attrs["IpAddress"] = mount_target["IpAddress"]
    return attrs


def _efs_mount_target_create(logical_id, props, stack_name):
    body = {
        "FileSystemId": _efs._fs_id_from(props.get("FileSystemId")),
        "SubnetId": props.get("SubnetId", ""),
        "SecurityGroups": list(props.get("SecurityGroups") or []),
    }
    for key in ("IpAddress", "Ipv6Address", "IpAddressType"):
        if props.get(key):
            body[key] = props[key]
    mount_target = _efs_result(_efs._create_mount_target(body), "AWS::EFS::MountTarget create")
    return mount_target["MountTargetId"], _efs_mount_target_attrs(mount_target)


def _efs_mount_target_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """SecurityGroups change in place; the rest is replaced by the engine."""
    mount_target = _efs._mount_targets.get(physical_id)
    if mount_target is None:
        return _efs_mount_target_create(logical_id or physical_id, new_props, stack_name)
    if new_props.get("SecurityGroups") != old_props.get("SecurityGroups"):
        _efs_result(_efs._modify_mount_target_security_groups(
            physical_id, {"SecurityGroups": list(new_props.get("SecurityGroups") or [])}),
            "AWS::EFS::MountTarget SecurityGroups")
    return physical_id, _efs_mount_target_attrs(mount_target)


def _efs_mount_target_delete(physical_id, props):
    _efs_result(_efs._delete_mount_target(physical_id),
                "AWS::EFS::MountTarget delete", missing_ok=True)


def _efs_posix_user(user):
    """The API types Uid, Gid and SecondaryGids as numbers; templates write strings."""
    user = copy.deepcopy(user)
    for key in ("Uid", "Gid"):
        if key in user:
            user[key] = int(user[key])
    if "SecondaryGids" in user:
        user["SecondaryGids"] = [int(gid) for gid in user["SecondaryGids"]]
    return user


def _efs_root_directory(root):
    root = copy.deepcopy(root)
    info = root.get("CreationInfo")
    if info:
        for key in ("OwnerUid", "OwnerGid"):
            if key in info:
                info[key] = int(info[key])
    return root


def _efs_access_point_attrs(access_point):
    return {"AccessPointId": access_point["AccessPointId"], "Arn": access_point["AccessPointArn"]}


def _efs_access_point_create(logical_id, props, stack_name):
    body = {"FileSystemId": _efs._fs_id_from(props.get("FileSystemId"))}
    if props.get("PosixUser"):
        body["PosixUser"] = _efs_posix_user(props["PosixUser"])
    if props.get("RootDirectory"):
        body["RootDirectory"] = _efs_root_directory(props["RootDirectory"])
    if props.get("ClientToken"):
        body["ClientToken"] = props["ClientToken"]
    if "AccessPointTags" in props:
        body["Tags"] = props["AccessPointTags"]
    access_point = _efs_result(_efs._create_access_point(body), "AWS::EFS::AccessPoint create")
    return access_point["AccessPointId"], _efs_access_point_attrs(access_point)


def _efs_access_point_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """AccessPointTags change in place; the rest is replaced by the engine."""
    access_point = _efs._access_points.get(physical_id)
    if access_point is None:
        return _efs_access_point_create(logical_id or physical_id, new_props, stack_name)
    _reconcile_tag_list(access_point.setdefault("Tags", []), old_props, new_props,
                        prop="AccessPointTags")
    _efs_refresh_name(access_point)
    return physical_id, _efs_access_point_attrs(access_point)


def _efs_access_point_delete(physical_id, props):
    _efs_result(_efs._delete_access_point(physical_id),
                "AWS::EFS::AccessPoint delete", missing_ok=True)


# ---------------------------------------------------------------------------
# Route53 HostedZone
# ---------------------------------------------------------------------------

def _r53_hosted_zone_create(logical_id, props, stack_name):
    zone_name = props.get("Name", "")
    if not zone_name.endswith("."):
        zone_name += "."

    zone_id = _r53._zone_id()
    caller_ref = new_uuid()

    _r53._zones[zone_id] = {
        "id": zone_id,
        "name": zone_name,
        "caller_reference": caller_ref,
        "comment": (props.get("HostedZoneConfig", {}) or {}).get("Comment", ""),
        "private": False,
    }
    _r53._records[zone_id] = _r53._default_records(zone_name)
    _r53._caller_refs[caller_ref] = zone_id
    return zone_id, {"Id": zone_id, "NameServers": ["ns-1.awsdns-01.org", "ns-2.awsdns-02.co.uk"]}


def _r53_hosted_zone_delete(physical_id, props):
    _r53._zones.pop(physical_id, None)
    _r53._records.pop(physical_id, None)


def _r53_hosted_zone_update(physical_id, old_props, new_props, stack_name,
                            logical_id=None):
    """Update a hosted zone in place, keeping its id (what ``Ref`` and
    ``Fn::GetAtt Id`` return) and every record in it. ``HostedZoneConfig`` is
    "Update requires: No interruption" on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-route53-hostedzone.html),
    so a changed comment is written on the zone the stack already has; the
    create handler instead minted a second zone with a fresh id and the
    default NS and SOA records only, which orphaned every
    ``AWS::Route53::RecordSet`` that had been created in the first one. Only
    ``Name`` requires replacement, and a hosted-zone name is not unique, so
    the new zone is created before the old one is removed.
    """
    zone_name = new_props.get("Name", "")
    if not zone_name.endswith("."):
        zone_name += "."
    zone = _r53._zones.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        zone_name, zone.get("name") if zone else None,
        _r53_hosted_zone_create, _r53_hosted_zone_delete,
    )
    if replaced is not None:
        return replaced

    zone["comment"] = (new_props.get("HostedZoneConfig") or {}).get("Comment", "")
    return physical_id, {
        "Id": physical_id,
        "NameServers": ["ns-1.awsdns-01.org", "ns-2.awsdns-02.co.uk"],
    }


def _r53_normalize_hosted_zone_id(zone_ref: str) -> str:
    if not zone_ref:
        return ""
    z = str(zone_ref).strip()
    if z.startswith("/hostedzone/"):
        z = z[len("/hostedzone/"):]
    return z


def _r53_record_set_build_rs(props: dict) -> dict:
    name = _r53._normalise_name(str(props.get("Name", "") or ""))
    rtype = str(props.get("Type", "") or "").upper()
    if not name or not rtype:
        raise ValueError("CloudFormation properties 'Name' and 'Type' are required for AWS::Route53::RecordSet")
    rs: dict = {"Name": name, "Type": rtype}
    if props.get("SetIdentifier") not in (None, ""):
        rs["SetIdentifier"] = str(props["SetIdentifier"])
    if props.get("Weight") not in (None, ""):
        rs["Weight"] = int(props["Weight"])
    if props.get("Region"):
        rs["Region"] = str(props["Region"])
    if props.get("Failover"):
        rs["Failover"] = str(props["Failover"])
    if props.get("HealthCheckId"):
        rs["HealthCheckId"] = str(props["HealthCheckId"])
    if props.get("MultiValueAnswer") is not None:
        mv = props["MultiValueAnswer"]
        if isinstance(mv, str):
            rs["MultiValueAnswer"] = mv.lower() == "true"
        else:
            rs["MultiValueAnswer"] = bool(mv)
    geo = props.get("GeoLocation")
    if isinstance(geo, dict) and geo:
        rs["GeoLocation"] = {k: v for k, v in geo.items() if v not in (None, "", False)}
    crc = props.get("CidrRoutingConfig")
    if isinstance(crc, dict) and crc:
        rs["CidrRoutingConfig"] = crc
    ttl = props.get("TTL")
    if ttl not in (None, ""):
        rs["TTL"] = str(ttl)
    if props.get("ResourceRecords"):
        vals = []
        for rr in props["ResourceRecords"]:
            if isinstance(rr, dict):
                vals.append(str(rr.get("Value", "")))
            else:
                vals.append(str(rr))
        rs["ResourceRecords"] = vals
    at = props.get("AliasTarget")
    if isinstance(at, dict) and at:
        dns_name = str(at.get("DNSName", "") or "")
        if dns_name and not dns_name.endswith("."):
            dns_name += "."
        ev = at.get("EvaluateTargetHealth", False)
        if isinstance(ev, str):
            ev = ev.lower() == "true"
        rs["AliasTarget"] = {
            "HostedZoneId": str(at.get("HostedZoneId", "") or ""),
            "DNSName": dns_name,
            "EvaluateTargetHealth": bool(ev),
        }
    return rs


def _r53_resolve_hosted_zone_id(props: dict) -> str:
    hz_id = props.get("HostedZoneId")
    if hz_id not in (None, ""):
        return _r53_normalize_hosted_zone_id(str(hz_id))
    hz_name = props.get("HostedZoneName")
    if hz_name not in (None, ""):
        want = _r53._normalise_name(str(hz_name))
        with _r53._lock:
            for z in _r53._zones.values():
                if z["name"] == want:
                    return z["id"]
    raise ValueError("HostedZoneId or HostedZoneName is required for AWS::Route53::RecordSet")


def _r53_record_set_create(logical_id, props, stack_name):
    zone_id = _r53_resolve_hosted_zone_id(props)
    rs = _r53_record_set_build_rs(props)
    key = _r53._rs_key(rs)
    with _r53._lock:
        if zone_id not in _r53._zones:
            raise ValueError(f"No hosted zone with id '{zone_id}'")
        current = list(_r53._records.get(zone_id, []))
        if any(_r53._rs_key(r) == key for r in current):
            raise ValueError(
                f"Route 53 record already exists: {rs['Name']} type {rs['Type']} "
                f"set={rs.get('SetIdentifier', '')!r}"
            )
        current.append(rs)
        _r53._records[zone_id] = current
    fqdn = rs["Name"]
    return fqdn, {"Name": fqdn}


def _r53_record_set_delete(physical_id, props):
    zone_id = _r53_resolve_hosted_zone_id(props)
    rs = _r53_record_set_build_rs(props)
    key = _r53._rs_key(rs)
    with _r53._lock:
        if zone_id not in _r53._records:
            return
        _r53._records[zone_id] = [
            r for r in _r53._records[zone_id] if _r53._rs_key(r) != key
        ]


# ---------------------------------------------------------------------------
# CloudWatch Alarm (standard metric alarms)
# ---------------------------------------------------------------------------


def _cw_metric_data_queries(queries):
    """A template's Metrics as the MetricDataQuery list PutMetricAlarm stores."""
    if not queries:
        return []
    if not isinstance(queries, list):
        raise ValueError("AWS::CloudWatch::Alarm Properties.Metrics must be a list")

    def _as_bool(v):
        return v.lower() in ("true", "1") if isinstance(v, str) else bool(v)

    out = []
    for q in queries:
        if not isinstance(q, dict) or not q.get("Id"):
            raise ValueError("Each AWS::CloudWatch::Alarm Metrics entry requires an Id")
        item = {"Id": str(q["Id"])}
        stat = q.get("MetricStat")
        if stat:
            missing = [k for k in ("Metric", "Period", "Stat") if not stat.get(k)]
            if missing:
                raise ValueError(f"AWS::CloudWatch::Alarm Metrics entry {q['Id']} MetricStat requires {missing[0]}")
            metric = stat["Metric"]
            m = {k: metric[k] for k in ("Namespace", "MetricName") if metric.get(k)}
            if metric.get("Dimensions"):
                m["Dimensions"] = [{"Name": d["Name"], "Value": d["Value"]} for d in metric["Dimensions"]]
            item["MetricStat"] = {"Metric": m, "Period": int(stat["Period"]), "Stat": stat["Stat"]}
            if stat.get("Unit"):
                item["MetricStat"]["Unit"] = stat["Unit"]
        for key in ("Expression", "Label", "AccountId"):
            if q.get(key):
                item[key] = q[key]
        if q.get("ReturnData") is not None:
            item["ReturnData"] = _as_bool(q["ReturnData"])
        if q.get("Period") is not None:
            item["Period"] = int(q["Period"])
        out.append(item)
    return out


def _cw_alarm_handler_error(message):
    """The status reason AWS's AWS::CloudWatch::Alarm handler gives for a request CloudWatch refuses."""
    return ValueError(f'Resource handler returned message: "{_sdk_error(message, "CloudWatch", 400)}" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: GeneralServiceException)")


def _cw_metric_alarm_record(name, props):
    """The PutMetricAlarm-shaped record for a template's alarm properties.
    An existing alarm of that name keeps its state: CloudFormation leaves
    the state untouched on update and only rewrites the configuration."""
    metrics = _cw_metric_data_queries(props.get("Metrics"))
    metric_name = props.get("MetricName")
    namespace = props.get("Namespace")
    if metrics and metric_name:
        raise _cw_alarm_handler_error("MetricName should not be set if list of Metrics is set.")
    if not metrics and (not metric_name or not namespace):
        raise ValueError("MetricName and Namespace are required for AWS::CloudWatch::Alarm")
    comparison = props.get("ComparisonOperator")
    if not comparison:
        raise _cw_alarm_handler_error(
            "ComparisonOperator must be one of GreaterThanOrEqualToThreshold, GreaterThanThreshold, "
            "LessThanThreshold, LessThanOrEqualToThreshold")
    if props.get("Threshold") is None:
        raise ValueError("Threshold is required for AWS::CloudWatch::Alarm")

    period = int(props.get("Period", 60))
    eval_periods = int(props.get("EvaluationPeriods", 1))
    dta = props.get("DatapointsToAlarm")
    ext_stat = props.get("ExtendedStatistic") or None
    if isinstance(ext_stat, str) and not ext_stat.strip():
        ext_stat = None
    statistic = props.get("Statistic") or "Average"

    dims = props.get("Dimensions") or []
    if not isinstance(dims, list):
        dims = []

    ae = props.get("ActionsEnabled", True)
    if isinstance(ae, str):
        ae = ae.lower() not in ("false", "0", "no")

    def _as_str_list(key):
        v = props.get(key) or []
        if isinstance(v, list):
            return [str(x) for x in v]
        if v in (None, ""):
            return []
        return [str(v)]

    alarm_actions = _as_str_list("AlarmActions")
    ok_actions = _as_str_list("OKActions")
    insuff_actions = _as_str_list("InsufficientDataActions")
    treat = props.get("TreatMissingData", "missing") or "missing"

    alarm = {
        "AlarmName": name,
        "AlarmArn": f"arn:aws:cloudwatch:{get_region()}:{get_account_id()}:alarm:{name}",
        "AlarmDescription": props.get("AlarmDescription", "") or "",
        "MetricName": metric_name,
        "Namespace": namespace,
        "Statistic": statistic,
        "ExtendedStatistic": ext_stat,
        "Period": period,
        "EvaluationPeriods": eval_periods,
        "Threshold": float(props["Threshold"]),
        "ComparisonOperator": comparison,
        "TreatMissingData": treat,
        "StateValue": _cw._alarms[name]["StateValue"]
        if name in _cw._alarms
        else "INSUFFICIENT_DATA",
        "StateReason": _cw._alarms[name]["StateReason"]
        if name in _cw._alarms
        else "Unchecked: Initial alarm creation",
        "StateUpdatedTimestamp": _cw._alarms[name].get("StateUpdatedTimestamp", int(time.time()))
        if name in _cw._alarms
        else int(time.time()),
        "ActionsEnabled": ae,
        "AlarmActions": alarm_actions,
        "OKActions": ok_actions,
        "InsufficientDataActions": insuff_actions,
        "Dimensions": dims,
        "Unit": props.get("Unit"),
        "AlarmConfigurationUpdatedTimestamp": int(time.time()),
    }
    # AWS describes DatapointsToAlarm only while the template sets it.
    if dta is not None:
        alarm["DatapointsToAlarm"] = int(dta)
    if metrics:
        # As PutMetricAlarm with Metrics: no single-metric fields, Dimensions stays [].
        for key in ("MetricName", "Namespace", "Statistic", "Unit"):
            alarm.pop(key, None)
        if props.get("Period") is None:
            del alarm["Period"]
        alarm["Metrics"] = metrics
    return alarm


def _cw_metric_alarm_put(name, props):
    """Create or overwrite the alarm and apply the template's Tags. Every
    property but AlarmName is "No interruption", so create and update run the
    same path; Tags go through the tag store because PutMetricAlarm ignores
    Tags on an existing alarm (its reference: "To change the tags of an
    existing alarm, use TagResource or UntagResource")."""
    alarm = _cw_metric_alarm_record(name, props)
    _cw.cloudformation_put_metric_alarm(alarm)
    tags = props.get("Tags") or []
    _cw.cloudformation_set_metric_alarm_tags(
        name, [t for t in tags if isinstance(t, dict) and t.get("Key")]
    )
    return name, {"Arn": alarm["AlarmArn"]}


def _cw_metric_alarm_create(logical_id, props, stack_name):
    name = props.get("AlarmName") or _physical_name(stack_name, logical_id, max_len=255)
    return _cw_metric_alarm_put(name, props)


def _cw_metric_alarm_update(physical_id, old_props, new_props, stack_name,
                            logical_id=None):
    """Update an alarm in place as PutMetricAlarm does: the configuration is
    rewritten under the same name (what Ref returns) and the alarm state and
    history stay. AlarmName is the one property with "Update requires:
    Replacement"
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cloudwatch-alarm.html):
    a rename creates the new alarm before the old one is removed. An alarm
    deleted behind CloudFormation's back is recreated the same way.
    """
    name = new_props.get("AlarmName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=255
    )
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if physical_id in _cw._alarms else None,
        _cw_metric_alarm_create, _cw_metric_alarm_delete,
    )
    if replaced is not None:
        return replaced
    return _cw_metric_alarm_put(name, new_props)


def _cw_metric_alarm_delete(physical_id, props):
    _cw.cloudformation_delete_metric_alarm(physical_id, refuse_dependents=True)


# ---------------------------------------------------------------------------
# CloudWatch Dashboard
# ---------------------------------------------------------------------------


def _cw_dashboard_name(logical_id, props, stack_name):
    name = props.get("DashboardName") or _physical_name(
        stack_name, logical_id, max_len=255
    )
    if not isinstance(name, str) or not 1 <= len(name) <= 255:
        raise ValueError("DashboardName must be between 1 and 255 characters")
    return name


def _cw_dashboard_body(props):
    body = props.get("DashboardBody")
    if not isinstance(body, str) or not body:
        raise ValueError("DashboardBody is required for AWS::CloudWatch::Dashboard")
    return body


def _cw_dashboard_create(logical_id, props, stack_name):
    name = _cw_dashboard_name(logical_id, props, stack_name)
    _cw.cloudformation_put_dashboard(name, _cw_dashboard_body(props))
    return name, {}


def _cw_dashboard_update(physical_id, old_props, new_props, stack_name):
    # DashboardBody updates happen in place. DashboardName changes require
    # replacement, which we model by creating the new dashboard before
    # deleting the previous physical resource.
    name = new_props.get("DashboardName") or physical_id
    if not isinstance(name, str) or not 1 <= len(name) <= 255:
        raise ValueError("DashboardName must be between 1 and 255 characters")
    _cw.cloudformation_put_dashboard(name, _cw_dashboard_body(new_props))
    if name != physical_id:
        _delete_predecessor(_cw.cloudformation_delete_dashboard, physical_id)
    return name, {}


def _cw_dashboard_delete(physical_id, props):
    _cw.cloudformation_delete_dashboard(physical_id)


# ---------------------------------------------------------------------------
# ApiGatewayV2 Api
# ---------------------------------------------------------------------------

def _apigw_v2_api_props(props, stack_name, logical_id):
    """The mutable part of an API record from its template properties, with
    the create's defaults: what the create stores and what an update writes
    over the existing record."""
    # The HTTP default is the documented one; AWS requires the expression
    # for a WebSocket API, and "$request.body.action" is the emulator's own
    # fallback, the one its CreateApi uses.
    default_rse = ("$request.body.action" if props.get("ProtocolType") == "WEBSOCKET"
                   else "$request.method $request.path")
    return {
        "name": props.get("Name") or _physical_name(stack_name, logical_id, max_len=128),
        "routeSelectionExpression": props.get("RouteSelectionExpression", default_rse),
        "apiKeySelectionExpression": props.get("ApiKeySelectionExpression", "$request.header.x-api-key"),
        "disableSchemaValidation": props.get("DisableSchemaValidation", False),
        "disableExecuteApiEndpoint": props.get("DisableExecuteApiEndpoint", False),
        "version": props.get("Version", ""),
        "description": props.get("Description", ""),
    }


def _apigw_v2_cors(cfg):
    return {k[:1].lower() + k[1:]: v for k, v in cfg.items()}


def _apigw_v2_api_create(logical_id, props, stack_name):
    api_id = _apigw_v2._resolve_custom_api_id(props.get("Tags", {}), _apigw_v2._apis) or new_uuid()[:8]
    protocol = props.get("ProtocolType", "HTTP")
    api = {
        "apiId": api_id,
        "protocolType": protocol,
        "apiEndpoint": f"{_apigw_v2._api_endpoint_scheme(protocol)}://{api_id}.execute-api.{_MINISTACK_HOST}:{os.environ.get('GATEWAY_PORT', '4566')}",
        "createdDate": now_iso(),
        "tags": dict(props.get("Tags") or {}),
        **_apigw_v2_api_props(props, stack_name, logical_id),
    }
    if props.get("CorsConfiguration"):
        api["corsConfiguration"] = _apigw_v2_cors(props["CorsConfiguration"])
    _apigw_v2._apis[api_id] = api
    _apigw_v2._routes[api_id] = {}
    _apigw_v2._integrations[api_id] = {}
    _apigw_v2._stages[api_id] = {}
    _apigw_v2._deployments[api_id] = {}
    return api_id, {"ApiId": api_id, "ApiEndpoint": api["apiEndpoint"]}


def _apigw_v2_api_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an API in place: every property but ProtocolType is No
    interruption on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigatewayv2-api.html),
    so the update goes through the service's own UpdateApi and the record
    keeps its apiId, its apiEndpoint and the routes, integrations and
    stages stored under the id. The
    create fallback minted a new id on every change, which re-created every
    child that Refs the API, and with an ms-custom-id tag its second
    _resolve_custom_api_id call refused the pinned id as already in use and
    rolled the stack back. A property the template drops reverts to the
    create's default. ProtocolType requires replacement: the new API is
    created before the old one is removed (a pinned id cannot be replaced,
    and the create's own refusal fails the update)."""
    api = _apigw_v2._apis.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("ProtocolType", "HTTP"), api["protocolType"] if api else None,
        _apigw_v2_api_create, _apigw_v2_api_delete,
    )
    if replaced is not None:
        return replaced
    payload = _apigw_v2_api_props(new_props, stack_name, logical_id or physical_id)
    if new_props.get("CorsConfiguration"):
        payload["corsConfiguration"] = _apigw_v2_cors(new_props["CorsConfiguration"])
    resp = _apigw_v2._update_api(physical_id, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::ApiGatewayV2::Api update failed: {resp[2]!r}")
    if not new_props.get("CorsConfiguration"):
        # A dropped property reverts to the create's default, which for CORS
        # is no configuration at all. UpdateApi replaces a configuration and
        # cannot clear one — DeleteCorsConfiguration is the call that removes
        # it — so the removal happens here rather than inside UpdateApi.
        _apigw_v2._delete_cors_configuration(physical_id)
    _reconcile_tag_map(api.setdefault("tags", {}), old_props, new_props)
    return physical_id, {"ApiId": physical_id, "ApiEndpoint": api["apiEndpoint"]}


def _apigw_v2_api_delete(physical_id, props):
    _apigw_v2._apis.pop(physical_id, None)
    _apigw_v2._routes.pop(physical_id, None)
    _apigw_v2._integrations.pop(physical_id, None)
    _apigw_v2._stages.pop(physical_id, None)
    _apigw_v2._deployments.pop(physical_id, None)


# ---------------------------------------------------------------------------
# ApiGatewayV2 Stage
# ---------------------------------------------------------------------------

def _apigw_v2_stage_props(props):
    """The mutable part of a stage record from its template properties,
    with the create's defaults: what the create stores and what an update
    writes over the existing record."""
    return {
        "autoDeploy": props.get("AutoDeploy", False),
        "lastUpdatedDate": now_iso(),
        "stageVariables": props.get("StageVariables", {}),
        "description": props.get("Description", ""),
        "defaultRouteSettings": props.get("DefaultRouteSettings", {}),
        "routeSettings": props.get("RouteSettings", {}),
        "accessLogSettings": _apigw_v2_access_log_settings(props.get("AccessLogSettings")),
        "clientCertificateId": props.get("ClientCertificateId"),
        "deploymentId": props.get("DeploymentId"),
    }


def _apigw_v2_access_log_settings(settings):
    if not settings:
        return None
    return {k: settings[key] for k, key in (("destinationArn", "DestinationArn"), ("format", "Format"))
            if settings.get(key)}


def _apigw_v2_stage_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    stage_name = props.get("StageName", "$default")
    stage = {
        "stageName": stage_name,
        "createdDate": now_iso(),
        "tags": dict(props.get("Tags") or {}),
        **_apigw_v2_stage_props(props),
    }
    _apigw_v2._stages.setdefault(api_id, {})[stage_name] = stage
    # Ref uses the physical ID and AWS returns only the stage name. ApiId
    # stays in the resolved properties for update and delete, as for v1 stages.
    return stage_name, {"StageName": stage_name}


def _apigw_v2_stage_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a stage in place: every property but ApiId and StageName is No
    interruption on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigatewayv2-stage.html),
    so the update goes through the service's own UpdateStage, which keeps
    the name and the creation date and refreshes lastUpdatedDate. The
    create fallback rebuilt the
    record under the same name, which reset createdDate and the tags set
    through the service's own API. A property the template drops reverts to
    the create's default. ApiId and StageName require replacement: the new
    stage is created before the old one is removed."""
    api_id = old_props.get("ApiId", "")
    stage_name = old_props.get("StageName", "$default")
    stage = _apigw_v2._stages.get(api_id, {}).get(stage_name)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (new_props.get("ApiId", ""), new_props.get("StageName", "$default")),
        (api_id, stage_name) if stage else None,
        _apigw_v2_stage_create, _apigw_v2_stage_delete,
        delete_when_id_unchanged=True,
    )
    if replaced is not None:
        return replaced
    resp = _apigw_v2._update_stage(api_id, stage_name, _apigw_v2_stage_props(new_props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::ApiGatewayV2::Stage update failed: {resp[2]!r}")
    _reconcile_tag_map(stage.setdefault("tags", {}), old_props, new_props)
    # Keep legacy api/name physical IDs on in-place updates: changing the ID
    # alone would make the engine delete the still-current stage as a predecessor.
    return physical_id, {"StageName": stage_name}


def _apigw_v2_stage_delete(physical_id, props):
    api_id = props.get("ApiId", "")
    stage_name = props.get("StageName", "$default")
    stages = _apigw_v2._stages.get(api_id, {})
    stages.pop(stage_name, None)


# ---------------------------------------------------------------------------
# ApiGatewayV2 DomainName and ApiMapping
# ---------------------------------------------------------------------------

def _apigw_v2_result(resp, what, missing_ok=False):
    if resp[0] == 404 and missing_ok:
        return None
    if resp[0] >= 400:
        raise ValueError(f"{what} failed: {resp[2]!r}")
    return json.loads(resp[2]) if resp[2] else {}


def _apigw_v2_domain_body(props):
    return {
        "domainNameConfigurations": _pascal_to_camel(props.get("DomainNameConfigurations") or []),
        "mutualTlsAuthentication": _pascal_to_camel(props.get("MutualTlsAuthentication") or {}),
        "routingMode": props.get("RoutingMode", "API_MAPPING_ONLY"),
    }


def _apigw_v2_domain_attrs(view):
    config = view["domainNameConfigurations"][0]
    return {"DomainNameArn": view["domainNameArn"],
            "RegionalDomainName": config["apiGatewayDomainName"],
            "RegionalHostedZoneId": config["hostedZoneId"]}


def _apigw_v2_domain_create(logical_id, props, stack_name):
    body = {"domainName": props.get("DomainName", ""), "tags": dict(props.get("Tags") or {}),
            **_apigw_v2_domain_body(props)}
    view = _apigw_v2_result(_apigw_v2._create_domain_name(body), "AWS::ApiGatewayV2::DomainName create")
    return view["domainName"], _apigw_v2_domain_attrs(view)


def _apigw_v2_domain_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """DomainName is replaced by the engine; the rest updates in place."""
    import ministack.services.apigateway_v1 as _apigw_v1
    view = _apigw_v2_result(_apigw_v2._update_domain_name(physical_id, _apigw_v2_domain_body(new_props)),
                            "AWS::ApiGatewayV2::DomainName update", missing_ok=True)
    if view is None:
        return _apigw_v2_domain_create(logical_id or physical_id, new_props, stack_name)
    _reconcile_tag_map(_apigw_v1._v1_tags.setdefault(view["domainNameArn"], {}), old_props, new_props)
    return physical_id, _apigw_v2_domain_attrs(view)


def _apigw_v2_domain_delete(physical_id, props):
    _apigw_v2_result(_apigw_v2._delete_domain_name(physical_id),
                     "AWS::ApiGatewayV2::DomainName delete", missing_ok=True)


def _apigw_v2_mapping_body(props):
    return {"apiId": props.get("ApiId", ""), "stage": props.get("Stage", ""),
            "apiMappingKey": props.get("ApiMappingKey", "")}


def _apigw_v2_mapping_create(logical_id, props, stack_name):
    mapping = _apigw_v2_result(
        _apigw_v2._create_api_mapping(props.get("DomainName", ""), _apigw_v2_mapping_body(props)),
        "AWS::ApiGatewayV2::ApiMapping create")
    return mapping["apiMappingId"], {"ApiMappingId": mapping["apiMappingId"]}


def _apigw_v2_mapping_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """DomainName is replaced by the engine; ApiId, ApiMappingKey and Stage update in place."""
    mapping = _apigw_v2_result(
        _apigw_v2._update_api_mapping(new_props.get("DomainName", ""), physical_id,
                                      _apigw_v2_mapping_body(new_props)),
        "AWS::ApiGatewayV2::ApiMapping update", missing_ok=True)
    if mapping is None:
        return _apigw_v2_mapping_create(logical_id or physical_id, new_props, stack_name)
    return physical_id, {"ApiMappingId": physical_id}


def _apigw_v2_mapping_delete(physical_id, props):
    _apigw_v2_result(_apigw_v2._delete_api_mapping(props.get("DomainName", ""), physical_id),
                     "AWS::ApiGatewayV2::ApiMapping delete", missing_ok=True)


# ---------------------------------------------------------------------------
# ApiGatewayV2 Integration
# ---------------------------------------------------------------------------

def _apigw_v2_integration_props(props):
    """The mutable part of an integration record from its template
    properties, with the create's defaults: what the create stores and what
    an update writes over the existing record."""
    return {
        "integrationType": props.get("IntegrationType", "AWS_PROXY"),
        "integrationUri": props.get("IntegrationUri", ""),
        "integrationMethod": props.get("IntegrationMethod", "POST"),
        "payloadFormatVersion": props.get("PayloadFormatVersion", "2.0"),
        "timeoutInMillis": props.get("TimeoutInMillis", 30000),
        "connectionType": props.get("ConnectionType", "INTERNET"),
        "connectionId": props.get("ConnectionId", ""),
        "description": props.get("Description", ""),
        "requestParameters": props.get("RequestParameters", {}),
        "requestTemplates": props.get("RequestTemplates", {}),
        "responseParameters": props.get("ResponseParameters", {}),
        "contentHandlingStrategy": props.get("ContentHandlingStrategy"),
    }


def _apigw_v2_integration_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    int_id = new_uuid()[:8]
    integration = {"integrationId": int_id, **_apigw_v2_integration_props(props)}
    _apigw_v2._integrations.setdefault(api_id, {})[int_id] = integration
    # AWS returns just the integration ID as the physical ID (Ref).
    # Store apiId in outputs so delete can find the right API.
    return int_id, {"IntegrationId": int_id, "ApiId": api_id}


def _apigw_v2_integration_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update an integration in place: every property but ApiId is No
    interruption on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigatewayv2-integration.html),
    so the update goes through the service's own UpdateIntegration and the
    record keeps its integrationId, which every Route's Target names. The
    create fallback minted a new id
    on every change and left the old integration on the API. A property the
    template drops reverts to the create's default. ApiId requires
    replacement: the integration is created on the new API before the old
    one is removed."""
    old_api_id = old_props.get("ApiId", "")
    int_id = physical_id.split("/", 1)[1] if "/" in physical_id else physical_id
    integration = _apigw_v2._integrations.get(old_api_id, {}).get(int_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("ApiId", ""), old_api_id if integration else None,
        _apigw_v2_integration_create, _apigw_v2_integration_delete,
    )
    if replaced is not None:
        return replaced
    resp = _apigw_v2._update_integration(old_api_id, int_id,
                                         _apigw_v2_integration_props(new_props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::ApiGatewayV2::Integration update failed: {resp[2]!r}")
    return physical_id, {"IntegrationId": int_id, "ApiId": old_api_id}


def _apigw_v2_integration_delete(physical_id, props):
    api_id = props.get("ApiId", "")
    int_id = physical_id
    # Backwards compat: old physical IDs were "{apiId}/{integrationId}"
    if "/" in physical_id:
        parts = physical_id.split("/", 1)
        api_id, int_id = parts[0], parts[1]
    if api_id:
        integrations = _apigw_v2._integrations.get(api_id, {})
        integrations.pop(int_id, None)


# ---------------------------------------------------------------------------
# ApiGatewayV2 Route
# ---------------------------------------------------------------------------

def _apigw_v2_route_props(props):
    """The mutable part of a route record from its template properties,
    with the create's defaults: what the create stores and what an update
    writes over the existing record."""
    return {
        "routeKey": props.get("RouteKey", "$default"),
        "target": props.get("Target", ""),
        "authorizationType": props.get("AuthorizationType", "NONE"),
        "authorizerId": props.get("AuthorizerId"),
        "authorizationScopes": props.get("AuthorizationScopes", []),
        "apiKeyRequired": props.get("ApiKeyRequired", False),
        "operationName": props.get("OperationName", ""),
        "requestModels": props.get("RequestModels", {}),
        "requestParameters": props.get("RequestParameters", {}),
        "modelSelectionExpression": props.get("ModelSelectionExpression"),
        "routeResponseSelectionExpression": props.get("RouteResponseSelectionExpression"),
    }


def _apigw_v2_route_create(logical_id, props, stack_name):
    api_id = props.get("ApiId", "")
    route_id = new_uuid()[:8]
    route = {"routeId": route_id, **_apigw_v2_route_props(props)}
    if message := _apigw_v2._ws_route_authorization_message(api_id, route["routeKey"], route["authorizationType"]):
        raise ValueError(message)
    _apigw_v2._routes.setdefault(api_id, {})[route_id] = route
    physical_id = f"{api_id}/{route_id}"
    return physical_id, {"RouteId": route_id}


def _apigw_v2_route_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a route in place: every property but ApiId is No interruption
    on the resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-apigatewayv2-route.html),
    so the update goes through the service's own UpdateRoute and the record
    keeps its routeId. The create fallback
    minted a new id on every change and left the old route on the API,
    where its route key kept matching requests. A property the template
    drops reverts to the create's default. ApiId requires replacement: the
    route is created on the new API before the old one is removed."""
    api_id, _, route_id = physical_id.partition("/")
    route = _apigw_v2._routes.get(api_id, {}).get(route_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("ApiId", ""), api_id if route else None,
        _apigw_v2_route_create, _apigw_v2_route_delete,
    )
    if replaced is not None:
        return replaced
    resp = _apigw_v2._update_route(api_id, route_id, _apigw_v2_route_props(new_props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::ApiGatewayV2::Route update failed: {resp[2]!r}")
    return physical_id, {"RouteId": route_id}


def _apigw_v2_route_delete(physical_id, props):
    parts = physical_id.split("/", 1)
    if len(parts) == 2:
        api_id, route_id = parts
        routes = _apigw_v2._routes.get(api_id, {})
        routes.pop(route_id, None)


# ---------------------------------------------------------------------------
# ApiGatewayV2 Authorizer
# ---------------------------------------------------------------------------

def _apigw_v2_authorizer_create(logical_id, props, stack_name):
    """Maps CFN properties onto the same in-memory authorizer store the
    control-plane CreateAuthorizer API (and Terraform's aws_apigatewayv2_authorizer)
    already write to, so a CFN-created authorizer is enforced identically at
    request time. See _validate_jwt_authorizer / _resolve_jwks_url.

    jwtConfiguration is stored camelCase (the API's actual wire shape, which
    the JSON response is returned as-is) — CFN's JwtConfiguration.Audience /
    .Issuer are translated here rather than passed through PascalCase.
    """
    api_id = props.get("ApiId", "")
    if message := _apigw_v2._ws_authorizer_type_message(api_id, props.get("AuthorizerType", "JWT")):
        raise ValueError(message)
    auth_id = new_uuid()[:8]
    jwt_cfg = props.get("JwtConfiguration") or {}
    authorizer = {
        "authorizerId": auth_id,
        "authorizerType": props.get("AuthorizerType", "JWT"),
        "name": props.get("Name", logical_id),
        "identitySource": props.get("IdentitySource", ["$request.header.Authorization"]),
        "jwtConfiguration": {
            "audience": jwt_cfg.get("Audience", []),
            "issuer": jwt_cfg.get("Issuer", ""),
        },
        "authorizerUri": props.get("AuthorizerUri", ""),
        "authorizerPayloadFormatVersion": props.get("AuthorizerPayloadFormatVersion", "2.0"),
        "authorizerResultTtlInSeconds": props.get("AuthorizerResultTtlInSeconds", 300),
        "enableSimpleResponses": props.get("EnableSimpleResponses", False),
        "authorizerCredentialsArn": props.get("AuthorizerCredentialsArn", ""),
    }
    _apigw_v2._authorizers.setdefault(api_id, {})[auth_id] = authorizer
    return auth_id, {"AuthorizerId": auth_id}


def _apigw_v2_authorizer_update(physical_id, old_props, new_props, stack_name):
    """Mutates the existing authorizer record in place under its own
    authorizerId — matching real API Gateway's UpdateAuthorizer, which
    changes a property (e.g. jwtAudience, trusting an additional app
    client) without reassigning the authorizer's id. Without this,
    _update_resource's no-handler fallback landed on
    _apigw_v2_authorizer_create, whose authorizerId is a fresh random
    value on every call (there's no name to derive stability from, unlike
    the resources _physical_name covers) — producing a second, orphaned
    authorizer on every property change while every Route's own
    AuthorizerId (unchanged, so Route itself was never reprocessed) kept
    pointing at the original, now-stale one.
    """
    api_id = new_props.get("ApiId", "")
    authorizers = _apigw_v2._authorizers.get(api_id, {})
    authorizer = authorizers.get(physical_id)
    if not authorizer:
        return _apigw_v2_authorizer_create(physical_id, new_props, stack_name)
    if message := _apigw_v2._ws_authorizer_type_message(api_id, new_props.get("AuthorizerType", "JWT")):
        raise ValueError(message)
    jwt_cfg = new_props.get("JwtConfiguration") or {}
    authorizer.update({
        "authorizerType": new_props.get("AuthorizerType", "JWT"),
        "name": new_props.get("Name", authorizer["name"]),
        "identitySource": new_props.get("IdentitySource", ["$request.header.Authorization"]),
        "jwtConfiguration": {
            "audience": jwt_cfg.get("Audience", []),
            "issuer": jwt_cfg.get("Issuer", ""),
        },
        "authorizerUri": new_props.get("AuthorizerUri", ""),
        "authorizerPayloadFormatVersion": new_props.get("AuthorizerPayloadFormatVersion", "2.0"),
        "authorizerResultTtlInSeconds": new_props.get("AuthorizerResultTtlInSeconds", 300),
        "enableSimpleResponses": new_props.get("EnableSimpleResponses", False),
        "authorizerCredentialsArn": new_props.get("AuthorizerCredentialsArn", ""),
    })
    return physical_id, {"AuthorizerId": physical_id}


def _apigw_v2_authorizer_delete(physical_id, props):
    api_id = props.get("ApiId", "")
    authorizers = _apigw_v2._authorizers.get(api_id, {})
    authorizers.pop(physical_id, None)


# ---------------------------------------------------------------------------
# SES EmailIdentity
# ---------------------------------------------------------------------------

def _ses_email_identity_apply(identity, props):
    """Write the identity into both SES stores. ``AWS::SES::EmailIdentity``
    is the v2 resource type, so an identity that lives in the v1 store alone
    is invisible to ``GetEmailIdentity`` and ``ListEmailIdentities``, the
    calls a template's own resource is read back with. The two records hold
    the attributes each API serves; the members the template does not declare
    keep the defaults ``CreateEmailIdentity`` applies."""
    v1 = _ses._identities.get(identity) or _ses._make_identity(
        identity, "Domain" if "@" not in identity else "EmailAddress")
    feedback = props.get("FeedbackAttributes") or {}
    if "EmailForwardingEnabled" in feedback:
        v1["FeedbackForwardingEnabled"] = bool(feedback["EmailForwardingEnabled"])
    dkim = props.get("DkimAttributes") or {}
    if "SigningEnabled" in dkim:
        v1["DkimEnabled"] = bool(dkim["SigningEnabled"])
    _ses._identities[identity] = v1

    v2 = _ses_v2._identities.get(identity) or {
        "EmailIdentity": identity,
        "IdentityType": "DOMAIN" if "@" not in identity else "EMAIL_ADDRESS",
        "VerifiedForSendingStatus": True,
        "DkimAttributes": {"SigningEnabled": False, "Status": "NOT_STARTED", "Tokens": []},
        "MailFromAttributes": {"BehaviorOnMxFailure": "USE_DEFAULT_VALUE"},
        "Tags": [],
        "CreatedTimestamp": now_iso(),
    }
    v2["DkimAttributes"] = {
        **v2["DkimAttributes"],
        "SigningEnabled": bool(dkim.get("SigningEnabled", v2["DkimAttributes"]["SigningEnabled"])),
    }
    mail_from = props.get("MailFromAttributes") or {}
    v2["MailFromAttributes"] = {
        "MailFromDomain": mail_from.get("MailFromDomain", ""),
        "BehaviorOnMxFailure": mail_from.get("BehaviorOnMxFailure", "USE_DEFAULT_VALUE"),
    }
    v2["ConfigurationSetName"] = (
        props.get("ConfigurationSetAttributes") or {}).get("ConfigurationSetName", "")
    v2["FeedbackForwardingStatus"] = bool(feedback.get("EmailForwardingEnabled", True))
    v2["Tags"] = [{"Key": k, "Value": v} for k, v in _tag_map(props.get("Tags")).items()]
    _ses_v2._identities[identity] = v2
    return v2


def _ses_email_identity_create(logical_id, props, stack_name):
    identity = props.get("EmailIdentity", "")
    _ses_email_identity_apply(identity, props)
    return identity, {"EmailIdentity": identity}


def _ses_email_identity_delete(physical_id, props):
    _ses._identities.pop(physical_id, None)
    _ses_v2._identities.pop(physical_id, None)


def _ses_email_identity_update(physical_id, old_props, new_props, stack_name,
                               logical_id=None):
    """Update an email identity in place, keeping its verification status and
    its DKIM tokens. ``ConfigurationSetAttributes``, ``DkimAttributes``,
    ``FeedbackAttributes``, ``MailFromAttributes`` and ``Tags`` are "Update
    requires: No interruption" on the resource reference and only
    ``EmailIdentity`` requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-ses-emailidentity.html);
    the create handler rebuilt the record from scratch, which put the
    verification status and the DKIM tokens back to their defaults. A changed
    identity is a replacement: the new one is verified before the old one is
    deleted.
    """
    identity = new_props.get("EmailIdentity", "")
    known = physical_id in _ses._identities or physical_id in _ses_v2._identities
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        identity, physical_id if known else None,
        _ses_email_identity_create, _ses_email_identity_delete,
    )
    if replaced is not None:
        return replaced
    _ses_email_identity_apply(identity, new_props)
    return physical_id, {"EmailIdentity": physical_id}


# ---------------------------------------------------------------------------
# SES ConfigurationSet
# ---------------------------------------------------------------------------

def _ses_configuration_set_members(props):
    """The SES v2 CreateConfigurationSet members of a template's properties."""
    members = {k: copy.deepcopy(props[k]) for k in _ses_v2._CONFIG_SET_OPTIONS.values()
               if isinstance(props.get(k), dict)}
    for key, member in (("ReputationOptions", "ReputationMetricsEnabled"), ("SendingOptions", "SendingEnabled")):
        if member in members.get(key, {}):
            members[key][member] = _cfn_bool(members[key][member])
    members["Tags"] = [{"Key": k, "Value": v} for k, v in _tag_map(props.get("Tags")).items()]
    return members


def _ses_configuration_set_create(logical_id, props, stack_name):
    """Ref is the set name; a generated name is <LogicalId>- + 12 random letters and digits."""
    suffix = "".join(random.choices(string.ascii_letters + string.digits, k=12))
    name = props.get("Name") or f"{logical_id[:51]}-{suffix}"
    # Register with both the classic (v1) and v2 SES stores so DescribeConfigurationSet
    # (Query API) and GetConfigurationSet (v2 REST API) both see the set.
    _ses._configuration_sets[name] = {
        "Name": name,
        "CreatedTimestamp": _ses._iso_now(),
    }
    _ses_v2._create_config_set(name, _ses_configuration_set_members(props))
    # Real AWS AWS::SES::ConfigurationSet supports Ref (the set name) only; it
    # exposes no Fn::GetAtt attributes, so return none.
    return name, {}


def _ses_configuration_set_update(physical_id, old_props, new_props, stack_name):
    """Put every option again, a removed one as a new set has it; a Name change replaces the set."""
    rec = _ses_v2._config_sets.get(physical_id)
    if rec is None:
        return _ses_configuration_set_create(None, {**new_props, "Name": physical_id}, stack_name)
    members = _ses_configuration_set_members(new_props)
    for key in _ses_v2._CONFIG_SET_OPTIONS.values():
        _ses_v2._put_config_set_option(rec, key, members.get(key) or _ses_v2._CONFIG_SET_DEFAULTS.get(key, {}))
    rec["Tags"] = members["Tags"]
    _ses_v2._ses_tags[_ses_v2._resource_arn("configuration-set", physical_id)] = list(members["Tags"])
    return physical_id, {}


def _ses_configuration_set_delete(physical_id, props):
    _ses._configuration_sets.pop(physical_id, None)
    _ses_v2._config_sets.pop(physical_id, None)
    _ses_v2._ses_tags.pop(_ses_v2._resource_arn("configuration-set", physical_id), None)


# ---------------------------------------------------------------------------
# SES ConfigurationSetEventDestination
# ---------------------------------------------------------------------------

def _ses_v2_enum(value):
    """A v1 camelCase name as its SES v2 enum value: renderingFailure is RENDERING_FAILURE."""
    return re.sub(r"([a-z])([A-Z])", r"\1_\2", str(value)).upper()


def _ses_event_destination_definition(destination):
    """The SES v2 EventDestinationDefinition of a template's EventDestination."""
    definition = {
        "Enabled": _cfn_bool(destination.get("Enabled", False)),
        "MatchingEventTypes": [_ses_v2_enum(t) for t in destination.get("MatchingEventTypes") or []],
    }
    cloudwatch = destination.get("CloudWatchDestination")
    if isinstance(cloudwatch, dict):
        definition["CloudWatchDestination"] = {"DimensionConfigurations": [
            {**d, "DimensionValueSource": _ses_v2_enum(d.get("DimensionValueSource", ""))}
            for d in cloudwatch.get("DimensionConfigurations") or []
        ]}
    firehose = destination.get("KinesisFirehoseDestination")
    if isinstance(firehose, dict):
        definition["KinesisFirehoseDestination"] = {
            "IamRoleArn": firehose.get("IAMRoleARN"), "DeliveryStreamArn": firehose.get("DeliveryStreamARN")}
    if isinstance(destination.get("SnsDestination"), dict):
        definition["SnsDestination"] = {"TopicArn": destination["SnsDestination"].get("TopicARN")}
    if isinstance(destination.get("EventBridgeDestination"), dict):
        definition["EventBridgeDestination"] = {
            "EventBusArn": destination["EventBridgeDestination"].get("EventBusArn")}
    return definition


def _ses_event_destination_put(config_set, dest_name, props, *, create):
    if config_set not in _ses_v2._config_sets:
        # A set the v2 store does not know: the destination is not recorded.
        return
    err = _ses_v2._put_event_destination(
        config_set, dest_name, _ses_event_destination_definition(props.get("EventDestination") or {}),
        create=create)
    if err:
        raise ValueError(json.loads(err[2])["message"])


def _ses_configuration_set_event_destination_create(logical_id, props, stack_name):
    config_set = props.get("ConfigurationSetName", "")
    destination = props.get("EventDestination", {}) or {}
    dest_name = destination.get("Name") or _physical_name(
        stack_name, logical_id, max_len=64)
    # Recorded through the SES v2 API, so sends publish to an EventBridge destination like one made there.
    _ses_event_destination_put(config_set, dest_name, props, create=True)
    # The physical id encodes both names so delete can locate the destination.
    return f"{config_set}|{dest_name}", {"Id": dest_name}


def _ses_configuration_set_event_destination_update(physical_id, old_props, new_props, stack_name):
    """Replace the destination's content in place; the physical id keeps its name, as on AWS."""
    config_set, _, dest_name = physical_id.partition("|")
    destinations = (_ses_v2._config_sets.get(config_set) or {}).get("EventDestinations") or {}
    _ses_event_destination_put(config_set, dest_name, new_props, create=dest_name not in destinations)
    return physical_id, {"Id": dest_name}


def _ses_configuration_set_event_destination_delete(physical_id, props):
    config_set, _, dest_name = physical_id.partition("|")
    record = _ses_v2._config_sets.get(config_set)
    if record is not None:
        (record.get("EventDestinations") or {}).pop(dest_name, None)


# ---------------------------------------------------------------------------
# Signer SigningProfile and ProfilePermission
# ---------------------------------------------------------------------------

# PlatformId's allowed values in the CloudFormation template reference.
_SIGNER_CFN_PLATFORMS = ("AWSLambda-SHA384-ECDSA", "Notation-OCI-SHA384-ECDSA")

# Property enums checked before a stack create provisions anything.
_PROPERTY_ENUMS = {
    "AWS::Signer::SigningProfile": {"PlatformId": _SIGNER_CFN_PLATFORMS},
}


def _property_enum_errors(resource_type, props):
    """(property, reason) for each value outside its schema enum."""
    return [
        (prop, f"{props[prop]} is not a valid enum value. Supported values: "
               f"[{', '.join(allowed)}]")
        for prop, allowed in _PROPERTY_ENUMS.get(resource_type, {}).items()
        if isinstance(props.get(prop), str) and props[prop] not in allowed
    ]


def _signer_raise_on_error(resp, resource_type):
    if resp[0] >= 400:
        try:
            message = json.loads(resp[2]).get("message")
        except (ValueError, AttributeError):
            message = None
        raise ValueError(message or f"{resource_type} failed: {resp[2]!r}")


def _signer_profile_attrs(profile):
    return {
        "Arn": profile["arn"],
        "ProfileName": profile["profileName"],
        "ProfileVersion": profile["profileVersion"],
        "ProfileVersionArn": profile["profileVersionArn"],
    }


def _signer_profile_name_from_arn(physical_id):
    return str(physical_id).rsplit("/signing-profiles/", 1)[-1]


def _signer_signing_profile_create(logical_id, props, stack_name):
    """Ref is the profile ARN; a generated name is <LogicalId>_ + 12 random letters and digits."""
    import ministack.services.signer as _signer
    # The stack checks the enum before provisioning; a value that came from
    # another resource is only known here.
    for _prop, reason in _property_enum_errors("AWS::Signer::SigningProfile", props):
        raise ValueError(reason)
    platform = props.get("PlatformId")
    suffix = "".join(random.choices(string.ascii_letters + string.digits, k=12))
    # 51 + "_" + 12 keeps a long logical id inside the 64-character limit.
    name = props.get("ProfileName") or f"{logical_id[:51]}_{suffix}"
    body = {"platformId": platform}
    period = props.get("SignatureValidityPeriod")
    if isinstance(period, dict):
        value = period.get("Value")
        body["signatureValidityPeriod"] = {
            k: v for k, v in (("type", period.get("Type")),
                              ("value", int(value) if value is not None else None))
            if v is not None
        }
    _signer_raise_on_error(_signer._put_signing_profile(name, body),
                           "AWS::Signer::SigningProfile")
    profile = _signer._profiles[name]
    profile["tags"] = _tag_map(props.get("Tags"))
    return profile["arn"], _signer_profile_attrs(profile)


def _signer_signing_profile_update(physical_id, old_props, new_props, stack_name):
    """Only Tags update in place; the profile keeps its version."""
    import ministack.services.signer as _signer
    profile = _signer._profiles.get(_signer_profile_name_from_arn(physical_id))
    if profile is None:
        raise ValueError(f"AWS::Signer::SigningProfile {physical_id} not found")
    if not isinstance(profile.get("tags"), dict):
        profile["tags"] = {}
    _reconcile_tag_map(profile["tags"], old_props, new_props)
    return physical_id, _signer_profile_attrs(profile)


def _signer_signing_profile_delete(physical_id, props):
    """A profile cannot be deleted: CloudFormation cancels it."""
    import ministack.services.signer as _signer
    _signer._cancel_signing_profile(_signer_profile_name_from_arn(physical_id))


def _signer_current_revision(profile_name):
    import ministack.services.signer as _signer
    policy = (_signer._profiles.get(profile_name) or {}).get("policy")
    return policy["revisionId"] if policy else None


def _signer_profile_permission_create(logical_id, props, stack_name):
    """Ref is <StatementId>|<ProfileName>; adds at the policy's current revision."""
    import ministack.services.signer as _signer
    name = props.get("ProfileName", "")
    sid = props.get("StatementId", "")
    body = {
        "action": props.get("Action"),
        "principal": str(props.get("Principal", "")),
        "statementId": sid,
        "profileVersion": props.get("ProfileVersion"),
        "revisionId": _signer_current_revision(name),
    }
    _signer_raise_on_error(
        _signer._add_profile_permission(name, {k: v for k, v in body.items() if v is not None}),
        "AWS::Signer::ProfilePermission")
    return f"{sid}|{name}", {}


def _signer_profile_permission_delete(physical_id, props):
    import ministack.services.signer as _signer
    sid, _, name = str(physical_id).partition("|")
    revision = _signer_current_revision(name)
    if revision is not None:
        _signer._remove_profile_permission(name, sid, revision)


# ---------------------------------------------------------------------------
# WAFv2 WebACL
# ---------------------------------------------------------------------------

def _waf_web_acl_parts(physical_id, props):
    """The ``name, id, scope`` a web ACL's physical id carries. A physical id
    written before the Ref carried all three is the bare id, so its scope has
    to come from the template."""
    parts = str(physical_id).split("|")
    if len(parts) == 3:
        return parts[0], parts[1], parts[2]
    return "", str(physical_id), props.get("Scope", "REGIONAL")


def _waf_web_acl_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=128)
    uid, arn, record = _waf.create_web_acl_record(
        name, props.get("Scope", "REGIONAL"), {**props, "Rules": _waf.api_rules_from_cfn(props.get("Rules", []))})
    # Ref is "name|id|scope", not the bare id: "The Ref for the resource,
    # containing the resource name, physical ID, and scope, formatted as
    # follows: name|id|scope" (aws-resource-wafv2-webacl). The scope comes
    # from the record, which normalised it.
    return f"{name}|{uid}|{record['Scope']}", {"Arn": arn, "Id": uid}


def _waf_web_acl_delete(physical_id, props):
    _name, uid, scope = _waf_web_acl_parts(physical_id, props)
    _waf.delete_web_acl_record(uid, scope)


def _waf_web_acl_update(physical_id, old_props, new_props, stack_name,
                        logical_id=None):
    """Update a web ACL in place, keeping its id and ARN, so the resources
    associated with it through ``AWS::WAFv2::WebACLAssociation`` keep
    pointing at a live ACL. ``DefaultAction``, ``Description``, ``Rules`` and
    ``VisibilityConfig`` are "Update requires: No interruption" on the
    resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-wafv2-webacl.html);
    ``Name`` and ``Scope`` require replacement, which ``_update_resource``
    performs before this runs. ``Tags`` are left alone on purpose:
    the reference states that "With AWS CloudFormation, you can only add tags
    to AWS WAF resources during resource creation".
    """
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=128)
    # Under the scope the ACL was created with, not the one the template now
    # asks for: the store is keyed by the scope's home region, so the new
    # scope addresses a different store. _waf_web_acl_delete reads old_props
    # for the same reason.
    # The physical id is "name|id|scope"; the store is keyed by the id alone.
    _old_name, acl_id, acl_scope = _waf_web_acl_parts(physical_id, old_props)
    acl = _waf.web_acl_record(acl_id, acl_scope)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, acl.get("Name") if acl else None,
        _waf_web_acl_create, _waf_web_acl_delete,
    )
    if replaced is not None:
        return replaced

    _waf.update_web_acl_record(acl, {**new_props, "Rules": _waf.api_rules_from_cfn(new_props.get("Rules", []))})
    return physical_id, {"Arn": acl["ARN"], "Id": acl_id}


# ---------------------------------------------------------------------------
# WAFv2 IPSet
# ---------------------------------------------------------------------------

# Description pattern of the resource schema (aws-resource-wafv2-ipset), narrower than the API's.
_WAF_IP_SET_DESCRIPTION_RE = re.compile(
    r"^[a-zA-Z0-9=:#@/\-,.][a-zA-Z0-9+=:#@/\-,.\s]+[a-zA-Z0-9+=:#@/\-,.]{1,256}$")


def _waf_ip_set_check_description(logical_id, props):
    if "Description" in props and not _WAF_IP_SET_DESCRIPTION_RE.search(str(props["Description"])):
        raise _waf_ip_set_error(logical_id, _waf.InvalidIPSetError("ValidationException", ""))


def _waf_ip_set_error(logical_id, exc):
    """The stack failure for a refused IP set (captured 2026-12-11)."""
    if exc.code == "ValidationException":
        return ValueError(f"Properties validation failed for resource {logical_id} with message: "
                          "#/Description: failed validation constraint for keyword [pattern]")
    handler_code = "AlreadyExists" if exc.code == "WAFDuplicateItemException" else "InvalidRequest"
    return ValueError(f'Resource handler returned message: "{exc.message} (Service: Wafv2, Status Code: 400, '
                      f'Request ID: {new_uuid()}) (SDK Attempt Count: 1)" '
                      f"(RequestToken: {new_uuid()}, HandlerErrorCode: {handler_code})")


def _waf_ip_set_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=128)
    _waf_ip_set_check_description(logical_id, props)
    try:
        uid, arn, record = _waf.create_ip_set_record(name, props.get("Scope", "REGIONAL"), props)
    except _waf.DuplicateItemError as exc:
        raise _waf_ip_set_error(logical_id, _waf.InvalidIPSetError(
            "WAFDuplicateItemException", _waf._DUPLICATE_ITEM_MESSAGE)) from exc
    except _waf.InvalidIPSetError as exc:
        raise _waf_ip_set_error(logical_id, exc) from exc
    # Ref is "name|id|scope" (aws-resource-wafv2-ipset).
    return f"{name}|{uid}|{record['Scope']}", {"Arn": arn, "Id": uid}


def _waf_ip_set_delete(physical_id, props):
    _name, uid, scope = _waf_web_acl_parts(physical_id, props)
    _waf.delete_ip_set_record(uid, scope)


def _waf_ip_set_update(physical_id, old_props, new_props, stack_name,
                       logical_id=None):
    """In place, keeping id and ARN; a lone IPAddressVersion change is a no-op (captured 2026-12-11)."""
    name = new_props.get("Name") or _physical_name(
        stack_name, logical_id or physical_id, max_len=128)
    _old_name, uid, scope = _waf_web_acl_parts(physical_id, old_props)
    ipset = _waf.ip_set_record(uid, scope)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, ipset.get("Name") if ipset else None,
        _waf_ip_set_create, _waf_ip_set_delete,
    )
    if replaced is not None:
        return replaced

    _waf_ip_set_check_description(logical_id or physical_id, new_props)
    try:
        _waf.update_ip_set_record(ipset, new_props)
    except _waf.InvalidIPSetError as exc:
        raise _waf_ip_set_error(logical_id or physical_id, exc) from exc
    if new_props.get("Tags") != old_props.get("Tags"):
        _waf.replace_tags(ipset["ARN"], new_props.get("Tags", []))
    return physical_id, {"Arn": ipset["ARN"], "Id": uid}


# ---------------------------------------------------------------------------
# CloudFront Origin Access Identity
# ---------------------------------------------------------------------------

def _cf_oai_attributes(oai_id):
    canonical_user_id = hashlib.sha256(
        f"{get_account_id()}:{oai_id}".encode()
    ).hexdigest()
    return {"Id": oai_id, "S3CanonicalUserId": canonical_user_id}


def _cf_oai_create(logical_id, props, stack_name):
    config = props.get("CloudFrontOriginAccessIdentityConfig")
    if not isinstance(config, dict):
        raise ValueError(
            "AWS::CloudFront::CloudFrontOriginAccessIdentity requires "
            "CloudFrontOriginAccessIdentityConfig"
        )
    oai_id = _cf._dist_id()
    return oai_id, _cf_oai_attributes(oai_id)


def _cf_oai_update(physical_id, old_props, new_props, stack_name):
    # Comment is mutable but local CloudFront/S3 access remains permissive, so
    # retaining the identity is the only state required for an in-place update.
    return physical_id, _cf_oai_attributes(physical_id)


def _cf_oai_delete(physical_id, props):
    pass


# ---------------------------------------------------------------------------
# CloudFront Distribution
# ---------------------------------------------------------------------------

def _cf_distribution_config(props, caller_reference):
    """The DistributionConfig element the service stores, rendered from the
    template's JSON with the CallerReference the record carries."""
    # DistributionConfig is Required: Yes on the resource reference; a
    # template without it renders an empty configuration rather than the
    # resource's other properties (Tags) as if they were one.
    dist_config = props.get("DistributionConfig") or {}
    return _cf._distribution_config_xml({"CallerReference": caller_reference, **dist_config})


def _cf_distribution_create(logical_id, props, stack_name):
    dist_id = _cf._dist_id()
    arn = f"arn:aws:cloudfront::{get_account_id()}:distribution/{dist_id}"
    # The API's DistributionConfig carries a CallerReference and a template
    # has none; without one GetDistributionConfig would answer a config
    # missing a member the SDKs expect. The update keeps it.
    caller_reference = new_uuid()
    config_el = _cf_distribution_config(props, caller_reference)
    domain_name = _cf._new_distribution_domain()
    _cf._distributions[dist_id] = {
        "Id": dist_id,
        "ARN": arn,
        "Status": "Deployed",
        "DomainName": domain_name,
        "LastModifiedTime": _cf._now_iso(),
        "ETag": new_uuid(),
        "CallerReference": caller_reference,
        "config_xml": _cf.tostring(config_el, encoding="unicode"),
        "enabled": _cf._get_enabled(config_el),
    }
    _cf._invalidations[dist_id] = []
    _cf._tags[arn] = [{"Key": k, "Value": v} for k, v in _tag_map(props.get("Tags")).items()]
    return dist_id, {"Arn": arn, "DomainName": domain_name, "Id": dist_id}


def _cf_distribution_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a distribution in place: DistributionConfig and Tags, the two
    properties of the type, are both No interruption on the resource
    reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cloudfront-distribution.html),
    so there is no replacement path at all. The record keeps its Id, ARN
    and DomainName and its invalidation history; the configuration is
    stored anew, the ETag rolls and LastModifiedTime moves, as
    UpdateDistribution does. The create fallback minted a new id and domain
    name on every change and the engine then deleted the old distribution."""
    dist = _cf._distributions.get(physical_id)
    if dist is None:
        return _cf_distribution_create(logical_id or physical_id, new_props, stack_name)
    config_el = _cf_distribution_config(new_props, dist.get("CallerReference") or new_uuid())
    dist["config_xml"] = _cf.tostring(config_el, encoding="unicode")
    dist["enabled"] = _cf._get_enabled(config_el)
    dist["ETag"] = new_uuid()
    dist["LastModifiedTime"] = _cf._now_iso()
    _reconcile_tag_list(_cf._tags.setdefault(dist["ARN"], []), old_props, new_props)
    return physical_id, {"Arn": dist["ARN"], "DomainName": dist["DomainName"], "Id": physical_id}


def _cf_distribution_delete(physical_id, props):
    dist = _cf._distributions.pop(physical_id, None)
    _cf._invalidations.pop(physical_id, None)
    if dist:
        # The tagging API reads the store as it is, so a deleted
        # distribution would keep answering GetResources.
        _cf._tags.pop(dist["ARN"], None)


# ---------------------------------------------------------------------------
# CloudFront KeyValueStore (management plane)
# ---------------------------------------------------------------------------

def _cf_kvs_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=64)
    if name not in _cf._kvstores:
        kvs_id = new_uuid()
        _cf._kvstores[name] = {
            "Id": kvs_id,
            "Name": name,
            "Comment": props.get("Comment", ""),
            "ARN": _cf._kvs_arn(kvs_id),
            "Status": "READY",
            "LastModifiedTime": now_iso(),
            "ETag": new_uuid(),
        }
    record = _cf._kvstores[name]
    # Return refs the spec exposes via Fn::GetAtt: Arn, Id, Status.
    return name, {"Arn": record["ARN"], "Id": record["Id"], "Status": record["Status"]}


def _cf_kvs_update(physical_id, old_props, new_props, stack_name):
    """Update the KVS record (Comment is the only mutable field per AWS spec).

    Name and ImportSource are create-only — a name change requires replacement,
    handled at the CFN engine level by destroy+create.
    """
    record = _cf._kvstores.get(physical_id)
    if not record:
        # KVS was deleted out-of-band — recreate to converge to the new state.
        return _cf_kvs_create(physical_id, new_props, stack_name)
    if "Comment" in new_props:
        record["Comment"] = new_props["Comment"] or ""
    record["ETag"] = new_uuid()
    record["LastModifiedTime"] = now_iso()
    return physical_id, {"Arn": record["ARN"], "Id": record["Id"], "Status": record["Status"]}


def _cf_kvs_delete(physical_id, props):
    _cf._kvstores.pop(physical_id, None)


# ---------------------------------------------------------------------------
# RDS DBCluster
# ---------------------------------------------------------------------------

# The type schema's createOnlyProperties and conditionalCreateOnlyProperties.
_RDS_DB_CLUSTER_CREATE_ONLY = (
    "ClusterScalabilityType", "DBClusterIdentifier", "DBSubnetGroupName", "DBSystemId",
    "DatabaseName", "EngineMode", "KmsKeyId", "PubliclyAccessible", "RestoreToTime",
    "RestoreType", "SnapshotIdentifier", "SourceDBClusterIdentifier",
    "SourceDbClusterResourceId", "SourceRegion", "StorageEncrypted", "UseLatestRestorableTime",
)
_RDS_DB_CLUSTER_CONDITIONAL = ("AvailabilityZones", "Engine", "GlobalClusterIdentifier",
                               "MasterUsername")


def _rds_db_cluster_fields(props):
    """The DBCluster record fields that a stack update changes in place."""
    engine = props.get("Engine", "aurora-postgresql")
    return {
        "Engine": engine,
        "EngineVersion": props.get("EngineVersion") or _rds._default_engine_version(engine),
        "Port": int(props.get("Port") or _rds._default_port(engine)),
        "BackupRetentionPeriod": int(props.get("BackupRetentionPeriod", 1)),
        "PreferredBackupWindow": props.get("PreferredBackupWindow", "03:00-04:00"),
        "PreferredMaintenanceWindow": props.get("PreferredMaintenanceWindow", "sun:05:00-sun:06:00"),
        "ServerlessV2ScalingConfiguration": props.get("ServerlessV2ScalingConfiguration"),
        "VpcSecurityGroups": [{"VpcSecurityGroupId": sg, "Status": "active"}
                              for sg in props.get("VpcSecurityGroupIds") or []],
        "DeletionProtection": _cfn_bool(props.get("DeletionProtection", False)),
        "CopyTagsToSnapshot": _cfn_bool(props.get("CopyTagsToSnapshot", False)),
        "IAMDatabaseAuthenticationEnabled": _cfn_bool(props.get("EnableIAMDatabaseAuthentication", False)),
        "HttpEndpointEnabled": _cfn_bool(props.get("EnableHttpEndpoint", False)),
        "_MasterUserPassword": props.get("MasterUserPassword", "password"),
    }


def _rds_apply_changed(record, old_fields, new_fields):
    """Write the fields whose template value changed; values set through the RDS API stay."""
    record.update({k: v for k, v in new_fields.items() if old_fields.get(k) != v})


def _rds_cluster_resource_id():
    """A new DbClusterResourceId in the shape RDS reports it."""
    return f"cluster-{new_uuid().replace('-', '')[:20].upper()}"


def _rds_db_cluster_attrs(cluster):
    """The Fn::GetAtt attributes of a DB cluster record."""
    return {
        "Arn": cluster["DBClusterArn"],
        "DBClusterArn": cluster["DBClusterArn"],
        "DBClusterResourceId": cluster["DbClusterResourceId"],
        # The DNS names the stack created the cluster with: once a member's database runs,
        # CreateDBInstance points the record's endpoints at it, which must not change the
        # attributes between a stack's create and its updates.
        "Endpoint.Address": cluster.get("_CfnEndpoint", cluster["Endpoint"]),
        "Endpoint.Port": str(cluster["Port"]),
        "ReadEndpoint.Address": cluster.get("_CfnReaderEndpoint", cluster["ReaderEndpoint"]),
    }


def _rds_db_cluster_create(logical_id, props, stack_name):
    cluster_id = props.get("DBClusterIdentifier") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=63)
    arn = f"arn:aws:rds:{get_region()}:{get_account_id()}:cluster:{cluster_id}"
    suffix = new_uuid()[:8]
    created = now_iso()

    cluster = _rds._clusters[cluster_id] = {
        "DBClusterIdentifier": cluster_id,
        "DBClusterArn": arn,
        "DbClusterResourceId": _rds_cluster_resource_id(),
        "EngineMode": props.get("EngineMode", "provisioned"),
        "Status": "available",
        "MasterUsername": props.get("MasterUsername", "admin"),
        "DatabaseName": props.get("DatabaseName", ""),
        "Endpoint": f"{cluster_id}.cluster-{suffix}.{get_region()}.rds.amazonaws.com",
        "ReaderEndpoint": f"{cluster_id}.cluster-ro-{suffix}.{get_region()}.rds.amazonaws.com",
        "_CfnEndpoint": f"{cluster_id}.cluster-{suffix}.{get_region()}.rds.amazonaws.com",
        "_CfnReaderEndpoint": f"{cluster_id}.cluster-ro-{suffix}.{get_region()}.rds.amazonaws.com",
        "MultiAZ": props.get("MultiAZ", False),
        "AvailabilityZones": [f"{get_region()}a", f"{get_region()}b", f"{get_region()}c"],
        "DBClusterMembers": [],
        "DBSubnetGroup": props.get("DBSubnetGroupName", "default"),
        "StorageEncrypted": props.get("StorageEncrypted", False),
        "AllocatedStorage": 1,
        "ClusterCreateTime": created,
        "EarliestRestorableTime": created,
        "LatestRestorableTime": created,
        **_rds_db_cluster_fields(props),
    }
    return cluster_id, _rds_db_cluster_attrs(cluster)


def _rds_db_cluster_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a DB cluster in place; a create-only property replaces it."""
    cluster = _rds._clusters.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("DBClusterIdentifier") or _physical_name(
            stack_name, logical_id or physical_id, lowercase=True, max_len=63),
        physical_id if cluster is not None else None,
        _rds_db_cluster_create, _rds_db_cluster_delete,
    )
    if replaced is not None:
        return replaced
    if _requires_replacement("AWS::RDS::DBCluster", old_props, new_props):
        created = _seeded_create(_rds_db_cluster_create, logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_rds_db_cluster_delete, physical_id, old_props)
        return created
    # A record saved before the create stored these fields gets them first, so the update cannot fail half-way.
    cluster.setdefault("DbClusterResourceId", _rds_cluster_resource_id())
    for key in ("EarliestRestorableTime", "LatestRestorableTime"):
        cluster.setdefault(key, cluster["ClusterCreateTime"])
    _rds_apply_changed(cluster, _rds_db_cluster_fields(old_props), _rds_db_cluster_fields(new_props))
    return physical_id, _rds_db_cluster_attrs(cluster)


def _rds_db_cluster_delete(physical_id, props):
    cluster = _rds._clusters.pop(physical_id, None)
    if cluster and any(cluster.get(f) for f in ("_shared_container_id", "_shared_endpoint", "_shared_volume_name")):
        # The database a member started belongs to the cluster.
        _rds._remove_cluster_shared_resources(physical_id, cluster)


def _rds_db_cluster_snapshot(physical_id, props):
    cluster = _rds._clusters.get(physical_id)
    if cluster is not None:
        _rds._create_cluster_snapshot_internal(_snapshot_id(physical_id), cluster)


# ---------------------------------------------------------------------------
# RDS DBInstance
# ---------------------------------------------------------------------------

_RDS_DB_INSTANCE_CREATE_ONLY = (
    "BackupTarget", "CharacterSetName", "CustomIAMInstanceProfile", "DBClusterIdentifier",
    "DBInstanceIdentifier", "DBName", "DBSubnetGroupName", "DBSystemId", "KmsKeyId",
    "MasterUsername", "NcharCharacterSetName", "SourceRegion", "StorageEncrypted", "Timezone",
)
_RDS_DB_INSTANCE_CONDITIONAL = (
    "AutoMinorVersionUpgrade", "AvailabilityZone", "BackupRetentionPeriod",
    "DBClusterSnapshotIdentifier", "DBParameterGroupName", "DBSnapshotIdentifier", "Engine",
    "MultiAZ", "PerformanceInsightsKMSKeyId", "PreferredMaintenanceWindow", "RestoreTime",
    "SourceDBClusterIdentifier", "SourceDBInstanceAutomatedBackupsArn",
    "SourceDBInstanceIdentifier", "SourceDbiResourceId", "UseLatestRestorableTime",
)


def _rds_db_instance_port(props):
    return int(props.get("Port") or _rds._default_port(props.get("Engine", "postgres")))


def _rds_db_instance_fields(props):
    """The DBInstance record fields that a stack update changes in place."""
    engine = props.get("Engine", "postgres")
    engine_version = props.get("EngineVersion") or _rds._default_engine_version(engine)
    vpc_sgs = props.get("VPCSecurityGroups") or props.get("VpcSecurityGroupIds") or []
    if isinstance(vpc_sgs, str):
        vpc_sgs = [vpc_sgs]
    return {
        "Engine": engine,
        "LicenseModel": _rds._license_model(engine),
        "OptionGroupMemberships": [{
            "OptionGroupName": f"default:{engine}-{engine_version.split('.')[0]}",
            "Status": "in-sync",
        }],
        "DBInstanceClass": props.get("DBInstanceClass", "db.t3.micro"),
        "EngineVersion": engine_version,
        "AllocatedStorage": int(props.get("AllocatedStorage") or 20),
        # Set only when it turns storage autoscaling on (above AllocatedStorage).
        "MaxAllocatedStorage": (int(props["MaxAllocatedStorage"]) if props.get("MaxAllocatedStorage")
                                and int(props["MaxAllocatedStorage"]) != int(props.get("AllocatedStorage") or 20)
                                else None),
        "StorageType": props.get("StorageType", "gp2"),
        "PreferredBackupWindow": props.get("PreferredBackupWindow", "03:00-04:00"),
        "BackupRetentionPeriod": int(props.get("BackupRetentionPeriod", 1)),
        "VpcSecurityGroups": [{"VpcSecurityGroupId": sg, "Status": "active"} for sg in vpc_sgs],
        "DBParameterGroups": [{
            "DBParameterGroupName": props.get("DBParameterGroupName")
            or f"default.{engine}{engine_version.split('.')[0]}",
            "ParameterApplyStatus": "in-sync",
        }],
        "AvailabilityZone": props.get("AvailabilityZone", f"{get_region()}a"),
        "PreferredMaintenanceWindow": props.get("PreferredMaintenanceWindow", "sun:05:00-sun:06:00"),
        "MultiAZ": _cfn_bool(props.get("MultiAZ", False)),
        "AutoMinorVersionUpgrade": _cfn_bool(props.get("AutoMinorVersionUpgrade", True)),
        "PubliclyAccessible": _cfn_bool(props.get("PubliclyAccessible", False)),
        "CopyTagsToSnapshot": _cfn_bool(props.get("CopyTagsToSnapshot", False)),
        "MonitoringInterval": int(props.get("MonitoringInterval", 0)),
        "MonitoringRoleArn": props.get("MonitoringRoleArn", ""),
        "PromotionTier": int(props.get("PromotionTier", 1)),
        "IAMDatabaseAuthenticationEnabled": _cfn_bool(props.get("EnableIAMDatabaseAuthentication", False)),
        "DeletionProtection": _cfn_bool(props.get("DeletionProtection", False)),
        "PerformanceInsightsEnabled": _cfn_bool(props.get("EnablePerformanceInsights", False)),
    }


def _rds_db_instance_attrs(instance):
    """The Fn::GetAtt attributes of a DB instance record."""
    return {
        "Endpoint.Address": instance["Endpoint"]["Address"],
        "Endpoint.Port": str(instance["Endpoint"]["Port"]),
        "DbiResourceId": instance["DbiResourceId"],
        "DBInstanceArn": instance["DBInstanceArn"],
    }


def _rds_aurora_member_create(db_id, props, parent):
    """Create an Aurora cluster member through CreateDBInstance and wait for it.

    CloudFormation completes a DBInstance once it is available, with the
    cluster's database running behind it. CreateDBInstance owns starting that
    database, so the member comes from it; the template's own settings are
    applied afterwards (`_rds_db_instance_create`).
    """
    params = {
        "DBInstanceIdentifier": db_id,
        "DBClusterIdentifier": props["DBClusterIdentifier"],
        "DBInstanceClass": props.get("DBInstanceClass", "db.t3.micro"),
        "Engine": props.get("Engine") or parent.get("Engine", "aurora-postgresql"),
    }
    if props.get("EngineVersion"):
        params["EngineVersion"] = props["EngineVersion"]
    if props.get("PromotionTier") is not None:
        params["PromotionTier"] = str(props["PromotionTier"])
    _rds_call(_rds._create_db_instance, params, "AWS::RDS::DBInstance", "create")
    # A cold image cache makes the first member wait for the database image to pull.
    deadline = time.time() + _RDS_MEMBER_AVAILABLE_TIMEOUT
    while True:
        status = (_rds._instances.get(db_id) or {}).get("DBInstanceStatus")
        if status == "available":
            return
        if status in (None, "failed") or time.time() > deadline:
            _rds._delete_db_instance({"DBInstanceIdentifier": db_id, "SkipFinalSnapshot": "true"})
            raise ValueError(
                f"AWS::RDS::DBInstance {db_id} did not become available (status {status or 'missing'})")
        time.sleep(0.2)


# Aurora engines whose members run a database CreateDBInstance can start.
_RDS_AURORA_ENGINES = ("aurora-postgresql", "aurora-mysql")
_RDS_MEMBER_AVAILABLE_TIMEOUT = 900


def _rds_db_instance_create(logical_id, props, stack_name):
    """Provision an AWS::RDS::DBInstance.

    An Aurora cluster member is created by CreateDBInstance, which starts the
    cluster's database (nothing runs SQL for the Data API otherwise). Any other
    instance gets the same record shape written directly into rds._instances,
    without a database container: CFN provisioning is metadata-only there, and
    real connectivity happens via the CLI / SDK path.
    """
    db_id = props.get("DBInstanceIdentifier") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=63
    )
    parent = _rds._clusters.get(props.get("DBClusterIdentifier") or "")
    if parent and parent.get("Engine") in _RDS_AURORA_ENGINES:
        _rds_aurora_member_create(db_id, props, parent)
        instance = _rds._instances[db_id]
        instance.update(_rds_db_instance_fields(props))
        instance["TagList"] = props.get("Tags", [])
        return db_id, _rds_db_instance_attrs(instance)
    master_user = props.get("MasterUsername", "admin")
    master_pass = props.get("MasterUserPassword", "password")
    db_name = props.get("DBName", "")
    cluster_id = props.get("DBClusterIdentifier", "")

    # Aurora cluster members inherit master creds from the cluster.
    if cluster_id and cluster_id in _rds._clusters:
        parent = _rds._clusters[cluster_id]
        master_user = props.get("MasterUsername") or parent.get("MasterUsername", master_user)
        master_pass = props.get("MasterUserPassword") or parent.get("_MasterUserPassword", master_pass)
        if not db_name:
            db_name = parent.get("DatabaseName", "")

    subnet_group_name = props.get("DBSubnetGroupName", "default")
    arn = f"arn:aws:rds:{get_region()}:{get_account_id()}:db:{db_id}"
    fields = _rds_db_instance_fields(props)

    subnet_group = _rds._subnet_groups.get(subnet_group_name, {
        "DBSubnetGroupName": subnet_group_name,
        "DBSubnetGroupDescription": "default",
        "SubnetGroupStatus": "Complete",
        "Subnets": [],
        "VpcId": "vpc-00000000",
        "DBSubnetGroupArn": f"arn:aws:rds:{get_region()}:{get_account_id()}:subgrp:{subnet_group_name}",
    })

    instance = {
        "DBInstanceIdentifier": db_id,
        "DBInstanceStatus": "available",
        "MasterUsername": master_user,
        "_MasterUserPassword": master_pass,
        "DBName": db_name or "mydb",
        "Endpoint": {
            "Address": f"{db_id}.{new_uuid()[:8]}.{get_region()}.rds.amazonaws.com",
            "Port": _rds_db_instance_port(props),
            "HostedZoneId": "Z2R2ITUGPM61AM",
        },
        "InstanceCreateTime": _rds._format_time(time.time()),
        "DBSecurityGroups": [],
        "DBSubnetGroup": subnet_group,
        "PendingModifiedValues": {},
        "ReadReplicaDBInstanceIdentifiers": [],
        "ReadReplicaSourceDBInstanceIdentifier": "",
        "StorageEncrypted": _cfn_bool(props.get("StorageEncrypted", False)),
        "KmsKeyId": props.get("KmsKeyId", ""),
        "DbiResourceId": f"db-{new_uuid().replace('-', '')[:20].upper()}",
        "CACertificateIdentifier": "rds-ca-rsa2048-g1",
        "DBInstanceArn": arn,
        "DBClusterIdentifier": cluster_id,
        "TagList": props.get("Tags", []),
        "LatestRestorableTime": _rds._format_time(time.time()),
        **fields,
    }

    _rds._instances[db_id] = instance
    if cluster_id and cluster_id in _rds._clusters:
        members = _rds._clusters[cluster_id].setdefault("DBClusterMembers", [])
        if not any(m.get("DBInstanceIdentifier") == db_id for m in members):
            members.append({
                "DBInstanceIdentifier": db_id,
                "IsClusterWriter": True,
                "DBClusterParameterGroupStatus": "in-sync",
                "PromotionTier": fields["PromotionTier"],
            })

    return db_id, _rds_db_instance_attrs(instance)


def _rds_db_instance_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a DB instance in place; a create-only property replaces it."""
    instance = _rds._instances.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("DBInstanceIdentifier") or _physical_name(
            stack_name, logical_id or physical_id, lowercase=True, max_len=63),
        physical_id if instance is not None else None,
        _rds_db_instance_create, _rds_db_instance_delete,
    )
    if replaced is not None:
        return replaced
    if _requires_replacement("AWS::RDS::DBInstance", old_props, new_props):
        created = _seeded_create(_rds_db_instance_create, logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_rds_db_instance_delete, physical_id, old_props)
        return created
    _rds_apply_changed(instance, _rds_db_instance_fields(old_props), _rds_db_instance_fields(new_props))
    if _rds_db_instance_port(old_props) != _rds_db_instance_port(new_props):
        instance["Endpoint"]["Port"] = _rds_db_instance_port(new_props)
    if new_props.get("MasterUserPassword") not in (None, old_props.get("MasterUserPassword")):
        instance["_MasterUserPassword"] = new_props["MasterUserPassword"]
    _reconcile_tag_list(instance.setdefault("TagList", []), old_props, new_props)
    cluster = _rds._clusters.get(instance.get("DBClusterIdentifier") or "")
    for member in (cluster or {}).get("DBClusterMembers", []):
        if member.get("DBInstanceIdentifier") == physical_id:
            member["PromotionTier"] = instance["PromotionTier"]
    return physical_id, _rds_db_instance_attrs(instance)


def _rds_db_instance_snapshot(physical_id, props):
    instance = _rds._instances.get(physical_id)
    if instance is not None:
        _rds._create_snapshot_internal(_snapshot_id(physical_id), instance)


def _rds_db_instance_delete(physical_id, props):
    instance = _rds._instances.get(physical_id)
    if instance and instance.get("_docker_container_id"):
        # DeleteDBInstance stops the cluster's database with its last member.
        _rds_call(_rds._delete_db_instance,
                  {"DBInstanceIdentifier": physical_id, "SkipFinalSnapshot": "true"},
                  "AWS::RDS::DBInstance", "delete")
        return
    instance = _rds._instances.pop(physical_id, None)
    if instance:
        cluster_id = instance.get("DBClusterIdentifier")
        if cluster_id and cluster_id in _rds._clusters:
            members = _rds._clusters[cluster_id].get("DBClusterMembers", [])
            _rds._clusters[cluster_id]["DBClusterMembers"] = [
                m for m in members if m.get("DBInstanceIdentifier") != physical_id
            ]


# ---------------------------------------------------------------------------
# RDS DBSubnetGroup / DBParameterGroup / DBClusterParameterGroup
# ---------------------------------------------------------------------------

def _rds_raise(status, body, resource_type, action):
    text = body.decode("utf-8", errors="replace") if isinstance(body, bytes) else str(body)
    code = re.search(r"<Code>(.*?)</Code>", text)
    message = re.search(r"<Message>(.*?)</Message>", text, re.S)
    raise ValueError(
        f"{resource_type} {action} failed: "
        f"{code.group(1) if code else status}: {message.group(1) if message else text}")


def _rds_call(fn, params, resource_type, action):
    status, _headers, body = fn(params)
    if status >= 400:
        _rds_raise(status, body, resource_type, action)


def _rds_sync_tags(arn, old_props, new_props, resource_type):
    old_tags = _tag_map(old_props.get("Tags"))
    new_tags = _tag_map(new_props.get("Tags"))
    removed = sorted(old_tags.keys() - new_tags.keys())
    if removed:
        _rds_call(_rds._remove_tags, {"ResourceName": arn, **_ec_query({"TagKeys": removed})},
                  resource_type, "untag")
    changed = {k: v for k, v in new_tags.items() if old_tags.get(k) != v}
    if changed:
        _rds_call(_rds._add_tags, {"ResourceName": arn, **_ec_query({
            "Tags": [{"Key": k, "Value": v} for k, v in changed.items()]})},
            resource_type, "tag")


def _rds_parameter_values(props):
    return {str(k): str(v).lower() if isinstance(v, bool) else str(v)
            for k, v in (props.get("Parameters") or {}).items()}


def _rds_set_parameters(fn, name_key, name, values, resource_type, action):
    # CloudFormation uses each parameter's default apply method: a static
    # parameter refused as immediate goes pending-reboot.
    for pname, pvalue in values.items():
        for method in ("immediate", "pending-reboot"):
            status, _headers, body = fn({
                name_key: name,
                "Parameters.member.1.ParameterName": pname,
                "Parameters.member.1.ParameterValue": pvalue,
                "Parameters.member.1.ApplyMethod": method,
            })
            if status < 400:
                break
            if method == "immediate" and b"InvalidParameterCombination" in body:
                continue
            _rds_raise(status, body, resource_type, action)


def _rds_reset_parameters(fn, name_key, name, names, resource_type, action):
    params = {name_key: name}
    for i, pname in enumerate(names, 1):
        params[f"Parameters.member.{i}.ParameterName"] = pname
        params[f"Parameters.member.{i}.ApplyMethod"] = "immediate"
    _rds_call(fn, params, resource_type, action)


def _rds_update_parameters(modify_fn, reset_fn, name_key, name, old_props, new_props,
                           resource_type):
    old_values = _rds_parameter_values(old_props)
    new_values = _rds_parameter_values(new_props)
    changed = {k: v for k, v in new_values.items() if old_values.get(k) != v}
    if changed:
        _rds_set_parameters(modify_fn, name_key, name, changed, resource_type, "update")
    dropped = sorted(old_values.keys() - new_values.keys())
    if dropped:
        _rds_reset_parameters(reset_fn, name_key, name, dropped, resource_type, "update")


def _rds_subnet_group_create(logical_id, props, stack_name):
    name = props.get("DBSubnetGroupName") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=255)
    _rds_call(_rds._create_subnet_group, {
        "DBSubnetGroupName": name,
        **_ec_query({"DBSubnetGroupDescription": props.get("DBSubnetGroupDescription", ""),
                     "SubnetIds": props.get("SubnetIds") or []}),
    }, "AWS::RDS::DBSubnetGroup", "create")
    arn = _rds._subnet_groups[name]["DBSubnetGroupArn"]
    _rds_sync_tags(arn, {}, props, "AWS::RDS::DBSubnetGroup")
    return name, {"DBSubnetGroupArn": arn}


def _rds_subnet_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    if physical_id not in _rds._subnet_groups:
        return _rds_subnet_group_create(logical_id or physical_id, new_props, stack_name)
    _rds_call(_rds._modify_subnet_group, {
        "DBSubnetGroupName": physical_id,
        **_ec_query({"DBSubnetGroupDescription": new_props.get("DBSubnetGroupDescription", ""),
                     "SubnetIds": new_props.get("SubnetIds") or []}),
    }, "AWS::RDS::DBSubnetGroup", "update")
    arn = _rds._subnet_groups[physical_id]["DBSubnetGroupArn"]
    _rds_sync_tags(arn, old_props, new_props, "AWS::RDS::DBSubnetGroup")
    return physical_id, {"DBSubnetGroupArn": arn}


def _rds_subnet_group_delete(physical_id, props):
    _rds._delete_subnet_group({"DBSubnetGroupName": physical_id})


def _rds_param_group_attrs(name):
    return {"DBParameterGroupName": name,
            "DBParameterGroupArn": _rds._param_groups[name]["DBParameterGroupArn"]}


def _rds_param_group_create(logical_id, props, stack_name):
    name = props.get("DBParameterGroupName") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=255)
    _rds_call(_rds._create_param_group, {
        "DBParameterGroupName": name,
        "DBParameterGroupFamily": props.get("Family", ""),
        "Description": props.get("Description", ""),
    }, "AWS::RDS::DBParameterGroup", "create")
    _rds_set_parameters(_rds._modify_param_group, "DBParameterGroupName", name,
                        _rds_parameter_values(props), "AWS::RDS::DBParameterGroup", "create")
    _rds_sync_tags(_rds._param_groups[name]["DBParameterGroupArn"], {}, props,
                   "AWS::RDS::DBParameterGroup")
    return name, _rds_param_group_attrs(name)


def _rds_param_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    if physical_id not in _rds._param_groups:
        return _rds_param_group_create(logical_id or physical_id, new_props, stack_name)
    _rds_update_parameters(_rds._modify_param_group, _rds._reset_param_group,
                           "DBParameterGroupName", physical_id, old_props, new_props,
                           "AWS::RDS::DBParameterGroup")
    _rds_sync_tags(_rds._param_groups[physical_id]["DBParameterGroupArn"], old_props, new_props,
                   "AWS::RDS::DBParameterGroup")
    return physical_id, _rds_param_group_attrs(physical_id)


def _rds_param_group_delete(physical_id, props):
    _rds._delete_param_group({"DBParameterGroupName": physical_id})


def _rds_cluster_param_group_create(logical_id, props, stack_name):
    name = props.get("DBClusterParameterGroupName") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=255)
    _rds_call(_rds._create_db_cluster_param_group, {
        "DBClusterParameterGroupName": name,
        "DBParameterGroupFamily": props.get("Family", ""),
        "Description": props.get("Description", ""),
    }, "AWS::RDS::DBClusterParameterGroup", "create")
    _rds_set_parameters(_rds._modify_db_cluster_param_group, "DBClusterParameterGroupName", name,
                        _rds_parameter_values(props), "AWS::RDS::DBClusterParameterGroup", "create")
    _rds_sync_tags(_rds._db_cluster_param_groups[name]["DBClusterParameterGroupArn"], {}, props,
                   "AWS::RDS::DBClusterParameterGroup")
    return name, {}


def _rds_cluster_param_group_update(physical_id, old_props, new_props, stack_name,
                                    logical_id=None):
    if physical_id not in _rds._db_cluster_param_groups:
        return _rds_cluster_param_group_create(logical_id or physical_id, new_props, stack_name)
    _rds_update_parameters(_rds._modify_db_cluster_param_group, _rds._reset_db_cluster_param_group,
                           "DBClusterParameterGroupName", physical_id, old_props, new_props,
                           "AWS::RDS::DBClusterParameterGroup")
    _rds_sync_tags(_rds._db_cluster_param_groups[physical_id]["DBClusterParameterGroupArn"],
                   old_props, new_props, "AWS::RDS::DBClusterParameterGroup")
    return physical_id, {}


def _rds_cluster_param_group_delete(physical_id, props):
    _rds._delete_db_cluster_param_group({"DBClusterParameterGroupName": physical_id})


# ---------------------------------------------------------------------------
# DocumentDB (AWS::DocDB::*)
# ---------------------------------------------------------------------------

_DOCDB_CLUSTER_PROPS = (
    "EngineVersion", "MasterUsername", "MasterUserPassword", "DBSubnetGroupName",
    "DBClusterParameterGroupName", "PreferredBackupWindow", "PreferredMaintenanceWindow", "KmsKeyId",
    "StorageType", "NetworkType", "BackupRetentionPeriod", "Port", "DeletionProtection",
    "StorageEncrypted", "CopyTagsToSnapshot", "ManageMasterUserPassword", "MasterUserSecretKmsKeyId",
    "AvailabilityZones", "VpcSecurityGroupIds", "EnableCloudwatchLogsExports",
)
_DOCDB_CLUSTER_MODIFIABLE = (
    "EngineVersion", "MasterUserPassword", "DBClusterParameterGroupName", "PreferredBackupWindow",
    "PreferredMaintenanceWindow", "BackupRetentionPeriod", "Port", "DeletionProtection",
    "CopyTagsToSnapshot", "VpcSecurityGroupIds", "StorageType", "ManageMasterUserPassword",
    "MasterUserSecretKmsKeyId",
)
_DOCDB_INSTANCE_PROPS = (
    "DBInstanceClass", "AvailabilityZone", "PreferredMaintenanceWindow", "AutoMinorVersionUpgrade",
    "CACertificateIdentifier", "EnablePerformanceInsights",
)
_DOCDB_INSTANCE_MODIFIABLE = (
    "DBInstanceClass", "PreferredMaintenanceWindow", "AutoMinorVersionUpgrade",
    "CACertificateIdentifier", "EnablePerformanceInsights",
)


def _docdb_sync_tags(arn, old_props, new_props, resource_type):
    old_tags = _tag_map(old_props.get("Tags"))
    new_tags = _tag_map(new_props.get("Tags"))
    removed = sorted(old_tags.keys() - new_tags.keys())
    if removed:
        _rds_call(_docdb._remove_tags, {"ResourceName": arn, **_ec_query({"TagKeys": removed})},
                  resource_type, "untag")
    changed = {k: v for k, v in new_tags.items() if old_tags.get(k) != v}
    if changed:
        _rds_call(_docdb._add_tags, {"ResourceName": arn, **_ec_query({
            "Tags": [{"Key": k, "Value": v} for k, v in changed.items()]})}, resource_type, "tag")


def _docdb_cluster_attrs(cluster):
    return {
        "ClusterResourceId": cluster["DbClusterResourceId"],
        "Endpoint": cluster["Endpoint"],
        "Port": str(cluster["Port"]),
        "ReadEndpoint": cluster["ReaderEndpoint"],
    }


def _docdb_cluster_create(logical_id, props, stack_name):
    cluster_id = props.get("DBClusterIdentifier") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=63)
    _rds_call(_docdb._create_db_cluster, {
        "DBClusterIdentifier": cluster_id, "Engine": "docdb",
        **_ec_query({k: props[k] for k in _DOCDB_CLUSTER_PROPS if props.get(k) not in (None, "")}),
        **_ec_query({"Tags": props.get("Tags") or []}),
    }, "AWS::DocDB::DBCluster", "create")
    return cluster_id, _docdb_cluster_attrs(_docdb._clusters[cluster_id])


def _docdb_cluster_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    cluster = _docdb._clusters.get(physical_id)
    if cluster is None:
        return _docdb_cluster_create(logical_id or physical_id, new_props, stack_name)
    changed = {k: new_props.get(k) for k in _DOCDB_CLUSTER_MODIFIABLE
               if old_props.get(k) != new_props.get(k) and new_props.get(k) not in (None, "")}
    if changed:
        _rds_call(_docdb._modify_db_cluster, {
            "DBClusterIdentifier": physical_id, "ApplyImmediately": "true", **_ec_query(changed),
        }, "AWS::DocDB::DBCluster", "update")
    _docdb_sync_tags(cluster["DBClusterArn"], old_props, new_props, "AWS::DocDB::DBCluster")
    return physical_id, _docdb_cluster_attrs(cluster)


def _docdb_cluster_delete(physical_id, props):
    if physical_id in _docdb._clusters:
        _rds_call(_docdb._delete_db_cluster, {"DBClusterIdentifier": physical_id, "SkipFinalSnapshot": "true"},
                  "AWS::DocDB::DBCluster", "delete")


def _docdb_instance_attrs(instance):
    endpoint = instance.get("Endpoint") or {}
    return {"Endpoint": endpoint.get("Address", ""), "Port": str(endpoint.get("Port", ""))}


def _docdb_instance_create(logical_id, props, stack_name):
    db_id = props.get("DBInstanceIdentifier") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=63)
    _rds_call(_docdb._create_db_instance, {
        "DBInstanceIdentifier": db_id, "Engine": "docdb",
        "DBClusterIdentifier": props.get("DBClusterIdentifier", ""),
        **_ec_query({k: props[k] for k in _DOCDB_INSTANCE_PROPS if props.get(k) not in (None, "")}),
        **_ec_query({"Tags": props.get("Tags") or []}),
    }, "AWS::DocDB::DBInstance", "create")
    instance = _ec_wait_available(_docdb._instances, db_id, "DBInstanceStatus", "AWS::DocDB::DBInstance")
    if instance.get("DBInstanceStatus") == "failed":
        raise ValueError(f"AWS::DocDB::DBInstance {db_id} failed to start")
    return db_id, _docdb_instance_attrs(instance)


def _docdb_instance_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    instance = _docdb._instances.get(physical_id)
    if instance is None:
        return _docdb_instance_create(logical_id or physical_id, new_props, stack_name)
    changed = {k: new_props.get(k) for k in _DOCDB_INSTANCE_MODIFIABLE
               if old_props.get(k) != new_props.get(k) and new_props.get(k) not in (None, "")}
    if changed:
        _rds_call(_docdb._modify_db_instance, {
            "DBInstanceIdentifier": physical_id, "ApplyImmediately": "true", **_ec_query(changed),
        }, "AWS::DocDB::DBInstance", "update")
    _docdb_sync_tags(instance["DBInstanceArn"], old_props, new_props, "AWS::DocDB::DBInstance")
    return physical_id, _docdb_instance_attrs(instance)


def _docdb_instance_delete(physical_id, props):
    if physical_id in _docdb._instances:
        _rds_call(_docdb._delete_db_instance, {"DBInstanceIdentifier": physical_id},
                  "AWS::DocDB::DBInstance", "delete")


def _docdb_param_group_props(props):
    """AWS::DocDB::DBClusterParameterGroup names the group ``Name``."""
    return {**{k: v for k, v in props.items() if k != "Name"},
            "DBClusterParameterGroupName": props.get("Name")}


def _docdb_cluster_param_group_create(logical_id, props, stack_name):
    return _rds_cluster_param_group_create(logical_id, _docdb_param_group_props(props), stack_name)


def _docdb_cluster_param_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    return _rds_cluster_param_group_update(physical_id, _docdb_param_group_props(old_props),
                                           _docdb_param_group_props(new_props), stack_name, logical_id)


# ---------------------------------------------------------------------------
# SecretsManager SecretTargetAttachment
# ---------------------------------------------------------------------------

_SM_TARGET_KEYS = ("engine", "host", "port", "dbname")


def _sm_target_connection(target_type, target_id):
    """The connection keys the attachment writes into the secret JSON."""
    if target_type in ("AWS::RDS::DBInstance", "AWS::DocDB::DBInstance"):
        store = _docdb._instances if target_type == "AWS::DocDB::DBInstance" else _rds._instances
        record = store.get(target_id)
        if record:
            endpoint = record.get("Endpoint") or {}
            host, port, dbname = endpoint.get("Address"), endpoint.get("Port"), record.get("DBName")
    elif target_type in ("AWS::RDS::DBCluster", "AWS::DocDB::DBCluster"):
        store = _docdb._clusters if target_type == "AWS::DocDB::DBCluster" else _rds._clusters
        record = store.get(target_id)
        if record:
            host, port, dbname = record.get("Endpoint"), record.get("Port"), record.get("DatabaseName")
    else:
        raise ValueError(f"AWS::SecretsManager::SecretTargetAttachment: TargetType {target_type} "
                         "is not supported")
    if not record:
        raise ValueError(f"AWS::SecretsManager::SecretTargetAttachment: {target_type} "
                         f"{target_id} not found")
    engine = record.get("Engine", "")
    for prefix, name in (("docdb", "mongo"), ("aurora-postgresql", "postgres"), ("aurora", "mysql"),
                         ("oracle", "oracle"), ("sqlserver", "sqlserver")):
        if engine.startswith(prefix):
            engine = name
            break
    info = {"engine": engine, "host": host, "port": int(port)}
    if dbname:
        info["dbname"] = dbname
    return info


def _sm_rewrite_secret(secret_id, info, resource_type, action):
    _key, secret = _sm._resolve(secret_id)
    if not secret or secret.get("DeletedDate"):
        if action == "delete":
            return None
        raise ValueError(f"{resource_type} {action} failed: "
                         "Secrets Manager can't find the specified secret.")
    current = next((v.get("SecretString") for v in secret["Versions"].values()
                    if "AWSCURRENT" in v.get("Stages", [])), None)
    try:
        value = json.loads(current or "{}")
    except ValueError:
        value = None
    if not isinstance(value, dict):
        if action == "delete":
            return None
        raise ValueError(f"{resource_type} {action} failed: the secret value is not a JSON object")
    value = {k: v for k, v in value.items() if k not in _SM_TARGET_KEYS}
    value.update(info)
    resp = _sm._put_secret_value({"SecretId": secret["ARN"], "SecretString": json.dumps(value)})
    if resp[0] >= 400:
        raise ValueError(f"{resource_type} {action} failed: {resp[2]!r}")
    return secret["ARN"]


def _sm_target_attachment_create(logical_id, props, stack_name):
    info = _sm_target_connection(props.get("TargetType"), props.get("TargetId"))
    arn = _sm_rewrite_secret(props.get("SecretId"), info,
                             "AWS::SecretsManager::SecretTargetAttachment", "create")
    return arn, {}


def _sm_target_attachment_update(physical_id, old_props, new_props, stack_name):
    info = _sm_target_connection(new_props.get("TargetType"), new_props.get("TargetId"))
    arn = _sm_rewrite_secret(physical_id, info,
                             "AWS::SecretsManager::SecretTargetAttachment", "update")
    return arn, {}


def _sm_target_attachment_delete(physical_id, props):
    _sm_rewrite_secret(physical_id, {}, "AWS::SecretsManager::SecretTargetAttachment", "delete")


# ---------------------------------------------------------------------------
# SecretsManager RotationSchedule
# ---------------------------------------------------------------------------

def _sm_rotation_schedule_rotate(props, immediately):
    if props.get("HostedRotationLambda"):
        raise ValueError("AWS::SecretsManager::RotationSchedule: HostedRotationLambda is not supported")
    data = {"SecretId": props.get("SecretId"), "RotateImmediately": immediately}
    if props.get("RotationLambdaARN"):
        data["RotationLambdaARN"] = props["RotationLambdaARN"]
    rules = props.get("RotationRules")
    if rules:
        data["RotationRules"] = {k: int(v) if k == "AutomaticallyAfterDays" else v for k, v in rules.items()}
    status, _headers, body = _sm._rotate_secret(data)
    if status >= 400:
        err = json.loads(body)
        raise ValueError(err.get("message") or err.get("Message") or body)
    return json.loads(body)["ARN"]


def _sm_rotation_schedule_create(logical_id, props, stack_name):
    return _sm_rotation_schedule_rotate(props, True), {}


def _sm_rotation_schedule_update(physical_id, old_props, new_props, stack_name):
    if old_props.get("SecretId") != new_props.get("SecretId"):
        # A replacement: the schedule moves to the new secret, and the cleanup cancels the old one.
        return _sm_rotation_schedule_rotate(new_props, True), {}
    immediately = str(new_props.get("RotateImmediatelyOnUpdate", True)).lower() != "false"
    return _sm_rotation_schedule_rotate(new_props, immediately), {}


def _sm_rotation_schedule_delete(physical_id, props):
    _sm._cancel_rotate_secret({"SecretId": physical_id})


# ---------------------------------------------------------------------------
# AutoScaling Group
# ---------------------------------------------------------------------------

def _asg_create(logical_id, props, stack_name):
    name = props.get("AutoScalingGroupName") or _physical_name(stack_name, logical_id, max_len=255)
    arn = f"arn:aws:autoscaling:{get_region()}:{get_account_id()}:autoScalingGroup:{new_uuid()}:autoScalingGroupName/{name}"
    asg = {
        "AutoScalingGroupName": name,
        "AutoScalingGroupARN": arn,
        **_asg_fields(props),
        "Instances": [],
        "CreatedTime": now_iso(),
        "Tags": [],
        "Status": "",
    }
    tags = []
    for t in props.get("Tags", []):
        tags.append({
            "Key": t.get("Key", ""),
            "Value": t.get("Value", ""),
            "ResourceId": name,
            "ResourceType": "auto-scaling-group",
            "PropagateAtLaunch": _cfn_bool(t.get("PropagateAtLaunch", False)),
        })
    asg["Tags"] = tags
    _asg._asgs[name] = asg
    _asg._tags[name] = tags
    return name, {"AutoScalingGroupARN": arn, "Arn": arn}


def _asg_mixed_instances_policy(policy, stored=None):
    from ministack.services.autoscaling import resolve_mixed_instances_policy

    if not policy:
        return None
    distribution = dict(policy.get("InstancesDistribution") or {})
    for key in ("OnDemandBaseCapacity", "OnDemandPercentageAboveBaseCapacity", "SpotInstancePools"):
        if key in distribution:
            distribution[key] = int(distribution[key])
    resolved, error = resolve_mixed_instances_policy({**policy, "InstancesDistribution": distribution}, stored)
    if error:
        raise ValueError(error)
    return resolved


def _asg_fields(props, stored_policy=None):
    """The group members a template sets, for create and update alike; an update passes the group's
    MixedInstancesPolicy, which keeps the members the template no longer sets."""
    from ministack.services.autoscaling import _SOURCE_ERROR

    has_lt, has_mixed = bool(props.get("LaunchTemplate")), bool(props.get("MixedInstancesPolicy"))
    if (has_lt and has_mixed) or not (has_lt or has_mixed or props.get("LaunchConfigurationName")
                                      or props.get("InstanceId")):
        raise ValueError(_SOURCE_ERROR)
    zone_id = props.get("VPCZoneIdentifier", "")
    return {
        "LaunchConfigurationName": props.get("LaunchConfigurationName", ""),
        "LaunchTemplate": _asg_launch_template(props.get("LaunchTemplate")),
        "MixedInstancesPolicy": _asg_mixed_instances_policy(props.get("MixedInstancesPolicy"), stored_policy),
        "MinSize": int(props.get("MinSize", 0)),
        "MaxSize": int(props.get("MaxSize", 0)),
        "DesiredCapacity": int(props.get("DesiredCapacity", props.get("MinSize", 0))),
        "DefaultCooldown": int(props.get("Cooldown", 300)),
        "AvailabilityZones": props.get("AvailabilityZones", [f"{get_region()}a"]),
        "HealthCheckType": props.get("HealthCheckType", "EC2"),
        "HealthCheckGracePeriod": int(props.get("HealthCheckGracePeriod", 300)),
        "VPCZoneIdentifier": ",".join(zone_id) if isinstance(zone_id, list) else zone_id,
        "TerminationPolicies": props.get("TerminationPolicies", ["Default"]),
        "NewInstancesProtectedFromScaleIn": props.get("NewInstancesProtectedFromScaleIn", False),
    }


def _asg_launch_template(spec):
    from ministack.services.autoscaling import resolve_launch_template

    spec = spec or {}
    resolved, error = resolve_launch_template(
        spec.get("LaunchTemplateId"), spec.get("LaunchTemplateName"),
        None if spec.get("Version") is None else str(spec["Version"]))
    if error:
        raise ValueError(error)
    return resolved


def _asg_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """AutoScalingGroupName and InstanceId replace; the rest is in place (aws-resource-autoscaling-autoscalinggroup)."""
    name = new_props.get("AutoScalingGroupName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=255)
    asg = _asg._asgs.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        (name, new_props.get("InstanceId")),
        (asg["AutoScalingGroupName"], old_props.get("InstanceId")) if asg else None,
        _asg_create, _asg_delete,
    )
    if replaced is not None:
        return replaced
    asg.update(_asg_fields(new_props, asg.get("MixedInstancesPolicy")))
    # Tags from CreateOrUpdateTags stay.
    tags = _asg._tags.get(physical_id)
    if tags is None:
        tags = list(asg.get("Tags") or [])
    _reconcile_tag_list(tags, old_props, new_props)
    declared = {
        str(t["Key"]): t for t in (new_props.get("Tags") or [])
        if isinstance(t, dict) and "Key" in t
    }
    for tag in tags:
        spec = declared.get(tag.get("Key"))
        if spec is not None:
            tag["ResourceId"] = physical_id
            tag["ResourceType"] = "auto-scaling-group"
            tag["PropagateAtLaunch"] = _cfn_bool(spec.get("PropagateAtLaunch", False))
    asg["Tags"] = tags
    _asg._tags[physical_id] = tags
    arn = asg["AutoScalingGroupARN"]
    return physical_id, {"AutoScalingGroupARN": arn, "Arn": arn}


def _asg_delete(physical_id, props):
    _asg._asgs.pop(physical_id, None)
    _asg._tags.pop(physical_id, None)
    _asg._delete_group_hooks(physical_id)
    _asg._delete_group_policies(physical_id)


def _asg_lc_create(logical_id, props, stack_name):
    name = props.get("LaunchConfigurationName") or _physical_name(
        stack_name, logical_id, max_len=255)
    arn = f"arn:aws:autoscaling:{get_region()}:{get_account_id()}:launchConfiguration:{new_uuid()}:launchConfigurationName/{name}"
    _asg._launch_configs[name] = {
        "LaunchConfigurationName": name,
        "LaunchConfigurationARN": arn,
        "ImageId": props.get("ImageId", "ami-00000000"),
        "InstanceType": props.get("InstanceType", "t2.micro"),
        "KeyName": props.get("KeyName", ""),
        "SecurityGroups": props.get("SecurityGroups", []),
        "UserData": props.get("UserData", ""),
        "CreatedTime": now_iso(),
    }
    return name, {"Arn": arn}


def _asg_lc_delete(physical_id, props):
    _asg._launch_configs.pop(physical_id, None)


def _asg_policy_create(logical_id, props, stack_name):
    asg_name = props.get("AutoScalingGroupName", "")
    policy_name = props.get("PolicyName") or _physical_name(stack_name, logical_id, max_len=255)
    arn = f"arn:aws:autoscaling:{get_region()}:{get_account_id()}:scalingPolicy:{new_uuid()}:autoScalingGroupName/{asg_name}:policyName/{policy_name}"
    key = f"{asg_name}/{policy_name}"
    record = _asg._policy_record(asg_name, policy_name, arn, props)
    _asg._delete_policy_alarms(_asg._policies.get(key))
    _asg._put_tracking_alarms(record)
    _asg._policies[key] = record
    return arn, {"Arn": arn, "PolicyName": policy_name}


def _asg_policy_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """AutoScalingGroupName replaces; the rest is in place (aws-resource-autoscaling-scalingpolicy)."""
    asg_name = new_props.get("AutoScalingGroupName", "")
    current = next(
        (p for p in _asg._policies.values() if p.get("PolicyARN") == physical_id), None)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        asg_name, current["AutoScalingGroupName"] if current else None,
        _asg_policy_create, _asg_policy_delete,
    )
    if replaced is not None:
        return replaced
    record = _asg._policy_record(asg_name, current["PolicyName"], physical_id, new_props)
    _asg._delete_policy_alarms(current)
    _asg._put_tracking_alarms(record)
    current.clear()
    current.update(record)
    return physical_id, {"Arn": physical_id, "PolicyName": current["PolicyName"]}


def _asg_policy_delete(physical_id, props):
    # physical_id is the ARN, find matching key
    for k, v in list(_asg._policies.items()):
        if v.get("PolicyARN") == physical_id:
            _asg._delete_policy_alarms(_asg._policies.pop(k, None))
            break


def _asg_hook_create(logical_id, props, stack_name):
    asg_name = props.get("AutoScalingGroupName", "")
    hook_name = props.get("LifecycleHookName") or _physical_name(stack_name, logical_id, max_len=255)
    _asg._hooks[f"{asg_name}/{hook_name}"] = _asg._hook_record(asg_name, hook_name, props)
    return hook_name, {"LifecycleHookName": hook_name}


def _asg_hook_update(physical_id, old_props, new_props, stack_name):
    """AutoScalingGroupName and LifecycleHookName replace; the rest is in place and a dropped member stays."""
    asg_name = new_props.get("AutoScalingGroupName", "")
    key = f"{asg_name}/{physical_id}"
    current = _asg._hooks.get(key, {})
    _asg._hooks[key] = _asg._hook_record(asg_name, physical_id, {**current, **new_props})
    return physical_id, {"LifecycleHookName": physical_id}


def _asg_hook_delete(physical_id, props):
    asg_name = props.get("AutoScalingGroupName", "")
    _asg._hooks.pop(f"{asg_name}/{physical_id}", None)


def _asg_scheduled_create(logical_id, props, stack_name):
    """Ref returns the generated name (aws-resource-autoscaling-scheduledaction)."""
    asg_name = props.get("AutoScalingGroupName", "")
    action_name = _physical_name(stack_name, logical_id, max_len=255)
    arn = f"arn:aws:autoscaling:{get_region()}:{get_account_id()}:scheduledUpdateGroupAction:{new_uuid()}:autoScalingGroupName/{asg_name}:scheduledActionName/{action_name}"
    _asg._scheduled_actions[f"{asg_name}/{action_name}"] = _asg._scheduled_action_record(
        asg_name, action_name, arn, props)
    return action_name, {"Arn": arn, "ScheduledActionName": action_name}


def _asg_scheduled_find(physical_id, props):
    """The store key and record, by name in the group or by ARN (the older physical id)."""
    asg_name = props.get("AutoScalingGroupName", "")
    for key, action in _asg._scheduled_actions.items():
        if (action.get("ScheduledActionARN") == physical_id
                or (action.get("ScheduledActionName") == physical_id
                    and action.get("AutoScalingGroupName") == asg_name)):
            return key, action
    return None, None


def _asg_scheduled_update(physical_id, old_props, new_props, stack_name,
                          logical_id=None):
    """AutoScalingGroupName replaces; the rest is in place (aws-resource-autoscaling-scheduledaction)."""
    asg_name = new_props.get("AutoScalingGroupName", "")
    _key, current = _asg_scheduled_find(physical_id, old_props)
    # The replacement keeps the generated name, so the predecessor goes explicitly.
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        asg_name, current["AutoScalingGroupName"] if current else None,
        _asg_scheduled_create, _asg_scheduled_delete,
        delete_when_id_unchanged=True,
    )
    if replaced is not None:
        return replaced
    record = _asg._scheduled_action_record(
        asg_name, current["ScheduledActionName"], current["ScheduledActionARN"], new_props)
    current.clear()
    current.update(record)
    return physical_id, {"Arn": current["ScheduledActionARN"],
                         "ScheduledActionName": current["ScheduledActionName"]}


def _asg_scheduled_delete(physical_id, props):
    key, _action = _asg_scheduled_find(physical_id, props)
    if key is not None:
        _asg._scheduled_actions.pop(key, None)


# Resource Handler Registry
# ===========================================================================

# --- AWS Backup ---


def _backup_vault_create(logical_id, props, stack_name):
    name = props.get("BackupVaultName") or _physical_name(stack_name, logical_id, max_len=50)
    tags = {t["Key"]: t["Value"] for t in props.get("BackupVaultTags", [])} if isinstance(props.get("BackupVaultTags"), list) else props.get("BackupVaultTags", {})
    body = {
        "EncryptionKeyArn": props.get("EncryptionKeyArn", ""),
        "BackupVaultTags": tags,
    }
    _backup._create_vault(name, body)
    arn = _backup._vault_arn(name)
    return name, {"BackupVaultArn": arn, "BackupVaultName": name}


def _backup_vault_delete(physical_id, props):
    _backup._vaults.pop(physical_id, None)


def _backup_vault_update(physical_id, old_props, new_props, stack_name,
                         logical_id=None):
    """Update a backup vault in place, keeping its creation date and its
    recovery-point count. Of the "Update requires: No interruption"
    properties on the resource reference only ``BackupVaultTags`` is stored
    by the create, so only the tags are applied here (``AccessPolicy``,
    ``LockConfiguration`` and ``Notifications`` stay unmodelled);
    ``BackupVaultName`` and ``EncryptionKeyArn`` require replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-backup-backupvault.html).
    Without a handler the create ran again and answered
    ``AlreadyExistsException``, which the create handler drops, so a tag
    change never reached the vault. A changed name replaces; a changed
    encryption key under the unchanged, required name is refused by the
    ``_CUSTOM_NAME_REPLACEMENT`` rule before this handler runs.
    """
    name = new_props.get("BackupVaultName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=50)
    vault = _backup._vaults.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, vault.get("BackupVaultName") if vault else None,
        _backup_vault_create, _backup_vault_delete,
    )
    if replaced is not None:
        return replaced

    _reconcile_tag_map(vault.setdefault("BackupVaultTags", {}),
                       old_props, new_props, prop="BackupVaultTags")
    return physical_id, {
        "BackupVaultArn": vault["BackupVaultArn"],
        "BackupVaultName": physical_id,
    }


def _backup_plan_body(props):
    """The ``CreateBackupPlan`` body for an ``AWS::Backup::BackupPlan``. The
    CloudFormation type spells the rule list ``BackupPlanRule`` and the vault
    of a rule ``TargetBackupVault`` where the API uses ``Rules`` and
    ``TargetBackupVaultName``
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-properties-backup-backupplan-backupplanresourcetype.html,
    https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-properties-backup-backupplan-backupruleresourcetype.html);
    the other members carry the same names. Storing the template shape
    verbatim left every CloudFormation plan with no rules at all when read
    back through ``GetBackupPlan``."""
    plan = dict(props.get("BackupPlan") or {})
    rules = plan.pop("BackupPlanRule", None)
    if rules is not None:
        plan["Rules"] = [
            {("TargetBackupVaultName" if key == "TargetBackupVault" else key): value
             for key, value in rule.items()}
            for rule in rules if isinstance(rule, dict)
        ]
    return {"BackupPlan": plan, "BackupPlanTags": _tag_map(props.get("BackupPlanTags"))}


def _backup_plan_create(logical_id, props, stack_name):
    _, _, resp_bytes = _backup._create_plan(_backup_plan_body(props))
    resp = json.loads(resp_bytes)
    plan_id = resp["BackupPlanId"]
    return plan_id, {"BackupPlanArn": resp["BackupPlanArn"], "BackupPlanId": plan_id, "VersionId": resp["VersionId"]}


def _backup_plan_delete(physical_id, props):
    _backup._plans.pop(physical_id, None)


def _backup_plan_update(physical_id, old_props, new_props, stack_name,
                        logical_id=None):
    """Update a backup plan in place through ``UpdateBackupPlan``, keeping
    its id (what ``Ref`` returns), its ARN and its version history. Both
    properties of this type are "Update requires: No interruption", so it has
    no replacement path at all
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-backup-backupplan.html);
    the create handler minted a second plan under a fresh id and the engine
    then deleted the first, so every ``AWS::Backup::BackupSelection`` and
    every reader holding the old id lost it. ``VersionId`` rolls, as the call
    does it.
    """
    body = _backup_plan_body(new_props)
    status, _, resp_bytes = _backup._update_plan(physical_id, body)
    if status >= 400:
        raise ValueError(f"AWS::Backup::BackupPlan update failed: {resp_bytes!r}")
    resp = json.loads(resp_bytes)
    plan = _backup._plans[physical_id]
    _reconcile_tag_map(plan.setdefault("Tags", {}), old_props, new_props,
                       prop="BackupPlanTags")
    return physical_id, {
        "BackupPlanArn": resp["BackupPlanArn"],
        "BackupPlanId": physical_id,
        "VersionId": resp["VersionId"],
    }


def _s3tables_bucket_name(props, stack_name, logical_id):
    return props.get("TableBucketName") or _physical_name(stack_name, logical_id, lowercase=True, max_len=63)


def _s3tables_bucket_create(logical_id, props, stack_name):
    name = _s3tables_bucket_name(props, stack_name, logical_id)
    arn = _s3tables._bucket_arn(name)
    _s3tables._table_buckets[name] = {
        "arn": arn, "name": name,
        "ownerAccountId": get_account_id(),
        "createdAt": now_iso(), "tableCount": 0,
    }
    _s3._buckets.setdefault(name, {"created": now_iso(), "objects": {}, "region": get_region()})
    return arn, {"TableBucketARN": arn}


def _s3tables_bucket_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """TableBucketName replaces the bucket; the other properties keep it."""
    name = physical_id.rsplit("/", 1)[-1]
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        _s3tables_bucket_name(new_props, stack_name, logical_id or physical_id),
        name if name in _s3tables._table_buckets else None,
        _s3tables_bucket_create, _s3tables_bucket_delete,
    )
    if replaced is not None:
        return replaced
    return physical_id, {"TableBucketARN": physical_id}


def _s3tables_bucket_delete(physical_id, props):
    name = physical_id.rsplit("/", 1)[-1]
    _s3tables._table_buckets.pop(name, None)
    _s3._buckets.pop(name, None)


def _s3tables_namespace_create(logical_id, props, stack_name):
    bucket_arn = props.get("TableBucketARN", "")
    namespace = props.get("Namespace", "")
    key = _s3tables._ns_key(bucket_arn, namespace)
    _s3tables._namespaces[key] = {
        "namespace": [namespace], "createdAt": now_iso(),
        "createdBy": get_account_id(), "ownerAccountId": get_account_id(),
        "tableBucketARN": bucket_arn,
    }
    return f"{bucket_arn}|{namespace}", {"TableBucketARN": bucket_arn, "Namespace": namespace}


def _s3tables_namespace_delete(physical_id, props):
    bucket_arn = props.get("TableBucketARN", "")
    namespace = props.get("Namespace", "")
    _s3tables._namespaces.pop(_s3tables._ns_key(bucket_arn, namespace), None)


_S3TABLES_TABLE_CREATE_ONLY = (
    "TableBucketARN", "OpenTableFormat", "IcebergMetadata", "WithoutMetadata",
    "StorageClassConfiguration",
)


def _s3tables_table_key(props):
    return _s3tables._table_key(
        props.get("TableBucketARN", ""), props.get("Namespace", ""), props.get("TableName", ""))


def _s3tables_table_attrs(table):
    return {"TableARN": table["tableARN"], "TableBucketARN": table["tableBucketARN"],
            "WarehouseLocation": table["warehouseLocation"], "Namespace": table["namespace"][0],
            "TableName": table["name"]}


def _s3tables_table_create(logical_id, props, stack_name):
    bucket_arn = props.get("TableBucketARN", "")
    namespace = props.get("Namespace", "")
    table_name = props.get("TableName", "")
    key = _s3tables_table_key(props)
    if key in _s3tables._tables:
        raise ValueError("A table with an identical name already exists in the namespace.")
    bucket_name = bucket_arn.rsplit("/", 1)[-1]
    location = f"s3://{bucket_name}/{namespace}/{table_name}"
    # IcebergMetadata.IcebergSchema.SchemaFieldList is how CFN (and CDK's
    # Table L1/L2 constructs) declare the table's columns; without parsing it
    # here every CFN-created table ends up with an empty Iceberg schema, which
    # then fails downstream (e.g. a Firehose Iceberg-destination delivery
    # errors with "does not have a column with name ...") even though the
    # template clearly declares one.
    schema_field_list = (
        props.get("IcebergMetadata", {}).get("IcebergSchema", {}).get("SchemaFieldList", [])
    )
    try:
        schema_fields = [
            {"name": f["Name"], "type": _s3tables._iceberg_field_type(f.get("Type", "string")),
             "required": f.get("Required", False)}
            for f in schema_field_list
        ]
    except ValueError:
        raise ValueError("The specified metadata is not valid") from None
    iceberg_metadata = _s3tables._created_table_metadata(table_name, schema_fields, location, {})
    metadata_location = (f"s3://{bucket_name}/{namespace}/{table_name}/metadata/v0.metadata.json"
                         if props.get("IcebergMetadata") else None)
    table_arn = _s3tables._table_arn(bucket_arn, namespace, table_name)
    _s3tables._tables[key] = {
        "name": table_name, "tableARN": table_arn, "namespace": [namespace],
        "tableBucketARN": bucket_arn, "format": "ICEBERG",
        "createdAt": now_iso(), "modifiedAt": now_iso(),
        "ownerAccountId": get_account_id(),
        "metadataLocation": metadata_location, "warehouseLocation": location,
        "_iceberg_metadata": iceberg_metadata, "_metadata_version": 0,
        "_schema_fields": schema_fields,
    }
    if metadata_location:
        _s3tables._write_metadata_file(metadata_location, iceberg_metadata)
    for b in _s3tables._table_buckets.values():
        if b["arn"] == bucket_arn:
            b["tableCount"] = b.get("tableCount", 0) + 1
            break
    return table_arn, _s3tables_table_attrs(_s3tables._tables[key])


def _s3tables_table_update(physical_id, old_props, new_props, stack_name):
    """Compaction, SnapshotManagement and Tags keep the table; any other change replaces it."""
    old_key = _s3tables_table_key(old_props)
    table = _s3tables._tables.get(old_key)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, None,
        _s3tables_table_key(new_props), old_key if table else None,
        _s3tables_table_create, _s3tables_table_delete,
    )
    if replaced is not None:
        return replaced
    if any(old_props.get(p) != new_props.get(p) for p in _S3TABLES_TABLE_CREATE_ONLY):
        # The replacement is created first, so its unchanged name is refused.
        return _s3tables_table_create(physical_id, new_props, stack_name)
    return physical_id, _s3tables_table_attrs(table)


def _s3tables_table_delete(physical_id, props):
    _s3tables._tables.pop(_s3tables_table_key(props), None)


# --- Kinesis Data Firehose DeliveryStream ---

def _firehose_delivery_stream_create(logical_id, props, stack_name):
    # CFN Properties mirror the CreateDeliveryStream API shape (destination
    # configs, DeliveryStreamType, Tags), so pass them straight through to the
    # existing Firehose control plane. Ref returns the stream name; Fn::GetAtt
    # Arn returns the stream ARN.
    name = props.get("DeliveryStreamName") or _physical_name(
        stack_name, logical_id, max_len=64
    )
    data = dict(props)
    data["DeliveryStreamName"] = name
    status, _headers, body = _firehose._create_delivery_stream(data)
    if status >= 400:
        raise ValueError(
            f"AWS::KinesisFirehose::DeliveryStream create failed: {body!r}"
        )
    return name, {"Arn": _firehose._stream_arn(name)}


def _firehose_delivery_stream_update(physical_id, old_props, new_props, stack_name):
    # DeliveryStreamName, DeliveryStreamType, and the source configs require
    # replacement; destination configuration changes apply in place.
    replace_keys = (
        "DeliveryStreamName", "DeliveryStreamType",
        "KinesisStreamSourceConfiguration", "MSKSourceConfiguration",
    )
    if any(new_props.get(k) != old_props.get(k) for k in replace_keys):
        new_id, attrs = _firehose_delivery_stream_create(
            physical_id, new_props, stack_name
        )
        _delete_predecessor(_firehose_delivery_stream_delete, physical_id, old_props)
        return new_id, attrs
    stream = _firehose._streams.get(physical_id)
    if stream is None:
        return _firehose_delivery_stream_create(physical_id, new_props, stack_name)
    dtype, cfg = _firehose._resolve_dest_type_and_config(new_props)
    if dtype and cfg is not None:
        stream["destinations"] = [{
            "id": _firehose._next_dest_id(),
            "type": dtype,
            "config": cfg,
            "records": [],
        }]
        stream["version"] = stream.get("version", 1) + 1
        stream["updated_at"] = _firehose.now_epoch()
    return physical_id, {"Arn": _firehose._stream_arn(physical_id)}


def _firehose_delivery_stream_delete(physical_id, props):
    _firehose._delete_delivery_stream({"DeliveryStreamName": physical_id})


# --- ElastiCache subnet groups, parameter groups, clusters, replication
#     groups, users and user groups (#1874) ---
# Each type goes through elasticache.py's own query-protocol functions, so a
# stack's cluster or replication group gets the same container-backed endpoint
# CreateCacheCluster / CreateReplicationGroup return. Replacement follows the
# template reference's "Update requires"; every other property updates in
# place through the matching Modify call, which, like the API, ignores the
# members MiniStack does not model. Ref is the resource name for every type.

# A cluster created while its image is still being pulled reports `creating`
# and publishes its endpoint when the container starts; CloudFormation waits
# for `available` before the resource completes.
_EC_AVAILABLE_TIMEOUT = 300


def _ec_query(props, renames=None):
    """Flatten template properties into the query parameters elasticache.py
    reads: lists as ``.member.N``, structures as ``.Member``, booleans as
    ``true`` / ``false``."""
    out = {}

    def put(key, value):
        if isinstance(value, dict):
            for k, v in value.items():
                put(f"{key}.{k}", v)
        elif isinstance(value, list):
            for i, v in enumerate(value, 1):
                put(f"{key}.member.{i}", v)
        elif isinstance(value, bool):
            out[key] = str(value).lower()
        elif value is not None:
            out[key] = str(value)

    for key, value in props.items():
        put((renames or {}).get(key, key), value)
    return out


def _ec_call(fn, params, resource_type, action):
    _ec._seed_default_param_groups()
    _ec._seed_default_user()
    status, _headers, body = fn(params)
    if status >= 400:
        text = body.decode("utf-8", errors="replace") if isinstance(body, bytes) else str(body)
        code = re.search(r"<Code>(.*?)</Code>", text)
        message = re.search(r"<Message>(.*?)</Message>", text, re.S)
        # The handler's reason (real AWS, us-east-1, AWS::ElastiCache::UserGroup).
        message = html.unescape(message.group(1)) if message else text
        raise ValueError(f'Resource handler returned message: "{_sdk_error(message, "ElastiCache", status)}" '
                         f"(RequestToken: {new_uuid()}, HandlerErrorCode: GeneralServiceException)")


def _ec_sync_tags(arn, old_props, new_props, resource_type):
    old_tags = _tag_map(old_props.get("Tags"))
    new_tags = _tag_map(new_props.get("Tags"))
    removed = sorted(old_tags.keys() - new_tags.keys())
    if removed:
        _ec_call(_ec._remove_tags, {"ResourceName": arn, **_ec_query({"TagKeys": removed})},
                 resource_type, "untag")
    changed = {k: v for k, v in new_tags.items() if old_tags.get(k) != v}
    if changed:
        _ec_call(_ec._add_tags, {"ResourceName": arn, **_ec_query({
            "Tags": [{"Key": k, "Value": v} for k, v in changed.items()]})},
            resource_type, "tag")


def _ec_changed(old_props, new_props, names):
    return {k: new_props[k] for k in names
            if k in new_props and new_props.get(k) != old_props.get(k)}


# SubnetGroup ---------------------------------------------------------------

def _ec_subnet_group_create(logical_id, props, stack_name):
    name = props.get("CacheSubnetGroupName") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=255)
    _ec_call(_ec._create_subnet_group, {
        "CacheSubnetGroupName": name,
        **_ec_query({"CacheSubnetGroupDescription": props.get("Description", ""),
                     "SubnetIds": props.get("SubnetIds") or []}),
    }, "AWS::ElastiCache::SubnetGroup", "create")
    _ec_sync_tags(_ec._arn_subnet_group(name), {}, props, "AWS::ElastiCache::SubnetGroup")
    return name, {}


def _ec_subnet_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = new_props.get("CacheSubnetGroupName") or _physical_name(
        stack_name, logical_id or physical_id, lowercase=True, max_len=255)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name,
        physical_id if physical_id in _ec._subnet_groups else None,
        _ec_subnet_group_create, _ec_subnet_group_delete)
    if replaced:
        return replaced
    _ec_call(_ec._modify_subnet_group, {
        "CacheSubnetGroupName": name,
        **_ec_query({"CacheSubnetGroupDescription": new_props.get("Description", ""),
                     "SubnetIds": new_props.get("SubnetIds") or []}),
    }, "AWS::ElastiCache::SubnetGroup", "update")
    _ec_sync_tags(_ec._arn_subnet_group(name), old_props, new_props,
                  "AWS::ElastiCache::SubnetGroup")
    return name, {}


def _ec_subnet_group_delete(physical_id, props):
    _ec._delete_subnet_group({"CacheSubnetGroupName": physical_id})


# ParameterGroup ------------------------------------------------------------
# CacheParameterGroupName is read-only in the schema: the name is always
# generated.

def _ec_parameter_values(names_values):
    return _ec_query({"ParameterNameValues": [
        {"ParameterName": k, "ParameterValue": v} for k, v in names_values.items()
    ]}) if names_values else {}


def _ec_parameter_group_query(params):
    # elasticache.py reads ParameterNameValues.ParameterNameValue.N, the
    # member name of the API's ParameterNameValueList.
    return {k.replace("ParameterNameValues.member.", "ParameterNameValues.ParameterNameValue."): v
            for k, v in params.items()}


def _ec_parameter_group_create(logical_id, props, stack_name):
    name = _physical_name(stack_name, logical_id, lowercase=True, max_len=255)
    _ec_call(_ec._create_param_group, {
        "CacheParameterGroupName": name,
        **_ec_query({"CacheParameterGroupFamily": props.get("CacheParameterGroupFamily", ""),
                     "Description": props.get("Description", "")}),
    }, "AWS::ElastiCache::ParameterGroup", "create")
    values = {str(k): str(v) for k, v in (props.get("Properties") or {}).items()}
    if values:
        _ec_call(_ec._modify_cache_parameter_group, {
            "CacheParameterGroupName": name,
            **_ec_parameter_group_query(_ec_parameter_values(values)),
        }, "AWS::ElastiCache::ParameterGroup", "create")
    _ec_sync_tags(_ec._arn_param_group(name), {}, props, "AWS::ElastiCache::ParameterGroup")
    return name, {"CacheParameterGroupName": name}


def _ec_parameter_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    if physical_id not in _ec._param_groups:
        return _ec_parameter_group_create(logical_id or physical_id, new_props, stack_name)
    old_values = {str(k): str(v) for k, v in (old_props.get("Properties") or {}).items()}
    new_values = {str(k): str(v) for k, v in (new_props.get("Properties") or {}).items()}
    changed = {k: v for k, v in new_values.items() if old_values.get(k) != v}
    if changed:
        _ec_call(_ec._modify_cache_parameter_group, {
            "CacheParameterGroupName": physical_id,
            **_ec_parameter_group_query(_ec_parameter_values(changed)),
        }, "AWS::ElastiCache::ParameterGroup", "update")
    dropped = sorted(old_values.keys() - new_values.keys())
    if dropped:
        # A parameter the template no longer sets goes back to its default.
        _ec_call(_ec._reset_cache_parameter_group, {
            "CacheParameterGroupName": physical_id,
            **_ec_parameter_group_query(_ec_parameter_values({k: "" for k in dropped})),
        }, "AWS::ElastiCache::ParameterGroup", "update")
    if new_props.get("Description") != old_props.get("Description"):
        # ModifyCacheParameterGroup has no description member.
        _ec._param_groups[physical_id]["Description"] = new_props.get("Description", "")
    _ec_sync_tags(_ec._arn_param_group(physical_id), old_props, new_props,
                  "AWS::ElastiCache::ParameterGroup")
    return physical_id, {"CacheParameterGroupName": physical_id}


def _ec_parameter_group_delete(physical_id, props):
    _ec._delete_param_group({"CacheParameterGroupName": physical_id})


# CacheCluster --------------------------------------------------------------

_EC_CLUSTER_MODIFIABLE = (
    "AZMode", "AutoMinorVersionUpgrade", "CacheNodeType", "CacheParameterGroupName",
    "CacheSecurityGroupNames", "EngineVersion", "IpDiscovery", "LogDeliveryConfigurations",
    "NotificationTopicArn", "NumCacheNodes", "PreferredAvailabilityZones",
    "PreferredMaintenanceWindow", "SnapshotRetentionLimit", "SnapshotWindow",
    "TransitEncryptionEnabled", "VpcSecurityGroupIds",
)
# CacheClusterId is ClusterName in the template; the API's SecurityGroupIds
# is VpcSecurityGroupIds.
_EC_CLUSTER_RENAMES = {"ClusterName": "CacheClusterId", "VpcSecurityGroupIds": "SecurityGroupIds"}


def _ec_wait_available(records, record_id, status_key, resource_type):
    deadline = time.time() + _EC_AVAILABLE_TIMEOUT
    while True:
        rec = records.get(record_id)
        status = rec.get(status_key) if rec else None
        if status != "creating":
            break
        if time.time() >= deadline:
            raise ValueError(f"{resource_type} {record_id} did not become available "
                             f"within {_EC_AVAILABLE_TIMEOUT:.0f}s")
        time.sleep(0.5)
    if rec is None or status == "create-failed":
        raise ValueError(f"{resource_type} {record_id} failed to start")
    return rec


def _ec_cluster_requires_replacement(old, new):
    # NumCacheNodes replaces when no Availability Zone was given before or now.
    no_azs = not any(p.get(k) for p in (old, new)
                     for k in ("PreferredAvailabilityZone", "PreferredAvailabilityZones"))
    return (any(old.get(p) != new.get(p) for p in (
                "Port", "SnapshotArns", "SnapshotName", "CacheSubnetGroupName",
                "Engine", "NetworkType"))
            or (no_azs and int(old.get("NumCacheNodes") or 1) != int(new.get("NumCacheNodes") or 1)))


def _ec_cluster_attrs(cluster_id):
    rec = _ec._clusters.get(cluster_id) or {}
    ep = rec.get("_endpoint") or {}
    address, port = ep.get("Address", ""), str(ep.get("Port", ""))
    attrs = {"Id": cluster_id}
    # RedisEndpoint for Valkey / Redis OSS; ConfigurationEndpoint is the
    # Memcached cluster's. Either one is absent on the other engine, so a
    # GetAtt on it fails, as the reference says.
    if rec.get("Engine") == "memcached":
        attrs["ConfigurationEndpoint.Address"] = address
        attrs["ConfigurationEndpoint.Port"] = port
    else:
        attrs["RedisEndpoint.Address"] = address
        attrs["RedisEndpoint.Port"] = port
    return attrs


def _ec_cluster_name(logical_id, props, stack_name):
    return props.get("ClusterName") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=50)


def _ec_cluster_create(logical_id, props, stack_name):
    name = _ec_cluster_name(logical_id, props, stack_name)
    params = _ec_query({**props, "ClusterName": name}, _EC_CLUSTER_RENAMES)
    _ec_call(_ec._create_cache_cluster, params, "AWS::ElastiCache::CacheCluster", "create")
    _ec_wait_available(_ec._clusters, name, "CacheClusterStatus", "AWS::ElastiCache::CacheCluster")
    return name, _ec_cluster_attrs(name)


def _ec_cluster_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = _ec_cluster_name(logical_id or physical_id, new_props, stack_name)
    current = physical_id if physical_id in _ec._clusters else None
    if current is not None and name == physical_id and _requires_replacement(
            "AWS::ElastiCache::CacheCluster", old_props, new_props):
        # A create-only change under a generated name: the replacement takes
        # the same name back, so the old cluster goes first.
        _ec_cluster_delete(physical_id, old_props)
        return _ec_cluster_create(logical_id or physical_id, new_props, stack_name)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name, current,
        _ec_cluster_create, _ec_cluster_delete)
    if replaced:
        return replaced
    changed = _ec_changed(old_props, new_props, _EC_CLUSTER_MODIFIABLE)
    if changed:
        _ec_call(_ec._modify_cache_cluster, {
            "CacheClusterId": name, **_ec_query(changed, _EC_CLUSTER_RENAMES)},
            "AWS::ElastiCache::CacheCluster", "update")
    _ec_sync_tags(_ec._arn_cluster(name), old_props, new_props, "AWS::ElastiCache::CacheCluster")
    return name, _ec_cluster_attrs(name)


def _ec_cluster_delete(physical_id, props):
    _ec._delete_cache_cluster({"CacheClusterId": physical_id})


# ReplicationGroup ----------------------------------------------------------

_EC_RG_MODIFIABLE = (
    "AutoMinorVersionUpgrade", "AutomaticFailoverEnabled", "CacheNodeType",
    "CacheParameterGroupName", "ClusterMode", "Engine", "EngineVersion", "IpDiscovery",
    "LogDeliveryConfigurations", "MultiAZEnabled", "NotificationTopicArn",
    "PreferredMaintenanceWindow", "PrimaryClusterId", "ReplicationGroupDescription",
    "SecurityGroupIds", "SnapshotRetentionLimit", "SnapshotWindow", "SnapshottingClusterId",
    "TransitEncryptionEnabled", "TransitEncryptionMode", "AuthToken",
)


def _ec_rg_requires_replacement(old, new):
    # The schema's createOnlyProperties, plus its conditional ones: adding an
    # AuthToken and changing NodeGroupConfiguration replace the group. The
    # reference also replaces on a NumNodeGroups change unless the
    # UseOnlineResharding update policy is set, which a handler cannot see.
    fixed = ("AtRestEncryptionEnabled", "CacheSubnetGroupName", "DataTieringEnabled",
             "GlobalReplicationGroupId", "KmsKeyId", "NetworkType", "Port",
             "PreferredCacheClusterAZs", "SnapshotArns", "SnapshotName",
             "NodeGroupConfiguration")
    return (any(old.get(p) != new.get(p) for p in fixed)
            or (not old.get("AuthToken") and bool(new.get("AuthToken")))
            or int(old.get("NumNodeGroups") or 1) != int(new.get("NumNodeGroups") or 1))


def _ec_rg_attrs(rg_id):
    rg = _ec._replication_groups.get(rg_id) or {}
    attrs = {}
    groups = rg.get("NodeGroups") or []
    if rg.get("ConfigurationEndpoint"):
        # Only a clustered group has a configuration endpoint; GetAtt on it
        # fails otherwise, as the reference says.
        attrs["ConfigurationEndPoint.Address"] = rg["ConfigurationEndpoint"].get("Address", "")
        attrs["ConfigurationEndPoint.Port"] = str(rg["ConfigurationEndpoint"].get("Port", ""))
    elif groups:
        primary = groups[0].get("PrimaryEndpoint") or {}
        reader = groups[0].get("ReaderEndpoint") or primary
        replicas = [m.get("ReadEndpoint") or {} for m in groups[0].get("NodeGroupMembers", [])
                    if m.get("CurrentRole") == "replica"]
        addresses = [r.get("Address", "") for r in replicas]
        ports = [str(r.get("Port", "")) for r in replicas]
        attrs.update({
            "PrimaryEndPoint.Address": primary.get("Address", ""),
            "PrimaryEndPoint.Port": str(primary.get("Port", "")),
            "ReaderEndPoint.Address": reader.get("Address", ""),
            "ReaderEndPoint.Port": str(reader.get("Port", "")),
            "ReadEndPoint.Addresses": ",".join(addresses),
            "ReadEndPoint.Ports": ",".join(ports),
            "ReadEndPoint.AddressesList": addresses,
            "ReadEndPoint.PortsList": ports,
        })
    return attrs


def _ec_rg_id(logical_id, props, stack_name):
    return props.get("ReplicationGroupId") or _physical_name(
        stack_name, logical_id, lowercase=True, max_len=40)


def _ec_rg_create(logical_id, props, stack_name):
    rg_id = _ec_rg_id(logical_id, props, stack_name)
    _ec_call(_ec._create_replication_group,
             _ec_query({**props, "ReplicationGroupId": rg_id}),
             "AWS::ElastiCache::ReplicationGroup", "create")
    return rg_id, _ec_rg_attrs(rg_id)


def _ec_rg_replicas(props):
    if props.get("ReplicasPerNodeGroup") is not None:
        return int(props["ReplicasPerNodeGroup"])
    return max(int(props.get("NumCacheClusters") or 1) - 1, 0)


def _ec_rg_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    rg_id = _ec_rg_id(logical_id or physical_id, new_props, stack_name)
    current = physical_id if physical_id in _ec._replication_groups else None
    if current is not None and rg_id == physical_id and _ec_rg_requires_replacement(
            old_props, new_props):
        # As for the cache cluster: a generated id is taken back by the
        # replacement, so the old group goes first.
        _ec_rg_delete(physical_id, old_props)
        return _ec_rg_create(logical_id or physical_id, new_props, stack_name)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, rg_id, current,
        _ec_rg_create, _ec_rg_delete)
    if replaced:
        return replaced
    changed = _ec_changed(old_props, new_props, _EC_RG_MODIFIABLE)
    old_groups = set(old_props.get("UserGroupIds") or [])
    new_groups = set(new_props.get("UserGroupIds") or [])
    params = _ec_query(changed)
    params.update(_ec_query({"UserGroupIdsToAdd": sorted(new_groups - old_groups),
                             "UserGroupIdsToRemove": sorted(old_groups - new_groups)}))
    if params:
        _ec_call(_ec._modify_replication_group, {"ReplicationGroupId": rg_id, **params},
                 "AWS::ElastiCache::ReplicationGroup", "update")
    old_replicas, new_replicas = _ec_rg_replicas(old_props), _ec_rg_replicas(new_props)
    if new_replicas != old_replicas:
        fn = _ec._increase_replica_count if new_replicas > old_replicas else _ec._decrease_replica_count
        _ec_call(fn, {"ReplicationGroupId": rg_id, "NewReplicaCount": str(new_replicas),
                      "ApplyImmediately": "true"},
                 "AWS::ElastiCache::ReplicationGroup", "update")
    _ec_sync_tags(_ec._arn_replication_group(rg_id), old_props, new_props,
                  "AWS::ElastiCache::ReplicationGroup")
    return rg_id, _ec_rg_attrs(rg_id)


def _ec_rg_delete(physical_id, props):
    _ec._delete_replication_group({"ReplicationGroupId": physical_id})


# User and UserGroup --------------------------------------------------------

def _ec_user_attrs(user_id):
    user = _ec._users.get(user_id) or {}
    return {"Arn": user.get("ARN", _ec._arn_user(user_id)), "Status": user.get("Status", "active")}


def _ec_user_create(logical_id, props, stack_name):
    user_id = props.get("UserId", "")
    _ec_call(_ec._create_user, _ec_query(props), "AWS::ElastiCache::User", "create")
    return user_id, _ec_user_attrs(user_id)


def _ec_user_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("UserId", ""),
        physical_id if physical_id in _ec._users else None,
        _ec_user_create, _ec_user_delete)
    if replaced:
        return replaced
    changed = _ec_changed(old_props, new_props,
                          ("AccessString", "AuthenticationMode", "Engine",
                           "NoPasswordRequired", "Passwords"))
    if changed:
        _ec_call(_ec._modify_user, {"UserId": physical_id, **_ec_query(changed)},
                 "AWS::ElastiCache::User", "update")
    _ec_sync_tags(_ec._arn_user(physical_id), old_props, new_props, "AWS::ElastiCache::User")
    return physical_id, _ec_user_attrs(physical_id)


def _ec_user_delete(physical_id, props):
    _ec._delete_user({"UserId": physical_id})


def _ec_user_group_attrs(group_id):
    group = _ec._user_groups.get(group_id) or {}
    return {"Arn": group.get("ARN", _ec._arn_user_group(group_id)),
            "Status": group.get("Status", "active")}


def _ec_user_group_create(logical_id, props, stack_name):
    group_id = props.get("UserGroupId", "")
    _ec_call(_ec._create_user_group, _ec_query(props), "AWS::ElastiCache::UserGroup", "create")
    return group_id, _ec_user_group_attrs(group_id)


def _ec_user_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        new_props.get("UserGroupId", ""),
        physical_id if physical_id in _ec._user_groups else None,
        _ec_user_group_create, _ec_user_group_delete)
    if replaced:
        return replaced
    # Only a change to the set of users or to Engine resets the group to the template's users (real AWS, us-east-1).
    live_users = list((_ec._user_groups.get(physical_id) or {}).get("UserIds") or [])
    new_users = list(new_props.get("UserIds") or [])
    params = {}
    if (set(new_users) != set(old_props.get("UserIds") or [])
            or new_props.get("Engine") != old_props.get("Engine")):
        params = _ec_query({"UserIdsToAdd": [u for u in new_users if u not in live_users],
                            "UserIdsToRemove": [u for u in live_users if u not in new_users]})
    live_engine = (_ec._user_groups.get(physical_id) or {}).get("Engine")
    if new_props.get("Engine") and str(new_props["Engine"]) != live_engine:
        params["Engine"] = str(new_props["Engine"])
    if params:
        _ec_call(_ec._modify_user_group, {"UserGroupId": physical_id, **params},
                 "AWS::ElastiCache::UserGroup", "update")
    _ec_sync_tags(_ec._arn_user_group(physical_id), old_props, new_props,
                  "AWS::ElastiCache::UserGroup")
    return physical_id, _ec_user_group_attrs(physical_id)


def _ec_user_group_delete(physical_id, props):
    _ec._delete_user_group({"UserGroupId": physical_id})


# --- Glue Data Catalog, connections, crawlers, jobs and triggers (#1875) ---
# Each type goes through glue.py's own control-plane functions, so a stack's
# databases and tables are the catalog Athena and the Glue API read. Crawlers
# and jobs are records only: a stack never starts a crawl or a job run. Ref
# is the resource name for every type except the partition, whose Ref is its
# compound primary identifier. Replacement follows the template reference's
# "Update requires". Deletes ignore EntityNotFound, since deleting a database
# already drops its tables and partitions.


def _glue_call(fn, data, resource_type, action):
    status, _headers, body = fn(data)
    if status >= 400:
        raise ValueError(f"{resource_type} {action} failed: {body!r}")
    return json.loads(body or b"{}")


def _glue_sync_tags(arn, old_props, new_props, resource_type):
    """Apply a Tags change through TagResource / UntagResource. The registry
    schemas type Tags as a map, while the template reference pages say Tag
    list; _tag_map reads both."""
    old_tags = _tag_map(old_props.get("Tags"))
    new_tags = _tag_map(new_props.get("Tags"))
    removed = sorted(old_tags.keys() - new_tags.keys())
    if removed:
        _glue_call(_glue._untag_resource, {"ResourceArn": arn, "TagsToRemove": removed},
                   resource_type, "untag")
    if new_tags and new_tags != old_tags:
        _glue_call(_glue._tag_resource, {"ResourceArn": arn, "TagsToAdd": new_tags},
                   resource_type, "tag")


def _glue_reset_dropped(old_props, new_props, defaults):
    """The update payload entries for properties the new template dropped.
    glue.py's Update* calls change only the members they are given, so a
    removed property would otherwise keep its old value."""
    return {k: v for k, v in defaults.items() if k in old_props and k not in new_props}


def _athena_workgroup_attributes(name):
    workgroup = _athena._workgroups[name]
    engine = (workgroup.get("Configuration") or {}).get("EngineVersion") or {}
    selected = engine.get("SelectedEngineVersion")
    effective = engine.get("EffectiveEngineVersion") or (
        selected if selected and selected != "AUTO" else "Athena engine version 3")
    return {
        "CreationTime": str(workgroup["CreationTime"]),
        "WorkGroupConfiguration.EngineVersion.EffectiveEngineVersion": effective,
        "WorkGroupConfigurationUpdates.EngineVersion.EffectiveEngineVersion": effective,
    }


def _athena_workgroup_apply(name, props):
    """The properties AWS updates in place (template reference: Update requires No interruption)."""
    workgroup = _athena._workgroups[name]
    workgroup["Description"] = props.get("Description", "")
    workgroup["State"] = props.get("State") or "ENABLED"
    workgroup["Configuration"] = copy.deepcopy(props.get("WorkGroupConfiguration") or {})
    arn = _athena._arn_workgroup(name)
    tags = _tag_map(props.get("Tags"))
    if tags:
        _athena._tags[arn] = tags
    else:
        _athena._tags.pop(arn, None)


def _athena_workgroup_create(logical_id, props, stack_name):
    name = props.get("Name")
    if not name:
        raise ValueError("Property validation failure: [The property {/Name} is required]")
    _glue_call(_athena._create_workgroup, {"Name": name}, "AWS::Athena::WorkGroup", "create")
    _athena_workgroup_apply(name, props)
    return name, _athena_workgroup_attributes(name)


def _athena_workgroup_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    if new_props.get("Name") != physical_id or physical_id not in _athena._workgroups:
        created = _athena_workgroup_create(logical_id or physical_id, new_props, stack_name)
        if physical_id in _athena._workgroups and created[0] != physical_id:
            _delete_predecessor(_athena_workgroup_delete, physical_id, old_props)
        return created
    _athena_workgroup_apply(physical_id, new_props)
    return physical_id, _athena_workgroup_attributes(physical_id)


def _athena_workgroup_delete(physical_id, props):
    _athena._delete_workgroup({"WorkGroup": physical_id, "RecursiveDeleteOption": bool(props.get("RecursiveDeleteOption"))})


# --- AWS::Budgets::Budget ---
# https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-budgets-budget.html


def _budget_timestamp(value):
    """A TimePeriod Start/End, epoch seconds or ISO 8601, as the API's epoch seconds."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value
    try:
        return float(value)
    except (TypeError, ValueError):
        pass
    parsed = datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.timestamp()


def _budget_spend(spend):
    """A Spend whose Amount the API carries as a string; a template may give a number."""
    return {**spend, "Amount": str(spend["Amount"])} if "Amount" in spend else dict(spend)


def _budget_api_shape(budget, name):
    """The Budget property in the API's types."""
    data = copy.deepcopy(budget)
    data["BudgetName"] = name
    if isinstance(data.get("BudgetLimit"), dict):
        data["BudgetLimit"] = _budget_spend(data["BudgetLimit"])
    if isinstance(data.get("PlannedBudgetLimits"), dict):
        data["PlannedBudgetLimits"] = {str(k): _budget_spend(v) for k, v in data["PlannedBudgetLimits"].items()}
    if isinstance(data.get("CostFilters"), dict):
        data["CostFilters"] = {k: v if isinstance(v, list) else [v] for k, v in data["CostFilters"].items()}
    if isinstance(data.get("CostTypes"), dict):
        data["CostTypes"] = {k: _cfn_bool(v) for k, v in data["CostTypes"].items()}
    if isinstance(data.get("TimePeriod"), dict):
        data["TimePeriod"] = {k: _budget_timestamp(v) for k, v in data["TimePeriod"].items()}
    return data


def _budget_notification_entries(props):
    entries = copy.deepcopy(props.get("NotificationsWithSubscribers") or [])
    for entry in entries:
        notification = entry.get("Notification")
        if isinstance(notification, dict) and isinstance(notification.get("Threshold"), str):
            notification["Threshold"] = float(notification["Threshold"])
    return entries


_BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"


def _budget_name(logical_id, props, stack_name):
    """The BudgetName, else ``{LogicalId}-{region}-{12 alphanumerics}`` derived from the stack (AWS capture)."""
    explicit = (props.get("Budget") or {}).get("BudgetName")
    if explicit:
        return explicit
    seed = _NAME_SEED.get()
    digest = int.from_bytes(hashlib.sha256(f"{stack_name}:{logical_id}:{seed}".encode()).digest(), "big")
    suffix = ""
    for _ in range(12):
        digest, index = divmod(digest, len(_BASE62))
        suffix += _BASE62[index]
    tail = f"-{get_region()}-{suffix}"
    return logical_id[:100 - len(tail)] + tail


def _budget_call(fn, data, action):
    status, _headers, body = fn(data)
    if status >= 400:
        message = json.loads(body).get("message") if body else None
        raise ValueError(f"AWS::Budgets::Budget {action} failed: {message or body.decode()}")


def _budget_create(logical_id, props, stack_name):
    name = _budget_name(logical_id, props, stack_name)
    data = {"Budget": _budget_api_shape(props.get("Budget") or {}, name),
            "NotificationsWithSubscribers": _budget_notification_entries(props)}
    if props.get("ResourceTags"):
        data["ResourceTags"] = copy.deepcopy(props["ResourceTags"])
    _budget_call(_budgets_svc._create_budget, data, "create")
    return name, {}


def _budget_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = _budget_name(logical_id or physical_id, new_props, stack_name)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name,
        physical_id if physical_id in _budgets_svc._budgets else None,
        _budget_create, _budget_delete)
    if replaced:
        return replaced
    _budget_call(_budgets_svc._update_budget,
                 {"NewBudget": _budget_api_shape(new_props.get("Budget") or {}, name)}, "update")
    _reconcile_tag_map(_budgets_svc._tags.setdefault(_budgets_svc._budget_arn(name), {}),
                       old_props, new_props, "ResourceTags")
    return name, {}


def _budget_delete(physical_id, props):
    _budgets_svc._delete_budget({"BudgetName": physical_id})


def _glue_database_name(logical_id, props, stack_name):
    # DatabaseName is the schema's primary identifier, so it wins over
    # DatabaseInput.Name when both are given.
    return (props.get("DatabaseName") or (props.get("DatabaseInput") or {}).get("Name")
            or _physical_name(stack_name, logical_id, lowercase=True, max_len=255))


def _glue_database_input(name, props):
    return {**(props.get("DatabaseInput") or {}), "Name": name}


def _glue_database_create(logical_id, props, stack_name):
    name = _glue_database_name(logical_id, props, stack_name)
    _glue_call(_glue._create_database, {"DatabaseInput": _glue_database_input(name, props)},
               "AWS::Glue::Database", "create")
    return name, {}


def _glue_database_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    declared = new_props.get("DatabaseName")
    if physical_id not in _glue._databases or (declared and declared != physical_id):
        created = _glue_database_create(logical_id or physical_id, new_props, stack_name)
        if physical_id in _glue._databases and created[0] != physical_id:
            _delete_predecessor(_glue_database_delete, physical_id, old_props)
        return created
    # AWS updates by the new DatabaseInput.Name, which does not exist yet.
    requested = (new_props.get("DatabaseInput") or {}).get("Name")
    if not declared and requested and requested.lower() != physical_id.lower():
        raise ValueError(f"Database {requested} not found")
    name = physical_id
    db_input = _glue_database_input(name, new_props)
    db_input.update(_glue_reset_dropped(
        old_props.get("DatabaseInput") or {}, db_input,
        {"Description": "", "LocationUri": None, "Parameters": {}}))
    _glue_call(_glue._update_database, {"Name": name, "DatabaseInput": db_input},
               "AWS::Glue::Database", "update")
    return name, {}


def _glue_database_delete(physical_id, props):
    _glue._delete_database({"Name": physical_id})


def _glue_table_name(logical_id, props, stack_name):
    return ((props.get("TableInput") or {}).get("Name") or props.get("Name")
            or _physical_name(stack_name, logical_id, lowercase=True, max_len=255))


def _glue_table_request(name, props):
    data = {
        "DatabaseName": props.get("DatabaseName", ""),
        "TableInput": {**(props.get("TableInput") or {}), "Name": name},
    }
    if props.get("OpenTableFormatInput"):
        data["OpenTableFormatInput"] = props["OpenTableFormatInput"]
    return data


def _glue_table_create(logical_id, props, stack_name):
    name = _glue_table_name(logical_id, props, stack_name)
    _glue_call(_glue._create_table, _glue_table_request(name, props),
               "AWS::Glue::Table", "create")
    return name, {}


def _glue_table_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    # A table is identified by database and name: changing either replaces it,
    # and moving databases keeps the physical id, so the old table is deleted
    # explicitly.
    name = _glue_table_name(logical_id or physical_id, new_props, stack_name)
    old_key = f"{old_props.get('DatabaseName', '')}/{physical_id}"
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        f"{new_props.get('DatabaseName', '')}/{name}",
        old_key if old_key in _glue._tables else None,
        _glue_table_create, _glue_table_delete, delete_when_id_unchanged=True)
    if replaced:
        return replaced
    data = _glue_table_request(name, new_props)
    data["TableInput"].update(_glue_reset_dropped(
        old_props.get("TableInput") or {}, data["TableInput"],
        {"Description": "", "Owner": "", "StorageDescriptor": {}, "PartitionKeys": [],
         "Parameters": {}, "ViewOriginalText": None, "ViewExpandedText": None}))
    _glue_call(_glue._update_table, data, "AWS::Glue::Table", "update")
    return name, {}


def _glue_table_delete(physical_id, props):
    _glue._delete_table({"DatabaseName": props.get("DatabaseName", ""), "Name": physical_id})


def _glue_partition_values(props):
    return (props.get("PartitionInput") or {}).get("Values", [])


def _glue_partition_exists(props):
    status, _headers, _body = _glue._get_partition({
        "DatabaseName": props.get("DatabaseName", ""),
        "TableName": props.get("TableName", ""),
        "PartitionValues": _glue_partition_values(props),
    })
    return status < 400


def _glue_partition_values_hash(props):
    # The schema's IdentifierPartitionInputValues is "a hashed string
    # equivalent to the partition values list"; AWS does not document the
    # hash, so this one is the emulator's.
    return hashlib.sha256(json.dumps(_glue_partition_values(props)).encode()).hexdigest()


def _glue_partition_id(props):
    # The schema's compound primary identifier, joined with "|" as Cloud
    # Control documents for compound identifiers.
    return "|".join((
        str(props.get("CatalogId") or get_account_id()),
        props.get("DatabaseName", ""), props.get("TableName", ""),
        _glue_partition_values_hash(props),
    ))


def _glue_partition_create(logical_id, props, stack_name):
    _glue_call(_glue._create_partition, {
        "DatabaseName": props.get("DatabaseName", ""),
        "TableName": props.get("TableName", ""),
        "PartitionInput": props.get("PartitionInput") or {},
    }, "AWS::Glue::Partition", "create")
    return _glue_partition_id(props), {
        "IdentifierPartitionInputValues": _glue_partition_values_hash(props)}


def _glue_partition_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    # CatalogId, DatabaseName, TableName and PartitionInput.Values are
    # create-only and all of them are in the id, so a new id is a replacement.
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        _glue_partition_id(new_props),
        physical_id if _glue_partition_exists(old_props) else None,
        _glue_partition_create, _glue_partition_delete)
    if replaced:
        return replaced
    result = _glue_call(_glue._batch_update_partition, {
        "DatabaseName": new_props.get("DatabaseName", ""),
        "TableName": new_props.get("TableName", ""),
        "Entries": [{
            "PartitionValueList": _glue_partition_values(old_props),
            "PartitionInput": new_props.get("PartitionInput") or {},
        }],
    }, "AWS::Glue::Partition", "update")
    if result.get("Errors"):
        raise ValueError(f"AWS::Glue::Partition update failed: {result['Errors']!r}")
    return physical_id, {
        "IdentifierPartitionInputValues": _glue_partition_values_hash(new_props)}


def _glue_partition_delete(physical_id, props):
    _glue._delete_partition({
        "DatabaseName": props.get("DatabaseName", ""),
        "TableName": props.get("TableName", ""),
        "PartitionValues": _glue_partition_values(props),
    })


def _glue_connection_name(logical_id, props, stack_name):
    return ((props.get("ConnectionInput") or {}).get("Name")
            or _physical_name(stack_name, logical_id, max_len=255))


def _glue_connection_create(logical_id, props, stack_name):
    name = _glue_connection_name(logical_id, props, stack_name)
    conn_input = {**(props.get("ConnectionInput") or {}), "Name": name}
    _glue_call(_glue._create_connection, {"ConnectionInput": conn_input},
               "AWS::Glue::Connection", "create")
    _glue_sync_tags(_glue._arn("connection", name), {}, props, "AWS::Glue::Connection")
    return name, {"Name": name}


def _glue_connection_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = _glue_connection_name(logical_id or physical_id, new_props, stack_name)
    current = _glue._connections.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name,
        physical_id if current is not None else None,
        _glue_connection_create, _glue_connection_delete)
    if replaced:
        return replaced
    # glue.py has no UpdateConnection: the record is rewritten from the new
    # ConnectionInput, keeping its creation time.
    _glue._connections[name] = {
        **(new_props.get("ConnectionInput") or {}), "Name": name,
        "CreationTime": current.get("CreationTime", int(time.time())),
        "LastUpdatedTime": int(time.time()),
    }
    _glue_sync_tags(_glue._arn("connection", name), old_props, new_props,
                    "AWS::Glue::Connection")
    return name, {"Name": name}


def _glue_connection_delete(physical_id, props):
    _glue._delete_connection({"ConnectionName": physical_id})
    _glue._tags.pop(_glue._arn("connection", physical_id), None)


_GLUE_CRAWLER_DEFAULTS = {
    "DatabaseName": "", "Description": "", "Schedule": {}, "Classifiers": [],
    "TablePrefix": "", "SchemaChangePolicy": {}, "RecrawlPolicy": {},
    "LineageConfiguration": {}, "Configuration": "", "CrawlerSecurityConfiguration": "",
}


def _glue_crawler_request(name, props):
    data = {k: props[k] for k in ("Role", "Targets", *_GLUE_CRAWLER_DEFAULTS) if k in props}
    # The template's Schedule is a {ScheduleExpression} object; CreateCrawler
    # takes the expression string.
    schedule = props.get("Schedule")
    if isinstance(schedule, dict):
        data["Schedule"] = schedule.get("ScheduleExpression", "")
    data["Name"] = name
    return data


def _glue_crawler_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=255)
    _glue_call(_glue._create_crawler, _glue_crawler_request(name, props),
               "AWS::Glue::Crawler", "create")
    _glue_sync_tags(_glue._arn("crawler", name), {}, props, "AWS::Glue::Crawler")
    return name, {}


def _glue_crawler_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = new_props.get("Name") or _physical_name(stack_name, logical_id or physical_id, max_len=255)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name,
        physical_id if physical_id in _glue._crawlers else None,
        _glue_crawler_create, _glue_crawler_delete)
    if replaced:
        return replaced
    data = _glue_crawler_request(name, new_props)
    data.update(_glue_reset_dropped(old_props, new_props, _GLUE_CRAWLER_DEFAULTS))
    _glue_call(_glue._update_crawler, data, "AWS::Glue::Crawler", "update")
    _glue_sync_tags(_glue._arn("crawler", name), old_props, new_props, "AWS::Glue::Crawler")
    return name, {}


def _glue_crawler_delete(physical_id, props):
    _glue._delete_crawler({"Name": physical_id})
    _glue._tags.pop(_glue._arn("crawler", physical_id), None)


_GLUE_JOB_DEFAULTS = {
    "Description": "", "DefaultArguments": {}, "NonOverridableArguments": {},
    "Connections": {}, "MaxRetries": 0, "Timeout": 2880, "GlueVersion": "3.0",
    "NumberOfWorkers": 2, "WorkerType": "G.1X", "MaxCapacity": None,
    "SecurityConfiguration": "",
}


def _glue_job_fields(props):
    return {k: props[k] for k in ("Role", "Command", *_GLUE_JOB_DEFAULTS) if k in props}


def _glue_job_create(logical_id, props, stack_name):
    name = props.get("Name") or _physical_name(stack_name, logical_id, max_len=255)
    data = {**_glue_job_fields(props), "Name": name}
    if props.get("Tags"):
        data["Tags"] = _tag_map(props["Tags"])
    _glue_call(_glue._create_job, data, "AWS::Glue::Job", "create")
    _glue_sync_tags(_glue._arn("job", name), {}, props, "AWS::Glue::Job")
    return name, {}


def _glue_job_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = new_props.get("Name") or _physical_name(stack_name, logical_id or physical_id, max_len=255)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name,
        physical_id if physical_id in _glue._jobs else None,
        _glue_job_create, _glue_job_delete)
    if replaced:
        return replaced
    job_update = _glue_job_fields(new_props)
    job_update.update(_glue_reset_dropped(old_props, new_props, _GLUE_JOB_DEFAULTS))
    _glue_call(_glue._update_job, {"JobName": name, "JobUpdate": job_update},
               "AWS::Glue::Job", "update")
    _glue_sync_tags(_glue._arn("job", name), old_props, new_props, "AWS::Glue::Job")
    return name, {}


def _glue_job_delete(physical_id, props):
    _glue._delete_job({"JobName": physical_id})
    _glue._tags.pop(_glue._arn("job", physical_id), None)


_GLUE_TRIGGER_DEFAULTS = {"Schedule": "", "Predicate": {}, "Description": ""}


def _glue_trigger_name(logical_id, props, stack_name):
    return props.get("Name") or _physical_name(stack_name, logical_id, max_len=255)


def _glue_trigger_create(logical_id, props, stack_name):
    name = _glue_trigger_name(logical_id, props, stack_name)
    data = {k: props[k] for k in ("Type", "Actions", "WorkflowName", *_GLUE_TRIGGER_DEFAULTS)
            if k in props}
    data["Name"] = name
    data["StartOnCreation"] = _cfn_bool(props.get("StartOnCreation", False))
    if props.get("Tags"):
        data["Tags"] = _tag_map(props["Tags"])
    _glue_call(_glue._create_trigger, data, "AWS::Glue::Trigger", "create")
    return name, {}


def _glue_trigger_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    name = _glue_trigger_name(logical_id or physical_id, new_props, stack_name)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id, name,
        physical_id if physical_id in _glue._triggers else None,
        _glue_trigger_create, _glue_trigger_delete)
    if replaced:
        return replaced
    trigger_update = {k: new_props[k] for k in ("Actions", *_GLUE_TRIGGER_DEFAULTS)
                      if k in new_props}
    trigger_update.update(_glue_reset_dropped(old_props, new_props, _GLUE_TRIGGER_DEFAULTS))
    _glue_call(_glue._update_trigger, {"Name": name, "TriggerUpdate": trigger_update},
               "AWS::Glue::Trigger", "update")
    _glue_sync_tags(_glue._arn("trigger", name), old_props, new_props, "AWS::Glue::Trigger")
    return name, {}


def _glue_trigger_delete(physical_id, props):
    _glue._delete_trigger({"Name": physical_id})


# --- IoT Thing, Certificate and the principal attachments ---
# Each calls the IoT control-plane handler the matching API call reaches. The
# delete handlers follow the CloudFormation resource handlers: a certificate
# is deactivated first, and a thing or certificate that still has an
# attachment made outside the stack fails the delete with the service's
# message instead of losing it.


def _iot_thing_attrs(name):
    rec = _iot._things.get(name) or {}
    return {"Arn": rec.get("thingArn", _iot._thing_arn(name)), "Id": rec.get("thingId", "")}


def _iot_thing_create(logical_id, props, stack_name):
    name = props.get("ThingName") or _physical_name(stack_name, logical_id)
    # CreateThing answers 200 for an identical existing thing, but a stack
    # never adopts one: AWS fails its name-conflict validation first.
    if name in _iot._things:
        raise ValueError(f"Resource of type 'AWS::IoT::Thing' with identifier '{name}' already exists.")
    payload = {}
    if props.get("AttributePayload"):
        payload["attributePayload"] = {
            "attributes": props["AttributePayload"].get("Attributes") or {}}
    resp = _iot._create_thing(name, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::Thing create failed: {resp[2]!r}")
    return name, _iot_thing_attrs(name)


def _iot_thing_update(physical_id, old_props, new_props, stack_name):
    """Apply AttributePayload in place: the declared attributes replace the
    stored ones, and a template that drops AttributePayload leaves them as
    they are (measured on an account). A ThingName change is a replacement,
    performed before this runs."""
    payload = {}
    if new_props.get("AttributePayload"):
        payload["attributePayload"] = {
            "attributes": new_props["AttributePayload"].get("Attributes") or {}}
    resp = _iot._update_thing(physical_id, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::Thing update failed: {resp[2]!r}")
    return physical_id, _iot_thing_attrs(physical_id)


def _iot_thing_import(identifier):
    return identifier["ThingName"], _iot_thing_attrs(identifier["ThingName"])


def _iot_thing_delete(physical_id, props):
    if physical_id not in _iot._things:
        return
    resp = _iot._delete_thing(physical_id)
    if resp[0] >= 400:
        raise ValueError(json.loads(resp[2])["message"])


def _iot_certificate_attrs(cert_id):
    return {"Arn": _iot._cert_arn(cert_id), "Id": cert_id}


def _iot_certificate_status(cert_id, status):
    resp = _iot._handle_certificate("PUT", f"/certificates/{cert_id}", b"", {"newStatus": status})
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::Certificate status update failed: {resp[2]!r}")


def _iot_certificate_call(path, payload):
    """POST to the IoT control plane. Its register handlers are async, so the
    type runs on a worker thread (``_runs_on_worker_thread``) and waits for
    the request on the serving loop."""
    from ministack import app

    return app.call_service_handler_sync(
        _iot.handle_request, "POST", path, {}, json.dumps(payload).encode(), {})


def _iot_certificate_create(logical_id, props, stack_name):
    """Create the certificate the way the declared properties select:
    SNI_ONLY registers CertificatePem without a CA, DEFAULT either signs
    CertificateSigningRequest or registers CertificatePem under
    CACertificatePem. Any other combination is refused with AWS's message."""
    status = props.get("Status")
    if not status:
        raise ValueError("AWS::IoT::Certificate requires Status")
    csr = props.get("CertificateSigningRequest")
    pem = props.get("CertificatePem")
    ca_pem = props.get("CACertificatePem")
    if props.get("CertificateMode") == "SNI_ONLY":
        if csr or ca_pem or not pem:
            raise ValueError(
                "Invalid request provided: For certificate mode SNI_ONLY, the following "
                "combination must be specified exactly: [CertificatePem]")
        resp = _iot_certificate_call(
            "/certificate/register-no-ca", {"certificatePem": pem, "status": status})
    elif csr and not pem and not ca_pem:
        resp = _iot_certificate_call("/certificates", {"certificateSigningRequest": csr})
    elif pem and ca_pem and not csr:
        resp = _iot_certificate_call(
            "/certificate/register", {"certificatePem": pem, "caCertificatePem": ca_pem, "status": status})
    else:
        raise ValueError(
            "Invalid request provided: For certificate mode Default, one of the following "
            "combinations must be specified exactly: [CertificatePem and CACertificatePem] "
            "OR [CertificateSigningRequest]")
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::Certificate create failed: {resp[2]!r}")
    cert_id = json.loads(resp[2])["certificateId"]
    if csr and status != "INACTIVE":
        # CreateCertificateFromCsr only knows setAsActive.
        _iot_certificate_status(cert_id, status)
    return cert_id, _iot_certificate_attrs(cert_id)


def _iot_certificate_update(physical_id, old_props, new_props, stack_name):
    """Status is the one property that updates in place; the PEM, CSR and
    mode properties are create-only and replace the certificate."""
    _iot_certificate_status(physical_id, new_props.get("Status"))
    return physical_id, _iot_certificate_attrs(physical_id)


def _iot_certificate_import(identifier):
    return identifier["Id"], _iot_certificate_attrs(identifier["Id"])


def _iot_certificate_delete(physical_id, props):
    cert = _iot._certificates.get(physical_id)
    if cert is None:
        return
    if cert["status"] == "ACTIVE":
        _iot_certificate_status(physical_id, "INACTIVE")
    resp = _iot._handle_certificate("DELETE", f"/certificates/{physical_id}", b"", {})
    if resp[0] >= 400:
        raise ValueError(json.loads(resp[2])["message"])


def _iot_thing_principal_attachment_call(method, thing, principal, thing_principal_type=None):
    qp = {"thingPrincipalType": thing_principal_type} if thing_principal_type else {}
    return _iot._handle_thing_principals(
        method, f"/things/{thing}/principals", {"x-amzn-principal": principal}, b"", qp)


def _iot_thing_principal_attachment_create(logical_id, props, stack_name):
    """Ref is ``{ThingName}|{Principal}``, the physical id AWS reports."""
    thing, principal = props.get("ThingName"), props.get("Principal")
    if not thing or not principal:
        raise ValueError("AWS::IoT::ThingPrincipalAttachment requires ThingName and Principal")
    resp = _iot_thing_principal_attachment_call(
        "PUT", thing, principal, props.get("ThingPrincipalType"))
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::ThingPrincipalAttachment create failed: {resp[2]!r}")
    return f"{thing}|{principal}", {}


def _iot_thing_principal_attachment_delete(physical_id, props):
    thing, _, principal = physical_id.partition("|")
    resp = _iot_thing_principal_attachment_call("DELETE", thing, principal)
    if resp[0] >= 400 and resp[0] != 404:
        raise ValueError(f"AWS::IoT::ThingPrincipalAttachment delete failed: {resp[2]!r}")


def _iot_policy_principal_attachment_create(logical_id, props, stack_name):
    """Ref is ``{PolicyName}|{Principal}``, the physical id AWS reports."""
    policy, principal = props.get("PolicyName"), props.get("Principal")
    if not policy or not principal:
        raise ValueError("AWS::IoT::PolicyPrincipalAttachment requires PolicyName and Principal")
    resp = _iot._change_policy_target(policy, principal, attach=True)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::PolicyPrincipalAttachment create failed: {resp[2]!r}")
    return f"{policy}|{principal}", {}


def _iot_policy_principal_attachment_delete(physical_id, props):
    policy, _, principal = physical_id.partition("|")
    resp = _iot._change_policy_target(policy, principal, attach=False)
    if resp[0] >= 400 and resp[0] != 404:
        raise ValueError(f"AWS::IoT::PolicyPrincipalAttachment delete failed: {resp[2]!r}")


# --- IoT ThingType / Policy, Cognito IdentityPoolRoleAttachment,
#     Lambda LayerVersionPermission (#1345, item 5) ---
# Each maps onto the service's own control-plane create, so the resource is
# readable back through its real API instead of the stack rolling back.


def _iot_tags(props):
    """A Tags property as the IoT API's tag list."""
    return [{"Key": k, "Value": v} for k, v in _tag_map(props.get("Tags")).items()]


def _iot_update_tags(arn, old_props, new_props):
    _reconcile_tag_map(_iot._tags.setdefault(arn, {}), old_props, new_props)


def _iot_thing_type_create(logical_id, props, stack_name):
    name = props.get("ThingTypeName") or _physical_name(stack_name, logical_id)
    payload = {"thingTypeProperties": _pascal_to_camel(props.get("ThingTypeProperties") or {}),
               "tags": _iot_tags(props)}
    resp = _iot._create_thing_type(name, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::ThingType create failed: {resp[2]!r}")
    if props.get("DeprecateThingType", False):
        # A plain property of the type: a template that declares it from the
        # start came up non-deprecated until the next update.
        status, _headers, body = _iot._deprecate_thing_type(name, {"undoDeprecate": False})
        if status >= 400:
            raise ValueError(f"DeprecateThingType failed: {body}")
    return name, _iot_thing_type_attrs(name)


def _iot_thing_type_attrs(name):
    rec = _iot._thing_types.get(name) or {}
    return {"Arn": rec.get("thingTypeArn", _iot._thing_type_arn(name)), "Id": rec.get("thingTypeId", "")}


def _iot_thing_type_import(identifier):
    return identifier["ThingTypeName"], _iot_thing_type_attrs(identifier["ThingTypeName"])


def _iot_thing_type_remove(physical_id, props):
    """Drop the record without the delete checks, for a replacement that reuses the generated name."""
    _iot._thing_types.pop(physical_id, None)
    _iot._tags.pop(_iot._thing_type_arn(physical_id), None)


def _iot_thing_type_delete(physical_id, props):
    """Deprecate the thing type, then delete it; a type a thing still uses fails the delete and stays deprecated."""
    record = _iot._thing_types.get(physical_id)
    if record is None:
        return
    if not record["thingTypeMetadata"].get("deprecated"):
        _iot._deprecate_thing_type(physical_id, {"undoDeprecate": False})
    resp = _iot._delete_thing_type(physical_id)
    if resp[0] >= 400:
        raise ValueError(json.loads(resp[2])["message"])


def _iot_thing_type_update(physical_id, old_props, new_props, stack_name,
                           logical_id=None):
    """Update a thing type in place, keeping its id, its ARN and its creation
    date. ``DeprecateThingType`` is "Update requires: No interruption" and
    ``ThingTypeName`` requires replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-iot-thingtype.html).
    Of ``ThingTypeProperties`` only ``Mqtt5Configuration`` updates in place,
    the one member the page calls updatable after creation; measured on an
    account, a template that drops it clears it. A ``ThingTypeDescription`` or
    ``SearchableAttributes`` change is refused under a custom name by the
    ``_CUSTOM_NAME_REPLACEMENT`` rule. Under a generated name the type is
    deleted and re-created: the name is deterministic, so creating first
    would collide with the predecessor. Without a handler the create ran and
    ``CreateThingType`` answered ``ResourceAlreadyExistsException``.
    """
    name = new_props.get("ThingTypeName") or _physical_name(
        stack_name, logical_id or physical_id)
    record = _iot._thing_types.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if record else None,
        _iot_thing_type_create, _iot_thing_type_delete,
    )
    if replaced is not None:
        return replaced
    if _requires_replacement("AWS::IoT::ThingType", old_props, new_props):
        _iot_thing_type_remove(physical_id, old_props)
        return _iot_thing_type_create(logical_id or physical_id, new_props, stack_name)

    stored = record.setdefault("thingTypeProperties", {})
    mqtt5 = (new_props.get("ThingTypeProperties") or {}).get("Mqtt5Configuration")
    if mqtt5:
        stored["mqtt5Configuration"] = _pascal_to_camel(mqtt5)
    else:
        stored.pop("mqtt5Configuration", None)
    deprecate = bool(new_props.get("DeprecateThingType", False))
    if deprecate != bool(record.get("thingTypeMetadata", {}).get("deprecated")):
        status, _headers, body = _iot._deprecate_thing_type(physical_id, {"undoDeprecate": not deprecate})
        if status >= 400:
            raise ValueError(f"DeprecateThingType failed: {body}")
    _iot_update_tags(_iot._thing_type_arn(physical_id), old_props, new_props)
    return physical_id, _iot_thing_type_attrs(physical_id)


# --- IoT ThingGroup ---
# Ref is the thing group id (the resource reference), so the physical id is
# the id and the handlers find the record by it.

def _iot_thing_group_record(physical_id):
    return next((g for g in _iot._thing_groups.values()
                 if g.get("thingGroupId") == physical_id), None)


def _iot_thing_group_properties(props):
    """The ThingGroupProperties payload, with a dropped property at the
    value the service stores for an omitted one (no description, no
    attributes), so an update that removes a property clears it."""
    declared = _pascal_to_camel(props.get("ThingGroupProperties") or {})
    attributes = (declared.get("attributePayload") or {}).get("attributes") or {}
    return {
        "thingGroupDescription": declared.get("thingGroupDescription"),
        "attributePayload": {"attributes": dict(attributes)},
    }


def _iot_thing_group_create(logical_id, props, stack_name):
    name = props.get("ThingGroupName") or _physical_name(stack_name, logical_id)
    # CreateThingGroup answers 200 for an identical existing group, but a stack
    # never adopts one: AWS fails its name-conflict validation before creating
    # anything, whatever the properties (measured eu-central-1, 2026-10-05).
    if name in _iot._thing_groups:
        raise ValueError(f"Resource of type 'AWS::IoT::ThingGroup' with identifier '{name}' already exists.")
    payload = {"thingGroupProperties": _iot_thing_group_properties(props), "tags": _iot_tags(props)}
    if props.get("ParentGroupName"):
        payload["parentGroupName"] = props["ParentGroupName"]
    resp = _iot._create_thing_group(name, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::ThingGroup create failed: {resp[2]!r}")
    rec = _iot._thing_groups.get(name) or {}
    return rec.get("thingGroupId", name), {
        "Arn": rec.get("thingGroupArn", _iot._thing_group_arn(name)),
        "Id": rec.get("thingGroupId", ""),
    }


def _iot_thing_group_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Update a thing group in place through UpdateThingGroup: ThingGroupProperties
    is the one property the reference marks No interruption that the service
    stores. ThingGroupName and ParentGroupName changes are replaced in
    ``_update_resource`` before this runs. Tags go to the tag store; QueryString
    is accepted without effect, the service has no dynamic groups."""
    rec = _iot_thing_group_record(physical_id)
    if rec is None:
        return _iot_thing_group_create(logical_id or physical_id, new_props, stack_name)
    name = rec["thingGroupName"]
    resp = _iot._update_thing_group(
        name, {"thingGroupProperties": _iot_thing_group_properties(new_props)})
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::ThingGroup update failed: {resp[2]!r}")
    _iot_update_tags(rec["thingGroupArn"], old_props, new_props)
    return physical_id, {"Arn": rec["thingGroupArn"], "Id": physical_id}


def _iot_thing_group_delete(physical_id, props):
    rec = _iot_thing_group_record(physical_id)
    if rec is not None:
        resp = _iot._delete_thing_group(rec["thingGroupName"])
        if resp[0] >= 400:
            raise ValueError(f"AWS::IoT::ThingGroup delete failed: {resp[2]!r}")


def _iot_policy_document(props):
    doc = props.get("PolicyDocument")
    return json.dumps(doc) if isinstance(doc, (dict, list)) else doc


_IOT_POLICY_VERSION_LIMIT = 5


def _iot_policy_prune_versions(name):
    """Make room for one more version, the way the CloudFormation handler does.

    IoT caps a policy at five versions and ``CreatePolicyVersion`` answers
    ``VersionsLimitExceeded`` once that is reached, so CloudFormation deletes
    the oldest non-default versions before storing a new document. MiniStack
    does not enforce the cap today; pruning here keeps the version list the
    same shape it has on AWS either way.
    """
    resp = _iot._list_policy_versions(name)
    if resp[0] >= 400:
        return
    versions = json.loads(resp[2])["policyVersions"]
    surplus = len(versions) - _IOT_POLICY_VERSION_LIMIT + 1
    if surplus <= 0:
        return
    prunable = sorted(
        (v["versionId"] for v in versions if not v["isDefaultVersion"]), key=int
    )
    for version_id in prunable[:surplus]:
        _iot._delete_policy_version(name, version_id)


def _iot_policy_create(logical_id, props, stack_name):
    name = props.get("PolicyName") or _physical_name(stack_name, logical_id)
    resp = _iot._create_policy(name, {"policyDocument": _iot_policy_document(props),
                                      "tags": _iot_tags(props)})
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::Policy create failed: {resp[2]!r}")
    return name, {"Arn": _iot._policy_arn(name), "Id": name}


def _iot_policy_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Apply a policy change in place, the way CloudFormation does.

    A new ``PolicyDocument`` is a no-interruption update: IoT stores it as a new
    version and makes it the default, so ``Ref`` keeps naming the same policy.
    Renaming is a replacement — the new policy is created and the old one
    removed, since a policy no template still declares is not left behind.
    """
    name = new_props.get("PolicyName") or _physical_name(
        stack_name, logical_id or physical_id
    )
    if name != physical_id:
        created = _iot_policy_create(logical_id or physical_id, new_props, stack_name)
        _delete_predecessor(_iot_policy_delete, physical_id, old_props)
        return created
    if _iot_policy_document(new_props) != _iot_policy_document(old_props):
        _iot_policy_prune_versions(name)
        resp = _iot._create_policy_version(
            name, {"policyDocument": _iot_policy_document(new_props)}, {"setAsDefault": "true"}
        )
        if resp[0] >= 400:
            raise ValueError(f"AWS::IoT::Policy update failed: {resp[2]!r}")
    _iot_update_tags(_iot._policy_arn(name), old_props, new_props)
    return name, {"Arn": _iot._policy_arn(name), "Id": name}


def _iot_policy_import(identifier):
    name = identifier["Id"]
    return name, {"Arn": _iot._policy_arn(name), "Id": name}


def _iot_policy_delete(physical_id, props):
    """Delete the non-default versions, then the policy; a policy still attached fails the delete."""
    policy = _iot._policies.get(physical_id)
    if policy is None:
        return
    for version_id, version in list(policy["versions"].items()):
        if not version["isDefaultVersion"]:
            _iot._delete_policy_version(physical_id, version_id)
    resp = _iot._delete_policy(physical_id)
    if resp[0] >= 400:
        raise ValueError(json.loads(resp[2])["message"])


def _iot_provisioning_template_body(props):
    body = props.get("TemplateBody")
    # TemplateBody is a JSON *string* in the CloudFormation schema; a template
    # that inlines it as an object is serialized, never key-cased — the
    # document's own Parameters/Resources keys are part of its contract.
    return json.dumps(body) if isinstance(body, (dict, list)) else body


def _iot_provisioning_template_payload(name, props):
    payload = {
        "templateName": name,
        "templateBody": _iot_provisioning_template_body(props),
        "provisioningRoleArn": props.get("ProvisioningRoleArn"),
    }
    if "Description" in props:
        payload["description"] = props["Description"]
    if "Enabled" in props:
        payload["enabled"] = _cfn_bool(props["Enabled"])
    if "TemplateType" in props:
        payload["type"] = props["TemplateType"]
    if props.get("PreProvisioningHook"):
        payload["preProvisioningHook"] = _pascal_to_camel(props["PreProvisioningHook"])
    return payload


def _iot_provisioning_template_attrs(name):
    arn = _iot._provisioning_template_arn(name)
    # Real CloudFormation exposes the ARN as TemplateArn; Arn is kept alongside
    # for symmetry with the other IoT provisioners here.
    return {"TemplateArn": arn, "Arn": arn}


def _iot_provisioning_template_create(logical_id, props, stack_name):
    # TemplateName is optional in the CloudFormation schema; template names cap
    # at 36 chars, so the generated fallback must stay within that.
    name = props.get("TemplateName") or _physical_name(
        stack_name, logical_id, max_len=36
    )
    resp = _iot._create_provisioning_template(
        {**_iot_provisioning_template_payload(name, props), "tags": _iot_tags(props)}
    )
    if resp[0] == 409:
        # Re-create of a surviving template (rollback replay re-enters create):
        # adopt it and apply the declared properties in place instead of
        # failing the stack. Tradeoff: a template the user created out of band
        # under the same name is adopted too (and mutated/deleted with the
        # stack from here on) — an accepted simplification.
        return _iot_provisioning_template_update(name, {}, props, stack_name, logical_id)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::ProvisioningTemplate create failed: {resp[2]!r}")
    return name, _iot_provisioning_template_attrs(name)


def _iot_provisioning_template_update(physical_id, old_props, new_props, stack_name,
                                      logical_id=None):
    """Apply a template change in place through UpdateProvisioningTemplate.

    A TemplateName change is a replacement, handled the way AWS::IoT::Policy's
    rename is: the new template is created and the old one removed, since a
    template no stack still declares is not left behind. TemplateBody is not
    an UpdateProvisioningTemplate member: a changed body becomes the new
    default version, after the oldest is deleted at the version limit.
    TemplateType requires replacement, which ``_update_resource`` performs
    before this runs.
    """
    name = new_props.get("TemplateName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=36
    )
    if name != physical_id:
        created = _iot_provisioning_template_create(
            logical_id or physical_id, new_props, stack_name
        )
        _delete_predecessor(_iot_provisioning_template_delete, physical_id, old_props)
        return created
    payload = _iot_provisioning_template_payload(name, new_props)
    payload.pop("templateName", None)
    payload.pop("templateBody", None)
    payload.pop("type", None)
    # A member the stack omits must stay untouched, not be nulled — e.g. a
    # template update without ProvisioningRoleArn keeps the stored role.
    payload = {k: v for k, v in payload.items() if v is not None}
    if new_props.get("PreProvisioningHook") is None and old_props.get("PreProvisioningHook"):
        payload["removePreProvisioningHook"] = True
    resp = _iot._update_provisioning_template(name, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::ProvisioningTemplate update failed: {resp[2]!r}")
    body = _iot_provisioning_template_body(new_props)
    tmpl = _iot._provisioning_templates.get(name)
    if tmpl is not None and body and body != _iot._provisioning_template_body(tmpl):
        err = _iot._validate_provisioning_template_body(body)
        if err is not None:
            raise ValueError(
                f"AWS::IoT::ProvisioningTemplate update failed: {err[2]!r}"
            )
        if len(tmpl["versions"]) >= _iot._PROVISIONING_TEMPLATE_VERSIONS_MAX:
            oldest = min(v["versionId"] for v in tmpl["versions"].values()
                         if v["versionId"] != tmpl["defaultVersionId"])
            _iot._delete_provisioning_template_version(name, str(oldest))
        resp = _iot._create_provisioning_template_version(
            name, {"templateBody": body}, {"setAsDefault": "true"}
        )
        if resp[0] >= 400:
            raise ValueError(f"AWS::IoT::ProvisioningTemplate update failed: {resp[2]!r}")
    _iot_update_tags(_iot._provisioning_template_arn(name), old_props, new_props)
    return name, _iot_provisioning_template_attrs(name)


def _iot_provisioning_template_delete(physical_id, props):
    _iot._delete_provisioning_template(physical_id)


# AWS::IoT::JobTemplate. Every property is create-only (a change is a
# replacement, refused under the required, custom JobTemplateId), so the type
# has no update handler. Two CloudFormation member names differ from the API's.
_IOT_JOB_TEMPLATE_RENAMES = {
    "exponentialRolloutRate": "exponentialRate",
    "retryCriteriaList": "criteriaList",
}


def _iot_job_template_payload(props):
    props = dict(props)
    if isinstance(props.get("Document"), (dict, list)):
        props["Document"] = json.dumps(props["Document"])
    tags = props.pop("Tags", None)
    props.pop("JobTemplateId", None)
    payload = {
        key: ({_IOT_JOB_TEMPLATE_RENAMES.get(k, k): v for k, v in value.items()}
              if isinstance(value, dict) else value)
        for key, value in _pascal_to_camel(props).items()
        if value is not None
    }
    if tags:
        payload["tags"] = tags
    return payload


def _iot_job_template_create(logical_id, props, stack_name):
    template_id = str(props.get("JobTemplateId") or "")
    # A stack never adopts an existing template: AWS fails its name-conflict
    # validation before creating anything (measured eu-central-1, 2026-10-05).
    if template_id in _iot._job_templates:
        raise ValueError(
            f"Resource of type 'AWS::IoT::JobTemplate' with identifier '{template_id}' already exists."
        )
    resp = (_iot._job_template_id_error(template_id)
            or _iot._create_job_template(template_id, _iot_job_template_payload(props)))
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::JobTemplate create failed: {resp[2]!r}")
    return template_id, {"Arn": _iot._job_template_arn(template_id)}


def _iot_job_template_delete(physical_id, props):
    _iot._delete_job_template(physical_id)


def _registration_config_payload(props):
    """CFN's RegistrationConfig (RoleArn/TemplateBody/TemplateName) in the
    API's camelCase, or None when the template declares none."""
    cfg = props.get("RegistrationConfig")
    if not cfg:
        return None
    out = {}
    for cfn_key, api_key in (("RoleArn", "roleArn"), ("TemplateBody", "templateBody"),
                             ("TemplateName", "templateName")):
        if cfg.get(cfn_key) is not None:
            out[api_key] = cfg[cfn_key]
    return out or None


def _iot_ca_certificate_apply(ca_id, props):
    """Bring an existing CA registration to the template's declared state."""
    body = {}
    reg_cfg = _registration_config_payload(props)
    if reg_cfg is not None:
        body["registrationConfig"] = reg_cfg
    if props.get("RemoveAutoRegistration"):
        body["removeAutoRegistration"] = True
    resp = _iot._handle_ca_certificate(
        "PUT", f"/cacertificate/{ca_id}",
        json.dumps(body).encode() if body else b"", {
            "newStatus": props["Status"],
            "newAutoRegistrationStatus":
                "ENABLE" if props.get("AutoRegistrationStatus") == "ENABLE" else "DISABLE",
        },
    )
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::CACertificate update failed: {resp[2]!r}")
    return ca_id, {"Arn": _iot._ca_cert_arn(ca_id), "Id": ca_id}


def _iot_ca_certificate_create(logical_id, props, stack_name):
    pem = props.get("CACertificatePem")
    if not pem:
        raise ValueError("AWS::IoT::CACertificate requires CACertificatePem")
    if not props.get("Status"):
        # Required: Yes in the resource reference — refuse rather than invent
        # a default CloudFormation does not have.
        raise ValueError("AWS::IoT::CACertificate requires Status")
    payload = {
        "caCertificate": pem,
        "verificationCertificate": props.get("VerificationCertificatePem"),
        "certificateMode": props.get("CertificateMode"),
        "registrationConfig": _registration_config_payload(props),
        "tags": _iot_tags(props),
    }
    resp = _iot._register_ca_certificate(
        {k: v for k, v in payload.items() if v is not None},
        {
            "setAsActive": "true" if props["Status"] == "ACTIVE" else "false",
            "allowAutoRegistration": "true" if props.get("AutoRegistrationStatus") == "ENABLE" else "false",
        },
    )
    if resp[0] >= 400:
        # Includes a PEM that is already registered (the certificate id is
        # content-derived, so re-registering answers ResourceAlreadyExists):
        # real CloudFormation fails the create on a resource that already
        # exists rather than adopting one the stack never created.
        raise ValueError(f"AWS::IoT::CACertificate create failed: {resp[2]!r}")
    ca_id = json.loads(resp[2])["certificateId"]
    return ca_id, {"Arn": _iot._ca_cert_arn(ca_id), "Id": ca_id}


def _iot_ca_certificate_update(physical_id, old_props, new_props, stack_name):
    """Apply Status/AutoRegistrationStatus/CertificateMode in place.

    The physical id is derived from the certificate content, so a changed
    ``CACertificatePem`` cannot be an in-place update — and silently replacing
    the CA would orphan every device certificate registered under the old one.
    The update fails loudly instead, the way a custom-named replacement is
    refused.
    """
    if new_props.get("CACertificatePem") != old_props.get("CACertificatePem"):
        raise ValueError(
            "AWS::IoT::CACertificate cannot update CACertificatePem in place: "
            "the certificate id is derived from the PEM. Declare a new "
            "CACertificate resource for the new PEM and remove this one."
        )
    if new_props.get("VerificationCertificatePem") != old_props.get(
        "VerificationCertificatePem"
    ):
        # Update-requires-replacement in the resource reference, and
        # UpdateCACertificate carries no verification-certificate member, so
        # the same refusal as CertificateMode below applies.
        raise ValueError(
            "AWS::IoT::CACertificate cannot update VerificationCertificatePem "
            "in place: declare a new CACertificate resource for it."
        )
    if not new_props.get("Status"):
        raise ValueError("AWS::IoT::CACertificate requires Status")
    stored_mode = (_iot._ca_certificates.get(physical_id) or {}).get(
        "certificateMode", "DEFAULT")
    new_mode = new_props.get("CertificateMode") or "DEFAULT"
    if new_mode != stored_mode:
        # Update-requires-replacement in the resource reference, and
        # UpdateCACertificate carries no mode member — refuse the change the
        # way the KMS provisioner refuses its immutable properties.
        raise ValueError(
            "AWS::IoT::CACertificate cannot change CertificateMode in place: "
            "CloudFormation documents it as update-requires-replacement."
        )
    _iot_update_tags(_iot._ca_cert_arn(physical_id), old_props, new_props)
    return _iot_ca_certificate_apply(physical_id, new_props)


def _iot_ca_certificate_import(identifier):
    ca_id = identifier["Id"]
    return ca_id, {"Arn": _iot._ca_cert_arn(ca_id), "Id": ca_id}


def _iot_ca_certificate_delete(physical_id, props):
    if physical_id not in _iot._ca_certificates:
        return
    # An ACTIVE CA refuses deletion (CertificateStateException) — deactivate
    # first, and delete through the API path rather than a raw pop so the
    # registry stays consistent with what DeleteCACertificate enforces.
    if _iot._ca_certificates[physical_id].get("status") == "ACTIVE":
        _iot._handle_ca_certificate(
            "PUT", f"/cacertificate/{physical_id}", b"", {"newStatus": "INACTIVE"}
        )
    _iot._handle_ca_certificate("DELETE", f"/cacertificate/{physical_id}", b"", {})


# --- IoT DomainConfiguration ---
# Measured on an account: an omitted DomainConfigurationName is
# ``{LogicalId}-{suffix}`` (no stack name); a create that does not declare
# DomainConfigurationStatus leaves the configuration DISABLED; an update sends
# only the declared members, so a dropped one keeps its value; and the delete
# disables an ENABLED configuration before deleting it.

_IOT_DOMAIN_CONFIG_UPDATABLE = (
    "AuthorizerConfig", "DomainConfigurationStatus", "TlsConfig",
    "ServerCertificateConfig", "AuthenticationType", "ApplicationProtocol",
    "ClientCertificateConfig",
)


def _iot_domain_configuration_attrs(name):
    rec = _iot._domain_configurations.get(name) or {}
    return {
        "Arn": rec.get("domainConfigurationArn", ""),
        "DomainType": rec.get("domainType", ""),
        "ServerCertificates": [
            {k[:1].upper() + k[1:]: v for k, v in cert.items()}
            for cert in rec.get("serverCertificates", [])
        ],
    }


def _iot_domain_configuration_set(name, payload, verb):
    resp = _iot._update_domain_configuration(name, payload)
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::DomainConfiguration {verb} failed: {resp[2]!r}")


def _iot_domain_configuration_create(logical_id, props, stack_name):
    name = props.get("DomainConfigurationName")
    if not name:
        suffix = _physical_name(stack_name, logical_id)[-12:]
        name = f"{logical_id[:115]}-{suffix}"
    payload = _pascal_to_camel({
        k: v for k, v in props.items()
        if k not in ("DomainConfigurationName", "DomainConfigurationStatus", "Tags")
    })
    resp = _iot._create_domain_configuration(name, {**payload, "tags": _iot_tags(props)})
    if resp[0] >= 400:
        raise ValueError(f"AWS::IoT::DomainConfiguration create failed: {resp[2]!r}")
    if props.get("DomainConfigurationStatus") != "ENABLED":
        _iot_domain_configuration_set(name, {"domainConfigurationStatus": "DISABLED"}, "create")
    return name, _iot_domain_configuration_attrs(name)


def _iot_domain_configuration_update(physical_id, old_props, new_props, stack_name):
    """Apply the declared updatable members in place; the create-only ones
    (name, DomainName, ServiceType, the certificate ARNs) replace the
    configuration before this runs."""
    payload = _pascal_to_camel({
        k: new_props[k] for k in _IOT_DOMAIN_CONFIG_UPDATABLE if k in new_props
    })
    if payload:
        _iot_domain_configuration_set(physical_id, payload, "update")
    attrs = _iot_domain_configuration_attrs(physical_id)
    _iot_update_tags(attrs["Arn"], old_props, new_props)
    return physical_id, attrs


def _iot_domain_configuration_delete(physical_id, props):
    rec = _iot._domain_configurations.get(physical_id)
    if rec is None:
        return
    if rec["domainConfigurationStatus"] == "ENABLED":
        _iot_domain_configuration_set(
            physical_id, {"domainConfigurationStatus": "DISABLED"}, "delete")
    resp = _iot._delete_domain_configuration(physical_id)
    if resp[0] >= 400:
        raise ValueError(f"Invalid request provided: {json.loads(resp[2])['message']}")


def _cognito_identity_pool_role_attachment_apply(props):
    """Push Roles and RoleMappings onto the identity pool through
    SetIdentityPoolRoles, which takes the whole configuration: a property the
    template drops is cleared, its create default."""
    iid = props.get("IdentityPoolId")
    if not iid:
        raise ValueError("AWS::Cognito::IdentityPoolRoleAttachment requires IdentityPoolId")
    resp = _cognito._set_identity_pool_roles({
        "IdentityPoolId": iid,
        "Roles": props.get("Roles", {}),
        "RoleMappings": props.get("RoleMappings", {}),
    })
    if resp[0] >= 400:
        raise ValueError(
            f"AWS::Cognito::IdentityPoolRoleAttachment: SetIdentityPoolRoles failed: {resp[2]!r}")
    # Ref returns the IdentityPoolId (resource reference); Fn::GetAtt Id is
    # documented as "the resource ID" only, and here that is the same value,
    # because the pool id is the physical id of the attachment.
    return iid, {"Id": iid}


def _cognito_identity_pool_role_attachment_create(logical_id, props, stack_name):
    return _cognito_identity_pool_role_attachment_apply(props)


def _cognito_identity_pool_role_attachment_update(physical_id, old_props, new_props,
                                                  stack_name):
    """Roles and RoleMappings are "Update requires: No interruption" on the
    resource reference
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-cognito-identitypoolroleattachment.html),
    so both are re-applied to the pool the attachment already sits on.
    IdentityPoolId requires replacement: the new pool is configured first and
    the old pool's configuration cleared afterwards, CloudFormation's
    replacement order, which without this handler happened only because the
    physical id of this type is the pool id itself."""
    replacement = _rename_replacement(
        physical_id, old_props, new_props, stack_name, None,
        new_props.get("IdentityPoolId"), physical_id,
        _cognito_identity_pool_role_attachment_create,
        _cognito_identity_pool_role_attachment_delete,
    )
    if replacement is not None:
        return replacement
    return _cognito_identity_pool_role_attachment_apply(new_props)


def _cognito_identity_pool_role_attachment_delete(physical_id, props):
    pool = _cognito._identity_pools.get(physical_id)
    if pool is not None:
        pool["_roles"] = {}
        pool["_role_mappings"] = {}


def _cognito_identity_pool_principal_tag_apply(props):
    iid = props.get("IdentityPoolId")
    if not iid:
        raise ValueError("AWS::Cognito::IdentityPoolPrincipalTag requires IdentityPoolId")
    provider = props.get("IdentityProviderName")
    if not provider:
        raise ValueError("AWS::Cognito::IdentityPoolPrincipalTag requires IdentityProviderName")
    resp = _cognito._set_principal_tag_attribute_map({
        "IdentityPoolId": iid,
        "IdentityProviderName": provider,
        **({"UseDefaults": props["UseDefaults"]} if "UseDefaults" in props else {}),
        **({"PrincipalTags": props["PrincipalTags"]} if "PrincipalTags" in props else {}),
    })
    if resp[0] >= 400:
        raise ValueError(f"AWS::Cognito::IdentityPoolPrincipalTag failed: {resp[2]!r}")
    return iid, provider


def _cognito_identity_pool_principal_tag_create(logical_id, props, stack_name):
    iid, provider = _cognito_identity_pool_principal_tag_apply(props)
    # Ref is the primary identifier, which AWS documents as the identity pool
    # and the provider name joined by a pipe, so one pool carries a mapping per
    # provider without sharing a physical id. The resource publishes no
    # Fn::GetAtt attributes.
    return f"{iid}|{provider}", {}


def _cognito_identity_pool_principal_tag_update(physical_id, old_props, new_props, stack_name):
    iid, provider = _cognito_identity_pool_principal_tag_apply(new_props)
    # IdentityPoolId and IdentityProviderName are create-only: a change to
    # either is a replacement, and the mapping left on the old pair would
    # otherwise keep tagging principals after the template stopped declaring it.
    if (old_props.get("IdentityPoolId"), old_props.get("IdentityProviderName")) != (iid, provider):
        _delete_predecessor(_cognito_identity_pool_principal_tag_delete, physical_id, old_props)
    return f"{iid}|{provider}", {}


def _cognito_identity_pool_principal_tag_delete(physical_id, props):
    iid, _, provider = physical_id.partition("|")
    pool = _cognito._identity_pools.get(iid)
    if pool is not None:
        pool.get("_principal_tags", {}).pop(provider, None)



# ---------------------------------------------------------------------------
# In-place update handlers for the types whose create-fallback destroyed data
# (generated identities, wiped children) or failed loudly. Each mutates the
# existing service record; a genuinely create-only property returns the
# resource to the engine as a replacement (new physical id), whose predecessor
# the engine now deletes in its cleanup phase.
# ---------------------------------------------------------------------------



def _kinesis_stream_update(physical_id, old_props, new_props, stack_name):
    stream = _kinesis._streams.get(physical_id)
    new_name = new_props.get("Name")
    if stream is None or (new_name and new_name != physical_id):
        return _kinesis_stream_create(physical_id, new_props, stack_name)
    if "RetentionPeriodHours" in new_props:
        stream["RetentionPeriodHours"] = max(24, min(8760, int(new_props["RetentionPeriodHours"])))
    smd = new_props.get("StreamModeDetails")
    if isinstance(smd, dict) and smd.get("StreamMode"):
        stream["StreamModeDetails"] = {"StreamMode": smd["StreamMode"]}
    _reconcile_tag_map(stream.setdefault("tags", {}), old_props, new_props)
    _kinesis_stream_apply_encryption(physical_id, new_props)
    # ShardCount changes keep the existing shards — records live in them.
    return physical_id, {"Arn": stream["StreamARN"]}


def _ecr_repo_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    repo = _ecr._repositories.get(physical_id)
    if repo is None:
        return _ecr_repo_create(logical_id or physical_id, new_props, stack_name)
    # RepositoryName and EncryptionConfiguration are replaced in _update_resource.
    api = _ecr_cfn_to_api(new_props)
    repo["imageTagMutability"] = api["imageTagMutability"]
    repo["imageScanningConfiguration"] = api["imageScanningConfiguration"]
    _reconcile_tag_list(repo.setdefault("tags", []), old_props, new_props)
    _ecr_repo_apply_policies(physical_id, new_props)
    return physical_id, {"Arn": repo["repositoryArn"], "RepositoryUri": repo["repositoryUri"]}


def _ddb_global_table_update(physical_id, old_props, new_props, stack_name):
    # Same property translation as create, then the Table update handler —
    # the create-fallback rebuilt the table record and dropped every item.
    translated = dict(new_props)
    for prop in ("Replicas", "MultiRegionConsistency", "GlobalTableWitnesses",
                 "GlobalTableSourceArn", "WarmThroughput",
                 "WriteOnDemandThroughputSettings", "ReadOnDemandThroughputSettings",
                 "WriteProvisionedThroughputSettings", "ReadProvisionedThroughputSettings"):
        translated.pop(prop, None)
    return _ddb_update(physical_id, old_props, translated, stack_name)


def _eb_event_bus_update(physical_id, old_props, new_props, stack_name):
    new_name = new_props.get("Name")
    if new_name and new_name != physical_id:
        # Name is create-only: replacement (the fallback used to fail the
        # stack with "EventBus already exists" on ANY property change).
        return _eb_event_bus_create(physical_id, new_props, stack_name)
    bus = _eb._event_buses.get(physical_id)
    if bus is not None and isinstance(bus, dict):
        if "Description" in new_props:
            bus["Description"] = new_props["Description"]
    arn = f"arn:aws:events:{get_region()}:{get_account_id()}:event-bus/{physical_id}"
    _reconcile_tag_map(_eb._tags.setdefault(arn, {}), old_props, new_props)
    return physical_id, {"Arn": arn, "Name": physical_id}


def _codebuild_project_update(physical_id, old_props, new_props, stack_name):
    project = _codebuild._projects.get(physical_id)
    new_name = new_props.get("Name")
    if project is None or (new_name and new_name != physical_id):
        return _codebuild_project_create(physical_id, new_props, stack_name)
    for prop, key in (("Description", "description"), ("Source", "source"),
                      ("SourceVersion", "sourceVersion"), ("Artifacts", "artifacts"),
                      ("Environment", "environment"), ("ServiceRole", "serviceRole")):
        if prop in new_props:
            value = new_props[prop]
            if prop in ("Source", "Artifacts", "Environment"):
                value = _codebuild_cfn_to_api(value)
            project[key] = value
    if "TimeoutInMinutes" in new_props:
        project["timeoutInMinutes"] = int(new_props["TimeoutInMinutes"])
    _reconcile_tag_list(project.setdefault("tags", []), old_props, new_props,
                        key="key", value="value")
    return physical_id, {"Arn": _codebuild._project_arn(physical_id)}


def _r53_record_set_update(physical_id, old_props, new_props, stack_name):
    # Same name+type: the values update in place (the fallback raised
    # "record already exists", so EVERY record edit rolled the stack back).
    zone_id = _r53_resolve_hosted_zone_id(new_props)
    new_rs = _r53_record_set_build_rs(new_props)
    old_zone_id = _r53_resolve_hosted_zone_id(old_props)
    old_rs = _r53_record_set_build_rs(old_props)
    if zone_id != old_zone_id or _r53._rs_key(new_rs) != _r53._rs_key(old_rs):
        # Different record identity: create the new one; the engine deletes
        # the predecessor through the delete handler.
        return _r53_record_set_create(physical_id, new_props, stack_name)
    with _r53._lock:
        records = list(_r53._records.get(zone_id, []))
        key = _r53._rs_key(new_rs)
        records = [r for r in records if _r53._rs_key(r) != key]
        records.append(new_rs)
        _r53._records[zone_id] = records
    return new_rs["Name"], {"Name": new_rs["Name"]}


def _scheduler_schedule_update(physical_id, old_props, new_props, stack_name, logical_id=None):
    """Name replaces. Anything else is an UpdateSchedule, which resets what the template leaves out and
    doesn't find the schedule under another GroupName (AWS capture)."""
    import ministack.services.scheduler as _sched
    extra = [key for key in new_props if key not in _SCHEDULE_PROPERTIES]
    if extra:
        raise ValueError(f"Properties validation failed for resource {logical_id or physical_id} with message:\n"
                         + "\n".join(f"#: extraneous key [{key}] is not permitted" for key in extra))
    new_name = new_props.get("Name")
    if new_name and new_name != physical_id:
        return _scheduler_schedule_create(logical_id or physical_id, new_props, stack_name)
    return _scheduler_schedule_apply(_sched._update_schedule, physical_id, new_props)


# --- Amazon Location (AWS::Location::Tracker) ---

# The properties the resource reference marks "No interruption", applied
# through UpdateTracker, with the value a property reverts to when the
# template drops it: the service's CreateTracker defaults, or None for a
# member a fresh create leaves absent (it is removed from the record).
# TrackerName and KmsKeyId require replacement; Tags are reconciled on the
# tracker record.
_LOCATION_TRACKER_UPDATABLE = {
    "Description": "",
    "PositionFiltering": "TimeBased",
    "EventBridgeEnabled": False,
    "KmsKeyEnableGeospatialQueries": None,
}


def _location_tracker_body(name, props):
    """The CreateTracker request for a template's properties: both sides are
    PascalCase, only Tags changes shape (CloudFormation's Key/Value list, the
    API's map)."""
    body = {"TrackerName": name}
    for prop in ("Description", "PositionFiltering", "EventBridgeEnabled",
                 "KmsKeyId", "KmsKeyEnableGeospatialQueries"):
        if prop in props:
            body[prop] = props[prop]
    if "Tags" in props:
        body["Tags"] = _tag_map(props["Tags"])
    return body


def _location_tracker_attrs(rec):
    import ministack.services.location as _location
    return {
        "Arn": rec["TrackerArn"],
        "TrackerArn": rec["TrackerArn"],
        "CreateTime": _location._iso(rec["CreateTime"]),
        "UpdateTime": _location._iso(rec["UpdateTime"]),
    }


def _location_tracker_create(logical_id, props, stack_name):
    import ministack.services.location as _location
    name = props.get("TrackerName") or _physical_name(stack_name, logical_id, max_len=100)
    resp = _location._create_tracker(_location_tracker_body(name, props))
    if resp[0] >= 400:
        raise ValueError(f"AWS::Location::Tracker create failed: {resp[2]!r}")
    return name, _location_tracker_attrs(_location._trackers[name])


def _location_tracker_update(physical_id, old_props, new_props, stack_name,
                             logical_id=None):
    """Description, PositionFiltering, EventBridgeEnabled and
    KmsKeyEnableGeospatialQueries update in place through UpdateTracker and a
    Tags change is reconciled on the record. TrackerName and KmsKeyId require
    replacement
    (https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-location-tracker.html):
    ``_update_resource`` performs it before this runs."""
    import ministack.services.location as _location
    name = new_props.get("TrackerName") or _physical_name(
        stack_name, logical_id or physical_id, max_len=100
    )
    rec = _location._trackers.get(physical_id)
    replaced = _rename_replacement(
        physical_id, old_props, new_props, stack_name, logical_id,
        name, physical_id if rec is not None else None,
        _location_tracker_create, _location_tracker_delete,
    )
    if replaced is not None:
        return replaced
    changes = {}
    for prop, default in _LOCATION_TRACKER_UPDATABLE.items():
        if prop in new_props:
            changes[prop] = new_props[prop]
        elif prop in old_props:
            if default is None:
                rec.pop(prop, None)
            else:
                changes[prop] = default
    resp = _location._update_tracker(name, changes)
    if resp[0] >= 400:
        raise ValueError(f"AWS::Location::Tracker update failed: {resp[2]!r}")
    _reconcile_tag_map(rec.setdefault("Tags", {}), old_props, new_props)
    return name, _location_tracker_attrs(rec)


def _location_tracker_delete(physical_id, props):
    import ministack.services.location as _location
    _location._delete_tracker(physical_id)


# --- Amazon Bedrock AgentCore (AWS::BedrockAgentCore::Runtime / CodeInterpreterCustom) ---

# Maps keyed by user-chosen names keep their keys' case.
_AGENTCORE_VERBATIM_MAPS = ("EnvironmentVariables", "AdvertisedScopeMapping")


def _agentcore_api_value(value, verbatim=False):
    """A template value with the API's camelCase member names."""
    if isinstance(value, dict):
        return {
            (key if verbatim else key[:1].lower() + key[1:]):
                _agentcore_api_value(item, key in _AGENTCORE_VERBATIM_MAPS)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_agentcore_api_value(item) for item in value]
    return value


def _agentcore_runtime_body(props):
    """The Create/Update request for a runtime's properties. MiniStack has no AgentCore tag operations yet."""
    body = _agentcore_api_value({key: value for key, value in props.items() if key != "Tags"})
    if "protocolConfiguration" in body:
        body["protocolConfiguration"] = {"serverProtocol": body["protocolConfiguration"]}
    return body


def _agentcore_call(resource_type, action, resp):
    status, _headers, body = resp
    if status >= 400:
        data = json.loads(body) if body else {}
        if data.get("__type") == "ValidationException":
            message = _sdk_error(f"Invalid request provided: {data.get('message', '')}",
                                 "BedrockAgentCoreControl", status)
            raise ValueError(f'Resource handler returned message: "{message}" '
                             f"(RequestToken: {new_uuid()}, HandlerErrorCode: InvalidRequest)")
        raise ValueError(f"{resource_type} {action} failed: {body!r}")
    return json.loads(body) if body else {}


def _agentcore_cfn_time(value):
    """GetAtt timestamps carry nine fractional digits (AWS capture)."""
    return re.sub(r"\.(\d+)Z$", lambda m: "." + m.group(1)[:9].ljust(9, "0") + "Z", value)


def _agentcore_runtime_attrs(rec):
    import ministack.services.bedrock_agentcore as _agentcore
    return {
        "AgentRuntimeArn": rec["agentRuntimeArn"],
        "AgentRuntimeId": rec["agentRuntimeId"],
        "AgentRuntimeVersion": rec["agentRuntimeVersion"],
        "Status": rec["status"],
        "CreatedAt": _agentcore_cfn_time(_agentcore._iso(rec["createdAt"])),
        "LastUpdatedAt": _agentcore_cfn_time(_agentcore._iso(rec["lastUpdatedAt"])),
        "FailureReason": rec.get("failureReason") or "",
        "WorkloadIdentityDetails": {
            "WorkloadIdentityArn": rec["workloadIdentityDetails"]["workloadIdentityArn"]},
    }


def _agentcore_runtime_create(logical_id, props, stack_name):
    import ministack.services.bedrock_agentcore as _agentcore
    created = _agentcore_call("AWS::BedrockAgentCore::Runtime", "create",
                              _agentcore._create_agent_runtime(json.dumps(_agentcore_runtime_body(props))))
    rec = _agentcore._runtimes[created["agentRuntimeId"]]
    # Ref is the runtime's id (AWS capture), not the ARN the docs give.
    return rec["agentRuntimeId"], _agentcore_runtime_attrs(rec)


def _agentcore_runtime_update(physical_id, old_props, new_props, stack_name):
    """A new version under the same id and ARN (AWS capture)."""
    import ministack.services.bedrock_agentcore as _agentcore
    rec = _agentcore._runtimes[physical_id]
    old_body, new_body = _agentcore_runtime_body(old_props), _agentcore_runtime_body(new_props)
    if old_body != new_body:
        # A property dropped from the template is removed from the runtime.
        for key in old_body.keys() - new_body.keys():
            rec.pop(key, None)
        _agentcore_call("AWS::BedrockAgentCore::Runtime", "update",
                        _agentcore._update_agent_runtime(physical_id, json.dumps(new_body)))
    return physical_id, _agentcore_runtime_attrs(rec)


def _agentcore_runtime_delete(physical_id, props):
    import ministack.services.bedrock_agentcore as _agentcore
    _agentcore._delete_agent_runtime(physical_id)


def _agentcore_code_interpreter_attrs(code_interpreter_id):
    import ministack.services.bedrock_agentcore as _agentcore
    rec = _agentcore._code_interpreters[code_interpreter_id]
    return {
        "CodeInterpreterArn": rec["codeInterpreterArn"],
        "CodeInterpreterId": rec["codeInterpreterId"],
        "Status": rec["status"],
        "CreatedAt": rec["createdAt"],
        "LastUpdatedAt": rec["lastUpdatedAt"],
        "FailureReason": "",
    }


def _agentcore_code_interpreter_create(logical_id, props, stack_name):
    import ministack.services.bedrock_agentcore as _agentcore
    resp = _agentcore._create_code_interpreter(json.dumps(_agentcore_api_value(props)))
    if resp[0] == 409:
        raise ValueError("Resource handler returned message: \"Resource of type "
                         "'AWS::BedrockAgentCore::CodeInterpreterCustom' with identifier "
                         f"'{props['Name']}' already exists.\" "
                         f"(RequestToken: {new_uuid()}, HandlerErrorCode: AlreadyExists)")
    created = _agentcore_call("AWS::BedrockAgentCore::CodeInterpreterCustom", "create", resp)
    # Ref is the code interpreter's id (AWS capture), as for a runtime.
    return created["codeInterpreterId"], _agentcore_code_interpreter_attrs(created["codeInterpreterId"])


def _agentcore_code_interpreter_update(physical_id, old_props, new_props, stack_name):
    """Only a Tags change gets here, and MiniStack has no AgentCore tag operations yet."""
    return physical_id, _agentcore_code_interpreter_attrs(physical_id)


def _agentcore_code_interpreter_delete(physical_id, props):
    import ministack.services.bedrock_agentcore as _agentcore
    _agentcore._delete_code_interpreter(physical_id)


# Per type, the create-only properties (Always): a change replaces the resource.
_REPLACING_PROPERTIES: dict[str, tuple[str, ...]] = {
    "AWS::ApplicationAutoScaling::ScalableTarget": ("ResourceId", "ScalableDimension", "ServiceNamespace"),
    "AWS::ApplicationAutoScaling::ScalingPolicy": ("PolicyName", "ResourceId", "ScalableDimension",
                                                   "ScalingTargetId", "ServiceNamespace"),
    # Every property but Description is "Update requires: Replacement".
    "AWS::EC2::SecurityGroupIngress": (
        "CidrIp", "CidrIpv6", "FromPort", "GroupId", "GroupName", "IpProtocol", "SourcePrefixListId",
        "SourceSecurityGroupId", "SourceSecurityGroupName", "SourceSecurityGroupOwnerId", "ToPort"),
    "AWS::EC2::SecurityGroupEgress": (
        "CidrIp", "CidrIpv6", "DestinationPrefixListId", "DestinationSecurityGroupId", "FromPort",
        "GroupId", "IpProtocol", "ToPort"),
    "AWS::Events::Archive": ("ArchiveName", "SourceArn"),
    "AWS::CloudFormation::StackSet": ("PermissionModel", "StackSetName"),
    "AWS::DocDB::DBCluster": ("AvailabilityZones", "DBClusterIdentifier", "DBSubnetGroupName", "KmsKeyId",
                              "MasterUsername", "SnapshotIdentifier", "SourceDBClusterIdentifier",
                              "StorageEncrypted"),
    "AWS::DocDB::DBInstance": ("AvailabilityZone", "DBClusterIdentifier", "DBInstanceIdentifier"),
    "AWS::DocDB::DBSubnetGroup": ("DBSubnetGroupName",),
    "AWS::DocDB::DBClusterParameterGroup": ("Description", "Family", "Name"),
    "AWS::DynamoDB::Table": ("TableName", "ImportSourceSpecification"),
    "AWS::StepFunctions::StateMachine": ("StateMachineName", "StateMachineType"),
    "AWS::AppSync::DataSource": ("ApiId", "Name"),
    "AWS::AppSync::Resolver": ("ApiId", "TypeName", "FieldName"),
    # Every GraphQLSchema property is "Update requires: No interruption".
    "AWS::AppSync::GraphQLSchema": (),
    "AWS::Cognito::UserPoolGroup": ("GroupName", "UserPoolId"),
    "AWS::Cognito::UserPoolResourceServer": ("Identifier", "UserPoolId"),
    "AWS::Cognito::UserPoolDomain": ("Domain", "UserPoolId"),
    "AWS::Cognito::ManagedLoginBranding": ("ClientId", "UserPoolId"),
    "AWS::Cognito::CIMDPolicy": ("UserPoolId",),
    "AWS::Scheduler::ScheduleGroup": ("Name",),
    "AWS::IoT::Thing": ("ThingName",),
    "AWS::IoT::Certificate": (
        "CACertificatePem", "CertificateMode", "CertificatePem", "CertificateSigningRequest",
    ),
    "AWS::IoT::ThingPrincipalAttachment": ("Principal", "ThingName", "ThingPrincipalType"),
    "AWS::IoT::PolicyPrincipalAttachment": ("PolicyName", "Principal"),
    "AWS::IoT::ThingGroup": ("ThingGroupName", "ParentGroupName"),
    "AWS::IoT::ThingType": ("ThingTypeName",),
    "AWS::IoT::DomainConfiguration": (
        "DomainConfigurationName", "DomainName", "ServiceType",
        "ValidationCertificateArn", "ServerCertificateArns",
    ),
    "AWS::Backup::BackupVault": ("BackupVaultName", "EncryptionKeyArn"),
    "AWS::Location::Tracker": ("TrackerName", "KmsKeyId"),
    "AWS::BedrockAgentCore::Runtime": ("AgentRuntimeName",),
    "AWS::BedrockAgentCore::CodeInterpreterCustom": (
        "Certificates", "Description", "ExecutionRoleArn", "Name", "NetworkConfiguration",
    ),
    "AWS::S3::MultiRegionAccessPoint": ("Name", "PublicAccessBlockConfiguration", "Regions"),
    "AWS::S3::AccessPoint": ("Bucket", "BucketAccountId", "Name", "VpcConfiguration"),
    "AWS::S3ObjectLambda::AccessPoint": ("Name",),
    "AWS::AutoScaling::LaunchConfiguration": (
        "AssociatePublicIpAddress", "BlockDeviceMappings", "ClassicLinkVPCId",
        "ClassicLinkVPCSecurityGroups", "EbsOptimized", "IamInstanceProfile", "ImageId",
        "InstanceId", "InstanceMonitoring", "InstanceType", "KernelId", "KeyName",
        "LaunchConfigurationName", "MetadataOptions", "PlacementTenancy", "RamDiskId",
        "SecurityGroups", "SpotPrice", "UserData",
    ),
    "AWS::AutoScaling::LifecycleHook": ("AutoScalingGroupName", "LifecycleHookName"),
    "AWS::IAM::InstanceProfile": ("InstanceProfileName", "Path"),
    "AWS::IAM::Role": ("RoleName", "Path"),
    "AWS::IAM::User": ("UserName",),
    "AWS::IAM::ManagedPolicy": ("ManagedPolicyName", "Description", "Path"),
    "AWS::ECR::Repository": ("RepositoryName", "EncryptionConfiguration"),
    "AWS::ECR::RepositoryCreationTemplate": ("Prefix",),
    "AWS::ECR::PullThroughCacheRule": (
        "CredentialArn", "CustomRoleArn", "EcrRepositoryPrefix", "UpstreamRegistry",
        "UpstreamRegistryUrl", "UpstreamRepositoryPrefix",
    ),
    "AWS::IoT::ProvisioningTemplate": ("TemplateName", "TemplateType"),
    "AWS::IoT::JobTemplate": (
        "JobTemplateId", "JobArn", "Description", "Document", "DocumentSource",
        "TimeoutConfig", "JobExecutionsRolloutConfig", "AbortConfig", "PresignedUrlConfig",
        "DestinationPackageVersions", "JobExecutionsRetryConfig", "MaintenanceWindows", "Tags",
    ),
    "AWS::ElasticLoadBalancingV2::LoadBalancer": ("Name", "Scheme", "Type"),
    "AWS::ElasticLoadBalancingV2::TargetGroup": (
        "Name", "Port", "Protocol", "ProtocolVersion", "TargetType", "VpcId",
        "IpAddressType",
    ),
    "AWS::WAFv2::WebACL": ("Name", "Scope"),
    "AWS::WAFv2::IPSet": ("Name", "Scope"),
    "AWS::CertificateManager::Certificate": _ACM_REPLACEMENT_PROPERTIES,
    "AWS::CloudFront::Function": ("Name",),
    "AWS::CodeDeploy::Application": ("ApplicationName", "ComputePlatform"),
    "AWS::CodeDeploy::DeploymentGroup": ("ApplicationName", "DeploymentGroupName"),
    "AWS::SSM::Parameter": ("Name",),
    "AWS::SES::ConfigurationSet": ("Name",),
    "AWS::SES::ConfigurationSetEventDestination": ("ConfigurationSetName",),
    "AWS::SQS::Queue": ("QueueName", "FifoQueue"),
    "AWS::SNS::Topic": ("TopicName", "FifoTopic"),
    "AWS::Signer::SigningProfile": ("ProfileName", "PlatformId", "SignatureValidityPeriod"),
    "AWS::Signer::ProfilePermission": (
        "ProfileName", "Action", "Principal", "StatementId", "ProfileVersion",
    ),
    "AWS::Cognito::UserPool": (),
    "AWS::Lambda::Function": (
        "FunctionName", "PackageType", "TenancyConfig",
    ),
    "AWS::Lambda::LayerVersion": (
        "LayerName", "Content", "CompatibleRuntimes", "CompatibleArchitectures",
        "Description", "LicenseInfo",
    ),
    "AWS::ElastiCache::SubnetGroup": ("CacheSubnetGroupName",),
    "AWS::ElastiCache::ParameterGroup": ("CacheParameterGroupFamily",),
    "AWS::RDS::DBSubnetGroup": ("DBSubnetGroupName",),
    "AWS::RDS::DBParameterGroup": ("DBParameterGroupName", "Description", "Family"),
    "AWS::RDS::DBClusterParameterGroup": ("DBClusterParameterGroupName", "Description", "Family"),
    "AWS::SecretsManager::SecretTargetAttachment": ("SecretId",),
    "AWS::SecretsManager::RotationSchedule": ("SecretId",),
    "AWS::ElastiCache::CacheCluster": (
        "Port", "SnapshotArns", "SnapshotName", "CacheSubnetGroupName", "ClusterName",
        "Engine", "NetworkType",
    ),
    "AWS::ElastiCache::ReplicationGroup": (
        "AtRestEncryptionEnabled", "CacheSubnetGroupName", "DataTieringEnabled",
        "GlobalReplicationGroupId", "KmsKeyId", "NetworkType", "Port",
        "PreferredCacheClusterAZs", "ReplicationGroupId", "SnapshotArns", "SnapshotName",
    ),
    "AWS::ElastiCache::User": ("UserId", "UserName"),
    "AWS::ElastiCache::UserGroup": ("UserGroupId",),
    "AWS::RDS::DBCluster": _RDS_DB_CLUSTER_CREATE_ONLY,
    "AWS::RDS::DBInstance": _RDS_DB_INSTANCE_CREATE_ONLY,
    # Table, Partition and Connection replace on nested members
    # (TableInput.Name, PartitionInput.Values, ConnectionInput.Name).
    "AWS::Athena::WorkGroup": ("Name",),
    # BudgetName sits inside Budget: the update handler replaces on a new name.
    "AWS::Budgets::Budget": ("NotificationsWithSubscribers",),
    "AWS::Glue::Database": ("DatabaseName",),
    "AWS::Glue::Crawler": ("Name",),
    "AWS::Glue::Job": ("Name",),
    "AWS::Glue::Trigger": ("Name", "WorkflowName", "Type"),
    "AWS::ApiGatewayV2::DomainName": ("DomainName",),
    "AWS::ApiGatewayV2::ApiMapping": ("DomainName",),
    "AWS::EFS::FileSystem": ("AvailabilityZoneName", "Encrypted", "KmsKeyId", "PerformanceMode"),
    "AWS::EFS::MountTarget": (
        "FileSystemId", "IpAddress", "IpAddressType", "Ipv6Address", "SubnetId",
    ),
    "AWS::EFS::AccessPoint": ("ClientToken", "FileSystemId", "PosixUser", "RootDirectory"),
    "AWS::Kinesis::ResourcePolicy": ("ResourceArn",),
    "AWS::KinesisAnalyticsV2::Application": ("ApplicationName", "ApplicationMode"),
    "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption": ("ApplicationName",),
    "AWS::Logs::LogStream": ("LogGroupName", "LogStreamName"),
}


_CONDITIONALLY_REPLACING_PROPERTIES: dict[str, tuple[str, ...]] = {
    "AWS::DynamoDB::Table": ("KeySchema",),
    "AWS::Lambda::Function": ("DurableConfig",),
    "AWS::RDS::DBCluster": _RDS_DB_CLUSTER_CONDITIONAL,
    "AWS::RDS::DBInstance": _RDS_DB_INSTANCE_CONDITIONAL,
    "AWS::ElastiCache::CacheCluster": ("NumCacheNodes",),
    "AWS::ElastiCache::ReplicationGroup": ("AuthToken", "NodeGroupConfiguration", "NumNodeGroups"),
}


# ---------------------------------------------------------------------------
# AWS::ApplicationAutoScaling::ScalableTarget / ScalingPolicy
# ---------------------------------------------------------------------------

def _aas_call(fn, payload):
    status, _headers, body = fn(payload)
    data = json.loads(body) if body else {}
    if status >= 400:
        code = "NotFound" if data.get("__type") == "ObjectNotFoundException" else "InvalidRequest"
        message = data.get("Message") or data.get("message", "")
        raise ValueError(f'Resource handler returned message: "{_sdk_error(message, "ApplicationAutoScaling", status)}" '
                         f"(RequestToken: {new_uuid()}, HandlerErrorCode: {code})")
    return data


def _aas_target_payload(props):
    payload = {k: props[k] for k in ("ServiceNamespace", "ResourceId", "ScalableDimension", "MinCapacity",
                                     "MaxCapacity", "RoleARN", "SuspendedState") if k in props}
    for k in ("MinCapacity", "MaxCapacity"):
        if k in payload:
            payload[k] = int(payload[k])
    for k, v in (payload.get("SuspendedState") or {}).items():
        payload["SuspendedState"][k] = v if isinstance(v, bool) else str(v).lower() == "true"
    return payload


def _aas_target_create(logical_id, props, stack_name):
    physical_id = f"{props.get('ResourceId')}|{props.get('ScalableDimension')}|{props.get('ServiceNamespace')}"
    if _aas._targets.get(_aas._key(props.get("ServiceNamespace"), props.get("ResourceId"), props.get("ScalableDimension"))):
        raise ValueError("Resource handler returned message: \"Resource of type 'AWS::ApplicationAutoScaling::ScalableTarget' "
                         f"with identifier '{physical_id}' already exists.\" (RequestToken: {new_uuid()}, HandlerErrorCode: AlreadyExists)")
    payload = _aas_target_payload(props)
    if props.get("Tags"):
        payload["Tags"] = {t["Key"]: t["Value"] for t in props["Tags"]}
    _aas_call(_aas.register_scalable_target, payload)
    return f"{props['ResourceId']}|{props['ScalableDimension']}|{props['ServiceNamespace']}", {}


def _aas_target_update(physical_id, old_props, new_props, stack_name):
    _aas_call(_aas.register_scalable_target, _aas_target_payload(new_props))
    return physical_id, {}


def _aas_target_delete(physical_id, props):
    resource_id, dimension, namespace = physical_id.split("|")
    _aas.deregister_scalable_target({"ServiceNamespace": namespace, "ResourceId": resource_id,
                                     "ScalableDimension": dimension})


def _aas_policy_payload(props):
    if props.get("ScalingTargetId"):
        resource_id, dimension, namespace = props["ScalingTargetId"].split("|")
    else:
        resource_id, dimension, namespace = props.get("ResourceId"), props.get("ScalableDimension"), props.get("ServiceNamespace")
    payload = {"PolicyName": props.get("PolicyName"), "PolicyType": props.get("PolicyType"),
               "ServiceNamespace": namespace, "ResourceId": resource_id, "ScalableDimension": dimension}
    for k in ("StepScalingPolicyConfiguration", "TargetTrackingScalingPolicyConfiguration",
              "PredictiveScalingPolicyConfiguration"):
        if k in props:
            payload[k] = props[k]
    return payload


def _aas_policy_create(logical_id, props, stack_name):
    arn = _aas_call(_aas.put_scaling_policy, _aas_policy_payload(props))["PolicyARN"]
    return arn, {"Arn": arn}


def _aas_policy_update(physical_id, old_props, new_props, stack_name):
    return _aas_policy_create(physical_id, new_props, stack_name)


def _aas_policy_delete(physical_id, props):
    payload = _aas_policy_payload(props)
    payload.pop("PolicyType")
    _aas.delete_scaling_policy(payload)


def _property_recreation(resource_type: str, name: str) -> str:
    """Classify a changed property for DescribeChangeSet, not update execution."""
    replacing = _REPLACING_PROPERTIES.get(resource_type)
    if replacing is None:
        return "Conditionally"
    if name in replacing:
        return "Always"
    if name in _CONDITIONALLY_REPLACING_PROPERTIES.get(resource_type, ()):
        return "Conditionally"
    return "Never"


def _replacing_change(resource_type, old_props, new_props) -> bool:
    """Whether a changed property is one DescribeChangeSet reports as Always."""
    return any(_property_recreation(resource_type, name) == "Always"
               for name in old_props.keys() | new_props.keys()
               if old_props.get(name) != new_props.get(name))


_RESOURCE_HANDLERS = {
    "AWS::ApplicationAutoScaling::ScalableTarget": {
        "create": _aas_target_create,
        "update": _aas_target_update,
        "delete": _aas_target_delete,
    },
    "AWS::ApplicationAutoScaling::ScalingPolicy": {
        "create": _aas_policy_create,
        "update": _aas_policy_update,
        "delete": _aas_policy_delete,
    },
    "AWS::OpenSearchService::Domain": {
        "create": _opensearch_domain_create,
        "update": _opensearch_domain_update,
        "update_with_logical_id": True,
        "delete": _opensearch_domain_delete,
    },
    "AWS::S3::Bucket": {
        "create": _s3_create, "update": _s3_update, "delete": _s3_delete, "import": _s3_import,
    },
    "AWS::S3::MultiRegionAccessPoint": {
        "create": _s3_mrap_create,
        "delete": _s3_mrap_delete,
    },
    "AWS::S3::AccessPoint": {
        "create": _s3_access_point_create,
        "update": _s3_access_point_update,
        "delete": _s3_access_point_delete,
    },
    "AWS::S3ObjectLambda::AccessPoint": {
        "create": _object_lambda_create,
        "update": _object_lambda_update,
        "delete": _object_lambda_delete,
    },
    "AWS::S3ObjectLambda::AccessPointPolicy": {
        "create": _object_lambda_policy_create,
        "update": _object_lambda_policy_update,
        "delete": _object_lambda_policy_delete,
    },
    "AWS::S3::BucketPolicy": {
        "create": _s3_bucket_policy_create,
        "update": _s3_bucket_policy_update,
        "delete": _s3_bucket_policy_delete,
    },
    "AWS::ElastiCache::SubnetGroup": {
        "create": _ec_subnet_group_create,
        "update": _ec_subnet_group_update,
        "update_with_logical_id": True,
        "delete": _ec_subnet_group_delete,
    },
    "AWS::ElastiCache::ParameterGroup": {
        "create": _ec_parameter_group_create,
        "update": _ec_parameter_group_update,
        "update_with_logical_id": True,
        "delete": _ec_parameter_group_delete,
    },
    "AWS::ElastiCache::CacheCluster": {
        "create": _ec_cluster_create,
        "update": _ec_cluster_update,
        "update_with_logical_id": True,
        "delete": _ec_cluster_delete,
    },
    "AWS::ElastiCache::ReplicationGroup": {
        "create": _ec_rg_create,
        "update": _ec_rg_update,
        "update_with_logical_id": True,
        "delete": _ec_rg_delete,
    },
    "AWS::ElastiCache::User": {
        "create": _ec_user_create,
        "update": _ec_user_update,
        "update_with_logical_id": True,
        "delete": _ec_user_delete,
    },
    "AWS::ElastiCache::UserGroup": {
        "create": _ec_user_group_create,
        "update": _ec_user_group_update,
        "update_with_logical_id": True,
        "delete": _ec_user_group_delete,
    },
    "AWS::Athena::WorkGroup": {
        "create": _athena_workgroup_create,
        "update": _athena_workgroup_update,
        "update_with_logical_id": True,
        "delete": _athena_workgroup_delete,
    },
    "AWS::Budgets::Budget": {
        "create": _budget_create,
        "update": _budget_update,
        "update_with_logical_id": True,
        "delete": _budget_delete,
    },
    "AWS::Glue::Database": {
        "create": _glue_database_create,
        "update": _glue_database_update,
        "update_with_logical_id": True,
        "delete": _glue_database_delete,
    },
    "AWS::Glue::Table": {
        "create": _glue_table_create,
        "update": _glue_table_update,
        "update_with_logical_id": True,
        "delete": _glue_table_delete,
    },
    "AWS::Glue::Partition": {
        "create": _glue_partition_create,
        "update": _glue_partition_update,
        "update_with_logical_id": True,
        "delete": _glue_partition_delete,
    },
    "AWS::Glue::Connection": {
        "create": _glue_connection_create,
        "update": _glue_connection_update,
        "update_with_logical_id": True,
        "delete": _glue_connection_delete,
    },
    "AWS::Glue::Crawler": {
        "create": _glue_crawler_create,
        "update": _glue_crawler_update,
        "update_with_logical_id": True,
        "delete": _glue_crawler_delete,
    },
    "AWS::Glue::Job": {
        "create": _glue_job_create,
        "update": _glue_job_update,
        "update_with_logical_id": True,
        "delete": _glue_job_delete,
    },
    "AWS::Glue::Trigger": {
        "create": _glue_trigger_create,
        "update": _glue_trigger_update,
        "update_with_logical_id": True,
        "delete": _glue_trigger_delete,
    },
    "AWS::S3Tables::TableBucket": {
        "create": _s3tables_bucket_create,
        "update": _s3tables_bucket_update,
        "update_with_logical_id": True,
        "delete": _s3tables_bucket_delete,
    },
    "AWS::S3Tables::Namespace": {"create": _s3tables_namespace_create, "delete": _s3tables_namespace_delete},
    "AWS::S3Tables::Table": {
        "create": _s3tables_table_create,
        "update": _s3tables_table_update,
        "delete": _s3tables_table_delete,
    },
    "AWS::SQS::Queue": {
        "create": _sqs_create,
        "update": _sqs_update,
        "update_with_logical_id": True,
        "delete": _sqs_delete,
        "import": _sqs_import,
    },
    "AWS::SNS::Topic": {
        "create": _sns_create,
        "update": _sns_update,
        "update_with_logical_id": True,
        "delete": _sns_delete,
        "import": _sns_import,
    },
    "AWS::SNS::Subscription": {
        "create": _sns_sub_create,
        "update": _sns_sub_update,
        "update_with_logical_id": True,
        "delete": _sns_sub_delete,
    },
    "AWS::DynamoDB::Table": {
        "create": _ddb_create,
        "update": _ddb_update,
        "update_with_logical_id": True,
        "delete": _ddb_delete,
        "import": _ddb_import,
    },
    # CDK TableV2 emits AWS::DynamoDB::GlobalTable, even for single-region
    # tables. The schema differs from Table (no ProvisionedThroughput; capacity
    # comes from WriteProvisionedThroughputSettings; Replicas is required and
    # ignored locally), so it gets a dedicated provisioner that translates
    # before delegating to the Table engine.
    "AWS::DynamoDB::GlobalTable": {"create": _ddb_global_table_create, "update": _ddb_global_table_update, "delete": _ddb_global_table_delete},
    "AWS::Lambda::Function": {
        "create": _lambda_create,
        "update": _lambda_update,
        "update_with_logical_id": True,
        "delete": _lambda_delete,
        "import": _lambda_import,
    },
    "AWS::Lambda::Url": {
        "create": _lambda_url_create,
        "update": _lambda_url_update,
        "delete": _lambda_url_delete,
    },
    "AWS::IAM::Role": {
        "create": _iam_role_create,
        "update": _iam_role_update,
        "update_with_logical_id": True,
        "delete": _iam_role_delete,
        "import": _iam_role_import,
    },
    "AWS::IAM::User": {
        "create": _iam_user_create,
        "update": _iam_user_update,
        "update_with_logical_id": True,
        "delete": _iam_user_delete,
    },
    "AWS::IAM::Policy": {
        "create": _iam_policy_create,
        "update": _iam_policy_update,
        "update_with_logical_id": True,
        "delete": _iam_policy_delete,
    },
    "AWS::IAM::InstanceProfile": {
        "create": _iam_ip_create,
        "update": _iam_ip_update,
        "update_with_logical_id": True,
        "delete": _iam_ip_delete,
    },
    "AWS::SSM::Parameter": {
        "create": _ssm_create, "update": _ssm_update, "update_with_logical_id": True,
        "delete": _ssm_delete, "import": _ssm_import,
    },
    "AWS::AppConfig::Application": {
        "create": _appconfig_application_create,
        "update": _appconfig_application_update,
        "update_with_logical_id": True,
        "delete": _appconfig_application_delete,
    },
    "AWS::AppConfig::Environment": {
        "create": _appconfig_environment_create,
        "update": _appconfig_environment_update,
        "update_with_logical_id": True,
        "delete": _appconfig_environment_delete,
    },
    "AWS::AppConfig::ConfigurationProfile": {
        "create": _appconfig_configuration_profile_create,
        "update": _appconfig_configuration_profile_update,
        "update_with_logical_id": True,
        "delete": _appconfig_configuration_profile_delete,
    },
    "AWS::AppConfig::HostedConfigurationVersion": {
        "create": _appconfig_hosted_version_create,
        "delete": _appconfig_hosted_version_delete,
    },
    "AWS::AppConfig::DeploymentStrategy": {
        "create": _appconfig_deployment_strategy_create,
        "update": _appconfig_deployment_strategy_update,
        "update_with_logical_id": True,
        "delete": _appconfig_deployment_strategy_delete,
    },
    "AWS::AppConfig::Deployment": {
        "create": _appconfig_deployment_create,
        # A deleted deployment stays in ListDeployments, and its number stays taken.
        "delete": _cfn_noop_delete,
    },
    "AWS::Logs::LogGroup": {
        "create": _cwlogs_create,
        "update": _cwlogs_update,
        "update_with_logical_id": True,
        "delete": _cwlogs_delete,
        "import": _cwlogs_import,
    },
    "AWS::Logs::LogStream": {
        "create": _cwlogs_stream_create,
        "update": _cwlogs_stream_update,
        "update_with_logical_id": True,
        "delete": _cwlogs_stream_delete,
    },
    "AWS::KinesisAnalyticsV2::Application": {
        "create": _kda_application_create,
        "update": _kda_application_update,
        "update_with_logical_id": True,
        "delete": _kda_application_delete,
    },
    "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption": {
        "create": _kda_logging_option_create,
        "update": _kda_logging_option_update,
        "update_with_logical_id": True,
        "delete": _kda_logging_option_delete,
    },
    "AWS::Logs::ResourcePolicy": {
        "create": _cwlogs_resource_policy_create,
        "update": _cwlogs_resource_policy_update,
        "delete": _cwlogs_resource_policy_delete,
    },
    "AWS::Logs::SubscriptionFilter": {
        "create": _cwlogs_subfilter_create,
        "update": _cwlogs_subfilter_update,
        "update_with_logical_id": True,
        "delete": _cwlogs_subfilter_delete,
    },
    "AWS::Logs::MetricFilter": {
        "create": _cwlogs_metric_filter_create,
        "update": _cwlogs_metric_filter_update,
        "update_with_logical_id": True,
        "delete": _cwlogs_metric_filter_delete,
    },
    "AWS::Events::EventBus": {"create": _eb_event_bus_create, "update": _eb_event_bus_update, "delete": _eb_event_bus_delete},
    "AWS::Events::Archive": {"create": _eb_archive_create, "update": _eb_archive_update, "delete": _eb_archive_delete},
    "AWS::Kinesis::Stream": {"create": _kinesis_stream_create, "update": _kinesis_stream_update, "delete": _kinesis_stream_delete},
    "AWS::Kinesis::ResourcePolicy": {
        "create": _kinesis_resource_policy_create,
        "update": _kinesis_resource_policy_update,
        "delete": _kinesis_resource_policy_delete,
    },
    "AWS::Events::Rule": {
        "create": _eb_rule_create,
        "update": _eb_rule_update,
        "update_with_logical_id": True,
        "delete": _eb_rule_delete,
    },
    "AWS::KinesisFirehose::DeliveryStream": {
        "create": _firehose_delivery_stream_create,
        "update": _firehose_delivery_stream_update,
        "delete": _firehose_delivery_stream_delete,
    },
    "AWS::Lambda::Permission": {
        "create": _lambda_permission_create,
        "update": _lambda_permission_update,
        "update_with_logical_id": True,
        "delete": _lambda_permission_delete,
        "delete_with_logical_id": True,
    },
    "AWS::Lambda::Version": {
        "create": _lambda_version_create,
        "update": _lambda_version_update,
        "update_with_logical_id": True,
        "delete": _lambda_version_delete,
    },
    "AWS::CloudFormation::WaitCondition": {"create": _cfn_wait_condition_create, "update": _cfn_wait_condition_update},
    "AWS::CloudFormation::WaitConditionHandle": {"create": _cfn_wait_condition_handle_create, "delete": _cfn_wait_condition_handle_delete},
    "AWS::CloudFormation::StackSet": {
        "create": _stack_set_create, "update": _stack_set_update, "delete": _stack_set_delete,
    },
    "AWS::CloudFormation::Stack": {
        "create": _cfn_nested_stack_create,
        "update": _cfn_nested_stack_update,
        "delete": _cfn_nested_stack_delete,
    },
    # The "create" entry is load-bearing: without it, _provision_resource would
    # hit the generic "AWS::CloudFormation::*" no-op branch. Update and delete
    # are intentionally absent — they route through the explicit if-branches in
    # _update_resource/_delete_resource so stack_name and logical_id reach the handler.
    "AWS::CloudFormation::CustomResource": {"create": _custom_resource_create},
    "AWS::ApiGateway::RestApi": {
        "create": _apigw_rest_api_create,
        "update": _apigw_rest_api_update,
        "update_with_logical_id": True,
        "delete": _apigw_rest_api_delete,
        "import": _apigw_rest_api_import,
    },
    "AWS::ApiGateway::Resource": {
        "create": _apigw_resource_create,
        "update": _apigw_resource_update,
        "delete": _apigw_resource_delete,
    },
    "AWS::ApiGateway::Method": {
        "create": _apigw_method_create,
        "update": _apigw_method_update,
        "delete": _apigw_method_delete,
    },
    "AWS::ApiGateway::Model": {
        "create": _apigw_model_create,
        "update": _apigw_model_update,
        "delete": _apigw_model_delete,
    },
    "AWS::ApiGateway::Authorizer": {
        "create": _apigw_authorizer_create,
        "update": _apigw_authorizer_update,
        "update_with_logical_id": True,
        "delete": _apigw_authorizer_delete,
    },
    "AWS::ApiGateway::Deployment": {
        "create": _apigw_deployment_create,
        "update": _apigw_deployment_update,
        "delete": _apigw_deployment_delete,
    },
    "AWS::ApiGateway::Stage": {
        "create": _apigw_stage_create,
        "update": _apigw_stage_update,
        "delete": _apigw_stage_delete,
        "import": _apigw_stage_import,
    },
    "AWS::ApiGateway::ApiKey": {
        "create": _apigw_api_key_create,
        "update": _apigw_api_key_update,
        "delete": _apigw_api_key_delete,
    },
    "AWS::ApiGateway::UsagePlan": {
        "create": _apigw_usage_plan_create,
        "update": _apigw_usage_plan_update,
        "delete": _apigw_usage_plan_delete,
    },
    "AWS::ApiGateway::UsagePlanKey": {
        "create": _apigw_usage_plan_key_create,
        "delete": _apigw_usage_plan_key_delete,
    },
    "AWS::ApiGateway::BasePathMapping": {
        "create": _apigw_base_path_mapping_create,
        "update": _apigw_base_path_mapping_update,
        "delete": _apigw_base_path_mapping_delete,
    },
    "AWS::ApiGateway::Account": {
        "create": _apigw_account_create,
        "update": _apigw_account_update,
        "update_with_logical_id": True,
        "delete": _apigw_account_delete,
    },
    "AWS::ApiGateway::DomainName": {
        "create": _apigw_domain_name_create,
        "update": _apigw_domain_name_update,
        "delete": _apigw_domain_name_delete,
    },
    "AWS::ApiGateway::GatewayResponse": {
        "create": _apigw_gateway_response_create,
        "update": _apigw_gateway_response_update,
        "delete": _apigw_gateway_response_delete,
    },
    "AWS::ApiGateway::DocumentationPart": {
        "create": _apigw_documentation_part_create,
        "update": _apigw_documentation_part_update,
        "delete": _apigw_documentation_part_delete,
    },
    "AWS::ApiGateway::RequestValidator": {
        "create": _apigw_request_validator_create,
        "update": _apigw_request_validator_update,
        "delete": _apigw_request_validator_delete,
    },
    "AWS::ApiGateway::DocumentationVersion": {
        "create": _apigw_documentation_version_create,
        "update": _apigw_documentation_version_update,
        "delete": _apigw_documentation_version_delete,
    },
    "AWS::Lambda::EventSourceMapping": {"create": _lambda_esm_create, "update": _lambda_esm_update, "delete": _lambda_esm_delete},
    "AWS::Lambda::EventInvokeConfig": {
        "create": _lambda_event_invoke_config_create,
        "update": _lambda_event_invoke_config_update,
        "delete": _lambda_event_invoke_config_delete,
    },
    "AWS::Pipes::Pipe": {
        "create": _pipes_pipe_create,
        "update": _pipes_pipe_update,
        "update_with_logical_id": True,
        "delete": _pipes_pipe_delete,
    },
    "AWS::Lambda::Alias": {
        "create": _lambda_alias_create,
        "update": _lambda_alias_update,
        "update_with_logical_id": True,
        "delete": _lambda_alias_delete,
    },
    "AWS::SQS::QueuePolicy": {
        "create": _sqs_queue_policy_create,
        "update": _sqs_queue_policy_update,
        "delete": _sqs_queue_policy_delete,
    },
    "AWS::SNS::TopicPolicy": {
        "create": _sns_topic_policy_create,
        "update": _sns_topic_policy_update,
        "delete": _sns_topic_policy_delete,
    },
    "AWS::AppSync::GraphQLApi": {
        "create": _appsync_api_create,
        "update": _appsync_api_update,
        "update_with_logical_id": True,
        "delete": _appsync_api_delete,
    },
    "AWS::AppSync::DataSource": {"create": _appsync_ds_create, "delete": _appsync_ds_delete},
    "AWS::AppSync::FunctionConfiguration": {
        "create": _appsync_function_create,
        "update": _appsync_function_update,
        "delete": _appsync_function_delete,
    },
    "AWS::AppSync::Resolver": {"create": _appsync_resolver_create, "delete": _appsync_resolver_delete},
    "AWS::AppSync::GraphQLSchema": {"create": _appsync_schema_create, "delete": _appsync_schema_delete},
    "AWS::AppSync::ApiKey": {
        "create": _appsync_apikey_create,
        "update": _appsync_apikey_update,
        "update_with_logical_id": True,
        "delete": _appsync_apikey_delete,
    },
    "AWS::SecretsManager::Secret": {
        "create": _sm_secret_create,
        "update": _sm_secret_update,
        "update_with_logical_id": True,
        "delete": _sm_secret_delete,
    },
    "AWS::Cognito::UserPool": {
        "create": _cognito_user_pool_create,
        "update": _cognito_user_pool_update,
        "update_with_logical_id": True,
        "delete": _cognito_user_pool_delete,
        "import": _cognito_user_pool_import,
    },
    "AWS::Cognito::UserPoolClient": {
        "create": _cognito_user_pool_client_create,
        "update": _cognito_user_pool_client_update,
        "update_with_logical_id": True,
        "delete": _cognito_user_pool_client_delete,
        "import": _cognito_user_pool_client_import,
    },
    "AWS::Cognito::UserPoolResourceServer": {
        "create": _cognito_user_pool_resource_server_create,
        "update": _cognito_user_pool_resource_server_update,
        "update_with_logical_id": True,
        "delete": _cognito_user_pool_resource_server_delete,
        "import": _cognito_user_pool_resource_server_import,
    },
    "AWS::Cognito::UserPoolGroup": {
        "create": _cognito_user_pool_group_create,
        "update": _cognito_user_pool_group_update,
        "update_with_logical_id": True,
        "delete": _cognito_user_pool_group_delete,
        "import": _cognito_user_pool_group_import,
    },
    "AWS::Cognito::IdentityPool": {
        "create": _cognito_identity_pool_create,
        "update": _cognito_identity_pool_update,
        "update_with_logical_id": True,
        "delete": _cognito_identity_pool_delete,
        "import": _cognito_identity_pool_import,
    },
    "AWS::Cognito::UserPoolDomain": {
        "create": _cognito_user_pool_domain_create,
        "update": _cognito_user_pool_domain_update,
        "delete": _cognito_user_pool_domain_delete,
    },
    "AWS::Cognito::ManagedLoginBranding": {
        "create": _cognito_managed_login_branding_create,
        "update": _cognito_managed_login_branding_update,
        "delete": _cognito_managed_login_branding_delete,
    },
    "AWS::Cognito::CIMDPolicy": {
        "create": _cognito_cimd_policy_create,
        "update": _cognito_cimd_policy_update,
        "delete": _cognito_cimd_policy_delete,
    },
    "AWS::ECR::Repository": {
        "create": _ecr_repo_create,
        "update": _ecr_repo_update,
        "update_with_logical_id": True,
        "delete": _ecr_repo_delete,
    },
    "AWS::ECR::PullThroughCacheRule": {
        "create": _ecr_ptc_rule_create,
        "delete": _ecr_ptc_rule_delete,
    },
    "AWS::ECR::RepositoryCreationTemplate": {
        "create": _ecr_rct_create,
        "update": _ecr_rct_update,
        "delete": _ecr_rct_delete,
    },
    "AWS::ECR::RegistryPolicy": {
        "create": _ecr_registry_policy_create,
        "update": _ecr_registry_policy_update,
        "delete": _ecr_registry_policy_delete,
    },
    "AWS::CertificateManager::Certificate": {
        "create": _acm_certificate_create,
        "update": _acm_certificate_update,
        "update_with_logical_id": True,
        "delete": _acm_certificate_delete,
    },
    "AWS::ElasticLoadBalancingV2::TargetGroup": {
        "create": _elbv2_target_group_create,
        "update": _elbv2_target_group_update,
        "update_with_logical_id": True,
        "delete": _elbv2_target_group_delete,
    },
    "AWS::ElasticLoadBalancingV2::ListenerRule": {
        "create": _elbv2_listener_rule_create,
        "update": _elbv2_listener_rule_update,
        "update_with_logical_id": True,
        "delete": _elbv2_listener_rule_delete,
    },
    "AWS::CodeBuild::Project": {"create": _codebuild_project_create, "update": _codebuild_project_update, "delete": _codebuild_project_delete},
    "AWS::CodeDeploy::Application": {"create": _codedeploy_application_create,
                                     "update": _codedeploy_application_update,
                                     "delete": _codedeploy_application_delete},
    "AWS::CodeDeploy::DeploymentGroup": {"create": _codedeploy_group_create, "update": _codedeploy_group_update,
                                         "delete": _codedeploy_group_delete},
    "AWS::IAM::ManagedPolicy": {
        "create": _iam_managed_policy_create,
        "update": _iam_managed_policy_update,
        "update_with_logical_id": True,
        "delete": _iam_managed_policy_delete,
    },
    "AWS::KMS::Key": {
        "create": _kms_key_create,
        "update": _kms_key_update,
        "delete": _kms_key_delete,
        "import": _kms_key_import,
    },
    "AWS::KMS::Alias": {
        "create": _kms_alias_create,
        "update": _kms_alias_update,
        "update_with_logical_id": True,
        "delete": _kms_alias_delete,
        "import": _kms_alias_import,
    },
    "AWS::EC2::VPC": {
        "create": _ec2_vpc_create,
        "update": _ec2_vpc_update,
        "update_with_logical_id": True,
        "delete": _ec2_vpc_delete,
    },
    "AWS::EC2::VPCEndpoint": {
        "create": _ec2_vpc_endpoint_create,
        "update": _ec2_vpc_endpoint_update,
        "delete": _ec2_vpc_endpoint_delete,
    },
    "AWS::EC2::Subnet": {
        "create": _ec2_subnet_create,
        "update": _ec2_subnet_update,
        "update_with_logical_id": True,
        "delete": _ec2_subnet_delete,
    },
    "AWS::EC2::SecurityGroup": {
        "create": _ec2_sg_create,
        "update": _ec2_sg_update,
        "update_with_logical_id": True,
        "delete": _ec2_sg_delete,
    },
    "AWS::EC2::SecurityGroupIngress": {
        "create": _ec2_sg_ingress_create,
        "update": _ec2_sg_ingress_update,
        "delete": _ec2_sg_ingress_delete,
    },
    "AWS::EC2::SecurityGroupEgress": {
        "create": _ec2_sg_egress_create,
        "update": _ec2_sg_egress_update,
        "delete": _ec2_sg_egress_delete,
    },
    "AWS::EC2::InternetGateway": {
        "create": _ec2_igw_create,
        "update": _ec2_igw_update,
        "update_with_logical_id": True,
        "delete": _ec2_igw_delete,
    },
    "AWS::EC2::VPCGatewayAttachment": {
        "create": _ec2_vpc_gw_attach_create,
        "update": _ec2_vpc_gw_attach_update,
        "update_with_logical_id": True,
        "delete": _ec2_vpc_gw_attach_delete,
    },
    "AWS::EC2::RouteTable": {
        "create": _ec2_rtb_create,
        "update": _ec2_rtb_update,
        "update_with_logical_id": True,
        "delete": _ec2_rtb_delete,
    },
    "AWS::EC2::Route": {
        "create": _ec2_route_create,
        "update": _ec2_route_update,
        "update_with_logical_id": True,
        "delete": _ec2_route_delete,
    },
    "AWS::EC2::SubnetRouteTableAssociation": {"create": _ec2_subnet_rtb_assoc_create, "delete": _ec2_subnet_rtb_assoc_delete},
    "AWS::ECS::Cluster": {
        "create": _ecs_cluster_create,
        "update": _ecs_cluster_update,
        "update_with_logical_id": True,
        "delete": _ecs_cluster_delete,
    },
    "AWS::ECS::TaskDefinition": {
        "create": _ecs_task_def_create,
        "update": _ecs_task_def_update,
        "update_with_logical_id": True,
        "delete": _ecs_task_def_delete,
    },
    "AWS::ECS::Service": {
        "create": _ecs_service_create,
        "update": _ecs_service_update,
        "delete": _ecs_service_delete,
    },
    "AWS::EFS::FileSystem": {
        "create": _efs_file_system_create,
        "update": _efs_file_system_update,
        "update_with_logical_id": True,
        "delete": _efs_file_system_delete,
    },
    "AWS::EFS::MountTarget": {
        "create": _efs_mount_target_create,
        "update": _efs_mount_target_update,
        "update_with_logical_id": True,
        "delete": _efs_mount_target_delete,
    },
    "AWS::EFS::AccessPoint": {
        "create": _efs_access_point_create,
        "update": _efs_access_point_update,
        "update_with_logical_id": True,
        "delete": _efs_access_point_delete,
    },
    "AWS::EC2::LaunchTemplate": {
        "create": _ec2_launch_template_create,
        "update": _ec2_launch_template_update,
        "update_with_logical_id": True,
        "delete": _ec2_launch_template_delete,
    },
    "AWS::ElasticLoadBalancingV2::LoadBalancer": {
        "create": _elbv2_load_balancer_create,
        "update": _elbv2_load_balancer_update,
        "update_with_logical_id": True,
        "delete": _elbv2_load_balancer_delete,
    },
    "AWS::ElasticLoadBalancingV2::Listener": {
        "create": _elbv2_listener_create,
        "update": _elbv2_listener_update,
        "update_with_logical_id": True,
        "delete": _elbv2_listener_delete,
    },
    "AWS::Lambda::LayerVersion": {"create": _lambda_layer_create, "delete": _lambda_layer_delete},
    "AWS::Lambda::LayerVersionPermission": {
        "create": _lambda_layer_version_permission_create,
        "delete": _lambda_layer_version_permission_delete,
    },
    "AWS::StepFunctions::StateMachine": {
        "create": _sfn_state_machine_create,
        "update": _sfn_state_machine_update,
        "update_with_logical_id": True,
        "delete": _sfn_state_machine_delete,
    },
    "AWS::Route53::HostedZone": {
        "create": _r53_hosted_zone_create,
        "update": _r53_hosted_zone_update,
        "update_with_logical_id": True,
        "delete": _r53_hosted_zone_delete,
    },
    "AWS::Route53::RecordSet": {"create": _r53_record_set_create, "update": _r53_record_set_update, "delete": _r53_record_set_delete},
    "AWS::ServiceDiscovery::HttpNamespace": {
        "create": _sd_namespace_create_for("HTTP"),
        "update": _sd_namespace_update_for("HTTP"),
        "update_with_logical_id": True,
        "delete": _sd_namespace_delete,
    },
    "AWS::ServiceDiscovery::PrivateDnsNamespace": {
        "create": _sd_namespace_create_for("DNS_PRIVATE"),
        "update": _sd_namespace_update_for("DNS_PRIVATE"),
        "update_with_logical_id": True,
        "delete": _sd_namespace_delete,
    },
    "AWS::ServiceDiscovery::PublicDnsNamespace": {
        "create": _sd_namespace_create_for("DNS_PUBLIC"),
        "update": _sd_namespace_update_for("DNS_PUBLIC"),
        "update_with_logical_id": True,
        "delete": _sd_namespace_delete,
    },
    "AWS::ServiceDiscovery::Service": {
        "create": _sd_service_create,
        "update": _sd_service_update,
        "update_with_logical_id": True,
        "delete": _sd_service_delete,
    },
    "AWS::ServiceDiscovery::Instance": {
        "create": _sd_instance_create,
        "update": _sd_instance_update,
        "update_with_logical_id": True,
        "delete": _sd_instance_delete,
    },
    "AWS::ApiGatewayV2::Api": {
        "create": _apigw_v2_api_create,
        "update": _apigw_v2_api_update,
        "update_with_logical_id": True,
        "delete": _apigw_v2_api_delete,
    },
    "AWS::ApiGatewayV2::Stage": {
        "create": _apigw_v2_stage_create,
        "update": _apigw_v2_stage_update,
        "update_with_logical_id": True,
        "delete": _apigw_v2_stage_delete,
    },
    "AWS::ApiGatewayV2::Integration": {
        "create": _apigw_v2_integration_create,
        "update": _apigw_v2_integration_update,
        "update_with_logical_id": True,
        "delete": _apigw_v2_integration_delete,
    },
    "AWS::ApiGatewayV2::Route": {
        "create": _apigw_v2_route_create,
        "update": _apigw_v2_route_update,
        "update_with_logical_id": True,
        "delete": _apigw_v2_route_delete,
    },
    "AWS::ApiGatewayV2::Authorizer": {"create": _apigw_v2_authorizer_create, "update": _apigw_v2_authorizer_update, "delete": _apigw_v2_authorizer_delete},
    "AWS::ApiGatewayV2::DomainName": {
        "create": _apigw_v2_domain_create,
        "update": _apigw_v2_domain_update,
        "update_with_logical_id": True,
        "delete": _apigw_v2_domain_delete,
    },
    "AWS::ApiGatewayV2::ApiMapping": {
        "create": _apigw_v2_mapping_create,
        "update": _apigw_v2_mapping_update,
        "update_with_logical_id": True,
        "delete": _apigw_v2_mapping_delete,
    },
    "AWS::SES::EmailIdentity": {
        "create": _ses_email_identity_create,
        "update": _ses_email_identity_update,
        "update_with_logical_id": True,
        "delete": _ses_email_identity_delete,
    },
    "AWS::SES::ConfigurationSet": {
        "create": _ses_configuration_set_create,
        "update": _ses_configuration_set_update,
        "delete": _ses_configuration_set_delete,
    },
    "AWS::SES::ConfigurationSetEventDestination": {
        "create": _ses_configuration_set_event_destination_create,
        "update": _ses_configuration_set_event_destination_update,
        "delete": _ses_configuration_set_event_destination_delete,
    },
    "AWS::Signer::SigningProfile": {
        "create": _signer_signing_profile_create,
        "update": _signer_signing_profile_update,
        "delete": _signer_signing_profile_delete,
    },
    "AWS::Signer::ProfilePermission": {
        "create": _signer_profile_permission_create,
        "delete": _signer_profile_permission_delete,
    },
    "AWS::WAFv2::WebACL": {
        "create": _waf_web_acl_create,
        "update": _waf_web_acl_update,
        "update_with_logical_id": True,
        "delete": _waf_web_acl_delete,
    },
    "AWS::WAFv2::IPSet": {
        "create": _waf_ip_set_create,
        "update": _waf_ip_set_update,
        "update_with_logical_id": True,
        "delete": _waf_ip_set_delete,
    },
    "AWS::CloudFront::CloudFrontOriginAccessIdentity": {
        "create": _cf_oai_create,
        "update": _cf_oai_update,
        "delete": _cf_oai_delete,
    },
    "AWS::CloudFront::Distribution": {
        "create": _cf_distribution_create,
        "update": _cf_distribution_update,
        "update_with_logical_id": True,
        "delete": _cf_distribution_delete,
    },
    "AWS::CloudFront::KeyValueStore": {"create": _cf_kvs_create, "update": _cf_kvs_update, "delete": _cf_kvs_delete},
    "AWS::CloudFront::CachePolicy": {
        "create": _cf_cache_policy_create,
        "update": _cf_cache_policy_update,
        "update_with_logical_id": True,
        "delete": _cf_cache_policy_delete,
    },
    "AWS::CloudFront::OriginRequestPolicy": {
        "create": _cf_origin_request_policy_create,
        "update": _cf_origin_request_policy_update,
        "update_with_logical_id": True,
        "delete": _cf_origin_request_policy_delete,
    },
    "AWS::CloudFront::ResponseHeadersPolicy": {
        "create": _cf_response_headers_policy_create,
        "update": _cf_response_headers_policy_update,
        "update_with_logical_id": True,
        "delete": _cf_response_headers_policy_delete,
    },
    "AWS::CloudFront::OriginAccessControl": {
        "create": _cf_oac_create,
        "update": _cf_oac_update,
        "update_with_logical_id": True,
        "delete": _cf_oac_delete,
    },
    "AWS::CloudFront::Function": {
        "create": _cf_function_create,
        "update": _cf_function_update,
        "update_with_logical_id": True,
        "delete": _cf_function_delete,
    },
    "AWS::CloudWatch::Alarm": {
        "create": _cw_metric_alarm_create,
        "update": _cw_metric_alarm_update,
        "update_with_logical_id": True,
        "delete": _cw_metric_alarm_delete,
    },
    "AWS::CloudWatch::Dashboard": {
        "create": _cw_dashboard_create,
        "update": _cw_dashboard_update,
        "delete": _cw_dashboard_delete,
    },
    "AWS::RDS::DBCluster": {"create": _rds_db_cluster_create, "update": _rds_db_cluster_update,
                            "update_with_logical_id": True, "delete": _rds_db_cluster_delete,
                            "snapshot": _rds_db_cluster_snapshot},
    "AWS::RDS::DBInstance": {"create": _rds_db_instance_create, "update": _rds_db_instance_update,
                             "update_with_logical_id": True, "delete": _rds_db_instance_delete,
                             "snapshot": _rds_db_instance_snapshot},
    "AWS::RDS::DBSubnetGroup": {
        "create": _rds_subnet_group_create,
        "update": _rds_subnet_group_update,
        "update_with_logical_id": True,
        "delete": _rds_subnet_group_delete,
    },
    "AWS::RDS::DBParameterGroup": {
        "create": _rds_param_group_create,
        "update": _rds_param_group_update,
        "update_with_logical_id": True,
        "delete": _rds_param_group_delete,
    },
    "AWS::RDS::DBClusterParameterGroup": {
        "create": _rds_cluster_param_group_create,
        "update": _rds_cluster_param_group_update,
        "update_with_logical_id": True,
        "delete": _rds_cluster_param_group_delete,
    },
    "AWS::DocDB::DBCluster": {"create": _docdb_cluster_create, "update": _docdb_cluster_update,
                              "update_with_logical_id": True, "delete": _docdb_cluster_delete},
    "AWS::DocDB::DBInstance": {"create": _docdb_instance_create, "update": _docdb_instance_update,
                               "update_with_logical_id": True, "delete": _docdb_instance_delete},
    "AWS::DocDB::DBSubnetGroup": {
        "create": _rds_subnet_group_create,
        "update": _rds_subnet_group_update,
        "update_with_logical_id": True,
        "delete": _rds_subnet_group_delete,
    },
    "AWS::DocDB::DBClusterParameterGroup": {
        "create": _docdb_cluster_param_group_create,
        "update": _docdb_cluster_param_group_update,
        "update_with_logical_id": True,
        "delete": _rds_cluster_param_group_delete,
    },
    "AWS::SecretsManager::RotationSchedule": {
        "create": _sm_rotation_schedule_create,
        "update": _sm_rotation_schedule_update,
        "delete": _sm_rotation_schedule_delete,
    },
    "AWS::SecretsManager::SecretTargetAttachment": {
        "create": _sm_target_attachment_create,
        "update": _sm_target_attachment_update,
        "delete": _sm_target_attachment_delete,
    },
    "AWS::IoT::Thing": {
        "create": _iot_thing_create,
        "update": _iot_thing_update,
        "delete": _iot_thing_delete,
        "import": _iot_thing_import,
    },
    "AWS::IoT::Certificate": {
        "create": _iot_certificate_create,
        "update": _iot_certificate_update,
        "delete": _iot_certificate_delete,
        "import": _iot_certificate_import,
    },
    "AWS::IoT::ThingPrincipalAttachment": {
        "create": _iot_thing_principal_attachment_create,
        "delete": _iot_thing_principal_attachment_delete,
    },
    "AWS::IoT::PolicyPrincipalAttachment": {
        "create": _iot_policy_principal_attachment_create,
        "delete": _iot_policy_principal_attachment_delete,
    },
    "AWS::IoT::TopicRule": {
        "create": _iot_topic_rule_create,
        "update": _iot_topic_rule_update,
        "update_with_logical_id": True,
        "delete": _iot_topic_rule_delete,
    },
    "AWS::IoT::ThingType": {
        "create": _iot_thing_type_create,
        "update": _iot_thing_type_update,
        "update_with_logical_id": True,
        "delete": _iot_thing_type_delete,
        "import": _iot_thing_type_import,
    },
    "AWS::IoT::ThingGroup": {
        "create": _iot_thing_group_create,
        "update": _iot_thing_group_update,
        "update_with_logical_id": True,
        "delete": _iot_thing_group_delete,
    },
    "AWS::IoT::Policy": {
        "create": _iot_policy_create,
        "update": _iot_policy_update,
        "update_with_logical_id": True,
        "delete": _iot_policy_delete,
        "import": _iot_policy_import,
    },
    "AWS::IoT::ProvisioningTemplate": {
        "create": _iot_provisioning_template_create,
        "update": _iot_provisioning_template_update,
        "update_with_logical_id": True,
        "delete": _iot_provisioning_template_delete,
    },
    "AWS::IoT::JobTemplate": {
        "create": _iot_job_template_create,
        "delete": _iot_job_template_delete,
    },
    "AWS::IoT::CACertificate": {
        "create": _iot_ca_certificate_create,
        "update": _iot_ca_certificate_update,
        "delete": _iot_ca_certificate_delete,
        "import": _iot_ca_certificate_import,
    },
    "AWS::IoT::DomainConfiguration": {
        "create": _iot_domain_configuration_create,
        "update": _iot_domain_configuration_update,
        "delete": _iot_domain_configuration_delete,
    },
    "AWS::Cognito::IdentityPoolRoleAttachment": {
        "create": _cognito_identity_pool_role_attachment_create,
        "update": _cognito_identity_pool_role_attachment_update,
        "delete": _cognito_identity_pool_role_attachment_delete,
    },
    "AWS::Cognito::IdentityPoolPrincipalTag": {
        "create": _cognito_identity_pool_principal_tag_create,
        "update": _cognito_identity_pool_principal_tag_update,
        "delete": _cognito_identity_pool_principal_tag_delete,
    },
    # EventBridge Scheduler
    "AWS::Scheduler::Schedule": {
        "create": _scheduler_schedule_create,
        "update": _scheduler_schedule_update,
        "update_with_logical_id": True,
        "delete": _scheduler_schedule_delete,
    },
    "AWS::Scheduler::ScheduleGroup": {
        "create": _scheduler_group_create,
        "update": _scheduler_group_update,
        "update_with_logical_id": True,
        "delete": _scheduler_group_delete,
    },
    # Amazon Location
    "AWS::Location::Tracker": {
        "create": _location_tracker_create,
        "update": _location_tracker_update,
        "update_with_logical_id": True,
        "delete": _location_tracker_delete,
    },
    # Bedrock AgentCore
    "AWS::BedrockAgentCore::Runtime": {
        "create": _agentcore_runtime_create,
        "update": _agentcore_runtime_update,
        "delete": _agentcore_runtime_delete,
    },
    "AWS::BedrockAgentCore::CodeInterpreterCustom": {
        "create": _agentcore_code_interpreter_create,
        "update": _agentcore_code_interpreter_update,
        "delete": _agentcore_code_interpreter_delete,
    },
    # EKS
    "AWS::EKS::Cluster": {
        "create": _eks_cluster_create,
        "update": _eks_cluster_update,
        "update_with_logical_id": True,
        "delete": _eks_cluster_delete,
    },
    "AWS::EKS::Nodegroup": {
        "create": _eks_nodegroup_create,
        "update": _eks_nodegroup_update,
        "update_with_logical_id": True,
        "delete": _eks_nodegroup_delete,
    },
    # AWS Backup
    "AWS::Backup::BackupVault": {
        "create": _backup_vault_create,
        "update": _backup_vault_update,
        "update_with_logical_id": True,
        "delete": _backup_vault_delete,
    },
    "AWS::Backup::BackupPlan": {
        "create": _backup_plan_create,
        "update": _backup_plan_update,
        "update_with_logical_id": True,
        "delete": _backup_plan_delete,
    },
    # CDK metadata — safe to ignore
    "AWS::CDK::Metadata": {"create": lambda lid, props, sn: (f"CDKMetadata-{lid}", {}), "delete": lambda pid, props: None},
    # AutoScaling
    "AWS::AutoScaling::AutoScalingGroup": {
        "create": _asg_create,
        "update": _asg_update,
        "update_with_logical_id": True,
        "delete": _asg_delete,
    },
    "AWS::AutoScaling::LaunchConfiguration": {
        "create": _asg_lc_create,
        "delete": _asg_lc_delete,
    },
    "AWS::AutoScaling::ScalingPolicy": {
        "create": _asg_policy_create,
        "update": _asg_policy_update,
        "update_with_logical_id": True,
        "delete": _asg_policy_delete,
    },
    "AWS::AutoScaling::LifecycleHook": {
        "create": _asg_hook_create,
        "update": _asg_hook_update,
        "delete": _asg_hook_delete,
    },
    "AWS::AutoScaling::ScheduledAction": {
        "create": _asg_scheduled_create,
        "update": _asg_scheduled_update,
        "update_with_logical_id": True,
        "delete": _asg_scheduled_delete,
    },
}
