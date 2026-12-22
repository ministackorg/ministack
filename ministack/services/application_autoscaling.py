# Copyright (c) 2026 MiniStack Contributors. SPDX-License-Identifier: MIT
# Copies or substantial portions, including AI-assisted ports or rewrites, must retain this notice (see LICENSE).
"""
Application Auto Scaling, JSON 1.1 with X-Amz-Target prefix ``AnyScaleFrontendService``.

Scalable targets and scaling policies for ECS service desired count. Registering a target moves the
service's desired count into its range; policies never scale.
"""

import copy
import json
import time
import uuid

from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
)

_targets = AccountRegionScopedDict()   # "namespace|resource|dimension" -> target record
_policies = AccountRegionScopedDict()  # "namespace|resource|dimension|name" -> policy record

_NAMESPACES = ("comprehend, rds, sagemaker, appstream, elasticmapreduce, dynamodb, lambda, ecs, cassandra, "
               "ec2, neptune, kafka, custom-resource, elasticache")
_DIMENSIONS = (
    "cassandra:table:WriteCapacityUnits, dynamodb:index:ReadCapacityUnits, cassandra:table:ReadCapacityUnits, "
    "dynamodb:index:WriteCapacityUnits, appstream:fleet:DesiredCapacity, sagemaker:inference-component:DesiredCopyCount, "
    "comprehend:document-classifier-endpoint:DesiredInferenceUnits, ec2:spot-fleet-request:TargetCapacity, "
    "rds:cluster:ReadReplicaCount, elasticache:cache-cluster:Nodes, elasticache:replication-group:Replicas, "
    "sagemaker:variant:DesiredProvisionedConcurrency, dynamodb:table:WriteCapacityUnits, kafka:broker-storage:VolumeSize, "
    "ecs:service:DesiredCount, sagemaker:variant:DesiredInstanceCount, comprehend:entity-recognizer-endpoint:DesiredInferenceUnits, "
    "dynamodb:table:ReadCapacityUnits, lambda:function:ProvisionedConcurrency, custom-resource:ResourceType:Property, "
    "neptune:cluster:ReadReplicaCount, elasticache:replication-group:NodeGroups, elasticmapreduce:instancegroup:InstanceCount")
_POLICY_TYPES = ("PredictiveScaling", "RightSizing", "StepScaling", "TargetTrackingScaling")
_ECS_METRICS = ("ECSServiceAverageMemoryUtilizationHighResolution, ECSServiceAverageMemoryUtilization, "
                "ECSServiceAverageCPUUtilizationHighResolution, ALBRequestCountPerTarget, ECSServiceAverageCPUUtilization")
_CONFIG_KEYS = {
    "StepScaling": "StepScalingPolicyConfiguration",
    "TargetTrackingScaling": "TargetTrackingScalingPolicyConfiguration",
    "PredictiveScaling": "PredictiveScalingPolicyConfiguration",
}


def reset():
    _targets.clear()
    _policies.clear()


def get_state():
    return {"targets": copy.deepcopy(_targets), "policies": copy.deepcopy(_policies)}


def load_persisted_state(data):
    if not data:
        return
    _targets.clear()
    _targets.update(data.get("targets", {}))
    _policies.clear()
    _policies.update(data.get("policies", {}))


def _json(body):
    return 200, {"Content-Type": "application/x-amz-json-1.1"}, json.dumps(body).encode()


def _err(code, message, message_key="Message"):
    return error_response_json(code, message, 400, message_key=message_key,
                               content_type="application/x-amz-json-1.1")


def _enum_error(value, member, allowed):
    return _err("ValidationException", f"1 validation error detected: Value '{value}' at '{member}' "
                                       f"failed to satisfy constraint: Member must satisfy enum value set: [{allowed}]",
                message_key="message")


def _check_namespace(namespace):
    if namespace not in _NAMESPACES.split(", "):
        return _enum_error(namespace, "serviceNamespace", _NAMESPACES)
    return None


def _check_dimension(namespace, dimension):
    if dimension not in _DIMENSIONS.split(", "):
        return _enum_error(dimension, "scalableDimension", _DIMENSIONS)
    if dimension.split(":", 1)[0] != namespace:
        return _err("AccessDeniedException", "Account is not authorized")
    return None


def _ecs_service_exists(resource_id):
    from ministack.services import ecs
    parts = resource_id.split("/")
    svc = ecs._services.get(f"{parts[1]}/{parts[2]}")
    return svc is not None and svc.get("status") == "ACTIVE"


def _key(namespace, resource_id, dimension):
    return f"{namespace}|{resource_id}|{dimension}"


def _target_view(t):
    return {k: t[k] for k in ("ServiceNamespace", "ResourceId", "ScalableDimension", "MinCapacity", "MaxCapacity",
                              "RoleARN", "CreationTime", "SuspendedState", "ScalableTargetARN")}


def register_scalable_target(p):
    namespace, resource_id, dimension = p.get("ServiceNamespace", ""), p.get("ResourceId", ""), p.get("ScalableDimension", "")
    err = _check_namespace(namespace) or _check_dimension(namespace, dimension)
    if err:
        return err
    parts = resource_id.split("/")
    if namespace != "ecs" or len(parts) != 3 or parts[0] != "service" or not all(parts[1:]):
        return _err("ValidationException", "Unsupported service namespace, resource type or scalable dimension")
    key = _key(namespace, resource_id, dimension)
    existing = _targets.get(key)
    min_c = p.get("MinCapacity", existing["MinCapacity"] if existing else None)
    max_c = p.get("MaxCapacity", existing["MaxCapacity"] if existing else None)
    if min_c is None:
        return _err("ValidationException", "Minimum capacity must be specified")
    if max_c is None:
        return _err("ValidationException", "Maximum capacity must be specified")
    if min_c < 0:
        return _err("ValidationException", "Minimum capacity cannot be less than 0")
    if max_c < min_c:
        return _err("ValidationException", "Maximum capacity cannot be less than minimum capacity")
    if not _ecs_service_exists(resource_id):
        return _err("ValidationException", f"ECS service doesn't exist: {resource_id}")
    role = p.get("RoleARN")
    if role and role.split(":")[4:5] != [get_account_id()]:
        return _err("AccessDeniedException", "Cross-account pass role is not allowed.")
    if existing and p.get("Tags"):
        return _err("ValidationException", "The scalable target that you tried to tag already exists. "
                                           "To update tags on an existing scalable target, use the TagResource API.")
    if existing is None:
        target_id = uuid.uuid4()
        existing = {
            "ServiceNamespace": namespace, "ResourceId": resource_id, "ScalableDimension": dimension,
            "RoleARN": f"arn:aws:iam::{get_account_id()}:role/aws-service-role/ecs.application-autoscaling.amazonaws.com/"
                       "AWSServiceRoleForApplicationAutoScaling_ECSService",
            "CreationTime": int(time.time()),
            "SuspendedState": {"DynamicScalingInSuspended": False, "DynamicScalingOutSuspended": False,
                               "ScheduledScalingSuspended": False},
            "ScalableTargetARN": f"arn:aws:application-autoscaling:{get_region()}:{get_account_id()}:"
                                 f"scalable-target/0ec5{target_id.hex}",
            "TargetId": str(target_id),
            "Tags": dict(p.get("Tags") or {}),
        }
    existing["MinCapacity"], existing["MaxCapacity"] = min_c, max_c
    if role:
        existing["RoleARN"] = role
    existing["SuspendedState"].update(p.get("SuspendedState") or {})
    _targets[key] = existing
    _clamp_desired_count(resource_id, min_c, max_c)
    return _json({"ScalableTargetARN": existing["ScalableTargetARN"]})


def _clamp_desired_count(resource_id, min_c, max_c):
    from ministack.services import ecs
    _, cluster, service = resource_id.split("/")
    current = ecs._services[f"{cluster}/{service}"]["desiredCount"]
    clamped = min(max(current, min_c), max_c)
    if clamped != current:
        ecs._update_service({"cluster": cluster, "service": service, "desiredCount": clamped})


def _page(items, p):
    if p.get("NextToken"):
        return None, _err("InvalidNextTokenException", "The NextToken value is not valid")
    if "MaxResults" in p:
        items = items[:max(int(p["MaxResults"]), 0)]
    return items, None


def describe_scalable_targets(p):
    namespace = p.get("ServiceNamespace", "")
    err = _check_namespace(namespace)
    if err:
        return err
    ids = p.get("ResourceIds")
    found = [_target_view(t) for t in reversed(list(_targets.values()))
             if t["ServiceNamespace"] == namespace
             and (not ids or t["ResourceId"] in ids)
             and (not p.get("ScalableDimension") or t["ScalableDimension"] == p["ScalableDimension"])]
    found, err = _page(found, p)
    return err or _json({"ScalableTargets": found})


def deregister_scalable_target(p):
    namespace, resource_id, dimension = p.get("ServiceNamespace", ""), p.get("ResourceId", ""), p.get("ScalableDimension", "")
    err = _check_namespace(namespace) or _check_dimension(namespace, dimension)
    if err:
        return err
    key = _key(namespace, resource_id, dimension)
    if _targets.pop(key, None) is None:
        return _err("ObjectNotFoundException", f"No scalable target found for service namespace: {namespace}, "
                                               f"resource ID: {resource_id}, scalable dimension: {dimension}")
    for pk in [k for k in _policies.keys() if k.startswith(key + "|")]:
        _policies.pop(pk, None)
    return _json({})


def _alarms(resource_id, config):
    sides = ["AlarmHigh"] if config.get("DisableScaleIn") else ["AlarmHigh", "AlarmLow"]
    out = []
    for side in sides:
        name = f"TargetTracking-{resource_id}-{side}-{uuid.uuid4()}"
        out.append({"AlarmName": name, "AlarmARN": f"arn:aws:cloudwatch:{get_region()}:{get_account_id()}:alarm:{name}"})
    return out


def _metric(config):
    return config.get("PredefinedMetricSpecification") or config.get("CustomizedMetricSpecification")


def put_scaling_policy(p):
    namespace, resource_id, dimension = p.get("ServiceNamespace", ""), p.get("ResourceId", ""), p.get("ScalableDimension", "")
    name = p.get("PolicyName", "")
    err = _check_namespace(namespace) or _check_dimension(namespace, dimension)
    if err:
        return err
    key = _key(namespace, resource_id, dimension)
    target = _targets.get(key)
    if target is None:
        return _err("ObjectNotFoundException", f"No scalable target registered for service namespace: {namespace}, "
                                               f"resource ID: {resource_id}, scalable dimension: {dimension}")
    ptype = p.get("PolicyType")
    if not ptype:
        return _err("ValidationException", "Scaling policy type must be specified")
    if ptype not in _POLICY_TYPES:
        return _enum_error(ptype, "policyType", ", ".join(_POLICY_TYPES))
    if sum(k in p for k in _CONFIG_KEYS.values()) > 1:
        return _err("ValidationException", "You must only provide a single scaling policy configuration, "
                                           "which must match the scaling policy type specified.")
    config = p.get(_CONFIG_KEYS.get(ptype, ""))
    if config is None:
        return _err("ValidationException", f"{ptype} policy configuration must be specified")
    existing = _policies.get(f"{key}|{name}")
    if existing and (existing["PolicyType"] == "TargetTrackingScaling") != (ptype == "TargetTrackingScaling"):
        return _err("ValidationException", "You cannot change a TargetTrackingScaling policy to a non "
                                           "TargetTrackingScaling policy, or vice versa.")
    metric_type = (config.get("PredefinedMetricSpecification") or {}).get("PredefinedMetricType")
    if ptype == "TargetTrackingScaling" and metric_type and metric_type not in _ECS_METRICS.split(", "):
        return _err("ValidationException", f"Scalable dimension {dimension} only supports the following "
                                           f"predefined metric types: {_ECS_METRICS}")
    if ptype == "TargetTrackingScaling":
        for other in _policies.values():
            if (other["PolicyName"] != name and other["PolicyType"] == ptype
                    and _key(other["ServiceNamespace"], other["ResourceId"], other["ScalableDimension"]) == key
                    and _metric(other["TargetTrackingScalingPolicyConfiguration"]) == _metric(config)):
                return _err("ValidationException",
                            "Only one TargetTrackingScaling policy for a given metric specification is allowed.")
    policy = {
        "PolicyARN": f"arn:aws:autoscaling:{get_region()}:{get_account_id()}:scalingPolicy:{target['TargetId']}:"
                     f"resource/{namespace}/{resource_id}:policyName/{name}",
        "PolicyName": name, "ServiceNamespace": namespace, "ResourceId": resource_id, "ScalableDimension": dimension,
        "PolicyType": ptype, _CONFIG_KEYS[ptype]: copy.deepcopy(config),
        "Alarms": _alarms(resource_id, config) if ptype == "TargetTrackingScaling" else [],
        "CreationTime": existing["CreationTime"] if existing else int(time.time()),
    }
    _policies[f"{key}|{name}"] = policy
    return _json({"PolicyARN": policy["PolicyARN"], "Alarms": policy["Alarms"]})


def describe_scaling_policies(p):
    namespace = p.get("ServiceNamespace", "")
    err = _check_namespace(namespace)
    if err:
        return err
    names = p.get("PolicyNames")
    found = [copy.deepcopy(x) for x in reversed(list(_policies.values()))
             if x["ServiceNamespace"] == namespace
             and (not p.get("ResourceId") or x["ResourceId"] == p["ResourceId"])
             and (not p.get("ScalableDimension") or x["ScalableDimension"] == p["ScalableDimension"])
             and (not names or x["PolicyName"] in names)]
    found, err = _page(found, p)
    return err or _json({"ScalingPolicies": found})


def delete_scaling_policy(p):
    namespace, resource_id, dimension = p.get("ServiceNamespace", ""), p.get("ResourceId", ""), p.get("ScalableDimension", "")
    err = _check_namespace(namespace) or _check_dimension(namespace, dimension)
    if err:
        return err
    if _policies.pop(f"{_key(namespace, resource_id, dimension)}|{p.get('PolicyName', '')}", None) is None:
        return _err("ObjectNotFoundException", "No scaling policy found for service namespace: "
                                               f"{namespace}, resource ID: {resource_id}, scalable dimension: "
                                               f"{dimension}, policy name: {p.get('PolicyName', '')}")
    return _json({})


def list_tags_for_resource(p):
    arn = p.get("ResourceARN", "")
    for t in _targets.values():
        if t["ScalableTargetARN"] == arn:
            return _json({"Tags": t["Tags"]})
    return _err("ResourceNotFoundException", "Scalable Target not found")


_DISPATCH = {
    "RegisterScalableTarget": register_scalable_target,
    "DescribeScalableTargets": describe_scalable_targets,
    "DeregisterScalableTarget": deregister_scalable_target,
    "PutScalingPolicy": put_scaling_policy,
    "DescribeScalingPolicies": describe_scaling_policies,
    "DeleteScalingPolicy": delete_scaling_policy,
    "ListTagsForResource": list_tags_for_resource,
}


async def handle_request(method, path, headers, body, query_params):
    target = headers.get("x-amz-target") or ""
    action = target.split(".", 1)[1] if "." in target else target
    fn = _DISPATCH.get(action)
    if fn is None:
        return _err("UnknownOperationException", "")
    try:
        payload = json.loads(body) if body else {}
    except ValueError:
        return _err("SerializationException", "")
    return fn(payload)
