"""
CodeDeploy: applications, deployment groups and the Lambda deployments a
CloudFormation `CodeDeployLambdaAliasUpdate` update policy runs (#2404).

Applications and deployment groups come from the AWS::CodeDeploy::Application and
AWS::CodeDeploy::DeploymentGroup provisioners. The API answers the reads:
GetApplication, ListDeploymentGroups, GetDeploymentGroup, ListDeployments, GetDeployment.
Shapes follow an eu-north-1 capture (2026-12-10).
"""

import asyncio
import copy
import hashlib
import json
import logging
import random
import re
import string
import time

from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    json_response,
    new_uuid,
)

logger = logging.getLogger("codedeploy")

_applications = AccountRegionScopedDict()   # name -> application record
_groups = AccountRegionScopedDict()         # application name -> {group name: group record}
_deployments = AccountRegionScopedDict()    # deployment id -> deployment record

COMPUTE_PLATFORMS = ("Server", "Lambda", "ECS", "Kubernetes")
_LAMBDA_CONFIG = re.compile(
    r"^CodeDeployDefault\.Lambda(?:(AllAtOnce)|Canary(\d+)Percent(\d+)Minutes?|Linear(\d+)PercentEvery(\d+)Minutes?)$")


def reset():
    _applications.clear()
    _groups.clear()
    _deployments.clear()


def get_state():
    return copy.deepcopy({"applications": _applications, "groups": _groups, "deployments": _deployments})


def load_persisted_state(data):
    _applications.update(data.get("applications", {}))
    _groups.update(data.get("groups", {}))
    _deployments.update(data.get("deployments", {}))
    # A deployment shifting an alias lives in a CloudFormation update, which does not survive a restart.
    for deployment in _deployments.values():
        if deployment.get("status") == "InProgress":
            deployment["status"] = "Stopped"
            deployment["completeTime"] = int(time.time())


# ---------------------------------------------------------------------------
# Records, created by the CloudFormation provisioners
# ---------------------------------------------------------------------------

def create_application(name, compute_platform="Server"):
    if compute_platform not in COMPUTE_PLATFORMS:
        raise ValueError(f"ComputePlatform '{compute_platform}' is not valid. "
                         f"Valid values are [{', '.join(COMPUTE_PLATFORMS)}]")
    if name in _applications:
        raise ValueError(f"{name} already exists.")
    _applications[name] = {
        "applicationId": new_uuid(), "applicationName": name, "createTime": int(time.time()),
        "linkedToGitHub": False, "computePlatform": compute_platform,
    }
    return _applications[name]


def delete_application(name):
    _applications.pop(name, None)
    _groups.pop(name, None)


def _api_keys(value):
    """A CloudFormation property value with its keys in the API's camelCase."""
    if isinstance(value, dict):
        return {k[:1].lower() + k[1:]: _api_keys(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_api_keys(v) for v in value]
    return value


def put_deployment_group(application_name, name, props, group_id=None):
    """Create or replace a deployment group from its CloudFormation properties."""
    app = _applications.get(application_name)
    if app is None:
        raise ValueError(f"No application found for name: {application_name}")
    platform = app["computePlatform"]
    style = props.get("DeploymentStyle") or {}
    if platform == "Lambda" and (style.get("DeploymentType"), style.get("DeploymentOption")) != (
            "BLUE_GREEN", "WITH_TRAFFIC_CONTROL"):
        raise ValueError("For LAMBDA deployment, the deployment type must be BLUE_GREEN, "
                         "and deployment option must be WITH_TRAFFIC_CONTROL.")
    group = {
        "applicationName": application_name,
        "deploymentGroupId": group_id or new_uuid(),
        "deploymentGroupName": name,
        "deploymentConfigName": props.get("DeploymentConfigName") or "CodeDeployDefault.OneAtATime",
        "ec2TagFilters": _api_keys(props.get("Ec2TagFilters") or []),
        "onPremisesInstanceTagFilters": _api_keys(props.get("OnPremisesInstanceTagFilters") or []),
        "autoScalingGroups": list(props.get("AutoScalingGroups") or []),
        "serviceRoleArn": props.get("ServiceRoleArn", ""),
        "triggerConfigurations": _api_keys(props.get("TriggerConfigurations") or []),
        "deploymentStyle": _api_keys(style or {
            "DeploymentType": "IN_PLACE", "DeploymentOption": "WITHOUT_TRAFFIC_CONTROL"}),
        "outdatedInstancesStrategy": props.get("OutdatedInstancesStrategy") or "UPDATE",
        "computePlatform": platform,
        "terminationHookEnabled": str(props.get("TerminationHookEnabled", False)).lower() == "true",
    }
    rollback = props.get("AutoRollbackConfiguration")
    if rollback:
        group["autoRollbackConfiguration"] = {
            "enabled": str(rollback.get("Enabled", False)).lower() == "true",
            "events": list(rollback.get("Events") or [])}
    for prop in ("AlarmConfiguration", "BlueGreenDeploymentConfiguration", "LoadBalancerInfo", "ECSServices"):
        if props.get(prop):
            key = "ecsServices" if prop == "ECSServices" else prop[:1].lower() + prop[1:]
            group[key] = _api_keys(props[prop])
    previous = _groups.get(application_name, {}).get(name)
    for kept in ("targetRevision", "lastSuccessfulDeployment", "lastAttemptedDeployment"):
        if previous and kept in previous:
            group[kept] = previous[kept]
    groups = dict(_groups.get(application_name) or {})
    groups[name] = group
    _groups[application_name] = groups
    return group


def delete_deployment_group(application_name, name):
    groups = dict(_groups.get(application_name) or {})
    if groups.pop(name, None) is not None:
        _groups[application_name] = groups


# ---------------------------------------------------------------------------
# Lambda alias deployments (CodeDeployLambdaAliasUpdate)
# ---------------------------------------------------------------------------

def _traffic_steps(config_name):
    """[(weight on the new version, seconds held)] before the alias moves to it entirely."""
    match = _LAMBDA_CONFIG.match(config_name or "")
    if not match:
        raise ValueError(f"Deployment config {config_name} is not a Lambda deployment configuration")
    _all, canary_pct, canary_min, linear_pct, linear_min = match.groups()
    if canary_pct:
        return [(int(canary_pct) / 100, int(canary_min) * 60)]
    if linear_pct:
        step = int(linear_pct)
        return [(pct / 100, int(linear_min) * 60) for pct in range(step, 100, step)]
    return []


def _deployment_id():
    return "d-" + "".join(random.choices(string.ascii_uppercase + string.digits, k=9))


def _last_deployment(deployment):
    return {"deploymentId": deployment["deploymentId"], "status": deployment["status"],
            **({"endTime": deployment["completeTime"]} if "completeTime" in deployment else {}),
            "createTime": deployment["createTime"]}


_GROUP_ORDER = ("applicationName", "deploymentGroupId", "deploymentGroupName", "deploymentConfigName",
                "ec2TagFilters", "onPremisesInstanceTagFilters", "autoScalingGroups", "serviceRoleArn",
                "targetRevision", "triggerConfigurations", "alarmConfiguration", "autoRollbackConfiguration",
                "deploymentStyle", "outdatedInstancesStrategy", "blueGreenDeploymentConfiguration",
                "loadBalancerInfo", "lastSuccessfulDeployment", "lastAttemptedDeployment", "computePlatform",
                "ecsServices", "terminationHookEnabled")


def _group_view(group):
    """GetDeploymentGroup's deploymentGroupInfo in AWS's field order (capture)."""
    return {k: group[k] for k in _GROUP_ORDER if k in group}


async def shift_alias(policy, function_name, alias_name, current_version, target_version, stack_id,
                      on_started=None, update_alias=None, sleep=asyncio.sleep):
    """Run the deployment a CodeDeployLambdaAliasUpdate policy asks for: shift the alias's traffic to
    ``target_version`` in the group's configuration's steps, recording the deployment as AWS does.
    ``update_alias(data)`` applies an UpdateAlias body. Returns the deployment record."""
    app_name = policy.get("ApplicationName", "")
    group_name = policy.get("DeploymentGroupName", "")
    if app_name not in _applications:
        raise ValueError(f"No application found for name: {app_name}")
    group = (_groups.get(app_name) or {}).get(group_name)
    if group is None:
        raise ValueError(f"No Deployment Group found for name: {group_name}")
    steps = _traffic_steps(group["deploymentConfigName"])
    appspec = json.dumps({"version": 0.0, "Resources": [{function_name: {
        "Type": "AWS::Lambda::Function", "Properties": {
            "Name": function_name, "Alias": alias_name,
            "CurrentVersion": current_version, "TargetVersion": target_version}}}]})
    deployment = {
        "applicationName": app_name, "deploymentGroupName": group_name,
        "deploymentConfigName": group["deploymentConfigName"], "deploymentId": _deployment_id(),
        "revision": {"revisionType": "String", "string": {"sha256": hashlib.sha256(appspec.encode()).hexdigest()}},
        "status": "InProgress", "createTime": int(time.time()),
        "deploymentOverview": {"Pending": 0, "InProgress": 1, "Succeeded": 0, "Failed": 0, "Skipped": 0, "Ready": 0},
        "description": f"CloudFormation Deployment - {stack_id} - {new_uuid()}",
        "creator": "user", "ignoreApplicationStopFailures": False,
        **({"autoRollbackConfiguration": copy.deepcopy(group["autoRollbackConfiguration"])}
           if "autoRollbackConfiguration" in group else {}),
        "updateOutdatedInstancesOnly": False, "deploymentStyle": copy.deepcopy(group["deploymentStyle"]),
        "instanceTerminationWaitTimeStarted": False, "fileExistsBehavior": "DISALLOW",
        "deploymentStatusMessages": [], "computePlatform": group["computePlatform"],
    }
    deployment_id = deployment["deploymentId"]
    _deployments[deployment_id] = deployment
    group["targetRevision"] = copy.deepcopy(deployment["revision"])
    group["lastAttemptedDeployment"] = _last_deployment(deployment)
    if on_started:
        on_started(deployment_id)
    try:
        for weight, hold in steps:
            update_alias({"FunctionVersion": current_version,
                          "RoutingConfig": {"AdditionalVersionWeights": {str(target_version): weight}}})
            await sleep(hold)
        update_alias({"FunctionVersion": target_version, "RoutingConfig": {"AdditionalVersionWeights": {}}})
    except Exception:
        deployment.update(status="Failed", completeTime=int(time.time()))
        deployment["deploymentOverview"].update(InProgress=0, Failed=1)
        group["lastAttemptedDeployment"] = _last_deployment(deployment)
        raise
    deployment.update(status="Succeeded", completeTime=int(time.time()))
    deployment["deploymentOverview"].update(InProgress=0, Succeeded=1)
    group["lastAttemptedDeployment"] = group["lastSuccessfulDeployment"] = _last_deployment(deployment)
    return deployment


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

_MISSING = {"applicationName": "Application name is missing",
            "deploymentGroupName": "Deployment Group name is missing"}


def _required(data, field, code):
    value = data.get(field)
    if not value:
        return None, error_response_json(code, _MISSING.get(field, f"{field} is missing"), 400)
    return value, None


def _application_or_error(name):
    if name not in _applications:
        return error_response_json("ApplicationDoesNotExistException", f"No application found for name: {name}", 400)
    return None


def _get_application(data):
    name, err = _required(data, "applicationName", "ApplicationNameRequiredException")
    if err:
        return err
    err = _application_or_error(name)
    return err or json_response({"application": _applications[name]})


def _list_deployment_groups(data):
    name, err = _required(data, "applicationName", "ApplicationNameRequiredException")
    if err:
        return err
    err = _application_or_error(name)
    if err:
        return err
    return json_response({"applicationName": name, "deploymentGroups": sorted(_groups.get(name) or {})})


def _get_deployment_group(data):
    app, err = _required(data, "applicationName", "ApplicationNameRequiredException")
    if err:
        return err
    name, err = _required(data, "deploymentGroupName", "DeploymentGroupNameRequiredException")
    if err:
        return err
    err = _application_or_error(app)
    if err:
        return err
    group = (_groups.get(app) or {}).get(name)
    if group is None:
        return error_response_json("DeploymentGroupDoesNotExistException",
                                   f"No Deployment Group found for name: {name}", 400)
    return json_response({"deploymentGroupInfo": _group_view(group)})


def _list_deployments(data):
    app, group_name = data.get("applicationName"), data.get("deploymentGroupName")
    if group_name and not app:
        return error_response_json("ApplicationNameRequiredException", "Application name is missing", 400)
    if app:
        err = _application_or_error(app)
        if err:
            return err
        if not group_name:
            return error_response_json("DeploymentGroupNameRequiredException", "Deployment Group name is missing", 400)
        if group_name not in (_groups.get(app) or {}):
            return error_response_json("DeploymentGroupDoesNotExistException",
                                       f"No Deployment Group found for name: {group_name}", 400)
    statuses = set(data.get("includeOnlyStatuses") or [])
    found = [d for d in _deployments.values()
             if (not app or d["applicationName"] == app)
             and (not group_name or d["deploymentGroupName"] == group_name)
             and (not statuses or d["status"] in statuses)]
    found.sort(key=lambda d: d["createTime"], reverse=True)
    return json_response({"deployments": [d["deploymentId"] for d in found]})


def _get_deployment(data):
    deployment_id, err = _required(data, "deploymentId", "DeploymentIdRequiredException")
    if err:
        return err
    if not re.fullmatch(r"d-[A-Z0-9]{9}", deployment_id):
        return error_response_json("InvalidDeploymentIdException",
                                   f"Specified DeploymentId is not in the valid format: {deployment_id}", 400)
    deployment = _deployments.get(deployment_id)
    if deployment is None:
        return error_response_json("DeploymentDoesNotExistException",
                                   f"The deployment {deployment_id} could not be found", 400)
    return json_response({"deploymentInfo": deployment})


_HANDLERS = {
    "GetApplication": _get_application,
    "ListDeploymentGroups": _list_deployment_groups,
    "GetDeploymentGroup": _get_deployment_group,
    "ListDeployments": _list_deployments,
    "GetDeployment": _get_deployment,
}


async def handle_request(method, path, headers, body, query_params):
    target = headers.get("x-amz-target", "")
    action = target.split(".")[-1] if "." in target else ""
    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        return error_response_json("SerializationException", "Invalid JSON", 400)
    handler = _HANDLERS.get(action)
    if handler is None:
        return error_response_json("UnknownOperationException", f"Unknown operation {action}", 400)
    return handler(data)
