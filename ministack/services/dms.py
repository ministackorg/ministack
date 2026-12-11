"""
AWS Database Migration Service, control plane only (#2969).

Create, describe, modify and delete for replication subnet groups, replication instances,
endpoints and replication tasks, and ListTagsForResource, AddTagsToResource and
RemoveTagsFromResource on their ARNs. No data is replicated, so a task can't be started.
Shapes follow us-east-2 captures (2026-12-11 to 2026-12-30).
"""

import copy
import json
import logging
import random
import string
import time
import uuid

from ministack.core.arn import is_arn, parse_arn
from ministack.core.responses import (
    AccountRegionScopedDict,
    error_response_json,
    get_account_id,
    get_region,
    json_response,
)

logger = logging.getLogger("dms")

_subnet_groups = AccountRegionScopedDict()
_instances = AccountRegionScopedDict()
_endpoints = AccountRegionScopedDict()
_tasks = AccountRegionScopedDict()
_tags = AccountRegionScopedDict()

_STATE = {
    "subnet_groups": _subnet_groups,
    "instances": _instances,
    "endpoints": _endpoints,
    "tasks": _tasks,
    "tags": _tags,
}

_TAGGED_TYPES = {
    "rep": "ReplicationInstance",
    "endpoint": "ReplicationEndpoint",
    "task": "ReplicationTask",
}

_PENDING_FIELDS = ("AllocatedStorage", "EngineVersion", "MultiAZ", "NetworkType", "ReplicationInstanceClass")

_CONNECTION_FIELDS = ("DatabaseName", "Port", "ServerName", "Username")

_ENGINE_DISPLAY_NAMES = {
    "aurora-postgresql": "Amazon Aurora PostgreSQL",
    "oracle": "Oracle",
    "postgres": "PostgreSQL",
    "s3": "Amazon S3",
}


def reset():
    for store in _STATE.values():
        store.clear()


def get_state():
    return copy.deepcopy(_STATE)


def load_persisted_state(data):
    for name, store in _STATE.items():
        store.update(data.get(name, {}))


def _error(code, message):
    return error_response_json(code, message, 400)


def _new_arn(kind):
    resource_id = "".join(random.choices(string.ascii_uppercase + "234567", k=26))
    return f"arn:aws:dms:{get_region()}:{get_account_id()}:{kind}:{resource_id}"


def _tag_key(arn):
    return arn.split(":", 5)[-1]


def _tag_error(data):
    if any(tag.get("Key") is None for tag in data.get("Tags") or []):
        return _error("InvalidParameterValueException", "Tag’s ‘Key’ attribute value should not be null.")
    return None


def _tag_list(data):
    return [{"Key": tag["Key"], "Value": tag.get("Value", "")} for tag in data.get("Tags") or []]


def _fields(data, *skipped):
    return {key: value for key, value in data.items() if key != "Tags" and key not in skipped}


def _has_identifier(store, field, identifier):
    return any(item[field] == identifier for item in store.values())


def _describe(data, member, store, filters, hidden=()):
    items = list(store.values())
    for f in data.get("Filters") or []:
        if f.get("Name") not in filters:
            return _error("InvalidParameterValueException", f"Unrecognized filter name: {f.get('Name')}")
        missing, *fields = filters[f["Name"]]
        values = {value.lower() for value in f.get("Values") or []}
        items = [item for item in items if values & {item[field].lower() for field in fields}]
        if missing and not items:
            return _error("ResourceNotFoundFault", missing)
    return json_response({member: [_fields(item, *hidden) for item in items]})


def _not_found(identifier):
    return _error("ResourceNotFoundFault", f"Replication Subnet Group '{identifier}' does not exist.")


def _resolve_subnets(subnet_ids):
    from ministack.services import ec2

    if not subnet_ids:
        return None, None, _error("InvalidParameterValueException", "subnets is required and should not be empty.")
    ec2._ensure_defaults_initialized()
    for subnet_id in subnet_ids:
        if subnet_id not in ec2._subnets:
            return None, None, _error(
                "ResourceNotFoundFault",
                f"Some of the subnet id(s) are invalid: [{', '.join(subnet_ids)}]:"
                f"The subnet ID '{subnet_id}' does not exist")
    subnets = [ec2._subnets[subnet_id] for subnet_id in subnet_ids]
    vpc_id = subnets[0]["VpcId"]
    for subnet in subnets:
        if subnet["VpcId"] != vpc_id:
            return None, None, _error("InvalidParameterValueException",
                                      f"Subnet has different VPC Id: {vpc_id} than{subnet['VpcId']}")
    if len({subnet["AvailabilityZone"] for subnet in subnets}) < 2:
        return None, None, _error(
            "ReplicationSubnetGroupDoesNotCoverEnoughAZs",
            "Replication Subnet Group doesn't meet availability zone coverage requirement. Please create a subnet "
            "group containing subnets to cover at least 2 availability zones using the DMS console or CLI commands "
            "create-replication-subnet-group or modify-replication-subnet-group. Current AZ coverage: 1. "
            f"Valid availability zones are: [{get_region()}a, {get_region()}b, {get_region()}c]")
    return [{
        "SubnetAvailabilityZone": {"Name": subnet["AvailabilityZone"]},
        "SubnetIdentifier": subnet["SubnetId"],
        "SubnetStatus": "Active",
    } for subnet in subnets], vpc_id, None


def _create_replication_subnet_group(data):
    identifier = data.get("ReplicationSubnetGroupIdentifier", "").lower()
    if identifier in _subnet_groups:
        return _error("ResourceAlreadyExistsFault",
                      f"The Replication Subnet Group '{identifier}' already exists.")
    subnets, vpc_id, err = _resolve_subnets(data.get("SubnetIds") or [])
    err = err or _tag_error(data)
    if err:
        return err
    _subnet_groups[identifier] = {
        "IsReadOnly": False,
        "ReplicationSubnetGroupArn": f"arn:aws:dms:{get_region()}:{get_account_id()}:subgrp:{identifier}",
        "ReplicationSubnetGroupDescription": data.get("ReplicationSubnetGroupDescription", ""),
        "ReplicationSubnetGroupIdentifier": identifier,
        "SubnetGroupStatus": "Complete",
        "Subnets": subnets,
        "SupportedNetworkTypes": ["IPV4"],
        "VpcId": vpc_id,
    }
    _tags[f"subgrp:{identifier}"] = _tag_list(data)
    return json_response({"ReplicationSubnetGroup": _subnet_groups[identifier]})


def _describe_replication_subnet_groups(data):
    return _describe(data, "ReplicationSubnetGroups", _subnet_groups, {
        "replication-subnet-group-id": (None, "ReplicationSubnetGroupIdentifier")})


def _modify_replication_subnet_group(data):
    identifier = data.get("ReplicationSubnetGroupIdentifier", "").lower()
    group = _subnet_groups.get(identifier)
    if group is None:
        return _not_found(identifier)
    subnets, vpc_id, err = _resolve_subnets(data.get("SubnetIds") or [])
    if err:
        return err
    group.update(Subnets=subnets, VpcId=vpc_id)
    if "ReplicationSubnetGroupDescription" in data:
        group["ReplicationSubnetGroupDescription"] = data["ReplicationSubnetGroupDescription"]
    for instance in _instances.values():
        if instance["ReplicationSubnetGroup"]["ReplicationSubnetGroupIdentifier"] == identifier:
            instance["ReplicationSubnetGroup"] = _fields(group, "SupportedNetworkTypes")
    return json_response({"ReplicationSubnetGroup": group})


def _delete_replication_subnet_group(data):
    identifier = data.get("ReplicationSubnetGroupIdentifier", "").lower()
    if identifier not in _subnet_groups:
        return _not_found(identifier)
    for instance in _instances.values():
        if instance["ReplicationSubnetGroup"]["ReplicationSubnetGroupIdentifier"] == identifier:
            return _error("InvalidResourceStateFault",
                          f"Cannot delete the subnet group '{identifier}' because at least one replication instance: "
                          f"{instance['ReplicationInstanceIdentifier']} is still using it.")
    del _subnet_groups[identifier]
    _tags.pop(f"subgrp:{identifier}", None)
    return json_response({})


def _security_groups(data):
    return [{"Status": "active", "VpcSecurityGroupId": group} for group in data.get("VpcSecurityGroupIds") or []]


def _default_key_arn():
    key_id = uuid.uuid5(uuid.NAMESPACE_URL, f"dms:{get_account_id()}:{get_region()}")
    return f"arn:aws:kms:{get_region()}:{get_account_id()}:key/{key_id}"


def _create_replication_instance(data):
    from ministack.services import ec2

    identifier = data.get("ReplicationInstanceIdentifier", "").lower()
    if _has_identifier(_instances, "ReplicationInstanceIdentifier", identifier):
        return _error("ResourceAlreadyExistsFault", "The specified ReplicationInstance is already in use.")
    if "ReplicationSubnetGroupIdentifier" not in data:
        return _error("InvalidSubnet", "No default subnet detected in VPC. Please contact AWS Support to recreate "
                                       "default Subnets.")
    group_id = data["ReplicationSubnetGroupIdentifier"].lower()
    group = _subnet_groups.get(group_id)
    if group is None:
        return _error("InvalidParameterValueException", f"Replication Subnet Group '{group_id}' does not exist.")
    if err := _tag_error(data):
        return err
    arn = _new_arn("rep")
    created = {
        "AvailabilityZone": group["Subnets"][0]["SubnetAvailabilityZone"]["Name"],
        "KmsKeyId": _default_key_arn(),
        "NetworkType": "IPV4",
        "PatchingPrecedence": 0,
        "PreferredMaintenanceWindow": "sun:11:15-sun:11:45",
        **_fields(data, "ReplicationSubnetGroupIdentifier", "ResourceIdentifier", "VpcSecurityGroupIds"),
        "PendingModifiedValues": {},
        "ReplicationInstanceArn": arn,
        "ReplicationInstanceIdentifier": identifier,
        "ReplicationInstanceStatus": "creating",
        "ReplicationSubnetGroup": _fields(group, "SupportedNetworkTypes"),
        "VpcSecurityGroups": _security_groups(data),
    }
    address = ec2._random_ip("10.0")
    _instances[arn] = {
        **created,
        "InstanceCreateTime": int(time.time()),
        "ReplicationInstanceIpv6Addresses": [],
        "ReplicationInstancePrivateIpAddress": address,
        "ReplicationInstancePrivateIpAddresses": [address],
        "ReplicationInstancePublicIpAddresses": [],
        "ReplicationInstanceStatus": "available",
    }
    _tags[_tag_key(arn)] = _tag_list(data)
    return json_response({"ReplicationInstance": created})


def _describe_replication_instances(data):
    missing = "No instances found matching provided filters"
    return _describe(data, "ReplicationInstances", _instances, {
        "replication-instance-id": (missing, "ReplicationInstanceIdentifier"),
        "replication-instance-arn": (missing, "ReplicationInstanceArn")})


def _modify_replication_instance(data):
    arn = data.get("ReplicationInstanceArn", "")
    instance = _instances.get(arn)
    if instance is None:
        return _error("ResourceNotFoundFault", f"Replication Instance not found: {arn}")
    changes = _fields(data, "ReplicationInstanceArn", "ApplyImmediately", "AllowMajorVersionUpgrade",
                      "VpcSecurityGroupIds")
    if "ReplicationInstanceIdentifier" in changes:
        changes["ReplicationInstanceIdentifier"] = changes["ReplicationInstanceIdentifier"].lower()
    pending = {key: value for key, value in changes.items() if key in _PENDING_FIELDS}
    instance.update({key: value for key, value in changes.items() if key not in pending})
    response = {**instance, "PendingModifiedValues": pending}
    instance.update(pending)
    if "VpcSecurityGroupIds" in data:
        old, new = instance["VpcSecurityGroups"], _security_groups(data)
        response["VpcSecurityGroups"] = [
            *(group if group in new else {**group, "Status": "removing"} for group in old),
            *({**group, "Status": "adding"} for group in new if group not in old)]
        instance["VpcSecurityGroups"] = new
    return json_response({"ReplicationInstance": response})


def _delete_replication_instance(data):
    arn = data.get("ReplicationInstanceArn", "")
    instance = _instances.get(arn)
    if instance is None:
        return _error("ResourceNotFoundFault", f"Replication instance for {arn} not found.")
    if any(task["ReplicationInstanceArn"] == arn for task in _tasks.values()):
        return _error("InvalidResourceStateFault",
                      f"Replication Instance '{instance['ReplicationInstanceIdentifier']}' "
                      "has one or more replication tasks.")
    del _instances[arn]
    _tags.pop(_tag_key(arn), None)
    return json_response({"ReplicationInstance": {**instance, "ReplicationInstanceStatus": "deleting"}})


def _update_endpoint(endpoint, data):
    connection = {key: data[key] for key in _CONNECTION_FIELDS if key in data}
    for settings in endpoint.values():
        if isinstance(settings, dict):
            settings.update(connection)
    for key, value in _fields(data, "EndpointArn", "EndpointIdentifier", "ExactSettings", "Password",
                              "ResourceIdentifier").items():
        if isinstance(value, dict):
            value = {name: setting for name, setting in {**endpoint.get(key, {}), **value}.items()
                     if not name.endswith("Password") and name != "SecurityDbEncryption"}
            if "ServiceAccessRoleArn" in value:
                endpoint["ServiceAccessRoleArn"] = value["ServiceAccessRoleArn"]
        endpoint[key] = value
    endpoint["EndpointType"] = endpoint["EndpointType"].upper()
    if endpoint["EngineName"] in _ENGINE_DISPLAY_NAMES:
        endpoint["EngineDisplayName"] = _ENGINE_DISPLAY_NAMES[endpoint["EngineName"]]


def _create_endpoint(data):
    identifier = data.get("EndpointIdentifier", "").lower()
    if not identifier:
        return _error("InvalidParameterValueException",
                      "The parameter EndpointIdentifier must be provided and must not be blank.")
    if "EngineName" not in data:
        return _error("InvalidParameterValueException", "Invalid engine name: null")
    if "EndpointType" not in data:
        return _error("InvalidParameterValueException", "EndpointType null is invalid.")
    if _has_identifier(_endpoints, "EndpointIdentifier", identifier):
        return _error("ResourceAlreadyExistsFault", f'ReplicationEndpoint "{identifier}" already in use.')
    if err := _tag_error(data):
        return err
    arn = _new_arn("endpoint")
    endpoint = {
        "EndpointArn": arn,
        "EndpointIdentifier": identifier,
        "IsReadOnly": False,
        "KmsKeyId": _default_key_arn(),
        "SslMode": "none",
        "Status": "active",
    }
    _update_endpoint(endpoint, data)
    if endpoint["EngineName"] == "s3":
        del endpoint["KmsKeyId"]
    _endpoints[arn] = endpoint
    _tags[_tag_key(arn)] = _tag_list(data)
    return json_response({"Endpoint": endpoint})


def _describe_endpoints(data):
    missing = "No Endpoints found matching provided filters"
    return _describe(data, "Endpoints", _endpoints, {
        "endpoint-id": (missing, "EndpointIdentifier"), "endpoint-arn": (missing, "EndpointArn")})


def _modify_endpoint(data):
    endpoint = _endpoints.get(data.get("EndpointArn", ""))
    if endpoint is None:
        return _error("ResourceNotFoundFault", "Specified endpoint does not exist.")
    identifier = data.get("EndpointIdentifier", endpoint["EndpointIdentifier"]).lower()
    if identifier != endpoint["EndpointIdentifier"] and _has_identifier(_endpoints, "EndpointIdentifier", identifier):
        return _error("ResourceAlreadyExistsFault", f'ReplicationEndpoint "{identifier}" already in use.')
    _update_endpoint(endpoint, data)
    endpoint["EndpointIdentifier"] = identifier
    return json_response({"Endpoint": endpoint})


def _delete_endpoint(data):
    arn = data.get("EndpointArn", "")
    endpoint = _endpoints.get(arn)
    if endpoint is None:
        return _error("ResourceNotFoundFault", f"Endpoint for {arn} not found.")
    if any(arn in (task["SourceEndpointArn"], task["TargetEndpointArn"]) for task in _tasks.values()):
        return _error("InvalidResourceStateFault", f"Endpoint {arn} is part of one or more ReplicationTasks.")
    del _endpoints[arn]
    _tags.pop(_tag_key(arn), None)
    return json_response({"Endpoint": {**endpoint, "Status": "deleting"}})


def _create_replication_task(data):
    identifier = data.get("ReplicationTaskIdentifier", "").lower()
    if _has_identifier(_tasks, "ReplicationTaskIdentifier", identifier):
        return _error("ResourceAlreadyExistsFault", f'ReplicationTask "{identifier}" already in use.')
    instance_arn = data.get("ReplicationInstanceArn")
    if instance_arn not in _instances:
        return _error("InvalidParameterValueException", f"Replication Instance ARN:{instance_arn} does not exist")
    for endpoint_arn in (data.get("SourceEndpointArn"), data.get("TargetEndpointArn")):
        if endpoint_arn not in _endpoints:
            return _error("ResourceNotFoundFault", f"Endpoint ARN:{endpoint_arn} does not exist")
    if err := _tag_error(data):
        return err
    arn = _new_arn("task")
    _tasks[arn] = {
        **_fields(data, "ResourceIdentifier"),
        "ReplicationTaskArn": arn,
        "ReplicationTaskCreationDate": int(time.time()),
        "ReplicationTaskIdentifier": identifier,
        "Status": "ready",
    }
    _tags[_tag_key(arn)] = _tag_list(data)
    return json_response({"ReplicationTask": {**_tasks[arn], "Status": "creating"}})


def _describe_replication_tasks(data):
    hidden = ("ReplicationTaskSettings", "TableMappings") if data.get("WithoutSettings") else ()
    return _describe(data, "ReplicationTasks", _tasks, {
        "replication-task-id": ("No Tasks found matching provided filters", "ReplicationTaskIdentifier"),
        "replication-task-arn": ("No tasks found using provided filter.", "ReplicationTaskArn"),
        "replication-instance-arn": (
            "Replication Instance not found using provided filter.", "ReplicationInstanceArn"),
        "endpoint-arn": (
            "No Replication Tasks found using filtered Endpoints.", "SourceEndpointArn", "TargetEndpointArn"),
    }, hidden)


def _merged_settings(current, changes):
    try:
        merged, changed = json.loads(current), json.loads(changes)
    except ValueError:
        return changes
    if not isinstance(merged, dict) or not isinstance(changed, dict):
        return changes
    for section, value in changed.items():
        if isinstance(value, dict) and isinstance(merged.get(section), dict):
            value = {**merged[section], **value}
        merged[section] = value
    return json.dumps(merged)


def _modify_replication_task(data):
    arn = data.get("ReplicationTaskArn", "")
    task = _tasks.get(arn)
    if task is None:
        return _error("ResourceNotFoundFault", f"Replication Task does not exist for Arn : {arn}")
    changes = _fields(data)
    if "ReplicationTaskIdentifier" in changes:
        changes["ReplicationTaskIdentifier"] = changes["ReplicationTaskIdentifier"].lower()
    if "ReplicationTaskSettings" in changes and "ReplicationTaskSettings" in task:
        changes["ReplicationTaskSettings"] = _merged_settings(
            task["ReplicationTaskSettings"], changes["ReplicationTaskSettings"])
    task.update(changes)
    return json_response({"ReplicationTask": {**task, "Status": "modifying"}})


def _delete_replication_task(data):
    arn = data.get("ReplicationTaskArn", "")
    task = _tasks.pop(arn, None)
    if task is None:
        return _error("ResourceNotFoundFault", f"Replication Task for {arn} not found.")
    _tags.pop(_tag_key(arn), None)
    return json_response({"ReplicationTask": {**task, "Status": "deleting"}})


def _tagged_resource(data):
    arn = data.get("ResourceArn", "")
    if not is_arn(arn) or (parsed := parse_arn(arn)).service != "dms":
        return None, _error("InvalidParameterValueException", f"Invalid resource name:  {arn}")
    if parsed.region != get_region() or parsed.account_id not in ("", get_account_id()):
        return None, _error("InvalidParameterValueException", f"Invalid value {arn} for ResourceArn")
    key = parsed.resource
    if key in _tags:
        return key, None
    resource_type = _TAGGED_TYPES.get(key.split(":")[0])
    if resource_type:
        return None, _error("ResourceNotFoundFault",
                            f"Could not find a {resource_type} matching the resource name: {arn}")
    return None, _error("InvalidParameterValueException",
                        f"Unable to find a subnet group matching the resource name: {arn}")


def _list_tags_for_resource(data):
    key, err = _tagged_resource(data)
    return err or json_response({"TagList": _tags[key]})


def _add_tags_to_resource(data):
    key, err = _tagged_resource(data)
    err = err or _tag_error(data)
    if err:
        return err
    _tags[key] = list({tag["Key"]: tag for tag in [*_tags[key], *_tag_list(data)]}.values())
    return json_response({})


def _remove_tags_from_resource(data):
    key, err = _tagged_resource(data)
    if err:
        return err
    keys = set(data.get("TagKeys") or [])
    _tags[key] = [t for t in _tags[key] if t["Key"] not in keys]
    return json_response({})


_HANDLERS = {
    "CreateReplicationSubnetGroup": _create_replication_subnet_group,
    "DescribeReplicationSubnetGroups": _describe_replication_subnet_groups,
    "ModifyReplicationSubnetGroup": _modify_replication_subnet_group,
    "DeleteReplicationSubnetGroup": _delete_replication_subnet_group,
    "CreateReplicationInstance": _create_replication_instance,
    "DescribeReplicationInstances": _describe_replication_instances,
    "ModifyReplicationInstance": _modify_replication_instance,
    "DeleteReplicationInstance": _delete_replication_instance,
    "CreateEndpoint": _create_endpoint,
    "DescribeEndpoints": _describe_endpoints,
    "ModifyEndpoint": _modify_endpoint,
    "DeleteEndpoint": _delete_endpoint,
    "CreateReplicationTask": _create_replication_task,
    "DescribeReplicationTasks": _describe_replication_tasks,
    "ModifyReplicationTask": _modify_replication_task,
    "DeleteReplicationTask": _delete_replication_task,
    "ListTagsForResource": _list_tags_for_resource,
    "AddTagsToResource": _add_tags_to_resource,
    "RemoveTagsFromResource": _remove_tags_from_resource,
}


async def handle_request(method, path, headers, body, query_params):
    target = headers.get("x-amz-target", "")
    action = target.split(".")[-1] if "." in target else ""
    try:
        data = json.loads(body) if body else {}
    except json.JSONDecodeError:
        return _error("SerializationException", "Invalid JSON")
    handler = _HANDLERS.get(action)
    if handler is None:
        return _error("UnknownOperationException", f"Unknown operation {action}")
    return handler(data)
