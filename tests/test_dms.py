import json
import uuid
from datetime import datetime

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def network(dms, ec2):
    region = ec2.meta.region_name
    vpc = ec2.create_vpc(CidrBlock="10.0.0.0/16")["Vpc"]["VpcId"]
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f"10.0.{n}.0/24", AvailabilityZone=f"{region}{az}")
               ["Subnet"]["SubnetId"] for n, az in enumerate("abc", 1)]
    yield vpc, subnets
    for group in dms.describe_replication_subnet_groups()["ReplicationSubnetGroups"]:
        if group["VpcId"] == vpc:
            dms.delete_replication_subnet_group(
                ReplicationSubnetGroupIdentifier=group["ReplicationSubnetGroupIdentifier"])
    for subnet in subnets:
        ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def _error(exc):
    return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]


def _describe(dms, identifier):
    return dms.describe_replication_subnet_groups(
        Filters=[{"Name": "replication-subnet-group-id", "Values": [identifier]}])["ReplicationSubnetGroups"]


def test_dms_replication_subnet_group_lifecycle(dms, network):
    vpc, subnets = network
    region = dms.meta.region_name
    gid = f"sg-{uuid.uuid4().hex[:8]}"
    arn = f"arn:aws:dms:{region}:000000000000:subgrp:{gid}"
    created = dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="example",
        SubnetIds=subnets[:2], Tags=[{"Key": "Name", "Value": "example"}])["ReplicationSubnetGroup"]
    expected = {
        "IsReadOnly": False,
        "ReplicationSubnetGroupDescription": "example",
        "ReplicationSubnetGroupIdentifier": gid,
        "SubnetGroupStatus": "Complete",
        "Subnets": [{"SubnetAvailabilityZone": {"Name": f"{region}{az}"}, "SubnetIdentifier": subnet,
                     "SubnetStatus": "Active"} for az, subnet in zip("ab", subnets)],
        "SupportedNetworkTypes": ["IPV4"],
        "VpcId": vpc,
    }
    assert {key: created[key] for key in expected} == expected
    assert _describe(dms, gid) == [created]
    assert _describe(dms, f"{gid}-missing") == []

    assert dms.list_tags_for_resource(ResourceArn=arn)["TagList"] == [{"Key": "Name", "Value": "example"}]
    dms.add_tags_to_resource(ResourceArn=arn, Tags=[{"Key": "Name", "Value": "two"}, {"Key": "Extra", "Value": "one"}])
    tags = {t["Key"]: t["Value"] for t in dms.list_tags_for_resource(ResourceArn=arn)["TagList"]}
    assert tags == {"Name": "two", "Extra": "one"}
    dms.remove_tags_from_resource(ResourceArn=arn, TagKeys=["Name"])
    assert dms.list_tags_for_resource(ResourceArn=arn)["TagList"] == [{"Key": "Extra", "Value": "one"}]

    modified = dms.modify_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="changed",
        SubnetIds=subnets[:2])["ReplicationSubnetGroup"]
    assert modified["ReplicationSubnetGroupDescription"] == "changed"
    dms.modify_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid, SubnetIds=subnets[1:])
    group = _describe(dms, gid)[0]
    assert group["ReplicationSubnetGroupDescription"] == "changed"
    assert {s["SubnetIdentifier"] for s in group["Subnets"]} == set(subnets[1:])

    dms.delete_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid)
    assert _describe(dms, gid) == []


def test_dms_replication_subnet_group_errors(dms, network):
    _, subnets = network
    gid = f"sg-{uuid.uuid4().hex[:8]}"
    arn = f"arn:aws:dms:{dms.meta.region_name}:000000000000:subgrp:{gid}"
    unknown = "subnet-0123456789abcdef0"

    def create(subnet_ids):
        return dms.create_replication_subnet_group(
            ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="example", SubnetIds=subnet_ids)

    with pytest.raises(ClientError) as exc:
        create([])
    assert _error(exc) == ("InvalidParameterValueException", "subnets is required and should not be empty.")
    with pytest.raises(ClientError) as exc:
        create([subnets[0], unknown])
    code, message = _error(exc)
    assert code == "ResourceNotFoundFault"
    assert message.startswith("Some of the subnet id(s) are invalid: [")
    assert f"]:The subnet ID '{unknown}' does not exist" in message
    assert _describe(dms, gid) == []

    missing = ("ResourceNotFoundFault", f"Replication Subnet Group '{gid}' does not exist.")
    with pytest.raises(ClientError) as exc:
        dms.modify_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid, SubnetIds=subnets[:2])
    assert _error(exc) == missing
    with pytest.raises(ClientError) as exc:
        dms.delete_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid)
    assert _error(exc) == missing
    with pytest.raises(ClientError) as exc:
        dms.list_tags_for_resource(ResourceArn=arn)
    assert _error(exc) == ("InvalidParameterValueException",
                           f"Unable to find a subnet group matching the resource name: {arn}")

    create(subnets[:2])
    with pytest.raises(ClientError) as exc:
        create(subnets[:2])
    assert _error(exc) == ("ResourceAlreadyExistsFault", f"The Replication Subnet Group '{gid}' already exists.")
    dms.delete_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid)


@pytest.fixture
def replication_instance(dms, ec2, network):
    vpc, subnets = network
    name = f"dms-{uuid.uuid4().hex[:8]}"
    group = ec2.create_security_group(GroupName=name, Description="example", VpcId=vpc)["GroupId"]
    dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=name, ReplicationSubnetGroupDescription="example", SubnetIds=subnets[:2])
    params = {
        "ReplicationInstanceIdentifier": name, "ReplicationInstanceClass": "dms.t3.medium", "AllocatedStorage": 50,
        "EngineVersion": "3.6.1", "AutoMinorVersionUpgrade": False, "MultiAZ": False, "PubliclyAccessible": False,
        "ReplicationSubnetGroupIdentifier": name, "VpcSecurityGroupIds": [group],
        "Tags": [{"Key": "Name", "Value": "example"}]}
    created = dms.create_replication_instance(**params)["ReplicationInstance"]
    yield params, created
    try:
        dms.delete_replication_instance(ReplicationInstanceArn=created["ReplicationInstanceArn"])
    except dms.exceptions.ResourceNotFoundFault:
        pass
    ec2.delete_security_group(GroupId=group)


@pytest.fixture
def endpoints(dms):
    name = f"dms-{uuid.uuid4().hex[:8]}"
    connection = {"Username": "dms_user", "ServerName": "db.example.com", "Port": 5432, "DatabaseName": "example"}
    source = dms.create_endpoint(
        EndpointIdentifier=f"{name}-SOURCE", EndpointType="source", EngineName="aurora-postgresql", SslMode="require",
        Password="secret", **connection, Tags=[{"Key": "Name", "Value": "example"}],
        PostgreSQLSettings={**connection, "Password": "secret", "SlotName": "example", "HeartbeatFrequency": 1,
                            "ServiceAccessRoleArn": "arn:aws:iam::000000000000:role/login"})["Endpoint"]
    target = dms.create_endpoint(
        EndpointIdentifier=f"{name}-target", EndpointType="target", EngineName="s3",
        S3Settings={"BucketName": "example", "ServiceAccessRoleArn": "arn:aws:iam::000000000000:role/publish",
                    "DataFormat": "parquet", "CdcMaxBatchInterval": 60})["Endpoint"]
    yield name, source, target
    for endpoint in (source, target):
        dms.delete_endpoint(EndpointArn=endpoint["EndpointArn"])


def _filter(name, value):
    return [{"Name": name, "Values": [value]}]


def _assert_tags(dms, arn, expected):
    assert dms.list_tags_for_resource(ResourceArn=arn)["TagList"] == expected
    dms.add_tags_to_resource(ResourceArn=arn, Tags=[{"Key": "Team", "Value": "one"}])
    dms.remove_tags_from_resource(ResourceArn=arn, TagKeys=["Name"])
    assert dms.list_tags_for_resource(ResourceArn=arn)["TagList"] == [{"Key": "Team", "Value": "one"}]


def test_dms_identifiers_are_lowercased(dms, network):
    _, subnets = network
    gid = f"SG-{uuid.uuid4().hex[:8]}"
    created = dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="example",
        SubnetIds=subnets[:2])["ReplicationSubnetGroup"]
    assert created["ReplicationSubnetGroupIdentifier"] == gid.lower()
    assert _describe(dms, gid) == [created]
    dms.delete_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid)
    assert _describe(dms, gid) == []


def test_dms_instance_and_task_identifiers_are_lowercased(dms, replication_instance, endpoints):
    params, _ = replication_instance
    name, source, target = endpoints
    instance = dms.create_replication_instance(
        **{**params, "ReplicationInstanceIdentifier": f"{name}-UPPER"})["ReplicationInstance"]
    task = dms.create_replication_task(
        ReplicationTaskIdentifier=f"{name}-UPPER", MigrationType="cdc", TableMappings=_mappings("orders"),
        ReplicationInstanceArn=instance["ReplicationInstanceArn"], SourceEndpointArn=source["EndpointArn"],
        TargetEndpointArn=target["EndpointArn"])["ReplicationTask"]
    dms.delete_replication_task(ReplicationTaskArn=task["ReplicationTaskArn"])
    dms.delete_replication_instance(ReplicationInstanceArn=instance["ReplicationInstanceArn"])
    assert instance["ReplicationInstanceIdentifier"] == task["ReplicationTaskIdentifier"] == f"{name}-upper"


def test_dms_endpoint_rename_to_a_used_identifier(dms, endpoints):
    name, source, target = endpoints
    arn = source["EndpointArn"]
    _refused(dms.modify_endpoint, "ResourceAlreadyExistsFault",
             f'ReplicationEndpoint "{name}-target" already in use.', EndpointArn=arn, Port=5433,
             EndpointIdentifier=f"{name}-TARGET")
    assert dms.describe_endpoints(Filters=_filter("endpoint-arn", arn))["Endpoints"] == [source]
    assert dms.modify_endpoint(EndpointArn=arn, EndpointIdentifier=f"{name}-SOURCE")["Endpoint"] == source


def test_dms_replication_instance_lifecycle(dms, ec2, network, replication_instance):
    vpc, _ = network
    params, created = replication_instance
    name, arn = params["ReplicationInstanceIdentifier"], created["ReplicationInstanceArn"]
    assert created["ReplicationInstanceStatus"] == "creating"
    by_id = _filter("replication-instance-id", name)
    instance = dms.describe_replication_instances(Filters=by_id)["ReplicationInstances"][0]
    echoed = ("ReplicationInstanceIdentifier", "ReplicationInstanceClass", "AllocatedStorage", "EngineVersion",
              "AutoMinorVersionUpgrade", "MultiAZ", "PubliclyAccessible")
    assert {key: instance[key] for key in echoed} == {key: params[key] for key in echoed}
    assert instance["ReplicationInstanceStatus"] == "available"
    assert instance["ReplicationSubnetGroup"]["ReplicationSubnetGroupIdentifier"] == name
    assert instance["ReplicationSubnetGroup"]["VpcId"] == vpc
    assert instance["VpcSecurityGroups"] == [
        {"Status": "active", "VpcSecurityGroupId": params["VpcSecurityGroupIds"][0]}]
    assert instance["ReplicationInstancePrivateIpAddresses"] == [instance["ReplicationInstancePrivateIpAddress"]]

    modified = dms.modify_replication_instance(
        ReplicationInstanceArn=arn, ReplicationInstanceClass="dms.t3.large", AllocatedStorage=60,
        PreferredMaintenanceWindow="mon:06:00-mon:07:00", ApplyImmediately=True)["ReplicationInstance"]
    assert modified["PendingModifiedValues"] == {
        "ReplicationInstanceClass": "dms.t3.large", "AllocatedStorage": 60}
    assert (modified["ReplicationInstanceClass"], modified["AllocatedStorage"]) == ("dms.t3.medium", 50)
    assert modified["PreferredMaintenanceWindow"] == "mon:06:00-mon:07:00"
    instance = dms.describe_replication_instances(Filters=by_id)["ReplicationInstances"][0]
    assert instance["ReplicationInstanceClass"] == "dms.t3.large"
    assert instance["PendingModifiedValues"] == {}
    default = ec2.describe_security_groups(Filters=[
        {"Name": "vpc-id", "Values": [vpc]}, {"Name": "group-name", "Values": ["default"]}])["SecurityGroups"][0]
    modified = dms.modify_replication_instance(
        ReplicationInstanceArn=arn, VpcSecurityGroupIds=[default["GroupId"]])["ReplicationInstance"]
    assert modified["VpcSecurityGroups"] == [
        {"Status": "removing", "VpcSecurityGroupId": params["VpcSecurityGroupIds"][0]},
        {"Status": "adding", "VpcSecurityGroupId": default["GroupId"]}]
    instance = dms.describe_replication_instances(Filters=by_id)["ReplicationInstances"][0]
    assert instance["VpcSecurityGroups"] == [{"Status": "active", "VpcSecurityGroupId": default["GroupId"]}]
    _assert_tags(dms, arn, params["Tags"])

    with pytest.raises(ClientError) as exc:
        dms.create_replication_instance(**params)
    assert _error(exc) == ("ResourceAlreadyExistsFault", "The specified ReplicationInstance is already in use.")
    with pytest.raises(ClientError) as exc:
        dms.create_replication_instance(**{**params, "ReplicationInstanceIdentifier": f"{name}-other",
                                           "ReplicationSubnetGroupIdentifier": f"{name}-missing"})
    assert _error(exc) == ("InvalidParameterValueException",
                           f"Replication Subnet Group '{name}-missing' does not exist.")
    _refused(dms.create_replication_instance, "InvalidSubnet",
             "No default subnet detected in VPC. Please contact AWS Support to recreate default Subnets.",
             ReplicationInstanceIdentifier=f"{name}-other", ReplicationInstanceClass="dms.t3.medium")


def test_dms_answers_have_every_field(dms, replication_instance, replication_task):
    params, task = replication_task
    _, instance = replication_instance
    created = {
        "AllocatedStorage", "AutoMinorVersionUpgrade", "AvailabilityZone", "EngineVersion", "KmsKeyId", "MultiAZ",
        "NetworkType", "PendingModifiedValues", "PreferredMaintenanceWindow", "PubliclyAccessible",
        "ReplicationInstanceArn", "ReplicationInstanceClass", "ReplicationInstanceIdentifier",
        "ReplicationInstanceStatus", "ReplicationSubnetGroup", "VpcSecurityGroups"}
    assert created <= instance.keys()
    by_arn = _filter("replication-instance-arn", instance["ReplicationInstanceArn"])
    found = dms.describe_replication_instances(Filters=by_arn)["ReplicationInstances"][0]
    assert found.keys() - instance.keys() == {
        "InstanceCreateTime", "ReplicationInstanceIpv6Addresses", "ReplicationInstancePrivateIpAddress",
        "ReplicationInstancePrivateIpAddresses", "ReplicationInstancePublicIpAddresses"}
    assert isinstance(task["ReplicationTaskCreationDate"], datetime)
    endpoint = dms.describe_endpoints(Filters=_filter("endpoint-arn", params["SourceEndpointArn"]))["Endpoints"][0]
    assert endpoint["IsReadOnly"] is False


def test_dms_subnet_group_moves_to_another_vpc(dms, ec2, network):
    vpc, subnets = network
    region = dms.meta.region_name
    gid = f"sg-{uuid.uuid4().hex[:8]}"
    other = ec2.create_vpc(CidrBlock="10.1.0.0/16")["Vpc"]["VpcId"]
    moved = [ec2.create_subnet(VpcId=other, CidrBlock=f"10.1.{n}.0/24", AvailabilityZone=f"{region}{az}")
             ["Subnet"]["SubnetId"] for n, az in enumerate("ab", 1)]
    created = dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="example",
        SubnetIds=subnets[:2])["ReplicationSubnetGroup"]
    dms.modify_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid, SubnetIds=moved)
    group = _describe(dms, gid)[0]
    dms.delete_replication_subnet_group(ReplicationSubnetGroupIdentifier=gid)
    for subnet in moved:
        ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=other)
    assert (created["VpcId"], group["VpcId"]) == (vpc, other)
    assert [subnet["SubnetIdentifier"] for subnet in group["Subnets"]] == moved


def test_dms_instance_shows_changes_to_its_subnet_group(dms, network, replication_instance):
    _, subnets = network
    params, created = replication_instance
    dms.modify_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=params["ReplicationSubnetGroupIdentifier"],
        ReplicationSubnetGroupDescription="changed", SubnetIds=subnets)
    by_arn = _filter("replication-instance-arn", created["ReplicationInstanceArn"])
    group = dms.describe_replication_instances(Filters=by_arn)["ReplicationInstances"][0]["ReplicationSubnetGroup"]
    assert group["ReplicationSubnetGroupDescription"] == "changed"
    assert [subnet["SubnetIdentifier"] for subnet in group["Subnets"]] == subnets


def test_dms_renames(dms, replication_instance, replication_task):
    _, instance = replication_instance
    params, task = replication_task
    new = f"{params['ReplicationTaskIdentifier']}-new"
    for modify, describe, name, kind, arn in (
        (dms.modify_replication_instance, dms.describe_replication_instances,
         "replication-instance", "ReplicationInstance", instance["ReplicationInstanceArn"]),
        (dms.modify_endpoint, dms.describe_endpoints, "endpoint", "Endpoint", params["SourceEndpointArn"]),
        (dms.modify_replication_task, dms.describe_replication_tasks,
         "replication-task", "ReplicationTask", task["ReplicationTaskArn"]),
    ):
        renamed = modify(**{f"{kind}Arn": arn, f"{kind}Identifier": new.upper()})[kind]
        assert (renamed[f"{kind}Identifier"], renamed[f"{kind}Arn"]) == (new, arn)
        assert renamed.get("PendingModifiedValues", {}) == {}
        for filters in (_filter(f"{name}-id", new), _filter(f"{name}-arn", arn)):
            assert [found[f"{kind}Identifier"] for found in describe(Filters=filters)[f"{kind}s"]] == [new]


def test_dms_task_settings_are_merged(dms, replication_task):
    _, task = replication_task
    arn = task["ReplicationTaskArn"]
    for settings in ({"FullLoadSettings": {"MaxFullLoadSubTasks": 4}, "Logging": {"EnableLogging": True}},
                     {"FullLoadSettings": {"CommitRate": 5000}}):
        modified = dms.modify_replication_task(
            ReplicationTaskArn=arn, ReplicationTaskSettings=json.dumps(settings))["ReplicationTask"]
    merged = json.loads(modified["ReplicationTaskSettings"])
    assert merged["FullLoadSettings"] == {"MaxFullLoadSubTasks": 4, "CommitRate": 5000}
    assert merged["Logging"]["EnableLogging"] is True
    for settings in ("[1]", "not json"):
        modified = dms.modify_replication_task(ReplicationTaskArn=arn, ReplicationTaskSettings=settings)
        assert modified["ReplicationTask"]["ReplicationTaskSettings"] == settings


def test_dms_tasks_without_settings(dms, replication_task):
    _, task = replication_task
    arn = task["ReplicationTaskArn"]
    dms.modify_replication_task(ReplicationTaskArn=arn, ReplicationTaskSettings="{}")
    by_arn = _filter("replication-task-arn", arn)
    full = dms.describe_replication_tasks(Filters=by_arn, WithoutSettings=False)["ReplicationTasks"][0]
    short = dms.describe_replication_tasks(Filters=by_arn, WithoutSettings=True)["ReplicationTasks"][0]
    assert full.keys() - short.keys() == {"ReplicationTaskSettings", "TableMappings"}
    assert short == {key: full[key] for key in short}


def test_dms_tasks_of_an_instance(dms, replication_instance, replication_task):
    _, instance = replication_instance
    _, task = replication_task
    found = dms.describe_replication_tasks(
        Filters=_filter("replication-instance-arn", instance["ReplicationInstanceArn"]))["ReplicationTasks"]
    assert [item["ReplicationTaskArn"] for item in found] == [task["ReplicationTaskArn"]]


def test_dms_endpoint_lifecycle(dms, endpoints):
    name, source, target = endpoints
    modified = dms.modify_endpoint(
        EndpointArn=target["EndpointArn"], EngineName="s3", S3Settings={"CdcMaxBatchInterval": 120})["Endpoint"]
    assert modified == {**target, "S3Settings": {**target["S3Settings"], "CdcMaxBatchInterval": 120}}
    assert source["EndpointIdentifier"] == f"{name}-source"
    assert (source["EndpointType"], source["Status"], source["SslMode"]) == ("SOURCE", "active", "require")
    assert source["ServiceAccessRoleArn"] == "arn:aws:iam::000000000000:role/login"
    assert "Password" not in source and "Password" not in source["PostgreSQLSettings"]
    assert (target["EndpointType"], target["SslMode"]) == ("TARGET", "none")
    assert target["ServiceAccessRoleArn"] == "arn:aws:iam::000000000000:role/publish"
    assert "KmsKeyId" in source and "KmsKeyId" not in target
    by_id = _filter("endpoint-id", f"{name}-source")
    assert dms.describe_endpoints(Filters=by_id)["Endpoints"] == [source]

    dms.modify_endpoint(EndpointArn=source["EndpointArn"], PostgreSQLSettings={"HeartbeatFrequency": 5})
    modified = dms.describe_endpoints(Filters=by_id)["Endpoints"][0]
    assert modified["PostgreSQLSettings"] == {**source["PostgreSQLSettings"], "HeartbeatFrequency": 5}
    dms.modify_endpoint(EndpointArn=source["EndpointArn"], Port=5433, Password="changed")
    modified = dms.describe_endpoints(Filters=by_id)["Endpoints"][0]
    assert "Password" not in modified and "Password" not in modified["PostgreSQLSettings"]
    assert modified["Port"] == modified["PostgreSQLSettings"]["Port"] == 5433
    _refused(dms.describe_replication_tasks, "ResourceNotFoundFault",
             "No Replication Tasks found using filtered Endpoints.",
             Filters=_filter("endpoint-arn", source["EndpointArn"]))
    _assert_tags(dms, source["EndpointArn"], [{"Key": "Name", "Value": "example"}])

    with pytest.raises(ClientError) as exc:
        dms.create_endpoint(EndpointIdentifier=f"{name}-source", EndpointType="source", EngineName="aurora-postgresql")
    assert _error(exc) == ("ResourceAlreadyExistsFault", f'ReplicationEndpoint "{name}-source" already in use.')


def _mappings(table):
    return json.dumps({"rules": [{
        "rule-type": "selection", "rule-id": "1", "rule-name": "1", "rule-action": "explicit",
        "object-locator": {"schema-name": "public", "table-name": table}}]})


@pytest.fixture
def replication_task(dms, replication_instance, endpoints):
    _, instance = replication_instance
    name, source, target = endpoints
    params = {
        "ReplicationTaskIdentifier": name, "MigrationType": "cdc", "TableMappings": _mappings("orders"),
        "ReplicationInstanceArn": instance["ReplicationInstanceArn"], "SourceEndpointArn": source["EndpointArn"],
        "TargetEndpointArn": target["EndpointArn"], "Tags": [{"Key": "Name", "Value": "example"}],
        "ReplicationTaskSettings": json.dumps({"Logging": {"EnableLogging": True}})}
    created = dms.create_replication_task(**params)["ReplicationTask"]
    yield params, created
    try:
        dms.delete_replication_task(ReplicationTaskArn=created["ReplicationTaskArn"])
    except dms.exceptions.ResourceNotFoundFault:
        pass


def test_dms_replication_task_lifecycle(dms, replication_task, endpoints):
    params, created = replication_task
    name, source, target = endpoints
    arn = created["ReplicationTaskArn"]
    assert created["Status"] == "creating"
    by_id = _filter("replication-task-id", name)
    task = dms.describe_replication_tasks(Filters=by_id)["ReplicationTasks"][0]
    assert task["Status"] == "ready"
    assert {key: task[key] for key in params if key != "Tags"} == {
        key: value for key, value in params.items() if key != "Tags"}
    for endpoint in (source, target):
        assert dms.describe_replication_tasks(
            Filters=_filter("endpoint-arn", endpoint["EndpointArn"]))["ReplicationTasks"] == [task]
    with pytest.raises(ClientError) as exc:
        dms.create_replication_task(**params)
    assert _error(exc) == ("ResourceAlreadyExistsFault", f'ReplicationTask "{name}" already in use.')

    modified = dms.modify_replication_task(
        ReplicationTaskArn=arn, MigrationType="cdc", TableMappings=_mappings("customers"))["ReplicationTask"]
    assert modified["Status"] == "modifying"
    task = dms.describe_replication_tasks(Filters=by_id)["ReplicationTasks"][0]
    assert (task["Status"], task["TableMappings"]) == ("ready", _mappings("customers"))
    assert task["ReplicationTaskSettings"] == params["ReplicationTaskSettings"]
    _assert_tags(dms, arn, params["Tags"])

    assert dms.delete_replication_task(ReplicationTaskArn=arn)["ReplicationTask"]["Status"] == "deleting"
    with pytest.raises(ClientError) as exc:
        dms.describe_replication_tasks(Filters=by_id)
    assert _error(exc) == ("ResourceNotFoundFault", "No Tasks found matching provided filters")


def _refused(operation, code, message, **params):
    with pytest.raises(ClientError) as exc:
        operation(**params)
    assert _error(exc) == (code, message)


def test_dms_subnet_group_needs_one_vpc_and_two_zones(dms, ec2, network):
    vpc, subnets = network
    region = ec2.meta.region_name
    gid = f"sg-{uuid.uuid4().hex[:8]}"
    other_vpc = ec2.create_vpc(CidrBlock="10.1.0.0/16")["Vpc"]["VpcId"]
    other = ec2.create_subnet(VpcId=other_vpc, CidrBlock="10.1.1.0/24", AvailabilityZone=f"{region}b")["Subnet"]["SubnetId"]
    dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="example", SubnetIds=subnets[:2])
    create = {"ReplicationSubnetGroupIdentifier": f"{gid}-new", "ReplicationSubnetGroupDescription": "example"}
    try:
        for operation, params in ((dms.create_replication_subnet_group, create),
                                  (dms.modify_replication_subnet_group, {"ReplicationSubnetGroupIdentifier": gid})):
            _refused(operation, "InvalidParameterValueException",
                     f"Subnet has different VPC Id: {vpc} than{other_vpc}", SubnetIds=[subnets[0], other], **params)
            with pytest.raises(ClientError) as exc:
                operation(SubnetIds=subnets[:1], **params)
            code, message = _error(exc)
            assert code == "ReplicationSubnetGroupDoesNotCoverEnoughAZs"
            assert message.endswith(f"Current AZ coverage: 1. Valid availability zones are: "
                                    f"[{region}a, {region}b, {region}c]")
    finally:
        ec2.delete_subnet(SubnetId=other)
        ec2.delete_vpc(VpcId=other_vpc)
    assert {s["SubnetIdentifier"] for s in _describe(dms, gid)[0]["Subnets"]} == set(subnets[:2])
    assert _describe(dms, f"{gid}-new") == []


def test_dms_resources_in_use_are_kept(dms, replication_instance, endpoints, replication_task):
    params, instance = replication_instance
    _, source, target = endpoints
    name = params["ReplicationInstanceIdentifier"]
    _refused(dms.delete_replication_subnet_group, "InvalidResourceStateFault",
             f"Cannot delete the subnet group '{name}' because at least one replication instance: {name} "
             "is still using it.", ReplicationSubnetGroupIdentifier=name)
    _refused(dms.delete_replication_instance, "InvalidResourceStateFault",
             f"Replication Instance '{name}' has one or more replication tasks.",
             ReplicationInstanceArn=instance["ReplicationInstanceArn"])
    for endpoint in (source, target):
        arn = endpoint["EndpointArn"]
        _refused(dms.delete_endpoint, "InvalidResourceStateFault",
                 f"Endpoint {arn} is part of one or more ReplicationTasks.", EndpointArn=arn)


def test_dms_task_references_must_exist(dms, replication_task):
    params, _ = replication_task
    params = {**params, "ReplicationTaskIdentifier": f"{params['ReplicationTaskIdentifier']}-new"}
    for field, code, message in (
        ("ReplicationInstanceArn", "InvalidParameterValueException", "Replication Instance ARN:{} does not exist"),
        ("SourceEndpointArn", "ResourceNotFoundFault", "Endpoint ARN:{} does not exist"),
        ("TargetEndpointArn", "ResourceNotFoundFault", "Endpoint ARN:{} does not exist"),
    ):
        arn = params[field][:-26] + "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        _refused(dms.create_replication_task, code, message.format(arn), **{**params, field: arn})


def test_dms_filters(dms, endpoints):
    name, source, target = endpoints
    for filters, expected in (
        (_filter("endpoint-arn", target["EndpointArn"]), [target]),
        (_filter("endpoint-id", f"{name}-source"), [source]),
    ):
        assert dms.describe_endpoints(Filters=filters)["Endpoints"] == expected
    assert source in dms.describe_endpoints()["Endpoints"]
    _refused(dms.describe_endpoints, "ResourceNotFoundFault", "No Endpoints found matching provided filters",
             Filters=_filter("endpoint-arn", target["EndpointArn"]) + _filter("endpoint-id", f"{name}-source"))
    for operation in (dms.describe_replication_subnet_groups, dms.describe_replication_instances,
                      dms.describe_endpoints, dms.describe_replication_tasks):
        _refused(operation, "InvalidParameterValueException", "Unrecognized filter name: made-up",
                 Filters=_filter("made-up", "x"))


def test_dms_tag_calls_accept_an_arn_without_account(dms, network):
    _, subnets = network
    gid = f"sg-{uuid.uuid4().hex[:8]}"
    dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=gid, ReplicationSubnetGroupDescription="example", SubnetIds=subnets[:2],
        Tags=[{"Key": "Name", "Value": "example"}])
    arn = f"arn:aws:dms:{dms.meta.region_name}::subgrp:{gid}"
    _assert_tags(dms, arn, [{"Key": "Name", "Value": "example"}])


def test_dms_tag_calls_check_the_arn_and_the_key(dms, endpoints):
    name, source, _ = endpoints
    arn = source["EndpointArn"]
    region = dms.meta.region_name
    for wrong in (arn.replace(":000000000000:", ":111111111111:"), arn.replace(f":{region}:", ":eu-west-3:")):
        _refused(dms.list_tags_for_resource, "InvalidParameterValueException",
                 f"Invalid value {wrong} for ResourceArn", ResourceArn=wrong)
    wrong = arn.replace(":dms:", ":rds:")
    for operation, params in ((dms.list_tags_for_resource, {}), (dms.remove_tags_from_resource, {"TagKeys": ["Name"]}),
                              (dms.add_tags_to_resource, {"Tags": [{"Key": "a", "Value": "b"}]})):
        _refused(operation, "InvalidParameterValueException", f"Invalid resource name:  {wrong}",
                 ResourceArn=wrong, **params)
    keyless = ("InvalidParameterValueException", "Tag’s ‘Key’ attribute value should not be null.")
    _refused(dms.add_tags_to_resource, *keyless, ResourceArn=arn, Tags=[{"Value": "one"}])
    _refused(dms.create_endpoint, *keyless, EndpointIdentifier=f"{name}-new", EndpointType="source",
             EngineName="aurora-postgresql", Tags=[{"Value": "one"}])
    _refused(dms.describe_endpoints, "ResourceNotFoundFault", "No Endpoints found matching provided filters",
             Filters=_filter("endpoint-id", f"{name}-new"))


def test_dms_creates_refuse_a_tag_without_key(dms, network, replication_instance, replication_task):
    _, subnets = network
    instance, _ = replication_instance
    task, _ = replication_task
    new = f"dms-{uuid.uuid4().hex[:8]}"
    for operation, params in (
        (dms.create_replication_subnet_group, {
            "ReplicationSubnetGroupIdentifier": new, "ReplicationSubnetGroupDescription": "example",
            "SubnetIds": subnets[:2]}),
        (dms.create_replication_instance, {**instance, "ReplicationInstanceIdentifier": new}),
        (dms.create_replication_task, {**task, "ReplicationTaskIdentifier": new}),
    ):
        _refused(operation, "InvalidParameterValueException", "Tag’s ‘Key’ attribute value should not be null.",
                 **{**params, "Tags": [{"Value": "one"}]})


def test_dms_a_tag_without_a_value_gets_an_empty_one(dms):
    arn = dms.create_endpoint(
        EndpointIdentifier=f"dms-{uuid.uuid4().hex[:8]}", EndpointType="source", EngineName="postgres",
        Tags=[{"Key": "bare"}, {"Key": "full", "Value": "one"}])["Endpoint"]["EndpointArn"]
    try:
        assert dms.list_tags_for_resource(ResourceArn=arn)["TagList"] == [
            {"Key": "bare", "Value": ""}, {"Key": "full", "Value": "one"}]
        dms.add_tags_to_resource(ResourceArn=arn, Tags=[{"Key": "late"}, {"Key": "full"}])
        assert dms.list_tags_for_resource(ResourceArn=arn)["TagList"] == [
            {"Key": "bare", "Value": ""}, {"Key": "full", "Value": ""}, {"Key": "late", "Value": ""}]
    finally:
        dms.delete_endpoint(EndpointArn=arn)


def test_dms_deletes_remove_the_tags(dms, network, replication_instance, endpoints):
    _, subnets = network
    _, instance = replication_instance
    name, source, target = endpoints
    dms.create_replication_subnet_group(
        ReplicationSubnetGroupIdentifier=f"{name}-tags", ReplicationSubnetGroupDescription="example",
        SubnetIds=subnets[:2], Tags=[{"Key": "Name", "Value": "example"}])
    dms.delete_replication_subnet_group(ReplicationSubnetGroupIdentifier=f"{name}-tags")
    arn = f"arn:aws:dms:{dms.meta.region_name}:000000000000:subgrp:{name}-tags"
    _refused(dms.list_tags_for_resource, "InvalidParameterValueException",
             f"Unable to find a subnet group matching the resource name: {arn}", ResourceArn=arn)
    task = dms.create_replication_task(
        ReplicationTaskIdentifier=f"{name}-tags", MigrationType="cdc", TableMappings=_mappings("orders"),
        ReplicationInstanceArn=instance["ReplicationInstanceArn"], SourceEndpointArn=source["EndpointArn"],
        TargetEndpointArn=target["EndpointArn"],
        Tags=[{"Key": "Name", "Value": "example"}])["ReplicationTask"]
    arn = task["ReplicationTaskArn"]
    dms.delete_replication_task(ReplicationTaskArn=arn)
    _refused(dms.list_tags_for_resource, "ResourceNotFoundFault",
             f"Could not find a ReplicationTask matching the resource name: {arn}", ResourceArn=arn)


@pytest.mark.parametrize("other", [{"aws_access_key_id": "111111111111"}, {"region_name": "eu-west-1"}])
def test_dms_accounts_and_regions_are_separate(dms, endpoints, other):
    _, source, _ = endpoints
    client = boto3.client("dms", **{
        "endpoint_url": dms.meta.endpoint_url, "region_name": dms.meta.region_name,
        "aws_access_key_id": "test", "aws_secret_access_key": "test", **other})
    arn = source["EndpointArn"]
    assert client.describe_endpoints()["Endpoints"] == []
    _refused(client.list_tags_for_resource, "InvalidParameterValueException",
             f"Invalid value {arn} for ResourceArn", ResourceArn=arn)
    _refused(client.delete_endpoint, "ResourceNotFoundFault", f"Endpoint for {arn} not found.", EndpointArn=arn)


def test_dms_delete_answers(dms, replication_instance):
    params, instance = replication_instance
    source = dms.create_endpoint(EndpointIdentifier=params["ReplicationInstanceIdentifier"],
                                 EndpointType="source", EngineName="postgres")["Endpoint"]
    arn = instance["ReplicationInstanceArn"]
    deleted = dms.delete_replication_instance(ReplicationInstanceArn=arn)["ReplicationInstance"]
    assert (deleted["ReplicationInstanceArn"], deleted["ReplicationInstanceStatus"]) == (arn, "deleting")
    _refused(dms.list_tags_for_resource, "ResourceNotFoundFault",
             f"Could not find a ReplicationInstance matching the resource name: {arn}", ResourceArn=arn)
    arn = source["EndpointArn"]
    assert dms.delete_endpoint(EndpointArn=arn)["Endpoint"] == {**source, "Status": "deleting"}
    _refused(dms.describe_endpoints, "ResourceNotFoundFault", "No Endpoints found matching provided filters",
             Filters=_filter("endpoint-arn", arn))
    _refused(dms.list_tags_for_resource, "ResourceNotFoundFault",
             f"Could not find a ReplicationEndpoint matching the resource name: {arn}", ResourceArn=arn)


def test_dms_create_endpoint_needs_identifier_engine_and_type(dms):
    client = boto3.client("dms", endpoint_url=dms.meta.endpoint_url, region_name=dms.meta.region_name,
                          aws_access_key_id="test", aws_secret_access_key="test",
                          config=Config(parameter_validation=False))
    params = {"EndpointIdentifier": f"dms-{uuid.uuid4().hex[:8]}", "EndpointType": "source", "EngineName": "postgres"}
    for missing, message in (
        ("EndpointIdentifier", "The parameter EndpointIdentifier must be provided and must not be blank."),
        ("EngineName", "Invalid engine name: null"),
        ("EndpointType", "EndpointType null is invalid."),
    ):
        _refused(client.create_endpoint, "InvalidParameterValueException", message,
                 **{key: value for key, value in params.items() if key != missing})


@pytest.mark.parametrize("engine, display_name", [
    ("aurora-postgresql", "Amazon Aurora PostgreSQL"), ("oracle", "Oracle"), ("postgres", "PostgreSQL"),
    ("s3", "Amazon S3")])
def test_dms_engine_display_names(dms, engine, display_name):
    endpoint = dms.create_endpoint(
        EndpointIdentifier=f"dms-{uuid.uuid4().hex[:8]}", EndpointType="target", EngineName=engine)["Endpoint"]
    dms.delete_endpoint(EndpointArn=endpoint["EndpointArn"])
    assert endpoint["EngineDisplayName"] == display_name


def test_dms_oracle_secrets_are_not_returned(dms):
    settings = {"AsmServer": "asm.example.com:1521/+asm", "SecurityDbEncryptionName": "example"}
    endpoint = dms.create_endpoint(
        EndpointIdentifier=f"dms-{uuid.uuid4().hex[:8]}", EndpointType="source", EngineName="oracle",
        OracleSettings={**settings, "AsmPassword": "secret", "SecurityDbEncryption": "secret"})["Endpoint"]
    try:
        assert endpoint["OracleSettings"] == settings
    finally:
        dms.delete_endpoint(EndpointArn=endpoint["EndpointArn"])


def test_dms_missing_resources(dms):
    def arn(kind):
        return f"arn:aws:dms:{dms.meta.region_name}:000000000000:{kind}:ABCDEFGHIJKLMNOPQRSTUVWXYZ"

    rep, endpoint, task = arn("rep"), arn("endpoint"), arn("task")
    for operation, params, message in (
        (dms.describe_replication_instances, {"Filters": _filter("replication-instance-id", "missing")},
         "No instances found matching provided filters"),
        (dms.describe_replication_instances, {"Filters": _filter("replication-instance-arn", rep)},
         "No instances found matching provided filters"),
        (dms.modify_replication_instance, {"ReplicationInstanceArn": rep}, f"Replication Instance not found: {rep}"),
        (dms.delete_replication_instance, {"ReplicationInstanceArn": rep},
         f"Replication instance for {rep} not found."),
        (dms.list_tags_for_resource, {"ResourceArn": rep},
         f"Could not find a ReplicationInstance matching the resource name: {rep}"),
        (dms.describe_endpoints, {"Filters": _filter("endpoint-id", "missing")},
         "No Endpoints found matching provided filters"),
        (dms.describe_replication_tasks, {"Filters": _filter("replication-task-id", "missing")},
         "No Tasks found matching provided filters"),
        (dms.describe_replication_tasks, {"Filters": _filter("replication-task-arn", task)},
         "No tasks found using provided filter."),
        (dms.describe_replication_tasks, {"Filters": _filter("replication-instance-arn", rep)},
         "Replication Instance not found using provided filter."),
        (dms.modify_endpoint, {"EndpointArn": endpoint}, "Specified endpoint does not exist."),
        (dms.delete_endpoint, {"EndpointArn": endpoint}, f"Endpoint for {endpoint} not found."),
        (dms.list_tags_for_resource, {"ResourceArn": endpoint},
         f"Could not find a ReplicationEndpoint matching the resource name: {endpoint}"),
        (dms.modify_replication_task, {"ReplicationTaskArn": task},
         f"Replication Task does not exist for Arn : {task}"),
        (dms.delete_replication_task, {"ReplicationTaskArn": task}, f"Replication Task for {task} not found."),
        (dms.list_tags_for_resource, {"ResourceArn": task},
         f"Could not find a ReplicationTask matching the resource name: {task}"),
    ):
        with pytest.raises(ClientError) as exc:
            operation(**params)
        assert _error(exc) == ("ResourceNotFoundFault", message)
