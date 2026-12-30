"""OpenSearch Service tests.

Covers the full management plane (13 ops) plus account isolation. The data
plane (real ``opensearchproject/opensearch`` container per domain) is gated
by ``OPENSEARCH_DATAPLANE=1`` and exercised separately when that env var
is set.
"""

import json
import os
import time
import urllib.request
import uuid

import boto3
import pytest
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
REGION = "us-east-1"


def _client(account="test", region=REGION):
    return boto3.client(
        "opensearch",
        endpoint_url=ENDPOINT,
        region_name=region,
        aws_access_key_id=account,
        aws_secret_access_key="test",
    )


def _ec2_client(account="test", region=REGION):
    return boto3.client(
        "ec2",
        endpoint_url=ENDPOINT,
        region_name=region,
        aws_access_key_id=account,
        aws_secret_access_key="test",
    )


@pytest.fixture(scope="module")
def os_client():
    return _client()


def _uid():
    return uuid.uuid4().hex[:6]


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------

def test_opensearch_create_describe_delete(os_client):
    name = f"d-{_uid()}"
    rec = os_client.create_domain(DomainName=name, EngineVersion="OpenSearch_2.13")["DomainStatus"]
    assert rec["DomainName"] == name
    assert rec["EngineVersion"] == "OpenSearch_2.13"
    assert rec["ARN"].startswith("arn:aws:es:")
    assert rec["DomainEndpointOptions"]["EnforceHTTPS"] is True

    desc = os_client.describe_domain(DomainName=name)["DomainStatus"]
    assert desc["DomainName"] == name

    deleted = os_client.delete_domain(DomainName=name)["DomainStatus"]
    assert deleted["Deleted"] is True


def test_opensearch_describe_missing(os_client):
    with pytest.raises(ClientError) as exc:
        os_client.describe_domain(DomainName="nope-xyz")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_opensearch_create_duplicate(os_client):
    name = f"dup-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        with pytest.raises(ClientError) as exc:
            os_client.create_domain(DomainName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceAlreadyExistsException"
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_domains_are_region_scoped():
    east = _client(region=REGION)
    west = _client(region="us-west-2")
    name = f"reg-{_uid()}"

    east_rec = east.create_domain(DomainName=name)["DomainStatus"]
    west_rec = west.create_domain(DomainName=name)["DomainStatus"]
    try:
        assert f":{REGION}:" in east_rec["ARN"]
        assert ":us-west-2:" in west_rec["ARN"]
        assert f".{REGION}.ministack.local" in east_rec["Endpoint"]
        assert ".us-west-2.ministack.local" in west_rec["Endpoint"]

        with pytest.raises(ClientError) as exc:
            east.create_domain(DomainName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceAlreadyExistsException"
    finally:
        east.delete_domain(DomainName=name)
        west.delete_domain(DomainName=name)


def test_opensearch_invalid_name_rejected(os_client):
    """AWS DomainName rules: lowercase, 3-28 chars, alphanumeric + hyphens,
    first char must be a lowercase letter."""
    with pytest.raises(ClientError) as exc:
        os_client.create_domain(DomainName="UpperCase")
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_opensearch_describe_domains_filters_unknown(os_client):
    a = f"d-{_uid()}"
    os_client.create_domain(DomainName=a)
    try:
        out = os_client.describe_domains(DomainNames=[a, "ghost-domain-xyz"])
        names = [d["DomainName"] for d in out["DomainStatusList"]]
        assert a in names
        assert "ghost-domain-xyz" not in names
    finally:
        os_client.delete_domain(DomainName=a)


# ---------------------------------------------------------------------------
# ListDomainNames
# ---------------------------------------------------------------------------

def test_opensearch_list_domain_names_engine_filter(os_client):
    es_name = f"es-{_uid()}"
    os_name = f"os-{_uid()}"
    os_client.create_domain(DomainName=es_name, EngineVersion="Elasticsearch_7.10")
    os_client.create_domain(DomainName=os_name, EngineVersion="OpenSearch_2.11")
    try:
        es_only = {d["DomainName"]: d["EngineType"]
                   for d in os_client.list_domain_names(EngineType="Elasticsearch")["DomainNames"]}
        assert es_only.get(es_name) == "Elasticsearch"
        assert os_name not in es_only
    finally:
        os_client.delete_domain(DomainName=es_name)
        os_client.delete_domain(DomainName=os_name)


def test_opensearch_list_and_describe_are_region_scoped():
    east = _client(region=REGION)
    west = _client(region="us-west-2")
    east_name = f"east-{_uid()}"
    west_name = f"west-{_uid()}"

    east.create_domain(DomainName=east_name)
    west.create_domain(DomainName=west_name)
    try:
        east_names = {d["DomainName"] for d in east.list_domain_names()["DomainNames"]}
        west_names = {d["DomainName"] for d in west.list_domain_names()["DomainNames"]}
        assert east_name in east_names
        assert west_name not in east_names
        assert west_name in west_names
        assert east_name not in west_names

        with pytest.raises(ClientError) as exc:
            west.describe_domain(DomainName=east_name)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        east.delete_domain(DomainName=east_name)
        west.delete_domain(DomainName=west_name)


# ---------------------------------------------------------------------------
# DomainConfig (Update/Describe/Progress)
# ---------------------------------------------------------------------------

def test_opensearch_describe_domain_config_wraps_options_status(os_client):
    name = f"cfg-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        cfg = os_client.describe_domain_config(DomainName=name)["DomainConfig"]
        for key in ("EngineVersion", "ClusterConfig", "EBSOptions",
                    "AccessPolicies", "DomainEndpointOptions"):
            assert key in cfg, f"missing {key}"
            entry = cfg[key]
            assert "Options" in entry, f"{key} missing Options"
            assert "Status" in entry, f"{key} missing Status"
            assert entry["Status"]["State"] == "Active"
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_describe_omits_empty_vpc_options(os_client):
    name = f"novpc-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        desc = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert "VPCOptions" not in desc
        assert desc["Endpoint"]
        assert "Endpoints" not in desc

        cfg = os_client.describe_domain_config(DomainName=name)["DomainConfig"]
        assert "VPCOptions" not in cfg
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_describe_domain_config_skips_unset_vpc_options(os_client):
    name = f"dcfg-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        cfg = os_client.describe_domain_config(DomainName=name)["DomainConfig"]
        assert "VPCOptions" not in cfg
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_describe_with_vpc_returns_endpoints_map(os_client):
    name = f"vpc-{_uid()}"
    vpc_options = {
        "SubnetIds": ["subnet-aaa", "subnet-bbb"],
        "SecurityGroupIds": ["sg-1"],
    }
    rec = os_client.create_domain(DomainName=name, VPCOptions=vpc_options)["DomainStatus"]
    try:
        assert "Endpoint" not in rec
        assert rec["Endpoints"]["vpc"]
        assert rec["VPCOptions"]["SubnetIds"] == vpc_options["SubnetIds"]
        assert rec["VPCOptions"]["SecurityGroupIds"] == vpc_options["SecurityGroupIds"]
        assert rec["VPCOptions"]["VPCId"].startswith("vpc-")
        assert rec["VPCOptions"]["AvailabilityZones"]

        desc = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert "Endpoint" not in desc
        assert desc["Endpoints"]["vpc"] == rec["Endpoints"]["vpc"]
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_update_domain_to_vpc_swaps_endpoint_shape(os_client):
    name = f"uvpc-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        before = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert before["Endpoint"]
        assert "Endpoints" not in before

        vpc_options = {
            "SubnetIds": ["subnet-upd"],
            "SecurityGroupIds": ["sg-upd"],
        }
        os_client.update_domain_config(DomainName=name, VPCOptions=vpc_options)

        after = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert "Endpoint" not in after
        assert after["Endpoints"]["vpc"] == before["Endpoint"]
        assert after["VPCOptions"]["SubnetIds"] == vpc_options["SubnetIds"]
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_update_domain_config_persists(os_client):
    name = f"upd-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        new_cluster = {
            "InstanceType": "r5.large.search",
            "InstanceCount": 3,
            "DedicatedMasterEnabled": True,
            "DedicatedMasterCount": 3,
            "DedicatedMasterType": "m5.large.search",
            "ZoneAwarenessEnabled": True,
            "ZoneAwarenessConfig": {"AvailabilityZoneCount": 3},
            "WarmEnabled": False,
            "ColdStorageOptions": {"Enabled": False},
        }
        out = os_client.update_domain_config(DomainName=name, ClusterConfig=new_cluster)
        assert out["DomainConfig"]["ClusterConfig"]["Options"]["InstanceCount"] == 3
        assert out["DomainConfig"]["ClusterConfig"]["Options"]["InstanceType"] == "r5.large.search"

        cfg = os_client.describe_domain_config(DomainName=name)["DomainConfig"]
        assert cfg["ClusterConfig"]["Options"]["InstanceCount"] == 3
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_update_domain_config_partial_merge(os_client):
    name = f"merge-{_uid()}"
    os_client.create_domain(
        DomainName=name,
        VPCOptions={"SubnetIds": ["subnet-a"], "SecurityGroupIds": ["sg-1"]},
    )
    try:
        out = os_client.update_domain_config(
            DomainName=name,
            ClusterConfig={"InstanceCount": 3},
            EBSOptions={"VolumeSize": 25},
            DomainEndpointOptions={"EnforceHTTPS": False},
            DryRun=False,
        )["DomainConfig"]
        assert out["ClusterConfig"]["Options"]["InstanceCount"] == 3
        assert out["ClusterConfig"]["Options"]["InstanceType"] == "m5.large.search"
        assert out["ClusterConfig"]["Options"]["DedicatedMasterEnabled"] is False
        assert out["EBSOptions"]["Options"] == {
            "EBSEnabled": True,
            "VolumeType": "gp3",
            "VolumeSize": 25,
            "Iops": 3000,
            "Throughput": 125,
        }
        assert out["DomainEndpointOptions"]["Options"] == {
            "EnforceHTTPS": False,
            "TLSSecurityPolicy": "Policy-Min-TLS-1-2-2019-07",
            "CustomEndpointEnabled": False,
        }

        progress = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        completed = progress["CompletedProperties"]
        assert not any(p.startswith("DryRun") for p in completed)
        assert "ClusterConfig.InstanceCount : {\"InstanceCount\":3}" in completed
        assert (
            'EBSOptions : {"EBSEnabled":true,"Iops":3000,"Throughput":125,'
            '"VolumeSize":25,"VolumeType":"gp3"}'
        ) in completed
        assert (
            'DomainEndpointOptions : {"CustomEndpointEnabled":false,"EnforceHTTPS":false,'
            '"TLSSecurityPolicy":"Policy-Min-TLS-1-2-2019-07"}'
        ) in completed

        nested = os_client.update_domain_config(
            DomainName=name,
            ClusterConfig={"ColdStorageOptions": {"Enabled": True}},
            VPCOptions={"SubnetIds": ["subnet-a", "subnet-b"]},
        )["DomainConfig"]
        assert nested["ClusterConfig"]["Options"]["InstanceCount"] == 3
        assert nested["ClusterConfig"]["Options"]["ColdStorageOptions"] == {"Enabled": True}
        assert nested["VPCOptions"]["Options"]["SubnetIds"] == ["subnet-a", "subnet-b"]
        assert nested["VPCOptions"]["Options"]["SecurityGroupIds"] == ["sg-1"]
        assert len(nested["VPCOptions"]["Options"]["AvailabilityZones"]) == 2

        os_client.update_domain_config(
            DomainName=name,
            AdvancedOptions={"rest.action.multi.allow_explicit_index": "true"},
        )
        merged_adv = os_client.update_domain_config(
            DomainName=name,
            AdvancedOptions={"indices.fielddata.cache.size": "20"},
        )["DomainConfig"]
        assert merged_adv["AdvancedOptions"]["Options"] == {
            "override_main_response_version": "false",
            "rest.action.multi.allow_explicit_index": "true",
            "indices.fielddata.cache.size": "20",
        }
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_update_domain_config_dry_run(os_client):
    name = f"dry-{_uid()}"
    created = os_client.create_domain(DomainName=name)["DomainStatus"]
    initial_change_id = created["ChangeProgressDetails"]["ChangeId"]
    bg_msg = "This change will require a blue/green deployment."
    dyn_msg = "This change will be applied dynamically and will not require a blue/green deployment."
    none_msg = "No configuration change detected. No deployment action will take place."
    cases = [
        ({"ClusterConfig": {"InstanceType": "r6g.large.search"}}, "Blue/Green", bg_msg),
        ({"AdvancedOptions": {"indices.fielddata.cache.size": "20"}}, "Blue/Green", bg_msg),
        ({"ClusterConfig": {"InstanceCount": 3}}, "DynamicUpdate", dyn_msg),
        ({"EBSOptions": {"VolumeSize": 25}}, "DynamicUpdate", dyn_msg),
        ({"EBSOptions": {"VolumeType": "gp2"}}, "DynamicUpdate", dyn_msg),
        ({"DomainEndpointOptions": {"EnforceHTTPS": False}}, "DynamicUpdate", dyn_msg),
        ({"AccessPolicies": '{"Version":"2012-10-17","Statement":[]}'}, "DynamicUpdate", dyn_msg),
        ({"EBSOptions": {"VolumeSize": 10}}, "None", none_msg),
    ]
    try:
        for kwargs, dep_type, message in cases:
            out = os_client.update_domain_config(DomainName=name, DryRun=True, **kwargs)
            assert out["DryRunResults"] == {"DeploymentType": dep_type, "Message": message}

        preview = os_client.update_domain_config(
            DomainName=name,
            ClusterConfig={"InstanceCount": 3},
            DryRun=True,
        )["DomainConfig"]["ClusterConfig"]["Options"]
        assert preview["InstanceCount"] == 3
        assert preview["InstanceType"] == "m5.large.search"

        live = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert live["ClusterConfig"]["InstanceCount"] == 1
        assert live["ClusterConfig"]["InstanceType"] == "m5.large.search"
        assert live["EBSOptions"]["VolumeSize"] == 10
        assert live["EBSOptions"]["VolumeType"] == "gp3"
        assert live["DomainEndpointOptions"]["EnforceHTTPS"] is True
        assert live["AccessPolicies"] == ""
        assert live["AdvancedOptions"] == {
            "override_main_response_version": "false",
            "rest.action.multi.allow_explicit_index": "true",
        }
        assert live["ChangeProgressDetails"]["ChangeId"] == initial_change_id
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_domain_defaults_match_aws(os_client):
    name = f"defaults-{_uid()}"
    os_client.create_domain(
        DomainName=name,
        EngineVersion="OpenSearch_2.19",
        ClusterConfig={"InstanceType": "t3.small.search", "InstanceCount": 1},
        EBSOptions={"EBSEnabled": True, "VolumeType": "gp3", "VolumeSize": 10},
        AdvancedOptions={"indices.fielddata.cache.size": "40"},
        DomainEndpointOptions={"EnforceHTTPS": False, "TLSSecurityPolicy": "Policy-Min-TLS-1-2-2019-07"},
    )
    try:
        cfg = os_client.describe_domain_config(DomainName=name)["DomainConfig"]
        assert cfg["AdvancedOptions"]["Options"] == {
            "indices.fielddata.cache.size": "40",
            "override_main_response_version": "false",
            "rest.action.multi.allow_explicit_index": "true",
        }
        assert cfg["EBSOptions"]["Options"] == {
            "EBSEnabled": True, "Iops": 3000, "Throughput": 125, "VolumeSize": 10, "VolumeType": "gp3",
        }
        assert cfg["ClusterConfig"]["Options"]["MultiAZWithStandbyEnabled"] is False
        assert "NodeOptions" not in cfg["ClusterConfig"]["Options"]
        assert cfg["DomainEndpointOptions"]["Options"]["CustomEndpointEnabled"] is False
        assert cfg["SoftwareUpdateOptions"]["Options"] == {
            "AutoSoftwareUpdateEnabled": False, "UseLatestServiceSoftwareForBlueGreen": True,
        }

        gp2 = os_client.update_domain_config(
            DomainName=name, EBSOptions={"VolumeType": "gp2"}, DryRun=True,
        )["DomainConfig"]["EBSOptions"]["Options"]
        assert gp2 == {"EBSEnabled": True, "VolumeSize": 10, "VolumeType": "gp2"}

        with pytest.raises(ClientError) as exc:
            os_client.update_domain_config(DomainName=name, EBSOptions={"VolumeSize": 5}, DryRun=True)
        assert exc.value.response["Error"]["Code"] == "LimitExceededException"
        assert exc.value.response["Error"]["Message"] == (
            "Volume size must be between 10 and 100 for t3.small.search instance type "
            "and version OpenSearch_2.19"
        )
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 409

        count = os_client.update_domain_config(
            DomainName=name, ClusterConfig={"InstanceCount": 2}, DryRun=True,
        )["DomainConfig"]["ClusterConfig"]["Options"]
        assert count["InstanceCount"] == 2
        assert count["NodeOptions"] == [{"NodeType": "coordinator", "NodeConfig": {"Enabled": False}}]

        with pytest.raises(ClientError) as exc:
            os_client.create_domain(DomainName=f"small-{_uid()}", EngineVersion="OpenSearch_2.19",
                                    ClusterConfig={"InstanceType": "t3.small.search"},
                                    EBSOptions={"EBSEnabled": True, "VolumeType": "gp3", "VolumeSize": 101})
        assert exc.value.response["Error"]["Code"] == "LimitExceededException"

        policy = json.dumps({"Version": "2012-10-17", "Statement": []})
        stored = os_client.update_domain_config(DomainName=name, AccessPolicies=policy)
        assert stored["DomainConfig"]["AccessPolicies"]["Options"] == '{"Version":"2012-10-17","Statement":[]}'
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_change_progress_stages_and_snapshot_update(os_client):
    name = f"stages-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        os_client.update_domain_config(DomainName=name, EBSOptions={"VolumeSize": 11})
        progress = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        assert progress["CompletedProperties"] == [
            'EBSOptions : {"EBSEnabled":true,"Iops":3000,"Throughput":125,"VolumeSize":11,"VolumeType":"gp3"}'
        ]
        assert progress["TotalNumberOfStages"] == 2
        assert [(s["Name"], s["Status"], s["Description"]) for s in progress["ChangeProgressStages"]] == [
            ("Validation", "COMPLETED", "Validation Succeeded."),
            ("Applying volume related changes", "COMPLETED", "Successfully applied volume related changes."),
        ]

        change_id = progress["ChangeId"]
        out = os_client.update_domain_config(
            DomainName=name, SnapshotOptions={"AutomatedSnapshotStartHour": 3},
        )["DomainConfig"]
        assert out["SnapshotOptions"]["Options"] == {"AutomatedSnapshotStartHour": 3}
        status = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert status["ChangeProgressDetails"]["ChangeId"] == change_id
        after = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        assert after["ChangeId"] == change_id
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_verbose_dry_run_progress(os_client):
    name = f"verbose-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        basic = os_client.update_domain_config(
            DomainName=name, ClusterConfig={"InstanceCount": 2}, DryRun=True, DryRunMode="Basic",
        )
        assert "DryRunProgressStatus" not in basic
        verbose = os_client.update_domain_config(
            DomainName=name, ClusterConfig={"InstanceCount": 2}, DryRun=True, DryRunMode="Verbose",
        )
        started = verbose["DryRunProgressStatus"]
        assert started["DryRunStatus"] == "pending"
        assert started["CreationDate"] == started["UpdateDate"]
        assert started["CreationDate"].endswith("Z")

        progress = os_client.describe_dry_run_progress(DomainName=name, DryRunId=started["DryRunId"])
        assert progress["DryRunProgressStatus"] == {**started, "DryRunStatus": "succeeded"}
        assert progress["DryRunResults"] == verbose["DryRunResults"]
        assert "DryRunConfig" not in progress

        latest = os_client.describe_dry_run_progress(DomainName=name, LoadDryRunConfig=True)
        assert latest["DryRunProgressStatus"]["DryRunId"] == started["DryRunId"]
        assert latest["DryRunConfig"]["ClusterConfig"]["InstanceCount"] == 2

        live = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert live["ClusterConfig"]["InstanceCount"] == 1
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_update_domain_config_dry_run_blue_green_edge_cases(os_client):
    name = f"dry-edge-{_uid()}"
    os_client.create_domain(
        DomainName=name,
        ClusterConfig={
            "InstanceType": "m5.large.search",
            "InstanceCount": 2,
            "DedicatedMasterEnabled": True,
            "DedicatedMasterType": "m5.large.search",
            "DedicatedMasterCount": 2,
            "ZoneAwarenessEnabled": True,
        },
        AutoTuneOptions={"DesiredState": "ENABLED"},
    )
    try:
        rollback = os_client.update_domain_config(
            DomainName=name,
            AutoTuneOptions={
                "DesiredState": "DISABLED",
                "RollbackOnDisable": "DEFAULT_ROLLBACK",
            },
            DryRun=True,
        )
        assert rollback["DryRunResults"]["DeploymentType"] == "Blue/Green"

        no_rollback = os_client.update_domain_config(
            DomainName=name,
            AutoTuneOptions={
                "DesiredState": "DISABLED",
                "RollbackOnDisable": "NO_ROLLBACK",
            },
            DryRun=True,
        )
        assert no_rollback["DryRunResults"]["DeploymentType"] == "DynamicUpdate"

        two_to_three = os_client.update_domain_config(
            DomainName=name,
            ClusterConfig={"DedicatedMasterCount": 3},
            DryRun=True,
        )
        assert two_to_three["DryRunResults"]["DeploymentType"] == "Blue/Green"

        os_client.update_domain_config(
            DomainName=name,
            ClusterConfig={"DedicatedMasterCount": 3},
        )
        three_to_five = os_client.update_domain_config(
            DomainName=name,
            ClusterConfig={"DedicatedMasterCount": 5},
            DryRun=True,
        )
        assert three_to_five["DryRunResults"]["DeploymentType"] == "DynamicUpdate"
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_domain_processing_status_lifecycle(os_client):
    name = f"proc-{_uid()}"
    created = os_client.create_domain(DomainName=name)["DomainStatus"]
    assert created["Processing"] is False
    assert created["DomainProcessingStatus"] == "Active"

    described = os_client.describe_domain(DomainName=name)["DomainStatus"]
    assert described["DomainProcessingStatus"] == "Active"

    deleted = os_client.delete_domain(DomainName=name)["DomainStatus"]
    assert deleted["Deleted"] is True
    assert deleted["Processing"] is True
    assert deleted["DomainProcessingStatus"] == "Deleting"


def test_opensearch_describe_domain_change_progress_missing(os_client):
    with pytest.raises(ClientError) as exc:
        os_client.describe_domain_change_progress(DomainName=f"missing-{_uid()}")
    err = exc.value.response["Error"]
    assert err["Code"] == "BaseException"
    assert err["Message"] == "No progress information found"
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_opensearch_unsigned_update_domain_config_does_not_route_to_s3(os_client):
    """CDK custom-resource REST requests route by path when SigV4 is unavailable."""
    name = f"raw-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        policy = '{"Version":"2012-10-17","Statement":[]}'
        request = urllib.request.Request(
            f"{ENDPOINT}/2021-01-01/opensearch/domain/{name}/config",
            data=json.dumps({"AccessPolicies": policy}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request) as response:
            assert response.headers.get_content_type() == "application/json"
            result = json.load(response)
        assert result["DomainConfig"]["AccessPolicies"]["Options"] == policy
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_describe_domain_change_progress(os_client):
    name = f"prog-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        p0 = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        assert p0["Status"] == "COMPLETED"

        os_client.update_domain_config(DomainName=name, AccessPolicies="{}")
        p1 = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        assert p1["Status"] == "COMPLETED"
        assert p1["CompletedProperties"] == ["AccessPolicies : {}"]
        assert p1["ChangeId"]
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_domain_change_progress_details_name_the_current_change(os_client):
    name = f"prog-id-{_uid()}"
    created = os_client.create_domain(DomainName=name)["DomainStatus"]
    try:
        change_id = created["ChangeProgressDetails"]["ChangeId"]
        assert change_id
        progress = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        assert progress["ChangeId"] == change_id

        os_client.update_domain_config(DomainName=name, AccessPolicies="{}")
        details = os_client.describe_domain(DomainName=name)["DomainStatus"]["ChangeProgressDetails"]
        progress = os_client.describe_domain_change_progress(DomainName=name)["ChangeProgressStatus"]
        assert details["ChangeId"] == progress["ChangeId"] != change_id
        assert progress["InitiatedBy"] == "CUSTOMER" and progress["LastUpdatedTime"]
        # The creation stays readable by its ChangeId (real AWS, us-west-2).
        first = os_client.describe_domain_change_progress(DomainName=name, ChangeId=change_id)["ChangeProgressStatus"]
        assert (first["ChangeId"], first["Status"]) == (change_id, "COMPLETED")
    finally:
        os_client.delete_domain(DomainName=name)


# ---------------------------------------------------------------------------
# Versions
# ---------------------------------------------------------------------------

def test_opensearch_list_versions_includes_recent(os_client):
    versions = os_client.list_versions()["Versions"]
    assert "OpenSearch_2.15" in versions
    assert "Elasticsearch_7.10" in versions


def test_opensearch_list_versions_includes_current_aws_set(os_client):
    """Engine versions AWS OpenSearch Service currently supports for new
    domains, per the developer-guide ``what-is`` page."""
    versions = os_client.list_versions()["Versions"]
    for v in (
        "OpenSearch_3.5", "OpenSearch_3.3", "OpenSearch_3.1",
        "OpenSearch_2.19", "OpenSearch_2.17",
    ):
        assert v in versions, f"missing {v}"


def test_opensearch_default_version_is_latest_opensearch(os_client):
    """Domains created without an explicit EngineVersion get the latest
    OpenSearch major.minor AWS currently ships."""
    name = f"defver-{_uid()}"
    os_client.create_domain(DomainName=name)
    try:
        d = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert d["EngineVersion"] == "OpenSearch_3.5"
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_get_compatible_versions_for_domain(os_client):
    name = f"compat-{_uid()}"
    os_client.create_domain(DomainName=name, EngineVersion="OpenSearch_2.11")
    try:
        compat = os_client.get_compatible_versions(DomainName=name)["CompatibleVersions"]
        assert len(compat) == 1
        assert compat[0]["SourceVersion"] == "OpenSearch_2.11"
        assert "OpenSearch_2.11" not in compat[0]["TargetVersions"]
        assert all(v.startswith("OpenSearch") for v in compat[0]["TargetVersions"])
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_get_compatible_versions_no_domain_returns_matrix(os_client):
    out = os_client.get_compatible_versions()["CompatibleVersions"]
    sources = {entry["SourceVersion"] for entry in out}
    assert "OpenSearch_2.15" in sources
    assert "Elasticsearch_7.10" in sources


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def test_opensearch_tag_lifecycle(os_client):
    name = f"tag-{_uid()}"
    rec = os_client.create_domain(DomainName=name)["DomainStatus"]
    arn = rec["ARN"]
    try:
        os_client.add_tags(ARN=arn, TagList=[
            {"Key": "Env", "Value": "Test"},
            {"Key": "Owner", "Value": "ministack"},
        ])
        tags = {t["Key"]: t["Value"] for t in os_client.list_tags(ARN=arn)["TagList"]}
        assert tags == {"Env": "Test", "Owner": "ministack"}

        os_client.add_tags(ARN=arn, TagList=[{"Key": "Env", "Value": "Prod"}])
        tags = {t["Key"]: t["Value"] for t in os_client.list_tags(ARN=arn)["TagList"]}
        assert tags["Env"] == "Prod"
        assert tags["Owner"] == "ministack"

        os_client.remove_tags(ARN=arn, TagKeys=["Env"])
        tags = {t["Key"]: t["Value"] for t in os_client.list_tags(ARN=arn)["TagList"]}
        assert "Env" not in tags
        assert tags["Owner"] == "ministack"
    finally:
        os_client.delete_domain(DomainName=name)


@pytest.mark.parametrize(
    ("arn", "message"),
    [
        ("not-a-valid-arn-at-all", "Invalid ARN format."),
        ("arn:aws:es:us-east-1:000000000000", "Invalid ARN format."),
        ("arn:aws:sqs:us-east-1:000000000000:domain/missing", "Invalid ARN provided."),
        ("arn:aws:es:us-west-2:000000000000:domain/missing", "Invalid ARN provided."),
        ("arn:aws:es:us-east-1:111111111111:domain/missing", "Invalid ARN provided."),
        ("arn:aws:es:us-east-1:000000000000:other/missing", "Invalid ARN provided."),
        ("arn:aws:es:us-east-1:000000000000:domain/missing", "Invalid ARN. Domain not found."),
    ],
)
def test_opensearch_tags_require_local_domain_arn(os_client, arn, message):
    for call in (
        lambda: os_client.list_tags(ARN=arn),
        lambda: os_client.add_tags(ARN=arn, TagList=[{"Key": "Env", "Value": "Test"}]),
        lambda: os_client.remove_tags(ARN=arn, TagKeys=["Env"]),
    ):
        with pytest.raises(ClientError) as exc:
            call()
        assert exc.value.response["Error"]["Code"] == "ValidationException"
        assert exc.value.response["Error"]["Message"] == message
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_opensearch_create_with_tag_list(os_client):
    name = f"ctag-{_uid()}"
    rec = os_client.create_domain(
        DomainName=name,
        TagList=[{"Key": "ProjectId", "Value": "X"}],
    )["DomainStatus"]
    try:
        tags = {t["Key"]: t["Value"] for t in os_client.list_tags(ARN=rec["ARN"])["TagList"]}
        assert tags == {"ProjectId": "X"}
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_tag_arn_must_match_request_region():
    east = _client(region=REGION)
    west = _client(region="us-west-2")
    name = f"tagreg-{_uid()}"
    west_rec = west.create_domain(DomainName=name)["DomainStatus"]
    try:
        west.add_tags(ARN=west_rec["ARN"], TagList=[{"Key": "Env", "Value": "west"}])
        west_tags = {t["Key"]: t["Value"] for t in west.list_tags(ARN=west_rec["ARN"])["TagList"]}
        assert west_tags == {"Env": "west"}

        with pytest.raises(ClientError) as exc:
            east.list_tags(ARN=west_rec["ARN"])
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    finally:
        west.delete_domain(DomainName=name)


# ---------------------------------------------------------------------------
# Multi-tenant
# ---------------------------------------------------------------------------

def test_opensearch_account_isolation():
    a = _client("111111111111")
    b = _client("222222222222")
    name = f"acct-{_uid()}"
    a.create_domain(DomainName=name)
    try:
        a_listed = [d["DomainName"] for d in a.list_domain_names()["DomainNames"]]
        b_listed = [d["DomainName"] for d in b.list_domain_names()["DomainNames"]]
        assert name in a_listed
        assert name not in b_listed
        with pytest.raises(ClientError) as exc:
            b.describe_domain(DomainName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        a.delete_domain(DomainName=name)


# ---------------------------------------------------------------------------
# Data plane (gated)
# ---------------------------------------------------------------------------

@pytest.mark.skipif(
    os.environ.get("OPENSEARCH_DATAPLANE") != "1",
    reason="set OPENSEARCH_DATAPLANE=1 to run the real-cluster smoke",
)
@pytest.mark.data_plane
def test_opensearch_dataplane_cluster_health():
    """When OPENSEARCH_DATAPLANE=1 is set on the ministack server, CreateDomain
    spawns a real opensearchproject/opensearch container and DescribeDomain
    returns its endpoint. Verify cluster health responds."""
    import json as _json
    import urllib.request

    o = _client()
    name = f"dp-{_uid()}"
    rec = o.create_domain(DomainName=name)["DomainStatus"]
    try:
        endpoint = rec["Endpoint"]
        if "ministack.local" in endpoint:
            pytest.skip("dataplane returned stub endpoint — Docker not available on test host")
        url = f"http://{endpoint}/_cluster/health"
        last_err = None
        for _ in range(60):
            try:
                body = _json.loads(urllib.request.urlopen(url, timeout=1).read())
                assert body["status"] in ("green", "yellow")
                return
            except Exception as e:
                last_err = e
                time.sleep(1)
        pytest.fail(f"cluster never became healthy: {last_err!r}")
    finally:
        o.delete_domain(DomainName=name)


# ---------------------------------------------------------------------------
# Packages
# ---------------------------------------------------------------------------


def _pkg_source():
    return {"S3BucketName": "my-bucket", "S3Key": "synonyms.txt"}


def test_opensearch_package_create_describe_update(os_client):
    name = f"pkg-{_uid()}"
    created = os_client.create_package(
        PackageName=name,
        PackageType="TXT-DICTIONARY",
        PackageDescription="synonyms",
        PackageSource=_pkg_source(),
    )["PackageDetails"]
    pid = created["PackageID"]
    try:
        assert created["PackageStatus"] == "AVAILABLE"
        assert created["AvailablePackageVersion"] == "1"
        # PackageSource is input-only — AWS does not echo it from the API.
        assert "PackageSource" not in created

        described = os_client.describe_packages(
            Filters=[{"Name": "PackageID", "Value": [pid]}]
        )["PackageDetailsList"]
        assert len(described) == 1
        assert described[0]["PackageName"] == name
        assert described[0]["PackageStatus"] == "AVAILABLE"

        updated = os_client.update_package(
            PackageID=pid,
            PackageSource={"S3BucketName": "my-bucket", "S3Key": "synonyms-v2.txt"},
        )["PackageDetails"]
        assert updated["AvailablePackageVersion"] == "2"
        assert updated["PackageStatus"] == "AVAILABLE"
    finally:
        os_client.delete_package(PackageID=pid)

    # A deleted package no longer appears in DescribePackages.
    assert os_client.describe_packages(
        Filters=[{"Name": "PackageID", "Value": [pid]}]
    )["PackageDetailsList"] == []


def test_opensearch_package_associate_list_dissociate(os_client):
    domain = f"pkgdom-{_uid()}"
    name = f"pkg-{_uid()}"
    os_client.create_domain(DomainName=domain)
    pid = os_client.create_package(
        PackageName=name, PackageType="TXT-DICTIONARY", PackageSource=_pkg_source(),
    )["PackageDetails"]["PackageID"]
    try:
        assoc = os_client.associate_package(PackageID=pid, DomainName=domain)[
            "DomainPackageDetails"
        ]
        assert assoc["DomainPackageStatus"] == "ACTIVE"
        assert assoc["PackageID"] == pid
        assert assoc["DomainName"] == domain

        listed = os_client.list_packages_for_domain(DomainName=domain)[
            "DomainPackageDetailsList"
        ]
        assert [d["PackageID"] for d in listed] == [pid]

        dissoc = os_client.dissociate_package(PackageID=pid, DomainName=domain)[
            "DomainPackageDetails"
        ]
        assert dissoc["DomainPackageStatus"] == "DISSOCIATING"
        assert os_client.list_packages_for_domain(DomainName=domain)[
            "DomainPackageDetailsList"
        ] == []
    finally:
        os_client.delete_package(PackageID=pid)
        os_client.delete_domain(DomainName=domain)


def test_opensearch_packages_are_region_scoped():
    east = _client(region=REGION)
    west = _client(region="us-west-2")
    east_domain = f"pkge-{_uid()}"
    west_domain = f"pkgw-{_uid()}"
    east.create_domain(DomainName=east_domain)
    west.create_domain(DomainName=west_domain)
    east_pid = east.create_package(
        PackageName=f"pkge-{_uid()}",
        PackageType="TXT-DICTIONARY",
        PackageSource=_pkg_source(),
    )["PackageDetails"]["PackageID"]
    west_pid = west.create_package(
        PackageName=f"pkgw-{_uid()}",
        PackageType="TXT-DICTIONARY",
        PackageSource=_pkg_source(),
    )["PackageDetails"]["PackageID"]
    try:
        assert west.describe_packages(
            Filters=[{"Name": "PackageID", "Value": [east_pid]}]
        )["PackageDetailsList"] == []

        with pytest.raises(ClientError) as exc:
            west.associate_package(PackageID=east_pid, DomainName=east_domain)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        east.associate_package(PackageID=east_pid, DomainName=east_domain)
        west.associate_package(PackageID=west_pid, DomainName=west_domain)
        east.delete_package(PackageID=east_pid)

        assert east.list_packages_for_domain(DomainName=east_domain)["DomainPackageDetailsList"] == []
        west_assoc = west.list_packages_for_domain(DomainName=west_domain)[
            "DomainPackageDetailsList"
        ]
        assert [d["PackageID"] for d in west_assoc] == [west_pid]
    finally:
        for client, pid in ((east, east_pid), (west, west_pid)):
            try:
                client.delete_package(PackageID=pid)
            except ClientError:
                pass
        east.delete_domain(DomainName=east_domain)
        west.delete_domain(DomainName=west_domain)


def test_opensearch_package_not_found_errors(os_client):
    with pytest.raises(ClientError) as exc:
        os_client.update_package(PackageID="Fmissing", PackageSource=_pkg_source())
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as exc:
        os_client.delete_package(PackageID="Fmissing")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as exc:
        os_client.associate_package(PackageID="Fmissing", DomainName="missing-domain")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_opensearch_reset_clears_all_regions():
    from ministack.core.responses import get_region, set_request_region
    from ministack.services import opensearch

    original_region = get_region()
    try:
        set_request_region(REGION)
        opensearch._domains["reset-east"] = {"DomainName": "reset-east"}
        set_request_region("us-west-2")
        opensearch._domains["reset-west"] = {"DomainName": "reset-west"}
        opensearch._packages["pkg-west"] = {"PackageID": "pkg-west"}

        opensearch.reset()

        assert not opensearch._domains.has_any()
        assert not opensearch._change_progress.has_any()
        assert not opensearch._packages.has_any()
        assert not opensearch._domain_packages.has_any()
    finally:
        opensearch.reset()
        set_request_region(original_region)


def test_opensearch_dataplane_names_include_account_and_region():
    """Two accounts, or two regions, may each own a domain of the same name;
    their containers must not collide, and the data container's name stays one
    DNS label (Dashboards reaches it by name) for the longest domain name."""
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import opensearch

    original_account, original_region = get_account_id(), get_region()
    longest = "d" * 28
    names = set()
    try:
        for account, region in (("111111111111", REGION), ("222222222222", REGION),
                                ("111111111111", "ap-southeast-3")):
            set_request_account_id(account)
            set_request_region(region)
            names.add((opensearch._container_name("same"),
                       opensearch._dashboards_container_name("same")))
            assert len(opensearch._container_name(longest)) <= 63
        assert len(names) == 3
    finally:
        set_request_account_id(original_account)
        set_request_region(original_region)


@pytest.mark.serial
def test_opensearch_cold_image_publishes_the_real_endpoint(fake_docker, monkeypatch):
    """`_Endpoint` is what readers prefer, so the finisher must update it.

    Same defect @Areson reported against ElastiCache, found here by inventory:
    create left `_Endpoint` at the `localhost:BASE_PORT` placeholder and the
    deferred finisher updated only `Endpoint`, so Describe kept reporting an
    address nothing listens on.
    """
    import threading

    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker, raising=False)
    monkeypatch.setattr(os_, "_image_is_local", lambda *_a: False, raising=False)
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True, raising=False)
    monkeypatch.setattr(os_, "_spawn_dataplane",
                        lambda name, ver, *_a: ("localhost", 19200, "cid-os", None, None))

    done = threading.Event()
    orig = os_.spawn_background

    def tracked(fn, *a, **kw):
        t = orig(fn, *a, **kw)
        threading.Thread(target=lambda: (t.join(), done.set()), daemon=True).start()
        return t
    monkeypatch.setattr(os_, "spawn_background", tracked)

    os_.create_domain_record({"DomainName": "cold-dom"})
    assert done.wait(timeout=10), "deferred finisher never completed"

    rec = os_._domains["cold-dom"]
    assert rec["_Endpoint"] == "localhost:19200", (
        f"readers prefer _Endpoint and it still says {rec['_Endpoint']!r}"
    )
    assert rec["Endpoint"] == "localhost:19200"
    assert rec["DomainProcessingStatus"] == "Active"


@pytest.mark.serial
def test_opensearch_cold_image_vpc_endpoint_and_dry_run_while_creating(fake_docker, monkeypatch):
    """Deferred VPC starts report Creating + DryRun=Undetermined, then update Endpoints['vpc']."""
    import threading

    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    release = threading.Event()
    done = threading.Event()

    def blocked_spawn(name, ver, *_a):
        release.wait(timeout=10)
        return ("localhost", 19201, "cid-vpc-os", None, None)

    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker, raising=False)
    monkeypatch.setattr(os_, "_image_is_local", lambda *_a: False, raising=False)
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True, raising=False)
    monkeypatch.setattr(os_, "_spawn_dataplane", blocked_spawn)

    orig = os_.spawn_background

    def tracked(fn, *a, **kw):
        t = orig(fn, *a, **kw)
        threading.Thread(target=lambda: (t.join(), done.set()), daemon=True).start()
        return t

    monkeypatch.setattr(os_, "spawn_background", tracked)

    name = f"cold-vpc-{_uid()}"
    try:
        os_.create_domain_record({
            "DomainName": name,
            "VPCOptions": {"SubnetIds": ["subnet-a"], "SecurityGroupIds": ["sg-1"]},
        })
        creating = os_._public(os_._domains[name])
        assert creating["Processing"] is True
        assert creating["DomainProcessingStatus"] == "Creating"
        assert "Endpoint" not in creating
        assert creating["Endpoints"]["vpc"]

        status, _headers, body = os_._update_domain_config(
            name, {"DryRun": True, "EBSOptions": {"VolumeSize": 30}}
        )
        assert status == 200
        dry = json.loads(body)
        assert dry["DryRunResults"] == {
            "DeploymentType": "Undetermined",
            "Message": (
                "Domain is currently processing other updates. "
                "Please try after the current update is complete."
            ),
        }
        assert dry["DomainConfig"]["EBSOptions"]["Options"]["VolumeSize"] == 30
        assert os_._domains[name]["EBSOptions"]["VolumeSize"] == 10

        release.set()
        assert done.wait(timeout=10), "deferred finisher never completed"

        active = os_._public(os_._domains[name])
        assert active["Processing"] is False
        assert active["DomainProcessingStatus"] == "Active"
        assert "Endpoint" not in active
        assert active["Endpoints"] == {"vpc": "localhost:19201"}
        assert os_._domains[name]["_Endpoint"] == "localhost:19201"
    finally:
        release.set()
        os_.delete_domain_record(name, missing_ok=True)


@pytest.mark.serial
def test_cfn_opensearch_domain_endpoint_waits_for_a_cold_image_start(fake_docker, monkeypatch):
    """With a cold image, DomainEndpoint is the engine's address, not the localhost placeholder."""
    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_
    from ministack.services.cloudformation import provisioners

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker, raising=False)
    monkeypatch.setattr(os_, "_image_is_local", lambda *_a: False, raising=False)
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True, raising=False)

    def slow_spawn(name, ver, *_a):
        time.sleep(0.5)
        return "172.18.0.9", 9200, "cid-os", None, None
    monkeypatch.setattr(os_, "_spawn_dataplane", slow_spawn)

    name, attrs = provisioners._opensearch_domain_create(
        "Domain", {"DomainName": "cfn-cold-dom"}, "cold-stack")
    try:
        assert attrs["DomainEndpoint"] == "172.18.0.9:9200"
        assert os_._domains[name]["Processing"] is False
    finally:
        os_.delete_domain_record(name, missing_ok=True)


def test_opensearch_engine_container_has_a_512m_heap(fake_docker, monkeypatch):
    """Every engine container runs with a 512 MB heap rather than the image's 1 GB."""
    from ministack.services import opensearch as os_

    runs = []
    run = fake_docker.containers.run
    monkeypatch.setattr(
        fake_docker.containers, "run", lambda **kw: (runs.append(kw), run(**kw))[1]
    )

    os_.start_engine_container(fake_docker, f"heap-{_uid()}", {}, 19203)

    assert runs[0]["environment"]["OPENSEARCH_JAVA_OPTS"] == "-Xms512m -Xmx512m"


@pytest.mark.serial
def test_opensearch_reaper_spares_the_exited_engine_of_a_live_domain(fake_docker, monkeypatch):
    """A live domain's engine is recorded under `_ContainerId`; the reaper must read that key."""
    from ministack.core import container_reaper
    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(container_reaper, "EXITED_GRACE", 0)
    monkeypatch.setattr(container_reaper, "_boot_nonce", "nonce-os")
    name = f"reaped-{_uid()}"
    c = fake_docker.containers.run(
        name=os_._container_name(name), labels=container_reaper.own_labels("opensearch")
    )
    c.status = "exited"
    c.attrs["State"] = {"FinishedAt": ""}
    os_._domains[name] = {"DomainName": name, "Created": True, "_ContainerId": c.id}

    assert container_reaper.reap_abandoned(fake_docker) == 0
    assert os_._container_name(name) in fake_docker.live()
    os_._domains.pop(name)


def test_opensearch_compatible_versions_forward_only_and_missing_domain(os_client):
    """GetCompatibleVersions returns AWS's forward-only major-stepping matrix and 404 on missing domain."""
    matrix = {
        entry["SourceVersion"]: entry["TargetVersions"]
        for entry in os_client.get_compatible_versions()["CompatibleVersions"]
    }
    assert "OpenSearch_3.9" not in matrix
    assert "Elasticsearch_1.5" not in matrix
    assert matrix["OpenSearch_2.19"] == [
        "OpenSearch_3.1", "OpenSearch_3.3", "OpenSearch_3.5", "OpenSearch_3.7", "OpenSearch_3.9",
    ]
    assert matrix["OpenSearch_1.3"] == [
        "OpenSearch_2.3", "OpenSearch_2.5", "OpenSearch_2.7", "OpenSearch_2.9",
        "OpenSearch_2.11", "OpenSearch_2.13", "OpenSearch_2.15", "OpenSearch_2.17",
        "OpenSearch_2.19",
    ]
    assert "OpenSearch_2.11" not in matrix["OpenSearch_2.13"]
    assert "OpenSearch_3.1" not in matrix["OpenSearch_2.17"]
    assert "OpenSearch_1.0" in matrix["Elasticsearch_7.10"]
    assert "Elasticsearch_7.10" in matrix["Elasticsearch_6.8"]

    name = f"compat-latest-{_uid()}"
    os_client.create_domain(DomainName=name, EngineVersion="OpenSearch_3.9")
    try:
        assert os_client.get_compatible_versions(DomainName=name)["CompatibleVersions"] == []
    finally:
        os_client.delete_domain(DomainName=name)

    with pytest.raises(ClientError) as exc:
        os_client.get_compatible_versions(DomainName=f"missing-{_uid()}")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_opensearch_upgrade_domain_check_only_and_real_upgrade(os_client):
    """UpgradeDomain supports PerformCheckOnly (with history collapsing) and real upgrades."""
    name = f"upg-{_uid()}"
    os_client.create_domain(DomainName=name, EngineVersion="OpenSearch_2.11")
    try:
        assert os_client.get_upgrade_history(DomainName=name)["UpgradeHistories"] == []

        check1 = os_client.upgrade_domain(
            DomainName=name, TargetVersion="OpenSearch_2.13", PerformCheckOnly=True
        )
        assert check1["PerformCheckOnly"] is True
        assert check1["TargetVersion"] == "OpenSearch_2.13"
        assert os_client.describe_domain(DomainName=name)["DomainStatus"]["EngineVersion"] == "OpenSearch_2.11"
        status1 = os_client.get_upgrade_status(DomainName=name)
        assert status1["UpgradeStep"] == "PRE_UPGRADE_CHECK"
        assert status1["StepStatus"] == "SUCCEEDED"

        # Consecutive PerformCheckOnly calls collapse into the first history entry (AWS behavior).
        os_client.upgrade_domain(
            DomainName=name, TargetVersion="OpenSearch_2.15", PerformCheckOnly=True
        )
        hist_after_checks = os_client.get_upgrade_history(DomainName=name)["UpgradeHistories"]
        assert len(hist_after_checks) == 1
        assert hist_after_checks[0]["UpgradeStatus"] == "SUCCEEDED"
        assert hist_after_checks[0]["StepsList"][0]["UpgradeStep"] == "PRE_UPGRADE_CHECK"

        upg = os_client.upgrade_domain(
            DomainName=name,
            TargetVersion="OpenSearch_2.15",
            AdvancedOptions={"indices.fielddata.cache.size": "25"},
        )
        assert upg["PerformCheckOnly"] is False
        assert upg["ChangeProgressDetails"]["ChangeId"]

        dom = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert dom["EngineVersion"] == "OpenSearch_2.15"
        assert dom["DomainProcessingStatus"] == "Active"
        assert dom["ServiceSoftwareOptions"]["CurrentVersion"] == "OpenSearch_2.15"
        assert dom["AdvancedOptions"]["indices.fielddata.cache.size"] == "25"

        status2 = os_client.get_upgrade_status(DomainName=name)
        assert status2["UpgradeStep"] == "UPGRADE"
        assert status2["StepStatus"] == "SUCCEEDED"

        # Follow-up upgrade + history pagination
        os_client.upgrade_domain(DomainName=name, TargetVersion="OpenSearch_2.19")
        page1 = os_client.get_upgrade_history(DomainName=name, MaxResults=2)
        assert len(page1["UpgradeHistories"]) == 2
        assert page1["NextToken"]
        page2 = os_client.get_upgrade_history(
            DomainName=name, MaxResults=2, NextToken=page1["NextToken"]
        )
        assert len(page2["UpgradeHistories"]) == 1
        assert "NextToken" not in page2
        steps = [s["UpgradeStep"] for s in page2["UpgradeHistories"][0]["StepsList"]]
        assert steps == ["PRE_UPGRADE_CHECK", "SNAPSHOT", "UPGRADE"]
    finally:
        os_client.delete_domain(DomainName=name)


def test_opensearch_upgrade_domain_rejects_incompatible_and_missing_domain(os_client):
    """UpgradeDomain rejects missing domains with 404 and unsupported target paths with BaseException."""
    missing = f"missing-upg-{_uid()}"
    for fn in (
        lambda: os_client.upgrade_domain(DomainName=missing, TargetVersion="OpenSearch_2.15"),
        lambda: os_client.get_upgrade_status(DomainName=missing),
        lambda: os_client.get_upgrade_history(DomainName=missing),
    ):
        with pytest.raises(ClientError) as exc:
            fn()
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    name = f"upg-err-{_uid()}"
    os_client.create_domain(DomainName=name, EngineVersion="OpenSearch_2.11")
    try:
        for target, expected_target_label in (
            ("OpenSearch_2.11", "OpenSearch_2.11"),
            ("OpenSearch_1.0", "OpenSearch_1.0"),
            ("OpenSearch_3.1", "OpenSearch_3.1"),
            ("Elasticsearch_7.10", "7.10"),
        ):
            with pytest.raises(ClientError) as exc:
                os_client.upgrade_domain(DomainName=name, TargetVersion=target)
            assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
            assert exc.value.response["Error"]["Code"] == "BaseException"
            assert exc.value.response["Error"]["Message"] == (
                f"Failed to submit upgrade. Upgrade from OpenSearch_2.11 to {expected_target_label} not supported."
            )
    finally:
        os_client.delete_domain(DomainName=name)


def _wait_upgrade_done(os_, name: str, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while os_._domains[name]["Processing"] and time.monotonic() < deadline:
        time.sleep(0.02)
    assert os_._domains[name]["Processing"] is False


def test_opensearch_image_for_engine_version_and_dataplane_upgrade(fake_docker, monkeypatch):
    """_image_for_engine_version maps OpenSearch_X.Y tags and dataplane upgrades run asynchronously
    using a cloned target data volume."""
    import json

    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "")
    assert os_._image_for_engine_version("OpenSearch_2.15") == "opensearchproject/opensearch:2.15.0"
    assert os_._image_for_engine_version("OpenSearch_3.5") == "opensearchproject/opensearch:3.5.0"
    assert os_._image_for_engine_version("Elasticsearch_7.10") == os_.DEFAULT_IMAGE
    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "custom/opensearch:pinned")
    monkeypatch.setattr(os_, "DEFAULT_IMAGE", "custom/opensearch:pinned")
    assert os_._image_for_engine_version("OpenSearch_3.5") == "custom/opensearch:pinned"

    monkeypatch.setattr(os_, "_OPENSEARCH_DASHBOARDS_IMAGE_OVERRIDE", "")
    assert os_._dashboards_image_for_engine_version("OpenSearch_3.5") == "opensearchproject/opensearch-dashboards:3.5.0"
    assert os_._dashboards_image_for_engine_version("Elasticsearch_7.10") == os_.DASHBOARDS_IMAGE
    monkeypatch.setattr(os_, "_OPENSEARCH_DASHBOARDS_IMAGE_OVERRIDE", "custom/dashboards:pinned")
    monkeypatch.setattr(os_, "DASHBOARDS_IMAGE", "custom/dashboards:pinned")
    assert os_._dashboards_image_for_engine_version("OpenSearch_3.5") == "custom/dashboards:pinned"

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "")
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True)
    monkeypatch.setattr(os_, "ENDPOINT_OVERRIDE", "")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker)
    monkeypatch.setattr(os_, "_image_is_local", lambda *_a: True)
    monkeypatch.setattr(os_, "wait_for_engine", lambda *_a: True)

    removed_cids, removed_vols, copied, spawned = [], [], [], []
    monkeypatch.setattr(os_, "_remove_container_by_id", lambda cid: removed_cids.append(cid) if cid else None)
    monkeypatch.setattr(os_, "_remove_volume_by_name", lambda vol: removed_vols.append(vol) if vol else None)
    monkeypatch.setattr(
        os_, "_copy_data_volume", lambda _d, src, dst, img: (copied.append((src, dst, img)), True)[1]
    )

    def fake_spawn(domain_name, engine_version, volume_name="", host_port=None, dash_port=None):
        spawned.append((engine_version, volume_name, host_port))
        return "127.0.0.1", host_port or 19255, f"cid-{engine_version}", None, None

    monkeypatch.setattr(os_, "_spawn_dataplane", fake_spawn)

    name = f"dp-upg-{_uid()}"
    os_._create_domain({"DomainName": name, "EngineVersion": "OpenSearch_2.15"})
    try:
        initial_vol = os_._domains[name]["_DataVolumeName"]
        assert os_._domains[name]["_ContainerId"] == "cid-OpenSearch_2.15"
        status, _, body = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert status == 200
        # Even with a cached engine image, real dataplane upgrades execute asynchronously.
        assert json.loads(body)["ChangeProgressDetails"]["ConfigChangeStatus"] == "Pending"
        _wait_upgrade_done(os_, name)

        assert "cid-OpenSearch_2.15" in removed_cids
        assert [v for v, _, _ in spawned] == ["OpenSearch_2.15", "OpenSearch_2.17"]
        target_vol = spawned[1][1]
        assert spawned[1][2] == 19255  # Preserves the existing published host port.
        assert target_vol != initial_vol
        assert copied == [(initial_vol, target_vol, "opensearchproject/opensearch:2.17.0")]
        assert initial_vol in removed_vols
        assert os_._domains[name]["_DataVolumeName"] == target_vol
        assert os_._domains[name]["_ContainerId"] == "cid-OpenSearch_2.17"
        assert os_._domains[name]["Endpoint"] == "127.0.0.1:19255"
        assert os_._domains[name]["EngineVersion"] == "OpenSearch_2.17"
    finally:
        os_.delete_domain_record(name, missing_ok=True)


def test_opensearch_dataplane_upgrade_deferred_when_target_image_not_local(fake_docker, monkeypatch):
    """When the target image is not local, UpgradeDomain completes in background, retains its
    ChangeId from PENDING -> COMPLETED, and clears UpgradeProcessing."""
    import json
    import threading

    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "")
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True)
    monkeypatch.setattr(os_, "ENDPOINT_OVERRIDE", "")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker)
    monkeypatch.setattr(os_, "_remove_container_by_id", lambda *_a: None)

    gate = threading.Event()
    local_images = {"opensearchproject/opensearch:2.15.0"}
    monkeypatch.setattr(os_, "_image_is_local", lambda _dc, img: img in local_images)
    monkeypatch.setattr(os_, "_ensure_image_local", lambda _dc, _img: (gate.wait(timeout=5), True)[1])
    monkeypatch.setattr(os_, "wait_for_engine", lambda *_a: True)

    def fake_spawn(domain_name, engine_version, *_a):
        return "127.0.0.1", 19256, f"cid-{engine_version}", None, None

    monkeypatch.setattr(os_, "_spawn_dataplane", fake_spawn)

    name = f"dp-cold-upg-{_uid()}"
    os_._create_domain({"DomainName": name, "EngineVersion": "OpenSearch_2.15"})
    try:
        status, _, body = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert status == 200
        pending_change_id = json.loads(body)["ChangeProgressDetails"]["ChangeId"]
        assert os_._domains[name]["Processing"] is True
        assert os_._domains[name]["UpgradeProcessing"] is True
        assert os_._domains[name]["DomainProcessingStatus"] == "UpgradingEngineVersion"
        assert os_._domains[name]["_UpgradeStatus"]["StepStatus"] == "IN_PROGRESS"

        # Polling DescribeDomainChangeProgress with the returned ChangeId reports PENDING.
        prog_status, _, prog_body = os_._describe_domain_change_progress(name, {"changeid": [pending_change_id]})
        assert prog_status == 200
        pending_prog = json.loads(prog_body)["ChangeProgressStatus"]
        assert pending_prog["ChangeId"] == pending_change_id
        assert pending_prog["Status"] == "PENDING"

        # Concurrent upgrade while UpgradeProcessing is True: AWS validates target
        # compatibility before checking background tasks, and rejects valid targets
        # with exact BaseException message (no trailing period).
        bad_status, _, bad_body = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_1.0"})
        assert bad_status == 400
        assert json.loads(bad_body)["Message"] == (
            "Failed to submit upgrade. Upgrade from OpenSearch_2.15 to OpenSearch_1.0 not supported."
        )

        err_status, _, err_body = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.19"})
        assert err_status == 400
        assert json.loads(err_body)["Message"] == "Upgrade failed. Domain has background tasks in progress"

        gate.set()
        _wait_upgrade_done(os_, name)

        assert os_._domains[name]["UpgradeProcessing"] is False
        assert os_._domains[name]["EngineVersion"] == "OpenSearch_2.17"
        assert os_._domains[name]["_UpgradeStatus"]["StepStatus"] == "SUCCEEDED"
        assert os_._domains[name]["_UpgradeHistory"][-1]["UpgradeStatus"] == "SUCCEEDED"

        # Completion updates the same ChangeId to COMPLETED.
        assert os_._domains[name]["ChangeProgressDetails"]["ChangeId"] == pending_change_id
        done_status, _, done_body = os_._describe_domain_change_progress(name, {"changeid": [pending_change_id]})
        assert done_status == 200
        done_prog = json.loads(done_body)["ChangeProgressStatus"]
        assert done_prog["ChangeId"] == pending_change_id
        assert done_prog["Status"] == "COMPLETED"
    finally:
        gate.set()
        os_.delete_domain_record(name, missing_ok=True)


def test_opensearch_dataplane_uses_labelled_data_volume_and_reaps_when_unpersisted(fake_docker, monkeypatch):
    """Dataplane volumes carry container_reaper labels, reap without PERSIST_STATE, and
    use fresh volume names per unpersisted domain while reusing deterministic names when persisted."""
    from ministack.core import container_reaper, persistence
    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    class _FakeVol:
        def __init__(self, store, vol_name, labels):
            self._store, self.name, self.labels = store, vol_name, dict(labels)

        def remove(self):
            self._store.pop(self.name, None)

    class _FakeVolumes:
        def __init__(self):
            self._vols = {}

        def get(self, vol_name):
            if vol_name not in self._vols:
                raise RuntimeError("not found")
            return self._vols[vol_name]

        def create(self, name, labels=None):
            self._vols[name] = _FakeVol(self._vols, name, labels or {})
            return self._vols[name]

        def list(self, filters=None):
            want = (filters or {}).get("label") or []
            return [
                v for v in self._vols.values()
                if all(v.labels.get(s.split("=", 1)[0]) == s.split("=", 1)[1] for s in want if "=" in s)
            ]

    fake_docker.volumes = _FakeVolumes()
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "")
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True)
    monkeypatch.setattr(os_, "ENDPOINT_OVERRIDE", "")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker)

    specs = []

    def fake_start(_docker, _name, _labels, _host_port=None, volumes=None, image=None):
        specs.append(volumes)
        return f"cid-{len(specs)}", "127.0.0.1", 19257

    monkeypatch.setattr(os_, "start_engine_container", fake_start)

    name = f"dp-vol-{_uid()}"
    monkeypatch.setattr(persistence, "PERSIST_STATE", False)
    v1 = os_._initial_data_volume_name(name)
    v2 = os_._initial_data_volume_name(name)
    assert v1 != v2  # Fresh unpersisted domains cannot inherit stale volume data.

    os_._spawn_dataplane(name, "OpenSearch_2.15", volume_name=v1)
    assert specs[0] == {v1: {"bind": "/usr/share/opensearch/data", "mode": "rw"}}
    assert v1 in fake_docker.volumes._vols
    assert fake_docker.volumes._vols[v1].labels["ministack"] == "opensearch"
    assert container_reaper.reap_volumes(fake_docker, "opensearch") == 1
    assert v1 not in fake_docker.volumes._vols

    monkeypatch.setattr(persistence, "PERSIST_STATE", True)
    persisted_vol = os_._initial_data_volume_name(name)
    assert persisted_vol == os_._data_volume_name(name)
    os_._spawn_dataplane(name, "OpenSearch_2.15", volume_name=persisted_vol)
    os_._domains[name] = {
        "DomainName": name,
        "ARN": os_._arn(name),
        "_ContainerId": "cid-2",
        "_DataVolumeName": persisted_vol,
    }
    os_.delete_domain_record(name)
    assert persisted_vol not in fake_docker.volumes._vols


def test_opensearch_dataplane_upgrade_failure_rolls_back_on_untouched_volume(fake_docker, monkeypatch):
    """Pull failure keeps the running container untouched; spawn/readiness failure deletes the
    cloned target volume and rolls back onto the untouched source volume with readiness verification."""
    import json

    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "")
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True)
    monkeypatch.setattr(os_, "ENDPOINT_OVERRIDE", "")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker)
    monkeypatch.setattr(os_, "_image_is_local", lambda *_a: True)

    removed_cids, removed_vols, spawn_calls = [], [], []
    monkeypatch.setattr(os_, "_remove_container_by_id", lambda cid: removed_cids.append(cid) if cid else None)
    monkeypatch.setattr(os_, "_remove_volume_by_name", lambda vol: removed_vols.append(vol) if vol else None)
    monkeypatch.setattr(os_, "_copy_data_volume", lambda *_a: True)

    def fake_spawn(domain_name, engine_version, vol="", *_a):
        spawn_calls.append((engine_version, vol))
        if engine_version == "OpenSearch_2.17":
            return f"{domain_name}.us-east-1.ministack.local", 9200, None, None, None
        return "127.0.0.1", 19258, f"cid-{engine_version}-{len(spawn_calls)}", None, None

    monkeypatch.setattr(os_, "_spawn_dataplane", fake_spawn)
    monkeypatch.setattr(os_, "wait_for_engine", lambda *_a: True)

    name = f"dp-fail-{_uid()}"
    os_._create_domain({"DomainName": name, "EngineVersion": "OpenSearch_2.15"})
    try:
        src_vol = os_._domains[name]["_DataVolumeName"]

        # 1. Pull failure: old container is never removed, EngineVersion stays 2.15, status is FAILED.
        monkeypatch.setattr(os_, "_ensure_image_local", lambda *_a: False)
        st1, _, body1 = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert st1 == 200
        cid1 = json.loads(body1)["ChangeProgressDetails"]["ChangeId"]
        _wait_upgrade_done(os_, name)
        assert removed_cids == []
        assert os_._domains[name]["EngineVersion"] == "OpenSearch_2.15"
        assert os_._domains[name]["_ContainerId"] == "cid-OpenSearch_2.15-1"
        assert os_._domains[name]["_UpgradeStatus"]["StepStatus"] == "FAILED"
        assert os_._domains[name]["_Changes"][cid1]["Status"] == "FAILED"

        # 2. Target spawn failure: target clone volume is removed, rollback uses untouched source volume.
        monkeypatch.setattr(os_, "_ensure_image_local", lambda *_a: True)
        st2, _, body2 = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert st2 == 200
        cid2 = json.loads(body2)["ChangeProgressDetails"]["ChangeId"]
        _wait_upgrade_done(os_, name)
        assert "cid-OpenSearch_2.15-1" in removed_cids
        target_vol2 = spawn_calls[-2][1]
        assert target_vol2 != src_vol
        assert target_vol2 in removed_vols
        assert spawn_calls[-1] == ("OpenSearch_2.15", src_vol)
        assert os_._domains[name]["_DataVolumeName"] == src_vol
        assert os_._domains[name]["_ContainerId"].startswith("cid-OpenSearch_2.15-")
        assert os_._domains[name]["_UpgradeStatus"]["StepStatus"] == "FAILED"
        assert os_._domains[name]["_Changes"][cid2]["Status"] == "FAILED"
    finally:
        os_.delete_domain_record(name, missing_ok=True)


def test_opensearch_dataplane_upgrade_readiness_and_rollback_readiness_failures(fake_docker, monkeypatch):
    """Target readiness failure rolls back onto the untouched source volume; rollback readiness failure
    removes the unhealthy rollback container instead of leaving it attached."""
    import json

    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import opensearch as os_

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    monkeypatch.setattr(os_, "_OPENSEARCH_IMAGE_OVERRIDE", "")
    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", True)
    monkeypatch.setattr(os_, "ENDPOINT_OVERRIDE", "")
    monkeypatch.setattr(os_, "_get_docker", lambda: fake_docker)
    monkeypatch.setattr(os_, "_image_is_local", lambda *_a: True)
    monkeypatch.setattr(os_, "_ensure_image_local", lambda *_a: True)
    monkeypatch.setattr(os_, "_copy_data_volume", lambda *_a: True)

    removed_cids, removed_vols, spawn_calls = [], [], []
    monkeypatch.setattr(os_, "_remove_container_by_id", lambda cid: removed_cids.append(cid) if cid else None)
    monkeypatch.setattr(os_, "_remove_volume_by_name", lambda vol: removed_vols.append(vol) if vol else None)

    def fake_spawn(domain_name, engine_version, volume_name="", host_port=None, dash_port=None):
        spawn_calls.append((engine_version, volume_name, host_port))
        return f"{engine_version}.local", host_port or 19259, f"cid-{engine_version}-{len(spawn_calls)}", None, None

    monkeypatch.setattr(os_, "_spawn_dataplane", fake_spawn)

    name = f"dp-rdy-{_uid()}"
    os_._create_domain({"DomainName": name, "EngineVersion": "OpenSearch_2.15"})
    try:
        src_vol = os_._domains[name]["_DataVolumeName"]

        # 1. Target readiness fails & rollback succeeds on untouched source volume + preserved port.
        monkeypatch.setattr(os_, "wait_for_engine", lambda host, *_a: "OpenSearch_2.15" in host)
        st1, _, body1 = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert st1 == 200
        cid1 = json.loads(body1)["ChangeProgressDetails"]["ChangeId"]
        _wait_upgrade_done(os_, name)
        assert spawn_calls[-2][1] in removed_vols
        assert spawn_calls[-1] == ("OpenSearch_2.15", src_vol, 19259)
        assert any(cid.startswith("cid-OpenSearch_2.17-") for cid in removed_cids)
        assert os_._domains[name]["_ContainerId"].startswith("cid-OpenSearch_2.15-")
        assert os_._domains[name]["_Changes"][cid1]["Status"] == "FAILED"

        # 2. Both target and rollback fail readiness: unhealthy rollback container is removed.
        monkeypatch.setattr(os_, "wait_for_engine", lambda *_a: False)
        st2, _, body2 = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert st2 == 200
        cid2 = json.loads(body2)["ChangeProgressDetails"]["ChangeId"]
        _wait_upgrade_done(os_, name)
        assert os_._domains[name]["_ContainerId"] is None
        assert "rollback engine failed readiness" in os_._domains[name]["_UpgradeHistory"][-1]["StepsList"][-1]["Issues"][0]
        assert os_._domains[name]["_Changes"][cid2]["Status"] == "FAILED"

        # 3. Retrying after a failed rollback (_ContainerId=None) still runs the real dataplane path
        # rather than falsely reporting stub-mode SUCCEEDED without starting a container.
        st3, _, _ = os_._upgrade_domain({"DomainName": name, "TargetVersion": "OpenSearch_2.17"})
        assert st3 == 200
        _wait_upgrade_done(os_, name)
        assert os_._domains[name]["EngineVersion"] == "OpenSearch_2.15"
        assert os_._domains[name]["_UpgradeStatus"]["StepStatus"] == "FAILED"
    finally:
        os_.delete_domain_record(name, missing_ok=True)


# ---------------------------------------------------------------------------
# EC2 VPC / subnet resolution
# ---------------------------------------------------------------------------

def _default_sg_for_vpc(ec2_cli, vpc_id):
    groups = ec2_cli.describe_security_groups(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "group-name", "Values": ["default"]},
        ]
    )["SecurityGroups"]
    return groups[0]["GroupId"]


def _cleanup_vpc(ec2_cli, vpc_id, subnet_ids=(), sg_ids=()):
    for sg_id in sg_ids:
        try:
            ec2_cli.delete_security_group(GroupId=sg_id)
        except ClientError:
            pass
    for sub_id in subnet_ids:
        try:
            ec2_cli.delete_subnet(SubnetId=sub_id)
        except ClientError:
            pass
    try:
        ec2_cli.delete_vpc(VpcId=vpc_id)
    except ClientError:
        pass


def test_opensearch_vpc_options_resolve_ec2_subnets_and_default_sg(os_client):
    ec2_cli = _ec2_client()
    vpc_id = ec2_cli.create_vpc(CidrBlock="10.91.0.0/16")["Vpc"]["VpcId"]
    sub_d = ec2_cli.create_subnet(
        VpcId=vpc_id, CidrBlock="10.91.1.0/24", AvailabilityZone="us-east-1d"
    )["Subnet"]["SubnetId"]
    sub_b = ec2_cli.create_subnet(
        VpcId=vpc_id, CidrBlock="10.91.2.0/24", AvailabilityZone="us-east-1b"
    )["Subnet"]["SubnetId"]
    default_sg = _default_sg_for_vpc(ec2_cli, vpc_id)
    name = f"vpc-ec2-{_uid()}"

    try:
        status = os_client.create_domain(
            DomainName=name,
            VPCOptions={"SubnetIds": [sub_d, sub_b]},
        )["DomainStatus"]
        expected = {
            "VPCId": vpc_id,
            "SubnetIds": [sub_d, sub_b],
            "AvailabilityZones": ["us-east-1d", "us-east-1b"],
            "SecurityGroupIds": [default_sg],
        }
        assert status["VPCOptions"] == expected
        cfg = os_client.describe_domain_config(DomainName=name)["DomainConfig"]
        assert cfg["VPCOptions"]["Options"] == expected
    finally:
        try:
            os_client.delete_domain(DomainName=name)
        except ClientError:
            pass
        _cleanup_vpc(ec2_cli, vpc_id, [sub_d, sub_b])


def test_opensearch_vpc_options_update_and_dry_run_resolve_ec2(os_client):
    ec2_cli = _ec2_client()
    vpc_id = ec2_cli.create_vpc(CidrBlock="10.92.0.0/16")["Vpc"]["VpcId"]
    sub_b = ec2_cli.create_subnet(
        VpcId=vpc_id, CidrBlock="10.92.1.0/24", AvailabilityZone="us-east-1b"
    )["Subnet"]["SubnetId"]
    sub_d = ec2_cli.create_subnet(
        VpcId=vpc_id, CidrBlock="10.92.2.0/24", AvailabilityZone="us-east-1d"
    )["Subnet"]["SubnetId"]
    custom_sg = ec2_cli.create_security_group(
        GroupName=f"os-sg-{_uid()}", Description="opensearch test", VpcId=vpc_id
    )["GroupId"]
    default_sg = _default_sg_for_vpc(ec2_cli, vpc_id)
    name = f"vpc-upd-{_uid()}"

    try:
        os_client.create_domain(
            DomainName=name,
            VPCOptions={"SubnetIds": [sub_b], "SecurityGroupIds": [custom_sg]},
        )
        dry = os_client.update_domain_config(
            DomainName=name,
            VPCOptions={"SubnetIds": [sub_b, sub_d]},
            DryRun=True,
        )
        assert dry["DryRunResults"]["DeploymentType"] == "Blue/Green"
        assert dry["DomainConfig"]["VPCOptions"]["Options"] == {
            "VPCId": vpc_id,
            "SubnetIds": [sub_b, sub_d],
            "AvailabilityZones": ["us-east-1b", "us-east-1d"],
            "SecurityGroupIds": [custom_sg],
        }
        assert os_client.describe_domain(DomainName=name)["DomainStatus"]["VPCOptions"]["SubnetIds"] == [sub_b]

        updated = os_client.update_domain_config(
            DomainName=name,
            VPCOptions={"SubnetIds": [sub_b, sub_d]},
        )["DomainConfig"]["VPCOptions"]["Options"]
        assert updated == {
            "VPCId": vpc_id,
            "SubnetIds": [sub_b, sub_d],
            "AvailabilityZones": ["us-east-1b", "us-east-1d"],
            "SecurityGroupIds": [custom_sg],
        }

        reverted_sg = os_client.update_domain_config(
            DomainName=name,
            VPCOptions={"SecurityGroupIds": []},
        )["DomainConfig"]["VPCOptions"]["Options"]
        assert reverted_sg["SecurityGroupIds"] == [default_sg]

        fallback = os_client.update_domain_config(
            DomainName=name,
            VPCOptions={"SubnetIds": ["subnet-synthetic-fallback"]},
        )["DomainConfig"]["VPCOptions"]["Options"]
        assert fallback["VPCId"] == "vpc-ministack"
        assert fallback["AvailabilityZones"] == ["us-east-1a"]
    finally:
        try:
            os_client.delete_domain(DomainName=name)
        except ClientError:
            pass
        _cleanup_vpc(ec2_cli, vpc_id, [sub_b, sub_d], [custom_sg])


def _assert_vpc_validation_error(call, expected_message):
    with pytest.raises(ClientError) as exc:
        call()
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"] == {
        "Code": "ValidationException",
        "Message": expected_message,
    }


def test_opensearch_vpc_options_rejects_mismatched_ec2_resources(os_client):
    ec2_cli = _ec2_client()
    vpc1 = ec2_cli.create_vpc(CidrBlock="10.93.0.0/16")["Vpc"]["VpcId"]
    vpc2 = ec2_cli.create_vpc(CidrBlock="10.94.0.0/16")["Vpc"]["VpcId"]
    sub1_b1 = ec2_cli.create_subnet(
        VpcId=vpc1, CidrBlock="10.93.1.0/24", AvailabilityZone="us-east-1b"
    )["Subnet"]["SubnetId"]
    sub1_b2 = ec2_cli.create_subnet(
        VpcId=vpc1, CidrBlock="10.93.2.0/24", AvailabilityZone="us-east-1b"
    )["Subnet"]["SubnetId"]
    sub2_d = ec2_cli.create_subnet(
        VpcId=vpc2, CidrBlock="10.94.1.0/24", AvailabilityZone="us-east-1d"
    )["Subnet"]["SubnetId"]
    sg2 = ec2_cli.create_security_group(
        GroupName=f"os-sg2-{_uid()}", Description="vpc2 sg", VpcId=vpc2
    )["GroupId"]
    name = f"vpc-val-{_uid()}"

    try:
        _assert_vpc_validation_error(
            lambda: os_client.create_domain(DomainName=name, VPCOptions={"SecurityGroupIds": [sg2]}),
            "Subnet must be specified for VPC domain",
        )
        _assert_vpc_validation_error(
            lambda: os_client.create_domain(DomainName=name, VPCOptions={"SubnetIds": [sub1_b1, sub2_d]}),
            "The subnets must be in the same VPC.",
        )
        _assert_vpc_validation_error(
            lambda: os_client.create_domain(DomainName=name, VPCOptions={"SubnetIds": [sub1_b1, sub1_b2]}),
            "Each subnet must be in its own Availability Zone.",
        )
        _assert_vpc_validation_error(
            lambda: os_client.create_domain(
                DomainName=name, VPCOptions={"SubnetIds": [sub1_b1], "SecurityGroupIds": [sg2]}
            ),
            "Subnets and security groups must be in the same VPC.",
        )

        # Valid domain rejects cross-VPC SG on UpdateDomainConfig (live & DryRun) without mutating state.
        created = os_client.create_domain(
            DomainName=name, VPCOptions={"SubnetIds": [sub1_b1]}
        )["DomainStatus"]
        _assert_vpc_validation_error(
            lambda: os_client.update_domain_config(
                DomainName=name, VPCOptions={"SecurityGroupIds": [sg2]}, DryRun=True
            ),
            "Subnets and security groups must be in the same VPC.",
        )
        _assert_vpc_validation_error(
            lambda: os_client.update_domain_config(
                DomainName=name, VPCOptions={"SecurityGroupIds": [sg2]}
            ),
            "Subnets and security groups must be in the same VPC.",
        )
        after = os_client.describe_domain(DomainName=name)["DomainStatus"]
        assert after["VPCOptions"] == created["VPCOptions"]
    finally:
        try:
            os_client.delete_domain(DomainName=name)
        except ClientError:
            pass
        _cleanup_vpc(ec2_cli, vpc1, [sub1_b1, sub1_b2])
        _cleanup_vpc(ec2_cli, vpc2, [sub2_d], [sg2])


def test_opensearch_vpc_options_resolve_default_ec2_vpc():
    # Fresh region initializes EC2 defaults lazily inside OpenSearch VPC resolution.
    os_eu = _client(region="eu-west-1")
    name = f"vpc-def-{_uid()}"
    try:
        status = os_eu.create_domain(
            DomainName=name,
            VPCOptions={"SubnetIds": ["subnet-00000002", "subnet-00000001"]},
        )["DomainStatus"]
        assert status["VPCOptions"] == {
            "VPCId": "vpc-00000001",
            "SubnetIds": ["subnet-00000002", "subnet-00000001"],
            "AvailabilityZones": ["eu-west-1b", "eu-west-1a"],
            "SecurityGroupIds": ["sg-00000001"],
        }
    finally:
        try:
            os_eu.delete_domain(DomainName=name)
        except ClientError:
            pass


def test_opensearch_vpc_options_regional_isolation(os_client):
    ec2_west = _ec2_client(region="us-west-2")
    os_west = _client(region="us-west-2")
    vpc_west = ec2_west.create_vpc(CidrBlock="10.95.0.0/16")["Vpc"]["VpcId"]
    sub_west = ec2_west.create_subnet(
        VpcId=vpc_west, CidrBlock="10.95.1.0/24", AvailabilityZone="us-west-2c"
    )["Subnet"]["SubnetId"]
    sg_west = _default_sg_for_vpc(ec2_west, vpc_west)
    west_name = f"vpc-w-{_uid()}"
    east_name = f"vpc-e-{_uid()}"

    try:
        west_status = os_west.create_domain(
            DomainName=west_name, VPCOptions={"SubnetIds": [sub_west]}
        )["DomainStatus"]
        assert west_status["VPCOptions"] == {
            "VPCId": vpc_west,
            "SubnetIds": [sub_west],
            "AvailabilityZones": ["us-west-2c"],
            "SecurityGroupIds": [sg_west],
        }

        east_status = os_client.create_domain(
            DomainName=east_name, VPCOptions={"SubnetIds": [sub_west]}
        )["DomainStatus"]
        assert east_status["VPCOptions"]["VPCId"] == "vpc-ministack"
        assert east_status["VPCOptions"]["AvailabilityZones"] == ["us-east-1a"]
    finally:
        try:
            os_west.delete_domain(DomainName=west_name)
        except ClientError:
            pass
        try:
            os_client.delete_domain(DomainName=east_name)
        except ClientError:
            pass
        _cleanup_vpc(ec2_west, vpc_west, [sub_west])


def test_opensearch_restore_dataplane_preserves_persisted_vpc_options(monkeypatch):
    from ministack.services import opensearch as os_

    monkeypatch.setattr(os_, "DATAPLANE_ENABLED", False)
    monkeypatch.setattr(os_, "ENDPOINT_OVERRIDE", "")
    monkeypatch.setattr(
        os_, "_spawn_dataplane",
        lambda _n, _v, _vol="": ("127.0.0.1", 19277, None, None, None),
    )

    name = f"vpc-rst-{_uid()}"
    persisted_vpc = {
        "VPCId": "vpc-persisted123",
        "SubnetIds": ["subnet-not-in-ec2"],
        "AvailabilityZones": ["us-east-1d"],
        "SecurityGroupIds": ["sg-persisted123"],
    }
    os_._domains[name] = {
        "DomainName": name,
        "ARN": os_._arn(name),
        "Deleted": False,
        "EngineVersion": "OpenSearch_2.15",
        "VPCOptions": dict(persisted_vpc),
        "Endpoints": {"vpc": "old:9200"},
        "_Endpoint": "old:9200",
    }
    try:
        os_._restore_domain_dataplanes()
        restored = os_._domains[name]
        assert restored["VPCOptions"] == persisted_vpc
        assert restored["Endpoints"] == {"vpc": "127.0.0.1:19277"}
        assert "Endpoint" not in restored
        os_._apply_spawned_dataplane(restored, ("127.0.0.1", 19288, None, None, None))
        assert restored["VPCOptions"] == persisted_vpc
        assert restored["Endpoints"] == {"vpc": "127.0.0.1:19288"}
        assert "Endpoint" not in restored
    finally:
        os_.delete_domain_record(name, missing_ok=True)
