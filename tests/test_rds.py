import asyncio
import contextlib
import datetime
import io
import ipaddress
import json
import os
import re
import socket
import ssl
import sys
import threading
import time
import types
import uuid
import uuid as _uuid_mod
import xml.etree.ElementTree as _imm_ET
import zipfile
from urllib.parse import urlencode as _imm_urlencode

import boto3
import pytest
from botocore.awsrequest import AWSResponse as _ImmAWSResponse
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import ENDPOINT

from ministack.core.responses import AccountRegionScopedDict as _ImmScopedDict
from ministack.core.responses import request_scope as _imm_request_scope
from ministack.services import rds as _imm_rds

DEFAULT_AURORA_MYSQL_ENGINE_VERSION = "8.0.mysql_aurora.3.10.3"
UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION = "9.0.mysql_aurora.9.0.1"
DEFAULT_AURORA_POSTGRESQL_ENGINE_VERSION = "17.9"
DEFAULT_AURORA_POSTGRESQL_16_ENGINE_VERSION = "16.11"
UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION = "16.99"
EXPECTED_AURORA_POSTGRESQL_ENGINE_VERSIONS = {
    "11.9": "aurora-postgresql11",
    "11.21": "aurora-postgresql11",
    "12.9": "aurora-postgresql12",
    "12.22": "aurora-postgresql12",
    "13.9": "aurora-postgresql13",
    "13.23": "aurora-postgresql13",
    "14.6": "aurora-postgresql14",
    "14.17": "aurora-postgresql14",
    "14.18": "aurora-postgresql14",
    "14.19": "aurora-postgresql14",
    "14.20": "aurora-postgresql14",
    "14.22": "aurora-postgresql14",
    "14.23": "aurora-postgresql14",
    "14.24": "aurora-postgresql14",
    "15.10": "aurora-postgresql15",
    "15.12": "aurora-postgresql15",
    "15.13": "aurora-postgresql15",
    "15.14": "aurora-postgresql15",
    "15.15": "aurora-postgresql15",
    "15.17": "aurora-postgresql15",
    "15.18": "aurora-postgresql15",
    "15.19": "aurora-postgresql15",
    "16.4-limitless": "aurora-postgresql16",
    "16.6-limitless": "aurora-postgresql16",
    "16.8": "aurora-postgresql16",
    "16.8-limitless": "aurora-postgresql16",
    "16.9": "aurora-postgresql16",
    "16.9-limitless": "aurora-postgresql16",
    "16.10": "aurora-postgresql16",
    "16.10-limitless": "aurora-postgresql16",
    "16.11": "aurora-postgresql16",
    "16.11-limitless": "aurora-postgresql16",
    "16.13": "aurora-postgresql16",
    "16.13-limitless": "aurora-postgresql16",
    "16.14": "aurora-postgresql16",
    "16.15": "aurora-postgresql16",
    "17.4": "aurora-postgresql17",
    "17.5": "aurora-postgresql17",
    "17.6": "aurora-postgresql17",
    "17.7": "aurora-postgresql17",
    "17.9": "aurora-postgresql17",
    "17.10": "aurora-postgresql17",
    "17.11": "aurora-postgresql17",
    "18.3": "aurora-postgresql18",
    "18.4": "aurora-postgresql18",
    "18.6": "aurora-postgresql18",
}
EXPECTED_AURORA_MYSQL_ENGINE_VERSIONS = {
    "5.7.mysql_aurora.2.11.1": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.11.2": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.11.3": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.11.4": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.11.5": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.11.6": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.0": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.1": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.2": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.3": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.4": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.5": "aurora-mysql5.7",
    "5.7.mysql_aurora.2.12.6": "aurora-mysql5.7",
    "8.0.mysql_aurora.3.04.0": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.04.1": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.04.2": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.04.3": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.04.4": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.04.6": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.08.0": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.08.1": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.08.2": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.09.0": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.0": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.1": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.2": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.3": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.4": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.5": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.10.6": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.11.1": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.12.0": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.13.0": "aurora-mysql8.0",
    "8.0.mysql_aurora.3.14.0": "aurora-mysql8.0",
    "8.4.mysql_aurora.8.4.7": "aurora-mysql8.4",
    "8.4.mysql_aurora.8.4.8": "aurora-mysql8.4",
    "8.4.mysql_aurora.8.4.10": "aurora-mysql8.4",
}


def test_rds_create(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="test-db",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        DBName="testdb",
        AllocatedStorage=20,
    )
    resp = rds.describe_db_instances(DBInstanceIdentifier="test-db")
    instances = resp["DBInstances"]
    assert len(instances) == 1
    assert instances[0]["DBInstanceIdentifier"] == "test-db"
    assert instances[0]["Engine"] == "postgres"
    assert "Address" in instances[0]["Endpoint"]

def test_rds_create_duplicate_instance(rds):
    """Duplicate CreateDBInstance returns wire code DBInstanceAlreadyExists.

    Real AWS omits the ``Fault`` suffix for instance-level codes (unlike the
    cluster-level ``DBClusterAlreadyExistsFault``); SDKs match the exact string
    to produce their typed error, so the suffix breaks typed error handling.
    """
    rds.create_db_instance(
        DBInstanceIdentifier="dup-create-db",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.create_db_instance(
                DBInstanceIdentifier="dup-create-db",
                DBInstanceClass="db.t3.micro",
                Engine="postgres",
                MasterUsername="admin",
                MasterUserPassword="password123",
                AllocatedStorage=20,
            )
        assert exc.value.response["Error"]["Code"] == "DBInstanceAlreadyExists"
        # As captured on AWS: the message does not name the instance.
        assert exc.value.response["Error"]["Message"] == "DB instance already exists"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="dup-create-db", SkipFinalSnapshot=True)


def test_rds_concurrent_duplicate_create_accepts_exactly_one(rds):
    """As on AWS: of several concurrent creates of one identifier, exactly one
    succeeds and the others get DBInstanceAlreadyExists."""
    from concurrent.futures import ThreadPoolExecutor

    db_id = f"race-create-{uuid.uuid4().hex[:8]}"

    def create_once(_):
        try:
            rds.create_db_instance(
                DBInstanceIdentifier=db_id,
                DBInstanceClass="db.t3.micro",
                Engine="mysql",
                MasterUsername="admin",
                MasterUserPassword="password123",
                AllocatedStorage=20,
            )
            return None
        except ClientError as exc:
            return exc.response["Error"]["Code"], exc.response["Error"]["Message"]

    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(create_once, range(6)))
        assert results.count(None) == 1, results
        assert [r for r in results if r is not None] == [
            ("DBInstanceAlreadyExists", "DB instance already exists")
        ] * 5
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)

def test_rds_create_rejects_unknown_parameter_group(rds):
    """CreateDBInstance / CreateDBCluster reject a reference to a parameter group
    that doesn't exist; a created group (or a default.* group) is accepted (#1278)."""
    import botocore
    with pytest.raises(botocore.exceptions.ClientError) as ei:
        rds.create_db_instance(
            DBInstanceIdentifier="pg-missing-db", DBInstanceClass="db.t3.micro",
            Engine="postgres", DBParameterGroupName="nope-not-here",
            MasterUsername="u", MasterUserPassword="Passw0rd!23", AllocatedStorage=20)
    assert ei.value.response["Error"]["Code"] == "DBParameterGroupNotFound"

    rds.create_db_parameter_group(
        DBParameterGroupName="pg-real", DBParameterGroupFamily="postgres15", Description="x")
    rds.create_db_instance(
        DBInstanceIdentifier="pg-real-db", DBInstanceClass="db.t3.micro",
        Engine="postgres", DBParameterGroupName="pg-real",
        MasterUsername="u", MasterUserPassword="Passw0rd!23", AllocatedStorage=20)

    with pytest.raises(botocore.exceptions.ClientError) as ec:
        rds.create_db_cluster(
            DBClusterIdentifier="pg-missing-cl", Engine="aurora-postgresql",
            DBClusterParameterGroupName="nope-cluster",
            MasterUsername="u", MasterUserPassword="Passw0rd!23")
    assert ec.value.response["Error"]["Code"] == "DBClusterParameterGroupNotFound"

def test_rds_engines(rds):
    resp = rds.describe_db_engine_versions(Engine="postgres")
    assert len(resp["DBEngineVersions"]) > 0

def test_rds_cluster(rds):
    rds.create_db_cluster(
        DBClusterIdentifier="test-cluster",
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    resp = rds.describe_db_clusters(DBClusterIdentifier="test-cluster")
    assert resp["DBClusters"][0]["DBClusterIdentifier"] == "test-cluster"

def test_rds_cluster_default_field_serialization(rds):
    """Regression: DescribeDBClusters defaults must match real AWS for
    DatabaseName (absent/None), NetworkType ("IPV4"), and EngineLifecycleSupport
    ("open-source-rds-extended-support") when not supplied at create time."""
    rds.create_db_cluster(
        DBClusterIdentifier="cluster-defaults",
        Engine="aurora-mysql",
        MasterUsername="root",
        MasterUserPassword="password123",
    )
    cluster = rds.describe_db_clusters(DBClusterIdentifier="cluster-defaults")["DBClusters"][0]
    # AWS returns null/absent when no initial database was specified, not "".
    assert cluster.get("DatabaseName") is None
    assert cluster.get("NetworkType") == "IPV4"
    assert cluster.get("EngineLifecycleSupport") == "open-source-rds-extended-support"
    assert cluster["EngineVersion"] == DEFAULT_AURORA_MYSQL_ENGINE_VERSION

def test_rds_cluster_explicit_field_round_trip(rds):
    """Explicit DatabaseName / NetworkType / EngineLifecycleSupport round-trip
    through DescribeDBClusters."""
    rds.create_db_cluster(
        DBClusterIdentifier="cluster-explicit",
        Engine="aurora-mysql",
        MasterUsername="root",
        MasterUserPassword="password123",
        DatabaseName="mydb",
        NetworkType="DUAL",
        EngineLifecycleSupport="open-source-rds-extended-support-disabled",
    )
    cluster = rds.describe_db_clusters(DBClusterIdentifier="cluster-explicit")["DBClusters"][0]
    assert cluster.get("DatabaseName") == "mydb"
    assert cluster.get("NetworkType") == "DUAL"
    assert cluster.get("EngineLifecycleSupport") == "open-source-rds-extended-support-disabled"

def test_rds_create_instance_v2(rds):
    resp = rds.create_db_instance(
        DBInstanceIdentifier="rds-ci-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
        DBName="mydb",
    )
    inst = resp["DBInstance"]
    assert inst["DBInstanceIdentifier"] == "rds-ci-v2"
    assert inst["DBInstanceStatus"] in ("creating", "available")
    inst = _wait_for_rds(rds, "rds-ci-v2")
    assert inst["DBInstanceStatus"] == "available"
    # Real AWS CreateDBInstance returns "creating" when a backing container
    # is being spawned, "available" when the call is control-plane-only.
    # Both are valid post-create states; ministack mirrors that.
    assert inst["DBInstanceStatus"] in ("available", "creating")
    assert inst["Engine"] == "postgres"
    assert "Address" in inst["Endpoint"]
    assert "Port" in inst["Endpoint"]

def test_rds_describe_instances_v2(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-di-v2a",
        DBInstanceClass="db.t3.micro",
        Engine="mysql",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
    )
    rds.create_db_instance(
        DBInstanceIdentifier="rds-di-v2b",
        DBInstanceClass="db.t3.small",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
    )
    resp = rds.describe_db_instances()
    ids = [i["DBInstanceIdentifier"] for i in resp["DBInstances"]]
    assert "rds-di-v2a" in ids
    assert "rds-di-v2b" in ids

    resp2 = rds.describe_db_instances(DBInstanceIdentifier="rds-di-v2a")
    assert len(resp2["DBInstances"]) == 1
    assert resp2["DBInstances"][0]["Engine"] == "mysql"


def test_rds_describe_instances_filters_by_cluster(rds):
    """The AWS Query wire form scopes instances to the requested clusters."""
    cluster_ids = ["rds-filter-cluster-a", "rds-filter-cluster-b"]
    instance_ids = ["rds-filter-instance-a", "rds-filter-instance-b"]
    for cluster_id, instance_id in zip(cluster_ids, instance_ids):
        rds.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
        rds.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBInstanceClass="db.t3.micro",
            Engine="aurora-postgresql",
            DBClusterIdentifier=cluster_id,
        )

    filtered = rds.describe_db_instances(
        Filters=[{"Name": "db-cluster-id", "Values": [cluster_ids[0]]}],
    )["DBInstances"]
    assert [instance["DBInstanceIdentifier"] for instance in filtered] == [instance_ids[0]]

    filtered = rds.describe_db_instances(
        Filters=[{"Name": "db-cluster-id", "Values": cluster_ids}],
    )["DBInstances"]
    assert {instance["DBInstanceIdentifier"] for instance in filtered} == set(instance_ids)


def test_rds_delete_instance_v2(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-del-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
    )
    rds.delete_db_instance(DBInstanceIdentifier="rds-del-v2", SkipFinalSnapshot=True)
    with pytest.raises(ClientError) as exc:
        rds.describe_db_instances(DBInstanceIdentifier="rds-del-v2")
    assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"

def test_rds_modify_instance_v2(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-mod-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
    )
    rds.modify_db_instance(
        DBInstanceIdentifier="rds-mod-v2",
        DBInstanceClass="db.t3.small",
        AllocatedStorage=50,
        ApplyImmediately=True,
    )
    resp = rds.describe_db_instances(DBInstanceIdentifier="rds-mod-v2")
    inst = resp["DBInstances"][0]
    assert inst["DBInstanceClass"] == "db.t3.small"
    assert inst["AllocatedStorage"] == 50


def test_rds_modify_instance_iam_database_authentication(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-mod-iam",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
    )
    inst = rds.modify_db_instance(
        DBInstanceIdentifier="rds-mod-iam",
        EnableIAMDatabaseAuthentication=True,
    )["DBInstance"]
    assert inst["IAMDatabaseAuthenticationEnabled"] is False
    assert inst["PendingModifiedValues"] == {"IAMDatabaseAuthenticationEnabled": True}
    rds.modify_db_instance(
        DBInstanceIdentifier="rds-mod-iam",
        EnableIAMDatabaseAuthentication=True,
        ApplyImmediately=True,
    )
    inst = rds.describe_db_instances(DBInstanceIdentifier="rds-mod-iam")["DBInstances"][0]
    assert inst["IAMDatabaseAuthenticationEnabled"] is True


def test_rds_create_instance_honors_preferred_maintenance_window(rds):
    # Regression: CreateDBInstance previously hardcoded
    # PreferredMaintenanceWindow to "sun:05:00-sun:06:00", silently
    # discarding any user-supplied value.
    rds.create_db_instance(
        DBInstanceIdentifier="rds-pmw-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
        PreferredMaintenanceWindow="tue:03:00-tue:04:00",
    )
    resp = rds.describe_db_instances(DBInstanceIdentifier="rds-pmw-v2")
    inst = resp["DBInstances"][0]
    assert inst["PreferredMaintenanceWindow"] == "tue:03:00-tue:04:00"

def test_rds_create_instance_default_preferred_maintenance_window(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-pmw-default-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
    )
    resp = rds.describe_db_instances(DBInstanceIdentifier="rds-pmw-default-v2")
    inst = resp["DBInstances"][0]
    assert inst["PreferredMaintenanceWindow"] == "sun:05:00-sun:06:00"

def test_rds_describe_pending_maintenance_actions_noop(rds):
    cid = f"pending-maint-{_uuid_mod.uuid4().hex[:10]}"
    rds.create_db_cluster(
        DBClusterIdentifier=cid,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    cluster_arn = rds.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0]["DBClusterArn"]

    resp = rds.describe_pending_maintenance_actions(ResourceIdentifier=cluster_arn)
    assert resp["PendingMaintenanceActions"] == []

    resp = rds.describe_pending_maintenance_actions()
    assert resp["PendingMaintenanceActions"] == []

    resp = rds.describe_pending_maintenance_actions(
        ResourceIdentifier=cluster_arn,
        Filters=[{"Name": "db-cluster-id", "Values": [cid]}],
        Marker="ignored-marker",
        MaxRecords=20,
    )
    assert resp["PendingMaintenanceActions"] == []

def test_rds_create_cluster_v2(rds):
    resp = rds.create_db_cluster(
        DBClusterIdentifier="rds-cc-v2",
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="pass123",
    )
    cluster = resp["DBCluster"]
    assert cluster["DBClusterIdentifier"] == "rds-cc-v2"
    assert cluster["Status"] == "creating"
    assert cluster["Engine"] == "aurora-postgresql"
    assert "DBClusterArn" in cluster

    desc = rds.describe_db_clusters(DBClusterIdentifier="rds-cc-v2")
    assert desc["DBClusters"][0]["DBClusterIdentifier"] == "rds-cc-v2"

def test_rds_engine_versions_v2(rds):
    pg = rds.describe_db_engine_versions(Engine="postgres")
    assert len(pg["DBEngineVersions"]) > 0
    assert all(v["Engine"] == "postgres" for v in pg["DBEngineVersions"])

    mysql = rds.describe_db_engine_versions(Engine="mysql")
    assert len(mysql["DBEngineVersions"]) > 0
    assert all(v["Engine"] == "mysql" for v in mysql["DBEngineVersions"])

def test_rds_snapshot_v2(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-snap-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
    )
    resp = rds.create_db_snapshot(
        DBSnapshotIdentifier="rds-snap-v2-s1",
        DBInstanceIdentifier="rds-snap-v2",
    )
    snap = resp["DBSnapshot"]
    assert snap["DBSnapshotIdentifier"] == "rds-snap-v2-s1"
    assert snap["Status"] == "available"

    desc = rds.describe_db_snapshots(DBSnapshotIdentifier="rds-snap-v2-s1")
    assert len(desc["DBSnapshots"]) == 1

    rds.delete_db_snapshot(DBSnapshotIdentifier="rds-snap-v2-s1")
    with pytest.raises(ClientError) as exc:
        rds.describe_db_snapshots(DBSnapshotIdentifier="rds-snap-v2-s1")
    assert exc.value.response["Error"]["Code"] == "DBSnapshotNotFound"

def test_rds_tags_v2(rds):
    rds.create_db_instance(
        DBInstanceIdentifier="rds-tag-v2",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
        Tags=[{"Key": "env", "Value": "dev"}],
    )
    arn = rds.describe_db_instances(DBInstanceIdentifier="rds-tag-v2")["DBInstances"][0]["DBInstanceArn"]

    tags = rds.list_tags_for_resource(ResourceName=arn)["TagList"]
    assert any(t["Key"] == "env" and t["Value"] == "dev" for t in tags)

    rds.add_tags_to_resource(ResourceName=arn, Tags=[{"Key": "team", "Value": "dba"}])
    tags2 = rds.list_tags_for_resource(ResourceName=arn)["TagList"]
    assert any(t["Key"] == "team" and t["Value"] == "dba" for t in tags2)

    rds.remove_tags_from_resource(ResourceName=arn, TagKeys=["env"])
    tags3 = rds.list_tags_for_resource(ResourceName=arn)["TagList"]
    assert not any(t["Key"] == "env" for t in tags3)
    assert any(t["Key"] == "team" for t in tags3)

def test_rds_cluster_parameter_group(rds):
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cpg",
        DBParameterGroupFamily="aurora-mysql8.0",
        Description="Test cluster param group",
    )
    resp = rds.describe_db_cluster_parameter_groups(DBClusterParameterGroupName="test-cpg")
    groups = resp["DBClusterParameterGroups"]
    assert len(groups) >= 1
    assert groups[0]["DBClusterParameterGroupName"] == "test-cpg"
    rds.delete_db_cluster_parameter_group(DBClusterParameterGroupName="test-cpg")

def test_rds_create_parameter_group_refuses_an_existing_name(rds):
    """AWS refuses a second create of a parameter group; it must not replace the group with an empty one."""
    name = f"pg-dup-{_uuid_mod.uuid4().hex[:8]}"
    rds.create_db_parameter_group(DBParameterGroupName=name, DBParameterGroupFamily="mysql8.0", Description="d")
    rds.create_db_cluster_parameter_group(DBClusterParameterGroupName=name,
                                          DBParameterGroupFamily="aurora-mysql8.0", Description="d")
    rds.modify_db_parameter_group(DBParameterGroupName=name, Parameters=[
        {"ParameterName": "max_connections", "ParameterValue": "100", "ApplyMethod": "immediate"}])
    try:
        for create in (
            lambda: rds.create_db_parameter_group(DBParameterGroupName=name,
                                                  DBParameterGroupFamily="mysql8.0", Description="d"),
            lambda: rds.create_db_cluster_parameter_group(DBClusterParameterGroupName=name,
                                                          DBParameterGroupFamily="aurora-mysql8.0", Description="d"),
        ):
            with pytest.raises(ClientError) as exc:
                create()
            assert exc.value.response["Error"]["Code"] == "DBParameterGroupAlreadyExists"
        params = rds.describe_db_parameters(DBParameterGroupName=name, Source="user")["Parameters"]
        assert [(p["ParameterName"], p["ParameterValue"]) for p in params] == [("max_connections", "100")]
    finally:
        rds.delete_db_parameter_group(DBParameterGroupName=name)
        rds.delete_db_cluster_parameter_group(DBClusterParameterGroupName=name)

def test_rds_modify_db_parameter_group(rds):
    rds.create_db_parameter_group(
        DBParameterGroupName="test-mpg",
        DBParameterGroupFamily="mysql8.0",
        Description="Test param group for modify",
    )
    resp = rds.modify_db_parameter_group(
        DBParameterGroupName="test-mpg",
        Parameters=[
            {
                "ParameterName": "max_connections",
                "ParameterValue": "100",
                "ApplyMethod": "immediate",
            }
        ],
    )
    assert resp["DBParameterGroupName"] == "test-mpg"

def test_rds_cluster_snapshot(rds):
    rds.create_db_cluster(
        DBClusterIdentifier="snap-cl",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    rds.create_db_cluster_snapshot(
        DBClusterSnapshotIdentifier="snap-cl-snap",
        DBClusterIdentifier="snap-cl",
    )
    resp = rds.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier="snap-cl-snap")
    snaps = resp["DBClusterSnapshots"]
    assert len(snaps) >= 1
    assert snaps[0]["DBClusterSnapshotIdentifier"] == "snap-cl-snap"
    rds.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier="snap-cl-snap")

def test_rds_describe_db_cluster_snapshot_attributes(rds):
    rds.create_db_cluster(
        DBClusterIdentifier="snap-attr-cl",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    rds.create_db_cluster_snapshot(
        DBClusterSnapshotIdentifier="snap-attr-snap",
        DBClusterIdentifier="snap-attr-cl",
    )
    resp = rds.describe_db_cluster_snapshot_attributes(DBClusterSnapshotIdentifier="snap-attr-snap")
    result = resp["DBClusterSnapshotAttributesResult"]
    assert result["DBClusterSnapshotIdentifier"] == "snap-attr-snap"
    attrs = result["DBClusterSnapshotAttributes"]
    assert len(attrs) >= 1
    restore = next(a for a in attrs if a["AttributeName"] == "restore")
    assert restore["AttributeValues"] == []
    rds.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier="snap-attr-snap")

def test_rds_describe_db_cluster_snapshot_attributes_unknown_id(rds):
    with pytest.raises(ClientError) as exc_info:
        rds.describe_db_cluster_snapshot_attributes(DBClusterSnapshotIdentifier="no-such-snap-attr")
    assert exc_info.value.response["Error"]["Code"] == "DBClusterSnapshotNotFoundFault"

def test_rds_option_group(rds):
    rds.create_option_group(
        OptionGroupName="test-og",
        EngineName="mysql",
        MajorEngineVersion="8.0",
        OptionGroupDescription="Test option group",
    )
    resp = rds.describe_option_groups(OptionGroupName="test-og")
    groups = resp["OptionGroupsList"]
    assert len(groups) >= 1
    assert groups[0]["OptionGroupName"] == "test-og"
    rds.delete_option_group(OptionGroupName="test-og")

def test_rds_start_stop_cluster(rds):
    rds.create_db_cluster(
        DBClusterIdentifier="ss-cl",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    with pytest.raises(ClientError) as exc_info:
        rds.start_db_cluster(DBClusterIdentifier="ss-cl")
    assert exc_info.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
    assert exc_info.value.response["Error"]["Message"] == (
        "DbCluster ss-cl is in available state but expected it to be one of "
        "stopped,inaccessible-encryption-credentials-recoverable."
    )
    rds.stop_db_cluster(DBClusterIdentifier="ss-cl")
    resp = rds.describe_db_clusters(DBClusterIdentifier="ss-cl")
    assert resp["DBClusters"][0]["Status"] == "stopped"
    with pytest.raises(ClientError) as exc_info:
        rds.stop_db_cluster(DBClusterIdentifier="ss-cl")
    assert exc_info.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
    assert exc_info.value.response["Error"]["Message"] == (
        "DbCluster ss-cl is in stopped state but expected it to be one of "
        "available."
    )
    rds.start_db_cluster(DBClusterIdentifier="ss-cl")
    resp2 = rds.describe_db_clusters(DBClusterIdentifier="ss-cl")
    assert resp2["DBClusters"][0]["Status"] == "available"

def test_rds_subnet_group_reflects_ec2_vpc_and_azs(rds, ec2):
    vpc_id = ec2.create_vpc(CidrBlock="10.70.0.0/16")["Vpc"]["VpcId"]
    subnet_a = ec2.create_subnet(
        VpcId=vpc_id,
        CidrBlock="10.70.1.0/24",
        AvailabilityZone="us-east-1a",
    )["Subnet"]["SubnetId"]
    subnet_b = ec2.create_subnet(
        VpcId=vpc_id,
        CidrBlock="10.70.2.0/24",
        AvailabilityZone="us-east-1b",
    )["Subnet"]["SubnetId"]

    response = rds.create_db_subnet_group(
        DBSubnetGroupName="test-reflected-sg",
        DBSubnetGroupDescription="Test reflected SG",
        SubnetIds=[subnet_a, subnet_b],
    )["DBSubnetGroup"]

    assert response["VpcId"] == vpc_id
    assert {
        (subnet["SubnetIdentifier"], subnet["SubnetAvailabilityZone"]["Name"])
        for subnet in response["Subnets"]
    } == {(subnet_a, "us-east-1a"), (subnet_b, "us-east-1b")}


def test_rds_subnet_group_initializes_default_subnets_in_request_scope():
    scoped_rds = _regional_rds("ap-southeast-5", "333333333333")

    group = scoped_rds.create_db_subnet_group(
        DBSubnetGroupName="test-scoped-default-sg",
        DBSubnetGroupDescription="Scoped default subnets",
        SubnetIds=["subnet-00000001", "subnet-00000002"],
    )["DBSubnetGroup"]

    assert group["VpcId"] == "vpc-00000001"
    assert {
        (subnet["SubnetIdentifier"], subnet["SubnetAvailabilityZone"]["Name"])
        for subnet in group["Subnets"]
    } == {
        ("subnet-00000001", "ap-southeast-5a"),
        ("subnet-00000002", "ap-southeast-5b"),
    }


@pytest.mark.parametrize("failure", ["missing", "mixed-vpc"])
def test_rds_create_subnet_group_rejects_invalid_subnets(rds, ec2, failure):
    vpc_a = ec2.create_vpc(CidrBlock="10.71.0.0/16")["Vpc"]["VpcId"]
    subnet_a = ec2.create_subnet(
        VpcId=vpc_a,
        CidrBlock="10.71.1.0/24",
        AvailabilityZone="us-east-1a",
    )["Subnet"]["SubnetId"]
    subnet_ids = [subnet_a, "subnet-does-not-exist"]
    if failure == "mixed-vpc":
        vpc_b = ec2.create_vpc(CidrBlock="10.72.0.0/16")["Vpc"]["VpcId"]
        subnet_b = ec2.create_subnet(
            VpcId=vpc_b,
            CidrBlock="10.72.1.0/24",
            AvailabilityZone="us-east-1b",
        )["Subnet"]["SubnetId"]
        subnet_ids = [subnet_a, subnet_b]

    with pytest.raises(ClientError) as exc_info:
        rds.create_db_subnet_group(
            DBSubnetGroupName=f"test-invalid-{failure}",
            DBSubnetGroupDescription="Test invalid subnet group",
            SubnetIds=subnet_ids,
        )

    assert exc_info.value.response["Error"]["Code"] == "InvalidSubnet"
    assert exc_info.value.response["Error"]["Message"] == (
        "The requested subnet is invalid, or multiple subnets were requested that "
        "are not all in a common VPC."
    )


_AURORA_MEMBER_ABSENT_LISTS = (
    "EnabledCloudwatchLogsExports",
    "ProcessorFeatures",
    "ReadReplicaDBClusterIdentifiers",
    "StatusInfos",
)


def test_rds_aurora_member_lifecycle_response_shapes(rds, ec2):
    """As captured on AWS (us-east-1, Aurora MySQL): the cluster carries
    ReadReplicaIdentifiers and DomainMemberships as empty lists; a member instance
    reports the cluster's DB subnet group and VPC security groups, leaves out four
    empty lists, CreateDBInstance has no Endpoint yet, and DeleteDBInstance (deleting) carries no CertificateDetails."""
    suffix = uuid.uuid4().hex[:8]
    vpc_id = ec2.create_vpc(CidrBlock="10.75.0.0/16")["Vpc"]["VpcId"]
    subnets = [
        ec2.create_subnet(VpcId=vpc_id, CidrBlock=f"10.75.{i}.0/24",
                          AvailabilityZone=f"us-east-1{az}")["Subnet"]["SubnetId"]
        for i, az in ((1, "a"), (2, "c"))
    ]
    sg_id = ec2.create_security_group(GroupName=f"shape-{suffix}", Description="shape",
                                      VpcId=vpc_id)["GroupId"]
    subnet_group = f"shape-sng-{suffix}"
    rds.create_db_subnet_group(DBSubnetGroupName=subnet_group, DBSubnetGroupDescription="shape",
                               SubnetIds=subnets)
    cluster_id, instance_id = f"shape-cl-{suffix}", f"shape-in-{suffix}"
    try:
        responses = [rds.create_db_cluster(
            DBClusterIdentifier=cluster_id, Engine="aurora-mysql", MasterUsername="admin",
            MasterUserPassword="password123", DBSubnetGroupName=subnet_group,
            VpcSecurityGroupIds=[sg_id],
        )["DBCluster"]]
        responses.append(rds.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0])
        responses.append(rds.modify_db_cluster(DBClusterIdentifier=cluster_id, BackupRetentionPeriod=2,
                                               ApplyImmediately=True)["DBCluster"])
        for cluster in responses:
            assert cluster["ReadReplicaIdentifiers"] == []
            assert cluster["DomainMemberships"] == []

        instances = [rds.create_db_instance(
            DBInstanceIdentifier=instance_id, DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql", DBInstanceClass="db.r6g.large",
        )["DBInstance"]]
        assert "Endpoint" not in instances[0]
        instances.append(rds.describe_db_instances(DBInstanceIdentifier=instance_id)["DBInstances"][0])
        instances.append(rds.modify_db_instance(DBInstanceIdentifier=instance_id,
                                                AutoMinorVersionUpgrade=False)["DBInstance"])
        deleted = rds.delete_db_instance(DBInstanceIdentifier=instance_id, SkipFinalSnapshot=True)["DBInstance"]
        instances.append(deleted)
        for inst in instances:
            for field in _AURORA_MEMBER_ABSENT_LISTS:
                assert field not in inst, field
            group = inst["DBSubnetGroup"]
            assert group["DBSubnetGroupName"] == subnet_group
            assert group["VpcId"] == vpc_id
            assert sorted(sn["SubnetIdentifier"] for sn in group["Subnets"]) == sorted(subnets)
            assert all(sn["SubnetStatus"] == "Active" and sn["SubnetAvailabilityZone"]["Name"]
                       for sn in group["Subnets"])
            assert inst["VpcSecurityGroups"] == [{"VpcSecurityGroupId": sg_id, "Status": "active"}]
        assert deleted["DBInstanceStatus"] == "deleting"
        assert "CertificateDetails" not in deleted
    finally:
        _delete_instance(rds, instance_id)
        _delete_cluster(rds, cluster_id)


def test_rds_instance_xml_aurora_member_create_response_has_no_endpoint():
    """As captured on AWS: the CreateDBInstance response for an Aurora member (creating)
    has no Endpoint yet. This holds when MiniStack already reports the member available
    (no Docker). Describe calls and standalone instances keep their rendering."""
    from ministack.services import rds as rds_service

    base = {
        "DBInstanceIdentifier": "unit", "DBInstanceClass": "db.r6g.large", "EngineVersion": "8.0",
        "MasterUsername": "admin", "AllocatedStorage": 1, "DBInstanceArn": "arn",
        "Endpoint": {"Address": "unit.example", "Port": 3306},
    }
    creating_member = {**base, "Engine": "aurora-mysql", "DBClusterIdentifier": "c",
                       "DBInstanceStatus": "creating"}
    assert "<Endpoint>" not in rds_service._instance_xml(creating_member, create_response=True)
    assert "<Endpoint>" in rds_service._instance_xml(creating_member)
    assert "<Endpoint>" not in rds_service._instance_xml(
        {**creating_member, "DBInstanceStatus": "available"}, create_response=True)
    standalone = {**base, "Engine": "mysql", "DBInstanceStatus": "creating"}
    xml = rds_service._instance_xml(standalone, create_response=True)
    assert "<Endpoint>" in xml
    assert "<StatusInfos/>" in xml
    assert "<ProcessorFeatures></ProcessorFeatures>" in xml
def test_rds_create_db_cluster_rejects_missing_subnet_group(rds):
    """As captured on AWS (us-east-1): CreateDBCluster with a DB subnet group that
    does not exist answers 404 DBSubnetGroupNotFoundFault and creates nothing."""
    cluster_id = f"missing-sng-{uuid.uuid4().hex[:8]}"
    subnet_group = f"missing-sng-{uuid.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        rds.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
            DBSubnetGroupName=subnet_group,
        )
    assert exc.value.response["Error"]["Code"] == "DBSubnetGroupNotFoundFault"
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    assert exc.value.response["Error"]["Message"] == (
        f"DB subnet group '{subnet_group}' does not exist."
    )
    with pytest.raises(ClientError) as described:
        rds.describe_db_clusters(DBClusterIdentifier=cluster_id)
    assert described.value.response["Error"]["Code"] == "DBClusterNotFoundFault"


def test_rds_create_db_cluster_accepts_existing_subnet_group(rds, ec2):
    vpc_id = ec2.create_vpc(CidrBlock="10.74.0.0/16")["Vpc"]["VpcId"]
    subnets = [
        ec2.create_subnet(VpcId=vpc_id, CidrBlock=f"10.74.{i}.0/24",
                          AvailabilityZone=f"us-east-1{az}")["Subnet"]["SubnetId"]
        for i, az in ((1, "a"), (2, "b"))
    ]
    subnet_group = f"present-sng-{uuid.uuid4().hex[:8]}"
    rds.create_db_subnet_group(
        DBSubnetGroupName=subnet_group,
        DBSubnetGroupDescription="present",
        SubnetIds=subnets,
    )
    cluster_id = f"present-sng-{uuid.uuid4().hex[:8]}"
    try:
        cluster = rds.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
            DBSubnetGroupName=subnet_group,
        )["DBCluster"]
        assert cluster["DBSubnetGroup"] == subnet_group
    finally:
        _delete_cluster(rds, cluster_id)
        rds.delete_db_subnet_group(DBSubnetGroupName=subnet_group)


def test_rds_modify_subnet_group(rds, ec2):
    vpc_id = ec2.create_vpc(CidrBlock="10.73.0.0/16")["Vpc"]["VpcId"]
    subnets = [
        ec2.create_subnet(
            VpcId=vpc_id,
            CidrBlock=f"10.73.{index}.0/24",
            AvailabilityZone=f"us-east-1{az}",
        )["Subnet"]["SubnetId"]
        for index, az in ((1, "a"), (2, "b"), (3, "c"))
    ]
    rds.create_db_subnet_group(
        DBSubnetGroupName="test-mod-sg",
        DBSubnetGroupDescription="Test SG",
        SubnetIds=subnets[:2],
    )
    rds.modify_db_subnet_group(
        DBSubnetGroupName="test-mod-sg",
        DBSubnetGroupDescription="Updated SG",
        SubnetIds=subnets[1:],
    )
    resp = rds.describe_db_subnet_groups(DBSubnetGroupName="test-mod-sg")
    group = resp["DBSubnetGroups"][0]
    assert group["DBSubnetGroupDescription"] == "Updated SG"
    assert group["VpcId"] == vpc_id
    assert [subnet["SubnetIdentifier"] for subnet in group["Subnets"]] == subnets[1:]

    with pytest.raises(ClientError) as exc_info:
        rds.modify_db_subnet_group(
            DBSubnetGroupName="test-mod-sg",
            DBSubnetGroupDescription="Should not persist",
            SubnetIds=[subnets[0], "subnet-does-not-exist"],
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidSubnet"

    unchanged = rds.describe_db_subnet_groups(DBSubnetGroupName="test-mod-sg")
    assert unchanged["DBSubnetGroups"][0]["DBSubnetGroupDescription"] == "Updated SG"

    before_cross_vpc = unchanged["DBSubnetGroups"][0]
    other_vpc_id = ec2.create_vpc(CidrBlock="10.74.0.0/16")["Vpc"]["VpcId"]
    other_subnets = [
        ec2.create_subnet(
            VpcId=other_vpc_id,
            CidrBlock=f"10.74.{index}.0/24",
            AvailabilityZone=f"us-east-1{az}",
        )["Subnet"]["SubnetId"]
        for index, az in ((1, "a"), (2, "b"))
    ]
    with pytest.raises(ClientError) as exc_info:
        rds.modify_db_subnet_group(
            DBSubnetGroupName="test-mod-sg",
            DBSubnetGroupDescription="Cross-VPC description must not persist",
            SubnetIds=other_subnets,
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidSubnet"
    assert exc_info.value.response["Error"]["Message"] == (
        "The requested subnet is invalid, or multiple subnets were requested that "
        "are not all in a common VPC."
    )

    after_cross_vpc = rds.describe_db_subnet_groups(
        DBSubnetGroupName="test-mod-sg"
    )["DBSubnetGroups"][0]
    assert after_cross_vpc == before_cross_vpc


def test_rds_modify_legacy_subnet_group_adopts_resolved_vpc():
    from copy import deepcopy

    from ministack.services import ec2 as ec2_service
    from ministack.services import rds as rds_service

    group_name = "test-legacy-mod-sg"
    vpc_id = "vpc-test-legacy"
    subnet_ids = [
        "subnet-test-legacy-a",
        "subnet-test-legacy-b",
        "subnet-test-legacy-c",
    ]
    other_vpc_id = "vpc-test-legacy-other"
    other_subnet_ids = [
        "subnet-test-legacy-other-a",
        "subnet-test-legacy-other-b",
    ]
    all_subnet_ids = subnet_ids + other_subnet_ids

    for index, subnet_id in enumerate(subnet_ids):
        ec2_service._subnets[subnet_id] = {
            "SubnetId": subnet_id,
            "VpcId": vpc_id,
            "AvailabilityZone": f"us-east-1{chr(ord('a') + index)}",
        }
    for index, subnet_id in enumerate(other_subnet_ids):
        ec2_service._subnets[subnet_id] = {
            "SubnetId": subnet_id,
            "VpcId": other_vpc_id,
            "AvailabilityZone": f"us-east-1{chr(ord('a') + index)}",
        }

    try:
        status, _, _ = rds_service._create_subnet_group({
            "DBSubnetGroupName": group_name,
            "DBSubnetGroupDescription": "Legacy SG",
            "SubnetIds.member.1": subnet_ids[0],
            "SubnetIds.member.2": subnet_ids[1],
        })
        assert status == 200

        persisted_groups = rds_service.get_state()["subnet_groups"]
        persisted_groups[group_name]["VpcId"] = "vpc-00000000"
        rds_service._subnet_groups.clear()
        rds_service.load_persisted_state({"subnet_groups": persisted_groups})

        status, _, _ = rds_service._modify_subnet_group({
            "DBSubnetGroupName": group_name,
            "DBSubnetGroupDescription": "Upgraded SG",
            "SubnetIds.member.1": subnet_ids[1],
            "SubnetIds.member.2": subnet_ids[2],
        })
        assert status == 200
        upgraded = rds_service._subnet_groups[group_name]
        assert upgraded["VpcId"] == vpc_id
        assert [
            subnet["SubnetIdentifier"] for subnet in upgraded["Subnets"]
        ] == subnet_ids[1:]

        before_cross_vpc = deepcopy(upgraded)
        status, _, body = rds_service._modify_subnet_group({
            "DBSubnetGroupName": group_name,
            "DBSubnetGroupDescription": "Cross-VPC description must not persist",
            "SubnetIds.member.1": other_subnet_ids[0],
            "SubnetIds.member.2": other_subnet_ids[1],
        })
        assert status == 400
        assert b"<Code>InvalidSubnet</Code>" in body
        assert rds_service._subnet_groups[group_name] == before_cross_vpc
    finally:
        rds_service._subnet_groups.pop(group_name, None)
        for subnet_id in all_subnet_ids:
            ec2_service._subnets.pop(subnet_id, None)


def test_rds_snapshot_crud(rds):
    """CreateDBSnapshot / DescribeDBSnapshots / DeleteDBSnapshot."""
    rds.create_db_instance(
        DBInstanceIdentifier="qa-rds-snap-db",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
    )
    try:
        rds.create_db_snapshot(DBSnapshotIdentifier="qa-rds-snap-1", DBInstanceIdentifier="qa-rds-snap-db")
        snaps = rds.describe_db_snapshots(DBSnapshotIdentifier="qa-rds-snap-1")["DBSnapshots"]
        assert len(snaps) == 1
        assert snaps[0]["DBSnapshotIdentifier"] == "qa-rds-snap-1"
        assert snaps[0]["Status"] == "available"
        rds.delete_db_snapshot(DBSnapshotIdentifier="qa-rds-snap-1")
        snaps2 = rds.describe_db_snapshots()["DBSnapshots"]
        assert not any(s["DBSnapshotIdentifier"] == "qa-rds-snap-1" for s in snaps2)
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="qa-rds-snap-db", SkipFinalSnapshot=True)

def test_rds_deletion_protection(rds):
    """DeleteDBInstance fails when DeletionProtection=True."""
    rds.create_db_instance(
        DBInstanceIdentifier="qa-rds-protected",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
        DeletionProtection=True,
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.delete_db_instance(DBInstanceIdentifier="qa-rds-protected")
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    finally:
        rds.modify_db_instance(
            DBInstanceIdentifier="qa-rds-protected",
            DeletionProtection=False,
            ApplyImmediately=True,
        )
        rds.delete_db_instance(DBInstanceIdentifier="qa-rds-protected", SkipFinalSnapshot=True)

def test_rds_global_cluster_lifecycle(rds):
    """CreateGlobalCluster / DescribeGlobalClusters / DeleteGlobalCluster lifecycle."""
    rds.create_global_cluster(
        GlobalClusterIdentifier="test-global-1",
        Engine="aurora-postgresql",
        EngineVersion="15.13",
    )
    try:
        resp = rds.describe_global_clusters(GlobalClusterIdentifier="test-global-1")
        gcs = resp["GlobalClusters"]
        assert len(gcs) == 1
        gc = gcs[0]
        assert gc["GlobalClusterIdentifier"] == "test-global-1"
        assert gc["Engine"] == "aurora-postgresql"
        assert gc["Status"] == "available"
        assert "GlobalClusterArn" in gc
        assert "GlobalClusterResourceId" in gc
    finally:
        rds.delete_global_cluster(GlobalClusterIdentifier="test-global-1")

    with pytest.raises(ClientError) as exc:
        rds.describe_global_clusters(GlobalClusterIdentifier="test-global-1")
    assert exc.value.response["Error"]["Code"] == "GlobalClusterNotFoundFault"

def test_rds_global_cluster_shape_matches_aws(rds):
    """#2464, captured on AWS (us-east-1): defaults, lifecycle support, encryption type and DatabaseName."""
    plain = rds.create_global_cluster(GlobalClusterIdentifier="gc-shape-plain", Engine="aurora-postgresql")["GlobalCluster"]
    enc = rds.create_global_cluster(GlobalClusterIdentifier="gc-shape-enc", Engine="aurora-postgresql",
                                    StorageEncrypted=True, DatabaseName="appdb")["GlobalCluster"]
    mysql = rds.create_global_cluster(GlobalClusterIdentifier="gc-shape-my", Engine="aurora-mysql")["GlobalCluster"]
    try:
        assert list(plain) == ["GlobalClusterIdentifier", "GlobalClusterResourceId", "GlobalClusterArn", "Status",
                               "Engine", "EngineVersion", "EngineLifecycleSupport", "StorageEncrypted",
                               "StorageEncryptionType", "DeletionProtection", "GlobalClusterMembers", "Endpoint",
                               "TagList"]
        assert re.fullmatch(r"cluster-[0-9a-f]{16}", plain["GlobalClusterResourceId"])
        assert (plain["EngineVersion"], plain["EngineLifecycleSupport"], plain["StorageEncryptionType"]) == (
            "17.9", "open-source-rds-extended-support", "sse-rds")
        assert (enc["DatabaseName"], enc["StorageEncrypted"], enc["StorageEncryptionType"]) == ("appdb", True, "sse-kms")
        assert (mysql["EngineVersion"], mysql["StorageEncryptionType"]) == ("8.0.mysql_aurora.3.10.3", "sse-rds")
    finally:
        for gc_id in ("gc-shape-plain", "gc-shape-enc", "gc-shape-my"):
            rds.delete_global_cluster(GlobalClusterIdentifier=gc_id)


@pytest.mark.parametrize("engine", ["aurora-postgresql", "aurora-mysql"])
def test_rds_global_cluster_tags_lifecycle(rds, engine):
    global_id = f"global-tags-{uuid.uuid4().hex[:8]}"
    tags = [{"Key": "operator", "Value": "example&owner"},
            {"Key": "environment", "Value": "test"}]
    west = _regional_rds("us-west-2")
    gc = rds.create_global_cluster(
        GlobalClusterIdentifier=global_id, Engine=engine, Tags=tags,
    )["GlobalCluster"]
    arn = gc["GlobalClusterArn"]
    try:
        assert gc["TagList"] == tags
        assert west.list_tags_for_resource(ResourceName=arn)["TagList"] == tags
        assert west.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]["TagList"] == tags

        with pytest.raises(ClientError):
            rds.create_global_cluster(
                GlobalClusterIdentifier=global_id, Engine=engine,
                Tags=[{"Key": "operator", "Value": "rejected"}],
            )
        assert rds.list_tags_for_resource(ResourceName=arn)["TagList"] == tags

        west.add_tags_to_resource(
            ResourceName=arn, Tags=[{"Key": "operator", "Value": "updated"}],
        )
        rds.remove_tags_from_resource(ResourceName=arn, TagKeys=["environment"])
        expected = [{"Key": "operator", "Value": "updated"}]
        assert rds.list_tags_for_resource(ResourceName=arn)["TagList"] == expected
        assert rds.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]["TagList"] == expected

        renamed = global_id + "-renamed"
        gc = rds.modify_global_cluster(
            GlobalClusterIdentifier=global_id, NewGlobalClusterIdentifier=renamed,
        )["GlobalCluster"]
        global_id = renamed
        arn = gc["GlobalClusterArn"]
        assert gc["TagList"] == expected
        assert west.list_tags_for_resource(ResourceName=arn)["TagList"] == expected
        assert rds.delete_global_cluster(
            GlobalClusterIdentifier=global_id,
        )["GlobalCluster"]["TagList"] == expected
        gc = rds.create_global_cluster(
            GlobalClusterIdentifier=global_id, Engine=engine,
        )["GlobalCluster"]
        assert gc["TagList"] == []
        assert rds.list_tags_for_resource(ResourceName=arn)["TagList"] == []
    finally:
        rds.delete_global_cluster(GlobalClusterIdentifier=global_id)


def test_rds_describe_global_clusters_member_element(rds):
    """Each cluster in DescribeGlobalClusters is a <GlobalClusterMember> element.

    botocore reads the items of a list whatever their element name, so boto3
    cannot tell; SDKs that match the name, such as aws-sdk-go-v2, found no
    clusters when they were <GlobalCluster> elements.
    """
    import xml.etree.ElementTree as ET

    import requests
    rds.create_global_cluster(
        GlobalClusterIdentifier="test-global-wire",
        Engine="aurora-postgresql",
        EngineVersion="15.13",
    )
    try:
        response = requests.post(
            ENDPOINT,
            data={"Action": "DescribeGlobalClusters", "Version": "2014-10-31",
                  "GlobalClusterIdentifier": "test-global-wire"},
            headers={"Authorization": "AWS4-HMAC-SHA256 "
                     "Credential=test/20260930/us-east-1/rds/aws4_request"},
            timeout=10,
        )
        assert response.status_code == 200
        clusters = ET.fromstring(response.content).find(".//{*}GlobalClusters")
        assert [child.tag.rpartition("}")[2] for child in clusters] == ["GlobalClusterMember"]
        assert clusters[0].findtext("{*}GlobalClusterIdentifier") == "test-global-wire"
    finally:
        rds.delete_global_cluster(GlobalClusterIdentifier="test-global-wire")

def test_rds_global_cluster_with_source(rds):
    """CreateGlobalCluster with SourceDBClusterIdentifier picks up engine from source."""
    source_tags = [{"Key": "source-only", "Value": "regional"}]
    global_tags = [{"Key": "operator", "Value": "global"}]
    source = rds.create_db_cluster(
        DBClusterIdentifier="gc-source-cluster",
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
        Tags=source_tags,
    )["DBCluster"]
    try:
        rds.create_global_cluster(
            GlobalClusterIdentifier="test-global-src",
            SourceDBClusterIdentifier="gc-source-cluster",
            Tags=global_tags,
        )
        resp = rds.describe_global_clusters(GlobalClusterIdentifier="test-global-src")
        gc = resp["GlobalClusters"][0]
        assert gc["Engine"] == "aurora-postgresql"
        assert gc["TagList"] == global_tags
        assert rds.list_tags_for_resource(ResourceName=gc["GlobalClusterArn"])["TagList"] == global_tags
        assert rds.list_tags_for_resource(ResourceName=source["DBClusterArn"])["TagList"] == source_tags
        members = gc["GlobalClusterMembers"]
        assert len(members) == 1
        assert members[0]["IsWriter"] is True

        # Remove the member, then delete
        rds.remove_from_global_cluster(
            GlobalClusterIdentifier="test-global-src",
            DbClusterIdentifier=source["DBClusterArn"],
        )
        resp2 = rds.describe_global_clusters(GlobalClusterIdentifier="test-global-src")
        assert len(resp2["GlobalClusters"][0]["GlobalClusterMembers"]) == 0

        rds.delete_global_cluster(GlobalClusterIdentifier="test-global-src")
    finally:
        rds.delete_db_cluster(DBClusterIdentifier="gc-source-cluster", SkipFinalSnapshot=True)

def test_rds_global_cluster_delete_with_members_fails(rds):
    """DeleteGlobalCluster fails when writer members still attached."""
    member_arn = rds.create_db_cluster(
        DBClusterIdentifier="gc-member-cluster",
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )["DBCluster"]["DBClusterArn"]
    rds.create_global_cluster(
        GlobalClusterIdentifier="test-global-members",
        SourceDBClusterIdentifier="gc-member-cluster",
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.delete_global_cluster(GlobalClusterIdentifier="test-global-members")
        assert exc.value.response["Error"]["Code"] == "InvalidGlobalClusterStateFault"
    finally:
        rds.remove_from_global_cluster(
            GlobalClusterIdentifier="test-global-members",
            DbClusterIdentifier=member_arn,
        )
        rds.delete_global_cluster(GlobalClusterIdentifier="test-global-members")
        rds.delete_db_cluster(DBClusterIdentifier="gc-member-cluster", SkipFinalSnapshot=True)

def test_rds_global_cluster_modify(rds):
    """ModifyGlobalCluster can rename and toggle DeletionProtection."""
    rds.create_global_cluster(
        GlobalClusterIdentifier="test-global-mod",
        Engine="aurora-postgresql",
    )
    try:
        rds.modify_global_cluster(
            GlobalClusterIdentifier="test-global-mod",
            DeletionProtection=True,
        )
        gc = rds.describe_global_clusters(
            GlobalClusterIdentifier="test-global-mod"
        )["GlobalClusters"][0]
        assert gc["DeletionProtection"] is True

        # Cannot delete while protected
        with pytest.raises(ClientError) as exc:
            rds.delete_global_cluster(GlobalClusterIdentifier="test-global-mod")
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"

        # Rename
        rds.modify_global_cluster(
            GlobalClusterIdentifier="test-global-mod",
            NewGlobalClusterIdentifier="test-global-renamed",
            DeletionProtection=False,
        )
        resp = rds.describe_global_clusters(GlobalClusterIdentifier="test-global-renamed")
        assert resp["GlobalClusters"][0]["GlobalClusterIdentifier"] == "test-global-renamed"

        with pytest.raises(ClientError):
            rds.describe_global_clusters(GlobalClusterIdentifier="test-global-mod")
    finally:
        try:
            rds.modify_global_cluster(
                GlobalClusterIdentifier="test-global-renamed",
                DeletionProtection=False,
            )
            rds.delete_global_cluster(GlobalClusterIdentifier="test-global-renamed")
        except Exception:
            pass



def test_rds_modify_and_describe_db_parameters(rds):
    """ModifyDBParameterGroup stores ApplyMethod; DescribeDBParameters returns it with Source filter."""
    rds.create_db_parameter_group(
        DBParameterGroupName="test-param-persist",
        DBParameterGroupFamily="mysql8.0",
        Description="param persistence test",
    )
    rds.modify_db_parameter_group(
        DBParameterGroupName="test-param-persist",
        Parameters=[
            {
                "ParameterName": "max_connections",
                "ParameterValue": "200",
                "ApplyMethod": "immediate",
            },
            {
                "ParameterName": "custom_param_xyz",
                "ParameterValue": "hello",
                "ApplyMethod": "pending-reboot",
            },
        ],
    )
    # Describe with Source=user - should only return modified params
    resp = rds.describe_db_parameters(
        DBParameterGroupName="test-param-persist", Source="user"
    )
    params = resp["Parameters"]
    names = [p["ParameterName"] for p in params]
    assert "max_connections" in names
    assert "custom_param_xyz" in names
    mc = next(p for p in params if p["ParameterName"] == "max_connections")
    assert mc["ParameterValue"] == "200"
    assert mc["ApplyMethod"] == "immediate"
    cp = next(p for p in params if p["ParameterName"] == "custom_param_xyz")
    assert cp["ParameterValue"] == "hello"
    assert cp["ApplyMethod"] == "pending-reboot"


def test_rds_reset_db_parameters(rds):
    """ResetDBParameterGroup supports targeted and full reset of user overrides."""
    rds.create_db_parameter_group(
        DBParameterGroupName="test-param-reset",
        DBParameterGroupFamily="mysql8.0",
        Description="param reset test",
    )
    rds.modify_db_parameter_group(
        DBParameterGroupName="test-param-reset",
        Parameters=[
            {
                "ParameterName": "max_connections",
                "ParameterValue": "200",
                "ApplyMethod": "immediate",
            },
            {
                "ParameterName": "custom_param_xyz",
                "ParameterValue": "hello",
                "ApplyMethod": "pending-reboot",
            },
        ],
    )

    rds.reset_db_parameter_group(
        DBParameterGroupName="test-param-reset",
        Parameters=[
            {
                "ParameterName": "custom_param_xyz",
                "ApplyMethod": "pending-reboot",
            },
        ],
    )
    resp = rds.describe_db_parameters(
        DBParameterGroupName="test-param-reset", Source="user"
    )
    names = [p["ParameterName"] for p in resp["Parameters"]]
    assert "max_connections" in names
    assert "custom_param_xyz" not in names

    rds.reset_db_parameter_group(
        DBParameterGroupName="test-param-reset",
        ResetAllParameters=True,
    )
    resp2 = rds.describe_db_parameters(
        DBParameterGroupName="test-param-reset", Source="user"
    )
    assert len(resp2["Parameters"]) == 0

    defaults = rds.describe_db_parameters(
        DBParameterGroupName="test-param-reset", Source="engine-default"
    )["Parameters"]
    max_connections = next(
        p for p in defaults if p["ParameterName"] == "max_connections"
    )
    assert max_connections["ParameterValue"] == "151"


def test_rds_default_cluster_parameter_groups_exist_for_aurora_families(rds):
    """Each Aurora engine family has a default cluster parameter group, which a new cluster uses."""
    rds.create_db_cluster(
        DBClusterIdentifier="default-pg-cluster",
        Engine="aurora-postgresql",
        EngineVersion="16.8",
        MasterUsername="admin",
        MasterUserPassword="password1",
    )
    cluster = rds.describe_db_clusters(DBClusterIdentifier="default-pg-cluster")["DBClusters"][0]
    assert cluster["DBClusterParameterGroup"] == "default.aurora-postgresql16"
    group = rds.describe_db_cluster_parameter_groups(
        DBClusterParameterGroupName="default.aurora-postgresql16")["DBClusterParameterGroups"][0]
    assert group["DBParameterGroupFamily"] == "aurora-postgresql16"
    assert rds.describe_db_cluster_parameters(DBClusterParameterGroupName="default.aurora-mysql8.0")
    with pytest.raises(ClientError) as exc:
        rds.describe_db_cluster_parameter_groups(DBClusterParameterGroupName="default.not-a-family")
    assert exc.value.response["Error"]["Code"] == "DBParameterGroupNotFound"

def test_rds_default_aurora_db_parameter_group_parameters_readable(rds):
    """As captured on AWS (us-east-1): DescribeDBParameters on the default DB
    parameter group of an Aurora family, here default.aurora-mysql8.0, with
    Source=user answers an empty list. Nobody can modify a default group."""
    response = rds.describe_db_parameters(
        DBParameterGroupName="default.aurora-mysql8.0", Source="user", MaxRecords=100,
    )
    assert response["Parameters"] == []
    with pytest.raises(ClientError) as exc:
        rds.describe_db_parameters(DBParameterGroupName="default.not-a-family")
    assert exc.value.response["Error"]["Code"] == "DBParameterGroupNotFound"
    # The group is answered, not stored: listings stay as before.
    names = {g["DBParameterGroupName"] for g in rds.describe_db_parameter_groups()["DBParameterGroups"]}
    assert "default.aurora-mysql8.0" not in names


def _settled_cluster(client, cid):
    """Describe a cluster until its major upgrade has finished (it takes two describes)."""
    for _ in range(3):
        cluster = client.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0]
        if "PendingModifiedValues" not in cluster:
            return cluster
    raise AssertionError("upgrade never settled")


def test_rds_default_cluster_parameter_groups_listed_once_materialized_and_follow_major_upgrade():
    """Real AWS (us-west-2): a default group is listed only once described by name or used by a cluster."""
    rds = boto3.client("rds", endpoint_url=os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566"),
                       aws_access_key_id="424242424242", aws_secret_access_key="test", region_name="us-west-2")
    def listed():
        return {g["DBClusterParameterGroupName"]
                for g in rds.describe_db_cluster_parameter_groups()["DBClusterParameterGroups"]}

    assert not any(n.startswith("default.") for n in listed())
    rds.describe_db_cluster_parameter_groups(DBClusterParameterGroupName="default.aurora-postgresql16")
    assert {n for n in listed() if n.startswith("default.")} == {"default.aurora-postgresql16"}
    rds.create_db_cluster(DBClusterIdentifier="mat-pg15", Engine="aurora-postgresql", EngineVersion="15.13",
                          MasterUsername="admin", MasterUserPassword="password1")
    assert {n for n in listed() if n.startswith("default.")} == {
        "default.aurora-postgresql15", "default.aurora-postgresql16"}

    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="keep-me", DBParameterGroupFamily="aurora-mysql8.0", Description="x")
    for cid in ("up-default", "up-custom"):
        rds.create_db_cluster(DBClusterIdentifier=cid, Engine="aurora-mysql", EngineVersion="5.7.mysql_aurora.2.12.6",
                              MasterUsername="admin", MasterUserPassword="password1",
                              **({"DBClusterParameterGroupName": "keep-me"} if cid == "up-custom" else {}))
        rds.modify_db_cluster(DBClusterIdentifier=cid, EngineVersion="8.0.mysql_aurora.3.10.3",
                              AllowMajorVersionUpgrade=True, ApplyImmediately=True)
    got = {cid: _settled_cluster(rds, cid)["DBClusterParameterGroup"] for cid in ("up-default", "up-custom")}
    assert got == {"up-default": "default.aurora-mysql8.0", "up-custom": "keep-me"}
    assert "default.aurora-mysql8.0" in listed()


def test_rds_default_cluster_parameter_group_follows_prefix_and_global_upgrades(rds):
    def make(cid, **kw):
        rds.create_db_cluster(DBClusterIdentifier=cid, Engine="aurora-postgresql", EngineVersion="16.8",
                              MasterUsername="admin", MasterUserPassword="password1", **kw)

    def group(cid):
        return _settled_cluster(rds, cid)["DBClusterParameterGroup"]

    make("pfx-up")
    rds.modify_db_cluster(DBClusterIdentifier="pfx-up", EngineVersion="17",
                          AllowMajorVersionUpgrade=True, ApplyImmediately=True)
    assert group("pfx-up") == "default.aurora-postgresql17"

    rds.create_global_cluster(GlobalClusterIdentifier="gl-up", Engine="aurora-postgresql", EngineVersion="16.8")
    make("gl-member", GlobalClusterIdentifier="gl-up")
    rds.modify_global_cluster(GlobalClusterIdentifier="gl-up", EngineVersion="17",
                              AllowMajorVersionUpgrade=True)
    assert group("gl-member") == "default.aurora-postgresql17"


def test_rds_major_upgrade_reports_pending_then_upgrading_then_new_family(rds):
    """Real AWS (us-west-2, Aurora PostgreSQL 15.19 -> 16.15): available+pending, upgrading+pending, then done."""
    rds.create_db_cluster(DBClusterIdentifier="seq-up", Engine="aurora-postgresql", EngineVersion="15.13",
                          MasterUsername="admin", MasterUserPassword="password1")
    rds.create_db_instance(DBInstanceIdentifier="seq-up-1", DBInstanceClass="db.r6g.large",
                           Engine="aurora-postgresql", DBClusterIdentifier="seq-up")
    rds.create_db_instance(DBInstanceIdentifier="seq-up-custom", DBInstanceClass="db.r6g.large",
                           Engine="aurora-postgresql", DBClusterIdentifier="seq-up")
    rds.create_db_parameter_group(DBParameterGroupName="seq-up-pg", DBParameterGroupFamily="aurora-postgresql15",
                                  Description="x")
    rds.modify_db_instance(DBInstanceIdentifier="seq-up-custom", DBParameterGroupName="seq-up-pg",
                           ApplyImmediately=True)
    # With Docker the cluster's engine is still starting.
    for _ in range(120):
        if rds.describe_db_clusters(DBClusterIdentifier="seq-up")["DBClusters"][0]["Status"] == "available":
            break
        time.sleep(1)

    def steps(c):
        return (c["Status"], c["EngineVersion"], c["DBClusterParameterGroup"], c.get("PendingModifiedValues"))

    resp = rds.modify_db_cluster(DBClusterIdentifier="seq-up", EngineVersion="16.8",
                                 AllowMajorVersionUpgrade=True, ApplyImmediately=True)["DBCluster"]
    old = ("15.13", "default.aurora-postgresql15")
    assert steps(resp) == ("available", *old, {"EngineVersion": "16.8"})
    first = rds.describe_db_clusters(DBClusterIdentifier="seq-up")["DBClusters"][0]
    assert steps(first) == ("upgrading", *old, {"EngineVersion": "16.8"})
    rds.create_db_instance(DBInstanceIdentifier="seq-other", DBInstanceClass="db.t3.micro", Engine="postgres")
    rds.delete_db_instance(DBInstanceIdentifier="seq-other", SkipFinalSnapshot=True)  # refreshes every cluster
    with pytest.raises(ClientError) as exc:
        rds.stop_db_cluster(DBClusterIdentifier="seq-up")
    assert exc.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
    last = rds.describe_db_clusters(DBClusterIdentifier="seq-up")["DBClusters"][0]
    assert steps(last) == ("available", "16.8", "default.aurora-postgresql16", None)
    assert steps(rds.describe_db_clusters(DBClusterIdentifier="seq-up")["DBClusters"][0]) == steps(last)

    groups = {i["DBInstanceIdentifier"]: i["DBParameterGroups"][0]
              for i in rds.describe_db_instances()["DBInstances"] if i["DBInstanceIdentifier"].startswith("seq-up-")}
    assert groups["seq-up-1"] == {"DBParameterGroupName": "default.aurora-postgresql16",
                                  "ParameterApplyStatus": "in-sync"}
    assert groups["seq-up-custom"]["DBParameterGroupName"] == "seq-up-pg"
    assert {i["EngineVersion"] for i in rds.describe_db_instances()["DBInstances"]
            if i["DBInstanceIdentifier"].startswith("seq-up-")} == {"16.8"}


def test_rds_major_upgrade_of_a_cluster_without_a_stored_parameter_group():
    """Clusters made by CloudFormation carry no DBClusterParameterGroup; an upgrade must not fail."""
    from ministack.services import rds as rds_service

    cluster = {"Engine": "aurora-postgresql", "EngineVersion": "15.13", "DBClusterIdentifier": "no-pg-field"}
    rds_service._set_cluster_engine_version(cluster, "16.8")
    assert cluster["EngineVersion"] == "16.8"
    assert "DBClusterParameterGroup" not in cluster


def test_rds_pending_upgrade_does_not_leak_to_a_recreated_cluster_and_survives_status_refresh():
    from ministack.services import rds as rds_service

    arn = "arn:aws:rds:us-east-1:000000000000:cluster:leak"
    old = {"DBClusterArn": arn, "Engine": "aurora-postgresql", "EngineVersion": "15.13", "Status": "available",
           "DBClusterIdentifier": "leak"}
    rds_service._set_cluster_engine_version(old, "16.8")
    assert rds_service._upgrade_view(old, True)["Status"] == "upgrading"
    assert old["Status"] == "upgrading"
    new = {"DBClusterArn": arn, "Engine": "aurora-postgresql", "EngineVersion": "17.7", "Status": "available"}
    assert rds_service._upgrade_view(new, True) is new
    restored = json.loads(json.dumps(old))  # as persisted and loaded
    assert rds_service._upgrade_view(restored, True)["Status"] == "available"
    assert "_major_upgrade_pending" not in restored


def test_rds_major_upgrade_needs_allow_major_version_upgrade(rds):
    """AWS (Aurora in-place upgrade tutorial): a major version change without the flag is refused."""
    rds.create_db_cluster(DBClusterIdentifier="amvu", Engine="aurora-postgresql", EngineVersion="15.13",
                          MasterUsername="admin", MasterUserPassword="password1")
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(DBClusterIdentifier="amvu", EngineVersion="16.8", ApplyImmediately=True)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
        assert exc.value.response["Error"]["Message"] == (
            "The AllowMajorVersionUpgrade flag must be present when upgrading to a new major version.")
        assert rds.describe_db_clusters(DBClusterIdentifier="amvu")["DBClusters"][0]["EngineVersion"] == "15.13"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier="amvu", SkipFinalSnapshot=True)


def test_rds_default_cluster_parameter_groups_are_immutable(rds):
    """Captured on AWS (us-east-1): a default group cannot be modified or deleted; a reset succeeds."""
    name = "default.aurora-mysql8.0"
    with pytest.raises(ClientError) as exc:
        rds.modify_db_cluster_parameter_group(DBClusterParameterGroupName=name, Parameters=[
            {"ParameterName": "long_query_time", "ParameterValue": "100", "ApplyMethod": "immediate"}])
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert exc.value.response["Error"]["Message"] == "Cannot modify a default parameter group."
    with pytest.raises(ClientError) as exc:
        rds.delete_db_cluster_parameter_group(DBClusterParameterGroupName=name)
    assert exc.value.response["Error"]["Code"] == "InvalidDBParameterGroupState"
    assert exc.value.response["Error"]["Message"] == f"Default DBClusterParameterGroup cannot be deleted: {name}"
    resp = rds.reset_db_cluster_parameter_group(DBClusterParameterGroupName=name, ResetAllParameters=True)
    assert resp["DBClusterParameterGroupName"] == name
    rds.describe_db_cluster_parameter_groups(DBClusterParameterGroupName=name)
    with pytest.raises(ClientError) as exc:
        rds.delete_db_cluster_parameter_group(DBClusterParameterGroupName="never-created-cpg")
    assert exc.value.response["Error"]["Code"] == "DBParameterGroupNotFound"
    assert exc.value.response["Error"]["Message"] == "DBClusterParameterGroup not found: never-created-cpg"


def test_rds_global_upgrade_materializes_default_group_in_each_members_region():
    def client(region):
        return boto3.client("rds", endpoint_url=ENDPOINT, aws_access_key_id="434343434343",
                            aws_secret_access_key="test", region_name=region)

    east, west = client("us-east-1"), client("us-west-2")
    east.create_global_cluster(GlobalClusterIdentifier="gl-xr", Engine="aurora-postgresql", EngineVersion="16.8")
    west.create_db_cluster(DBClusterIdentifier="xr-member", Engine="aurora-postgresql", EngineVersion="16.8",
                           MasterUsername="admin", MasterUserPassword="password1",
                           GlobalClusterIdentifier="gl-xr")
    east.modify_global_cluster(GlobalClusterIdentifier="gl-xr", EngineVersion="17", AllowMajorVersionUpgrade=True)
    cluster = _settled_cluster(west, "xr-member")
    assert cluster["DBClusterParameterGroup"] == "default.aurora-postgresql17"
    names = {g["DBClusterParameterGroupName"]
             for g in west.describe_db_cluster_parameter_groups()["DBClusterParameterGroups"]}
    assert "default.aurora-postgresql17" in names


def test_rds_modify_and_describe_cluster_parameters(rds):
    """ModifyDBClusterParameterGroup stores ApplyMethod; DescribeDBClusterParameters returns it."""
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-persist",
        DBParameterGroupFamily="aurora-mysql8.0",
        Description="cluster param persistence test",
    )
    rds.modify_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-persist",
        Parameters=[
            {
                "ParameterName": "innodb_lock_wait_timeout",
                "ParameterValue": "60",
                "ApplyMethod": "immediate",
            },
        ],
    )
    resp = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cparam-persist", Source="user"
    )
    params = resp["Parameters"]
    assert len(params) >= 1
    p = next(p for p in params if p["ParameterName"] == "innodb_lock_wait_timeout")
    assert p["ParameterValue"] == "60"
    assert p["ApplyMethod"] == "immediate"
    resp2 = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cparam-persist", Source="engine-default"
    )
    default_names = [p["ParameterName"] for p in resp2["Parameters"]]
    assert "max_connections" in default_names
    assert "innodb_lock_wait_timeout" not in default_names


def test_rds_describe_cluster_parameters_emits_source(rds):
    """DescribeDBClusterParameters must emit Source=user for modified params.

    Regression test for omission of <Source> in the cluster parameter
    response XML, which caused botocore to materialize Source as None.
    """
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-source",
        DBParameterGroupFamily="aurora-mysql8.0",
        Description="cluster param source test",
    )
    rds.modify_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-source",
        Parameters=[
            {
                "ParameterName": "binlog_format",
                "ParameterValue": "ROW",
                "ApplyMethod": "pending-reboot",
            },
        ],
    )
    resp = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cparam-source"
    )
    p = next(
        p for p in resp["Parameters"] if p["ParameterName"] == "binlog_format"
    )
    assert p.get("Source") == "user"


def test_rds_reset_cluster_parameters(rds):
    """ResetDBClusterParameterGroup clears targeted overrides and full group state."""
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-reset",
        DBParameterGroupFamily="aurora-mysql8.0",
        Description="cluster param reset test",
    )
    rds.modify_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-reset",
        Parameters=[
            {
                "ParameterName": "innodb_lock_wait_timeout",
                "ParameterValue": "60",
                "ApplyMethod": "immediate",
            },
            {
                "ParameterName": "time_zone",
                "ParameterValue": "UTC",
                "ApplyMethod": "pending-reboot",
            },
        ],
    )

    rds.reset_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-reset",
        Parameters=[
            {
                "ParameterName": "time_zone",
                "ApplyMethod": "pending-reboot",
            },
        ],
    )
    resp = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cparam-reset", Source="user"
    )
    names = [p["ParameterName"] for p in resp["Parameters"]]
    assert "innodb_lock_wait_timeout" in names
    assert "time_zone" not in names

    rds.reset_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cparam-reset",
        ResetAllParameters=True,
    )
    resp2 = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cparam-reset", Source="user"
    )
    assert len(resp2["Parameters"]) == 0


def test_rds_describe_engine_versions_family(rds):
    """DBParameterGroupFamily should not double-prefix the engine name."""
    resp = rds.describe_db_engine_versions(Engine="aurora-mysql")
    versions = resp["DBEngineVersions"]
    assert len(versions) >= 1
    for v in versions:
        family = v["DBParameterGroupFamily"]
        # Should be e.g. "aurora-mysql8.0", not "aurora-mysqlaurora-mysql8.0"
        assert not family.startswith("aurora-mysqlaurora-"), f"Double-prefixed family: {family}"


def test_rds_describe_aurora_mysql_engine_versions_by_family(rds):
    resp = rds.describe_db_engine_versions(Engine="aurora-mysql")
    families = {
        v["EngineVersion"]: v["DBParameterGroupFamily"]
        for v in resp["DBEngineVersions"]
    }
    assert families == EXPECTED_AURORA_MYSQL_ENGINE_VERSIONS
    assert DEFAULT_AURORA_MYSQL_ENGINE_VERSION in families

    filtered = rds.describe_db_engine_versions(
        Engine="aurora-mysql",
        EngineVersion=UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION,
    )["DBEngineVersions"]
    assert filtered == []


def test_rds_describe_aurora_postgresql_engine_versions_by_family(rds):
    resp = rds.describe_db_engine_versions(Engine="aurora-postgresql")
    families = {
        v["EngineVersion"]: v["DBParameterGroupFamily"]
        for v in resp["DBEngineVersions"]
    }
    assert families == EXPECTED_AURORA_POSTGRESQL_ENGINE_VERSIONS
    assert DEFAULT_AURORA_POSTGRESQL_ENGINE_VERSION in families

    filtered = rds.describe_db_engine_versions(
        Engine="aurora-postgresql",
        EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
    )["DBEngineVersions"]
    assert filtered == []


def test_rds_describe_aurora_postgresql_engine_versions_by_major(rds):
    family = "aurora-postgresql16"
    expected_versions = {
        version
        for version, expected_family in EXPECTED_AURORA_POSTGRESQL_ENGINE_VERSIONS.items()
        if expected_family == family
    }

    major_versions = rds.describe_db_engine_versions(
        Engine="aurora-postgresql",
        EngineVersion="16",
    )["DBEngineVersions"]
    assert len(major_versions) == 14
    assert {version["EngineVersion"] for version in major_versions} == expected_versions
    assert all(version["DBParameterGroupFamily"] == family for version in major_versions)
    assert all(version["Status"] == "available" for version in major_versions)

    default_versions = rds.describe_db_engine_versions(
        Engine="aurora-postgresql",
        EngineVersion="16",
        DefaultOnly=True,
    )["DBEngineVersions"]
    assert [version["EngineVersion"] for version in default_versions] == [
        DEFAULT_AURORA_POSTGRESQL_16_ENGINE_VERSION
    ]
    assert default_versions[0]["DBParameterGroupFamily"] == family
    assert default_versions[0]["Status"] == "available"

    exact_versions = rds.describe_db_engine_versions(
        Engine="aurora-postgresql",
        EngineVersion="16.14",
    )["DBEngineVersions"]
    assert [version["EngineVersion"] for version in exact_versions] == ["16.14"]
    assert exact_versions[0]["DBParameterGroupFamily"] == family
    assert exact_versions[0]["Status"] == "available"


def test_rds_describe_aurora_postgresql_engine_version_status(rds):
    """SDK selection parameters must not drop DBEngineVersion.Status."""
    family = "aurora-postgresql16"
    family_response = rds.describe_db_engine_versions(
        Engine="aurora-postgresql",
        DBParameterGroupFamily=family,
    )
    family_versions = [
        version
        for version in family_response["DBEngineVersions"]
        if version["DBParameterGroupFamily"] == family
    ]
    default_versions = rds.describe_db_engine_versions(
        Engine="aurora-postgresql",
        DefaultOnly=True,
    )["DBEngineVersions"]

    assert family_versions
    assert default_versions
    assert all(version["Status"] == "available" for version in family_versions)
    assert all(version["Status"] == "available" for version in default_versions)


@pytest.mark.parametrize(
    "engine, default_version, family, major",
    [
        ("postgres", "18.3", "postgres18", "18"),
        ("mysql", "8.4.11", "mysql8.4", "8.4"),
        ("mariadb", "11.8.9", "mariadb11.8", "11.8"),
        ("aurora-mysql", "8.0.mysql_aurora.3.10.3", "aurora-mysql8.0", "8.0"),
        ("aurora-postgresql", "17.9", "aurora-postgresql17", "17"),
    ],
)
def test_rds_describe_engine_versions_default_and_families(
    rds, engine, default_version, family, major
):
    """As on AWS: the family is the engine name plus the major version, and
    MajorEngineVersion is that major version."""
    versions = rds.describe_db_engine_versions(Engine=engine, MaxRecords=100)["DBEngineVersions"]
    assert versions
    assert all(
        v["DBParameterGroupFamily"] == f"{engine}{v['MajorEngineVersion']}" for v in versions
    )

    default = rds.describe_db_engine_versions(Engine=engine, DefaultOnly=True)["DBEngineVersions"]
    assert [(v["EngineVersion"], v["DBParameterGroupFamily"], v["MajorEngineVersion"])
            for v in default] == [(default_version, family, major)]


def _engine_version(rds, engine, version):
    versions = rds.describe_db_engine_versions(
        Engine=engine, EngineVersion=version
    )["DBEngineVersions"]
    assert len(versions) == 1, versions
    return versions[0]


def test_rds_describe_engine_versions_aurora_capability_fields(rds):
    all_cas = ["rds-ca-ecc384-g1", "rds-ca-rsa4096-g1", "rds-ca-rsa2048-g1"]
    v = _engine_version(rds, "aurora-mysql", "8.0.mysql_aurora.3.10.3")
    assert v["SupportedEngineModes"] == ["provisioned"]
    assert v["ServerlessV2FeaturesSupport"] == {"MinCapacity": 0.0, "MaxCapacity": 256.0}
    assert v["ExportableLogTypes"] == [
        "audit", "error", "general", "iam-db-auth-error", "instance", "slowquery",
    ]
    assert v["SupportedCACertificateIdentifiers"] == all_cas
    assert v["SupportsLogExportsToCloudwatchLogs"] is True
    assert v["SupportsReadReplica"] is False
    assert v["SupportsGlobalDatabases"] is True

    v = _engine_version(rds, "aurora-mysql", "5.7.mysql_aurora.2.12.6")
    assert "ServerlessV2FeaturesSupport" not in v
    assert "instance" not in v["ExportableLogTypes"]

    v = _engine_version(rds, "aurora-mysql", "8.0.mysql_aurora.3.14.0")
    assert v["ServerlessV2FeaturesSupport"] == {"MinCapacity": 0.0, "MaxCapacity": 384.0}

    v = _engine_version(rds, "aurora-postgresql", "13.9")
    assert v["ServerlessV2FeaturesSupport"] == {"MinCapacity": 0.5, "MaxCapacity": 128.0}
    assert v["ExportableLogTypes"] == ["iam-db-auth-error", "instance", "postgresql"]

    v = _engine_version(rds, "aurora-postgresql", "12.22")
    assert "ServerlessV2FeaturesSupport" not in v


def test_rds_describe_engine_versions_non_aurora_capability_fields(rds):
    v = _engine_version(rds, "postgres", "16.15")
    assert v["DBParameterGroupFamily"] == "postgres16"
    assert "SupportedEngineModes" not in v
    assert "ServerlessV2FeaturesSupport" not in v
    assert v["ExportableLogTypes"] == ["iam-db-auth-error", "postgresql", "upgrade"]
    assert v["SupportedCACertificateIdentifiers"] == [
        "rds-ca-ecc384-g1", "rds-ca-rsa4096-g1", "rds-ca-rsa2048-g1",
    ]
    assert v["SupportsLogExportsToCloudwatchLogs"] is True
    assert v["SupportsReadReplica"] is True
    assert v["SupportsGlobalDatabases"] is False

    v = _engine_version(rds, "mysql", "5.7.44-rds.20260902")
    assert v["SupportedCACertificateIdentifiers"] == ["rds-ca-rsa4096-g1", "rds-ca-rsa2048-g1"]
    assert v["ExportableLogTypes"] == ["audit", "error", "general", "iam-db-auth-error", "slowquery"]


def test_rds_describe_engine_versions_rejects_unrecognized_engine(rds):
    with pytest.raises(ClientError) as exc:
        rds.describe_db_engine_versions(Engine="no-such-engine", MaxRecords=20)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert exc.value.response["Error"]["Message"] == "Unrecognized engine name: no-such-engine"

    # A real RDS engine without a MiniStack catalog is not rejected.
    rds.describe_db_engine_versions(Engine="oracle-ee")


def test_rds_describe_engine_versions_max_records_range(rds):
    with pytest.raises(ClientError) as exc:
        rds.describe_db_engine_versions(Engine="mysql", MaxRecords=1000)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert exc.value.response["Error"]["Message"] == (
        "Invalid value 1000 for MaxRecords. Must be between 20 and 100"
    )


def test_rds_aurora_mysql_create_rejects_unsupported_explicit_engine_version(rds):
    with pytest.raises(ClientError) as cluster_exc:
        rds.create_db_cluster(
            DBClusterIdentifier="unsupported-aurora-version-cluster",
            Engine="aurora-mysql",
            EngineVersion=UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
    assert cluster_exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        cluster_exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION} for aurora-mysql"
    )

    with pytest.raises(ClientError) as instance_exc:
        rds.create_db_instance(
            DBInstanceIdentifier="unsupported-aurora-version-instance",
            DBInstanceClass="db.t3.micro",
            Engine="aurora-mysql",
            EngineVersion=UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION,
            MasterUsername="admin",
            MasterUserPassword="password123",
            AllocatedStorage=20,
        )
    assert instance_exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        instance_exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION} for aurora-mysql"
    )


def test_rds_aurora_mysql_create_accepts_cataloged_84_engine_version(rds):
    rds.create_db_cluster(
        DBClusterIdentifier="supported-aurora-84-cluster",
        Engine="aurora-mysql",
        EngineVersion="8.4.mysql_aurora.8.4.7",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        cluster = rds.describe_db_clusters(
            DBClusterIdentifier="supported-aurora-84-cluster"
        )["DBClusters"][0]
        assert cluster["EngineVersion"] == "8.4.mysql_aurora.8.4.7"
    finally:
        rds.delete_db_cluster(
            DBClusterIdentifier="supported-aurora-84-cluster",
            SkipFinalSnapshot=True,
        )


def test_rds_aurora_postgresql_create_rejects_unsupported_explicit_engine_version(rds):
    with pytest.raises(ClientError) as cluster_exc:
        rds.create_db_cluster(
            DBClusterIdentifier="unsupported-apg-version-cluster",
            Engine="aurora-postgresql",
            EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
    assert cluster_exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        cluster_exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION} for aurora-postgresql"
    )

    with pytest.raises(ClientError) as instance_exc:
        rds.create_db_instance(
            DBInstanceIdentifier="unsupported-apg-version-instance",
            DBInstanceClass="db.t3.micro",
            Engine="aurora-postgresql",
            EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
            MasterUsername="admin",
            MasterUserPassword="password123",
            AllocatedStorage=20,
        )
    assert instance_exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        instance_exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION} for aurora-postgresql"
    )


def test_rds_aurora_postgresql_orderable_options_reject_unsupported_engine_version(rds):
    with pytest.raises(ClientError) as exc:
        rds.describe_orderable_db_instance_options(
            Engine="aurora-postgresql",
            EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION} for aurora-postgresql"
    )


def test_rds_aurora_postgresql_create_accepts_cataloged_engine_version(rds):
    rds.create_db_cluster(
        DBClusterIdentifier="supported-apg-168-cluster",
        Engine="aurora-postgresql",
        EngineVersion="16.8",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        cluster = rds.describe_db_clusters(
            DBClusterIdentifier="supported-apg-168-cluster"
        )["DBClusters"][0]
        assert cluster["EngineVersion"] == "16.8"
    finally:
        rds.delete_db_cluster(
            DBClusterIdentifier="supported-apg-168-cluster",
            SkipFinalSnapshot=True,
        )


def test_rds_aurora_postgresql_create_accepts_bare_major_engine_version(rds):
    """Real AWS accepts a bare major (e.g. "16") and resolves it server-side;
    ministack accepts any dot-boundary prefix of a cataloged version."""
    rds.create_db_cluster(
        DBClusterIdentifier="supported-apg-major-cluster",
        Engine="aurora-postgresql",
        EngineVersion="16",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        cluster = rds.describe_db_clusters(
            DBClusterIdentifier="supported-apg-major-cluster"
        )["DBClusters"][0]
        assert cluster["EngineVersion"] == "16"
    finally:
        rds.delete_db_cluster(
            DBClusterIdentifier="supported-apg-major-cluster",
            SkipFinalSnapshot=True,
        )


def test_rds_aurora_postgresql_modify_cluster_validates_engine_version(rds):
    cluster_id = "modify-apg-engine-version"
    rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        EngineVersion="16.8",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
        assert (
            exc.value.response["Error"]["Message"]
            == "Cannot find upgrade target from 16.8 with requested version "
            f"{UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION}."
        )
        unchanged = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id
        )["DBClusters"][0]
        assert unchanged["EngineVersion"] == "16.8"

        # A valid version combined with a request rejected by a later
        # validation must not be half-applied.
        with pytest.raises(ClientError):
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                EngineVersion="16.9",
                RotateMasterUserPassword=True,
                ApplyImmediately=True,
            )
        unchanged = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id
        )["DBClusters"][0]
        assert unchanged["EngineVersion"] == "16.8"

        modified = rds.modify_db_cluster(
            DBClusterIdentifier=cluster_id,
            EngineVersion="16.9",
        )["DBCluster"]
        assert modified["EngineVersion"] == "16.9"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_aurora_mysql_modify_cluster_validates_engine_version(rds):
    cluster_id = "modify-amy-engine-version"
    rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-mysql",
        EngineVersion="8.0.mysql_aurora.3.10.3",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                EngineVersion=UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
        assert (
            exc.value.response["Error"]["Message"]
            == "Cannot find upgrade target from 8.0.mysql_aurora.3.10.3 with "
            f"requested version {UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION}."
        )
        unchanged = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id
        )["DBClusters"][0]
        assert unchanged["EngineVersion"] == "8.0.mysql_aurora.3.10.3"

        # Dot-boundary prefixes of creatable versions stay accepted.
        modified = rds.modify_db_cluster(
            DBClusterIdentifier=cluster_id,
            EngineVersion="8.0.mysql_aurora.3",
        )["DBCluster"]
        assert modified["EngineVersion"] == "8.0.mysql_aurora.3"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_aurora_postgresql_modify_instance_validates_engine_version():
    from ministack.services import rds as rds_service

    db_id = "modify-apg-instance-engine-version"
    rds_service._instances[db_id] = {
        "DBInstanceIdentifier": db_id,
        "DBInstanceArn": f"arn:aws:rds:us-east-1:000000000000:db:{db_id}",
        "Engine": "aurora-postgresql",
        "EngineVersion": "16.8",
        "DBInstanceStatus": "available",
        "DBInstanceClass": "db.t3.medium",
        "AllocatedStorage": 20,
        "Iops": 0,
        "MasterUsername": "admin",
    }
    try:
        status, _, body = rds_service._modify_db_instance({
            "DBInstanceIdentifier": db_id,
            "EngineVersion": UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
            "ApplyImmediately": "true",
        })
        assert status == 400
        assert b"InvalidParameterCombination" in body
        assert (
            "Cannot find upgrade target from 16.8 with requested version "
            f"{UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION}."
        ).encode() in body
        assert rds_service._instances[db_id]["EngineVersion"] == "16.8"

        status, _, _ = rds_service._modify_db_instance({
            "DBInstanceIdentifier": db_id,
            "EngineVersion": "16.9",
            "ApplyImmediately": "true",
        })
        assert status == 200
        assert rds_service._instances[db_id]["EngineVersion"] == "16.9"
    finally:
        del rds_service._instances[db_id]


def test_rds_non_aurora_modify_instance_engine_version_is_unvalidated():
    # Plain community engines have no Aurora catalog; ModifyDBInstance must
    # keep accepting versions the Aurora validator would reject.
    from ministack.services import rds as rds_service

    db_id = "modify-pg-instance-engine-version"
    rds_service._instances[db_id] = {
        "DBInstanceIdentifier": db_id,
        "DBInstanceArn": f"arn:aws:rds:us-east-1:000000000000:db:{db_id}",
        "Engine": "postgres",
        "EngineVersion": "15.3",
        "DBInstanceStatus": "available",
        "DBInstanceClass": "db.t3.medium",
        "AllocatedStorage": 20,
        "Iops": 0,
        "MasterUsername": "admin",
    }
    try:
        status, _, _ = rds_service._modify_db_instance({
            "DBInstanceIdentifier": db_id,
            "EngineVersion": UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
            "ApplyImmediately": "true",
        })
        assert status == 200
        assert (
            rds_service._instances[db_id]["EngineVersion"]
            == UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION
        )
    finally:
        del rds_service._instances[db_id]


def test_rds_modify_global_cluster_applies_version_to_members(rds):
    global_id = "apply-apg-global-version"
    member_id = "apply-apg-global-version-member"
    rds.create_global_cluster(
        GlobalClusterIdentifier=global_id,
        Engine="aurora-postgresql",
        EngineVersion="16.8",
    )
    member_arn = None
    try:
        member_arn = rds.create_db_cluster(
            DBClusterIdentifier=member_id,
            Engine="aurora-postgresql",
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]["DBClusterArn"]

        gc = rds.modify_global_cluster(
            GlobalClusterIdentifier=global_id,
            EngineVersion="16.9",
        )["GlobalCluster"]
        assert gc["EngineVersion"] == "16.9"
        member = rds.describe_db_clusters(
            DBClusterIdentifier=member_id
        )["DBClusters"][0]
        assert member["EngineVersion"] == "16.9"

        # A member cannot be moved to a different major than its global;
        # that change must go through ModifyGlobalCluster.
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=member_id,
                EngineVersion="15.13",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
        assert exc.value.response["Error"]["Message"] == (
            "Major Version Upgrade isn't supported in a single member of a "
            "global cluster. Use ModifyGlobalCluster to upgrade all the members."
        )

        # Minor upgrades within the same major stay allowed per member.
        modified = rds.modify_db_cluster(
            DBClusterIdentifier=member_id,
            EngineVersion="16.10",
        )["DBCluster"]
        assert modified["EngineVersion"] == "16.10"
    finally:
        if member_arn:
            rds.remove_from_global_cluster(
                GlobalClusterIdentifier=global_id,
                DbClusterIdentifier=member_arn,
            )
            rds.delete_db_cluster(
                DBClusterIdentifier=member_id, SkipFinalSnapshot=True
            )
        rds.delete_global_cluster(GlobalClusterIdentifier=global_id)


def test_rds_create_db_cluster_global_member_version_mismatch(rds):
    """CreateDBCluster into a global cluster with a different EngineVersion is
    rejected with the real-AWS shape: InvalidParameterValue / "Value for
    engineVersion should match setting for global cluster <name>" (captured
    verbatim from a live CreateDBCluster transcript)."""
    import uuid as _uuid
    global_id = f"create-mismatch-{_uuid.uuid4().hex[:8]}"
    member_id = f"{global_id}-member"
    rds.create_global_cluster(
        GlobalClusterIdentifier=global_id,
        Engine="aurora-postgresql",
        EngineVersion="16.8",
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.create_db_cluster(
                DBClusterIdentifier=member_id,
                Engine="aurora-postgresql",
                EngineVersion="15.13",
                GlobalClusterIdentifier=global_id,
                MasterUsername="admin",
                MasterUserPassword="password123",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == (
            "Value for engineVersion should match setting for global "
            f"cluster {global_id}"
        )
    finally:
        rds.delete_global_cluster(GlobalClusterIdentifier=global_id)


def test_rds_aurora_postgresql_create_global_cluster_rejects_engine_version(rds):
    with pytest.raises(ClientError) as exc:
        rds.create_global_cluster(
            GlobalClusterIdentifier="unsupported-apg-create-global-version",
            Engine="aurora-postgresql",
            EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION} for aurora-postgresql"
    )


def test_rds_aurora_postgresql_modify_global_cluster_rejects_engine_version(rds):
    global_id = "unsupported-apg-modify-global-version"
    rds.create_global_cluster(
        GlobalClusterIdentifier=global_id,
        Engine="aurora-postgresql",
        EngineVersion="16.8",
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_global_cluster(
                GlobalClusterIdentifier=global_id,
                EngineVersion=UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
        assert (
            exc.value.response["Error"]["Message"]
            == "Cannot find upgrade target from 16.8 with requested version "
            f"{UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION}."
        )
        unchanged = rds.describe_global_clusters(
            GlobalClusterIdentifier=global_id
        )["GlobalClusters"][0]
        assert unchanged["EngineVersion"] == "16.8"
    finally:
        rds.delete_global_cluster(GlobalClusterIdentifier=global_id)


def test_rds_aurora_postgresql_global_inherit_rejects_legacy_engine_version():
    from ministack.services import rds as rds_service

    global_id = "legacy-unsupported-apg-global-version"
    rds_service._global_clusters[global_id] = {
        "GlobalClusterIdentifier": global_id,
        "Engine": "aurora-postgresql",
        "EngineVersion": UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION,
        "GlobalClusterMembers": [],
    }
    try:
        status, _, body = rds_service._create_db_cluster({
            "DBClusterIdentifier": "legacy-unsupported-apg-global-member",
            "Engine": "aurora-postgresql",
            "GlobalClusterIdentifier": global_id,
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        assert status == 400
        assert b"InvalidParameterCombination" in body
        assert (
            f"Cannot find version {UNSUPPORTED_AURORA_POSTGRESQL_ENGINE_VERSION} "
            "for aurora-postgresql"
        ).encode() in body
    finally:
        del rds_service._global_clusters[global_id]
        # Defensive: if the rejection ever regressed, the member would have
        # been created — don't let it leak into the rest of the session.
        rds_service._clusters.pop("legacy-unsupported-apg-global-member", None)


def test_rds_aurora_mysql_parameter_defaults_are_family_aware(rds):
    rds.create_db_parameter_group(
        DBParameterGroupName="test-mysql80-defaults",
        DBParameterGroupFamily="aurora-mysql8.0",
        Description="aurora mysql 8.0 defaults",
    )
    rds.create_db_parameter_group(
        DBParameterGroupName="test-mysql84-defaults",
        DBParameterGroupFamily="aurora-mysql8.4",
        Description="aurora mysql 8.4 defaults",
    )
    mysql80 = rds.describe_db_parameters(
        DBParameterGroupName="test-mysql80-defaults",
        Source="engine-default",
    )["Parameters"]
    mysql84 = rds.describe_db_parameters(
        DBParameterGroupName="test-mysql84-defaults",
        Source="engine-default",
    )["Parameters"]

    mysql80_names = {p["ParameterName"] for p in mysql80}
    mysql84_names = {p["ParameterName"] for p in mysql84}
    assert "max_connections" in mysql80_names
    assert "max_connections" in mysql84_names
    assert "skip-character-set-client-handshake" in mysql80_names
    assert "skip-character-set-client-handshake" not in mysql84_names


def test_rds_cluster_parameter_defaults_are_family_aware(rds):
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cmysql80-defaults",
        DBParameterGroupFamily="aurora-mysql8.0",
        Description="aurora mysql 8.0 cluster defaults",
    )
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName="test-cmysql84-defaults",
        DBParameterGroupFamily="aurora-mysql8.4",
        Description="aurora mysql 8.4 cluster defaults",
    )
    mysql80 = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cmysql80-defaults",
        Source="engine-default",
    )["Parameters"]
    mysql84 = rds.describe_db_cluster_parameters(
        DBClusterParameterGroupName="test-cmysql84-defaults",
        Source="engine-default",
    )["Parameters"]

    mysql80_names = {p["ParameterName"] for p in mysql80}
    mysql84_names = {p["ParameterName"] for p in mysql84}
    assert "max_connections" in mysql80_names
    assert "max_connections" in mysql84_names
    assert "skip-character-set-client-handshake" in mysql80_names
    assert "skip-character-set-client-handshake" not in mysql84_names


def test_rds_parse_member_list_both_formats():
    """_parse_member_list handles both Prefix.member.N and Prefix.MemberName.N formats."""
    from ministack.services.rds import _parse_member_list

    # Standard member.N format (direct API calls)
    params_standard = {
        "SubnetIds.member.1": "subnet-aaa",
        "SubnetIds.member.2": "subnet-bbb",
    }
    result = _parse_member_list(params_standard, "SubnetIds")
    assert result == ["subnet-aaa", "subnet-bbb"]

    # Botocore serializer format: Prefix.MemberName.N (via SFN aws-sdk)
    params_botocore = {
        "SubnetIds.SubnetIdentifier.1": "subnet-xxx",
        "SubnetIds.SubnetIdentifier.2": "subnet-yyy",
        "SubnetIds.SubnetIdentifier.3": "subnet-zzz",
    }
    result2 = _parse_member_list(params_botocore, "SubnetIds")
    assert result2 == ["subnet-xxx", "subnet-yyy", "subnet-zzz"]

    # Empty case
    assert _parse_member_list({}, "SubnetIds") == []


def test_rds_describe_by_dbi_resource_id(rds):
    """DescribeDBInstances should accept DbiResourceId as the identifier (AWS parity)."""
    resp = rds.create_db_instance(
        DBInstanceIdentifier="resid-lookup-test",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )
    resource_id = resp["DBInstance"]["DbiResourceId"]
    assert resource_id.startswith("db-")

    desc = rds.describe_db_instances(DBInstanceIdentifier=resource_id)
    assert len(desc["DBInstances"]) == 1
    assert desc["DBInstances"][0]["DBInstanceIdentifier"] == "resid-lookup-test"
    assert desc["DBInstances"][0]["DbiResourceId"] == resource_id


def test_rds_instance_inherits_cluster_username(rds):
    """CreateDBInstance inherits MasterUsername from parent cluster."""
    rds.create_db_cluster(
        DBClusterIdentifier="inherit-cluster",
        Engine="aurora-mysql",
        MasterUsername="myadmin",
        MasterUserPassword="s3cret!",
    )
    rds.create_db_instance(
        DBInstanceIdentifier="inherit-cluster-1",
        DBClusterIdentifier="inherit-cluster",
        DBInstanceClass="db.r6g.large",
        Engine="aurora-mysql",
    )
    resp = rds.describe_db_instances(DBInstanceIdentifier="inherit-cluster-1")
    inst = resp["DBInstances"][0]
    assert inst["MasterUsername"] == "myadmin"
    assert inst["DBClusterIdentifier"] == "inherit-cluster"


def test_rds_handle_request_describe_with_json_body():
    """DescribeDBInstances works when the request body is JSON (not form-encoded)."""
    from ministack.core.responses import set_request_account_id
    from ministack.services import rds as m

    set_request_account_id("111111111111")
    iid = f"inproc-json-{_uuid_mod.uuid4().hex[:12]}"
    m._create_db_instance({
        "DBInstanceIdentifier": [iid],
        "DBInstanceClass": ["db.t3.micro"],
        "Engine": ["postgres"],
        "MasterUsername": ["admin"],
        "MasterUserPassword": ["password"],
        "AllocatedStorage": ["20"],
    })

    async def desc():
        body = json.dumps({"DBInstanceIdentifier": iid}).encode()
        hdrs = {
            "x-amz-target": "AmazonRDSv19.DescribeDBInstances",
            "content-type": "application/x-amz-json-1.1",
        }
        return await m.handle_request("POST", "/", hdrs, body, {})

    status, _, xml = asyncio.run(desc())
    assert status == 200
    assert iid.encode() in xml


def test_rds_flatten_json_request_params():
    """JSON protocol bodies are merged into query-style params for existing handlers."""
    from ministack.services import rds as m

    params = {}
    m._flatten_json_request_params(
        params,
        {
            "DBInstanceIdentifier": "my-writer",
            "ApplyImmediately": True,
            "BackupRetentionPeriod": 7,
            "Filters": [
                {"Name": "db-instance-id", "Values": ["a", "b"]},
            ],
        },
    )
    assert params["DBInstanceIdentifier"] == ["my-writer"]
    assert params["ApplyImmediately"] == ["true"]
    assert params["BackupRetentionPeriod"] == ["7"]
    assert params["Filters.member.1.Name"] == ["db-instance-id"]
    assert params["Filters.member.1.Values.member.1"] == ["a"]
    assert params["Filters.member.1.Values.member.2"] == ["b"]

    params2 = {}
    m._flatten_json_request_params(
        params2,
        {"dbInstanceIdentifier": "smithy-style-id", "filters": []},
    )
    assert params2["DBInstanceIdentifier"] == ["smithy-style-id"]


def test_rds_aurora_cluster_lists_instance_member(rds):
    """CreateDBInstance for a cluster updates DescribeDBClusters DBClusterMembers."""
    cid = f"memclus-{_uuid_mod.uuid4().hex[:10]}"
    iid = f"{cid}-writer"
    rds.create_db_cluster(
        DBClusterIdentifier=cid,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="pw",
    )
    rds.create_db_instance(
        DBInstanceIdentifier=iid,
        DBClusterIdentifier=cid,
        DBInstanceClass="db.r6g.large",
        Engine="aurora-postgresql",
    )
    out = rds.describe_db_clusters(DBClusterIdentifier=cid)
    members = out["DBClusters"][0].get("DBClusterMembers") or []
    assert any(m["DBInstanceIdentifier"] == iid for m in members)


def test_rds_aurora_cluster_endpoints_follow_backing_instance(rds):
    """Aurora cluster endpoints should be reachable through the local instance."""
    cid = f"epclus-{_uuid_mod.uuid4().hex[:10]}"
    iid = f"{cid}-writer"
    rds.create_db_cluster(
        DBClusterIdentifier=cid,
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="pw",
    )
    rds.create_db_instance(
        DBInstanceIdentifier=iid,
        DBClusterIdentifier=cid,
        DBInstanceClass="db.r6g.large",
        Engine="aurora-mysql",
    )

    inst = rds.describe_db_instances(DBInstanceIdentifier=iid)["DBInstances"][0]
    cluster = rds.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0]

    assert cluster["Endpoint"] == inst["Endpoint"]["Address"]
    assert cluster["ReaderEndpoint"] == inst["Endpoint"]["Address"]
    assert cluster["Port"] == inst["Endpoint"]["Port"]


def test_rds_aurora_cluster_members_share_one_container(monkeypatch):
    """Cluster members attach to one cluster-owned container and member delete keeps it alive."""
    import threading

    from ministack.services import rds as m

    runs = []
    containers = {}
    next_ports = []
    removed_volumes = []
    wait_calls = []
    stale_wait_started = threading.Event()
    release_stale_wait = threading.Event()

    class FakeContainer:
        def __init__(self, name):
            self.id = "cluster-container-id"
            self.name = name
            self.status = "running"
            self.attrs = {"NetworkSettings": {"Networks": {}}}
            self.stop_calls = 0
            self.start_calls = 0
            self.remove_calls = 0

        def reload(self):
            pass

        def stop(self, timeout=5):
            self.stop_calls += 1
            self.status = "exited"

        def start(self):
            self.start_calls += 1
            self.status = "running"

        def remove(self, v=False, force=False):
            self.remove_calls += 1

    class FakeContainers:
        def run(self, **kwargs):
            runs.append(kwargs)
            container = FakeContainer(kwargs["name"])
            containers[container.id] = container
            containers[container.name] = container
            return container

        def get(self, identifier):
            if identifier not in containers:
                raise Exception("not found")
            return containers[identifier]

    class FakeVolume:
        def __init__(self, name):
            self.name = name

        def remove(self):
            removed_volumes.append(self.name)

    class FakeVolumes:
        def get(self, name):
            return FakeVolume(name)

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()
            self.volumes = FakeVolumes()

    fake_docker = FakeDocker()

    def _next_port():
        port = 16000 + len(next_ports)
        next_ports.append(port)
        return port

    def _wait_for_database_ready(*_args):
        wait_calls.append(len(wait_calls) + 1)
        if len(wait_calls) == 2:
            stale_wait_started.set()
            release_stale_wait.wait(timeout=2)
            return False
        return True

    monkeypatch.setattr(m, "_get_docker", lambda: fake_docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", _next_port)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", _wait_for_database_ready)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "shared-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("shared-writer", "shared-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "shared-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-mysql",
            })

        deadline = time.time() + 2
        while time.time() < deadline:
            if all(
                m._instances.get(db_id, {}).get("DBInstanceStatus") == "available"
                for db_id in ("shared-writer", "shared-reader")
            ):
                break
            time.sleep(0.01)

        cluster = m._clusters.get("shared-cluster")
        writer = m._instances.get("shared-writer")
        reader = m._instances.get("shared-reader")
        assert len(runs) == 1
        assert next_ports == [16000]
        assert runs[0]["name"] == m._rds_cluster_docker_name("shared-cluster")
        assert runs[0]["labels"]["cluster_id"] == "shared-cluster"
        volume_name = m._rds_cluster_docker_volume_name("shared-cluster")
        assert runs[0]["volumes"] == {
            volume_name: {"bind": "/var/lib/mysql", "mode": "rw"},
        }
        assert writer["_docker_container_id"] == reader["_docker_container_id"]
        assert writer["Endpoint"] == reader["Endpoint"] == cluster["_shared_endpoint"]
        assert cluster["Endpoint"] == cluster["ReaderEndpoint"] == writer["Endpoint"]["Address"]

        persisted = m.get_state()
        assert "_shared_container_id" not in persisted["clusters"].get("shared-cluster")
        assert "_docker_container_id" not in persisted["instances"].get("shared-writer")

        container = containers[writer["_docker_container_id"]]
        m._delete_db_instance({
            "DBInstanceIdentifier": "shared-reader",
            "SkipFinalSnapshot": "true",
        })
        assert container.stop_calls == 0
        assert container.remove_calls == 0

        m._delete_db_instance({
            "DBInstanceIdentifier": "shared-writer",
            "SkipFinalSnapshot": "true",
        })
        assert cluster["Status"] == "available"
        assert cluster["DBClusterMembers"] == []
        assert cluster["_shared_container_ready"] is False
        assert container.stop_calls == 1
        assert container.remove_calls == 0

        m._create_db_instance({
            "DBInstanceIdentifier": "shared-stale-restart",
            "DBClusterIdentifier": "shared-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        assert stale_wait_started.wait(timeout=1)
        stale_epoch = cluster["_shared_container_epoch"]
        m._delete_db_instance({
            "DBInstanceIdentifier": "shared-stale-restart",
            "SkipFinalSnapshot": "true",
        })

        m._create_db_instance({
            "DBInstanceIdentifier": "shared-replacement",
            "DBClusterIdentifier": "shared-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        deadline = time.time() + 2
        while time.time() < deadline:
            replacement = m._instances.get("shared-replacement")
            if replacement and replacement.get("DBInstanceStatus") == "available":
                break
            time.sleep(0.01)
        replacement = m._instances.get("shared-replacement")
        assert replacement["DBInstanceStatus"] == "available"
        assert replacement["_docker_container_id"] == container.id
        assert cluster["_shared_container_ready"] is True
        assert cluster["_shared_container_epoch"] > stale_epoch
        release_stale_wait.set()
        time.sleep(0.05)
        assert replacement["DBInstanceStatus"] == "available"
        assert cluster["_shared_container_ready"] is True
        assert container.start_calls == 2
        assert len(runs) == 1

        m._delete_db_instance({
            "DBInstanceIdentifier": "shared-replacement",
            "SkipFinalSnapshot": "true",
        })
        assert container.stop_calls == 3
        assert container.remove_calls == 0

        m._delete_db_cluster({
            "DBClusterIdentifier": "shared-cluster",
            "SkipFinalSnapshot": "true",
        })
        assert container.stop_calls == 4
        assert container.remove_calls == 1
        assert removed_volumes == [volume_name]
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_new_member_retries_failed_shared_container(monkeypatch):
    """A new member restarts shared compute after its first boot fails."""
    from ministack.services import rds as m

    runs = []
    readiness_calls = []

    class FakeContainer:
        def __init__(self, name):
            self.id = "failed-shared-container"
            self.name = name
            self.status = "running"
            self.attrs = {"NetworkSettings": {"Networks": {}}}
            self.start_calls = 0

        def reload(self):
            pass

        def start(self):
            self.start_calls += 1
            self.status = "running"

    container = FakeContainer(
        m._rds_cluster_docker_name("failed-retry-cluster"),
    )

    class FakeContainers:
        def run(self, **kwargs):
            runs.append(kwargs)
            return container

        def get(self, identifier):
            if identifier in (container.id, container.name):
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    def _wait_for_database_ready(*_args):
        readiness_calls.append(len(readiness_calls) + 1)
        if len(readiness_calls) == 1:
            container.status = "exited"
            return False
        return True

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16041)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", _wait_for_database_ready)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "failed-retry-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "failed-original",
            "DBClusterIdentifier": "failed-retry-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })

        deadline = time.time() + 2
        while time.time() < deadline:
            if m._instances["failed-original"]["DBInstanceStatus"] == "failed":
                break
            time.sleep(0.01)

        cluster = m._clusters["failed-retry-cluster"]
        assert m._instances["failed-original"]["DBInstanceStatus"] == "failed"
        assert cluster["_shared_container_ready"] is False
        assert cluster["_shared_container_id"] == container.id
        assert container.status == "exited"

        m._create_db_instance({
            "DBInstanceIdentifier": "failed-replacement",
            "DBClusterIdentifier": "failed-retry-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })

        deadline = time.time() + 2
        while time.time() < deadline:
            if all(
                m._instances[db_id]["DBInstanceStatus"] == "available"
                for db_id in ("failed-original", "failed-replacement")
            ):
                break
            time.sleep(0.01)

        assert readiness_calls == [1, 2]
        assert container.start_calls == 1
        assert len(runs) == 1
        assert cluster["_shared_container_ready"] is True
        assert all(
            m._instances[db_id]["DBInstanceStatus"] == "available"
            for db_id in ("failed-original", "failed-replacement")
        )
        assert all(
            m._instances[db_id]["_docker_container_id"] == container.id
            for db_id in ("failed-original", "failed-replacement")
        )
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_password_change_after_failed_shared_start_uses_new_password(
    monkeypatch,
):
    """A fresh retry must not rotate credentials on compute that never started."""
    from ministack.services import rds as m

    runs = []
    readiness_passwords = []
    rotation_calls = []

    class FakeContainer:
        id = "password-retry-container"
        status = "running"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def reload(self):
            pass

    container = FakeContainer()

    class FakeContainers:
        def run(self, **kwargs):
            runs.append(kwargs)
            if len(runs) == 1:
                raise RuntimeError("initial start failed")
            return container

        def get(self, identifier):
            if identifier == container.id:
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    def _wait_for_database_ready(_host, _port, _engine, _user, password, *_args):
        readiness_passwords.append(password)
        return True

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16042)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", _wait_for_database_ready)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)
    monkeypatch.setattr(
        m,
        "_rotate_real_password",
        lambda *_args: rotation_calls.append(True) or False,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "password-retry-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "old-password",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "password-retry-original",
            "DBClusterIdentifier": "password-retry-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })

        cluster = m._clusters["password-retry-cluster"]
        original = m._instances["password-retry-original"]
        assert original["DBInstanceStatus"] == "failed"
        assert cluster["_shared_container_id"] is None
        assert cluster["_shared_container_ready"] is False

        m._modify_db_cluster({
            "DBClusterIdentifier": "password-retry-cluster",
            "MasterUserPassword": "new-password",
        })
        assert rotation_calls == []
        assert "_pending_master_password_rotation" not in cluster

        m._create_db_instance({
            "DBInstanceIdentifier": "password-retry-replacement",
            "DBClusterIdentifier": "password-retry-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })

        deadline = time.time() + 2
        while time.time() < deadline:
            if all(
                m._instances[db_id]["DBInstanceStatus"] == "available"
                for db_id in (
                    "password-retry-original",
                    "password-retry-replacement",
                )
            ):
                break
            time.sleep(0.01)

        assert len(runs) == 2
        assert runs[1]["environment"]["MYSQL_ROOT_PASSWORD"] == "new-password"
        assert readiness_passwords == ["new-password"]
        assert all(
            m._instances[db_id]["DBInstanceStatus"] == "available"
            for db_id in (
                "password-retry-original",
                "password-retry-replacement",
            )
        )
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_restored_initialized_storage_defers_password_rotation(monkeypatch):
    """Persisted initialized storage still contains the previous password."""
    from ministack.services import rds as m

    rotation_calls = []
    monkeypatch.setattr(
        m,
        "_rotate_real_password",
        lambda *_args: rotation_calls.append(True) or False,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "restored-password-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "old-password",
        })
        cluster = m._clusters["restored-password-cluster"]
        cluster.update({
            "_shared_container_id": "stopped-shared-container",
            "_shared_storage_initialized": True,
            "_shared_volume_name": "restored-password-volume",
            "_shared_container_ready": False,
        })

        persisted = m.get_state()
        persisted_cluster = persisted["clusters"]["restored-password-cluster"]
        assert "_shared_container_id" not in persisted_cluster
        assert persisted_cluster["_shared_storage_initialized"] is True

        m._clusters.clear()
        m.load_persisted_state(persisted)
        restored = m._clusters["restored-password-cluster"]
        assert restored["_shared_container_id"] is None

        m._modify_db_cluster({
            "DBClusterIdentifier": "restored-password-cluster",
            "MasterUserPassword": "new-password",
        })

        assert rotation_calls == []
        assert restored["_pending_master_password_rotation"] == {
            "old_password": "old-password",
            "new_password": "new-password",
        }
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_last_member_delete_wins_after_readiness_epoch_check(monkeypatch):
    """A worker already finalizing readiness cannot revive stopped compute."""
    import threading

    from ministack.services import rds as m

    grant_entered = threading.Event()
    release_grant = threading.Event()
    stop_entered = threading.Event()
    delete_done = threading.Event()
    grant_calls = []

    class FakeContainer:
        id = "readiness-race-container"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def __init__(self):
            self.status = "running"

        def reload(self):
            pass

        def start(self):
            self.status = "running"

        def stop(self, timeout=5):
            self.status = "exited"

    container = FakeContainer()

    class FakeContainers:
        def run(self, **_kwargs):
            return container

        def get(self, identifier):
            if identifier in (
                container.id,
                m._rds_cluster_docker_name("readiness-race-cluster"),
            ):
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16020)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    def _grant(*_args):
        grant_calls.append(True)
        if len(grant_calls) == 2:
            grant_entered.set()
            release_grant.wait(timeout=2)

    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", _grant)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "readiness-race-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "readiness-race-original",
            "DBClusterIdentifier": "readiness-race-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        deadline = time.time() + 2
        while time.time() < deadline:
            if m._instances.get("readiness-race-original", {}).get(
                "DBInstanceStatus",
            ) == "available":
                break
            time.sleep(0.01)
        m._delete_db_instance({
            "DBInstanceIdentifier": "readiness-race-original",
            "SkipFinalSnapshot": "true",
        })

        original_stop = m._stop_cluster_shared_container

        def _observed_stop(cluster_id, cluster):
            stop_entered.set()
            return original_stop(cluster_id, cluster)

        monkeypatch.setattr(
            m, "_stop_cluster_shared_container", _observed_stop,
        )
        m._create_db_instance({
            "DBInstanceIdentifier": "readiness-race-replacement",
            "DBClusterIdentifier": "readiness-race-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        assert grant_entered.wait(timeout=1)

        def _delete_replacement():
            m._delete_db_instance({
                "DBInstanceIdentifier": "readiness-race-replacement",
                "SkipFinalSnapshot": "true",
            })
            delete_done.set()

        delete_thread = threading.Thread(target=_delete_replacement)
        delete_thread.start()
        assert stop_entered.wait(timeout=1)
        assert not delete_done.is_set()
        release_grant.set()
        delete_thread.join(timeout=2)

        cluster = m._clusters.get("readiness-race-cluster")
        assert delete_done.is_set()
        assert cluster["DBClusterMembers"] == []
        assert cluster["_shared_container_ready"] is False
        assert container.status == "exited"
    finally:
        release_grant.set()
        m._instances.clear()
        m._clusters.clear()


def test_rds_concurrent_cluster_instance_creates_start_one_shared_container(monkeypatch):
    """Two concurrent CreateDBInstance calls into one new cluster start its container once; neither is `failed`."""
    import threading

    from ministack.services import rds as m

    second_run = threading.Event()
    cluster_runs = []
    restarts = []

    class FakeContainer:
        id = "concurrent-create-shared-container"
        attrs = {"NetworkSettings": {"Networks": {}}}
        status = "running"

        def reload(self):
            pass

        def start(self):
            restarts.append(self.id)

    container = FakeContainer()

    class FakeContainers:
        def run(self, **kwargs):
            if kwargs.get("name") != m._rds_cluster_docker_name("concurrent-create-cluster"):
                return container
            cluster_runs.append(kwargs["name"])
            if len(cluster_runs) > 1:
                second_run.set()
                raise Exception(
                    '409 Client Error: Conflict ("The container name "/%s" is already in use")'
                    % kwargs["name"],
                )
            # Let an unserialised second create reach Docker too.
            second_run.wait(timeout=0.5)
            return container

        def get(self, identifier):
            if identifier == container.id:
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16030)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args, **_kwargs: True)

    register = m._register_instance_in_cluster

    def _slow_register(instance):
        # Widen the start-to-registration gap a second create could restart in.
        time.sleep(0.2)
        register(instance)

    monkeypatch.setattr(m, "_register_instance_in_cluster", _slow_register)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "concurrent-create-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "postgres",
            "MasterUserPassword": "password123",
        })
        ids = ["concurrent-create-0", "concurrent-create-1"]
        barrier = threading.Barrier(len(ids))
        statuses = {}

        def _create(db_id):
            barrier.wait()
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "concurrent-create-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
            statuses[db_id] = m._instances[db_id]["DBInstanceStatus"]

        threads = [threading.Thread(target=_create, args=(i,)) for i in ids]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)

        assert len(cluster_runs) == 1
        assert restarts == []
        assert sorted(statuses) == ids
        assert "failed" not in statuses.values(), statuses
        members = {
            mbr["DBInstanceIdentifier"]
            for mbr in m._clusters["concurrent-create-cluster"]["DBClusterMembers"]
        }
        assert members == set(ids)
        writers = [
            mbr["DBInstanceIdentifier"]
            for mbr in m._clusters["concurrent-create-cluster"]["DBClusterMembers"]
            if mbr["IsClusterWriter"]
        ]
        assert len(writers) == 1, writers
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stop_start_cluster_compute_lifecycle(monkeypatch):
    """StopDBCluster stops the shared container; StartDBCluster restarts it."""
    from ministack.services import rds as m

    class FakeContainer:
        id = "stopstart-shared-container"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def __init__(self):
            self.status = "running"

        def reload(self):
            pass

        def start(self):
            self.status = "running"

        def stop(self, timeout=5):
            self.status = "exited"

    container = FakeContainer()
    readiness_actions = []

    class FakeContainers:
        def run(self, **_kwargs):
            container.status = "running"
            return container

        def get(self, identifier):
            if identifier in (
                container.id,
                m._rds_cluster_docker_name("stopstart-cluster"),
            ):
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16070)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(
        m,
        "_ensure_mysql_compatibility",
        lambda *_args, **_kwargs: readiness_actions.append("plugin") or True,
    )
    monkeypatch.setattr(
        m,
        "_grant_mysql_master_user_privileges",
        lambda *_args: readiness_actions.append("grant"),
    )

    def _wait_for_member_status(db_id, expected, timeout=2):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if m._instances.get(db_id, {}).get("DBInstanceStatus") == expected:
                return
            time.sleep(0.01)
        pytest.fail(
            f"instance {db_id} never reached {expected}; last status: "
            f"{m._instances.get(db_id, {}).get('DBInstanceStatus')}",
        )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "stopstart-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "stopstart-writer",
            "DBClusterIdentifier": "stopstart-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        _wait_for_member_status("stopstart-writer", "available")
        cluster = m._clusters.get("stopstart-cluster")
        assert cluster["Status"] == "available"
        assert readiness_actions == ["plugin", "grant"]

        m._stop_db_cluster({"DBClusterIdentifier": "stopstart-cluster"})
        assert container.status == "exited"
        assert cluster["Status"] == "stopped"
        assert cluster["_shared_container_ready"] is False
        assert m._instances.get("stopstart-writer")[
            "DBInstanceStatus"
        ] == "stopped"

        m._start_db_cluster({"DBClusterIdentifier": "stopstart-cluster"})
        assert container.status == "running"
        _wait_for_member_status("stopstart-writer", "available")
        # The worker flips members available before its final
        # _refresh_cluster_status, so poll the cluster status too.
        deadline = time.time() + 2
        while time.time() < deadline and cluster["Status"] != "available":
            time.sleep(0.01)
        assert cluster["Status"] == "available"
        assert cluster["_shared_container_ready"] is True
        assert readiness_actions == [
            "plugin", "grant", "plugin", "grant",
        ]
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stop_start_cluster_keeps_dns_endpoint(monkeypatch):
    """Stop/start must not rewrite the cluster's DNS endpoint to a raw IP.

    The shared container carries the cluster endpoint as a Docker network
    alias, so the DNS name advertised at create time keeps resolving after
    a StopDBCluster/StartDBCluster cycle. StartDBCluster must keep
    reporting that name while refreshing the internal address that the
    readiness probe actually dials.
    """
    from ministack.services import rds as m

    container_ip = "172.31.77.42"
    restarted_ip = "172.31.77.43"
    network_name = "regression-net"

    class FakeContainer:
        id = "dns-endpoint-shared-container"
        attrs = {
            "NetworkSettings": {
                "Networks": {
                    network_name: {"IPAddress": container_ip},
                },
            },
        }

        def __init__(self):
            self.status = "running"

        def reload(self):
            pass

        def start(self):
            self.status = "running"

        def stop(self, timeout=5):
            self.status = "exited"
            # A real restart lands on a fresh DHCP lease; simulate the
            # address change so the test proves the internal wiring is
            # refreshed rather than accidentally reusing the old value.
            self.attrs["NetworkSettings"]["Networks"][network_name][
                "IPAddress"
            ] = restarted_ip

    container = FakeContainer()

    class FakeContainers:
        def run(self, **_kwargs):
            container.status = "running"
            return container

        def get(self, identifier):
            if identifier in (
                container.id,
                m._rds_cluster_docker_name("dns-endpoint-cluster"),
            ):
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    readiness_dials = []

    def _fake_wait_ready(host, port, *_args, **_kwargs):
        readiness_dials.append((host, port))
        return True

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: network_name)
    monkeypatch.setattr(m, "_next_port", lambda: 16071)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", _fake_wait_ready)
    monkeypatch.setattr(
        m, "_ensure_mysql_compatibility", lambda *_args, **_kwargs: True,
    )
    monkeypatch.setattr(
        m, "_grant_mysql_master_user_privileges", lambda *_args: None,
    )

    def _wait_for_member_status(db_id, expected, timeout=2):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if m._instances.get(db_id, {}).get("DBInstanceStatus") == expected:
                return
            time.sleep(0.01)
        pytest.fail(
            f"instance {db_id} never reached {expected}; last status: "
            f"{m._instances.get(db_id, {}).get('DBInstanceStatus')}",
        )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "dns-endpoint-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "dns-endpoint-writer",
            "DBClusterIdentifier": "dns-endpoint-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        _wait_for_member_status("dns-endpoint-writer", "available")
        cluster = m._clusters.get("dns-endpoint-cluster")
        assert cluster["Status"] == "available"

        # Creation must publish the DNS name, not the container IP.
        create_address = cluster["_shared_endpoint"]["Address"]
        assert create_address.endswith(".rds.amazonaws.com")
        assert create_address != container_ip

        m._stop_db_cluster({"DBClusterIdentifier": "dns-endpoint-cluster"})
        m._start_db_cluster({"DBClusterIdentifier": "dns-endpoint-cluster"})
        _wait_for_member_status("dns-endpoint-writer", "available")
        deadline = time.time() + 2
        while time.time() < deadline and cluster["Status"] != "available":
            time.sleep(0.01)
        assert cluster["Status"] == "available"

        # The public endpoint survives the restart unchanged.
        assert cluster["_shared_endpoint"]["Address"] == create_address
        assert cluster["Endpoint"] == create_address
        # Internal wiring is refreshed to the restarted container's NEW
        # address (the fake moves the IP in stop()), not the stale one.
        assert cluster["_shared_internal_address"] == restarted_ip
        # The readiness probe dials the new address directly, on the
        # container port — never the public name or the old IP.
        assert (restarted_ip, cluster["_shared_internal_port"]) in readiness_dials

        member = m._instances.get("dns-endpoint-writer")
        assert member["Endpoint"]["Address"] == create_address
        assert member["_internal_address"] == restarted_ip
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_restore_keeps_stopped_cluster_compute_stopped(monkeypatch):
    """Warm boot must not revive compute for a cluster stopped via the API."""
    from ministack.services import rds as m

    started_calls = []

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    monkeypatch.setattr(
        m,
        "_start_cluster_shared_container",
        lambda *args, **kwargs: started_calls.append(args)
        or {"started": False, "failed": False},
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "stopped-restore-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "stopped-restore-writer",
            "DBClusterIdentifier": "stopped-restore-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        m._stop_db_cluster({"DBClusterIdentifier": "stopped-restore-cluster"})

        persisted = m.get_state()
        m._instances.clear()
        m._clusters.clear()
        started_calls.clear()
        m.load_persisted_state(persisted)

        # restore_state marks every instance ``creating`` before spawning the
        # cluster runner; the runner's stopped branch flips members back to
        # ``stopped``. Polling for that transition observes runner completion
        # without a fixed sleep, and the runner sets statuses before any
        # start call could happen, so the started_calls assertion below
        # cannot race it.
        deadline = time.time() + 5
        while time.time() < deadline:
            inst = m._instances.get("stopped-restore-writer")
            if inst and inst.get("DBInstanceStatus") == "stopped":
                break
            time.sleep(0.02)
        cluster = m._clusters.get("stopped-restore-cluster")
        assert cluster["Status"] == "stopped"
        assert cluster["_shared_container_ready"] is False
        assert m._instances.get("stopped-restore-writer")[
            "DBInstanceStatus"
        ] == "stopped"
        assert started_calls == []
    finally:
        m._instances.clear()
        m._clusters.clear()


def _stop_start_fake_docker(cluster_docker_name):
    """Fake Docker client with switchable failures for stop/start tests."""
    state = {"fail_start": False, "fail_run": False, "fail_stop": False}

    class FakeContainer:
        id = f"{cluster_docker_name}-container"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def __init__(self):
            self.status = "running"

        def reload(self):
            pass

        def start(self):
            if state["fail_start"]:
                raise Exception("injected docker start failure")
            self.status = "running"

        def stop(self, timeout=5):
            if state["fail_stop"]:
                raise Exception("injected docker stop failure")
            self.status = "exited"

    container = FakeContainer()

    class FakeContainers:
        def run(self, **_kwargs):
            if state["fail_run"]:
                raise Exception("injected docker run failure")
            container.status = "running"
            return container

        def get(self, identifier):
            if identifier in (container.id, cluster_docker_name):
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    return FakeDocker(), container, state


def _poll_until(predicate, timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_rds_stop_db_cluster_refuses_nonsole_global_member(monkeypatch):
    """A member cannot stop while another cluster remains in its global."""
    from ministack.services import rds as m

    stopped = []
    monkeypatch.setattr(
        m,
        "_stop_cluster_shared_container",
        lambda *args: stopped.append(args) or True,
    )
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "global-stop-primary",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("global-stop-primary")
        cluster["Status"] = "available"
        global_cluster = {
            "GlobalClusterIdentifier": "global-stop",
            "GlobalClusterMembers": [
                m._global_cluster_member(cluster, True),
                {"DBClusterArn": "arn:aws:rds:us-west-2:000000000000:cluster:secondary"},
            ],
        }
        m._global_clusters["global-stop"] = global_cluster
        cluster["GlobalClusterIdentifier"] = "global-stop"

        status, _, body = m._stop_db_cluster({
            "DBClusterIdentifier": "global-stop-primary",
        })

        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert (
            b"You can only stop and start a cluster that's part of an Aurora "
            b"global database if it's the only cluster in the global database."
            in body
        )
        assert stopped == []
        assert cluster["Status"] == "available"
    finally:
        m._global_clusters.clear()
        m._clusters.clear()


def test_rds_stop_db_cluster_allows_sole_global_member(monkeypatch):
    """The sole cluster in a global database remains stoppable."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_stop_cluster_shared_container", lambda *_args: True)
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "sole-global-member",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("sole-global-member")
        cluster["Status"] = "available"
        global_cluster = {
            "GlobalClusterIdentifier": "sole-global",
            "GlobalClusterMembers": [m._global_cluster_member(cluster, True)],
        }
        m._global_clusters["sole-global"] = global_cluster
        cluster["GlobalClusterIdentifier"] = "sole-global"

        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "sole-global-member",
        })

        assert status == 200
        assert cluster["Status"] == "stopped"
    finally:
        m._global_clusters.clear()
        m._clusters.clear()


def test_rds_stop_db_cluster_postgres_fails_closed_on_missing_backref(monkeypatch):
    """Global membership guards are engine-agnostic and fail closed."""
    from ministack.services import rds as m

    stopped = []
    monkeypatch.setattr(
        m, "_stop_cluster_shared_container",
        lambda *args: stopped.append(args) or True,
    )
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "postgres-global-primary",
            "Engine": "aurora-postgresql",
        })
        cluster = m._clusters["postgres-global-primary"]
        cluster["Status"] = "available"
        cluster["GlobalClusterIdentifier"] = "postgres-global"
        m._global_clusters["postgres-global"] = {
            "GlobalClusterIdentifier": "postgres-global",
            # Deliberately omit this cluster's ARN to exercise a stale
            # GlobalClusterMembers back-reference.
            "GlobalClusterMembers": [
                {"DBClusterArn": "arn:aws:rds:us-west-2:0:cluster:secondary"},
                {"DBClusterArn": "arn:aws:rds:eu-west-1:0:cluster:tertiary"},
            ],
        }

        status, _, body = m._stop_db_cluster({
            "DBClusterIdentifier": "postgres-global-primary",
        })

        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert stopped == []
    finally:
        m._global_clusters.clear()
        m._clusters.clear()


def test_rds_start_db_cluster_global_membership_guard(monkeypatch):
    """Start refuses multi-member globals but allows a sole member."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "global-start-primary",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters["global-start-primary"]
        cluster["Status"] = "stopped"
        cluster["GlobalClusterIdentifier"] = "global-start"
        global_cluster = {
            "GlobalClusterIdentifier": "global-start",
            "GlobalClusterMembers": [
                m._global_cluster_member(cluster, True),
                {"DBClusterArn": "arn:aws:rds:us-west-2:0:cluster:secondary"},
            ],
        }
        m._global_clusters["global-start"] = global_cluster

        status, _, body = m._start_db_cluster({
            "DBClusterIdentifier": "global-start-primary",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert cluster["Status"] == "stopped"

        global_cluster["GlobalClusterMembers"] = [
            m._global_cluster_member(cluster, True),
        ]
        status, _, body = m._start_db_cluster({
            "DBClusterIdentifier": "global-start-primary",
        })
        assert status == 200, body
        assert cluster["Status"] == "available"
    finally:
        m._global_clusters.clear()
        m._clusters.clear()


@pytest.mark.parametrize(
    ("recreate", "legacy_volume", "expected_reset", "expected_status"),
    [
        (True, False, True, "available"),
        (False, False, None, "available"),
        (True, True, True, "failed"),
    ],
)
def test_rds_start_reconfigures_global_mysql_replication(
    monkeypatch, recreate, legacy_volume, expected_reset, expected_status,
):
    """Start relinks global MySQL with the right recreated-container state."""
    from ministack.services import rds as m

    docker, _container, state = _stop_start_fake_docker(
        m._rds_cluster_docker_name("recreated-global-cluster"),
    )
    replication_states = []
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16076)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(m, "_ensure_mysql_compatibility", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)
    original_configure = m._configure_or_defer_mysql_replication

    def configure_inner(_cluster_id, cluster):
        if legacy_volume:
            cluster["_shared_container_ready"] = False
            m._set_cluster_members_status(cluster, "failed")
        return None

    def capture_configure(cluster_id, cluster):
        replication_states.append((
            cluster.get("_shared_container_epoch"),
            cluster.get("_shared_container_ready"),
            cluster.get("_mysql_replication_reset_pending"),
        ))
        return original_configure(cluster_id, cluster)

    monkeypatch.setattr(m, "_configure_mysql_replication", configure_inner)
    monkeypatch.setattr(
        m,
        "_configure_or_defer_mysql_replication",
        capture_configure,
    )

    m._instances.clear()
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "recreated-global-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        cluster = m._clusters.get("recreated-global-cluster")
        cluster["Status"] = "stopped"
        cluster["_shared_container_ready"] = False
        cluster["_shared_storage_initialized"] = True
        cluster["_shared_container_id"] = docker.containers.get(
            m._rds_cluster_docker_name("recreated-global-cluster"),
        ).id
        cluster["DBClusterMembers"] = [{
            "DBInstanceIdentifier": "recreated-global-instance",
            "IsClusterWriter": True,
        }]
        m._instances["recreated-global-instance"] = {
            "DBInstanceIdentifier": "recreated-global-instance",
            "DBInstanceStatus": "stopped",
        }
        global_cluster = {
            "GlobalClusterIdentifier": "recreated-global",
            "GlobalClusterMembers": [m._global_cluster_member(cluster, True)],
        }
        m._global_clusters["recreated-global"] = global_cluster
        cluster["GlobalClusterIdentifier"] = "recreated-global"
        state["fail_start"] = recreate

        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "recreated-global-cluster",
        })

        assert status == 200
        assert _poll_until(
            lambda: m._instances["recreated-global-instance"][
                "DBInstanceStatus"
            ] == expected_status,
        )
        assert replication_states == [(
            cluster["_shared_container_epoch"],
            True,
            expected_reset,
        )]
        assert m._instances["recreated-global-instance"][
            "DBInstanceStatus"
        ] == expected_status
    finally:
        m._global_clusters.clear()
        m._clusters.clear()
        m._instances.clear()


def test_rds_start_db_cluster_accepts_cluster_arn(monkeypatch):
    """StartDBCluster by ARN must reach available, not wedge in starting."""
    from ministack.services import rds as m

    docker, container, _state = _stop_start_fake_docker(
        m._rds_cluster_docker_name("arn-start-cluster"),
    )
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16072)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(
        m, "_grant_mysql_master_user_privileges", lambda *_args: None,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "arn-start-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "arn-start-writer",
            "DBClusterIdentifier": "arn-start-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("arn-start-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")

        m._stop_db_cluster({"DBClusterIdentifier": "arn-start-cluster"})
        assert cluster["Status"] == "stopped"

        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": cluster["DBClusterArn"],
        })
        assert status == 200
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert cluster["_shared_container_ready"] is True
        assert container.status == "running"
        assert m._instances.get("arn-start-writer")[
            "DBInstanceStatus"
        ] == "available"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_start_db_cluster_failure_stays_stopped_and_retryable(monkeypatch):
    """A failed restart AND recreate surfaces an error, not 'available'."""
    from ministack.services import rds as m

    docker, container, state = _stop_start_fake_docker(
        m._rds_cluster_docker_name("failed-start-cluster"),
    )
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16073)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(
        m, "_grant_mysql_master_user_privileges", lambda *_args: None,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "failed-start-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "failed-start-writer",
            "DBClusterIdentifier": "failed-start-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("failed-start-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")
        m._stop_db_cluster({"DBClusterIdentifier": "failed-start-cluster"})

        # Both the restart and the recreate fallback genuinely fail.
        state["fail_start"] = True
        state["fail_run"] = True
        status, _, body = m._start_db_cluster({
            "DBClusterIdentifier": "failed-start-cluster",
        })
        assert status == 500
        assert b"InternalFailure" in body
        assert cluster["Status"] == "stopped"
        assert cluster["_shared_container_ready"] is False
        assert m._instances.get("failed-start-writer")[
            "DBInstanceStatus"
        ] == "stopped"

        # The failure is transient: a retry must succeed.
        state["fail_start"] = False
        state["fail_run"] = False
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "failed-start-cluster",
        })
        assert status == 200
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert cluster["_shared_container_ready"] is True
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_start_readiness_failure_returns_cluster_to_stopped(monkeypatch):
    """A container that never becomes reachable lands back on stopped."""
    from ministack.services import rds as m

    docker, container, _state = _stop_start_fake_docker(
        m._rds_cluster_docker_name("unready-start-cluster"),
    )
    ready_ok = [True]
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16074)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(
        m, "_wait_for_database_ready", lambda *_args: ready_ok[0],
    )
    monkeypatch.setattr(
        m, "_grant_mysql_master_user_privileges", lambda *_args: None,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "unready-start-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "unready-start-writer",
            "DBClusterIdentifier": "unready-start-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("unready-start-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")
        m._stop_db_cluster({"DBClusterIdentifier": "unready-start-cluster"})

        # The container starts but the database never answers.
        ready_ok[0] = False
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "unready-start-cluster",
        })
        assert status == 200
        assert _poll_until(lambda: cluster["Status"] == "stopped")
        assert cluster["_shared_container_ready"] is False
        assert container.status == "exited"
        assert m._instances.get("unready-start-writer")[
            "DBInstanceStatus"
        ] == "stopped"

        # Once the database can answer, a retried start succeeds.
        ready_ok[0] = True
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "unready-start-cluster",
        })
        assert status == 200
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert cluster["_shared_container_ready"] is True
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_instance_ops_rejected_while_cluster_stopped(monkeypatch):
    """Create/DeleteDBInstance against a stopped cluster must be rejected."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "stopped-guard-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "stopped-guard-writer",
            "DBClusterIdentifier": "stopped-guard-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("stopped-guard-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")
        m._stop_db_cluster({"DBClusterIdentifier": "stopped-guard-cluster"})
        assert cluster["Status"] == "stopped"

        status, _, body = m._create_db_instance({
            "DBInstanceIdentifier": "stopped-guard-reader",
            "DBClusterIdentifier": "stopped-guard-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert m._instances.get("stopped-guard-reader") is None

        status, _, body = m._delete_db_instance({
            "DBInstanceIdentifier": "stopped-guard-writer",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert m._instances.get("stopped-guard-writer") is not None
        assert cluster.get("DBClusterMembers")
    finally:
        m._instances.clear()
        m._clusters.clear()


def _build_failover_cluster(m, cluster_id, members):
    """Create a cluster and member instances (Docker-free) for failover tests.

    ``members`` is an iterable of ``(db_instance_id, promotion_tier)``; the
    first member becomes the writer, matching ``_register_instance_in_cluster``.
    """
    m._create_db_cluster({
        "DBClusterIdentifier": cluster_id,
        "Engine": "aurora-mysql",
        "MasterUsername": "admin",
        "MasterUserPassword": "password123",
    })
    for db_id, tier in members:
        m._create_db_instance({
            "DBInstanceIdentifier": db_id,
            "DBClusterIdentifier": cluster_id,
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
            "PromotionTier": str(tier),
        })


def _cluster_writer_flags(cluster):
    return {
        m["DBInstanceIdentifier"]: m["IsClusterWriter"]
        for m in cluster["DBClusterMembers"]
    }


def test_rds_failover_db_cluster_promotes_lowest_tier_reader(monkeypatch):
    """Automatic failover promotes the available reader with the lowest tier."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        _build_failover_cluster(m, "failover-auto-cluster", [
            ("failover-auto-writer", 1),
            ("failover-auto-tier2", 2),
            ("failover-auto-tier0", 0),
        ])
        cluster = m._clusters.get("failover-auto-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-auto-cluster",
        })
        assert status == 200
        assert b"FailoverDBClusterResponse" in body
        # The response reports the transitional state; the stored cluster is
        # already through it, as a follow-up DescribeDBClusters observes.
        assert b"<Status>failing-over</Status>" in body
        assert cluster["Status"] == "available"

        flags = _cluster_writer_flags(cluster)
        assert flags == {
            "failover-auto-writer": False,
            "failover-auto-tier2": False,
            "failover-auto-tier0": True,
        }

        # An unavailable reader must never be promoted: with tier-1 stopped,
        # the next failover picks the remaining available reader.
        m._instances.get("failover-auto-writer")["DBInstanceStatus"] = "stopped"
        status, _, _body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-auto-cluster",
        })
        assert status == 200
        flags = _cluster_writer_flags(cluster)
        assert flags == {
            "failover-auto-writer": False,
            "failover-auto-tier2": True,
            "failover-auto-tier0": False,
        }
        assert sum(flags.values()) == 1
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_failover_db_cluster_tier_tie_keeps_member_order(monkeypatch):
    """A same-tier tie promotes the earlier member, as documented.

    The automatic path relies on ``sorted()`` stability for the "within a
    tier Ministack keeps member order" contract; this pins it so a refactor
    to an unstable ordering (or a reordered candidates build) is caught.
    """
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        _build_failover_cluster(m, "failover-tie-cluster", [
            ("failover-tie-writer", 0),
            ("failover-tie-reader-a", 1),
            ("failover-tie-reader-b", 1),
        ])
        cluster = m._clusters.get("failover-tie-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, _body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-tie-cluster",
        })
        assert status == 200
        flags = _cluster_writer_flags(cluster)
        assert flags == {
            "failover-tie-writer": False,
            "failover-tie-reader-a": True,
            "failover-tie-reader-b": False,
        }
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_failover_db_cluster_explicit_target_validation(monkeypatch):
    """Explicit targets are validated: member, non-writer, and available."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        _build_failover_cluster(m, "failover-target-cluster", [
            ("failover-target-writer", 1),
            ("failover-target-reader", 1),
        ])
        m._create_db_instance({
            "DBInstanceIdentifier": "failover-target-standalone",
            "DBInstanceClass": "db.t3.micro",
            "Engine": "mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        cluster = m._clusters.get("failover-target-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-target-cluster",
            "TargetDBInstanceIdentifier": "failover-target-reader",
        })
        assert status == 200
        assert _cluster_writer_flags(cluster) == {
            "failover-target-writer": False,
            "failover-target-reader": True,
        }

        # The freshly promoted writer is not a valid target.
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-target-cluster",
            "TargetDBInstanceIdentifier": "failover-target-reader",
        })
        assert status == 400
        assert b"InvalidDBInstanceState" in body

        # An instance that exists but belongs to no cluster is not a target.
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-target-cluster",
            "TargetDBInstanceIdentifier": "failover-target-standalone",
        })
        assert status == 400
        assert b"InvalidDBInstanceState" in body

        # A target that exists nowhere is DBInstanceNotFound (404).
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-target-cluster",
            "TargetDBInstanceIdentifier": "failover-target-missing",
        })
        assert status == 404
        assert b"DBInstanceNotFound" in body

        # A member reader that is not available cannot be promoted.
        m._instances.get("failover-target-writer")["DBInstanceStatus"] = "rebooting"
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-target-cluster",
            "TargetDBInstanceIdentifier": "failover-target-writer",
        })
        assert status == 400
        assert b"InvalidDBInstanceState" in body
        # The failed attempts left the writer flags untouched.
        assert _cluster_writer_flags(cluster) == {
            "failover-target-writer": False,
            "failover-target-reader": True,
        }
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_failover_db_cluster_cluster_state_errors(monkeypatch):
    """Missing, non-available, and reader-less clusters are rejected."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-missing-cluster",
        })
        assert status == 404
        assert b"DBClusterNotFoundFault" in body

        # A writer-only cluster has nothing to promote.
        _build_failover_cluster(m, "failover-solo-cluster", [
            ("failover-solo-writer", 1),
        ])
        cluster = m._clusters.get("failover-solo-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-solo-cluster",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body

        # All readers unavailable is the same fault.
        _build_failover_cluster(m, "failover-downed-cluster", [
            ("failover-downed-writer", 1),
            ("failover-downed-reader", 1),
        ])
        downed = m._clusters.get("failover-downed-cluster")
        assert _poll_until(lambda: downed["Status"] == "available")
        m._instances.get("failover-downed-reader")["DBInstanceStatus"] = "stopped"
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-downed-cluster",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body

        # An in-flight legacy-storage migration is rejected: restore_state
        # reads IsClusterWriter to pick the adopted volume, so the flag must
        # not flip mid-migration.
        downed["_shared_legacy_migration_in_progress"] = True
        m._instances.get("failover-downed-reader")["DBInstanceStatus"] = (
            "available"
        )
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-downed-cluster",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert b"legacy shared-storage migration" in body
        downed.pop("_shared_legacy_migration_in_progress", None)

        # A stopped cluster is rejected before member checks.
        m._stop_db_cluster({"DBClusterIdentifier": "failover-solo-cluster"})
        assert cluster["Status"] == "stopped"
        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-solo-cluster",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stop_db_cluster_docker_failure_surfaces_error(monkeypatch):
    """A failed Docker stop must not report the cluster as stopped."""
    from ministack.services import rds as m

    docker, container, state = _stop_start_fake_docker(
        m._rds_cluster_docker_name("failed-stop-cluster"),
    )
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16075)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(
        m, "_grant_mysql_master_user_privileges", lambda *_args: None,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "failed-stop-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "failed-stop-writer",
            "DBClusterIdentifier": "failed-stop-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters.get("failed-stop-cluster")
        assert _poll_until(lambda: cluster["Status"] == "available")

        state["fail_stop"] = True
        status, _, body = m._stop_db_cluster({
            "DBClusterIdentifier": "failed-stop-cluster",
        })
        assert status == 500
        assert b"InternalFailure" in body
        assert cluster["Status"] == "available"
        assert cluster["_shared_container_ready"] is True
        assert container.status == "running"
        assert m._instances.get("failed-stop-writer")[
            "DBInstanceStatus"
        ] == "available"

        # The failure is transient: a retried stop succeeds.
        state["fail_stop"] = False
        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "failed-stop-cluster",
        })
        assert status == 200
        assert cluster["Status"] == "stopped"
        assert container.status == "exited"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stale_readiness_ignores_same_id_cluster_recreation(monkeypatch):
    """Epoch reuse cannot let an old container worker mutate a new cluster."""
    from ministack.services import rds as m

    workers = []
    containers = {}
    ports = iter((16050, 16051))
    run_count = [0]

    class DeferredThread:
        def __init__(self, target, args=(), **_kwargs):
            self.target = target
            self.args = args

        def start(self):
            workers.append(self)

    class FakeContainer:
        attrs = {"NetworkSettings": {"Networks": {}}}

        def __init__(self, name):
            run_count[0] += 1
            self.id = f"recreated-container-{run_count[0]}"
            self.name = name
            self.status = "running"

        def reload(self):
            pass

        def stop(self, timeout=5):
            self.status = "exited"

        def remove(self, **_kwargs):
            containers.pop(self.id, None)
            containers.pop(self.name, None)

    class FakeContainers:
        def run(self, **kwargs):
            container = FakeContainer(kwargs["name"])
            containers[container.id] = container
            containers[container.name] = container
            return container

        def get(self, identifier):
            if identifier not in containers:
                raise Exception("not found")
            return containers[identifier]

    class FakeVolume:
        def remove(self):
            pass

    class FakeVolumes:
        def get(self, _name):
            return FakeVolume()

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()
            self.volumes = FakeVolumes()

    monkeypatch.setattr(m.threading, "Thread", DeferredThread)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: next(ports))
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(
        m,
        "_wait_for_database_ready",
        lambda _host, port, *_args: port == 16051,
    )
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)

    cluster_id = "recreated-readiness-cluster"
    m._instances.clear()
    m._clusters.clear()
    try:
        for member_id in ("old-member", "new-member"):
            m._create_db_cluster({
                "DBClusterIdentifier": cluster_id,
                "Engine": "aurora-mysql",
                "MasterUsername": "admin",
                "MasterUserPassword": "password123",
            })
            m._create_db_instance({
                "DBInstanceIdentifier": member_id,
                "DBClusterIdentifier": cluster_id,
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-mysql",
            })
            if member_id == "old-member":
                old_container_id = m._clusters[cluster_id][
                    "_shared_container_id"
                ]
                m._delete_db_instance({
                    "DBInstanceIdentifier": member_id,
                    "SkipFinalSnapshot": "true",
                })
                m._delete_db_cluster({
                    "DBClusterIdentifier": cluster_id,
                    "SkipFinalSnapshot": "true",
                })

        cluster = m._clusters[cluster_id]
        new_container_id = cluster["_shared_container_id"]
        assert old_container_id != new_container_id
        assert len(workers) == 2

        # Finalize the replacement first. Both cluster incarnations use epoch
        # 1, so epoch-only validation cannot distinguish the old worker.
        workers[1].target(*workers[1].args)
        assert cluster["_shared_container_epoch"] == 1
        assert cluster["_shared_container_ready"] is True
        assert m._instances["new-member"]["DBInstanceStatus"] == "available"

        workers[0].target(*workers[0].args)
        assert cluster["_shared_container_ready"] is True
        assert m._instances["new-member"]["DBInstanceStatus"] == "available"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_empty_control_plane_cluster_accepts_new_member(monkeypatch):
    """A no-Docker cluster becomes connectable again when compute returns."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "control-plane-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "control-plane-original",
            "DBClusterIdentifier": "control-plane-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        m._delete_db_instance({
            "DBInstanceIdentifier": "control-plane-original",
            "SkipFinalSnapshot": "true",
        })

        cluster = m._clusters.get("control-plane-cluster")
        assert cluster["DBClusterMembers"] == []
        assert cluster["_shared_container_ready"] is False

        m._create_db_instance({
            "DBInstanceIdentifier": "control-plane-replacement",
            "DBClusterIdentifier": "control-plane-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        replacement = m._instances.get("control-plane-replacement")
        assert replacement["DBInstanceStatus"] == "available"
        assert cluster["_shared_container_ready"] is True
        assert [
            member["DBInstanceIdentifier"]
            for member in cluster["DBClusterMembers"]
        ] == ["control-plane-replacement"]
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_invalid_member_does_not_restart_empty_cluster(monkeypatch):
    """Request validation happens before a stopped cluster becomes reachable."""
    from ministack.services import rds as m

    start_calls = []

    class FakeContainer:
        status = "exited"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def start(self):
            start_calls.append(True)

        def reload(self):
            pass

    class FakeContainers:
        def get(self, identifier):
            assert identifier == "stopped-shared-container"
            return FakeContainer()

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    m._instances.clear()
    m._clusters.clear()
    m._param_groups.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "invalid-member-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        cluster = m._clusters["invalid-member-cluster"]
        cluster.update({
            "_shared_container_id": "stopped-shared-container",
            "_shared_host_port": 16042,
            "_shared_endpoint": {
                "Address": "localhost",
                "Port": 16042,
                "HostedZoneId": "Z2R2ITUGPM61AM",
            },
            "_shared_container_ready": False,
        })

        m._create_db_instance({
            "DBInstanceIdentifier": "invalid-member",
            "DBClusterIdentifier": "invalid-member-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
            "DBParameterGroupName": "missing-custom-group",
        })

        assert start_calls == []
        assert "invalid-member" not in m._instances
        assert cluster["DBClusterMembers"] == []
        assert cluster["_shared_container_ready"] is False
    finally:
        m._instances.clear()
        m._clusters.clear()
        m._param_groups.clear()


def test_rds_cluster_member_connection_fields_are_normalized(monkeypatch):
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "credential-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "cluster_admin",
            "MasterUserPassword": "cluster-password",
            "DatabaseName": "cluster_db",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "credential-member",
            "DBClusterIdentifier": "credential-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-postgresql",
            "MasterUsername": "wrong_admin",
            "MasterUserPassword": "wrong-password",
            "DBName": "wrong_db",
        })

        member = m._instances.get("credential-member")
        assert member["Engine"] == "aurora-mysql"
        assert member["MasterUsername"] == "cluster_admin"
        assert member["_MasterUserPassword"] == "cluster-password"
        assert member["DBName"] == "cluster_db"
    finally:
        m._instances.clear()
        m._clusters.clear()


@pytest.mark.parametrize("rotation_succeeds", [True, False])
def test_rds_empty_cluster_applies_pending_password_on_restart(
    monkeypatch, rotation_succeeds,
):
    from ministack.services import rds as m

    readiness_passwords = []
    rotations = []
    grants = []

    class FakeContainer:
        id = "pending-password-container"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def __init__(self):
            self.status = "exited"

        def start(self):
            self.status = "running"

        def reload(self):
            pass

    container = FakeContainer()

    class FakeContainers:
        def get(self, identifier):
            assert identifier == container.id
            return container

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    def _wait_for_database_ready(_host, _port, _engine, _user, password, *_args):
        readiness_passwords.append(password)
        return True

    def _rotate(_cluster, old_password, new_password):
        rotations.append((old_password, new_password))
        return rotation_succeeds

    def _grant(_host, _port, user, password, db_id, _engine=""):
        grants.append((user, password, db_id))

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_wait_for_database_ready", _wait_for_database_ready)
    monkeypatch.setattr(m, "_rotate_real_password", _rotate)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", _grant)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "pending-password-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "old-password",
            "DatabaseName": "appdb",
        })
        cluster = m._clusters.get("pending-password-cluster")
        cluster.update({
            "_shared_container_id": container.id,
            "_shared_host_port": 16021,
            "_shared_endpoint": {
                "Address": "localhost",
                "Port": 16021,
                "HostedZoneId": "Z2R2ITUGPM61AM",
            },
            "_shared_container_ready": False,
            "_shared_container_epoch": 1,
        })

        m._modify_db_cluster({
            "DBClusterIdentifier": "pending-password-cluster",
            "MasterUserPassword": "new-password",
        })
        assert cluster["_pending_master_password_rotation"] == {
            "old_password": "old-password",
            "new_password": "new-password",
        }

        m._create_db_instance({
            "DBInstanceIdentifier": "pending-password-writer",
            "DBClusterIdentifier": "pending-password-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
            "MasterUserPassword": "member-password-must-be-ignored",
        })
        deadline = time.time() + 2
        while time.time() < deadline:
            if m._instances.get("pending-password-writer", {}).get(
                "DBInstanceStatus",
            ) in {"available", "failed"}:
                break
            time.sleep(0.01)

        member = m._instances.get("pending-password-writer")
        assert readiness_passwords == ["old-password"]
        assert rotations == [("old-password", "new-password")]
        assert member["_MasterUserPassword"] == "new-password"
        if rotation_succeeds:
            assert member["DBInstanceStatus"] == "available"
            assert cluster["_shared_container_ready"] is True
            assert "_pending_master_password_rotation" not in cluster
            assert grants == [
                ("admin", "new-password", "pending-password-cluster"),
            ]
        else:
            assert member["DBInstanceStatus"] == "failed"
            assert cluster["_shared_container_ready"] is False
            assert cluster["_pending_master_password_rotation"] == {
                "old_password": "old-password",
                "new_password": "new-password",
            }
            assert grants == []
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_rotate_real_mysql_master_password(monkeypatch):
    from ministack.services import rds as m

    connects = []
    executions = []

    class FakeCursor:
        def execute(self, query, params):
            executions.append((query, params))

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    def _connect(**kwargs):
        connects.append(kwargs)
        return FakeConnection()

    fake_pymysql = types.ModuleType("pymysql")
    fake_pymysql.connect = _connect
    monkeypatch.setitem(sys.modules, "pymysql", fake_pymysql)
    m._instances.clear()
    try:
        m._instances["rotation-member"] = {
            "DBInstanceIdentifier": "rotation-member",
            "DBClusterIdentifier": "rotation-cluster",
            "Endpoint": {"Address": "localhost", "Port": 16031},
        }
        assert m._rotate_real_password({
            "DBClusterIdentifier": "rotation-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "app_admin",
        }, "old-password", "new-password") is True

        assert connects == [{
            "host": "localhost",
            "port": 16031,
            "user": "root",
            "password": "old-password",
            "autocommit": True,
        }]
        assert executions == [
            (
                "ALTER USER %s@'%%' IDENTIFIED BY %s",
                ("app_admin", "new-password"),
            ),
            ("ALTER USER 'root'@'%%' IDENTIFIED BY %s", ("new-password",)),
        ]
    finally:
        m._instances.clear()


def test_rds_password_change_serializes_with_readiness_finalization(monkeypatch):
    """A rotation racing final readiness is applied exactly once."""
    import threading

    from ministack.services import rds as m

    grant_entered = threading.Event()
    release_grant = threading.Event()
    modify_done = threading.Event()
    rotations = []

    class FakeContainer:
        id = "password-race-container"
        attrs = {"NetworkSettings": {"Networks": {}}}
        status = "running"

        def reload(self):
            pass

    class FakeContainers:
        def run(self, **_kwargs):
            return FakeContainer()

        def get(self, identifier):
            if identifier == FakeContainer.id:
                return FakeContainer()
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    def _grant(*_args):
        grant_entered.set()
        release_grant.wait(timeout=2)

    def _rotate(_cluster, old_password, new_password):
        rotations.append((old_password, new_password))
        return True

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_next_port", lambda: 16033)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", _grant)
    monkeypatch.setattr(m, "_rotate_real_password", _rotate)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "password-race-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "old-password",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "password-race-writer",
            "DBClusterIdentifier": "password-race-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        assert grant_entered.wait(timeout=1)

        def _modify_password():
            m._modify_db_cluster({
                "DBClusterIdentifier": "password-race-cluster",
                "MasterUserPassword": "new-password",
            })
            modify_done.set()

        modify_thread = threading.Thread(target=_modify_password)
        modify_thread.start()
        time.sleep(0.05)
        assert not modify_done.is_set()

        release_grant.set()
        modify_thread.join(timeout=2)

        cluster = m._clusters.get("password-race-cluster")
        member = m._instances.get("password-race-writer")
        assert modify_done.is_set()
        assert rotations == [("old-password", "new-password")]
        assert cluster["_MasterUserPassword"] == "new-password"
        assert "_pending_master_password_rotation" not in cluster
        assert cluster["_shared_container_ready"] is True
        assert member["DBInstanceStatus"] == "available"
    finally:
        release_grant.set()
        m._instances.clear()
        m._clusters.clear()


def test_rds_rotate_real_postgres_master_password(monkeypatch):
    from ministack.services import rds as m

    connects = []
    executions = []

    class FakeCursor:
        def execute(self, query, params):
            executions.append((query, params))

        def close(self):
            pass

    class FakeConnection:
        autocommit = False

        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    def _connect(**kwargs):
        connects.append(kwargs)
        return FakeConnection()

    class FakeIdentifier:
        def __init__(self, value):
            self.value = value

        def __repr__(self):
            return f"Identifier({self.value!r})"

    class FakeSQL:
        def __init__(self, value):
            self.value = value

        def format(self, **kwargs):
            return self.value, kwargs

    fake_psycopg2 = types.ModuleType("psycopg2")
    fake_psycopg2.connect = _connect
    fake_psycopg2.sql = types.SimpleNamespace(
        Identifier=FakeIdentifier,
        SQL=FakeSQL,
    )
    monkeypatch.setitem(sys.modules, "psycopg2", fake_psycopg2)
    m._instances.clear()
    try:
        m._instances["rotation-member"] = {
            "DBInstanceIdentifier": "rotation-member",
            "DBClusterIdentifier": "rotation-cluster",
            "Endpoint": {"Address": "localhost", "Port": 16032},
        }
        assert m._rotate_real_password({
            "DBClusterIdentifier": "rotation-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "app_admin",
            "DatabaseName": "appdb",
        }, "old-password", "new-password") is True

        assert connects == [{
            "host": "localhost",
            "port": 16032,
            "user": "app_admin",
            "password": "old-password",
            "dbname": "appdb",
        }]
        assert len(executions) == 1
        assert "Identifier('app_admin')" in repr(executions[0][0])
        assert executions[0][1] == ("new-password",)
    finally:
        m._instances.clear()


def test_rds_delete_cluster_rejects_attached_members(monkeypatch):
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "member-owned-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "member-owned-writer",
            "DBClusterIdentifier": "member-owned-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })

        status, _, body = m._delete_db_cluster({
            "DBClusterIdentifier": "member-owned-cluster",
            "SkipFinalSnapshot": "true",
        })

        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert m._clusters.get("member-owned-cluster") is not None
        assert m._instances.get("member-owned-writer")["DBInstanceStatus"] == "available"
    finally:
        m._instances.clear()
        m._clusters.clear()


_AURORA_MYSQL_3_EXTRAS = (
    "CREATE ROLE", "DROP ROLE", "APPLICATION_PASSWORD_ADMIN", "CONNECTION_ADMIN", "ROLE_ADMIN",
    "XA_RECOVER_ADMIN", "SHOW_ROUTINE", "FLUSH_OPTIMIZER_COSTS", "FLUSH_STATUS", "FLUSH_TABLES",
    "FLUSH_USER_RESOURCES",
)


@pytest.mark.parametrize("engine, server_version, extras", [
    ("mysql", "8.0.35", ()),
    ("mysql", "8.4.5", ("CREATE ROLE", "DROP ROLE", "APPLICATION_PASSWORD_ADMIN", "ROLE_ADMIN",
                        "SET_USER_ID", "XA_RECOVER_ADMIN")),
    ("mariadb", "10.11.8-MariaDB", ()),
    ("mariadb", "11.4.2-MariaDB-ubu2404", ("SHOW CREATE ROUTINE",)),
    ("aurora-mysql", "5.7.44", ("LOAD FROM S3", "SELECT INTO S3")),
    ("aurora-mysql", "8.0.39", _AURORA_MYSQL_3_EXTRAS + ("SET_USER_ID",)),
    ("aurora-mysql", "8.4.5", _AURORA_MYSQL_3_EXTRAS + (
        "ALLOW_NONEXISTENT_DEFINER", "FLUSH_PRIVILEGES", "OPTIMIZE_LOCAL_TABLE", "SET_ANY_DEFINER")),
])
def test_rds_mysql_master_user_privilege_grants(monkeypatch, engine, server_version, extras):
    """The master user gets the privileges in AWS's master user table for its engine and version, and no others."""
    import sys
    import types

    from ministack.services import rds as m

    calls = []

    class FakeCursor:
        def execute(self, sql, params=None):
            calls.append((sql, params))
            if "APPLICATION_PASSWORD_ADMIN" in sql:
                raise Exception("unsupported privilege")

        def fetchone(self):
            return (server_version,)

        def close(self):
            calls.append(("cursor.close", None))

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            calls.append(("connection.close", None))

    def fake_connect(**kwargs):
        calls.append(("connect", kwargs))
        return FakeConnection()

    monkeypatch.setitem(
        sys.modules,
        "pymysql",
        types.SimpleNamespace(connect=fake_connect),
    )

    m._grant_mysql_master_user_privileges(
        "10.0.0.12", 3306, "admin", "password123", "mysql-test", engine)

    assert calls[0] == (
        "connect",
        {
            "host": "10.0.0.12",
            "port": 3306,
            "user": "root",
            "password": "password123",
            "autocommit": True,
        },
    )
    assert (
        "CREATE USER IF NOT EXISTS %s@'%%' IDENTIFIED BY %s",
        ("admin", "password123"),
    ) in calls
    grants = [sql for sql, _params in calls if isinstance(sql, str) and sql.startswith("GRANT ")]
    assert grants == [f"GRANT {m._MYSQL_MASTER_PRIVILEGES} ON *.* TO %s@'%%' WITH GRANT OPTION"] + [
        f"GRANT {privilege} ON *.* TO %s@'%%' WITH GRANT OPTION" for privilege in extras]
    assert ("REVOKE ALL PRIVILEGES, GRANT OPTION FROM %s@'%%'", ("admin",)) in calls
    assert not any("ALL PRIVILEGES ON" in str(sql) for sql, _params in calls)
    assert ("FLUSH PRIVILEGES", None) in calls


def test_rds_create_db_instance_returns_before_container_is_ready(rds):
    """CreateDBInstance must return immediately matching real AWS:
    status=creating now, status=available after the background readiness
    finalisation flips it.

    Real AWS docs: CreateDBInstance "creates a new DB instance" — the
    response is the freshly-created record with `DBInstanceStatus=creating`,
    not a blocking wait until provisioning completes.
    """
    iid = f"intg-rds-nonblock-{_uuid_mod.uuid4().hex[:8]}"
    t0 = time.time()
    resp = rds.create_db_instance(
        DBInstanceIdentifier=iid,
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
    )
    elapsed = time.time() - t0
    # Real AWS `CreateDBInstance` returns within milliseconds — readiness is
    # observed asynchronously via `DescribeDBInstances`. We allow a couple of
    # seconds for docker-client setup but must not block on the boot itself.
    assert elapsed < 10, (
        f"CreateDBInstance blocked {elapsed:.1f}s — should return immediately "
        "with status=creating and let a background thread finalise readiness"
    )

    status = resp["DBInstance"]["DBInstanceStatus"]
    # Either "creating" (real container still booting) or "available"
    # (the unit-test path with no Docker — endpoint_host is stub, no real
    # readiness check fires). Both are valid AWS shapes for the early return.
    assert status in ("creating", "available"), f"unexpected status: {status}"

    try:
        rds.delete_db_instance(DBInstanceIdentifier=iid, SkipFinalSnapshot=True)
    except Exception:
        pass


def test_rds_modify_cluster_password(rds):
    """ModifyDBCluster with MasterUserPassword succeeds."""
    rds.create_db_cluster(
        DBClusterIdentifier="pw-mod-cluster",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="old_pass",
    )
    rds.modify_db_cluster(
        DBClusterIdentifier="pw-mod-cluster",
        MasterUserPassword="new_pass",
    )
    resp = rds.describe_db_clusters(DBClusterIdentifier="pw-mod-cluster")
    cluster = resp["DBClusters"][0]
    assert cluster["DBClusterIdentifier"] == "pw-mod-cluster"


def test_rds_cluster_password_reset_is_visible_before_it_settles(rds):
    """Real AWS (us-west-2): pending ****, then resetting-master-credentials, then available."""
    rds.create_db_cluster(
        DBClusterIdentifier="pw-reset-status",
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="old_pass",
    )
    modified = rds.modify_db_cluster(
        DBClusterIdentifier="pw-reset-status", MasterUserPassword="new_pass")["DBCluster"]
    assert modified["Status"] == "available"
    assert modified["PendingModifiedValues"] == {"MasterUserPassword": "****"}
    seen = [(c["Status"], c.get("PendingModifiedValues", {}))
            for c in (rds.describe_db_clusters(DBClusterIdentifier="pw-reset-status")["DBClusters"][0]
                      for _ in range(4))]
    pending = {"MasterUserPassword": "****"}
    assert seen == [("available", pending), ("resetting-master-credentials", pending),
                    ("available", {}), ("available", {})]


def test_rds_cluster_password_reset_does_not_leak_to_a_recreated_cluster(rds):
    kw = dict(DBClusterIdentifier="pw-reset-recreate", Engine="aurora-postgresql",
              MasterUsername="admin", MasterUserPassword="old_pass")
    rds.create_db_cluster(**kw)
    rds.modify_db_cluster(DBClusterIdentifier="pw-reset-recreate", MasterUserPassword="new_pass")
    rds.delete_db_cluster(DBClusterIdentifier="pw-reset-recreate", SkipFinalSnapshot=True)
    rds.create_db_cluster(**kw)
    assert rds.describe_db_clusters(DBClusterIdentifier="pw-reset-recreate")["DBClusters"][0]["Status"] == "available"


def test_rds_cluster_password_reset_on_stopped_cluster_is_rejected(rds):
    """Real AWS: a stopped cluster refuses a password change; a stop clears a pending reset."""
    rds.create_db_cluster(
        DBClusterIdentifier="pw-reset-stop",
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="old_pass",
    )
    def status():
        return rds.describe_db_clusters(DBClusterIdentifier="pw-reset-stop")["DBClusters"][0]["Status"]
    rds.modify_db_cluster(DBClusterIdentifier="pw-reset-stop", MasterUserPassword="new_pass")
    rds.stop_db_cluster(DBClusterIdentifier="pw-reset-stop")
    assert status() != "resetting-master-credentials"
    for _ in range(60):
        if status() == "stopped":
            break
        time.sleep(0.5)
    assert status() == "stopped"
    with pytest.raises(ClientError) as exc:
        rds.modify_db_cluster(DBClusterIdentifier="pw-reset-stop", MasterUserPassword="newer_pass")
    assert exc.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
    assert exc.value.response["Error"]["Message"] == "Db cluster pw-reset-stop cannot be in the stopped state."
    assert status() == "stopped"


def test_rds_modify_instance_password(rds):
    """ModifyDBInstance with MasterUserPassword updates the stored password."""
    rds.create_db_instance(
        DBInstanceIdentifier="pw-mod-inst",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="old_pass",
        AllocatedStorage=20,
    )
    _wait_for_rds(rds, "pw-mod-inst")
    # Password change should succeed without error
    rds.modify_db_instance(
        DBInstanceIdentifier="pw-mod-inst",
        MasterUserPassword="new_pass",
        ApplyImmediately=True,
    )
    resp = rds.describe_db_instances(DBInstanceIdentifier="pw-mod-inst")
    inst = resp["DBInstances"][0]
    assert inst["DBInstanceIdentifier"] == "pw-mod-inst"
    # Other fields should remain unchanged
    assert inst["MasterUsername"] == "admin"
    assert inst["Engine"] == "postgres"
    assert inst["DBInstanceStatus"] == "available"


def test_rds_modify_cluster_member_password_is_rejected(monkeypatch):
    from ministack.services import rds as m

    rotations = []
    monkeypatch.setattr(
        m,
        "_rotate_instance_password",
        lambda *_args: rotations.append(_args),
    )
    monkeypatch.setattr(m, "_get_docker", lambda: None)
    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "member-password-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "cluster-password",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "member-password-writer",
            "DBClusterIdentifier": "member-password-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        member = m._instances.get("member-password-writer")

        status, _, body = m._modify_db_instance({
            "DBInstanceIdentifier": "member-password-writer",
            "MasterUserPassword": "member-password",
            "ApplyImmediately": "true",
        })

        assert status == 400
        assert b"InvalidParameterCombination" in body
        assert b"Use ModifyDBCluster instead" in body
        assert member["_MasterUserPassword"] == "cluster-password"
        assert m._clusters.get("member-password-cluster")[
            "_MasterUserPassword"
        ] == "cluster-password"
        assert rotations == []
    finally:
        m._instances.clear()
        m._clusters.clear()


# ---------------------------------------------------------------------------
# Tests for the 8 previously-untested operations
# ---------------------------------------------------------------------------


def test_rds_create_read_replica(rds):
    """CreateDBInstanceReadReplica creates a replica linked to the source."""
    rds.create_db_instance(
        DBInstanceIdentifier="rr-source",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )
    try:
        resp = rds.create_db_instance_read_replica(
            DBInstanceIdentifier="rr-replica",
            SourceDBInstanceIdentifier="rr-source",
        )
        replica = resp["DBInstance"]
        assert replica["DBInstanceIdentifier"] == "rr-replica"
        assert replica["ReadReplicaSourceDBInstanceIdentifier"] == "rr-source"
        assert replica["DBInstanceStatus"] == "available"
        assert replica["Engine"] == "postgres"
        assert "Address" in replica["Endpoint"]

        # Source should list the replica
        source = rds.describe_db_instances(DBInstanceIdentifier="rr-source")["DBInstances"][0]
        assert "rr-replica" in source["ReadReplicaDBInstanceIdentifiers"]

        # Duplicate replica id should fail
        with pytest.raises(ClientError) as exc:
            rds.create_db_instance_read_replica(
                DBInstanceIdentifier="rr-replica",
                SourceDBInstanceIdentifier="rr-source",
            )
        assert exc.value.response["Error"]["Code"] == "DBInstanceAlreadyExists"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="rr-replica", SkipFinalSnapshot=True)
        rds.delete_db_instance(DBInstanceIdentifier="rr-source", SkipFinalSnapshot=True)


def test_rds_max_allocated_storage_only_with_storage_autoscaling(rds):
    """MaxAllocatedStorage is set only when storage autoscaling is on; a value equal to AllocatedStorage turns it off."""
    plain = f"rds-noauto-{_uuid_mod.uuid4().hex[:8]}"
    scaled = f"rds-auto-{_uuid_mod.uuid4().hex[:8]}"
    replica = f"rds-auto-rr-{_uuid_mod.uuid4().hex[:8]}"
    common = dict(DBInstanceClass="db.t3.micro", Engine="postgres", MasterUsername="admin",
                  MasterUserPassword="secret123", AllocatedStorage=20)
    describe = lambda iid: rds.describe_db_instances(DBInstanceIdentifier=iid)["DBInstances"][0]  # noqa: E731
    try:
        assert "MaxAllocatedStorage" not in rds.create_db_instance(DBInstanceIdentifier=plain, **common)["DBInstance"]
        assert "MaxAllocatedStorage" not in describe(plain)
        rds.create_db_instance(DBInstanceIdentifier=scaled, MaxAllocatedStorage=100, **common)
        assert describe(scaled)["MaxAllocatedStorage"] == 100
        rds.create_db_instance_read_replica(DBInstanceIdentifier=replica, SourceDBInstanceIdentifier=scaled)
        assert "MaxAllocatedStorage" not in describe(replica)
        rds.modify_db_instance(DBInstanceIdentifier=scaled, MaxAllocatedStorage=20, ApplyImmediately=True)
        assert "MaxAllocatedStorage" not in describe(scaled)
    finally:
        for iid in (replica, scaled, plain):
            try:
                rds.delete_db_instance(DBInstanceIdentifier=iid, SkipFinalSnapshot=True)
            except ClientError:
                pass


def test_rds_create_read_replica_source_not_found(rds):
    """CreateDBInstanceReadReplica fails when the source instance does not exist."""
    with pytest.raises(ClientError) as exc:
        rds.create_db_instance_read_replica(
            DBInstanceIdentifier="rr-orphan",
            SourceDBInstanceIdentifier="rr-nonexistent",
        )
    assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"


def test_rds_reboot_db_instance(rds):
    """RebootDBInstance returns rebooting, then converges to available."""
    rds.create_db_instance(
        DBInstanceIdentifier="reboot-test",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
    )
    try:
        rds.get_waiter("db_instance_available").wait(DBInstanceIdentifier="reboot-test", WaiterConfig={"Delay": 1, "MaxAttempts": 120})
        resp = rds.reboot_db_instance(DBInstanceIdentifier="reboot-test")
        assert resp["DBInstance"]["DBInstanceStatus"] == "rebooting"
        rds.get_waiter("db_instance_available").wait(DBInstanceIdentifier="reboot-test", WaiterConfig={"Delay": 1, "MaxAttempts": 120})

        desc = rds.describe_db_instances(DBInstanceIdentifier="reboot-test")
        assert desc["DBInstances"][0]["DBInstanceStatus"] == "available"
        events = rds.describe_events(SourceIdentifier="reboot-test", SourceType="db-instance")["Events"]
        assert any(event["Message"] == "DB instance restarted" for event in events)
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="reboot-test", SkipFinalSnapshot=True)


def test_rds_reboot_db_instance_not_found(rds):
    """RebootDBInstance fails for a non-existent instance."""
    with pytest.raises(ClientError) as exc:
        rds.reboot_db_instance(DBInstanceIdentifier="no-such-instance")
    assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"


@pytest.fixture
def reboot_instance(monkeypatch):
    """An in-process instance record for the reboot worker; no server or Docker needed."""
    monkeypatch.setattr(_imm_rds, "_single_instance_response", lambda *args: args[-1].copy())
    value = {
        "DBInstanceIdentifier": "reboot-test", "DBInstanceStatus": "available",
        "Engine": "mysql", "MasterUsername": "root", "_MasterUserPassword": "test",
        "_docker_container_id": "owned", "_HostPort": 13306,
        "Endpoint": {"Address": "localhost", "Port": 13306},
    }
    _imm_rds._instances["reboot-test"] = value
    yield value
    _imm_rds._instances.pop("reboot-test", None)


def test_rds_reboot_is_async_and_waits_for_sql(monkeypatch, reboot_instance):
    entered, release, done = threading.Event(), threading.Event(), threading.Event()
    calls = []

    class Container:
        status = "running"

        def stop(self, timeout):
            calls.append("stop")

        def start(self):
            calls.append("start")

        def reload(self):
            pass

    monkeypatch.setattr(_imm_rds, "_get_docker",
                        lambda: types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda ident: Container())))

    def ready(*args):
        calls.append("ready")
        entered.set()
        assert release.wait(5)
        return True

    monkeypatch.setattr(_imm_rds, "_wait_for_database_ready", ready)
    original = _imm_rds._finish_instance_reboot

    def finish(*args):
        try:
            original(*args)
        finally:
            done.set()

    monkeypatch.setattr(_imm_rds, "_finish_instance_reboot", finish)
    try:
        _imm_rds._reboot_db_instance({"DBInstanceIdentifier": "reboot-test"})
        assert entered.wait(5)
        assert reboot_instance["DBInstanceStatus"] == "rebooting"
        assert calls == ["stop", "start", "ready"]
    finally:
        release.set()
        assert done.wait(5)
    assert reboot_instance["DBInstanceStatus"] == "available"


def test_rds_reboot_refuses_an_instance_that_is_not_available(reboot_instance):
    reboot_instance["DBInstanceStatus"] = "stopped"
    status, _, body = _imm_rds._reboot_db_instance({"DBInstanceIdentifier": "reboot-test"})
    assert status == 400
    assert b"InvalidDBInstanceState" in body
    assert b"DBInstance reboot-test is in stopped state but expected it to be one of available." in body


@pytest.mark.data_plane
def test_rds_reboot_preserves_mysql_data_and_breaks_sessions(monkeypatch, reboot_instance):
    import docker
    import pymysql

    client = docker.from_env()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    container = client.containers.run(
        "mysql:8.0", detach=True, ports={"3306/tcp": ("127.0.0.1", port)},
        environment={"MYSQL_ROOT_PASSWORD": "test", "MYSQL_ROOT_HOST": "%"},
    )
    connection = None
    try:
        container.reload()
        port = int(container.attrs["NetworkSettings"]["Ports"]["3306/tcp"][0]["HostPort"])
        reboot_instance["_HostPort"] = port
        reboot_instance["_docker_container_id"] = container.id

        def connect():
            return pymysql.connect(host="127.0.0.1", port=port, user="root", password="test", connect_timeout=2,
                                   read_timeout=2, autocommit=True)

        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                connection = connect()
                break
            except pymysql.Error:
                time.sleep(0.5)
        assert connection is not None
        with connection.cursor() as cursor:
            cursor.execute("CREATE DATABASE reboot_test")
            cursor.execute("CREATE TABLE reboot_test.evidence (value INT)")
            cursor.execute("INSERT INTO reboot_test.evidence VALUES (42)")
        monkeypatch.setattr(_imm_rds, "_get_docker", lambda: client)
        response = _imm_rds._reboot_db_instance({"DBInstanceIdentifier": "reboot-test"})
        assert response["DBInstanceStatus"] == "rebooting"
        deadline = time.monotonic() + 90
        while reboot_instance["DBInstanceStatus"] == "rebooting" and time.monotonic() < deadline:
            time.sleep(0.2)
        assert reboot_instance["DBInstanceStatus"] == "available"
        with pytest.raises(pymysql.Error):
            connection.ping(reconnect=False)
        with connect() as recovered:
            with recovered.cursor() as cursor:
                cursor.execute("SELECT value FROM reboot_test.evidence")
                assert cursor.fetchone() == (42,)
    finally:
        if connection:
            connection.close()
        container.remove(force=True, v=True)


def test_rds_reboot_failed_restart_does_not_report_available(monkeypatch, reboot_instance):
    def fail():
        raise RuntimeError("Docker unavailable")

    monkeypatch.setattr(_imm_rds, "_get_docker", fail)
    reboot_instance["DBInstanceStatus"] = "rebooting"
    _imm_rds._finish_instance_reboot(reboot_instance, None)
    assert reboot_instance["DBInstanceStatus"] == "failed"


def test_rds_reboot_does_not_resurrect_a_replaced_instance(monkeypatch, reboot_instance):
    replacement = dict(reboot_instance)

    def ready(*args):
        _imm_rds._instances["reboot-test"] = replacement
        return True

    container = types.SimpleNamespace(stop=lambda **kw: None, start=lambda: None)
    monkeypatch.setattr(_imm_rds, "_get_docker",
                        lambda: types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda ident: container)))
    monkeypatch.setattr(_imm_rds, "_wait_for_database_ready", ready)
    reboot_instance["DBInstanceStatus"] = "rebooting"
    _imm_rds._finish_instance_reboot(reboot_instance, None)
    assert _imm_rds._instances["reboot-test"] is replacement
    assert reboot_instance["DBInstanceStatus"] == "rebooting"


def test_rds_reboot_authenticates_cluster_member_with_rotated_password(monkeypatch, reboot_instance):
    """A member keeps its attach-time password copy; ModifyDBCluster rotates only the cluster's."""
    cluster = {"DBClusterIdentifier": "reboot-cluster", "MasterUsername": "admin", "_MasterUserPassword": "rotated"}
    reboot_instance.update({"_shared_cluster_id": "reboot-cluster", "_MasterUserPassword": "stale"})
    seen = []

    def ready(host, port, engine, user, password, db_name, alive):
        seen.append((user, password))
        return True

    container = types.SimpleNamespace(stop=lambda **kw: None, start=lambda: None, reload=lambda: None, status="running")
    monkeypatch.setattr(_imm_rds, "_get_docker",
                        lambda: types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda ident: container)))
    monkeypatch.setattr(_imm_rds, "_wait_for_database_ready", ready)
    monkeypatch.setattr(_imm_rds, "_end_mysql_global_instance_mutation", lambda cluster: None)
    monkeypatch.setattr(_imm_rds, "_apply_deferred_global_writer_alias", lambda cluster: None)

    reboot_instance["DBInstanceStatus"] = "rebooting"
    _imm_rds._finish_instance_reboot(reboot_instance, cluster)
    assert seen == [("admin", "rotated")]
    assert reboot_instance["DBInstanceStatus"] == "available"

    # A rotation parked while compute was down has not reached the database yet.
    cluster["_pending_master_password_rotation"] = {"old_password": "previous"}
    reboot_instance["DBInstanceStatus"] = "rebooting"
    _imm_rds._finish_instance_reboot(reboot_instance, cluster)
    assert seen[-1] == ("admin", "previous")


def test_rds_reboot_keeps_cluster_status_when_another_cluster_loses_a_member(monkeypatch, reboot_instance):
    """Deleting another cluster's instance mid-reboot must not leave this cluster ``creating``."""
    cluster = {"DBClusterIdentifier": "reboot-cluster", "Status": "available", "MasterUsername": "admin",
               "DBClusterMembers": [{"DBInstanceIdentifier": reboot_instance["DBInstanceIdentifier"]}]}
    other = {"DBClusterIdentifier": "other-cluster", "Status": "available",
             "DBClusterMembers": [{"DBInstanceIdentifier": "other-instance"}]}
    monkeypatch.setitem(_imm_rds._clusters, "reboot-cluster", cluster)
    monkeypatch.setitem(_imm_rds._clusters, "other-cluster", other)
    reboot_instance["_shared_cluster_id"] = "reboot-cluster"

    container = types.SimpleNamespace(stop=lambda **kw: None, start=lambda: None, reload=lambda: None, status="running")
    monkeypatch.setattr(_imm_rds, "_get_docker",
                        lambda: types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda ident: container)))
    monkeypatch.setattr(_imm_rds, "_end_mysql_global_instance_mutation", lambda cluster: None)
    monkeypatch.setattr(_imm_rds, "_apply_deferred_global_writer_alias", lambda cluster: None)

    def ready(host, port, engine, user, password, db_name, alive):
        _imm_rds._unregister_instance_from_clusters("other-instance")
        assert cluster["Status"] == "available"
        cluster["Status"] = "creating"  # any other refresh while the member is rebooting
        return True

    monkeypatch.setattr(_imm_rds, "_wait_for_database_ready", ready)
    reboot_instance["DBInstanceStatus"] = "rebooting"
    _imm_rds._finish_instance_reboot(reboot_instance, cluster)
    assert reboot_instance["DBInstanceStatus"] == "available"
    assert cluster["Status"] == "available"
    assert other["DBClusterMembers"] == []


def test_rds_reboot_follows_container_to_its_new_address(monkeypatch, reboot_instance):
    """Docker may give a restarted container a new IP; readiness and endpoints must follow it."""
    cluster = {"DBClusterIdentifier": "reboot-cluster", "MasterUsername": "admin", "_MasterUserPassword": "pw",
               "_shared_internal_address": "10.0.0.7", "_shared_internal_port": 3306,
               "_shared_endpoint": {"Address": "10.0.0.7", "Port": 3306}}
    reboot_instance.update({"_shared_cluster_id": "reboot-cluster", "_internal_address": "10.0.0.7",
                            "_internal_port": 3306, "Endpoint": {"Address": "10.0.0.7", "Port": 3306}})
    sibling = {"DBInstanceIdentifier": "reboot-sibling", "_docker_container_id": "owned",
               "_internal_address": "10.0.0.7", "Endpoint": {"Address": "10.0.0.7", "Port": 3306}}
    monkeypatch.setitem(_imm_rds._instances, "reboot-sibling", sibling)
    # Another cluster's container that restarted at the same time and took the
    # old address keeps it.
    neighbour = {"DBInstanceIdentifier": "reboot-neighbour", "_docker_container_id": "other",
                 "_internal_address": "10.0.0.7", "Endpoint": {"Address": "10.0.0.7", "Port": 3306}}
    monkeypatch.setitem(_imm_rds._instances, "reboot-neighbour", neighbour)
    monkeypatch.setattr(_imm_rds, "_ministack_network", "ms-net")
    seen = []

    def ready(host, port, engine, user, password, db_name, alive):
        seen.append((host, port))
        return True

    container = types.SimpleNamespace(stop=lambda **kw: None, start=lambda: None, reload=lambda: None, status="running",
                                      attrs={"NetworkSettings": {"Networks": {"ms-net": {"IPAddress": "10.0.0.4"}}}})
    monkeypatch.setattr(_imm_rds, "_get_docker",
                        lambda: types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda ident: container)))
    monkeypatch.setattr(_imm_rds, "_wait_for_database_ready", ready)
    monkeypatch.setattr(_imm_rds, "_end_mysql_global_instance_mutation", lambda cluster: None)
    monkeypatch.setattr(_imm_rds, "_apply_deferred_global_writer_alias", lambda cluster: None)

    reboot_instance["DBInstanceStatus"] = "rebooting"
    _imm_rds._finish_instance_reboot(reboot_instance, cluster)
    assert seen == [("10.0.0.4", 3306)]
    assert reboot_instance["DBInstanceStatus"] == "available"
    assert reboot_instance["Endpoint"]["Address"] == "10.0.0.4"
    assert sibling["_internal_address"] == "10.0.0.4" and sibling["Endpoint"]["Address"] == "10.0.0.4"
    assert neighbour["_internal_address"] == "10.0.0.7" and neighbour["Endpoint"]["Address"] == "10.0.0.7"
    assert cluster["_shared_internal_address"] == "10.0.0.4"
    assert cluster["_shared_endpoint"]["Address"] == "10.0.0.4"
    assert cluster["Endpoint"] == "10.0.0.4"


@pytest.fixture
def clean_rds_events():
    saved = dict(_imm_rds._events.items())
    for key in list(_imm_rds._events):
        del _imm_rds._events[key]
    yield
    for key in list(_imm_rds._events):
        del _imm_rds._events[key]
    _imm_rds._events.update(saved)


def _describe_rds_events(**params):
    """In-process DescribeEvents, parsed with botocore's Query parser."""
    import botocore.session
    from botocore.parsers import QueryParser

    status, headers, body = _imm_rds._describe_events(params)
    shape = botocore.session.get_session().get_service_model("rds").operation_model("DescribeEvents").output_shape
    return status, QueryParser().parse({"status_code": status, "headers": headers, "body": body}, shape)


def _record_rds_reboot_event(name="example"):
    _imm_rds._record_reboot_event({"DBInstanceIdentifier": name,
                                   "DBInstanceArn": f"arn:aws:rds:us-east-1:000000000000:db:{name}"})


def test_rds_reboot_event_wire_shape_and_filters(clean_rds_events):
    _record_rds_reboot_event("example")
    _record_rds_reboot_event("other")
    status, result = _describe_rds_events(SourceIdentifier="example", SourceType="db-instance")
    assert status == 200
    event, = result["Events"]
    assert event["Message"] == "DB instance restarted"
    assert event["EventCategories"] == ["availability"]
    assert event["SourceArn"].endswith(":db:example")
    assert abs(event["Date"].timestamp() - time.time()) < 2
    assert _describe_rds_events(SourceType="db-cluster")[1]["Events"] == []
    assert _describe_rds_events(SourceType="db-shard-group")[0] == 200
    assert _describe_rds_events(**{"EventCategories.member.1": "failure"})[1]["Events"] == []
    assert _describe_rds_events(StartTime="2100-01-01T00:00:00Z", EndTime="2100-01-02T00:00:00Z")[1]["Events"] == []


def test_rds_events_pagination_has_no_duplicates(clean_rds_events):
    for i in range(23):
        _record_rds_reboot_event(str(i))
    _, first = _describe_rds_events(MaxRecords="20")
    _, second = _describe_rds_events(MaxRecords="20", Marker=first["Marker"])
    assert len(first["Events"]) == 20
    assert len(second["Events"]) == 3
    assert "Marker" not in second
    assert len({e["SourceIdentifier"] for e in first["Events"] + second["Events"]}) == 23


@pytest.mark.parametrize("params", [{"SourceIdentifier": "x"}, {"MaxRecords": "19"}, {"MaxRecords": "101"},
                                    {"Duration": "bad"}, {"Marker": "missing"}, {"StartTime": "bad"}])
def test_rds_events_invalid_requests(clean_rds_events, params):
    assert _describe_rds_events(**params)[0] == 400


def test_rds_events_survive_persistence_and_are_region_scoped(clean_rds_events):
    from ministack.core.responses import get_region, set_request_region

    region = get_region()
    _record_rds_reboot_event()
    snapshot = _imm_rds.get_state()
    try:
        set_request_region("eu-north-1" if region != "eu-north-1" else "us-east-2")
        assert _describe_rds_events()[1]["Events"] == []
    finally:
        set_request_region(region)
    for key in list(_imm_rds._events):
        del _imm_rds._events[key]
    _imm_rds.load_persisted_state(snapshot)
    assert len(_describe_rds_events()[1]["Events"]) == 1


def test_rds_reboot_event_recorded_only_after_success(clean_rds_events, monkeypatch):
    instance = {"DBInstanceIdentifier": "event-reboot", "DBInstanceStatus": "rebooting"}
    _imm_rds._instances["event-reboot"] = instance
    try:
        monkeypatch.setattr(_imm_rds, "_get_docker", lambda: None)
        _imm_rds._finish_instance_reboot(instance, None)
        assert len(_describe_rds_events()[1]["Events"]) == 1
        instance["DBInstanceStatus"] = "rebooting"
        instance["_docker_container_id"] = "missing"

        def fail(_):
            raise RuntimeError("missing container")

        monkeypatch.setattr(_imm_rds, "_get_docker",
                            lambda: types.SimpleNamespace(containers=types.SimpleNamespace(get=fail)))
        _imm_rds._finish_instance_reboot(instance, None)
        assert len(_describe_rds_events()[1]["Events"]) == 1
        assert instance["DBInstanceStatus"] == "failed"
    finally:
        _imm_rds._instances.pop("event-reboot", None)


def test_rds_restore_from_snapshot(rds):
    """RestoreDBInstanceFromDBSnapshot creates a new instance from a snapshot."""
    rds.create_db_instance(
        DBInstanceIdentifier="restore-src",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=20,
        DBName="srcdb",
    )
    rds.create_db_snapshot(
        DBSnapshotIdentifier="restore-snap",
        DBInstanceIdentifier="restore-src",
    )
    try:
        resp = rds.restore_db_instance_from_db_snapshot(
            DBInstanceIdentifier="restored-db",
            DBSnapshotIdentifier="restore-snap",
            DBInstanceClass="db.t3.small",
        )
        inst = resp["DBInstance"]
        assert inst["DBInstanceIdentifier"] == "restored-db"
        assert inst["DBInstanceStatus"] == "available"
        assert inst["Engine"] == "postgres"
        assert inst["DBInstanceClass"] == "db.t3.small"

        desc = rds.describe_db_instances(DBInstanceIdentifier="restored-db")
        assert len(desc["DBInstances"]) == 1

        # Duplicate target id should fail
        with pytest.raises(ClientError) as exc:
            rds.restore_db_instance_from_db_snapshot(
                DBInstanceIdentifier="restored-db",
                DBSnapshotIdentifier="restore-snap",
            )
        assert exc.value.response["Error"]["Code"] == "DBInstanceAlreadyExists"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="restored-db", SkipFinalSnapshot=True)
        rds.delete_db_snapshot(DBSnapshotIdentifier="restore-snap")
        rds.delete_db_instance(DBInstanceIdentifier="restore-src", SkipFinalSnapshot=True)


def test_rds_restore_from_snapshot_not_found(rds):
    """RestoreDBInstanceFromDBSnapshot fails when the snapshot does not exist."""
    with pytest.raises(ClientError) as exc:
        rds.restore_db_instance_from_db_snapshot(
            DBInstanceIdentifier="will-not-exist",
            DBSnapshotIdentifier="no-such-snap",
        )
    assert exc.value.response["Error"]["Code"] == "DBSnapshotNotFound"


def _wait_for_status(rds, db_id, expected, timeout=10):
    """Poll DescribeDBInstances until status == expected. Needed because
    CreateDBInstance spawns a background readiness thread that flips status
    to "available" on its own clock, which can race with a subsequent
    StopDBInstance and overwrite the "stopped" state we just set."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = rds.describe_db_instances(
            DBInstanceIdentifier=db_id)["DBInstances"][0]["DBInstanceStatus"]
        if last == expected:
            return last
        time.sleep(0.2)
    return last


def test_rds_start_db_instance(rds):
    """StartDBInstance transitions a stopped instance to available."""
    rds.create_db_instance(
        DBInstanceIdentifier="start-test",
        DBInstanceClass="db.t3.micro",
        Engine="mysql",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
    )
    try:
        # Let the bg readiness thread (if any) settle before stopping, so it
        # can't race-overwrite "stopped" back to "available".
        _wait_for_status(rds, "start-test", "available")
        rds.stop_db_instance(DBInstanceIdentifier="start-test")
        assert _wait_for_status(rds, "start-test", "stopped") == "stopped"

        resp = rds.start_db_instance(DBInstanceIdentifier="start-test")
        assert resp["DBInstance"]["DBInstanceStatus"] == "available"

        started = rds.describe_db_instances(DBInstanceIdentifier="start-test")["DBInstances"][0]
        assert started["DBInstanceStatus"] == "available"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="start-test", SkipFinalSnapshot=True)


def test_rds_start_db_instance_not_found(rds):
    """StartDBInstance fails for a non-existent instance."""
    with pytest.raises(ClientError) as exc:
        rds.start_db_instance(DBInstanceIdentifier="ghost-instance")
    assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"


def test_rds_stop_db_instance(rds):
    """StopDBInstance transitions an available instance to stopped."""
    rds.create_db_instance(
        DBInstanceIdentifier="stop-test",
        DBInstanceClass="db.t3.micro",
        Engine="mysql",
        MasterUsername="admin",
        MasterUserPassword="password",
        AllocatedStorage=10,
    )
    try:
        # Wait for bg readiness thread to settle so it can't race-overwrite
        # the "stopped" state.
        _wait_for_status(rds, "stop-test", "available")
        resp = rds.stop_db_instance(DBInstanceIdentifier="stop-test")
        assert resp["DBInstance"]["DBInstanceStatus"] == "stopped"

        assert _wait_for_status(rds, "stop-test", "stopped") == "stopped"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="stop-test", SkipFinalSnapshot=True)


def test_rds_stop_db_instance_not_found(rds):
    """StopDBInstance fails for a non-existent instance."""
    with pytest.raises(ClientError) as exc:
        rds.stop_db_instance(DBInstanceIdentifier="ghost-instance-2")
    assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"


def test_rds_describe_option_group_options(rds):
    """DescribeOptionGroupOptions returns an empty list (stub)."""
    resp = rds.describe_option_group_options(EngineName="mysql")
    assert "OptionGroupOptions" in resp
    assert resp["OptionGroupOptions"] == []


def test_rds_describe_orderable_db_instance_options(rds):
    """DescribeOrderableDBInstanceOptions returns instance classes for an engine."""
    resp = rds.describe_orderable_db_instance_options(Engine="postgres")
    options = resp["OrderableDBInstanceOptions"]
    assert len(options) > 0
    engines = {o["Engine"] for o in options}
    assert engines == {"postgres"}
    classes = {o["DBInstanceClass"] for o in options}
    assert "db.t3.micro" in classes
    assert "db.r5.large" in classes

    # Filter by DBInstanceClass
    resp2 = rds.describe_orderable_db_instance_options(
        Engine="mysql", DBInstanceClass="db.t3.micro",
    )
    options2 = resp2["OrderableDBInstanceOptions"]
    assert len(options2) == 1
    assert options2[0]["DBInstanceClass"] == "db.t3.micro"
    assert options2[0]["Engine"] == "mysql"

    aurora_default = rds.describe_orderable_db_instance_options(
        Engine="aurora-mysql",
        DBInstanceClass="db.t3.micro",
    )["OrderableDBInstanceOptions"]
    assert len(aurora_default) == 1
    assert aurora_default[0]["DBInstanceClass"] == "db.t3.micro"
    assert aurora_default[0]["Engine"] == "aurora-mysql"
    assert aurora_default[0]["EngineVersion"] == DEFAULT_AURORA_MYSQL_ENGINE_VERSION

    aurora_supported = rds.describe_orderable_db_instance_options(
        Engine="aurora-mysql",
        EngineVersion="8.4.mysql_aurora.8.4.7",
        DBInstanceClass="db.t3.micro",
    )["OrderableDBInstanceOptions"]
    assert len(aurora_supported) == 1
    assert aurora_supported[0]["DBInstanceClass"] == "db.t3.micro"
    assert aurora_supported[0]["Engine"] == "aurora-mysql"
    assert aurora_supported[0]["EngineVersion"] == "8.4.mysql_aurora.8.4.7"

    with pytest.raises(ClientError) as exc:
        rds.describe_orderable_db_instance_options(
            Engine="aurora-mysql",
            EngineVersion=UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION,
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert (
        exc.value.response["Error"]["Message"]
        == f"Cannot find version {UNSUPPORTED_AURORA_MYSQL_ENGINE_VERSION} for aurora-mysql"
    )


def test_rds_enable_http_endpoint(rds):
    """EnableHttpEndpoint enables Data API on an Aurora cluster."""
    rds.create_db_cluster(
        DBClusterIdentifier="http-ep-cluster",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        cluster_arn = rds.describe_db_clusters(
            DBClusterIdentifier="http-ep-cluster"
        )["DBClusters"][0]["DBClusterArn"]

        resp = rds.enable_http_endpoint(ResourceArn=cluster_arn)
        assert resp["ResourceArn"] == cluster_arn
        assert resp["HttpEndpointEnabled"] is True

        desc = rds.describe_db_clusters(DBClusterIdentifier="http-ep-cluster")
        assert desc["DBClusters"][0]["HttpEndpointEnabled"] is True
    finally:
        rds.delete_db_cluster(DBClusterIdentifier="http-ep-cluster", SkipFinalSnapshot=True)


def test_rds_enable_http_endpoint_not_found(rds):
    """EnableHttpEndpoint fails when the cluster ARN does not exist."""
    with pytest.raises(ClientError) as exc:
        rds.enable_http_endpoint(
            ResourceArn="arn:aws:rds:us-east-1:123456789012:cluster:no-such-cluster"
        )
    # As captured on AWS.
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundFault"
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    assert exc.value.response["Error"]["Message"] == (
        "The DB cluster arn:aws:rds:us-east-1:123456789012:cluster:no-such-cluster wasn't found."
    )


def test_rds_disable_http_endpoint(rds):
    """DisableHttpEndpoint disables Data API on an Aurora cluster."""
    rds.create_db_cluster(
        DBClusterIdentifier="http-ep-disable-cluster",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        cluster_arn = rds.describe_db_clusters(
            DBClusterIdentifier="http-ep-disable-cluster"
        )["DBClusters"][0]["DBClusterArn"]

        rds.enable_http_endpoint(ResourceArn=cluster_arn)

        resp = rds.disable_http_endpoint(ResourceArn=cluster_arn)
        assert resp["ResourceArn"] == cluster_arn
        assert resp["HttpEndpointEnabled"] is False

        desc = rds.describe_db_clusters(DBClusterIdentifier="http-ep-disable-cluster")
        assert desc["DBClusters"][0]["HttpEndpointEnabled"] is False
    finally:
        rds.delete_db_cluster(DBClusterIdentifier="http-ep-disable-cluster", SkipFinalSnapshot=True)


def test_rds_disable_http_endpoint_not_found(rds):
    """DisableHttpEndpoint fails when the cluster ARN does not exist."""
    with pytest.raises(ClientError) as exc:
        rds.disable_http_endpoint(
            ResourceArn="arn:aws:rds:us-east-1:123456789012:cluster:no-such-cluster"
        )
    assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"


# ── Postgres 18+ mount-path compatibility ──────────────────


def test_docker_image_for_engine_postgres_pre_18_uses_data_subdir():
    """Postgres < 18 keeps the pre-existing mount path /var/lib/postgresql/data."""
    from ministack.services.rds import _docker_image_for_engine

    for version in ("12.15", "13.11", "14.8", "15.3", "16.4", "17.5"):
        image, env, port, data_path = _docker_image_for_engine(
            "postgres", version, "admin", "pw", "mydb"
        )
        major = version.split(".")[0]
        assert image == f"postgres:{major}-alpine"
        assert port == 5432
        assert data_path == "/var/lib/postgresql/data", (
            f"postgres {version} should mount at /var/lib/postgresql/data"
        )
        assert env["POSTGRES_USER"] == "admin"
        assert env["POSTGRES_PASSWORD"] == "pw"
        assert env["POSTGRES_DB"] == "mydb"


def test_docker_image_for_engine_postgres_18_uses_new_layout():
    """Postgres 18+ must mount at /var/lib/postgresql (not /data).

    The official postgres:18+ image moved to a major-version-specific on-disk
    layout and refuses to start with the old pre-18 mount path. Regression
    test for fix/rds-postgres-18-mount-layout.
    """
    from ministack.services.rds import _docker_image_for_engine

    for version in ("18.0", "18.3", "19.1"):
        image, env, port, data_path = _docker_image_for_engine(
            "postgres", version, "admin", "pw", "mydb"
        )
        major = version.split(".")[0]
        assert image == f"postgres:{major}-alpine"
        assert port == 5432
        assert data_path == "/var/lib/postgresql", (
            f"postgres {version} should mount at /var/lib/postgresql (new layout)"
        )


def test_docker_image_for_engine_aurora_postgres_18_uses_new_layout():
    """aurora-postgresql 18+ follows the same layout switch as vanilla postgres."""
    from ministack.services.rds import _docker_image_for_engine

    _, _, _, data_path_17 = _docker_image_for_engine(
        "aurora-postgresql", "17.5", "admin", "pw", "mydb"
    )
    _, _, _, data_path_18 = _docker_image_for_engine(
        "aurora-postgresql", "18.3", "admin", "pw", "mydb"
    )
    assert data_path_17 == "/var/lib/postgresql/data"
    assert data_path_18 == "/var/lib/postgresql"


def test_mysql_image_for_version_maps_aurora_tracks():
    from ministack.services.rds import (
        _mysql_image_for_version,
        _mysql_runtime_for_engine,
        _mysql_runtime_for_version,
    )

    assert _mysql_image_for_version("8.4.mysql_aurora.8.4.7") == "mysql:8.4"
    assert _mysql_image_for_version("8.0.mysql_aurora.3.12.0") == "mysql:8.0"
    assert _mysql_image_for_version("5.7.mysql_aurora.2.12.6") == "mysql:5.7"
    assert _mysql_image_for_version("5.6.mysql_aurora.1.23.4") == "mysql:5.6"
    assert _mysql_image_for_version("8.4.7") == "mysql:8.4"
    assert _mysql_image_for_version("9.0.mysql_aurora.9.0.1") == "mysql:8.4"
    assert _mysql_image_for_version("not-a-version") == "mysql:8.4"
    assert _mysql_runtime_for_version("8") == ("mysql:8.4", "8.4")
    assert _mysql_runtime_for_engine("aurora-mysql", "8") == (
        "mysql:8.4",
        "8.4",
    )
    assert _mysql_runtime_for_engine("mysql", "8.0.33") == (
        "mysql:8.0",
        "8.0",
    )
    assert _mysql_runtime_for_engine("mysql", "5.7.44") == (
        "mysql:5.7",
        "5.7",
    )
    assert _mysql_runtime_for_engine("mariadb", "10.6.14") == (
        "mariadb:latest",
        None,
    )


def test_mysql_runtime_unknown_image_tag_disables_plugin(monkeypatch, caplog):
    from ministack.services import rds as rds_service

    monkeypatch.setattr(
        rds_service,
        "DEFAULT_AURORA_MYSQL_IMAGE",
        "registry.example/ministack-mysql:custom",
    )

    with caplog.at_level("WARNING", logger="rds"):
        assert rds_service._mysql_runtime_for_version("8") == (
            "registry.example/ministack-mysql:custom",
            None,
        )

    assert "IAM auth plugin artifacts will remain disabled" in caplog.text


def test_docker_image_for_engine_mysql_uses_versioned_images():
    """MySQL / MariaDB / Aurora MySQL keep /var/lib/mysql, but MySQL-compatible
    engines use explicit versioned MySQL images instead of the floating mysql:8 tag."""
    from ministack.services.rds import _docker_image_for_engine

    for engine, version, expected_image in [
        ("mysql", "8.0.33", "mysql:8.0"),
        ("mysql", "5.7.43", "mysql:5.7"),
        ("aurora-mysql", "5.7.mysql_aurora.2.12.6", "mysql:5.7"),
        ("aurora-mysql", "8.0.mysql_aurora.3.12.0", "mysql:8.0"),
        ("aurora-mysql", "8.4.mysql_aurora.8.4.7", "mysql:8.4"),
        ("mariadb", "10.6.14", "mariadb:latest"),
    ]:
        image, _, port, data_path = _docker_image_for_engine(
            engine, version, "admin", "pw", "mydb"
        )
        assert image == expected_image
        assert port == 3306
        assert data_path == "/var/lib/mysql"


def test_docker_image_for_engine_malformed_version_defaults_to_pre_18():
    """An unparseable major version falls back to the pre-18 layout rather
    than crashing. Real AWS RDS only accepts numeric majors, but defensive
    fallback keeps the emulator forgiving."""
    from ministack.services.rds import _docker_image_for_engine

    _, _, _, data_path = _docker_image_for_engine(
        "postgres", "garbage.3", "admin", "pw", "mydb"
    )
    assert data_path == "/var/lib/postgresql/data"


def test_docker_image_for_engine_unknown_engine_returns_nones():
    """Unknown engine returns (None, None, None, None) — the 4-arity tuple
    must be preserved so call sites can safely destructure."""
    from ministack.services.rds import _docker_image_for_engine

    result = _docker_image_for_engine("oracle", "19.0", "admin", "pw", "mydb")
    assert result == (None, None, None, None)


def test_rds_describe_postgres_18_engine_version(rds):
    """DescribeDBEngineVersions exposes the Postgres 18 entry so Terraform's
    validation (and callers that list supported versions) sees it."""
    resp = rds.describe_db_engine_versions(Engine="postgres", EngineVersion="18.3")
    versions = resp["DBEngineVersions"]
    assert len(versions) == 1
    assert versions[0]["EngineVersion"] == "18.3"
    assert versions[0]["DBParameterGroupFamily"] == "postgres18"
    assert versions[0]["MajorEngineVersion"] == "18"


def test_rds_create_db_instance_postgres_18(rds):
    """CreateDBInstance accepts EngineVersion=18.3 and round-trips it through
    DescribeDBInstances. Covers the API layer regardless of whether Docker
    is available to actually start the underlying Postgres 18 container."""
    rds.create_db_instance(
        DBInstanceIdentifier="pg18-test",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        EngineVersion="18.3",
        MasterUsername="admin",
        MasterUserPassword="password123",
        DBName="testdb",
        AllocatedStorage=20,
    )
    try:
        resp = rds.describe_db_instances(DBInstanceIdentifier="pg18-test")
        inst = resp["DBInstances"][0]
        assert inst["Engine"] == "postgres"
        assert inst["EngineVersion"] == "18.3"
        assert "Address" in inst["Endpoint"]
    finally:
        rds.delete_db_instance(DBInstanceIdentifier="pg18-test", SkipFinalSnapshot=True)


def test_rds_restore_state_respawns_docker_container(monkeypatch):
    """restore_state must spawn a Docker container for every persisted
    instance. Without this, instances come back marked "available" with no
    running container, and the metadata-only StartDBInstance /
    RebootDBInstance ops can't recover them. Regression test for #692.
    """
    from ministack.core.responses import get_account_id, get_region
    from ministack.services import rds as m

    runs = []

    class FakeContainer:
        def __init__(self, name, container_id="cid-fake"):
            self.id = container_id
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}

        def reload(self): pass
        def stop(self, timeout=2): pass
        def remove(self, v=False): pass

    class FakeContainers:
        def get(self, name):
            raise Exception("not found")

        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)

    db_id = "respawn-test-db"
    persisted_state = {
        "instances": {db_id: {
            "DBInstanceIdentifier": db_id,
            "Engine": "postgres",
            "EngineVersion": "16.3",
            "MasterUsername": "admin",
            "_MasterUserPassword": "password123",
            "DBName": "mydb",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 15500, "HostedZoneId": "Z"},
        }},
        "clusters": {}, "subnet_groups": {}, "param_groups": {},
        "snapshots": {}, "db_cluster_param_groups": {},
        "db_cluster_snapshots": {}, "option_groups": {},
        "global_clusters": {}, "tags": {}, "port_counter": 15500,
    }

    m._instances.clear()
    m.load_persisted_state(persisted_state)

    deadline = time.time() + 5
    while time.time() < deadline and not runs:
        time.sleep(0.05)

    assert runs, "restore_state did not respawn the Docker container"
    assert runs[0]["name"] == m._rds_docker_name(db_id)
    assert runs[0]["image"].endswith("postgres:16-alpine")
    assert runs[0]["environment"]["POSTGRES_USER"] == "admin"
    assert runs[0]["environment"]["POSTGRES_PASSWORD"] == "password123"
    assert runs[0]["environment"]["POSTGRES_DB"] == "mydb"
    # Subset: ownership labels (`ministack.instance` / `ministack.boot`) are
    # also stamped so the reaper cannot cross instance boundaries.
    assert {
        "ministack": "rds",
        "db_id": db_id,
        "account_id": get_account_id(),
        "region": get_region(),
    }.items() <= runs[0]["labels"].items()

    restored = m._instances.get(db_id)
    assert restored is not None
    assert restored["_docker_container_id"] == "cid-fake"
    assert restored["DBInstanceStatus"] == "available"

    m._instances.clear()


def test_rds_deferred_mysql_start_grants_master_privileges(monkeypatch):
    """A MySQL instance started in the background (cold image cache, or a
    restore) gets the same master-user admin grant as one started inline."""
    from ministack.services import rds as m

    class FakeContainer:
        id = "cid-mysql"
        attrs = {"NetworkSettings": {"Networks": {}}}

        def reload(self): pass

    class FakeContainers:
        def get(self, name):
            raise Exception("not found")

    class FakeDocker:
        containers = FakeContainers()

    grants = []
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)
    monkeypatch.setattr(m, "_is_host_port_free", lambda port: True)
    monkeypatch.setattr(m, "_run_rds_container", lambda *_args, **_kwargs: FakeContainer())
    monkeypatch.setattr(m, "_ensure_mysql_compatibility", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *args: grants.append(args))

    db_id = "deferred-mysql"
    instance = {
        "DBInstanceIdentifier": db_id, "Engine": "mysql", "EngineVersion": "8.4",
        "MasterUsername": "admin", "_MasterUserPassword": "password123",
        "DBName": "mydb", "DBInstanceStatus": "creating", "_HostPort": 15600,
    }
    m._instances.clear()
    m._instances[db_id] = instance
    try:
        m._start_rds_container_for_instance(db_id, instance)
        assert grants == [("127.0.0.1", 15600, "admin", "password123", db_id, "mysql")]
        assert instance["DBInstanceStatus"] == "available"
    finally:
        m._instances.clear()


@pytest.mark.parametrize(
    "scenario",
    [
        "ready",
        "not-ready",
        "writer-removal-fails",
        "reader-removal-fails",
        "ownership-mismatch",
        "member-added-during-readiness",
        "member-added-during-migration",
        "pending-password-rotation",
        "global-secondary",
        "global-secondary-before-control-user",
        "repair-required",
        "repair-unfenced",
        "last-member-deleted-during-readiness",
        "last-members-deleted-before-start",
    ],
)
def test_rds_restore_state_respawns_one_container_per_cluster(
    monkeypatch, scenario,
):
    """Legacy volumes are reaped only after the adopted writer is ready."""
    import threading

    from ministack.core.responses import AccountRegionScopedDict, get_account_id, get_region
    from ministack.services import rds as m

    runs = []
    removed_containers = []
    removed_volumes = []
    readiness_credentials = []
    rotations = []
    grants = []
    replication_configs = []
    forced_repair_removals = []
    remaining_legacy_names = set()
    legacy_owner_by_name = {}
    writer_legacy_container_name = [None]
    reader_legacy_container_name = [None]
    callback_action_done = [False]
    migration_pause_done = [False]
    migration_remove_started = threading.Event()
    release_migration_remove = threading.Event()
    database_ready = scenario != "not-ready"
    writer_removal_succeeds = scenario != "writer-removal-fails"
    reader_removal_succeeds = scenario != "reader-removal-fails"

    class FakeContainer:
        id = "restored-shared-container"
        attrs = {"NetworkSettings": {"Networks": {}}}
        status = "running"

        def reload(self):
            pass

    class FakeLegacyContainer:
        def __init__(self, name):
            self.name = name
            self.labels = {
                "ministack": "rds",
                "db_id": legacy_owner_by_name[name],
                "account_id": get_account_id(),
                "region": get_region(),
            }
            if (
                scenario == "ownership-mismatch"
                and name == reader_legacy_container_name[0]
            ):
                self.labels.pop("db_id")
                self.labels["cluster_id"] = "different-current-cluster"
            self.attrs = {"Config": {"Labels": self.labels}}

        def remove(self, force=False, v=False):
            assert force is True
            assert v is False
            if (
                scenario in (
                    "last-members-deleted-before-start",
                    "member-added-during-migration",
                )
                and not migration_pause_done[0]
            ):
                migration_pause_done[0] = True
                migration_remove_started.set()
                release_migration_remove.wait(timeout=2)
            if (
                self.name == writer_legacy_container_name[0]
                and not writer_removal_succeeds
            ):
                raise Exception("writer container remains running")
            if (
                self.name == reader_legacy_container_name[0]
                and not reader_removal_succeeds
            ):
                raise Exception("reader container remains running")
            if scenario == "ownership-mismatch" and self.name == (
                reader_legacy_container_name[0]
            ):
                raise AssertionError("unowned current container must not be removed")
            removed_containers.append(self.name)
            remaining_legacy_names.discard(self.name)

    class FakeContainers:
        def get(self, identifier):
            if identifier in remaining_legacy_names:
                return FakeLegacyContainer(identifier)
            raise Exception("not found")

        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer()

    class FakeVolume:
        def __init__(self, name):
            self.name = name

        def remove(self):
            removed_volumes.append(self.name)

    class FakeVolumes:
        def get(self, name):
            return FakeVolume(name)

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()
            self.volumes = FakeVolumes()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    def _wait_for_database_ready(
        _host, _port, _engine, user, password, db_name, *_args,
    ):
        readiness_credentials.append((user, password, db_name))
        if (
            scenario == "member-added-during-readiness"
            and not callback_action_done[0]
        ):
            callback_action_done[0] = True
            m._create_db_instance({
                "DBInstanceIdentifier": "restored-late-reader",
                "DBClusterIdentifier": "restored-shared-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-mysql",
            })
        elif (
            scenario == "last-member-deleted-during-readiness"
            and not callback_action_done[0]
        ):
            callback_action_done[0] = True
            for db_id in ("restored-reader", "restored-writer"):
                del m._instances[db_id]
                m._unregister_instance_from_clusters(db_id)
            restored_cluster = m._clusters["restored-shared-cluster"]
            m._stop_cluster_shared_container(
                "restored-shared-cluster", restored_cluster,
            )
        return database_ready

    def _rotate(_cluster, old_password, new_password):
        rotations.append((old_password, new_password))
        return True

    def _grant(_host, _port, user, password, db_id, _engine=""):
        grants.append((user, password, db_id))

    def _configure_replication(db_id, cluster):
        replication_configs.append(
            (
                db_id,
                cluster.get("_shared_container_epoch"),
                cluster.get("_shared_container_ready"),
                cluster.get("_mysql_replication_reset_pending"),
            )
        )

    monkeypatch.setattr(m, "_wait_for_database_ready", _wait_for_database_ready)
    monkeypatch.setattr(m, "_rotate_real_password", _rotate)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", _grant)
    monkeypatch.setattr(
        m,
        "_configure_or_defer_mysql_replication",
        _configure_replication,
    )
    if scenario.startswith("repair-"):
        monkeypatch.setattr(
            m,
            "_mysql_writer_fence_active",
            lambda _cluster: scenario == "repair-required",
        )
    if scenario == "repair-unfenced":
        monkeypatch.setattr(
            m, "_stop_cluster_shared_container", lambda *_args: False,
        )
        monkeypatch.setattr(
            m,
            "_force_remove_cluster_compute_preserving_volume",
            lambda cluster_id, _cluster: forced_repair_removals.append(cluster_id)
            or True,
        )
    if scenario.startswith("global-secondary"):
        monkeypatch.setattr(m, "_mysql_replication_secondary", lambda _cluster: True)

    account_id = get_account_id()
    region = get_region()
    cluster_id = "restored-shared-cluster"
    legacy_container_names = {
        m._legacy_scoped_rds_docker_name(
            db_id, account_id, region,
        )
        for db_id in ("restored-writer", "restored-reader")
    }
    remaining_legacy_names.update(legacy_container_names)
    legacy_owner_by_name.update({
        m._legacy_scoped_rds_docker_name(db_id, account_id, region): db_id
        for db_id in ("restored-writer", "restored-reader")
    })
    writer_legacy_container_name[0] = m._legacy_scoped_rds_docker_name(
        "restored-writer", account_id, region,
    )
    reader_legacy_container_name[0] = m._legacy_scoped_rds_docker_name(
        "restored-reader", account_id, region,
    )
    clusters = AccountRegionScopedDict()
    cluster_record = {
        "DBClusterIdentifier": cluster_id,
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "MasterUsername": "cluster-admin",
        "_MasterUserPassword": "cluster-password",
        "DatabaseName": "cluster-db",
        "Port": 3306,
        "HostedZoneId": "Z2R2ITUGPM61AM",
        "DBClusterMembers": [
            {"DBInstanceIdentifier": "restored-writer", "IsClusterWriter": True},
            {"DBInstanceIdentifier": "restored-reader", "IsClusterWriter": False},
        ],
        "_shared_container_id": "stale-container-id",
        "_shared_host_port": 16010,
        "_shared_endpoint": {
            "Address": "localhost",
            "Port": 16010,
            "HostedZoneId": "Z2R2ITUGPM61AM",
        },
    }
    if scenario == "pending-password-rotation":
        cluster_record["_MasterUserPassword"] = "rotated-password"
        cluster_record["_pending_master_password_rotation"] = {
            "old_password": "writer-password",
            "new_password": "rotated-password",
        }
    elif scenario.startswith("global-secondary"):
        cluster_record["_mysql_replication_source_arn"] = (
            "arn:aws:rds:us-east-1:111111111111:cluster:global-primary"
        )
        cluster_record["_mysql_gtid_initialized_at_creation"] = True
        if scenario == "global-secondary":
            cluster_record["_mysql_control_user_ready"] = True
    elif scenario.startswith("repair-"):
        cluster_record.update({
            "DBClusterArn": (
                "arn:aws:rds:us-east-1:111111111111:cluster:"
                "restored-shared-cluster"
            ),
            "GlobalClusterIdentifier": "repair-global",
            "_mysql_gtid_initialized_at_creation": True,
        })
    clusters.set_scoped(account_id, region, cluster_id, cluster_record)
    instances = AccountRegionScopedDict()
    for db_id in ("restored-writer", "restored-reader"):
        instances.set_scoped(account_id, region, db_id, {
            "DBInstanceIdentifier": db_id,
            "DBClusterIdentifier": cluster_id,
            "Engine": "aurora-mysql",
            "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
            "MasterUsername": (
                "writer-admin" if db_id == "restored-writer" else "reader-admin"
            ),
            "_MasterUserPassword": (
                "writer-password" if db_id == "restored-writer" else "reader-password"
            ),
            "DBName": "writer-db" if db_id == "restored-writer" else "reader-db",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 16010},
            "_docker_container_id": "stale-container-id",
            "_docker_volume_name": f"legacy-{db_id}-volume",
        })

    m._instances.clear()
    m._clusters.clear()
    try:
        global_clusters = {}
        if scenario.startswith("repair-"):
            global_clusters = {
                "repair-global": {
                    "GlobalClusterIdentifier": "repair-global",
                    "GlobalClusterMembers": [{
                        "DBClusterArn": cluster_record["DBClusterArn"],
                        "IsWriter": True,
                    }],
                    m._MYSQL_GLOBAL_SWITCHOVER_STATE: {
                        "state": "repair_required",
                    },
                },
            }

        # Track the background provisioning threads restore_state starts so the
        # assertions below can join them: the runner marks members available
        # before it reaps the superseded legacy volumes, so a status-only wait
        # can observe "settled" while the reap has not run yet (#1629).
        started_threads = []
        _RealThread = threading.Thread

        class TrackedThread(_RealThread):
            def start(self):
                started_threads.append(self)
                super().start()

        monkeypatch.setattr(m.threading, "Thread", TrackedThread)

        m.load_persisted_state({
            "instances": instances,
            "clusters": clusters,
            "subnet_groups": {},
            "param_groups": {},
            "snapshots": {},
            "db_cluster_param_groups": {},
            "db_cluster_snapshots": {},
            "option_groups": {},
            "global_clusters": global_clusters,
            "tags": {},
            "port_counter": 16010,
        })

        if scenario == "last-members-deleted-before-start":
            assert migration_remove_started.wait(timeout=1)
            for db_id in ("restored-reader", "restored-writer"):
                del m._instances[db_id]
                m._unregister_instance_from_clusters(db_id)
            restored_cluster = m._clusters[cluster_id]
            m._stop_cluster_shared_container(
                cluster_id,
                restored_cluster,
            )
            release_migration_remove.set()
        elif scenario == "member-added-during-migration":
            assert migration_remove_started.wait(timeout=1)
            restored_cluster = m._clusters[cluster_id]
            assert restored_cluster["_shared_legacy_migration_in_progress"] is True
            response = m._create_db_instance({
                "DBInstanceIdentifier": "racing-migration-member",
                "DBClusterIdentifier": cluster_id,
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-mysql",
            })
            assert response[0] == 400
            assert "racing-migration-member" not in m._instances
            assert runs == []
            release_migration_remove.set()

        # restore_state provisions on a background thread, so everything below
        # depends on that thread having finished. The wait used to be a bare 2 s
        # budget that fell through silently when it expired, and the test then
        # failed on whichever later assertion happened to notice — an empty
        # `removed_volumes` diff, with no hint that the cause was a timeout. It
        # now waits long enough for a loaded CI runner and says so when it gives
        # up, so a slow box reads as slow rather than as a behaviour change.
        deadline = time.time() + 20
        settled = False
        while time.time() < deadline:
            if scenario in (
                "last-member-deleted-during-readiness",
                "last-members-deleted-before-start",
            ):
                if m._clusters.get(cluster_id, {}).get("DBClusterMembers") == []:
                    settled = True
                    break
                time.sleep(0.01)
                continue
            statuses = {
                m._instances.get(db_id, {}).get("DBInstanceStatus")
                for db_id in ("restored-writer", "restored-reader")
            }
            if statuses <= {"available", "failed"}:
                settled = True
                break
            time.sleep(0.01)
        assert settled, (
            f"{scenario}: restore did not settle within 20s — the background "
            f"provisioning thread is still running, so the assertions below "
            f"would report a timeout as a behaviour change"
        )

        # "Settled" means the members' statuses landed; the legacy-volume reap
        # runs after that write, in the same runner thread. Join the threads so
        # the assertions observe the runner's full effect, not a snapshot taken
        # inside its final window (#1629).
        for thread in started_threads:
            thread.join(timeout=10)
        assert not any(t.is_alive() for t in started_threads), (
            f"{scenario}: restore_state background threads still running "
            f"after the settle wait"
        )

        if not writer_removal_succeeds or not reader_removal_succeeds or (
            scenario == "ownership-mismatch"
        ):
            assert runs == []
            assert readiness_credentials == []
            expected_remaining_name = (
                writer_legacy_container_name[0]
                if not writer_removal_succeeds
                else reader_legacy_container_name[0]
            )
            assert expected_remaining_name in remaining_legacy_names
            assert removed_volumes == []
            restored_cluster = m._clusters.get(cluster_id)
            assert restored_cluster[
                "_shared_legacy_migration_blocked"
            ] is True
            m._create_db_instance({
                "DBInstanceIdentifier": "blocked-migration-member",
                "DBClusterIdentifier": cluster_id,
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-mysql",
            })
            assert "blocked-migration-member" not in m._instances
            assert runs == []
            assert all(
                m._instances.get(db_id)["DBInstanceStatus"] == "failed"
                for db_id in ("restored-writer", "restored-reader")
            )
            return

        if scenario == "last-members-deleted-before-start":
            restored_cluster = m._clusters.get(cluster_id)
            assert runs == []
            assert readiness_credentials == []
            assert restored_cluster["DBClusterMembers"] == []
            assert restored_cluster["_shared_container_ready"] is False
            assert restored_cluster["_shared_container_epoch"] > 0
            assert rotations == []
            assert grants == []
            assert removed_volumes == []
            return

        if scenario == "last-member-deleted-during-readiness":
            restored_cluster = m._clusters.get(cluster_id)
            assert restored_cluster["DBClusterMembers"] == []
            assert restored_cluster["_shared_container_ready"] is False
            assert restored_cluster["_shared_container_epoch"] > 1
            assert rotations == []
            assert grants == []
            assert removed_volumes == []
            return

        if scenario.startswith("repair-"):
            restored_cluster = m._clusters.get(cluster_id)
            assert {"--read-only=ON", "--super-read-only=ON"} <= set(
                runs[0]["command"],
            )
            assert restored_cluster["_shared_container_ready"] is False
            assert all(
                m._instances.get(db_id)["DBInstanceStatus"] == "failed"
                for db_id in ("restored-writer", "restored-reader")
            )
            assert replication_configs == []
            assert removed_volumes == []
            assert forced_repair_removals == (
                [cluster_id] if scenario == "repair-unfenced" else []
            )
            return

        assert len(runs) == 1
        assert runs[0]["name"] == m._rds_cluster_docker_name(cluster_id)
        if scenario.startswith("global-secondary"):
            assert "MYSQL_USER" not in runs[0]["environment"]
            assert "MYSQL_PASSWORD" not in runs[0]["environment"]
            assert "MYSQL_DATABASE" not in runs[0]["environment"]
        else:
            assert runs[0]["environment"]["MYSQL_USER"] == "writer-admin"
        expected_password = (
            "rotated-password"
            if scenario == "pending-password-rotation"
            else "writer-password"
        )
        assert runs[0]["environment"]["MYSQL_ROOT_PASSWORD"] == expected_password
        if not scenario.startswith("global-secondary"):
            assert runs[0]["environment"]["MYSQL_DATABASE"] == "writer-db"
        assert readiness_credentials == [
            (
                (
                    m._MYSQL_CONTROL_USER
                    if scenario == "global-secondary"
                    else "root"
                    if scenario == "global-secondary-before-control-user"
                    else "writer-admin"
                ),
                (
                    m._MYSQL_CONTROL_PASSWORD
                    if scenario == "global-secondary"
                    else "writer-password"
                ),
                (
                    None
                    if scenario.startswith("global-secondary")
                    else "writer-db"
                ),
            ),
        ]
        assert runs[0]["volumes"] == {
            "legacy-restored-writer-volume": {
                "bind": "/var/lib/mysql",
                "mode": "rw",
            },
        }
        assert set(removed_containers) == legacy_container_names
        assert removed_volumes == (
            ["legacy-restored-reader-volume"] if database_ready else []
        )
        restored_cluster = m._clusters.get(cluster_id)
        assert restored_cluster["_shared_container_id"] == "restored-shared-container"
        assert restored_cluster["_shared_volume_name"] == "legacy-restored-writer-volume"
        assert restored_cluster["MasterUsername"] == "writer-admin"
        assert restored_cluster["_MasterUserPassword"] == expected_password
        assert restored_cluster["DatabaseName"] == "writer-db"
        assert restored_cluster["_shared_container_ready"] is database_ready
        assert restored_cluster["Endpoint"] == restored_cluster["ReaderEndpoint"]
        assert rotations == (
            [("writer-password", "rotated-password")]
            if scenario == "pending-password-rotation"
            else []
        )
        assert grants == (
            [("writer-admin", expected_password, cluster_id)]
            if database_ready and not scenario.startswith("global-secondary")
            else []
        )
        assert replication_configs == (
            [
                (
                    cluster_id,
                    restored_cluster["_shared_container_epoch"],
                    True,
                    (
                        True
                        if scenario.startswith("global-secondary")
                        else None
                    ),
                )
            ]
            if database_ready
            else []
        )
        for db_id in ("restored-writer", "restored-reader"):
            instance = m._instances.get(db_id)
            assert instance["MasterUsername"] == "writer-admin"
            assert instance["_MasterUserPassword"] == expected_password
            assert instance["DBName"] == "writer-db"
            assert instance["_docker_container_id"] == "restored-shared-container"
            assert instance["_shared_cluster_id"] == cluster_id
            assert instance["Endpoint"] == restored_cluster["_shared_endpoint"]
            assert instance["DBInstanceStatus"] == (
                "available" if database_ready else "failed"
            )
        if scenario == "member-added-during-readiness":
            late_member = m._instances.get("restored-late-reader")
            assert late_member["DBInstanceStatus"] == "available"
            assert late_member["_docker_container_id"] == (
                "restored-shared-container"
            )
            assert restored_cluster["Status"] == "available"
    finally:
        m._instances.clear()
        m._clusters.clear()


@pytest.mark.parametrize("cleanup_action", ["delete", "delete-arn", "reset"])
def test_rds_restored_empty_cluster_cleanup_recovers_container_by_name(
    monkeypatch, cleanup_action,
):
    from ministack.services import rds as m

    stopped = []
    removed_containers = []
    removed_volumes = []
    cluster_id = f"restored-empty-{cleanup_action}"
    container_name = m._rds_cluster_docker_name(cluster_id)
    volume_name = m._rds_cluster_docker_volume_name(cluster_id)

    class FakeContainer:
        def stop(self, timeout=5):
            stopped.append(timeout)

        def remove(self, v=False):
            removed_containers.append(v)

    class FakeContainers:
        def get(self, identifier):
            if identifier == container_name:
                return FakeContainer()
            raise Exception("not found")

    class FakeVolume:
        def remove(self):
            removed_volumes.append(volume_name)

    class FakeVolumes:
        def get(self, name):
            assert name == volume_name
            return FakeVolume()

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()
            self.volumes = FakeVolumes()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": cluster_id,
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        cluster = m._clusters.get(cluster_id)
        cluster.update({
            "_shared_container_id": "unrestorable-container-id",
            "_shared_endpoint": {
                "Address": "localhost",
                "Port": 16022,
                "HostedZoneId": "Z2R2ITUGPM61AM",
            },
            "_shared_volume_name": volume_name,
            "_shared_container_ready": False,
        })
        persisted = m.get_state()
        m._clusters.clear()
        m.load_persisted_state(persisted)

        restored = m._clusters.get(cluster_id)
        assert restored["DBClusterMembers"] == []
        assert restored["_shared_container_id"] is None
        if cleanup_action in ("delete", "delete-arn"):
            cluster_identifier = (
                restored["DBClusterArn"]
                if cleanup_action == "delete-arn"
                else cluster_id
            )
            status, _, _ = m._delete_db_cluster({
                "DBClusterIdentifier": cluster_identifier,
                "SkipFinalSnapshot": "true",
            })
            assert status == 200
        else:
            m.reset()

        assert stopped == [5 if cleanup_action in ("delete", "delete-arn") else 2]
        assert removed_containers == [True]
        assert removed_volumes == [volume_name]
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_reset_removes_shared_container_once(monkeypatch):
    """Reset reaps cluster-owned containers and volumes once."""
    from ministack.services import rds as m

    stop_calls = []
    remove_calls = []
    removed_volumes = []

    class FakeContainer:
        def stop(self, timeout=2):
            stop_calls.append(timeout)

        def remove(self, v=False):
            remove_calls.append(v)

    class FakeContainers:
        def get(self, identifier):
            assert identifier == "shared-reset-container"
            return FakeContainer()

    class FakeVolume:
        def remove(self):
            removed_volumes.append("shared-reset-volume")

    class FakeVolumes:
        def get(self, name):
            assert name == "shared-reset-volume"
            return FakeVolume()

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()
            self.volumes = FakeVolumes()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    m._instances.clear()
    m._clusters.clear()
    try:
        m._clusters["reset-cluster"] = {
            "DBClusterIdentifier": "reset-cluster",
            "_shared_container_id": "shared-reset-container",
            "_shared_volume_name": "shared-reset-volume",
        }
        for db_id in ("reset-writer", "reset-reader"):
            m._instances[db_id] = {
                "DBInstanceIdentifier": db_id,
                "_docker_container_id": "shared-reset-container",
                "_shared_cluster_id": "reset-cluster",
            }

        m.reset()

        assert stop_calls == [2]
        assert remove_calls == [True]
        assert removed_volumes == ["shared-reset-volume"]
        assert not m._instances
        assert not m._clusters
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_reset_uses_each_clusters_account_and_region(monkeypatch):
    from ministack.services import rds as m

    foreign_account = "111122223333"
    foreign_region = "us-west-2"
    cluster_id = "foreign-empty-cluster"
    container_name = m._rds_cluster_docker_name(
        cluster_id, foreign_account, foreign_region,
    )
    volume_name = m._rds_cluster_docker_volume_name(
        cluster_id, foreign_account, foreign_region,
    )
    container_lookups = []
    volume_lookups = []
    stop_calls = []
    remove_calls = []

    class FakeContainer:
        def stop(self, timeout=2):
            stop_calls.append(timeout)

        def remove(self, v=False):
            remove_calls.append(v)

    class FakeContainers:
        def get(self, identifier):
            container_lookups.append(identifier)
            if identifier == container_name:
                return FakeContainer()
            raise Exception("not found")

    class FakeVolume:
        def remove(self):
            pass

    class FakeVolumes:
        def get(self, name):
            volume_lookups.append(name)
            if name == volume_name:
                return FakeVolume()
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()
            self.volumes = FakeVolumes()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    m._instances.clear()
    m._clusters.clear()
    try:
        m._clusters.set_scoped(
            foreign_account,
            foreign_region,
            cluster_id,
            {
                "DBClusterIdentifier": cluster_id,
                "DBClusterMembers": [],
                "_shared_container_id": None,
                "_shared_endpoint": {
                    "Address": "localhost",
                    "Port": 16040,
                },
                "_shared_volume_name": None,
            },
        )

        m.reset()

        assert container_lookups == [container_name]
        assert volume_lookups == [volume_name]
        assert stop_calls == [2]
        assert remove_calls == [True]
        assert not m._clusters.has_any()
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_host_port_probe_rejects_loopback_listener():
    """A loopback listener must not be mistaken for a reusable Docker port."""
    import socket

    from ministack.services import rds as m

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    try:
        assert not m._is_host_port_free(listener.getsockname()[1])
    finally:
        listener.close()


def test_rds_container_names_separate_instances_from_clusters():
    from ministack.services import rds as m

    assert m._rds_docker_name("cluster-orders") != m._rds_cluster_docker_name(
        "orders",
    )
    assert "-instance-cluster-orders" in m._rds_docker_name("cluster-orders")
    assert "-cluster-orders" in m._rds_cluster_docker_name("orders")


def test_rds_cluster_volume_name_cannot_match_legacy_instance():
    from ministack.services import rds as m

    assert m._rds_cluster_docker_volume_name(
        "orders",
    ) != m._legacy_scoped_rds_docker_volume_name("cluster-orders")
    assert "ministack-rds-cluster-" in m._rds_cluster_docker_volume_name(
        "orders",
    )


def test_rds_restore_migrates_legacy_instance_name_before_cluster_claims_it(
    monkeypatch,
):
    from ministack.core.responses import AccountRegionScopedDict, get_account_id, get_region
    from ministack.services import rds as m

    account_id = get_account_id()
    region = get_region()
    cluster_id = "orders"
    standalone_id = "cluster-orders"
    collision_name = m._legacy_scoped_rds_docker_name(
        standalone_id, account_id, region,
    )
    assert collision_name == m._rds_cluster_docker_name(
        cluster_id, account_id, region,
    )
    containers = {}
    removed = []
    runs = []

    class FakeContainer:
        def __init__(self, name, container_id, labels=None):
            self.name = name
            self.id = container_id
            self.labels = labels or {}
            self.attrs = {
                "Config": {"Labels": self.labels},
                "NetworkSettings": {"Networks": {}},
            }

        def reload(self):
            pass

        def remove(self, force=False, v=False):
            removed.append((self.name, self.id, force, v))
            containers.pop(self.name, None)
            containers.pop(self.id, None)

    legacy = FakeContainer(
        collision_name,
        "legacy-standalone-container",
        labels={
            "ministack": "rds",
            "db_id": standalone_id,
            "account_id": account_id,
            "region": region,
        },
    )
    containers[legacy.name] = legacy
    containers[legacy.id] = legacy

    class FakeContainers:
        def get(self, identifier):
            if identifier not in containers:
                raise Exception("not found")
            return containers[identifier]

        def run(self, **kwargs):
            container = FakeContainer(
                kwargs["name"], f"new-container-{len(runs)}",
            )
            runs.append(kwargs)
            containers[container.name] = container
            containers[container.id] = container
            return container

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    class ImmediateThread:
        def __init__(self, target, args=(), **_kwargs):
            self.target = target
            self.args = args

        def start(self):
            self.target(*self.args)

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m.threading, "Thread", ImmediateThread)

    clusters = AccountRegionScopedDict()
    clusters.set_scoped(account_id, region, cluster_id, {
        "DBClusterIdentifier": cluster_id,
        "DBClusterArn": f"arn:aws:rds:{region}:{account_id}:cluster:{cluster_id}",
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "MasterUsername": "admin",
        "_MasterUserPassword": "password123",
        "DatabaseName": "mydb",
        "Port": 3306,
        "DBClusterMembers": [
            {"DBInstanceIdentifier": "orders-writer", "IsClusterWriter": True},
        ],
    })
    instances = AccountRegionScopedDict()
    for db_id, parent_id in (
        ("orders-writer", cluster_id),
        (standalone_id, ""),
    ):
        instances.set_scoped(account_id, region, db_id, {
            "DBInstanceIdentifier": db_id,
            "DBClusterIdentifier": parent_id,
            "DBInstanceArn": f"arn:aws:rds:{region}:{account_id}:db:{db_id}",
            "Engine": "aurora-mysql" if parent_id else "mysql",
            "EngineVersion": "8.0",
            "MasterUsername": "admin",
            "_MasterUserPassword": "password123",
            "DBName": "mydb",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 16030},
        })

    m._instances.clear()
    m._clusters.clear()
    try:
        m.load_persisted_state({
            "instances": instances,
            "clusters": clusters,
            "subnet_groups": {},
            "param_groups": {},
            "snapshots": {},
            "db_cluster_param_groups": {},
            "db_cluster_snapshots": {},
            "option_groups": {},
            "global_clusters": {},
            "tags": {},
            "port_counter": 16030,
        })

        assert removed == [
            (collision_name, "legacy-standalone-container", True, False),
        ]
        assert {run["name"] for run in runs} == {
            m._rds_cluster_docker_name(cluster_id),
            m._rds_docker_name(standalone_id),
        }
        assert containers[collision_name].id != "legacy-standalone-container"
        assert containers[collision_name].name == m._rds_cluster_docker_name(
            cluster_id,
        )
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_restore_state_removes_stale_container_before_respawn(monkeypatch):
    """If a container with the deterministic name already exists, restore
    must remove the stale one before re-creating, otherwise containers.run
    would fail with a name conflict.
    """
    from ministack.services import rds as m

    runs = []
    removed = []

    class FakeContainer:
        def __init__(self, name, container_id="cid-new"):
            self.id = container_id
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}

        def reload(self): pass
        def stop(self, timeout=2): pass
        def remove(self, **kwargs):
            removed.append(self.name)

    stale_name = m._legacy_scoped_rds_docker_name("stale-db")
    stale = FakeContainer(name=stale_name, container_id="cid-stale")

    class FakeContainers:
        def get(self, name):
            # First call returns the stale container; after .remove() is
            # called and `removed` is populated, subsequent .get()s for
            # the same name raise "not found" — mirrors real docker after
            # a successful force-remove.
            if name == stale_name and stale_name not in removed:
                return stale
            raise Exception("not found")

        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)

    persisted = {
        "instances": {"stale-db": {
            "DBInstanceIdentifier": "stale-db",
            "Engine": "postgres",
            "EngineVersion": "16.3",
            "MasterUsername": "admin",
            "_MasterUserPassword": "pw",
            "DBName": "db",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 15501, "HostedZoneId": "Z"},
        }},
        "clusters": {}, "subnet_groups": {}, "param_groups": {},
        "snapshots": {}, "db_cluster_param_groups": {},
        "db_cluster_snapshots": {}, "option_groups": {},
        "global_clusters": {}, "tags": {}, "port_counter": 15501,
    }

    m._instances.clear()
    m.load_persisted_state(persisted)

    deadline = time.time() + 5
    while time.time() < deadline and not runs:
        time.sleep(0.05)

    assert stale_name in removed, "stale container not removed"
    assert runs, "fresh container not spawned after removing stale one"
    assert runs[0]["name"] == m._rds_docker_name("stale-db")

    m._instances.clear()


def test_rds_restore_state_preserves_legacy_persistent_volume_name(monkeypatch):
    from ministack.services import rds as m

    runs = []
    removed = []

    class FakeContainer:
        def __init__(self, name):
            self.id = "cid-fake"
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}

        def reload(self): pass
        def stop(self, timeout=2): pass
        def remove(self, **kwargs):
            removed.append(self.name)

    class FakeContainers:
        def __init__(self, legacy_name):
            self.legacy_name = legacy_name

        def get(self, name):
            if name == self.legacy_name and name not in removed:
                return FakeContainer(name)
            raise Exception("not found")

        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self, legacy_name):
            self.containers = FakeContainers(legacy_name)

    monkeypatch.setattr(m, "RDS_PERSIST", True)
    db_id = "legacy-volume-db"
    legacy_container_name = m._legacy_rds_docker_name(db_id)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker(legacy_container_name))
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)

    persisted = {
        "instances": {db_id: {
            "DBInstanceIdentifier": db_id,
            "Engine": "postgres",
            "EngineVersion": "16.3",
            "MasterUsername": "admin",
            "_MasterUserPassword": "pw",
            "DBName": "db",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 15501, "HostedZoneId": "Z"},
        }},
        "clusters": {}, "subnet_groups": {}, "param_groups": {},
        "snapshots": {}, "db_cluster_param_groups": {},
        "db_cluster_snapshots": {}, "option_groups": {},
        "global_clusters": {}, "tags": {}, "port_counter": 15501,
    }

    m._instances.clear()
    m.load_persisted_state(persisted)

    deadline = time.time() + 5
    while time.time() < deadline and not runs:
        time.sleep(0.05)

    assert runs, "restore_state did not respawn the Docker container"
    assert legacy_container_name in removed
    assert runs[0]["volumes"] == {
        m._legacy_rds_docker_volume_name(db_id): {
            "bind": "/var/lib/postgresql/data",
            "mode": "rw",
        },
    }
    assert m._instances[db_id]["_docker_volume_name"] == m._legacy_rds_docker_volume_name(db_id)

    m._instances.clear()


def test_rds_respawn_does_not_bind_engine_port_on_host(monkeypatch):
    """Real AWS reports `Endpoint.Port` as the engine's standard port
    (5432 for postgres) regardless of the docker host port mapping.
    Respawn must NOT read `Endpoint.Port` as the host bind port — doing
    so makes every restart try to bind 0.0.0.0:5432 and collide.
    Regression for the bug doodaz reported on #692 after 1.3.48: the
    1.3.47 + 1.3.48 fixes covered restore-then-respawn but left this
    port-reuse bug live."""
    from ministack.services import rds as m

    runs = []

    class FakeContainer:
        def __init__(self, name):
            self.id = "cid-fake"
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}
        def reload(self): pass
        def stop(self, timeout=2): pass
        def remove(self, v=False): pass

    class FakeContainers:
        def get(self, name): raise Exception("not found")
        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)

    db_id = "port-collision-db"
    # Simulate state as persisted by a real run: Endpoint.Port has been
    # overwritten to the container port (5432 for postgres) to match AWS.
    persisted_state = {
        "instances": {db_id: {
            "DBInstanceIdentifier": db_id,
            "Engine": "postgres",
            "EngineVersion": "16.3",
            "MasterUsername": "admin",
            "_MasterUserPassword": "password123",
            "DBName": "mydb",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 5432, "HostedZoneId": "Z"},
        }},
        "clusters": {}, "subnet_groups": {}, "param_groups": {},
        "snapshots": {}, "db_cluster_param_groups": {},
        "db_cluster_snapshots": {}, "option_groups": {},
        "global_clusters": {}, "tags": {}, "port_counter": 15500,
    }

    m._instances.clear()
    m.load_persisted_state(persisted_state)

    deadline = time.time() + 5
    while time.time() < deadline and not runs:
        time.sleep(0.05)

    assert runs, "restore_state did not respawn the Docker container"
    port_mapping = runs[0]["ports"]
    # ports == {"5432/tcp": host_port} — host_port must NOT be 5432.
    assert port_mapping == {"5432/tcp": runs[0]["ports"]["5432/tcp"]}, port_mapping
    host_port = port_mapping["5432/tcp"]
    assert host_port != 5432, (
        f"respawn tried to bind container port 5432 to host port 5432 — "
        f"will collide with anything else listening on 5432. "
        f"ports={port_mapping}"
    )
    assert host_port >= 15432, (
        f"respawn host port {host_port} not in MiniStack's allocated range "
        f"(>=15432) — looks like Endpoint.Port leaked through again."
    )

    # The instance must now carry _HostPort so subsequent respawns reuse
    # the same host port instead of allocating a new one each time.
    restored = m._instances.get(db_id)
    assert restored.get("_HostPort") == host_port, (
        "respawn did not persist _HostPort on the instance — next restart "
        "will pick a different port and break clients with cached connection strings."
    )

    m._instances.clear()


def test_rds_next_port_skips_busy_ports(monkeypatch):
    """`_next_port` must probe each candidate and skip ports already
    bound on the host. Without this, a counter-only allocator hands out
    a port that `docker run` will immediately fail to bind."""
    from ministack.services import rds as m

    busy_ports = {15432, 15433, 15434}
    monkeypatch.setattr(m, "_is_host_port_free", lambda p: p not in busy_ports)
    monkeypatch.setattr(m, "_port_counter", [15432])

    port = m._next_port()
    assert port == 15435, (
        f"_next_port returned {port} but ports 15432-15434 were busy — "
        f"it must skip taken ports, not blindly hand them out."
    )


def test_rds_respawn_falls_back_when_persisted_host_port_taken(monkeypatch):
    """If `_HostPort` from persisted state is taken by another process
    on the host, respawn must fall back to a fresh free port instead
    of trying to bind a port we know is unavailable."""
    from ministack.services import rds as m

    runs = []

    class FakeContainer:
        def __init__(self, name):
            self.id = "cid-fake"
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}
        def reload(self): pass
        def stop(self, timeout=2): pass
        def remove(self, **kwargs): pass

    class FakeContainers:
        def get(self, name): raise Exception("not found")
        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self): self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)
    # Persisted port 15500 is "taken"; anything else is free.
    monkeypatch.setattr(m, "_is_host_port_free", lambda p: p != 15500)
    monkeypatch.setattr(m, "_port_counter", [15600])

    db_id = "fallback-db"
    persisted_state = {
        "instances": {db_id: {
            "DBInstanceIdentifier": db_id,
            "Engine": "postgres",
            "EngineVersion": "16.3",
            "MasterUsername": "admin",
            "_MasterUserPassword": "p",
            "DBName": "mydb",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 5432, "HostedZoneId": "Z"},
            "_HostPort": 15500,
        }},
        "clusters": {}, "subnet_groups": {}, "param_groups": {},
        "snapshots": {}, "db_cluster_param_groups": {},
        "db_cluster_snapshots": {}, "option_groups": {},
        "global_clusters": {}, "tags": {}, "port_counter": 15600,
    }

    m._instances.clear()
    m.load_persisted_state(persisted_state)

    deadline = time.time() + 5
    while time.time() < deadline and not runs:
        time.sleep(0.05)

    assert runs, "respawn never happened"
    host_port = runs[0]["ports"]["5432/tcp"]
    assert host_port != 15500, (
        f"respawn used stored _HostPort=15500 despite it being busy — "
        f"will fail at docker bind. Got host_port={host_port}."
    )
    assert m._instances[db_id]["_HostPort"] == host_port, (
        "fallback port not persisted on instance — next restart will "
        "try the same busy port again."
    )

    m._instances.clear()


def test_rds_respawn_force_removes_stale_created_container(monkeypatch):
    """Doodaz observed a half-spawned `Created`-status container with
    the deterministic name blocking respawn. Plain `.remove()` doesn't
    handle running/created containers; respawn must use `force=True`."""
    from ministack.services import rds as m

    remove_calls = []

    class FakeStaleContainer:
        def remove(self, **kwargs):
            remove_calls.append(kwargs)
            if not kwargs.get("force"):
                raise Exception("cannot remove non-stopped container without force")

    class FakeContainer:
        def __init__(self, name):
            self.id = "cid-fake"
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}
        def reload(self): pass
        def stop(self, timeout=2): pass
        def remove(self, **kwargs): pass

    name_present = {"yes": True}

    class FakeContainers:
        def get(self, name):
            if name_present["yes"]:
                name_present["yes"] = False  # second .get() (verification) returns "not found"
                return FakeStaleContainer()
            raise Exception("not found")
        def run(self, **kwargs):
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self): self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda c: None)
    monkeypatch.setattr(m, "_is_host_port_free", lambda p: True)
    monkeypatch.setattr(m, "_port_counter", [15700])

    db_id = "stale-created-db"
    persisted_state = {
        "instances": {db_id: {
            "DBInstanceIdentifier": db_id,
            "Engine": "postgres",
            "EngineVersion": "16.3",
            "MasterUsername": "admin",
            "_MasterUserPassword": "p",
            "DBName": "mydb",
            "DBInstanceStatus": "available",
            "Endpoint": {"Address": "localhost", "Port": 5432, "HostedZoneId": "Z"},
        }},
        "clusters": {}, "subnet_groups": {}, "param_groups": {},
        "snapshots": {}, "db_cluster_param_groups": {},
        "db_cluster_snapshots": {}, "option_groups": {},
        "global_clusters": {}, "tags": {}, "port_counter": 15700,
    }

    m._instances.clear()
    m.load_persisted_state(persisted_state)

    deadline = time.time() + 5
    while time.time() < deadline and m._instances.get(db_id, {}).get("DBInstanceStatus") not in ("available", "failed"):
        time.sleep(0.05)

    assert remove_calls, "respawn did not attempt to remove stale container"
    assert any(c.get("force") for c in remove_calls), (
        f"respawn called .remove() without force=True (calls={remove_calls}) — "
        f"will fail on Created/Running containers like the one doodaz hit."
    )

    m._instances.clear()


# ========== from test_rds_lambda_network.py ==========
# RDS+Lambda network reachability via DOCKER_NETWORK auto-detect.
import io
import json
import os
import time
import zipfile

import pytest

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"


def _make_zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()


def _make_zip_js(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.js", code)
    return buf.getvalue()


def _wait_for_rds(rds_client, db_id, timeout=120):
    """Poll DescribeDBInstances until the instance is available."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = rds_client.describe_db_instances(DBInstanceIdentifier=db_id)
        inst = resp["DBInstances"][0]
        if inst["DBInstanceStatus"] == "available":
            return inst
        time.sleep(2)
    raise TimeoutError(f"RDS instance {db_id} not available after {timeout}s")


@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- skipping network connectivity test",
)
@pytest.mark.data_plane
def test_rds_lambda_network_connectivity(rds, lam):
    """Prove that Lambda containers can TCP-connect to an RDS container."""
    db_id = "net-test-pg"
    fn_py = "rds-net-test-py"
    fn_js = "rds-net-test-js"

    # 1. Create RDS Postgres instance
    rds.create_db_instance(
        DBInstanceIdentifier=db_id,
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )

    try:
        inst = _wait_for_rds(rds, db_id)
        endpoint = inst["Endpoint"]
        host = endpoint["Address"]
        port = int(endpoint["Port"])

        # 2. Endpoint.Address must NOT be localhost when DOCKER_NETWORK is set
        assert host != "localhost", (
            "Expected container IP, got 'localhost' — DOCKER_NETWORK not working"
        )

        # 3. Wait for the Postgres container to accept connections
        import socket
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                with socket.create_connection((host, port), timeout=2):
                    break
            except OSError:
                time.sleep(1)
        else:
            pytest.fail(f"RDS container at {host}:{port} not reachable after 60s")

        # 4. Python Lambda — TCP connect to RDS endpoint
        py_code = f"""\
import socket, json
def handler(event, context):
    try:
        s = socket.create_connection(("{host}", {port}), timeout=5)
        s.close()
        return {{"connected": True}}
    except Exception as e:
        return {{"connected": False, "error": str(e)}}
"""
        lam.create_function(
            FunctionName=fn_py,
            Runtime="python3.12",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip(py_code)},
            Timeout=15,
        )

        resp = lam.invoke(FunctionName=fn_py, Payload=json.dumps({}))
        result = json.loads(resp["Payload"].read())
        assert result.get("connected") is True, f"Python Lambda failed: {result}"

        # 5. JS Lambda — TCP connect to RDS endpoint
        js_code = f"""\
const net = require("net");
exports.handler = async (event) => {{
    return new Promise((resolve) => {{
        const sock = new net.Socket();
        sock.setTimeout(5000);
        sock.connect({port}, "{host}", () => {{
            sock.destroy();
            resolve({{ connected: true }});
        }});
        sock.on("error", (err) => {{
            sock.destroy();
            resolve({{ connected: false, error: err.message }});
        }});
        sock.on("timeout", () => {{
            sock.destroy();
            resolve({{ connected: false, error: "timeout" }});
        }});
    }});
}};
"""
        lam.create_function(
            FunctionName=fn_js,
            Runtime="nodejs20.x",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip_js(js_code)},
            Timeout=15,
        )

        resp = lam.invoke(FunctionName=fn_js, Payload=json.dumps({}))
        result = json.loads(resp["Payload"].read())
        assert result.get("connected") is True, f"JS Lambda failed: {result}"

    finally:
        # 6. Cleanup
        for fn in (fn_py, fn_js):
            try:
                lam.delete_function(FunctionName=fn)
            except Exception:
                pass
        try:
            rds.delete_db_instance(
                DBInstanceIdentifier=db_id, SkipFinalSnapshot=True
            )
        except Exception:
            pass


# ===========================================================================
# Region scoping, ARN adoption, password rotation, and live Aurora shared-
# storage. Folded from test_rds_{regions,arn_adoption,password_rotation,
# aurora_cluster_integration}.py. The 3 tests that were duplicated across
# regions+arn_adoption keep the arn_adoption (superset) versions; aurora
# tests carry a per-test DOCKER_NETWORK skip (was a module-level pytestmark).
# ===========================================================================


def _regional_rds(region, access_key_id="test"):
    return boto3.client(
        "rds",
        endpoint_url=ENDPOINT,
        aws_access_key_id=access_key_id,
        aws_secret_access_key="test",
        region_name=region,
        config=Config(region_name=region, retries={"mode": "standard"}),
    )


def _delete_cluster(client, cluster_id):
    try:
        client.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)
    except ClientError:
        pass


def _delete_instance(client, instance_id):
    try:
        client.delete_db_instance(DBInstanceIdentifier=instance_id, SkipFinalSnapshot=True)
    except ClientError:
        pass


def _remove_global_member(client, global_id, cluster_id):
    try:
        if not cluster_id.startswith("arn:"):
            cluster_id = client.describe_db_clusters(
                DBClusterIdentifier=cluster_id)["DBClusters"][0]["DBClusterArn"]
        client.remove_from_global_cluster(
            GlobalClusterIdentifier=global_id,
            DbClusterIdentifier=cluster_id,
        )
    except ClientError:
        pass


def _delete_global_cluster(client, global_id):
    try:
        client.modify_global_cluster(
            GlobalClusterIdentifier=global_id,
            DeletionProtection=False,
        )
    except ClientError:
        pass
    try:
        client.delete_global_cluster(GlobalClusterIdentifier=global_id)
    except ClientError:
        pass


def _cleanup_two_member_global(east, global_id, primary_arn=None, secondary_arn=None):
    for _attempt in range(2):
        for cluster_arn in (secondary_arn, primary_arn):
            if cluster_arn:
                _remove_global_member(east, global_id, cluster_arn)
    _delete_global_cluster(east, global_id)


def test_rds_clusters_are_region_scoped():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    east_only = f"rds-east-only-{uuid.uuid4().hex[:8]}"
    shared = f"rds-shared-{uuid.uuid4().hex[:8]}"

    try:
        east.create_db_cluster(
            DBClusterIdentifier=east_only,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
        with pytest.raises(ClientError) as exc:
            west.describe_db_clusters(DBClusterIdentifier=east_only)
        assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"

        east.create_db_cluster(
            DBClusterIdentifier=shared,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
            DatabaseName="eastdb",
        )
        west.create_db_cluster(
            DBClusterIdentifier=shared,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
            DatabaseName="westdb",
        )

        east_cluster = east.describe_db_clusters(DBClusterIdentifier=shared)["DBClusters"][0]
        west_cluster = west.describe_db_clusters(DBClusterIdentifier=shared)["DBClusters"][0]
        assert east_cluster["DBClusterArn"] != west_cluster["DBClusterArn"]
        assert ":us-east-1:" in east_cluster["DBClusterArn"]
        assert ":us-west-2:" in west_cluster["DBClusterArn"]
        assert east_cluster["DatabaseName"] == "eastdb"
        assert west_cluster["DatabaseName"] == "westdb"
    finally:
        for client, cluster_id in (
            (east, east_only),
            (east, shared),
            (west, shared),
        ):
            _delete_cluster(client, cluster_id)


def test_rds_cluster_arn_lookup_rejects_foreign_account():
    account_a = _regional_rds("us-west-2", access_key_id="111111111111")
    account_b = _regional_rds("us-west-2", access_key_id="222222222222")
    cluster_id = f"rds-cross-account-{uuid.uuid4().hex[:8]}"

    try:
        cluster = account_a.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]

        same_account = account_a.describe_db_clusters(
            DBClusterIdentifier=cluster["DBClusterArn"],
        )["DBClusters"][0]
        assert same_account["DBClusterIdentifier"] == cluster_id

        with pytest.raises(ClientError) as exc:
            account_b.describe_db_clusters(DBClusterIdentifier=cluster["DBClusterArn"])
        assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"
    finally:
        _delete_cluster(account_a, cluster_id)


def test_rds_regional_cluster_apis_reject_foreign_region_arns():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    cluster_id = f"rds-foreign-region-{uuid.uuid4().hex[:8]}"
    instance_id = f"rds-foreign-region-{uuid.uuid4().hex[:8]}"
    global_id = f"global-foreign-region-{uuid.uuid4().hex[:8]}"

    try:
        cluster = west.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        cluster_arn = cluster["DBClusterArn"]

        same_region = west.describe_db_clusters(
            DBClusterIdentifier=cluster_arn,
        )["DBClusters"][0]
        assert same_region["DBClusterIdentifier"] == cluster_id

        with pytest.raises(ClientError) as exc:
            east.describe_db_clusters(DBClusterIdentifier=cluster_arn)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.modify_db_cluster(
                DBClusterIdentifier=cluster_arn,
                BackupRetentionPeriod=1,
                ApplyImmediately=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.delete_db_cluster(DBClusterIdentifier=cluster_arn, SkipFinalSnapshot=True)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.enable_http_endpoint(ResourceArn=cluster_arn)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundFault"

        with pytest.raises(ClientError) as exc:
            east.create_db_instance(
                DBInstanceIdentifier=instance_id,
                DBClusterIdentifier=cluster_arn,
                DBInstanceClass="db.t3.micro",
                Engine="aurora-mysql",
            )
        assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"

        with pytest.raises(ClientError) as exc:
            east.create_global_cluster(
                GlobalClusterIdentifier=global_id,
                SourceDBClusterIdentifier=cluster_arn,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            west.describe_db_instances(DBInstanceIdentifier=instance_id)
        assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"
    finally:
        _delete_global_cluster(east, global_id)
        _delete_instance(west, instance_id)
        _delete_cluster(west, cluster_id)


def test_rds_instances_are_region_scoped():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    shared = f"rds-inst-shared-{uuid.uuid4().hex[:8]}"

    try:
        east.create_db_instance(
            DBInstanceIdentifier=shared,
            DBInstanceClass="db.t3.micro",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password",
            AllocatedStorage=10,
        )
        west.create_db_instance(
            DBInstanceIdentifier=shared,
            DBInstanceClass="db.t3.small",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password",
            AllocatedStorage=20,
        )

        east_instance = east.describe_db_instances(DBInstanceIdentifier=shared)["DBInstances"][0]
        west_instance = west.describe_db_instances(DBInstanceIdentifier=shared)["DBInstances"][0]
        assert east_instance["DBInstanceArn"] != west_instance["DBInstanceArn"]
        assert ":us-east-1:" in east_instance["DBInstanceArn"]
        assert ":us-west-2:" in west_instance["DBInstanceArn"]
        assert east_instance["DBInstanceClass"] == "db.t3.micro"
        assert west_instance["DBInstanceClass"] == "db.t3.small"
    finally:
        _delete_instance(east, shared)
        _delete_instance(west, shared)


def test_rds_regional_instance_apis_reject_foreign_region_arns():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    instance_id = f"rds-inst-arn-{uuid.uuid4().hex[:8]}"
    snapshot_id = f"rds-inst-arn-snap-{uuid.uuid4().hex[:8]}"

    try:
        instance = west.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBInstanceClass="db.t3.micro",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password",
            AllocatedStorage=10,
        )["DBInstance"]
        instance_arn = instance["DBInstanceArn"]

        same_region = west.describe_db_instances(DBInstanceIdentifier=instance_arn)["DBInstances"][0]
        assert same_region["DBInstanceIdentifier"] == instance_id

        with pytest.raises(ClientError) as exc:
            east.describe_db_instances(DBInstanceIdentifier=instance_arn)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.modify_db_instance(
                DBInstanceIdentifier=instance_arn,
                DBInstanceClass="db.t3.small",
                ApplyImmediately=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.create_db_snapshot(
                DBSnapshotIdentifier=snapshot_id,
                DBInstanceIdentifier=instance_arn,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.delete_db_instance(DBInstanceIdentifier=instance_arn, SkipFinalSnapshot=True)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    finally:
        try:
            west.delete_db_instance(DBInstanceIdentifier=instance_id, SkipFinalSnapshot=True)
        except ClientError:
            pass


def test_rds_legacy_instance_restore_preserves_arn_region(monkeypatch):
    from ministack.core.responses import AccountScopedDict, get_region, set_request_region
    from ministack.services import rds

    class ImmediateThread:
        def __init__(self, target, args=(), daemon=None):
            self.target = target
            self.args = args

        def start(self):
            self.target(*self.args)

    original_region = get_region()
    instance_id = f"rds-restore-{uuid.uuid4().hex[:8]}"
    instance = {
        "DBInstanceIdentifier": instance_id,
        "DBInstanceArn": f"arn:aws:rds:us-west-2:000000000000:db:{instance_id}",
    }
    legacy = AccountScopedDict()
    legacy.set_scoped("000000000000", "us-east-1", instance_id, instance)

    monkeypatch.setattr(rds, "_get_docker", lambda: None)
    monkeypatch.setattr(rds.threading, "Thread", ImmediateThread)

    try:
        rds.reset()
        rds.load_persisted_state({"instances": legacy})

        assert rds._instances.get_scoped("000000000000", "us-east-1", instance_id) is None
        restored = rds._instances.get_scoped("000000000000", "us-west-2", instance_id)
        assert restored["DBInstanceArn"] == instance["DBInstanceArn"]
        assert restored["DBInstanceStatus"] == "available"
    finally:
        rds.reset()
        set_request_region(original_region)


def test_rds_docker_artifact_names_are_region_scoped():
    from ministack.core.responses import get_region, set_request_region
    from ministack.services import rds

    original_region = get_region()
    try:
        set_request_region("us-east-1")
        east_name = rds._rds_docker_name("shared-db")
        east_volume = rds._rds_docker_volume_name("shared-db")

        set_request_region("us-west-2")
        west_name = rds._rds_docker_name("shared-db")
        west_volume = rds._rds_docker_volume_name("shared-db")

        assert east_name != west_name
        assert east_volume != west_volume
        assert east_name.endswith("-shared-db")
        assert west_name.endswith("-shared-db")
    finally:
        set_request_region(original_region)


def test_create_db_cluster_first_global_member_is_writer():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    global_id = f"global-empty-{suffix}"
    cluster_id = f"global-first-{suffix}"

    try:
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            Engine="aurora-mysql",
        )
        cluster = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]

        global_cluster = east.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        members = {m["DBClusterArn"]: m for m in global_cluster["GlobalClusterMembers"]}
        assert members[cluster["DBClusterArn"]]["IsWriter"] is True
    finally:
        _remove_global_member(east, global_id, cluster_id)
        _delete_cluster(east, cluster_id)
        _delete_global_cluster(east, global_id)


def test_create_db_cluster_validates_global_cluster_identifier_and_engine():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    global_id = f"global-validate-{suffix}"
    global_arn_id = f"arn:aws:rds::000000000000:global-cluster:{global_id}"
    cluster_id = f"global-validate-member-{suffix}"

    try:
        global_cluster = east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            Engine="aurora-postgresql",
            EngineVersion="15.13",
        )["GlobalCluster"]

        with pytest.raises(ClientError) as exc:
            east.create_db_cluster(
                DBClusterIdentifier=f"{cluster_id}-arn",
                Engine="aurora-postgresql",
                GlobalClusterIdentifier=global_arn_id,
                MasterUsername="admin",
                MasterUserPassword="password123",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.create_db_cluster(
                DBClusterIdentifier=f"{cluster_id}-engine",
                Engine="aurora-mysql",
                GlobalClusterIdentifier=global_id,
                MasterUsername="admin",
                MasterUserPassword="password123",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.create_db_cluster(
                DBClusterIdentifier=f"{cluster_id}-version",
                Engine="aurora-postgresql",
                EngineVersion="14.20",
                GlobalClusterIdentifier=global_id,
                MasterUsername="admin",
                MasterUserPassword="password123",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        member = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        assert member["Engine"] == global_cluster["Engine"]
        assert member["EngineVersion"] == global_cluster["EngineVersion"]

        with pytest.raises(ClientError) as exc:
            east.create_db_cluster(
                DBClusterIdentifier=f"{cluster_id}-same-region",
                Engine="aurora-postgresql",
                GlobalClusterIdentifier=global_id,
                MasterUsername="admin",
                MasterUserPassword="password123",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    finally:
        _remove_global_member(east, global_id, cluster_id)
        _delete_cluster(east, cluster_id)
        _delete_global_cluster(east, global_id)


def test_aurora_global_metadata_spans_regions():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:8]
    primary_id = f"global-primary-{suffix}"
    secondary_id = f"global-secondary-{suffix}"
    global_id = f"global-metadata-{suffix}"

    try:
        primary = east.create_db_cluster(
            DBClusterIdentifier=primary_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            SourceDBClusterIdentifier=primary["DBClusterArn"],
            DeletionProtection=True,
        )

        primary_after_attach = east.describe_db_clusters(
            DBClusterIdentifier=primary_id,
        )["DBClusters"][0]
        assert primary_after_attach["GlobalClusterIdentifier"] == global_id

        west.create_db_cluster(
            DBClusterIdentifier=secondary_id,
            Engine="aurora-mysql",
            GlobalClusterIdentifier=global_id,
            KmsKeyId="alias/aws/rds",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
        secondary = west.describe_db_clusters(
            DBClusterIdentifier=secondary_id,
        )["DBClusters"][0]
        assert secondary["GlobalClusterIdentifier"] == global_id
        assert secondary["KmsKeyId"] == "alias/aws/rds"

        east_global = east.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        west_global = west.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        assert east_global == west_global
        assert east_global["DeletionProtection"] is True

        by_arn = {m["DBClusterArn"]: m for m in east_global["GlobalClusterMembers"]}
        assert set(by_arn) == {primary["DBClusterArn"], secondary["DBClusterArn"]}
        assert by_arn[primary["DBClusterArn"]]["IsWriter"] is True
        assert by_arn[secondary["DBClusterArn"]]["IsWriter"] is False
        assert by_arn[secondary["DBClusterArn"]]["SynchronizationStatus"] == "connected"
        assert by_arn[secondary["DBClusterArn"]]["GlobalWriteForwardingStatus"] == "disabled"

        with pytest.raises(ClientError) as exc:
            west.delete_db_cluster(DBClusterIdentifier=secondary_id, SkipFinalSnapshot=True)
        assert exc.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"

        east.modify_global_cluster(GlobalClusterIdentifier=global_id, DeletionProtection=False)
        east.modify_db_cluster(DBClusterIdentifier=primary_id, DeletionProtection=True)
        primary_modified = east.describe_db_clusters(
            DBClusterIdentifier=primary_id,
        )["DBClusters"][0]
        assert primary_modified["DeletionProtection"] is True
        east.modify_db_cluster(DBClusterIdentifier=primary_id, DeletionProtection=False)

        with pytest.raises(ClientError) as exc:
            east.delete_global_cluster(GlobalClusterIdentifier=global_id)
        assert exc.value.response["Error"]["Code"] == "InvalidGlobalClusterStateFault"

        with pytest.raises(ClientError) as exc:
            west.remove_from_global_cluster(
                GlobalClusterIdentifier=global_id,
                DbClusterIdentifier=primary["DBClusterArn"],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidGlobalClusterStateFault"

        east.remove_from_global_cluster(
            GlobalClusterIdentifier=global_id,
            DbClusterIdentifier=secondary["DBClusterArn"],
        )
        secondary_after_detach = west.describe_db_clusters(
            DBClusterIdentifier=secondary_id,
        )["DBClusters"][0]
        assert "GlobalClusterIdentifier" not in secondary_after_detach
        remaining = east.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]["GlobalClusterMembers"]
        assert len(remaining) == 1
        west.delete_db_cluster(DBClusterIdentifier=secondary_id, SkipFinalSnapshot=True)

        east.remove_from_global_cluster(
            GlobalClusterIdentifier=global_id,
            DbClusterIdentifier=primary["DBClusterArn"],
        )
        empty_global = east.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        assert empty_global["GlobalClusterMembers"] == []
        east.delete_global_cluster(GlobalClusterIdentifier=global_id)
        east.delete_db_cluster(DBClusterIdentifier=primary_id, SkipFinalSnapshot=True)
    finally:
        _remove_global_member(west, global_id, secondary_id)
        _remove_global_member(east, global_id, primary_id)
        _delete_global_cluster(east, global_id)
        _delete_cluster(west, secondary_id)
        _delete_cluster(east, primary_id)


def test_switchover_global_cluster_rejects_headless_foreign_region_target():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:8]
    primary_id = f"global-switch-primary-{suffix}"
    secondary_id = f"global-switch-secondary-{suffix}"
    global_id = f"global-switch-{suffix}"
    primary_arn = None
    secondary_arn = None

    try:
        primary = east.create_db_cluster(
            DBClusterIdentifier=primary_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        primary_arn = primary["DBClusterArn"]
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            SourceDBClusterIdentifier=primary_arn,
        )
        secondary = west.create_db_cluster(
            DBClusterIdentifier=secondary_id,
            Engine="aurora-mysql",
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        secondary_arn = secondary["DBClusterArn"]

        with pytest.raises(ClientError) as exc:
            east.switchover_global_cluster(
                GlobalClusterIdentifier=global_id,
                TargetDbClusterIdentifier=secondary_arn,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"

        final = east.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        final_members = {m["DBClusterArn"]: m for m in final["GlobalClusterMembers"]}
        assert final["Status"] == "available"
        assert "FailoverState" not in final
        assert final_members[primary_arn]["IsWriter"] is True
        assert final_members[secondary_arn]["IsWriter"] is False
    finally:
        _cleanup_two_member_global(east, global_id, primary_arn, secondary_arn)
        _delete_cluster(west, secondary_id)
        _delete_cluster(east, primary_id)


def test_failover_global_cluster_allows_data_loss_promotes_target():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:8]
    primary_id = f"global-fail-primary-{suffix}"
    secondary_id = f"global-fail-secondary-{suffix}"
    global_id = f"global-fail-{suffix}"
    primary_arn = None
    secondary_arn = None

    try:
        primary = east.create_db_cluster(
            DBClusterIdentifier=primary_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        primary_arn = primary["DBClusterArn"]
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            SourceDBClusterIdentifier=primary_arn,
        )
        secondary = west.create_db_cluster(
            DBClusterIdentifier=secondary_id,
            Engine="aurora-mysql",
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        secondary_arn = secondary["DBClusterArn"]

        response = east.failover_global_cluster(
            GlobalClusterIdentifier=global_id,
            TargetDbClusterIdentifier=secondary_arn,
            AllowDataLoss=True,
        )["GlobalCluster"]
        assert response["Status"] == "failing-over"
        assert response["FailoverState"]["Status"] == "pending"
        assert response["FailoverState"]["IsDataLossAllowed"] is True
        members = {m["DBClusterArn"]: m for m in response["GlobalClusterMembers"]}
        assert members[primary_arn]["IsWriter"] is False
        assert members[secondary_arn]["IsWriter"] is True

        with pytest.raises(ClientError) as exc:
            east.failover_global_cluster(
                GlobalClusterIdentifier=global_id,
                TargetDbClusterIdentifier=primary_arn,
                AllowDataLoss=True,
                Switchover=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == (
            "Parameter combination isn't valid. For a global switchover, specify "
            "Switchover. For a global failover, specify AllowDataLoss."
        )

        # As captured on AWS (us-east-1): a flag set to false counts as absent, so
        # this is a plain switchover and not the parameter-combination error.
        with pytest.raises(ClientError) as exc:
            east.failover_global_cluster(
                GlobalClusterIdentifier=global_id,
                TargetDbClusterIdentifier=primary_arn,
                AllowDataLoss=False,
                Switchover=True,
            )
        assert exc.value.response["Error"]["Code"] != "InvalidParameterValue"
    finally:
        _cleanup_two_member_global(east, global_id, primary_arn, secondary_arn)
        _delete_cluster(west, secondary_id)
        _delete_cluster(east, primary_id)


def test_failover_global_cluster_missing_global_validated_before_parameter_combo():
    east = _regional_rds("us-east-1")
    with pytest.raises(ClientError) as exc:
        east.failover_global_cluster(
            GlobalClusterIdentifier=f"missing-global-{uuid.uuid4().hex[:8]}",
            TargetDbClusterIdentifier="arn:aws:rds:us-east-1:000000000000:cluster:missing-secondary",
            AllowDataLoss=True,
            Switchover=True,
        )
    assert exc.value.response["Error"]["Code"] == "GlobalClusterNotFoundFault"


def test_failover_global_cluster_parameter_combo_checked_before_target():
    """As captured on AWS (us-east-1): an existing, empty global cluster and a
    target that does not exist answer InvalidParameterValue for the parameter
    combination, not a not-found fault for the target."""
    east = _regional_rds("us-east-1")
    global_id = f"failover-combo-{uuid.uuid4().hex[:8]}"
    east.create_global_cluster(GlobalClusterIdentifier=global_id, Engine="aurora-mysql")
    try:
        with pytest.raises(ClientError) as exc:
            east.failover_global_cluster(
                GlobalClusterIdentifier=global_id,
                TargetDbClusterIdentifier=(
                    f"arn:aws:rds:us-east-1:000000000000:cluster:{global_id}-missing-cluster"
                ),
                AllowDataLoss=True,
                Switchover=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Message"] == (
            "Parameter combination isn't valid. For a global switchover, specify "
            "Switchover. For a global failover, specify AllowDataLoss."
        )
    finally:
        _delete_global_cluster(east, global_id)


@pytest.mark.parametrize("allow_data_loss, switchover", [(False, True), (True, False)],
                         ids=["switchover", "failover"])
def test_failover_global_cluster_flag_set_false_counts_as_absent(allow_data_loss, switchover):
    """As captured on AWS (us-east-1): with one flag true and the other explicitly
    false, the call is a plain switchover or failover, so a target that does not
    exist answers 404 DBClusterNotFoundFault, not the parameter-combination error."""
    east = _regional_rds("us-east-1")
    global_id = f"failover-flag-{uuid.uuid4().hex[:8]}"
    east.create_global_cluster(GlobalClusterIdentifier=global_id, Engine="aurora-mysql")
    try:
        with pytest.raises(ClientError) as exc:
            east.failover_global_cluster(
                GlobalClusterIdentifier=global_id,
                TargetDbClusterIdentifier=f"arn:aws:rds:us-east-1:000000000000:cluster:{global_id}-missing",
                AllowDataLoss=allow_data_loss,
                Switchover=switchover,
            )
        assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    finally:
        _delete_global_cluster(east, global_id)


def test_remove_from_global_cluster_missing_member_arn_is_invalid_parameter():
    """As captured on AWS (us-east-1): RemoveFromGlobalCluster with a well-formed
    ARN of a cluster that does not exist, against an existing global cluster,
    answers 400 InvalidParameterValue. The global cluster is unchanged."""
    east = _regional_rds("us-east-1")
    global_id = f"remove-missing-{uuid.uuid4().hex[:8]}"
    east.create_global_cluster(GlobalClusterIdentifier=global_id, Engine="aurora-mysql")
    missing_arn = f"arn:aws:rds:us-east-1:000000000000:cluster:{global_id}-missing-cluster"
    try:
        with pytest.raises(ClientError) as exc:
            east.remove_from_global_cluster(
                GlobalClusterIdentifier=global_id,
                DbClusterIdentifier=missing_arn,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Message"] == (
            f"Cluster {missing_arn} is not found in global cluster {global_id}"
        )
        described = east.describe_global_clusters(GlobalClusterIdentifier=global_id)
        assert described["GlobalClusters"][0]["GlobalClusterMembers"] == []
    finally:
        _delete_global_cluster(east, global_id)


def test_remove_from_global_cluster_missing_member_arn_in_another_region_is_invalid_parameter():
    """As captured on AWS (us-east-2): the ARN of a cluster that does not exist in another
    region answers the same 400 InvalidParameterValue as one in the request's region."""
    east = _regional_rds("us-east-1")
    global_id = f"remove-missing-far-{uuid.uuid4().hex[:8]}"
    east.create_global_cluster(GlobalClusterIdentifier=global_id, Engine="aurora-mysql")
    missing_arn = f"arn:aws:rds:us-west-2:000000000000:cluster:{global_id}-missing-cluster"
    try:
        with pytest.raises(ClientError) as exc:
            east.remove_from_global_cluster(
                GlobalClusterIdentifier=global_id,
                DbClusterIdentifier=missing_arn,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Message"] == (
            f"Cluster {missing_arn} is not found in global cluster {global_id}"
        )
    finally:
        _delete_global_cluster(east, global_id)


@pytest.mark.parametrize("global_exists", [False, True], ids=["missing-global", "existing-global"])
def test_remove_from_global_cluster_rejects_overlong_member_identifier(global_exists):
    """As captured on AWS (us-east-1): a member ARN whose cluster identifier is
    longer than 63 characters answers 400 InvalidParameterValue, checked before
    the global cluster is looked up."""
    east = _regional_rds("us-east-1")
    global_id = f"remove-long-{uuid.uuid4().hex[:8]}"
    if global_exists:
        east.create_global_cluster(GlobalClusterIdentifier=global_id, Engine="aurora-mysql")
    member_arn = f"arn:aws:rds:us-east-1:000000000000:cluster:{'m' * 64}"
    try:
        with pytest.raises(ClientError) as exc:
            east.remove_from_global_cluster(
                GlobalClusterIdentifier=global_id,
                DbClusterIdentifier=member_arn,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Message"] == (
            f"Invalid database cluster identifier:  {member_arn}"
        )
    finally:
        if global_exists:
            _delete_global_cluster(east, global_id)


@pytest.mark.parametrize("global_exists", [False, True], ids=["missing-global", "existing-global"])
def test_remove_from_global_cluster_rejects_bare_name_member(global_exists):
    """As captured on AWS (us-east-1): a member that is not an ARN answers 400
    InvalidParameterValue "Malformed db cluster arn <name>", checked before the
    global cluster is looked up. With an existing global, the named member stays."""
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    global_id = f"remove-bare-{suffix}"
    member_id = f"remove-bare-member-{suffix}"
    if global_exists:
        east.create_db_cluster(
            DBClusterIdentifier=member_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id, SourceDBClusterIdentifier=member_id,
        )
    try:
        with pytest.raises(ClientError) as exc:
            east.remove_from_global_cluster(
                GlobalClusterIdentifier=global_id,
                DbClusterIdentifier=member_id,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Message"] == f"Malformed db cluster arn {member_id}"
        if global_exists:
            members = east.describe_global_clusters(
                GlobalClusterIdentifier=global_id
            )["GlobalClusters"][0]["GlobalClusterMembers"]
            assert [m["DBClusterArn"].rsplit(":", 1)[1] for m in members] == [member_id]
    finally:
        if global_exists:
            arn = east.describe_db_clusters(
                DBClusterIdentifier=member_id
            )["DBClusters"][0]["DBClusterArn"]
            east.remove_from_global_cluster(GlobalClusterIdentifier=global_id, DbClusterIdentifier=arn)
            _delete_global_cluster(east, global_id)
            east.delete_db_cluster(DBClusterIdentifier=member_id, SkipFinalSnapshot=True)


def test_remove_from_global_cluster_63_character_member_identifier_reaches_lookup():
    east = _regional_rds("us-east-1")
    with pytest.raises(ClientError) as exc:
        east.remove_from_global_cluster(
            GlobalClusterIdentifier=f"remove-long-{uuid.uuid4().hex[:8]}",
            DbClusterIdentifier=f"arn:aws:rds:us-east-1:000000000000:cluster:{'m' * 63}",
        )
    assert exc.value.response["Error"]["Code"] == "GlobalClusterNotFoundFault"


def test_failover_db_cluster_promotes_reader_over_the_wire():
    """FailoverDBCluster is routable end to end and flips the writer flags."""
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    cluster_id = f"failover-wire-{suffix}"
    writer_id = f"failover-wire-writer-{suffix}"
    reader_id = f"failover-wire-reader-{suffix}"

    try:
        east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )
        for db_id in (writer_id, reader_id):
            east.create_db_instance(
                DBInstanceIdentifier=db_id,
                DBClusterIdentifier=cluster_id,
                DBInstanceClass="db.t3.micro",
                Engine="aurora-mysql",
            )
            _wait_for_rds(east, db_id)

        response = east.failover_db_cluster(
            DBClusterIdentifier=cluster_id,
            TargetDBInstanceIdentifier=reader_id,
        )["DBCluster"]
        assert response["Status"] == "failing-over"
        members = {
            m["DBInstanceIdentifier"]: m["IsClusterWriter"]
            for m in response["DBClusterMembers"]
        }
        assert members == {writer_id: False, reader_id: True}

        cluster = east.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        assert cluster["Status"] == "available"
        members = {
            m["DBInstanceIdentifier"]: m["IsClusterWriter"]
            for m in cluster["DBClusterMembers"]
        }
        assert members == {writer_id: False, reader_id: True}

        with pytest.raises(ClientError) as exc:
            east.failover_db_cluster(
                DBClusterIdentifier=f"failover-wire-missing-{suffix}",
            )
        assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"
    finally:
        _delete_instance(east, reader_id)
        _delete_instance(east, writer_id)
        _delete_cluster(east, cluster_id)


def test_create_global_cluster_rejects_already_attached_source_cluster():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    cluster_id = f"global-reuse-source-{suffix}"
    first_global_id = f"global-reuse-first-{suffix}"
    second_global_id = f"global-reuse-second-{suffix}"

    try:
        cluster = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        east.create_global_cluster(
            GlobalClusterIdentifier=first_global_id,
            SourceDBClusterIdentifier=cluster["DBClusterArn"],
        )

        with pytest.raises(ClientError) as exc:
            east.create_global_cluster(
                GlobalClusterIdentifier=second_global_id,
                SourceDBClusterIdentifier=cluster["DBClusterArn"],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"

        first_global = east.describe_global_clusters(
            GlobalClusterIdentifier=first_global_id,
        )["GlobalClusters"][0]
        assert [m["DBClusterArn"] for m in first_global["GlobalClusterMembers"]] == [
            cluster["DBClusterArn"],
        ]
        with pytest.raises(ClientError):
            east.describe_global_clusters(GlobalClusterIdentifier=second_global_id)
    finally:
        _remove_global_member(east, first_global_id, cluster_id)
        _delete_global_cluster(east, first_global_id)
        _delete_global_cluster(east, second_global_id)
        _delete_cluster(east, cluster_id)


def test_aurora_engine_versions_advertise_global_database_support():
    rds = _regional_rds("us-east-1")

    resp = rds.describe_db_engine_versions(Engine="aurora-mysql")
    assert resp["DBEngineVersions"]
    assert all(v["SupportsGlobalDatabases"] is True for v in resp["DBEngineVersions"])


def test_rds_same_region_arn_lookup_requires_stored_resource_arn_match():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:8]
    cluster_id = f"rds-fabricated-arn-{suffix}"
    instance_id = f"rds-fabricated-arn-{suffix}"

    try:
        cluster = west.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        instance = west.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBInstanceClass="db.t3.micro",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password",
            AllocatedStorage=10,
        )["DBInstance"]

        fabricated_cluster_arn = cluster["DBClusterArn"].replace(":us-west-2:", ":us-east-1:")
        fabricated_instance_arn = instance["DBInstanceArn"].replace(":us-west-2:", ":us-east-1:")

        with pytest.raises(ClientError) as exc:
            east.describe_db_clusters(DBClusterIdentifier=fabricated_cluster_arn)
        assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"

        with pytest.raises(ClientError) as exc:
            east.describe_db_instances(DBInstanceIdentifier=fabricated_instance_arn)
        assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"
    finally:
        _delete_instance(west, instance_id)
        _delete_cluster(west, cluster_id)


def test_rds_db_snapshot_filter_by_instance_arn_survives_source_deletion():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    instance_id = f"rds-snap-src-arn-{suffix}"
    snapshot_id = f"rds-snap-src-arn-{suffix}"

    try:
        instance = east.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBInstanceClass="db.t3.micro",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password",
            AllocatedStorage=10,
        )["DBInstance"]
        east.create_db_snapshot(
            DBSnapshotIdentifier=snapshot_id,
            DBInstanceIdentifier=instance["DBInstanceArn"],
        )
        east.delete_db_instance(DBInstanceIdentifier=instance_id, SkipFinalSnapshot=True)

        by_source_arn = east.describe_db_snapshots(
            DBInstanceIdentifier=instance["DBInstanceArn"],
        )["DBSnapshots"]
        assert any(s["DBSnapshotIdentifier"] == snapshot_id for s in by_source_arn)
    finally:
        try:
            east.delete_db_snapshot(DBSnapshotIdentifier=snapshot_id)
        except ClientError:
            pass
        _delete_instance(east, instance_id)


def _assert_create_instance_cluster_not_found(client, instance_id, cluster_value):
    # AWS answer captured in us-east-2 (ministackorg/ministack#2633).
    with pytest.raises(ClientError) as exc:
        client.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBClusterIdentifier=cluster_value,
            DBInstanceClass="db.t3.micro",
            Engine="aurora-mysql",
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    assert exc.value.response["Error"]["Code"] == "DBClusterNotFoundFault"
    assert exc.value.response["Error"]["Message"] == (
        f"The source cluster could not be found or cannot be accessed: {cluster_value}"
    )
    with pytest.raises(ClientError) as exc:
        client.describe_db_instances(DBInstanceIdentifier=instance_id)
    assert exc.value.response["Error"]["Code"] == "DBInstanceNotFound"


def test_rds_create_instance_with_cluster_arn_is_rejected():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    cluster_id = f"rds-inst-cluster-arn-{suffix}"
    instance_id = f"rds-inst-cluster-arn-{suffix}"

    try:
        cluster = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        _assert_create_instance_cluster_not_found(east, instance_id, cluster["DBClusterArn"])
        _assert_create_instance_cluster_not_found(
            east, instance_id, cluster["DBClusterArn"].replace(cluster_id, f"{cluster_id}-never")
        )

        cluster = east.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert cluster["DBClusterMembers"] == []
    finally:
        _delete_instance(east, instance_id)
        _delete_cluster(east, cluster_id)


def test_rds_create_instance_with_unknown_cluster_id_is_rejected():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    instance_id = f"rds-inst-missing-cluster-{suffix}"
    try:
        _assert_create_instance_cluster_not_found(
            east, instance_id, f"rds-missing-cluster-{suffix}"
        )
    finally:
        _delete_instance(east, instance_id)


def test_rds_protected_cluster_member_delete_preserves_membership():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    cluster_id = f"rds-protected-member-{suffix}"
    instance_id = f"rds-protected-member-{suffix}"

    try:
        cluster = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        instance = east.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBClusterIdentifier=cluster_id,
            DBInstanceClass="db.t3.micro",
            Engine="aurora-mysql",
            DeletionProtection=True,
        )["DBInstance"]

        for identifier in (instance["DBInstanceArn"], instance["DbiResourceId"]):
            with pytest.raises(ClientError) as exc:
                east.delete_db_instance(
                    DBInstanceIdentifier=identifier,
                    SkipFinalSnapshot=True,
                )
            assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"

            cluster_after = east.describe_db_clusters(
                DBClusterIdentifier=cluster_id,
            )["DBClusters"][0]
            members = cluster_after["DBClusterMembers"]
            assert any(
                member["DBInstanceIdentifier"] == instance_id
                for member in members
            )
    finally:
        try:
            east.modify_db_instance(
                DBInstanceIdentifier=instance_id,
                DeletionProtection=False,
                ApplyImmediately=True,
            )
        except ClientError:
            pass
        _delete_instance(east, instance_id)
        _delete_cluster(east, cluster_id)


def test_rds_read_replica_from_instance_arn_stores_canonical_source_id():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    source_id = f"rds-replica-arn-src-{suffix}"
    replica_id = f"rds-replica-arn-{suffix}"

    try:
        source = east.create_db_instance(
            DBInstanceIdentifier=source_id,
            DBInstanceClass="db.t3.micro",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password",
            AllocatedStorage=10,
        )["DBInstance"]
        replica = east.create_db_instance_read_replica(
            DBInstanceIdentifier=replica_id,
            SourceDBInstanceIdentifier=source["DBInstanceArn"],
        )["DBInstance"]

        assert replica["ReadReplicaSourceDBInstanceIdentifier"] == source_id

        source = east.describe_db_instances(DBInstanceIdentifier=source_id)["DBInstances"][0]
        assert replica_id in source["ReadReplicaDBInstanceIdentifiers"]
    finally:
        _delete_instance(east, replica_id)
        _delete_instance(east, source_id)


def test_rds_tag_resource_arns_are_request_region_scoped():
    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    cluster_id = f"rds-tag-scope-{uuid.uuid4().hex[:8]}"

    try:
        cluster = west.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        cluster_arn = cluster["DBClusterArn"]
        bogus_account_arn = cluster_arn.replace(":000000000000:", ":111111111111:")

        west.add_tags_to_resource(
            ResourceName=cluster_arn,
            Tags=[{"Key": "scope", "Value": "west"}],
        )
        assert west.list_tags_for_resource(ResourceName=cluster_arn)["TagList"] == [
            {"Key": "scope", "Value": "west"},
        ]

        with pytest.raises(ClientError) as exc:
            east.add_tags_to_resource(
                ResourceName=cluster_arn,
                Tags=[{"Key": "scope", "Value": "east"}],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            east.list_tags_for_resource(ResourceName=cluster_arn)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            west.add_tags_to_resource(
                ResourceName=bogus_account_arn,
                Tags=[{"Key": "scope", "Value": "bogus"}],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        cluster = west.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert cluster["TagList"] == [{"Key": "scope", "Value": "west"}]
    finally:
        _delete_cluster(west, cluster_id)


def test_rds_cluster_snapshot_from_arn_stores_canonical_cluster_id():
    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:8]
    cluster_id = f"rds-snap-arn-{suffix}"
    snapshot_id = f"rds-snap-arn-{suffix}"

    try:
        cluster = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            MasterUsername="admin",
            MasterUserPassword="password123",
        )["DBCluster"]
        east.create_db_cluster_snapshot(
            DBClusterSnapshotIdentifier=snapshot_id,
            DBClusterIdentifier=cluster["DBClusterArn"],
        )

        by_snapshot = east.describe_db_cluster_snapshots(
            DBClusterSnapshotIdentifier=snapshot_id,
        )["DBClusterSnapshots"][0]
        assert by_snapshot["DBClusterIdentifier"] == cluster_id

        by_cluster = east.describe_db_cluster_snapshots(
            DBClusterIdentifier=cluster["DBClusterArn"],
        )["DBClusterSnapshots"]
        assert any(s["DBClusterSnapshotIdentifier"] == snapshot_id for s in by_cluster)

        east.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)

        by_deleted_source_arn = east.describe_db_cluster_snapshots(
            DBClusterIdentifier=cluster["DBClusterArn"],
        )["DBClusterSnapshots"]
        assert any(
            s["DBClusterSnapshotIdentifier"] == snapshot_id
            for s in by_deleted_source_arn
        )
    finally:
        try:
            east.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier=snapshot_id)
        except ClientError:
            pass
        _delete_cluster(east, cluster_id)


def test_describe_global_clusters_rejects_global_cluster_arns():
    account_a = _regional_rds("us-east-1", access_key_id="111111111111")
    account_b = _regional_rds("us-east-1", access_key_id="222222222222")
    global_id = f"global-cross-account-{uuid.uuid4().hex[:8]}"
    global_arn_id = f"arn:aws:rds::{111111111111}:global-cluster:{global_id}-arn"

    try:
        with pytest.raises(ClientError) as exc:
            account_a.create_global_cluster(
                GlobalClusterIdentifier=global_arn_id,
                Engine="aurora-mysql",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        global_cluster = account_a.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            Engine="aurora-mysql",
        )["GlobalCluster"]

        same_account = account_a.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        assert same_account["GlobalClusterIdentifier"] == global_id

        with pytest.raises(ClientError) as exc:
            account_a.describe_global_clusters(
                GlobalClusterIdentifier=global_cluster["GlobalClusterArn"],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            account_b.describe_global_clusters(
                GlobalClusterIdentifier=global_cluster["GlobalClusterArn"],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            account_a.modify_global_cluster(
                GlobalClusterIdentifier=global_cluster["GlobalClusterArn"],
                DeletionProtection=False,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            account_a.modify_global_cluster(
                GlobalClusterIdentifier=global_id,
                NewGlobalClusterIdentifier=global_arn_id,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            account_a.remove_from_global_cluster(
                GlobalClusterIdentifier=global_cluster["GlobalClusterArn"],
                DbClusterIdentifier="does-not-matter",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"

        with pytest.raises(ClientError) as exc:
            account_a.delete_global_cluster(
                GlobalClusterIdentifier=global_cluster["GlobalClusterArn"],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    finally:
        _delete_global_cluster(account_a, global_id)


def test_rds_mysql_readiness_probe_requires_successful_query(monkeypatch):
    """MySQL readiness requires an executable query, not only connection auth."""
    from ministack.services import rds

    attempts = []

    class FakeCursor:
        def execute(self, sql, params=None):
            attempts.append(sql)
            raise RuntimeError("(2013, 'Lost connection to MySQL server during query')")

        def close(self):
            attempts.append("cursor.close")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            attempts.append("connection.close")

    def connect(**kwargs):
        return FakeConnection()

    monkeypatch.setitem(sys.modules, "pymysql", types.SimpleNamespace(connect=connect))

    assert not rds._try_database_connect(
        "127.0.0.1",
        3306,
        "aurora-mysql",
        "admin",
        "old_pass",
        None,
    )
    assert attempts == ["SELECT 1", "cursor.close", "connection.close"]


def test_rds_mysql_readiness_probe_uses_supplied_control_user(monkeypatch):
    """Replica readiness must authenticate as the local control account."""
    from ministack.services import rds

    connection_args = []

    class FakeCursor:
        def execute(self, sql):
            assert sql == "SELECT 1"

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    def connect(**kwargs):
        connection_args.append(kwargs)
        return FakeConnection()

    monkeypatch.setitem(sys.modules, "pymysql", types.SimpleNamespace(connect=connect))

    assert rds._try_database_connect(
        "127.0.0.1",
        3306,
        "aurora-mysql",
        rds._MYSQL_CONTROL_USER,
        rds._MYSQL_CONTROL_PASSWORD,
        None,
    )
    assert connection_args == [{
        "host": "127.0.0.1",
        "port": 3306,
        "user": rds._MYSQL_CONTROL_USER,
        "password": rds._MYSQL_CONTROL_PASSWORD,
        "database": None,
        "connect_timeout": 2,
        "read_timeout": 2,
        "write_timeout": 2,
        "autocommit": True,
    }]


def test_rds_cluster_password_rotation_alters_mysql_password(monkeypatch):
    """Password rotation assumes the instance already passed readiness."""
    from ministack.services import rds

    attempts = []

    class FakeCursor:
        def execute(self, sql, params=None):
            attempts.append((sql, params))

        def close(self):
            attempts.append(("cursor.close", None))

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            attempts.append(("connection.close", None))

    def connect(**kwargs):
        attempts.append(("connect", kwargs))
        return FakeConnection()

    monkeypatch.setitem(sys.modules, "pymysql", types.SimpleNamespace(connect=connect))
    instances = rds.AccountRegionScopedDict()
    instances["pw-retry-instance"] = {
        "DBClusterIdentifier": "pw-retry-cluster",
        "Engine": "aurora-mysql",
        "_internal_address": "127.0.0.1",
        "_internal_port": 3306,
    }
    monkeypatch.setattr(rds, "_instances", instances)

    assert rds._rotate_real_password(
        {"DBClusterIdentifier": "pw-retry-cluster"},
        "old_pass",
        "new_pass",
    )
    assert (
        "ALTER USER 'root'@'%%' IDENTIFIED BY %s",
        ("new_pass",),
    ) in attempts


PASSWORD = "SharedStorage123!"


DATABASE = "paritydb"


def _wait_for_instance(rds, db_id, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        instance = rds.describe_db_instances(
            DBInstanceIdentifier=db_id,
        )["DBInstances"][0]
        if instance["DBInstanceStatus"] == "available":
            return instance
        if instance["DBInstanceStatus"] == "failed":
            pytest.fail(f"RDS instance {db_id} failed while starting")
        time.sleep(2)
    raise TimeoutError(f"RDS instance {db_id} not available after {timeout}s")


def _host_dialable(endpoint):
    """Map an advertised endpoint onto an address this process can reach.

    A cluster endpoint is a Docker network alias resolvable only by containers
    on that network; pytest runs on the host, so dial the published port of the
    container carrying the alias.
    """
    address, port = endpoint["Address"], int(endpoint["Port"])
    try:
        socket.getaddrinfo(address, port)
        return address, port
    except socket.gaierror:
        pass
    import docker

    for container in docker.from_env().containers.list(
        filters={"label": "ministack=rds"},
    ):
        networks = container.attrs.get("NetworkSettings", {}).get("Networks", {})
        if not any(address in (n.get("Aliases") or []) for n in networks.values()):
            continue
        published = container.attrs["NetworkSettings"]["Ports"].get(f"{port}/tcp") or []
        if published:
            return "127.0.0.1", int(published[0]["HostPort"])
    raise AssertionError(f"no container publishes {address}:{port}")


def _aurora_connect(endpoint, user="admin", password=PASSWORD, database=DATABASE):
    import pymysql

    host, port = _host_dialable(endpoint)
    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        autocommit=True,
        connect_timeout=5,
    )


@pytest.mark.data_plane
def test_rds_mysql_binary_logging_follows_backup_retention(rds):
    """On RDS a backup retention period of 0 turns binary logging off."""
    suffix = uuid.uuid4().hex[:8]
    expected = {f"binlog-off-{suffix}": 0, f"binlog-on-{suffix}": 1}
    try:
        for db_id, retention in zip(expected, (0, 1)):
            rds.create_db_instance(
                DBInstanceIdentifier=db_id, Engine="mysql", EngineVersion="8.0",
                DBInstanceClass="db.t3.micro", AllocatedStorage=20, DBName=DATABASE,
                MasterUsername="admin", MasterUserPassword=PASSWORD,
                BackupRetentionPeriod=retention,
            )
        for db_id, log_bin in expected.items():
            conn = _aurora_connect(_wait_for_instance(rds, db_id)["Endpoint"])
            with conn.cursor() as cur:
                cur.execute("SELECT @@log_bin")
                assert cur.fetchone()[0] == log_bin
            conn.close()
    finally:
        for db_id in expected:
            rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@pytest.mark.data_plane
def test_rds_mysql_applies_db_parameter_group(rds):
    """An instance starts with its DB parameter group (a name mysqld only takes
    under another option, `time_zone`, does not stop it). An immediate change to
    a dynamic parameter applies at once and a reset returns it to the default; AWS
    refuses an immediate change to a static one, which pending-reboot accepts."""
    suffix = uuid.uuid4().hex[:8]
    group, db_id = f"pg-{suffix}", f"pg-db-{suffix}"
    rds.create_db_parameter_group(DBParameterGroupName=group,
                                  DBParameterGroupFamily="mysql8.0", Description="test")

    def modify(name, value, method="immediate"):
        rds.modify_db_parameter_group(DBParameterGroupName=group, Parameters=[
            {"ParameterName": name, "ParameterValue": value, "ApplyMethod": method}])

    def status():
        instance = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
        return instance["DBParameterGroups"][0]["ParameterApplyStatus"]

    modify("collation_server", "utf8mb4_bin")
    modify("time_zone", "UTC")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=db_id, Engine="mysql", EngineVersion="8.0",
            DBInstanceClass="db.t3.micro", AllocatedStorage=20, DBName=DATABASE,
            MasterUsername="admin", MasterUserPassword=PASSWORD, DBParameterGroupName=group,
        )
        conn = _aurora_connect(_wait_for_instance(rds, db_id)["Endpoint"])
        cur = conn.cursor()

        def variable(name):
            cur.execute(f"SELECT @@GLOBAL.{name}")
            return cur.fetchone()[0]

        assert variable("collation_server") == "utf8mb4_bin"
        modify("max_connections", "300")
        assert (variable("max_connections"), status()) == (300, "in-sync")
        modify("long_query_time", "0.5")
        assert (float(variable("long_query_time")), status()) == (0.5, "in-sync")
        rds.reset_db_parameter_group(DBParameterGroupName=group, Parameters=[
            {"ParameterName": "max_connections", "ApplyMethod": "immediate"}])
        assert variable("max_connections") == 151
        with pytest.raises(ClientError) as exc:
            modify("performance_schema", "0")
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
        assert status() == "in-sync"
        modify("performance_schema", "0", "pending-reboot")
        assert status() == "pending-reboot"
        conn.close()
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)
        rds.delete_db_parameter_group(DBParameterGroupName=group)


@pytest.mark.data_plane
@pytest.mark.parametrize("value, wal_level", [("1", "logical"), (None, "replica")])
def test_rds_aurora_postgresql_applies_logical_replication(rds, value, wal_level):
    name = f"logical-{uuid.uuid4().hex[:8]}"
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName=name, DBParameterGroupFamily="aurora-postgresql17", Description="test")
    try:
        if value:
            rds.modify_db_cluster_parameter_group(DBClusterParameterGroupName=name, Parameters=[
                {"ParameterName": "rds.logical_replication", "ParameterValue": value,
                 "ApplyMethod": "pending-reboot"}])
        rds.create_db_cluster(
            DBClusterIdentifier=name, Engine="aurora-postgresql", EngineVersion="17.4",
            MasterUsername="admin", MasterUserPassword=PASSWORD, DatabaseName=DATABASE,
            DBClusterParameterGroupName=name)
        rds.create_db_instance(
            DBInstanceIdentifier=name, DBClusterIdentifier=name, Engine="aurora-postgresql",
            DBInstanceClass="db.t4g.medium")
        endpoint = _wait_for_instance(rds, name, timeout=180)["Endpoint"]
        with contextlib.closing(_pg_connect(endpoint)) as conn, conn.cursor() as cursor:
            conn.autocommit = True
            cursor.execute("SELECT current_setting('wal_level')")
            assert cursor.fetchone() == (wal_level,)
            if value:
                cursor.execute("SELECT lsn::text FROM pg_create_logical_replication_slot('example', 'test_decoding')")
                assert cursor.fetchone()[0]
    finally:
        with contextlib.suppress(ClientError):
            rds.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
        with contextlib.suppress(ClientError):
            rds.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
        rds.delete_db_cluster_parameter_group(DBClusterParameterGroupName=name)


def _wal_level(endpoint):
    with contextlib.closing(_pg_connect(endpoint)) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT current_setting('wal_level')")
        return cursor.fetchone()[0]


def _set_logical_replication(rds, group, value, cluster):
    modify = rds.modify_db_cluster_parameter_group if cluster else rds.modify_db_parameter_group
    key = "DBClusterParameterGroupName" if cluster else "DBParameterGroupName"
    modify(**{key: group, "Parameters": [
        {"ParameterName": "rds.logical_replication", "ParameterValue": value, "ApplyMethod": "pending-reboot"}]})


@pytest.mark.data_plane
@pytest.mark.parametrize("cluster", [True, False], ids=["aurora", "instance"])
def test_rds_postgresql_logical_replication_applies_on_restart(rds, cluster):
    name = f"walrestart-{uuid.uuid4().hex[:8]}"
    if cluster:
        rds.create_db_cluster_parameter_group(
            DBClusterParameterGroupName=name, DBParameterGroupFamily="aurora-postgresql17", Description="test")
        rds.create_db_cluster(
            DBClusterIdentifier=name, Engine="aurora-postgresql", EngineVersion="17.4", MasterUsername="admin",
            MasterUserPassword=PASSWORD, DatabaseName=DATABASE, DBClusterParameterGroupName=name)
        rds.create_db_instance(DBInstanceIdentifier=name, DBClusterIdentifier=name, Engine="aurora-postgresql",
                               DBInstanceClass="db.t4g.medium")
    else:
        rds.create_db_parameter_group(DBParameterGroupName=name, DBParameterGroupFamily="postgres17",
                                      Description="test")
        rds.create_db_instance(
            DBInstanceIdentifier=name, Engine="postgres", DBInstanceClass="db.t3.micro", MasterUsername="admin",
            MasterUserPassword=PASSWORD, DBName=DATABASE, DBParameterGroupName=name, AllocatedStorage=20)
    try:
        endpoint = _wait_for_instance(rds, name, timeout=180)["Endpoint"]
        assert _wal_level(endpoint) == "replica"
        _set_logical_replication(rds, name, "1", cluster)
        # A static parameter waits for the next restart.
        assert _wal_level(endpoint) == "replica"
        rds.reboot_db_instance(DBInstanceIdentifier=name)
        time.sleep(1)
        endpoint = _wait_for_instance(rds, name, timeout=180)["Endpoint"]
        assert _wal_level(endpoint) == "logical"
        if cluster:
            _set_logical_replication(rds, name, "0", cluster)
            rds.stop_db_cluster(DBClusterIdentifier=name)
            deadline = time.time() + 120
            while rds.describe_db_clusters(DBClusterIdentifier=name)["DBClusters"][0]["Status"] != "stopped":
                assert time.time() < deadline
                time.sleep(1)
            rds.start_db_cluster(DBClusterIdentifier=name)
            endpoint = _wait_for_instance(rds, name, timeout=180)["Endpoint"]
            assert _wal_level(endpoint) == "replica"
    finally:
        with contextlib.suppress(ClientError):
            rds.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
        if cluster:
            with contextlib.suppress(ClientError):
                rds.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
            rds.delete_db_cluster_parameter_group(DBClusterParameterGroupName=name)
        else:
            rds.delete_db_parameter_group(DBParameterGroupName=name)


@contextlib.contextmanager
def _live_cluster(rds, engine_version=None):
    suffix = uuid.uuid4().hex[:10]
    cluster_id = f"shared-{suffix}"
    writer_id = f"{cluster_id}-writer"
    reader_id = f"{cluster_id}-reader"
    try:
        create_cluster = {
            "DBClusterIdentifier": cluster_id,
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": PASSWORD,
            "DatabaseName": DATABASE,
        }
        if engine_version:
            create_cluster["EngineVersion"] = engine_version
        rds.create_db_cluster(**create_cluster)
        for db_id in (writer_id, reader_id):
            rds.create_db_instance(
                DBInstanceIdentifier=db_id,
                DBClusterIdentifier=cluster_id,
                DBInstanceClass="db.r6g.large",
                Engine="aurora-mysql",
            )
        writer = _wait_for_instance(rds, writer_id)
        reader = _wait_for_instance(rds, reader_id)
        cluster = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        yield cluster_id, writer_id, reader_id, writer, reader, cluster
    finally:
        for db_id in (reader_id, writer_id):
            try:
                rds.delete_db_instance(
                    DBInstanceIdentifier=db_id,
                    SkipFinalSnapshot=True,
                )
            except ClientError as e:
                if e.response["Error"]["Code"] != "DBInstanceNotFound":
                    raise
        try:
            rds.delete_db_cluster(
                DBClusterIdentifier=cluster_id,
                SkipFinalSnapshot=True,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] != "DBClusterNotFoundFault":
                raise

@pytest.mark.data_plane
@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_aurora_writer_data_is_visible_through_reader(rds):
    with _live_cluster(rds) as (_cid, _wid, _rid, writer, reader, _cluster):
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE shared_rows (id INT PRIMARY KEY, value VARCHAR(32))")
                cursor.execute("INSERT INTO shared_rows VALUES (1, 'writer-data')")
        with _aurora_connect(reader["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, value FROM shared_rows")
                assert cursor.fetchall() == ((1, "writer-data"),)


@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_aurora_user_and_grant_are_visible_through_reader(rds):
    with _live_cluster(rds) as (_cid, _wid, _rid, writer, reader, _cluster):
        app_user = f"app_{uuid.uuid4().hex[:8]}"
        app_password = "AppPassword123!"
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE granted_rows (id INT PRIMARY KEY)")
                cursor.execute(f"CREATE USER `{app_user}`@'%%' IDENTIFIED BY %s", (app_password,))
                cursor.execute(f"GRANT SELECT ON `{DATABASE}`.* TO `{app_user}`@'%'")
        with _aurora_connect(reader["Endpoint"], app_user, app_password) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM granted_rows")
                assert cursor.fetchone() == (0,)


@pytest.mark.serial
@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora",
)
@pytest.mark.parametrize(
    "engine_version",
    [
        "8.0.mysql_aurora.3.10.3",
        "8.4.mysql_aurora.8.4.7",
        "8",
    ],
)
def test_aurora_mysql_iam_plugin_ddl_and_login(rds, engine_version):
    with _live_cluster(rds, engine_version=engine_version) as (
        cluster_id, _wid, _rid, writer, _reader, _cluster,
    ):
        user = f"iam_{uuid.uuid4().hex[:8]}"
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PLUGINS "
                    "WHERE PLUGIN_NAME = 'AWSAuthenticationPlugin'"
                )
                if cursor.fetchone()[0] == 0:
                    pytest.skip(
                        "matching AWSAuthenticationPlugin artifact is absent"
                    )
                cursor.execute(
                    f"CREATE USER IF NOT EXISTS '{user}'@'%' "
                    "IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS' "
                    "REQUIRE SSL WITH MAX_USER_CONNECTIONS 8 "
                    "ATTRIBUTE '{\"k\":\"v\"}'"
                )
                cursor.execute(
                    "SELECT plugin, authentication_string FROM mysql.user "
                    "WHERE User = %s AND Host = '%%'",
                    (user,),
                )
                assert cursor.fetchone() == ("AWSAuthenticationPlugin", "RDS")
                cursor.execute(f"GRANT SELECT ON `{DATABASE}`.* TO `{user}`@'%'")
                cursor.execute(f"REVOKE SELECT ON `{DATABASE}`.* FROM `{user}`@'%'")
                cursor.execute(
                    f"ALTER USER `{user}`@'%' WITH MAX_USER_CONNECTIONS 9"
                )

        import ssl

        import pymysql

        host, port = _host_dialable(writer["Endpoint"])
        tls = ssl.create_default_context()
        tls.check_hostname = False
        tls.verify_mode = ssl.CERT_NONE
        token = rds.generate_db_auth_token(
            DBHostname=writer["Endpoint"]["Address"],
            Port=writer["Endpoint"]["Port"],
            DBUsername=user,
        )

        def iam_login():
            return pymysql.connect(host=host, port=port, user=user, password=token,
                                   ssl=tls, connect_timeout=5)

        # IAM database authentication is off on the cluster.
        with pytest.raises(pymysql.err.OperationalError):
            iam_login()
        rds.modify_db_cluster(DBClusterIdentifier=cluster_id,
                              EnableIAMDatabaseAuthentication=True, ApplyImmediately=True)
        with iam_login() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT CURRENT_USER()")
            assert cursor.fetchone() == (f"{user}@%",)

        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP USER `{user}`@'%'")


@pytest.mark.serial
@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora",
)
def test_aurora_mysql_rds_compatibility_procedures(rds):
    import pymysql

    with _live_cluster(
        rds,
        engine_version="8.0.mysql_aurora.3.10.3",
    ) as (_cid, _wid, _rid, writer, _reader, _cluster):
        user = f"proc_{uuid.uuid4().hex[:8]}"
        user_password = "ProcedureTest123!"
        procedure_names = (
            "rds_kill",
            "rds_kill_query",
            "rds_show_configuration",
            "rds_set_configuration",
        )
        predefined_roles = (
            "AWS_SELECT_S3_ACCESS",
            "AWS_LOAD_S3_ACCESS",
        )
        with _aurora_connect(writer["Endpoint"]) as admin:
            with admin.cursor() as cursor:
                cursor.execute(
                    f"CREATE USER `{user}`@'%%' IDENTIFIED BY %s",
                    (user_password,),
                )
                for procedure_name in procedure_names:
                    cursor.execute(
                        "GRANT EXECUTE ON PROCEDURE "
                        f"mysql.{procedure_name} TO `{user}`@'%'"
                    )
                for role in predefined_roles:
                    cursor.execute(
                        f"GRANT `{role}`@'%' TO `{user}`@'%'"
                    )
                cursor.execute(f"SHOW GRANTS FOR `{user}`@'%'")
                grants = "\n".join(row[0] for row in cursor.fetchall())
                for role in predefined_roles:
                    assert f"`{role}`@`%`" in grants

        def connect_user():
            return _aurora_connect(
                writer["Endpoint"],
                user=user,
                password=user_password,
            )

        with connect_user() as caller:
            with caller.cursor() as cursor:
                cursor.execute(
                    "CALL mysql.rds_set_configuration(%s, %s)",
                    ("binlog retention hours", 24),
                )
                cursor.execute("CALL mysql.rds_show_configuration()")
                assert cursor.fetchone() == (
                    "binlog retention hours",
                    "24",
                    "Number of hours that binary logs are retained",
                )

        with connect_user() as target, connect_user() as killer:
            with target.cursor() as cursor:
                cursor.execute("SELECT CONNECTION_ID()")
                target_id = cursor.fetchone()[0]
            query_result = {}

            def run_sleep():
                try:
                    with target.cursor() as cursor:
                        cursor.execute("SELECT SLEEP(30)")
                        query_result["row"] = cursor.fetchone()
                except Exception as e:
                    query_result["error"] = e

            sleeper = threading.Thread(target=run_sleep, daemon=True)
            sleeper.start()
            time.sleep(0.2)
            with killer.cursor() as cursor:
                cursor.execute("CALL mysql.rds_kill_query(%s)", (target_id,))
            sleeper.join(timeout=5)
            assert not sleeper.is_alive()
            assert isinstance(query_result.get("error"), pymysql.MySQLError)
            with target.cursor() as cursor:
                cursor.execute("SELECT 1")
                assert cursor.fetchone() == (1,)

        victim = connect_user()
        try:
            with victim.cursor() as cursor:
                cursor.execute("SELECT CONNECTION_ID()")
                victim_id = cursor.fetchone()[0]
            with connect_user() as killer:
                with killer.cursor() as cursor:
                    cursor.execute("CALL mysql.rds_kill(%s)", (victim_id,))
            with pytest.raises(pymysql.MySQLError):
                victim.ping(reconnect=False)
        finally:
            victim.close()


@pytest.mark.serial
@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora",
)
def test_aurora_mysql_iam_plugin_survives_compute_replacement(rds):
    import docker

    with _live_cluster(
        rds,
        engine_version="8.0.mysql_aurora.3.10.3",
    ) as (cluster_id, writer_id, _rid, writer, _reader, _cluster):
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PLUGINS "
                    "WHERE PLUGIN_NAME = 'AWSAuthenticationPlugin'"
                )
                if cursor.fetchone()[0] == 0:
                    pytest.skip(
                        "matching AWSAuthenticationPlugin artifact is absent"
                    )

        rds.stop_db_cluster(DBClusterIdentifier=cluster_id)
        containers = docker.from_env().containers.list(
            all=True,
            filters={
                "label": ["ministack=rds", f"cluster_id={cluster_id}"],
            },
        )
        assert len(containers) == 1
        containers[0].remove()
        rds.start_db_cluster(DBClusterIdentifier=cluster_id)
        restarted_writer = _wait_for_instance(rds, writer_id)

        with _aurora_connect(restarted_writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PLUGINS "
                    "WHERE PLUGIN_NAME = 'AWSAuthenticationPlugin'"
                )
                assert cursor.fetchone()[0] == 1
                user = f"iam_recycled_{uuid.uuid4().hex[:8]}"
                cursor.execute(
                    f"CREATE USER `{user}`@'%' "
                    "IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'"
                )
                cursor.execute(
                    "SELECT plugin FROM mysql.user "
                    "WHERE User = %s AND Host = '%%'",
                    (user,),
                )
                assert cursor.fetchone() == ("AWSAuthenticationPlugin",)

        # The replacement container gets a fresh broker capability.
        import pymysql

        rds.modify_db_cluster(DBClusterIdentifier=cluster_id,
                              EnableIAMDatabaseAuthentication=True, ApplyImmediately=True)
        host, port = _host_dialable(restarted_writer["Endpoint"])
        token = rds.generate_db_auth_token(
            DBHostname=restarted_writer["Endpoint"]["Address"],
            Port=restarted_writer["Endpoint"]["Port"],
            DBUsername=user,
        )
        with pymysql.connect(host=host, port=port, user=user, password=token,
                             connect_timeout=5) as conn, conn.cursor() as cursor:
            cursor.execute("SELECT CURRENT_USER()")
            assert cursor.fetchone() == (f"{user}@%",)

        with _aurora_connect(restarted_writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(f"DROP USER `{user}`@'%'")


@pytest.mark.serial
@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora",
)
@pytest.mark.skipif(
    os.environ.get("MINISTACK_MYSQL_IAM_EXPECT_STOCK") != "absent",
    reason="dedicated artifact-absent server lane not requested",
)
def test_aurora_mysql_iam_plugin_stock_behavior_when_unavailable(rds):
    import pymysql

    with _live_cluster(
        rds,
        engine_version="8.0.mysql_aurora.3.10.3",
    ) as (_cid, _wid, _rid, writer, _reader, _cluster):
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PLUGINS "
                    "WHERE PLUGIN_NAME = 'AWSAuthenticationPlugin'"
                )
                assert cursor.fetchone()[0] == 0
                with pytest.raises(pymysql.err.OperationalError) as error:
                    cursor.execute(
                        "CREATE USER 'iam_unavailable'@'%' "
                        "IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'"
                    )
                assert getattr(error.value, "args", [None])[0] == 1524


@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_aurora_cluster_uses_one_backing_container(rds):
    import docker

    with _live_cluster(rds) as (cluster_id, _wid, _rid, writer, reader, cluster):
        containers = docker.from_env().containers.list(
            all=True,
            filters={"label": ["ministack=rds", f"cluster_id={cluster_id}"]},
        )
        assert len(containers) == 1
        assert writer["Endpoint"] == reader["Endpoint"]
        assert cluster["Endpoint"] == cluster["ReaderEndpoint"]
        assert cluster["Endpoint"] == writer["Endpoint"]["Address"]
        assert cluster["Port"] == writer["Endpoint"]["Port"]


@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_aurora_delete_member_keeps_shared_data(rds, rds_data):
    import docker
    import pymysql

    with _live_cluster(rds) as (
        cluster_id,
        writer_id,
        reader_id,
        writer,
        _reader,
        cluster,
    ):
        rds.modify_db_cluster(
            DBClusterIdentifier=cluster_id,
            EnableHttpEndpoint=True,
            ApplyImmediately=True,
        )
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE durable_rows (id INT PRIMARY KEY)")
                cursor.execute("INSERT INTO durable_rows VALUES (7)")
        rds.delete_db_instance(
            DBInstanceIdentifier=reader_id,
            SkipFinalSnapshot=True,
        )
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM durable_rows")
                assert cursor.fetchone() == (7,)

        containers = docker.from_env().containers.list(
            all=True,
            filters={"label": ["ministack=rds", f"cluster_id={cluster_id}"]},
        )
        assert len(containers) == 1
        container = containers[0]
        original_container_id = container.id

        rds.delete_db_instance(
            DBInstanceIdentifier=writer_id,
            SkipFinalSnapshot=True,
        )
        empty_cluster = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        assert empty_cluster["Status"] == "available"
        assert empty_cluster["DBClusterMembers"] == []

        container.reload()
        assert container.status == "exited"
        with pytest.raises((pymysql.err.OperationalError, OSError)):
            _aurora_connect(writer["Endpoint"])
        with pytest.raises(ClientError) as exc_info:
            rds_data.execute_statement(
                resourceArn=cluster["DBClusterArn"],
                secretArn=(
                    "arn:aws:secretsmanager:us-east-1:000000000000:secret:unused"
                ),
                sql="SELECT 1",
            )
        assert exc_info.value.response["Error"]["Code"] == "DatabaseUnavailableException"

        replacement_id = f"{cluster_id}-replacement"
        try:
            rds.create_db_instance(
                DBInstanceIdentifier=replacement_id,
                DBClusterIdentifier=cluster_id,
                DBInstanceClass="db.r6g.large",
                Engine="aurora-mysql",
            )
            replacement = _wait_for_instance(rds, replacement_id)
            container.reload()
            assert container.status == "running"
            assert container.id == original_container_id
            with _aurora_connect(replacement["Endpoint"]) as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id FROM durable_rows")
                    assert cursor.fetchone() == (7,)
        finally:
            try:
                rds.delete_db_instance(
                    DBInstanceIdentifier=replacement_id,
                    SkipFinalSnapshot=True,
                )
            except ClientError as e:
                if e.response["Error"]["Code"] != "DBInstanceNotFound":
                    raise
    containers = docker.from_env().containers.list(
        all=True,
        filters={"label": ["ministack=rds", f"cluster_id={cluster_id}"]},
    )
    assert containers == []


@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_aurora_stop_start_cluster_preserves_data(rds):
    import docker
    import pymysql

    with _live_cluster(rds) as (
        cluster_id,
        writer_id,
        reader_id,
        writer,
        _reader,
        _cluster,
    ):
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE stop_start_rows (id INT PRIMARY KEY)")
                cursor.execute("INSERT INTO stop_start_rows VALUES (42)")

        containers = docker.from_env().containers.list(
            all=True,
            filters={"label": ["ministack=rds", f"cluster_id={cluster_id}"]},
        )
        assert len(containers) == 1
        container = containers[0]
        original_container_id = container.id

        rds.stop_db_cluster(DBClusterIdentifier=cluster_id)
        stopped = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        assert stopped["Status"] == "stopped"
        for db_id in (writer_id, reader_id):
            instance = rds.describe_db_instances(
                DBInstanceIdentifier=db_id,
            )["DBInstances"][0]
            assert instance["DBInstanceStatus"] == "stopped"
        container.reload()
        assert container.status == "exited"
        with pytest.raises((pymysql.err.OperationalError, OSError)):
            _aurora_connect(writer["Endpoint"])

        rds.start_db_cluster(DBClusterIdentifier=cluster_id)
        writer = _wait_for_instance(rds, writer_id)
        _wait_for_instance(rds, reader_id)
        started = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        assert started["Status"] == "available"
        container.reload()
        assert container.status == "running"
        assert container.id == original_container_id
        with _aurora_connect(writer["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM stop_start_rows")
                assert cursor.fetchone() == (42,)


def test_rds_aurora_mysql_8_replication_command_is_stable_and_scoped(monkeypatch):
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import rds as m

    runs = []

    class FakeContainer:
        def __init__(self, name):
            self.id = f"container-{len(runs)}"
            self.name = name
            self.attrs = {"NetworkSettings": {"Networks": {}}}

        def reload(self):
            pass

    class FakeContainers:
        def run(self, **kwargs):
            runs.append(kwargs)
            return FakeContainer(kwargs["name"])

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_port_counter", [17000])
    monkeypatch.setattr(
        m,
        "_mysql_replication_secondary",
        lambda cluster: cluster.get("DBClusterIdentifier") == "global-secondary",
    )

    original_account = get_account_id()
    original_region = get_region()

    def command_for(
        account,
        region,
        cluster_id,
        engine="aurora-mysql",
        engine_version="8.0.mysql_aurora.3.10.3",
    ):
        set_request_account_id(account)
        set_request_region(region)
        cluster = {
            "DBClusterIdentifier": cluster_id,
            "Engine": engine,
            "EngineVersion": engine_version,
            "MasterUsername": "admin",
            "_MasterUserPassword": "password123",
            "DatabaseName": "mydb",
        }
        m._start_cluster_shared_container(cluster_id, cluster)
        return runs[-1]

    try:
        east_first = command_for("111111111111", "us-east-1", "global-primary")
        east_again = command_for("111111111111", "us-east-1", "global-primary")
        west = command_for("111111111111", "us-west-2", "global-secondary")
        other_account = command_for("222222222222", "us-east-1", "global-primary")
        mysql_57 = command_for(
            "111111111111",
            "us-east-1",
            "mysql-57-cluster",
            engine_version="5.7.mysql_aurora.2.12.6",
        )
        mysql_84 = command_for(
            "111111111111",
            "us-east-1",
            "mysql-84-cluster",
            engine_version="8.4.mysql_aurora.8.4.7",
        )
        postgres = command_for(
            "111111111111",
            "us-east-1",
            "postgres-cluster",
            engine="aurora-postgresql",
            engine_version="15.3",
        )
    finally:
        set_request_account_id(original_account)
        set_request_region(original_region)

    required_flags = {
        "--log-bin=mysql-bin",
        "--gtid-mode=ON",
        "--enforce-gtid-consistency=ON",
        "--log-replica-updates",
        f"--binlog-expire-logs-seconds={m._MYSQL_BINLOG_RETENTION_SECONDS}",
    }
    for run in (east_first, east_again, west, other_account):
        assert required_flags <= set(run["command"])

    def server_id(run):
        raw = next(
            arg.removeprefix("--server-id=")
            for arg in run["command"]
            if arg.startswith("--server-id=")
        )
        parsed = int(raw)
        assert 1 <= parsed <= 2**32 - 1
        return parsed

    assert server_id(east_first) == server_id(east_again)
    assert len(
        {
            server_id(east_first),
            server_id(west),
            server_id(other_account),
        }
    ) == 3
    for unsupported in (mysql_57, mysql_84, postgres):
        assert "command" not in unsupported
    assert "--binlog-expire-logs-seconds=0" not in east_first["command"]
    assert east_first["environment"]["MYSQL_USER"] == "admin"
    assert east_first["environment"]["MYSQL_DATABASE"] == "mydb"
    assert west["environment"] == {
        "MYSQL_ROOT_PASSWORD": "password123",
        "MYSQL_ROOT_HOST": "%",
    }


def _mysql_replication_unit_topology():
    writer = {
        "DBClusterIdentifier": "primary",
        "DBClusterArn": "arn:aws:rds:us-east-1:111111111111:cluster:primary",
        "Engine": "aurora-mysql",
        "EngineVersion": "8.0.mysql_aurora.3.10.3",
        "GlobalClusterIdentifier": "global-repl",
        "_mysql_gtid_initialized_at_creation": True,
        "_shared_container_ready": True,
        "_shared_internal_address": "172.20.0.10",
        "_shared_internal_port": 3306,
    }
    secondary = {
        "DBClusterIdentifier": "secondary",
        "DBClusterArn": "arn:aws:rds:us-west-2:111111111111:cluster:secondary",
        "Engine": "aurora-mysql",
        "EngineVersion": "8.0.mysql_aurora.3.10.3",
        "GlobalClusterIdentifier": "global-repl",
        "_mysql_gtid_initialized_at_creation": True,
        "_shared_container_ready": True,
        "_shared_internal_address": "172.20.0.20",
        "_shared_internal_port": 3306,
    }
    writer_member = {"DBClusterArn": writer["DBClusterArn"], "IsWriter": True}
    secondary_member = {
        "DBClusterArn": secondary["DBClusterArn"],
        "IsWriter": False,
    }
    global_cluster = {
        "GlobalClusterIdentifier": "global-repl",
        "GlobalClusterMembers": [writer_member, secondary_member],
    }
    return writer, secondary, writer_member, secondary_member, global_cluster


def _patch_mysql_replication_unit_topology(monkeypatch, m, topology):
    writer, secondary, writer_member, secondary_member, global_cluster = topology

    def member_for(cluster):
        member = writer_member if cluster is writer else secondary_member
        return global_cluster, member

    def resolve(member):
        return writer if member is writer_member else secondary

    monkeypatch.setattr(m, "_global_cluster_member_for_cluster", member_for)
    monkeypatch.setattr(m, "_resolve_global_member_cluster", resolve)
    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda _cluster: True)


@pytest.mark.parametrize(
    ("control_ready", "expected_user", "expected_password"),
    [
        (False, "root", "global-password"),
        (True, "rdsadmin", "ministack-rds-control"),
    ],
)
def test_rds_global_secondary_readiness_uses_bootstrap_state_credentials(
    monkeypatch,
    control_ready,
    expected_user,
    expected_password,
):
    """The real create-member readiness call distinguishes fresh and restored."""
    import threading

    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_region,
    )
    from ministack.services import rds as m

    account_id = get_account_id()
    original_region = get_region()
    topology = _mysql_replication_unit_topology()
    writer, secondary, _writer_member, _secondary_member, global_cluster = topology
    writer.update({
        "MasterUsername": "global_admin",
        "_MasterUserPassword": "global-password",
        "DatabaseName": "global_db",
    })
    secondary.update({
        "MasterUsername": "global_admin",
        "_MasterUserPassword": "global-password",
        "DatabaseName": "global_db",
        "DBClusterMembers": [],
        "Port": 3306,
    })
    if control_ready:
        secondary["_mysql_control_user_ready"] = True

    readiness_credentials = []
    readiness_finished = threading.Event()

    class FakeContainer:
        status = "running"

        def reload(self):
            pass

    class FakeContainers:
        def get(self, _container_id):
            return FakeContainer()

    class FakeDocker:
        containers = FakeContainers()

    def start_cluster(_cluster_id, cluster, remove_stale=False):
        assert remove_stale is False
        cluster.update({
            "_shared_container_id": "secondary-container",
            "_shared_container_epoch": 1,
            "_shared_container_ready": False,
            "_shared_endpoint": {"Address": "127.0.0.1", "Port": 3306},
            "_shared_internal_address": "172.20.0.20",
            "_shared_internal_port": 3306,
        })
        return {
            "started": True,
            "failed": False,
            "readiness_host": "127.0.0.1",
            "readiness_port": 3306,
            "container_epoch": 1,
        }

    def wait_for_ready(_host, _port, _engine, user, password, db_name, *_args):
        readiness_credentials.append((user, password, db_name))
        return True

    def configured(*_args):
        readiness_finished.set()

    m._instances.clear()
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._clusters.set_scoped(account_id, "us-east-1", "primary", writer)
        m._clusters.set_scoped(account_id, "us-west-2", "secondary", secondary)
        m._global_clusters["global-repl"] = global_cluster
        set_request_region("us-west-2")
        monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
        monkeypatch.setattr(m, "_start_cluster_shared_container", start_cluster)
        monkeypatch.setattr(m, "_wait_for_database_ready", wait_for_ready)
        monkeypatch.setattr(m, "_configure_or_defer_mysql_replication", configured)

        status, _, body = m._create_db_instance({
            "DBInstanceIdentifier": "secondary-reader",
            "DBClusterIdentifier": "secondary",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })

        assert status == 200, body
        assert readiness_finished.wait(timeout=1)
        assert readiness_credentials == [
            (expected_user, expected_password, None),
        ]
    finally:
        set_request_region(original_region)
        m._instances.clear()
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_mysql_replication_secondary_sql_is_idempotent(monkeypatch):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    ensured = []
    statements = []
    closed = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def close(self):
            closed.append("cursor")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            closed.append("connection")

    monkeypatch.setattr(
        m,
        "_ensure_mysql_replication_user",
        lambda cluster: ensured.append(cluster) or True,
    )
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is secondary else None,
    )

    assert m._configure_mysql_replication("secondary", secondary) is True
    assert m._configure_mysql_replication("secondary", secondary) is True

    assert ensured == [writer, writer]
    assert [statement for statement, _params in statements] == [
        "STOP REPLICA",
        (
            "CHANGE REPLICATION SOURCE TO "
            "SOURCE_HOST=%s, SOURCE_PORT=%s, SOURCE_USER=%s, "
            "SOURCE_PASSWORD=%s, SOURCE_AUTO_POSITION=1, "
            "GET_SOURCE_PUBLIC_KEY=1"
        ),
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ] * 2
    assert statements[1][1] == (
        writer["_shared_internal_address"],
        writer["_shared_internal_port"],
        m._MYSQL_REPLICATION_USER,
        m._MYSQL_REPLICATION_PASSWORD,
    )
    assert statements[5][1] == statements[1][1]
    assert closed == ["cursor", "connection"] * 2
    assert secondary["_mysql_replication_source_arn"] == writer["DBClusterArn"]
    secondary["_mysql_replication_detach_state"] = "resetting"
    assert m._configure_mysql_replication("secondary", secondary) is True
    assert "_mysql_replication_detach_state" not in secondary


def test_rds_mysql_replication_configures_from_explicit_source_without_role_lookup(
    monkeypatch,
):
    from ministack.services import rds as m

    writer, secondary, _writer_member, _secondary_member, _global = (
        _mysql_replication_unit_topology()
    )
    statements = []
    closed = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def close(self):
            closed.append("cursor")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            closed.append("connection")

    monkeypatch.setattr(
        m,
        "_global_cluster_member_for_cluster",
        lambda _cluster: pytest.fail("explicit-source configure consulted roles"),
    )
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is writer else None,
    )

    assert m._configure_mysql_replica_from_source(
        "primary",
        writer,
        secondary,
    ) is True

    assert [statement for statement, _params in statements] == [
        "STOP REPLICA",
        (
            "CHANGE REPLICATION SOURCE TO "
            "SOURCE_HOST=%s, SOURCE_PORT=%s, SOURCE_USER=%s, "
            "SOURCE_PASSWORD=%s, SOURCE_AUTO_POSITION=1, "
            "GET_SOURCE_PUBLIC_KEY=1"
        ),
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ]
    assert statements[1][1] == (
        secondary["_shared_internal_address"],
        secondary["_shared_internal_port"],
        m._MYSQL_REPLICATION_USER,
        m._MYSQL_REPLICATION_PASSWORD,
    )
    assert writer["_mysql_replication_source_arn"] == secondary["DBClusterArn"]
    assert closed == ["cursor", "connection"]


def test_rds_mysql_replication_restore_resets_once_then_is_idempotent(monkeypatch):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    secondary["_mysql_replication_source_arn"] = writer["DBClusterArn"]
    secondary["_mysql_replication_reset_pending"] = True
    statements = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is secondary else None,
    )

    assert m._configure_mysql_replication("secondary", secondary) is True
    assert "_mysql_replication_reset_pending" not in secondary
    assert m._configure_mysql_replication("secondary", secondary) is True

    assert [statement for statement, _params in statements] == [
        "STOP REPLICA",
        "RESET REPLICA ALL",
        (
            "CHANGE REPLICATION SOURCE TO "
            "SOURCE_HOST=%s, SOURCE_PORT=%s, SOURCE_USER=%s, "
            "SOURCE_PASSWORD=%s, SOURCE_AUTO_POSITION=1, "
            "GET_SOURCE_PUBLIC_KEY=1"
        ),
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
        "STOP REPLICA",
        (
            "CHANGE REPLICATION SOURCE TO "
            "SOURCE_HOST=%s, SOURCE_PORT=%s, SOURCE_USER=%s, "
            "SOURCE_PASSWORD=%s, SOURCE_AUTO_POSITION=1, "
            "GET_SOURCE_PUBLIC_KEY=1"
        ),
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ]
    assert sum(
        statement == "RESET REPLICA ALL" for statement, _params in statements
    ) == 1
    assert secondary["_mysql_replication_source_arn"] == writer["DBClusterArn"]


def test_rds_mysql_replication_writer_sweep_closes_reverse_readiness_race(
    monkeypatch,
):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    secondary["_shared_container_ready"] = True
    writer["_shared_container_ready"] = False
    scheduled = []
    statements = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is secondary else None,
    )
    monkeypatch.setattr(
        m,
        "_schedule_mysql_replication_retry",
        lambda cluster_id, cluster: scheduled.append((cluster_id, cluster)),
    )

    m._configure_or_defer_mysql_replication("secondary", secondary)
    assert scheduled == [("secondary", secondary)]
    assert statements == []

    writer["_shared_container_ready"] = True
    assert m._configure_mysql_replication("primary", writer) is True
    assert [statement for statement, _params in statements] == [
        "STOP REPLICA",
        (
            "CHANGE REPLICATION SOURCE TO "
            "SOURCE_HOST=%s, SOURCE_PORT=%s, SOURCE_USER=%s, "
            "SOURCE_PASSWORD=%s, SOURCE_AUTO_POSITION=1, "
            "GET_SOURCE_PUBLIC_KEY=1"
        ),
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ]
    assert secondary["_mysql_replication_source_arn"] == writer["DBClusterArn"]


def test_rds_mysql_replication_failure_is_retryable_and_closes_connections(
    monkeypatch,
    caplog,
):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    _writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    scheduled = []
    closed = []

    class FakeCursor:
        def execute(self, statement, params=None):
            if statement.startswith("CHANGE REPLICATION SOURCE"):
                raise RuntimeError("source is temporarily unavailable")

        def close(self):
            closed.append("cursor")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            closed.append("connection")

    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda _cluster: FakeConnection())
    monkeypatch.setattr(
        m,
        "_schedule_mysql_replication_retry",
        lambda cluster_id, cluster: scheduled.append((cluster_id, cluster)),
    )

    with caplog.at_level("WARNING"):
        m._configure_or_defer_mysql_replication("secondary", secondary)

    assert scheduled == [("secondary", secondary)]
    assert closed == ["cursor", "connection"]
    assert "_mysql_replication_source_arn" not in secondary
    assert "source is temporarily unavailable" in caplog.text


def test_rds_mysql_replication_retry_ignores_stale_container_epoch(monkeypatch):
    from ministack.services import rds as m

    cluster = {
        "DBClusterIdentifier": "secondary",
        "DBClusterArn": "arn:aws:rds:us-west-2:111111111111:cluster:secondary",
        "GlobalClusterIdentifier": "global-repl",
        "_shared_container_epoch": 7,
    }
    threads = []
    configured = []

    class FakeClusters:
        def get_scoped(self, _account_id, _region, _cluster_id):
            return cluster

    class DeferredThread:
        def __init__(self, target, args=(), daemon=None):
            self.target = target
            self.args = args
            threads.append(self)

        def start(self):
            pass

    monkeypatch.setattr(m, "_clusters", FakeClusters())
    monkeypatch.setattr(m.threading, "Thread", DeferredThread)
    monkeypatch.setattr(m.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(
        m,
        "_configure_mysql_replication",
        lambda cluster_id, current: configured.append((cluster_id, current)) or True,
    )

    m._schedule_mysql_replication_retry("secondary", cluster)
    assert cluster["_mysql_replication_retry_marker"] == (7, "global-repl")
    assert len(threads) == 1

    cluster["_shared_container_epoch"] = 8
    m._schedule_mysql_replication_retry("secondary", cluster)
    assert cluster["_mysql_replication_retry_marker"] == (8, "global-repl")
    assert len(threads) == 2

    threads[0].target(*threads[0].args)
    assert configured == []

    threads[1].target(*threads[1].args)
    assert configured == [("secondary", cluster)]
    assert "_mysql_replication_retry_marker" not in cluster


def test_rds_mysql_replication_retry_exhaustion_preserves_new_epoch_marker(
    monkeypatch,
):
    from ministack.services import rds as m

    cluster = {
        "DBClusterIdentifier": "secondary",
        "DBClusterArn": "arn:aws:rds:us-west-2:111111111111:cluster:secondary",
        "GlobalClusterIdentifier": "global-repl",
        "_shared_container_epoch": 7,
    }
    threads = []

    class FakeClusters:
        def get_scoped(self, _account_id, _region, _cluster_id):
            return cluster

    class DeferredThread:
        def __init__(self, target, args=(), daemon=None):
            self.target = target
            self.args = args
            threads.append(self)

        def start(self):
            pass

    class EpochHandoffLock:
        enters = 0

        def __enter__(self):
            self.enters += 1
            if self.enters == 2:
                cluster["_shared_container_epoch"] = 8
                cluster["_mysql_replication_retry_marker"] = (8, "global-repl")

        def __exit__(self, *_args):
            pass

    monkeypatch.setattr(m, "_clusters", FakeClusters())
    monkeypatch.setattr(m, "_shared_container_lock", EpochHandoffLock())
    monkeypatch.setattr(m.threading, "Thread", DeferredThread)
    monkeypatch.setattr(m.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(m, "_MYSQL_REPLICATION_RETRY_ATTEMPTS", 1)
    monkeypatch.setattr(m, "_configure_mysql_replication", lambda *_args: False)

    m._schedule_mysql_replication_retry("secondary", cluster)
    threads[0].target(*threads[0].args)

    assert cluster["_mysql_replication_retry_marker"] == (8, "global-repl")


def test_rds_mysql_replication_legacy_volume_fails_closed_on_global_attach():
    from ministack.services import rds as m

    cluster_id = "legacy-source"
    cluster = {
        "DBClusterIdentifier": cluster_id,
        "DBClusterArn": f"arn:aws:rds:us-east-1:000000000000:cluster:{cluster_id}",
        "Engine": "aurora-mysql",
        "EngineVersion": "8.0.mysql_aurora.3.10.3",
        "_shared_storage_initialized": True,
    }
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._clusters[cluster_id] = cluster

        status, _, body = m._create_global_cluster({
            "GlobalClusterIdentifier": "legacy-global",
            "SourceDBClusterIdentifier": cluster["DBClusterArn"],
        })

        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert b"predates GTID-at-creation tracking" in body
        assert "legacy-global" not in m._global_clusters
        assert "GlobalClusterIdentifier" not in cluster
    finally:
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_global_secondary_inherits_writer_credentials_and_database():
    from ministack.core.responses import (
        get_region,
        set_request_region,
    )
    from ministack.services import rds as m

    writer = {
        "DBClusterIdentifier": "primary",
        "DBClusterArn": "arn:aws:rds:us-east-1:000000000000:cluster:primary",
        "Engine": "aurora-mysql",
        "EngineVersion": "8.0.mysql_aurora.3.10.3",
        "MasterUsername": "global_admin",
        "_MasterUserPassword": "global-password",
        "DatabaseName": "global_db",
        "_mysql_gtid_initialized_at_creation": True,
    }
    global_cluster = {
        "GlobalClusterIdentifier": "global-repl",
        "Engine": writer["Engine"],
        "EngineVersion": writer["EngineVersion"],
        "GlobalClusterMembers": [
            {"DBClusterArn": writer["DBClusterArn"], "IsWriter": True},
        ],
    }
    m._clusters.clear()
    m._global_clusters.clear()
    original_region = get_region()
    try:
        m._clusters["primary"] = writer
        m._global_clusters["global-repl"] = global_cluster
        set_request_region("us-west-2")

        status, _, _body = m._create_db_cluster({
            "DBClusterIdentifier": "secondary",
            "Engine": "aurora-mysql",
            "EngineVersion": writer["EngineVersion"],
            "GlobalClusterIdentifier": "global-repl",
        })

        assert status == 200, _body
        secondary = m._clusters["secondary"]
        assert secondary["MasterUsername"] == "global_admin"
        assert secondary["_MasterUserPassword"] == "global-password"
        assert secondary["DatabaseName"] == "global_db"

        status, _, body = m._create_db_cluster({
            "DBClusterIdentifier": "conflicting-secondary",
            "Engine": "aurora-mysql",
            "EngineVersion": writer["EngineVersion"],
            "GlobalClusterIdentifier": "global-repl",
            "MasterUsername": "different_admin",
        })
        assert status == 400
        assert b"InvalidParameterValue" in body
        assert "conflicting-secondary" not in m._clusters
    finally:
        set_request_region(original_region)
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_deleting_last_global_secondary_instance_preserves_headless_applier(
    monkeypatch,
):
    from ministack.core.responses import get_account_id, get_region, set_request_region
    from ministack.services import rds as m

    account_id = get_account_id()
    original_region = get_region()
    writer, secondary, _writer_member, _secondary_member, global_cluster = (
        _mysql_replication_unit_topology()
    )
    secondary.update({
        "DBClusterMembers": [{
            "DBInstanceIdentifier": "secondary-reader",
            "IsClusterWriter": True,
        }],
        "_shared_storage_initialized": True,
        "_shared_container_id": "secondary-container",
    })
    instance = {
        "DBInstanceIdentifier": "secondary-reader",
        "DBInstanceClass": "db.r6g.large",
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "DBInstanceStatus": "available",
        "MasterUsername": "admin",
        "Endpoint": {"Address": "secondary", "Port": 3306},
        "AllocatedStorage": 1,
        "DBInstanceArn": (
            f"arn:aws:rds:us-west-2:{account_id}:db:secondary-reader"
        ),
        "DBClusterIdentifier": "secondary",
        "_shared_cluster_id": "secondary",
        "DeletionProtection": False,
    }
    stopped = []

    m._instances.clear()
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._clusters.set_scoped(account_id, "us-east-1", "primary", writer)
        m._clusters.set_scoped(account_id, "us-west-2", "secondary", secondary)
        m._instances.set_scoped(
            account_id,
            "us-west-2",
            "secondary-reader",
            instance,
        )
        m._global_clusters["global-repl"] = global_cluster
        set_request_region("us-west-2")
        monkeypatch.setattr(
            m,
            "_stop_cluster_shared_container",
            lambda cluster_id, cluster: stopped.append((cluster_id, cluster)),
        )

        status, _, body = m._delete_db_instance({
            "DBInstanceIdentifier": "secondary-reader",
            "SkipFinalSnapshot": "true",
        })

        assert status == 200, body
        assert stopped == []
        assert secondary["DBClusterMembers"] == []
        assert secondary["_shared_container_ready"] is True
        assert secondary["_mysql_headless_applier_required"] is True
    finally:
        set_request_region(original_region)
        m._instances.clear()
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_deleting_last_global_primary_instance_preserves_compute(monkeypatch):
    """A global writer keeps compute while secondaries still depend on it."""
    from ministack.core.responses import get_account_id
    from ministack.services import rds as m

    account_id = get_account_id()
    writer, secondary, _writer_member, _secondary_member, global_cluster = (
        _mysql_replication_unit_topology()
    )
    writer.update({
        "DBClusterMembers": [{
            "DBInstanceIdentifier": "primary-writer",
            "IsClusterWriter": True,
        }],
        "_shared_storage_initialized": True,
        "_shared_container_id": "primary-container",
    })
    instance = {
        "DBInstanceIdentifier": "primary-writer",
        "DBInstanceClass": "db.r6g.large",
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "DBInstanceStatus": "available",
        "MasterUsername": "admin",
        "AllocatedStorage": 1,
        "DBInstanceArn": f"arn:aws:rds:us-east-1:{account_id}:db:primary-writer",
        "DBClusterIdentifier": "primary",
        "_shared_cluster_id": "primary",
        "DeletionProtection": False,
    }
    stopped = []
    secondary_state = {
        key: secondary.get(key)
        for key in (
            "_shared_container_ready",
            "_mysql_replication_source_arn",
            "_mysql_replication_reset_pending",
        )
    }

    m._instances.clear()
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m._clusters.set_scoped(account_id, "us-east-1", "primary", writer)
        m._clusters.set_scoped(account_id, "us-west-2", "secondary", secondary)
        m._instances.set_scoped(
            account_id, "us-east-1", "primary-writer", instance,
        )
        m._global_clusters["global-repl"] = global_cluster
        monkeypatch.setattr(
            m,
            "_stop_cluster_shared_container",
            lambda cluster_id, cluster: stopped.append((cluster_id, cluster)),
        )

        status, _, body = m._delete_db_instance({
            "DBInstanceIdentifier": "primary-writer",
            "SkipFinalSnapshot": "true",
        })

        assert status == 200, body
        assert stopped == []
        assert writer["DBClusterMembers"] == []
        assert writer["_shared_container_id"] == "primary-container"
        assert {
            key: secondary.get(key) for key in secondary_state
        } == secondary_state
    finally:
        m._instances.clear()
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_restore_respawns_persisted_headless_secondary_applier(monkeypatch):
    import threading

    from ministack.core.responses import AccountRegionScopedDict, AccountScopedDict
    from ministack.services import rds as m

    account_id = "000000000000"
    writer_arn = f"arn:aws:rds:us-east-1:{account_id}:cluster:primary"
    secondary_arn = f"arn:aws:rds:us-west-2:{account_id}:cluster:secondary"
    writer = {
        "DBClusterIdentifier": "primary",
        "DBClusterArn": writer_arn,
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "GlobalClusterIdentifier": "global-repl",
        "MasterUsername": "admin",
        "_MasterUserPassword": "password123",
        "DatabaseName": "mydb",
        "DBClusterMembers": [],
    }
    secondary = {
        "DBClusterIdentifier": "secondary",
        "DBClusterArn": secondary_arn,
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "GlobalClusterIdentifier": "global-repl",
        "MasterUsername": "admin",
        "_MasterUserPassword": "password123",
        "DatabaseName": "mydb",
        "DBClusterMembers": [],
        "Port": 3306,
        "_shared_storage_initialized": True,
        "_shared_volume_name": "secondary-volume",
        "_shared_endpoint": {"Address": "127.0.0.1", "Port": 16020},
        "_mysql_gtid_initialized_at_creation": True,
        "_mysql_control_user_ready": True,
        "_mysql_replication_source_arn": writer_arn,
        "_mysql_headless_applier_required": True,
    }
    clusters = AccountRegionScopedDict()
    clusters.set_scoped(account_id, "us-east-1", "primary", writer)
    clusters.set_scoped(account_id, "us-west-2", "secondary", secondary)
    global_clusters = AccountScopedDict()
    global_clusters.set_scoped(account_id, None, "global-repl", {
        "GlobalClusterIdentifier": "global-repl",
        "GlobalClusterMembers": [
            {"DBClusterArn": writer_arn, "IsWriter": True},
            {"DBClusterArn": secondary_arn, "IsWriter": False},
        ],
    })
    started = []
    readiness_credentials = []
    configured = threading.Event()
    readiness_actions = []

    class FakeContainer:
        status = "running"

        def reload(self):
            pass

    class FakeContainers:
        def get(self, _container_id):
            return FakeContainer()

    class FakeDocker:
        containers = FakeContainers()

    def start_cluster(cluster_id, cluster, remove_stale=False):
        started.append((cluster_id, remove_stale))
        cluster.update({
            "_shared_container_id": "restored-headless-container",
            "_shared_container_epoch": 1,
            "_shared_container_ready": False,
            "_shared_endpoint": {"Address": "127.0.0.1", "Port": 16020},
            "_shared_internal_address": "172.20.0.20",
            "_shared_internal_port": 3306,
        })
        return {
            "started": True,
            "failed": False,
            "readiness_host": "127.0.0.1",
            "readiness_port": 16020,
            "container_epoch": 1,
        }

    def wait_for_ready(_host, _port, _engine, user, password, db_name, *_args):
        readiness_credentials.append((user, password, db_name))
        return True

    def configure(cluster_id, cluster):
        assert cluster_id == "secondary"
        assert cluster["_mysql_headless_applier_required"] is True
        readiness_actions.append("replication")
        configured.set()

    m._instances.clear()
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
        monkeypatch.setattr(m, "_start_cluster_shared_container", start_cluster)
        monkeypatch.setattr(m, "_wait_for_database_ready", wait_for_ready)
        monkeypatch.setattr(
            m,
            "_ensure_mysql_compatibility",
            lambda *_args, **_kwargs: readiness_actions.append("plugin") or True,
        )
        monkeypatch.setattr(m, "_configure_or_defer_mysql_replication", configure)

        m.load_persisted_state({
            "instances": AccountRegionScopedDict(),
            "clusters": clusters,
            "global_clusters": global_clusters,
        })

        assert configured.wait(timeout=1)
        assert started == [("secondary", True)]
        assert readiness_credentials == [
            (m._MYSQL_CONTROL_USER, m._MYSQL_CONTROL_PASSWORD, None),
        ]
        assert readiness_actions == ["plugin", "replication"]
        restored = m._clusters.get_scoped(
            account_id,
            "us-west-2",
            "secondary",
        )
        assert restored["_shared_container_ready"] is True
        assert restored["DBClusterMembers"] == []
    finally:
        m._instances.clear()
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_mysql_replication_detach_stops_resets_and_enables_writes(
    monkeypatch,
):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    _writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    secondary.update({
        "_shared_storage_initialized": True,
        "_mysql_replication_source_arn": "source-arn",
        "_mysql_replication_reset_pending": True,
        "_mysql_replication_retry_marker": (7, "global-repl"),
    })
    statements = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is secondary else None,
    )

    assert m._detach_mysql_replication("secondary", secondary) is True
    assert [statement for statement, _params in statements] == [
        "STOP REPLICA",
        "RESET REPLICA ALL",
        "SET GLOBAL super_read_only=OFF",
    ]
    assert secondary["_mysql_replication_detach_state"] == "reset"
    assert secondary["_mysql_replication_source_arn"] == "source-arn"

    m._clear_mysql_replication_metadata(secondary)
    assert "_mysql_replication_source_arn" not in secondary
    assert "_mysql_replication_reset_pending" not in secondary
    assert "_mysql_replication_retry_marker" not in secondary
    assert "_mysql_replication_detach_state" not in secondary


def test_rds_mysql_replication_channel_reset_is_role_independent_and_keeps_fence(
    monkeypatch,
):
    from ministack.services import rds as m

    writer, _secondary, _writer_member, _secondary_member, _global = (
        _mysql_replication_unit_topology()
    )
    writer["_shared_storage_initialized"] = True
    statements = []
    closed = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def close(self):
            closed.append("cursor")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            closed.append("connection")

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda _cluster: True)
    monkeypatch.setattr(
        m,
        "_mysql_replication_secondary",
        lambda _cluster: pytest.fail("channel reset consulted global role"),
    )
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is writer else None,
    )

    assert m._reset_mysql_replication_channel(
        "primary",
        writer,
        clear_super_read_only=False,
    ) is True

    assert [statement for statement, _params in statements] == [
        "STOP REPLICA",
        "RESET REPLICA ALL",
    ]
    assert writer["_mysql_replication_detach_state"] == "reset"
    assert closed == ["cursor", "connection"]


@pytest.mark.parametrize(
    ("clear_super_read_only", "expected_statements"),
    [
        (True, ["SHOW REPLICA STATUS", "SET GLOBAL super_read_only=OFF"]),
        (False, ["SHOW REPLICA STATUS"]),
    ],
)
def test_rds_mysql_replication_channel_reset_allows_missing_channel(
    monkeypatch,
    clear_super_read_only,
    expected_statements,
):
    from ministack.services import rds as m

    writer, _secondary, _writer_member, _secondary_member, _global = (
        _mysql_replication_unit_topology()
    )
    writer["_shared_storage_initialized"] = True
    statements = []
    closed = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))

        def fetchone(self):
            return None

        def close(self):
            closed.append("cursor")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            closed.append("connection")

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda _cluster: True)
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is writer else None,
    )

    assert m._reset_mysql_replication_channel(
        "primary",
        writer,
        clear_super_read_only=clear_super_read_only,
        allow_missing_channel=True,
    ) is True

    assert [statement for statement, _params in statements] == expected_statements
    assert writer["_mysql_replication_detach_state"] == "reset"
    assert closed == ["cursor", "connection"]


@pytest.mark.parametrize(
    "failed_statement",
    [
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ],
)
def test_rds_mysql_explicit_source_failure_can_be_reset_without_role_lookup(
    monkeypatch,
    failed_statement,
):
    from ministack.services import rds as m

    writer, secondary, _writer_member, _secondary_member, _global = (
        _mysql_replication_unit_topology()
    )
    writer["_shared_storage_initialized"] = True
    statements = []
    failure_remaining = [True]

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))
            if statement == failed_statement and failure_remaining[0]:
                failure_remaining[0] = False
                raise RuntimeError(f"failed once: {statement}")

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda _cluster: True)
    monkeypatch.setattr(
        m,
        "_mysql_replication_secondary",
        lambda _cluster: pytest.fail("channel operation consulted global role"),
    )
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is writer else None,
    )

    assert m._configure_mysql_replica_from_source(
        "primary",
        writer,
        secondary,
    ) is False
    assert "_mysql_replication_source_arn" not in writer

    reset_start = len(statements)
    assert m._reset_mysql_replication_channel(
        "primary",
        writer,
        clear_super_read_only=False,
    ) is True
    assert [statement for statement, _params in statements[reset_start:]] == [
        "STOP REPLICA",
        "RESET REPLICA ALL",
    ]
    assert writer["_mysql_replication_detach_state"] == "reset"


@pytest.mark.parametrize(
    "failed_statement",
    [
        "STOP REPLICA",
        "RESET REPLICA ALL",
        "SET GLOBAL super_read_only=OFF",
    ],
)
def test_rds_mysql_replication_detach_statement_failures_are_recoverable(
    monkeypatch,
    failed_statement,
):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    _writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    secondary.update({
        "_shared_storage_initialized": True,
        "_mysql_replication_source_arn": "source-arn",
    })
    statements = []
    closed = []

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))
            if statement == failed_statement:
                raise RuntimeError(f"failed: {statement}")

        def close(self):
            closed.append("cursor")

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            closed.append("connection")

    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda cluster: FakeConnection() if cluster is secondary else None,
    )
    rollback_attempts = []
    monkeypatch.setattr(
        m,
        "_configure_mysql_replication",
        lambda cluster_id, cluster: rollback_attempts.append(
            (cluster_id, cluster),
        ) or False,
    )

    assert m._detach_mysql_replication("secondary", secondary) is False
    assert secondary["_mysql_replication_detach_state"] == "requested"
    assert secondary["_mysql_replication_source_arn"] == "source-arn"
    assert rollback_attempts == [("secondary", secondary)]
    assert [statement for statement, _params in statements][-1] == failed_statement
    assert closed == ["cursor", "connection"]


@pytest.mark.parametrize(
    "failed_statement",
    [
        "STOP REPLICA",
        "RESET REPLICA ALL",
        "SET GLOBAL super_read_only=OFF",
    ],
)
def test_rds_mysql_replication_detach_failure_rolls_channel_back_atomically(
    monkeypatch,
    failed_statement,
):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    secondary.update({
        "_shared_storage_initialized": True,
        "_mysql_replication_source_arn": writer["DBClusterArn"],
    })
    statements = []
    failure_remaining = [True]

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))
            if statement == failed_statement and failure_remaining[0]:
                failure_remaining[0] = False
                raise RuntimeError(f"failed once: {statement}")

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda _cluster: FakeConnection())

    assert m._detach_mysql_replication("secondary", secondary) is False
    assert "_mysql_replication_detach_state" not in secondary
    assert secondary["_mysql_replication_source_arn"] == writer["DBClusterArn"]
    rollback_statements = [statement for statement, _params in statements]
    assert "CHANGE REPLICATION SOURCE TO " in rollback_statements[-3]
    assert rollback_statements[-2:] == [
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ]


@pytest.mark.parametrize(
    "rollback_failed_statement",
    [
        "START REPLICA",
        "SET GLOBAL super_read_only=ON",
    ],
)
def test_rds_mysql_replication_detach_partial_rollback_retries_from_requested(
    monkeypatch,
    rollback_failed_statement,
):
    from ministack.services import rds as m

    topology = _mysql_replication_unit_topology()
    writer, secondary, _writer_member, _secondary_member, _global = topology
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    secondary.update({
        "_shared_storage_initialized": True,
        "_mysql_replication_source_arn": writer["DBClusterArn"],
    })
    statements = []
    failures = {
        "SET GLOBAL super_read_only=OFF": 1,
        rollback_failed_statement: 1,
    }

    class FakeCursor:
        def execute(self, statement, params=None):
            statements.append((statement, params))
            if failures.get(statement, 0):
                failures[statement] -= 1
                raise RuntimeError(f"failed once: {statement}")

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda _cluster: FakeConnection())

    assert m._detach_mysql_replication("secondary", secondary) is False
    assert secondary["_mysql_replication_detach_state"] == "requested"
    assert secondary["_mysql_replication_source_arn"] == writer["DBClusterArn"]

    retry_start = len(statements)
    assert m._detach_mysql_replication("secondary", secondary) is True
    assert [statement for statement, _params in statements[retry_start:]] == [
        "STOP REPLICA",
        "RESET REPLICA ALL",
        "SET GLOBAL super_read_only=OFF",
    ]
    assert secondary["_mysql_replication_detach_state"] == "reset"


def test_rds_remove_global_secondary_keeps_membership_when_detach_fails(
    monkeypatch,
):
    from ministack.core.responses import (
        get_account_id,
        set_request_account_id,
    )
    from ministack.services import rds as m

    writer, secondary, writer_member, secondary_member, global_cluster = (
        _mysql_replication_unit_topology()
    )
    m._clusters.clear()
    m._global_clusters.clear()
    original_account = get_account_id()
    try:
        set_request_account_id("111111111111")
        m._clusters.set_scoped(
            "111111111111", "us-east-1", "primary", writer,
        )
        m._clusters.set_scoped(
            "111111111111", "us-west-2", "secondary", secondary,
        )
        m._global_clusters["global-repl"] = global_cluster
        monkeypatch.setattr(m, "_detach_mysql_replication", lambda *_args: False)

        status, _, body = m._remove_from_global_cluster({
            "GlobalClusterIdentifier": "global-repl",
            "DbClusterIdentifier": secondary["DBClusterArn"],
        })

        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert global_cluster["GlobalClusterMembers"] == [
            writer_member,
            secondary_member,
        ]
        assert secondary["GlobalClusterIdentifier"] == "global-repl"
    finally:
        set_request_account_id(original_account)
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_remove_headless_global_secondary_commits_detach_and_stops_applier(
    monkeypatch,
):
    from ministack.core.responses import get_account_id, set_request_account_id
    from ministack.services import rds as m

    original_account = get_account_id()
    account_id = "111111111111"
    writer, secondary, writer_member, _secondary_member, global_cluster = (
        _mysql_replication_unit_topology()
    )
    global_cluster.update({
        "GlobalClusterArn": (
            f"arn:aws:rds::{account_id}:global-cluster:global-repl"
        ),
        "GlobalClusterResourceId": "cluster-global-repl",
        "Engine": "aurora-mysql",
        "EngineVersion": DEFAULT_AURORA_MYSQL_ENGINE_VERSION,
        "Status": "available",
    })
    secondary.update({
        "DBClusterMembers": [],
        "_shared_storage_initialized": True,
        "_mysql_headless_applier_required": True,
        "_mysql_replication_source_arn": writer["DBClusterArn"],
        "_mysql_replication_detach_state": "reset",
    })
    stopped = []

    m._clusters.clear()
    m._global_clusters.clear()
    try:
        set_request_account_id(account_id)
        m._clusters.set_scoped(account_id, "us-east-1", "primary", writer)
        m._clusters.set_scoped(account_id, "us-west-2", "secondary", secondary)
        m._global_clusters["global-repl"] = global_cluster
        monkeypatch.setattr(m, "_detach_mysql_replication", lambda *_args: True)
        monkeypatch.setattr(
            m,
            "_stop_cluster_shared_container",
            lambda cluster_id, cluster: stopped.append((cluster_id, cluster)),
        )

        status, _, body = m._remove_from_global_cluster({
            "GlobalClusterIdentifier": "global-repl",
            "DbClusterIdentifier": secondary["DBClusterArn"],
        })

        assert status == 200, body
        assert global_cluster["GlobalClusterMembers"] == [writer_member]
        assert "GlobalClusterIdentifier" not in secondary
        assert "_mysql_headless_applier_required" not in secondary
        assert "_mysql_replication_source_arn" not in secondary
        assert "_mysql_replication_detach_state" not in secondary
        assert stopped == [("secondary", secondary)]
    finally:
        set_request_account_id(original_account)
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_mysql_writer_password_rotation_syncs_global_member_metadata(
    monkeypatch,
):
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import rds as m

    writer, secondary, _writer_member, _secondary_member, global_cluster = (
        _mysql_replication_unit_topology()
    )
    writer.update({
        "MasterUsername": "admin",
        "_MasterUserPassword": "old-password",
        "Status": "available",
        "Port": 3306,
        "DBClusterMembers": [{"DBInstanceIdentifier": "writer-instance"}],
        "_shared_container_id": "writer-container",
    })
    secondary.update({
        "MasterUsername": "admin",
        "_MasterUserPassword": "old-password",
        "DBClusterMembers": [{"DBInstanceIdentifier": "secondary-instance"}],
        "_shared_endpoint": {"Address": "secondary", "Port": 3306},
    })
    secondary_instance = {"DBInstanceIdentifier": "secondary-instance"}
    m._clusters.clear()
    m._global_clusters.clear()
    m._instances.clear()
    original_account = get_account_id()
    original_region = get_region()
    try:
        set_request_account_id("111111111111")
        set_request_region("us-east-1")
        m._clusters.set_scoped(
            "111111111111", "us-east-1", "primary", writer,
        )
        m._clusters.set_scoped(
            "111111111111", "us-west-2", "secondary", secondary,
        )
        m._global_clusters["global-repl"] = global_cluster
        m._instances.set_scoped(
            "111111111111",
            "us-west-2",
            "secondary-instance",
            secondary_instance,
        )
        monkeypatch.setattr(m, "_rotate_real_password", lambda *_args: True)

        status, _, _body = m._modify_db_cluster({
            "DBClusterIdentifier": "primary",
            "MasterUserPassword": "new-password",
        })

        assert status == 200
        assert writer["_MasterUserPassword"] == "new-password"
        assert secondary["_MasterUserPassword"] == "new-password"
        assert secondary_instance["_MasterUserPassword"] == "new-password"

        set_request_region("us-west-2")
        status, _, body = m._modify_db_cluster({
            "DBClusterIdentifier": "secondary",
            "MasterUserPassword": "secondary-only-password",
        })
        assert status == 400
        assert b"InvalidDBClusterStateFault" in body
        assert secondary["_MasterUserPassword"] == "new-password"
    finally:
        set_request_account_id(original_account)
        set_request_region(original_region)
        m._instances.clear()
        m._clusters.clear()
        m._global_clusters.clear()


@pytest.mark.parametrize("persisted_account", ["000000000000", "222222222222"])
def test_rds_restore_syncs_stale_secondary_credentials_from_global_writer(
    persisted_account,
):
    from ministack.core.responses import (
        AccountRegionScopedDict,
        AccountScopedDict,
        get_account_id,
    )
    from ministack.services import rds as m

    active_account = get_account_id()
    account_id = persisted_account
    assert active_account == "000000000000"
    writer_arn = f"arn:aws:rds:us-east-1:{account_id}:cluster:primary"
    secondary_arn = f"arn:aws:rds:us-west-2:{account_id}:cluster:secondary"
    writer = {
        "DBClusterIdentifier": "primary",
        "DBClusterArn": writer_arn,
        "Engine": "aurora-mysql",
        "EngineVersion": "8.0.mysql_aurora.3.10.3",
        "GlobalClusterIdentifier": "global-repl",
        "MasterUsername": "admin",
        "_MasterUserPassword": "rotated-password",
        "DatabaseName": "global_db",
        "DBClusterMembers": [],
    }
    secondary = {
        "DBClusterIdentifier": "secondary",
        "DBClusterArn": secondary_arn,
        "Engine": "aurora-mysql",
        "EngineVersion": "8.0.mysql_aurora.3.10.3",
        "GlobalClusterIdentifier": "global-repl",
        "MasterUsername": "stale-admin",
        "_MasterUserPassword": "stale-password",
        "DatabaseName": "stale_db",
        "DBClusterMembers": [],
    }
    clusters = AccountRegionScopedDict()
    clusters.set_scoped(account_id, "us-east-1", "primary", writer)
    clusters.set_scoped(account_id, "us-west-2", "secondary", secondary)
    global_clusters = AccountScopedDict()
    global_clusters.set_scoped(account_id, None, "global-repl", {
        "GlobalClusterIdentifier": "global-repl",
        "GlobalClusterMembers": [
            {"DBClusterArn": writer_arn, "IsWriter": True},
            {"DBClusterArn": secondary_arn, "IsWriter": False},
        ],
    })

    m._instances.clear()
    m._clusters.clear()
    m._global_clusters.clear()
    try:
        m.load_persisted_state({
            "instances": AccountRegionScopedDict(),
            "clusters": clusters,
            "global_clusters": global_clusters,
        })

        restored_secondary = m._clusters.get_scoped(
            account_id,
            "us-west-2",
            "secondary",
        )
        assert restored_secondary["MasterUsername"] == "admin"
        assert restored_secondary["_MasterUserPassword"] == "rotated-password"
        assert restored_secondary["DatabaseName"] == "global_db"
    finally:
        m._instances.clear()
        m._clusters.clear()
        m._global_clusters.clear()


def test_rds_mysql_control_user_is_local_and_used_for_replica_sql(monkeypatch):
    from ministack.services import rds as m

    cluster = {
        "DBClusterIdentifier": "secondary",
        "_mysql_control_user_ready": True,
        "_mysql_replication_status_grant_ready": True,
    }
    events = []
    connection_args = []
    monkeypatch.setattr(
        m, "_mysql_admin_connection", lambda _cluster: _mysql_test_connection(events),
    )

    assert m._ensure_mysql_control_user(cluster) is True
    assert events == []
    assert m._ensure_mysql_control_user(
        cluster, require_quiescence_grants=True,
    ) is True
    grant_count = len(events)
    statements = [event[1:] for event in events if isinstance(event, tuple)]
    assert [statement for statement, _params in statements] == [
        "SET SESSION sql_log_bin=0",
        (
            "CREATE USER IF NOT EXISTS %s@'%%' "
            "IDENTIFIED WITH mysql_native_password BY %s"
        ),
        "GRANT PROCESS, RELOAD, REPLICATION CLIENT ON *.* TO %s@'%%'",
        (
            "GRANT CONNECTION_ADMIN, REPLICATION_SLAVE_ADMIN, "
            "SYSTEM_VARIABLES_ADMIN, XA_RECOVER_ADMIN ON *.* TO %s@'%%'"
        ),
        "FLUSH PRIVILEGES",
    ]
    assert statements[2][1] == statements[3][1] == (m._MYSQL_CONTROL_USER,)
    assert cluster["_mysql_replication_status_grant_ready"] is True
    assert cluster["_mysql_writer_quiescence_grants_ready"] is True
    assert m._ensure_mysql_control_user(cluster) is True
    assert m._ensure_mysql_control_user(
        cluster, require_quiescence_grants=True,
    ) is True
    assert len(events) == grant_count

    cluster.pop("_mysql_replication_status_grant_ready")
    assert m._ensure_mysql_control_user(cluster) is True
    assert len(events) == grant_count * 2
    assert cluster["_mysql_replication_status_grant_ready"] is True

    monkeypatch.setattr(
        m,
        "_mysql_cluster_connection",
        lambda target, user, password: connection_args.append(
            (target, user, password),
        ) or _mysql_test_connection([]),
    )
    m._mysql_replication_connection(cluster)
    assert connection_args == [
        (cluster, m._MYSQL_CONTROL_USER, m._MYSQL_CONTROL_PASSWORD),
    ]


def _mysql_modified_transaction_row(state="RUNNING"):
    started = datetime.datetime(2026, 9, 1, 12, 0)
    return ("1840", state, started, 13, 0, 2, 13, "admin", "172.20.0.1:50000", "Sleep")


def _mysql_test_connection(events, rows=(), failure=None):
    class FakeCursor:
        def execute(self, statement, params=None):
            events.append(("execute", statement, params))
            if failure == "execute":
                raise RuntimeError("execute failed")

        def fetchall(self):
            events.append("fetchall")
            if failure == "fetch":
                raise RuntimeError("fetch failed")
            return rows

        def close(self):
            events.append("cursor.close")
            if failure == "cursor-close":
                raise RuntimeError("cursor close failed")

    class FakeConnection:
        def cursor(self):
            cursor = FakeCursor()
            cursor.connection = self
            return cursor

        def close(self):
            events.append("connection.close")
            if failure == "connection-close":
                raise RuntimeError("connection close failed")

    return FakeConnection()


@pytest.mark.parametrize("failure", ["cursor-close", "connection-close"])
def test_rds_mysql_control_user_does_not_publish_grants_after_close_failure(
    monkeypatch,
    failure,
):
    from ministack.services import rds as m

    cluster = {"_mysql_control_user_ready": True}
    monkeypatch.setattr(
        m, "_mysql_admin_connection",
        lambda _cluster: _mysql_test_connection([], failure=failure),
    )
    assert not m._ensure_mysql_control_user(
        cluster, require_quiescence_grants=True,
    )
    assert cluster == {"_mysql_control_user_ready": True}


def _patch_mysql_quiescence(monkeypatch, m, *, fence, normal, xa, gtid):
    for name, value in (
        ("_mysql_writer_fence_active", fence),
        ("_mysql_modified_transactions", normal),
        ("_mysql_prepared_xa_empty", xa),
        ("_capture_mysql_gtid_executed", gtid),
    ):
        monkeypatch.setattr(
            m,
            name,
            value if callable(value) else lambda _cluster, *, deadline=None, v=value: v,
        )


@pytest.mark.parametrize(("failure", "expected"), [(None, True), ("cursor-close", False)])
def test_rds_mysql_writer_fence_keeps_caller_connection(monkeypatch, failure, expected):
    from ministack.services import rds as m

    events = []
    conn = _mysql_test_connection(events, failure=failure)
    assert m._set_mysql_writer_fence(conn) is expected
    assert events[0] == ("execute", "SET GLOBAL super_read_only=ON", None)
    assert "cursor.close" in events
    assert "connection.close" not in events


def test_rds_mysql_writer_fence_recomputes_shared_deadline(monkeypatch):
    from ministack.services import rds as m

    conn = _mysql_test_connection([])
    monkeypatch.setattr(m.time, "monotonic", lambda: 104.0)

    assert m._set_mysql_writer_fence(conn, deadline=110.0) is True
    assert conn._read_timeout == conn._write_timeout == 6.0


@pytest.mark.parametrize(
    ("readback", "expected"),
    [
        (((1, 1),), True),
        (((0, 1),), False),
        (((1, 0),), False),
        (((True, True),), None),
        (None, None),
    ],
)
def test_rds_mysql_writer_fence_requires_exact_readback(monkeypatch, readback, expected):
    from ministack.services import rds as m

    queries = []
    monkeypatch.setattr(
        m,
        "_mysql_control_query",
        lambda _cluster, statement, *, deadline=None: (
            queries.append((statement, deadline)) or readback
        ),
    )
    assert m._mysql_writer_fence_active({}, deadline=10) is expected
    assert queries == [
        ("SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only", 10),
    ]


@pytest.mark.parametrize("failure", ["execute", "fetch", "cursor-close", "connection-close"])
def test_rds_mysql_control_query_failures_close_owned_resources(
    monkeypatch,
    failure,
):
    from ministack.services import rds as m

    events = []
    conn = _mysql_test_connection(events, rows=((1,),), failure=failure)
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda _cluster: conn)
    assert m._mysql_control_query({}, "SELECT 1") is None
    assert "cursor.close" in events
    assert "connection.close" in events


@pytest.mark.parametrize(("elapsed", "expected"), [(False, ((1,),)), (True, None)])
def test_rds_mysql_control_query_uses_remaining_deadline(
    monkeypatch,
    elapsed,
    expected,
):
    from ministack.services import rds as m

    after = 111.0 if elapsed else 104.0
    now = iter([100.0, after, after, after])
    events = []
    timeouts = []
    connections = []

    def connect(**kwargs):
        timeouts.append(kwargs)
        connection = _mysql_test_connection(events, rows=((1,),))
        connections.append(connection)
        return connection

    monkeypatch.setattr(m.time, "monotonic", lambda: next(now))
    monkeypatch.setitem(
        sys.modules, "pymysql", types.SimpleNamespace(connect=connect),
    )
    cluster = {"_shared_endpoint": {"Address": "writer", "Port": 3306}}
    assert m._mysql_control_query(cluster, "SELECT 1", deadline=110.0) == expected
    assert timeouts == [{
        "host": "writer",
        "port": 3306,
        "user": m._MYSQL_CONTROL_USER,
        "password": m._MYSQL_CONTROL_PASSWORD,
        "autocommit": True,
        "connect_timeout": 3,
        "read_timeout": 10.0,
        "write_timeout": 10.0,
    }]
    if not elapsed:
        assert connections[0]._read_timeout == 6.0
        assert connections[0]._write_timeout == 6.0
    assert events[-2:] == ["cursor.close", "connection.close"]


@pytest.mark.parametrize("state", ["RUNNING", "LOCK WAIT", "ROLLING BACK", "COMMITTING"])
def test_rds_mysql_modified_transactions_accept_documented_states(monkeypatch, state):
    from ministack.services import rds as m

    row = _mysql_modified_transaction_row(state)
    monkeypatch.setattr(m, "_mysql_control_query", lambda *_args, **_kwargs: (row,))
    assert m._mysql_modified_transactions({}) == (row,)


@pytest.mark.parametrize(
    "invalid",
    [
        "malformed",
        "unknown-state",
        "unhashable-state",
        "duplicate",
        "thread-mismatch",
        "zero-ids",
        "overlong-id",
        "query-error",
    ],
)
def test_rds_mysql_modified_transactions_fail_closed(monkeypatch, invalid):
    from ministack.services import rds as m

    row = _mysql_modified_transaction_row()
    if invalid == "malformed":
        rows = (row[:-1],)
    elif invalid == "unknown-state":
        rows = ((row[0], "PREPARED", *row[2:]),)
    elif invalid == "unhashable-state":
        rows = ((row[0], [], *row[2:]),)
    elif invalid == "duplicate":
        rows = (row, row)
    elif invalid == "thread-mismatch":
        rows = ((*row[:6], 14, *row[7:]),)
    elif invalid == "zero-ids":
        rows = ((*row[:3], 0, *row[4:6], 0, *row[7:]),)
    elif invalid == "overlong-id":
        rows = (("1" * 5000, *row[1:]),)
    else:
        rows = None
    monkeypatch.setattr(m, "_mysql_control_query", lambda *_args, **_kwargs: rows)
    assert m._mysql_modified_transactions({}) is None


@pytest.mark.parametrize(("rows", "expected"), [((), True), (((1, 4, 0, b"xid"),), False), (None, None)])
def test_rds_mysql_prepared_xa_inventory_fails_closed(monkeypatch, rows, expected):
    from ministack.services import rds as m

    statements = []
    monkeypatch.setattr(
        m,
        "_mysql_control_query",
        lambda _cluster, statement, *, deadline=None: (
            statements.append((statement, deadline)) or rows
        ),
    )
    assert m._mysql_prepared_xa_empty({}, deadline=10) is expected
    assert statements == [("XA RECOVER CONVERT XID", 10)]


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        ((("source:1-7",),), "source:1-7"),
        ((), None),
        ((("source:1",), ("source:2",)), None),
        ((("source:1", "extra"),), None),
        ((("",),), None),
        (((" source:1",),), None),
        (((1,),), None),
    ],
)
def test_rds_mysql_gtid_capture_requires_exact_value(monkeypatch, rows, expected):
    from ministack.services import rds as m

    calls = []
    monkeypatch.setattr(
        m,
        "_mysql_control_query",
        lambda _cluster, statement, *, deadline=None: (
            calls.append((statement, deadline)) or rows
        ),
    )
    assert m._capture_mysql_gtid_executed({}, deadline=10) == expected
    assert calls == [("SELECT @@GLOBAL.gtid_executed", 10)]


def test_rds_mysql_quiescence_orders_normal_xa_normal_before_gtid(monkeypatch):
    from ministack.services import rds as m

    events = []
    normal = iter([(), ()])
    _patch_mysql_quiescence(
        monkeypatch,
        m,
        fence=lambda _cluster, **_kwargs: events.append("fence") or True,
        normal=lambda _cluster, **_kwargs: events.append("normal") or next(normal),
        xa=lambda _cluster, **_kwargs: events.append("xa") or True,
        gtid=lambda _cluster, **_kwargs: events.append("gtid") or "source:1-7",
    )

    assert m._wait_for_mysql_writer_quiescence({}, 1) == "source:1-7"
    assert events == [
        "fence", "normal", "xa", "normal", "fence", "gtid", "fence",
    ]


def test_rds_mysql_quiescence_preserves_shared_deadline(monkeypatch):
    from ministack.services import rds as m

    deadlines = []
    normal = iter([(), ()])

    def result(value):
        return lambda _cluster, *, deadline=None: (
            deadlines.append(deadline) or (next(value) if hasattr(value, "__next__") else value)
        )

    _patch_mysql_quiescence(
        monkeypatch, m,
        fence=result(True), normal=result(normal), xa=result(True),
        gtid=result("source:1-7"),
    )

    assert m._wait_for_mysql_writer_quiescence(
        {}, 30, deadline=130.0,
    ) == "source:1-7"
    assert deadlines == [130.0] * 7


@pytest.mark.parametrize(("normal_results", "xa_result"), [
    ((None,), True), (((), None), True), (((), ()), None),
])
def test_rds_mysql_quiescence_inventory_error_suppresses_gtid(
    monkeypatch,
    normal_results,
    xa_result,
):
    from ministack.services import rds as m

    results = iter(normal_results)
    _patch_mysql_quiescence(
        monkeypatch, m, fence=True,
        normal=lambda *_args, **_kwargs: next(results), xa=xa_result,
        gtid=lambda *_args, **_kwargs: pytest.fail("captured GTID after inventory error"),
    )
    assert m._wait_for_mysql_writer_quiescence({}, 1) is None


@pytest.mark.parametrize("blocker", ["normal", "xa"])
def test_rds_mysql_quiescence_timeout_never_kills_or_resolves(monkeypatch, blocker):
    from ministack.services import rds as m

    row = _mysql_modified_transaction_row()
    statements = []
    sleeps = []
    now = iter([0.0, 0.4, 1.0])

    def query(_cluster, statement, *, deadline=None):
        statements.append(statement)
        if statement == "SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only":
            return ((1, 1),)
        if statement == m._MYSQL_MODIFIED_TRANSACTION_QUERY:
            return (row,) if blocker == "normal" else ()
        if statement == "XA RECOVER CONVERT XID":
            return ((1, 4, 0, b"xid"),)
        pytest.fail(f"unexpected control statement: {statement}")

    monkeypatch.setattr(m, "_mysql_control_query", query)
    monkeypatch.setattr(m.time, "monotonic", lambda: next(now))
    monkeypatch.setattr(m.time, "sleep", sleeps.append)
    assert m._wait_for_mysql_writer_quiescence({}, 1.0, 0.6) is None
    assert statements == [
        "SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only",
        m._MYSQL_MODIFIED_TRANSACTION_QUERY,
        *([] if blocker == "normal" else ["XA RECOVER CONVERT XID"]),
    ] * 2
    assert sleeps == [0.6]


@pytest.mark.parametrize(("timeout", "poll_interval"), [
    (0, 0.1), (float("nan"), 0.1), (float("inf"), 0.1),
    (float("-inf"), 0.1), (10**1000, 0.1), (1, 10**1000),
])
def test_rds_mysql_quiescence_rejects_invalid_duration(
    monkeypatch, timeout, poll_interval,
):
    from ministack.services import rds as m

    monkeypatch.setattr(
        m,
        "_mysql_writer_fence_active",
        lambda *_args, **_kwargs: pytest.fail("invalid timeout queried MySQL"),
    )
    assert m._wait_for_mysql_writer_quiescence({}, timeout, poll_interval) is None


@pytest.mark.parametrize(("fences", "gtid_calls"), [
    ([True, False], 0), ([True, True, False], 1),
])
def test_rds_mysql_quiescence_fence_loss_suppresses_result(
    monkeypatch,
    fences,
    gtid_calls,
):
    from ministack.services import rds as m

    fence_results = iter(fences)
    captured = []
    _patch_mysql_quiescence(
        monkeypatch,
        m,
        fence=lambda _cluster, **_kwargs: next(fence_results),
        normal=(),
        xa=True,
        gtid=lambda _cluster, **_kwargs: captured.append("gtid") or "source:1-7",
    )
    assert m._wait_for_mysql_writer_quiescence({}, 1) is None
    assert len(captured) == gtid_calls


def test_rds_mysql_quiescence_epoch_change_suppresses_result(monkeypatch):
    from ministack.services import rds as m

    cluster = {"_shared_container_epoch": 7}

    def capture(_cluster, *, deadline=None):
        cluster["_shared_container_epoch"] = 8
        return "source:1-7"

    _patch_mysql_quiescence(
        monkeypatch, m, fence=True, normal=(), xa=True, gtid=capture,
    )
    assert m._wait_for_mysql_writer_quiescence(cluster, 1) is None


def test_rds_mysql_writer_switch_state_round_trip_requires_repair():
    from ministack.services import rds as m

    gc_id = "persisted-switch"
    global_cluster = {
        "GlobalClusterIdentifier": gc_id,
        "GlobalClusterMembers": [],
        m._MYSQL_GLOBAL_SWITCHOVER_STATE: {
            "state": "in_progress",
            "source_arn": "source-arn",
            "target_arn": "target-arn",
        },
    }
    m._global_clusters.clear()
    m._global_clusters[gc_id] = global_cluster
    try:
        persisted = m.get_state()
        m._global_clusters.clear()

        m.load_persisted_state({
            "instances": {},
            "clusters": {},
            "global_clusters": persisted["global_clusters"],
        })

        restored = m._global_clusters[gc_id]
        marker = restored[m._MYSQL_GLOBAL_SWITCHOVER_STATE]
        assert marker == {
            "state": "repair_required",
            "source_arn": "source-arn",
            "target_arn": "target-arn",
        }
        assert m._active_mysql_global_writer_switch(restored) is marker
    finally:
        m._global_clusters.clear()


def test_rds_repair_containment_does_not_treat_docker_error_as_absent(
    monkeypatch,
):
    from ministack.services import rds as m

    class FailingContainers:
        def get(self, _identifier):
            raise TimeoutError("Docker daemon timed out")

    class FakeDocker:
        def __init__(self):
            self.containers = FailingContainers()

    cluster = {
        "DBClusterArn": (
            "arn:aws:rds:us-west-2:111111111111:cluster:repair-cluster"
        ),
        "_shared_container_id": "possibly-running-container",
    }
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())

    assert m._force_remove_cluster_compute_preserving_volume(
        "repair-cluster", cluster,
    ) is False
    assert cluster["_shared_container_id"] == "possibly-running-container"


def test_rds_repair_containment_uses_cluster_arn_scope(monkeypatch):
    from ministack.services import rds as m

    removed = []

    class NotFound(Exception):
        status_code = 404

    class Container:
        id = "target-container"
        labels = {
            "ministack": "rds",
            "cluster_id": "repair-cluster",
            "account_id": "111111111111",
            "region": "us-west-2",
        }

        def remove(self, **kwargs):
            removed.append(kwargs)

    container = Container()
    target_name = m._rds_cluster_docker_name(
        "repair-cluster", "111111111111", "us-west-2",
    )

    class Containers:
        def get(self, identifier):
            if not removed and identifier in (container.id, target_name):
                return container
            raise NotFound()

    class FakeDocker:
        def __init__(self):
            self.containers = Containers()

    cluster = {
        "DBClusterArn": (
            "arn:aws:rds:us-west-2:111111111111:cluster:repair-cluster"
        ),
        "_shared_container_id": container.id,
        "_shared_internal_address": "172.20.0.20",
        "_shared_internal_port": 3306,
    }
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())

    assert m._contain_cluster_compute_preserving_volume(
        "repair-cluster", cluster,
    ) is True
    assert removed == [{"force": True, "v": False}]
    assert cluster["_shared_container_id"] is None
    assert cluster["_shared_internal_address"] is None
    assert cluster["_shared_internal_port"] is None


def test_rds_member_status_update_uses_cluster_arn_scope():
    from ministack.services import rds as m

    instance_id = "same-name-member"
    east = {"DBInstanceIdentifier": instance_id, "DBInstanceStatus": "available"}
    west = {"DBInstanceIdentifier": instance_id, "DBInstanceStatus": "available"}
    m._instances.clear()
    try:
        m._instances.set_scoped(
            "111111111111", "us-east-1", instance_id, east,
        )
        m._instances.set_scoped(
            "111111111111", "us-west-2", instance_id, west,
        )
        cluster = {
            "DBClusterArn": (
                "arn:aws:rds:us-west-2:111111111111:cluster:repair-cluster"
            ),
            "DBClusterMembers": [{"DBInstanceIdentifier": instance_id}],
        }

        m._set_cluster_members_status(cluster, "failed")

        assert east["DBInstanceStatus"] == "available"
        assert west["DBInstanceStatus"] == "failed"
    finally:
        m._instances.clear()


def test_rds_cluster_refence_uses_one_total_deadline(monkeypatch):
    from ministack.services import rds as m

    class Connection:
        def close(self):
            pass

    deadlines = []
    monkeypatch.setattr(m.time, "monotonic", lambda: 100.0)
    monkeypatch.setattr(
        m,
        "_mysql_replication_connection",
        lambda _cluster, timeout: Connection() if timeout == 3 else None,
    )
    monkeypatch.setattr(
        m,
        "_set_mysql_writer_fence",
        lambda _conn, *, deadline: deadlines.append(deadline) or True,
    )
    monkeypatch.setattr(
        m,
        "_mysql_writer_fence_active",
        lambda _cluster, *, deadline: deadlines.append(deadline) or True,
    )

    assert m._set_mysql_cluster_fenced({}, timeout=3) is True
    assert deadlines == [103.0, 103.0]


def _mysql_switchover_unit_topology(monkeypatch, m):
    topology = _mysql_replication_unit_topology()
    writer, target, writer_member, target_member, global_cluster = topology
    for index, cluster in enumerate((writer, target), start=1):
        cluster.update({
            "_shared_storage_initialized": True,
            "_shared_container_id": f"container-{index}",
            "_shared_container_epoch": index,
            "Status": "available",
            "DBClusterMembers": [{"DBInstanceIdentifier": f"instance-{index}"}],
        })
    target["_mysql_replication_source_arn"] = writer["DBClusterArn"]
    global_cluster.update({
        "Engine": "aurora-mysql",
        "EngineVersion": writer["EngineVersion"],
        "GlobalClusterArn": "arn:aws:rds::111111111111:global-cluster:global-repl",
        "GlobalClusterResourceId": "cluster-globalrepl",
        "Status": "available",
    })
    clusters = {
        value: cluster
        for cluster in (writer, target)
        for value in (cluster["DBClusterIdentifier"], cluster["DBClusterArn"])
    }
    _patch_mysql_replication_unit_topology(monkeypatch, m, topology)
    monkeypatch.setattr(
        m, "_resolve_global_cluster",
        lambda identifier: global_cluster if identifier == "global-repl" else None,
    )
    monkeypatch.setattr(m, "_resolve_cluster", clusters.get)
    monkeypatch.setattr(m, "_resolve_cluster_in_request_region", clusters.get)
    monkeypatch.setattr(
        m, "_cluster_member_instances",
        lambda cluster: [{
            "DBInstanceIdentifier": cluster["DBClusterMembers"][0]["DBInstanceIdentifier"],
            "DBInstanceStatus": "available",
        }] if cluster.get("DBClusterMembers") else [],
    )
    monkeypatch.setattr(m, "_mysql_global_writer_switch_owners", {})
    monkeypatch.setattr(
        m, "_wait_for_mysql_replication_healthy", lambda *_a, **_k: True,
    )
    return topology


def _mysql_switchover_params(target="secondary"):
    return {
        "GlobalClusterIdentifier": "global-repl",
        "TargetDbClusterIdentifier": target,
    }


def test_rds_mysql_switchover_claim_is_durable_when_persistence_enabled(
    monkeypatch,
    tmp_path,
):
    from ministack.services import rds as m

    writer, target, _writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    m._global_clusters.clear()
    m._global_clusters["global-repl"] = global_cluster
    monkeypatch.setattr(m.persistence, "PERSIST_STATE", True)
    monkeypatch.setattr(m.persistence, "STATE_DIR", str(tmp_path))
    try:
        owner = m._claim_mysql_global_writer_switch(
            global_cluster, writer, target,
        )

        assert owner is not None
        marker = global_cluster[m._MYSQL_GLOBAL_SWITCHOVER_STATE]
        assert marker["operation_id"]
        persisted = m.persistence.load_state("rds")
        assert m._persisted_mysql_global_writer_switch_marker(
            persisted, global_cluster,
        ) == marker

        m._set_global_cluster_writer(global_cluster, target_member)
        assert m._finish_mysql_global_writer_switch(owner) is True
        persisted = m.persistence.load_state("rds")
        persisted_gc = m._persisted_mysql_global_writer_switch_cluster(
            persisted, global_cluster,
        )
        assert persisted_gc is not None
        assert m._MYSQL_GLOBAL_SWITCHOVER_STATE not in persisted_gc
        assert next(
            member
            for member in persisted_gc["GlobalClusterMembers"]
            if member["DBClusterArn"] == target["DBClusterArn"]
        )["IsWriter"] is True
    finally:
        m._mysql_global_writer_switch_owners.clear()
        m._global_clusters.clear()


def test_rds_mysql_switchover_claim_fails_closed_when_persistence_fails(
    monkeypatch,
):
    from ministack.services import rds as m

    writer, target, _writer_member, _target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    monkeypatch.setattr(m.persistence, "PERSIST_STATE", True)
    monkeypatch.setattr(m.persistence, "save_state", lambda *_args: None)
    monkeypatch.setattr(m.persistence, "load_state", lambda *_args: None)

    owner = m._claim_mysql_global_writer_switch(global_cluster, writer, target)

    assert owner is None
    assert m._MYSQL_GLOBAL_SWITCHOVER_STATE not in global_cluster
    assert m._mysql_global_writer_switch_owners == {}


def test_rds_mysql_switchover_finalization_failure_retains_repair_state(
    monkeypatch,
):
    from ministack.services import rds as m

    writer, target, _writer_member, _target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    persist_results = iter((True, False))
    monkeypatch.setattr(
        m,
        "_durably_persist_mysql_global_writer_switch_state",
        lambda _gc, _marker: next(persist_results),
    )

    owner = m._claim_mysql_global_writer_switch(global_cluster, writer, target)

    assert owner is not None
    assert m._finish_mysql_global_writer_switch(owner) is False
    assert m._active_mysql_global_writer_switch(global_cluster) is owner
    assert global_cluster[m._MYSQL_GLOBAL_SWITCHOVER_STATE] == {
        "state": "repair_required",
        "source_arn": writer["DBClusterArn"],
        "target_arn": target["DBClusterArn"],
        "operation_id": owner["operation_id"],
    }


@pytest.mark.parametrize(
    "invalid",
    [
        "current-writer", "third-member", "engine", "version", "storage",
        "headless", "unready", "status", "member",
    ],
)
def test_rds_switchover_requires_ready_two_member_mysql8_topology(
    monkeypatch,
    invalid,
):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    target_id = "secondary"
    if invalid == "current-writer":
        writer_member["IsWriter"] = False
        target_member["IsWriter"] = True
        target_id = "secondary"
    elif invalid == "third-member":
        global_cluster["GlobalClusterMembers"].append({
            "DBClusterArn": "arn:aws:rds:eu-west-1:111111111111:cluster:third",
            "IsWriter": False,
        })
    elif invalid == "engine":
        target["Engine"] = "aurora-postgresql"
    elif invalid == "version":
        target["EngineVersion"] = "8.0.mysql_aurora.3.11.1"
    elif invalid == "storage":
        target["_shared_storage_initialized"] = False
    elif invalid == "headless":
        target["DBClusterMembers"] = []
    elif invalid == "unready":
        target["_shared_container_ready"] = False
    elif invalid == "status":
        target["Status"] = "creating"
    else:
        monkeypatch.setattr(
            m, "_cluster_member_instances",
            lambda cluster: [{"DBInstanceStatus": "stopped"}]
            if cluster is target else [{"DBInstanceStatus": "available"}],
        )

    monkeypatch.setattr(
        m, "_ensure_mysql_control_user",
        lambda *_args, **_kwargs: pytest.fail("invalid topology reached MySQL"),
    )
    result = m._planned_mysql_global_writer_switch(
        _mysql_switchover_params(target_id),
    )
    assert result[0] == 400
    assert writer_member["IsWriter"] is (invalid != "current-writer")
    assert target_member["IsWriter"] is (invalid == "current-writer")


def test_rds_switchover_preserves_non_mysql_multi_member_metadata_behavior(
    monkeypatch,
):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    writer["Engine"] = target["Engine"] = "aurora-postgresql"
    global_cluster["Engine"] = "aurora-postgresql"
    global_cluster["GlobalClusterMembers"].append({
        "DBClusterArn": "arn:aws:rds:eu-west-1:111111111111:cluster:third",
        "IsWriter": False,
    })

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert result["Status"] == "switching-over"
    assert writer_member["IsWriter"] is False
    assert target_member["IsWriter"] is True


@pytest.mark.parametrize(
    "mode",
    [{}, {"Switchover": "true"}, {"AllowDataLoss": "false"}],
)
def test_rds_failover_lossless_modes_use_planned_switchover(monkeypatch, mode):
    from ministack.services import rds as m

    *_, global_cluster = _mysql_switchover_unit_topology(monkeypatch, m)
    calls = []
    monkeypatch.setattr(
        m,
        "_planned_mysql_global_writer_switch",
        lambda params: calls.append(params) or global_cluster,
    )
    monkeypatch.setattr(
        m,
        "_switch_global_cluster_writer",
        lambda *_args, **_kwargs: pytest.fail("lossless failover used metadata path"),
    )
    params = _mysql_switchover_params() | mode

    status, _headers, _body = m._failover_global_cluster(params)

    assert status == 200
    assert calls == [params]


def test_rds_switchover_orders_lossless_data_plane_before_metadata(monkeypatch):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    events = []

    class FenceConnection:
        def close(self):
            events.append("fence-close")

    monkeypatch.setattr(
        m, "_ensure_mysql_control_user",
        lambda cluster, **kwargs: events.append(
            ("control", cluster, kwargs.get("require_quiescence_grants", False)),
        ) or True,
    )
    monkeypatch.setattr(
        m, "_ensure_mysql_replication_user",
        lambda cluster, **_kwargs: events.append(("replication-user", cluster)) or True,
    )
    monkeypatch.setattr(
        m, "_mysql_writer_fence_active",
        lambda cluster, **_kwargs: events.append(("target-fenced", cluster)) or True,
    )
    monkeypatch.setattr(
        m,
        "_durably_persist_mysql_global_writer_switch_state",
        lambda _gc, marker: events.append(
            "persist-claim" if marker else "persist-final",
        ) or True,
    )
    monkeypatch.setattr(
        m, "_mysql_replication_connection",
        lambda cluster, **_kwargs: events.append(("fence-connect", cluster))
        or FenceConnection(),
    )
    monkeypatch.setattr(
        m, "_set_mysql_writer_fence",
        lambda _conn, **_kwargs: events.append("source-fence") or True,
    )
    monkeypatch.setattr(
        m, "_wait_for_mysql_writer_quiescence",
        lambda cluster, _timeout, **_kwargs: events.append(("drain", cluster)) or "source:1-9",
    )
    monkeypatch.setattr(
        m, "_wait_for_mysql_gtid",
        lambda cluster, gtid, _timeout, **_kwargs: events.append(("gtid", cluster, gtid)) or True,
    )
    monkeypatch.setattr(
        m, "_reset_mysql_replication_channel",
        lambda cluster_id, cluster, **kwargs: events.append(
            ("reset", cluster_id, cluster, kwargs["clear_super_read_only"]),
        ) or True,
    )

    def configure(cluster_id, replica, source, **_kwargs):
        assert writer_member["IsWriter"] is True
        assert target_member["IsWriter"] is False
        events.append(("configure", cluster_id, replica, source))
        replica["_mysql_replication_source_arn"] = source["DBClusterArn"]
        return True

    def healthy(replica, source, **_kwargs):
        events.append(("healthy", replica, source))
        return True

    def writable(cluster, **_kwargs):
        assert writer_member["IsWriter"] is False
        assert target_member["IsWriter"] is True
        events.append(("writable", cluster))
        return True

    monkeypatch.setattr(m, "_configure_mysql_replica_from_source", configure)
    monkeypatch.setattr(m, "_wait_for_mysql_replication_healthy", healthy)
    monkeypatch.setattr(m, "_set_mysql_cluster_writable", writable)
    monkeypatch.setattr(
        m, "_mysql_control_query",
        lambda cluster, *_args, **_kwargs: ((0, 0),) if cluster is target else None,
    )
    monkeypatch.setattr(m, "_sync_global_mysql_credentials", lambda *_args: None)
    response_lock_held = []
    original_response = m._global_cluster_writer_switch_response

    def response_under_lock(*args, **kwargs):
        acquired = []

        def try_lock():
            locked = m._shared_container_lock.acquire(blocking=False)
            acquired.append(locked)
            if locked:
                m._shared_container_lock.release()

        contender = threading.Thread(target=try_lock)
        contender.start()
        contender.join(timeout=1)
        assert not contender.is_alive()
        response_lock_held.append(not acquired[0])
        return original_response(*args, **kwargs)

    monkeypatch.setattr(
        m, "_global_cluster_writer_switch_response", response_under_lock,
    )

    status, _headers, body = m._switchover_global_cluster(
        _mysql_switchover_params(),
    )
    body = body.decode()

    assert status == 200
    assert "<Status>switching-over</Status>" in body
    assert f"<FromDbClusterArn>{writer['DBClusterArn']}</FromDbClusterArn>" in body
    assert f"<ToDbClusterArn>{target['DBClusterArn']}</ToDbClusterArn>" in body
    assert "<IsDataLossAllowed>false</IsDataLossAllowed>" in body
    assert global_cluster["Status"] == "available"
    assert writer_member["IsWriter"] is False
    assert target_member["IsWriter"] is True
    assert target_member["Readers"] == [writer["DBClusterArn"]]
    assert m._mysql_global_writer_switch_owners == {}
    assert m._MYSQL_GLOBAL_SWITCHOVER_STATE not in global_cluster
    assert response_lock_held == [True]
    assert [event[0] if isinstance(event, tuple) else event for event in events] == [
        "control", "control", "replication-user", "target-fenced",
        "persist-claim", "fence-connect", "source-fence", "drain",
        "fence-close", "gtid", "reset", "configure", "healthy", "writable",
        "target-fenced", "persist-final",
    ]
    assert ("reset", "secondary", target, False) in events
    assert ("configure", "primary", writer, target) in events


@pytest.mark.parametrize("committed", [False, True])
def test_rds_switchover_retry_recovers_restored_repair_marker(
    monkeypatch,
    committed,
):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    operation_id = "interrupted-operation"
    if committed:
        m._set_global_cluster_writer(global_cluster, target_member)
        writer["_mysql_replication_source_arn"] = target["DBClusterArn"]
        target.pop("_mysql_replication_source_arn", None)
    global_cluster[m._MYSQL_GLOBAL_SWITCHOVER_STATE] = {
        "state": "repair_required",
        "source_arn": writer["DBClusterArn"],
        "target_arn": target["DBClusterArn"],
        "operation_id": operation_id,
    }
    for cluster in (writer, target):
        cluster["_shared_container_ready"] = False
        cluster["Status"] = "creating"

    class FenceConnection:
        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_writer_fence_active", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m, "_mysql_replication_connection", lambda *_a, **_k: FenceConnection(),
    )
    monkeypatch.setattr(m, "_set_mysql_writer_fence", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m, "_wait_for_mysql_writer_quiescence",
        lambda *_a, **_k: "source:1-9",
    )
    monkeypatch.setattr(m, "_wait_for_mysql_gtid", lambda *_a, **_k: True)

    reset_calls = []
    monkeypatch.setattr(
        m,
        "_reset_mysql_replication_channel",
        lambda *_a, **kwargs: reset_calls.append(kwargs) or True,
    )

    def configure(_cluster_id, replica, source, **_kwargs):
        replica["_mysql_replication_source_arn"] = source["DBClusterArn"]
        return True

    monkeypatch.setattr(m, "_configure_mysql_replica_from_source", configure)
    monkeypatch.setattr(m, "_wait_for_mysql_replication_healthy", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_set_mysql_cluster_writable", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_control_query", lambda *_a, **_k: ((0, 0),))
    monkeypatch.setattr(m, "_sync_global_mysql_credentials", lambda *_a: None)
    monkeypatch.setattr(
        m,
        "_durably_persist_mysql_global_writer_switch_state",
        lambda _gc, expected: expected is None,
    )

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert isinstance(result, dict)
    assert writer_member["IsWriter"] is False
    assert target_member["IsWriter"] is True
    assert m._MYSQL_GLOBAL_SWITCHOVER_STATE not in global_cluster
    assert m._mysql_global_writer_switch_owners == {}
    if committed:
        assert reset_calls == []
    else:
        assert reset_calls and reset_calls[0]["allow_missing_channel"] is True


@pytest.mark.parametrize(
    "failure",
    ["drain", "gtid", "target-reset", "reverse", "reverse-health", "commit-gate"],
)
def test_rds_switchover_failure_restores_original_topology(monkeypatch, failure):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    events = []

    class FenceConnection:
        def close(self):
            events.append("fence-close")

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_writer_fence_active", lambda _cluster, **_kwargs: True)
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: FenceConnection())
    monkeypatch.setattr(m, "_set_mysql_writer_fence", lambda _conn, **_kwargs: True)
    monkeypatch.setattr(
        m, "_wait_for_mysql_writer_quiescence",
        lambda *_args, **_kwargs: None if failure == "drain" else "source:1-9",
    )
    monkeypatch.setattr(
        m, "_wait_for_mysql_gtid",
        lambda *_args, **_kwargs: failure != "gtid",
    )

    def reset(cluster_id, cluster, **kwargs):
        events.append((
            "reset", cluster_id, cluster,
            kwargs.get("allow_missing_channel", False),
        ))
        if failure == "target-reset" and cluster is target:
            raise RuntimeError("target reset failed")
        return True

    def configure(cluster_id, replica, source, **_kwargs):
        events.append(("configure", cluster_id, replica, source))
        if failure == "reverse" and replica is writer and source is target:
            return False
        if failure == "commit-gate" and replica is writer:
            target["_shared_container_ready"] = False
        elif failure == "commit-gate" and replica is target:
            target["_shared_container_ready"] = True
        replica["_mysql_replication_source_arn"] = source["DBClusterArn"]
        return True

    monkeypatch.setattr(m, "_reset_mysql_replication_channel", reset)
    monkeypatch.setattr(m, "_configure_mysql_replica_from_source", configure)

    def healthy(replica, source, **_kwargs):
        events.append(("healthy", replica, source))
        return not (failure == "reverse-health" and replica is writer)

    monkeypatch.setattr(m, "_wait_for_mysql_replication_healthy", healthy)
    monkeypatch.setattr(
        m, "_set_mysql_cluster_writable",
        lambda cluster, **_kwargs: events.append(("writable", cluster)) or True,
    )

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert result[0] == 400
    assert writer_member["IsWriter"] is True
    assert target_member["IsWriter"] is False
    assert global_cluster["Status"] == "available"
    assert m._mysql_global_writer_switch_owners == {}
    assert [event for event in events if isinstance(event, tuple)][-1] == (
        "writable", writer,
    )
    if failure in ("target-reset", "reverse", "reverse-health", "commit-gate"):
        assert ("configure", "secondary", target, writer) in events
    if failure in ("reverse", "reverse-health", "commit-gate"):
        configure_index = events.index(("configure", "secondary", target, writer))
        assert events[configure_index - 1] == ("reset", "primary", writer, True)
    if failure == "reverse-health":
        assert [event for event in events if event[0] == "healthy"] == [
            ("healthy", writer, target),
            ("healthy", target, writer),
        ]


@pytest.mark.parametrize(
    "failure", ["write-enable", "source-fence", "persist-final"],
)
def test_rds_switchover_post_commit_failure_secures_both_members(monkeypatch, failure):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )

    class FenceConnection:
        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m,
        "_mysql_writer_fence_active",
        lambda cluster, **_kwargs: not (
            failure == "source-fence" and cluster is writer
        ),
    )
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: FenceConnection())
    monkeypatch.setattr(m, "_set_mysql_writer_fence", lambda _conn, **_kwargs: True)
    monkeypatch.setattr(m, "_wait_for_mysql_writer_quiescence", lambda *_a, **_k: "source:1-9")
    monkeypatch.setattr(m, "_wait_for_mysql_gtid", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_reset_mysql_replication_channel", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m, "_configure_mysql_replica_from_source", lambda *_a, **_k: True,
    )
    write_attempts = []
    monkeypatch.setattr(
        m, "_set_mysql_cluster_writable",
        lambda cluster, **_kwargs: write_attempts.append(cluster)
        or failure != "write-enable",
    )
    secured = []
    monkeypatch.setattr(
        m,
        "_fence_or_contain_mysql_cluster",
        lambda cluster: secured.append(cluster) or "fenced",
    )
    monkeypatch.setattr(m, "_sync_global_mysql_credentials", lambda *_args: None)
    monkeypatch.setattr(
        m,
        "_durably_persist_mysql_global_writer_switch_state",
        lambda _gc, marker: not (failure == "persist-final" and marker is None),
    )

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert result[0] == 400
    assert writer_member["IsWriter"] is False
    assert target_member["IsWriter"] is True
    assert write_attempts == [target]
    assert secured == [writer, target]
    owner = m._active_mysql_global_writer_switch(global_cluster)
    assert owner is not None and owner["state"] == "repair_required"
    assert global_cluster[m._MYSQL_GLOBAL_SWITCHOVER_STATE]["state"] == (
        "repair_required"
    )
    assert global_cluster["Status"] == "available"
    assert b"<Status>switching-over</Status>" in m._describe_global_clusters({
        "GlobalClusterIdentifier": "global-repl",
    })[2]


def test_rds_switchover_sync_failure_keeps_committed_topology_fenced(monkeypatch):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    events = []

    class FenceConnection:
        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_writer_fence_active", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m, "_mysql_replication_connection", lambda *_a, **_k: FenceConnection(),
    )
    monkeypatch.setattr(m, "_set_mysql_writer_fence", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m, "_wait_for_mysql_writer_quiescence", lambda *_a, **_k: "source:1-9",
    )
    monkeypatch.setattr(m, "_wait_for_mysql_gtid", lambda *_a, **_k: True)
    monkeypatch.setattr(
        m,
        "_reset_mysql_replication_channel",
        lambda _cluster_id, cluster, **_kwargs: events.append(("reset", cluster))
        or True,
    )
    monkeypatch.setattr(
        m,
        "_configure_mysql_replica_from_source",
        lambda _cluster_id, replica, source, **_kwargs: events.append(
            ("configure", replica, source),
        ) or True,
    )
    monkeypatch.setattr(
        m,
        "_set_mysql_cluster_writable",
        lambda cluster, **_kwargs: events.append(("writable", cluster)) or True,
    )

    def fail_sync(*_args):
        raise RuntimeError("credential sync failed")

    monkeypatch.setattr(m, "_sync_global_mysql_credentials", fail_sync)

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert result[0] == 400
    assert writer_member["IsWriter"] is False
    assert target_member["IsWriter"] is True
    assert events == [("reset", target), ("configure", writer, target)]
    owner = m._active_mysql_global_writer_switch(global_cluster)
    assert owner is not None and owner["state"] == "repair_required"
    assert global_cluster[m._MYSQL_GLOBAL_SWITCHOVER_STATE]["state"] == (
        "repair_required"
    )
    assert global_cluster["Status"] == "available"
    assert b"<Status>switching-over</Status>" in m._describe_global_clusters({
        "GlobalClusterIdentifier": "global-repl",
    })[2]


@pytest.mark.parametrize(
    "rollback_failure",
    [
        "source-reset", "target-restore", "target-health", "target-fence",
        "source-writable", "final-persist",
    ],
)
def test_rds_switchover_failed_compensation_retains_owner(
    monkeypatch,
    rollback_failure,
):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )

    class FenceConnection:
        def close(self):
            pass

    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_ensure_mysql_replication_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_writer_fence_active", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: FenceConnection())
    monkeypatch.setattr(m, "_set_mysql_writer_fence", lambda _conn, **_kwargs: True)
    monkeypatch.setattr(m, "_wait_for_mysql_writer_quiescence", lambda *_a, **_k: "source:1-9")
    monkeypatch.setattr(m, "_wait_for_mysql_gtid", lambda *_a, **_k: True)
    def reset(_cluster_id, cluster, **_kwargs):
        if rollback_failure == "source-reset" and cluster is writer:
            raise RuntimeError("source reset failed")
        return True

    monkeypatch.setattr(m, "_reset_mysql_replication_channel", reset)

    configured = []
    def configure(_cluster_id, replica, _source, **_kwargs):
        configured.append(replica)
        if replica is writer:
            return False
        return rollback_failure != "target-restore"

    monkeypatch.setattr(m, "_configure_mysql_replica_from_source", configure)
    monkeypatch.setattr(
        m,
        "_wait_for_mysql_replication_healthy",
        lambda replica, _source, **_kwargs: not (
            rollback_failure == "target-health" and replica is target
        ),
    )
    writable = []
    monkeypatch.setattr(
        m, "_set_mysql_cluster_writable",
        lambda cluster, **_kwargs: writable.append(cluster)
        or rollback_failure != "source-writable",
    )
    target_safety = []
    if rollback_failure in ("target-fence", "final-persist"):
        monkeypatch.setattr(
            m,
            "_fence_or_contain_mysql_cluster",
            lambda cluster: target_safety.append(cluster) or (
                "contained" if rollback_failure == "target-fence" else "fenced"
            ),
        )
    monkeypatch.setattr(
        m,
        "_durably_persist_mysql_global_writer_switch_state",
        lambda _gc, marker: not (
            rollback_failure == "final-persist" and marker is None
        ),
    )

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert result[0] == 400
    assert writer_member["IsWriter"] is True
    assert target_member["IsWriter"] is False
    assert target in configured
    assert writable == (
        []
        if rollback_failure in (
            "source-reset", "target-restore", "target-health", "target-fence",
        )
        else [writer]
    )
    assert target_safety == (
        [target]
        if rollback_failure == "target-fence"
        else [target, writer, target]
        if rollback_failure == "final-persist"
        else []
    )
    owner = m._active_mysql_global_writer_switch(global_cluster)
    assert owner is not None and owner["state"] == "repair_required"
    marker = global_cluster[m._MYSQL_GLOBAL_SWITCHOVER_STATE]
    assert marker["state"] == "repair_required"
    assert marker["source_arn"] == writer["DBClusterArn"]
    assert marker["target_arn"] == target["DBClusterArn"]
    m._mysql_global_writer_switch_owners.clear()
    assert m._active_mysql_global_writer_switch(global_cluster) is marker
    assert m._mysql_global_writer_switch_mutation_error(writer)[0] == 400
    assert global_cluster["Status"] == "available"
    assert b"<Status>switching-over</Status>" in m._describe_global_clusters({
        "GlobalClusterIdentifier": "global-repl",
    })[2]


def test_rds_switchover_deadline_starts_before_preflight(monkeypatch):
    from ministack.services import rds as m

    _mysql_switchover_unit_topology(monkeypatch, m)
    now = [100.0]
    deadlines = []
    monkeypatch.setattr(m.time, "monotonic", lambda: now[0])

    def ensure_control(*_args, **kwargs):
        deadlines.append(kwargs["deadline"])
        now[0] += 2
        return len(deadlines) == 1

    monkeypatch.setattr(m, "_ensure_mysql_control_user", ensure_control)

    result = m._planned_mysql_global_writer_switch(_mysql_switchover_params())

    assert result[0] == 400
    assert deadlines == [130.0, 130.0]


def test_rds_switchover_initial_lock_respects_deadline(monkeypatch):
    from ministack.services import rds as m

    _mysql_switchover_unit_topology(monkeypatch, m)
    acquired = threading.Event()
    release = threading.Event()

    def hold_lifecycle_lock():
        with m._shared_container_lock:
            acquired.set()
            release.wait(timeout=1)

    holder = threading.Thread(target=hold_lifecycle_lock)
    holder.start()
    assert acquired.wait(timeout=1)
    monkeypatch.setattr(m, "_MYSQL_GLOBAL_SWITCHOVER_TIMEOUT", 0.02)
    monkeypatch.setattr(
        m,
        "_resolve_global_writer_switch",
        lambda *_a, **_k: pytest.fail("timed-out request resolved topology"),
    )

    try:
        started = time.monotonic()
        result = m._planned_mysql_global_writer_switch(
            _mysql_switchover_params(),
        )
        elapsed = time.monotonic() - started
    finally:
        release.set()
        holder.join(timeout=1)

    assert result[0] == 400
    assert elapsed < 0.5
    assert not holder.is_alive()


def test_rds_switchover_lock_deadline_never_claims_owner(monkeypatch):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    acquired = threading.Event()
    release = threading.Event()
    holder = None

    def hold_lifecycle_lock():
        with m._shared_container_lock:
            acquired.set()
            release.wait(timeout=1)

    def ensure_replication_user(*_args, **_kwargs):
        nonlocal holder
        holder = threading.Thread(target=hold_lifecycle_lock)
        holder.start()
        assert acquired.wait(timeout=1)
        return True

    monkeypatch.setattr(m, "_MYSQL_GLOBAL_SWITCHOVER_TIMEOUT", 0.02)
    monkeypatch.setattr(m, "_ensure_mysql_control_user", lambda *_a, **_k: True)
    monkeypatch.setattr(m, "_ensure_mysql_replication_user", ensure_replication_user)
    monkeypatch.setattr(m, "_mysql_writer_fence_active", lambda *_a, **_k: True)

    try:
        result = m._planned_mysql_global_writer_switch(
            _mysql_switchover_params(),
        )
    finally:
        release.set()
        if holder:
            holder.join(timeout=1)

    assert result[0] == 400
    assert m._active_mysql_global_writer_switch(global_cluster) is None
    assert writer_member["IsWriter"] is True
    assert target_member["IsWriter"] is False
    assert writer.get("_mysql_replication_source_arn") is None
    assert target["_mysql_replication_source_arn"] == writer["DBClusterArn"]


def test_rds_mysql_gtid_wait_recomputes_shared_deadline(monkeypatch):
    from ministack.services import rds as m

    now = [100.0]
    observed = {}
    monkeypatch.setattr(m.time, "monotonic", lambda: now[0])

    class Cursor:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, statement, params):
            observed["sql"] = (statement, params)

        def fetchone(self):
            return (0,)

        def close(self):
            pass

    class Connection:
        def cursor(self):
            now[0] += 4
            return Cursor(self)

        def close(self):
            pass

    def connect(_cluster, *, timeout):
        observed["connect_timeout"] = timeout
        return Connection()

    monkeypatch.setattr(m, "_mysql_replication_connection", connect)

    assert m._wait_for_mysql_gtid(
        {"DBClusterIdentifier": "secondary"}, "source:1-9", 30,
        deadline=130.0,
    ) is True
    assert observed["connect_timeout"] == 30.0
    assert observed["sql"][1] == ("source:1-9", 26.0)


def test_rds_mysql_replication_health_waits_for_expected_running_source(monkeypatch):
    from ministack.services import rds as m

    rows = iter([
        ("Connecting", "Yes", "172.20.0.20", 3306),
        ("Yes", "Yes", "172.20.0.20", 3306),
    ])
    statements = []
    sleeps = []

    class Cursor:
        description = [
            ("Replica_IO_Running",),
            ("Replica_SQL_Running",),
            ("Source_Host",),
            ("Source_Port",),
        ]

        def __init__(self, connection):
            self.connection = connection

        def execute(self, statement):
            statements.append(statement)

        def fetchone(self):
            return next(rows)

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor(self)

        def close(self):
            pass

    monkeypatch.setattr(
        m, "_mysql_replication_connection", lambda *_a, **_k: Connection(),
    )
    monkeypatch.setattr(m.time, "sleep", sleeps.append)
    monkeypatch.setattr(m.time, "monotonic", lambda: 100.0)

    assert m._wait_for_mysql_replication_healthy(
        {"DBClusterIdentifier": "primary"},
        {"_shared_internal_address": "172.20.0.20", "_shared_internal_port": 3306},
        deadline=130.0,
    ) is True
    assert statements == ["SHOW REPLICA STATUS"] * 2
    assert sleeps == [m._MYSQL_REPLICATION_RETRY_INTERVAL]


def test_rds_mysql_replication_health_rejects_wrong_source_at_deadline(monkeypatch):
    from ministack.services import rds as m

    now = iter([100.0, 100.0, 130.0])

    class Cursor:
        description = [
            ("Replica_IO_Running",),
            ("Replica_SQL_Running",),
            ("Source_Host",),
            ("Source_Port",),
        ]

        def __init__(self, connection):
            self.connection = connection

        def execute(self, _statement):
            pass

        def fetchone(self):
            return ("Yes", "Yes", "unexpected", 3306)

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor(self)

        def close(self):
            pass

    monkeypatch.setattr(
        m, "_mysql_replication_connection", lambda *_a, **_k: Connection(),
    )
    monkeypatch.setattr(m.time, "monotonic", lambda: next(now))
    monkeypatch.setattr(
        m.time, "sleep", lambda *_a: pytest.fail("expired health check slept"),
    )

    assert m._wait_for_mysql_replication_healthy(
        {"DBClusterIdentifier": "primary"},
        {"_shared_internal_address": "172.20.0.20", "_shared_internal_port": 3306},
        deadline=130.0,
    ) is False


@pytest.mark.parametrize("mutation", ["password", "topology", "failover"])
def test_rds_active_switchover_rejects_mutation(monkeypatch, mutation):
    from ministack.services import rds as m

    writer, target, writer_member, target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    with m._shared_container_lock:
        owner = m._claim_mysql_global_writer_switch(global_cluster, writer, target)
    if mutation == "password":
        result = m._modify_db_cluster({
            "DBClusterIdentifier": "primary",
            "MasterUserPassword": "changed-password",
        })
    elif mutation == "topology":
        result = m._remove_from_global_cluster({
            "GlobalClusterIdentifier": "global-repl",
            "DbClusterIdentifier": target["DBClusterArn"],
        })
    else:
        result = m._failover_global_cluster({
            "GlobalClusterIdentifier": "global-repl",
            "TargetDbClusterIdentifier": "secondary",
            "AllowDataLoss": "true",
        })

    assert result[0] == 400
    assert m._active_mysql_global_writer_switch(global_cluster) is owner
    assert writer_member["IsWriter"] is True
    assert target_member["IsWriter"] is False
    assert writer.get("_MasterUserPassword") != "changed-password"
    assert target["GlobalClusterIdentifier"] == "global-repl"
    assert target["_mysql_replication_source_arn"] == writer["DBClusterArn"]


@pytest.mark.parametrize(
    ("handler_name", "initial_status"),
    [
        ("_start_db_instance", "stopped"),
        ("_stop_db_instance", "available"),
        ("_reboot_db_instance", "stopped"),
    ],
)
def test_rds_active_switchover_rejects_member_status_mutation(
    monkeypatch,
    handler_name,
    initial_status,
):
    from ministack.services import rds as m

    writer, target, _writer_member, _target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    instance = {
        "DBInstanceIdentifier": "instance-1",
        "DBClusterIdentifier": "primary",
        "DBInstanceStatus": initial_status,
    }
    monkeypatch.setattr(m, "_resolve_instance", lambda _identifier: instance)
    with m._shared_container_lock:
        owner = m._claim_mysql_global_writer_switch(global_cluster, writer, target)

    result = getattr(m, handler_name)({"DBInstanceIdentifier": "instance-1"})

    assert result[0] == 400
    assert instance["DBInstanceStatus"] == initial_status
    assert m._active_mysql_global_writer_switch(global_cluster) is owner


@pytest.mark.parametrize(
    ("handler_name", "impl_name"),
    [
        ("_create_db_instance", "_create_db_instance_impl"),
        ("_delete_db_instance", "_delete_db_instance_impl"),
    ],
)
def test_rds_instance_mutation_prevents_switchover_claim(
    monkeypatch,
    handler_name,
    impl_name,
):
    from ministack.services import rds as m

    writer, target, _writer_member, _target_member, global_cluster = (
        _mysql_switchover_unit_topology(monkeypatch, m)
    )
    entered = threading.Event()
    release = threading.Event()
    claimed = threading.Event()
    order = []

    def mutation_impl(_params):
        entered.set()
        assert release.wait(timeout=1)
        order.append("mutation")
        return "mutated"

    monkeypatch.setattr(m, impl_name, mutation_impl)
    if handler_name == "_create_db_instance":
        params = {"DBClusterIdentifier": "primary"}
    else:
        m._instances["mutating-instance"] = {
            "DBInstanceIdentifier": "mutating-instance",
            "DBClusterIdentifier": "primary",
        }
        params = {"DBInstanceIdentifier": "mutating-instance"}
    mutation = threading.Thread(target=getattr(m, handler_name), args=(params,))
    mutation.start()
    assert entered.wait(timeout=1)

    def claim():
        with m._shared_container_lock:
            owner = m._claim_mysql_global_writer_switch(
                global_cluster, writer, target,
            )
            order.append(("claim", owner))
            claimed.set()

    claimant = threading.Thread(target=claim)
    claimant.start()
    assert claimed.wait(timeout=1)
    assert order == [("claim", None)]
    release.set()
    mutation.join(timeout=1)
    claimant.join(timeout=1)

    assert not mutation.is_alive() and not claimant.is_alive()
    assert order == [("claim", None), "mutation"]
    with m._shared_container_lock:
        assert m._claim_mysql_global_writer_switch(
            global_cluster, writer, target,
        ) is not None


def test_rds_mysql_gtid_wait_and_write_enable_use_exact_sql(monkeypatch):
    from ministack.services import rds as m

    events = []
    rows = iter([(0,), (0, 0)])

    class Cursor:
        def execute(self, statement, params=None):
            events.append((statement, params))

        def fetchone(self):
            return next(rows)

        def close(self):
            events.append("cursor-close")

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            events.append("connection-close")

    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: Connection())
    cluster = {"DBClusterIdentifier": "secondary"}
    assert m._wait_for_mysql_gtid(cluster, "source:1-9", 10) is True
    assert m._set_mysql_cluster_writable(cluster) is True
    assert events == [
        ("SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s)", ("source:1-9", 10.0)),
        "cursor-close", "connection-close",
        ("SET GLOBAL super_read_only=OFF", None),
        ("SET GLOBAL read_only=OFF", None),
        ("SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only", None),
        "cursor-close", "connection-close",
    ]


def test_rds_mysql_write_enable_refences_partial_failure(monkeypatch):
    from ministack.services import rds as m

    statements = []

    class Cursor:
        def execute(self, statement, _params=None):
            statements.append(statement)
            if statement == "SET GLOBAL read_only=OFF":
                raise RuntimeError("read-only write failed")

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: Connection())

    assert m._set_mysql_cluster_writable({"DBClusterIdentifier": "target"}) is False
    assert statements == [
        "SET GLOBAL super_read_only=OFF",
        "SET GLOBAL read_only=OFF",
        "SET GLOBAL super_read_only=ON",
    ]


def test_rds_mysql_write_enable_refences_lost_disable_acknowledgment(monkeypatch):
    from ministack.services import rds as m

    statements = []
    server_state = {"super_read_only": True}

    class Cursor:
        def execute(self, statement, _params=None):
            statements.append(statement)
            if statement == "SET GLOBAL super_read_only=OFF":
                server_state["super_read_only"] = False
                raise RuntimeError("write applied but acknowledgment was lost")
            if statement == "SET GLOBAL super_read_only=ON":
                server_state["super_read_only"] = True

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: Connection())

    assert m._set_mysql_cluster_writable({"DBClusterIdentifier": "target"}) is False
    assert statements == [
        "SET GLOBAL super_read_only=OFF",
        "SET GLOBAL super_read_only=ON",
    ]
    assert server_state["super_read_only"] is True


@pytest.mark.parametrize("close_failure", ["cursor", "connection"])
def test_rds_mysql_verified_write_enable_survives_cleanup_failure(
    monkeypatch,
    close_failure,
):
    from ministack.services import rds as m

    class Cursor:
        def execute(self, _statement, _params=None):
            pass

        def fetchone(self):
            return (0, 0)

        def close(self):
            if close_failure == "cursor":
                raise RuntimeError("cursor close failed")

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            if close_failure == "connection":
                raise RuntimeError("connection close failed")

    monkeypatch.setattr(m, "_mysql_replication_connection", lambda *_a, **_k: Connection())
    assert m._set_mysql_cluster_writable({"DBClusterIdentifier": "target"}) is True


def _wait_for_replica_status(endpoint, timeout=120):
    import pymysql

    deadline = time.time() + timeout
    last_status = None
    while time.time() < deadline:
        try:
            with _aurora_connect(endpoint) as conn:
                with conn.cursor(pymysql.cursors.DictCursor) as cursor:
                    cursor.execute("SHOW REPLICA STATUS")
                    last_status = cursor.fetchone()
            if (
                last_status
                and last_status["Replica_IO_Running"] == "Yes"
                and last_status["Replica_SQL_Running"] == "Yes"
            ):
                return last_status
        except (pymysql.err.OperationalError, OSError):
            pass
        time.sleep(1)
    pytest.fail(f"replica was not healthy after {timeout}s: {last_status!r}")


def _wait_for_gtid(
    writer_endpoint,
    secondary_endpoint,
    timeout=30,
    password=PASSWORD,
):
    with _aurora_connect(writer_endpoint, password=password) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT @@GLOBAL.gtid_executed")
            executed = cursor.fetchone()[0]
    assert executed, "writer did not report an executed GTID set"

    with _aurora_connect(secondary_endpoint, password=password) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s)",
                (executed, timeout),
            )
            result = cursor.fetchone()[0]
    assert result == 0, (
        f"secondary did not execute writer GTID set within {timeout}s: "
        f"result={result!r}, gtid={executed!r}"
    )

@pytest.mark.data_plane
@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora",
)
def test_aurora_mysql_control_user_can_inventory_writer_transactions():
    from ministack.services import rds as m

    east = _regional_rds("us-east-1")
    suffix = uuid.uuid4().hex[:10]
    global_id = f"global-control-{suffix}"
    cluster_id = f"global-control-writer-{suffix}"
    instance_id = f"{cluster_id}-instance"
    cluster_arn = None
    admin = None

    try:
        cluster = east.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-mysql",
            EngineVersion="8.0.mysql_aurora.3.10.3",
            MasterUsername="admin",
            MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE,
        )["DBCluster"]
        cluster_arn = cluster["DBClusterArn"]
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            SourceDBClusterIdentifier=cluster_arn,
        )
        east.create_db_instance(
            DBInstanceIdentifier=instance_id,
            DBClusterIdentifier=cluster_id,
            DBInstanceClass="db.r6g.large",
            Engine="aurora-mysql",
        )
        writer = _wait_for_instance(east, instance_id)

        admin = _aurora_connect(writer["Endpoint"])
        with admin.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE control_inventory_rows "
                "(id INT PRIMARY KEY, value VARCHAR(32))"
            )
            cursor.execute("SELECT CONNECTION_ID()")
            admin_thread_id = cursor.fetchone()[0]
        admin.autocommit(False)
        with admin.cursor() as cursor:
            cursor.execute(
                "INSERT INTO control_inventory_rows VALUES (1, 'uncommitted')"
            )

        with _aurora_connect(
            writer["Endpoint"],
            user="rdsadmin",
            password="ministack-rds-control",
            database=None,
        ) as control:
            with control.cursor() as cursor:
                cursor.execute("SELECT CURRENT_USER()")
                assert cursor.fetchone() == ("rdsadmin@%",)
                deadline = time.time() + 5
                matching = []
                while time.time() < deadline:
                    cursor.execute(m._MYSQL_MODIFIED_TRANSACTION_QUERY)
                    matching = [
                        row
                        for row in cursor.fetchall()
                        if row[3] == admin_thread_id
                    ]
                    if matching:
                        break
                    time.sleep(0.1)
                assert len(matching) == 1
                row = matching[0]
                assert len(row) == 10 and isinstance(row[2], datetime.datetime)
                assert (type(row[0]) is int and row[0] > 0) or (isinstance(row[0], str) and row[0].isdecimal() and int(row[0]) > 0)
                assert all(type(row[index]) is int for index in (3, 4, 5, 6))
                assert all(isinstance(row[index], str) for index in (1, 7, 8, 9))
                assert row[1] in m._MYSQL_TRANSACTION_STATES
                assert row[3] == row[6] == admin_thread_id
                assert row[4] == 0 and row[5] > 0 and row[7] == "admin"
                cursor.execute("XA RECOVER CONVERT XID")
                assert cursor.fetchall() == ()
    finally:
        if admin is not None:
            with contextlib.suppress(Exception):
                admin.rollback()
            with contextlib.suppress(Exception):
                admin.close()
        if cluster_arn is not None:
            _remove_global_member(east, global_id, cluster_arn)
        _delete_instance(east, instance_id)
        _delete_cluster(east, cluster_id)
        _delete_global_cluster(east, global_id)


@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora global switchover",
)
def test_aurora_mysql_global_switchover_relinks_data_plane():
    import pymysql

    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:10]
    global_id = f"global-switch-live-{suffix}"
    primary_id = f"global-switch-live-primary-{suffix}"
    primary_instance_id = f"{primary_id}-writer"
    secondary_id = f"global-switch-live-secondary-{suffix}"
    secondary_instance_id = f"{secondary_id}-reader"
    primary_arn = None
    secondary_arn = None

    try:
        primary = east.create_db_cluster(
            DBClusterIdentifier=primary_id,
            Engine="aurora-mysql",
            EngineVersion="8.0.mysql_aurora.3.10.3",
            MasterUsername="admin",
            MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE,
        )["DBCluster"]
        primary_arn = primary["DBClusterArn"]
        east.create_db_instance(
            DBInstanceIdentifier=primary_instance_id,
            DBClusterIdentifier=primary_id,
            DBInstanceClass="db.r6g.large",
            Engine="aurora-mysql",
        )
        primary_instance = _wait_for_instance(east, primary_instance_id)
        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            SourceDBClusterIdentifier=primary_arn,
        )
        secondary = west.create_db_cluster(
            DBClusterIdentifier=secondary_id,
            Engine="aurora-mysql",
            EngineVersion="8.0.mysql_aurora.3.10.3",
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE,
        )["DBCluster"]
        secondary_arn = secondary["DBClusterArn"]
        west.create_db_instance(
            DBInstanceIdentifier=secondary_instance_id,
            DBClusterIdentifier=secondary_id,
            DBInstanceClass="db.r6g.large",
            Engine="aurora-mysql",
        )
        secondary_instance = _wait_for_instance(west, secondary_instance_id)
        _wait_for_replica_status(secondary_instance["Endpoint"])

        with _aurora_connect(primary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE switchover_rows "
                    "(id INT PRIMARY KEY, value VARCHAR(32))"
                )
                cursor.execute(
                    "INSERT INTO switchover_rows VALUES (1, 'old-writer')"
                )
        _wait_for_gtid(
            primary_instance["Endpoint"], secondary_instance["Endpoint"],
        )

        response = east.switchover_global_cluster(
            GlobalClusterIdentifier=global_id,
            TargetDbClusterIdentifier=secondary_arn,
        )["GlobalCluster"]
        assert response["Status"] == "switching-over"
        assert response["FailoverState"] == {
            "Status": "pending",
            "FromDbClusterArn": primary_arn,
            "ToDbClusterArn": secondary_arn,
            "IsDataLossAllowed": False,
        }
        members = {
            member["DBClusterArn"]: member
            for member in response["GlobalClusterMembers"]
        }
        assert members[primary_arn]["IsWriter"] is False
        assert members[secondary_arn]["IsWriter"] is True
        final = west.describe_global_clusters(
            GlobalClusterIdentifier=global_id,
        )["GlobalClusters"][0]
        final_members = {
            member["DBClusterArn"]: member
            for member in final["GlobalClusterMembers"]
        }
        assert final["Status"] == "available"
        assert "FailoverState" not in final
        assert final_members[primary_arn]["IsWriter"] is False
        assert final_members[secondary_arn]["IsWriter"] is True
        assert final_members[secondary_arn]["Readers"] == [primary_arn]

        with _aurora_connect(secondary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, value FROM switchover_rows")
                assert cursor.fetchall() == ((1, "old-writer"),)
                cursor.execute(
                    "INSERT INTO switchover_rows VALUES (2, 'new-writer')"
                )
        _wait_for_gtid(
            secondary_instance["Endpoint"], primary_instance["Endpoint"],
        )
        with _aurora_connect(primary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT id, value FROM switchover_rows ORDER BY id"
                )
                assert cursor.fetchall() == (
                    (1, "old-writer"),
                    (2, "new-writer"),
                )
                with pytest.raises(pymysql.err.OperationalError) as exc:
                    cursor.execute(
                        "INSERT INTO switchover_rows VALUES (3, 'old-write')"
                    )
                assert exc.value.args[0] == 1290
    finally:
        _cleanup_two_member_global(east, global_id, primary_arn, secondary_arn)
        _delete_instance(west, secondary_instance_id)
        _delete_instance(east, primary_instance_id)
        _delete_cluster(west, secondary_id)
        _delete_cluster(east, primary_id)


@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora global replication",
)
def test_aurora_mysql_global_replication_replays_and_streams_rows():
    import pymysql

    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:10]
    global_id = f"global-repl-{suffix}"
    primary_id = f"global-repl-primary-{suffix}"
    primary_instance_id = f"{primary_id}-writer"
    secondary_id = f"global-repl-secondary-{suffix}"
    secondary_instance_id = f"{secondary_id}-reader"
    engine_version = "8.0.mysql_aurora.3.10.3"
    rotated_password = f"rotated-{suffix}"
    primary_arn = None
    secondary_arn = None

    try:
        primary = east.create_db_cluster(
            DBClusterIdentifier=primary_id,
            Engine="aurora-mysql",
            EngineVersion=engine_version,
            MasterUsername="admin",
            MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE,
        )["DBCluster"]
        primary_arn = primary["DBClusterArn"]
        east.create_db_instance(
            DBInstanceIdentifier=primary_instance_id,
            DBClusterIdentifier=primary_id,
            DBInstanceClass="db.r6g.large",
            Engine="aurora-mysql",
        )
        primary_instance = _wait_for_instance(east, primary_instance_id)

        with _aurora_connect(primary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE global_replication_rows "
                    "(id INT PRIMARY KEY, value VARCHAR(32))"
                )
                cursor.execute(
                    "INSERT INTO global_replication_rows VALUES (1, 'before-link')"
                )

        east.create_global_cluster(
            GlobalClusterIdentifier=global_id,
            SourceDBClusterIdentifier=primary_arn,
        )
        secondary = west.create_db_cluster(
            DBClusterIdentifier=secondary_id,
            Engine="aurora-mysql",
            EngineVersion=engine_version,
            GlobalClusterIdentifier=global_id,
            MasterUsername="admin",
            MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE,
        )["DBCluster"]
        secondary_arn = secondary["DBClusterArn"]
        west.create_db_instance(
            DBInstanceIdentifier=secondary_instance_id,
            DBClusterIdentifier=secondary_id,
            DBInstanceClass="db.r6g.large",
            Engine="aurora-mysql",
        )
        secondary_instance = _wait_for_instance(west, secondary_instance_id)

        replica_status = _wait_for_replica_status(secondary_instance["Endpoint"])
        assert int(replica_status["Auto_Position"]) == 1
        assert replica_status["Last_IO_Error"] == ""
        assert replica_status["Last_SQL_Error"] == ""

        plugin_counts = []
        for endpoint in (
            primary_instance["Endpoint"],
            secondary_instance["Endpoint"],
        ):
            with _aurora_connect(endpoint) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PLUGINS "
                        "WHERE PLUGIN_NAME = 'AWSAuthenticationPlugin'"
                    )
                    plugin_counts.append(cursor.fetchone()[0])
        if any(plugin_counts):
            assert plugin_counts == [1, 1]
            iam_user = f"iam_repl_{suffix}"
            with _aurora_connect(primary_instance["Endpoint"]) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        f"CREATE USER '{iam_user}'@'%' "
                        "IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'"
                    )
            _wait_for_gtid(
                primary_instance["Endpoint"],
                secondary_instance["Endpoint"],
            )
            with _aurora_connect(secondary_instance["Endpoint"]) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT plugin FROM mysql.user "
                        "WHERE User = %s AND Host = '%%'",
                        (iam_user,),
                    )
                    assert cursor.fetchone() == ("AWSAuthenticationPlugin",)

        _wait_for_gtid(
            primary_instance["Endpoint"],
            secondary_instance["Endpoint"],
        )
        with _aurora_connect(secondary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, value FROM global_replication_rows ORDER BY id")
                assert cursor.fetchall() == ((1, "before-link"),)

        with _aurora_connect(primary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO global_replication_rows VALUES (2, 'after-link')"
                )
        _wait_for_gtid(
            primary_instance["Endpoint"],
            secondary_instance["Endpoint"],
        )
        with _aurora_connect(secondary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, value FROM global_replication_rows ORDER BY id")
                assert cursor.fetchall() == (
                    (1, "before-link"),
                    (2, "after-link"),
                )
                with pytest.raises(pymysql.err.OperationalError) as exc_info:
                    cursor.execute(
                        "INSERT INTO global_replication_rows VALUES (3, 'secondary-write')"
                    )
                assert exc_info.value.args[0] == 1290

        with _aurora_connect(primary_instance["Endpoint"]) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO global_replication_rows VALUES (3, 'primary-write')"
                )
        _wait_for_gtid(
            primary_instance["Endpoint"],
            secondary_instance["Endpoint"],
        )

        east.modify_db_cluster(
            DBClusterIdentifier=primary_id,
            MasterUserPassword=rotated_password,
        )
        _wait_for_gtid(
            primary_instance["Endpoint"],
            secondary_instance["Endpoint"],
            password=rotated_password,
        )

        # A global secondary without DB instances still owns synchronized
        # storage.  The saved endpoint is intentionally used only as a direct
        # test probe for MiniStack's internal applier after the public instance
        # record is gone.
        headless_applier_endpoint = secondary_instance["Endpoint"]
        west.delete_db_instance(
            DBInstanceIdentifier=secondary_instance_id,
            SkipFinalSnapshot=True,
        )
        with pytest.raises(ClientError) as exc_info:
            west.describe_db_instances(
                DBInstanceIdentifier=secondary_instance_id,
            )
        assert exc_info.value.response["Error"]["Code"] == "DBInstanceNotFound"

        with _aurora_connect(
            primary_instance["Endpoint"],
            password=rotated_password,
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO global_replication_rows VALUES "
                    "(4, 'while-secondary-headless')"
                )
        _wait_for_gtid(
            primary_instance["Endpoint"],
            headless_applier_endpoint,
            password=rotated_password,
        )

        east.remove_from_global_cluster(
            GlobalClusterIdentifier=global_id,
            DbClusterIdentifier=secondary_arn,
        )
        west.create_db_instance(
            DBInstanceIdentifier=secondary_instance_id,
            DBClusterIdentifier=secondary_id,
            DBInstanceClass="db.r6g.large",
            Engine="aurora-mysql",
        )
        secondary_instance = _wait_for_instance(west, secondary_instance_id)
        with _aurora_connect(
            secondary_instance["Endpoint"],
            password=rotated_password,
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO global_replication_rows VALUES "
                    "(5, 'detached-secondary')"
                )

        with _aurora_connect(
            primary_instance["Endpoint"],
            password=rotated_password,
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO global_replication_rows VALUES (6, 'after-detach')"
                )
        time.sleep(2)
        with _aurora_connect(
            secondary_instance["Endpoint"],
            password=rotated_password,
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT id, value FROM global_replication_rows ORDER BY id"
                )
                assert cursor.fetchall() == (
                    (1, "before-link"),
                    (2, "after-link"),
                    (3, "primary-write"),
                    (4, "while-secondary-headless"),
                    (5, "detached-secondary"),
                )
    finally:
        if secondary_arn:
            _remove_global_member(east, global_id, secondary_arn)
        if primary_arn:
            _remove_global_member(east, global_id, primary_arn)
        _delete_instance(west, secondary_instance_id)
        _delete_instance(east, primary_instance_id)
        _delete_cluster(west, secondary_id)
        _delete_cluster(east, primary_id)
        _delete_global_cluster(east, global_id)


@pytest.mark.serial
@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live Aurora global replication",
)
def test_aurora_mysql_global_secondary_iam_login():
    import pymysql

    east = _regional_rds("us-east-1")
    west = _regional_rds("us-west-2")
    suffix = uuid.uuid4().hex[:10]
    global_id = f"global-iam-{suffix}"
    primary_id = f"global-iam-primary-{suffix}"
    primary_instance_id = f"{primary_id}-writer"
    secondary_id = f"global-iam-secondary-{suffix}"
    secondary_instance_id = f"{secondary_id}-reader"
    engine_version = "8.0.mysql_aurora.3.10.3"
    user = f"iam_{suffix}"
    primary_arn = secondary_arn = None
    try:
        primary_arn = east.create_db_cluster(
            DBClusterIdentifier=primary_id, Engine="aurora-mysql", EngineVersion=engine_version,
            MasterUsername="admin", MasterUserPassword=PASSWORD, DatabaseName=DATABASE,
            EnableIAMDatabaseAuthentication=True,
        )["DBCluster"]["DBClusterArn"]
        east.create_db_instance(
            DBInstanceIdentifier=primary_instance_id, DBClusterIdentifier=primary_id,
            DBInstanceClass="db.r6g.large", Engine="aurora-mysql",
        )
        primary_instance = _wait_for_instance(east, primary_instance_id)
        east.create_global_cluster(GlobalClusterIdentifier=global_id, SourceDBClusterIdentifier=primary_arn)
        secondary_arn = west.create_db_cluster(
            DBClusterIdentifier=secondary_id, Engine="aurora-mysql", EngineVersion=engine_version,
            GlobalClusterIdentifier=global_id, MasterUsername="admin", MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE, EnableIAMDatabaseAuthentication=True,
        )["DBCluster"]["DBClusterArn"]
        west.create_db_instance(
            DBInstanceIdentifier=secondary_instance_id, DBClusterIdentifier=secondary_id,
            DBInstanceClass="db.r6g.large", Engine="aurora-mysql",
        )
        secondary_instance = _wait_for_instance(west, secondary_instance_id)
        with _aurora_connect(primary_instance["Endpoint"]) as conn, conn.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PLUGINS "
                "WHERE PLUGIN_NAME = 'AWSAuthenticationPlugin'"
            )
            if cursor.fetchone()[0] == 0:
                pytest.skip("matching AWSAuthenticationPlugin artifact is absent")
            # Created on the primary; replication carries it to the secondary.
            cursor.execute(f"CREATE USER `{user}`@'%' IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS'")

        endpoint = secondary_instance["Endpoint"]
        host, port = _host_dialable(endpoint)
        token = west.generate_db_auth_token(
            DBHostname=endpoint["Address"], Port=endpoint["Port"], DBUsername=user,
        )

        def iam_login():
            return pymysql.connect(host=host, port=port, user=user, password=token, connect_timeout=5)

        deadline = time.monotonic() + 60
        while True:
            try:
                with iam_login() as conn, conn.cursor() as cursor:
                    cursor.execute("SELECT CURRENT_USER()")
                    assert cursor.fetchone() == (f"{user}@%",)
                break
            except pymysql.MySQLError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)
        west.modify_db_cluster(DBClusterIdentifier=secondary_id,
                               EnableIAMDatabaseAuthentication=False, ApplyImmediately=True)
        with pytest.raises(pymysql.err.OperationalError):
            iam_login()
    finally:
        if secondary_arn:
            _remove_global_member(east, global_id, secondary_arn)
        if primary_arn:
            _remove_global_member(east, global_id, primary_arn)
        _delete_instance(west, secondary_instance_id)
        _delete_instance(east, primary_instance_id)
        _delete_cluster(west, secondary_id)
        _delete_cluster(east, primary_id)
        _delete_global_cluster(east, global_id)


# ---------------------------------------------------------------------------
# ManageMasterUserPassword — RDS-managed master user secrets
# ---------------------------------------------------------------------------

def test_rds_manage_master_user_password_creates_secret(rds, sm):
    """CreateDBCluster(ManageMasterUserPassword=True) returns MasterUserSecret
    and stores real credentials in Secrets Manager as {username, password}."""
    cluster_id = "managed-secret-cluster"
    resp = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
    )
    try:
        secret_meta = resp["DBCluster"]["MasterUserSecret"]
        assert secret_meta["SecretStatus"] == "active"
        arn = secret_meta["SecretArn"]
        assert arn.startswith("arn:aws:secretsmanager:")
        assert "rds!cluster-" in arn
        assert secret_meta["KmsKeyId"]

        # Round-trips through DescribeDBClusters.
        described = rds.describe_db_clusters(DBClusterIdentifier=cluster_id)
        assert described["DBClusters"][0]["MasterUserSecret"] == secret_meta

        value = sm.get_secret_value(SecretId=arn)
        creds = json.loads(value["SecretString"])
        assert creds["username"] == "admin"
        assert creds["password"]
        described_secret = sm.describe_secret(SecretId=arn)
        assert cluster_id in described_secret["Description"]
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_manage_master_user_password_rejects_explicit_password(rds):
    """ManageMasterUserPassword and MasterUserPassword are mutually exclusive."""
    with pytest.raises(ClientError) as exc:
        rds.create_db_cluster(
            DBClusterIdentifier="managed-vs-explicit",
            Engine="aurora-postgresql",
            MasterUsername="admin",
            MasterUserPassword="password123",
            ManageMasterUserPassword=True,
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"


def test_rds_modify_rejects_explicit_password_on_managed_cluster(rds):
    """A cluster with an RDS-managed secret can't take an explicit password."""
    cluster_id = "managed-no-explicit-modify"
    rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                MasterUserPassword="explicit-password",
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_rotate_master_password_requires_managed_secret(rds):
    """RotateMasterUserPassword on a cluster without a managed secret rejects."""
    cluster_id = "unmanaged-rotate"
    rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                RotateMasterUserPassword=True,
                ApplyImmediately=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_rotate_master_password_requires_apply_immediately(rds):
    """Rotation must be requested with ApplyImmediately, as on real AWS."""
    cluster_id = "managed-rotate-no-apply"
    rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                RotateMasterUserPassword=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_rotate_master_password_rejects_explicit_password_combo():
    """MasterUserPassword and RotateMasterUserPassword can't share a request,
    and the rejected request must not half-apply the explicit password."""
    from ministack.services import rds as m

    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "rotate-explicit-combo",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        status, _headers, body = m._modify_db_cluster({
            "DBClusterIdentifier": "rotate-explicit-combo",
            "MasterUserPassword": "new-password",
            "RotateMasterUserPassword": "true",
            "ApplyImmediately": "true",
        })
        assert status == 400
        assert b"InvalidParameterCombination" in body
        cluster = m._clusters.get("rotate-explicit-combo")
        assert cluster["_MasterUserPassword"] == "password123"
    finally:
        m._clusters.clear()


def test_rds_rotate_master_password_promotes_new_secret_version(rds, sm):
    """Managed rotation publishes a fresh AWSCURRENT and keeps the previous
    credentials reachable as AWSPREVIOUS."""
    cluster_id = "managed-rotate-cluster"
    resp = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
    )
    arn = resp["DBCluster"]["MasterUserSecret"]["SecretArn"]
    try:
        before = json.loads(
            sm.get_secret_value(SecretId=arn)["SecretString"])

        rds.modify_db_cluster(
            DBClusterIdentifier=cluster_id,
            RotateMasterUserPassword=True,
            ApplyImmediately=True,
        )

        after = json.loads(
            sm.get_secret_value(SecretId=arn)["SecretString"])
        assert after["username"] == "admin"
        assert after["password"] != before["password"]

        previous = json.loads(sm.get_secret_value(
            SecretId=arn, VersionStage="AWSPREVIOUS")["SecretString"])
        assert previous == before
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_rotate_master_password_rotates_real_login(monkeypatch):
    """With live compute, managed rotation drives the real database password
    change through the same path as an explicit MasterUserPassword change."""
    from ministack.services import rds as m
    from ministack.services import secretsmanager as sm

    rotations = []

    def _rotate(_cluster, old_password, new_password):
        rotations.append((old_password, new_password))
        return True

    monkeypatch.setattr(m, "_rotate_real_password", _rotate)

    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "managed-live-rotate",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "ManageMasterUserPassword": "true",
        })
        cluster = m._clusters.get("managed-live-rotate")
        old_pass = cluster["_MasterUserPassword"]
        cluster.update({
            "DBClusterMembers": [{
                "DBInstanceIdentifier": "managed-live-writer",
                "IsClusterWriter": True,
            }],
            "_shared_container_id": "managed-live-container",
            "_shared_container_ready": True,
        })

        m._modify_db_cluster({
            "DBClusterIdentifier": "managed-live-rotate",
            "RotateMasterUserPassword": "true",
            "ApplyImmediately": "true",
        })

        new_pass = cluster["_MasterUserPassword"]
        assert rotations == [(old_pass, new_pass)]
        assert new_pass != old_pass
        assert "_pending_master_password_rotation" not in cluster

        # The secret's AWSCURRENT matches what the database now accepts.
        secret_string = sm.resolve_secret_string(
            cluster["MasterUserSecret"]["SecretArn"])
        assert json.loads(secret_string)["password"] == new_pass
    finally:
        arn = (m._clusters.get("managed-live-rotate") or {}).get(
            "MasterUserSecret", {})
        if arn and arn.get("SecretArn"):
            sm.delete_secret_in_process(arn["SecretArn"])
        m._clusters.clear()


def test_rds_rotate_master_password_parks_pending_without_compute(monkeypatch):
    """When compute is stopped but storage survives, managed rotation parks the
    change as a pending rotation exactly like an explicit password change."""
    from ministack.services import rds as m
    from ministack.services import secretsmanager as sm

    monkeypatch.setattr(m, "_rotate_real_password", lambda *_args: False)

    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "managed-pending-rotate",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "ManageMasterUserPassword": "true",
        })
        cluster = m._clusters.get("managed-pending-rotate")
        old_pass = cluster["_MasterUserPassword"]
        cluster["_shared_storage_initialized"] = True

        m._modify_db_cluster({
            "DBClusterIdentifier": "managed-pending-rotate",
            "RotateMasterUserPassword": "true",
            "ApplyImmediately": "true",
        })

        new_pass = cluster["_MasterUserPassword"]
        assert new_pass != old_pass
        assert cluster["_pending_master_password_rotation"] == {
            "old_password": old_pass,
            "new_password": new_pass,
        }
    finally:
        arn = (m._clusters.get("managed-pending-rotate") or {}).get(
            "MasterUserSecret", {})
        if arn and arn.get("SecretArn"):
            sm.delete_secret_in_process(arn["SecretArn"])
        m._clusters.clear()


def test_rds_rotate_master_password_deleted_secret_reports_impaired(rds, sm):
    """Rotation after the managed secret was deleted out from under RDS fails
    and flips SecretStatus to impaired, mirroring AWS's impaired state."""
    cluster_id = "managed-impaired-cluster"
    resp = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
    )
    arn = resp["DBCluster"]["MasterUserSecret"]["SecretArn"]
    try:
        sm.delete_secret(SecretId=arn, ForceDeleteWithoutRecovery=True)
        with pytest.raises(ClientError) as exc:
            rds.modify_db_cluster(
                DBClusterIdentifier=cluster_id,
                RotateMasterUserPassword=True,
                ApplyImmediately=True,
            )
        assert exc.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
        cluster = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert cluster["MasterUserSecret"]["SecretStatus"] == "impaired"
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_delete_cluster_removes_managed_secret(rds, sm):
    """DeleteDBCluster deletes the RDS-managed secret with the cluster."""
    cluster_id = "managed-delete-cluster"
    resp = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
    )
    arn = resp["DBCluster"]["MasterUserSecret"]["SecretArn"]
    sm.get_secret_value(SecretId=arn)  # exists before delete

    rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)

    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId=arn)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_rds_delete_protected_cluster_keeps_managed_secret(rds, sm):
    """A rejected DeleteDBCluster must not delete the managed secret."""
    cluster_id = "managed-protected-cluster"
    resp = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        ManageMasterUserPassword=True,
        DeletionProtection=True,
    )
    arn = resp["DBCluster"]["MasterUserSecret"]["SecretArn"]
    try:
        with pytest.raises(ClientError):
            rds.delete_db_cluster(
                DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)
        # Secret survives the rejected delete.
        sm.get_secret_value(SecretId=arn)
    finally:
        rds.modify_db_cluster(
            DBClusterIdentifier=cluster_id, DeletionProtection=False)
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_instance_owns_container_predicate():
    """Container ownership: standalone instances own theirs, cluster members alias.

    A cluster member that owns a container of its own (per-instance reader
    containers, #1325) is treated like a standalone instance.
    """
    from ministack.services import rds as m

    # Standalone instance with a container: owns it.
    assert m._instance_owns_container({"_docker_container_id": "c1"})
    # Cluster member aliasing the shared container: does not own it.
    assert not m._instance_owns_container({
        "_docker_container_id": "c1",
        "_shared_cluster_id": "my-cluster",
    })
    # No container at all: nothing to own.
    assert not m._instance_owns_container({})
    assert not m._instance_owns_container({"_docker_container_id": None})


def test_rds_cluster_owned_container_ids():
    """Cluster compute enumeration: shared container plus member-owned containers."""
    from ministack.core.responses import get_account_id, set_request_account_id
    from ministack.services import rds as m

    original_account = get_account_id()
    member_id = "enum-cluster-member-1"
    try:
        set_request_account_id("111111111111")

        # No compute at all.
        assert m._cluster_owned_container_ids({"DBClusterIdentifier": "empty"}) == []

        # Shared container only (every cluster today).
        cluster = {
            "DBClusterIdentifier": "enum-cluster",
            "_shared_container_id": "shared-c",
            "DBClusterMembers": [
                {"DBInstanceIdentifier": member_id},
            ],
        }
        m._instances[member_id] = {
            "DBInstanceIdentifier": member_id,
            "_docker_container_id": "shared-c",
            "_shared_cluster_id": "enum-cluster",
        }
        # Aliasing member contributes nothing beyond the shared container.
        assert m._cluster_owned_container_ids(cluster) == ["shared-c"]

        # A member owning its own container (reader containers, #1325) is
        # enumerated as cluster compute.
        m._instances[member_id] = {
            "DBInstanceIdentifier": member_id,
            "_docker_container_id": "reader-c",
        }
        assert m._cluster_owned_container_ids(cluster) == ["shared-c", "reader-c"]

        # A member that owns a container whose id happens to alias an
        # already-listed one is deduplicated, so cluster-wide compute
        # operations never act on the same container twice.
        m._instances[member_id] = {
            "DBInstanceIdentifier": member_id,
            "_docker_container_id": "shared-c",
        }
        assert m._cluster_owned_container_ids(cluster) == ["shared-c"]
    finally:
        set_request_account_id(original_account)
        m._instances.pop(member_id, None)


def test_rds_cluster_reader_endpoint_resolves_shared_endpoint():
    """ReaderEndpoint resolves through _cluster_reader_endpoint (today: the writer's)."""
    from ministack.services import rds as m

    endpoint = {"Address": "10.0.0.5", "Port": 5432, "HostedZoneId": "Z2R2ITUGPM61AM"}
    cluster = {"DBClusterIdentifier": "reader-ep", "_shared_endpoint": endpoint}
    assert m._cluster_reader_endpoint(cluster) == endpoint

    m._sync_cluster_endpoints(cluster)
    assert cluster["Endpoint"] == "10.0.0.5"
    assert cluster["ReaderEndpoint"] == "10.0.0.5"
    assert cluster["Port"] == 5432

    # No shared endpoint yet (cluster created, no instance): sync is a no-op.
    bare = {"DBClusterIdentifier": "no-ep"}
    assert m._cluster_reader_endpoint(bare) is None
    m._sync_cluster_endpoints(bare)
    assert "ReaderEndpoint" not in bare


# ---------------------------------------------------------------------------
# Aurora PostgreSQL per-instance replicating readers (#1325 slice 2)
# ---------------------------------------------------------------------------


def test_rds_pg_cluster_replication_gate(monkeypatch):
    """Replicating readers are opt-in and scoped to Aurora PostgreSQL."""
    from ministack.services import rds as m

    pg_cluster = {"Engine": "aurora-postgresql"}
    mysql_cluster = {"Engine": "aurora-mysql"}

    # Flag off (the default): no cluster qualifies.
    monkeypatch.setattr(m, "RDS_PG_CLUSTER_REPLICATION", False)
    assert not m._pg_cluster_replication_enabled(pg_cluster)
    assert not m._pg_cluster_replication_enabled(mysql_cluster)

    # Flag on: Aurora PostgreSQL only. Aurora MySQL members keep aliasing
    # the shared container even with the flag set.
    monkeypatch.setattr(m, "RDS_PG_CLUSTER_REPLICATION", True)
    assert m._pg_cluster_replication_enabled(pg_cluster)
    assert not m._pg_cluster_replication_enabled(mysql_cluster)


def test_rds_cluster_reader_endpoint_prefers_available_standby():
    """ReaderEndpoint resolves to an available replicating reader (#1325)."""
    from ministack.core.responses import get_account_id, set_request_account_id
    from ministack.services import rds as m

    shared = {"Address": "10.0.0.5", "Port": 5432, "HostedZoneId": "Z2R2ITUGPM61AM"}
    reader_ep = {"Address": "10.0.0.7", "Port": 5432, "HostedZoneId": "Z2R2ITUGPM61AM"}
    original_account = get_account_id()
    reader_id = "standby-ep-reader-1"
    try:
        set_request_account_id("111111111111")
        cluster = {
            "DBClusterIdentifier": "standby-ep",
            "_shared_endpoint": shared,
            "DBClusterMembers": [
                {"DBInstanceIdentifier": "standby-ep-writer", "IsClusterWriter": True},
                {"DBInstanceIdentifier": reader_id},
            ],
        }
        # Reader still bootstrapping: fall back to the writer's endpoint.
        m._instances[reader_id] = {
            "DBInstanceIdentifier": reader_id,
            "_pg_standby": True,
            "DBInstanceStatus": "creating",
            "Endpoint": reader_ep,
        }
        assert m._cluster_reader_endpoint(cluster) == shared

        # Reader available: the cluster ReaderEndpoint follows the standby
        # while the writer endpoint stays on the shared container.
        m._instances[reader_id]["DBInstanceStatus"] = "available"
        assert m._cluster_reader_endpoint(cluster) == reader_ep
        m._sync_cluster_endpoints(cluster)
        assert cluster["Endpoint"] == "10.0.0.5"
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
    finally:
        m._instances.pop(reader_id, None)
        set_request_account_id(original_account)


def test_rds_attach_instance_skips_pg_standby():
    """Shared-cluster aliasing must not clobber a replicating reader (#1325)."""
    from ministack.services import rds as m

    cluster = {
        "DBClusterIdentifier": "attach-guard",
        "_shared_endpoint": {"Address": "10.0.0.5", "Port": 5432},
        "_shared_container_id": "shared-c",
    }
    standby_endpoint = {"Address": "10.0.0.7", "Port": 5432}
    standby = {
        "DBInstanceIdentifier": "attach-guard-reader",
        "_pg_standby": True,
        "Endpoint": standby_endpoint,
        "_docker_container_id": "reader-c",
    }
    m._attach_instance_to_shared_cluster(standby, cluster)
    assert standby["Endpoint"] == standby_endpoint
    assert standby["_docker_container_id"] == "reader-c"
    assert "_shared_cluster_id" not in standby
    # The reader keeps owning its container (delete removes it, #1339).
    assert m._instance_owns_container(standby)


def _pg_reader_fake_docker():
    """Fake Docker client for _start_pg_reader_container unit tests."""
    class FakeContainer:
        id = "reader-container-1"
        status = "running"
        attrs = {
            "NetworkSettings": {
                "Networks": {"ms_net": {"IPAddress": "10.0.0.7"}},
            },
        }

        def reload(self):
            pass

    container = FakeContainer()
    calls = {}

    class FakeContainers:
        def run(self, **kwargs):
            calls["run"] = kwargs
            return container

        def get(self, identifier):
            if identifier == container.id:
                return container
            raise Exception("not found")

    class FakeDocker:
        containers = FakeContainers()

    return FakeDocker(), container, calls


def test_rds_start_pg_reader_container_requires_internal_network(monkeypatch):
    """No shared Docker network: no reader container, caller falls back."""
    from ministack.services import rds as m

    docker, _container, calls = _pg_reader_fake_docker()
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: None)
    cluster = {
        "DBClusterIdentifier": "no-net",
        "Engine": "aurora-postgresql",
        "_shared_internal_address": None,
    }
    assert m._start_pg_reader_container("no-net-1", cluster) is None
    assert "run" not in calls


def test_rds_start_pg_reader_container_launches_owned_container(monkeypatch):
    """A reader container bootstraps as a hot standby cloned from the writer."""
    from ministack.services import rds as m

    docker, container, calls = _pg_reader_fake_docker()
    monkeypatch.setattr(m, "_get_docker", lambda: docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: "ms_net")
    monkeypatch.setattr(m, "_next_port", lambda: 16091)
    cluster = {
        "DBClusterIdentifier": "reader-launch",
        "Engine": "aurora-postgresql",
        "EngineVersion": "17.7",
        "MasterUsername": "admin",
        "_MasterUserPassword": "pw",
        "DatabaseName": "appdb",
        "_shared_internal_address": "10.0.0.5",
        "_shared_internal_port": 5432,
    }
    result = m._start_pg_reader_container("reader-launch-1", cluster)
    assert result["started"] is True
    assert result["container_id"] == container.id
    # Container-internal address on the shared network, like other
    # in-network RDS endpoints.
    assert result["endpoint_host"] == "10.0.0.7"
    assert result["endpoint_port"] == 5432

    kwargs = calls["run"]
    assert kwargs["name"] == m._rds_docker_name("reader-launch-1")
    assert kwargs["network"] == "ms_net"
    assert kwargs["labels"]["db_id"] == "reader-launch-1"
    assert kwargs["labels"]["cluster_id"] == "reader-launch"
    # The image entrypoint (which would initdb an independent database) is
    # bypassed: the reader clones the writer with pg_basebackup and starts
    # as a hot standby.
    assert kwargs["command"][:2] == ["sh", "-c"]
    script = kwargs["command"][2]
    assert "pg_basebackup" in script
    assert "--write-recovery-conf" in script
    env = kwargs["environment"]
    assert env["MINISTACK_PG_PRIMARY_HOST"] == "10.0.0.5"
    assert env["MINISTACK_PG_PRIMARY_PORT"] == "5432"
    # The launched reader is member-owned compute (#1339 semantics).
    assert m._instance_owns_container(
        {"_docker_container_id": result["container_id"]},
    )


def test_rds_pg_replicating_reader_lifecycle(monkeypatch):
    """Flag on: the second member owns a standby container end to end.

    Fake-Docker walk of the control plane: the writer aliases the shared
    cluster container, the reader launches its own, the cluster
    ReaderEndpoint follows the reader once available, StopDBCluster stops
    the writer's and the reader's containers, StartDBCluster restarts the
    writer and revives the reader as a standby (slice 3), and deleting the
    reader removes only reader-owned compute and falls the ReaderEndpoint
    back to the writer.
    """
    from ministack.services import rds as m

    containers = {}
    removed = []

    class FakeContainer:
        def __init__(self, name, kwargs):
            self.id = f"{name}-container"
            self.name = name
            self.kwargs = kwargs
            self.status = "running"
            net = kwargs.get("network", "ms_net")
            is_member = "db_id" in kwargs.get("labels", {})
            ip = "10.0.0.7" if is_member else "10.0.0.5"
            self.attrs = {
                "NetworkSettings": {"Networks": {net: {"IPAddress": ip}}},
            }

        def reload(self):
            pass

        def exec_run(self, _cmd):
            return 0, b""

        def start(self):
            self.status = "running"

        def stop(self, timeout=5):
            self.status = "exited"

        def remove(self, force=False, v=False):
            removed.append(self.id)
            containers.pop(self.name, None)

    class FakeContainers:
        def run(self, **kwargs):
            container = FakeContainer(kwargs["name"], kwargs)
            containers[kwargs["name"]] = container
            return container

        def get(self, identifier):
            for container in containers.values():
                if identifier in (container.id, container.name):
                    return container
            raise Exception("not found")

    class FakeDocker:
        containers = FakeContainers()

    monkeypatch.setattr(m, "RDS_PG_CLUSTER_REPLICATION", True)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: "ms_net")
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "pgrepl-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "pgrepl-writer",
            "DBClusterIdentifier": "pgrepl-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-postgresql",
        })
        cluster = m._clusters.get("pgrepl-cluster")
        writer = m._instances.get("pgrepl-writer")
        assert _poll_until(
            lambda: writer["DBInstanceStatus"] == "available",
        )
        # Single-member cluster: ReaderEndpoint follows the writer.
        assert cluster["ReaderEndpoint"] == "10.0.0.5"

        m._create_db_instance({
            "DBInstanceIdentifier": "pgrepl-reader",
            "DBClusterIdentifier": "pgrepl-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-postgresql",
        })
        reader = m._instances.get("pgrepl-reader")
        assert reader["_pg_standby"] is True
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "available",
        )
        # The reader owns a container distinct from the shared one.
        assert reader["_docker_container_id"] != cluster["_shared_container_id"]
        assert m._instance_owns_container(reader)
        # Replication access was provisioned on the writer.
        assert cluster["_pg_replication_source_ready"] is True
        # ReaderEndpoint now resolves to the standby; the writer endpoint
        # stays on the shared container; the writer stays the only writer.
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
        # The writer endpoint still identifies the shared container rather
        # than moving to the standby. It is the cluster's stable name now, not
        # the container address, so compare against what the shared endpoint
        # publishes instead of the address it happens to resolve to.
        assert cluster["Endpoint"] == cluster["_shared_endpoint"]["Address"]
        assert cluster["Endpoint"] != "10.0.0.7"
        writers = [
            member for member in cluster["DBClusterMembers"]
            if member.get("IsClusterWriter")
        ]
        assert [w["DBInstanceIdentifier"] for w in writers] == ["pgrepl-writer"]
        assert _poll_until(lambda: cluster["Status"] == "available")

        # StopDBCluster stops the writer's shared container and the
        # reader's own container; nothing is removed.
        shared_container = FakeDocker.containers.get(
            cluster["_shared_container_id"],
        )
        reader_container = FakeDocker.containers.get(
            reader["_docker_container_id"],
        )
        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "pgrepl-cluster",
        })
        assert status == 200
        assert cluster["Status"] == "stopped"
        assert shared_container.status == "exited"
        assert reader_container.status == "exited"
        assert writer["DBInstanceStatus"] == "stopped"
        assert reader["DBInstanceStatus"] == "stopped"
        assert reader["_pg_standby"] is True
        assert not removed

        # StartDBCluster restarts the writer first, then revives the
        # reader under its own identity: the member stays a standby with
        # a container of its own, and the ReaderEndpoint follows it again.
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "pgrepl-cluster",
        })
        assert status == 200
        assert _poll_until(
            lambda: writer["DBInstanceStatus"] == "available",
        )
        assert shared_container.status == "running"
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "available",
        )
        assert reader["_pg_standby"] is True
        assert m._instance_owns_container(reader)
        assert reader["_docker_container_id"] != cluster["_shared_container_id"]
        assert cluster["_shared_container_id"] not in removed
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
        # The restarted shared container keeps the DNS alias it launched
        # with; the raw container address stays internal.
        assert cluster["Endpoint"] == cluster["_shared_endpoint"]["Address"]
        assert cluster["Endpoint"].endswith(".rds.amazonaws.com")

        # Deleting the reader removes only its own compute; the
        # ReaderEndpoint falls back to the writer. The fake derives
        # container ids from names, so the revive step's stale-name sweep
        # already put this id in ``removed`` once — only removals that
        # happen after this point prove the delete did its own cleanup.
        reader_container_id = reader["_docker_container_id"]
        removed_before_delete = len(removed)
        m._delete_db_instance({
            "DBInstanceIdentifier": "pgrepl-reader",
            "SkipFinalSnapshot": "true",
        })
        assert reader_container_id in removed[removed_before_delete:]
        assert cluster["_shared_container_id"] not in removed
        assert cluster["ReaderEndpoint"] == "10.0.0.5"
    finally:
        m._instances.clear()
        m._clusters.clear()


def _pg_repl_fake_docker(m, monkeypatch, member_ips, exec_calls, removed):
    """Fake Docker for replicating-reader tests.

    ``member_ips`` maps a member ``db_id`` label to the container IP the
    fake reports; containers without a ``db_id`` label (the cluster-owned
    shared container) get 10.0.0.5. ``exec_calls`` collects the names of
    containers that received ``exec_run``; ``removed`` collects removed
    container ids.

    Returns a handle dict with the live ``containers`` and ``volumes``
    registries and the ``removed_volumes`` list, for tests that assert on
    volume lifecycle.
    """
    containers = {}
    volumes = {}
    removed_volumes = []

    class FakeContainer:
        def __init__(self, name, kwargs):
            self.id = f"{name}-container"
            self.name = name
            self.kwargs = kwargs
            self.status = "running"
            net = kwargs.get("network", "ms_net")
            db_id = kwargs.get("labels", {}).get("db_id")
            ip = member_ips.get(db_id, "10.0.0.5")
            self.attrs = {
                "NetworkSettings": {"Networks": {net: {"IPAddress": ip}}},
            }

        def reload(self):
            pass

        def exec_run(self, cmd):
            exec_calls.append(self.name)
            if "pg_promote" in str(cmd):
                return 0, b"t\n"
            return 0, b""

        def start(self):
            self.status = "running"

        def stop(self, timeout=5):
            self.status = "exited"

        def remove(self, force=False, v=False):
            removed.append(self.id)
            containers.pop(self.name, None)

    class FakeContainers:
        def run(self, **kwargs):
            container = FakeContainer(kwargs["name"], kwargs)
            containers[kwargs["name"]] = container
            for volume_name in kwargs.get("volumes", {}):
                volumes.setdefault(volume_name, FakeVolume(volume_name))
            return container

        def get(self, identifier):
            for container in containers.values():
                if identifier in (container.id, container.name):
                    return container
            raise Exception("not found")

    class FakeVolume:
        def __init__(self, name):
            self.name = name

        def remove(self):
            volumes.pop(self.name, None)
            removed_volumes.append(self.name)

    class FakeVolumes:
        def get(self, name):
            volume = volumes.get(name)
            if volume is None:
                raise Exception("not found")
            return volume

    class FakeDocker:
        containers = FakeContainers()
        volumes = FakeVolumes()

    monkeypatch.setattr(m, "RDS_PG_CLUSTER_REPLICATION", True)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: "ms_net")
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    return {
        "containers": containers,
        "volumes": volumes,
        "removed_volumes": removed_volumes,
    }


def test_rds_pg_failover_promotes_and_reclones_writer(monkeypatch):
    """The data-plane failover swaps compute only after promotion succeeds."""
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch,
        {"failover-pg-reader": "10.0.0.7", "failover-pg-writer": "10.0.0.8"},
        exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "failover-pg",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("failover-pg-writer", "failover-pg-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "failover-pg",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("failover-pg")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, body = m._failover_db_cluster({
            "DBClusterIdentifier": "failover-pg",
            "TargetDBInstanceIdentifier": "failover-pg-reader",
        })
        assert status == 200
        assert b"<Status>failing-over</Status>" in body
        assert cluster["Status"] == "available"
        assert _cluster_writer_flags(cluster) == {
            "failover-pg-writer": False,
            "failover-pg-reader": True,
        }
        promoted = m._instances.get("failover-pg-reader")
        standby = m._instances.get("failover-pg-writer")
        assert "_pg_standby" not in promoted
        assert standby["_pg_standby"] is True
        assert standby["DBInstanceStatus"] == "available"
        assert cluster["_shared_container_id"] == promoted["_docker_container_id"]
        assert cluster["ReaderEndpoint"] == standby["Endpoint"]["Address"]
        assert any("failover-pg-reader" in name for name in exec_calls)
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_pg_two_replicating_readers_provision_source_once(monkeypatch):
    """Two readers on one cluster: the writer is provisioned exactly once,
    ReaderEndpoint selection is deterministic (member order), and a standby
    whose port cannot pair with the cluster Port never wins the address.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch,
        {"pgrepl2-reader1": "10.0.0.7", "pgrepl2-reader2": "10.0.0.8"},
        exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "pgrepl2-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("pgrepl2-writer", "pgrepl2-reader1", "pgrepl2-reader2"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "pgrepl2-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("pgrepl2-cluster")
        reader1 = m._instances.get("pgrepl2-reader1")
        reader2 = m._instances.get("pgrepl2-reader2")
        assert _poll_until(
            lambda: reader1["DBInstanceStatus"] == "available"
            and reader2["DBInstanceStatus"] == "available",
            timeout=30,
        )
        assert cluster["_pg_replication_source_ready"] is True
        # Replication provisioning ran exactly once on the shared (writer)
        # container even with two reader workers racing the flag.
        shared_execs = [
            name for name in exec_calls
            if name == m._rds_cluster_docker_name("pgrepl2-cluster")
        ]
        assert len(shared_execs) == 1
        assert exec_calls == shared_execs  # nothing exec'd on the readers

        # Member order (reader1 first) decides the ReaderEndpoint.
        assert cluster["ReaderEndpoint"] == "10.0.0.7"

        # Deleting the first reader moves the endpoint to the second.
        m._delete_db_instance({
            "DBInstanceIdentifier": "pgrepl2-reader1",
            "SkipFinalSnapshot": "true",
        })
        assert cluster["ReaderEndpoint"] == "10.0.0.8"

        # A standby only reachable on a different port than the cluster
        # Port must not win the address: fall back to the writer.
        reader2["Endpoint"]["Port"] = 5999
        m._sync_cluster_endpoints(cluster)
        assert cluster["ReaderEndpoint"] == "10.0.0.5"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_pg_reader_bootstrap_failure_removes_reader_compute(monkeypatch):
    """A standby that never becomes reachable is failed AND its container
    is removed — no leaked compute waiting for a manual DeleteDBInstance.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"pgreplf-reader": "10.0.0.7"}, exec_calls, removed,
    )
    # The writer (10.0.0.5) becomes ready; the standby never does.
    monkeypatch.setattr(
        m, "_wait_for_database_ready",
        lambda host, *_args: host != "10.0.0.7",
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "pgreplf-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("pgreplf-writer", "pgreplf-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "pgreplf-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("pgreplf-cluster")
        reader = m._instances.get("pgreplf-reader")
        reader_container_id = reader["_docker_container_id"]
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "failed",
        )
        assert reader_container_id in removed
        assert cluster["_shared_container_id"] not in removed
        # The ReaderEndpoint never advertises the failed standby.
        assert cluster["ReaderEndpoint"] == "10.0.0.5"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_pg_stale_reader_worker_is_inert(monkeypatch):
    """A superseded reader worker (captured container id no longer the
    instance's) must not touch the recreated instance's status or compute.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"pgrepls-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "pgrepls-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("pgrepls-writer", "pgrepls-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "pgrepls-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        reader = m._instances.get("pgrepls-reader")
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "available",
        )

        # A worker whose captured container id was superseded (delete +
        # recreate under the same identifier) returns without mutating.
        m._bg_finalize_pg_reader(
            "pgrepls-reader", "pgrepls-cluster", "aurora-postgresql",
            "admin", "password123", "mydb", "10.0.0.7", 5432,
            "stale-container-id",
        )
        assert reader["DBInstanceStatus"] == "available"
        assert removed == []
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_restore_state_without_docker_demotes_pg_standby(monkeypatch):
    """Control-plane-only warm boot demotes a persisted replicating reader.

    With no Docker there is no reader container to revive, so the restored
    member must not stay marked ``_pg_standby`` pointing at compute that
    does not exist, and the cluster must re-verify replication provisioning
    against a future respawned writer. (With Docker, warm boot revives the
    reader instead — see
    test_rds_restore_state_revives_pg_standby.)
    """
    from ministack.core.responses import (
        AccountRegionScopedDict,
        get_account_id,
        get_region,
    )
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    key_scope = (get_account_id(), get_region())
    m._instances.clear()
    m._clusters.clear()
    try:
        clusters = AccountRegionScopedDict()
        instances = AccountRegionScopedDict()
        clusters._data[(*key_scope, "warm-pg")] = {
            "DBClusterIdentifier": "warm-pg",
            "Engine": "aurora-postgresql",
            "Status": "available",
            "_pg_replication_source_ready": True,
            "DBClusterMembers": [
                {"DBInstanceIdentifier": "warm-pg-writer", "IsClusterWriter": True},
                {"DBInstanceIdentifier": "warm-pg-reader", "IsClusterWriter": False},
            ],
        }
        instances._data[(*key_scope, "warm-pg-writer")] = {
            "DBInstanceIdentifier": "warm-pg-writer",
            "DBClusterIdentifier": "warm-pg",
            "_shared_cluster_id": "warm-pg",
        }
        instances._data[(*key_scope, "warm-pg-reader")] = {
            "DBInstanceIdentifier": "warm-pg-reader",
            "DBClusterIdentifier": "warm-pg",
            "_pg_standby": True,
            "_docker_container_id": "dead-reader-container",
        }
        m.load_persisted_state({"clusters": clusters, "instances": instances})

        reader = m._instances.get("warm-pg-reader")
        assert reader is not None
        cluster = m._clusters.get("warm-pg")
        assert "_pg_replication_source_ready" not in cluster
        # The demoted reader re-attaches to the shared cluster endpoint like
        # any alias member (no Docker in this test: restore publishes the
        # endpoint without real compute). Demotion happens on the cluster
        # restore daemon once it decides no compute is coming back.
        assert _poll_until(
            lambda: reader.get("DBInstanceStatus") == "available",
        )
        assert "_pg_standby" not in reader
        assert reader.get("_shared_cluster_id") == "warm-pg"
        assert m._cluster_reader_endpoint(cluster) == cluster["_shared_endpoint"]
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_restore_state_revives_pg_standby(monkeypatch):
    """Warm boot with Docker revives a persisted replicating reader.

    The writer's shared container respawns first; once it is ready the
    reader gets fresh compute under its own identity (#1325 slice 3): the
    member stays ``_pg_standby`` with a container of its own, its persisted
    volume name survives, replication provisioning is re-verified against
    the respawned writer, and the ReaderEndpoint follows the standby again.
    """
    from ministack.core.responses import (
        AccountRegionScopedDict,
        get_account_id,
        get_region,
    )
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"warm-pgr-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    # Persistence on, so the revival genuinely remounts the reader's named
    # volume; without it the launch sets no volume name and the persisted
    # name would survive only through a fallback, proving nothing.
    monkeypatch.setattr(m, "RDS_PERSIST", True)
    reader_volume = m._rds_docker_volume_name("warm-pgr-reader")

    key_scope = (get_account_id(), get_region())
    m._instances.clear()
    m._clusters.clear()
    try:
        clusters = AccountRegionScopedDict()
        instances = AccountRegionScopedDict()
        clusters._data[(*key_scope, "warm-pgr")] = {
            "DBClusterIdentifier": "warm-pgr",
            "Engine": "aurora-postgresql",
            "Status": "available",
            "MasterUsername": "admin",
            "_MasterUserPassword": "password123",
            "_pg_replication_source_ready": True,
            "_shared_storage_initialized": True,
            "_shared_volume_name": "warm-pgr-volume",
            "DBClusterMembers": [
                {"DBInstanceIdentifier": "warm-pgr-writer", "IsClusterWriter": True},
                {"DBInstanceIdentifier": "warm-pgr-reader", "IsClusterWriter": False},
            ],
        }
        instances._data[(*key_scope, "warm-pgr-writer")] = {
            "DBInstanceIdentifier": "warm-pgr-writer",
            "DBClusterIdentifier": "warm-pgr",
            "_shared_cluster_id": "warm-pgr",
        }
        instances._data[(*key_scope, "warm-pgr-reader")] = {
            "DBInstanceIdentifier": "warm-pgr-reader",
            "DBClusterIdentifier": "warm-pgr",
            # No _shared_cluster_id: a replicating reader never aliases the
            # shared container, so a persisted standby does not carry it.
            "_pg_standby": True,
            "_docker_container_id": "dead-reader-container",
            "_docker_volume_name": reader_volume,
        }
        m.load_persisted_state({"clusters": clusters, "instances": instances})

        reader = m._instances.get("warm-pgr-reader")
        writer = m._instances.get("warm-pgr-writer")
        cluster = m._clusters.get("warm-pgr")
        assert _poll_until(
            lambda: writer.get("DBInstanceStatus") == "available",
        )
        assert _poll_until(
            lambda: reader.get("DBInstanceStatus") == "available",
        )
        assert reader["_pg_standby"] is True
        assert m._instance_owns_container(reader)
        assert reader["_docker_container_id"] != cluster["_shared_container_id"]
        # The reader's persisted volume identity survives revival — the
        # relaunch genuinely remounted the derived named volume (RDS_PERSIST
        # is on, so this is not the persisted-name fallback) — and the
        # revived standby is not mistaken for a superseded legacy member
        # volume to reap.
        assert reader["_docker_volume_name"] == reader_volume
        reader_container = m._get_docker().containers.get(
            reader["_docker_container_id"],
        )
        assert reader_volume in reader_container.kwargs.get("volumes", {})
        # Replication provisioning was re-verified on the respawned writer
        # exactly once.
        assert cluster["_pg_replication_source_ready"] is True
        shared_execs = [
            name for name in exec_calls
            if name == m._rds_cluster_docker_name("warm-pgr")
        ]
        assert len(shared_execs) == 1
        assert _poll_until(lambda: cluster.get("Status") == "available")
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stop_db_cluster_reader_stop_failure_surfaces_error(monkeypatch):
    """A reader container that fails to stop must fail StopDBCluster.

    Publishing ``stopped`` while a standby container still serves its
    endpoint would be a reachable-endpoint lie; the stop surfaces
    InternalFailure instead and a retried stop succeeds. Readers stop
    before the writer, so a reader-stop failure must leave the writer's
    container untouched — no member's published status may point at an
    exited container while the cluster republishes ``available``.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"stopfail-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "stopfail-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("stopfail-writer", "stopfail-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "stopfail-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("stopfail-cluster")
        writer = m._instances.get("stopfail-writer")
        reader = m._instances.get("stopfail-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")

        shared_container = m._get_docker().containers.get(
            cluster["_shared_container_id"],
        )
        reader_container = m._get_docker().containers.get(
            reader["_docker_container_id"],
        )

        def _fail_stop(timeout=5):
            raise Exception("cannot stop reader container")

        reader_container.stop = _fail_stop
        status, _, body = m._stop_db_cluster({
            "DBClusterIdentifier": "stopfail-cluster",
        })
        assert status == 500
        assert b"InternalFailure" in body
        assert cluster["Status"] == "available"
        assert reader["_pg_standby"] is True
        # Readers stop first: the failure happened before the writer's
        # container was touched, so ``available`` stays honest.
        assert shared_container.status == "running"
        assert writer["DBInstanceStatus"] == "available"

        # The failure is transient: a retried stop succeeds.
        del reader_container.stop
        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "stopfail-cluster",
        })
        assert status == 200
        assert cluster["Status"] == "stopped"
        assert reader["DBInstanceStatus"] == "stopped"
        assert reader["_pg_standby"] is True
        assert reader_container.status == "exited"
        assert shared_container.status == "exited"
        assert not removed
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stop_db_cluster_writer_stop_failure_rolls_back_readers(
    monkeypatch,
):
    """A writer-stop failure restarts the reader containers it stopped.

    Readers stop before the writer; if the writer's stop then fails, the
    already-exited reader containers must be rolled back to running before
    the cluster republishes ``available`` — otherwise the ReaderEndpoint
    advertises an exited standby.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"wstopfail-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "wstopfail-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("wstopfail-writer", "wstopfail-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "wstopfail-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("wstopfail-cluster")
        reader = m._instances.get("wstopfail-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")

        shared_container = m._get_docker().containers.get(
            cluster["_shared_container_id"],
        )
        reader_container = m._get_docker().containers.get(
            reader["_docker_container_id"],
        )

        def _fail_stop(timeout=5):
            raise Exception("cannot stop writer container")

        shared_container.stop = _fail_stop
        status, _, body = m._stop_db_cluster({
            "DBClusterIdentifier": "wstopfail-cluster",
        })
        assert status == 500
        assert b"InternalFailure" in body
        assert cluster["Status"] == "available"
        # The reader container was stopped before the writer failure and
        # rolled back to running, so the ReaderEndpoint stays served.
        assert reader_container.status == "running"
        assert reader["_pg_standby"] is True
        assert cluster["ReaderEndpoint"] == "10.0.0.7"

        # The failure is transient: a retried stop succeeds.
        del shared_container.stop
        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "wstopfail-cluster",
        })
        assert status == 200
        assert cluster["Status"] == "stopped"
        assert reader_container.status == "exited"
        assert shared_container.status == "exited"
        assert not removed
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_revive_pg_reader_flag_off_demotes(monkeypatch):
    """Reviving a persisted standby with the opt-in withdrawn demotes it.

    MINISTACK_RDS_PG_CLUSTER_REPLICATION can change between runs; a standby
    must not outlive the flag that created it.
    """
    from ministack.services import rds as m

    monkeypatch.setattr(m, "RDS_PG_CLUSTER_REPLICATION", False)
    m._instances.clear()
    m._clusters.clear()
    try:
        cluster = {
            "DBClusterIdentifier": "flagoff",
            "Engine": "aurora-postgresql",
            "Status": "available",
            "_shared_endpoint": {
                "Address": "10.0.0.5",
                "Port": 5432,
                "HostedZoneId": "Z2R2ITUGPM61AM",
            },
            "DBClusterMembers": [
                {"DBInstanceIdentifier": "flagoff-reader"},
            ],
        }
        m._clusters["flagoff"] = cluster
        instance = {
            "DBInstanceIdentifier": "flagoff-reader",
            "_pg_standby": True,
            "DBInstanceStatus": "stopped",
        }
        m._instances["flagoff-reader"] = instance

        m._revive_pg_reader("flagoff-reader", instance, cluster)

        assert "_pg_standby" not in instance
        assert instance["DBInstanceStatus"] == "available"
        assert instance["Endpoint"]["Address"] == "10.0.0.5"
        assert instance["_shared_cluster_id"] == "flagoff"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_revive_pg_reader_launch_failure_lands_stopped_and_retryable(
    monkeypatch,
):
    """A failed reader revival returns the cluster to ``stopped``.

    Real AWS lands a failed start back on ``stopped`` — never on a
    transitional status — so StartDBCluster can simply be retried. A
    reader marked ``failed`` here would drive the cluster to ``creating``,
    where StartDBCluster and StopDBCluster are both rejected and the
    cluster is wedged until the instance is deleted. The launch failure is
    genuine: the fake's ``containers.run`` raises for the reader, driving
    ``_start_pg_reader_container``'s own failure branch.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"revfail-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "revfail-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("revfail-writer", "revfail-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "revfail-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("revfail-cluster")
        writer = m._instances.get("revfail-writer")
        reader = m._instances.get("revfail-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "revfail-cluster",
        })
        assert status == 200

        # The reader's relaunch fails (e.g. its host port was claimed while
        # the cluster was stopped); the writer's restart is untouched.
        fake_containers = m._get_docker().containers
        real_run = type(fake_containers).run
        fail = {"active": True}

        def _flaky_run(**kwargs):
            if (
                fail["active"]
                and kwargs.get("labels", {}).get("db_id") == "revfail-reader"
            ):
                raise Exception("port is already allocated")
            return real_run(fake_containers, **kwargs)

        fake_containers.run = _flaky_run
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "revfail-cluster",
        })
        assert status == 200
        # The failed revival lands the whole cluster back on ``stopped`` —
        # not ``creating``, where every recovery API returns 400.
        assert _poll_until(lambda: cluster["Status"] == "stopped")
        assert writer["DBInstanceStatus"] == "stopped"
        assert reader["DBInstanceStatus"] == "stopped"
        assert reader["_pg_standby"] is True
        shared_container = m._get_docker().containers.get(
            cluster["_shared_container_id"],
        )
        assert shared_container.status == "exited"

        # ``stopped`` is retryable: the next StartDBCluster succeeds.
        fail["active"] = False
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "revfail-cluster",
        })
        assert status == 200
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "available",
        )
        assert reader["_pg_standby"] is True
        assert m._instance_owns_container(reader)
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_start_db_cluster_transient_no_docker_preserves_standby(
    monkeypatch,
):
    """A transient Docker outage during StartDBCluster demotes nothing.

    A standby only exists because a reader container launched, so a
    ``_get_docker()`` miss on Start (Docker Desktop restarting) is
    transient, not proof the compute is gone. The start fails, everything
    stays ``stopped``, and a retry once Docker is back revives the reader
    with its standby identity intact.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"nodock-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "nodock-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("nodock-writer", "nodock-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "nodock-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("nodock-cluster")
        reader = m._instances.get("nodock-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "nodock-cluster",
        })
        assert status == 200

        fake_get_docker = m._get_docker
        monkeypatch.setattr(m, "_get_docker", lambda: None)
        status, _, body = m._start_db_cluster({
            "DBClusterIdentifier": "nodock-cluster",
        })
        assert status == 500
        assert b"InternalFailure" in body
        assert cluster["Status"] == "stopped"
        assert reader["DBInstanceStatus"] == "stopped"
        assert reader["_pg_standby"] is True
        # The member's own endpoint was not clobbered with the writer's,
        # and the cached ReaderEndpoint does not advertise the parked
        # standby (it is not available).
        assert m._cluster_reader_endpoint(cluster) == cluster["_shared_endpoint"]

        # Docker comes back: the retry revives the reader as a standby.
        monkeypatch.setattr(m, "_get_docker", fake_get_docker)
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "nodock-cluster",
        })
        assert status == 200
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "available",
        )
        assert reader["_pg_standby"] is True
        assert m._instance_owns_container(reader)
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_demote_pg_standby_removes_owned_compute(monkeypatch):
    """Demotion removes the reader's own container and named volume.

    Demotion is the last moment the member still references its owned
    compute — ``_attach_instance_to_shared_cluster`` overwrites the
    container id and nulls the volume name — so anything not removed at
    that point is orphaned, and a container left holding the reserved
    instance name would 409 a later CreateDBInstance under the same
    identifier.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    handles = _pg_repl_fake_docker(
        m, monkeypatch, {"demote-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)
    monkeypatch.setattr(m, "RDS_PERSIST", True)
    reader_volume = m._rds_docker_volume_name("demote-reader")

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "demote-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("demote-writer", "demote-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "demote-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("demote-cluster")
        reader = m._instances.get("demote-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")
        assert reader["_docker_volume_name"] == reader_volume
        reader_container_id = reader["_docker_container_id"]

        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "demote-cluster",
        })
        assert status == 200

        # The opt-in is withdrawn between runs: StartDBCluster demotes the
        # standby to a shared-container alias member.
        monkeypatch.setattr(m, "RDS_PG_CLUSTER_REPLICATION", False)
        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "demote-cluster",
        })
        assert status == 200
        assert _poll_until(
            lambda: reader["DBInstanceStatus"] == "available"
            and "_pg_standby" not in reader,
        )
        # The demoted member aliases the writer's compute...
        assert reader["_shared_cluster_id"] == "demote-cluster"
        assert reader["_docker_container_id"] == cluster["_shared_container_id"]
        assert cluster["ReaderEndpoint"] == "10.0.0.5"
        # ...and its owned container and named volume were removed, not
        # orphaned: the exited container would hold the reserved name and
        # the volume would never be reaped.
        assert reader_container_id in removed
        assert reader_volume in handles["removed_volumes"]
        assert reader_volume not in handles["volumes"]
        # The writer's cluster-owned volume is untouched.
        assert cluster["_shared_container_id"] not in removed
        shared_volume = cluster.get("_shared_volume_name")
        assert shared_volume not in handles["removed_volumes"]
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_pg_reader_worker_parks_when_cluster_stopped(monkeypatch):
    """A readiness worker seeing the cluster ``stopped`` parks, not fails.

    StopDBCluster deliberately stopped this standby's container along with
    the writer's. The worker must treat that as a parked reader — its
    container and volume are exactly what StartDBCluster revives — not a
    dead one to destroy.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"park-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "park-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("park-writer", "park-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "park-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("park-cluster")
        reader = m._instances.get("park-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")
        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "park-cluster",
        })
        assert status == 200

        # A straggling worker for the parked container wakes up after the
        # stop landed (its pre-readiness loop re-checks cluster status).
        removed_before = len(removed)
        m._bg_finalize_pg_reader(
            "park-reader", "park-cluster", "aurora-postgresql",
            "admin", "password123", "mydb", "10.0.0.7", 5432,
            reader["_docker_container_id"],
        )
        assert reader["DBInstanceStatus"] == "stopped"
        assert reader["_pg_standby"] is True
        assert removed[removed_before:] == []
        # The parked container still exists for StartDBCluster to revive.
        container = m._get_docker().containers.get(
            reader["_docker_container_id"],
        )
        assert container.status == "exited"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_pg_reader_worker_parks_when_stop_lands_mid_wait(monkeypatch):
    """A stop landing inside the readiness wait parks the reader.

    StopDBCluster kills the container deliberately while the worker is
    blocked in ``_wait_for_database_ready``; the wait returns False. The
    worker must not mistake that for a bootstrap death: destroying the
    container and volume would delete exactly the compute the stop just
    promised to preserve.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch, {"midwait-reader": "10.0.0.7"}, exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "midwait-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("midwait-writer", "midwait-reader"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "midwait-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("midwait-cluster")
        reader = m._instances.get("midwait-reader")
        assert _poll_until(lambda: cluster["Status"] == "available")

        # Re-run a readiness worker whose wait is interrupted by a stop:
        # while the worker is blocked, StopDBCluster lands, stops the
        # container, and publishes ``stopped``; the wait then reports the
        # database never became reachable.
        reader["DBInstanceStatus"] = "creating"
        cluster["Status"] = "creating"

        def _stop_lands_mid_wait(*_args):
            # Simulate StopDBCluster landing while the worker is blocked
            # here: containers stopped, statuses published as stopped.
            m._stop_cluster_shared_container("midwait-cluster", cluster)
            cluster["Status"] = "stopped"
            for inst in m._cluster_member_instances(cluster):
                inst["DBInstanceStatus"] = "stopped"
            return False

        monkeypatch.setattr(
            m, "_wait_for_database_ready", _stop_lands_mid_wait,
        )
        removed_before = len(removed)
        m._bg_finalize_pg_reader(
            "midwait-reader", "midwait-cluster", "aurora-postgresql",
            "admin", "password123", "mydb", "10.0.0.7", 5432,
            reader["_docker_container_id"],
        )
        # Parked, not destroyed: no failure published, no compute removed.
        assert reader["DBInstanceStatus"] == "stopped"
        assert reader["_pg_standby"] is True
        assert removed[removed_before:] == []
        container = m._get_docker().containers.get(
            reader["_docker_container_id"],
        )
        assert container.status == "exited"
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_pg_two_readers_survive_stop_start(monkeypatch):
    """Stop/Start with two standbys revives both under their own identity.

    The multi-container stop loop and the multi-element revival loop are
    exercised with N=2: both readers park with their compute preserved,
    both come back as standbys, member order still decides the
    ReaderEndpoint, and the writer is not re-provisioned for replication —
    the role and pg_hba rule live in the preserved cluster volume.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    _pg_repl_fake_docker(
        m, monkeypatch,
        {"ss2-reader1": "10.0.0.7", "ss2-reader2": "10.0.0.8"},
        exec_calls, removed,
    )
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args: True)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "ss2-cluster",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        for db_id in ("ss2-writer", "ss2-reader1", "ss2-reader2"):
            m._create_db_instance({
                "DBInstanceIdentifier": db_id,
                "DBClusterIdentifier": "ss2-cluster",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
            })
        cluster = m._clusters.get("ss2-cluster")
        reader1 = m._instances.get("ss2-reader1")
        reader2 = m._instances.get("ss2-reader2")
        assert _poll_until(lambda: cluster["Status"] == "available")

        status, _, _body = m._stop_db_cluster({
            "DBClusterIdentifier": "ss2-cluster",
        })
        assert status == 200
        assert cluster["Status"] == "stopped"
        for reader in (reader1, reader2):
            assert reader["DBInstanceStatus"] == "stopped"
            assert reader["_pg_standby"] is True
            container = m._get_docker().containers.get(
                reader["_docker_container_id"],
            )
            assert container.status == "exited"
        assert not removed

        status, _, _body = m._start_db_cluster({
            "DBClusterIdentifier": "ss2-cluster",
        })
        assert status == 200
        assert _poll_until(
            lambda: reader1["DBInstanceStatus"] == "available"
            and reader2["DBInstanceStatus"] == "available",
        )
        for reader in (reader1, reader2):
            assert reader["_pg_standby"] is True
            assert m._instance_owns_container(reader)
            assert (
                reader["_docker_container_id"]
                != cluster["_shared_container_id"]
            )
        assert _poll_until(lambda: cluster["Status"] == "available")
        # Member order (reader1 first) still decides the ReaderEndpoint.
        assert cluster["ReaderEndpoint"] == "10.0.0.7"
        # The restarted shared container keeps the DNS alias it launched
        # with; the raw container address stays internal.
        assert cluster["Endpoint"] == cluster["_shared_endpoint"]["Address"]
        assert cluster["Endpoint"].endswith(".rds.amazonaws.com")
        # The two racing revival workers did not re-provision the writer:
        # replication access was provisioned exactly once, at creation.
        shared_execs = [
            name for name in exec_calls
            if name == m._rds_cluster_docker_name("ss2-cluster")
        ]
        assert len(shared_execs) == 1
        assert cluster["_shared_container_id"] not in removed
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_stale_revive_removes_its_own_compute(monkeypatch):
    """A superseded revival removes the compute it just created.

    The Docker launch inside ``_revive_pg_reader`` is slow; a concurrent
    DeleteDBInstance (or delete + recreate under the same identifier) can
    supersede the revival while it runs. The worker must notice its records
    are stale and remove the just-created container instead of publishing
    it onto a record it no longer owns — otherwise the container, its host
    port, and its volume leak with nothing owning them.
    """
    from ministack.services import rds as m

    exec_calls = []
    removed = []
    handles = _pg_repl_fake_docker(
        m, monkeypatch, {"stalerev-reader": "10.0.0.7"}, exec_calls, removed,
    )

    m._instances.clear()
    m._clusters.clear()
    try:
        cluster = {
            "DBClusterIdentifier": "stalerev",
            "Engine": "aurora-postgresql",
            "Status": "available",
            "MasterUsername": "admin",
            "_MasterUserPassword": "password123",
            "_shared_internal_address": "10.0.0.5",
            "_shared_internal_port": 5432,
            "_shared_container_epoch": 0,
            "DBClusterMembers": [
                {"DBInstanceIdentifier": "stalerev-reader"},
            ],
        }
        m._clusters["stalerev"] = cluster
        instance = {
            "DBInstanceIdentifier": "stalerev-reader",
            "_pg_standby": True,
            "DBInstanceStatus": "stopped",
        }
        # The instance record this worker holds was superseded: the live
        # registry has a different record under the same identifier.
        recreated = {
            "DBInstanceIdentifier": "stalerev-reader",
            "DBInstanceStatus": "creating",
        }
        m._instances["stalerev-reader"] = recreated

        assert m._revive_pg_reader("stalerev-reader", instance, cluster)

        # The launch happened and its container was removed again; neither
        # the stale record nor the recreated one was published onto.
        launched_name = m._rds_docker_name("stalerev-reader")
        assert launched_name not in handles["containers"]
        assert any(launched_name in container_id for container_id in removed)
        assert instance["DBInstanceStatus"] == "stopped"
        assert "Endpoint" not in instance
        assert recreated["DBInstanceStatus"] == "creating"
        assert "_docker_container_id" not in recreated
    finally:
        m._instances.clear()
        m._clusters.clear()


_PG_REPLICATION_LIVE = (
    os.environ.get("DOCKER_NETWORK")
    and os.environ.get(
        "MINISTACK_RDS_PG_CLUSTER_REPLICATION", "0",
    ).lower() in ("1", "true", "yes")
)


def _pg_connect(endpoint, user="admin", password=PASSWORD, database=DATABASE):
    import psycopg2

    host, port = _host_dialable(endpoint)
    return psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=database,
        connect_timeout=5,
    )


@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live PostgreSQL",
)
def test_postgres_iam_auth_rds_iam_member_logs_in_with_token(rds):
    import psycopg2

    db_id = f"pgiam-{uuid.uuid4().hex[:8]}"
    rds.create_db_instance(
        DBInstanceIdentifier=db_id, Engine="postgres", DBInstanceClass="db.t3.micro",
        MasterUsername="admin", MasterUserPassword=PASSWORD, DBName=DATABASE,
        AllocatedStorage=20, EnableIAMDatabaseAuthentication=True,
    )
    try:
        endpoint = _wait_for_instance(rds, db_id, timeout=180)["Endpoint"]
        with _pg_connect(endpoint) as conn, conn.cursor() as cursor:
            conn.autocommit = True
            cursor.execute("CREATE USER iam_user; GRANT rds_iam TO iam_user")
        token = rds.generate_db_auth_token(
            DBHostname=endpoint["Address"], Port=endpoint["Port"], DBUsername="iam_user",
        )
        with _pg_connect(endpoint, user="iam_user", password=token) as conn, conn.cursor() as cursor:
            cursor.execute("SELECT current_user")
            assert cursor.fetchone() == ("iam_user",)

        rds.modify_db_instance(DBInstanceIdentifier=db_id,
                               EnableIAMDatabaseAuthentication=False, ApplyImmediately=True)
        with pytest.raises(psycopg2.OperationalError, match="authentication failed"):
            _pg_connect(endpoint, user="iam_user", password=token)
        with _pg_connect(endpoint) as conn, conn.cursor() as cursor:
            cursor.execute("SELECT current_user")
            assert cursor.fetchone() == ("admin",)
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@pytest.mark.skipif(
    not os.environ.get("DOCKER_NETWORK"),
    reason="DOCKER_NETWORK not set -- live PostgreSQL",
)
def test_postgres_iam_auth_refuses_token_without_tls(rds):
    import psycopg2

    db_id = f"pgiamtls-{uuid.uuid4().hex[:8]}"
    rds.create_db_instance(
        DBInstanceIdentifier=db_id, Engine="postgres", DBInstanceClass="db.t3.micro",
        MasterUsername="admin", MasterUserPassword=PASSWORD, DBName=DATABASE,
        AllocatedStorage=20, EnableIAMDatabaseAuthentication=True,
    )
    try:
        endpoint = _wait_for_instance(rds, db_id, timeout=180)["Endpoint"]
        with _pg_connect(endpoint) as conn, conn.cursor() as cursor:
            conn.autocommit = True
            cursor.execute("CREATE USER iam_user; GRANT rds_iam TO iam_user")
        token = rds.generate_db_auth_token(
            DBHostname=endpoint["Address"], Port=endpoint["Port"], DBUsername="iam_user",
        )
        host, port = _host_dialable(endpoint)

        def connect(sslmode):
            return psycopg2.connect(host=host, port=port, user="iam_user", password=token,
                                    dbname=DATABASE, sslmode=sslmode, connect_timeout=5)

        with connect("require") as conn, conn.cursor() as cursor:
            cursor.execute("SELECT current_user")
            assert cursor.fetchone() == ("iam_user",)
        # Real AWS (RDS for PostgreSQL 18.3, Aurora PostgreSQL 17.9): FATAL 28000 pg_hba.conf rejects connection for host
        # "...", user "iam_user", database "postgres", no encryption
        with pytest.raises(psycopg2.OperationalError,
                           match=r'pg_hba\.conf rejects connection .*user "iam_user".*no encryption'):
            connect("disable")
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@contextlib.contextmanager
def _live_pg_cluster(rds):
    suffix = uuid.uuid4().hex[:10]
    cluster_id = f"pgrepl-{suffix}"
    writer_id = f"{cluster_id}-writer"
    reader_id = f"{cluster_id}-reader"
    try:
        rds.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            MasterUsername="admin",
            MasterUserPassword=PASSWORD,
            DatabaseName=DATABASE,
        )
        for db_id in (writer_id, reader_id):
            rds.create_db_instance(
                DBInstanceIdentifier=db_id,
                DBClusterIdentifier=cluster_id,
                DBInstanceClass="db.r6g.large",
                Engine="aurora-postgresql",
            )
        writer = _wait_for_instance(rds, writer_id, timeout=180)
        reader = _wait_for_instance(rds, reader_id, timeout=180)
        cluster = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        yield cluster_id, writer_id, reader_id, writer, reader, cluster
    finally:
        for db_id in (reader_id, writer_id):
            try:
                rds.delete_db_instance(
                    DBInstanceIdentifier=db_id,
                    SkipFinalSnapshot=True,
                )
            except ClientError as e:
                if e.response["Error"]["Code"] != "DBInstanceNotFound":
                    raise
        try:
            rds.delete_db_cluster(
                DBClusterIdentifier=cluster_id,
                SkipFinalSnapshot=True,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] != "DBClusterNotFoundFault":
                raise

@pytest.mark.data_plane
@pytest.mark.skipif(
    not _PG_REPLICATION_LIVE,
    reason="DOCKER_NETWORK and MINISTACK_RDS_PG_CLUSTER_REPLICATION not set "
    "-- live Aurora PostgreSQL replication",
)
def test_aurora_pg_replicating_reader_live(rds):
    """A flag-enabled reader is a genuine hot standby streaming from the writer."""
    with _live_pg_cluster(rds) as (_cid, _wid, _rid, writer, reader, cluster):
        # Distinct endpoints: the reader is not an alias of the writer.
        assert (
            (reader["Endpoint"]["Address"], reader["Endpoint"]["Port"])
            != (writer["Endpoint"]["Address"], writer["Endpoint"]["Port"])
        )
        # The cluster reader endpoint resolves to the reader.
        assert cluster["ReaderEndpoint"] == reader["Endpoint"]["Address"]

        with _pg_connect(reader["Endpoint"]) as conn, conn.cursor() as cursor:
            cursor.execute("SELECT pg_is_in_recovery()")
            assert cursor.fetchone() == (True,)

        with _pg_connect(writer["Endpoint"]) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                cursor.execute("SELECT pg_is_in_recovery()")
                assert cursor.fetchone() == (False,)
                cursor.execute(
                    "CREATE TABLE repl_rows (id INT PRIMARY KEY, value TEXT)",
                )
                cursor.execute("INSERT INTO repl_rows VALUES (1, 'writer-data')")

        # The write streams to the standby (bounded poll for replica lag).
        def _reader_sees_row():
            with _pg_connect(reader["Endpoint"]) as conn, conn.cursor() as cursor:
                try:
                    cursor.execute("SELECT id, value FROM repl_rows")
                except Exception:
                    return False
                return cursor.fetchall() == [(1, "writer-data")]

        deadline = time.time() + 60
        while time.time() < deadline and not _reader_sees_row():
            time.sleep(1)
        assert _reader_sees_row()

        # Writes against the standby fail read-only (SQLSTATE 25006).
        import psycopg2

        with _pg_connect(reader["Endpoint"]) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                with pytest.raises(psycopg2.Error) as excinfo:
                    cursor.execute("INSERT INTO repl_rows VALUES (2, 'nope')")
        assert excinfo.value.pgcode == "25006"


@pytest.mark.data_plane
@pytest.mark.skipif(
    not _PG_REPLICATION_LIVE,
    reason="DOCKER_NETWORK and MINISTACK_RDS_PG_CLUSTER_REPLICATION not set "
    "-- live Aurora PostgreSQL replication",
)
def test_aurora_pg_failover_promotes_data_plane(rds):
    """Failover moves writes to the reader and re-clones the old writer."""
    with _live_pg_cluster(rds) as (cluster_id, writer_id, reader_id, writer, _reader, _cluster):
        with _pg_connect(writer["Endpoint"]) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE failover_rows (id INT PRIMARY KEY)")
                cursor.execute("INSERT INTO failover_rows VALUES (1)")

        response = rds.failover_db_cluster(
            DBClusterIdentifier=cluster_id,
            TargetDBInstanceIdentifier=reader_id,
        )["DBCluster"]
        assert response["Status"] == "failing-over"

        cluster = rds.describe_db_clusters(
            DBClusterIdentifier=cluster_id,
        )["DBClusters"][0]
        assert cluster["Status"] == "available"
        assert {
            member["DBInstanceIdentifier"]: member["IsClusterWriter"]
            for member in cluster["DBClusterMembers"]
        } == {writer_id: False, reader_id: True}

        writer_endpoint = {"Address": cluster["Endpoint"], "Port": cluster["Port"]}
        with _pg_connect(writer_endpoint) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM failover_rows")
                assert cursor.fetchall() == [(1,)]
                cursor.execute("INSERT INTO failover_rows VALUES (2)")

        reader_endpoint = {"Address": cluster["ReaderEndpoint"], "Port": cluster["Port"]}
        import psycopg2

        with _pg_connect(reader_endpoint) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor, pytest.raises(psycopg2.Error) as excinfo:
                cursor.execute("INSERT INTO failover_rows VALUES (3)")
        assert excinfo.value.pgcode == "25006"


# ---------------------------------------------------------------------------
# RDS Proxy (control plane)
# ---------------------------------------------------------------------------

@pytest.fixture
def proxy_subnets(ec2):
    vpc_id = ec2.create_vpc(CidrBlock="10.90.0.0/16")["Vpc"]["VpcId"]
    subnet_a = ec2.create_subnet(
        VpcId=vpc_id,
        CidrBlock="10.90.1.0/24",
        AvailabilityZone="us-east-1a",
    )["Subnet"]["SubnetId"]
    subnet_b = ec2.create_subnet(
        VpcId=vpc_id,
        CidrBlock="10.90.2.0/24",
        AvailabilityZone="us-east-1b",
    )["Subnet"]["SubnetId"]
    return vpc_id, [subnet_a, subnet_b]


PROXY_AUTH = [{
    "AuthScheme": "SECRETS",
    "SecretArn": "arn:aws:secretsmanager:us-east-1:000000000000:secret:db",
    "IAMAuth": "DISABLED",
}]


def _create_proxy(rds, subnets, name, **kwargs):
    kwargs.setdefault("EngineFamily", "POSTGRESQL")
    kwargs.setdefault("RoleArn", "arn:aws:iam::000000000000:role/rds-proxy-role")
    # AWS: "If you don't specify DefaultAuthScheme or specify this parameter
    # as NONE, you must specify the Auth option."
    if "DefaultAuthScheme" not in kwargs:
        kwargs.setdefault("Auth", PROXY_AUTH)
    return rds.create_db_proxy(
        DBProxyName=name, VpcSubnetIds=subnets, **kwargs
    )["DBProxy"]


def test_rds_create_db_proxy_returns_documented_defaults(rds, proxy_subnets):
    vpc_id, subnets = proxy_subnets
    proxy = _create_proxy(rds, subnets, "parity-proxy")

    assert proxy["DBProxyArn"].startswith(
        "arn:aws:rds:us-east-1:000000000000:db-proxy:prx-"
    )
    assert proxy["Status"] == "available"
    assert proxy["EngineFamily"] == "POSTGRESQL"
    assert proxy["VpcId"] == vpc_id
    assert proxy["VpcSubnetIds"] == subnets
    # AWS documents these defaults on CreateDBProxy / DBProxy.
    assert proxy["IdleClientTimeout"] == 1800
    assert proxy["RequireTLS"] is False
    assert proxy["DebugLogging"] is False
    assert proxy["EndpointNetworkType"] == "IPV4"
    assert proxy["TargetConnectionNetworkType"] == "IPV4"
    assert proxy["Endpoint"].startswith("parity-proxy.proxy-")
    assert proxy["Endpoint"].endswith(".us-east-1.rds.amazonaws.com")


def test_rds_create_db_proxy_creates_default_endpoint_and_target_group(
    rds, proxy_subnets,
):
    vpc_id, subnets = proxy_subnets
    proxy = _create_proxy(rds, subnets, "default-parts-proxy")

    endpoints = rds.describe_db_proxy_endpoints(
        DBProxyName="default-parts-proxy"
    )["DBProxyEndpoints"]
    assert len(endpoints) == 1
    endpoint = endpoints[0]
    assert endpoint["DBProxyEndpointName"] == "default-parts-proxy"
    assert endpoint["IsDefault"] is True
    assert endpoint["TargetRole"] == "READ_WRITE"
    assert endpoint["Endpoint"] == proxy["Endpoint"]
    assert endpoint["VpcId"] == vpc_id
    assert endpoint["DBProxyEndpointArn"].startswith(
        "arn:aws:rds:us-east-1:000000000000:db-proxy-endpoint:prx-endpoint-"
    )

    groups = rds.describe_db_proxy_target_groups(
        DBProxyName="default-parts-proxy"
    )["TargetGroups"]
    assert len(groups) == 1
    group = groups[0]
    assert group["TargetGroupName"] == "default"
    assert group["IsDefault"] is True
    assert group["Status"] == "available"
    assert group["TargetGroupArn"].startswith(
        "arn:aws:rds:us-east-1:000000000000:target-group:prx-tg-"
    )
    assert group["ConnectionPoolConfig"] == {
        "MaxConnectionsPercent": 100,
        "MaxIdleConnectionsPercent": 50,
        "ConnectionBorrowTimeout": 120,
        "SessionPinningFilters": [],
    }


def test_rds_db_proxy_sqlserver_connection_pool_defaults(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "sqlserver-proxy", EngineFamily="SQLSERVER")

    config = rds.describe_db_proxy_target_groups(
        DBProxyName="sqlserver-proxy"
    )["TargetGroups"][0]["ConnectionPoolConfig"]
    # "Default: 10 for RDS for Microsoft SQL Server" / "for SQL Server,
    # MaxIdleConnectionsPercent is 5".
    assert config["MaxConnectionsPercent"] == 10
    assert config["MaxIdleConnectionsPercent"] == 5


def test_rds_db_proxy_tags_and_auth_round_trip(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    proxy = _create_proxy(
        rds,
        subnets,
        "tagged-proxy",
        Auth=[{
            "Description": "main",
            "AuthScheme": "SECRETS",
            "SecretArn": "arn:aws:secretsmanager:us-east-1:000000000000:secret:db",
            "IAMAuth": "DISABLED",
        }],
        Tags=[{"Key": "env", "Value": "dev"}],
    )

    assert proxy["Auth"] == [{
        "Description": "main",
        "AuthScheme": "SECRETS",
        "SecretArn": "arn:aws:secretsmanager:us-east-1:000000000000:secret:db",
        "IAMAuth": "DISABLED",
    }]
    assert rds.list_tags_for_resource(
        ResourceName=proxy["DBProxyArn"]
    )["TagList"] == [{"Key": "env", "Value": "dev"}]


def test_rds_db_proxy_duplicate_name_and_unknown_lookups(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "dup-proxy")

    with pytest.raises(ClientError) as exc_info:
        _create_proxy(rds, subnets, "dup-proxy")
    assert exc_info.value.response["Error"]["Code"] == "DBProxyAlreadyExistsFault"
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400

    with pytest.raises(ClientError) as exc_info:
        rds.describe_db_proxies(DBProxyName="missing-proxy")
    assert exc_info.value.response["Error"]["Code"] == "DBProxyNotFoundFault"
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    with pytest.raises(ClientError) as exc_info:
        rds.describe_db_proxy_targets(
            DBProxyName="dup-proxy", TargetGroupName="not-default",
        )
    assert exc_info.value.response["Error"]["Code"] == "DBProxyTargetGroupNotFoundFault"


def test_rds_db_proxy_rejects_invalid_subnets(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    with pytest.raises(ClientError) as exc_info:
        _create_proxy(
            rds, [subnets[0], "subnet-does-not-exist"], "bad-subnet-proxy",
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidSubnet"


def test_rds_db_proxy_endpoint_lifecycle(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "endpoint-proxy")

    endpoint = rds.create_db_proxy_endpoint(
        DBProxyName="endpoint-proxy",
        DBProxyEndpointName="reader-endpoint",
        VpcSubnetIds=subnets,
        TargetRole="READ_ONLY",
    )["DBProxyEndpoint"]
    assert endpoint["IsDefault"] is False
    assert endpoint["TargetRole"] == "READ_ONLY"
    assert endpoint["Endpoint"].startswith("reader-endpoint.endpoint.proxy-")

    renamed = rds.modify_db_proxy_endpoint(
        DBProxyEndpointName="reader-endpoint",
        NewDBProxyEndpointName="reader-endpoint-2",
        VpcSecurityGroupIds=["sg-01234567"],
    )["DBProxyEndpoint"]
    assert renamed["DBProxyEndpointName"] == "reader-endpoint-2"
    assert renamed["VpcSecurityGroupIds"] == ["sg-01234567"]
    assert renamed["Endpoint"].startswith("reader-endpoint-2.endpoint.proxy-")

    deleted = rds.delete_db_proxy_endpoint(
        DBProxyEndpointName="reader-endpoint-2"
    )["DBProxyEndpoint"]
    assert deleted["Status"] == "deleting"
    assert [
        e["DBProxyEndpointName"]
        for e in rds.describe_db_proxy_endpoints(
            DBProxyName="endpoint-proxy"
        )["DBProxyEndpoints"]
    ] == ["endpoint-proxy"]


def test_rds_db_proxy_default_endpoint_cannot_be_modified_or_deleted(
    rds, proxy_subnets,
):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "immutable-default-proxy")

    with pytest.raises(ClientError) as exc_info:
        rds.modify_db_proxy_endpoint(
            DBProxyEndpointName="immutable-default-proxy",
            VpcSecurityGroupIds=["sg-01234567"],
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "InvalidDBProxyEndpointStateFault"
    )

    with pytest.raises(ClientError) as exc_info:
        rds.delete_db_proxy_endpoint(
            DBProxyEndpointName="immutable-default-proxy",
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "InvalidDBProxyEndpointStateFault"
    )


def test_rds_db_proxy_target_registration(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "target-proxy")
    rds.create_db_instance(
        DBInstanceIdentifier="proxy-target-pg",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )

    targets = rds.register_db_proxy_targets(
        DBProxyName="target-proxy",
        TargetGroupName="default",
        DBInstanceIdentifiers=["proxy-target-pg"],
    )["DBProxyTargets"]
    assert len(targets) == 1
    target = targets[0]
    assert target["Type"] == "RDS_INSTANCE"
    assert target["Role"] == "READ_WRITE"
    assert target["RdsResourceId"] == "proxy-target-pg"
    assert target["TargetArn"] == (
        "arn:aws:rds:us-east-1:000000000000:db:proxy-target-pg"
    )
    assert target["TargetHealth"]["State"] == "AVAILABLE"

    with pytest.raises(ClientError) as exc_info:
        rds.register_db_proxy_targets(
            DBProxyName="target-proxy",
            DBInstanceIdentifiers=["proxy-target-pg"],
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "DBProxyTargetAlreadyRegisteredFault"
    )

    with pytest.raises(ClientError) as exc_info:
        rds.register_db_proxy_targets(
            DBProxyName="target-proxy",
            DBInstanceIdentifiers=["no-such-instance"],
        )
    assert exc_info.value.response["Error"]["Code"] == "DBInstanceNotFound"

    with pytest.raises(ClientError) as exc_info:
        rds.deregister_db_proxy_targets(
            DBProxyName="target-proxy",
            DBInstanceIdentifiers=["no-such-instance"],
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "DBProxyTargetNotFoundFault"
    )

    rds.deregister_db_proxy_targets(
        DBProxyName="target-proxy",
        DBInstanceIdentifiers=["proxy-target-pg"],
    )
    assert rds.describe_db_proxy_targets(
        DBProxyName="target-proxy"
    )["Targets"] == []
    rds.delete_db_instance(
        DBInstanceIdentifier="proxy-target-pg", SkipFinalSnapshot=True,
    )


def test_rds_db_proxy_cluster_target_is_tracked_cluster(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "cluster-target-proxy", EngineFamily="MYSQL")
    rds.create_db_cluster(
        DBClusterIdentifier="proxy-target-cluster",
        Engine="aurora-mysql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )

    target = rds.register_db_proxy_targets(
        DBProxyName="cluster-target-proxy",
        DBClusterIdentifiers=["proxy-target-cluster"],
    )["DBProxyTargets"][0]
    assert target["Type"] == "TRACKED_CLUSTER"
    assert target["TrackedClusterId"] == "proxy-target-cluster"
    assert target["RdsResourceId"] == "proxy-target-cluster"
    assert target["TargetArn"] == (
        "arn:aws:rds:us-east-1:000000000000:cluster:proxy-target-cluster"
    )
    rds.delete_db_cluster(
        DBClusterIdentifier="proxy-target-cluster", SkipFinalSnapshot=True,
    )


def test_rds_modify_db_proxy_target_group_connection_pool(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "pool-proxy")

    group = rds.modify_db_proxy_target_group(
        DBProxyName="pool-proxy",
        TargetGroupName="default",
        ConnectionPoolConfig={
            "MaxConnectionsPercent": 80,
            "MaxIdleConnectionsPercent": 40,
            "ConnectionBorrowTimeout": 30,
            "SessionPinningFilters": ["EXCLUDE_VARIABLE_SETS"],
            "InitQuery": "SET x=1",
        },
    )["DBProxyTargetGroup"]
    assert group["ConnectionPoolConfig"] == {
        "MaxConnectionsPercent": 80,
        "MaxIdleConnectionsPercent": 40,
        "ConnectionBorrowTimeout": 30,
        "SessionPinningFilters": ["EXCLUDE_VARIABLE_SETS"],
        "InitQuery": "SET x=1",
    }

    with pytest.raises(ClientError) as exc_info:
        rds.modify_db_proxy_target_group(
            DBProxyName="pool-proxy",
            TargetGroupName="default",
            NewName="renamed",
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_rds_modify_and_delete_db_proxy(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "mutable-proxy")

    proxy = rds.modify_db_proxy(
        DBProxyName="mutable-proxy",
        NewDBProxyName="mutable-proxy-2",
        RequireTLS=True,
        DebugLogging=True,
        IdleClientTimeout=600,
        SecurityGroups=["sg-0abcdef0"],
        RoleArn="arn:aws:iam::000000000000:role/other-role",
    )["DBProxy"]
    assert proxy["DBProxyName"] == "mutable-proxy-2"
    assert proxy["RequireTLS"] is True
    assert proxy["DebugLogging"] is True
    assert proxy["IdleClientTimeout"] == 600
    assert proxy["VpcSecurityGroupIds"] == ["sg-0abcdef0"]
    assert proxy["RoleArn"] == "arn:aws:iam::000000000000:role/other-role"
    assert proxy["Endpoint"].startswith("mutable-proxy-2.proxy-")

    # The default endpoint follows the rename.
    endpoints = rds.describe_db_proxy_endpoints(
        DBProxyName="mutable-proxy-2"
    )["DBProxyEndpoints"]
    assert [e["DBProxyEndpointName"] for e in endpoints] == ["mutable-proxy-2"]

    deleted = rds.delete_db_proxy(DBProxyName="mutable-proxy-2")["DBProxy"]
    assert deleted["Status"] == "deleting"
    with pytest.raises(ClientError) as exc_info:
        rds.describe_db_proxies(DBProxyName="mutable-proxy-2")
    assert exc_info.value.response["Error"]["Code"] == "DBProxyNotFoundFault"
    # Deleting the proxy takes its endpoints with it.
    with pytest.raises(ClientError) as exc_info:
        rds.describe_db_proxy_endpoints(DBProxyName="mutable-proxy-2")
    assert exc_info.value.response["Error"]["Code"] == "DBProxyNotFoundFault"


def test_rds_db_proxy_rejects_invalid_names_and_engine_family(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets

    with pytest.raises(ClientError) as exc_info:
        _create_proxy(rds, subnets, "9-starts-with-digit")
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"

    with pytest.raises(ClientError) as exc_info:
        _create_proxy(rds, subnets, "trailing-hyphen-")
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"

    with pytest.raises(ClientError) as exc_info:
        _create_proxy(rds, subnets, "oracle-proxy", EngineFamily="ORACLE")
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_rds_db_proxy_requires_auth_without_iam_default_scheme(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets

    # "If you don't specify DefaultAuthScheme or specify this parameter as
    # NONE, you must specify the Auth option."
    with pytest.raises(ClientError) as exc_info:
        rds.create_db_proxy(
            DBProxyName="no-auth-proxy",
            EngineFamily="POSTGRESQL",
            RoleArn="arn:aws:iam::000000000000:role/rds-proxy-role",
            VpcSubnetIds=subnets,
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "InvalidParameterCombination"
    )

    with pytest.raises(ClientError) as exc_info:
        rds.create_db_proxy(
            DBProxyName="none-scheme-proxy",
            EngineFamily="POSTGRESQL",
            RoleArn="arn:aws:iam::000000000000:role/rds-proxy-role",
            VpcSubnetIds=subnets,
            DefaultAuthScheme="NONE",
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "InvalidParameterCombination"
    )

    # IAM_AUTH stands alone.
    proxy = rds.create_db_proxy(
        DBProxyName="iam-auth-proxy",
        EngineFamily="POSTGRESQL",
        RoleArn="arn:aws:iam::000000000000:role/rds-proxy-role",
        VpcSubnetIds=subnets,
        DefaultAuthScheme="IAM_AUTH",
    )["DBProxy"]
    assert proxy["DefaultAuthScheme"] == "IAM_AUTH"
    assert proxy["Auth"] == []


def test_rds_db_proxy_validates_documented_ranges(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets

    # "Constraints: 1 to 28,800"
    for bad in (0, 28801):
        with pytest.raises(ClientError) as exc_info:
            _create_proxy(
                rds, subnets, "timeout-proxy", IdleClientTimeout=bad,
            )
        assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"

    _create_proxy(rds, subnets, "range-proxy")
    for field, bad in (
        ("MaxConnectionsPercent", 0),
        ("MaxConnectionsPercent", 101),
        ("ConnectionBorrowTimeout", 301),
    ):
        with pytest.raises(ClientError) as exc_info:
            rds.modify_db_proxy_target_group(
                DBProxyName="range-proxy",
                TargetGroupName="default",
                ConnectionPoolConfig={field: bad},
            )
        assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"

    # "Must be between 0 and the value of MaxConnectionsPercent."
    with pytest.raises(ClientError) as exc_info:
        rds.modify_db_proxy_target_group(
            DBProxyName="range-proxy",
            TargetGroupName="default",
            ConnectionPoolConfig={
                "MaxConnectionsPercent": 50,
                "MaxIdleConnectionsPercent": 60,
            },
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"

    # "If you specify MaxIdleConnectionsPercent, then you must also include a
    # value for MaxConnectionsPercent."
    with pytest.raises(ClientError) as exc_info:
        rds.modify_db_proxy_target_group(
            DBProxyName="range-proxy",
            TargetGroupName="default",
            ConnectionPoolConfig={"MaxIdleConnectionsPercent": 10},
        )
    assert exc_info.value.response["Error"]["Code"] == (
        "InvalidParameterCombination"
    )


def test_rds_db_proxy_max_idle_defaults_to_half_of_max_connections(
    rds, proxy_subnets,
):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "half-proxy")

    # "The default value is half of the value of MaxConnectionsPercent. For
    # example, if MaxConnectionsPercent is 80, then the default value of
    # MaxIdleConnectionsPercent is 40."
    config = rds.modify_db_proxy_target_group(
        DBProxyName="half-proxy",
        TargetGroupName="default",
        ConnectionPoolConfig={"MaxConnectionsPercent": 80},
    )["DBProxyTargetGroup"]["ConnectionPoolConfig"]
    assert config["MaxConnectionsPercent"] == 80
    assert config["MaxIdleConnectionsPercent"] == 40
    assert config["ConnectionBorrowTimeout"] == 120


def test_rds_db_proxy_rejects_enum_values(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets

    for field, bad in (
        ("DefaultAuthScheme", "PASSWORD"),
        ("EndpointNetworkType", "IPV5"),
        ("TargetConnectionNetworkType", "DUAL"),
    ):
        with pytest.raises(ClientError) as exc_info:
            _create_proxy(rds, subnets, "enum-proxy", **{field: bad})
        assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_rds_db_proxy_sqlserver_endpoint_must_be_read_write(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "mssql-proxy", EngineFamily="SQLSERVER")

    # "The only role that proxies for RDS for Microsoft SQL Server support is
    # READ_WRITE."
    with pytest.raises(ClientError) as exc_info:
        rds.create_db_proxy_endpoint(
            DBProxyName="mssql-proxy",
            DBProxyEndpointName="mssql-reader",
            VpcSubnetIds=subnets,
            TargetRole="READ_ONLY",
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_rds_db_proxy_target_engine_must_match_engine_family(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "family-proxy", EngineFamily="MYSQL")
    rds.create_db_instance(
        DBInstanceIdentifier="family-pg",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )

    with pytest.raises(ClientError) as exc_info:
        rds.register_db_proxy_targets(
            DBProxyName="family-proxy",
            DBInstanceIdentifiers=["family-pg"],
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"
    rds.delete_db_instance(
        DBInstanceIdentifier="family-pg", SkipFinalSnapshot=True,
    )


def test_rds_db_proxy_takes_a_single_target(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "single-target-proxy")
    for identifier in ("single-pg-a", "single-pg-b"):
        rds.create_db_instance(
            DBInstanceIdentifier=identifier,
            DBInstanceClass="db.t3.micro",
            Engine="postgres",
            MasterUsername="admin",
            MasterUserPassword="password123",
            AllocatedStorage=20,
        )

    rds.register_db_proxy_targets(
        DBProxyName="single-target-proxy",
        DBInstanceIdentifiers=["single-pg-a"],
    )
    # "Each proxy can be associated with a single target DB instance."
    with pytest.raises(ClientError) as exc_info:
        rds.register_db_proxy_targets(
            DBProxyName="single-target-proxy",
            DBInstanceIdentifiers=["single-pg-b"],
        )
    assert exc_info.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert len(rds.describe_db_proxy_targets(
        DBProxyName="single-target-proxy"
    )["Targets"]) == 1

    for identifier in ("single-pg-a", "single-pg-b"):
        rds.delete_db_instance(
            DBInstanceIdentifier=identifier, SkipFinalSnapshot=True,
        )


def test_rds_describe_db_proxies_paginates(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    names = [f"page-proxy-{i}" for i in range(3)]
    for name in names:
        _create_proxy(rds, subnets, name)

    # "Constraints: Minimum 20, maximum 100." botocore enforces the range
    # client-side, so drive the server check over the raw Query API.
    import requests
    response = requests.post(
        ENDPOINT,
        data={"Action": "DescribeDBProxies", "Version": "2014-10-31",
              "MaxRecords": "19"},
        headers={"Authorization": "AWS4-HMAC-SHA256 "
                 "Credential=test/20260824/us-east-1/rds/aws4_request"},
        timeout=10,
    )
    assert response.status_code == 400
    assert "<Code>InvalidParameterValue</Code>" in response.text

    first = rds.describe_db_proxies(MaxRecords=20)
    assert "Marker" not in first

    seen = []
    for page in rds.get_paginator("describe_db_proxies").paginate(
        PaginationConfig={"PageSize": 20},
    ):
        seen.extend(p["DBProxyName"] for p in page["DBProxies"])
    assert set(names).issubset(set(seen))
    assert len(seen) == len(set(seen))


def _delete_all_db_proxies(rds):
    for proxy in rds.describe_db_proxies(MaxRecords=100)["DBProxies"]:
        rds.delete_db_proxy(DBProxyName=proxy["DBProxyName"])


def test_rds_db_proxy_quota(rds, proxy_subnets):
    _vpc_id, subnets = proxy_subnets
    # The quota is account/Region-wide, so start and finish from a clean slate
    # rather than poisoning every later proxy test in this file.
    _delete_all_db_proxies(rds)
    try:
        # "Each AWS account ID is limited to 20 proxies."
        for i in range(20):
            _create_proxy(rds, subnets, f"quota-proxy-{i}")

        with pytest.raises(ClientError) as exc_info:
            _create_proxy(rds, subnets, "quota-proxy-over")
        assert exc_info.value.response["Error"]["Code"] == (
            "DBProxyQuotaExceededFault"
        )
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    finally:
        _delete_all_db_proxies(rds)


def test_rds_db_proxy_target_health_follows_the_backing_instance(
    rds, proxy_subnets,
):
    _vpc_id, subnets = proxy_subnets
    _create_proxy(rds, subnets, "health-proxy")
    rds.create_db_instance(
        DBInstanceIdentifier="health-pg",
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )
    target = rds.register_db_proxy_targets(
        DBProxyName="health-proxy", DBInstanceIdentifiers=["health-pg"],
    )["DBProxyTargets"][0]
    assert target["TargetHealth"]["State"] == "AVAILABLE"
    assert target["Endpoint"]

    def health():
        return rds.describe_db_proxy_targets(
            DBProxyName="health-proxy"
        )["Targets"][0]

    rds.stop_db_instance(DBInstanceIdentifier="health-pg")
    assert health()["TargetHealth"]["State"] == "UNAVAILABLE"
    rds.start_db_instance(DBInstanceIdentifier="health-pg")
    assert health()["TargetHealth"]["State"] == "AVAILABLE"

    # A target must not keep reporting itself available at an address that no
    # longer exists once its backing database is gone.
    rds.delete_db_instance(
        DBInstanceIdentifier="health-pg", SkipFinalSnapshot=True,
    )
    stale = health()
    assert stale["TargetHealth"]["State"] == "UNAVAILABLE"
    assert stale["TargetArn"] == ""
    assert stale["Endpoint"] == ""
    rds.deregister_db_proxy_targets(
        DBProxyName="health-proxy", DBInstanceIdentifiers=["health-pg"],
    )


def test_rds_cluster_echoes_serverlessv2_scaling_configuration(rds):
    """ServerlessV2ScalingConfiguration must round-trip on a cluster.

    Terraform's serverlessv2_scaling_configuration block reads back empty when
    the field is dropped, so every plan proposes adding it again.
    """
    cid = "qa-slv2-cluster"
    rds.create_db_cluster(
        DBClusterIdentifier=cid,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
        ServerlessV2ScalingConfiguration={"MinCapacity": 0.5, "MaxCapacity": 1.0},
    )
    c = rds.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0]
    slv2 = c.get("ServerlessV2ScalingConfiguration")
    assert slv2, "ServerlessV2ScalingConfiguration missing from DescribeDBClusters"
    assert slv2["MinCapacity"] == 0.5
    assert slv2["MaxCapacity"] == 1.0


def test_rds_instance_echoes_performance_insights_retention(rds):
    """PerformanceInsightsRetentionPeriod must reflect what was requested.

    The value was hardcoded to 7 on the record and then never serialised, so the
    provider read 0 and planned the same change on every run.
    """
    iid = "qa-pi-retention"
    rds.create_db_instance(
        DBInstanceIdentifier=iid,
        DBInstanceClass="db.t3.medium",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
        EnablePerformanceInsights=True,
        PerformanceInsightsRetentionPeriod=31,
    )
    i = rds.describe_db_instances(DBInstanceIdentifier=iid)["DBInstances"][0]
    assert i["PerformanceInsightsEnabled"] is True
    assert i.get("PerformanceInsightsRetentionPeriod") == 31


def test_rds_modify_cluster_sets_serverlessv2_scaling_configuration(rds):
    """ModifyDBCluster must accept ServerlessV2ScalingConfiguration too.

    A cluster created without it — or before it was stored at all — is brought
    into line by an update, not a create. If modify drops the field the plan
    proposes the block, the apply reports success, and the next plan proposes
    it again unchanged.
    """
    cid = "qa-slv2-modify"
    rds.create_db_cluster(
        DBClusterIdentifier=cid,
        Engine="aurora-postgresql",
        MasterUsername="admin",
        MasterUserPassword="password123",
    )
    assert not rds.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0].get(
        "ServerlessV2ScalingConfiguration"
    )

    rds.modify_db_cluster(
        DBClusterIdentifier=cid,
        ServerlessV2ScalingConfiguration={"MinCapacity": 2.0, "MaxCapacity": 8.0},
        ApplyImmediately=True,
    )
    slv2 = rds.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0][
        "ServerlessV2ScalingConfiguration"
    ]
    assert slv2["MinCapacity"] == 2.0
    assert slv2["MaxCapacity"] == 8.0


def test_rds_cluster_endpoint_alias_survives_the_record_changing_shape():
    """The endpoint alias is read from both shapes the cluster record takes.

    A cluster carries ``Endpoint`` as a bare string when it is created and as an
    {Address, Port, HostedZoneId} record once a container has run. Reading only
    the string attaches the alias on the first launch and skips it on every
    relaunch — which is the one case the alias exists for, so it looks correct
    until something restarts.
    """
    from ministack.services import rds as rds_service

    name = "mydb.cluster-abc123.us-east-2.rds.amazonaws.com"
    reader = "mydb.cluster-ro-abc123.us-east-2.rds.amazonaws.com"
    # The reader name rides along in shared-container mode: CreateDBCluster
    # hands it out, so it has to resolve to the container that serves reads —
    # which, while reads cannot move, is the writer's own container.
    assert rds_service._cluster_endpoint_aliases({"Endpoint": name}) == [name, reader]
    assert rds_service._cluster_endpoint_aliases(
        {"Endpoint": {"Address": name, "Port": 5432}}) == [name, reader]

    # An address is not a name. An earlier container may have left one behind,
    # and aliasing it would pin the endpoint to an address that has already moved.
    assert rds_service._cluster_endpoint_aliases({"Endpoint": "172.20.0.4"}) == []
    # Nor is the host-run fallback: registering "localhost" (or MINISTACK_HOST)
    # as a network alias would hijack that name inside the Docker network.
    assert rds_service._cluster_endpoint_aliases({"Endpoint": "localhost"}) == []
    assert rds_service._cluster_endpoint_aliases(
        {"Endpoint": {"Address": rds_service._MINISTACK_HOST, "Port": 5432}}) == []
    assert rds_service._cluster_endpoint_aliases(
        {"Endpoint": {"Address": "172.20.0.4"}}) == []
    assert rds_service._cluster_endpoint_aliases({}) == []

    # The reader alias derives from the writer name (same unique suffix), not
    # from whatever ReaderEndpoint currently holds — after the first sync that
    # field carries an address, and the created name must survive relaunches.
    assert rds_service._cluster_endpoint_aliases(
        {"Endpoint": name, "ReaderEndpoint": "172.20.0.9"}
    ) == [name, reader]


def test_rds_network_aliases_only_on_user_defined_networks():
    """Docker refuses network-scoped aliases outside user-defined networks.

    Asking for one on the default bridge fails the container outright — "network
    -scoped alias is supported only for containers in user defined networks" —
    so a ministack started with a plain `docker run` must skip the alias rather
    than fail to start its databases.
    """
    from ministack.services import rds as rds_service

    for network in ("bridge", "host", "none", "", None):
        assert not rds_service._network_supports_aliases(network), network
    for network in ("ministack_default", "my-compose_default", "anything-else"):
        assert rds_service._network_supports_aliases(network), network


def test_rds_container_worker_does_not_clobber_an_intervened_stop(monkeypatch):
    """StopDBInstance while the create worker is still starting the container
    must stay stopped: the finishing worker used to write "available"
    unconditionally, so a proxy target went back to AVAILABLE and pollers saw
    the instance running again."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "_get_docker", lambda: None)
    instance = {"DBInstanceIdentifier": "stopped-mid-create",
                "DBInstanceStatus": "stopped", "Engine": "postgres"}
    m._start_rds_container_for_instance("stopped-mid-create", instance)
    assert instance["DBInstanceStatus"] == "stopped"

    instance["DBInstanceStatus"] = "creating"
    m._start_rds_container_for_instance("stopped-mid-create", instance)
    assert instance["DBInstanceStatus"] == "available"


def test_rds_cluster_reader_alias_skipped_under_pg_replication(monkeypatch):
    """With PG streaming replication on, a standby serves reads — the
    cluster-ro- name must not pin to the writer's container."""
    from ministack.services import rds as rds_service

    name = "mydb.cluster-abc123.us-east-2.rds.amazonaws.com"
    monkeypatch.setattr(rds_service, "RDS_PG_CLUSTER_REPLICATION", True)
    assert rds_service._cluster_endpoint_aliases(
        {"Endpoint": name, "Engine": "aurora-postgresql"}) == [name]
    # Aurora MySQL keeps aliasing the shared container even with the flag on.
    assert rds_service._cluster_endpoint_aliases(
        {"Endpoint": name, "Engine": "aurora-mysql"}) == [
        name, "mydb.cluster-ro-abc123.us-east-2.rds.amazonaws.com"]


_GLOBAL_ALIAS_NAME = "gdb.global-abc123def456.global.rds.amazonaws.com"


def _global_alias_world(monkeypatch, writer="a", fail_first_connect=False):
    """Two clusters in one global cluster, behind a fake Docker that models
    network-scoped aliases: a container keeps them only until it leaves the
    network, and rejoining hands out the next address. With
    ``fail_first_connect`` the first connect raises."""
    from ministack.services import rds as m

    gc = {"GlobalClusterIdentifier": "gdb", "_EndpointToken": "abc123def456"}
    clusters, containers, calls = {}, {}, []
    for index, cid in enumerate(("a", "b"), start=1):
        arn = f"arn:aws:rds:us-east-1:000000000000:cluster:{cid}"
        clusters[arn] = {
            "DBClusterIdentifier": cid, "DBClusterArn": arn,
            "GlobalClusterIdentifier": "gdb", "Engine": "aurora-postgresql",
            "Endpoint": f"{cid}.cluster-abc123.us-east-1.rds.amazonaws.com",
            "_shared_container_id": f"c-{cid}",
            "_shared_internal_address": f"10.0.0.{index}",
            "_shared_container_ready": True,
        }
        container = type("FakeContainer", (), {})()
        container.attrs = {"NetworkSettings": {"Networks": {"net": {
            "Aliases": m._cluster_endpoint_aliases(clusters[arn])
            + ([_GLOBAL_ALIAS_NAME] if cid == writer else []),
            "IPAddress": f"10.0.0.{index}"}}}}
        container.reload = lambda: None
        containers[f"c-{cid}"] = container
    gc["GlobalClusterMembers"] = [
        {"DBClusterArn": arn, "IsWriter": c["DBClusterIdentifier"] == writer}
        for arn, c in clusters.items()]

    class Network:
        next_ip = 50

        def disconnect(self, container):
            calls.append(("disconnect", container))
            container.attrs["NetworkSettings"]["Networks"]["net"] = {}

        def connect(self, container, aliases):
            calls.append(("connect", container, list(aliases)))
            if fail_first_connect and sum(c[0] == "connect" for c in calls) == 1:
                raise RuntimeError("connect failed")
            Network.next_ip += 1
            container.attrs["NetworkSettings"]["Networks"]["net"] = {
                "Aliases": list(aliases), "IPAddress": f"10.0.0.{Network.next_ip}"}

    class Docker:
        class containers:
            get = staticmethod(lambda cid: containers[cid])

        class networks:
            get = staticmethod(lambda _name: Network())

    monkeypatch.setattr(m, "_get_docker", lambda: Docker)
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: "net")
    monkeypatch.setattr(m, "_global_clusters", {"gdb": gc})
    monkeypatch.setattr(m, "_resolve_global_member_cluster",
                        lambda member: clusters.get(member["DBClusterArn"]))
    monkeypatch.setattr(m, "_cluster_member_instances", lambda _cluster: [])
    replication = []
    monkeypatch.setattr(m, "_configure_or_defer_mysql_replication",
                        lambda cid, _cluster: replication.append(cid))
    by_id = {c["DBClusterIdentifier"]: c for c in clusters.values()}
    return m, gc, by_id, containers, calls, replication


def test_rds_global_writer_endpoint_alias_only_for_the_writer_member(monkeypatch):
    """Docker answers a name carried by several containers with all of their
    addresses, so the global endpoint may sit on the writer's container alone."""
    m, _gc, clusters, *_ = _global_alias_world(monkeypatch)
    assert m._global_writer_endpoint_aliases(clusters["a"]) == [_GLOBAL_ALIAS_NAME]
    assert m._global_writer_endpoint_aliases(clusters["b"]) == []
    assert m._global_writer_endpoint_aliases(
        {"DBClusterIdentifier": "solo", "DBClusterArn": "arn:x"}) == []


def test_rds_global_writer_endpoint_alias_moves_with_the_writer(monkeypatch):
    """After a switchover the global name must follow the new writer: the old
    writer is rejoined without it first (so the name never resolves to two
    containers), the new one gains it, and the internal address follows the
    container to its new IP. A member already in the right state is left
    alone, since rejoining the network costs it its address."""
    m, gc, clusters, containers, calls, replication = _global_alias_world(monkeypatch)

    m._sync_global_writer_endpoint_aliases(gc)
    assert calls == [] and replication == []

    for member in gc["GlobalClusterMembers"]:
        member["IsWriter"] = not member["IsWriter"]
    m._sync_global_writer_endpoint_aliases(gc)

    connects = [c for c in calls if c[0] == "connect"]
    assert [c[1] for c in connects] == [containers["c-a"], containers["c-b"]]
    assert connects[0][2] == m._cluster_endpoint_aliases(clusters["a"])
    assert _GLOBAL_ALIAS_NAME in connects[1][2]
    assert clusters["a"]["_shared_internal_address"] == "10.0.0.51"
    assert clusters["b"]["_shared_internal_address"] == "10.0.0.52"
    # Replicas are re-pointed for the writer only.
    assert replication == ["b"]


def test_rds_leaving_a_global_cluster_drops_the_global_alias(monkeypatch):
    """A cluster that leaves its global cluster must stop answering to the
    global endpoint."""
    m, _gc, clusters, _containers, calls, _ = _global_alias_world(monkeypatch)
    m._move_global_writer_alias(_GLOBAL_ALIAS_NAME, [(clusters["a"], False)])
    assert [c[0] for c in calls] == ["disconnect", "connect"]
    assert _GLOBAL_ALIAS_NAME not in calls[1][2]


def test_rds_cluster_launch_carries_the_global_writer_alias(monkeypatch):
    """A writer launched (or relaunched) joins the network already holding the
    global endpoint; a non-writer member does not."""
    m, _gc, clusters, *_ = _global_alias_world(monkeypatch)
    launches = {}

    def run(_client, _engine, kwargs, tls_names=None, server_flags=""):
        launches[kwargs["name"]] = kwargs["networking_config"]["net"]["Aliases"]
        raise RuntimeError("stop after launch")

    monkeypatch.setattr(m, "_run_rds_container", run)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    for cid in ("a", "b"):
        cluster = dict(clusters[cid], MasterUsername="admin",
                       _MasterUserPassword="password123", DatabaseName="mydb")
        m._start_cluster_shared_container(cid, cluster)
    with_global = {name for name, aliases in launches.items() if _GLOBAL_ALIAS_NAME in aliases}
    assert len(launches) == 2 and len(with_global) == 1
    assert next(iter(with_global)).endswith("-cluster-a")

    # A writer whose Endpoint holds an address rather than a name still gets
    # the global name, without the address becoming an alias.
    launches.clear()
    cluster = dict(clusters["a"], Endpoint="172.20.0.4", MasterUsername="admin",
                   _MasterUserPassword="password123", DatabaseName="mydb")
    m._start_cluster_shared_container("a", cluster)
    assert list(launches.values()) == [[_GLOBAL_ALIAS_NAME]]


def test_rds_every_global_member_certificate_lists_the_global_name(monkeypatch):
    """On AWS each member's server certificate lists the global endpoint, a
    secondary's included (AWS: tls-secondary-before-switchover); a cluster
    outside a global cluster does not get it."""
    m, gc, clusters, *_ = _global_alias_world(monkeypatch)
    names = {}

    def run(_client, _engine, kwargs, tls_names=(), server_flags=""):
        names[kwargs["name"]] = list(tls_names)
        raise RuntimeError("stop after launch")

    monkeypatch.setattr(m, "_run_rds_container", run)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    for cid in ("a", "b"):
        cluster = dict(clusters[cid], MasterUsername="admin",
                       _MasterUserPassword="password123", DatabaseName="mydb")
        m._start_cluster_shared_container(cid, cluster)
    assert len(names) == 2
    assert all(_GLOBAL_ALIAS_NAME in tls for tls in names.values())

    names.clear()
    solo = dict(clusters["a"], MasterUsername="admin", _MasterUserPassword="password123",
                DatabaseName="mydb")
    solo.pop("GlobalClusterIdentifier")
    m._start_cluster_shared_container("a", solo)
    assert [_GLOBAL_ALIAS_NAME in tls for tls in names.values()] == [False]

    # Without a network that takes aliases the cluster names stay out of the
    # certificate, and so does the global name.
    names.clear()
    monkeypatch.setattr(m, "_network_supports_aliases", lambda _network: False)
    m._start_cluster_shared_container("a", dict(clusters["a"], MasterUsername="admin",
                                                _MasterUserPassword="password123", DatabaseName="mydb"))
    assert [_GLOBAL_ALIAS_NAME in tls for tls in names.values()] == [False]


def test_rds_global_name_left_out_of_the_certificate_when_not_ascii(monkeypatch):
    """A non-ASCII global identifier, which AWS refuses, must not stop the member's certificate being signed."""
    m, gc, clusters, *_ = _global_alias_world(monkeypatch)
    cluster = next(iter(clusters.values()))
    assert m._global_member_certificate_names(cluster) == [_GLOBAL_ALIAS_NAME]
    gc["GlobalClusterIdentifier"] = "gdbé"
    assert m._global_member_certificate_names(cluster) == []
    m._pg_server_material([cluster["Endpoint"], *m._global_member_certificate_names(cluster)], ["127.0.0.1"])


def test_rds_pg_reader_certificate_lists_the_global_name(monkeypatch):
    """A hot-standby reader owns its container, and on AWS an instance's
    certificate lists the global name whatever its role."""
    m, _gc, clusters, *_ = _global_alias_world(monkeypatch)
    names = []

    def run(_client, _engine, _kwargs, tls_names=(), server_flags=""):
        names.append(list(tls_names))
        raise RuntimeError("stop after launch")

    monkeypatch.setattr(m, "_run_rds_container", run)
    monkeypatch.setattr(m, "_next_port", lambda: 25999)
    cluster = dict(clusters["b"], MasterUsername="admin", _MasterUserPassword="password123",
                   DatabaseName="mydb", _shared_internal_port=5432)
    m._start_pg_reader_container("b-2", cluster)
    assert len(names) == 1 and _GLOBAL_ALIAS_NAME in names[0]


def _flip_global_writer(gc):
    for member in gc["GlobalClusterMembers"]:
        member["IsWriter"] = not member["IsWriter"]


def test_rds_global_alias_not_moved_while_a_pg_standby_depends_on_the_old_writer(monkeypatch):
    """Rejoining the network can change the writer's address, which would strand
    its hot standbys, so no container may move (half a move leaves the name on two)."""
    m, gc, clusters, _containers, calls, _ = _global_alias_world(monkeypatch)
    monkeypatch.setattr(m, "_cluster_member_instances",
                        lambda cluster: [{"_pg_standby": True}] if cluster is clusters["a"] else [])
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    assert calls == []


def test_rds_global_alias_failed_move_restores_the_previous_aliases(monkeypatch):
    """A failed rejoin must not leave the cluster endpoint unreachable, must
    follow the container to the address it came back on, and must not hand the
    name to the new writer while the old one still carries it."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(
        monkeypatch, fail_first_connect=True)
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    connects = [c for c in calls if c[0] == "connect"]
    assert len(connects) == 2
    assert connects[0][1] is connects[1][1] is containers["c-a"]
    assert _GLOBAL_ALIAS_NAME not in connects[0][2]
    assert _GLOBAL_ALIAS_NAME in connects[1][2]
    restored = containers["c-a"].attrs["NetworkSettings"]["Networks"]["net"]["IPAddress"]
    assert clusters["a"]["_shared_internal_address"] == restored
    assert clusters["b"]["_shared_internal_address"] == "10.0.0.2"


def test_rds_global_alias_replication_error_does_not_fail_the_writer_change(monkeypatch):
    """The writer change is already committed when replicas are re-pointed, so
    a failure there must not surface, nor skip the address refresh."""
    m, gc, clusters, _containers, _calls, _ = _global_alias_world(monkeypatch)

    def boom(_cid, _cluster):
        raise RuntimeError("replication failed")

    monkeypatch.setattr(m, "_configure_or_defer_mysql_replication", boom)
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    assert clusters["a"]["_shared_internal_address"] == "10.0.0.51"
    assert clusters["b"]["_shared_internal_address"] == "10.0.0.52"


def _global_switch_spy(monkeypatch):
    """Stub the switch internals; return (m, live global cluster, synced list)."""
    from ministack.services import rds as m

    live = {"GlobalClusterIdentifier": "gdb"}
    synced = []
    monkeypatch.setattr(m, "_global_clusters", {"gdb": live})
    monkeypatch.setattr(m, "_resolve_global_cluster", lambda gid: live if gid == "gdb" else None)
    monkeypatch.setattr(m, "_global_cluster_xml", lambda gc: "<x/>")
    monkeypatch.setattr(m, "_sync_global_writer_endpoint_aliases", synced.append)
    return m, live, synced


@pytest.mark.parametrize("handler, params, patched", [
    ("_switchover_global_cluster", {"GlobalClusterIdentifier": ["gdb"]}, "_planned_mysql_global_writer_switch"),
    ("_failover_global_cluster", {"GlobalClusterIdentifier": ["gdb"]}, "_planned_mysql_global_writer_switch"),
    ("_failover_global_cluster", {"GlobalClusterIdentifier": ["gdb"], "AllowDataLoss": ["true"]},
     "_switch_global_cluster_writer"),
])
def test_rds_global_switch_handlers_sync_aliases_on_the_live_global_cluster(
        monkeypatch, handler, params, patched):
    """The alias must follow the writer on the stored global cluster, not on the
    copy the switch returns, and only when the switch succeeded."""
    m, live, synced = _global_switch_spy(monkeypatch)
    monkeypatch.setattr(m, patched, lambda *a, **k: dict(live))
    assert getattr(m, handler)(params)[0] == 200
    assert len(synced) == 1 and synced[0] is live

    synced.clear()
    error = (400, {}, b"error")
    monkeypatch.setattr(m, patched, lambda *a, **k: error)
    assert getattr(m, handler)(params) == error
    assert synced == []


def test_rds_global_alias_follows_a_rename(monkeypatch):
    """A renamed global cluster hands out a new endpoint; the writer's container
    must carry it in place of the old one, and the secondary stays untouched."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(monkeypatch)
    gc["GlobalClusterIdentifier"] = "gdb2"
    new_name = m._global_cluster_endpoint(gc)
    assert new_name != _GLOBAL_ALIAS_NAME
    m._sync_global_writer_endpoint_aliases(gc)
    connects = [c for c in calls if c[0] == "connect"]
    assert [c[1] for c in connects] == [containers["c-a"]]
    assert connects[0][2] == m._cluster_endpoint_aliases(clusters["a"]) + [new_name]


def test_rds_modify_global_cluster_rename_syncs_aliases(monkeypatch):
    """Only a rename moves the alias; other modifications leave the network alone."""
    m, live, synced = _global_switch_spy(monkeypatch)
    live.update(GlobalClusterArn="arn:aws:rds::000000000000:global-cluster:gdb", GlobalClusterMembers=[])
    monkeypatch.setattr(m, "_mysql_global_writer_switch_mutation_error", lambda _cluster: None)
    monkeypatch.setattr(m, "_tags", {})
    # Record the identifier at call time: the sync must see the renamed cluster.
    monkeypatch.setattr(m, "_sync_global_writer_endpoint_aliases",
                        lambda gc: synced.append((gc, gc["GlobalClusterIdentifier"])))
    assert m._modify_global_cluster({"GlobalClusterIdentifier": ["gdb"], "DeletionProtection": ["true"]})[0] == 200
    assert synced == []
    assert m._modify_global_cluster(
        {"GlobalClusterIdentifier": ["gdb"], "NewGlobalClusterIdentifier": ["gdb2"]})[0] == 200
    assert len(synced) == 1 and synced[0][0] is live and synced[0][1] == "gdb2"
    assert live["GlobalClusterIdentifier"] == "gdb2"


def test_rds_global_alias_waits_for_a_starting_container(monkeypatch):
    """The readiness probe holds a starting container's launch address, so a
    move that involves it waits until it is ready, then runs."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(monkeypatch)
    starting = {"DBInstanceStatus": "creating"}
    monkeypatch.setattr(m, "_cluster_member_instances",
                        lambda cluster: [starting] if cluster is clusters["b"] else [])
    clusters["b"]["_shared_container_ready"] = False
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    assert calls == []

    clusters["b"]["_shared_container_ready"] = True
    starting["DBInstanceStatus"] = "available"
    m._apply_deferred_global_writer_alias(clusters["b"])
    connects = [c for c in calls if c[0] == "connect"]
    assert [c[1] for c in connects] == [containers["c-a"], containers["c-b"]]
    assert _GLOBAL_ALIAS_NAME in connects[1][2]


def test_rds_global_alias_waits_for_a_rebooting_container(monkeypatch):
    """A reboot restarts the container and probes its old address, so a ready
    cluster with a rebooting instance is held back like a starting one."""
    m, gc, clusters, _containers, calls, _ = _global_alias_world(monkeypatch)
    rebooting = {"DBInstanceStatus": "rebooting"}
    monkeypatch.setattr(m, "_cluster_member_instances",
                        lambda cluster: [rebooting] if cluster is clusters["a"] else [])
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    assert calls == []
    rebooting["DBInstanceStatus"] = "available"
    m._apply_deferred_global_writer_alias(clusters["a"])
    assert [c[1] for c in calls if c[0] == "connect"] == [_containers["c-a"], _containers["c-b"]]


def test_rds_failed_start_releases_a_held_back_move(monkeypatch):
    """A starting writer that fails never becomes ready; once it has failed the
    held-back move runs, so the new writer gets the name."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(monkeypatch)
    instance = {"DBInstanceStatus": "creating"}
    monkeypatch.setattr(m, "_cluster_member_instances",
                        lambda cluster: [instance] if cluster is clusters["a"] else [])
    clusters["a"].update(_shared_container_ready=False, Status="creating")
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    assert calls == []
    # A failed first instance leaves the cluster "creating" (derived from its
    # members), so only the member status shows the wait is over.
    instance["DBInstanceStatus"] = "failed"
    m._apply_deferred_global_writer_alias(clusters["a"])
    connects = [c for c in calls if c[0] == "connect"]
    assert [c[1] for c in connects] == [containers["c-a"], containers["c-b"]]
    assert _GLOBAL_ALIAS_NAME in connects[1][2]


def test_rds_hook_drops_an_old_name_left_on_another_member(monkeypatch):
    """A rename during a held-back switchover leaves the old name on the old
    writer; the hook run for the new writer drops it there too."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(monkeypatch)
    clusters["b"].update(_shared_container_ready=False, Status="starting")
    _flip_global_writer(gc)
    gc["GlobalClusterIdentifier"] = "gdb2"
    for c in clusters.values():
        c["GlobalClusterIdentifier"] = "gdb2"
    monkeypatch.setattr(m, "_global_clusters", {"gdb2": gc})
    m._sync_global_writer_endpoint_aliases(gc)
    assert calls == []
    clusters["b"].update(_shared_container_ready=True, Status="available")
    m._apply_deferred_global_writer_alias(clusters["b"])
    aliases = {cid: containers[f"c-{cid}"].attrs["NetworkSettings"]["Networks"]["net"]["Aliases"] for cid in "ab"}
    assert _GLOBAL_ALIAS_NAME not in aliases["a"] and _GLOBAL_ALIAS_NAME not in aliases["b"]
    assert m._global_cluster_endpoint(gc) in aliases["b"]


def test_rds_hook_keeps_the_current_name_on_the_old_writer_during_a_hold(monkeypatch):
    """While a switchover waits on the new writer, the old writer keeps the
    current name; the hook run for some other reason must not drop it early."""
    m, gc, clusters, _containers, calls, _ = _global_alias_world(monkeypatch)
    rebooting = {"DBInstanceStatus": "rebooting"}
    monkeypatch.setattr(m, "_cluster_member_instances",
                        lambda cluster: [rebooting] if cluster is clusters["b"] else [])
    _flip_global_writer(gc)
    m._apply_deferred_global_writer_alias(clusters["a"])
    assert calls == []


def test_rds_stopped_old_writer_does_not_hold_back_the_move(monkeypatch):
    """No readiness probe polls a stopped or failed container, so a failover away
    from one moves the name at once instead of waiting for a start that may
    never come."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(monkeypatch)
    clusters["a"].update(_shared_container_ready=False, Status="stopped")
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    connects = [c for c in calls if c[0] == "connect"]
    assert [c[1] for c in connects] == [containers["c-a"], containers["c-b"]]
    assert _GLOBAL_ALIAS_NAME in connects[1][2]


def test_rds_ready_container_drops_a_global_name_it_no_longer_owns(monkeypatch):
    """A writer that left its global cluster while stopped keeps the name across
    the restart; once ready it rejoins without it. A container with only the
    names it should carry is left alone."""
    m, gc, clusters, containers, calls, _ = _global_alias_world(monkeypatch)
    m._apply_deferred_global_writer_alias(clusters["a"])
    assert calls == []

    gc["GlobalClusterMembers"] = [mem for mem in gc["GlobalClusterMembers"] if not mem["IsWriter"]]
    clusters["a"].pop("GlobalClusterIdentifier")
    m._apply_deferred_global_writer_alias(clusters["a"])
    connects = [c for c in calls if c[0] == "connect"]
    assert [c[1] for c in connects] == [containers["c-a"]]
    assert connects[0][2] == m._cluster_endpoint_aliases(clusters["a"])


def test_rds_global_alias_failed_writer_move_still_repoints_replicas(monkeypatch):
    """When the writer's reconnect fails and the restore lands on another
    address, replicas must follow it."""
    m, gc, clusters, _containers, _calls, replication = _global_alias_world(
        monkeypatch, fail_first_connect=True)
    gc["GlobalClusterIdentifier"] = "gdb2"
    m._sync_global_writer_endpoint_aliases(gc)
    assert clusters["a"]["_shared_internal_address"] == "10.0.0.51"
    assert replication == ["a"]


def test_rds_global_alias_move_follows_an_address_shaped_endpoint(monkeypatch):
    """Without endpoint aliases the reported endpoint is the container address,
    so it must follow the container to its new one."""
    m, gc, clusters, _containers, _calls, _ = _global_alias_world(monkeypatch)
    instance = {"_internal_address": "10.0.0.1", "Endpoint": {"Address": "10.0.0.1", "Port": 5432}}
    monkeypatch.setattr(m, "_cluster_member_instances",
                        lambda cluster: [instance] if cluster is clusters["a"] else [])
    synced = []
    monkeypatch.setattr(m, "_sync_cluster_endpoints", synced.append)
    clusters["a"]["_shared_endpoint"] = {"Address": "10.0.0.1", "Port": 5432}
    clusters["b"]["_shared_endpoint"] = {"Address": "b.cluster-abc123.us-east-1.rds.amazonaws.com", "Port": 5432}
    _flip_global_writer(gc)
    m._sync_global_writer_endpoint_aliases(gc)
    assert clusters["a"]["_shared_endpoint"]["Address"] == "10.0.0.51"
    assert instance["Endpoint"]["Address"] == instance["_internal_address"] == "10.0.0.51"
    assert clusters["b"]["_shared_endpoint"]["Address"].startswith("b.cluster-")
    # Both moved, and the reader endpoint can publish the internal address
    # even when the writer publishes a name, so both are resynced.
    assert synced == [clusters["a"], clusters["b"]]


def test_rds_create_global_cluster_from_a_source_syncs_aliases(monkeypatch):
    """A running source cluster becomes the writer and takes the global name."""
    from ministack.services import rds as m

    source = {"DBClusterIdentifier": "src", "DBClusterArn": "arn:aws:rds:us-east-1:000000000000:cluster:src",
              "Engine": "aurora-postgresql", "EngineVersion": "16.4"}
    synced = []
    monkeypatch.setattr(m, "_global_clusters", {})
    monkeypatch.setattr(m, "_tags", {})
    monkeypatch.setattr(m, "_resolve_cluster_in_request_region", lambda cid: source if cid == "src" else None)
    monkeypatch.setattr(m, "_unsupported_aurora_engine_version_error", lambda *a, **k: None)
    monkeypatch.setattr(m, "_attach_cluster_to_global", lambda gc, cluster, is_writer: gc[
        "GlobalClusterMembers"].append({"DBClusterArn": cluster["DBClusterArn"], "IsWriter": is_writer}))
    monkeypatch.setattr(m, "_global_cluster_xml", lambda gc: "<x/>")
    monkeypatch.setattr(m, "_sync_global_writer_endpoint_aliases", synced.append)
    assert m._create_global_cluster({"GlobalClusterIdentifier": ["empty"]})[0] == 200
    assert synced == []
    assert m._create_global_cluster(
        {"GlobalClusterIdentifier": ["fromsrc"], "SourceDBClusterIdentifier": ["src"]})[0] == 200
    assert len(synced) == 1 and synced[0] is m._global_clusters["fromsrc"]


def _wait_cluster_status(rds, cluster_id, status, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if rds.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]["Status"] == status:
            return
        time.sleep(1)
    raise AssertionError(f"cluster {cluster_id} never reached {status}")


def _wait_instance_gone(rds, instance_id, timeout=60):
    """Deleting a cluster fails while its instance still exists."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            rds.describe_db_instances(DBInstanceIdentifier=instance_id)
        except ClientError as e:
            if e.response["Error"]["Code"] == "DBInstanceNotFound":
                return
            raise
        time.sleep(1)


@pytest.mark.data_plane
@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_rds_global_endpoint_resolves_to_the_writer_until_removed(rds):
    """DescribeGlobalClusters hands out a global endpoint; on AWS it resolves
    to the primary's writer. Here it has to resolve inside the Docker network
    too, and stop doing so once the cluster leaves the global cluster."""
    docker = pytest.importorskip("docker").from_env()
    suffix = uuid.uuid4().hex[:8]
    gid, cid, did = f"gdbep-{suffix}", f"gdbep-{suffix}-c", f"gdbep-{suffix}-i"
    renamed = f"{gid}-r"

    def resolve(name):
        try:
            out = docker.containers.run(
                "alpine:latest", ["getent", "hosts", name],
                network=os.environ["DOCKER_NETWORK"], remove=True)
        except Exception:
            return None
        return out.decode().split()[0]

    try:
        rds.create_global_cluster(GlobalClusterIdentifier=gid, Engine="aurora-postgresql")
        rds.create_db_cluster(
            DBClusterIdentifier=cid, Engine="aurora-postgresql",
            MasterUsername="admin", MasterUserPassword=PASSWORD,
            GlobalClusterIdentifier=gid)
        rds.create_db_instance(
            DBInstanceIdentifier=did, DBClusterIdentifier=cid,
            DBInstanceClass="db.r6g.large", Engine="aurora-postgresql")
        _wait_for_instance(rds, did)
        global_name = rds.describe_global_clusters(
            GlobalClusterIdentifier=gid)["GlobalClusters"][0]["Endpoint"]
        cluster_ip = resolve(rds.describe_db_clusters(
            DBClusterIdentifier=cid)["DBClusters"][0]["Endpoint"])
        assert cluster_ip
        assert resolve(global_name) == cluster_ip

        # A stopped and restarted primary answers for the name again once it is up
        # (AWS: dns-global-cluster-started).
        rds.stop_db_cluster(DBClusterIdentifier=cid)
        _wait_cluster_status(rds, cid, "stopped")
        rds.start_db_cluster(DBClusterIdentifier=cid)
        _wait_cluster_status(rds, cid, "available")
        _wait_for_instance(rds, did)
        cluster_ip = resolve(rds.describe_db_clusters(
            DBClusterIdentifier=cid)["DBClusters"][0]["Endpoint"])
        assert cluster_ip
        assert resolve(global_name) == cluster_ip

        # Renamed, the writer answers for the new name and no longer for the old
        # one (AWS: dns-new-global-after-rename, dns-old-global-after-rename).
        rds.modify_global_cluster(GlobalClusterIdentifier=gid, NewGlobalClusterIdentifier=renamed)
        old_name, global_name = global_name, rds.describe_global_clusters(
            GlobalClusterIdentifier=renamed)["GlobalClusters"][0]["Endpoint"]
        assert global_name != old_name
        cluster_ip = resolve(rds.describe_db_clusters(
            DBClusterIdentifier=cid)["DBClusters"][0]["Endpoint"])
        assert cluster_ip
        assert resolve(global_name) == cluster_ip
        assert resolve(old_name) is None

        # Renamed back while stopped, the restarted writer carries the current name.
        rds.stop_db_cluster(DBClusterIdentifier=cid)
        _wait_cluster_status(rds, cid, "stopped")
        rds.modify_global_cluster(GlobalClusterIdentifier=renamed, NewGlobalClusterIdentifier=gid)
        rds.start_db_cluster(DBClusterIdentifier=cid)
        _wait_cluster_status(rds, cid, "available")
        _wait_for_instance(rds, did)
        cluster_ip = resolve(rds.describe_db_clusters(
            DBClusterIdentifier=cid)["DBClusters"][0]["Endpoint"])
        assert cluster_ip
        assert resolve(old_name) == cluster_ip
        assert resolve(global_name) is None
        renamed, global_name = gid, old_name

        rds.remove_from_global_cluster(
            GlobalClusterIdentifier=renamed,
            DbClusterIdentifier=rds.describe_db_clusters(
                DBClusterIdentifier=cid)["DBClusters"][0]["DBClusterArn"])
        assert resolve(global_name) is None
        assert resolve(rds.describe_db_clusters(
            DBClusterIdentifier=cid)["DBClusters"][0]["Endpoint"])
    finally:
        # DeleteDBInstance is refused while the cluster is stopped.
        try:
            if rds.describe_db_clusters(DBClusterIdentifier=cid)["DBClusters"][0]["Status"] == "stopped":
                rds.start_db_cluster(DBClusterIdentifier=cid)
                _wait_cluster_status(rds, cid, "available")
        except (ClientError, AssertionError):
            pass
        for call, kwargs in (
            *((_remove_global_member, {"client": rds, "global_id": g, "cluster_id": cid})
              for g in (gid, renamed)),
            (rds.delete_db_instance, {"DBInstanceIdentifier": did, "SkipFinalSnapshot": True}),
            (_wait_instance_gone, {"rds": rds, "instance_id": did}),
            (rds.delete_db_cluster, {"DBClusterIdentifier": cid, "SkipFinalSnapshot": True}),
            *((rds.delete_global_cluster, {"GlobalClusterIdentifier": g}) for g in (gid, renamed)),
        ):
            try:
                call(**kwargs)
            except ClientError:
                pass


@pytest.mark.data_plane
@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="DOCKER_NETWORK not set -- live Aurora")
def test_rds_global_endpoint_verifies_against_the_server_certificate(rds, tmp_path):
    """A client that verifies the hostname against the global endpoint, as
    sslmode=verify-full does, connects: the certificate lists the global name
    (AWS: tls-via-global)."""
    psycopg2 = pytest.importorskip("psycopg2")
    suffix = uuid.uuid4().hex[:8]
    gid, cid, did = f"gdbtls-{suffix}", f"gdbtls-{suffix}-c", f"gdbtls-{suffix}-i"
    try:
        rds.create_global_cluster(GlobalClusterIdentifier=gid, Engine="aurora-postgresql")
        rds.create_db_cluster(
            DBClusterIdentifier=cid, Engine="aurora-postgresql", DatabaseName="appdb",
            MasterUsername="admin", MasterUserPassword=PASSWORD, GlobalClusterIdentifier=gid)
        rds.create_db_instance(
            DBInstanceIdentifier=did, DBClusterIdentifier=cid,
            DBInstanceClass="db.r6g.large", Engine="aurora-postgresql")
        endpoint = _wait_for_instance(rds, did)["Endpoint"]
        global_name = rds.describe_global_clusters(
            GlobalClusterIdentifier=gid)["GlobalClusters"][0]["Endpoint"]
        dial_host, dial_port = _host_dialable(endpoint)
        # libpq dials hostaddr and verifies the certificate against host.
        connection = psycopg2.connect(
            host=global_name, hostaddr=socket.gethostbyname(dial_host), port=dial_port, user="admin",
            password=PASSWORD, dbname="appdb", sslmode="verify-full",
            sslrootcert=_rds_ca_pem(tmp_path), connect_timeout=15)
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
            assert cursor.fetchone()[0] is True
        finally:
            connection.close()
    finally:
        for call, kwargs in (
            (_remove_global_member, {"client": rds, "global_id": gid, "cluster_id": cid}),
            (rds.delete_db_instance, {"DBInstanceIdentifier": did, "SkipFinalSnapshot": True}),
            (_wait_instance_gone, {"rds": rds, "instance_id": did}),
            (rds.delete_db_cluster, {"DBClusterIdentifier": cid, "SkipFinalSnapshot": True}),
            (rds.delete_global_cluster, {"GlobalClusterIdentifier": gid}),
        ):
            try:
                call(**kwargs)
            except ClientError:
                pass


def _rds_ca_pem(tmp_path):
    """The CA that signs DB server certificates, written where libpq can read it."""
    import urllib.request
    path = tmp_path / "ministack-rds-ca.pem"
    with urllib.request.urlopen(f"{ENDPOINT}/_ministack/rds/ca.pem", timeout=10) as response:
        assert response.status == 200
        path.write_bytes(response.read())
    return str(path)


@pytest.mark.data_plane
@pytest.mark.parametrize("engine", ("postgres", "aurora-postgresql"))
def test_rds_postgres_serves_verified_tls(rds, tmp_path, engine):
    """AWS installs the DB server certificate itself and every instance we
    report carries CACertificateIdentifier, so TLS is on without asking: a
    client using our CA connects, and plaintext still works as it does on AWS
    without rds.force_ssl."""
    psycopg2 = pytest.importorskip("psycopg2")
    db_id = f"tls-{engine.split('-')[-1]}-{_uuid_mod.uuid4().hex[:8]}"
    cluster_id = f"{db_id}-c"
    try:
        if engine == "aurora-postgresql":
            rds.create_db_cluster(
                DBClusterIdentifier=cluster_id, Engine=engine,
                MasterUsername="admin", MasterUserPassword="password",
                DatabaseName="appdb",
            )
            rds.create_db_instance(
                DBInstanceIdentifier=db_id, DBClusterIdentifier=cluster_id,
                DBInstanceClass="db.r6g.large", Engine=engine,
            )
        else:
            rds.create_db_instance(
                DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro",
                Engine="postgres", MasterUsername="admin",
                MasterUserPassword="password", DBName="appdb",
                AllocatedStorage=20,
            )
        endpoint = None
        for _ in range(90):
            detail = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
            if detail["DBInstanceStatus"] == "available" and detail.get("Endpoint"):
                endpoint = detail["Endpoint"]
                break
            time.sleep(2)
        if endpoint is None:
            pytest.skip("no backing container available in this environment")
        assert detail["CACertificateIdentifier"] == "rds-ca-rsa2048-g1"

        ca = _rds_ca_pem(tmp_path)

        def connect(sslmode):
            host = endpoint["Address"]
            dial_host, dial_port = _host_dialable(endpoint)
            connect_kwargs = {
                "host": host,
                "port": dial_port,
                "user": "admin",
                "password": "password",
                "dbname": "appdb",
                "sslmode": sslmode,
                "sslrootcert": ca,
                "connect_timeout": 15,
            }
            try:
                ipaddress.ip_address(host)
            except ValueError:
                if dial_host != host:
                    connect_kwargs["hostaddr"] = dial_host
            else:
                connect_kwargs["hostaddr"] = host
                connect_kwargs["host"] = "localhost"
            connection = psycopg2.connect(**connect_kwargs)
            try:
                cursor = connection.cursor()
                cursor.execute(
                    "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
                return cursor.fetchone()[0]
            finally:
                connection.close()

        # verify-full also pins the hostname, so the SAN has to cover the
        # endpoint the API advertises.
        for sslmode in ("require", "verify-ca", "verify-full"):
            assert connect(sslmode) is True, sslmode
        assert connect("disable") is False
    finally:
        try:
            rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)
        except ClientError:
            pass
        if engine == "aurora-postgresql":
            try:
                rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)
            except ClientError:
                pass


@pytest.mark.data_plane
@pytest.mark.parametrize("engine", ("mysql", "aurora-mysql"))
def test_rds_mysql_serves_verified_tls(rds, tmp_path, engine):
    """Real AWS (us-east-1, RDS MySQL 8.4 and Aurora MySQL 3): the server
    certificate chains to the regional RDS root and names the endpoint, so a
    client verifying the server and its hostname with our CA connects."""
    pymysql = pytest.importorskip("pymysql")
    db_id = f"tls-{engine.split('-')[-1]}-{_uuid_mod.uuid4().hex[:8]}"
    cluster_id = f"{db_id}-c"
    try:
        if engine == "aurora-mysql":
            rds.create_db_cluster(
                DBClusterIdentifier=cluster_id, Engine=engine,
                MasterUsername="admin", MasterUserPassword="password",
                DatabaseName="appdb",
            )
            rds.create_db_instance(
                DBInstanceIdentifier=db_id, DBClusterIdentifier=cluster_id,
                DBInstanceClass="db.r6g.large", Engine=engine,
            )
        else:
            rds.create_db_instance(
                DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro",
                Engine="mysql", MasterUsername="admin",
                MasterUserPassword="password", DBName="appdb",
                AllocatedStorage=20,
            )
        endpoint = None
        for _ in range(90):
            detail = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
            if detail["DBInstanceStatus"] == "available" and detail.get("Endpoint"):
                endpoint = detail["Endpoint"]
                break
            time.sleep(2)
        if endpoint is None:
            pytest.skip("no backing container available in this environment")

        dial_host, dial_port = _host_dialable(endpoint)
        # pymysql checks the host it dials, which differs from the advertised name
        # for an alias and is not on the certificate for a container IP; the name
        # is checked against the certificate below.
        name = endpoint["Address"]
        try:
            ipaddress.ip_address(name)
            name = "localhost"
        except ValueError:
            pass
        context = ssl.create_default_context(cafile=_rds_ca_pem(tmp_path))
        context.check_hostname = False
        connection = pymysql.connect(
            host=dial_host, port=dial_port, user="admin", password="password",
            database="appdb", ssl=context, connect_timeout=15,
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute("SHOW SESSION STATUS LIKE 'Ssl_version'")
                assert cursor.fetchone()[1].startswith("TLSv1.")
            leaf = connection._sock.getpeercert()
        finally:
            connection.close()
        sans = [value for kind, value in leaf["subjectAltName"] if kind == "DNS"]
        assert name in sans
    finally:
        try:
            rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)
        except ClientError:
            pass
        if engine == "aurora-mysql":
            try:
                rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)
            except ClientError:
                pass


def test_rds_ca_endpoint_serves_one_stable_ca(tmp_path):
    """The CA is minted once and served as PEM, the local stand-in for AWS's
    certificate bundle."""
    pytest.importorskip("cryptography")
    from cryptography import x509

    again = tmp_path / "again"
    again.mkdir()
    first = open(_rds_ca_pem(tmp_path), "rb").read()
    second = open(_rds_ca_pem(again), "rb").read()
    assert first == second, "the CA must not be re-minted per request"
    cert = x509.load_pem_x509_certificate(first)
    assert cert.issuer == cert.subject
    assert "Root CA RSA2048 G1" in cert.subject.rfc4514_string()


def _tls_handshake(ca_pem, cert_pem, key_pem, hostname, tmp_path):
    """A real verifying handshake, both ends in memory, SAN matching only."""
    import ssl

    chain = tmp_path / "server.pem"
    chain.write_text(cert_pem + key_pem)
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(chain)
    client_context = ssl.create_default_context(cadata=ca_pem)
    client_context.verify_flags |= ssl.VERIFY_X509_STRICT
    client_context.hostname_checks_common_name = False
    client_in, client_out = ssl.MemoryBIO(), ssl.MemoryBIO()
    server_in, server_out = ssl.MemoryBIO(), ssl.MemoryBIO()
    client = client_context.wrap_bio(client_in, client_out, server_hostname=hostname)
    server = server_context.wrap_bio(server_in, server_out, server_side=True)
    done = set()
    for _ in range(10):
        for endpoint in (client, server):
            if endpoint not in done:
                try:
                    endpoint.do_handshake()
                    done.add(endpoint)
                except ssl.SSLWantReadError:
                    pass
        server_in.write(client_out.read())
        client_in.write(server_out.read())
        if len(done) == 2:
            return
    pytest.fail("TLS handshake did not complete")


def _fresh_pg_ca(monkeypatch):
    from ministack.services import rds as rds_service

    monkeypatch.setattr(rds_service, "_pg_ca", None)
    return rds_service.pg_ca_cert_pem()


@pytest.mark.parametrize("hostname", [
    "db.example.test",
    "db-" + "a" * 37 + ".cluster-abcdefghijkl.us-east-1.rds.amazonaws.com",
])
def test_rds_server_certificate_carries_every_endpoint_as_a_san(hostname, monkeypatch, tmp_path):
    """An endpoint longer than the 64-byte CN limit must still get a certificate,
    and every name it is reached by has to verify."""
    pytest.importorskip("cryptography")
    from cryptography import x509
    from cryptography.x509.oid import NameOID

    from ministack.services import rds as rds_service

    ca_pem = _fresh_pg_ca(monkeypatch)
    names = [hostname, "reader." + hostname, "localhost"]
    ips = ["127.0.0.1", "::1"]
    cert_pem, key_pem = rds_service._pg_server_material(names, ips)

    cert = x509.load_pem_x509_certificate(cert_pem.encode())
    cn = cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value
    assert cn == hostname
    sans = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert sans.get_values_for_type(x509.DNSName) == names
    assert sans.get_values_for_type(x509.IPAddress) == [
        ipaddress.ip_address(ip) for ip in ips]

    for name in names + ips:
        _tls_handshake(ca_pem, cert_pem, key_pem, name, tmp_path)
    with pytest.raises(ssl.SSLCertVerificationError):
        _tls_handshake(ca_pem, cert_pem, key_pem, "unlisted.example.test", tmp_path)


def test_rds_server_certificate_without_dns_names_verifies_its_ip(monkeypatch, tmp_path):
    from ministack.services import rds as rds_service

    pytest.importorskip("cryptography")
    ca_pem = _fresh_pg_ca(monkeypatch)
    cert_pem, key_pem = rds_service._pg_server_material([], ["127.0.0.1"])
    _tls_handshake(ca_pem, cert_pem, key_pem, "127.0.0.1", tmp_path)


def test_rds_server_certificate_without_cryptography_raises(monkeypatch):
    pytest.importorskip("cryptography")
    from ministack.core import x509_utils
    from ministack.services import rds as rds_service

    _fresh_pg_ca(monkeypatch)
    monkeypatch.setattr(x509_utils, "HAS_CRYPTO", False)
    with pytest.raises(RuntimeError, match="requires the `cryptography` package"):
        rds_service._pg_server_material(["localhost"], [])


class _FailedSelfLookup:
    """MiniStack's container under a Compose `hostname:`: HOSTNAME names no container."""

    class containers:
        @staticmethod
        def get(_identifier):
            raise Exception("no such container")


class _FoundSelfLookup:
    """MiniStack's own container, found by HOSTNAME, on the network `ms_net`."""

    class containers:
        @staticmethod
        def get(_identifier):
            return types.SimpleNamespace(attrs={"NetworkSettings": {"Networks": {"ms_net": {}}}})


@pytest.mark.parametrize("docker_network, client, expected", [
    ("compose_default", _FailedSelfLookup(), "compose_default"),
    ("", _FoundSelfLookup(), "ms_net"),
])
def test_rds_public_endpoint_containerised_ministack_joins_its_network(monkeypatch, docker_network, client, expected):
    """#1884: the database container must stay reachable from a containerised MiniStack."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "RDS_PUBLIC_ENDPOINT", True)
    monkeypatch.setattr(m, "DOCKER_NETWORK", docker_network)
    monkeypatch.setattr(m, "_ministack_network", None)
    monkeypatch.setattr(m, "_in_container", lambda: True)
    assert m._get_ministack_network(client) == expected


def test_rds_public_endpoint_host_run_ministack_stays_off_network(monkeypatch):
    """A MiniStack running on the host keeps probing the published port."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "RDS_PUBLIC_ENDPOINT", True)
    monkeypatch.setattr(m, "DOCKER_NETWORK", "compose_default")
    monkeypatch.setattr(m, "_ministack_network", None)
    monkeypatch.setattr(m, "_in_container", lambda: False)
    assert m._get_ministack_network(_FailedSelfLookup()) is None


def test_rds_public_endpoint_reports_published_port_probes_container(monkeypatch):
    """#1884: DescribeDBInstances reports {MINISTACK_HOST, host_port}; readiness dials the container."""
    from ministack.services import rds as m

    container_ip = "10.0.0.9"
    host_port = 16099

    class FakeContainer:
        id = "public-endpoint-container"
        status = "running"
        attrs = {"NetworkSettings": {"Networks": {"ms_net": {"IPAddress": container_ip}}}}

        def reload(self):
            pass

    container = FakeContainer()

    class FakeContainers:
        def run(self, **_kwargs):
            return container

        def get(self, identifier):
            if identifier == container.id:
                return container
            raise Exception("not found")

    class FakeImages:
        def get(self, _image):
            return object()

    class FakeDocker:
        containers = FakeContainers()
        images = FakeImages()

    readiness_dials = []

    def _fake_wait_ready(host, port, *_args, **_kwargs):
        readiness_dials.append((host, port))
        return True

    monkeypatch.setattr(m, "RDS_PUBLIC_ENDPOINT", True)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: "ms_net")
    monkeypatch.setattr(m, "_next_port", lambda: host_port)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", _fake_wait_ready)

    m._instances.clear()
    try:
        m._create_db_instance({
            "DBInstanceIdentifier": "public-endpoint-solo",
            "DBInstanceClass": "db.t3.micro",
            "Engine": "postgres",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
            "AllocatedStorage": "20",
        })
        deadline = time.time() + 2
        while (time.time() < deadline
               and m._instances["public-endpoint-solo"]["DBInstanceStatus"] != "available"):
            time.sleep(0.01)
        inst = m._instances["public-endpoint-solo"]
        assert inst["DBInstanceStatus"] == "available"
        assert (inst["Endpoint"]["Address"], inst["Endpoint"]["Port"]) == (m._MINISTACK_HOST, host_port)
        assert readiness_dials[-1][0] == container_ip
    finally:
        m._instances.clear()


def test_rds_public_endpoint_cluster_reports_published_port(monkeypatch):
    """#1884: an Aurora cluster reports {MINISTACK_HOST, host_port} for writer and reader, before and after restart."""
    from ministack.services import rds as m

    host_port = 16072

    class FakeContainer:
        id = "public-endpoint-shared-container"
        attrs = {"NetworkSettings": {"Networks": {"ms_net": {"IPAddress": "172.31.77.50"}}}}

        def __init__(self):
            self.status = "running"

        def reload(self):
            pass

        def start(self):
            self.status = "running"

        def stop(self, timeout=5):
            self.status = "exited"

    container = FakeContainer()

    class FakeContainers:
        def run(self, **_kwargs):
            container.status = "running"
            return container

        def get(self, identifier):
            if identifier in (container.id, m._rds_cluster_docker_name("public-endpoint-cluster")):
                return container
            raise Exception("not found")

    class FakeDocker:
        def __init__(self):
            self.containers = FakeContainers()

    monkeypatch.setattr(m, "RDS_PUBLIC_ENDPOINT", True)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: "ms_net")
    monkeypatch.setattr(m, "_next_port", lambda: host_port)
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(m, "_ensure_mysql_compatibility", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)

    def _wait_available(cluster):
        deadline = time.time() + 2
        while time.time() < deadline and cluster["Status"] != "available":
            time.sleep(0.01)
        assert cluster["Status"] == "available"

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "public-endpoint-cluster",
            "Engine": "aurora-mysql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        m._create_db_instance({
            "DBInstanceIdentifier": "public-endpoint-writer",
            "DBClusterIdentifier": "public-endpoint-cluster",
            "DBInstanceClass": "db.r6g.large",
            "Engine": "aurora-mysql",
        })
        cluster = m._clusters["public-endpoint-cluster"]
        _wait_available(cluster)
        published = (m._MINISTACK_HOST, m._MINISTACK_HOST, host_port)
        assert (cluster["Endpoint"], cluster["ReaderEndpoint"], cluster["Port"]) == published

        m._stop_db_cluster({"DBClusterIdentifier": "public-endpoint-cluster"})
        m._start_db_cluster({"DBClusterIdentifier": "public-endpoint-cluster"})
        _wait_available(cluster)
        assert (cluster["Endpoint"], cluster["ReaderEndpoint"], cluster["Port"]) == published
    finally:
        m._instances.clear()
        m._clusters.clear()


@pytest.mark.parametrize("engine", ["aurora-postgresql", "aurora-mysql"])
@pytest.mark.parametrize("network", [None, "ms_net"])
def test_rds_public_endpoint_cluster_endpoint_stable_across_first_instance(monkeypatch, network, engine):
    """#2532: Endpoint, ReaderEndpoint and Port do not move when the first instance starts.

    Real AWS (aurora-postgresql and aurora-mysql, us-east-1) reports the same three values in
    captures `describe-cluster-just-created`, `describe-cluster-instance-creating`
    and `describe-cluster-after-first-instance`. The {MINISTACK_HOST, host_port}
    values themselves are MiniStack-only, from the flag.
    """
    import itertools

    from ministack.services import rds as m

    class FakeContainer:
        id = "public-endpoint-stable-container"
        status = "running"
        attrs = {"NetworkSettings": {"Networks": {"ms_net": {"IPAddress": "172.31.77.51"}}}}

        def reload(self):
            pass

    container = FakeContainer()
    published_ports = []

    class FakeContainers:
        def run(self, **kwargs):
            published_ports.extend(kwargs["ports"].values())
            return container

        def get(self, identifier):
            if identifier == container.id:
                return container
            raise Exception("not found")

    class FakeImages:
        def get(self, _image):
            return object()

    class FakeDocker:
        containers = FakeContainers()
        images = FakeImages()

    ports = itertools.count(16200)
    monkeypatch.setattr(m, "RDS_PUBLIC_ENDPOINT", True)
    monkeypatch.setattr(m, "_get_docker", lambda: FakeDocker())
    monkeypatch.setattr(m, "_get_ministack_network", lambda _client: network)
    monkeypatch.setattr(m, "_next_port", lambda: next(ports))
    monkeypatch.setattr(m, "_is_host_port_free", lambda _port: True)
    monkeypatch.setattr(m, "_wait_for_database_ready", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(m, "_ensure_mysql_compatibility", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(m, "_grant_mysql_master_user_privileges", lambda *_args: None)

    m._instances.clear()
    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "public-endpoint-stable",
            "Engine": engine,
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        cluster = m._clusters["public-endpoint-stable"]
        created = (cluster["Endpoint"], cluster["ReaderEndpoint"], cluster["Port"])
        assert created == (m._MINISTACK_HOST, m._MINISTACK_HOST, 16200)

        m._create_db_instance({
            "DBInstanceIdentifier": "public-endpoint-stable-1",
            "DBClusterIdentifier": "public-endpoint-stable",
            "DBInstanceClass": "db.t4g.medium",
            "Engine": engine,
        })
        deadline = time.time() + 2
        while time.time() < deadline and cluster["Status"] != "available":
            time.sleep(0.01)
        assert cluster["Status"] == "available"
        assert published_ports == [16200]
        assert (cluster["Endpoint"], cluster["ReaderEndpoint"], cluster["Port"]) == created
    finally:
        m._instances.clear()
        m._clusters.clear()


def test_rds_public_endpoint_cluster_without_docker_keeps_aws_names(monkeypatch):
    """#2532: with no Docker no container is published, so CreateDBCluster keeps the AWS-shaped names."""
    from ministack.services import rds as m

    monkeypatch.setattr(m, "RDS_PUBLIC_ENDPOINT", True)
    monkeypatch.setattr(m, "_get_docker", lambda: None)

    m._clusters.clear()
    try:
        m._create_db_cluster({
            "DBClusterIdentifier": "public-endpoint-no-docker",
            "Engine": "aurora-postgresql",
            "MasterUsername": "admin",
            "MasterUserPassword": "password123",
        })
        cluster = m._clusters["public-endpoint-no-docker"]
        assert ".cluster-" in cluster["Endpoint"]
        assert ".cluster-ro-" in cluster["ReaderEndpoint"]
        assert cluster["Port"] == 5432
        assert cluster["_shared_host_port"] is None
    finally:
        m._clusters.clear()


# ---------------------------------------------------------------------------
# ModifyDBInstance settings that apply immediately (synthetic instances)
# ---------------------------------------------------------------------------

_IMM_FLAGS = ("DeletionProtection", "CopyTagsToSnapshot")
_IMM_ACCOUNT = "111111111111"
_IMM_REGION = "us-east-1"


@pytest.fixture
def imm_state(monkeypatch):
    monkeypatch.setattr(_imm_rds, "_instances", _ImmScopedDict())
    monkeypatch.setattr(_imm_rds, "_clusters", _ImmScopedDict())
    monkeypatch.setattr(_imm_rds, "_tags", _ImmScopedDict())
    with _imm_request_scope(_IMM_ACCOUNT, _IMM_REGION):
        yield


def _imm_instance(**values):
    instance = {
        "DBInstanceIdentifier": "immediate-settings",
        "DBInstanceArn": f"arn:aws:rds:{_IMM_REGION}:{_IMM_ACCOUNT}:db:immediate-settings",
        "DBInstanceStatus": "available", "MasterUsername": "admin",
        "InstanceCreateTime": "2026-01-01T00:00:00Z",
        "Engine": "postgres", "EngineVersion": "16.3",
        "AllocatedStorage": 20, "DBInstanceClass": "db.t4g.small",
        "PendingModifiedValues": {},
        "DeletionProtection": False, "CopyTagsToSnapshot": False,
    }
    instance.update(values)
    _imm_rds._instances[instance["DBInstanceIdentifier"]] = instance
    return instance


def _imm_query(action, **params):
    body = _imm_urlencode({"Action": action, "Version": "2014-10-31", **params}).encode()
    status, headers, body = asyncio.run(_imm_rds.handle_request(
        "POST", "/", {"content-type": "application/x-www-form-urlencoded"}, body, {},
    ))
    assert status == 200, body
    return status, headers, body.encode() if isinstance(body, str) else body


class _ImmRawResponse(io.BytesIO):
    def stream(self, amt=None, decode_content=False):
        yield self.read()


def _imm_sdk():
    # The before-send transport uses production Query dispatch and XML. An
    # accidentally unhandled request goes to a refusal endpoint, never AWS.
    client = boto3.client(
        "rds", endpoint_url="http://127.0.0.1:9", region_name=_IMM_REGION,
        aws_access_key_id=_IMM_ACCOUNT, aws_secret_access_key="test",
        config=Config(retries={"max_attempts": 0}),
    )

    def send(request, **kwargs):
        status, headers, body = asyncio.run(_imm_rds.handle_request(
            "POST", "/", {"content-type": "application/x-www-form-urlencoded"},
            request.body, {},
        ))
        body = body.encode() if isinstance(body, str) else body
        return _ImmAWSResponse(request.url, status, headers, _ImmRawResponse(body))

    client.meta.events.register("before-send.rds", send)
    return client


def _imm_modify_readback(mode, **params):
    if mode == "sdk":
        client = _imm_sdk()
        changed = client.modify_db_instance(
            DBInstanceIdentifier="immediate-settings", **params,
        )["DBInstance"]
        described = client.describe_db_instances(
            DBInstanceIdentifier="immediate-settings",
        )["DBInstances"][0]
        return changed, described

    query_params = {key: str(value).lower() if isinstance(value, bool) else value
                    for key, value in params.items()}
    outputs = []
    for action in ("ModifyDBInstance", "DescribeDBInstances"):
        _, _, body = _imm_query(
            action, DBInstanceIdentifier="immediate-settings",
            **(query_params if action == "ModifyDBInstance" else {}),
        )
        instance = _imm_ET.fromstring(body).find(".//{*}DBInstance")
        outputs.append({
            **{flag: instance.findtext(f"{{*}}{flag}") == "true" for flag in _IMM_FLAGS},
            "PendingModifiedValues": {
                child.tag.split("}")[-1]: child.text
                for child in instance.find("{*}PendingModifiedValues")
            },
        })
    return outputs


@pytest.mark.parametrize("mode", ["sdk", "query"])
@pytest.mark.parametrize("apply", [None, False, True])
@pytest.mark.parametrize("desired", [False, True])
@pytest.mark.parametrize("flag", _IMM_FLAGS)
def test_rds_standalone_flags_apply_immediately(imm_state, mode, apply, desired, flag):
    instance = _imm_instance(**{flag: not desired})
    params = {flag: desired}
    if apply is not None:
        params["ApplyImmediately"] = apply
    for output in _imm_modify_readback(mode, **params):
        assert output[flag] is desired
        assert not set(_IMM_FLAGS).intersection(output["PendingModifiedValues"])
    assert instance[flag] is desired
    assert instance["PendingModifiedValues"] == {}


@pytest.mark.parametrize("mode", ["sdk", "query"])
@pytest.mark.parametrize("apply", [None, False, True])
def test_rds_both_flags_repeated_updates_preserve_omitted_values(imm_state, mode, apply):
    _imm_instance()
    params = {} if apply is None else {"ApplyImmediately": apply}
    for desired in (True, False, True):
        for output in _imm_modify_readback(mode, **params, **dict.fromkeys(_IMM_FLAGS, desired)):
            assert all(output[flag] is desired for flag in _IMM_FLAGS)
            assert output["PendingModifiedValues"] == {}
    for output in _imm_modify_readback(mode, **params, DeletionProtection=False):
        assert output["DeletionProtection"] is False
        assert output["CopyTagsToSnapshot"] is True
    for output in _imm_modify_readback(mode, **params, CopyTagsToSnapshot=False):
        assert all(output[flag] is False for flag in _IMM_FLAGS)


@pytest.mark.parametrize("flag", _IMM_FLAGS)
def test_rds_flag_only_request_preserves_unrelated_pending_changes(imm_state, flag):
    pending = {"DBInstanceClass": "db.t4g.medium", "AllocatedStorage": 30}
    instance = _imm_instance(PendingModifiedValues=pending.copy())
    for output in _imm_modify_readback("sdk", ApplyImmediately=False, **{flag: True}):
        assert output[flag] is True
        assert output["PendingModifiedValues"] == pending
    assert instance["PendingModifiedValues"] == pending


@pytest.mark.parametrize("apply", [None, False, True])
def test_rds_immediate_protection_blocks_delete_and_disabling_allows_it(imm_state, monkeypatch, apply):
    monkeypatch.setattr(_imm_rds, "_get_docker", lambda: None)
    _imm_instance()
    client = _imm_sdk()
    params = {} if apply is None else {"ApplyImmediately": apply}
    client.modify_db_instance(
        DBInstanceIdentifier="immediate-settings", DeletionProtection=True, **params,
    )
    with pytest.raises(ClientError) as error:
        client.delete_db_instance(
            DBInstanceIdentifier="immediate-settings", SkipFinalSnapshot=True,
        )
    assert error.value.response["Error"]["Code"] == "InvalidParameterCombination"
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert client.describe_db_instances(
        DBInstanceIdentifier="immediate-settings",
    )["DBInstances"][0]["DeletionProtection"] is True
    client.modify_db_instance(
        DBInstanceIdentifier="immediate-settings", DeletionProtection=False, **params,
    )
    assert client.delete_db_instance(
        DBInstanceIdentifier="immediate-settings", SkipFinalSnapshot=True,
    )["DBInstance"]["DBInstanceStatus"] == "deleting"
    with pytest.raises(ClientError) as error:
        client.describe_db_instances(DBInstanceIdentifier="immediate-settings")
    assert error.value.response["Error"]["Code"] == "DBInstanceNotFound"
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404


def test_rds_flags_do_not_create_a_missing_instance(imm_state):
    with pytest.raises(ClientError) as error:
        _imm_sdk().modify_db_instance(
            DBInstanceIdentifier="missing-settings", DeletionProtection=True,
            CopyTagsToSnapshot=True,
        )
    assert error.value.response["Error"]["Code"] == "DBInstanceNotFound"
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    assert not _imm_rds._instances


def test_rds_immediate_flags_are_isolated_by_account_and_region(imm_state):
    tenants = [(_IMM_ACCOUNT, _IMM_REGION), ("222222222222", _IMM_REGION), (_IMM_ACCOUNT, "eu-west-1")]
    for account, region in tenants:
        with _imm_request_scope(account, region):
            _imm_instance()
    _imm_modify_readback("sdk", ApplyImmediately=False, **dict.fromkeys(_IMM_FLAGS, True))
    for account, region in tenants:
        with _imm_request_scope(account, region):
            output = _imm_sdk().describe_db_instances(
                DBInstanceIdentifier="immediate-settings",
            )["DBInstances"][0]
            assert all(output[flag] is ((account, region) == tenants[0]) for flag in _IMM_FLAGS)


@pytest.mark.parametrize("membership", ["DBClusterIdentifier", "_shared_cluster_id", None])
def test_rds_cluster_member_settings_also_apply_immediately(imm_state, membership):
    instance = _imm_instance(Engine="aurora-postgresql", **({membership: "cluster"} if membership else {}))
    _imm_modify_readback("sdk", ApplyImmediately=False, **dict.fromkeys(_IMM_FLAGS, True))
    assert all(instance[flag] is True for flag in _IMM_FLAGS)
    assert instance["PendingModifiedValues"] == {}


def test_rds_modify_to_current_class_withdraws_deferred_class_change(rds):
    """As on AWS: asking again for the current class with ApplyImmediately=False
    drops the deferred class change, and the instance keeps its class."""
    db_id = f"pending-class-{uuid.uuid4().hex[:8]}"
    rds.create_db_instance(
        DBInstanceIdentifier=db_id,
        DBInstanceClass="db.t3.micro",
        Engine="postgres",
        MasterUsername="admin",
        MasterUserPassword="password123",
        AllocatedStorage=20,
    )
    try:
        rds.modify_db_instance(
            DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.small", ApplyImmediately=False,
        )
        inst = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
        assert inst["PendingModifiedValues"] == {"DBInstanceClass": "db.t3.small"}
        assert inst["DBInstanceClass"] == "db.t3.micro"

        rds.modify_db_instance(
            DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro", ApplyImmediately=False,
        )
        inst = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
        assert "DBInstanceClass" not in inst.get("PendingModifiedValues", {})
        assert inst["DBInstanceClass"] == "db.t3.micro"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@pytest.mark.parametrize("param, value, stored", [
    ("PreferredBackupWindow", "03:00-04:00", "03:00-04:00"),
    ("PreferredMaintenanceWindow", "sun:05:00-sun:06:00", "sun:05:00-sun:06:00"),
    ("PubliclyAccessible", "true", True),
    ("MaxAllocatedStorage", "100", 100),
    ("MonitoringInterval", "60", 60),
    ("MonitoringRoleArn", "arn:aws:iam::111111111111:role/mon", "arn:aws:iam::111111111111:role/mon"),
])
def test_rds_settings_outside_pending_modified_values_apply_immediately(imm_state, param, value, stored):
    """botocore's PendingModifiedValues has no member for these, so they never queue."""
    instance = _imm_instance()
    status, _, _ = _imm_rds._modify_db_instance(
        {"DBInstanceIdentifier": ["immediate-settings"], param: [value], "ApplyImmediately": ["false"]})
    assert status == 200
    assert instance[param] == stored
    assert instance["PendingModifiedValues"] == {}


# AWS observations (2026-10-27, us-east-1, disposable Aurora MySQL 3.10.3 /
# PostgreSQL 17.9): same-value ModifyDBCluster handoff preserves seven-day PI,
# a new reader inherits the policy, and cluster disablement reaches both members.
# CreateDBCluster explicit settings follow the documented cluster-level API;
# tests deliberately leave omission as legacy instance-managed behavior.
@pytest.mark.parametrize("engine", ["aurora-mysql", "aurora-postgresql"])
def test_rds_cluster_performance_insights_handoff(imm_state, monkeypatch, engine):
    monkeypatch.setattr(_imm_rds, "_get_docker", lambda: None)
    client = _imm_sdk()
    cluster_id = "pi-handoff"
    key = f"arn:aws:kms:{_IMM_REGION}:{_IMM_ACCOUNT}:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    cluster = client.create_db_cluster(
        DBClusterIdentifier=cluster_id, Engine=engine,
        MasterUsername="admin", MasterUserPassword="password123",
    )["DBCluster"]
    assert cluster["PerformanceInsightsEnabled"] is False
    writer = client.create_db_instance(
        DBInstanceIdentifier="pi-writer", DBClusterIdentifier=cluster_id,
        Engine=engine, DBInstanceClass="db.r6g.large",
        EnablePerformanceInsights=True, PerformanceInsightsRetentionPeriod=7,
        PerformanceInsightsKMSKeyId=key,
    )["DBInstance"]
    assert writer["PerformanceInsightsEnabled"] is True
    assert writer["PerformanceInsightsKMSKeyId"] == key
    assert writer["PerformanceInsightsRetentionPeriod"] == 7
    migrated = client.modify_db_cluster(
        DBClusterIdentifier=cluster_id, ApplyImmediately=True,
        EnablePerformanceInsights=True, PerformanceInsightsRetentionPeriod=7,
        PerformanceInsightsKMSKeyId=key,
    )["DBCluster"]
    assert migrated["PerformanceInsightsEnabled"] is True
    assert migrated["PerformanceInsightsKMSKeyId"] == key
    assert migrated["PerformanceInsightsRetentionPeriod"] == 7
    assert migrated["DatabaseInsightsMode"] == "standard"
    client.create_db_instance(
        DBInstanceIdentifier="pi-reader", DBClusterIdentifier=cluster_id,
        Engine=engine, DBInstanceClass="db.r6g.large",
    )
    for instance in client.describe_db_instances()["DBInstances"]:
        assert instance["PerformanceInsightsEnabled"] is True
        assert instance["PerformanceInsightsKMSKeyId"] == key
        assert instance["PerformanceInsightsRetentionPeriod"] == 7
        assert instance["DatabaseInsightsMode"] == "standard"
    client.modify_db_cluster(DBClusterIdentifier=cluster_id, EnablePerformanceInsights=False)
    for instance in client.describe_db_instances()["DBInstances"]:
        assert instance["PerformanceInsightsEnabled"] is False
        assert "PerformanceInsightsKMSKeyId" not in instance
        assert "PerformanceInsightsRetentionPeriod" not in instance
    # Disabling remains cluster-managed after the last member is removed.
    for identifier in ("pi-writer", "pi-reader"):
        client.delete_db_instance(DBInstanceIdentifier=identifier, SkipFinalSnapshot=True)
    replacement = client.create_db_instance(
        DBInstanceIdentifier="pi-replacement", DBClusterIdentifier=cluster_id,
        Engine=engine, DBInstanceClass="db.r6g.large",
    )["DBInstance"]
    assert replacement["PerformanceInsightsEnabled"] is False
    assert client.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]["DatabaseInsightsMode"] == "standard"


@pytest.mark.parametrize("enabled", [True, False])
def test_rds_cluster_performance_insights_explicit_create(imm_state, monkeypatch, enabled):
    monkeypatch.setattr(_imm_rds, "_get_docker", lambda: None)
    client = _imm_sdk()
    cluster = client.create_db_cluster(
        DBClusterIdentifier="pi-new", Engine="aurora-mysql",
        MasterUsername="admin", MasterUserPassword="password123",
        EnablePerformanceInsights=enabled,
    )["DBCluster"]
    member = client.create_db_instance(
        DBInstanceIdentifier="pi-new-member", DBClusterIdentifier="pi-new",
        Engine="aurora-mysql", DBInstanceClass="db.r6g.large",
    )["DBInstance"]
    assert cluster["PerformanceInsightsEnabled"] is enabled
    assert member["PerformanceInsightsEnabled"] is enabled
    if enabled:
        assert member["PerformanceInsightsRetentionPeriod"] == 7
        assert member["PerformanceInsightsKMSKeyId"] == cluster["PerformanceInsightsKMSKeyId"]
        assert member["PerformanceInsightsKMSKeyId"].startswith(f"arn:aws:kms:{_IMM_REGION}:{_IMM_ACCOUNT}:key/")
    else:
        assert "PerformanceInsightsKMSKeyId" not in cluster
        assert "PerformanceInsightsRetentionPeriod" not in member


def test_rds_global_cluster_has_an_endpoint_without_members(rds):
    """#2464, captured on AWS: an empty global cluster already has
    <id>.global-<12 lowercase alphanumerics>.global.rds.amazonaws.com, stable across describes."""
    gid = f"gc-endpoint-{_uuid_mod.uuid4().hex[:8]}"
    created = rds.create_global_cluster(GlobalClusterIdentifier=gid, Engine="aurora-postgresql")["GlobalCluster"]
    try:
        assert re.fullmatch(rf"{gid}\.global-[a-z0-9]{{12}}\.global\.rds\.amazonaws\.com", created["Endpoint"])
        described = rds.describe_global_clusters(GlobalClusterIdentifier=gid)["GlobalClusters"][0]
        assert described["Endpoint"] == created["Endpoint"]
    finally:
        rds.delete_global_cluster(GlobalClusterIdentifier=gid)


@pytest.mark.parametrize("version", ["14.24", "15.19", "16.15", "17.11", "18.6"])
def test_rds_aurora_postgresql_lists_the_current_minors(rds, version):
    """#2488, captured on AWS (us-east-1 and eu-west-1, 2026-10-29)."""
    listed = rds.describe_db_engine_versions(Engine="aurora-postgresql", EngineVersion=version)["DBEngineVersions"]
    assert [(v["EngineVersion"], v["DBParameterGroupFamily"]) for v in listed] == [
        (version, f"aurora-postgresql{version.split('.')[0]}")]


def test_host_port_probe_sees_ports_the_daemon_publishes(monkeypatch):
    """Inside MiniStack's container a bind probe can't see another container's published port; the daemon can."""
    import types

    from ministack.services import rds as m

    fake = types.SimpleNamespace(api=types.SimpleNamespace(containers=lambda: [
        {"Ports": [{"PrivatePort": 6379, "PublicPort": 16381, "Type": "tcp"}]}, {"Ports": []}]))
    monkeypatch.setattr(m, "_get_docker", lambda: fake)
    monkeypatch.setattr(m, "_published_cache", [0.0, frozenset()])
    assert not m._is_host_port_free(16381)
    assert m._is_host_port_free(16382)


@pytest.mark.skipif(not os.environ.get("DOCKER_NETWORK"), reason="needs a live PostgreSQL container")
@pytest.mark.data_plane
def test_rds_aurora_postgresql_has_builtin_roles(rds):
    """The master user is a member of rds_superuser, and rds_iam exists to grant."""
    cluster_id = f"pgroles-{uuid.uuid4().hex[:8]}"
    rds.create_db_cluster(DBClusterIdentifier=cluster_id, Engine="aurora-postgresql",
                          MasterUsername="admin", MasterUserPassword=PASSWORD, DatabaseName=DATABASE)
    rds.create_db_instance(DBInstanceIdentifier=f"{cluster_id}-1", DBClusterIdentifier=cluster_id,
                           DBInstanceClass="db.r6g.large", Engine="aurora-postgresql")
    try:
        writer = _wait_for_instance(rds, f"{cluster_id}-1", timeout=180)
        conn = _pg_connect(writer["Endpoint"])
        try:
            cur = conn.cursor()
            cur.execute("SELECT pg_has_role('admin', 'rds_superuser', 'member')")
            assert cur.fetchone() == (True,)
            cur.execute("SELECT r.rolname, a.admin_option FROM pg_auth_members a JOIN pg_roles r ON r.oid = a.roleid "
                        "JOIN pg_roles m ON m.oid = a.member WHERE m.rolname = 'rds_superuser' ORDER BY 1")
            assert cur.fetchall() == [("rds_password", True), ("rds_replication", True)]
            cur.execute("CREATE USER app_user; GRANT rds_iam TO app_user")
            cur.execute("SELECT pg_has_role('app_user', 'rds_iam', 'member')")
            assert cur.fetchone() == (True,)
        finally:
            conn.close()
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=f"{cluster_id}-1", SkipFinalSnapshot=True)
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_create_db_cluster_reads_maintenance_window_back_in_lower_case(rds):
    """CreateDBCluster stores the maintenance window day names in lower case, as AWS reads them back."""
    cluster_id = f"window-case-{_uuid_mod.uuid4().hex[:8]}"
    created = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id, Engine="aurora-postgresql", MasterUsername="admin",
        MasterUserPassword="password123", BackupRetentionPeriod=1,
        PreferredBackupWindow="07:00-07:30", PreferredMaintenanceWindow="Mon:00:00-Mon:03:00",
    )["DBCluster"]
    try:
        assert created["PreferredMaintenanceWindow"] == "mon:00:00-mon:03:00"
        described = rds.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert described["PreferredMaintenanceWindow"] == "mon:00:00-mon:03:00"
        assert described["PreferredBackupWindow"] == "07:00-07:30"
        assert described["BackupRetentionPeriod"] == 1
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


@pytest.mark.parametrize("retention", [36, 40])
def test_rds_create_db_cluster_rejects_backup_retention_out_of_range(rds, retention):
    """CreateDBCluster refuses a BackupRetentionPeriod outside 1-35 and creates nothing."""
    cluster_id = f"bad-retention-{_uuid_mod.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        rds.create_db_cluster(
            DBClusterIdentifier=cluster_id, Engine="aurora-postgresql", MasterUsername="admin",
            MasterUserPassword="password123", BackupRetentionPeriod=retention,
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert exc.value.response["Error"]["Message"] == (
        f"Invalid backup retention period: {retention}. Retention period must be between 1 and 35."
    )
    with pytest.raises(ClientError) as missing:
        rds.describe_db_clusters(DBClusterIdentifier=cluster_id)
    assert missing.value.response["Error"]["Code"] == "DBClusterNotFoundFault"


def test_rds_modify_db_cluster_rejects_inverted_serverless_v2_range(rds):
    """ModifyDBCluster refuses a Serverless v2 minimum above the maximum and keeps the old range."""
    cluster_id = f"inverted-acu-{_uuid_mod.uuid4().hex[:8]}"
    initial = {"MinCapacity": 0.5, "MaxCapacity": 1.0}
    created = rds.create_db_cluster(
        DBClusterIdentifier=cluster_id, Engine="aurora-postgresql", MasterUsername="admin",
        MasterUserPassword="password123", ServerlessV2ScalingConfiguration=initial,
    )["DBCluster"]
    try:
        assert created["ServerlessV2ScalingConfiguration"] == initial
        for change in ({"MinCapacity": 2.0, "MaxCapacity": 1.0}, {"MinCapacity": 2.0}):
            with pytest.raises(ClientError) as exc:
                rds.modify_db_cluster(
                    DBClusterIdentifier=cluster_id, ApplyImmediately=True,
                    ServerlessV2ScalingConfiguration=change,
                )
            assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
            assert exc.value.response["Error"]["Message"] == (
                "Serverless v2 minimum capacity must be less than or equal to maximum capacity"
            )
            still = rds.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
            assert still["ServerlessV2ScalingConfiguration"] == initial

        raised = {"MinCapacity": 1.0, "MaxCapacity": 2.0}
        rds.modify_db_cluster(
            DBClusterIdentifier=cluster_id, ApplyImmediately=True,
            ServerlessV2ScalingConfiguration=raised,
        )
        cluster = rds.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert cluster["ServerlessV2ScalingConfiguration"] == raised
    finally:
        rds.delete_db_cluster(DBClusterIdentifier=cluster_id, SkipFinalSnapshot=True)


def test_rds_add_tags_rejects_reserved_aws_prefix(rds):
    """AddTagsToResource refuses a key with the reserved aws: prefix and adds no tag."""
    db_id = f"reserved-tag-{_uuid_mod.uuid4().hex[:8]}"
    arn = rds.create_db_instance(
        DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro", Engine="postgres",
        MasterUsername="admin", MasterUserPassword="password123", AllocatedStorage=20,
    )["DBInstance"]["DBInstanceArn"]
    try:
        with pytest.raises(ClientError) as exc:
            rds.add_tags_to_resource(
                ResourceName=arn,
                Tags=[{"Key": "ok-first", "Value": "1"}, {"Key": "aws:sim2real-reserved", "Value": "x"}],
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == (
            'Tag keys cannot start with the reserved prefix "aws:".'
        )
        assert rds.list_tags_for_resource(ResourceName=arn)["TagList"] == []

        rds.add_tags_to_resource(ResourceName=arn, Tags=[{"Key": "sim2real-ok-tag", "Value": "yes"}])
        assert rds.list_tags_for_resource(ResourceName=arn)["TagList"] == [
            {"Key": "sim2real-ok-tag", "Value": "yes"}
        ]
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


_PI_RETENTION_VALID = (
    "7, 31, 62, 93, 124, 155, 186, 217, 248, 279, 310, 341, 372, 403, 434, 465, 496, "
    "527, 558, 589, 620, 651, 682, 713, 731"
)


@pytest.mark.parametrize("overrides, code, message", [
    ({"Engine": "not-a-real-rds-engine"}, "InvalidParameterValue", "Invalid DB engine"),
    ({"VpcSecurityGroupIds": ["sg-00000000000000bad"]}, "InvalidParameterValue",
     "Invalid security group , groupId= sg-00000000000000bad, groupName=."),
    ({"StorageType": "turbo-ssd-9000"}, "StorageTypeNotSupported",
     "Invalid storage type: turbo-ssd-9000"),
    ({"StorageType": "standard"}, "InvalidParameterCombination",
     "RDS can't create the DB instance because magnetic storage is deprecated. "
     "Set StorageType to gp2, gp3, or io2."),
    ({"StorageType": "gp3", "AllocatedStorage": 5}, "InvalidParameterCombination",
     "Invalid storage size for engine name postgres and storage type gp3: 5"),
    ({"MaxAllocatedStorage": 21}, "InvalidParameterCombination",
     "The maximum allocated storage must be increased by at least 10 percent."),
    ({"MasterUsername": "a" + "b" * 63}, "InvalidParameterValue", "Invalid master user name"),
    ({"MasterUsername": "rdsadmin"}, "InvalidParameterValue",
     "MasterUsername rdsadmin cannot be used as it is a reserved word used by the engine"),
    ({"MasterUserPassword": "Sh0rt"}, "InvalidParameterValue",
     "The parameter MasterUserPassword is not a valid password because it is shorter "
     "than 8 characters."),
    ({"EnablePerformanceInsights": True, "PerformanceInsightsRetentionPeriod": 94},
     "InvalidParameterValue",
     f"Invalid Performance Insights retention period. Valid values are: [{_PI_RETENTION_VALID}]"),
], ids=["engine", "security-group", "storage-type", "magnetic-storage", "gp3-size", "max-storage",
        "username-length", "username-reserved", "password-length", "pi-retention"])
def test_rds_create_db_instance_rejects_invalid_input(rds, overrides, code, message):
    """CreateDBInstance refuses each invalid field with the AWS error and creates nothing."""
    db_id = f"bad-input-{_uuid_mod.uuid4().hex[:8]}"
    params = {
        "DBInstanceIdentifier": db_id, "DBInstanceClass": "db.t3.micro", "Engine": "postgres",
        "MasterUsername": "admin", "MasterUserPassword": "password123", "AllocatedStorage": 20,
        **overrides,
    }
    with pytest.raises(ClientError) as exc:
        rds.create_db_instance(**params)
    assert exc.value.response["Error"]["Code"] == code
    assert exc.value.response["Error"]["Message"] == message
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    with pytest.raises(ClientError) as missing:
        rds.describe_db_instances(DBInstanceIdentifier=db_id)
    assert missing.value.response["Error"]["Code"] == "DBInstanceNotFound"


def test_rds_create_db_instance_accepts_valid_boundary_input(rds, ec2):
    """The values next to each refused one are accepted."""
    sg_id = ec2.create_security_group(
        GroupName=f"rds-input-{_uuid_mod.uuid4().hex[:8]}", Description="rds input",
    )["GroupId"]
    db_id = f"good-input-{_uuid_mod.uuid4().hex[:8]}"
    try:
        created = rds.create_db_instance(
            DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro", Engine="postgres",
            MasterUsername="application_db_admin_user", MasterUserPassword="Aa1!-_xyz",
            AllocatedStorage=20, StorageType="gp3", MaxAllocatedStorage=22,
            VpcSecurityGroupIds=[sg_id], EnablePerformanceInsights=True,
            PerformanceInsightsRetentionPeriod=31,
        )["DBInstance"]
        assert created["MasterUsername"] == "application_db_admin_user"
        assert created["StorageType"] == "gp3"
        assert created["MaxAllocatedStorage"] == 22
        assert created["PerformanceInsightsRetentionPeriod"] == 31
        assert [g["VpcSecurityGroupId"] for g in created["VpcSecurityGroups"]] == [sg_id]
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


def test_rds_create_db_instance_accepts_listed_engine_and_unlisted_class(rds):
    """db2-ce is in the botocore Engine list; instance classes are not checked against a list."""
    db_id = f"db2ce-{_uuid_mod.uuid4().hex[:8]}"
    try:
        created = rds.create_db_instance(
            DBInstanceIdentifier=db_id, DBInstanceClass="db.q9.large", Engine="db2-ce",
            MasterUsername="admin", MasterUserPassword="password123", AllocatedStorage=20,
        )["DBInstance"]
        assert created["Engine"] == "db2-ce"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@pytest.mark.parametrize("source, target", [
    ("oracle-ee", "oracle-ee-cdb"), ("oracle-se2", "oracle-se2-cdb"),
])
def test_rds_modify_db_instance_allows_oracle_cdb_conversion(rds, source, target):
    """ModifyDBInstance Engine converts an Oracle non-CDB to a CDB (botocore Engine doc)."""
    db_id = f"cdb-{_uuid_mod.uuid4().hex[:8]}"
    rds.create_db_instance(
        DBInstanceIdentifier=db_id, DBInstanceClass="db.m5.large", Engine=source,
        MasterUsername="admin", MasterUserPassword="password123", AllocatedStorage=20,
    )
    try:
        rds.modify_db_instance(DBInstanceIdentifier=db_id, Engine=target, ApplyImmediately=True)
        with pytest.raises(ClientError) as exc:
            rds.modify_db_instance(DBInstanceIdentifier=db_id, Engine="postgres", ApplyImmediately=True)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterCombination"
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@pytest.mark.parametrize("engine, storage_type, changes, code, message", [
    ("postgres", None, {"AllocatedStorage": 10}, "InvalidParameterCombination",
     "Invalid storage size for engine name postgres and storage type gp2: 10"),
    ("mysql", "gp2", {"AllocatedStorage": 10}, "InvalidParameterCombination",
     "Invalid storage size for engine name mysql and storage type gp2: 10"),
    ("mysql", None, {"Engine": "postgres"}, "InvalidParameterCombination",
     "Modification of database from engine mysql to engine postgres is not supported."),
    ("postgres", None, {"MasterUserPassword": "weak1"}, "InvalidParameterValue",
     "The parameter MasterUserPassword is not a valid password because it is shorter "
     "than 8 characters."),
], ids=["postgres-storage-decrease", "mysql-storage-decrease", "engine-change", "weak-password"])
def test_rds_modify_db_instance_rejects_invalid_input(rds, engine, storage_type, changes, code, message):
    """ModifyDBInstance refuses each invalid change and leaves the instance as it was."""
    db_id = f"bad-modify-{_uuid_mod.uuid4().hex[:8]}"
    extra = {"StorageType": storage_type} if storage_type else {}
    rds.create_db_instance(
        DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro", Engine=engine,
        MasterUsername="admin", MasterUserPassword="password123", AllocatedStorage=20, **extra,
    )
    try:
        with pytest.raises(ClientError) as exc:
            rds.modify_db_instance(DBInstanceIdentifier=db_id, ApplyImmediately=True, **changes)
        assert exc.value.response["Error"]["Code"] == code
        assert exc.value.response["Error"]["Message"] == message
        instance = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
        assert instance["Engine"] == engine
        assert instance["AllocatedStorage"] == 20
        assert instance.get("PendingModifiedValues", {}) == {}

        rds.modify_db_instance(
            DBInstanceIdentifier=db_id, AllocatedStorage=30,
            MasterUserPassword="Sim2RealNewPwd456", ApplyImmediately=True,
        )
        instance = rds.describe_db_instances(DBInstanceIdentifier=db_id)["DBInstances"][0]
        assert instance["AllocatedStorage"] == 30
    finally:
        rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True)


@pytest.mark.parametrize("extra", [{}, {"Engine": ""}], ids=["absent", "blank"])
def test_rds_create_db_instance_without_engine_is_refused(extra):
    """AWS answers a missing or blank Engine 400 InvalidParameterValue "Invalid DB engine" (capture 2026-11-18)."""
    from botocore.config import Config
    client = boto3.client("rds", endpoint_url=os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566"),
                          region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test",
                          config=Config(parameter_validation=False))
    db_id = f"no-engine-{_uuid_mod.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        client.create_db_instance(DBInstanceIdentifier=db_id, DBInstanceClass="db.t3.micro", AllocatedStorage=20,
                                  MasterUsername="dbadmin", MasterUserPassword="Passw0rd1234", **extra)
    err = exc.value.response
    assert (err["ResponseMetadata"]["HTTPStatusCode"], err["Error"]["Code"], err["Error"]["Message"]) == (
        400, "InvalidParameterValue", "Invalid DB engine")
    assert not any(i["DBInstanceIdentifier"] == db_id for i in client.describe_db_instances()["DBInstances"])


def test_rds_create_db_cluster_response_reports_creating(rds):
    """CreateDBCluster answers Status "creating", as AWS does. A cluster with no
    members is then described as "available"."""
    created = rds.create_db_cluster(
        DBClusterIdentifier="rds-cc-creating",
        Engine="aurora-postgresql",
        MasterUsername="probeadmin",
        MasterUserPassword="password123",
    )["DBCluster"]
    assert created["Status"] == "creating"
    described = rds.describe_db_clusters(DBClusterIdentifier="rds-cc-creating")["DBClusters"][0]
    assert described["Status"] == "available"
    rds.delete_db_cluster(DBClusterIdentifier="rds-cc-creating", SkipFinalSnapshot=True)


@pytest.fixture
def _rds_without_docker(monkeypatch):
    from ministack.services import rds as m

    probes = []
    monkeypatch.setattr(m, "_get_docker", lambda: None)
    monkeypatch.setattr(m, "_warn_if_unreachable", lambda host, port, rid: probes.append((host, port, rid)))
    saved = {name: dict(getattr(m, name)._data) for name in ("_instances", "_clusters", "_snapshots")}
    for name in saved:
        getattr(m, name)._data.clear()
    yield m, probes
    for name, data in saved.items():
        getattr(m, name)._data.clear()
        getattr(m, name)._data.update(data)


def test_rds_host_is_reported_for_every_instance_and_cluster_without_docker(_rds_without_docker, monkeypatch):
    m, probes = _rds_without_docker
    monkeypatch.setattr(m, "RDS_HOST", "db.example.internal")
    m._create_db_instance({"DBInstanceIdentifier": "ext-pg", "Engine": "postgres", "DBInstanceClass": "db.t3.micro",
                           "MasterUsername": "admin", "MasterUserPassword": "password123", "Port": "5433"})
    assert m._instances["ext-pg"]["Endpoint"]["Address"] == "db.example.internal"
    assert m._instances["ext-pg"]["Endpoint"]["Port"] == 5433

    m._create_read_replica({"DBInstanceIdentifier": "ext-pg-replica", "SourceDBInstanceIdentifier": "ext-pg"})
    assert m._instances["ext-pg-replica"]["Endpoint"]["Address"] == "db.example.internal"
    assert m._instances["ext-pg-replica"]["Endpoint"]["Port"] == 5433

    m._create_db_snapshot({"DBInstanceIdentifier": "ext-pg", "DBSnapshotIdentifier": "ext-pg-snap"})
    m._restore_from_snapshot({"DBInstanceIdentifier": "ext-pg-restored", "DBSnapshotIdentifier": "ext-pg-snap"})
    assert m._instances["ext-pg-restored"]["Endpoint"]["Address"] == "db.example.internal"
    assert m._instances["ext-pg-restored"]["Endpoint"]["Port"] == 5433

    m._create_db_cluster({"DBClusterIdentifier": "ext-aurora", "Engine": "aurora-postgresql",
                          "MasterUsername": "admin", "MasterUserPassword": "password123"})
    m._create_db_instance({"DBInstanceIdentifier": "ext-aurora-1", "DBClusterIdentifier": "ext-aurora",
                           "DBInstanceClass": "db.r6g.large", "Engine": "aurora-postgresql"})
    cluster = m._clusters["ext-aurora"]
    assert cluster["Endpoint"] == cluster["ReaderEndpoint"] == "db.example.internal"
    assert m._instances["ext-aurora-1"]["Endpoint"]["Address"] == "db.example.internal"
    assert m._instances["ext-aurora-1"]["Endpoint"]["Port"] == cluster["Port"] == 5432

    # One reachability probe per instance and cluster created, none for copies of them.
    assert probes == [("db.example.internal", 5433, "ext-pg"), ("db.example.internal", 5432, "ext-aurora")]
    # Nothing in the state carries a credential for the external server.
    assert "db.example.internal" not in json.dumps({k: v for k, v in m._instances["ext-pg"].items()
                                                    if k not in ("Endpoint",)}, default=str)


def test_rds_host_unset_without_docker_keeps_ministack_host(_rds_without_docker, monkeypatch):
    m, probes = _rds_without_docker
    monkeypatch.setattr(m, "RDS_HOST", "")
    m._create_db_instance({"DBInstanceIdentifier": "plain-pg", "Engine": "postgres", "DBInstanceClass": "db.t3.micro",
                           "MasterUsername": "admin", "MasterUserPassword": "password123"})
    m._create_db_cluster({"DBClusterIdentifier": "plain-aurora", "Engine": "aurora-postgresql",
                          "MasterUsername": "admin", "MasterUserPassword": "password123"})
    assert m._instances["plain-pg"]["Endpoint"]["Address"] == m._MINISTACK_HOST
    assert m._clusters["plain-aurora"]["Endpoint"].startswith("plain-aurora.cluster-")
    assert probes == []


def test_rds_host_is_ignored_when_docker_is_available(monkeypatch):
    from ministack.services import rds as m

    monkeypatch.setattr(m, "RDS_HOST", "db.example.internal")
    monkeypatch.setattr(m, "_get_docker", lambda: object())
    assert m._external_host() is None
    monkeypatch.setattr(m, "_get_docker", lambda: None)
    assert m._external_host() == "db.example.internal"


def test_rds_host_applies_to_state_restored_without_docker(_rds_without_docker, monkeypatch):
    m, _ = _rds_without_docker
    monkeypatch.setattr(m, "RDS_HOST", "")
    m._create_db_instance({"DBInstanceIdentifier": "old-pg", "Engine": "postgres", "DBInstanceClass": "db.t3.micro",
                           "MasterUsername": "admin", "MasterUserPassword": "password123"})
    m._create_db_cluster({"DBClusterIdentifier": "old-aurora", "Engine": "aurora-postgresql",
                          "MasterUsername": "admin", "MasterUserPassword": "password123"})
    monkeypatch.setattr(m, "RDS_HOST", "db.example.internal")
    m._point_unbacked_endpoints_at_rds_host()
    assert m._instances["old-pg"]["Endpoint"]["Address"] == "db.example.internal"
    assert m._clusters["old-aurora"]["Endpoint"] == m._clusters["old-aurora"]["ReaderEndpoint"] == "db.example.internal"


def test_rds_host_probe_only_warns(caplog):
    from ministack.services import rds as m

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        open_port = listener.getsockname()[1]
        with socket.socket() as closed:
            closed.bind(("127.0.0.1", 0))
            closed_port = closed.getsockname()[1]
        with caplog.at_level("WARNING", logger="rds"):
            m._warn_if_unreachable("127.0.0.1", open_port, "up")
            m._warn_if_unreachable("127.0.0.1", closed_port, "down")
            deadline = time.time() + 5
            while time.time() < deadline and "down" not in caplog.text:
                time.sleep(0.05)
    assert f"down points at RDS_HOST 127.0.0.1:{closed_port}, which is not answering" in caplog.text
    assert "up points at" not in caplog.text
