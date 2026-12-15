import asyncio
import importlib
import json
import os
import re
import threading
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import GATEWAY_PORT

import ministack.core.responses as _responses
from ministack.core.router import detect_service


def _glue_client(region):
    return boto3.client(
        "glue",
        endpoint_url=os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566"),
        region_name=region,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(region_name=region, retries={"mode": "standard"}),
    )


def test_glue_catalog(glue):
    glue.create_database(DatabaseInput={"Name": "test_db", "Description": "Test database"})
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": "test_table",
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "name", "Type": "string"},
                ],
                "Location": "s3://my-bucket/data/",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"},
            },
            "TableType": "EXTERNAL_TABLE",
        },
    )
    resp = glue.get_table(DatabaseName="test_db", Name="test_table")
    assert resp["Table"]["Name"] == "test_table"


def test_glue_list(glue):
    dbs = glue.get_databases()
    assert any(d["Name"] == "test_db" for d in dbs["DatabaseList"])
    tables = glue.get_tables(DatabaseName="test_db")
    assert any(t["Name"] == "test_table" for t in tables["TableList"])


def test_glue_job(glue):
    glue.create_job(
        Name="test-job",
        Role="arn:aws:iam::000000000000:role/GlueRole",
        Command={"Name": "glueetl", "ScriptLocation": "s3://my-bucket/scripts/etl.py"},
        GlueVersion="3.0",
    )
    resp = glue.start_job_run(JobName="test-job")
    assert "JobRunId" in resp
    runs = glue.get_job_runs(JobName="test-job")
    assert len(runs["JobRuns"]) == 1


def test_glue_crawler(glue):
    glue.create_crawler(
        Name="test-crawler",
        Role="arn:aws:iam::000000000000:role/GlueRole",
        DatabaseName="test_db",
        Targets={"S3Targets": [{"Path": "s3://my-bucket/data/"}]},
    )
    resp = glue.get_crawler(Name="test-crawler")
    assert resp["Crawler"]["Name"] == "test-crawler"
    glue.start_crawler(Name="test-crawler")


def test_glue_catalog_jobs_and_crawlers_are_region_scoped():
    east = _glue_client("us-east-1")
    west = _glue_client("us-west-2")
    db_name = "glue-regional-db"
    table_name = "glue-regional-table"
    job_name = "glue-regional-job"
    crawler_name = "glue-regional-crawler"

    def create_resources(client, region):
        client.create_database(DatabaseInput={"Name": db_name, "Description": region})
        client.create_table(
            DatabaseName=db_name,
            TableInput={
                "Name": table_name,
                "Description": region,
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": f"s3://bucket/{region}/",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
                "PartitionKeys": [{"Name": "region", "Type": "string"}],
            },
        )
        client.create_partition(
            DatabaseName=db_name,
            TableName=table_name,
            PartitionInput={
                "Values": [region],
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": f"s3://bucket/{region}/region={region}",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            },
        )
        client.create_job(
            Name=job_name,
            Description=region,
            Role="arn:aws:iam::000000000000:role/GlueRole",
            Command={"Name": "pythonshell", "ScriptLocation": ""},
        )
        run_id = client.start_job_run(JobName=job_name)["JobRunId"]
        client.create_crawler(
            Name=crawler_name,
            Description=region,
            Role="arn:aws:iam::000000000000:role/GlueRole",
            DatabaseName=db_name,
            Targets={"S3Targets": [{"Path": f"s3://bucket/{region}/"}]},
        )
        return run_id

    try:
        east_run_id = create_resources(east, "us-east-1")
        west_run_id = create_resources(west, "us-west-2")

        assert [db["Description"] for db in east.get_databases()["DatabaseList"] if db["Name"] == db_name] == [
            "us-east-1"
        ]
        assert [db["Description"] for db in west.get_databases()["DatabaseList"] if db["Name"] == db_name] == [
            "us-west-2"
        ]
        assert [table["Description"] for table in east.get_tables(DatabaseName=db_name)["TableList"]] == ["us-east-1"]
        assert [table["Description"] for table in west.get_tables(DatabaseName=db_name)["TableList"]] == ["us-west-2"]
        assert east.get_partitions(DatabaseName=db_name, TableName=table_name)["Partitions"][0]["Values"] == [
            "us-east-1"
        ]
        assert west.get_partitions(DatabaseName=db_name, TableName=table_name)["Partitions"][0]["Values"] == [
            "us-west-2"
        ]
        assert [job["Description"] for job in east.get_jobs()["Jobs"] if job["Name"] == job_name] == ["us-east-1"]
        assert [job["Description"] for job in west.get_jobs()["Jobs"] if job["Name"] == job_name] == ["us-west-2"]
        assert [run["Id"] for run in east.get_job_runs(JobName=job_name)["JobRuns"]] == [east_run_id]
        assert [run["Id"] for run in west.get_job_runs(JobName=job_name)["JobRuns"]] == [west_run_id]
        assert [
            crawler["Description"] for crawler in east.get_crawlers()["Crawlers"] if crawler["Name"] == crawler_name
        ] == ["us-east-1"]
        assert [
            crawler["Description"] for crawler in west.get_crawlers()["Crawlers"] if crawler["Name"] == crawler_name
        ] == ["us-west-2"]

        east.delete_database(Name=db_name)
        with pytest.raises(ClientError) as exc:
            east.get_database(Name=db_name)
        assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"
        assert west.get_table(DatabaseName=db_name, Name=table_name)["Table"]["Description"] == "us-west-2"
        assert west.get_partitions(DatabaseName=db_name, TableName=table_name)["Partitions"][0]["Values"] == [
            "us-west-2"
        ]
    finally:
        for client in (east, west):
            for operation, kwargs in (
                (client.delete_crawler, {"Name": crawler_name}),
                (client.delete_job, {"JobName": job_name}),
                (client.delete_database, {"Name": db_name}),
            ):
                try:
                    operation(**kwargs)
                except ClientError:
                    pass


def test_glue_database_location_uri(glue):
    glue.create_database(DatabaseInput={"Name": "db_no_location"})
    resp = glue.get_database(Name="db_no_location")
    assert resp["Database"].get("LocationUri") is None

    glue.create_database(DatabaseInput={"Name": "db_with_location", "LocationUri": "s3://my-bucket/warehouse/"})
    resp = glue.get_database(Name="db_with_location")
    assert resp["Database"]["LocationUri"] == "s3://my-bucket/warehouse/"


def test_glue_database_v2(glue):
    glue.create_database(DatabaseInput={"Name": "glue_db_v2", "Description": "v2 DB"})
    resp = glue.get_database(Name="glue_db_v2")
    assert resp["Database"]["Name"] == "glue_db_v2"
    assert resp["Database"]["Description"] == "v2 DB"

    glue.update_database(
        Name="glue_db_v2",
        DatabaseInput={"Name": "glue_db_v2", "Description": "updated"},
    )
    resp2 = glue.get_database(Name="glue_db_v2")
    assert resp2["Database"]["Description"] == "updated"

    glue.delete_database(Name="glue_db_v2")
    with pytest.raises(ClientError) as exc:
        glue.get_database(Name="glue_db_v2")
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_table_v2(glue):
    glue.create_database(DatabaseInput={"Name": "glue_tbl_v2db"})
    glue.create_table(
        DatabaseName="glue_tbl_v2db",
        TableInput={
            "Name": "tbl_v2",
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "name", "Type": "string"},
                ],
                "Location": "s3://bucket/tbl_v2/",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"},
            },
            "TableType": "EXTERNAL_TABLE",
        },
    )
    resp = glue.get_table(DatabaseName="glue_tbl_v2db", Name="tbl_v2")
    assert resp["Table"]["Name"] == "tbl_v2"
    assert len(resp["Table"]["StorageDescriptor"]["Columns"]) == 2

    glue.update_table(
        DatabaseName="glue_tbl_v2db",
        TableInput={"Name": "tbl_v2", "Description": "updated table"},
    )
    resp2 = glue.get_table(DatabaseName="glue_tbl_v2db", Name="tbl_v2")
    assert resp2["Table"]["Description"] == "updated table"

    glue.delete_table(DatabaseName="glue_tbl_v2db", Name="tbl_v2")
    with pytest.raises(ClientError) as exc:
        glue.get_table(DatabaseName="glue_tbl_v2db", Name="tbl_v2")
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_view_original_text_roundtrip(glue):
    glue.create_database(DatabaseInput={"Name": "glue_view_db"})
    original = "/* Presto View: eyJjYXRhbG9nIjoiaWNlYmVyZyJ9 */"
    expanded = "/* Presto View */"
    glue.create_table(
        DatabaseName="glue_view_db",
        TableInput={
            "Name": "vw_x",
            "TableType": "VIRTUAL_VIEW",
            "ViewOriginalText": original,
            "ViewExpandedText": expanded,
        },
    )
    resp = glue.get_table(DatabaseName="glue_view_db", Name="vw_x")
    assert resp["Table"]["ViewOriginalText"] == original
    assert resp["Table"]["ViewExpandedText"] == expanded

    glue.update_table(
        DatabaseName="glue_view_db",
        TableInput={
            "Name": "vw_x",
            "TableType": "VIRTUAL_VIEW",
            "ViewOriginalText": original + " v2",
            "ViewExpandedText": expanded + " v2",
        },
    )
    resp2 = glue.get_table(DatabaseName="glue_view_db", Name="vw_x")
    assert resp2["Table"]["ViewOriginalText"] == original + " v2"
    assert resp2["Table"]["ViewExpandedText"] == expanded + " v2"


def test_glue_list_v2(glue):
    glue.create_database(DatabaseInput={"Name": "glue_lst_v2db"})
    glue.create_table(
        DatabaseName="glue_lst_v2db",
        TableInput={
            "Name": "lt_a",
            "StorageDescriptor": {
                "Columns": [{"Name": "c", "Type": "string"}],
                "Location": "s3://b/lt_a/",
                "InputFormat": "TIF",
                "OutputFormat": "TOF",
                "SerdeInfo": {"SerializationLibrary": "SL"},
            },
        },
    )
    glue.create_table(
        DatabaseName="glue_lst_v2db",
        TableInput={
            "Name": "lt_b",
            "StorageDescriptor": {
                "Columns": [{"Name": "c", "Type": "string"}],
                "Location": "s3://b/lt_b/",
                "InputFormat": "TIF",
                "OutputFormat": "TOF",
                "SerdeInfo": {"SerializationLibrary": "SL"},
            },
        },
    )
    dbs = glue.get_databases()
    assert any(d["Name"] == "glue_lst_v2db" for d in dbs["DatabaseList"])
    tables = glue.get_tables(DatabaseName="glue_lst_v2db")
    names = [t["Name"] for t in tables["TableList"]]
    assert "lt_a" in names
    assert "lt_b" in names


def test_glue_job_v2(glue):
    glue.create_job(
        Name="glue-job-v2",
        Role="arn:aws:iam::000000000000:role/R",
        Command={"Name": "glueetl", "ScriptLocation": "s3://b/s.py"},
        GlueVersion="3.0",
    )
    job = glue.get_job(JobName="glue-job-v2")["Job"]
    assert job["Name"] == "glue-job-v2"

    run_resp = glue.start_job_run(JobName="glue-job-v2", Arguments={"--key": "val"})
    run_id = run_resp["JobRunId"]
    assert run_id

    run = glue.get_job_run(JobName="glue-job-v2", RunId=run_id)["JobRun"]
    assert run["Id"] == run_id
    assert run["JobName"] == "glue-job-v2"

    runs = glue.get_job_runs(JobName="glue-job-v2")["JobRuns"]
    assert any(r["Id"] == run_id for r in runs)


def test_glue_crawler_v2(glue):
    glue.create_database(DatabaseInput={"Name": "glue_cr_v2db"})
    glue.create_crawler(
        Name="glue-cr-v2",
        Role="arn:aws:iam::000000000000:role/R",
        DatabaseName="glue_cr_v2db",
        Targets={"S3Targets": [{"Path": "s3://b/data/"}]},
    )
    cr = glue.get_crawler(Name="glue-cr-v2")["Crawler"]
    assert cr["Name"] == "glue-cr-v2"
    assert cr["State"] == "READY"

    glue.start_crawler(Name="glue-cr-v2")
    cr2 = glue.get_crawler(Name="glue-cr-v2")["Crawler"]
    assert cr2["State"] == "RUNNING"


def test_glue_tags_v2(glue):
    glue.create_database(DatabaseInput={"Name": "glue_tag_v2db"})
    arn = "arn:aws:glue:us-east-1:000000000000:database/glue_tag_v2db"
    glue.tag_resource(ResourceArn=arn, TagsToAdd={"env": "test", "team": "data"})
    resp = glue.get_tags(ResourceArn=arn)
    assert resp["Tags"]["env"] == "test"
    assert resp["Tags"]["team"] == "data"

    glue.untag_resource(ResourceArn=arn, TagsToRemove=["team"])
    resp2 = glue.get_tags(ResourceArn=arn)
    assert resp2["Tags"] == {"env": "test"}


def _glue_json(response):
    status, _headers, body = response
    return status, json.loads(body)


@pytest.mark.parametrize(
    "resource",
    [
        "catalog",
        "catalog/s3tablescatalog",
        "blueprint/glue-tag-parser-blueprint",
        "crawler/glue-tag-parser-crawler",
        "customEntityType/glue-tag-parser-custom-entity",
        "dataQualityRuleset/glue-tag-parser-ruleset",
        "database/glue_tag_parser_db",
        "database/glue_tag_parser_catalog/glue_tag_parser_db",
        "table/glue_tag_parser_db/glue_tag_parser_table",
        "table/glue_tag_parser_catalog/glue_tag_parser_db/glue_tag_parser_table",
        "job/glue-tag-parser-job",
        "connection/glue-tag-parser-connection",
        "connectionType:glue-tag-parser-connection-type",
        "devEndpoint/glue-tag-parser-endpoint",
        "integration:glue-tag-parser-integration",
        "integrationresourceproperty/glue_tag_parser_resource_type/glue_tag_parser_resource",
        "mlTransform/glue-tag-parser-transform",
        "registry/glue-tag-parser-registry",
        "schema/glue-tag-parser-registry/glue-tag-parser-schema",
        "security-configuration/glue-tag-parser-security",
        "securityConfiguration/glue-tag-parser-security",
        "session/glue-tag-parser-session",
        "trigger/glue-tag-parser-trigger",
        "usageProfile/glue-tag-parser-profile",
        "userDefinedFunction/glue_tag_parser_db/glue_tag_parser_function",
        "workflow/glue-tag-parser-workflow",
    ],
)
def test_glue_tag_resource_accepts_supported_arn_shapes(resource):
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import glue as _glue

    original_account = get_account_id()
    original_region = get_region()
    arn = f"arn:aws:glue:us-east-1:000000000000:{resource}"

    try:
        _glue._tags.clear()
        set_request_account_id("000000000000")
        set_request_region("us-east-1")

        status, body = _glue_json(_glue._tag_resource({"ResourceArn": arn, "TagsToAdd": {"env": "test"}}))
        assert status == 200
        assert body == {}

        status, body = _glue_json(_glue._get_tags({"ResourceArn": arn}))
        assert status == 200
        assert body["Tags"] == {"env": "test"}
    finally:
        _glue._tags.clear()
        set_request_account_id(original_account)
        set_request_region(original_region)


@pytest.mark.parametrize(
    "arn",
    [
        "not-an-arn",
        "arn:notaws:glue:us-east-1:000000000000:database/glue_tag_parser_db",
        "arn:aws:sns:us-east-1:000000000000:topic/glue-tag-parser",
        "arn:aws:glue:us-west-2:000000000000:database/glue_tag_parser_db",
        "arn:aws:glue:us-east-1:111111111111:database/glue_tag_parser_db",
        "arn:aws:glue:us-east-1:000000000000:",
        "arn:aws:glue:us-east-1:000000000000:database/",
        "arn:aws:glue:us-east-1:000000000000:catalog/",
        "arn:aws:glue:us-east-1:000000000000:schema/glue_tag_parser_schema",
        "arn:aws:glue:us-east-1:000000000000:database//glue_tag_parser_db",
        "arn:aws:glue:us-east-1:000000000000:database:glue_tag_parser_db",
        "arn:aws:glue:us-east-1:000000000000:notAResource/glue_tag_parser_resource",
    ],
)
def test_glue_tag_apis_reject_invalid_resource_arns_before_touching_tags(arn):
    from ministack.core.responses import (
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import glue as _glue

    original_account = get_account_id()
    original_region = get_region()
    valid_arn = "arn:aws:glue:us-east-1:000000000000:database/glue_tag_parser_db"

    try:
        _glue._tags.clear()
        set_request_account_id("000000000000")
        set_request_region("us-east-1")
        _glue._tag_resource({"ResourceArn": valid_arn, "TagsToAdd": {"env": "test"}})
        before = dict(_glue._tags.items())

        calls = [
            _glue._tag_resource({"ResourceArn": arn, "TagsToAdd": {"bad": "tag"}}),
            _glue._untag_resource({"ResourceArn": arn, "TagsToRemove": ["env"]}),
            _glue._get_tags({"ResourceArn": arn}),
        ]
        for response in calls:
            status, body = _glue_json(response)
            assert status == 400
            assert body["__type"] == "InvalidInputException"
            assert "Invalid Glue resource ARN" in body["message"]
            assert dict(_glue._tags.items()) == before
    finally:
        _glue._tags.clear()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_glue_create_database_persists_tags(glue):
    """CreateDatabase top-level Tags must be stored (issue #1130 — real AWS shape)."""
    glue.create_database(
        DatabaseInput={"Name": "db_with_tags"},
        Tags={"env": "prod", "owner": "data-platform"},
    )
    arn = "arn:aws:glue:us-east-1:000000000000:database/db_with_tags"
    tags = glue.get_tags(ResourceArn=arn)["Tags"]
    assert tags == {"env": "prod", "owner": "data-platform"}


def test_glue_partition_v2(glue):
    glue.create_database(DatabaseInput={"Name": "glue_part_v2db"})
    glue.create_table(
        DatabaseName="glue_part_v2db",
        TableInput={
            "Name": "ptbl_v2",
            "StorageDescriptor": {
                "Columns": [{"Name": "data", "Type": "string"}],
                "Location": "s3://b/pt/",
                "InputFormat": "TIF",
                "OutputFormat": "TOF",
                "SerdeInfo": {"SerializationLibrary": "SL"},
            },
            "PartitionKeys": [
                {"Name": "year", "Type": "string"},
                {"Name": "month", "Type": "string"},
            ],
        },
    )
    glue.create_partition(
        DatabaseName="glue_part_v2db",
        TableName="ptbl_v2",
        PartitionInput={
            "Values": ["2024", "01"],
            "StorageDescriptor": {
                "Columns": [{"Name": "data", "Type": "string"}],
                "Location": "s3://b/pt/year=2024/month=01/",
                "InputFormat": "TIF",
                "OutputFormat": "TOF",
                "SerdeInfo": {"SerializationLibrary": "SL"},
            },
        },
    )
    glue.create_partition(
        DatabaseName="glue_part_v2db",
        TableName="ptbl_v2",
        PartitionInput={
            "Values": ["2024", "02"],
            "StorageDescriptor": {
                "Columns": [{"Name": "data", "Type": "string"}],
                "Location": "s3://b/pt/year=2024/month=02/",
                "InputFormat": "TIF",
                "OutputFormat": "TOF",
                "SerdeInfo": {"SerializationLibrary": "SL"},
            },
        },
    )
    resp = glue.get_partition(
        DatabaseName="glue_part_v2db",
        TableName="ptbl_v2",
        PartitionValues=["2024", "01"],
    )
    assert resp["Partition"]["Values"] == ["2024", "01"]

    parts = glue.get_partitions(DatabaseName="glue_part_v2db", TableName="ptbl_v2")
    assert len(parts["Partitions"]) == 2


def test_glue_connection_v2(glue):
    glue.create_connection(
        ConnectionInput={
            "Name": "glue-conn-v2",
            "ConnectionType": "JDBC",
            "ConnectionProperties": {
                "JDBC_CONNECTION_URL": "jdbc:postgresql://host/db",
                "USERNAME": "user",
                "PASSWORD": "pass",
            },
        }
    )
    resp = glue.get_connection(Name="glue-conn-v2")
    assert resp["Connection"]["Name"] == "glue-conn-v2"
    assert resp["Connection"]["ConnectionType"] == "JDBC"

    conns = glue.get_connections()
    assert any(c["Name"] == "glue-conn-v2" for c in conns["ConnectionList"])

    glue.delete_connection(ConnectionName="glue-conn-v2")
    with pytest.raises(ClientError) as exc:
        glue.get_connection(Name="glue-conn-v2")
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_trigger(glue):
    glue.create_trigger(Name="test-trig", Type="ON_DEMAND", Actions=[{"JobName": "nonexistent-job"}])
    resp = glue.get_trigger(Name="test-trig")
    assert resp["Trigger"]["Name"] == "test-trig"
    assert resp["Trigger"]["State"] == "CREATED"
    glue.start_trigger(Name="test-trig")
    resp2 = glue.get_trigger(Name="test-trig")
    assert resp2["Trigger"]["State"] == "ACTIVATED"
    glue.stop_trigger(Name="test-trig")
    resp3 = glue.get_trigger(Name="test-trig")
    assert resp3["Trigger"]["State"] == "DEACTIVATED"
    glue.delete_trigger(Name="test-trig")


def test_glue_workflow(glue):
    glue.create_workflow(Name="test-wf", Description="Test workflow")
    resp = glue.get_workflow(Name="test-wf")
    assert resp["Workflow"]["Name"] == "test-wf"
    run = glue.start_workflow_run(Name="test-wf")
    assert "RunId" in run
    glue.delete_workflow(Name="test-wf")


def test_glue_partition_crud(glue):
    """CreatePartition / GetPartition / GetPartitions / DeletePartition."""
    glue.create_database(DatabaseInput={"Name": "qa-glue-partdb"})
    glue.create_table(
        DatabaseName="qa-glue-partdb",
        TableInput={
            "Name": "qa-glue-parttbl",
            "StorageDescriptor": {
                "Columns": [],
                "Location": "s3://bucket/key",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
            "PartitionKeys": [{"Name": "dt", "Type": "string"}],
        },
    )
    glue.create_partition(
        DatabaseName="qa-glue-partdb",
        TableName="qa-glue-parttbl",
        PartitionInput={
            "Values": ["2024-01-01"],
            "StorageDescriptor": {
                "Columns": [],
                "Location": "s3://bucket/key/dt=2024-01-01",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
        },
    )
    part = glue.get_partition(
        DatabaseName="qa-glue-partdb",
        TableName="qa-glue-parttbl",
        PartitionValues=["2024-01-01"],
    )["Partition"]
    assert part["Values"] == ["2024-01-01"]
    parts = glue.get_partitions(DatabaseName="qa-glue-partdb", TableName="qa-glue-parttbl")["Partitions"]
    assert len(parts) == 1
    glue.delete_partition(
        DatabaseName="qa-glue-partdb",
        TableName="qa-glue-parttbl",
        PartitionValues=["2024-01-01"],
    )
    parts2 = glue.get_partitions(DatabaseName="qa-glue-partdb", TableName="qa-glue-parttbl")["Partitions"]
    assert len(parts2) == 0


def test_glue_duplicate_partition_error(glue):
    """CreatePartition with duplicate values raises AlreadyExistsException."""
    glue.create_database(DatabaseInput={"Name": "qa-glue-duppartdb"})
    glue.create_table(
        DatabaseName="qa-glue-duppartdb",
        TableInput={
            "Name": "qa-glue-dupparttbl",
            "StorageDescriptor": {
                "Columns": [],
                "Location": "s3://b/k",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
            "PartitionKeys": [{"Name": "dt", "Type": "string"}],
        },
    )
    part_input = {
        "Values": ["2024-01-01"],
        "StorageDescriptor": {
            "Columns": [],
            "Location": "s3://b/k/dt=2024-01-01",
            "InputFormat": "",
            "OutputFormat": "",
            "SerdeInfo": {},
        },
    }
    glue.create_partition(
        DatabaseName="qa-glue-duppartdb",
        TableName="qa-glue-dupparttbl",
        PartitionInput=part_input,
    )
    with pytest.raises(ClientError) as exc:
        glue.create_partition(
            DatabaseName="qa-glue-duppartdb",
            TableName="qa-glue-dupparttbl",
            PartitionInput=part_input,
        )
    assert exc.value.response["Error"]["Code"] == "AlreadyExistsException"


# ---------------------------------------------------------------------------
# BatchDeleteTable
# ---------------------------------------------------------------------------


def test_glue_batch_delete_table(glue):
    db = "qa-bdt-db"
    glue.create_database(DatabaseInput={"Name": db})
    for t in ("tbl_a", "tbl_b", "tbl_c"):
        glue.create_table(
            DatabaseName=db,
            TableInput={
                "Name": t,
                "StorageDescriptor": {
                    "Columns": [{"Name": "c", "Type": "string"}],
                    "Location": f"s3://b/{t}/",
                    "InputFormat": "TIF",
                    "OutputFormat": "TOF",
                    "SerdeInfo": {"SerializationLibrary": "SL"},
                },
            },
        )
    resp = glue.batch_delete_table(DatabaseName=db, TablesToDelete=["tbl_a", "tbl_b", "no_such"])
    errors = resp.get("Errors", [])
    assert len(errors) == 1
    assert errors[0]["TableName"] == "no_such"
    tables = glue.get_tables(DatabaseName=db)
    names = [t["Name"] for t in tables["TableList"]]
    assert "tbl_a" not in names
    assert "tbl_b" not in names
    assert "tbl_c" in names
    # cleanup
    glue.delete_table(DatabaseName=db, Name="tbl_c")
    glue.delete_database(Name=db)


# ---------------------------------------------------------------------------
# BatchGetPartition
# ---------------------------------------------------------------------------


def test_glue_batch_get_partition(glue):
    db = "qa-bgp-db"
    tbl = "qa-bgp-tbl"
    glue.create_database(DatabaseInput={"Name": db})
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": tbl,
            "StorageDescriptor": {
                "Columns": [],
                "Location": "s3://b/k",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
            "PartitionKeys": [{"Name": "dt", "Type": "string"}],
        },
    )
    for val in ("2024-01", "2024-02"):
        glue.create_partition(
            DatabaseName=db,
            TableName=tbl,
            PartitionInput={
                "Values": [val],
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": f"s3://b/k/dt={val}",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            },
        )
    resp = glue.batch_get_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionsToGet=[
            {"Values": ["2024-01"]},
            {"Values": ["2024-02"]},
            {"Values": ["no-such"]},
        ],
    )
    assert len(resp["Partitions"]) == 2
    assert len(resp["UnprocessedKeys"]) == 1
    assert resp["UnprocessedKeys"][0]["Values"] == ["no-such"]
    # cleanup
    glue.delete_table(DatabaseName=db, Name=tbl)
    glue.delete_database(Name=db)


# ---------------------------------------------------------------------------
# BatchCreatePartition
# ---------------------------------------------------------------------------


def test_glue_batch_create_partition(glue):
    db = "qa-bcp-db"
    tbl = "qa-bcp-tbl"
    glue.create_database(DatabaseInput={"Name": db})
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": tbl,
            "StorageDescriptor": {
                "Columns": [],
                "Location": "s3://b/k",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
            "PartitionKeys": [{"Name": "dt", "Type": "string"}],
        },
    )
    resp = glue.batch_create_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionInputList=[
            {
                "Values": ["2024-03"],
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": "s3://b/k/dt=2024-03",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            },
            {
                "Values": ["2024-04"],
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": "s3://b/k/dt=2024-04",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            },
        ],
    )
    assert resp.get("Errors", []) == []
    parts = glue.get_partitions(DatabaseName=db, TableName=tbl)["Partitions"]
    assert len(parts) == 2
    # duplicate insert returns error
    resp2 = glue.batch_create_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionInputList=[
            {
                "Values": ["2024-03"],
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": "s3://b/k/dt=2024-03",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            },
        ],
    )
    assert len(resp2["Errors"]) == 1
    assert resp2["Errors"][0]["ErrorDetail"]["ErrorCode"] == "AlreadyExistsException"
    # cleanup
    glue.delete_table(DatabaseName=db, Name=tbl)
    glue.delete_database(Name=db)


# ---------------------------------------------------------------------------
# BatchUpdatePartition
# ---------------------------------------------------------------------------


def test_glue_batch_update_partition(glue):
    db = "qa-bup-db"
    tbl = "qa-bup-tbl"
    glue.create_database(DatabaseInput={"Name": db})
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": tbl,
            "StorageDescriptor": {
                "Columns": [],
                "Location": "s3://b/k",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
            "PartitionKeys": [{"Name": "dt", "Type": "string"}],
        },
    )
    glue.batch_create_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionInputList=[
            {
                "Values": ["2024-05"],
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": "s3://b/k/dt=2024-05",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            },
        ],
    )
    before = glue.get_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionValues=["2024-05"],
    )["Partition"]
    creation_time = before["CreationTime"]
    resp = glue.batch_update_partition(
        DatabaseName=db,
        TableName=tbl,
        Entries=[
            {
                "PartitionValueList": ["2024-05"],
                "PartitionInput": {
                    "Values": ["2024-05"],
                    "StorageDescriptor": {
                        "Columns": [],
                        "Location": "s3://b/k/dt=2024-05-updated",
                        "InputFormat": "",
                        "OutputFormat": "",
                        "SerdeInfo": {},
                    },
                },
            },
        ],
    )
    assert resp.get("Errors", []) == []
    part = glue.get_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionValues=["2024-05"],
    )["Partition"]
    assert part["StorageDescriptor"]["Location"] == "s3://b/k/dt=2024-05-updated"
    # CreationTime is preserved across an update (LastAccessTime is refreshed)
    assert part["CreationTime"] == creation_time
    # updating a partition that does not exist returns an error entry
    resp2 = glue.batch_update_partition(
        DatabaseName=db,
        TableName=tbl,
        Entries=[
            {
                "PartitionValueList": ["no-such"],
                "PartitionInput": {
                    "Values": ["no-such"],
                    "StorageDescriptor": {
                        "Columns": [],
                        "Location": "s3://b/k/dt=no-such",
                        "InputFormat": "",
                        "OutputFormat": "",
                        "SerdeInfo": {},
                    },
                },
            },
        ],
    )
    assert len(resp2["Errors"]) == 1
    assert resp2["Errors"][0]["PartitionValueList"] == ["no-such"]
    assert resp2["Errors"][0]["ErrorDetail"]["ErrorCode"] == "EntityNotFoundException"
    # updating against a nonexistent table fails at the request level
    with pytest.raises(ClientError) as exc:
        glue.batch_update_partition(
            DatabaseName=db,
            TableName="no-such-tbl",
            Entries=[{"PartitionValueList": ["x"], "PartitionInput": {"Values": ["x"]}}],
        )
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"
    # cleanup
    glue.delete_table(DatabaseName=db, Name=tbl)
    glue.delete_database(Name=db)


# ---------------------------------------------------------------------------
# GetCrawlerMetrics
# ---------------------------------------------------------------------------


def test_glue_get_crawler_metrics(glue):
    name = "qa-metrics-cr"
    glue.create_crawler(
        Name=name,
        Role="arn:aws:iam::000000000000:role/R",
        DatabaseName="test_db",
        Targets={"S3Targets": [{"Path": "s3://b/d/"}]},
    )
    resp = glue.get_crawler_metrics(CrawlerNameList=[name])
    assert len(resp["CrawlerMetricsList"]) == 1
    m = resp["CrawlerMetricsList"][0]
    assert m["CrawlerName"] == name
    assert "TablesCreated" in m
    # cleanup
    glue.delete_crawler(Name=name)


# ---------------------------------------------------------------------------
# UpdateCrawler
# ---------------------------------------------------------------------------


def test_glue_update_crawler(glue):
    name = "qa-upd-cr"
    glue.create_crawler(
        Name=name,
        Role="arn:aws:iam::000000000000:role/R",
        DatabaseName="test_db",
        Targets={"S3Targets": [{"Path": "s3://b/d/"}]},
    )
    glue.update_crawler(Name=name, Description="updated desc", Role="arn:aws:iam::000000000000:role/New")
    cr = glue.get_crawler(Name=name)["Crawler"]
    assert cr["Description"] == "updated desc"
    assert cr["Role"] == "arn:aws:iam::000000000000:role/New"
    assert cr["Version"] == 2
    # cleanup
    glue.delete_crawler(Name=name)


# ---------------------------------------------------------------------------
# StopCrawler
# ---------------------------------------------------------------------------


def test_glue_stop_crawler(glue):
    name = "qa-stop-cr"
    glue.create_crawler(
        Name=name,
        Role="arn:aws:iam::000000000000:role/R",
        DatabaseName="test_db",
        Targets={"S3Targets": [{"Path": "s3://b/d/"}]},
    )
    glue.start_crawler(Name=name)
    cr = glue.get_crawler(Name=name)["Crawler"]
    assert cr["State"] == "RUNNING"
    glue.stop_crawler(Name=name)
    cr2 = glue.get_crawler(Name=name)["Crawler"]
    assert cr2["State"] == "READY"
    # stopping a non-running crawler raises
    with pytest.raises(ClientError) as exc:
        glue.stop_crawler(Name=name)
    assert exc.value.response["Error"]["Code"] == "CrawlerNotRunningException"
    # cleanup
    glue.delete_crawler(Name=name)


# ---------------------------------------------------------------------------
# CreateJob / DeleteJob / GetJobs / UpdateJob
# ---------------------------------------------------------------------------


def test_glue_create_delete_job(glue):
    name = "qa-cd-job"
    resp = glue.create_job(
        Name=name,
        Role="arn:aws:iam::000000000000:role/R",
        Command={"Name": "glueetl", "ScriptLocation": "s3://b/s.py"},
        GlueVersion="3.0",
    )
    assert resp["Name"] == name
    job = glue.get_job(JobName=name)["Job"]
    assert job["Name"] == name
    # delete returns JobName
    resp2 = glue.delete_job(JobName=name)
    assert resp2["JobName"] == name
    with pytest.raises(ClientError) as exc:
        glue.get_job(JobName=name)
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_get_jobs(glue):
    names = ["qa-gj-a", "qa-gj-b"]
    for n in names:
        glue.create_job(
            Name=n,
            Role="arn:aws:iam::000000000000:role/R",
            Command={"Name": "glueetl", "ScriptLocation": "s3://b/s.py"},
        )
    resp = glue.get_jobs()
    found = [j["Name"] for j in resp["Jobs"]]
    for n in names:
        assert n in found
    # cleanup
    for n in names:
        glue.delete_job(JobName=n)


def test_glue_update_job(glue):
    name = "qa-uj-job"
    glue.create_job(
        Name=name,
        Role="arn:aws:iam::000000000000:role/R",
        Command={"Name": "glueetl", "ScriptLocation": "s3://b/s.py"},
        Description="orig",
    )
    resp = glue.update_job(
        JobName=name,
        JobUpdate={"Description": "updated", "MaxRetries": 3},
    )
    assert resp["JobName"] == name
    job = glue.get_job(JobName=name)["Job"]
    assert job["Description"] == "updated"
    assert job["MaxRetries"] == 3
    # cleanup
    glue.delete_job(JobName=name)


# ---------------------------------------------------------------------------
# BatchStopJobRun
# ---------------------------------------------------------------------------


def test_glue_batch_stop_job_run(glue):
    name = "qa-bsjr-job"
    glue.create_job(
        Name=name,
        Role="arn:aws:iam::000000000000:role/R",
        Command={"Name": "glueetl", "ScriptLocation": "s3://b/s.py"},
    )
    run1 = glue.start_job_run(JobName=name)["JobRunId"]
    run2 = glue.start_job_run(JobName=name)["JobRunId"]
    # `StartJobRun` hands execution to a background thread and returns while the
    # run is still STARTING, so the state BatchStopJobRun sees depends on when
    # that thread is scheduled. Wait for both runs to settle: a run still
    # STARTING/RUNNING is legitimately *stopped* (a successful submission), and
    # this test is about the already-completed case.
    for run_id in (run1, run2):
        for _ in range(40):
            state = glue.get_job_run(JobName=name, RunId=run_id)["JobRun"]["JobRunState"]
            if state in ("SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"):
                break
            time.sleep(0.25)
        else:
            raise AssertionError(f"run {run_id} never reached a terminal state (last: {state})")

    # Both runs are terminal now, so batch stop returns errors for the two
    # completed runs plus the not-found one.
    resp = glue.batch_stop_job_run(JobName=name, JobRunIds=[run1, run2, "no-such-run"])
    assert "SuccessfulSubmissions" in resp
    assert "Errors" in resp
    # All 3 should be errors: 2 already completed + 1 not found
    assert len(resp["Errors"]) == 3
    # cleanup
    glue.delete_job(JobName=name)


# ---------------------------------------------------------------------------
# SecurityConfigurations (Create / Delete / Get / GetAll)
# ---------------------------------------------------------------------------


def test_glue_security_configuration_crud(glue):
    name = "qa-sec-cfg"
    resp = glue.create_security_configuration(
        Name=name,
        EncryptionConfiguration={
            "S3Encryption": [{"S3EncryptionMode": "SSE-S3"}],
        },
    )
    assert resp["Name"] == name
    assert "CreatedTimestamp" in resp

    cfg = glue.get_security_configuration(Name=name)["SecurityConfiguration"]
    assert cfg["Name"] == name
    assert cfg["EncryptionConfiguration"]["S3Encryption"] == [{"S3EncryptionMode": "SSE-S3"}]

    all_cfgs = glue.get_security_configurations()["SecurityConfigurations"]
    assert any(c["Name"] == name for c in all_cfgs)

    glue.delete_security_configuration(Name=name)
    with pytest.raises(ClientError) as exc:
        glue.get_security_configuration(Name=name)
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_security_configuration_duplicate(glue):
    name = "qa-sec-dup"
    glue.create_security_configuration(Name=name, EncryptionConfiguration={})
    with pytest.raises(ClientError) as exc:
        glue.create_security_configuration(Name=name, EncryptionConfiguration={})
    assert exc.value.response["Error"]["Code"] == "AlreadyExistsException"
    # cleanup
    glue.delete_security_configuration(Name=name)


# ---------------------------------------------------------------------------
# Classifiers (Create / Get / GetAll / Delete)
# ---------------------------------------------------------------------------


def test_glue_classifier_crud(glue):
    name = "qa-cls-grok"
    glue.create_classifier(
        GrokClassifier={
            "Name": name,
            "Classification": "test",
            "GrokPattern": "%{WORD:field}",
        },
    )
    cls = glue.get_classifier(Name=name)["Classifier"]
    assert "GrokClassifier" in cls
    assert cls["GrokClassifier"]["Name"] == name
    assert cls["GrokClassifier"]["GrokPattern"] == "%{WORD:field}"

    all_cls = glue.get_classifiers()["Classifiers"]
    assert any("GrokClassifier" in c and c["GrokClassifier"]["Name"] == name for c in all_cls)

    glue.delete_classifier(Name=name)
    with pytest.raises(ClientError) as exc:
        glue.get_classifier(Name=name)
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_classifier_json(glue):
    name = "qa-cls-json"
    glue.create_classifier(
        JsonClassifier={"Name": name, "JsonPath": "$.records[*]"},
    )
    cls = glue.get_classifier(Name=name)["Classifier"]
    assert "JsonClassifier" in cls
    assert cls["JsonClassifier"]["JsonPath"] == "$.records[*]"
    # cleanup
    glue.delete_classifier(Name=name)


def test_glue_classifier_duplicate(glue):
    name = "qa-cls-dup"
    glue.create_classifier(
        GrokClassifier={"Name": name, "Classification": "t", "GrokPattern": "%{WORD:f}"},
    )
    with pytest.raises(ClientError) as exc:
        glue.create_classifier(
            GrokClassifier={"Name": name, "Classification": "t", "GrokPattern": "%{WORD:f}"},
        )
    assert exc.value.response["Error"]["Code"] == "AlreadyExistsException"
    # cleanup
    glue.delete_classifier(Name=name)


# ---------------------------------------------------------------------------
# BatchGetTriggers
# ---------------------------------------------------------------------------


def test_glue_batch_get_triggers(glue):
    names = ["qa-bgt-a", "qa-bgt-b"]
    for n in names:
        glue.create_trigger(Name=n, Type="ON_DEMAND", Actions=[{"JobName": "dummy"}])
    resp = glue.batch_get_triggers(TriggerNames=["qa-bgt-a", "qa-bgt-b", "no-such-trig"])
    found = [t["Name"] for t in resp["Triggers"]]
    assert "qa-bgt-a" in found
    assert "qa-bgt-b" in found
    assert "no-such-trig" in resp["TriggersNotFound"]
    # cleanup
    for n in names:
        glue.delete_trigger(Name=n)


# ---------------------------------------------------------------------------
# GetTriggers
# ---------------------------------------------------------------------------


def test_glue_get_triggers(glue):
    names = ["qa-gt-x", "qa-gt-y"]
    for n in names:
        glue.create_trigger(Name=n, Type="ON_DEMAND", Actions=[{"JobName": "target-job"}])
    resp = glue.get_triggers(DependentJobName="target-job")
    found = [t["Name"] for t in resp["Triggers"]]
    for n in names:
        assert n in found
    # without filter, should also include them
    resp2 = glue.get_triggers()
    found2 = [t["Name"] for t in resp2["Triggers"]]
    for n in names:
        assert n in found2
    # cleanup
    for n in names:
        glue.delete_trigger(Name=n)


# ---------------------------------------------------------------------------
# UpdateWorkflow
# ---------------------------------------------------------------------------


def test_glue_update_workflow(glue):
    name = "qa-upd-wf"
    glue.create_workflow(Name=name, Description="orig")
    resp = glue.update_workflow(Name=name, Description="updated", MaxConcurrentRuns=5)
    assert resp["Name"] == name
    wf = glue.get_workflow(Name=name)["Workflow"]
    assert wf["Description"] == "updated"
    assert wf["MaxConcurrentRuns"] == 5
    # not found
    with pytest.raises(ClientError) as exc:
        glue.update_workflow(Name="no-such-wf", Description="x")
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"
    # cleanup
    glue.delete_workflow(Name=name)


# ---------------------------------------------------------------------------
# CreatePartitionIndex / GetPartitionIndexes
# ---------------------------------------------------------------------------


def test_glue_partition_indexes(glue):
    db = "qa-pidx-db"
    tbl = "qa-pidx-tbl"
    glue.create_database(DatabaseInput={"Name": db})
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": tbl,
            "StorageDescriptor": {
                "Columns": [{"Name": "data", "Type": "string"}],
                "Location": "s3://b/pidx/",
                "InputFormat": "TIF",
                "OutputFormat": "TOF",
                "SerdeInfo": {"SerializationLibrary": "SL"},
            },
            "PartitionKeys": [
                {"Name": "year", "Type": "string"},
                {"Name": "month", "Type": "string"},
            ],
        },
    )
    glue.create_partition_index(
        DatabaseName=db,
        TableName=tbl,
        PartitionIndex={"IndexName": "idx_year", "Keys": ["year"]},
    )
    glue.create_partition_index(
        DatabaseName=db,
        TableName=tbl,
        PartitionIndex={"IndexName": "idx_month", "Keys": ["month"]},
    )
    resp = glue.get_partition_indexes(DatabaseName=db, TableName=tbl)
    indexes = resp["PartitionIndexDescriptorList"]
    assert len(indexes) == 2
    idx_names = [i["IndexName"] for i in indexes]
    assert "idx_year" in idx_names
    assert "idx_month" in idx_names
    assert all(i["IndexStatus"] == "ACTIVE" for i in indexes)
    # cleanup
    glue.delete_table(DatabaseName=db, Name=tbl)
    glue.delete_database(Name=db)



def _pidx_table(glue, db, tbl, **kwargs):
    glue.create_database(DatabaseInput={"Name": db})
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": tbl,
            "StorageDescriptor": {"Columns": [{"Name": "data", "Type": "string"}], "Location": "s3://b/pidx/"},
            "PartitionKeys": [
                {"Name": "year", "Type": "string"},
                {"Name": "month", "Type": "int"},
                {"Name": "day", "Type": "int"},
            ],
        },
        **kwargs,
    )


def _error(exc):
    return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]


def test_glue_partition_index_keys_have_types(glue):
    db, tbl = "qa-pidx-types-db", "t"
    _pidx_table(glue, db, tbl)
    try:
        glue.create_partition_index(
            DatabaseName=db, TableName=tbl, PartitionIndex={"IndexName": "ym", "Keys": ["year", "month"]}
        )
        indexes = glue.get_partition_indexes(DatabaseName=db, TableName=tbl)["PartitionIndexDescriptorList"]
        assert indexes == [
            {
                "IndexName": "ym",
                "Keys": [{"Name": "year", "Type": "string"}, {"Name": "month", "Type": "int"}],
                "IndexStatus": "ACTIVE",
            }
        ]
    finally:
        glue.delete_database(Name=db)


def test_glue_create_partition_index_errors(glue):
    db, tbl = "qa-pidx-err-db", "t"
    _pidx_table(glue, db, tbl)
    try:
        with pytest.raises(ClientError) as exc:
            glue.create_partition_index(
                DatabaseName="qa-pidx-nodb", TableName=tbl, PartitionIndex={"IndexName": "i", "Keys": ["year"]}
            )
        assert _error(exc) == ("EntityNotFoundException", "Database qa-pidx-nodb not found.")
        with pytest.raises(ClientError) as exc:
            glue.create_partition_index(
                DatabaseName=db, TableName="nope", PartitionIndex={"IndexName": "i", "Keys": ["year"]}
            )
        assert _error(exc) == ("EntityNotFoundException", "Table nope not found.")
        with pytest.raises(ClientError) as exc:
            glue.create_partition_index(
                DatabaseName=db, TableName=tbl, PartitionIndex={"IndexName": "i", "Keys": ["data"]}
            )
        assert _error(exc) == (
            "InvalidInputException",
            "IndexKeys not a part of PartitionColumns. Verify the indexKeys : [data]",
        )
        glue.create_partition_index(DatabaseName=db, TableName=tbl, PartitionIndex={"IndexName": "a", "Keys": ["year"]})
        with pytest.raises(ClientError) as exc:
            glue.create_partition_index(
                DatabaseName=db, TableName=tbl, PartitionIndex={"IndexName": "a", "Keys": ["day"]}
            )
        assert _error(exc) == ("AlreadyExistsException", "Partition Index a already exists with the same name.")
        for name, k in (("b", "month"), ("c", "day")):
            glue.create_partition_index(DatabaseName=db, TableName=tbl, PartitionIndex={"IndexName": name, "Keys": [k]})
        with pytest.raises(ClientError) as exc:
            glue.create_partition_index(
                DatabaseName=db, TableName=tbl, PartitionIndex={"IndexName": "d", "Keys": ["year", "month"]}
            )
        assert _error(exc) == ("ResourceNumberLimitExceededException", "Partition index limit exceeded. Maximum: 3")
        assert len(glue.get_partition_indexes(DatabaseName=db, TableName=tbl)["PartitionIndexDescriptorList"]) == 3
    finally:
        glue.delete_database(Name=db)


def test_glue_get_partition_indexes_missing_table(glue):
    with pytest.raises(ClientError) as exc:
        glue.get_partition_indexes(DatabaseName="qa-pidx-nodb", TableName="nope")
    assert _error(exc) == ("EntityNotFoundException", "Database qa-pidx-nodb not found.")


def test_glue_create_table_with_partition_indexes(glue):
    db, tbl = "qa-pidx-ct-db", "t"
    _pidx_table(
        glue,
        db,
        tbl,
        PartitionIndexes=[{"IndexName": "a", "Keys": ["year"]}, {"IndexName": "b", "Keys": ["month", "day"]}],
    )
    try:
        indexes = glue.get_partition_indexes(DatabaseName=db, TableName=tbl)["PartitionIndexDescriptorList"]
        assert indexes == [
            {"IndexName": "a", "Keys": [{"Name": "year", "Type": "string"}], "IndexStatus": "ACTIVE"},
            {
                "IndexName": "b",
                "Keys": [{"Name": "month", "Type": "int"}, {"Name": "day", "Type": "int"}],
                "IndexStatus": "ACTIVE",
            },
        ]
    finally:
        glue.delete_database(Name=db)


@pytest.mark.parametrize(
    "indexes,message",
    [
        ([{"IndexName": "a", "Keys": ["data"]}], "IndexKeys not a part of PartitionColumns. Verify the indexKeys : [data]"),
        (
            [{"IndexName": "a", "Keys": ["year"]}, {"IndexName": "a", "Keys": ["month"]}],
            "Index name should be unique for each index",
        ),
        ([{"IndexName": c, "Keys": ["year"]} for c in "abcd"], "Number of indexes in the request exceed max limit: 3"),
    ],
)
def test_glue_create_table_partition_index_errors(glue, indexes, message):
    db = "qa-pidx-cterr-db"
    glue.create_database(DatabaseInput={"Name": db})
    try:
        with pytest.raises(ClientError) as exc:
            glue.create_table(
                DatabaseName=db,
                TableInput={"Name": "t", "PartitionKeys": [{"Name": "year", "Type": "string"}, {"Name": "month", "Type": "int"}]},
                PartitionIndexes=indexes,
            )
        assert _error(exc) == ("InvalidInputException", message)
        assert glue.get_tables(DatabaseName=db)["TableList"] == []
    finally:
        glue.delete_database(Name=db)


def test_glue_delete_partition_index(glue):
    db, tbl = "qa-pidx-del-db", "t"
    _pidx_table(glue, db, tbl, PartitionIndexes=[{"IndexName": "a", "Keys": ["year"]}, {"IndexName": "b", "Keys": ["month"]}])
    try:
        glue.delete_partition_index(DatabaseName=db, TableName=tbl, IndexName="a")
        indexes = glue.get_partition_indexes(DatabaseName=db, TableName=tbl)["PartitionIndexDescriptorList"]
        assert [i["IndexName"] for i in indexes] == ["b"]
        with pytest.raises(ClientError) as exc:
            glue.delete_partition_index(DatabaseName=db, TableName=tbl, IndexName="a")
        assert _error(exc) == ("EntityNotFoundException", "Index with the given indexName : a does not exist.")
        with pytest.raises(ClientError) as exc:
            glue.delete_partition_index(DatabaseName=db, TableName="nope", IndexName="b")
        assert _error(exc) == ("EntityNotFoundException", "Table nope not found.")
    finally:
        glue.delete_database(Name=db)

# ── Spark job image selection (1.3.50) ─────────────────────


def test_glue_spark_skips_docker_when_image_missing(glue):
    """glueetl job falls back to subprocess when the Spark Docker image is not pulled.
    The job should not crash MiniStack — it either runs via subprocess (and fails
    on pyspark import) or stubs as SUCCEEDED if the script can't be resolved."""
    import time

    job_name = "test-spark-no-image"
    try:
        glue.delete_job(JobName=job_name)
    except Exception:
        pass

    glue.create_job(
        Name=job_name,
        Role="arn:aws:iam::000000000000:role/GlueRole",
        Command={"Name": "glueetl", "ScriptLocation": "s3://nonexistent/script.py"},
        GlueVersion="4.0",
    )
    resp = glue.start_job_run(JobName=job_name)
    run_id = resp["JobRunId"]

    # Poll until terminal state
    for _ in range(20):
        run = glue.get_job_run(JobName=job_name, RunId=run_id)["JobRun"]
        if run["JobRunState"] in ("SUCCEEDED", "FAILED", "TIMEOUT"):
            break
        time.sleep(0.5)

    # Script can't be resolved (nonexistent S3 path) so it should stub as SUCCEEDED
    # The key assertion: it does NOT hang or crash — it reaches a terminal state
    assert run["JobRunState"] in (
        "SUCCEEDED",
        "FAILED",
    ), f"Job should reach terminal state without Docker image. Got: {run['JobRunState']}"


_USER_IDS = {"--JOB_NAME": "user-value", "--JOB_RUN_ID": "user-value"}
_DEFAULT_IDS = {"--JOB_NAME": "default-value", "--JOB_RUN_ID": "default-value"}
_GLUE_IDS = {"--JOB_NAME": "my-job", "--JOB_RUN_ID": "jr_1"}


@pytest.mark.parametrize("command,default_arguments,run_arguments,expected", [
    ("glueetl", {}, {}, _GLUE_IDS),
    ("glueetl", {}, _USER_IDS, _USER_IDS),
    ("glueetl", _DEFAULT_IDS, {}, _GLUE_IDS),
    ("gluestreaming", {}, {}, _GLUE_IDS),
    ("gluestreaming", {}, _USER_IDS, _USER_IDS),
    ("gluestreaming", _DEFAULT_IDS, {}, _GLUE_IDS),
    ("pythonshell", {}, {}, {}),
    ("pythonshell", {}, _USER_IDS, _USER_IDS),
    ("pythonshell", _DEFAULT_IDS, {}, _DEFAULT_IDS),
], ids=["etl", "etl-run-args", "etl-default-args", "streaming", "streaming-run-args", "streaming-default-args",
        "shell", "shell-run-args", "shell-default-args"])
def test_glue_script_args_job_name_and_run_id(command, default_arguments, run_arguments, expected):
    """A Spark script gets --JOB_NAME and --JOB_RUN_ID from Glue. They replace DefaultArguments, and the run's
    Arguments replace them. A pythonshell script gets only the arguments that the caller gave."""
    from ministack.services import glue as _glue

    job = {"Command": {"Name": command}, "DefaultArguments": {"--extra": "x", **default_arguments}}
    args = _glue._script_args(job, "my-job", "jr_1", run_arguments)

    assert args == {"--extra": "x", **expected}


def test_glue_spark_image_for_version_maps_to_official_aws_image():
    """`GlueVersion: 4.0` and `3.0` map to the canonical `amazon/aws-glue-libs`
    images real AWS Glue uses for Spark. Override via `GLUE_DOCKER_IMAGE`."""
    from ministack.services import glue as _glue

    # Default mapping for supported Spark Glue versions
    assert _glue._glue_image_for_version("4.0") == "amazon/aws-glue-libs:glue_libs_4.0.0_image_01"
    assert _glue._glue_image_for_version("3.0") == "amazon/aws-glue-libs:glue_libs_3.0.0_image_01"

    # Unknown GlueVersion falls back to 4.0 (latest supported)
    assert _glue._glue_image_for_version("99.0") == "amazon/aws-glue-libs:glue_libs_4.0.0_image_01"


def test_glue_spark_image_env_override(monkeypatch):
    """Setting GLUE_DOCKER_IMAGE bypasses the per-version map."""
    from ministack.services import glue as _glue

    monkeypatch.setattr(_glue, "GLUE_DOCKER_IMAGE_OVERRIDE", "my-org/custom-glue:latest")
    assert _glue._glue_image_for_version("4.0") == "my-org/custom-glue:latest"
    assert _glue._glue_image_for_version("3.0") == "my-org/custom-glue:latest"


def test_glue_is_spark_job_classifies_by_command_name():
    """`glueetl` and `gluestreaming` are Spark; `pythonshell` is not."""
    from ministack.services import glue as _glue

    assert _glue._is_spark_job({"Command": {"Name": "glueetl"}}) is True
    assert _glue._is_spark_job({"Command": {"Name": "gluestreaming"}}) is True
    assert _glue._is_spark_job({"Command": {"Name": "pythonshell"}}) is False
    assert _glue._is_spark_job({"Command": {}}) is False
    assert _glue._is_spark_job({}) is False


def test_glue_update_table_version_id_optimistic_concurrency(glue):
    """UpdateTable with a stale VersionId must fail (#1183 — real AWS shape)."""
    glue.create_database(DatabaseInput={"Name": "ver_db"})
    glue.create_table(DatabaseName="ver_db", TableInput={"Name": "t1", "Description": "v1"})

    # Read initial version.
    t = glue.get_table(DatabaseName="ver_db", Name="t1")["Table"]
    assert t["VersionId"] == "1"

    # Update with matching VersionId — succeeds and bumps version.
    glue.update_table(
        DatabaseName="ver_db",
        TableInput={"Name": "t1", "Description": "v2"},
        VersionId="1",
    )
    t2 = glue.get_table(DatabaseName="ver_db", Name="t1")["Table"]
    assert t2["VersionId"] == "2"
    assert t2["Description"] == "v2"

    # Update with stale VersionId — rejected.
    with pytest.raises(ClientError) as exc:
        glue.update_table(
            DatabaseName="ver_db",
            TableInput={"Name": "t1", "Description": "v3"},
            VersionId="1",  # stale
        )
    assert exc.value.response["Error"]["Code"] == "ConcurrentModificationException"

    # No VersionId passed — current ministack/AWS shape still allows (back-compat).
    glue.update_table(DatabaseName="ver_db", TableInput={"Name": "t1", "Description": "v4"})
    t4 = glue.get_table(DatabaseName="ver_db", Name="t1")["Table"]
    assert t4["VersionId"] == "3"


def test_glue_user_defined_function_crud(glue):
    """CRUD lifecycle for Glue UserDefinedFunction APIs (#1186)."""
    glue.create_database(DatabaseInput={"Name": "udf_db"})

    glue.create_user_defined_function(
        DatabaseName="udf_db",
        FunctionInput={
            "FunctionName": "upper_clean",
            "ClassName": "com.example.UpperClean",
            "OwnerName": "data-platform",
            "OwnerType": "USER",
            "ResourceUris": [{"ResourceType": "JAR", "Uri": "s3://my-bucket/udfs/upper.jar"}],
        },
    )

    got = glue.get_user_defined_function(DatabaseName="udf_db", FunctionName="upper_clean")["UserDefinedFunction"]
    assert got["FunctionName"] == "upper_clean"
    assert got["ClassName"] == "com.example.UpperClean"
    assert got["DatabaseName"] == "udf_db"
    assert got["ResourceUris"][0]["Uri"] == "s3://my-bucket/udfs/upper.jar"

    # Duplicate create rejected.
    with pytest.raises(ClientError) as exc:
        glue.create_user_defined_function(
            DatabaseName="udf_db",
            FunctionInput={"FunctionName": "upper_clean", "ClassName": "x"},
        )
    assert exc.value.response["Error"]["Code"] == "AlreadyExistsException"

    glue.update_user_defined_function(
        DatabaseName="udf_db",
        FunctionName="upper_clean",
        FunctionInput={"FunctionName": "upper_clean", "ClassName": "com.example.UpperClean2"},
    )
    got2 = glue.get_user_defined_function(DatabaseName="udf_db", FunctionName="upper_clean")["UserDefinedFunction"]
    assert got2["ClassName"] == "com.example.UpperClean2"

    # Pattern is a regex (RE2) over the function name in real Glue — ".*" matches all.
    listed = glue.get_user_defined_functions(DatabaseName="udf_db", Pattern=".*")["UserDefinedFunctions"]
    names = [u["FunctionName"] for u in listed]
    assert "upper_clean" in names

    glue.delete_user_defined_function(DatabaseName="udf_db", FunctionName="upper_clean")
    with pytest.raises(ClientError) as exc2:
        glue.get_user_defined_function(DatabaseName="udf_db", FunctionName="upper_clean")
    assert exc2.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_get_user_defined_functions_pattern_is_regex(glue):
    """GetUserDefinedFunctions treats Pattern as an RE2 regex over the function
    name, not a glob — matches real AWS Glue (the semantics Trino's Glue connector
    relies on when resolving a UDF via `trino__<name>__.*`)."""
    glue.create_database(DatabaseInput={"Name": "regex_db"})
    func_name = "trino__dw_clean_text__abc123"
    glue.create_user_defined_function(
        DatabaseName="regex_db",
        FunctionInput={"FunctionName": func_name, "ClassName": "com.example.Clean"},
    )

    def names(**kwargs):
        return [u["FunctionName"] for u in glue.get_user_defined_functions(**kwargs)["UserDefinedFunctions"]]

    # `.*` matches everything (real Glue: 1; old glob behaviour: 0).
    assert func_name in names(DatabaseName="regex_db", Pattern=".*")
    # A Trino-style anchored regex matches the function (real Glue: 1; old glob: 0).
    assert func_name in names(DatabaseName="regex_db", Pattern="trino__dw_clean_text__.*")
    # A regex that cannot match returns nothing.
    assert names(DatabaseName="regex_db", Pattern="nope__.*") == []

    # A bare `*` is an INVALID regex and must raise InvalidInputException
    # (real Glue: matched 1 under the old glob behaviour — now an error).
    with pytest.raises(ClientError) as exc:
        glue.get_user_defined_functions(DatabaseName="regex_db", Pattern="*")
    assert exc.value.response["Error"]["Code"] == "InvalidInputException"
    assert "Invalid pattern syntax" in exc.value.response["Error"]["Message"]

    # DatabaseName omitted searches across all databases in the catalog.
    assert func_name in names(Pattern="trino__.*")


def test_glue_get_user_defined_functions_pattern_java_quote(glue):
    r"""GetUserDefinedFunctions accepts java.util.regex `\Q...\E` literal-quote
    spans, matching real AWS Glue (which compiles Pattern with java.util.regex).
    Trino's Hive/Glue connector resolves a UDF with a pattern like
    `trino__\Qdw_clean_text\E__.*`; Python `re` / Go RE2 reject `\Q` outright, so
    ministack must translate the span before compiling."""
    glue.create_database(DatabaseInput={"Name": "pq"})
    func_name = "trino__dw_clean_text__abc"
    glue.create_user_defined_function(
        DatabaseName="pq",
        FunctionInput={"FunctionName": func_name, "ClassName": "TrinoFunction"},
    )

    def names(**kwargs):
        return [u["FunctionName"] for u in glue.get_user_defined_functions(**kwargs)["UserDefinedFunctions"]]

    # The exact pattern Trino's Glue connector emits — must resolve the function,
    # not raise `bad escape \Q`.
    assert func_name in names(DatabaseName="pq", Pattern=r"trino__\Qdw_clean_text\E__.*")
    # `.*` still matches everything (regex semantics unaffected).
    assert func_name in names(DatabaseName="pq", Pattern=".*")
    # The literal between \Q...\E is matched literally: regex metachars inside it
    # do not apply, so a `.` in the quoted span only matches a literal dot.
    glue.create_user_defined_function(
        DatabaseName="pq",
        FunctionInput={"FunctionName": "a.b", "ClassName": "TrinoFunction"},
    )
    assert names(DatabaseName="pq", Pattern=r"^\Qa.b\E$") == ["a.b"]
    assert names(DatabaseName="pq", Pattern=r"^\Qaxb\E$") == []
    # A trailing \Q with no closing \E quotes to end-of-string (Java semantics).
    assert func_name in names(DatabaseName="pq", Pattern=r"trino__\Qdw_clean_text__abc")


def test_glue_resolve_script_account_scoped(tmp_path, monkeypatch):
    """_resolve_script finds an s3:// script persisted under the account-scoped
    on-disk layout DATA_DIR/<account>/<bucket>/<key> (#827).

    Regression: the on-disk lookup omitted the account id, so it could never
    match an object written by the canonical account-scoped writer.
    """
    from ministack.core import responses as respmod
    from ministack.services import glue as gluemod
    from ministack.services import s3 as s3mod

    monkeypatch.setattr(s3mod, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(s3mod, "S3_PERSIST", True)
    monkeypatch.setattr(gluemod, "S3_DATA_DIR", str(tmp_path))

    # A non-default account also pins that the account segment is honoured,
    # not just the hardcoded default.
    token = respmod._request_account_id.set("111111111111")
    try:
        s3mod._persist_object("scripts-bucket", "jobs/etl.py", b"print('ok')\n")
        persisted = s3mod._object_disk_path("scripts-bucket", "jobs/etl.py")
        assert os.path.isfile(persisted)

        resolved = gluemod._resolve_script("s3://scripts-bucket/jobs/etl.py")
        assert resolved is not None, "script not resolved — on-disk path is unscoped"
        assert "111111111111" in resolved
        assert os.path.samefile(resolved, persisted)
    finally:
        respmod._request_account_id.reset(token)


def test_glue_start_job_run_resolves_script_in_worker_thread(tmp_path, monkeypatch):
    """StartJobRun's worker thread resolves the account-scoped script under the
    caller's account, not the default (#827, cf. #639).

    Regression: _execute runs on a bare threading.Thread, which does not copy
    contextvars, so get_account_id() inside _resolve_script reverted to the
    default account and a non-default account's script was never found.
    """
    from ministack.core import responses as respmod
    from ministack.services import glue as gluemod
    from ministack.services import s3 as s3mod

    monkeypatch.setattr(s3mod, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(s3mod, "S3_PERSIST", True)
    monkeypatch.setattr(gluemod, "S3_DATA_DIR", str(tmp_path))

    account = "210987654321"
    region = "eu-west-1"
    captured = {}
    done = threading.Event()

    real_resolve = gluemod._resolve_script

    def spy_resolve(location):
        # Capture the account the worker thread actually runs under, then defer
        # to the real resolver so the on-disk lookup is genuinely exercised.
        captured["account"] = respmod.get_account_id()
        captured["region"] = respmod.get_region()
        captured["resolved"] = real_resolve(location)
        done.set()
        return captured["resolved"]

    def noop_subprocess(run, job, args, resolved):
        run["JobRunState"] = "SUCCEEDED"

    monkeypatch.setattr(gluemod, "_resolve_script", spy_resolve)
    monkeypatch.setattr(gluemod, "_execute_subprocess", noop_subprocess)

    account_token = respmod._request_account_id.set(account)
    region_token = respmod._request_region.set(region)
    try:
        s3mod._persist_object("glue-scripts", "etl/main.py", b"print('ok')\n")
        persisted = s3mod._object_disk_path("glue-scripts", "etl/main.py")

        gluemod._create_job(
            {
                "Name": "ctx-job",
                "Command": {"Name": "pythonshell", "ScriptLocation": "s3://glue-scripts/etl/main.py"},
            }
        )
        gluemod._start_job_run({"JobName": "ctx-job"})

        assert done.wait(5), "worker thread never invoked _resolve_script"
        assert (
            captured["account"] == account
        ), f"worker ran under {captured.get('account')!r}, not caller account {account!r}"
        assert captured["region"] == region
        assert captured["resolved"] is not None
        assert os.path.samefile(captured["resolved"], persisted)
    finally:
        respmod._request_region.reset(region_token)
        respmod._request_account_id.reset(account_token)
        gluemod._jobs.pop_scoped(account, region, "ctx-job", None)
        gluemod._job_runs.pop_scoped(account, region, "ctx-job", None)


def test_glue_crawler_completes_for_non_default_account(monkeypatch):
    """StartCrawler's finish timer returns the crawler to READY under the
    caller's account, not the default (#827, cf. #639).

    Regression: _finish_crawl runs on a bare threading.Timer, which does not
    copy contextvars, so for a non-default account the `name in _crawlers`
    guard (evaluated under the default account) was False and the crawler hung
    in RUNNING forever with LastCrawl never recorded.
    """
    from ministack.core import responses as respmod
    from ministack.services import glue as gluemod

    # Shrink the 5s finish timer so the test is fast.
    monkeypatch.setattr(gluemod, "CRAWLER_RUN_SECONDS", 0.2)

    account = "555555555555"
    region = "us-west-2"
    name = "ctx-crawler"
    account_token = respmod._request_account_id.set(account)
    region_token = respmod._request_region.set(region)
    try:
        gluemod._crawlers.pop_scoped(account, region, name, None)
        gluemod._create_crawler(
            {
                "Name": name,
                "Role": "arn:aws:iam::555555555555:role/GlueRole",
                "Targets": {"S3Targets": [{"Path": "s3://b/data/"}]},
            }
        )
        gluemod._start_crawler({"Name": name})
        assert gluemod._crawlers[name]["State"] == "RUNNING"

        # Wait for the finish timer (0.2s) to fire.
        deadline = time.time() + 3
        while time.time() < deadline and gluemod._crawlers[name]["State"] != "READY":
            time.sleep(0.05)

        assert (
            gluemod._crawlers[name]["State"] == "READY"
        ), "crawler stuck in RUNNING — finish timer ran under the wrong account"
        last_crawl = gluemod._crawlers[name]["LastCrawl"]
        assert last_crawl is not None and last_crawl["Status"] == "SUCCEEDED"
    finally:
        respmod._request_region.reset(region_token)
        respmod._request_account_id.reset(account_token)
        gluemod._crawlers.pop_scoped(account, region, name, None)


def test_glue_legacy_account_scoped_state_falls_back_to_ambient_region():
    from ministack.core.responses import (
        AccountScopedDict,
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import glue as gluemod

    account = "123456789012"
    region = "eu-central-1"
    original_account = get_account_id()
    original_region = get_region()

    def legacy_store(key, value):
        store = AccountScopedDict()
        store._data[(account, key)] = value
        return store

    state = {
        "databases": legacy_store("legacy-db", {"Name": "legacy-db", "CatalogId": account}),
        "tables": legacy_store(
            "legacy-db/legacy-table",
            {
                "Name": "legacy-table",
                "DatabaseName": "legacy-db",
                "CatalogId": account,
                "StorageDescriptor": {
                    "SchemaReference": {
                        "SchemaId": {"SchemaArn": ("arn:aws:glue:us-west-2:123456789012:" "schema/registry/schema")}
                    }
                },
            },
        ),
        "partitions": legacy_store(
            "legacy-db/legacy-table",
            [
                {
                    "Values": ["legacy"],
                    "DatabaseName": "legacy-db",
                    "TableName": "legacy-table",
                    "CatalogId": account,
                }
            ],
        ),
        "job_runs": legacy_store(
            "legacy-job",
            [
                {
                    "Id": "legacy-run",
                    "JobName": "legacy-job",
                    "Arguments": {"--key": "arn:aws:kms:us-west-2:123456789012:key/legacy"},
                }
            ],
        ),
    }

    try:
        set_request_account_id(account)
        set_request_region(region)
        gluemod.load_persisted_state(state)

        assert gluemod._databases.get_scoped(account, region, "legacy-db")["Name"] == "legacy-db"
        assert gluemod._tables.get_scoped(account, region, "legacy-db/legacy-table")["Name"] == "legacy-table"
        assert gluemod._partitions.get_scoped(account, region, "legacy-db/legacy-table")[0]["Values"] == ["legacy"]
        assert gluemod._job_runs.get_scoped(account, region, "legacy-job")[0]["Id"] == "legacy-run"

        for store, key in (
            (gluemod._databases, "legacy-db"),
            (gluemod._tables, "legacy-db/legacy-table"),
            (gluemod._partitions, "legacy-db/legacy-table"),
            (gluemod._job_runs, "legacy-job"),
        ):
            assert store.get_scoped(account, "us-east-1", key) is None
            assert store.get_scoped(account, "us-west-2", key) is None
    finally:
        gluemod.reset()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_glue_reset_clears_every_store_across_regions():
    from ministack.services import glue as gluemod

    account = "123456789012"
    regional_stores = {key: store for key, store in gluemod._ALL_STATE.items() if key != "tags"}
    assert len(regional_stores) == 18

    for index, store in enumerate(regional_stores.values()):
        store.set_scoped(account, "us-east-1", f"east-{index}", {"scope": "east"})
        store.set_scoped(account, "us-west-2", f"west-{index}", {"scope": "west"})
    gluemod._tags._data[(account, "arn:aws:glue:us-east-1:123456789012:database/tagged")] = {"team": "platform"}

    gluemod.reset()

    assert all(not store.has_any() for store in regional_stores.values())
    assert not gluemod._tags._data


def test_glue_resolve_script_isolated_per_account(tmp_path, monkeypatch):
    """A script persisted under one account is not resolvable from another (#827).

    Guards the core multi-tenancy property: account-scoped resolution must not
    leak one tenant's on-disk objects to another.
    """
    from ministack.core import responses as respmod
    from ministack.services import glue as gluemod
    from ministack.services import s3 as s3mod

    monkeypatch.setattr(s3mod, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(s3mod, "S3_PERSIST", True)
    monkeypatch.setattr(gluemod, "S3_DATA_DIR", str(tmp_path))

    owner = "111111111111"
    other = "222222222222"
    uri = "s3://scripts-bucket/jobs/etl.py"

    tok_owner = respmod._request_account_id.set(owner)
    try:
        s3mod._persist_object("scripts-bucket", "jobs/etl.py", b"print('ok')\n")
        owner_path = gluemod._resolve_script(uri)
        assert owner_path is not None and owner in owner_path
    finally:
        respmod._request_account_id.reset(tok_owner)

    tok_other = respmod._request_account_id.set(other)
    try:
        # 'other' has no such object on disk (scoped under its own account) or
        # in memory, so the lookup must not surface 'owner's script.
        assert gluemod._resolve_script(uri) is None
    finally:
        respmod._request_account_id.reset(tok_other)


# ---- Column Statistics ----


def _make_int_column_stats(column_name):
    return {
        "ColumnName": column_name,
        "ColumnType": "int",
        "AnalyzedTime": 1700000000,
        "StatisticsData": {
            "Type": "LONG",
            "LongColumnStatisticsData": {
                "MinimumValue": 1,
                "MaximumValue": 100,
                "NumberOfNulls": 0,
                "NumberOfDistinctValues": 50,
            },
        },
    }


def _setup_stats_table(glue, db, table, partitioned=False):
    glue.create_database(DatabaseInput={"Name": db})
    table_input = {
        "Name": table,
        "StorageDescriptor": {
            "Columns": [
                {"Name": "id", "Type": "int"},
                {"Name": "amount", "Type": "int"},
            ],
            "Location": f"s3://bucket/{db}/{table}/",
            "InputFormat": "",
            "OutputFormat": "",
            "SerdeInfo": {},
        },
    }
    if partitioned:
        table_input["PartitionKeys"] = [{"Name": "dt", "Type": "string"}]
    glue.create_table(DatabaseName=db, TableInput=table_input)


def test_glue_column_statistics_for_table_crud(glue):
    db, table = "qa-glue-colstats-tbl-db", "qa-glue-colstats-tbl"
    _setup_stats_table(glue, db, table)

    stats_id = _make_int_column_stats("id")
    stats_amount = _make_int_column_stats("amount")
    upd = glue.update_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnStatisticsList=[stats_id, stats_amount],
    )
    assert upd.get("Errors", []) == []

    got = glue.get_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnNames=["id", "amount"],
    )
    assert {s["ColumnName"] for s in got["ColumnStatisticsList"]} == {"id", "amount"}
    assert got.get("Errors", []) == []

    missing = glue.get_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnNames=["id", "missing"],
    )
    assert [s["ColumnName"] for s in missing["ColumnStatisticsList"]] == ["id"]
    assert missing["Errors"][0]["ColumnName"] == "missing"

    glue.delete_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnName="id",
    )
    after = glue.get_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnNames=["id", "amount"],
    )
    assert [s["ColumnName"] for s in after["ColumnStatisticsList"]] == ["amount"]


def test_glue_column_statistics_for_table_missing_table(glue):
    with pytest.raises(ClientError) as exc:
        glue.get_column_statistics_for_table(
            DatabaseName="nope-db",
            TableName="nope-tbl",
            ColumnNames=["id"],
        )
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


def test_glue_delete_column_statistics_for_table_unknown_column_is_idempotent(glue):
    db, table = "qa-glue-colstats-tbl-del-db", "qa-glue-colstats-tbl-del"
    _setup_stats_table(glue, db, table)
    # Real AWS Glue returns 200 / empty body when deleting stats for a column
    # that never had any — Delete* operations are idempotent.
    glue.delete_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnName="never-set",
    )


def test_glue_column_statistics_cleared_on_table_delete(glue):
    db, table = "qa-glue-colstats-cleanup-db", "qa-glue-colstats-cleanup"
    _setup_stats_table(glue, db, table)
    glue.update_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnStatisticsList=[_make_int_column_stats("id")],
    )
    glue.delete_table(DatabaseName=db, Name=table)
    # Re-create the table with the same name; stats from the previous
    # incarnation must not leak through.
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": table,
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": f"s3://bucket/{db}/{table}/",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
        },
    )
    got = glue.get_column_statistics_for_table(
        DatabaseName=db,
        TableName=table,
        ColumnNames=["id"],
    )
    assert got["ColumnStatisticsList"] == []
    assert got["Errors"][0]["ColumnName"] == "id"


def test_glue_column_statistics_for_partition_crud(glue):
    db, table = "qa-glue-colstats-part-db", "qa-glue-colstats-part"
    _setup_stats_table(glue, db, table, partitioned=True)
    glue.create_partition(
        DatabaseName=db,
        TableName=table,
        PartitionInput={
            "Values": ["2024-01-01"],
            "StorageDescriptor": {
                "Columns": [],
                "Location": f"s3://bucket/{db}/{table}/dt=2024-01-01",
                "InputFormat": "",
                "OutputFormat": "",
                "SerdeInfo": {},
            },
        },
    )

    stats_id = _make_int_column_stats("id")
    stats_amount = _make_int_column_stats("amount")
    upd = glue.update_column_statistics_for_partition(
        DatabaseName=db,
        TableName=table,
        PartitionValues=["2024-01-01"],
        ColumnStatisticsList=[stats_id, stats_amount],
    )
    assert upd.get("Errors", []) == []

    got = glue.get_column_statistics_for_partition(
        DatabaseName=db,
        TableName=table,
        PartitionValues=["2024-01-01"],
        ColumnNames=["id", "amount"],
    )
    assert {s["ColumnName"] for s in got["ColumnStatisticsList"]} == {"id", "amount"}

    glue.delete_column_statistics_for_partition(
        DatabaseName=db,
        TableName=table,
        PartitionValues=["2024-01-01"],
        ColumnName="amount",
    )
    after = glue.get_column_statistics_for_partition(
        DatabaseName=db,
        TableName=table,
        PartitionValues=["2024-01-01"],
        ColumnNames=["id", "amount"],
    )
    assert [s["ColumnName"] for s in after["ColumnStatisticsList"]] == ["id"]
    assert after["Errors"][0]["ColumnName"] == "amount"


def test_glue_column_statistics_for_partition_missing_partition(glue):
    db, table = "qa-glue-colstats-nopart-db", "qa-glue-colstats-nopart"
    _setup_stats_table(glue, db, table, partitioned=True)
    with pytest.raises(ClientError) as exc:
        glue.update_column_statistics_for_partition(
            DatabaseName=db,
            TableName=table,
            PartitionValues=["never"],
            ColumnStatisticsList=[_make_int_column_stats("id")],
        )
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"


# ---------------------------------------------------------------------------
# Iceberg REST catalog surface (in-process routing/config/load tests).
# Folded from test_glue_iceberg_rest.py.
# ---------------------------------------------------------------------------


def _svc(name):
    """Resolve a service module through sys.modules at call time.

    NOT a module-level `from ministack.services import glue, s3` — the
    persistence regression tests cold-reimport service modules
    (`sys.modules.pop` + fresh import), so an import-time binding here can
    end up pointing at a stale module object while glue.py's own lazy
    `from ministack.services import s3` resolves the fresh one. State
    seeded on the stale object is then invisible to production code (the
    exact failure mode this replaced: 404 where 200 was expected, only
    when test_persistence.py ran first in the same worker)."""
    return importlib.import_module(f"ministack.services.{name}")


def _call(method, path, query_params=None):
    status, headers, body = asyncio.run(_svc("glue").handle_request(method, path, {}, b"", query_params or {}))
    payload = json.loads(body) if body else None
    return status, headers, payload


@pytest.fixture(autouse=True)
def _reset():
    # Pin the per-request account so AccountScopedDict lookups land in the
    # same bucket whether the caller is the test or production code.
    _responses._request_account_id.set("000000000000")
    _responses._request_region.set("us-east-1")
    _svc("glue").reset()
    _svc("s3")._buckets.clear()
    yield
    _svc("glue").reset()
    _svc("s3")._buckets.clear()


# ── Routing ──────────────────────────────────────────────────


def test_glue_signed_iceberg_request_routes_to_glue_service():
    """DuckDB signs Iceberg REST requests with the `glue` credential scope.
    The router's existing scope dispatch must land them on the glue module —
    no path-based special case required."""
    headers = {
        "authorization": (
            "AWS4-HMAC-SHA256 Credential=test/20260610/us-east-1/glue/aws4_request, "
            "SignedHeaders=host, Signature=abc"
        )
    }
    assert detect_service("GET", "/iceberg/v1/config", headers, {}) == "glue"


def test_s3tables_signed_iceberg_request_still_routes_to_s3tables():
    """The S3 Tables Iceberg REST surface is a distinct AWS service; signing
    as `s3tables` must keep landing on services/s3tables.py."""
    headers = {
        "authorization": (
            "AWS4-HMAC-SHA256 Credential=test/20260610/us-east-1/s3tables/aws4_request, "
            "SignedHeaders=host, Signature=abc"
        )
    }
    assert detect_service("GET", "/iceberg/v1/config", headers, {}) == "s3tables"


# ── /iceberg/v1/config ───────────────────────────────────────


def test_config_returns_glue_catalogs_prefix_and_s3_overrides():
    status, headers, payload = _call("GET", "/iceberg/v1/config", {"warehouse": ["000000000000"]})
    assert status == 200
    assert headers["Content-Type"] == "application/json"
    # Glue's prefix shape — subsequent client URLs become
    # /iceberg/v1/catalogs/000000000000/namespaces/...
    assert payload["defaults"]["prefix"] == "catalogs/000000000000"
    overrides = payload["overrides"]
    assert overrides["s3.endpoint"].startswith("http://")
    assert overrides["s3.path-style-access"] == "true"
    assert "s3.region" in overrides
    # Fixed creds, never echoed from the host env — emitting ambient
    # AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY into a response body would
    # leak real credentials from a developer's shell.
    assert overrides["s3.access-key-id"] == "test"
    assert overrides["s3.secret-access-key"] == "test"


def test_config_without_warehouse_returns_empty_defaults():
    _, _, payload = _call("GET", "/iceberg/v1/config")
    assert payload["defaults"] == {}
    assert "overrides" in payload


# ── Namespaces ───────────────────────────────────────────────


def test_list_namespaces_returns_glue_databases():
    _svc("glue")._databases["db_a"] = {"Name": "db_a"}
    _svc("glue")._databases["db_b"] = {"Name": "db_b"}
    _, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces")
    assert payload["namespaces"] == [["db_a"], ["db_b"]]


def test_get_namespace_404s_when_database_missing():
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/nope")
    assert status == 404
    assert payload["error"]["type"] == "NoSuchNamespaceException"


def test_get_namespace_returns_shape_when_database_exists():
    _svc("glue")._databases["db"] = {"Name": "db"}
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/db")
    assert status == 200
    assert payload == {"namespace": ["db"], "properties": {}}


# ── ListTables ───────────────────────────────────────────────


def test_list_tables_404s_when_namespace_missing():
    """Real Iceberg REST returns NoSuchNamespaceException for ListTables on
    an unknown namespace — not an empty 200 list."""
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/nope/tables")
    assert status == 404
    assert payload["error"]["type"] == "NoSuchNamespaceException"


def test_list_tables_hides_non_iceberg_glue_tables():
    """A Glue table without `Parameters['metadata_location']` is a plain
    Hive/CSV/Parquet table and must not appear on the Iceberg surface."""
    _svc("glue")._databases["db"] = {"Name": "db"}
    _svc("glue")._tables["db/iceberg_table"] = {
        "Name": "iceberg_table",
        "DatabaseName": "db",
        "Parameters": {"metadata_location": "s3://lake/t/metadata/v0.metadata.json"},
    }
    _svc("glue")._tables["db/csv_table"] = {
        "Name": "csv_table",
        "DatabaseName": "db",
        "Parameters": {},
    }
    _, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables")
    assert [t["name"] for t in payload["identifiers"]] == ["iceberg_table"]
    assert payload["identifiers"][0]["namespace"] == ["db"]


# ── LoadTable hot path ───────────────────────────────────────


_META_JSON = {
    "format-version": 2,
    "table-uuid": "deadbeef-dead-beef-dead-deadbeefdead",
    "location": "s3://lake/dim_application",
    "schemas": [{"schema-id": 0, "type": "struct", "fields": []}],
    "current-schema-id": 0,
    "current-snapshot-id": 42,
    "properties": {},
}


def _seed_glue_table_with_metadata():
    key = "dim_application/metadata/00003-deadbeef.metadata.json"
    _svc("s3")._buckets["lake"] = {"objects": {key: {"body": json.dumps(_META_JSON).encode()}}}
    _svc("glue")._databases["db"] = {"Name": "db"}
    _svc("glue")._tables["db/dim_application"] = {
        "Name": "dim_application",
        "DatabaseName": "db",
        "Parameters": {"metadata_location": f"s3://lake/{key}"},
    }


def test_load_table_inlines_metadata_json_verbatim():
    _seed_glue_table_with_metadata()
    status, _, payload = _call(
        "GET",
        "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/dim_application",
    )
    assert status == 200
    assert payload["metadata-location"].endswith("/00003-deadbeef.metadata.json")
    assert payload["metadata"] == _META_JSON  # passthrough — no transformation
    assert "s3.endpoint" in payload["config"]


def test_load_table_404s_when_metadata_object_missing():
    """Glue table exists and points at an S3 URI, but the metadata.json
    object isn't there. 200-with-empty-metadata would make DuckDB treat it
    as a real-but-empty table and silently return wrong results."""
    _svc("glue")._databases["db"] = {"Name": "db"}
    _svc("glue")._tables["db/orphan"] = {
        "Name": "orphan",
        "DatabaseName": "db",
        "Parameters": {"metadata_location": "s3://lake/orphan/metadata/v0.metadata.json"},
    }
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/orphan")
    assert status == 404
    assert payload["error"]["type"] == "NoSuchTableException"
    assert payload["error"]["code"] == 404


def test_load_table_404s_when_metadata_json_unparseable():
    key = "broken/metadata/v0.metadata.json"
    _svc("s3")._buckets["lake"] = {"objects": {key: {"body": b"<<not json>>"}}}
    _svc("glue")._databases["db"] = {"Name": "db"}
    _svc("glue")._tables["db/broken"] = {
        "Name": "broken",
        "DatabaseName": "db",
        "Parameters": {"metadata_location": f"s3://lake/{key}"},
    }
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/broken")
    assert status == 404
    assert payload["error"]["type"] == "NoSuchTableException"


def test_load_table_404s_on_unknown_table():
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/missing")
    assert status == 404
    assert payload["error"]["type"] == "NoSuchTableException"


def test_load_table_404s_on_non_iceberg_table():
    _svc("glue")._databases["db"] = {"Name": "db"}
    _svc("glue")._tables["db/csv"] = {"Name": "csv", "DatabaseName": "db", "Parameters": {}}
    status, _, payload = _call("GET", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/csv")
    assert status == 404


# ── HEAD / TableExists ───────────────────────────────────────


def test_head_returns_200_for_iceberg_table():
    _seed_glue_table_with_metadata()
    status, _, _ = _call(
        "HEAD",
        "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/dim_application",
    )
    assert status == 200


def test_head_returns_404_for_non_iceberg_table():
    _svc("glue")._databases["db"] = {"Name": "db"}
    _svc("glue")._tables["db/csv"] = {"Name": "csv", "DatabaseName": "db", "Parameters": {}}
    status, _, _ = _call("HEAD", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/csv")
    assert status == 404


# ── Fall-throughs ────────────────────────────────────────────


def test_commit_to_missing_table_returns_no_such_table():
    """The Glue Data Catalog Iceberg REST catalog is writable (Firehose and
    Glue jobs commit through it), so a POST is a real commit rather than a
    blanket 501. A commit against a table that does not exist returns
    NoSuchTableException, not a silent success."""
    status, _, payload = _call("POST", "/iceberg/v1/catalogs/000000000000/namespaces/db/tables/t")
    assert status == 404
    assert payload["error"]["type"] == "NoSuchTableException"


def _call_body(method, path, body=None):
    raw = json.dumps(body).encode() if body is not None else b""
    status, _headers, resp = asyncio.run(_svc("glue").handle_request(method, path, {}, raw, {}))
    return status, (json.loads(resp) if resp else None)


_GLUE_ICEBERG_CATALOG = "arn:aws:glue:us-east-1:000000000000:catalog"
_GLUE_ICEBERG_PREFIX = f"catalogs/{_GLUE_ICEBERG_CATALOG}"


def test_iceberg_rest_create_commit_load_shares_glue_catalog():
    """A table created and committed through the Glue Data Catalog Iceberg REST
    catalog (Firehose's write path) is a real Glue table the Glue API — and thus
    a Spark job's GlueCatalog — sees. This shared store is what lets Firehose
    and Glue jobs converge on one table."""
    _svc("glue")._create_database({"DatabaseInput": {"Name": "lake"}})
    status, _ = _call_body(
        "POST",
        f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables",
        {"name": "orders", "schema": {"type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": False, "type": "int"}]}},
    )
    assert status == 200
    # Same store as the Glue API: it is a real Glue Iceberg table.
    table = _svc("glue")._tables["lake/orders"]
    assert table["Parameters"]["table_type"] == "ICEBERG"
    assert table["TableType"] == "EXTERNAL_TABLE"
    # Commit a snapshot (what DuckDB does after writing data files).
    status, doc = _call_body(
        "POST",
        f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders",
        {"updates": [
            {"action": "add-snapshot", "snapshot": {"snapshot-id": 42, "sequence-number": 1,
                "timestamp-ms": 1, "manifest-list": "s3://x/m.avro", "summary": {"operation": "append"}}},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 42}]},
    )
    assert status == 200
    assert doc["metadata"]["current-snapshot-id"] == 42
    # loadTable reflects the committed snapshot.
    status, doc = _call_body("GET", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders")
    assert status == 200
    assert doc["metadata"]["current-snapshot-id"] == 42


def test_iceberg_rest_create_table_honours_format_version_property():
    """A Glue Spark job creating with .tableProperty("format-version", "3")
    sends it in the createTable request's properties; format-version is a
    reserved property, so it lands as the top-level metadata field and not in
    the properties map."""
    _svc("glue")._create_database({"DatabaseInput": {"Name": "lake"}})
    status, doc = _call_body(
        "POST",
        f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables",
        {"name": "orders_v3", "schema": {"type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": False, "type": "int"}]},
         "properties": {"format-version": "3", "owner": "bureau"}},
    )
    assert status == 200
    assert doc["metadata"]["format-version"] == 3
    assert "format-version" not in doc["metadata"].get("properties", {})
    assert doc["metadata"]["properties"]["owner"] == "bureau"
    status, doc = _call_body("GET", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders_v3")
    assert status == 200
    assert doc["metadata"]["format-version"] == 3


def test_iceberg_rest_upgrade_format_version_and_refused_downgrade():
    """The Glue-route Iceberg REST catalog honours ``upgrade-format-version``
    (a Glue Spark job writing with the format-version 3 table property), and a
    refused downgrade commits nothing: the metadata_location is not advanced."""
    _svc("glue")._create_database({"DatabaseInput": {"Name": "lake"}})
    status, _ = _call_body(
        "POST",
        f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables",
        {"name": "orders", "schema": {"type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": False, "type": "int"}]}},
    )
    assert status == 200
    status, doc = _call_body(
        "POST",
        f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders",
        {"updates": [{"action": "upgrade-format-version", "format-version": 3}]},
    )
    assert status == 200
    assert doc["metadata"]["format-version"] == 3
    status, doc = _call_body("GET", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders")
    assert status == 200
    assert doc["metadata"]["format-version"] == 3
    loc_before = _svc("glue")._tables["lake/orders"]["Parameters"]["metadata_location"]

    status, doc = _call_body(
        "POST",
        f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders",
        {"updates": [{"action": "upgrade-format-version", "format-version": 2}]},
    )
    assert status == 400
    assert "downgrade" in json.dumps(doc)
    assert _svc("glue")._tables["lake/orders"]["Parameters"]["metadata_location"] == loc_before
    status, doc = _call_body("GET", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders")
    assert status == 200
    assert doc["metadata"]["format-version"] == 3


def test_iceberg_rest_loads_table_written_with_s3a_scheme():
    """Spark's S3FileIO records the metadata location with the ``s3a://`` scheme
    (a Glue job writing via GlueCatalog). The REST catalog must read that — the
    same MiniStack object as ``s3://`` — so a Glue-job-written table is loadable
    by Firehose's DuckDB. Regression for the last convergence gap."""
    _svc("glue")._create_database({"DatabaseInput": {"Name": "lake"}})
    from ministack.services import s3tables as _s3t

    meta = _s3t._initial_iceberg_metadata(
        "orders", [{"name": "id", "type": "int"}], "s3a://ministack-glue-warehouse/lake.db/orders")
    key = "lake.db/orders/metadata/00000-x.metadata.json"
    _svc("s3")._buckets["ministack-glue-warehouse"] = {"objects": {key: {"body": json.dumps(meta).encode()}}}
    _svc("glue")._tables["lake/orders"] = {
        "Name": "orders", "DatabaseName": "lake", "TableType": "EXTERNAL_TABLE",
        "Parameters": {"table_type": "ICEBERG",
            "metadata_location": f"s3a://ministack-glue-warehouse/{key}"}}
    status, doc = _call_body("GET", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/lake/tables/orders")
    assert status == 200
    assert doc["metadata-location"].startswith("s3a://")
    assert doc["metadata"]["schemas"]


def test_iceberg_dispatch_routes_glue_vs_s3tables():
    """The app-level dispatch keeps Firehose and Glue on the Glue Data Catalog
    while S3 Tables clients keep their own catalog."""
    from ministack.app import _iceberg_targets_glue_catalog as targets_glue

    assert targets_glue("/iceberg/v1/catalogs/x/namespaces/db/tables", {}) is True
    assert targets_glue("/iceberg/v1/config", {"warehouse": "arn:aws:glue:us-east-1:000000000000:catalog"}) is True
    assert targets_glue("/iceberg/v1/config", {"warehouse": "arn:aws:s3tables:us-east-1:000000000000:bucket/b"}) is False
    assert targets_glue("/iceberg/v1/config", {"warehouse": "000000000000:s3tablescatalog/b"}) is False
    assert targets_glue("/iceberg/v1/config", {}) is False


def test_iceberg_iam_checks_read_body_names_as_the_handlers_do():
    """The checks read createNamespace, createTable and transaction bodies as the handlers do."""
    from ministack.services.glue import iceberg_iam_checks

    arn = "arn:aws:glue:us-east-1:000000000000"
    catalog = "/iceberg/v1/catalogs/000000000000"
    assert iceberg_iam_checks("POST", f"{catalog}/namespaces", b'{"namespace": ["db"]}', {})[-1] == (
        "glue:CreateDatabase", f"{arn}:database/db")
    assert iceberg_iam_checks("POST", f"{catalog}/namespaces/db/tables", b'{"name": ["x"]}', {})[-1] == (
        "glue:CreateTable", f"{arn}:table/db/['x']")
    change = b'{"table-changes": [{"identifier": {"namespace": "db", "name": "t"}}]}'
    assert iceberg_iam_checks("POST", f"{catalog}/transactions/commit", change, {})[-1] == (
        "glue:UpdateTable", f"{arn}:table/db/t")
    for unread in (b"", b"[]", b'{"table-changes": [[]]}'):
        assert iceberg_iam_checks("POST", f"{catalog}/transactions/commit", unread, {}) == [("glue:UpdateTable", "*")]


def _glue_iceberg_signed(credentials, method, path, body=None, query=None, service="glue"):
    """One Iceberg REST call signed for glue (or another service) over HTTP: status, body (JSON or None), headers."""
    import urllib.error
    import urllib.request

    from botocore.auth import S3SigV4Auth, SigV4Auth
    from botocore.awsrequest import AWSRequest
    from conftest import ENDPOINT

    request = AWSRequest(method=method, url=f"{ENDPOINT}/iceberg/v1/{path}", params=query or {},
                         data=json.dumps(body).encode() if body is not None else None)
    (S3SigV4Auth if service == "s3" else SigV4Auth)(credentials, service, "us-east-1").add_auth(request)
    prepared = request.prepare()
    try:
        with urllib.request.urlopen(urllib.request.Request(
                prepared.url, data=prepared.body, method=method, headers=dict(prepared.headers))) as response:
            status, content, headers = response.status, response.read(), response.headers
    except urllib.error.HTTPError as error:
        status, content, headers = error.code, error.read(), error.headers
    return status, json.loads(content) if content else None, {k.lower(): v for k, v in headers.items()}


@pytest.fixture
def glue_iceberg_user(glue, iam_user):
    """A Glue database with Iceberg tables t and u, and a factory for users of it signing with a second access key."""
    import contextlib
    import uuid

    from botocore.credentials import Credentials
    from conftest import make_client

    database = f"irc_{uuid.uuid4().hex[:8]}"
    glue.create_database(DatabaseInput={"Name": database})
    root = Credentials("test", "test")
    for table in ("t", "u"):
        assert _glue_iceberg_signed(root, "POST", f"catalogs/000000000000/namespaces/{database}/tables", {
            "name": table, "schema": {"type": "struct", "schema-id": 0, "fields": []}})[0] == 200
    iam = make_client("iam")
    with contextlib.ExitStack() as cleanup:
        def drop_databases():
            for found in glue.get_databases()["DatabaseList"]:
                if found["Name"].startswith(database):
                    glue.delete_database(Name=found["Name"])

        cleanup.callback(drop_databases)

        def create(statements=None):
            user = iam_user(policy={"Version": "2012-10-17", "Statement": statements} if statements else None)
            key = iam.create_access_key(UserName=user.name)["AccessKey"]
            cleanup.callback(iam.delete_access_key, UserName=user.name, AccessKeyId=key["AccessKeyId"])
            return user, Credentials(key["AccessKeyId"], key["SecretAccessKey"])

        yield database, create


def _glue_iceberg_denial(user, action, resource, reason=None):
    """The Iceberg error body of a glue identity-policy denial."""
    reason = reason or f"because no identity-based policy allows the glue:{action} action"
    resource = resource if resource == "*" else f"arn:aws:glue:us-east-1:000000000000:{resource}"
    return {"error": {"message": f"User: {user.arn} is not authorized to perform: glue:{action} on resource: "
                                 f"{resource} {reason}", "type": "AccessDeniedException", "code": 403}}


# Iceberg REST routes on the Glue catalog: method, path, body, the glue actions each needs with the resources it
# checks them on (catalog, then database, then table), and MiniStack's status once they are allowed.
_DATABASE = ["catalog", "database/{db}"]
_TABLE_T = ["catalog", "database/{db}", "table/{db}/t"]
_GLUE_ICEBERG_ROUTES = {
    "config": ("GET", "config", None, [("GetCatalog", ["catalog"])], 200),
    "list-namespaces": ("GET", "namespaces", None, [("GetDatabases", ["catalog"])], 200),
    "create-namespace": ("POST", "namespaces", {"namespace": ["{db}_{new}"]},
                         [("CreateDatabase", ["catalog", "database/{db}_{new}"])], 200),
    "load-namespace": ("GET", "namespaces/{db}", None, [("GetDatabase", _DATABASE)], 200),
    "namespace-exists": ("HEAD", "namespaces/{db}", None, [("GetDatabase", _DATABASE)], 200),
    "drop-namespace": ("DELETE", "namespaces/{db}", None, [("DeleteDatabase", _DATABASE)], 501),
    "namespace-properties": ("POST", "namespaces/{db}/properties", {"updates": {"k": "v"}},
                             [("GetDatabase", _DATABASE), ("UpdateDatabase", _DATABASE)], 501),
    "list-tables": ("GET", "namespaces/{db}/tables", None, [("GetTables", _DATABASE)], 200),
    "create-table": ("POST", "namespaces/{db}/tables", {"name": "{new}"},
                     [("CreateTable", ["catalog", "database/{db}", "table/{db}/{new}"])], 200),
    "load-table": ("GET", "namespaces/{db}/tables/t", None, [("GetTable", _TABLE_T)], 200),
    "table-exists": ("HEAD", "namespaces/{db}/tables/t", None, [("GetTable", _TABLE_T)], 200),
    "update-table": ("POST", "namespaces/{db}/tables/t", {"requirements": [], "updates": []},
                     [("UpdateTable", _TABLE_T)], 200),
    "drop-table": ("DELETE", "namespaces/{db}/tables/t", None, [("DeleteTable", _TABLE_T)], 501),
    "commit-transaction": ("POST", "transactions/commit", {"table-changes": [
        {"identifier": {"namespace": ["{db}"], "name": "t"}, "requirements": [], "updates": []}]},
        [("UpdateTable", _TABLE_T)], 200),
}


def _glue_iceberg_fill(value, names):
    """A path, body or resource template with {name} placeholders filled from ``names``."""
    text = json.dumps(value)
    for key, name in names.items():
        text = text.replace("{" + key + "}", name)
    return json.loads(text)


@pytest.mark.auth_contract
@pytest.mark.parametrize("service", ["glue", "s3tables", "s3", "sts"])
@pytest.mark.parametrize("route", list(_GLUE_ICEBERG_ROUTES))
def test_glue_iceberg_route_contract(auth_enabled, glue_iceberg_user, route, service):
    """Each Iceberg route on the Glue catalog needs exactly its glue actions, whatever service it is signed for."""
    database, create = glue_iceberg_user
    method, path, body, actions, served = _GLUE_ICEBERG_ROUTES[route]
    glue_arn = "arn:aws:glue:us-east-1:000000000000"
    allowed_names = {"db": database, "new": "a"}
    user, signer = create([
        {"Effect": "Allow", "Action": f"glue:{action}",
         "Resource": [f"{glue_arn}:{resource}" for resource in _glue_iceberg_fill(resources, allowed_names)]}
        for action, resources in actions])
    nobody, refused_signer = create()
    query = {"warehouse": "000000000000"} if path == "config" else None
    path = path if path == "config" else f"catalogs/000000000000/{path}"
    calls = [_glue_iceberg_signed(credentials, method, *_glue_iceberg_fill([path, body], names), query=query,
                                  service=service)
             for credentials, names in ((signer, allowed_names), (refused_signer, {"db": database, "new": "n"}))]
    assert calls[0][0] == served
    if not auth_enabled:
        assert calls[1][0] == served
        return
    status, error, headers = calls[1]
    assert (status, headers["content-type"], headers["x-amzn-errortype"]) == (403, "application/json",
                                                                              "ForbiddenResponse")
    assert error == (None if method == "HEAD" else _glue_iceberg_denial(nobody, actions[0][0], "catalog"))


@pytest.mark.auth_contract
@pytest.mark.parametrize("method,path,body,action,resource,reason", [
    ("GET", "namespaces/{db}_new", None, "GetDatabase", "database/{db}_new", None),
    ("POST", "namespaces/{db}/properties", {"updates": {"k": "v"}}, "UpdateDatabase", "catalog", None),
    ("GET", "namespaces/{db}/tables/u", None, "GetTable", "table/{db}/u", None),
    ("POST", "namespaces/{db}/tables/t", {"requirements": [], "updates": []}, "UpdateTable", "table/{db}/t",
     "with an explicit deny in an identity-based policy"),
], ids=["absent-namespace", "namespace-properties", "other-table", "explicit-deny"])
def test_glue_iceberg_authorization_contract(auth_enabled, glue_iceberg_user, method, path, body, action, resource,
                                             reason):
    """A denial names the first resource the policy does not cover: the catalog, then the database, then the table."""
    database, create = glue_iceberg_user
    glue_arn = "arn:aws:glue:us-east-1:000000000000"
    scope = [f"{glue_arn}:catalog", f"{glue_arn}:database/{database}"]
    user, signer = create([
        {"Effect": "Allow", "Resource": scope,
         "Action": ["glue:GetCatalog", "glue:GetDatabases", "glue:GetDatabase", "glue:UpdateTable"]},
        {"Effect": "Allow", "Action": "glue:GetTable", "Resource": [*scope, f"{glue_arn}:table/{database}/t"]},
        {"Effect": "Deny", "Action": "glue:UpdateTable", "Resource": f"{glue_arn}:table/{database}/t"},
    ])
    assert _glue_iceberg_signed(signer, "GET", "config", query={"warehouse": "000000000000"})[0] == 200
    assert [database] in _glue_iceberg_signed(signer, "GET", "catalogs/:/namespaces")[1]["namespaces"]
    assert _glue_iceberg_signed(signer, "GET", f"catalogs/000000000000/namespaces/{database}/tables/t")[0] == 200
    status, error, headers = _glue_iceberg_signed(
        signer, method, "catalogs/000000000000/" + path.format(db=database), body)
    if not auth_enabled:
        assert status != 403
        return
    assert (status, headers["content-type"], headers["x-amzn-errortype"]) == (
        403, "application/json", "ForbiddenResponse")
    assert error == _glue_iceberg_denial(user, action, resource.format(db=database), reason)


@pytest.mark.auth_contract
@pytest.mark.parametrize("catalog", [":", "arn:aws:glue:us-east-1:000000000000:catalog"], ids=["colon", "arn"])
def test_glue_iceberg_catalog_forms_contract(auth_enabled, glue_iceberg_user, catalog):
    """MiniStack serves its default catalog for any {catalog}, so every form is authorized as that catalog."""
    database, create = glue_iceberg_user
    allowed, signer = create([{"Effect": "Allow", "Action": "glue:GetDatabases",
                               "Resource": "arn:aws:glue:us-east-1:000000000000:catalog"}])
    nobody, refused_signer = create([{"Effect": "Allow", "Action": "glue:GetDatabase", "Resource": "*"}])
    assert [database] in _glue_iceberg_signed(signer, "GET", f"catalogs/{catalog}/namespaces")[1]["namespaces"]
    status, error, _ = _glue_iceberg_signed(refused_signer, "GET", f"catalogs/{catalog}/namespaces")
    if not auth_enabled:
        assert status == 200
        return
    assert (status, error) == (403, _glue_iceberg_denial(nobody, "GetDatabases", "catalog"))


@pytest.mark.auth_contract
@pytest.mark.parametrize("body", ["t", "t-and-u", "no-changes", "no-object"])
def test_glue_iceberg_transaction_commit_contract(auth_enabled, glue_iceberg_user, body):
    """transactions/commit needs glue:UpdateTable on each table it changes, on * when it names none."""
    database, create = glue_iceberg_user
    glue_arn = "arn:aws:glue:us-east-1:000000000000"
    change = {"identifier": {"namespace": [database], "name": "t"}, "requirements": [], "updates": []}
    bodies = {"t": {"table-changes": [change]},
              "t-and-u": {"table-changes": [change, {**change, "identifier": {"namespace": [database], "name": "u"}}]},
              "no-changes": {}, "no-object": "table-changes"}
    allowed, signer = create([{"Effect": "Allow", "Action": "glue:UpdateTable", "Resource": [
        f"{glue_arn}:catalog", f"{glue_arn}:database/{database}", f"{glue_arn}:table/{database}/t"]}])
    nobody, refused_signer = create()
    path = "catalogs/000000000000/transactions/commit"
    committed = _glue_iceberg_signed(signer, "POST", path, bodies[body])
    refused = _glue_iceberg_signed(refused_signer, "POST", path, bodies[body])
    if not auth_enabled:
        assert (committed[0], refused[0]) == ((500, 500) if body == "no-object" else (200, 200))
        return
    unread = body in ("no-changes", "no-object")
    assert refused[:2] == (403, _glue_iceberg_denial(nobody, "UpdateTable", "*" if unread else "catalog"))
    if body == "t":
        assert committed[0] == 200
    else:
        assert committed[:2] == (403, _glue_iceberg_denial(allowed, "UpdateTable", "*" if unread else
                                                           f"table/{database}/u"))


def test_non_catalogs_prefix_returns_501():
    """Bare-warehouse prefixes (`/v1/{warehouse}/namespaces`) are the
    S3 Tables shape, not Glue's — reject rather than guess."""
    status, _, payload = _call("GET", "/iceberg/v1/000000000000/namespaces")
    assert status == 501


def test_unknown_version_prefix_404s():
    status, _, _ = _call("GET", "/iceberg/v2/config")
    assert status == 404


def test_glue_json_rpc_surface_unaffected():
    """The X-Amz-Target JSON RPC surface must keep working alongside the
    Iceberg branch — same module, two protocols."""
    status, _, body = asyncio.run(
        _svc("glue").handle_request(
            "POST",
            "/",
            {"x-amz-target": "AWSGlue.CreateDatabase"},
            json.dumps({"DatabaseInput": {"Name": "rpc_db"}}).encode(),
            {},
        )
    )
    assert status == 200
    assert "rpc_db" in _svc("glue")._databases


def test_glue_spark_container_env_points_sdk_at_ministack(tmp_path, monkeypatch):
    """The Spark container env must carry AWS_ENDPOINT_URL so the script's own
    boto3 clients hit MiniStack rather than escaping to real AWS, which answers
    InvalidAccessKeyId for the emulator's credentials. Same injection the
    Lambda-container, CodeBuild and ECS RunTask executors already do. Only the
    spark.hadoop.fs.s3a.* conf covered Spark reads/writes."""
    from ministack.services import glue as _glue

    monkeypatch.setattr(_glue, "_ministack_network", "")
    monkeypatch.delenv("MINISTACK_HOST", raising=False)
    monkeypatch.delenv("EDGE_PORT", raising=False)

    created = {}
    archived = {}

    class _FakeContainer:
        def put_archive(self, path, data):
            import io
            import tarfile

            with tarfile.open(fileobj=io.BytesIO(data.read() if hasattr(data, "read") else data)) as tar:
                for m in tar.getmembers():
                    archived[m.name] = tar.extractfile(m).read().decode()

        def start(self):
            pass

        def wait(self, timeout=None):
            return {"StatusCode": 0}

        def logs(self, tail=None):
            return b""

        def remove(self, force=False, v=False):
            pass

    class _FakeContainers:
        def get(self, name):
            raise RuntimeError("no such container")

        def create(self, **kwargs):
            created.update(kwargs)
            return _FakeContainer()

    class _FakeDocker:
        containers = _FakeContainers()

    script = tmp_path / "job.py"
    script.write_text("print('hi')")
    run = {"Id": "jr_test1492"}
    _glue._execute_spark_docker(run, {"Timeout": 1}, "envjob", {}, str(script), _FakeDocker())

    env = created["environment"]
    assert env["AWS_ENDPOINT_URL"] == f"http://host.docker.internal:{GATEWAY_PORT}"
    # The SDK endpoint and the Spark S3A endpoint must agree.
    s3a = [c for c in created["command"] if isinstance(c, str) and c.startswith("spark.hadoop.fs.s3a.endpoint=")]
    assert s3a == [f"spark.hadoop.fs.s3a.endpoint={env['AWS_ENDPOINT_URL']}"]
    # spark-submit is handed the bootstrap, which patches create_client for
    # botocore versions predating AWS_ENDPOINT_URL (Glue 4.0 ships 1.27) and
    # then runs the real script as __main__.
    assert created["command"][-1] == "/tmp/_ministack_boot.py"
    assert set(archived) == {"job.py", "_ministack_boot.py"}
    assert "'/tmp/job.py'" in archived["_ministack_boot.py"]
    assert "create_client" in archived["_ministack_boot.py"]
    assert run["JobRunState"] == "SUCCEEDED"


def test_glue_spark_submit_tracks_magic_commits_in_memory(tmp_path, monkeypatch):
    """spark-submit fetches s3:// --py-files before Spark starts. Without in-memory tracking on every
    S3A filesystem, Glue 5's magicv2 committer never completes a write to that bucket."""
    from ministack.services import glue as _glue

    monkeypatch.setattr(_glue, "_ministack_network", "")
    monkeypatch.delenv("MINISTACK_HOST", raising=False)

    created = {}

    class _FakeContainer:
        def put_archive(self, path, data):
            pass

        def start(self):
            pass

        def wait(self, timeout=None):
            return {"StatusCode": 0}

        def logs(self, tail=None):
            return b""

        def remove(self, force=False, v=False):
            pass

    class _FakeContainers:
        def get(self, name):
            raise RuntimeError("no such container")

        def create(self, **kwargs):
            created.update(kwargs)
            return _FakeContainer()

    class _FakeDocker:
        containers = _FakeContainers()

    script = tmp_path / "job.py"
    script.write_text("print('hi')")
    args = {"--extra-py-files": "s3://out-bucket/deps.zip"}
    _glue._execute_spark_docker({"Id": "jr_magic"}, {"Timeout": 1}, "magicjob", args, str(script), _FakeDocker())

    command = created["command"]
    setting = "spark.hadoop.fs.s3a.committer.magic.track.commits.in.memory.enabled=true"
    assert setting in command
    assert command[command.index(setting) - 1] == "--conf"


# A small stand-in for botocore: create_client returns the endpoint_url it gets.
_FAKE_BOTOCORE_SESSION = (
    "ORIGIN = {origin!r}\n"
    "class Session:\n"
    "    def create_client(self, service, endpoint_url=None):\n"
    "        return endpoint_url\n"
)


def _write_fake_botocore(root, origin):
    (root / "botocore").mkdir(parents=True)
    (root / "botocore" / "__init__.py").write_text("")
    (root / "botocore" / "session.py").write_text(_FAKE_BOTOCORE_SESSION.format(origin=origin))


def _run_glue_boot(tmp_path, script, pythonpath):
    """Run the boot shim with the host Python, as spark-submit runs it, and return the job script's stdout."""
    import subprocess
    import sys

    from ministack.services.glue import _GLUE_BOOT_SCRIPT

    job = tmp_path / "job.py"
    job.write_text(script)
    boot = tmp_path / "_ministack_boot.py"
    boot.write_text(_GLUE_BOOT_SCRIPT.format(script=str(job)))
    env = {**os.environ, "AWS_ENDPOINT_URL": "http://ministack:4566", "PYTHONPATH": pythonpath}
    proc = subprocess.run([sys.executable, str(boot)], capture_output=True, text=True, env=env, timeout=30)
    assert proc.returncode == 0, proc.stderr
    return proc.stdout.strip()


def test_glue_boot_patches_botocore_that_the_script_loads_after_it_swaps_its_deps_zip(tmp_path):
    """A job that swaps its --py-files zip for an extracted folder gets botocore from the folder, with the patch."""
    import zipfile

    _write_fake_botocore(tmp_path / "zipped", "zip")
    deps_zip = tmp_path / "glue-deps.zip"
    with zipfile.ZipFile(deps_zip, "w") as zf:
        for name in ("__init__.py", "session.py"):
            zf.write(tmp_path / "zipped" / "botocore" / name, f"botocore/{name}")
    _write_fake_botocore(tmp_path / "extracted", "folder")
    script = (
        "import sys\n"
        f"sys.path.remove({str(deps_zip)!r})\n"
        f"sys.path.insert(0, {str(tmp_path / 'extracted')!r})\n"
        "import botocore.session\n"
        "print(botocore.session.ORIGIN, botocore.session.Session().create_client('s3'))\n"
    )

    assert _run_glue_boot(tmp_path, script, str(deps_zip)) == "folder http://ministack:4566"


@pytest.mark.parametrize("call,expected", [
    ("create_client('s3')", "http://ministack:4566"),
    ("create_client('s3', endpoint_url='http://custom:9000')", "http://custom:9000"),
], ids=["default-endpoint", "caller-endpoint"])
def test_glue_boot_sets_the_endpoint_only_when_the_caller_does_not(tmp_path, call, expected):
    """botocore is not loaded before the script runs, and the patch keeps an endpoint_url that the caller sets."""
    _write_fake_botocore(tmp_path / "site", "site")
    script = (
        "import sys\n"
        "loaded_early = 'botocore' in sys.modules\n"
        "import botocore.session\n"
        f"print(loaded_early, botocore.session.Session().{call})\n"
    )

    assert _run_glue_boot(tmp_path, script, str(tmp_path / "site")) == f"False {expected}"


def test_glue_boot_patches_botocore_after_a_find_spec_probe_and_a_reload(tmp_path):
    """A find_spec check before the import does not use up the patch, and a reload is patched too."""
    _write_fake_botocore(tmp_path / "site", "site")
    script = (
        "import importlib\n"
        "import importlib.util\n"
        "importlib.util.find_spec('botocore.session')\n"
        "import botocore.session\n"
        "first = botocore.session.Session().create_client('s3')\n"
        "importlib.reload(botocore.session)\n"
        "print(first, botocore.session.Session().create_client('s3'))\n"
    )

    assert _run_glue_boot(tmp_path, script, str(tmp_path / "site")) == "http://ministack:4566 http://ministack:4566"


def test_glue_translate_loopback_conf_rewrites_only_gateway_loopbacks():
    from ministack.services.glue import _translate_loopback_conf

    host, port = "172.21.0.3", "4566"
    # Loopback hosts on the gateway port are rewritten to the resolved address.
    assert _translate_loopback_conf(
        "spark.sql.catalog.ms.uri=http://host.docker.internal:4566/iceberg",
        host, port,
    ) == "spark.sql.catalog.ms.uri=http://172.21.0.3:4566/iceberg"
    assert _translate_loopback_conf(
        "spark.hadoop.fs.s3a.endpoint=http://localhost:4566",
        host, port,
    ) == "spark.hadoop.fs.s3a.endpoint=http://172.21.0.3:4566"
    assert _translate_loopback_conf(
        "a=http://127.0.0.1:4566/x", host, port,
    ) == "a=http://172.21.0.3:4566/x"

    # An external catalog, a different port, and a host merely containing a
    # loopback name all pass through untouched.
    for untouched in (
        "spark.sql.catalog.ext.uri=https://polaris.example.com:8181/api",
        "a=http://localhost:8080/other",
        "a=http://localhost:45660/x",
        "a=http://notlocalhost:4566/x",
        "a=http://my.localhost.example:4566/x",
    ):
        assert _translate_loopback_conf(untouched, host, port) == untouched


def test_iceberg_rest_apply_updates_resolves_minus_one_sentinels():
    """Spark 3.5 commits `set-current-schema` / `set-default-spec` with -1,
    meaning "the one added earlier in this commit". Taking -1 literally leaves
    the table pointing at a schema id that does not exist."""
    from ministack.services.s3tables import _apply_iceberg_updates

    metadata = {"schemas": [{"schema-id": 0}], "partition-specs": [{"spec-id": 0}],
                "sort-orders": [{"order-id": 0}]}
    _apply_iceberg_updates(metadata, [
        {"action": "add-schema", "schema": {"schema-id": 3, "fields": [{"id": 7}]}},
        {"action": "set-current-schema", "schema-id": -1},
        {"action": "add-spec", "spec": {"spec-id": 2}},
        {"action": "set-default-spec", "spec-id": -1},
        {"action": "add-sort-order", "sort-order": {"order-id": 4}},
        {"action": "set-default-sort-order", "sort-order-id": -1},
    ])
    assert metadata["current-schema-id"] == 3
    assert metadata["default-spec-id"] == 2
    assert metadata["default-sort-order-id"] == 4
    assert metadata["last-column-id"] == 7
    # Explicit ids still pass through untouched.
    _apply_iceberg_updates(metadata, [{"action": "set-current-schema", "schema-id": 0}])
    assert metadata["current-schema-id"] == 0


def test_iceberg_rest_create_namespace_and_transaction_commit():
    """POST namespaces creates a Glue database; transactions/commit (DuckDB's
    atomic multi-table commit) applies each table change and 404s on a
    missing table instead of reporting success."""
    status, doc = _call_body(
        "POST", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces", {"namespace": ["txlake"]})
    assert status == 200
    assert doc["namespace"] == ["txlake"]
    assert "txlake" in _svc("glue")._databases

    status, _ = _call_body(
        "POST", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/txlake/tables",
        {"name": "events", "schema": {"type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": False, "type": "int"}]}})
    assert status == 200

    status, doc = _call_body(
        "POST", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/transactions/commit",
        {"table-changes": [{"identifier": {"namespace": ["txlake"], "name": "events"},
            "updates": [{"action": "add-snapshot", "snapshot": {
                "snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 1,
                "manifest-list": "s3://x/m.avro", "summary": {"operation": "append"}}}]}]})
    assert status == 200
    _, doc = _call_body("GET", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/namespaces/txlake/tables/events")
    assert doc["metadata"]["current-snapshot-id"] == 7
    # The commit advanced the metadata pointer and wrote the new version to S3.
    assert doc["metadata-location"].endswith("/v1.metadata.json")

    status, doc = _call_body(
        "POST", f"/iceberg/v1/{_GLUE_ICEBERG_PREFIX}/transactions/commit",
        {"table-changes": [{"identifier": {"namespace": ["txlake"], "name": "ghost"},
                            "updates": []}]})
    assert status == 404
    assert doc["error"]["type"] == "NoSuchTableException"


def test_glue_extract_python_error_finds_last_traceback():
    from ministack.services.glue import _extract_python_error

    logs = ("INFO spark stuff\nTraceback (most recent call last):\n  File x\nOldError: a\n"
            "INFO more\nTraceback (most recent call last):\n  File y\nValueError: real\n")
    out = _extract_python_error(logs)
    assert out.startswith("Traceback")
    assert "ValueError: real" in out and "OldError" not in out
    assert _extract_python_error("just INFO lines") == ""


# ---- Table optimizers: shapes, defaults and messages from real-AWS captures (eu-west-2, us-east-1) ----

_GLUE_SUFFIX = re.compile(r" \(Service: glue; Status Code: (\d+); Error Code: (\w+); Request ID: [0-9a-f-]{36}; Proxy: null\)$")


def _optimizer_tables(glue, s3, sort_fields=()):
    import uuid

    db = f"opt{uuid.uuid4().hex[:8]}"
    bucket = f"opt-wh-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="t/metadata/00000.metadata.json", Body=json.dumps({
        "format-version": 2, "default-sort-order-id": 1,
        "sort-orders": [{"order-id": 1, "fields": list(sort_fields)}]}).encode())
    glue.create_database(DatabaseInput={"Name": db})
    glue.create_table(DatabaseName=db, TableInput={
        "Name": "t", "TableType": "EXTERNAL_TABLE", "StorageDescriptor": {"Location": f"s3://{bucket}/t"},
        "Parameters": {"table_type": "ICEBERG", "metadata_location": f"s3://{bucket}/t/metadata/00000.metadata.json"}})
    glue.create_table(DatabaseName=db, TableInput={"Name": "plain", "TableType": "EXTERNAL_TABLE",
                                                   "StorageDescriptor": {"Location": f"s3://{bucket}/plain"}})
    glue.create_table(DatabaseName=db, TableInput={"Name": "nolocation", "TableType": "EXTERNAL_TABLE"})
    return db


def _optimizer_role(db, bucket_of_t):
    """A role with the access AWS requires of an optimizer role (Glue table access and its S3 location)."""
    import uuid

    from conftest import make_client

    iam = make_client("iam")
    name = f"opt-role-{uuid.uuid4().hex[:8]}"
    arn = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Principal": {"Service": "glue.amazonaws.com"}, "Action": "sts:AssumeRole"}]}))["Role"]["Arn"]
    iam.put_role_policy(RoleName=name, PolicyName="p", PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["glue:GetTable", "glue:UpdateTable"], "Resource": "*"},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket_of_t}"},
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
         "Resource": f"arn:aws:s3:::{bucket_of_t}/*"}]}))
    return {"roleArn": arn, "enabled": False}


def _optimizer_setup(glue, s3, **kwargs):
    db = _optimizer_tables(glue, s3, **kwargs)
    bucket = glue.get_table(DatabaseName=db, Name="t")["Table"]["StorageDescriptor"]["Location"].split("/")[2]
    return db, _optimizer_role(db, bucket)


def _optimizer_error(call):
    """(code, message without Glue's suffix, status inside the suffix)."""
    with pytest.raises(ClientError) as exc:
        call()
    err = exc.value.response["Error"]
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    match = _GLUE_SUFFIX.search(err["Message"])
    assert match and match.group(2) == err["Code"], err["Message"]
    return err["Code"], err["Message"][:match.start()], int(match.group(1))


def test_glue_table_optimizer_lifecycle_and_defaults(glue, s3):
    db, _ROLE = _optimizer_setup(glue, s3)
    ids = {"CatalogId": "000000000000", "DatabaseName": db, "TableName": "t"}
    assert "TableOptimizer" not in glue.create_table_optimizer(**ids, Type="compaction", TableOptimizerConfiguration=_ROLE)
    got = glue.get_table_optimizer(**ids, Type="compaction")
    assert {k: got[k] for k in ("CatalogId", "DatabaseName", "TableName")} == ids
    assert got["TableOptimizer"] == {"type": "compaction", "configurationSource": "table", "configuration": {
        **_ROLE, "compactionConfiguration": {"icebergConfiguration": {"strategy": "binpack"}}}}

    glue.create_table_optimizer(**ids, Type="orphan_file_deletion", TableOptimizerConfiguration=_ROLE)
    assert glue.get_table_optimizer(**ids, Type="orphan_file_deletion")["TableOptimizer"]["configuration"][
        "orphanFileDeletionConfiguration"] == {"icebergConfiguration": {"runRateInHours": 24}}

    glue.create_table_optimizer(**ids, Type="retention", TableOptimizerConfiguration={
        **_ROLE, "retentionConfiguration": {"icebergConfiguration": {"numberOfSnapshotsToRetain": 3}}})
    assert glue.get_table_optimizer(**ids, Type="retention")["TableOptimizer"]["configuration"][
        "retentionConfiguration"] == {"icebergConfiguration": {
            "numberOfSnapshotsToRetain": 3, "cleanExpiredFiles": True, "runRateInHours": 24}}
    # Update replaces the configuration (fields left out are dropped) and does not check the run rate.
    glue.update_table_optimizer(**ids, Type="retention", TableOptimizerConfiguration={
        **_ROLE, "retentionConfiguration": {"icebergConfiguration": {"runRateInHours": 1}}})
    assert glue.get_table_optimizer(**ids, Type="retention")["TableOptimizer"]["configuration"] == {
        **_ROLE, "retentionConfiguration": {"icebergConfiguration": {"cleanExpiredFiles": True, "runRateInHours": 1}}}

    assert glue.list_table_optimizer_runs(**ids, Type="compaction")["TableOptimizerRuns"] == []
    glue.delete_table_optimizer(**ids, Type="orphan_file_deletion")
    assert _optimizer_error(lambda: glue.get_table_optimizer(**ids, Type="orphan_file_deletion")) == (
        "EntityNotFoundException", "No optimizer of type orphan_file_deletion found for the table: t", 404)


def test_glue_table_optimizer_errors(glue, s3):
    db, _ROLE = _optimizer_setup(glue, s3)
    ids = {"CatalogId": "000000000000", "DatabaseName": db, "TableName": "t"}
    glue.create_table_optimizer(**ids, Type="compaction", TableOptimizerConfiguration=_ROLE)
    assert _optimizer_error(lambda: glue.create_table_optimizer(
        **ids, Type="compaction", TableOptimizerConfiguration=_ROLE)) == (
        "AlreadyExistsException", "An optimizer of type compaction already exists on table with name: t", 400)
    assert _optimizer_error(lambda: glue.update_table_optimizer(
        **ids, Type="retention", TableOptimizerConfiguration=_ROLE)) == (
        "EntityNotFoundException", "No optimizer of type retention found for the table: t", 404)
    assert _optimizer_error(lambda: glue.delete_table_optimizer(**ids, Type="orphan_file_deletion")) == (
        "EntityNotFoundException", "An optimizer of type orphan_file_deletion does not exist on table t", 404)
    assert _optimizer_error(lambda: glue.list_table_optimizer_runs(**ids, Type="retention")) == (
        "EntityNotFoundException", "No optimizer of type retention found for the table: t", 404)
    rate_message = "Request Validation Failed with error: Run rate for ICEBERG tables must be between 3 and 168 hours"
    for rate in (1, 200):
        assert _optimizer_error(lambda: glue.create_table_optimizer(**ids, Type="retention", TableOptimizerConfiguration={
            **_ROLE, "retentionConfiguration": {"icebergConfiguration": {"runRateInHours": rate}}})) == (
            "InvalidInputException", rate_message, 400)
    # The run rate is refused before an existing optimizer; the table's location before the run rate.
    assert _optimizer_error(lambda: glue.create_table_optimizer(**ids, Type="compaction", TableOptimizerConfiguration={
        **_ROLE, "retentionConfiguration": {"icebergConfiguration": {"runRateInHours": 1}}}))[1] == rate_message
    assert _optimizer_error(lambda: glue.create_table_optimizer(
        **{**ids, "TableName": "nolocation"}, Type="retention", TableOptimizerConfiguration={
            **_ROLE, "retentionConfiguration": {"icebergConfiguration": {"runRateInHours": 1}}})) == (
        "InvalidInputException", "Glue table storage warehouse location is null", 400)
    assert _optimizer_error(lambda: glue.create_table_optimizer(
        **{**ids, "TableName": "plain"}, Type="compaction", TableOptimizerConfiguration=_ROLE)) == (
        "InvalidInputException", "Glue table metadata filepath is null", 400)
    sort = {**_ROLE, "compactionConfiguration": {"icebergConfiguration": {"strategy": "sort"}}}
    no_sort_order = ("InvalidInputException", "Sort order is not present in metadata", 400)
    assert _optimizer_error(lambda: glue.update_table_optimizer(
        **ids, Type="compaction", TableOptimizerConfiguration=sort)) == no_sort_order
    glue.delete_table_optimizer(**ids, Type="compaction")
    assert _optimizer_error(lambda: glue.create_table_optimizer(
        **ids, Type="compaction", TableOptimizerConfiguration=sort)) == no_sort_order
    glue.create_table_optimizer(**ids, Type="compaction", TableOptimizerConfiguration=_ROLE)
    assert glue.get_table_optimizer(**ids, Type="compaction")["TableOptimizer"]["configuration"][
        "compactionConfiguration"] == {"icebergConfiguration": {"strategy": "binpack"}}

    batch = glue.batch_get_table_optimizer(Entries=[
        {"catalogId": "000000000000", "databaseName": db, "tableName": "t", "type": "compaction"},
        {"catalogId": "000000000000", "databaseName": db, "tableName": "t", "type": "retention"},
        {"catalogId": "000000000000", "databaseName": db, "tableName": "plain", "type": "compaction"}])
    assert [o["tableOptimizer"]["type"] for o in batch["TableOptimizers"]] == ["compaction"]
    assert [(f["tableName"], f["error"]) for f in batch["Failures"]] == [
        ("t", {"ErrorCode": "EntityNotFoundException",
               "ErrorMessage": "No optimizer of type retention found for the table: t"}),
        ("plain", {"ErrorCode": "InvalidInputException",
                   "ErrorMessage": "Request Validation Failed: Unsupported Table type"})]

    glue.delete_table(DatabaseName=db, Name="t")
    code, message, status = _optimizer_error(lambda: glue.get_table_optimizer(**ids, Type="compaction"))
    assert (code, status) == ("EntityNotFoundException", 404)
    assert re.fullmatch(r"Entity Not Found \(Service: AmazonDataCatalog; Status Code: 400; Error Code: "
                        r"EntityNotFoundException; Request ID: [0-9a-f-]{36}; Proxy: null\)", message)


def test_glue_table_optimizer_sort_strategy_with_a_sort_order(glue, s3):
    db, _ROLE = _optimizer_setup(glue, s3, sort_fields=[{"source-id": 1, "transform": "identity",
                                                         "direction": "asc", "null-order": "nulls-first"}])
    ids = {"CatalogId": "000000000000", "DatabaseName": db, "TableName": "t"}
    glue.create_table_optimizer(**ids, Type="compaction", TableOptimizerConfiguration={
        **_ROLE, "compactionConfiguration": {"icebergConfiguration": {"strategy": "sort"}}})
    assert glue.get_table_optimizer(**ids, Type="compaction")["TableOptimizer"]["configuration"][
        "compactionConfiguration"] == {"icebergConfiguration": {"strategy": "sort"}}


@pytest.mark.auth_contract
def test_glue_table_optimizer_role_needs_table_and_s3_access(auth_enabled, glue, s3):
    """Under AUTH=true the optimizer role must read the table (else AWS's role refusal) and reach its S3
    location (else "Access denied"), as captured on AWS; under AUTH=false any role is accepted."""
    import uuid

    from conftest import make_client

    iam = make_client("iam")
    db = _optimizer_tables(glue, s3)
    ids = {"CatalogId": "000000000000", "DatabaseName": db, "TableName": "t"}
    location = glue.get_table(DatabaseName=db, Name="t")["Table"]["StorageDescriptor"]["Location"]
    bucket = location.split("/")[2]
    trust = json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {
        "Service": "glue.amazonaws.com"}, "Action": "sts:AssumeRole"}]})
    table_arns = [f"arn:aws:glue:us-east-1:000000000000:table/{db}/t", f"arn:aws:glue:us-east-1:000000000000:database/{db}",
                  "arn:aws:glue:us-east-1:000000000000:catalog"]
    roles = {}
    for name, statements in (
            ("none", []),
            ("glue", [{"Effect": "Allow", "Action": ["glue:GetTable", "glue:UpdateTable"], "Resource": table_arns}]),
            ("full", [{"Effect": "Allow", "Action": ["glue:GetTable", "glue:UpdateTable"], "Resource": table_arns},
                      {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket}"},
                      {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                       "Resource": f"arn:aws:s3:::{bucket}/*"}])):
        role = f"opt-{name}-{uuid.uuid4().hex[:6]}"
        roles[name] = iam.create_role(RoleName=role, AssumeRolePolicyDocument=trust)["Role"]["Arn"]
        if statements:
            iam.put_role_policy(RoleName=role, PolicyName="p",
                                PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": statements}))

    def create(name):
        return glue.create_table_optimizer(**ids, Type="compaction",
                                           TableOptimizerConfiguration={"roleArn": roles[name], "enabled": False})

    if auth_enabled:
        assert _optimizer_error(lambda: create("none")) == (
            "AccessDeniedException", f"The provided IAM Role: {roles['none']} does not have the proper IAM "
            "permissions to call Glue APIs. Please update the role's IAM permissions to allow access to the table", 403)
        assert _optimizer_error(lambda: create("glue")) == ("AccessDeniedException", "Access denied", 403)
    else:
        create("none")
        glue.delete_table_optimizer(**ids, Type="compaction")
    create("full")


# ---------------------------------------------------------------------------
# BatchDeletePartition / GetPartitions filtering and paging
# ---------------------------------------------------------------------------


@pytest.fixture
def partition_db(glue):
    """A fresh database per test, dropped (with its tables) even when the test fails."""
    name = f"qa-part-{os.urandom(4).hex()}"
    yield name
    try:
        glue.delete_database(Name=name)
    except ClientError:
        pass


def _partitioned_table(glue, db, tbl, keys):
    try:
        glue.create_database(DatabaseInput={"Name": db})
    except glue.exceptions.AlreadyExistsException:
        pass
    glue.create_table(
        DatabaseName=db,
        TableInput={
            "Name": tbl,
            "StorageDescriptor": {"Columns": [], "Location": f"s3://b/{tbl}"},
            "PartitionKeys": [{"Name": k, "Type": t} for k, t in keys],
        },
    )


def _add_partitions(glue, db, tbl, value_lists):
    for i in range(0, len(value_lists), 100):
        resp = glue.batch_create_partition(
            DatabaseName=db,
            TableName=tbl,
            PartitionInputList=[{"Values": v} for v in value_lists[i:i + 100]],
        )
        assert resp["Errors"] == []


def test_glue_batch_delete_partition(glue, partition_db):
    db, tbl = partition_db, "qa-bdp-tbl"
    _partitioned_table(glue, db, tbl, [("dt", "string")])
    _add_partitions(glue, db, tbl, [["a"], ["b"], ["c"]])
    glue.update_column_statistics_for_partition(
        DatabaseName=db,
        TableName=tbl,
        PartitionValues=["a"],
        ColumnStatisticsList=[{
            "ColumnName": "x",
            "ColumnType": "bigint",
            "AnalyzedTime": time.time(),
            "StatisticsData": {"Type": "LONG", "LongColumnStatisticsData": {"NumberOfNulls": 0, "NumberOfDistinctValues": 1}},
        }],
    )

    resp = glue.batch_delete_partition(
        DatabaseName=db, TableName=tbl, PartitionsToDelete=[{"Values": ["a"]}, {"Values": ["b"]}, {"Values": ["zz"]}]
    )
    assert resp["Errors"] == [{
        "PartitionValues": ["zz"],
        "ErrorDetail": {"ErrorCode": "EntityNotFoundException", "ErrorMessage": "Partition not found"},
    }]
    remaining = glue.get_partitions(DatabaseName=db, TableName=tbl)["Partitions"]
    assert [p["Values"] for p in remaining] == [["c"]]
    # recreated partition must not inherit the deleted one's column statistics
    _add_partitions(glue, db, tbl, [["a"]])
    stats = glue.get_column_statistics_for_partition(
        DatabaseName=db, TableName=tbl, PartitionValues=["a"], ColumnNames=["x"]
    )
    assert stats["ColumnStatisticsList"] == []

    # the second copy of a duplicated entry is reported as not found
    resp = glue.batch_delete_partition(
        DatabaseName=db, TableName=tbl, PartitionsToDelete=[{"Values": ["c"]}, {"Values": ["c"]}]
    )
    assert [e["PartitionValues"] for e in resp["Errors"]] == [["c"]]

    with pytest.raises(ClientError) as exc:
        glue.batch_delete_partition(
            DatabaseName=db, TableName=tbl, PartitionsToDelete=[{"Values": [str(i)]} for i in range(26)]
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"].startswith(
        "1 validation error detected: Value '[PartitionValueList(values=[0]), PartitionValueList(values=[1]), "
    )
    assert exc.value.response["Error"]["Message"].endswith(
        "PartitionValueList(values=[25])]' at 'partitionsToDelete' failed to satisfy constraint: "
        "Member must have length less than or equal to 25"
    )

    with pytest.raises(ClientError) as exc:
        glue.batch_delete_partition(DatabaseName=db, TableName="no-such-tbl", PartitionsToDelete=[{"Values": ["c"]}])
    assert exc.value.response["Error"]["Code"] == "EntityNotFoundException"
    assert exc.value.response["Error"]["Message"] == "Table no-such-tbl not found."
    with pytest.raises(ClientError) as exc:
        glue.batch_delete_partition(DatabaseName="no-such-db", TableName=tbl, PartitionsToDelete=[{"Values": ["c"]}])
    assert exc.value.response["Error"]["Message"] == "Database no-such-db not found."



def test_glue_get_partitions_expression(glue, partition_db):
    db, tbl = partition_db, "qa-gpe-tbl"
    _partitioned_table(glue, db, tbl, [("tenant", "string"), ("region", "string"), ("dt", "string"),
                                       ("kind", "string"), ("shard", "string")])
    rows = [
        ["t1", "us", "2024-01-01", "users", "0"],
        ["t1", "us", "2024-01-02", "groups", "1"],
        ["t1", "eu", "2024-01-03", "users", "2"],
        ["t2", "us", "2024-02-01", "users", "0"],
        ["t2", "eu", "2024-02-15", "roles", "1"],
        ["t3", "ap", "2024-03-01", "users", "2"],
    ]
    _add_partitions(glue, db, tbl, rows)

    def matching(expr):
        parts = glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)["Partitions"]
        return sorted(rows.index(p["Values"]) for p in parts)

    assert matching("tenant = 't1'") == [0, 1, 2]
    assert matching("tenant <> 't1'") == [3, 4, 5]
    assert matching("tenant != 't1'") == [3, 4, 5]
    assert matching("dt < '2024-01-03'") == [0, 1]
    assert matching("dt <= '2024-01-03'") == [0, 1, 2]
    assert matching("dt > '2024-02-01'") == [4, 5]
    assert matching("dt >= '2024-02-01'") == [3, 4, 5]
    assert matching("kind IN ('roles', 'groups')") == [1, 4]
    assert matching("dt BETWEEN '2024-01-02' AND '2024-02-01'") == [1, 2, 3]
    assert matching("dt LIKE '2024-01-%'") == [0, 1, 2]
    assert matching("dt LIKE '2024-0_-01'") == [0, 3, 5]
    assert matching("region = 'us' OR region = 'ap'") == [0, 1, 3, 5]
    assert matching("NOT tenant = 't1'") == [3, 4, 5]
    assert matching("NOT (tenant = 't1')") == [3, 4, 5]
    assert matching("kind NOT IN ('users')") == [1, 4]
    assert matching("dt NOT BETWEEN '2024-01-02' AND '2024-02-01'") == [0, 4, 5]
    assert matching("(tenant = 't1' OR tenant = 't2') AND (region = 'eu')") == [2, 4]
    assert matching("tenant = 't1' AND region = 'us' AND dt = '2024-01-02' AND kind = 'groups' AND shard = '1'") == [1]
    assert matching("shard = 2") == [2, 5]
    assert matching("shard > 1") == [2, 5]
    assert matching("tenant = 't1' and region = 'us'") == [0, 1]
    assert matching("TENANT = 't1'") == [0, 1, 2]
    assert matching("`tenant` = 't1'") == [0, 1, 2]
    assert matching("tenant = 't''1'") == []
    assert matching("tenant IS NULL") == []
    assert matching("tenant IS NOT NULL") == [0, 1, 2, 3, 4, 5]
    assert matching("tenant = 't1' tenant") == [0, 1, 2]
    # shapes Trino's GlueExpressionUtil.buildGlueExpression emits
    assert matching("((tenant in ('t1', 't3'))) AND ((dt >= '2024-01-02' AND dt < '2024-03-01'))") == [1, 2]
    assert matching("((region = 'us') OR (region = '__HIVE_DEFAULT_PARTITION__'))") == [0, 1, 3]
    assert matching("(kind <> '__HIVE_DEFAULT_PARTITION__')") == [0, 1, 2, 3, 4, 5]



def test_glue_get_partitions_expression_numeric_keys(glue, partition_db):
    db, tbl = partition_db, "qa-gpn-tbl"
    _partitioned_table(glue, db, tbl, [("year", "int"), ("id", "bigint")])
    _add_partitions(glue, db, tbl, [["9", "100"], ["10", "20"], ["2024", "3"]])

    def years(expr):
        parts = glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)["Partitions"]
        return sorted(int(p["Values"][0]) for p in parts)

    # numeric comparison, not lexical ("9" > "10" as strings)
    assert years("year > 9") == [10, 2024]
    assert years("id < 50") == [10, 2024]
    assert years("((year >= 10 AND year <= 2024))") == [10, 2024]
    assert years("(year in (9, 2024))") == [9, 2024]
    assert years("year > '9'") == [10, 2024]
    assert years("year BETWEEN 9 AND 10") == [9, 10]
    for expr, shown in [("year = 'abc'", "abc"), ("year = 9.5", "9.5"),
                        ("year <> '__HIVE_DEFAULT_PARTITION__'", "__HIVE_D")]:
        with pytest.raises(ClientError) as exc:
            glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)
        assert exc.value.response["Error"] == {
            "Code": "InvalidInputException",
            "Message": "com.amazonaws.daylight.core.exceptions.InvalidPartitionValueException: "
                       f'For input string: "{shown}" is not an integer.',
        }
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName=db, TableName=tbl, Expression="year LIKE '20%'")
    assert exc.value.response["Error"]["Message"] == "Invalid partition expression!"



def test_glue_get_partitions_bad_expression(glue, partition_db):
    db, tbl = partition_db, "qa-gpb-tbl"
    _partitioned_table(glue, db, tbl, [("tenant", "string")])
    for expr in ["tenant = ", "tenant = 't1' AND", "(tenant = 't1'", "nosuchcol = 'x'", "tenant === 't1'",
                 "tenant IN ()", "garbage", "tenant", "'t1' = tenant", "\"tenant\" = 't1'", "tenant = \"t1\"",
                 "tenant NOT LIKE 't%'"]:
        with pytest.raises(ClientError) as exc:
            glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)
        assert exc.value.response["Error"] == {
            "Code": "InvalidInputException", "Message": "Invalid partition expression!"
        }, expr
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName=db, TableName="no-such-tbl", Expression="tenant = 't1'")
    assert exc.value.response["Error"] == {"Code": "EntityNotFoundException", "Message": "Table no-such-tbl not found."}


def test_glue_get_partitions_paging_and_segments(glue, partition_db):
    db, tbl = partition_db, "qa-gpp-tbl"
    _partitioned_table(glue, db, tbl, [("n", "string")])
    _add_partitions(glue, db, tbl, [[f"{i:03d}"] for i in range(250)])

    pages, token = [], None
    while True:
        kwargs = {"NextToken": token} if token else {}
        resp = glue.get_partitions(DatabaseName=db, TableName=tbl, MaxResults=100, **kwargs)
        pages.append([p["Values"][0] for p in resp["Partitions"]])
        token = resp.get("NextToken")
        if not token:
            break
    # a NextToken comes back with every non-empty page, so the last page is empty
    assert [len(p) for p in pages] == [100, 100, 50, 0]
    assert sorted(v for p in pages for v in p) == [f"{i:03d}" for i in range(250)]

    paginator = glue.get_paginator("get_partitions")
    segments = [
        [p["Values"][0] for page in paginator.paginate(
            DatabaseName=db, TableName=tbl, Segment={"SegmentNumber": s, "TotalSegments": 3},
            PaginationConfig={"PageSize": 40},
        ) for p in page["Partitions"]]
        for s in range(3)
    ]
    assert sorted(v for s in segments for v in s) == [f"{i:03d}" for i in range(250)]
    assert all(segments)

    def error(**kwargs):
        with pytest.raises(ClientError) as exc:
            glue.get_partitions(DatabaseName=db, TableName=tbl, **kwargs)
        return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

    assert error(Segment={"SegmentNumber": 3, "TotalSegments": 3}) == (
        "InvalidInputException", "Segment number should be less than total segments.")
    assert error(Segment={"SegmentNumber": 0, "TotalSegments": 11}) == (
        "ValidationException", "1 validation error detected: Value '11' at 'segment.totalSegments' failed to "
        "satisfy constraint: Member must have value less than or equal to 10")
    assert error(MaxResults=2000) == (
        "ValidationException", "1 validation error detected: Value '2000' at 'maxResults' failed to satisfy "
        "constraint: Member must have value less than or equal to 1000")
    assert error(NextToken="garbage") == ("InvalidInputException", "Invalid token value")



def test_glue_get_partitions_expression_parsing_quirks(glue, partition_db):
    db, tbl = partition_db, "qa-gpq-tbl"
    _partitioned_table(glue, db, tbl, [("tenant", "string"), ("shard", "string")])
    rows = [["t1", "0"], ["T1", "1"], ["t2", "2"], ["a.b", "10"], ["a%b", "9"], ["t1x", "20"], ["a\\b", "10.0"]]
    _add_partitions(glue, db, tbl, rows)

    def matching(expr):
        parts = glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)["Partitions"]
        return sorted(rows.index(p["Values"]) for p in parts)

    assert matching("") == list(range(len(rows)))
    assert matching("tenant = 'T1'") == [1]
    # LIKE ignores case, = does not
    assert matching("tenant LIKE 't%'") == [0, 1, 2, 5]
    assert matching("tenant LIKE 'a.b'") == [3]
    assert matching("tenant LIKE 'a_b'") == [3, 4, 6]
    # backslash is not an escape character
    assert matching("tenant LIKE 'a\\%b'") == [6]
    assert matching("tenant = 'a\\b'") == [6]
    # numbers compared with a string key compare as text
    assert matching("shard < 10") == [0, 1]
    assert matching("shard BETWEEN 1 AND 9") == [1, 2, 3, 4, 5, 6]
    assert matching("shard = +1") == [1]
    assert matching("shard = 10.0") == [6]
    assert matching("shard = 1e1") == []
    assert matching("tenant = -1") == []
    # redundant parentheses around a column or value
    assert matching("(tenant) = 't1'") == [0]
    assert matching("((tenant)) = (('t1'))") == [0]
    assert matching("(((tenant = 't1')))") == [0]
    # anything after a complete expression is ignored
    for tail in [" )", " 'x'", " = 'x'", ";", " foo bar", " ORDER BY tenant", " LIMIT 1", " && shard = '0'", " xor 1"]:
        assert matching("tenant = 't1'" + tail) == [0], tail
    assert matching("tenant LIKE 'a%b' ESCAPE '\\'") == [3, 4, 6]
    for expr in [" ", "NOT NOT tenant = 't1'", "tenant = 't1' || shard = '0'", "tenant = 'x' || 'y'",
                 "shard = 1 + 0", "tenant <=> 't1'", "tenant == 't1'", "TRUE", "1 = 1", "tenant = shard",
                 "tenant IN ('t1',)", "tenant = NULL", "tenant IS NOT 't1'", "tenant = 't1' AND tenant",
                 "tenant = 't1' OR", "shard = 99999999999999999999"]:
        with pytest.raises(ClientError) as exc:
            glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)
        assert exc.value.response["Error"] == {
            "Code": "InvalidInputException", "Message": "Invalid partition expression!"
        }, expr



def test_glue_get_partitions_expression_key_types(glue, partition_db):
    db = partition_db
    prefix = "com.amazonaws.daylight.core.exceptions.InvalidPartitionValueException: "
    cases = {
        "int": (["9", "10", "2024"], {
            "k > 9": ["10", "2024"], "k = 300": [], "k = '+10'": ["10"], "k = +10": ["10"],
            "k = 'abc'": prefix + 'For input string: "abc" is not an integer.',
            "k = 9.5": prefix + 'For input string: "9.5" is not an integer.',
            "k = 1e1": prefix + 'For input string: "1e1" is not an integer.',
            "k LIKE '1%'": "Invalid partition expression!",
        }),
        "tinyint": (["1", "100"], {
            "k > 9": ["100"],
            "k = 'abcdefghijk'": prefix + 'For input string: "ab" is not an integer.',
        }),
        "bigint": (["1", "100"], {
            "k = 99999999999999999999": "Invalid partition expression!",
            "k <> '__HIVE_DEFAULT_PARTITION__'": prefix + 'For input string: "__HIVE_D" is not an integer.',
        }),
        "decimal(10,2)": (["1.50", "10.00"], {
            "k > 2": ["10.00"], "k = 1.5": ["1.50"], "k = '1.5'": ["1.50"],
            "k = 'abc'": prefix + "abc is not a decimal.",
        }),
        "date": (["2024-01-02", "2024-02-01"], {
            "k > '2024-01-15'": ["2024-02-01"], "k = '2024-1-2'": ["2024-01-02"],
            "k = 'abc'": prefix + "abc is not a date.", "k > 5": prefix + "5 is not a date.",
            "k LIKE '2024%'": "Invalid partition expression!",
        }),
        "timestamp": (["2024-01-02 03:04:05", "2024-02-01 00:00:00"], {
            "k > '2024-01-15 00:00:00'": ["2024-02-01 00:00:00"],
            "k > '2024-01-15'": prefix + "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff] "
                                         "2024-01-15 is not a timestamp.",
        }),
        "varchar(10)": (["ab", "cd"], {"k > 'b'": ["cd"], "k LIKE 'A%'": ["ab"]}),
        # an unsupported key type makes every expression on the table invalid
        "double": (["2.5", "10"], {"k > 3": "Invalid partition expression!"}),
        "boolean": (["true", "false"], {"k = 'true'": "Invalid partition expression!"}),
    }
    for i, (key_type, (values, expectations)) in enumerate(cases.items()):
        tbl = f"t{i}"
        _partitioned_table(glue, db, tbl, [("k", key_type)])
        _add_partitions(glue, db, tbl, [[v] for v in values])
        for expr, expected in expectations.items():
            if isinstance(expected, list):
                parts = glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)["Partitions"]
                assert sorted(p["Values"][0] for p in parts) == expected, (key_type, expr)
            else:
                with pytest.raises(ClientError) as exc:
                    glue.get_partitions(DatabaseName=db, TableName=tbl, Expression=expr)
                assert exc.value.response["Error"] == {"Code": "InvalidInputException", "Message": expected}, (
                    key_type, expr)
        glue.delete_table(DatabaseName=db, Name=tbl)

    _partitioned_table(glue, db, "mixed", [("a", "string"), ("b", "boolean")])
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName=db, TableName="mixed", Expression="a = 'x'")
    assert exc.value.response["Error"]["Message"] == "Invalid partition expression!"


def test_glue_get_partitions_scan_window_and_tokens(glue, partition_db):
    db, tbl, other = partition_db, "qa-gpw-tbl", "qa-gpw-other"
    _partitioned_table(glue, db, tbl, [("n", "string")])
    _partitioned_table(glue, db, other, [("n", "string")])
    _add_partitions(glue, db, tbl, [[f"{i:03d}"] for i in range(600)])

    def page_sizes(**kwargs):
        sizes, token = [], None
        while True:
            resp = glue.get_partitions(DatabaseName=db, TableName=tbl, **kwargs, **({"NextToken": token} if token else {}))
            sizes.append(len(resp["Partitions"]))
            token = resp.get("NextToken")
            if not token:
                return sizes

    # MaxResults bounds the partitions scanned, not the matches; 500 is the default
    assert page_sizes() == [500, 100, 0]
    assert page_sizes(Expression="n < '125'", MaxResults=100) == [100, 25, 0, 0, 0, 0, 0]
    assert page_sizes(Expression="n = '250'", MaxResults=200) == [0, 1, 0, 0]

    # segments are contiguous slices of the full order
    full = [p["Values"][0] for p in glue.get_partitions(DatabaseName=db, TableName=tbl, MaxResults=1000)["Partitions"]]
    segments = []
    for s in range(3):
        resp = glue.get_partitions(DatabaseName=db, TableName=tbl, Segment={"SegmentNumber": s, "TotalSegments": 3},
                                   MaxResults=1000)
        segments += [p["Values"][0] for p in resp["Partitions"]]
    assert segments == full

    token = glue.get_partitions(DatabaseName=db, TableName=tbl, MaxResults=100)["NextToken"]
    assert len(glue.get_partitions(DatabaseName=db, TableName=tbl, MaxResults=7, NextToken=token)["Partitions"]) == 7
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName=db, TableName=other, NextToken=token)
    assert exc.value.response["Error"] == {"Code": "InvalidInputException", "Message": "NextToken key is not valid"}

    # error precedence: segment, then database/table, then expression, then token
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName=db, TableName="nope", Segment={"SegmentNumber": 5, "TotalSegments": 3})
    assert exc.value.response["Error"]["Message"] == "Segment number should be less than total segments."
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName="qa-gpw-nope", TableName=tbl, Expression="garbage")
    assert exc.value.response["Error"] == {"Code": "EntityNotFoundException", "Message": "Database qa-gpw-nope not found."}
    with pytest.raises(ClientError) as exc:
        glue.get_partitions(DatabaseName=db, TableName=tbl, Expression="garbage", NextToken="x")
    assert exc.value.response["Error"]["Message"] == "Invalid partition expression!"



def test_glue_get_partitions_exclude_column_schema(glue, partition_db):
    db, tbl = partition_db, "qa-gpx-tbl"
    _partitioned_table(glue, db, tbl, [("n", "string")])
    glue.create_partition(DatabaseName=db, TableName=tbl, PartitionInput={
        "Values": ["a"], "StorageDescriptor": {"Columns": [{"Name": "c", "Type": "string"}], "Location": "s3://b/a"}})
    full = glue.get_partitions(DatabaseName=db, TableName=tbl)["Partitions"][0]
    assert full["StorageDescriptor"]["Columns"] == [{"Name": "c", "Type": "string"}]
    lean = glue.get_partitions(DatabaseName=db, TableName=tbl, ExcludeColumnSchema=True)["Partitions"][0]
    assert lean["StorageDescriptor"] == {**full["StorageDescriptor"], "Columns": []}


def test_glue_delete_partition_errors(glue, partition_db):
    db, tbl = partition_db, "qa-dpe-tbl"
    _partitioned_table(glue, db, tbl, [("n", "string")])
    _add_partitions(glue, db, tbl, [["a"]])

    def error(**kwargs):
        with pytest.raises(ClientError) as exc:
            glue.delete_partition(**{"DatabaseName": db, "TableName": tbl, "PartitionValues": ["a"], **kwargs})
        return exc.value.response["Error"]

    assert error(PartitionValues=["zz"]) == {"Code": "EntityNotFoundException", "Message": "Partition not found"}
    assert error(TableName="nope") == {"Code": "EntityNotFoundException", "Message": "Table nope not found."}
    assert error(DatabaseName="qa-dpe-nope") == {
        "Code": "EntityNotFoundException", "Message": "Database qa-dpe-nope not found."}
    glue.delete_partition(DatabaseName=db, TableName=tbl, PartitionValues=["a"])
    assert error() == {"Code": "EntityNotFoundException", "Message": "Partition not found"}


def test_glue_get_partitions_java_timestamp_and_limits(glue, partition_db):
    db, tbl = partition_db, "qa-gpj-tbl"
    prefix = "com.amazonaws.daylight.core.exceptions.InvalidPartitionValueException: "
    _partitioned_table(glue, db, tbl, [("k", "timestamp")])
    _add_partitions(glue, db, tbl, [["2024-01-15 01:02:03"]])

    unchecked = boto3.client("glue", endpoint_url=glue.meta.endpoint_url, region_name="us-east-1",
                             aws_access_key_id="test", aws_secret_access_key="test",
                             config=Config(parameter_validation=False))

    def call(**kwargs):
        try:
            return [p["Values"][0] for p in unchecked.get_partitions(DatabaseName=db, TableName=tbl, **kwargs)["Partitions"]]
        except ClientError as e:
            return e.response["Error"]

    hit = ["2024-01-15 01:02:03"]
    assert call(Expression="k = ' 2024-01-15 01:02:03 '") == hit
    assert call(Expression="k = '2024-01-15 1:2:3'") == hit
    assert call(Expression="k = '2024-01-15 001:002:003'") == hit
    assert call(Expression="k = '2024-01-14 25:02:03'") == hit
    assert call(Expression="k = '2024-01-15 01:02:03.5'") == []
    assert call(Expression="k = '2024-01-15 aa:02:03'") == {"Code": "InvalidInputException", "Message":
        prefix + 'Error at index 0 in: "aa" 2024-01-15 aa:02:03 is not a timestamp.'}
    assert call(Expression="k = '2024-01-15 01:02:03.1234567891'") == {"Code": "InvalidInputException", "Message":
        prefix + "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff] 2024-01-15 01:02:03.1234567891 is not a timestamp."}

    # Captured: 148 nested parentheses parse, 149 time out; NOT ( nesting and flat groups don't count.
    nested = lambda d, opener="(": opener * d + "k = '2024-01-15 01:02:03'" + ")" * d  # noqa: E731
    assert call(Expression=nested(148)) == hit
    assert call(Expression=nested(149)) == {"Code": "OperationTimeoutException", "Message": "Operation timed out"}
    assert call(Expression=nested(300, "NOT (")) == hit
    assert call(Expression=" OR ".join(["(k = '2024-01-15 01:02:03')"] * 60)) == hit
    assert call(MaxResults=0) == {"Code": "InvalidInputException", "Message": "MaxItems has to be a positive number"}
    assert call(Segment={"SegmentNumber": -1, "TotalSegments": 2}) == {
        "Code": "InvalidInputException", "Message": "Segment number should be a non-negative integer."}


def test_glue_column_statistics_for_partition_missing_and_int_time(glue, partition_db):
    db, tbl = partition_db, "qa-csi-tbl"
    _partitioned_table(glue, db, tbl, [("dt", "string")])
    _add_partitions(glue, db, tbl, [["a"]])
    glue.update_column_statistics_for_partition(
        DatabaseName=db, TableName=tbl, PartitionValues=["a"],
        ColumnStatisticsList=[{
            "ColumnName": "x", "ColumnType": "bigint", "AnalyzedTime": 1700000000.75,
            "StatisticsData": {"Type": "LONG", "LongColumnStatisticsData": {"NumberOfNulls": 0, "NumberOfDistinctValues": 1}},
        }],
    )
    raw = boto3.client("glue", endpoint_url=glue.meta.endpoint_url, region_name="us-east-1",
                       aws_access_key_id="test", aws_secret_access_key="test")
    raw.meta.events.register("after-call.glue.GetColumnStatisticsForPartition",
                             lambda http_response, parsed, **_: parsed.update(body=json.loads(http_response.content)))
    resp = raw.get_column_statistics_for_partition(DatabaseName=db, TableName=tbl, PartitionValues=["a"],
                                                   ColumnNames=["x", "y"])
    assert resp["body"]["ColumnStatisticsList"][0]["AnalyzedTime"] == 1700000000
    assert resp["body"]["Errors"] == [{"ColumnName": "y", "Error": {
        "ErrorCode": "EntityNotFoundException", "ErrorMessage": "Statistics do not exist for this column"}}]


def _raw_glue_body(client, op):
    holder = {}
    client.meta.events.register(f"after-call.glue.{op}",
                                lambda http_response, **_: holder.update(body=json.loads(http_response.content)))
    return holder


def _catalog_error(fn, **kwargs):
    with pytest.raises(ClientError) as exc:
        fn(**kwargs)
    err = exc.value.response
    return err["ResponseMetadata"]["HTTPStatusCode"], err["Error"]["Code"], err["Error"]["Message"]


def _s3tables_catalog_input(region, acct, **extra):
    return {
        "FederatedCatalog": {"Identifier": f"arn:aws:s3tables:{region}:{acct}:bucket/*", "ConnectionName": "aws:s3tables"},
        "CreateDatabaseDefaultPermissions": [],
        "CreateTableDefaultPermissions": [],
        **extra,
    }


def test_glue_default_catalog_shape_and_listing():
    region = "ap-southeast-3"
    glue = _glue_client(region)
    acct = glue.get_catalog(CatalogId="000000000000")["Catalog"]["CatalogId"]
    raw = _raw_glue_body(glue, "GetCatalog")
    glue.get_catalog(CatalogId=acct)
    assert raw["body"] == {"Catalog": {
        "CatalogId": acct, "CatalogIdentifier": acct, "CatalogProperties": {}, "CatalogType": "NATIVE",
        "CreateDatabaseDefaultPermissions": [], "CreateTableDefaultPermissions": [],
        "Description": "This is the Default Catalog.", "Name": acct,
        "ResourceArn": f"arn:aws:glue:{region}:{acct}:catalog"}}
    assert glue.get_catalogs()["CatalogList"] == []
    assert glue.get_catalogs(Recursive=True, IncludeRoot=True, HasDatabases=True)["CatalogList"] == []
    assert glue.get_catalogs(MaxResults=1)["CatalogList"] == []
    assert _catalog_error(glue.get_catalogs, NextToken="bogus") == (400, "InvalidInputException", "Invalid token value")
    assert _catalog_error(glue.get_catalogs, ParentCatalogId="nope") == (
        400, "EntityNotFoundException", "Catalog not found.")
    for fn in (glue.get_catalog, glue.delete_catalog):
        for cid in ("nope", f"{acct}:nope"):
            assert _catalog_error(fn, CatalogId=cid) == (400, "EntityNotFoundException", "Catalog not found.")
    assert _catalog_error(glue.update_catalog, CatalogId="nope", CatalogInput={"Description": "x"}) == (
        400, "EntityNotFoundException", "Catalog not found.")


def test_glue_create_catalog_validation(glue):
    acct = glue.get_catalog(CatalogId="000000000000")["Catalog"]["CatalogId"]
    good = _s3tables_catalog_input("us-east-1", acct)
    raw = boto3.client("glue", endpoint_url=glue.meta.endpoint_url, region_name="us-east-1",
                       aws_access_key_id="test", aws_secret_access_key="test",
                       config=Config(parameter_validation=False))
    invalid = lambda name, inp=good: _catalog_error(raw.create_catalog, Name=name, CatalogInput=inp)  # noqa: E731
    charset = "Only lowercase letters, numbers, underscores and hyphens are allowed for catalog name"
    assert invalid("") == (400, "InvalidInputException", "Catalog name cannot be equal to null or empty")
    assert invalid("a" * 65) == (400, "InvalidInputException", "Catalog name cannot exceed the length of 64")
    assert invalid("a/b") == (400, "InvalidInputException", "Catalog name must not have forward slash")
    assert invalid("a.b") == (400, "InvalidInputException", charset)
    assert invalid("aws:x") == (400, "InvalidInputException", charset)
    assert invalid("qa-native", {"Description": "x"}) == (
        400, "InvalidInputException", "Create glue native catalog is not supported.")
    fed = {"FederatedCatalog": good["FederatedCatalog"]}
    assert invalid("qa-fed", fed) == (
        400, "InvalidInputException", "CatalogInput.createDatabaseDefaultPermissions must be empty list")
    assert invalid("qa-fed", {**fed, "CreateDatabaseDefaultPermissions": []}) == (
        400, "InvalidInputException", "CatalogInput.createTableDefaultPermissions must be empty list")
    assert invalid("qa-link", {"TargetRedshiftCatalog": {"CatalogArn": f"arn:aws:glue:us-east-1:{acct}:catalog/nope"}}) == (
        400, "InvalidInputException", "Can only create a link container pointing to a child catalog.")
    with pytest.raises(ClientError):
        glue.get_catalog(CatalogId="qa-fed")


def test_glue_federated_catalog_lifecycle(glue):
    region = "us-east-1"
    acct = glue.get_catalog(CatalogId="000000000000")["Catalog"]["CatalogId"]
    name = "s3tablescatalog"
    glue.delete_catalog(CatalogId=name) if name in [
        c["Name"] for c in glue.get_catalogs()["CatalogList"]] else None
    inp = _s3tables_catalog_input(region, acct, AllowFullTableExternalDataAccess="True")
    resp = glue.create_catalog(Name=name, CatalogInput=inp, Tags={"k": "v"})
    assert set(resp) == {"ResponseMetadata"}
    assert _catalog_error(glue.create_catalog, Name=name, CatalogInput=inp) == (
        400, "AlreadyExistsException", "Catalog already exists.")
    raw = _raw_glue_body(glue, "GetCatalog")
    glue.get_catalog(CatalogId=name)
    cat = raw["body"]["Catalog"]
    assert re.fullmatch(r"[0-9a-f]{32}", cat.pop("CatalogIdentifier"))
    assert isinstance(cat["CreateTime"], int)
    cat.pop("CreateTime")
    assert cat == {
        "AllowFullTableExternalDataAccess": "True", "CatalogId": f"{acct}:{name}", "CatalogProperties": {},
        "CatalogType": "FEDERATED", "CreateDatabaseDefaultPermissions": [], "CreateTableDefaultPermissions": [],
        "FederatedCatalog": {"ConnectionName": "aws:s3tables", "ConnectionType": "aws:s3tables",
                             "Identifier": f"arn:aws:s3tables:{region}:{acct}:bucket/*"},
        "Name": name, "ResourceArn": f"arn:aws:glue:{region}:{acct}:catalog/{name}"}
    glue.get_catalog(CatalogId=f"{acct}:{name}")
    assert raw["body"]["Catalog"]["Name"] == name
    identifier = raw["body"]["Catalog"]["CatalogIdentifier"]
    assert _catalog_error(glue.get_catalog, CatalogId=identifier) == (
        400, "EntityNotFoundException", "Catalog not found.")
    assert glue.get_tags(ResourceArn=f"arn:aws:glue:{region}:{acct}:catalog/{name}")["Tags"] == {"k": "v"}

    for kwargs in ({}, {"Recursive": True}, {"HasDatabases": True}, {"ParentCatalogId": acct}):
        assert name in [c["Name"] for c in glue.get_catalogs(**kwargs)["CatalogList"]], kwargs
    root_only = glue.get_catalogs(IncludeRoot=True)["CatalogList"]
    assert [c["Name"] for c in root_only] == [acct]
    assert glue.get_catalogs(ParentCatalogId=name)["CatalogList"] == []

    link = "qa-link-" + os.urandom(4).hex()
    glue.create_catalog(Name=link, CatalogInput={
        "TargetRedshiftCatalog": {"CatalogArn": f"arn:aws:glue:{region}:{acct}:catalog/{name}"}})
    page = glue.get_catalogs(MaxResults=1)
    assert len(page["CatalogList"]) == 1 and page["NextToken"]
    rest = glue.get_catalogs(NextToken=page["NextToken"])
    assert {c["Name"] for c in page["CatalogList"] + rest["CatalogList"]} >= {name, link}
    glue.delete_catalog(CatalogId=link)

    assert _catalog_error(glue.update_catalog, CatalogId=name, CatalogInput={"Description": "d"}) == (
        400, "InvalidInputException", "Update on FederateCatalog is not allowed.")
    other = {**inp, "FederatedCatalog": {**inp["FederatedCatalog"], "Identifier": "arn:aws:s3tables:x"}}
    assert _catalog_error(glue.update_catalog, CatalogId=name, CatalogInput=other) == (
        400, "InvalidInputException", "Update on FederateCatalog is not allowed.")
    glue.get_catalog(CatalogId=name)
    assert "Description" not in raw["body"]["Catalog"] and "UpdateTime" not in raw["body"]["Catalog"]
    assert set(glue.update_catalog(CatalogId=name, CatalogInput={**inp, "Description": "d"})) == {"ResponseMetadata"}
    glue.get_catalog(CatalogId=name)
    assert raw["body"]["Catalog"]["Description"] == "d"
    assert isinstance(raw["body"]["Catalog"]["UpdateTime"], int)

    assert set(glue.delete_catalog(CatalogId=name)) == {"ResponseMetadata"}
    for fn in (glue.get_catalog, glue.delete_catalog):
        assert _catalog_error(fn, CatalogId=name) == (400, "EntityNotFoundException", "Catalog not found.")
