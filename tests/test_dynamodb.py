import contextlib
import io
import json
import os
import time
import uuid as _uuid_mod
import zipfile

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

_ENDPOINT = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")


def _ddb_client(region_name: str):
    return boto3.client(
        "dynamodb",
        endpoint_url=_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region_name,
        config=Config(region_name=region_name, retries={"mode": "standard"}),
    )


def _ddb_streams_client(region_name: str):
    return boto3.client(
        "dynamodbstreams",
        endpoint_url=_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region_name,
        config=Config(region_name=region_name, retries={"mode": "standard"}),
    )


def _create_table(client, name: str, *, stream_enabled: bool = False):
    try:
        client.delete_table(TableName=name)
    except Exception:
        pass
    kwargs = {
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
    }
    if stream_enabled:
        kwargs["StreamSpecification"] = {
            "StreamEnabled": True,
            "StreamViewType": "NEW_AND_OLD_IMAGES",
        }
    return client.create_table(**kwargs)


def _make_zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"

def test_dynamodb_basic(ddb):
    try:
        ddb.delete_table(TableName="TestTable1")
    except Exception:
        pass
    ddb.create_table(
        TableName="TestTable1",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="TestTable1", Item={"pk": {"S": "key1"}, "data": {"S": "value1"}})
    resp = ddb.get_item(TableName="TestTable1", Key={"pk": {"S": "key1"}})
    assert resp["Item"]["data"]["S"] == "value1"
    ddb.delete_item(TableName="TestTable1", Key={"pk": {"S": "key1"}})
    resp = ddb.get_item(TableName="TestTable1", Key={"pk": {"S": "key1"}})
    assert "Item" not in resp


def test_dynamodb_tables_are_region_isolated_by_name(ddb):
    """A table created in one region must not be visible by name from another
    region (B7): tables are region-specific in AWS. Reconciles the old
    contradiction where name lookups were region-agnostic while ARN ops
    enforced the request region."""
    east = _ddb_client("us-east-1")
    west = _ddb_client("us-west-2")
    name = f"region-iso-{_uuid_mod.uuid4().hex[:8]}"
    east.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        assert ":us-east-1:" in east.describe_table(TableName=name)["Table"]["TableArn"]
        assert name not in west.list_tables()["TableNames"]
        assert name in east.list_tables()["TableNames"]
        with pytest.raises(ClientError) as e:
            west.describe_table(TableName=name)
        assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        try:
            east.delete_table(TableName=name)
        except ClientError:
            pass


def test_dynamodb_describe_table_accepts_table_arn(ddb):
    """DescribeTable accepts the table ARN in TableName, and refuses one naming another region."""
    name = f"arn-describe-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        arn = ddb.describe_table(TableName=name)["Table"]["TableArn"]
        assert ddb.describe_table(TableName=arn)["Table"]["TableName"] == name
        other_region_arn = arn.replace(":us-east-1:", ":eu-west-1:")
        with pytest.raises(ClientError) as e:
            ddb.describe_table(TableName=other_region_arn)
        assert e.value.response["Error"]["Message"] == (
            f"1 validation error detected: Invalid AWS region in '{other_region_arn}'")
    finally:
        try:
            ddb.delete_table(TableName=name)
        except ClientError:
            pass


def test_dynamodb_table_arn_accepted_by_every_table_name_operation(ddb):
    """Every operation whose TableName is a TableArn in the model takes the ARN;
    batch responses keep the caller's key form, and a foreign ARN is not found."""
    name = f"arn-ops-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    arn = ddb.describe_table(TableName=name)["Table"]["TableArn"]
    key = {"pk": {"S": "a"}}
    try:
        ddb.put_item(TableName=arn, Item={"pk": {"S": "a"}, "v": {"S": "1"}})
        assert ddb.get_item(TableName=arn, Key=key)["Item"]["v"] == {"S": "1"}
        ddb.update_item(TableName=arn, Key=key, UpdateExpression="SET v = :v",
                        ExpressionAttributeValues={":v": {"S": "2"}})
        assert ddb.query(TableName=arn, KeyConditionExpression="pk = :p",
                         ExpressionAttributeValues={":p": {"S": "a"}})["Count"] == 1
        assert ddb.scan(TableName=arn)["Count"] == 1
        got = ddb.batch_get_item(RequestItems={arn: {"Keys": [key]}})
        assert list(got["Responses"]) == [arn]
        ddb.batch_write_item(RequestItems={arn: [{"PutRequest": {"Item": {"pk": {"S": "b"}}}}]})
        ddb.transact_write_items(TransactItems=[{"Put": {"TableName": arn, "Item": {"pk": {"S": "c"}}}}])
        items = ddb.transact_get_items(TransactItems=[{"Get": {"TableName": arn, "Key": {"pk": {"S": "c"}}}}])
        assert items["Responses"][0]["Item"]["pk"] == {"S": "c"}
        ddb.delete_item(TableName=arn, Key=key)
        ddb.update_time_to_live(TableName=arn, TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"})
        assert ddb.describe_time_to_live(TableName=arn)["TimeToLiveDescription"]["AttributeName"] == "ttl"
        ddb.update_continuous_backups(TableName=arn, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True})
        assert ddb.describe_continuous_backups(TableName=arn)["ContinuousBackupsDescription"]
        assert ddb.describe_kinesis_streaming_destination(TableName=arn)["TableName"] == name
        ddb.update_table(TableName=arn, BillingMode="PAY_PER_REQUEST")
        other_region_arn = arn.replace(":us-east-1:", ":eu-west-1:")
        with pytest.raises(ClientError) as e:
            ddb.get_item(TableName=other_region_arn, Key=key)
        assert e.value.response["Error"]["Message"] == (
            f"1 validation error detected: Value '{other_region_arn}' at 'tableName' "
            "failed to satisfy constraint: Invalid AWS region")
        ddb.delete_table(TableName=arn)
    finally:
        try:
            ddb.delete_table(TableName=name)
        except ClientError:
            pass


def test_dynamodb_same_name_table_metadata_is_region_scoped(ddb):
    east = _ddb_client("us-east-1")
    west = _ddb_client("us-west-2")
    name = f"region-meta-{_uuid_mod.uuid4().hex[:8]}"

    east_arn = _create_table(east, name)["TableDescription"]["TableArn"]
    west_arn = _create_table(west, name)["TableDescription"]["TableArn"]
    try:
        east.tag_resource(ResourceArn=east_arn, Tags=[{"Key": "region", "Value": "east"}])
        west.tag_resource(ResourceArn=west_arn, Tags=[{"Key": "region", "Value": "west"}])
        assert east.list_tags_of_resource(ResourceArn=east_arn)["Tags"] == [
            {"Key": "region", "Value": "east"}
        ]
        assert west.list_tags_of_resource(ResourceArn=west_arn)["Tags"] == [
            {"Key": "region", "Value": "west"}
        ]

        east.update_time_to_live(
            TableName=name,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "east_expires_at"},
        )
        west_ttl = west.describe_time_to_live(TableName=name)["TimeToLiveDescription"]
        assert west_ttl["TimeToLiveStatus"] == "DISABLED"

        west.update_time_to_live(
            TableName=name,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "west_expires_at"},
        )
        assert east.describe_time_to_live(TableName=name)["TimeToLiveDescription"]["AttributeName"] == "east_expires_at"
        assert west.describe_time_to_live(TableName=name)["TimeToLiveDescription"]["AttributeName"] == "west_expires_at"

        east.update_continuous_backups(
            TableName=name,
            PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True},
        )
        east_pitr = east.describe_continuous_backups(TableName=name)[
            "ContinuousBackupsDescription"
        ]["PointInTimeRecoveryDescription"]
        west_pitr = west.describe_continuous_backups(TableName=name)[
            "ContinuousBackupsDescription"
        ]["PointInTimeRecoveryDescription"]
        assert east_pitr["PointInTimeRecoveryStatus"] == "ENABLED"
        assert west_pitr["PointInTimeRecoveryStatus"] == "DISABLED"

        east.update_contributor_insights(TableName=name, ContributorInsightsAction="ENABLE")
        assert east.describe_contributor_insights(TableName=name)["ContributorInsightsStatus"] == "ENABLED"
        assert west.describe_contributor_insights(TableName=name)["ContributorInsightsStatus"] == "DISABLED"

        stream_arn = f"arn:aws:kinesis:us-east-1:000000000000:stream/{name}"
        east.enable_kinesis_streaming_destination(TableName=name, StreamArn=stream_arn)
        assert west.describe_kinesis_streaming_destination(TableName=name)[
            "KinesisDataStreamDestinations"
        ] == []
    finally:
        for client in (east, west):
            try:
                client.delete_table(TableName=name)
            except ClientError:
                pass


def test_dynamodb_stream_records_are_region_scoped_for_same_name_tables(ddb):
    east = _ddb_client("us-east-1")
    west = _ddb_client("us-west-2")
    east_streams = _ddb_streams_client("us-east-1")
    west_streams = _ddb_streams_client("us-west-2")
    name = f"region-stream-{_uuid_mod.uuid4().hex[:8]}"

    east_arn = _create_table(east, name, stream_enabled=True)["TableDescription"]["LatestStreamArn"]
    west_arn = _create_table(west, name, stream_enabled=True)["TableDescription"]["LatestStreamArn"]
    try:
        east.put_item(TableName=name, Item={"pk": {"S": "east-only"}})

        east_shard = east_streams.describe_stream(StreamArn=east_arn)["StreamDescription"]["Shards"][0]["ShardId"]
        west_shard = west_streams.describe_stream(StreamArn=west_arn)["StreamDescription"]["Shards"][0]["ShardId"]
        east_iter = east_streams.get_shard_iterator(
            StreamArn=east_arn,
            ShardId=east_shard,
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]
        west_iter = west_streams.get_shard_iterator(
            StreamArn=west_arn,
            ShardId=west_shard,
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]

        assert len(east_streams.get_records(ShardIterator=east_iter)["Records"]) == 1
        assert west_streams.get_records(ShardIterator=west_iter)["Records"] == []

        with pytest.raises(ClientError) as exc:
            west_streams.get_records(ShardIterator=east_iter)
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    finally:
        for client in (east, west):
            try:
                client.delete_table(TableName=name)
            except ClientError:
                pass


def test_dynamodb_regional_listing_metadata_does_not_cross_regions(ddb):
    east = _ddb_client("us-east-1")
    west = _ddb_client("us-west-2")
    name = f"region-list-{_uuid_mod.uuid4().hex[:8]}"
    import_name = f"region-import-{_uuid_mod.uuid4().hex[:8]}"

    east_arn = _create_table(east, name)["TableDescription"]["TableArn"]
    _create_table(west, name)
    backup_arn = None
    try:
        backup_arn = east.create_backup(TableName=name, BackupName="snapshot")["BackupDetails"]["BackupArn"]
        west_backups = west.list_backups(TableName=name).get("BackupSummaries", [])
        assert backup_arn not in {summary["BackupArn"] for summary in west_backups}

        export_arn = east.export_table_to_point_in_time(
            TableArn=east_arn,
            S3Bucket="region-state-export",
        )["ExportDescription"]["ExportArn"]
        west_exports = west.list_exports().get("ExportSummaries", [])
        assert export_arn not in {summary["ExportArn"] for summary in west_exports}

        import_arn = east.import_table(
            S3BucketSource={"S3Bucket": "region-state-import"},
            InputFormat="DYNAMODB_JSON",
            TableCreationParameters={
                "TableName": import_name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
            },
        )["ImportTableDescription"]["ImportArn"]
        west_imports = west.list_imports().get("ImportSummaryList", [])
        assert import_arn not in {summary["ImportArn"] for summary in west_imports}
    finally:
        if backup_arn:
            try:
                east.delete_backup(BackupArn=backup_arn)
            except ClientError:
                pass
        for client, table_name in ((east, name), (west, name), (east, import_name)):
            try:
                client.delete_table(TableName=table_name)
            except ClientError:
                pass


def test_dynamodb_restore_legacy_table_name_metadata_uses_table_arn_region():
    from ministack.core.responses import AccountScopedDict, set_request_account_id, set_request_region
    from ministack.services import dynamodb as ddb_service

    account_id = "000000000000"
    table_name = f"legacy-meta-{_uuid_mod.uuid4().hex[:8]}"
    table_arn = f"arn:aws:dynamodb:us-west-2:{account_id}:table/{table_name}"

    set_request_account_id(account_id)
    set_request_region("us-east-1")
    ddb_service.reset()
    tables = AccountScopedDict()
    tables[table_name] = {
        "TableName": table_name,
        "TableArn": table_arn,
        "items": {},
    }
    ttl_settings = AccountScopedDict()
    ttl_settings[table_name] = {
        "TimeToLiveStatus": "ENABLED",
        "AttributeName": "expires_at",
    }
    pitr_settings = AccountScopedDict()
    pitr_settings[table_name] = True
    kinesis_destinations = AccountScopedDict()
    kinesis_destinations[table_name] = [
        {"StreamArn": f"arn:aws:kinesis:us-west-2:{account_id}:stream/{table_name}"}
    ]
    contributor_insights = AccountScopedDict()
    contributor_insights[f"{table_name}/index/GSI"] = {
        "ContributorInsightsStatus": "ENABLED",
    }

    try:
        ddb_service.load_persisted_state({
            "tables": tables,
            "ttl_settings": ttl_settings,
            "pitr_settings": pitr_settings,
            "kinesis_destinations": kinesis_destinations,
            "contributor_insights": contributor_insights,
        })

        assert ddb_service._ttl_settings.get_scoped(account_id, "us-west-2", table_name)[
            "AttributeName"
        ] == "expires_at"
        assert ddb_service._ttl_settings.get_scoped(account_id, "us-east-1", table_name) is None
        assert ddb_service._pitr_settings.get_scoped(account_id, "us-west-2", table_name) is True
        assert ddb_service._kinesis_destinations.get_scoped(account_id, "us-west-2", table_name)
        assert ddb_service._contributor_insights.get_scoped(
            account_id,
            "us-west-2",
            f"{table_name}/index/GSI",
        )
    finally:
        ddb_service.reset()


def test_dynamodb_restore_ambiguous_legacy_metadata_uses_value_arn_region():
    from ministack.core.responses import (
        AccountRegionScopedDict,
        AccountScopedDict,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import dynamodb as ddb_service

    account_id = "000000000000"
    table_name = f"legacy-ambiguous-{_uuid_mod.uuid4().hex[:8]}"

    set_request_account_id(account_id)
    set_request_region("us-east-1")
    ddb_service.reset()
    tables = AccountRegionScopedDict()
    tables.set_scoped(
        account_id,
        "us-east-1",
        table_name,
        {
            "TableName": table_name,
            "TableArn": f"arn:aws:dynamodb:us-east-1:{account_id}:table/{table_name}",
            "items": {},
        },
    )
    tables.set_scoped(
        account_id,
        "us-west-2",
        table_name,
        {
            "TableName": table_name,
            "TableArn": f"arn:aws:dynamodb:us-west-2:{account_id}:table/{table_name}",
            "items": {},
        },
    )
    ttl_settings = AccountScopedDict()
    ttl_settings[table_name] = {
        "TimeToLiveStatus": "ENABLED",
        "AttributeName": "expires_at",
    }
    kinesis_destinations = AccountScopedDict()
    kinesis_destinations[table_name] = [
        {"StreamArn": f"arn:aws:kinesis:us-west-2:{account_id}:stream/{table_name}"}
    ]

    try:
        ddb_service.load_persisted_state({
            "tables": tables,
            "ttl_settings": ttl_settings,
            "kinesis_destinations": kinesis_destinations,
        })

        assert ddb_service._kinesis_destinations.get_scoped(
            account_id, "us-east-1", table_name
        ) is None
        assert ddb_service._kinesis_destinations.get_scoped(
            account_id, "us-west-2", table_name
        ) == [{"StreamArn": f"arn:aws:kinesis:us-west-2:{account_id}:stream/{table_name}"}]
        assert ddb_service._ttl_settings.get_scoped(account_id, "us-east-1", table_name)[
            "AttributeName"
        ] == "expires_at"
        assert ddb_service._ttl_settings.get_scoped(account_id, "us-west-2", table_name)[
            "AttributeName"
        ] == "expires_at"

        east_ttl = ddb_service._ttl_settings.get_scoped(account_id, "us-east-1", table_name)
        west_ttl = ddb_service._ttl_settings.get_scoped(account_id, "us-west-2", table_name)
        east_ttl["AttributeName"] = "changed"
        assert west_ttl["AttributeName"] == "expires_at"
    finally:
        ddb_service.reset()


def test_dynamodb_scan(ddb):
    try:
        ddb.delete_table(TableName="ScanTable")
    except Exception:
        pass
    ddb.create_table(
        TableName="ScanTable",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(10):
        ddb.put_item(TableName="ScanTable", Item={"pk": {"S": f"key{i}"}, "val": {"N": str(i)}})
    resp = ddb.scan(TableName="ScanTable")
    assert resp["Count"] == 10

def test_dynamodb_batch(ddb):
    try:
        ddb.delete_table(TableName="BatchTable")
    except Exception:
        pass
    ddb.create_table(
        TableName="BatchTable",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.batch_write_item(
        RequestItems={
            "BatchTable": [{"PutRequest": {"Item": {"pk": {"S": f"bk{i}"}, "v": {"S": f"bv{i}"}}}} for i in range(5)]
        }
    )
    resp = ddb.scan(TableName="BatchTable")
    assert resp["Count"] == 5

def test_dynamodb_describe_continuous_backups(ddb):
    ddb.create_table(
        TableName="ddb-pitr-tbl",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.describe_continuous_backups(TableName="ddb-pitr-tbl")
    assert resp["ContinuousBackupsDescription"]["ContinuousBackupsStatus"] == "ENABLED"
    pitr = resp["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
    assert pitr["PointInTimeRecoveryStatus"] == "DISABLED"

def test_dynamodb_update_continuous_backups(ddb):
    ddb.update_continuous_backups(
        TableName="ddb-pitr-tbl",
        PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True},
    )
    resp = ddb.describe_continuous_backups(TableName="ddb-pitr-tbl")
    pitr = resp["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
    assert pitr["PointInTimeRecoveryStatus"] == "ENABLED"

def test_dynamodb_describe_endpoints(ddb):
    resp = ddb.describe_endpoints()
    assert len(resp["Endpoints"]) > 0
    assert "Address" in resp["Endpoints"][0]

def test_dynamodb_batch_write_consumed_capacity(ddb):
    ddb.create_table(
        TableName="batch-cap-regression",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.batch_write_item(
        RequestItems={
            "batch-cap-regression": [
                {"PutRequest": {"Item": {"pk": {"S": "k1"}}}},
            ]
        },
        ReturnConsumedCapacity="TOTAL",
    )
    assert "ConsumedCapacity" in resp, "ConsumedCapacity must be present when ReturnConsumedCapacity=TOTAL"
    assert isinstance(resp["ConsumedCapacity"], list), "ConsumedCapacity must be a list for BatchWriteItem"
    assert resp["ConsumedCapacity"][0]["TableName"] == "batch-cap-regression"
    assert resp["ConsumedCapacity"][0]["CapacityUnits"] == 1.0
    ddb.delete_table(TableName="batch-cap-regression")

def test_dynamodb_put_item_gsi_capacity(ddb):
    """PutItem on a table with 1 GSI must return CapacityUnits=2.0 (table + GSI)."""
    ddb.create_table(
        TableName="gsi-cap-put",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "last_name", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "last_name-index",
                "KeySchema": [{"AttributeName": "last_name", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.put_item(
        TableName="gsi-cap-put",
        Item={"pk": {"S": "p1"}, "sk": {"S": "s1"}, "last_name": {"S": "Smith"}},
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["ConsumedCapacity"]["CapacityUnits"] == 2.0
    ddb.delete_table(TableName="gsi-cap-put")

def test_dynamodb_batch_write_gsi_capacity(ddb):
    """BatchWriteItem with 2 items on a table with 1 GSI must return CapacityUnits=4.0."""
    ddb.create_table(
        TableName="gsi-cap-batch",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "age", "AttributeType": "N"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "age-index",
                "KeySchema": [{"AttributeName": "age", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.batch_write_item(
        RequestItems={
            "gsi-cap-batch": [
                {"PutRequest": {"Item": {"pk": {"S": "p2"}, "sk": {"S": "s2"}, "age": {"N": "25"}}}},
                {"PutRequest": {"Item": {"pk": {"S": "p3"}, "sk": {"S": "s3"}, "age": {"N": "26"}}}},
            ]
        },
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["ConsumedCapacity"][0]["CapacityUnits"] == 4.0
    ddb.delete_table(TableName="gsi-cap-batch")

def test_dynamodb_streams_table_has_stream_arn(ddb):
    """Table with StreamSpecification returns LatestStreamArn and operations succeed."""
    table_name = "stream-arn-test"
    resp = ddb.create_table(
        TableName=table_name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    desc = ddb.describe_table(TableName=table_name)["Table"]
    assert desc.get("LatestStreamArn") or desc.get("StreamSpecification", {}).get("StreamEnabled")

    # All write operations should succeed with streams enabled
    ddb.put_item(TableName=table_name, Item={"pk": {"S": "k1"}, "val": {"S": "v1"}})
    ddb.update_item(
        TableName=table_name,
        Key={"pk": {"S": "k1"}},
        UpdateExpression="SET val = :v",
        ExpressionAttributeValues={":v": {"S": "v2"}},
    )
    ddb.delete_item(TableName=table_name, Key={"pk": {"S": "k1"}})
    # Verify item is gone
    get_resp = ddb.get_item(TableName=table_name, Key={"pk": {"S": "k1"}})
    assert "Item" not in get_resp

def test_dynamodb_tag_untag_resource(ddb):
    """Create table, tag it, list tags, untag, verify."""
    table_name = "ddb-tag-test"
    try:
        ddb.delete_table(TableName=table_name)
    except Exception:
        pass
    resp = ddb.create_table(
        TableName=table_name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    arn = resp["TableDescription"]["TableArn"]

    # Tag
    ddb.tag_resource(ResourceArn=arn, Tags=[
        {"Key": "env", "Value": "test"},
        {"Key": "team", "Value": "platform"},
    ])
    tags = ddb.list_tags_of_resource(ResourceArn=arn)["Tags"]
    tag_keys = {t["Key"] for t in tags}
    assert "env" in tag_keys
    assert "team" in tag_keys

    # Untag
    ddb.untag_resource(ResourceArn=arn, TagKeys=["team"])
    tags2 = ddb.list_tags_of_resource(ResourceArn=arn)["Tags"]
    tag_keys2 = {t["Key"] for t in tags2}
    assert "env" in tag_keys2
    assert "team" not in tag_keys2

def test_dynamodb_stream_to_lambda(lam, ddb):
    """DynamoDB stream records are delivered to Lambda via event source mapping."""
    table_name = "intg-ddbstream-tbl"
    fn_name = "intg-ddbstream-fn"

    ddb.create_table(
        TableName=table_name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    stream_arn = ddb.describe_table(TableName=table_name)["Table"]["LatestStreamArn"]
    assert stream_arn is not None

    code = (
        "import json\n"
        "def handler(event, context):\n"
        "    records = event.get('Records', [])\n"
        "    return {'processed': len(records)}\n"
    )
    lam.create_function(
        FunctionName=fn_name,
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    esm = lam.create_event_source_mapping(
        FunctionName=fn_name,
        EventSourceArn=stream_arn,
        StartingPosition="TRIM_HORIZON",
        BatchSize=10,
    )
    assert esm["EventSourceArn"] == stream_arn
    assert esm["FunctionArn"].endswith(fn_name)
    assert esm["State"] in ("Creating", "Enabled")

    # Write items to trigger stream records
    ddb.put_item(TableName=table_name, Item={"pk": {"S": "a1"}, "data": {"S": "hello"}})
    ddb.put_item(TableName=table_name, Item={"pk": {"S": "a2"}, "data": {"S": "world"}})
    ddb.delete_item(TableName=table_name, Key={"pk": {"S": "a1"}})

    # Allow background poller to process
    time.sleep(3)

    # Verify the ESM is still active
    esm_resp = lam.get_event_source_mapping(UUID=esm["UUID"])
    assert esm_resp["EventSourceArn"] == stream_arn

    # Verify DynamoDB state is correct after stream operations
    scan = ddb.scan(TableName=table_name)
    pks = {item["pk"]["S"] for item in scan["Items"]}
    assert "a2" in pks
    assert "a1" not in pks

    # Cleanup ESM
    lam.delete_event_source_mapping(UUID=esm["UUID"])

# Migrated from test_ddb.py
def test_dynamodb_create_table(ddb):
    resp = ddb.create_table(
        TableName="t_hash_only",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    desc = resp["TableDescription"]
    assert desc["TableName"] == "t_hash_only"
    assert desc["TableStatus"] == "ACTIVE"
    assert any(k["KeyType"] == "HASH" for k in desc["KeySchema"])

def test_dynamodb_create_table_composite(ddb):
    resp = ddb.create_table(
        TableName="t_composite",
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    ks = resp["TableDescription"]["KeySchema"]
    types = {k["KeyType"] for k in ks}
    assert types == {"HASH", "RANGE"}

def test_dynamodb_create_table_duplicate(ddb):
    with pytest.raises(ClientError) as exc:
        ddb.create_table(
            TableName="t_hash_only",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
    assert exc.value.response["Error"]["Code"] == "ResourceInUseException"

def test_dynamodb_delete_table(ddb):
    ddb.create_table(
        TableName="t_to_delete",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.delete_table(TableName="t_to_delete")
    assert resp["TableDescription"]["TableStatus"] == "DELETING"
    tables = ddb.list_tables()["TableNames"]
    assert "t_to_delete" not in tables

def test_dynamodb_delete_table_not_found(ddb):
    with pytest.raises(ClientError) as exc:
        ddb.delete_table(TableName="t_nonexistent_xyz")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    # Real AWS sends `x-amzn-errortype` on JSON-protocol errors. Java/Go SDK v2
    # read it; without it they raise SdkClientException(unknown error type).
    assert exc.value.response["ResponseMetadata"]["HTTPHeaders"].get("x-amzn-errortype") == "ResourceNotFoundException"


def test_dynamodb_deletion_protection(ddb):
    # AWS: DeletionProtectionEnabled=True blocks DeleteTable with ValidationException;
    # UpdateTable toggles the flag; DescribeTable reflects current state.
    ddb.create_table(
        TableName="t_protected",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        DeletionProtectionEnabled=True,
    )
    desc = ddb.describe_table(TableName="t_protected")["Table"]
    assert desc["DeletionProtectionEnabled"] is True

    with pytest.raises(ClientError) as exc:
        ddb.delete_table(TableName="t_protected")
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert "deletion protection" in exc.value.response["Error"]["Message"].lower()

    ddb.update_table(TableName="t_protected", DeletionProtectionEnabled=False)
    desc = ddb.describe_table(TableName="t_protected")["Table"]
    assert desc["DeletionProtectionEnabled"] is False

    resp = ddb.delete_table(TableName="t_protected")
    assert resp["TableDescription"]["TableStatus"] == "DELETING"
    assert "t_protected" not in ddb.list_tables()["TableNames"]


def test_dynamodb_deletion_protection_defaults_false(ddb):
    # A table created without the flag should describe as False and delete freely.
    ddb.create_table(
        TableName="t_unprotected",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    desc = ddb.describe_table(TableName="t_unprotected")["Table"]
    assert desc["DeletionProtectionEnabled"] is False
    ddb.delete_table(TableName="t_unprotected")

def test_dynamodb_describe_table(ddb):
    ddb.create_table(
        TableName="t_describe_gsi",
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        LocalSecondaryIndexes=[
            {
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.describe_table(TableName="t_describe_gsi")
    table = resp["Table"]
    assert table["TableName"] == "t_describe_gsi"
    assert len(table["GlobalSecondaryIndexes"]) == 1
    assert table["GlobalSecondaryIndexes"][0]["IndexName"] == "gsi1"
    assert len(table["LocalSecondaryIndexes"]) == 1
    assert table["LocalSecondaryIndexes"][0]["IndexName"] == "lsi1"

def test_dynamodb_list_tables(ddb):
    for i in range(3):
        try:
            ddb.create_table(
                TableName=f"t_list_{i}",
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
        except ClientError:
            pass
    resp = ddb.list_tables(Limit=2)
    assert len(resp["TableNames"]) <= 2
    if "LastEvaluatedTableName" in resp:
        resp2 = ddb.list_tables(ExclusiveStartTableName=resp["LastEvaluatedTableName"], Limit=100)
        assert len(resp2["TableNames"]) >= 1


@pytest.mark.auth_contract
def test_dynamodb_list_tables_header_without_credential_contract(auth_enabled, iam_user):
    """Under AUTH=true a header signature without Credential answers IncompleteSignatureException."""
    client = iam_user(policy={"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}).client("dynamodb")
    client.list_tables(Limit=1)

    def strip_credential(request, **_):
        algorithm, _, fields = request.headers["Authorization"].partition(b" ")
        request.headers["Authorization"] = algorithm + b" " + fields.partition(b", ")[2]

    client.meta.events.register_first("before-send", strip_credential)
    if auth_enabled:
        with pytest.raises(ClientError) as exc:
            client.list_tables(Limit=1)
        response = exc.value.response
        assert (response["Error"]["Code"], response["ResponseMetadata"]["HTTPStatusCode"]) == (
            "IncompleteSignatureException", 400)
        assert response["Error"]["Message"].startswith("Authorization header requires 'Credential' parameter.")
    else:
        assert "TableNames" in client.list_tables(Limit=1)

def test_dynamodb_put_get_item(ddb):
    ddb.put_item(
        TableName="t_hash_only",
        Item={
            "pk": {"S": "allTypes"},
            "str_attr": {"S": "hello"},
            "num_attr": {"N": "42"},
            "bool_attr": {"BOOL": True},
            "null_attr": {"NULL": True},
            "list_attr": {"L": [{"S": "a"}, {"N": "1"}]},
            "map_attr": {"M": {"nested": {"S": "value"}}},
            "ss_attr": {"SS": ["x", "y"]},
            "ns_attr": {"NS": ["1", "2", "3"]},
        },
    )
    resp = ddb.get_item(TableName="t_hash_only", Key={"pk": {"S": "allTypes"}})
    item = resp["Item"]
    assert item["str_attr"]["S"] == "hello"
    assert item["num_attr"]["N"] == "42"
    assert item["bool_attr"]["BOOL"] is True
    assert item["null_attr"]["NULL"] is True
    assert len(item["list_attr"]["L"]) == 2
    assert item["map_attr"]["M"]["nested"]["S"] == "value"
    assert set(item["ss_attr"]["SS"]) == {"x", "y"}
    assert set(item["ns_attr"]["NS"]) == {"1", "2", "3"}

def test_dynamodb_put_item_condition(ddb):
    ddb.put_item(
        TableName="t_hash_only",
        Item={"pk": {"S": "cond_new"}, "val": {"S": "first"}},
        ConditionExpression="attribute_not_exists(pk)",
    )
    resp = ddb.get_item(TableName="t_hash_only", Key={"pk": {"S": "cond_new"}})
    assert resp["Item"]["val"]["S"] == "first"

def test_dynamodb_put_item_condition_fail(ddb):
    ddb.put_item(TableName="t_hash_only", Item={"pk": {"S": "cond_fail"}, "val": {"S": "v1"}})
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName="t_hash_only",
            Item={"pk": {"S": "cond_fail"}, "val": {"S": "v2"}},
            ConditionExpression="attribute_not_exists(pk)",
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"

def test_dynamodb_delete_item(ddb):
    ddb.put_item(TableName="t_hash_only", Item={"pk": {"S": "to_del"}, "v": {"S": "gone"}})
    ddb.delete_item(TableName="t_hash_only", Key={"pk": {"S": "to_del"}})
    resp = ddb.get_item(TableName="t_hash_only", Key={"pk": {"S": "to_del"}})
    assert "Item" not in resp

def test_dynamodb_delete_item_return_old(ddb):
    ddb.put_item(
        TableName="t_hash_only",
        Item={"pk": {"S": "ret_old"}, "data": {"S": "precious"}},
    )
    resp = ddb.delete_item(
        TableName="t_hash_only",
        Key={"pk": {"S": "ret_old"}},
        ReturnValues="ALL_OLD",
    )
    assert resp["Attributes"]["data"]["S"] == "precious"

def test_dynamodb_update_item_set(ddb):
    ddb.put_item(TableName="t_hash_only", Item={"pk": {"S": "upd_set"}, "count": {"N": "0"}})
    resp = ddb.update_item(
        TableName="t_hash_only",
        Key={"pk": {"S": "upd_set"}},
        UpdateExpression="SET #c = :val",
        ExpressionAttributeNames={"#c": "count"},
        ExpressionAttributeValues={":val": {"N": "10"}},
        ReturnValues="ALL_NEW",
    )
    assert resp["Attributes"]["count"]["N"] == "10"

def test_dynamodb_update_item_remove(ddb):
    ddb.put_item(
        TableName="t_hash_only",
        Item={"pk": {"S": "upd_rem"}, "extra": {"S": "bye"}, "keep": {"S": "stay"}},
    )
    resp = ddb.update_item(
        TableName="t_hash_only",
        Key={"pk": {"S": "upd_rem"}},
        UpdateExpression="REMOVE extra",
        ReturnValues="ALL_NEW",
    )
    assert "extra" not in resp["Attributes"]
    assert resp["Attributes"]["keep"]["S"] == "stay"

def test_dynamodb_update_item_condition_on_missing_item_fails(ddb):
    """Missing item + attribute_exists(...) condition must fail with ConditionalCheckFailedException."""
    try:
        ddb.delete_table(TableName="t_update_cond_missing")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_update_cond_missing",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    missing_key = {"pk": {"S": "missing-update-item"}}
    with pytest.raises(ClientError) as exc:
        ddb.update_item(
            TableName="t_update_cond_missing",
            Key=missing_key,
            UpdateExpression="SET v = :v",
            ExpressionAttributeValues={":v": {"S": "x"}},
            ConditionExpression="attribute_exists(pk)",
            ReturnValues="ALL_NEW",
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_dynamodb_conditional_check_failed_returns_item_when_all_old(ddb):
    """ReturnValuesOnConditionCheckFailure='ALL_OLD' must populate the
    `Item` member on ConditionalCheckFailedException for PutItem,
    UpdateItem, DeleteItem, and TransactWriteItems. Verified against
    botocore: ConditionalCheckFailedException shape includes `Item`,
    and Put/Update/Delete sub-ops accept ReturnValuesOnConditionCheckFailure.
    """
    table = "t_ccf_all_old"
    try:
        ddb.delete_table(TableName=table)
    except Exception:
        pass
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    seed = {"pk": {"S": "k1"}, "v": {"S": "original"}}
    ddb.put_item(TableName=table, Item=seed)

    # PutItem: condition fails because the row already exists.
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "k1"}, "v": {"S": "new"}},
            ConditionExpression="attribute_not_exists(pk)",
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert exc.value.response.get("Item") == seed

    # UpdateItem: condition fails because the existing value is "original".
    with pytest.raises(ClientError) as exc:
        ddb.update_item(
            TableName=table,
            Key={"pk": {"S": "k1"}},
            UpdateExpression="SET v = :v",
            ConditionExpression="v = :expected",
            ExpressionAttributeValues={":v": {"S": "new"}, ":expected": {"S": "wrong"}},
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    assert exc.value.response.get("Item") == seed

    # DeleteItem: same setup.
    with pytest.raises(ClientError) as exc:
        ddb.delete_item(
            TableName=table,
            Key={"pk": {"S": "k1"}},
            ConditionExpression="v = :expected",
            ExpressionAttributeValues={":expected": {"S": "wrong"}},
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    assert exc.value.response.get("Item") == seed

    # TransactWriteItems: failing CancellationReason carries Item.
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(TransactItems=[{
            "Put": {
                "TableName": table,
                "Item": {"pk": {"S": "k1"}, "v": {"S": "new"}},
                "ConditionExpression": "attribute_not_exists(pk)",
                "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
            },
        }])
    reasons = exc.value.response["CancellationReasons"]
    assert reasons[0]["Code"] == "ConditionalCheckFailed"
    assert reasons[0].get("Item") == seed

    # And without ALL_OLD, the Item field must NOT be present.
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "k1"}, "v": {"S": "new"}},
            ConditionExpression="attribute_not_exists(pk)",
        )
    assert "Item" not in exc.value.response


def test_dynamodb_get_item_missing_sort_key_fails_validation(ddb):
    try:
        ddb.delete_table(TableName="t_get_missing_sk")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_get_missing_sk",
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    with pytest.raises(ClientError) as exc:
        ddb.get_item(TableName="t_get_missing_sk", Key={"pk": {"S": "q_pk"}})
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == "The provided key element does not match the schema"

def test_dynamodb_get_item_wrong_key_type_fails_validation(ddb):
    try:
        ddb.delete_table(TableName="t_get_wrong_type")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_get_wrong_type",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="t_get_wrong_type", Item={"pk": {"S": "typed-key"}})
    with pytest.raises(ClientError) as exc:
        ddb.get_item(TableName="t_get_wrong_type", Key={"pk": {"N": "123"}})
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == "The provided key element does not match the schema"

def test_dynamodb_put_item_wrong_key_type_fails_validation(ddb):
    """PutItem with a key attribute typed against its schema is rejected (#1432)."""
    try:
        ddb.delete_table(TableName="t_put_wrong_type")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_put_wrong_type",
        KeySchema=[{"AttributeName": "device", "KeyType": "HASH"},
                   {"AttributeName": "ts", "KeyType": "RANGE"}],
        AttributeDefinitions=[{"AttributeName": "device", "AttributeType": "S"},
                              {"AttributeName": "ts", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    with pytest.raises(ClientError) as exc:
        ddb.put_item(TableName="t_put_wrong_type",
                     Item={"device": {"S": "d1"}, "ts": {"N": "123"}})
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == (
        "One or more parameter values were invalid: "
        "Type mismatch for key ts expected: S actual: N")

def test_dynamodb_query_wrong_key_condition_type_fails_validation(ddb):
    """Query whose key-condition value type mismatches the schema is rejected (#1432)."""
    try:
        ddb.delete_table(TableName="t_query_wrong_type")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_query_wrong_type",
        KeySchema=[{"AttributeName": "device", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "device", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="t_query_wrong_type", Item={"device": {"S": "d1"}})
    with pytest.raises(ClientError) as exc:
        ddb.query(TableName="t_query_wrong_type",
                  KeyConditionExpression="device = :v",
                  ExpressionAttributeValues={":v": {"N": "1"}})
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert "Condition parameter type does not match schema type" in \
        exc.value.response["Error"]["Message"]

def test_dynamodb_update_table_attribute_definitions_only_is_rejected(ddb):
    """UpdateTable with only AttributeDefinitions (no actionable change, and no
    API can alter a key's type) is rejected (#1432)."""
    try:
        ddb.delete_table(TableName="t_upd_attrdefs")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_upd_attrdefs",
        KeySchema=[{"AttributeName": "ts", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "ts", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    with pytest.raises(ClientError) as exc:
        ddb.update_table(TableName="t_upd_attrdefs",
                         AttributeDefinitions=[{"AttributeName": "ts", "AttributeType": "N"}])
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert "At least one of" in exc.value.response["Error"]["Message"]
    # The key type must be unchanged.
    desc = ddb.describe_table(TableName="t_upd_attrdefs")["Table"]
    assert {a["AttributeName"]: a["AttributeType"] for a in desc["AttributeDefinitions"]}["ts"] == "S"

def test_dynamodb_update_item_extra_key_attribute_fails_validation(ddb):
    try:
        ddb.delete_table(TableName="t_update_extra_key")
    except Exception:
        pass
    ddb.create_table(
        TableName="t_update_extra_key",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    with pytest.raises(ClientError) as exc:
        ddb.update_item(
            TableName="t_update_extra_key",
            Key={"pk": {"S": "k1"}, "sk": {"S": "unexpected"}},
            UpdateExpression="SET v = :v",
            ExpressionAttributeValues={":v": {"S": "x"}},
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == "The provided key element does not match the schema"

def test_dynamodb_update_item_add(ddb):
    ddb.put_item(TableName="t_hash_only", Item={"pk": {"S": "upd_add"}, "counter": {"N": "5"}})
    # 'counter' is in the AWS reserved-keyword list — must be aliased.
    resp = ddb.update_item(
        TableName="t_hash_only",
        Key={"pk": {"S": "upd_add"}},
        UpdateExpression="ADD #c :inc",
        ExpressionAttributeNames={"#c": "counter"},
        ExpressionAttributeValues={":inc": {"N": "3"}},
        ReturnValues="ALL_NEW",
    )
    assert resp["Attributes"]["counter"]["N"] == "8"

def test_dynamodb_update_item_all_old(ddb):
    ddb.put_item(TableName="t_hash_only", Item={"pk": {"S": "upd_old"}, "v": {"N": "1"}})
    resp = ddb.update_item(
        TableName="t_hash_only",
        Key={"pk": {"S": "upd_old"}},
        UpdateExpression="SET v = :new",
        ExpressionAttributeValues={":new": {"N": "99"}},
        ReturnValues="ALL_OLD",
    )
    assert resp["Attributes"]["v"]["N"] == "1"

def test_dynamodb_query_pk_only(ddb):
    for i in range(3):
        ddb.put_item(
            TableName="t_composite",
            Item={"pk": {"S": "q_pk"}, "sk": {"S": f"sk_{i}"}, "n": {"N": str(i)}},
        )
    resp = ddb.query(
        TableName="t_composite",
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": "q_pk"}},
    )
    assert resp["Count"] == 3

def test_dynamodb_query_pk_sk(ddb):
    for i in range(5):
        ddb.put_item(
            TableName="t_composite",
            Item={"pk": {"S": "q_sk"}, "sk": {"S": f"item_{i:03d}"}},
        )
    resp_bw = ddb.query(
        TableName="t_composite",
        KeyConditionExpression="pk = :pk AND begins_with(sk, :prefix)",
        ExpressionAttributeValues={
            ":pk": {"S": "q_sk"},
            ":prefix": {"S": "item_00"},
        },
    )
    assert resp_bw["Count"] >= 1
    for item in resp_bw["Items"]:
        assert item["sk"]["S"].startswith("item_00")

    resp_bt = ddb.query(
        TableName="t_composite",
        KeyConditionExpression="pk = :pk AND sk BETWEEN :lo AND :hi",
        ExpressionAttributeValues={
            ":pk": {"S": "q_sk"},
            ":lo": {"S": "item_001"},
            ":hi": {"S": "item_003"},
        },
    )
    assert resp_bt["Count"] >= 1
    for item in resp_bt["Items"]:
        assert "item_001" <= item["sk"]["S"] <= "item_003"

def test_dynamodb_query_filter(ddb):
    for i in range(5):
        ddb.put_item(
            TableName="t_composite",
            Item={"pk": {"S": "q_filt"}, "sk": {"S": f"f_{i}"}, "val": {"N": str(i)}},
        )
    resp = ddb.query(
        TableName="t_composite",
        KeyConditionExpression="pk = :pk",
        FilterExpression="val > :min",
        ExpressionAttributeValues={":pk": {"S": "q_filt"}, ":min": {"N": "2"}},
    )
    assert resp["Count"] == 2
    assert resp["ScannedCount"] == 5

def test_dynamodb_query_pagination(ddb):
    for i in range(6):
        ddb.put_item(
            TableName="t_composite",
            Item={"pk": {"S": "q_page"}, "sk": {"S": f"p_{i:03d}"}},
        )
    resp1 = ddb.query(
        TableName="t_composite",
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": "q_page"}},
        Limit=3,
    )
    assert resp1["Count"] == 3
    assert "LastEvaluatedKey" in resp1

    resp2 = ddb.query(
        TableName="t_composite",
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": "q_page"}},
        ExclusiveStartKey=resp1["LastEvaluatedKey"],
        Limit=3,
    )
    assert resp2["Count"] == 3
    page1_sks = {it["sk"]["S"] for it in resp1["Items"]}
    page2_sks = {it["sk"]["S"] for it in resp2["Items"]}
    assert page1_sks.isdisjoint(page2_sks)

def test_dynamodb_scan_from_ddb(ddb):
    ddb.create_table(
        TableName="t_scan",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(8):
        ddb.put_item(TableName="t_scan", Item={"pk": {"S": f"sc_{i}"}, "n": {"N": str(i)}})
    resp = ddb.scan(TableName="t_scan")
    assert resp["Count"] == 8
    assert len(resp["Items"]) == 8

def test_dynamodb_scan_filter(ddb):
    resp = ddb.scan(
        TableName="t_scan",
        FilterExpression="n >= :min",
        ExpressionAttributeValues={":min": {"N": "5"}},
    )
    assert resp["Count"] == 3
    for item in resp["Items"]:
        assert int(item["n"]["N"]) >= 5

def test_dynamodb_scan_projection_expression_without_select(ddb):
    """ProjectionExpression without Select is equivalent to
    Select=SPECIFIC_ATTRIBUTES (AWS Scan/Query docs); it must NOT be rejected as
    incompatible with the default ALL_ATTRIBUTES. Explicit ALL_ATTRIBUTES / COUNT
    with a ProjectionExpression still errors with the AWS message."""
    ddb.create_table(
        TableName="t_pe_no_select",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="t_pe_no_select", Item={"pk": {"S": "a"}, "keep": {"S": "y"}, "drop": {"S": "n"}})

    # Scan: projection applied, no Select -> succeeds, only projected attr returned.
    resp = ddb.scan(TableName="t_pe_no_select", ProjectionExpression="pk")
    assert resp["Count"] == 1
    assert resp["Items"][0] == {"pk": {"S": "a"}}

    # Query: same rule.
    q = ddb.query(
        TableName="t_pe_no_select",
        KeyConditionExpression="pk = :k",
        ProjectionExpression="pk",
        ExpressionAttributeValues={":k": {"S": "a"}},
    )
    assert q["Items"][0] == {"pk": {"S": "a"}}

    # Explicit ALL_ATTRIBUTES + ProjectionExpression still rejected, exact AWS message.
    with pytest.raises(ClientError) as exc:
        ddb.scan(TableName="t_pe_no_select", ProjectionExpression="pk", Select="ALL_ATTRIBUTES")
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert "Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES" in exc.value.response["Error"]["Message"]

def test_dynamodb_batch_write(ddb):
    ddb.create_table(
        TableName="t_bw",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.batch_write_item(
        RequestItems={
            "t_bw": [{"PutRequest": {"Item": {"pk": {"S": f"bw_{i}"}, "data": {"S": f"d{i}"}}}} for i in range(10)]
        }
    )
    resp = ddb.scan(TableName="t_bw")
    assert resp["Count"] == 10

def test_dynamodb_batch_get(ddb):
    resp = ddb.batch_get_item(
        RequestItems={
            "t_bw": {
                "Keys": [{"pk": {"S": f"bw_{i}"}} for i in range(5)],
            }
        }
    )
    assert len(resp["Responses"]["t_bw"]) == 5

def test_dynamodb_transact_write(ddb):
    ddb.create_table(
        TableName="t_tx",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.transact_write_items(
        TransactItems=[
            {
                "Put": {
                    "TableName": "t_tx",
                    "Item": {"pk": {"S": "tx1"}, "v": {"S": "a"}},
                }
            },
            {
                "Put": {
                    "TableName": "t_tx",
                    "Item": {"pk": {"S": "tx2"}, "v": {"S": "b"}},
                }
            },
            {
                "Put": {
                    "TableName": "t_tx",
                    "Item": {"pk": {"S": "tx3"}, "v": {"S": "c"}},
                }
            },
        ]
    )
    resp = ddb.scan(TableName="t_tx")
    assert resp["Count"] == 3

    ddb.transact_write_items(
        TransactItems=[
            {"Delete": {"TableName": "t_tx", "Key": {"pk": {"S": "tx3"}}}},
            {
                "Update": {
                    "TableName": "t_tx",
                    "Key": {"pk": {"S": "tx1"}},
                    "UpdateExpression": "SET v = :new",
                    "ExpressionAttributeValues": {":new": {"S": "updated"}},
                },
            },
        ]
    )
    item = ddb.get_item(TableName="t_tx", Key={"pk": {"S": "tx1"}})["Item"]
    assert item["v"]["S"] == "updated"
    gone = ddb.get_item(TableName="t_tx", Key={"pk": {"S": "tx3"}})
    assert "Item" not in gone

def test_dynamodb_transact_get(ddb):
    resp = ddb.transact_get_items(
        TransactItems=[
            {"Get": {"TableName": "t_tx", "Key": {"pk": {"S": "tx1"}}}},
            {"Get": {"TableName": "t_tx", "Key": {"pk": {"S": "tx2"}}}},
        ]
    )
    assert len(resp["Responses"]) == 2
    assert resp["Responses"][0]["Item"]["pk"]["S"] == "tx1"
    assert resp["Responses"][1]["Item"]["pk"]["S"] == "tx2"

def test_dynamodb_gsi_query(ddb):
    ddb.create_table(
        TableName="t_gsi_q",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi_index",
                "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(4):
        ddb.put_item(
            TableName="t_gsi_q",
            Item={
                "pk": {"S": f"main_{i}"},
                "gsi_pk": {"S": "shared_gsi"},
                "data": {"N": str(i)},
            },
        )
    ddb.put_item(
        TableName="t_gsi_q",
        Item={
            "pk": {"S": "main_other"},
            "gsi_pk": {"S": "other_gsi"},
            "data": {"N": "99"},
        },
    )
    resp = ddb.query(
        TableName="t_gsi_q",
        IndexName="gsi_index",
        KeyConditionExpression="gsi_pk = :gpk",
        ExpressionAttributeValues={":gpk": {"S": "shared_gsi"}},
    )
    assert resp["Count"] == 4
    for item in resp["Items"]:
        assert item["gsi_pk"]["S"] == "shared_gsi"

def test_dynamodb_ttl(ddb):
    import uuid as _uuid

    table = f"intg-ttl-{_uuid.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    # Initially disabled
    resp = ddb.describe_time_to_live(TableName=table)
    assert resp["TimeToLiveDescription"]["TimeToLiveStatus"] == "DISABLED"

    # Enable TTL
    ddb.update_time_to_live(
        TableName=table,
        TimeToLiveSpecification={"Enabled": True, "AttributeName": "expires_at"},
    )
    resp = ddb.describe_time_to_live(TableName=table)
    assert resp["TimeToLiveDescription"]["TimeToLiveStatus"] == "ENABLED"
    assert resp["TimeToLiveDescription"]["AttributeName"] == "expires_at"

    # A second change within the interval is refused.
    with pytest.raises(ClientError) as exc:
        ddb.update_time_to_live(
            TableName=table,
            TimeToLiveSpecification={"Enabled": False, "AttributeName": "expires_at"},
        )
    assert exc.value.response["Error"]["Message"] == "Time to live has been modified multiple times within a fixed interval"
    with pytest.raises(ClientError) as exc:
        ddb.update_time_to_live(TableName=table, TimeToLiveSpecification={"Enabled": True, "AttributeName": "other"})
    assert exc.value.response["Error"]["Message"] == (
        "TimeToLive is active on a different AttributeName: current AttributeName is expires_at")
    resp = ddb.describe_time_to_live(TableName=table)
    assert resp["TimeToLiveDescription"]["TimeToLiveStatus"] == "ENABLED"
    ddb.delete_table(TableName=table)

def test_dynamodb_update_table(ddb):
    import uuid as _uuid

    table = f"intg-updtbl-{_uuid.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    resp = ddb.update_table(
        TableName=table,
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
    )
    assert resp["TableDescription"]["TableName"] == table
    ddb.delete_table(TableName=table)

def test_dynamodb_ttl_expiry(ddb):
    """TTL setting is stored and reported correctly; expiry enforcement is in the background reaper."""
    import uuid as _uuid_mod

    table = f"intg-ttl-exp-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.update_time_to_live(
        TableName=table,
        TimeToLiveSpecification={"Enabled": True, "AttributeName": "expires_at"},
    )
    past = int(time.time()) - 10
    ddb.put_item(
        TableName=table,
        Item={
            "pk": {"S": "expired-item"},
            "expires_at": {"N": str(past)},
            "data": {"S": "should-be-gone"},
        },
    )
    # Item present immediately (reaper hasn't run yet)
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "expired-item"}})
    assert "Item" in resp

    # TTL setting is correctly reflected in DescribeTimeToLive
    desc = ddb.describe_time_to_live(TableName=table)["TimeToLiveDescription"]
    assert desc["TimeToLiveStatus"] == "ENABLED"
    assert desc["AttributeName"] == "expires_at"

def test_dynamodb_gsi_query_pagination_with_collisions(ddb):
    """GSI Query with ExclusiveStartKey must paginate correctly when multiple
    items share the same GSI sort-key value. Real DynamoDB tiebreaks on the
    base table's primary key — emulator must do the same or pagination silently
    drops items from page 2 onwards. Regression for issue #597."""
    table = "t_gsi_pag_collide"
    ddb.create_table(
        TableName=table,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gsi1pk", "AttributeType": "S"},
            {"AttributeName": "gsi1sk", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi1",
                "KeySchema": [
                    {"AttributeName": "gsi1pk", "KeyType": "HASH"},
                    {"AttributeName": "gsi1sk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    # Five items sharing the SAME (gsi1pk, gsi1sk); only base pk differs.
    for i in range(5):
        ddb.put_item(
            TableName=table,
            Item={
                "pk": {"S": f"item-{i}"},
                "sk": {"S": "X"},
                "gsi1pk": {"S": "GROUP"},
                "gsi1sk": {"S": "X"},
            },
        )

    seen, last_key, pages = [], None, 0
    while True:
        pages += 1
        kwargs = dict(
            TableName=table,
            IndexName="gsi1",
            KeyConditionExpression="gsi1pk = :v",
            ExpressionAttributeValues={":v": {"S": "GROUP"}},
            Limit=3,
        )
        if last_key is not None:
            kwargs["ExclusiveStartKey"] = last_key
        out = ddb.query(**kwargs)
        seen.extend(it["pk"]["S"] for it in out.get("Items", []))
        last_key = out.get("LastEvaluatedKey")
        if last_key is None or pages >= 10:
            break

    assert pages < 10, f"pagination did not terminate: {pages} pages, seen={seen}"
    assert sorted(seen) == [f"item-{i}" for i in range(5)], (
        f"expected all 5 items via cursor, got {seen}"
    )


def test_dynamodb_gsi_hash_only_query_pagination(ddb):
    """GSI with no sort key must paginate without cycling through the same
    items. Regression for issue #593."""
    table = "t_gsi_hash_only_pag"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "id", "AttributeType": "S"},
            {"AttributeName": "bucket", "AttributeType": "N"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "bucket-index",
                "KeySchema": [{"AttributeName": "bucket", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    n = 25
    for i in range(n):
        ddb.put_item(
            TableName=table,
            Item={
                "id": {"S": f"row-{i:04d}"},
                "bucket": {"N": "0"},
            },
        )

    seen, last_key, pages = [], None, 0
    while True:
        pages += 1
        kwargs = dict(
            TableName=table,
            IndexName="bucket-index",
            KeyConditionExpression="#b = :v",
            ExpressionAttributeNames={"#b": "bucket"},
            ExpressionAttributeValues={":v": {"N": "0"}},
            Limit=8,
        )
        if last_key is not None:
            kwargs["ExclusiveStartKey"] = last_key
        out = ddb.query(**kwargs)
        seen.extend(it["id"]["S"] for it in out.get("Items", []))
        last_key = out.get("LastEvaluatedKey")
        if last_key is None or pages >= 10:
            break

    assert pages < 10, f"pagination did not terminate: {pages} pages, seen={seen}"
    assert len(seen) == n, f"expected {n} unique items, got {len(seen)}: {seen}"
    assert len(set(seen)) == n, f"items duplicated across pages: {seen}"


def test_dynamodb_query_pagination_hash_only(ddb):
    """Pagination on a hash-only table (no sort key) must return results after the ESK."""
    table = "t_hash_paginate"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(5):
        ddb.put_item(TableName=table, Item={"pk": {"S": f"item_{i:03d}"}, "v": {"N": str(i)}})

    resp1 = ddb.scan(TableName=table, Limit=3)
    assert resp1["Count"] == 3
    assert "LastEvaluatedKey" in resp1

    resp2 = ddb.scan(TableName=table, Limit=3, ExclusiveStartKey=resp1["LastEvaluatedKey"])
    assert resp2["Count"] == 2
    all_pks = {it["pk"]["S"] for it in resp1["Items"]} | {it["pk"]["S"] for it in resp2["Items"]}
    assert len(all_pks) == 5

def test_dynamodb_update_item_updated_new(ddb):
    """UpdateItem ReturnValues=UPDATED_NEW returns only changed attributes."""
    ddb.create_table(
        TableName="qa-ddb-updated-new",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(
        TableName="qa-ddb-updated-new",
        Item={"pk": {"S": "k1"}, "a": {"S": "old"}, "b": {"N": "1"}},
    )
    resp = ddb.update_item(
        TableName="qa-ddb-updated-new",
        Key={"pk": {"S": "k1"}},
        UpdateExpression="SET a = :new",
        ExpressionAttributeValues={":new": {"S": "new"}},
        ReturnValues="UPDATED_NEW",
    )
    assert "Attributes" in resp
    assert resp["Attributes"]["a"]["S"] == "new"
    assert "b" not in resp["Attributes"]

def test_dynamodb_update_item_updated_old(ddb):
    """UpdateItem ReturnValues=UPDATED_OLD returns old values of changed attributes."""
    ddb.create_table(
        TableName="qa-ddb-updated-old",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="qa-ddb-updated-old", Item={"pk": {"S": "k1"}, "score": {"N": "10"}})
    resp = ddb.update_item(
        TableName="qa-ddb-updated-old",
        Key={"pk": {"S": "k1"}},
        UpdateExpression="SET score = :new",
        ExpressionAttributeValues={":new": {"N": "20"}},
        ReturnValues="UPDATED_OLD",
    )
    assert resp["Attributes"]["score"]["N"] == "10"


def test_dynamodb_update_set_same_value_returned(ddb):
    """SET that assigns the same value is still reported in UPDATED_NEW/OLD."""
    name = "u-set-same-rv"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "a": {"S": "old"}})
        r_new = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET a = :v",
            ExpressionAttributeValues={":v": {"S": "old"}},
            ReturnValues="UPDATED_NEW",
        )
        assert r_new["Attributes"] == {"a": {"S": "old"}}

        r_old = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET a = :v",
            ExpressionAttributeValues={":v": {"S": "old"}},
            ReturnValues="UPDATED_OLD",
        )
        assert r_old["Attributes"] == {"a": {"S": "old"}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_remove_return_values(ddb):
    """REMOVE omits the attribute in UPDATED_NEW and returns the old value in UPDATED_OLD."""
    name = "u-remove-rv"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "x": {"S": "X"}})
        r_new = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="REMOVE x",
            ReturnValues="UPDATED_NEW",
        )
        assert "Attributes" not in r_new

        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "x": {"S": "X"}})
        r_old = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="REMOVE x",
            ReturnValues="UPDATED_OLD",
        )
        assert r_old["Attributes"] == {"x": {"S": "X"}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_add_number_return_values(ddb):
    """ADD on a number returns new and old values for the updated attribute."""
    name = "u-add-num-rv"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "n": {"N": "5"}})
        r_new = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="ADD n :v",
            ExpressionAttributeValues={":v": {"N": "3"}},
            ReturnValues="UPDATED_NEW",
        )
        assert r_new["Attributes"] == {"n": {"N": "8"}}

        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "n": {"N": "5"}})
        r_old = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="ADD n :v",
            ExpressionAttributeValues={":v": {"N": "3"}},
            ReturnValues="UPDATED_OLD",
        )
        assert r_old["Attributes"] == {"n": {"N": "5"}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_add_set_return_values(ddb):
    """ADD on a string set returns the updated set in UPDATED_NEW/OLD."""
    name = "u-add-ss-rv"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["a"]}})
        r_new = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="ADD tags :v",
            ExpressionAttributeValues={":v": {"SS": ["b"]}},
            ReturnValues="UPDATED_NEW",
        )
        assert sorted(r_new["Attributes"]["tags"]["SS"]) == ["a", "b"]

        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["a"]}})
        r_old = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="ADD tags :v",
            ExpressionAttributeValues={":v": {"SS": ["b"]}},
            ReturnValues="UPDATED_OLD",
        )
        assert r_old["Attributes"] == {"tags": {"SS": ["a"]}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_combined_return_values_only_touched(ddb):
    """Combined SET/REMOVE only returns touched attributes; untouched attrs are excluded."""
    name = "u-combo-rv"
    _basic_table(ddb, name)
    try:
        ddb.put_item(
            TableName=name,
            Item={"pk": {"S": "k"}, "a": {"S": "old"}, "b": {"S": "keep"}, "x": {"S": "gone"}},
        )
        r_new = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET a = :v REMOVE x",
            ExpressionAttributeValues={":v": {"S": "new"}},
            ReturnValues="UPDATED_NEW",
        )
        assert r_new["Attributes"] == {"a": {"S": "new"}}

        ddb.put_item(
            TableName=name,
            Item={"pk": {"S": "k"}, "a": {"S": "old"}, "b": {"S": "keep"}, "x": {"S": "gone"}},
        )
        r_old = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET a = :v REMOVE x",
            ExpressionAttributeValues={":v": {"S": "new"}},
            ReturnValues="UPDATED_OLD",
        )
        assert r_old["Attributes"] == {"a": {"S": "old"}, "x": {"S": "gone"}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_conditional_put_fails(ddb):
    """PutItem with attribute_not_exists condition fails if item already exists."""
    ddb.create_table(
        TableName="qa-ddb-cond-put",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="qa-ddb-cond-put", Item={"pk": {"S": "exists"}})
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName="qa-ddb-cond-put",
            Item={"pk": {"S": "exists"}, "data": {"S": "new"}},
            ConditionExpression="attribute_not_exists(pk)",
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"

def test_dynamodb_query_with_filter_expression(ddb):
    """Query with FilterExpression reduces Count but not ScannedCount."""
    ddb.create_table(
        TableName="qa-ddb-filter",
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(5):
        ddb.put_item(
            TableName="qa-ddb-filter",
            Item={
                "pk": {"S": "user1"},
                "sk": {"N": str(i)},
                "active": {"BOOL": i % 2 == 0},
            },
        )
    resp = ddb.query(
        TableName="qa-ddb-filter",
        KeyConditionExpression="pk = :pk",
        FilterExpression="active = :t",
        ExpressionAttributeValues={":pk": {"S": "user1"}, ":t": {"BOOL": True}},
    )
    assert resp["Count"] == 3
    assert resp["ScannedCount"] == 5

def test_dynamodb_scan_with_limit_and_pagination(ddb):
    """Scan with Limit returns LastEvaluatedKey and pagination works."""
    ddb.create_table(
        TableName="qa-ddb-scan-page",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(10):
        ddb.put_item(TableName="qa-ddb-scan-page", Item={"pk": {"S": f"item{i:02d}"}})
    all_items = []
    lek = None
    while True:
        kwargs = {"TableName": "qa-ddb-scan-page", "Limit": 3}
        if lek:
            kwargs["ExclusiveStartKey"] = lek
        resp = ddb.scan(**kwargs)
        all_items.extend(resp["Items"])
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
    assert len(all_items) == 10

def test_dynamodb_transact_write_condition_cancel(ddb):
    """TransactWriteItems cancels entire transaction if one condition fails."""
    ddb.create_table(
        TableName="qa-ddb-transact",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName="qa-ddb-transact", Item={"pk": {"S": "existing"}})
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": "qa-ddb-transact",
                        "Item": {"pk": {"S": "new-item"}},
                    }
                },
                {
                    "Put": {
                        "TableName": "qa-ddb-transact",
                        "Item": {"pk": {"S": "existing"}, "data": {"S": "x"}},
                        "ConditionExpression": "attribute_not_exists(pk)",
                    }
                },
            ]
        )
    assert exc.value.response["Error"]["Code"] == "TransactionCanceledException"
    resp = ddb.get_item(TableName="qa-ddb-transact", Key={"pk": {"S": "new-item"}})
    assert "Item" not in resp

def test_dynamodb_transact_write_condition_checked_before_update_expression(ddb):
    """A failed condition on a missing item cancels with ConditionalCheckFailed, as
    UpdateItem does, even when the update expression reads an attribute the
    missing item does not have. Reasons and their order match real DynamoDB."""
    table = "qa-ddb-transact-cond-order"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    update = {
        "TableName": table,
        "Key": {"pk": {"S": "missing"}},
        "UpdateExpression": "SET #c = #c + :one",
        "ConditionExpression": "attribute_exists(#pk)",
        "ExpressionAttributeNames": {"#c": "count", "#pk": "pk"},
        "ExpressionAttributeValues": {":one": {"N": "1"}},
    }
    with pytest.raises(ClientError) as exc:
        ddb.update_item(**update)
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"

    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(TransactItems=[{"Update": update}])
    assert exc.value.response["Error"]["Code"] == "TransactionCanceledException"
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == ["ConditionalCheckFailed"]
    assert "Item" not in ddb.get_item(TableName=table, Key={"pk": {"S": "missing"}})

    # An update-expression error on another member does not hide the failed condition.
    no_condition = {
        "TableName": table,
        "Key": {"pk": {"S": "missing2"}},
        "UpdateExpression": "SET #c = #c + :one",
        "ExpressionAttributeNames": {"#c": "count"},
        "ExpressionAttributeValues": {":one": {"N": "1"}},
    }
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(TransactItems=[{"Update": update}, {"Update": no_condition}])
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == ["ConditionalCheckFailed", "ValidationError"]

    # A wrong-typed key still cancels before any condition is evaluated.
    wrong_key = {**no_condition, "Key": {"pk": {"N": "1"}}}
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(TransactItems=[{"Update": wrong_key}, {"Update": update}])
    assert [r["Code"] for r in exc.value.response["CancellationReasons"]] == ["ValidationError", "None"]

    # A missing table is reported before the update-expression error.
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(TransactItems=[{"Update": no_condition}, {"Update": {**no_condition, "TableName": f"{table}-missing"}}])
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    assert ddb.scan(TableName=table)["Count"] == 0

    # begins_with with a number operand is a ValidationException, not an internal error.
    ddb.put_item(TableName=table, Item={"pk": {"S": "e"}, "count": {"S": "x"}})
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(TransactItems=[{"ConditionCheck": {
            "TableName": table, "Key": {"pk": {"S": "e"}}, "ConditionExpression": "begins_with(#c, :n)",
            "ExpressionAttributeNames": {"#c": "count"}, "ExpressionAttributeValues": {":n": {"N": "1"}}}}])
    assert exc.value.response["Error"]["Code"] == "ValidationException"

def test_dynamodb_transact_write_multiple_failures_all_returned(ddb):
    """TransactWriteItems returns CancellationReasons for ALL failed conditions, not just the first."""
    table = "qa-ddb-transact"
    # Ensure two items exist to trigger two condition failures
    ddb.put_item(TableName=table, Item={"pk": {"S": "multi_fail_1"}, "val": {"S": "a"}})
    ddb.put_item(TableName=table, Item={"pk": {"S": "multi_fail_2"}, "val": {"S": "b"}})
    with pytest.raises(ClientError) as exc:
        ddb.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": table,
                        "Item": {"pk": {"S": "multi_fail_1"}, "val": {"S": "x"}},
                        "ConditionExpression": "attribute_not_exists(pk)",
                        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
                    }
                },
                {
                    "Put": {
                        "TableName": table,
                        "Item": {"pk": {"S": "brand_new"}},
                    }
                },
                {
                    "Put": {
                        "TableName": table,
                        "Item": {"pk": {"S": "multi_fail_2"}, "val": {"S": "y"}},
                        "ConditionExpression": "attribute_not_exists(pk)",
                        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
                    }
                },
            ]
        )
    err = exc.value.response
    assert err["Error"]["Code"] == "TransactionCanceledException"
    reasons = err["CancellationReasons"]
    assert len(reasons) == 3
    # First and third items should have ConditionalCheckFailed with Item populated
    assert reasons[0]["Code"] == "ConditionalCheckFailed"
    assert reasons[0]["Item"]["pk"]["S"] == "multi_fail_1"
    assert reasons[0]["Item"]["val"]["S"] == "a"
    # Second item had no condition — should be "None"
    assert reasons[1]["Code"] == "None"
    # Third item should also be failed with its old item
    assert reasons[2]["Code"] == "ConditionalCheckFailed"
    assert reasons[2]["Item"]["pk"]["S"] == "multi_fail_2"
    assert reasons[2]["Item"]["val"]["S"] == "b"


def test_dynamodb_batch_get_missing_table(ddb):
    """BatchGetItem with non-existent table raises ResourceNotFoundException.

    Real AWS rejects the whole batch upfront when any RequestItems key names
    a table that doesn't exist — it does NOT silently put the entry into
    UnprocessedKeys. This matches dynamodb-conformance.org's batchGetItem
    "Non-existent table" test."""
    with pytest.raises(ClientError) as e:
        ddb.batch_get_item(RequestItems={"qa-ddb-nonexistent-xyz": {"Keys": [{"pk": {"S": "k1"}}]}})
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_dynamodb_scan_filter_legacy(ddb):
    """Scan with legacy ScanFilter (ComparisonOperator style) returns matching items."""
    table = "intg-ddb-scanfilter"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(5):
        ddb.put_item(TableName=table, Item={
            "pk": {"S": f"sf_{i}"},
            "color": {"S": "red" if i % 2 == 0 else "blue"},
        })

    resp = ddb.scan(
        TableName=table,
        ScanFilter={
            "color": {
                "AttributeValueList": [{"S": "red"}],
                "ComparisonOperator": "EQ",
            }
        },
    )
    assert resp["Count"] == 3
    for item in resp["Items"]:
        assert item["color"]["S"] == "red"

def test_dynamodb_query_filter_legacy(ddb):
    """Query with legacy QueryFilter (ComparisonOperator style) returns matching items."""
    table = "intg-ddb-queryfilter"
    ddb.create_table(
        TableName=table,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(5):
        ddb.put_item(TableName=table, Item={
            "pk": {"S": "qf_pk"},
            "sk": {"S": f"sk_{i}"},
            "status": {"S": "active" if i < 3 else "inactive"},
        })

    resp = ddb.query(
        TableName=table,
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": "qf_pk"}},
        QueryFilter={
            "status": {
                "AttributeValueList": [{"S": "active"}],
                "ComparisonOperator": "EQ",
            }
        },
    )
    assert resp["Count"] == 3
    assert resp["ScannedCount"] == 5
    for item in resp["Items"]:
        assert item["status"]["S"] == "active"


# ---------------------------------------------------------------------------
# Terraform compatibility tests
# ---------------------------------------------------------------------------


def test_dynamodb_pay_per_request_provisioned_throughput(ddb):
    """PAY_PER_REQUEST tables must return ProvisionedThroughput with zero values."""
    tname = "tf-compat-ondemand"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        desc = ddb.describe_table(TableName=tname)["Table"]
        pt = desc["ProvisionedThroughput"]
        assert pt["ReadCapacityUnits"] == 0, \
            f"Expected ReadCapacityUnits=0 for PAY_PER_REQUEST, got {pt['ReadCapacityUnits']}"
        assert pt["WriteCapacityUnits"] == 0, \
            f"Expected WriteCapacityUnits=0 for PAY_PER_REQUEST, got {pt['WriteCapacityUnits']}"
    finally:
        ddb.delete_table(TableName=tname)


def test_dynamodb_provisioned_keeps_capacity(ddb):
    """PROVISIONED tables must keep their configured throughput values."""
    tname = "tf-compat-provisioned"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 5},
    )
    try:
        desc = ddb.describe_table(TableName=tname)["Table"]
        pt = desc["ProvisionedThroughput"]
        assert pt["ReadCapacityUnits"] == 10
        assert pt["WriteCapacityUnits"] == 5
    finally:
        ddb.delete_table(TableName=tname)


def test_dynamodb_pay_per_request_gsi_zero_throughput(ddb):
    """GSIs on PAY_PER_REQUEST tables must have zero ProvisionedThroughput."""
    tname = "tf-compat-ondemand-gsi"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsi_key", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi-test",
                "KeySchema": [{"AttributeName": "gsi_key", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    )
    try:
        desc = ddb.describe_table(TableName=tname)["Table"]
        gsis = desc.get("GlobalSecondaryIndexes", [])
        assert len(gsis) == 1, f"Expected 1 GSI, got {len(gsis)}"
        gsi_pt = gsis[0]["ProvisionedThroughput"]
        assert gsi_pt["ReadCapacityUnits"] == 0, \
            f"Expected GSI ReadCapacityUnits=0 for PAY_PER_REQUEST, got {gsi_pt['ReadCapacityUnits']}"
        assert gsi_pt["WriteCapacityUnits"] == 0, \
            f"Expected GSI WriteCapacityUnits=0 for PAY_PER_REQUEST, got {gsi_pt['WriteCapacityUnits']}"
    finally:
        ddb.delete_table(TableName=tname)


def test_dynamodb_update_to_pay_per_request_zeroes_throughput(ddb):
    """Updating billing mode to PAY_PER_REQUEST should zero out throughput."""
    tname = "tf-compat-update-billing"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 5},
    )
    try:
        ddb.update_table(TableName=tname, BillingMode="PAY_PER_REQUEST")
        desc = ddb.describe_table(TableName=tname)["Table"]
        pt = desc["ProvisionedThroughput"]
        assert pt["ReadCapacityUnits"] == 0, \
            f"Expected ReadCapacityUnits=0 after switching to PAY_PER_REQUEST, got {pt['ReadCapacityUnits']}"
        assert pt["WriteCapacityUnits"] == 0, \
            f"Expected WriteCapacityUnits=0 after switching to PAY_PER_REQUEST, got {pt['WriteCapacityUnits']}"
    finally:
        ddb.delete_table(TableName=tname)


# ---------------------------------------------------------------------------
# ExecuteStatement (PartiQL)
# ---------------------------------------------------------------------------

def test_partiql_select_all(ddb):
    """SELECT * FROM table — the IntelliJ use case."""
    tname = "partiql-select-all"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "a"}, "val": {"S": "1"}})
    ddb.put_item(TableName=tname, Item={"pk": {"S": "b"}, "val": {"S": "2"}})

    resp = ddb.execute_statement(Statement=f'SELECT * FROM "{tname}"')
    assert len(resp["Items"]) == 2
    pks = sorted(it["pk"]["S"] for it in resp["Items"])
    assert pks == ["a", "b"]


def test_partiql_select_with_where(ddb):
    """SELECT with WHERE clause and ? parameter binding."""
    tname = "partiql-select-where"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "x"}, "status": {"S": "active"}})
    ddb.put_item(TableName=tname, Item={"pk": {"S": "y"}, "status": {"S": "inactive"}})

    resp = ddb.execute_statement(
        Statement=f'SELECT * FROM "{tname}" WHERE pk = ?',
        Parameters=[{"S": "x"}],
    )
    assert len(resp["Items"]) == 1
    assert resp["Items"][0]["pk"]["S"] == "x"


def test_partiql_select_projection(ddb):
    """SELECT specific columns."""
    tname = "partiql-select-proj"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "k1"}, "a": {"S": "1"}, "b": {"S": "2"}})

    resp = ddb.execute_statement(Statement=f'SELECT pk, a FROM "{tname}"')
    assert len(resp["Items"]) == 1
    item = resp["Items"][0]
    assert "pk" in item
    assert "a" in item
    assert "b" not in item


def test_partiql_insert(ddb):
    """INSERT INTO table VALUE {...}."""
    tname = "partiql-insert"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )

    ddb.execute_statement(
        Statement=f"INSERT INTO \"{tname}\" VALUE {{'pk': ?, 'data': ?}}",
        Parameters=[{"S": "ins1"}, {"S": "hello"}],
    )
    resp = ddb.get_item(TableName=tname, Key={"pk": {"S": "ins1"}})
    assert resp["Item"]["data"]["S"] == "hello"


def test_partiql_insert_duplicate_rejected(ddb):
    """INSERT with duplicate key should fail."""
    tname = "partiql-ins-dup"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "dup"}})

    with pytest.raises(ClientError) as exc:
        ddb.execute_statement(
            Statement=f"INSERT INTO \"{tname}\" VALUE {{'pk': ?}}",
            Parameters=[{"S": "dup"}],
        )
    # Real AWS returns DuplicateItemException — matches the conformance
    # suite's expected error type.
    assert exc.value.response["Error"]["Code"] == "DuplicateItemException"


def test_partiql_update(ddb):
    """UPDATE table SET attr = val WHERE pk = val."""
    tname = "partiql-update"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "u1"}, "status": {"S": "old"}})

    ddb.execute_statement(
        Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ?",
        Parameters=[{"S": "new"}, {"S": "u1"}],
    )
    resp = ddb.get_item(TableName=tname, Key={"pk": {"S": "u1"}})
    assert resp["Item"]["status"]["S"] == "new"


def test_partiql_delete(ddb):
    """DELETE FROM table WHERE pk = val."""
    tname = "partiql-delete"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "d1"}, "val": {"S": "x"}})

    ddb.execute_statement(
        Statement=f'DELETE FROM "{tname}" WHERE pk = ?',
        Parameters=[{"S": "d1"}],
    )
    resp = ddb.get_item(TableName=tname, Key={"pk": {"S": "d1"}})
    assert "Item" not in resp


def _mk_partiql_table(ddb, tname):
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )


def test_partiql_select_multi_predicate_begins_with_not_last(ddb):
    """A predicate AFTER begins_with must still be enforced. Regression: the
    begins_with branch used to `return` inside the WHERE loop, so any condition
    following it was silently ignored (order-dependent wrong results)."""
    tname = "partiql-where-multi"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "a1"}, "name": {"S": "apple"}, "status": {"S": "active"}})
    ddb.put_item(TableName=tname, Item={"pk": {"S": "a2"}, "name": {"S": "apricot"}, "status": {"S": "inactive"}})

    resp = ddb.execute_statement(
        Statement=f"SELECT * FROM \"{tname}\" WHERE begins_with(name, 'ap') AND status = ?",
        Parameters=[{"S": "active"}],
    )
    # Both names begin with 'ap'; only one is active. The trailing status
    # predicate must filter out apricot.
    pks = sorted(it["pk"]["S"] for it in resp["Items"])
    assert pks == ["a1"]


def test_partiql_update_trailing_predicate_after_begins_with_enforced(ddb):
    """UPDATE's non-key predicate after begins_with is a conditional check;
    when it fails the item is left unchanged (ConditionalCheckFailedException)."""
    tname = "partiql-update-multi"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "u1"}, "name": {"S": "apple"}, "status": {"S": "old"}})

    with pytest.raises(ClientError) as exc:
        ddb.execute_statement(
            Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ? AND begins_with(name, 'ap') AND status = ?",
            Parameters=[{"S": "new"}, {"S": "u1"}, {"S": "beta"}],
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    # Item must be untouched.
    got = ddb.get_item(TableName=tname, Key={"pk": {"S": "u1"}})
    assert got["Item"]["status"]["S"] == "old"


def test_partiql_update_returning_all_old(ddb):
    tname = "partiql-ret-allold"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "r1"}, "status": {"S": "old"}})
    resp = ddb.execute_statement(
        Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ? RETURNING ALL OLD *",
        Parameters=[{"S": "new"}, {"S": "r1"}],
    )
    assert resp["Items"] == [{"pk": {"S": "r1"}, "status": {"S": "old"}}]
    assert ddb.get_item(TableName=tname, Key={"pk": {"S": "r1"}})["Item"]["status"]["S"] == "new"


def test_partiql_update_returning_all_new(ddb):
    tname = "partiql-ret-allnew"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "r1"}, "status": {"S": "old"}})
    resp = ddb.execute_statement(
        Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ? RETURNING ALL NEW *",
        Parameters=[{"S": "new"}, {"S": "r1"}],
    )
    assert resp["Items"] == [{"pk": {"S": "r1"}, "status": {"S": "new"}}]


def test_partiql_update_returning_modified(ddb):
    tname = "partiql-ret-mod"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "r1"}, "status": {"S": "old"}, "keep": {"S": "same"}})
    old = ddb.execute_statement(
        Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ? RETURNING MODIFIED OLD *",
        Parameters=[{"S": "new"}, {"S": "r1"}],
    )
    # Only the changed attribute, as it was before.
    assert old["Items"] == [{"status": {"S": "old"}}]
    new = ddb.execute_statement(
        Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ? RETURNING MODIFIED NEW *",
        Parameters=[{"S": "newer"}, {"S": "r1"}],
    )
    assert new["Items"] == [{"status": {"S": "newer"}}]


def test_partiql_delete_returning_all_old(ddb):
    tname = "partiql-del-ret"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "d1"}, "val": {"S": "x"}})
    resp = ddb.execute_statement(
        Statement=f"DELETE FROM \"{tname}\" WHERE pk = ? RETURNING ALL OLD *",
        Parameters=[{"S": "d1"}],
    )
    assert resp["Items"] == [{"pk": {"S": "d1"}, "val": {"S": "x"}}]
    assert "Item" not in ddb.get_item(TableName=tname, Key={"pk": {"S": "d1"}})


def test_partiql_update_missing_item_conditional_check_failed(ddb):
    """AWS: 'If the WHERE clause of the UPDATE statement does not evaluate to
    true for any item, ConditionalCheckFailedException is returned.' No upsert."""
    tname = "partiql-update-missing"
    _mk_partiql_table(ddb, tname)
    with pytest.raises(ClientError) as exc:
        ddb.execute_statement(
            Statement=f"UPDATE \"{tname}\" SET status = ? WHERE pk = ?",
            Parameters=[{"S": "new"}, {"S": "ghost"}],
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert "Item" not in ddb.get_item(TableName=tname, Key={"pk": {"S": "ghost"}})


def test_partiql_update_remove_clause(ddb):
    tname = "partiql-remove"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "u1"}, "a": {"S": "keep"}, "b": {"S": "drop"}})
    ddb.execute_statement(
        Statement=f"UPDATE \"{tname}\" REMOVE b WHERE pk = ?",
        Parameters=[{"S": "u1"}],
    )
    item = ddb.get_item(TableName=tname, Key={"pk": {"S": "u1"}})["Item"]
    assert item["a"]["S"] == "keep"
    assert "b" not in item


def test_partiql_select_in_and_is_missing(ddb):
    """IN membership and IS MISSING / IS NOT MISSING predicates filter rows."""
    tname = "partiql-in-missing"
    _mk_partiql_table(ddb, tname)
    ddb.put_item(TableName=tname, Item={"pk": {"S": "p1"}, "status": {"S": "active"}, "note": {"S": "hi"}})
    ddb.put_item(TableName=tname, Item={"pk": {"S": "p2"}, "status": {"S": "pending"}})
    ddb.put_item(TableName=tname, Item={"pk": {"S": "p3"}, "status": {"S": "closed"}, "note": {"S": "bye"}})

    in_resp = ddb.execute_statement(
        Statement=f"SELECT * FROM \"{tname}\" WHERE status IN ('active', 'pending')",
    )
    assert sorted(it["pk"]["S"] for it in in_resp["Items"]) == ["p1", "p2"]

    missing = ddb.execute_statement(
        Statement=f"SELECT * FROM \"{tname}\" WHERE note IS MISSING",
    )
    assert sorted(it["pk"]["S"] for it in missing["Items"]) == ["p2"]

    not_missing = ddb.execute_statement(
        Statement=f"SELECT * FROM \"{tname}\" WHERE note IS NOT MISSING",
    )
    assert sorted(it["pk"]["S"] for it in not_missing["Items"]) == ["p1", "p3"]


def test_partiql_nonexistent_table(ddb):
    """ExecuteStatement on a nonexistent table should return ResourceNotFoundException."""
    with pytest.raises(ClientError) as exc:
        ddb.execute_statement(Statement='SELECT * FROM "no-such-table-partiql"')
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_partiql_select_where_number(ddb):
    """WHERE clause with numeric comparison."""
    tname = "partiql-num-where"
    try:
        ddb.delete_table(TableName=tname)
    except ClientError:
        pass
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=tname, Item={"pk": {"S": "n1"}, "age": {"N": "25"}})
    ddb.put_item(TableName=tname, Item={"pk": {"S": "n2"}, "age": {"N": "30"}})

    resp = ddb.execute_statement(
        Statement=f'SELECT * FROM "{tname}" WHERE age > ?',
        Parameters=[{"N": "27"}],
    )
    assert len(resp["Items"]) == 1
    assert resp["Items"][0]["pk"]["S"] == "n2"


def test_dynamodb_disabled_stream_shapes(ddb):
    """Captured from AWS: a disabled stream has no StreamSpecification; disabling keeps the last label and ARN."""
    suffix = _uuid_mod.uuid4().hex[:8]
    base = dict(KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}], BillingMode="PAY_PER_REQUEST")
    keys = ("StreamSpecification", "LatestStreamLabel", "LatestStreamArn")
    names = {k: f"strm-{k}-{suffix}" for k in ("nospec", "disabled", "enabled")}
    try:
        ddb.create_table(TableName=names["nospec"], **base)
        created = ddb.create_table(TableName=names["disabled"], StreamSpecification={"StreamEnabled": False},
                                   **base)["TableDescription"]
        assert not any(k in created for k in keys)
        ddb.create_table(TableName=names["enabled"],
                         StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}, **base)
        for key in ("nospec", "disabled"):
            assert not any(k in ddb.describe_table(TableName=names[key])["Table"] for k in keys)
            with pytest.raises(ClientError) as e:
                ddb.update_table(TableName=names[key], StreamSpecification={"StreamEnabled": False})
            assert e.value.response["Error"]["Code"] == "ValidationException"
            assert e.value.response["Error"]["Message"] == f"Table has no stream to disable: TableName: {names[key]}"

        before = ddb.describe_table(TableName=names["enabled"])["Table"]
        updated = ddb.update_table(TableName=names["enabled"],
                                   StreamSpecification={"StreamEnabled": False})["TableDescription"]
        after = ddb.describe_table(TableName=names["enabled"])["Table"]
        for desc in (updated, after):
            assert "StreamSpecification" not in desc
            assert (desc["LatestStreamLabel"], desc["LatestStreamArn"]) == (
                before["LatestStreamLabel"], before["LatestStreamArn"])
    finally:
        for name in names.values():
            with contextlib.suppress(ClientError):
                ddb.delete_table(TableName=name)


def test_dynamodb_stream_arn_stable(ddb):
    """LatestStreamArn should be stable across DescribeTable calls."""
    tname = f"stream-stable-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    desc1 = ddb.describe_table(TableName=tname)["Table"]
    desc2 = ddb.describe_table(TableName=tname)["Table"]
    assert desc1["LatestStreamArn"] == desc2["LatestStreamArn"]
    assert desc1["LatestStreamLabel"] == desc2["LatestStreamLabel"]
    ddb.delete_table(TableName=tname)



def test_ddb_sse_description_shape_matches_aws(ddb, kms_client):
    """CreateTable and UpdateTable must return an AWS-shaped SSEDescription
    (Status + SSEType + KMSMasterKeyArn), not the request's SSESpecification
    (Enabled + KMSMasterKeyId). Regression for #411 — Terraform's waiter hangs
    forever if Status is missing."""
    key_id = kms_client.create_key(Description="ddb-sse-t")["KeyMetadata"]["KeyId"]
    key_arn = f"arn:aws:kms:us-east-1:000000000000:key/{key_id}"
    tname = "t-sse-shape"
    try:
        ddb.delete_table(TableName=tname)
    except Exception:
        pass

    ddb.create_table(
        TableName=tname,
        KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "PK", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        SSESpecification={"Enabled": True, "SSEType": "KMS", "KMSMasterKeyId": key_arn},
    )
    desc = ddb.describe_table(TableName=tname)["Table"]
    sse = desc["SSEDescription"]
    assert sse["Status"] == "ENABLED"
    assert sse["SSEType"] == "KMS"
    assert sse["KMSMasterKeyArn"] == key_arn
    assert "Enabled" not in sse
    assert "KMSMasterKeyId" not in sse

    # UpdateTable with SSESpecification must also produce the right shape.
    ddb.update_table(
        TableName=tname,
        SSESpecification={"Enabled": False},
    )
    sse = ddb.describe_table(TableName=tname)["Table"]["SSEDescription"]
    assert sse["Status"] == "DISABLED"
    ddb.delete_table(TableName=tname)


# ========== from test_dynamodb_kinesis_destination.py ==========
# DDB→Kinesis streaming destination (Enable/Disable/Describe/Update + envelope).

import base64
import json
import time

import pytest
from botocore.exceptions import ClientError


def _make_table(ddb, name):
    try:
        ddb.delete_table(TableName=name)
    except ClientError:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )


def _make_stream(kin, name):
    try:
        kin.delete_stream(StreamName=name)
    except ClientError:
        pass
    kin.create_stream(StreamName=name, ShardCount=1)
    # Streams are ACTIVE immediately in MiniStack, but the DescribeStream call
    # is cheap and keeps the test robust if that ever changes.
    kin.describe_stream(StreamName=name)
    return kin.describe_stream(StreamName=name)["StreamDescription"]["StreamARN"]


def _drain_kinesis(kin, stream_name):
    shards = kin.describe_stream(StreamName=stream_name)["StreamDescription"]["Shards"]
    out = []
    for shard in shards:
        it = kin.get_shard_iterator(
            StreamName=stream_name,
            ShardId=shard["ShardId"],
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]
        for _ in range(5):
            resp = kin.get_records(ShardIterator=it, Limit=1000)
            out.extend(resp.get("Records", []))
            nxt = resp.get("NextShardIterator")
            if not nxt or nxt == it or not resp.get("Records"):
                break
            it = nxt
    return out


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------

def test_enable_returns_active_and_describe_lists_it(ddb, kin):
    _make_table(ddb, "KdsLifecycle")
    arn = _make_stream(kin, "ministack-kds-lifecycle")

    resp = ddb.enable_kinesis_streaming_destination(
        TableName="KdsLifecycle", StreamArn=arn,
    )
    # AWS returns ENABLING immediately; the destination flips to ACTIVE
    # by the time Describe is called.
    assert resp["DestinationStatus"] == "ENABLING"
    assert resp["StreamArn"] == arn
    assert resp["TableName"] == "KdsLifecycle"

    desc = ddb.describe_kinesis_streaming_destination(TableName="KdsLifecycle")
    dests = desc["KinesisDataStreamDestinations"]
    assert len(dests) == 1
    assert dests[0]["StreamArn"] == arn
    assert dests[0]["DestinationStatus"] == "ACTIVE"
    assert dests[0]["ApproximateCreationDateTimePrecision"] == "MILLISECOND"


def test_enable_twice_same_table_and_arn_raises(ddb, kin):
    _make_table(ddb, "KdsDup")
    arn = _make_stream(kin, "ministack-kds-dup")
    ddb.enable_kinesis_streaming_destination(TableName="KdsDup", StreamArn=arn)

    with pytest.raises(ClientError) as ei:
        ddb.enable_kinesis_streaming_destination(TableName="KdsDup", StreamArn=arn)
    assert ei.value.response["Error"]["Code"] == "ValidationException"


def test_enable_requires_existing_table(ddb, kin):
    arn = _make_stream(kin, "ministack-kds-missing")
    with pytest.raises(ClientError) as ei:
        ddb.enable_kinesis_streaming_destination(TableName="ThisTableDoesNotExist", StreamArn=arn)
    assert ei.value.response["Error"]["Code"] == "ResourceNotFoundException"


# ---------------------------------------------------------------------------
# Delivery: item mutations end up as Kinesis records when ACTIVE
# ---------------------------------------------------------------------------

def test_item_mutations_land_in_kinesis_stream(ddb, kin):
    _make_table(ddb, "KdsDeliver")
    arn = _make_stream(kin, "ministack-kds-deliver")
    ddb.enable_kinesis_streaming_destination(TableName="KdsDeliver", StreamArn=arn)

    ddb.put_item(TableName="KdsDeliver", Item={"pk": {"S": "a"}, "val": {"N": "1"}})
    ddb.update_item(
        TableName="KdsDeliver",
        Key={"pk": {"S": "a"}},
        UpdateExpression="SET val = :v",
        ExpressionAttributeValues={":v": {"N": "2"}},
    )
    ddb.delete_item(TableName="KdsDeliver", Key={"pk": {"S": "a"}})

    records = _drain_kinesis(kin, "ministack-kds-deliver")
    assert len(records) == 3

    decoded = []
    for r in records:
        payload = r["Data"]
        # boto3 normalises the base64-encoded Data back into bytes for us
        if isinstance(payload, str):
            payload = base64.b64decode(payload)
        decoded.append(json.loads(payload.decode("utf-8")))

    event_names = [d["eventName"] for d in decoded]
    assert event_names == ["INSERT", "MODIFY", "REMOVE"]
    for d in decoded:
        assert d["eventSource"] == "aws:dynamodb"
        assert d["dynamodb"]["Keys"] == {"pk": {"S": "a"}}


def test_disable_stops_delivery(ddb, kin):
    _make_table(ddb, "KdsDisable")
    arn = _make_stream(kin, "ministack-kds-disable")
    ddb.enable_kinesis_streaming_destination(TableName="KdsDisable", StreamArn=arn)

    ddb.put_item(TableName="KdsDisable", Item={"pk": {"S": "before"}})

    resp = ddb.disable_kinesis_streaming_destination(TableName="KdsDisable", StreamArn=arn)
    # AWS returns DISABLING immediately; storage is DISABLED so Describe
    # below shows the steady-state.
    assert resp["DestinationStatus"] == "DISABLING"

    # Describe still lists the now-DISABLED entry (matches AWS ~24h retention).
    dests = ddb.describe_kinesis_streaming_destination(TableName="KdsDisable")[
        "KinesisDataStreamDestinations"
    ]
    assert len(dests) == 1
    assert dests[0]["DestinationStatus"] == "DISABLED"

    ddb.put_item(TableName="KdsDisable", Item={"pk": {"S": "after"}})

    records = _drain_kinesis(kin, "ministack-kds-disable")
    assert len(records) == 1  # only the pre-disable INSERT


def test_disable_without_active_raises(ddb, kin):
    _make_table(ddb, "KdsNoActive")
    arn = _make_stream(kin, "ministack-kds-no-active")
    with pytest.raises(ClientError) as ei:
        ddb.disable_kinesis_streaming_destination(TableName="KdsNoActive", StreamArn=arn)
    assert ei.value.response["Error"]["Code"] == "ValidationException"


# ---------------------------------------------------------------------------
# Update
# ---------------------------------------------------------------------------

def test_update_precision(ddb, kin):
    _make_table(ddb, "KdsUpdate")
    arn = _make_stream(kin, "ministack-kds-update")
    ddb.enable_kinesis_streaming_destination(TableName="KdsUpdate", StreamArn=arn)

    resp = ddb.update_kinesis_streaming_destination(
        TableName="KdsUpdate",
        StreamArn=arn,
        UpdateKinesisStreamingConfiguration={
            "ApproximateCreationDateTimePrecision": "MICROSECOND",
        },
    )
    # AWS returns UPDATING immediately; Describe below shows steady-state ACTIVE.
    assert resp["DestinationStatus"] == "UPDATING"
    assert (
        resp["UpdateKinesisStreamingConfiguration"]["ApproximateCreationDateTimePrecision"]
        == "MICROSECOND"
    )

    dests = ddb.describe_kinesis_streaming_destination(TableName="KdsUpdate")[
        "KinesisDataStreamDestinations"
    ]
    assert dests[0]["ApproximateCreationDateTimePrecision"] == "MICROSECOND"


def test_update_rejects_invalid_precision(ddb, kin):
    """boto3 catches `NANOSECOND` client-side via enum validation, so we hit
    the server with a raw HTTP POST to verify the server-side ValidationException
    actually fires (not just the SDK)."""
    import urllib.error
    import urllib.request

    _make_table(ddb, "KdsUpdateInvalid")
    arn = _make_stream(kin, "ministack-kds-update-invalid")
    ddb.enable_kinesis_streaming_destination(TableName="KdsUpdateInvalid", StreamArn=arn)

    body = json.dumps({
        "TableName": "KdsUpdateInvalid",
        "StreamArn": arn,
        "UpdateKinesisStreamingConfiguration": {"ApproximateCreationDateTimePrecision": "NANOSECOND"},
    }).encode("utf-8")
    req = urllib.request.Request(
        f"{_ENDPOINT}/",
        data=body,
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "DynamoDB_20120810.UpdateKinesisStreamingDestination",
        },
        method="POST",
    )
    try:
        urllib.request.urlopen(req)
        pytest.fail("Expected server to reject NANOSECOND precision")
    except urllib.error.HTTPError as e:
        assert e.code == 400
        err_body = json.loads(e.read().decode("utf-8"))
        assert err_body.get("__type", "").endswith("ValidationException")


# ---------------------------------------------------------------------------
# Cleanup on table delete
# ---------------------------------------------------------------------------

def test_delete_table_removes_destinations(ddb, kin):
    _make_table(ddb, "KdsAutoclean")
    arn = _make_stream(kin, "ministack-kds-autoclean")
    ddb.enable_kinesis_streaming_destination(TableName="KdsAutoclean", StreamArn=arn)

    ddb.delete_table(TableName="KdsAutoclean")
    # After a fresh CreateTable there should be zero destinations.
    _make_table(ddb, "KdsAutoclean")
    dests = ddb.describe_kinesis_streaming_destination(TableName="KdsAutoclean")[
        "KinesisDataStreamDestinations"
    ]
    assert dests == []


# ---------------------------------------------------------------------------
# Order stability (smoke)
# ---------------------------------------------------------------------------

def test_multiple_puts_land_in_order(ddb, kin):
    _make_table(ddb, "KdsOrder")
    arn = _make_stream(kin, "ministack-kds-order")
    ddb.enable_kinesis_streaming_destination(TableName="KdsOrder", StreamArn=arn)

    for i in range(5):
        ddb.put_item(TableName="KdsOrder", Item={"pk": {"S": f"k{i}"}})

    # Short sleep to make sure arrival timestamps settle (not strictly needed).
    time.sleep(0.05)
    records = _drain_kinesis(kin, "ministack-kds-order")
    assert len(records) == 5
    decoded = [
        json.loads(
            (base64.b64decode(r["Data"]) if isinstance(r["Data"], str) else r["Data"]).decode("utf-8")
        )
        for r in records
    ]
    keys = [d["dynamodb"]["Keys"]["pk"]["S"] for d in decoded]
    assert keys == [f"k{i}" for i in range(5)]


# ---------------------------------------------------------------------------
# Legacy Expected API tests (issue #563)
# ---------------------------------------------------------------------------


def test_dynamodb_put_item_expected_exists_false(ddb):
    """PutItem with Expected {Exists: false} blocks overwrites."""
    table = "intg-ddb-expected"
    try:
        ddb.delete_table(TableName=table)
    except ClientError:
        pass
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    # First put succeeds — item does not exist
    ddb.put_item(
        TableName=table,
        Item={"pk": {"S": "exp1"}, "val": {"S": "first"}},
        Expected={"pk": {"Exists": False}},
    )
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "exp1"}})
    assert resp["Item"]["val"]["S"] == "first"

    # Second put fails — item already exists
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "exp1"}, "val": {"S": "second"}},
            Expected={"pk": {"Exists": False}},
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_dynamodb_put_item_expected_value_eq(ddb):
    """PutItem with Expected {Value: ...} shorthand (EQ check)."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_val"}, "status": {"S": "draft"}})
    # Should succeed — status matches
    ddb.put_item(
        TableName=table,
        Item={"pk": {"S": "exp_val"}, "status": {"S": "published"}},
        Expected={"status": {"Value": {"S": "draft"}}},
    )
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "exp_val"}})
    assert resp["Item"]["status"]["S"] == "published"

    # Should fail — status is now "published", not "draft"
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "exp_val"}, "status": {"S": "archived"}},
            Expected={"status": {"Value": {"S": "draft"}}},
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_dynamodb_put_item_expected_comparison_operator(ddb):
    """PutItem with Expected using full ComparisonOperator form."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_comp"}, "count": {"N": "5"}})
    # LE: count <= 10 → should succeed
    ddb.put_item(
        TableName=table,
        Item={"pk": {"S": "exp_comp"}, "count": {"N": "10"}},
        Expected={"count": {"ComparisonOperator": "LE", "AttributeValueList": [{"N": "10"}]}},
    )
    # GT: count > 100 → should fail (count is 10)
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "exp_comp"}, "count": {"N": "20"}},
            Expected={"count": {"ComparisonOperator": "GT", "AttributeValueList": [{"N": "100"}]}},
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_dynamodb_delete_item_expected(ddb):
    """DeleteItem with Expected condition."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_del"}, "status": {"S": "inactive"}})
    # Should fail — status is not "active"
    with pytest.raises(ClientError) as exc:
        ddb.delete_item(
            TableName=table,
            Key={"pk": {"S": "exp_del"}},
            Expected={"status": {"Value": {"S": "active"}}},
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    # Item should still exist
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "exp_del"}})
    assert "Item" in resp

    # Should succeed — status matches
    ddb.delete_item(
        TableName=table,
        Key={"pk": {"S": "exp_del"}},
        Expected={"status": {"Value": {"S": "inactive"}}},
    )
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "exp_del"}})
    assert "Item" not in resp


def test_dynamodb_update_item_expected(ddb):
    """UpdateItem with Expected condition."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_upd"}, "ver": {"N": "1"}})
    # Optimistic locking — update only if ver == 1
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "exp_upd"}},
        UpdateExpression="SET ver = :newver",
        ExpressionAttributeValues={":newver": {"N": "2"}},
        Expected={"ver": {"Value": {"N": "1"}}},
    )
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "exp_upd"}})
    assert resp["Item"]["ver"]["N"] == "2"

    # Should fail — ver is now 2, not 1
    with pytest.raises(ClientError) as exc:
        ddb.update_item(
            TableName=table,
            Key={"pk": {"S": "exp_upd"}},
            UpdateExpression="SET ver = :newver",
            ExpressionAttributeValues={":newver": {"N": "3"}},
            Expected={"ver": {"Value": {"N": "1"}}},
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_dynamodb_expected_conditional_operator_or(ddb):
    """Expected with ConditionalOperator=OR — passes if any condition is true."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_or"}, "a": {"S": "x"}, "b": {"S": "y"}})
    # a == "x" OR b == "z" → should pass (a matches)
    ddb.put_item(
        TableName=table,
        Item={"pk": {"S": "exp_or"}, "a": {"S": "x"}, "b": {"S": "y"}},
        Expected={
            "a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]},
            "b": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "z"}]},
        },
        ConditionalOperator="OR",
    )


def test_dynamodb_expected_between(ddb):
    """Expected with BETWEEN operator."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_btwn"}, "score": {"N": "75"}})
    # score BETWEEN 50 AND 100 → should pass
    ddb.put_item(
        TableName=table,
        Item={"pk": {"S": "exp_btwn"}, "score": {"N": "80"}},
        Expected={
            "score": {
                "ComparisonOperator": "BETWEEN",
                "AttributeValueList": [{"N": "50"}, {"N": "100"}],
            }
        },
    )
    # score BETWEEN 90 AND 100 → should fail (score is 80)
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "exp_btwn"}, "score": {"N": "85"}},
            Expected={
                "score": {
                    "ComparisonOperator": "BETWEEN",
                    "AttributeValueList": [{"N": "90"}, {"N": "100"}],
                }
            },
        )
    assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_dynamodb_expected_in(ddb):
    """Expected with IN operator."""
    table = "intg-ddb-expected"
    ddb.put_item(TableName=table, Item={"pk": {"S": "exp_in"}, "status": {"S": "active"}})
    # status IN ("active", "pending") → should pass
    ddb.put_item(
        TableName=table,
        Item={"pk": {"S": "exp_in"}, "status": {"S": "active"}},
        Expected={
            "status": {
                "ComparisonOperator": "IN",
                "AttributeValueList": [{"S": "active"}, {"S": "pending"}],
            }
        },
    )


def test_dynamodb_expected_mutually_exclusive_with_condition_expression(ddb):
    """Expected and ConditionExpression cannot be used together."""
    table = "intg-ddb-expected"
    with pytest.raises(ClientError) as exc:
        ddb.put_item(
            TableName=table,
            Item={"pk": {"S": "exp_excl"}},
            Expected={"pk": {"Exists": False}},
            ConditionExpression="attribute_not_exists(pk)",
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"


# ---------------------------------------------------------------------------
# Legacy KeyConditions API tests (issue #563)
# ---------------------------------------------------------------------------


def test_dynamodb_query_key_conditions_basic(ddb):
    """Query with legacy KeyConditions on partition key only."""
    table = "intg-ddb-keycond"
    try:
        ddb.delete_table(TableName=table)
    except ClientError:
        pass
    ddb.create_table(
        TableName=table,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    for i in range(5):
        ddb.put_item(TableName=table, Item={
            "pk": {"S": "kc_pk"},
            "sk": {"S": f"sk_{i:03d}"},
            "data": {"S": f"val_{i}"},
        })
    # Add items with different PK to ensure filtering works
    ddb.put_item(TableName=table, Item={"pk": {"S": "other_pk"}, "sk": {"S": "sk_000"}, "data": {"S": "other"}})

    resp = ddb.query(
        TableName=table,
        KeyConditions={
            "pk": {
                "AttributeValueList": [{"S": "kc_pk"}],
                "ComparisonOperator": "EQ",
            },
        },
    )
    assert resp["Count"] == 5
    assert all(item["pk"]["S"] == "kc_pk" for item in resp["Items"])


def test_dynamodb_query_key_conditions_sort_key_begins_with(ddb):
    """Query with KeyConditions using BEGINS_WITH on sort key."""
    table = "intg-ddb-keycond"
    resp = ddb.query(
        TableName=table,
        KeyConditions={
            "pk": {
                "AttributeValueList": [{"S": "kc_pk"}],
                "ComparisonOperator": "EQ",
            },
            "sk": {
                "AttributeValueList": [{"S": "sk_00"}],
                "ComparisonOperator": "BEGINS_WITH",
            },
        },
    )
    # sk_000, sk_001, sk_002, sk_003, sk_004 all start with "sk_00"
    assert resp["Count"] == 5


def test_dynamodb_query_key_conditions_sort_key_between(ddb):
    """Query with KeyConditions using BETWEEN on sort key."""
    table = "intg-ddb-keycond"
    resp = ddb.query(
        TableName=table,
        KeyConditions={
            "pk": {
                "AttributeValueList": [{"S": "kc_pk"}],
                "ComparisonOperator": "EQ",
            },
            "sk": {
                "AttributeValueList": [{"S": "sk_001"}, {"S": "sk_003"}],
                "ComparisonOperator": "BETWEEN",
            },
        },
    )
    assert resp["Count"] == 3
    sks = [item["sk"]["S"] for item in resp["Items"]]
    assert sks == ["sk_001", "sk_002", "sk_003"]


def test_dynamodb_query_key_conditions_sort_key_lt(ddb):
    """Query with KeyConditions using LT on sort key."""
    table = "intg-ddb-keycond"
    resp = ddb.query(
        TableName=table,
        KeyConditions={
            "pk": {
                "AttributeValueList": [{"S": "kc_pk"}],
                "ComparisonOperator": "EQ",
            },
            "sk": {
                "AttributeValueList": [{"S": "sk_002"}],
                "ComparisonOperator": "LT",
            },
        },
    )
    assert resp["Count"] == 2
    sks = [item["sk"]["S"] for item in resp["Items"]]
    assert sks == ["sk_000", "sk_001"]


def test_dynamodb_query_key_conditions_mutually_exclusive(ddb):
    """KeyConditions and KeyConditionExpression cannot be used together."""
    table = "intg-ddb-keycond"
    with pytest.raises(ClientError) as exc:
        ddb.query(
            TableName=table,
            KeyConditionExpression="pk = :pk",
            ExpressionAttributeValues={":pk": {"S": "kc_pk"}},
            KeyConditions={
                "pk": {
                    "AttributeValueList": [{"S": "kc_pk"}],
                    "ComparisonOperator": "EQ",
                },
            },
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_query_key_conditions_with_query_filter(ddb):
    """KeyConditions can be used together with legacy QueryFilter."""
    table = "intg-ddb-keycond"
    # Add items with a "status" attribute for filtering
    for i in range(4):
        ddb.put_item(TableName=table, Item={
            "pk": {"S": "kc_filt"},
            "sk": {"S": f"f_{i:03d}"},
            "status": {"S": "active" if i < 2 else "inactive"},
        })

    resp = ddb.query(
        TableName=table,
        KeyConditions={
            "pk": {
                "AttributeValueList": [{"S": "kc_filt"}],
                "ComparisonOperator": "EQ",
            },
        },
        QueryFilter={
            "status": {
                "AttributeValueList": [{"S": "active"}],
                "ComparisonOperator": "EQ",
            },
        },
    )
    assert resp["Count"] == 2
    assert resp["ScannedCount"] == 4
    for item in resp["Items"]:
        assert item["status"]["S"] == "active"


# ---------------------------------------------------------------------------
# Legacy AttributeUpdates (UpdateItem)
# ---------------------------------------------------------------------------

def test_dynamodb_attribute_updates_put(ddb):
    """PUT action sets attributes on a new and existing item."""
    table = f"t_attr_upd_put_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )

    # Create item via AttributeUpdates (upsert)
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={
            "name": {"Action": "PUT", "Value": {"S": "alice"}},
            "age": {"Action": "PUT", "Value": {"N": "30"}},
        },
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert item["name"] == {"S": "alice"}
    assert item["age"] == {"N": "30"}

    # Update existing item
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={
            "name": {"Action": "PUT", "Value": {"S": "bob"}},
        },
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert item["name"] == {"S": "bob"}
    assert item["age"] == {"N": "30"}  # unchanged


def test_dynamodb_attribute_updates_delete(ddb):
    """DELETE action removes an attribute or subtracts from a set."""
    table = f"t_attr_upd_del_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=table, Item={
        "pk": {"S": "k1"},
        "color": {"S": "red"},
        "tags": {"SS": ["a", "b", "c"]},
    })

    # DELETE without Value → remove attribute
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={"color": {"Action": "DELETE"}},
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert "color" not in item

    # DELETE with Value → subtract from set
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={"tags": {"Action": "DELETE", "Value": {"SS": ["b"]}}},
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert sorted(item["tags"]["SS"]) == ["a", "c"]


def test_dynamodb_attribute_updates_add(ddb):
    """ADD action increments a number or adds to a set."""
    table = f"t_attr_upd_add_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=table, Item={
        "pk": {"S": "k1"},
        "counter": {"N": "10"},
        "tags": {"SS": ["a"]},
    })

    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={
            "counter": {"Action": "ADD", "Value": {"N": "5"}},
            "tags": {"Action": "ADD", "Value": {"SS": ["b", "c"]}},
        },
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert item["counter"] == {"N": "15"}
    assert sorted(item["tags"]["SS"]) == ["a", "b", "c"]

    # ADD on non-existent numeric attribute → starts from 0
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={"new_num": {"Action": "ADD", "Value": {"N": "7"}}},
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert item["new_num"] == {"N": "7"}


def test_dynamodb_attribute_updates_mutually_exclusive_with_update_expression(ddb):
    """AttributeUpdates and UpdateExpression cannot be used together."""
    table = f"t_attr_upd_excl_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    with pytest.raises(ClientError) as exc_info:
        ddb.update_item(
            TableName=table,
            Key={"pk": {"S": "k1"}},
            UpdateExpression="SET #n = :v",
            ExpressionAttributeNames={"#n": "name"},
            ExpressionAttributeValues={":v": {"S": "x"}},
            AttributeUpdates={"name": {"Action": "PUT", "Value": {"S": "y"}}},
        )
    assert exc_info.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_attribute_updates_default_action_is_put(ddb):
    """When Action is omitted it defaults to PUT."""
    table = f"t_attr_upd_dflt_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.update_item(
        TableName=table,
        Key={"pk": {"S": "k1"}},
        AttributeUpdates={"name": {"Value": {"S": "alice"}}},
    )
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "k1"}})["Item"]
    assert item["name"] == {"S": "alice"}


def test_dynamodb_attribute_updates_delete_with_value_on_non_set_raises(ddb):
    """DELETE with a Value where the existing attribute is not a set must fail."""
    table = f"t_attr_upd_del_invalid_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=table, Item={"pk": {"S": "k1"}, "name": {"S": "alice"}})

    with pytest.raises(ClientError) as exc_info:
        ddb.update_item(
            TableName=table,
            Key={"pk": {"S": "k1"}},
            AttributeUpdates={"name": {"Action": "DELETE", "Value": {"SS": ["x"]}}},
        )
    assert exc_info.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_attribute_updates_add_on_string_attribute_raises(ddb):
    """ADD applied to an existing String attribute must fail (Number/set only)."""
    table = f"t_attr_upd_add_invalid_{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(TableName=table, Item={"pk": {"S": "k1"}, "name": {"S": "alice"}})

    with pytest.raises(ClientError) as exc_info:
        ddb.update_item(
            TableName=table,
            Key={"pk": {"S": "k1"}},
            AttributeUpdates={"name": {"Action": "ADD", "Value": {"N": "1"}}},
        )
    assert exc_info.value.response["Error"]["Code"] == "ValidationException"


# ---------------------------------------------------------------------------
# UpdateExpression arithmetic + if_not_exists (issue #648)
# ---------------------------------------------------------------------------

def _make_counter_table(ddb, name):
    ddb.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "PK", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )


def test_dynamodb_update_if_not_exists_minus_in_outer_parens(ddb):
    """Regression for #648: `SET v = (if_not_exists(v, :d) - :amt)` lost the
    arithmetic and assigned the resolved value directly. The outer parens
    pinned every token to depth>0, so the top-level operator scan skipped
    the `-` and silently dropped the subtraction.
    """
    table = "if-not-exists-minus-parens"
    _make_counter_table(ddb, table)
    try:
        ddb.put_item(TableName=table, Item={"PK": {"S": "x"}, "v": {"N": "10000"}})
        ddb.update_item(
            TableName=table,
            Key={"PK": {"S": "x"}},
            UpdateExpression="SET #v = (if_not_exists(#v, :d) - :amt)",
            ExpressionAttributeNames={"#v": "v"},
            ExpressionAttributeValues={":d": {"N": "0"}, ":amt": {"N": "3000"}},
        )
        got = ddb.get_item(TableName=table, Key={"PK": {"S": "x"}})["Item"]["v"]
        assert got == {"N": "7000"}
    finally:
        ddb.delete_table(TableName=table)


def test_dynamodb_update_if_not_exists_plus_in_outer_parens(ddb):
    """Same shape with `+` rather than `-` — both PLUS and MINUS go through
    the same operator-scan branch, so both need the outer-paren strip.
    """
    table = "if-not-exists-plus-parens"
    _make_counter_table(ddb, table)
    try:
        ddb.put_item(TableName=table, Item={"PK": {"S": "x"}, "v": {"N": "100"}})
        ddb.update_item(
            TableName=table,
            Key={"PK": {"S": "x"}},
            UpdateExpression="SET #v = (if_not_exists(#v, :d) + :amt)",
            ExpressionAttributeNames={"#v": "v"},
            ExpressionAttributeValues={":d": {"N": "0"}, ":amt": {"N": "42"}},
        )
        got = ddb.get_item(TableName=table, Key={"PK": {"S": "x"}})["Item"]["v"]
        assert got == {"N": "142"}
    finally:
        ddb.delete_table(TableName=table)


def test_dynamodb_update_if_not_exists_arithmetic_when_attribute_missing(ddb):
    """When the attribute doesn't exist yet, `if_not_exists` resolves to the
    default and the arithmetic still applies: `0 - 3000 = -3000`.
    """
    table = "if-not-exists-arith-missing"
    _make_counter_table(ddb, table)
    try:
        ddb.put_item(TableName=table, Item={"PK": {"S": "x"}})  # no `v`
        ddb.update_item(
            TableName=table,
            Key={"PK": {"S": "x"}},
            UpdateExpression="SET #v = (if_not_exists(#v, :d) - :amt)",
            ExpressionAttributeNames={"#v": "v"},
            ExpressionAttributeValues={":d": {"N": "0"}, ":amt": {"N": "3000"}},
        )
        got = ddb.get_item(TableName=table, Key={"PK": {"S": "x"}})["Item"]["v"]
        assert got == {"N": "-3000"}
    finally:
        ddb.delete_table(TableName=table)


def test_dynamodb_update_arithmetic_without_outer_parens_still_works(ddb):
    """Sanity: the pre-existing no-outer-parens form must keep working too —
    `SET v = if_not_exists(v, :d) - :amt`.
    """
    table = "if-not-exists-no-parens"
    _make_counter_table(ddb, table)
    try:
        ddb.put_item(TableName=table, Item={"PK": {"S": "x"}, "v": {"N": "10"}})
        ddb.update_item(
            TableName=table,
            Key={"PK": {"S": "x"}},
            UpdateExpression="SET #v = if_not_exists(#v, :d) - :amt",
            ExpressionAttributeNames={"#v": "v"},
            ExpressionAttributeValues={":d": {"N": "0"}, ":amt": {"N": "3"}},
        )
        got = ddb.get_item(TableName=table, Key={"PK": {"S": "x"}})["Item"]["v"]
        assert got == {"N": "7"}
    finally:
        ddb.delete_table(TableName=table)


def test_dynamodb_update_nested_parens_do_not_flatten_two_groups(ddb):
    """`(a) + (b)` must NOT be flattened by the outer-paren strip — the
    opening LPAREN doesn't match the final RPAREN. Numeric value of
    `(:left) + (:right)` should be 10.
    """
    table = "nested-parens-two-groups"
    _make_counter_table(ddb, table)
    try:
        ddb.put_item(TableName=table, Item={"PK": {"S": "x"}})
        ddb.update_item(
            TableName=table,
            Key={"PK": {"S": "x"}},
            UpdateExpression="SET v = (:left) + (:right)",
            ExpressionAttributeValues={":left": {"N": "3"}, ":right": {"N": "7"}},
        )
        got = ddb.get_item(TableName=table, Key={"PK": {"S": "x"}})["Item"]["v"]
        assert got == {"N": "10"}
    finally:
        ddb.delete_table(TableName=table)




# ---------------------------------------------------------------------------
# Contributor Insights, Resource Policies, Export/Import
# Added for DynamoDB conformance — previously unsupported by ministack.
# Behavior verified against botocore service-2.json (2012-08-10).
# ---------------------------------------------------------------------------

def _ci_table(ddb, name):
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    return ddb.describe_table(TableName=name)["Table"]["TableArn"]


def test_dynamodb_contributor_insights_lifecycle(ddb):
    name = "ci-table"
    _ci_table(ddb, name)
    try:
        # Default state: DISABLED, empty rule list.
        d = ddb.describe_contributor_insights(TableName=name)
        assert d["ContributorInsightsStatus"] == "DISABLED"
        assert d["ContributorInsightsRuleList"] == []

        # ENABLE → returns ENABLING; next describe transitions to ENABLED.
        u = ddb.update_contributor_insights(TableName=name, ContributorInsightsAction="ENABLE")
        assert u["ContributorInsightsStatus"] == "ENABLING"
        d = ddb.describe_contributor_insights(TableName=name)
        assert d["ContributorInsightsStatus"] == "ENABLED"

        # List includes our table.
        lst = ddb.list_contributor_insights()
        names = [s["TableName"] for s in lst.get("ContributorInsightsSummaries", [])]
        assert name in names

        # DISABLE.
        u = ddb.update_contributor_insights(TableName=name, ContributorInsightsAction="DISABLE")
        assert u["ContributorInsightsStatus"] == "DISABLING"
        d = ddb.describe_contributor_insights(TableName=name)
        assert d["ContributorInsightsStatus"] == "DISABLED"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_contributor_insights_invalid_action(ddb):
    name = "ci-bad-action"
    _ci_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.update_contributor_insights(TableName=name, ContributorInsightsAction="TOGGLE")
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_contributor_insights_unknown_table(ddb):
    with pytest.raises(ClientError) as e:
        ddb.describe_contributor_insights(TableName="nope-ci")
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_dynamodb_resource_policy_put_get_delete(ddb):
    name = "rp-table"
    arn = _ci_table(ddb, name)
    try:
        policy = json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::000000000000:role/r"},
                "Action": ["dynamodb:GetItem"],
                "Resource": [arn],
            }],
        })
        r = ddb.put_resource_policy(ResourceArn=arn, Policy=policy)
        rev = r["RevisionId"]
        assert rev

        g = ddb.get_resource_policy(ResourceArn=arn)
        assert g["Policy"] == json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::000000000000:role/r"},
                "Action": "dynamodb:GetItem",
                "Resource": [arn],
            }],
        }, separators=(",", ":"))
        assert g["RevisionId"] == rev

        # Conditional update with wrong expected revision -> PolicyNotFoundException.
        with pytest.raises(ClientError) as e:
            ddb.put_resource_policy(ResourceArn=arn, Policy=policy, ExpectedRevisionId="not-a-real-rev")
        assert e.value.response["Error"]["Code"] == "PolicyNotFoundException"

        # NO_POLICY revision against existing policy -> PolicyNotFoundException.
        with pytest.raises(ClientError) as e:
            ddb.put_resource_policy(ResourceArn=arn, Policy=policy, ExpectedRevisionId="NO_POLICY")
        assert e.value.response["Error"]["Code"] == "PolicyNotFoundException"

        # Correct expected revision succeeds and returns new revision.
        assert ddb.put_resource_policy(ResourceArn=arn, Policy=policy, ExpectedRevisionId=rev)["RevisionId"] == rev
        r2 = ddb.put_resource_policy(ResourceArn=arn, Policy=policy.replace("GetItem", "Query"), ExpectedRevisionId=rev)
        assert r2["RevisionId"] != rev

        # Delete returns the deleted revision.
        d = ddb.delete_resource_policy(ResourceArn=arn)
        assert d["RevisionId"] == r2["RevisionId"]

        # Get on missing policy -> PolicyNotFoundException.
        with pytest.raises(ClientError) as e:
            ddb.get_resource_policy(ResourceArn=arn)
        assert e.value.response["Error"]["Code"] == "PolicyNotFoundException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_resource_policy_unknown_arn(ddb):
    fake_arn = "arn:aws:dynamodb:us-east-1:000000000000:table/does-not-exist-rp"
    with pytest.raises(ClientError) as e:
        ddb.get_resource_policy(ResourceArn=fake_arn)
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as e:
        ddb.put_resource_policy(ResourceArn=fake_arn, Policy="{}")
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_dynamodb_table_arn_scope_does_not_fallback_to_local_table(ddb):
    name = "arn-scope-table"
    arn = _ci_table(ddb, name)
    try:
        assert ddb.describe_contributor_insights(TableName=arn)["TableName"] == name

        wrong_region = arn.replace(":us-east-1:", ":us-west-2:")
        wrong_account = arn.replace(":000000000000:", ":111111111111:")
        for bad_ref in (wrong_region, wrong_account):
            with pytest.raises(ClientError) as e:
                ddb.tag_resource(ResourceArn=bad_ref, Tags=[{"Key": "env", "Value": "test"}])
            assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"

            with pytest.raises(ClientError) as e:
                ddb.list_tags_of_resource(ResourceArn=bad_ref)
            assert e.value.response["Error"]["Code"] == "AccessDeniedException"

            with pytest.raises(ClientError) as e:
                ddb.describe_contributor_insights(TableName=bad_ref)
            assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"

            with pytest.raises(ClientError) as e:
                ddb.put_resource_policy(ResourceArn=bad_ref, Policy="{}")
            assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"

            with pytest.raises(ClientError) as e:
                ddb.export_table_to_point_in_time(TableArn=bad_ref, S3Bucket="bucket")
            assert e.value.response["Error"]["Code"] == "TableNotFoundException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_table_arn_accepts_multi_segment_region():
    ddb = _ddb_client("us-gov-west-1")
    name = f"arn-region-{_uuid_mod.uuid4().hex[:8]}"
    try:
        created = ddb.create_table(
            TableName=name,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        arn = created["TableDescription"]["TableArn"]
        assert ":us-gov-west-1:" in arn

        ddb.tag_resource(ResourceArn=arn, Tags=[{"Key": "env", "Value": "test"}])
        tags = ddb.list_tags_of_resource(ResourceArn=arn)["Tags"]
        assert {"Key": "env", "Value": "test"} in tags
    finally:
        try:
            ddb.delete_table(TableName=name)
        except Exception:
            pass


def test_dynamodb_export_table_to_point_in_time(ddb):
    name = "exp-table"
    arn = _ci_table(ddb, name)
    try:
        r = ddb.export_table_to_point_in_time(TableArn=arn, S3Bucket="my-bucket")
        desc = r["ExportDescription"]
        assert desc["TableArn"] == arn
        assert desc["S3Bucket"] == "my-bucket"
        assert desc["ExportStatus"] == "IN_PROGRESS"
        export_arn = desc["ExportArn"]

        # Export flips to COMPLETED only after the IN_PROGRESS grace window
        # (MINISTACK_DDB_EXPORT_COMPLETE_AFTER_SEC, default 1s) — matches real
        # AWS, which reports IN_PROGRESS at submit time.
        time.sleep(1.2)
        d = ddb.describe_export(ExportArn=export_arn)
        assert d["ExportDescription"]["ExportArn"] == export_arn
        assert d["ExportDescription"]["ExportStatus"] == "COMPLETED"

        lst = ddb.list_exports(TableArn=arn)
        arns = [s["ExportArn"] for s in lst["ExportSummaries"]]
        assert export_arn in arns

        # Idempotency: same ClientToken returns the same export.
        token = "client-token-123"
        a = ddb.export_table_to_point_in_time(TableArn=arn, S3Bucket="my-bucket", ClientToken=token)
        b = ddb.export_table_to_point_in_time(TableArn=arn, S3Bucket="my-bucket", ClientToken=token)
        assert a["ExportDescription"]["ExportArn"] == b["ExportDescription"]["ExportArn"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_describe_export_not_found(ddb):
    with pytest.raises(ClientError) as e:
        ddb.describe_export(ExportArn="arn:aws:dynamodb:us-east-1:000000000000:table/x/export/nope")
    assert e.value.response["Error"]["Code"] == "ExportNotFoundException"


def test_dynamodb_export_unknown_table(ddb):
    fake_arn = "arn:aws:dynamodb:us-east-1:000000000000:table/does-not-exist-export"
    with pytest.raises(ClientError) as e:
        ddb.export_table_to_point_in_time(TableArn=fake_arn, S3Bucket="b")
    assert e.value.response["Error"]["Code"] == "TableNotFoundException"


def test_dynamodb_import_table(ddb):
    name = "imp-table"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    r = ddb.import_table(
        S3BucketSource={"S3Bucket": "import-src"},
        InputFormat="DYNAMODB_JSON",
        TableCreationParameters={
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
        },
    )
    desc = r["ImportTableDescription"]
    assert desc["ImportStatus"] in ("IN_PROGRESS", "COMPLETED")
    assert desc["InputFormat"] == "DYNAMODB_JSON"
    arn = desc["ImportArn"]
    try:
        d = ddb.describe_import(ImportArn=arn)
        assert d["ImportTableDescription"]["ImportArn"] == arn
        lst = ddb.list_imports()
        arns = [s["ImportArn"] for s in lst["ImportSummaryList"]]
        assert arn in arns
    finally:
        ddb.delete_table(TableName=name)


def _await_import(ddb, arn, attempts=40):
    for _ in range(attempts):
        desc = ddb.describe_import(ImportArn=arn)["ImportTableDescription"]
        if desc["ImportStatus"] != "IN_PROGRESS":
            return desc
        time.sleep(0.3)
    raise AssertionError(f"import {arn} never left IN_PROGRESS")


def test_dynamodb_import_table_csv_writes_the_rows(ddb, s3):
    """The rows of the CSV source reach the table.

    The submit response reports zeros while the import is IN_PROGRESS, and the
    counters land with the terminal status. A key column takes the type its
    AttributeDefinition declares; every other column is imported as a string.
    """
    suffix = _uuid_mod.uuid4().hex[:8]
    bucket, name = f"imp-csv-{suffix}", f"imp-csv-table-{suffix}"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="rows/data.csv", Body=b"ID,name\n1,Alice\n2,Bob\n")
    try:
        submitted = ddb.import_table(
            S3BucketSource={"S3Bucket": bucket, "S3KeyPrefix": "rows/"},
            InputFormat="CSV",
            TableCreationParameters={
                "TableName": name,
                "KeySchema": [{"AttributeName": "ID", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "ID", "AttributeType": "N"}],
                "BillingMode": "PAY_PER_REQUEST",
            },
        )["ImportTableDescription"]
        assert (submitted["ImportStatus"], submitted["ProcessedItemCount"],
                submitted["ImportedItemCount"]) == ("IN_PROGRESS", 0, 0)

        desc = _await_import(ddb, submitted["ImportArn"])
        assert desc["ImportStatus"] == "COMPLETED"
        assert (desc["ProcessedItemCount"], desc["ImportedItemCount"],
                desc["ErrorCount"]) == (2, 2, 0)
        assert desc["ProcessedSizeBytes"] == 22

        items = sorted(ddb.scan(TableName=name)["Items"], key=lambda i: i["ID"]["N"])
        assert items == [
            {"ID": {"N": "1"}, "name": {"S": "Alice"}},
            {"ID": {"N": "2"}, "name": {"S": "Bob"}},
        ]
    finally:
        with contextlib.suppress(ClientError):
            ddb.delete_table(TableName=name)


def test_dynamodb_import_table_missing_source_fails(ddb):
    """A source that is not there fails the import instead of completing it.

    "Since the error was caught before the data was imported into the table, a
    new DynamoDB table is not created" — so the destination goes with it.
    """
    suffix = _uuid_mod.uuid4().hex[:8]
    name = f"imp-missing-{suffix}"
    try:
        arn = ddb.import_table(
            S3BucketSource={"S3Bucket": f"no-such-bucket-{suffix}"},
            InputFormat="CSV",
            TableCreationParameters={
                "TableName": name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
            },
        )["ImportTableDescription"]["ImportArn"]

        desc = _await_import(ddb, arn)
        assert desc["ImportStatus"] == "FAILED"
        assert desc["FailureCode"] == "S3NoSuchBucket"
        assert desc["ImportedItemCount"] == 0
        with pytest.raises(ClientError) as exc:
            ddb.describe_table(TableName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        with contextlib.suppress(ClientError):
            ddb.delete_table(TableName=name)


def test_dynamodb_describe_import_not_found(ddb):
    with pytest.raises(ClientError) as e:
        ddb.describe_import(ImportArn="arn:aws:dynamodb:us-east-1:000000000000:import/nope")
    assert e.value.response["Error"]["Code"] == "ImportNotFoundException"


# ---------------------------------------------------------------------------
# Limits — AWS-spec enforcement (item size, batch caps, number precision,
# empty sets/strings). Verified against AWS DynamoDB Developer Guide
# "Service, account, and table quotas".
# ---------------------------------------------------------------------------

def _basic_table(ddb, name, with_sk=False):
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ks = [{"AttributeName": "pk", "KeyType": "HASH"}]
    ad = [{"AttributeName": "pk", "AttributeType": "S"}]
    if with_sk:
        ks.append({"AttributeName": "sk", "KeyType": "RANGE"})
        ad.append({"AttributeName": "sk", "AttributeType": "S"})
    ddb.create_table(
        TableName=name, KeySchema=ks, AttributeDefinitions=ad, BillingMode="PAY_PER_REQUEST",
    )


def test_dynamodb_batch_write_cap_25(ddb):
    name = "bw-cap"
    _basic_table(ddb, name)
    try:
        # 26 items must be rejected per AWS quota.
        reqs = [{"PutRequest": {"Item": {"pk": {"S": f"k{i}"}}}} for i in range(26)]
        with pytest.raises(ClientError) as e:
            ddb.batch_write_item(RequestItems={name: reqs})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_get_cap_100(ddb):
    name = "bg-cap"
    _basic_table(ddb, name)
    try:
        keys = [{"pk": {"S": f"k{i}"}} for i in range(101)]
        with pytest.raises(ClientError) as e:
            ddb.batch_get_item(RequestItems={name: {"Keys": keys}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_write_duplicate_key_rejected(ddb):
    name = "bw-dup"
    _basic_table(ddb, name)
    try:
        reqs = [
            {"PutRequest": {"Item": {"pk": {"S": "same"}, "x": {"N": "1"}}}},
            {"PutRequest": {"Item": {"pk": {"S": "same"}, "x": {"N": "2"}}}},
        ]
        with pytest.raises(ClientError) as e:
            ddb.batch_write_item(RequestItems={name: reqs})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_get_duplicate_key_rejected(ddb):
    name = "bg-dup"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}})
        with pytest.raises(ClientError) as e:
            ddb.batch_get_item(RequestItems={name: {"Keys": [{"pk": {"S": "a"}}, {"pk": {"S": "a"}}]}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_empty_string_set_rejected(ddb):
    name = "empty-ss"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": []}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_empty_number_set_rejected(ddb):
    name = "empty-ns"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "scores": {"NS": []}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_empty_binary_set_rejected(ddb):
    name = "empty-bs"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "blobs": {"BS": []}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_duplicate_ss_values_rejected(ddb):
    name = "dup-ss"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["a", "a", "b"]}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_string_set_with_empty_string_accepted(ddb):
    """A string set containing an empty string must be valid (regression)."""
    name = "ss-empty-str"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": [""]}})
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item["tags"]["SS"] == [""]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_string_set_with_empty_string_and_values_accepted(ddb):
    """A string set containing an empty string alongside other values must be valid."""
    name = "ss-empty-str-mix"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["", "a"]}})
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert sorted(item["tags"]["SS"]) == ["", "a"]
    finally:
        ddb.delete_table(TableName=name)

def test_dynamodb_empty_string_hash_key_rejected(ddb):
    name = "empty-pk"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": ""}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_empty_string_sort_key_rejected(ddb):
    name = "empty-sk"
    _basic_table(ddb, name, with_sk=True)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "p"}, "sk": {"S": ""}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_item_over_400kb_rejected(ddb):
    name = "huge-item"
    _basic_table(ddb, name)
    try:
        big = "x" * (400 * 1024 + 100)
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "blob": {"S": big}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_number_39_digits_rejected(ddb):
    name = "huge-num"
    _basic_table(ddb, name)
    try:
        # 39 significant digits — AWS limit is 38.
        n = "1" * 39
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "n": {"N": n}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_number_above_max_magnitude_rejected(ddb):
    name = "num-mag"
    _basic_table(ddb, name)
    try:
        # Magnitude > 9.99...E+125 rejected per AWS quota.
        with pytest.raises(ClientError) as e:
            ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "n": {"N": "1E126"}})
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_number_canonicalization_leading_zeros(ddb):
    """AWS canonicalizes numbers: strips leading zeros, normalizes negative
    zero to 0, trims trailing zeros after the decimal."""
    name = "num-canon"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "v": {"N": "000123"}})
        got = ddb.get_item(TableName=name, Key={"pk": {"S": "a"}})["Item"]["v"]["N"]
        assert got == "123"
        ddb.put_item(TableName=name, Item={"pk": {"S": "b"}, "v": {"N": "-0"}})
        got = ddb.get_item(TableName=name, Key={"pk": {"S": "b"}})["Item"]["v"]["N"]
        assert got == "0"
        ddb.put_item(TableName=name, Item={"pk": {"S": "c"}, "v": {"N": "1.500"}})
        got = ddb.get_item(TableName=name, Key={"pk": {"S": "c"}})["Item"]["v"]["N"]
        assert got == "1.5"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_cap_100(ddb):
    name = "tw-cap"
    _basic_table(ddb, name)
    try:
        items = [{"Put": {"TableName": name, "Item": {"pk": {"S": f"k{i}"}}}} for i in range(101)]
        with pytest.raises(ClientError) as e:
            ddb.transact_write_items(TransactItems=items)
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_get_cap_100(ddb):
    name = "tg-cap"
    _basic_table(ddb, name)
    try:
        items = [{"Get": {"TableName": name, "Key": {"pk": {"S": f"k{i}"}}}} for i in range(101)]
        with pytest.raises(ClientError) as e:
            ddb.transact_get_items(TransactItems=items)
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def _raw_ddb(target: str, body: dict):
    """Direct HTTP DDB call — bypasses boto3's client-side validation so we
    can verify the server's own length checks (which is what the conformance
    suite hits)."""
    import urllib.error
    import urllib.request
    req = urllib.request.Request(
        f"{_ENDPOINT}/",
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": f"DynamoDB_20120810.{target}",
            "Authorization": "AWS4-HMAC-SHA256 Credential=test/20200101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=00",
            "X-Amz-Date": "20200101T000000Z",
        },
    )
    try:
        with urllib.request.urlopen(req) as r:
            return r.getcode(), json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_dynamodb_transact_write_empty_rejected():
    code, body = _raw_ddb("TransactWriteItems", {"TransactItems": []})
    assert code == 400
    assert "ValidationException" in body.get("__type", "")


def test_dynamodb_transact_write_member_empty_expression_maps_rejected(ddb):
    """An empty ExpressionAttributeValues or ExpressionAttributeNames in an action fails the call, as in PutItem."""
    name = f"tw-emptymap-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(TableName=name, KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                     AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}], BillingMode="PAY_PER_REQUEST")
    key, cond = {"pk": {"S": "a"}}, "attribute_not_exists(pk)"
    for field, action in (
        ("ExpressionAttributeValues", {"Put": {"TableName": name, "Item": key, "ConditionExpression": cond}}),
        ("ExpressionAttributeNames", {"Put": {"TableName": name, "Item": key, "ConditionExpression": cond}}),
        ("ExpressionAttributeValues", {"Update": {"TableName": name, "Key": key, "UpdateExpression": "SET a = :v"}}),
        ("ExpressionAttributeValues", {"Delete": {"TableName": name, "Key": key, "ConditionExpression": cond}}),
        ("ExpressionAttributeValues", {"ConditionCheck": {"TableName": name, "Key": key, "ConditionExpression": cond}}),
    ):
        next(iter(action.values()))[field] = {}
        with pytest.raises(ClientError) as exc:
            ddb.transact_write_items(TransactItems=[action])
        assert exc.value.response["Error"]["Code"] == "ValidationException"
        assert exc.value.response["Error"]["Message"] == f"{field} must not be empty"
    assert ddb.scan(TableName=name)["Count"] == 0


def test_dynamodb_transact_get_empty_rejected():
    code, body = _raw_ddb("TransactGetItems", {"TransactItems": []})
    assert code == 400
    assert "ValidationException" in body.get("__type", "")


def test_dynamodb_transact_write_duplicate_keys_rejected(ddb):
    name = "tw-dup"
    _basic_table(ddb, name)
    try:
        items = [
            {"Put": {"TableName": name, "Item": {"pk": {"S": "same"}, "a": {"N": "1"}}}},
            {"Put": {"TableName": name, "Item": {"pk": {"S": "same"}, "a": {"N": "2"}}}},
        ]
        with pytest.raises(ClientError) as e:
            ddb.transact_write_items(TransactItems=items)
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# CreateTable validation — AWS-canonical name/key/LSI rules.
# Verified against botocore service-2.json (2012-08-10) and AWS Developer
# Guide "CreateTable" reference (pattern [a-zA-Z0-9_.-]+, length 3-255,
# LSI requires range key on base table, etc.).
# ---------------------------------------------------------------------------

def test_dynamodb_create_table_name_too_short(ddb):
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="xy",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_create_table_name_too_long(ddb):
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="a" * 256,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_create_table_invalid_chars(ddb):
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="bad table",  # space — invalid char
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_create_table_missing_key_schema(ddb):
    # boto3 client-side rejects KeySchema=[] outright. Use direct HTTP so the
    # server gets the chance to apply its own validation (this is what the
    # conformance suite exercises).
    code, body = _raw_ddb("CreateTable", {
        "TableName": "ms-no-ks",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
    })
    assert code == 400
    assert "ValidationException" in body.get("__type", "")


def test_dynamodb_create_table_unused_attribute_definition(ddb):
    """Attributes in AttributeDefinitions that don't appear in any KeySchema
    are rejected by real AWS."""
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="unused-attr-defs",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "extra", "AttributeType": "S"},  # unused
            ],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_create_table_lsi_on_hash_only_rejected(ddb):
    """LSI requires the base table to have a sort key."""
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="lsi-hash-only",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "alt", "AttributeType": "S"},
            ],
            LocalSecondaryIndexes=[{
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "alt", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_create_table_lsi_different_hash_key_rejected(ddb):
    """LSI's HASH key must match the base table's HASH key."""
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="lsi-bad-hash",
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "other", "AttributeType": "S"},
                {"AttributeName": "lsisk", "AttributeType": "S"},
            ],
            LocalSecondaryIndexes=[{
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "other", "KeyType": "HASH"},  # != base hash
                    {"AttributeName": "lsisk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_create_table_class_standard_ia_roundtrip(ddb):
    name = "tc-ia"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    try:
        ddb.create_table(
            TableName=name,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
            TableClass="STANDARD_INFREQUENT_ACCESS",
        )
        d = ddb.describe_table(TableName=name)["Table"]
        assert d.get("TableClassSummary", {}).get("TableClass") == "STANDARD_INFREQUENT_ACCESS"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_create_table_on_demand_throughput_roundtrip(ddb):
    name = "tc-odt"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    try:
        ddb.create_table(
            TableName=name,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
            OnDemandThroughput={"MaxReadRequestUnits": 1000, "MaxWriteRequestUnits": 500},
        )
        d = ddb.describe_table(TableName=name)["Table"]
        odt = d.get("OnDemandThroughput") or {}
        assert odt.get("MaxReadRequestUnits") == 1000
        assert odt.get("MaxWriteRequestUnits") == 500
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_create_table_sse_aws_managed_key(ddb):
    """SSESpecification with Enabled=true and no KMSMasterKeyId picks the
    AWS-managed key (alias/aws/dynamodb)."""
    name = "tc-sse-mgmt"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    try:
        ddb.create_table(
            TableName=name,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
            SSESpecification={"Enabled": True, "SSEType": "KMS"},
        )
        d = ddb.describe_table(TableName=name)["Table"]
        sse = d.get("SSEDescription") or {}
        assert sse.get("Status") == "ENABLED"
        assert sse.get("SSEType") == "KMS"
        assert "alias/aws/dynamodb" in (sse.get("KMSMasterKeyArn") or "")
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# UpdateTable validation — AWS-canonical billing/throughput/index rules.
# ---------------------------------------------------------------------------

def test_dynamodb_update_table_provisioned_noop_rejected(ddb):
    name = "ut-noop"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
    )
    try:
        with pytest.raises(ClientError) as e:
            ddb.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_table_invalid_throughput_rejected(ddb):
    """Boto3 client-side validates ReadCapacityUnits>=1, so hit the server
    with raw HTTP to exercise its own validator (matches the conformance
    suite's approach)."""
    name = "ut-zero"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
    )
    try:
        code, body = _raw_ddb("UpdateTable", {
            "TableName": name,
            "ProvisionedThroughput": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 5},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_table_ppr_with_throughput_rejected(ddb):
    name = "ut-ppr-pt"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_table_class_change(ddb):
    name = "ut-tc"
    _basic_table(ddb, name)
    try:
        ddb.update_table(TableName=name, TableClass="STANDARD_INFREQUENT_ACCESS")
        d = ddb.describe_table(TableName=name)["Table"]
        assert d["TableClassSummary"]["TableClass"] == "STANDARD_INFREQUENT_ACCESS"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_table_on_demand_throughput_change(ddb):
    name = "ut-odt"
    _basic_table(ddb, name)
    try:
        ddb.update_table(
            TableName=name,
            OnDemandThroughput={"MaxReadRequestUnits": 2000, "MaxWriteRequestUnits": 1000},
        )
        d = ddb.describe_table(TableName=name)["Table"]
        assert d["OnDemandThroughput"]["MaxReadRequestUnits"] == 2000
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_delete_table_deletion_protection_enforced(ddb):
    name = "ut-dp"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        DeletionProtectionEnabled=True,
    )
    try:
        with pytest.raises(ClientError) as e:
            ddb.delete_table(TableName=name)
        assert e.value.response["Error"]["Code"] == "ValidationException"
        # Disable protection and confirm delete succeeds.
        ddb.update_table(TableName=name, DeletionProtectionEnabled=False)
        ddb.delete_table(TableName=name)
    except Exception:
        try:
            ddb.update_table(TableName=name, DeletionProtectionEnabled=False)
            ddb.delete_table(TableName=name)
        except Exception:
            pass
        raise


def test_dynamodb_update_table_add_duplicate_gsi_rejected(ddb):
    name = "ut-gsi-dup"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        with pytest.raises(ClientError) as e:
            ddb.update_table(
                TableName=name,
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "gsi_pk", "AttributeType": "S"},
                ],
                GlobalSecondaryIndexUpdates=[{
                    "Create": {
                        "IndexName": "gsi1",  # already exists
                        "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }],
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_table_delete_nonexistent_gsi_rejected(ddb):
    name = "ut-gsi-del"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.update_table(
                TableName=name,
                GlobalSecondaryIndexUpdates=[{"Delete": {"IndexName": "nope"}}],
            )
        assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_table_add_gsi_undefined_attribute_rejected(ddb):
    name = "ut-gsi-undef"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.update_table(
                TableName=name,
                GlobalSecondaryIndexUpdates=[{
                    "Create": {
                        "IndexName": "gsi-x",
                        "KeySchema": [{"AttributeName": "undefined_attr", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }],
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# GetItem ProjectionExpression — nested map paths and list indexes per AWS.
# ---------------------------------------------------------------------------

def _proj_table(ddb, name):
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )


def test_dynamodb_projection_nested_map_path(ddb):
    name = "pe-map"
    _proj_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "a"},
            "data": {"M": {
                "name": {"S": "alice"},
                "age": {"N": "30"},
                "email": {"S": "a@b.c"},
            }},
        })
        r = ddb.get_item(
            TableName=name, Key={"pk": {"S": "a"}},
            ProjectionExpression="#d.#n",
            ExpressionAttributeNames={"#d": "data", "#n": "name"},
        )
        assert r["Item"] == {"data": {"M": {"name": {"S": "alice"}}}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_projection_list_index(ddb):
    name = "pe-list"
    _proj_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "a"},
            "items": {"L": [{"S": "first"}, {"S": "second"}, {"S": "third"}]},
        })
        r = ddb.get_item(
            TableName=name, Key={"pk": {"S": "a"}},
            ProjectionExpression="#i[1]",
            ExpressionAttributeNames={"#i": "items"},
        )
        assert r["Item"] == {"items": {"L": [{"S": "second"}]}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_projection_nested_path_and_list_index(ddb):
    name = "pe-mix"
    _proj_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "a"},
            "rec": {"M": {
                "tags": {"L": [{"S": "red"}, {"S": "blue"}]},
                "name": {"S": "x"},
            }},
        })
        r = ddb.get_item(TableName=name, Key={"pk": {"S": "a"}}, ProjectionExpression="rec.tags[0]")
        assert r["Item"] == {"rec": {"M": {"tags": {"L": [{"S": "red"}]}}}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_projection_deep_nested(ddb):
    name = "pe-deep"
    _proj_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "a"},
            "level1": {"M": {
                "level2": {"M": {
                    "leaf": {"S": "deep"},
                    "other": {"S": "skip"},
                }},
                "sibling": {"S": "skip"},
            }},
        })
        r = ddb.get_item(TableName=name, Key={"pk": {"S": "a"}}, ProjectionExpression="level1.level2.leaf")
        assert r["Item"] == {"level1": {"M": {"level2": {"M": {"leaf": {"S": "deep"}}}}}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_projection_multiple_sibling_paths(ddb):
    """Two paths under the same root map merge in the projected result."""
    name = "pe-sib"
    _proj_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "a"},
            "p": {"M": {
                "x": {"S": "X"},
                "y": {"S": "Y"},
                "z": {"S": "Z"},
            }},
        })
        r = ddb.get_item(
            TableName=name,
            Key={"pk": {"S": "a"}},
            ProjectionExpression="p.x, p.y",
        )
        got = r["Item"]
        assert "p" in got
        assert got["p"]["M"].get("x") == {"S": "X"}
        assert got["p"]["M"].get("y") == {"S": "Y"}
        assert "z" not in got["p"]["M"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_projection_list_index_with_sibling_attribute(ddb):
    """A list-index projection alongside another attribute: the sparse-list
    placeholders must still be compacted when the result has >1 attribute
    (regression — compaction previously only ran, incorrectly, on a
    single-key result and silently left None placeholders)."""
    name = "pe-list-sib"
    _proj_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "a"},
            "items": {"L": [{"S": "first"}, {"S": "second"}, {"S": "third"}]},
        })
        r = ddb.get_item(
            TableName=name, Key={"pk": {"S": "a"}},
            ProjectionExpression="pk, #i[2]",
            ExpressionAttributeNames={"#i": "items"},
        )
        assert r["Item"] == {
            "pk": {"S": "a"},
            "items": {"L": [{"S": "third"}]},
        }
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# ReturnValues + ReturnItemCollectionMetrics enum + shape validation.
# ---------------------------------------------------------------------------

def test_dynamodb_put_item_invalid_return_values_rejected(ddb):
    name = "pi-rv"
    _basic_table(ddb, name)
    try:
        # ALL_NEW is invalid for PutItem (only NONE | ALL_OLD).
        code, body = _raw_ddb("PutItem", {
            "TableName": name,
            "Item": {"pk": {"S": "x"}},
            "ReturnValues": "ALL_NEW",
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_put_item_collection_metrics_size(ddb):
    """ReturnItemCollectionMetrics=SIZE returns ItemCollectionMetrics when the
    table has at least one LSI."""
    name = "pi-icm"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "lsk", "AttributeType": "S"},
        ],
        LocalSecondaryIndexes=[{
            "IndexName": "byLsk",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        r = ddb.put_item(
            TableName=name,
            Item={"pk": {"S": "k"}, "sk": {"S": "a"}, "lsk": {"S": "l"}},
            ReturnItemCollectionMetrics="SIZE",
        )
        icm = r.get("ItemCollectionMetrics") or {}
        assert icm.get("ItemCollectionKey", {}).get("pk") == {"S": "k"}
        assert "SizeEstimateRangeGB" in icm
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_delete_item_collection_metrics_size(ddb):
    name = "di-icm"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "lsk", "AttributeType": "S"},
        ],
        LocalSecondaryIndexes=[{
            "IndexName": "byLsk",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "sk": {"S": "a"}, "lsk": {"S": "l"}})
        r = ddb.delete_item(
            TableName=name,
            Key={"pk": {"S": "k"}, "sk": {"S": "a"}},
            ReturnItemCollectionMetrics="SIZE",
        )
        icm = r.get("ItemCollectionMetrics") or {}
        assert icm.get("ItemCollectionKey", {}).get("pk") == {"S": "k"}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_collection_metrics_size(ddb):
    name = "ui-icm"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "lsk", "AttributeType": "S"},
        ],
        LocalSecondaryIndexes=[{
            "IndexName": "byLsk",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "sk": {"S": "a"}, "lsk": {"S": "l"}})
        r = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}, "sk": {"S": "a"}},
            UpdateExpression="SET v = :v",
            ExpressionAttributeValues={":v": {"S": "value"}},
            ReturnItemCollectionMetrics="SIZE",
        )
        icm = r.get("ItemCollectionMetrics") or {}
        assert icm.get("ItemCollectionKey", {}).get("pk") == {"S": "k"}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_remove_updated_new_omits_attributes(ddb):
    """UpdateItem with REMOVE-only and ReturnValues=UPDATED_NEW must NOT
    return Attributes (no new values to report)."""
    name = "ur-un"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "x": {"S": "X"}})
        r = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="REMOVE x",
            ReturnValues="UPDATED_NEW",
        )
        assert "Attributes" not in r
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# UpdateItem semantics — pre-update snapshot, key protection, missing path.
# ---------------------------------------------------------------------------

def test_dynamodb_update_set_reads_pre_update_value(ddb):
    """SET reads RHS against the pre-update snapshot — `SET a = b, b = :v`
    must set `a` to the OLD value of `b`."""
    name = "u-snap"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "b": {"S": "OLD"}})
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET a = b, b = :v",
            ExpressionAttributeValues={":v": {"S": "NEW"}},
        )
        got = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert got["a"] == {"S": "OLD"}
        assert got["b"] == {"S": "NEW"}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_set_missing_intermediate_path_rejected(ddb):
    """`SET a.b.c = :v` where `a.b` doesn't exist must be rejected."""
    name = "u-bad-path"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET a.b.c = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_cannot_modify_hash_key(ddb):
    name = "u-pk"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET pk = :v",
                ExpressionAttributeValues={":v": {"S": "newkey"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_cannot_modify_range_key(ddb):
    name = "u-sk"
    _basic_table(ddb, name, with_sk=True)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "sk": {"S": "a"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}, "sk": {"S": "a"}},
                UpdateExpression="SET sk = :v",
                ExpressionAttributeValues={":v": {"S": "b"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_nested_set_updated_new(ddb):
    """SET on a nested map path with ReturnValues=UPDATED_NEW returns the
    affected attribute's projected new value."""
    name = "u-nest-un"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={
            "pk": {"S": "k"},
            "m": {"M": {"a": {"S": "A"}, "b": {"S": "B"}}},
        })
        r = ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET m.a = :v",
            ExpressionAttributeValues={":v": {"S": "A2"}},
            ReturnValues="UPDATED_NEW",
        )
        # The attribute `m` is the one that changed; AWS returns it in
        # full as the projected new-value tree.
        assert "m" in r.get("Attributes", {})
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_one_value_for_two_set_paths_is_copied(ddb):
    """One ExpressionAttributeValue SET at two paths stores two independent
    values: a later nested write to one leaves the other alone (#2566)."""
    name = f"u-shared-val-{_uuid_mod.uuid4().hex[:8]}"
    _basic_table(ddb, name)
    try:
        key = {"pk": {"S": "1"}}
        ddb.update_item(
            TableName=name, Key=key,
            UpdateExpression="SET a = :empty, b = :empty",
            ExpressionAttributeValues={":empty": {"M": {}}},
        )
        ddb.update_item(
            TableName=name, Key=key,
            UpdateExpression="SET a.x = :one",
            ExpressionAttributeValues={":one": {"S": "only-a"}},
        )
        item = ddb.get_item(TableName=name, Key=key)["Item"]
        assert item["a"] == {"M": {"x": {"S": "only-a"}}}
        assert item["b"] == {"M": {}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_one_source_path_for_two_set_paths_is_copied(ddb):
    """`SET a = src, b = src` and `list_append(:l, :l)` store independent
    copies, so a nested write to one target doesn't show up in another."""
    name = f"u-shared-path-{_uuid_mod.uuid4().hex[:8]}"
    _basic_table(ddb, name)
    try:
        key = {"pk": {"S": "1"}}
        ddb.put_item(TableName=name, Item={**key, "src": {"M": {}}})
        ddb.update_item(
            TableName=name, Key=key,
            UpdateExpression="SET a = src, b = src, l = list_append(:l, :l)",
            ExpressionAttributeValues={":l": {"L": [{"M": {}}]}},
        )
        ddb.update_item(
            TableName=name, Key=key,
            UpdateExpression="SET a.x = :v, l[0].x = :v",
            ExpressionAttributeValues={":v": {"S": "v"}},
        )
        item = ddb.get_item(TableName=name, Key=key)["Item"]
        assert item["a"] == {"M": {"x": {"S": "v"}}}
        assert item["b"] == {"M": {}}
        assert item["l"] == {"L": [{"M": {"x": {"S": "v"}}}, {"M": {}}]}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_list_append_of_one_path_twice_is_copied(ddb):
    """`list_append(l, l)` builds a list whose two elements are independent
    values."""
    name = f"u-la-path-{_uuid_mod.uuid4().hex[:8]}"
    _basic_table(ddb, name)
    try:
        key = {"pk": {"S": "1"}}
        ddb.put_item(TableName=name, Item={**key, "l": {"L": [{"M": {}}]}})
        ddb.update_item(TableName=name, Key=key, UpdateExpression="SET l2 = list_append(l, l)")
        ddb.update_item(
            TableName=name, Key=key, UpdateExpression="SET l2[0].x = :v",
            ExpressionAttributeValues={":v": {"S": "v"}},
        )
        item = ddb.get_item(TableName=name, Key=key)["Item"]
        assert item["l2"] == {"L": [{"M": {"x": {"S": "v"}}}, {"M": {}}]}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_if_not_exists_for_two_set_paths_is_copied(ddb):
    """`if_not_exists` stores a copy whether it takes the default or the
    existing value."""
    name = f"u-ine-{_uuid_mod.uuid4().hex[:8]}"
    _basic_table(ddb, name)
    try:
        default_key = {"pk": {"S": "default"}}
        ddb.update_item(
            TableName=name, Key=default_key,
            UpdateExpression="SET a = if_not_exists(a, :e), b = if_not_exists(b, :e)",
            ExpressionAttributeValues={":e": {"M": {}}},
        )
        existing_key = {"pk": {"S": "existing"}}
        ddb.put_item(TableName=name, Item={**existing_key, "src": {"M": {}}})
        ddb.update_item(
            TableName=name, Key=existing_key,
            UpdateExpression="SET a = if_not_exists(src, :e), b = if_not_exists(src, :e)",
            ExpressionAttributeValues={":e": {"M": {}}},
        )
        for key in (default_key, existing_key):
            ddb.update_item(
                TableName=name, Key=key, UpdateExpression="SET a.x = :v",
                ExpressionAttributeValues={":v": {"S": "v"}},
            )
            item = ddb.get_item(TableName=name, Key=key)["Item"]
            assert item["a"] == {"M": {"x": {"S": "v"}}}
            assert item["b"] == {"M": {}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_update_one_value_for_two_set_paths_is_copied(ddb):
    """A TransactWriteItems Update stores one placeholder at two paths as two values."""
    name = f"u-txn-shared-{_uuid_mod.uuid4().hex[:8]}"
    _basic_table(ddb, name)
    try:
        key = {"pk": {"S": "1"}}
        ddb.transact_write_items(TransactItems=[{"Update": {
            "TableName": name, "Key": key, "UpdateExpression": "SET a = :e, b = :e",
            "ExpressionAttributeValues": {":e": {"M": {}}},
        }}])
        ddb.update_item(
            TableName=name, Key=key, UpdateExpression="SET a.x = :v",
            ExpressionAttributeValues={":v": {"S": "v"}},
        )
        item = ddb.get_item(TableName=name, Key=key)["Item"]
        assert item["a"] == {"M": {"x": {"S": "v"}}}
        assert item["b"] == {"M": {}}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_partiql_update_copies_a_source_path(ddb):
    """PartiQL `UPDATE ... SET a = src` stores a copy of `src`, through
    ExecuteStatement and ExecuteTransaction, and for two SET clauses."""
    name = f"pq-copy-{_uuid_mod.uuid4().hex[:8]}"
    _basic_table(ddb, name)
    try:
        for pk in ("one", "txn", "two"):
            ddb.put_item(TableName=name, Item={"pk": {"S": pk}, "src": {"M": {}}})
        ddb.execute_statement(Statement=f"UPDATE \"{name}\" SET a = src WHERE pk = 'one'")
        ddb.execute_transaction(TransactStatements=[
            {"Statement": f"UPDATE \"{name}\" SET a = src WHERE pk = 'txn'"}])
        ddb.execute_statement(
            Statement=f"UPDATE \"{name}\" SET a = src SET b = src WHERE pk = 'two'")
        for pk in ("one", "txn", "two"):
            key = {"pk": {"S": pk}}
            ddb.update_item(
                TableName=name, Key=key, UpdateExpression="SET a.x = :v",
                ExpressionAttributeValues={":v": {"S": "v"}},
            )
            item = ddb.get_item(TableName=name, Key=key)["Item"]
            assert item["a"] == {"M": {"x": {"S": "v"}}}
            assert item["src"] == {"M": {}}
        assert ddb.get_item(TableName=name, Key={"pk": {"S": "two"}})["Item"]["b"] == {"M": {}}
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Query / Scan validation — ConsistentRead-on-GSI, Select rules,
# Segment/TotalSegments, Limit, binary sort ordering, size() UTF-16.
# ---------------------------------------------------------------------------

def _gsi_table(ddb, name):
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[{
            "IndexName": "byGsiPk",
            "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
        BillingMode="PAY_PER_REQUEST",
    )


def test_dynamodb_query_consistent_read_on_gsi_rejected(ddb):
    name = "q-cr-gsi"
    _gsi_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                IndexName="byGsiPk",
                KeyConditionExpression="gsi_pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                ConsistentRead=True,
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_limit_zero_rejected(ddb):
    name = "q-lim-zero"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Query", {
            "TableName": name,
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {"S": "k"}},
            "Limit": 0,
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_segment_without_total_rejected(ddb):
    name = "s-seg-only"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Scan", {"TableName": name, "Segment": 0})
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_total_without_segment_rejected(ddb):
    name = "s-tot-only"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Scan", {"TableName": name, "TotalSegments": 4})
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_segment_out_of_range_rejected(ddb):
    name = "s-seg-oob"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Scan", {"TableName": name, "Segment": 4, "TotalSegments": 4})
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_limit_zero_rejected(ddb):
    name = "s-lim-zero"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Scan", {"TableName": name, "Limit": 0})
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_binary_sort_key_ordering(ddb):
    """Binary sort keys must order bytewise (not lexicographic on base64)."""
    import base64
    name = "q-bsk"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "bsk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "bsk", "AttributeType": "B"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        for raw in (b"\x01", b"\xff", b"\x10"):
            ddb.put_item(TableName=name, Item={
                "pk": {"S": "k"},
                "bsk": {"B": raw},
            })
        r = ddb.query(
            TableName=name,
            KeyConditionExpression="pk = :p",
            ExpressionAttributeValues={":p": {"S": "k"}},
        )
        items = r["Items"]
        bs_bytes = []
        for it in items:
            v = it["bsk"]
            if isinstance(v, dict):
                v = v.get("B")
            if not isinstance(v, (bytes, bytearray)):
                v = base64.b64decode(v)
            bs_bytes.append(bytes(v))
        assert bs_bytes == sorted(bs_bytes)
        assert bs_bytes[0] == b"\x01"
        assert bs_bytes[-1] == b"\xff"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_select_all_projected_attrs_without_index_rejected(ddb):
    name = "q-apa"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                Select="ALL_PROJECTED_ATTRIBUTES",
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_select_specific_without_projection_rejected(ddb):
    name = "q-spec"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                Select="SPECIFIC_ATTRIBUTES",
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_size_utf16_units(ddb):
    """AWS size(s) returns UTF-16 code-unit count, NOT Python char count."""
    name = "u16"
    _basic_table(ddb, name)
    try:
        # "😀" is one Python char but two UTF-16 units (surrogate pair).
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "s": {"S": "😀"}})
        # FilterExpression `size(s) = :two` should match.
        r = ddb.scan(
            TableName=name,
            FilterExpression="size(s) = :two",
            ExpressionAttributeValues={":two": {"N": "2"}},
        )
        assert r["Count"] == 1
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Transactions — ConsumedCapacity (2x per item) and ClientRequestToken
# idempotency per AWS Developer Guide.
# ---------------------------------------------------------------------------

def test_dynamodb_transact_write_consumed_capacity(ddb):
    name = "tw-cc"
    _basic_table(ddb, name)
    try:
        r = ddb.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": name, "Item": {"pk": {"S": "a"}}}},
                {"Put": {"TableName": name, "Item": {"pk": {"S": "b"}}}},
            ],
            ReturnConsumedCapacity="TOTAL",
        )
        cc = r.get("ConsumedCapacity")
        assert cc and cc[0]["TableName"] == name
        # 2 items × 2 units = 4.
        assert cc[0]["CapacityUnits"] == 4.0
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_get_consumed_capacity(ddb):
    name = "tg-cc"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}})
        ddb.put_item(TableName=name, Item={"pk": {"S": "b"}})
        r = ddb.transact_get_items(
            TransactItems=[
                {"Get": {"TableName": name, "Key": {"pk": {"S": "a"}}}},
                {"Get": {"TableName": name, "Key": {"pk": {"S": "b"}}}},
            ],
            ReturnConsumedCapacity="TOTAL",
        )
        cc = r.get("ConsumedCapacity")
        assert cc and cc[0]["TableName"] == name
        assert cc[0]["CapacityUnits"] == 4.0
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_idempotency_token_mismatch(ddb):
    name = "tw-crt"
    _basic_table(ddb, name)
    try:
        token = "idem-1"
        # First call lands.
        ddb.transact_write_items(
            ClientRequestToken=token,
            TransactItems=[{"Put": {"TableName": name, "Item": {"pk": {"S": "a"}}}}],
        )
        # Second call with same token but DIFFERENT payload must fail.
        with pytest.raises(ClientError) as e:
            ddb.transact_write_items(
                ClientRequestToken=token,
                TransactItems=[{"Put": {"TableName": name, "Item": {"pk": {"S": "DIFFERENT"}}}}],
            )
        assert e.value.response["Error"]["Code"] == "IdempotentParameterMismatchException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_idempotency_token_same_payload(ddb):
    name = "tw-crt-same"
    _basic_table(ddb, name)
    try:
        token = "idem-same"
        items = [{"Put": {"TableName": name, "Item": {"pk": {"S": "a"}}}}]
        ddb.transact_write_items(ClientRequestToken=token, TransactItems=items)
        # Same payload is a no-op replay — should succeed.
        ddb.transact_write_items(ClientRequestToken=token, TransactItems=items)
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Legacy parameters — mutual-exclusion + projection semantics per AWS.
# ---------------------------------------------------------------------------

def test_dynamodb_get_item_atg_and_pe_mutually_exclusive(ddb):
    name = "atg-pe"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "a": {"S": "A"}})
        with pytest.raises(ClientError) as e:
            ddb.get_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                ProjectionExpression="a",
                AttributesToGet=["a"],
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_get_item_attributes_to_get_only(ddb):
    """AttributesToGet returns exactly the requested attributes — does NOT
    auto-include the hash/sort key."""
    name = "atg-keys"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "a": {"S": "A"}, "b": {"S": "B"}})
        r = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}}, AttributesToGet=["a"])
        assert r["Item"] == {"a": {"S": "A"}}
        assert "pk" not in r["Item"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_filter_and_filter_expression_mutually_exclusive(ddb):
    name = "sf-fe"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.scan(
                TableName=name,
                FilterExpression="a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                ScanFilter={"a": {"AttributeValueList": [{"S": "x"}], "ComparisonOperator": "EQ"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_attribute_updates_cannot_modify_key(ddb):
    name = "au-key"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                AttributeUpdates={"pk": {"Value": {"S": "newkey"}, "Action": "PUT"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Tags / TTL validation.
# ---------------------------------------------------------------------------

def test_dynamodb_tag_resource_invalid_arn_rejected(ddb):
    with pytest.raises(ClientError) as e:
        ddb.tag_resource(ResourceArn="not-an-arn", Tags=[{"Key": "k", "Value": "v"}])
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_list_tags_unknown_arn_rejected(ddb):
    fake = "arn:aws:dynamodb:us-east-1:000000000000:table/does-not-exist-tag-XX"
    with pytest.raises(ClientError) as e:
        ddb.list_tags_of_resource(ResourceArn=fake)
    # AWS-canonical (dynamodb-conformance.org capture): ListTagsOfResource on
    # a syntactically-valid but non-existent ARN returns AccessDeniedException
    # (security through obscurity — the API doesn't reveal whether the
    # resource exists). Other tag ops (TagResource, UntagResource) still use
    # ResourceNotFoundException since those mutate by ARN.
    assert e.value.response["Error"]["Code"] == "AccessDeniedException"


def test_dynamodb_ttl_empty_attribute_name_rejected(ddb):
    name = "ttl-empty"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("UpdateTimeToLive", {
            "TableName": name,
            "TimeToLiveSpecification": {"Enabled": True, "AttributeName": ""},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# PartiQL — BatchExecuteStatement and ExecuteTransaction.
# Verified against botocore service-2.json (2012-08-10).
# ---------------------------------------------------------------------------

def test_dynamodb_batch_execute_statement_multi_select(ddb):
    name = "bxs-sel"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "v": {"N": "1"}})
        ddb.put_item(TableName=name, Item={"pk": {"S": "b"}, "v": {"N": "2"}})
        r = ddb.batch_execute_statement(Statements=[
            {"Statement": f'SELECT * FROM "{name}" WHERE pk = ?', "Parameters": [{"S": "a"}]},
            {"Statement": f'SELECT * FROM "{name}" WHERE pk = ?', "Parameters": [{"S": "b"}]},
        ])
        responses = r["Responses"]
        assert len(responses) == 2
        # Each entry should carry an Item with the matching pk.
        pks = sorted([resp.get("Item", {}).get("pk", {}).get("S") for resp in responses])
        assert pks == ["a", "b"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_execute_statement_partial_failure(ddb):
    name = "bxs-pf"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}})
        r = ddb.batch_execute_statement(Statements=[
            {"Statement": f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}', "Parameters": [{"S": "a"}]},  # dup
            {"Statement": f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}', "Parameters": [{"S": "b"}]},  # OK
        ])
        # The whole batch returns 200 with per-statement results.
        assert len(r["Responses"]) == 2
        # Per AWS BatchStatementErrorCodeEnum the per-statement error code
        # for a duplicate INSERT is the bare ``DuplicateItem`` (no Exception
        # suffix). Mismatch caught when this test ran against the
        # AWS-canonical strip in _batch_execute_statement.
        assert r["Responses"][0].get("Error", {}).get("Code") == "DuplicateItem"
        assert "Error" not in r["Responses"][1]
        # Confirm "b" landed.
        got = ddb.get_item(TableName=name, Key={"pk": {"S": "b"}})
        assert "Item" in got
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_execute_statement_empty_rejected():
    code, body = _raw_ddb("BatchExecuteStatement", {"Statements": []})
    assert code == 400
    assert "ValidationException" in body.get("__type", "")


def test_dynamodb_execute_transaction_multi_insert(ddb):
    name = "et-ins"
    _basic_table(ddb, name)
    try:
        r = ddb.execute_transaction(TransactStatements=[
            {"Statement": f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}', "Parameters": [{"S": "a"}]},
            {"Statement": f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}', "Parameters": [{"S": "b"}]},
        ])
        assert r["Responses"] == []
        for pk in ("a", "b"):
            got = ddb.get_item(TableName=name, Key={"pk": {"S": pk}})
            assert "Item" in got
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_execute_transaction_rollback_on_duplicate(ddb):
    """If one INSERT in a transaction fails (dup key), the whole transaction
    rolls back — no statements take effect."""
    name = "et-rb"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "existing"}})
        with pytest.raises(ClientError) as e:
            ddb.execute_transaction(TransactStatements=[
                {"Statement": f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}', "Parameters": [{"S": "new"}]},
                {"Statement": f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}', "Parameters": [{"S": "existing"}]},  # dup
            ])
        assert e.value.response["Error"]["Code"] == "TransactionCanceledException"
        # "new" must NOT have landed (rollback).
        got = ddb.get_item(TableName=name, Key={"pk": {"S": "new"}})
        assert "Item" not in got
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_execute_transaction_empty_rejected():
    code, body = _raw_ddb("ExecuteTransaction", {"TransactStatements": []})
    assert code == 400
    assert "ValidationException" in body.get("__type", "")


def test_dynamodb_execute_statement_insert_existing_dup_exception(ddb):
    """ExecuteStatement INSERT on existing item returns DuplicateItemException
    (not ConditionalCheckFailedException)."""
    name = "es-dup"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}})
        with pytest.raises(ClientError) as e:
            ddb.execute_statement(
                Statement=f'INSERT INTO "{name}" VALUE {{\'pk\': ?}}',
                Parameters=[{"S": "a"}],
            )
        assert e.value.response["Error"]["Code"] == "DuplicateItemException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_execute_statement_consumed_capacity(ddb):
    name = "es-cc"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}})
        r = ddb.execute_statement(
            Statement=f'SELECT * FROM "{name}" WHERE pk = ?',
            Parameters=[{"S": "a"}],
            ReturnConsumedCapacity="TOTAL",
        )
        cc = r.get("ConsumedCapacity") or {}
        assert cc.get("TableName") == name
        assert cc.get("CapacityUnits", 0) > 0
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Error-message canonicalization — AWS-canonical strings + new validators
# (EAV/EAN-without-expression, non-existent table standardization).
# ---------------------------------------------------------------------------

def test_dynamodb_expression_attribute_values_without_expression_rejected(ddb):
    name = "eav-no-expr"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.put_item(
                TableName=name,
                Item={"pk": {"S": "k"}},
                ExpressionAttributeValues={":v": {"S": "x"}},
                # NO ConditionExpression — should reject.
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_expression_attribute_names_without_expression_rejected(ddb):
    name = "ean-no-expr"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.get_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                ExpressionAttributeNames={"#a": "a"},
                # NO ProjectionExpression — should reject.
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_put_item_nonexistent_table_canonical(ddb):
    with pytest.raises(ClientError) as e:
        ddb.put_item(TableName="does-not-exist-pi-xyz", Item={"pk": {"S": "k"}})
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"
    # AWS-canonical message (dynamodb-conformance.org capture).
    assert e.value.response["Error"]["Message"] == "Requested resource not found"


def test_dynamodb_get_item_nonexistent_table_canonical(ddb):
    with pytest.raises(ClientError) as e:
        ddb.get_item(TableName="does-not-exist-gi-xyz", Key={"pk": {"S": "k"}})
    assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_dynamodb_query_invalid_return_consumed_capacity_rejected(ddb):
    name = "q-rcc-bad"
    _basic_table(ddb, name)
    try:
        # Boto3 client-side rejects non-enum values, so use raw HTTP.
        code, body = _raw_ddb("Query", {
            "TableName": name,
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {"S": "k"}},
            "ReturnConsumedCapacity": "BOGUS",
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Redundant parentheses — AWS rejects `((expr))` patterns in expressions.
# ---------------------------------------------------------------------------

def test_dynamodb_delete_item_redundant_parens_rejected(ddb):
    name = "rp-di"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "x": {"N": "1"}})
        with pytest.raises(ClientError) as e:
            ddb.delete_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                ConditionExpression="((x = :v))",
                ExpressionAttributeValues={":v": {"N": "1"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_put_item_redundant_parens_rejected(ddb):
    name = "rp-pi"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.put_item(
                TableName=name,
                Item={"pk": {"S": "k"}},
                ConditionExpression="((attribute_not_exists(pk)))",
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_redundant_parens_rejected(ddb):
    name = "rp-sc"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "x": {"N": "1"}})
        with pytest.raises(ClientError) as e:
            ddb.scan(
                TableName=name,
                FilterExpression="((x = :v))",
                ExpressionAttributeValues={":v": {"N": "1"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_legitimate_parens_still_work(ddb):
    """`(a) OR (b)` is NOT redundant — those parens group operands."""
    name = "rp-ok"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "x": {"N": "1"}, "y": {"N": "2"}})
        r = ddb.scan(
            TableName=name,
            FilterExpression="(x = :v1) OR (y = :v2)",
            ExpressionAttributeValues={":v1": {"N": "9"}, ":v2": {"N": "2"}},
        )
        assert r["Count"] == 1
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Backups (CreateBackup, DescribeBackup, DeleteBackup, ListBackups,
# RestoreTableFromBackup, RestoreTableToPointInTime) and DescribeLimits.
# ---------------------------------------------------------------------------

def test_dynamodb_create_describe_list_delete_backup(ddb):
    name = "bk-table"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "v": {"N": "1"}})
        r = ddb.create_backup(TableName=name, BackupName="bk1")
        details = r["BackupDetails"]
        arn = details["BackupArn"]
        assert details["BackupName"] == "bk1"
        assert details["BackupStatus"] == "AVAILABLE"

        d = ddb.describe_backup(BackupArn=arn)
        assert d["BackupDescription"]["BackupDetails"]["BackupArn"] == arn

        lst = ddb.list_backups(TableName=name)
        arns = [s["BackupArn"] for s in lst["BackupSummaries"]]
        assert arn in arns

        deleted = ddb.delete_backup(BackupArn=arn)
        assert deleted["BackupDescription"]["BackupDetails"]["BackupArn"] == arn

        with pytest.raises(ClientError) as e:
            ddb.describe_backup(BackupArn=arn)
        assert e.value.response["Error"]["Code"] == "BackupNotFoundException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_restore_table_from_backup(ddb):
    src = "bk-src"
    target = "bk-restored"
    _basic_table(ddb, src)
    try:
        ddb.put_item(TableName=src, Item={"pk": {"S": "a"}, "v": {"N": "42"}})
        arn = ddb.create_backup(TableName=src, BackupName="snap1")["BackupDetails"]["BackupArn"]
        try:
            ddb.delete_table(TableName=target)
        except Exception:
            pass
        r = ddb.restore_table_from_backup(TargetTableName=target, BackupArn=arn)
        assert r["TableDescription"]["TableName"] == target
        # Items should be restored.
        got = ddb.get_item(TableName=target, Key={"pk": {"S": "a"}})
        assert got["Item"]["v"]["N"] == "42"
    finally:
        try:
            ddb.delete_backup(BackupArn=arn)
        except Exception:
            pass
        for t in (src, target):
            try:
                ddb.delete_table(TableName=t)
            except Exception:
                pass


def test_dynamodb_restore_table_target_already_exists_rejected(ddb):
    src = "rt-src"
    target = "rt-target"
    _basic_table(ddb, src)
    _basic_table(ddb, target)
    try:
        arn = ddb.create_backup(TableName=src, BackupName="snap")["BackupDetails"]["BackupArn"]
        with pytest.raises(ClientError) as e:
            ddb.restore_table_from_backup(TargetTableName=target, BackupArn=arn)
        assert e.value.response["Error"]["Code"] == "TableAlreadyExistsException"
        ddb.delete_backup(BackupArn=arn)
    finally:
        for t in (src, target):
            try:
                ddb.delete_table(TableName=t)
            except Exception:
                pass


def test_dynamodb_restore_table_to_point_in_time(ddb):
    src = "pitr-src"
    target = "pitr-target"
    _basic_table(ddb, src)
    try:
        ddb.put_item(TableName=src, Item={"pk": {"S": "x"}, "v": {"S": "live"}})
        try:
            ddb.delete_table(TableName=target)
        except Exception:
            pass
        ddb.update_continuous_backups(TableName=src, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True})
        r = ddb.restore_table_to_point_in_time(SourceTableName=src, TargetTableName=target, UseLatestRestorableTime=True)
        assert r["TableDescription"]["TableName"] == target
        assert r["TableDescription"]["TableStatus"] == "CREATING"
        got = ddb.get_item(TableName=target, Key={"pk": {"S": "x"}})
        assert got["Item"]["v"]["S"] == "live"
    finally:
        for t in (src, target):
            try:
                ddb.delete_table(TableName=t)
            except Exception:
                pass


def test_dynamodb_describe_backup_not_found(ddb):
    with pytest.raises(ClientError) as e:
        ddb.describe_backup(BackupArn="arn:aws:dynamodb:us-east-1:000000000000:table/x/backup/nope")
    assert e.value.response["Error"]["Code"] == "BackupNotFoundException"


def test_dynamodb_create_backup_unknown_table(ddb):
    with pytest.raises(ClientError) as e:
        ddb.create_backup(TableName="does-not-exist-bk", BackupName="bk-snap")
    assert e.value.response["Error"]["Code"] == "TableNotFoundException"


def test_dynamodb_describe_limits(ddb):
    r = ddb.describe_limits()
    assert r["AccountMaxReadCapacityUnits"] > 0
    assert r["AccountMaxWriteCapacityUnits"] > 0
    assert r["TableMaxReadCapacityUnits"] > 0
    assert r["TableMaxWriteCapacityUnits"] > 0


# ---------------------------------------------------------------------------
# AWS-keyword detection in expressions — every name must be #-aliased if it
# matches a system keyword. Source: AWS DynamoDB Developer Guide.
# ---------------------------------------------------------------------------

def test_dynamodb_keyword_in_condition_expression_rejected(ddb):
    name = "kw-ce"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "status": {"S": "x"}})
        with pytest.raises(ClientError) as e:
            ddb.put_item(
                TableName=name,
                Item={"pk": {"S": "k"}, "status": {"S": "y"}},
                ConditionExpression="status = :v",  # STATUS is a system keyword
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_keyword_in_update_expression_rejected(ddb):
    name = "kw-ue"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET name = :v",  # NAME is a system keyword
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_keyword_in_projection_expression_rejected(ddb):
    name = "kw-pe"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "name": {"S": "n"}})
        with pytest.raises(ClientError) as e:
            ddb.get_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                ProjectionExpression="name",
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_keyword_in_filter_expression_rejected(ddb):
    name = "kw-fe"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "status": {"S": "x"}})
        with pytest.raises(ClientError) as e:
            ddb.scan(
                TableName=name,
                FilterExpression="status = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_keyword_with_alias_accepted(ddb):
    name = "kw-alias"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "status": {"S": "live"}})
        r = ddb.get_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            ProjectionExpression="#s",
            ExpressionAttributeNames={"#s": "status"},
        )
        assert r["Item"] == {"status": {"S": "live"}}
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Exact-error-message coverage — conformance Tier 3 error-messages bucket.
# ---------------------------------------------------------------------------

def test_dynamodb_create_table_duplicate_index_names_rejected(ddb):
    with pytest.raises(ClientError) as e:
        ddb.create_table(
            TableName="dup-idx",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "same-idx",
                    "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                },
                {
                    "IndexName": "same-idx",  # duplicate name
                    "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                },
            ],
            BillingMode="PAY_PER_REQUEST",
        )
    assert e.value.response["Error"]["Code"] == "ValidationException"


def test_dynamodb_query_empty_key_condition_rejected(ddb):
    name = "q-empty-kce"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Query", {
            "TableName": name,
            "KeyConditionExpression": "",
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_invalid_select_value_rejected(ddb):
    name = "q-bad-sel"
    _basic_table(ddb, name)
    try:
        code, body = _raw_ddb("Query", {
            "TableName": name,
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {"S": "x"}},
            "Select": "BOGUS",
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_empty_update_expression_rejected(ddb):
    name = "u-empty-ue"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "",
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_unused_expression_attribute_name_rejected(ddb):
    name = "u-unused-ean"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET a = :v",
                ExpressionAttributeNames={"#unused": "ghost"},  # defined but never used
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
        assert "unused" in e.value.response["Error"]["Message"].lower()
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_unused_expression_attribute_value_rejected(ddb):
    name = "u-unused-eav"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET a = :v",
                ExpressionAttributeValues={":v": {"S": "x"}, ":unused": {"S": "ghost"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
        assert "unused" in e.value.response["Error"]["Message"].lower()
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_missing_value_reference_rejected(ddb):
    name = "u-missing-ref"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as e:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET a = :v",
                # NOT defining :v in EAV
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_contains_with_distinct_operands_required(ddb):
    name = "c-distinct"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "a": {"S": "abc"}})
        with pytest.raises(ClientError) as e:
            ddb.scan(
                TableName=name,
                FilterExpression="contains(a, a)",  # same path and operand
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_non_key_attribute_in_kce_rejected(ddb):
    name = "q-nonkey-kce"
    _basic_table(ddb, name, with_sk=True)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                # Try filtering on a non-key attribute in KeyConditionExpression.
                KeyConditionExpression="pk = :p AND other = :o",
                ExpressionAttributeValues={":p": {"S": "k"}, ":o": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
        assert "key schema" in e.value.response["Error"]["Message"].lower()
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_missing_hash_key_in_kce_rejected(ddb):
    name = "q-missing-pk"
    _basic_table(ddb, name, with_sk=True)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                # No pk condition.
                KeyConditionExpression="sk = :s",
                ExpressionAttributeValues={":s": {"S": "a"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Validation-ordering — per AWS, tableName errors fire first (stop early),
# multi-param errors accumulate into one envelope, non-existent indexes
# return ValidationException.
# ---------------------------------------------------------------------------

def test_dynamodb_putitem_invalid_table_pattern_reports_only_table():
    """An invalid TableName pattern + simultaneously-invalid ReturnValues
    should report ONLY the tableName error (early stop)."""
    code, body = _raw_ddb("PutItem", {
        "TableName": "bad name with spaces",
        "Item": {"pk": {"S": "x"}},
        "ReturnValues": "BOGUS",
    })
    assert code == 400
    msg = body.get("message", "")
    assert "tableName" in msg
    assert "returnValues" not in msg


def test_dynamodb_putitem_multi_enum_errors_accumulated():
    code, body = _raw_ddb("PutItem", {
        "TableName": "intg-multi-enum",
        "Item": {"pk": {"S": "x"}},
        "ReturnValues": "BOGUS",
        "ReturnConsumedCapacity": "ALSO_BAD",
        "ReturnItemCollectionMetrics": "NOPE",
    })
    assert code == 400
    msg = body.get("message", "")
    # AWS envelope: "3 validation errors detected: ...; ...; ..."
    assert "3 validation errors detected" in msg
    assert "returnValues" in msg
    assert "returnConsumedCapacity" in msg
    assert "returnItemCollectionMetrics" in msg


def test_dynamodb_deleteitem_multi_enum_errors_accumulated():
    code, body = _raw_ddb("DeleteItem", {
        "TableName": "intg-multi-del",
        "Key": {"pk": {"S": "x"}},
        "ReturnValues": "BOGUS",
        "ReturnConsumedCapacity": "BAD",
    })
    assert code == 400
    msg = body.get("message", "")
    assert "2 validation errors detected" in msg


def test_dynamodb_updateitem_reports_the_first_enum_error():
    code, body = _raw_ddb("UpdateItem", {
        "TableName": "intg-multi-upd",
        "Key": {"pk": {"S": "x"}},
        "ReturnValues": "BOGUS",
        "ReturnConsumedCapacity": "BAD",
    })
    assert code == 400
    msg = body.get("message", "")
    assert msg.startswith("1 validation error detected: Value 'BOGUS' at 'returnValues'")
    assert "returnConsumedCapacity" not in msg


def test_dynamodb_query_invalid_table_pattern():
    code, body = _raw_ddb("Query", {
        "TableName": "bad name pattern",
        "KeyConditionExpression": "pk = :v",
        "ExpressionAttributeValues": {":v": {"S": "x"}},
    })
    assert code == 400
    assert "tableName" in body.get("message", "")


def test_dynamodb_query_non_existent_index_validation(ddb):
    name = "q-noidx"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                IndexName="does-not-exist",
                KeyConditionExpression="pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_esk_schema_mismatch_rejected(ddb):
    """ExclusiveStartKey missing the table's key attrs must be rejected.

    Mirrors nubo-db/dynamodb-conformance tier1/query/basic.test.ts —
    expects ValidationException matching /provided starting key is invalid/.
    """
    name = "q-esk-schema"
    _basic_table(ddb, name, with_sk=True)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                KeyConditionExpression="pk = :pk",
                ExpressionAttributeValues={":pk": {"S": "x"}},
                ExclusiveStartKey={"bad": {"S": "p"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
        assert "provided starting key is invalid" in e.value.response["Error"]["Message"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_esk_missing_gsi_key_rejected(ddb):
    """ExclusiveStartKey missing the GSI's key attrs on an index query must be
    rejected. Mirrors the conformance suite case where the ESK carries only
    base-table keys and omits the GSI hash key."""
    name = "q-esk-gsi"
    _gsi_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.query(
                TableName=name,
                IndexName="byGsiPk",
                KeyConditionExpression="gsi_pk = :v",
                ExpressionAttributeValues={":v": {"S": "x"}},
                ExclusiveStartKey={"pk": {"S": "x"}},
            )
        assert e.value.response["Error"]["Code"] == "ValidationException"
        assert "provided starting key is invalid" in e.value.response["Error"]["Message"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_scan_non_existent_index_validation(ddb):
    name = "s-noidx"
    _basic_table(ddb, name)
    try:
        with pytest.raises(ClientError) as e:
            ddb.scan(TableName=name, IndexName="does-not-exist")
        assert e.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_write_cap_message_includes_count(ddb):
    name = "bw-msg-count"
    _basic_table(ddb, name)
    try:
        reqs = [{"PutRequest": {"Item": {"pk": {"S": f"k{i}"}}}} for i in range(30)]
        with pytest.raises(ClientError) as e:
            ddb.batch_write_item(RequestItems={name: reqs})
        msg = e.value.response["Error"]["Message"]
        assert "30" in msg or "25" in msg
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# PartiQL: non-key predicate failures map to ConditionalCheckFailedException
# ---------------------------------------------------------------------------

def test_partiql_update_false_non_key_predicate_returns_ccf(ddb):
    name = "partiql-upd-ccf"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "x"}, "name": {"S": "alpha"}, "n": {"N": "1"}})
        with pytest.raises(ClientError) as exc:
            ddb.execute_statement(
                Statement=f'UPDATE "{name}" SET n = 9 WHERE pk = \'x\' AND name = \'beta\''
            )
        assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        after = ddb.get_item(TableName=name, Key={"pk": {"S": "x"}})["Item"]
        assert after["n"]["N"] == "1"
    finally:
        ddb.delete_table(TableName=name)


def test_partiql_delete_false_non_key_predicate_returns_ccf(ddb):
    name = "partiql-del-ccf"
    _basic_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "x"}, "name": {"S": "alpha"}})
        with pytest.raises(ClientError) as exc:
            ddb.execute_statement(
                Statement=f'DELETE FROM "{name}" WHERE pk = \'x\' AND name = \'beta\''
            )
        assert exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        still = ddb.get_item(TableName=name, Key={"pk": {"S": "x"}}).get("Item")
        assert still is not None
    finally:
        ddb.delete_table(TableName=name)


def test_partiql_update_missing_pk_clause_returns_validation(ddb):
    """AWS PartiQL UPDATE requires every PK attribute as an equality predicate."""
    name = "partiql-upd-nopk"
    _basic_table(ddb, name, with_sk=True)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "x"}, "sk": {"S": "1"}, "n": {"N": "1"}})
        with pytest.raises(ClientError) as exc:
            ddb.execute_statement(
                Statement=f'UPDATE "{name}" SET n = 9 WHERE pk = \'x\''
            )
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Export/Import: IN_PROGRESS at submit, COMPLETED after delay
# ---------------------------------------------------------------------------

def test_export_returns_in_progress_then_completed(ddb, s3):
    name = "exp-in-progress"
    _basic_table(ddb, name)
    bucket = f"exp-bucket-{_uuid_mod.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)
    try:
        ddb.update_continuous_backups(
            TableName=name,
            PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True},
        )
        table_arn = ddb.describe_table(TableName=name)["Table"]["TableArn"]
        resp = ddb.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=bucket)
        export_arn = resp["ExportDescription"]["ExportArn"]
        assert resp["ExportDescription"]["ExportStatus"] == "IN_PROGRESS"

        first = ddb.describe_export(ExportArn=export_arn)["ExportDescription"]
        assert first["ExportStatus"] == "IN_PROGRESS"

        time.sleep(1.2)
        later = ddb.describe_export(ExportArn=export_arn)["ExportDescription"]
        assert later["ExportStatus"] == "COMPLETED"
        assert "EndTime" in later
    finally:
        try:
            ddb.delete_table(TableName=name)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# UpdateItem regression tests — _validate_item enforcement
# ---------------------------------------------------------------------------
# Before the fix, _update_item did not call _validate_item on the resulting
# item, so invalid values (malformed numbers, empty sets, oversized items, ...)
# could be persisted. The tests below exercise the validation path now that it
# is enforced.


def _create_update_item_table(ddb, name):
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )


def test_dynamodb_update_item_rejects_malformed_number(ddb):
    """SET with a non-numeric string in a Number value must be rejected."""
    name = "upd-malformed-number"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET num = :v",
            "ExpressionAttributeValues": {":v": {"N": "1.2.3"}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
        # The item must not have been modified.
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}}).get("Item", {})
        assert "num" not in item
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_number_out_of_range(ddb):
    """Numbers with magnitude beyond the DynamoDB limits must be rejected."""
    name = "upd-number-range"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET num = :v",
            "ExpressionAttributeValues": {":v": {"N": "1E+130"}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_empty_string_set(ddb):
    """SET with an empty SS value must be rejected."""
    name = "upd-empty-ss"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET tags = :v",
            "ExpressionAttributeValues": {":v": {"SS": []}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_duplicate_set_elements(ddb):
    """SET with duplicate elements in a string set must be rejected."""
    name = "upd-dup-ss"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET tags = :v",
            "ExpressionAttributeValues": {":v": {"SS": ["a", "a"]}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
        # The item must not have been modified.
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}}).get("Item", {})
        assert "tags" not in item
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_accepts_string_set_with_empty_string(ddb):
    """SET with a string set containing an empty string must succeed (regression)."""
    name = "upd-ss-empty-str"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET tags = :v",
            ExpressionAttributeValues={":v": {"SS": [""]}},
        )
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item["tags"]["SS"] == [""]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_adds_empty_string_to_string_set(ddb):
    """ADD of an empty string to an existing string set must succeed."""
    name = "upd-add-ss-empty-str"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["a"]}})
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="ADD tags :v",
            ExpressionAttributeValues={":v": {"SS": [""]}},
        )
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert sorted(item["tags"]["SS"]) == ["", "a"]
    finally:
        ddb.delete_table(TableName=name)



def test_dynamodb_update_item_rejects_multi_datatype_attr_value(ddb):
    """An AttributeValue declaring more than one datatype must be rejected."""
    name = "upd-multi-dt"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET x = :v",
            "ExpressionAttributeValues": {":v": {"S": "hello", "N": "42"}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_oversized_item(ddb):
    """An update producing an item larger than 400KB must be rejected."""
    name = "upd-oversized"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "small": {"S": "x"}})
        big = "a" * (400 * 1024 + 100)
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET data = :v REMOVE small",
            "ExpressionAttributeValues": {":v": {"S": big}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item.get("small") == {"S": "x"}
        assert "data" not in item
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_empty_number_set(ddb):
    """SET with an empty NS value must be rejected."""
    name = "upd-empty-ns"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET nums = :v",
            "ExpressionAttributeValues": {":v": {"NS": []}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_invalid_number_set(ddb):
    """SET with an NS containing an invalid number must be rejected."""
    name = "upd-invalid-ns"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET nums = :v",
            "ExpressionAttributeValues": {":v": {"NS": ["1", "not-a-number"]}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_rejects_empty_binary_set(ddb):
    """SET with an empty BS value must be rejected."""
    name = "upd-empty-bs"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        code, body = _raw_ddb("UpdateItem", {
            "TableName": name,
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET blobs = :v",
            "ExpressionAttributeValues": {":v": {"BS": []}},
        })
        assert code == 400
        assert "ValidationException" in body.get("__type", "")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_attribute_updates_rejects_invalid_value(ddb):
    """Legacy AttributeUpdates path must also validate the resulting item."""
    name = "upd-attr-upd-invalid"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as exc_info:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                AttributeUpdates={"num": {"Action": "PUT", "Value": {"N": "1.2.3"}}},
            )
        assert exc_info.value.response["Error"]["Code"] == "ValidationException"
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}}).get("Item", {})
        assert "num" not in item
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_item_valid_update_still_succeeds(ddb):
    """Sanity check: valid UpdateItem operations continue to work."""
    name = "upd-valid"
    _create_update_item_table(ddb, name)
    try:
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET num = :n, tags = :t",
            ExpressionAttributeValues={":n": {"N": "42"}, ":t": {"SS": ["a", "b"]}},
        )
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item["num"] == {"N": "42"}
        assert sorted(item["tags"]["SS"]) == ["a", "b"]
    finally:
        ddb.delete_table(TableName=name)



# ---------------------------------------------------------------------------
# Validation parity: empty key parts on reads/deletes, batch/transact
# atomicity, BETWEEN bounds, ADD/DELETE operand types.
# ---------------------------------------------------------------------------

def _create_composite_table(ddb, name):
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )


def _assert_empty_key_rejected(exc, key_name):
    err = exc.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert "cannot contain an empty string value" in err["Message"]
    assert f"Key: {key_name}" in err["Message"]


def test_dynamodb_get_item_rejects_empty_key_part(ddb):
    name = "val-get-empty-key"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.get_item(TableName=name, Key={"pk": {"S": "a"}, "sk": {"S": ""}})
        _assert_empty_key_rejected(exc, "sk")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_delete_item_rejects_empty_key_part(ddb):
    name = "val-del-empty-key"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.delete_item(TableName=name, Key={"pk": {"S": ""}, "sk": {"S": "1"}})
        _assert_empty_key_rejected(exc, "pk")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_get_item_rejects_empty_key_part(ddb):
    name = "val-bget-empty-key"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.batch_get_item(RequestItems={name: {"Keys": [
                {"pk": {"S": "a"}, "sk": {"S": "1"}},
                {"pk": {"S": "a"}, "sk": {"S": ""}},
            ]}})
        _assert_empty_key_rejected(exc, "sk")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_write_item_invalid_member_writes_nothing(ddb):
    """AWS validates the whole BatchWriteItem request before applying anything:
    a bad member must not leave earlier members written."""
    name = "val-bwrite-atomic"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.batch_write_item(RequestItems={name: [
                {"PutRequest": {"Item": {"pk": {"S": "b"}, "sk": {"S": "1"}}}},
                {"PutRequest": {"Item": {"pk": {"S": "b"}, "sk": {"S": ""}}}},
            ]})
        _assert_empty_key_rejected(exc, "sk")
        resp = ddb.get_item(TableName=name, Key={"pk": {"S": "b"}, "sk": {"S": "1"}})
        assert "Item" not in resp, "valid member must not be applied when the batch fails validation"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_batch_write_item_invalid_delete_key_rejected(ddb):
    name = "val-bwrite-delkey"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.batch_write_item(RequestItems={name: [
                {"DeleteRequest": {"Key": {"pk": {"S": "b"}, "sk": {"S": ""}}}},
            ]})
        _assert_empty_key_rejected(exc, "sk")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_invalid_member_writes_nothing(ddb):
    """AWS rejects the whole transaction with a plain ValidationException when
    a member carries an empty key part; nothing is applied."""
    name = "val-txn-atomic"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.transact_write_items(TransactItems=[
                {"Put": {"TableName": name, "Item": {"pk": {"S": "tx"}, "sk": {"S": "1"}}}},
                {"Put": {"TableName": name, "Item": {"pk": {"S": "tx"}, "sk": {"S": ""}}}},
            ])
        _assert_empty_key_rejected(exc, "sk")
        resp = ddb.get_item(TableName=name, Key={"pk": {"S": "tx"}, "sk": {"S": "1"}})
        assert "Item" not in resp, "valid member must not be applied when the transaction fails validation"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_invalid_delete_key_rejected(ddb):
    name = "val-txn-delkey"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.transact_write_items(TransactItems=[
                {"Delete": {"TableName": name, "Key": {"pk": {"S": ""}, "sk": {"S": "1"}}}},
            ])
        _assert_empty_key_rejected(exc, "pk")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_wrong_type_key_is_cancelled(ddb):
    """A wrong-typed key inside a transaction is a per-item ValidationError
    cancellation reason (TransactionCanceledException), NOT a top-level
    ValidationException (which is reserved for empty key values). Verified
    against real AWS DynamoDB."""
    name = "val-txn-wrongtype"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.transact_write_items(TransactItems=[
                {"Put": {"TableName": name, "Item": {"pk": {"S": "ok"}, "sk": {"S": "1"}}}},
                {"Put": {"TableName": name, "Item": {"pk": {"N": "5"}, "sk": {"S": "1"}}}},
            ])
        assert exc.value.response["Error"]["Code"] == "TransactionCanceledException"
        reasons = exc.value.response.get("CancellationReasons", [])
        assert [r.get("Code") for r in reasons] == ["None", "ValidationError"]
        assert "Type mismatch for key pk" in reasons[1].get("Message", "")
        # nothing applied
        resp = ddb.get_item(TableName=name, Key={"pk": {"S": "ok"}, "sk": {"S": "1"}})
        assert "Item" not in resp
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_transact_write_update_type_mismatch_is_cancelled(ddb):
    """An update-expression type error inside a transaction surfaces as a
    ValidationError cancellation reason, not a top-level ValidationException."""
    name = "val-txn-updtype"
    _create_composite_table(ddb, name)
    try:
        ddb.put_item(
            TableName=name,
            Item={"pk": {"S": "a"}, "sk": {"S": "1"}, "tags": {"SS": ["x"]}},
        )
        with pytest.raises(ClientError) as exc:
            ddb.transact_write_items(TransactItems=[
                {"Update": {
                    "TableName": name,
                    "Key": {"pk": {"S": "a"}, "sk": {"S": "1"}},
                    "UpdateExpression": "ADD tags :n",
                    "ExpressionAttributeValues": {":n": {"N": "5"}},
                }},
            ])
        assert exc.value.response["Error"]["Code"] == "TransactionCanceledException"
        reasons = exc.value.response.get("CancellationReasons", [])
        assert reasons and reasons[0].get("Code") == "ValidationError"
        # existing attribute untouched
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "a"}, "sk": {"S": "1"}})["Item"]
        assert item["tags"] == {"SS": ["x"]}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_between_inverted_bounds_rejected(ddb):
    """AWS validates BETWEEN bounds at parse time, even for an empty partition."""
    name = "val-between"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.query(
                TableName=name,
                KeyConditionExpression="pk = :p AND sk BETWEEN :hi AND :lo",
                ExpressionAttributeValues={
                    ":p": {"S": "a"}, ":hi": {"S": "z"}, ":lo": {"S": "a"},
                },
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "BETWEEN operator requires upper bound to be greater than or equal to lower bound" in err["Message"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_between_valid_and_numeric_bounds(ddb):
    """Valid BETWEEN still works; numeric bounds compare numerically (9 < 10)."""
    name = "val-between-ok"
    try:
        ddb.delete_table(TableName=name)
    except Exception:
        pass
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "sk": {"N": "9"}})
        resp = ddb.query(
            TableName=name,
            KeyConditionExpression="pk = :p AND sk BETWEEN :lo AND :hi",
            ExpressionAttributeValues={
                ":p": {"S": "a"}, ":lo": {"N": "9"}, ":hi": {"N": "10"},
            },
        )
        assert resp["Count"] == 1
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_add_operand_type_must_be_number_or_set(ddb):
    name = "val-add-operand"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as exc:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="ADD tags :v",
                ExpressionAttributeValues={":v": {"S": "y"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "operator: ADD, operand type: STRING" in err["Message"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_add_type_mismatch_with_existing_attr(ddb):
    name = "val-add-mismatch"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["x"]}})
        with pytest.raises(ClientError) as exc:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="ADD tags :v",
                ExpressionAttributeValues={":v": {"N": "5"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "An operand in the update expression has an incorrect data type"
        # attribute untouched
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item["tags"] == {"SS": ["x"]}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_delete_operand_type_must_be_set(ddb):
    name = "val-delete-operand"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["x"]}})
        with pytest.raises(ClientError) as exc:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="DELETE tags :v",
                ExpressionAttributeValues={":v": {"N": "1"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "operator: DELETE, operand type: NUMBER" in err["Message"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_delete_type_mismatch_with_existing_attr(ddb):
    name = "val-delete-mismatch"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["x"]}})
        with pytest.raises(ClientError) as exc:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="DELETE tags :v",
                ExpressionAttributeValues={":v": {"NS": ["1"]}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "An operand in the update expression has an incorrect data type"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_add_and_delete_still_work_on_matching_types(ddb):
    """Sanity: valid ADD/DELETE on matching types keep working."""
    name = "val-add-del-ok"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}, "tags": {"SS": ["x"]}, "num": {"N": "1"}})
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="ADD tags :t, num :n",
            ExpressionAttributeValues={":t": {"SS": ["y"]}, ":n": {"N": "2"}},
        )
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="DELETE tags :d",
            ExpressionAttributeValues={":d": {"SS": ["x"]}},
        )
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item["tags"] == {"SS": ["y"]}
        assert item["num"] == {"N": "3"}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_empty_string_operand_on_key_attr_rejected(ddb):
    """Key-condition operands are validated like key values: empty strings
    are rejected with the same error AWS raises for empty key attributes."""
    name = "val-kce-empty-operand"
    _create_composite_table(ddb, name)
    try:
        with pytest.raises(ClientError) as exc:
            ddb.query(
                TableName=name,
                KeyConditionExpression="pk = :p AND sk BETWEEN :lo AND :hi",
                ExpressionAttributeValues={
                    ":p": {"S": "a"}, ":lo": {"S": ""}, ":hi": {"S": "z"},
                },
            )
        _assert_empty_key_rejected(exc, "sk")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_esk_outside_range_predicate_rejected(ddb):
    """An ExclusiveStartKey whose sort value violates the key condition could
    never have been issued by a previous page; AWS rejects it."""
    name = "val-esk-predicate"
    _create_composite_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "sk": {"S": "sibling-1"}})
        with pytest.raises(ClientError) as exc:
            ddb.query(
                TableName=name,
                KeyConditionExpression="pk = :p AND begins_with(sk, :pre)",
                ExpressionAttributeValues={":p": {"S": "a"}, ":pre": {"S": "sibling"}},
                ExclusiveStartKey={"pk": {"S": "a"}, "sk": {"S": "x"}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert "does not match the range key predicate" in err["Message"]

        # A cursor inside the predicate stays valid even when no item matches it.
        resp = ddb.query(
            TableName=name,
            KeyConditionExpression="pk = :p AND begins_with(sk, :pre)",
            ExpressionAttributeValues={":p": {"S": "a"}, ":pre": {"S": "sibling"}},
            ExclusiveStartKey={"pk": {"S": "a"}, "sk": {"S": "sibling-0"}},
        )
        assert resp["Count"] == 1
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_update_list_append_missing_attr_rejected(ddb):
    name = "val-list-append-missing"
    _create_update_item_table(ddb, name)
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "k"}})
        with pytest.raises(ClientError) as exc:
            ddb.update_item(
                TableName=name,
                Key={"pk": {"S": "k"}},
                UpdateExpression="SET lst = list_append(lst, :v)",
                ExpressionAttributeValues={":v": {"L": [{"S": "x"}]}},
            )
        err = exc.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == "The provided expression refers to an attribute that does not exist in the item"

        # list_append on an existing (even empty) list keeps working, and
        # if_not_exists remains the sanctioned way to handle absence.
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET lst = if_not_exists(lst, :empty)",
            ExpressionAttributeValues={":empty": {"L": []}},
        )
        ddb.update_item(
            TableName=name,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET lst = list_append(lst, :v)",
            ExpressionAttributeValues={":v": {"L": [{"S": "x"}]}},
        )
        item = ddb.get_item(TableName=name, Key={"pk": {"S": "k"}})["Item"]
        assert item["lst"] == {"L": [{"S": "x"}]}
    finally:
        ddb.delete_table(TableName=name)


# ---------------------------------------------------------------------------
# Stream-record retention (white-box: the backlog lives in-process, so these
# assert against the module rather than over the wire).
# ---------------------------------------------------------------------------


@pytest.fixture
def ddb_stream_state():
    from ministack.core.responses import set_request_account_id, set_request_region
    from ministack.services import dynamodb as ddb_service

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    records = dict(ddb_service._stream_records._data)
    trimmed = dict(ddb_service._stream_trimmed._data)
    ddb_service._stream_records._data.clear()
    ddb_service._stream_trimmed._data.clear()
    try:
        yield ddb_service
    finally:
        ddb_service._stream_records._data.clear()
        ddb_service._stream_trimmed._data.clear()
        ddb_service._stream_records._data.update(records)
        ddb_service._stream_trimmed._data.update(trimmed)


def _stream_record(created_at):
    return {"dynamodb": {"ApproximateCreationDateTime": int(created_at)}}


def test_dynamodb_stream_records_expire_after_retention_window(ddb_stream_state):
    ddb_service = ddb_stream_state
    name = "retention-table"
    now = time.time()
    ddb_service._stream_records[name] = [
        _stream_record(now - ddb_service._STREAM_RETENTION_SECONDS - 60),
        _stream_record(now - ddb_service._STREAM_RETENTION_SECONDS - 30),
        _stream_record(now),
    ]

    ddb_service._trim_stream_records(name)

    assert len(ddb_service._stream_records[name]) == 1
    assert ddb_service.stream_start_position(name) == 2
    assert ddb_service.stream_end_position(name) == 3
    # A consumer that was behind the horizon resumes at the oldest live record.
    assert ddb_service.stream_records_since(name, 0, 10) == [_stream_record(now)]


def test_dynamodb_delete_table_releases_stream_records(ddb, ddb_stream_state):
    ddb_service = ddb_stream_state
    name = f"stream-drop-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    ddb.put_item(TableName=name, Item={"pk": {"S": "k1"}})
    ddb.delete_table(TableName=name)

    # The emulator under test is the container, so assert through the API the
    # backlog is gone with the table: recreating it starts from an empty stream.
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    try:
        stream_arn = ddb.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        streams = _ddb_streams_client("us-east-1")
        shard = streams.describe_stream(StreamArn=stream_arn)["StreamDescription"]["Shards"][0]
        it = streams.get_shard_iterator(
            StreamArn=stream_arn,
            ShardId=shard["ShardId"],
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]
        assert streams.get_records(ShardIterator=it)["Records"] == []
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_delete_table_in_process_drops_backlog(ddb_stream_state):
    ddb_service = ddb_stream_state
    name = "in-process-drop"
    ddb_service._stream_records[name] = [_stream_record(time.time())]
    ddb_service._stream_trimmed[name] = 3

    ddb_service.drop_stream_records(name)

    assert name not in ddb_service._stream_records
    assert ddb_service.stream_start_position(name) == 0
    assert ddb_service.stream_end_position(name) == 0


# ---------------------------------------------------------------------------
# UpdateExpression key-attribute pre-check
# ---------------------------------------------------------------------------


@pytest.fixture
def key_guard_table(ddb):
    """Table whose key names are also usable as expression alias suffixes, so a
    `#part` alias or `:part` value reference textually contains the key name."""
    name = f"key-guard-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name,
        KeySchema=[
            {"AttributeName": "part", "KeyType": "HASH"},
            {"AttributeName": "sort", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "part", "AttributeType": "S"},
            {"AttributeName": "sort", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(
        TableName=name,
        Item={
            "part": {"S": "p1"},
            "sort": {"S": "s1"},
            "other-part": {"S": "before"},
            "tally": {"N": "1"},
        },
    )
    try:
        yield name
    finally:
        ddb.delete_table(TableName=name)


_GUARD_KEY = {"part": {"S": "p1"}, "sort": {"S": "s1"}}


def test_update_alias_named_after_key_targets_non_key_attribute(ddb, key_guard_table):
    resp = ddb.update_item(
        TableName=key_guard_table,
        Key=_GUARD_KEY,
        ReturnValues="UPDATED_NEW",
        UpdateExpression="set #part = :part",
        ExpressionAttributeNames={"#part": "other-part"},
        ExpressionAttributeValues={":part": {"S": "after"}},
    )
    assert resp["Attributes"] == {"other-part": {"S": "after"}}

    item = ddb.get_item(TableName=key_guard_table, Key=_GUARD_KEY)["Item"]
    assert item["part"] == {"S": "p1"}
    assert item["sort"] == {"S": "s1"}
    assert item["other-part"] == {"S": "after"}


def _assert_key_update_rejected(exc_info, key_name):
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"] == (
        f"One or more parameter values were invalid: Cannot update attribute {key_name}. "
        "This attribute is part of the key"
    )
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_update_rejects_direct_partition_key_set(ddb, key_guard_table):
    with pytest.raises(ClientError) as ei:
        ddb.update_item(
            TableName=key_guard_table,
            Key=_GUARD_KEY,
            UpdateExpression="SET part = :v",
            ExpressionAttributeValues={":v": {"S": "other"}},
        )
    _assert_key_update_rejected(ei, "part")


def test_update_rejects_direct_sort_key_set(ddb, key_guard_table):
    with pytest.raises(ClientError) as ei:
        ddb.update_item(
            TableName=key_guard_table,
            Key=_GUARD_KEY,
            UpdateExpression="SET sort = :v",
            ExpressionAttributeValues={":v": {"S": "other"}},
        )
    _assert_key_update_rejected(ei, "sort")


def test_update_rejects_alias_resolving_to_partition_key(ddb, key_guard_table):
    with pytest.raises(ClientError) as ei:
        ddb.update_item(
            TableName=key_guard_table,
            Key=_GUARD_KEY,
            UpdateExpression="SET #k = :v",
            ExpressionAttributeNames={"#k": "part"},
            ExpressionAttributeValues={":v": {"S": "other"}},
        )
    _assert_key_update_rejected(ei, "part")


def test_update_rejects_remove_of_key_attribute(ddb, key_guard_table):
    with pytest.raises(ClientError) as ei:
        ddb.update_item(
            TableName=key_guard_table,
            Key=_GUARD_KEY,
            UpdateExpression="REMOVE #k",
            ExpressionAttributeNames={"#k": "sort"},
        )
    _assert_key_update_rejected(ei, "sort")


def test_update_rejects_add_on_key_attribute(ddb, key_guard_table):
    with pytest.raises(ClientError) as ei:
        ddb.update_item(
            TableName=key_guard_table,
            Key=_GUARD_KEY,
            UpdateExpression="ADD part :v",
            ExpressionAttributeValues={":v": {"N": "1"}},
        )
    _assert_key_update_rejected(ei, "part")


def test_update_allows_value_reference_named_after_key(ddb, key_guard_table):
    resp = ddb.update_item(
        TableName=key_guard_table,
        Key=_GUARD_KEY,
        ReturnValues="UPDATED_NEW",
        UpdateExpression="SET label = :sort ADD tally :one",
        ExpressionAttributeValues={":sort": {"S": "v"}, ":one": {"N": "2"}},
    )
    assert resp["Attributes"]["label"] == {"S": "v"}
    assert resp["Attributes"]["tally"] == {"N": "3"}


def test_unicode_dynamodb_item(ddb):
    table = "unicode-ddb"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    item = {"pk": {"S": "ключ"}, "value": {"S": "значение 日本語 مرحبا"}}
    ddb.put_item(TableName=table, Item=item)
    resp = ddb.get_item(TableName=table, Key={"pk": {"S": "ключ"}})
    assert resp["Item"]["value"]["S"] == "значение 日本語 مرحبا"


def test_contributor_insights_last_update_is_int_epoch(ddb):
    """LastUpdateDateTime rides the wire as an int epoch (project convention;
    a float breaks Java SDK v2 timestamp parsing). Raw HTTP because boto3
    converts either form to datetime and hides the difference."""
    table = "ci-int-epoch"
    ddb.create_table(
        TableName=table,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    try:
        code, _ = _raw_ddb("UpdateContributorInsights", {
            "TableName": table,
            "ContributorInsightsAction": "ENABLE",
        })
        assert code == 200
        code, body = _raw_ddb("DescribeContributorInsights", {"TableName": table})
        assert code == 200
        lud = body.get("LastUpdateDateTime")
        if lud is not None:
            assert isinstance(lud, int), f"expected int epoch, got {type(lud).__name__}: {lud}"
    finally:
        ddb.delete_table(TableName=table)

def test_dynamodb_restore_rebuilds_item_store_for_every_account_and_region():
    import asyncio
    from collections import defaultdict

    from ministack.core.responses import (
        AccountRegionScopedDict,
        request_scope,
        set_request_account_id,
        set_request_region,
    )
    from ministack.services import dynamodb as ddb_service

    table_name = f"restore-scope-{_uuid_mod.uuid4().hex[:8]}"
    scopes = (("000000000000", "us-east-1"), ("111111111111", "eu-west-1"))

    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    ddb_service.reset()
    tables = AccountRegionScopedDict()
    for account_id, region in scopes:
        tables.set_scoped(
            account_id,
            region,
            table_name,
            {
                "TableName": table_name,
                "TableArn": f"arn:aws:dynamodb:{region}:{account_id}:table/{table_name}",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "pk_name": "pk",
                "sk_name": None,
                "TableStatus": "ACTIVE",
                # Plain dicts - returned directly from JSON decoder
                "items": {"existing": {"__no_sort__": {"pk": {"S": "existing"}}}},
            },
        )

    def _call(action, payload):
        headers = {
            "x-amz-target": f"DynamoDB_20120810.{action}",
            "content-type": "application/x-amz-json-1.0",
        }
        status, _, body = asyncio.run(
            ddb_service.handle_request("POST", "/", headers, json.dumps(payload).encode(), {})
        )
        return status, json.loads(body)

    try:
        ddb_service.load_persisted_state({"tables": tables})

        for account_id, region in scopes:
            items = ddb_service._tables.get_scoped(account_id, region, table_name)["items"]
            assert isinstance(items, defaultdict), (account_id, region)

            with request_scope(account_id, region):
                status, body = _call("UpdateItem", {
                    "TableName": table_name,
                    "Key": {"pk": {"S": "new-after-restart"}},
                    "UpdateExpression": "SET attr = :v",
                    "ExpressionAttributeValues": {":v": {"S": "value"}},
                    "ReturnValues": "ALL_NEW",
                })
                assert status == 200, (account_id, region, body)
                assert body["Attributes"]["attr"] == {"S": "value"}

                status, body = _call("PutItem", {
                    "TableName": table_name,
                    "Item": {"pk": {"S": "another-after-restart"}},
                })
                assert status == 200, (account_id, region, body)

                status, body = _call("GetItem", {
                    "TableName": table_name,
                    "Key": {"pk": {"S": "existing"}},
                })
                assert status == 200
                assert body["Item"] == {"pk": {"S": "existing"}}
    finally:
        ddb_service.reset()


def test_dynamodb_global_table_replica_lifecycle():
    home, other = _ddb_client("us-east-1"), _ddb_client("us-west-2")
    name = f"gt-{_uuid_mod.uuid4().hex[:8]}"
    home.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}])
    home.put_item(TableName=name, Item={"pk": {"S": "before"}})
    home.update_time_to_live(TableName=name, TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"})
    try:
        home.update_table(TableName=name, ReplicaUpdates=[{"Create": {"RegionName": "us-west-2"}}])

        table = home.describe_table(TableName=name)["Table"]
        assert table["GlobalTableVersion"] == "2019.11.21"
        assert table["Replicas"] == [{"RegionName": "us-west-2", "ReplicaStatus": "ACTIVE"}]
        assert table["StreamSpecification"] == {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
        replica = other.describe_table(TableName=name)["Table"]
        assert replica["Replicas"] == [{"RegionName": "us-east-1", "ReplicaStatus": "ACTIVE"}]
        assert replica["TableArn"].startswith("arn:aws:dynamodb:us-west-2:")
        assert replica["DeletionProtectionEnabled"] is False
        assert other.describe_time_to_live(TableName=name)["TimeToLiveDescription"]["AttributeName"] == "ttl"

        # Existing items are copied; writes replicate both ways.
        assert other.get_item(TableName=name, Key={"pk": {"S": "before"}})["Item"]
        home.put_item(TableName=name, Item={"pk": {"S": "a"}, "v": {"N": "1"}})
        assert other.get_item(TableName=name, Key={"pk": {"S": "a"}})["Item"]["v"] == {"N": "1"}
        other.update_item(TableName=name, Key={"pk": {"S": "a"}}, UpdateExpression="SET v = :v",
                          ExpressionAttributeValues={":v": {"N": "2"}})
        assert home.get_item(TableName=name, Key={"pk": {"S": "a"}})["Item"]["v"] == {"N": "2"}
        other.delete_item(TableName=name, Key={"pk": {"S": "a"}})
        assert "Item" not in home.get_item(TableName=name, Key={"pk": {"S": "a"}})

        home.update_table(TableName=name, ReplicaUpdates=[{"Delete": {"RegionName": "us-west-2"}}])
        with pytest.raises(ClientError) as exc:
            other.describe_table(TableName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        table = home.describe_table(TableName=name)["Table"]
        assert "Replicas" not in table and "GlobalTableVersion" not in table
    finally:
        for client in (other, home):
            with contextlib.suppress(ClientError):
                client.delete_table(TableName=name)


def test_dynamodb_global_table_replica_update_errors():
    home, other = _ddb_client("us-east-1"), _ddb_client("us-west-2")
    name = f"gt-err-{_uuid_mod.uuid4().hex[:8]}"
    spec = dict(BillingMode="PAY_PER_REQUEST",
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}])
    home.create_table(TableName=name, **spec)
    other.create_table(TableName=name, **spec)
    try:
        cases = [
            ([{"Create": {"RegionName": "us-east-1"}}],
             "Cannot add, delete, or update the local region through ReplicaUpdates. "
             "Use CreateTable, DeleteTable, or UpdateTable as required."),
            ([{"Create": {"RegionName": "us-west-2"}}],
             f"Failed to create a the new replica of table with name: '{name}' "
             "because one or more replicas already existed as tables."),
            ([{"Delete": {"RegionName": "eu-west-1"}}],
             "Replica specified in the Replica Update or Replica Delete action of the request was not found."),
        ]
        for updates, message in cases:
            with pytest.raises(ClientError) as exc:
                home.update_table(TableName=name, ReplicaUpdates=updates)
            assert exc.value.response["Error"]["Code"] == "ValidationException"
            assert exc.value.response["Error"]["Message"] == message
        assert "Replicas" not in home.describe_table(TableName=name)["Table"]
    finally:
        for client in (other, home):
            with contextlib.suppress(ClientError):
                client.delete_table(TableName=name)


def test_dynamodb_gsi_query_tracks_every_write_path(ddb):
    name = f"gsi-track-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                              {"AttributeName": "g", "AttributeType": "S"},
                              {"AttributeName": "r", "AttributeType": "N"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[{"IndexName": "byG",
                                 "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"},
                                               {"AttributeName": "r", "KeyType": "RANGE"}],
                                 "Projection": {"ProjectionType": "ALL"}}])

    def gsi(g):
        resp = ddb.query(TableName=name, IndexName="byG", KeyConditionExpression="g = :g",
                         ExpressionAttributeValues={":g": {"S": g}})
        return [it["pk"]["S"] for it in resp["Items"]]

    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "g": {"S": "x"}, "r": {"N": "2"}})
        ddb.put_item(TableName=name, Item={"pk": {"S": "b"}, "g": {"S": "x"}, "r": {"N": "1"}})
        ddb.put_item(TableName=name, Item={"pk": {"S": "sparse"}, "g": {"S": "x"}})
        assert gsi("x") == ["b", "a"]

        ddb.update_item(TableName=name, Key={"pk": {"S": "a"}}, UpdateExpression="SET g = :y",
                        ExpressionAttributeValues={":y": {"S": "y"}})
        assert gsi("x") == ["b"] and gsi("y") == ["a"]

        ddb.batch_write_item(RequestItems={name: [
            {"PutRequest": {"Item": {"pk": {"S": "c"}, "g": {"S": "y"}, "r": {"N": "0"}}}},
            {"DeleteRequest": {"Key": {"pk": {"S": "b"}}}}]})
        assert gsi("x") == [] and gsi("y") == ["c", "a"]

        ddb.transact_write_items(TransactItems=[
            {"Update": {"TableName": name, "Key": {"pk": {"S": "c"}}, "UpdateExpression": "SET g = :z",
                        "ExpressionAttributeValues": {":z": {"S": "z"}}}},
            {"Delete": {"TableName": name, "Key": {"pk": {"S": "a"}}}}])
        assert gsi("y") == [] and gsi("z") == ["c"]

        ddb.execute_statement(Statement=f"UPDATE \"{name}\" SET g = 'w' WHERE pk = 'c'")
        assert gsi("z") == [] and gsi("w") == ["c"]
        ddb.execute_statement(Statement=f"INSERT INTO \"{name}\" VALUE {{'pk': 'd', 'g': 'w', 'r': 9}}")
        assert gsi("w") == ["c", "d"]
        ddb.execute_statement(Statement=f"DELETE FROM \"{name}\" WHERE pk = 'c'")
        assert gsi("w") == ["d"]

        ddb.delete_item(TableName=name, Key={"pk": {"S": "d"}})
        assert gsi("w") == []
        assert ddb.describe_table(TableName=name)["Table"]["ItemCount"] == 1
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_index_membership_not_persisted():
    from ministack.services import dynamodb as _d
    table = {"pk_name": "pk", "sk_name": None, "items": _d.defaultdict(dict),
             "GlobalSecondaryIndexes": [{"IndexName": "byG",
                                         "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}]}]}
    _d._set_item(table, "a", "__no_sort__", {"pk": {"S": "a"}, "g": {"S": "x"}})
    assert _d._index_members(table) == {"byG": {"x": {("a", "__no_sort__"): None}}}
    _d._set_item(table, "a", "__no_sort__", {"pk": {"S": "a"}, "g": {"S": "y"}})
    _d._set_item(table, "b", "__no_sort__", {"pk": {"S": "b"}})
    assert _d._index_members(table) == {"byG": {"y": {("a", "__no_sort__"): None}}}
    assert table["ItemCount"] == 2
    _d._remove_item(table, "a", "__no_sort__")
    assert _d._index_members(table) == {"byG": {}} and table["ItemCount"] == 1
    assert "a" not in table["items"]
    _d._tables.set_scoped("000000000000", "us-east-1", "persist-probe", table)
    try:
        state = _d.get_state()["tables"].get_scoped("000000000000", "us-east-1", "persist-probe")
        assert _d._INDEX_MEMBERS not in state and _d._INDEX_MEMBERS in table
    finally:
        _d._tables.pop_scoped("000000000000", "us-east-1", "persist-probe", None)


def test_dynamodb_client_request_token_expires_after_ten_minutes(monkeypatch):
    from ministack.services import dynamodb as _d
    now = [1_000_000.0]
    monkeypatch.setattr(_d.time, "time", lambda: now[0])
    monkeypatch.setattr(_d, "_txn_token_sweep_at", 0.0)
    token, stale = f"crt-{_uuid_mod.uuid4().hex}", f"crt-{_uuid_mod.uuid4().hex}"
    try:
        _d._txn_token_store(stale, {"signature": {}, "response": {}})
        now[0] += 300
        _d._txn_token_store(token, {"signature": {}, "response": {}})
        now[0] += 299
        assert _d._txn_token_lookup(stale) is not None
        now[0] += 1
        assert _d._txn_token_lookup(stale) is None
        assert _d._txn_token_lookup(token) is not None
        now[0] += 300
        assert _d._txn_token_lookup(token) is None
        _d._txn_token_store(f"crt-{_uuid_mod.uuid4().hex}", {"signature": {}, "response": {}})
        assert all(t not in (token, stale) for _, _, t in (k for k, _ in _d._txn_idempotency.all_items()))
    finally:
        _d._txn_idempotency.pop(token, None)
        _d._txn_idempotency.pop(stale, None)


def test_dynamodb_stream_skips_writes_that_change_nothing(ddb, ddb_streams):
    name = f"noop-stream-{_uuid_mod.uuid4().hex[:8]}"
    arn = ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )["TableDescription"]["LatestStreamArn"]
    try:
        item = {"pk": {"S": "a"}, "v": {"N": "1"}}
        ddb.put_item(TableName=name, Item=item)
        ddb.put_item(TableName=name, Item=item)
        ddb.update_item(TableName=name, Key={"pk": {"S": "a"}}, UpdateExpression="SET v = :v",
                        ExpressionAttributeValues={":v": {"N": "1"}})
        ddb.update_item(TableName=name, Key={"pk": {"S": "a"}}, UpdateExpression="SET v = :v",
                        ExpressionAttributeValues={":v": {"N": "2"}})
        shard = ddb_streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"][0]["ShardId"]
        it = ddb_streams.get_shard_iterator(StreamArn=arn, ShardId=shard,
                                            ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        events = [r["eventName"] for r in ddb_streams.get_records(ShardIterator=it)["Records"]]
        assert events == ["INSERT", "MODIFY"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_gsi_multi_attribute_keys(ddb):
    name = f"multi-key-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "a", "b", "s1", "s2")],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[{
            "IndexName": "Idx", "Projection": {"ProjectionType": "ALL"},
            "KeySchema": [{"AttributeName": "a", "KeyType": "HASH"}, {"AttributeName": "b", "KeyType": "HASH"},
                          {"AttributeName": "s1", "KeyType": "RANGE"}, {"AttributeName": "s2", "KeyType": "RANGE"}],
        }])

    def query(cond, **vals):
        return ddb.query(TableName=name, IndexName="Idx", KeyConditionExpression=cond,
                         ExpressionAttributeValues={f":{k}": {"S": v} for k, v in vals.items()})

    try:
        rows = [("1", "x", "y", "p", "2"), ("2", "x", "y", "p", "1"), ("3", "x", "y", "q", "1"),
                ("4", "x", "z", "p", "1"), ("5", "x", "y", "p", None)]
        for pk, a, b, s1, s2 in rows:
            item = {"pk": {"S": pk}, "a": {"S": a}, "b": {"S": b}, "s1": {"S": s1}}
            if s2:
                item["s2"] = {"S": s2}
            ddb.put_item(TableName=name, Item=item)

        def pks(resp):
            return [it["pk"]["S"] for it in resp["Items"]]

        assert pks(query("a = :a AND b = :b", a="x", b="y")) == ["2", "1", "3"]
        assert pks(query("a = :a AND b = :b AND s1 = :s1 AND s2 >= :s2", a="x", b="y", s1="p", s2="2")) == ["1"]
        assert pks(query("a = :a AND b = :b AND begins_with(s1, :s1)", a="x", b="y", s1="q")) == ["3"]
        page = ddb.query(TableName=name, IndexName="Idx", Limit=1, KeyConditionExpression="a = :a AND b = :b",
                         ExpressionAttributeValues={":a": {"S": "x"}, ":b": {"S": "y"}})
        assert set(page["LastEvaluatedKey"]) == {"pk", "a", "b", "s1", "s2"}
        rest = ddb.query(TableName=name, IndexName="Idx", ExclusiveStartKey=page["LastEvaluatedKey"],
                         KeyConditionExpression="a = :a AND b = :b",
                         ExpressionAttributeValues={":a": {"S": "x"}, ":b": {"S": "y"}})
        assert pks(rest) == ["1", "3"]

        with pytest.raises(ClientError) as exc:
            query("a = :a", a="x")
        assert exc.value.response["Error"]["Message"] == "Query condition missed key schema element: b"
        for cond, vals in (("a = :a AND b = :b AND s2 = :s2", {"s2": "1"}),
                           ("a = :a AND b = :b AND s1 > :s1 AND s2 = :s2", {"s1": "a", "s2": "1"})):
            with pytest.raises(ClientError) as exc:
                query(cond, a="x", b="y", **vals)
            assert exc.value.response["Error"]["Message"] == (
                "RANGE key attributes s1 must have equality conditions specified in the query "
                "because a condition is present on key attribute s2")
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_query_and_scan_pages_stop_at_1mb(ddb):
    name = f"page-1mb-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                              {"AttributeName": "sk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}])
    try:
        for i in range(30):
            ddb.put_item(TableName=name, Item={"pk": {"S": "p"}, "sk": {"S": f"{i:03}"}, "b": {"S": "x" * 100_000}})
        for op, kwargs in (("query", {"KeyConditionExpression": "pk = :p",
                                      "ExpressionAttributeValues": {":p": {"S": "p"}}}),
                           ("scan", {})):
            pages, start = [], None
            while True:
                extra = {"ExclusiveStartKey": start} if start else {}
                resp = getattr(ddb, op)(TableName=name, **kwargs, **extra)
                pages.append(resp["Count"])
                start = resp.get("LastEvaluatedKey")
                if not start:
                    break
            assert pages == [11, 11, 8], (op, pages)
        filtered = ddb.scan(TableName=name, FilterExpression="sk = :none",
                            ExpressionAttributeValues={":none": {"S": "none"}})
        assert filtered["Count"] == 0 and filtered["ScannedCount"] == 11 and "LastEvaluatedKey" in filtered
    finally:
        ddb.delete_table(TableName=name)


def _vector_index(name="vix", attr="embedding", dims=3, fn="COSINE", **extra):
    return {"IndexName": name, "VectorAttribute": {"AttributeName": attr}, "Dimensions": dims,
            "DistanceFunction": fn, "Projection": {"ProjectionType": "ALL"}, **extra}


def _vector_table(ddb, name, indexes, attrs=("pk",)):
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": a, "AttributeType": "S"} for a in attrs],
        VectorIndexes=indexes,
    )


def _vec(*ns):
    return {"L": [{"N": str(n)} for n in ns]}


def test_dynamodb_vector_index_create_describe_and_search(ddb):
    name = f"vec-{_uuid_mod.uuid4().hex[:8]}"
    _vector_table(ddb, name, [_vector_index("cos"), _vector_index("dot", fn="DOT_PRODUCT")])
    try:
        ix = ddb.describe_table(TableName=name)["Table"]["VectorIndexes"][0]
        assert ix["IndexStatus"] == "ACTIVE" and "Backfilling" not in ix
        assert ix["IndexArn"].endswith(f"table/{name}/index/cos")
        for pk, v in (("a", (1, 0, 0)), ("b", (0, 1, 0)), ("c", (-1, 0, 0))):
            ddb.put_item(TableName=name, Item={"pk": {"S": pk}, "label": {"S": pk}, "embedding": _vec(*v)})
        res = ddb.search_vectors(TableName=name, IndexName="cos", SearchVector=[{"N": "1"}, {"N": "0"}, {"N": "0"}], TopK=3)
        assert [(r["Item"]["pk"]["S"], r["Score"]) for r in res["SearchResults"]] == [("a", 0), ("b", 1), ("c", 2)]
        assert "embedding" not in res["SearchResults"][0]["Item"]
        res = ddb.search_vectors(TableName=name, IndexName="dot", SearchVector=[{"N": "1"}, {"N": "0"}, {"N": "0"}],
                                 TopK=1, ReturnConsumedCapacity="TOTAL")
        assert res["SearchResults"][0]["Score"] == 1
        assert set(res["ConsumedCapacity"]) == {"VectorSearchRequestBytes"}
        with pytest.raises(ClientError) as exc:
            ddb.search_vectors(TableName=name, IndexName="cos", SearchVector=[{"N": "1"}], TopK=1)
        assert exc.value.response["Error"]["Message"] == "Input search vector dimension 1 does not match vector index dimension 3"
        with pytest.raises(ClientError) as exc:
            ddb.search_vectors(TableName=name, IndexName="cos", SearchVector=[{"N": "1"}] * 3, TopK=101)
        assert "between 1 and 100 inclusive" in exc.value.response["Error"]["Message"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_vector_index_validates_writes(ddb):
    name = f"vec-{_uuid_mod.uuid4().hex[:8]}"
    _vector_table(ddb, name, [_vector_index("plain")])
    try:
        with pytest.raises(ClientError) as exc:
            ddb.put_item(TableName=name, Item={"pk": {"S": "x"}, "embedding": _vec(1, 0)})
        assert exc.value.response["Error"]["Message"] == (
            "One or more parameter values were invalid. Invalid size for parameter embedding, "
            "Expected: 3, Actual: 2 IndexName: plain")
        with pytest.raises(ClientError) as exc:
            ddb.transact_write_items(TransactItems=[{"Put": {"TableName": name,
                                                             "Item": {"pk": {"S": "x"}, "embedding": {"S": "v"}}}}])
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_vector_index_rejects_provisioned_tables(ddb):
    with pytest.raises(ClientError) as exc:
        ddb.create_table(
            TableName=f"vec-{_uuid_mod.uuid4().hex[:8]}",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
            VectorIndexes=[_vector_index()],
        )
    assert exc.value.response["Error"]["Message"] == (
        "One or more parameter values were invalid: Vector indexes are only supported for PAY_PER_REQUEST tables")


def test_dynamodb_vector_index_added_by_update_table(ddb):
    name = f"vec-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(TableName=name, BillingMode="PAY_PER_REQUEST",
                     KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                     AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}])
    try:
        resp = ddb.update_table(TableName=name, VectorIndexUpdates=[{"Create": _vector_index()}])
        assert resp["TableDescription"]["TableStatus"] == "UPDATING"
        ix = resp["TableDescription"]["VectorIndexes"][0]
        assert ix["IndexStatus"] == "CREATING" and ix["Backfilling"] is False
        with pytest.raises(ClientError) as exc:
            ddb.search_vectors(TableName=name, IndexName="vix", SearchVector=[{"N": "1"}] * 3, TopK=1)
        assert exc.value.response["Error"]["Message"] == "The table does not have the specified index: vix"
        # Standard retries back off on LimitExceededException and would outlast the allocation phase.
        no_retry = boto3.client("dynamodb", endpoint_url=ddb.meta.endpoint_url, region_name=ddb.meta.region_name,
                                aws_access_key_id="test", aws_secret_access_key="test",
                                config=Config(retries={"total_max_attempts": 1}))
        with pytest.raises(ClientError) as exc:
            no_retry.update_table(TableName=name, VectorIndexUpdates=[{"Create": _vector_index("vix2")}])
        assert exc.value.response["Error"]["Code"] == "LimitExceededException"
        with pytest.raises(ClientError) as exc:
            ddb.delete_table(TableName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceInUseException"
        with pytest.raises(ClientError) as exc:
            ddb.update_table(TableName=name, VectorIndexUpdates=[{"Delete": {"IndexName": "vix"}}])
        assert "resource allocation phase" in exc.value.response["Error"]["Message"]
        for _ in range(60):
            ix = ddb.describe_table(TableName=name)["Table"]["VectorIndexes"][0]
            if ix.get("Backfilling") is True:
                break
            time.sleep(0.5)
        assert ix["IndexStatus"] == "CREATING"
        ddb.update_table(TableName=name, VectorIndexUpdates=[{"Delete": {"IndexName": "vix"}}])
        assert "VectorIndexes" not in ddb.describe_table(TableName=name)["Table"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_vector_write_capacity_in_batch_and_transactions(ddb):
    name = f"vec-{_uuid_mod.uuid4().hex[:8]}"
    _vector_table(ddb, name, [_vector_index()])
    try:
        resp = ddb.batch_write_item(RequestItems={name: [{"PutRequest": {"Item": {"pk": {"S": "a"}, "embedding": _vec(1, 0, 0)}}}]},
                                    ReturnConsumedCapacity="INDEXES")
        assert resp["ConsumedCapacity"][0]["VectorIndexes"]["vix"]["VectorWriteRequestBytes"] == 1024
        resp = ddb.transact_write_items(TransactItems=[{"Put": {"TableName": name, "Item": {"pk": {"S": "b"}, "embedding": _vec(0, 1, 0)}}}],
                                        ReturnConsumedCapacity="INDEXES")
        assert resp["ConsumedCapacity"][0]["VectorIndexes"]["vix"]["VectorWriteRequestBytes"] == 1024
        resp = ddb.put_item(TableName=name, Item={"pk": {"S": "b"}, "embedding": _vec(0, 1, 0)}, ReturnConsumedCapacity="INDEXES")
        assert "VectorIndexes" not in resp["ConsumedCapacity"]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_vector_indexes_survive_backup_restore_and_pitr(ddb):
    name = f"vec-{_uuid_mod.uuid4().hex[:8]}"
    schema = [{"AttributeName": "tenant", "SearchSchemaElementType": "HASH"}]
    _vector_table(ddb, name, [_vector_index("plain"), _vector_index("schema", SearchSchema=schema)], attrs=("pk", "tenant"))
    restored = []
    try:
        ddb.put_item(TableName=name, Item={"pk": {"S": "a"}, "tenant": {"S": "t"}, "embedding": _vec(1, 0, 0)})
        backup = ddb.create_backup(TableName=name, BackupName="vec-backup")["BackupDetails"]["BackupArn"]
        feat = ddb.describe_backup(BackupArn=backup)["BackupDescription"]["SourceTableFeatureDetails"]
        assert [v["IndexName"] for v in feat["VectorIndexes"]] == ["plain", "schema"]
        assert "IndexStatus" not in feat["VectorIndexes"][0]

        full = f"{name}-full"
        restored.append(full)
        ddb.restore_table_from_backup(TargetTableName=full, BackupArn=backup)
        assert [v["IndexName"] for v in ddb.describe_table(TableName=full)["Table"]["VectorIndexes"]] == ["plain", "schema"]
        res = ddb.search_vectors(TableName=full, IndexName="schema", SearchVector=[{"N": "1"}] * 3, TopK=1,
                                 SearchConditionExpression="tenant = :t", ExpressionAttributeValues={":t": {"S": "t"}})
        assert res["SearchResults"][0]["Item"]["pk"]["S"] == "a"

        trimmed = f"{name}-trimmed"
        restored.append(trimmed)
        ddb.restore_table_from_backup(TargetTableName=trimmed, BackupArn=backup,
                                      VectorIndexOverride=[_vector_index("plain")])
        table = ddb.describe_table(TableName=trimmed)["Table"]
        assert [v["IndexName"] for v in table["VectorIndexes"]] == ["plain"]
        assert [a["AttributeName"] for a in table["AttributeDefinitions"]] == ["pk"]

        none = f"{name}-none"
        restored.append(none)
        ddb.restore_table_from_backup(TargetTableName=none, BackupArn=backup, VectorIndexOverride=[])
        assert "VectorIndexes" not in ddb.describe_table(TableName=none)["Table"]

        ddb.update_continuous_backups(TableName=name, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True})
        pitr = f"{name}-pitr"
        restored.append(pitr)
        ddb.restore_table_to_point_in_time(SourceTableName=name, TargetTableName=pitr, UseLatestRestorableTime=True)
        assert [v["IndexName"] for v in ddb.describe_table(TableName=pitr)["Table"]["VectorIndexes"]] == ["plain", "schema"]
    finally:
        for t in [name] + restored:
            with contextlib.suppress(ClientError):
                ddb.delete_table(TableName=t)
        with contextlib.suppress(ClientError, NameError):
            ddb.delete_backup(BackupArn=backup)


def test_dynamodb_restore_to_point_in_time_keeps_secondary_indexes(ddb):
    name = f"pitr-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "g", "AttributeType": "S"}],
        GlobalSecondaryIndexes=[{"IndexName": "by-g", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                                 "Projection": {"ProjectionType": "ALL"}}],
    )
    target = f"{name}-r"
    try:
        ddb.update_continuous_backups(TableName=name, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True})
        ddb.restore_table_to_point_in_time(SourceTableName=name, TargetTableName=target, UseLatestRestorableTime=True)
        assert [g["IndexName"] for g in ddb.describe_table(TableName=target)["Table"]["GlobalSecondaryIndexes"]] == ["by-g"]
    finally:
        for t in (name, target):
            with contextlib.suppress(ClientError):
                ddb.delete_table(TableName=t)


def test_dynamodb_import_table_creates_vector_indexes(ddb):
    name = f"vec-imp-{_uuid_mod.uuid4().hex[:8]}"
    ddb.import_table(
        S3BucketSource={"S3Bucket": "import-src"}, InputFormat="DYNAMODB_JSON",
        TableCreationParameters={
            "TableName": name, "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "VectorIndexes": [_vector_index()],
        },
    )
    try:
        assert ddb.describe_table(TableName=name)["Table"]["VectorIndexes"][0]["IndexName"] == "vix"
    finally:
        ddb.delete_table(TableName=name)


def _composite_table(ddb, prefix, rows=()):
    name = f"{prefix}-{_uuid_mod.uuid4().hex[:8]}"
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}],
    )
    for sk in rows:
        ddb.put_item(TableName=name, Item={"pk": {"S": "p"}, "sk": {"S": sk}})
    return name


def _partiql_walk(ddb, statement, **kwargs):
    pages, token = [], None
    for _ in range(8):
        extra = {"NextToken": token} if token else {}
        res = ddb.execute_statement(Statement=statement, ReturnConsumedCapacity="TOTAL", **kwargs, **extra)
        pages.append(([i["sk"]["S"] for i in res["Items"]], "NextToken" in res, res["ConsumedCapacity"]["CapacityUnits"]))
        token = res.get("NextToken")
        if not token:
            break
    return pages


def test_dynamodb_partiql_or_of_sort_keys_pages_key_by_key(ddb):
    name = _composite_table(ddb, "pq-or", ["row-1", "row-2", "row-3"])
    try:
        base = f"SELECT * FROM \"{name}\" WHERE pk = 'p' AND "
        assert _partiql_walk(ddb, base + "(sk = 'row-1' OR sk = 'row-2')", Limit=1) == [
            (["row-1"], True, 0.5), (["row-2"], False, 0.5)]
        assert _partiql_walk(ddb, base + "(sk = 'row-1' OR sk = 'row-9')", Limit=1) == [
            (["row-1"], True, 0.5), ([], False, 0.5)]
        assert _partiql_walk(ddb, base + "sk BETWEEN 'row-1' AND 'row-2'", Limit=1) == [
            (["row-1"], True, 0.5), (["row-2"], False, 0.5)]
        assert _partiql_walk(ddb, base + "sk IN ['row-0', 'row-2']", ConsistentRead=True) == [(["row-2"], False, 2.0)]
        assert _partiql_walk(ddb, f"SELECT * FROM \"{name}\" WHERE pk = 'p'", ConsistentRead=True) == [
            (["row-1", "row-2", "row-3"], False, 1.0)]
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_partiql_select_refusals(ddb):
    name = _composite_table(ddb, "pq-err")
    try:
        cases = [
            (f"SELECT * FROM \"{name}\" WHERE pk = 'a' AND (sk <= 'b' OR sk >= 'b')", {},
             "Overlapping conditions with range keys are not supported in where clause"),
            (f"SELECT * FROM \"{name}\" WHERE pk = 'a' AND (NOT sk = 's' OR x = 1)", {},
             "Filter Expression can only contain non-primary key attributes: Primary key attribute: sk"),
            (f"SELECT * FROM \"{name}\" WHERE pk = 1", {},
             "Key attribute's data type should match its data type in table's schema: Key pk"),
            (f"SELECT * FROM \"{name}\" WHERE pk = true", {},
             "Key value must be of type S, N, or B. Key name: pk, Key type: BOOL"),
        ]
        for statement, extra, message in cases:
            with pytest.raises(ClientError) as exc:
                ddb.execute_statement(Statement=statement, **extra)
            assert exc.value.response["Error"]["Code"] == "ValidationException"
            assert exc.value.response["Error"]["Message"] == message
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_deep_write_lists_members_in_aws_order(ddb):
    deep = {"S": "leaf"}
    for _ in range(100):
        deep = {"M": {"n": deep}}
    with pytest.raises(ClientError) as exc:
        ddb.delete_item(TableName="absent-deep-order", Key={"pk": {"S": "a"}}, Expected={"d": {"Value": deep}},
                        ConditionalOperator="XOR", ReturnValues="BOGUS", ReturnConsumedCapacity="BOGUS")
    assert exc.value.response["Error"]["Message"] == (
        "3 validation errors detected: "
        "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must satisfy enum value set: "
        "[ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]; "
        "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: Member must satisfy enum value set: [OR, AND]; "
        "Value 'BOGUS' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: "
        "[INDEXES, TOTAL, NONE]")


def test_dynamodb_table_name_units(ddb):
    two_emoji = "\U0001F600\U0001F600"
    pattern = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
    with pytest.raises(ClientError) as exc:
        ddb.get_item(TableName=two_emoji, Key={"pk": {"S": "a"}})
    assert exc.value.response["Error"]["Message"] == (
        f"1 validation error detected: Value '{two_emoji}' at 'tableName' failed to satisfy constraint: "
        "Member must have length greater than or equal to 3")
    with pytest.raises(ClientError) as exc:
        ddb.describe_table(TableName=two_emoji)
    assert exc.value.response["Error"]["Message"] == (
        f"1 validation error detected: Value '{two_emoji}' at 'tableName' failed to satisfy constraint: {pattern}")


@pytest.mark.parametrize("expr,token,near", [
    ("SET = 1", "=", "SET = 1"), ("SET a =", "<EOF>", "="), ("SET a = 1,", "1", "= 1,"), ("SET", "<EOF>", "SET"),
    ("SET = :v", "=", "SET = :v"), ("REMOVE", "<EOF>", "REMOVE"), ("ADD = :v", "=", "ADD = :v"),
])
def test_dynamodb_update_expression_syntax_errors(ddb, expr, token, near):
    """A malformed UpdateExpression is refused at the token the parser stops at (AWS capture, 2026-11-25)."""
    name = _composite_table(ddb, "us")
    try:
        kwargs = {"ExpressionAttributeValues": {":v": {"N": "1"}}} if ":v" in expr else {}
        with pytest.raises(ClientError) as exc:
            ddb.update_item(TableName=name, Key={"pk": {"S": "p"}, "sk": {"S": "s"}}, UpdateExpression=expr, **kwargs)
        assert exc.value.response["Error"] == {
            "Code": "ValidationException",
            "Message": f'1 validation error detected: Invalid UpdateExpression: Syntax error; token: "{token}", '
                       f'near: "{near}"'}
    finally:
        ddb.delete_table(TableName=name)


def test_dynamodb_leading_underscore_in_expression(ddb):
    name = _composite_table(ddb, "us")
    try:
        with pytest.raises(ClientError) as exc:
            ddb.query(TableName=name, KeyConditionExpression="pk = :p", FilterExpression="attribute_exists(_x)",
                      ExpressionAttributeValues={":p": {"S": "p"}})
        assert exc.value.response["Error"]["Message"] == 'Invalid FilterExpression: Syntax error; token: "_", near: "(_x"'
        with pytest.raises(ClientError) as exc:
            ddb.update_item(TableName=name, Key={"pk": {"S": "p"}, "sk": {"S": "s"}}, UpdateExpression="SET _x = :v",
                            ExpressionAttributeValues={":v": {"S": "v"}})
        assert exc.value.response["Error"]["Message"] == (
            '1 validation error detected: Invalid UpdateExpression: Syntax error; token: "_", near: "SET _x"')
        ddb.query(TableName=name, KeyConditionExpression="pk = :p", FilterExpression="attribute_exists(#x)",
                  ExpressionAttributeNames={"#x": "_x"}, ExpressionAttributeValues={":p": {"S": "p"}})
    finally:
        ddb.delete_table(TableName=name)


@pytest.mark.auth_contract
def test_dynamodb_item_call_on_another_accounts_table_arn_contract(auth_enabled):
    """An item call by another account's table ARN is resolved in the owner's account and needs both the
    table's resource policy and the caller's identity policy (AWS capture, #2690)."""
    if not auth_enabled:
        pytest.skip("needs AUTH=true")
    from botocore.exceptions import ClientError
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(svc, key, secret="test"):
        return boto3.client(svc, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key=secret)

    owner, other = "111122223333", "444455556666"
    suffix = _uuid_mod.uuid4().hex[:8]
    shared, bare = f"xacct-shared-{suffix}", f"xacct-nopolicy-{suffix}"
    arn = lambda t: f"arn:aws:dynamodb:us-east-1:{owner}:table/{t}"
    ddb_a, iam_b = client("dynamodb", owner), client("iam", other)
    for t in (shared, bare):
        ddb_a.create_table(TableName=t, BillingMode="PAY_PER_REQUEST",
                           KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                           AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}])
        ddb_a.put_item(TableName=t, Item={"pk": {"S": "k1"}, "v": {"S": "hello"}})

    def user(name, statements):
        iam_b.create_user(UserName=name)
        iam_b.put_user_policy(UserName=name, PolicyName="ddb", PolicyDocument=json.dumps(
            {"Version": "2012-10-17", "Statement": statements}))
        key = iam_b.create_access_key(UserName=name)["AccessKey"]
        return client("dynamodb", key["AccessKeyId"], key["SecretAccessKey"]), f"arn:aws:iam::{other}:user/{name}"

    ddb_b, user_arn = user(f"xacct-user-{suffix}", [
        {"Effect": "Allow", "Action": ["dynamodb:GetItem", "dynamodb:PutItem"], "Resource": "*"}])
    noid_b, noid_arn = user(f"xacct-noid-{suffix}", [
        {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}])
    ddb_a.put_resource_policy(ResourceArn=arn(shared), Policy=json.dumps({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"AWS": [user_arn, noid_arn]},
        "Action": ["dynamodb:GetItem", "dynamodb:PutItem"], "Resource": arn(shared)}]}))

    item = ddb_b.get_item(TableName=arn(shared), Key={"pk": {"S": "k1"}})["Item"]
    assert item == {"pk": {"S": "k1"}, "v": {"S": "hello"}}
    ddb_b.put_item(TableName=arn(shared), Item={"pk": {"S": "k2"}})
    assert "Item" in ddb_a.get_item(TableName=shared, Key={"pk": {"S": "k2"}})

    def refused(caller, table, reason, caller_arn):
        with pytest.raises(ClientError) as exc:
            caller.get_item(TableName=table, Key={"pk": {"S": "k1"}})
        error = exc.value.response
        assert (error["ResponseMetadata"]["HTTPStatusCode"], error["Error"]["Code"], error["Error"]["Message"]) == (
            400, "AccessDeniedException",
            f"User: {caller_arn} is not authorized to perform: dynamodb:GetItem on resource: {table} "
            f"because no {reason}-based policy allows the dynamodb:GetItem action")

    refused(ddb_b, arn(bare), "resource", user_arn)
    refused(ddb_b, arn(f"xacct-missing-{suffix}"), "resource", user_arn)
    refused(noid_b, arn(shared), "identity", noid_arn)
    with pytest.raises(ClientError) as exc:
        ddb_b.get_item(TableName=shared, Key={"pk": {"S": "k1"}})
    assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
        "ResourceNotFoundException", "Requested resource not found")


@pytest.mark.auth_contract
def test_dynamodb_another_accounts_table_arn_is_refused_to_root_and_control_plane_contract(auth_enabled):
    """Another account's table ARN answers AccessDeniedException to that account's root, and to every
    caller on table operations, whether or not the table exists (paritysuite capture, 2026-11-30)."""
    if not auth_enabled:
        pytest.skip("needs AUTH=true")
    from botocore.exceptions import ClientError
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(key):
        return boto3.client("dynamodb", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key="test")

    owner, other = client("111122223333"), client("444455556666")
    name = f"xacct-root-{_uuid_mod.uuid4().hex[:8]}"
    owner.create_table(TableName=name, BillingMode="PAY_PER_REQUEST",
                       KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                       AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}])
    try:
        for table in (name, f"{name}-missing"):
            arn = f"arn:aws:dynamodb:us-east-1:111122223333:table/{table}"
            for call in (lambda: other.describe_table(TableName=arn),
                         lambda: other.describe_time_to_live(TableName=arn),
                         lambda: other.get_item(TableName=arn, Key={"pk": {"S": "k"}})):
                with pytest.raises(ClientError) as exc:
                    call()
                assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
        assert owner.describe_table(TableName=name)["Table"]["TableStatus"] == "ACTIVE"
    finally:
        owner.delete_table(TableName=name)


@pytest.mark.auth_contract
def test_dynamodb_tag_and_resource_policy_actions_check_the_table_contract(auth_enabled):
    """Tag and resource-policy actions are checked on the table in ResourceArn (AWS capture, #2697)."""
    if not auth_enabled:
        pytest.skip("needs AUTH=true")
    from botocore.exceptions import ClientError
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(svc, key="test", secret="test"):
        return boto3.client(svc, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key=secret)

    suffix = _uuid_mod.uuid4().hex[:8]
    ddb, iam = client("dynamodb"), client("iam")
    arn = lambda t: f"arn:aws:dynamodb:us-east-1:000000000000:table/{t}"
    mine, other = f"tagged-{suffix}", f"untagged-{suffix}"
    for t in (mine, other):
        ddb.create_table(TableName=t, BillingMode="PAY_PER_REQUEST", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                         AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}])
    name = f"tagger-{suffix}"
    iam.create_user(UserName=name)
    iam.put_user_policy(UserName=name, PolicyName="p", PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Resource": arn(mine), "Action": [
            "dynamodb:TagResource", "dynamodb:UntagResource", "dynamodb:ListTagsOfResource", "dynamodb:PutResourcePolicy",
            "dynamodb:GetResourcePolicy", "dynamodb:DeleteResourcePolicy"]}]}))
    key = iam.create_access_key(UserName=name)["AccessKey"]
    c = client("dynamodb", key["AccessKeyId"], key["SecretAccessKey"])

    def calls(t):
        policy = json.dumps({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::000000000000:root"}, "Action": "dynamodb:GetItem",
            "Resource": arn(t)}]})
        return (("TagResource", lambda: c.tag_resource(ResourceArn=arn(t), Tags=[{"Key": "k", "Value": "v"}])),
                ("ListTagsOfResource", lambda: c.list_tags_of_resource(ResourceArn=arn(t))),
                ("UntagResource", lambda: c.untag_resource(ResourceArn=arn(t), TagKeys=["k"])),
                ("PutResourcePolicy", lambda: c.put_resource_policy(ResourceArn=arn(t), Policy=policy)),
                ("GetResourcePolicy", lambda: c.get_resource_policy(ResourceArn=arn(t))),
                ("DeleteResourcePolicy", lambda: c.delete_resource_policy(ResourceArn=arn(t))))

    for _action, call in calls(mine):
        call()
    for action, call in calls(other):
        with pytest.raises(ClientError) as exc:
            call()
        error = exc.value.response
        assert (error["ResponseMetadata"]["HTTPStatusCode"], error["Error"]["Code"], error["Error"]["Message"]) == (
            400, "AccessDeniedException",
            f"User: arn:aws:iam::000000000000:user/{name} is not authorized to perform: dynamodb:{action} on resource: "
            f"{arn(other)} because no identity-based policy allows the dynamodb:{action} action")
