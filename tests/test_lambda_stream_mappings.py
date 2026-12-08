import io
import json
import time
import urllib.error
import urllib.request
import uuid
import zipfile

from conftest import ENDPOINT

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"

_COPY_CODE = """
import os
import boto3

def handler(event, context):
    ddb = boto3.client("dynamodb")
    for record in event["Records"]:
        if record["eventName"] == "INSERT":
            ddb.put_item(
                TableName=os.environ["TARGET_TABLE"],
                Item={"pk": record["dynamodb"]["Keys"]["pk"]},
            )
"""

_FAIL_CODE = """
def handler(event, context):
    raise RuntimeError("always fails")
"""


def _zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()


def _stream_mappings(**params):
    query = "&".join(f"{k}={v}" for k, v in params.items())
    try:
        with urllib.request.urlopen(f"{ENDPOINT}/_ministack/lambda/stream-mappings?{query}", timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read())


def _pending(esm_uuid):
    _, body = _stream_mappings()
    for regions in body["mappings"].values():
        for mappings in regions.values():
            for mapping in mappings:
                if mapping["UUID"] == esm_uuid:
                    return mapping
    raise AssertionError(f"mapping {esm_uuid} not listed")


def _wait_until_handled(*esm_uuids, timeout=10.0):
    deadline = time.monotonic() + timeout
    while any(_pending(u)["PendingRecords"] for u in esm_uuids):
        assert time.monotonic() < deadline, [_pending(u) for u in esm_uuids]
        time.sleep(0.05)


def _table(ddb, name, stream=True):
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        **({"StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}} if stream else {}),
    )
    return ddb.describe_table(TableName=name)["Table"].get("LatestStreamArn")


def _mapping(lam, name, code, stream_arn, env=None):
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _zip(code)},
        Environment={"Variables": env or {}},
    )
    return lam.create_event_source_mapping(
        FunctionName=name, EventSourceArn=stream_arn, StartingPosition="LATEST")["UUID"]


def test_stream_mappings_show_records_until_a_chain_of_triggers_is_handled(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    a, b, c = (f"sm-{t}-{suffix}" for t in "abc")
    stream_a, stream_b = _table(ddb, a), _table(ddb, b)
    _table(ddb, c, stream=False)
    esm_a = _mapping(lam, f"copy-a-{suffix}", _COPY_CODE, stream_a, {"TARGET_TABLE": b})
    esm_b = _mapping(lam, f"copy-b-{suffix}", _COPY_CODE, stream_b, {"TARGET_TABLE": c})
    try:
        ddb.put_item(TableName=a, Item={"pk": {"S": "item-1"}})

        _wait_until_handled(esm_a, esm_b)

        assert ddb.get_item(TableName=c, Key={"pk": {"S": "item-1"}}).get("Item") == {"pk": {"S": "item-1"}}
    finally:
        lam.delete_event_source_mapping(UUID=esm_a)
        lam.delete_event_source_mapping(UUID=esm_b)


def test_stream_mappings_keep_a_failing_batch_pending(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    table = f"sm-fail-{suffix}"
    stream = _table(ddb, table)
    esm = _mapping(lam, f"fail-{suffix}", _FAIL_CODE, stream)
    try:
        ddb.put_item(TableName=table, Item={"pk": {"S": "item-1"}})
        deadline = time.monotonic() + 10
        while not (_pending(esm).get("LastProcessingResult") or "").startswith("PROBLEM"):
            assert time.monotonic() < deadline
            time.sleep(0.05)

        mapping = _pending(esm)

        assert mapping["EventSourceArn"] == stream
        assert mapping["PendingRecords"] == 1
    finally:
        lam.delete_event_source_mapping(UUID=esm)


def test_stream_mappings_filter_by_account(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    stream = _table(ddb, f"sm-acct-{suffix}")
    esm = _mapping(lam, f"copy-acct-{suffix}", _COPY_CODE, stream, {"TARGET_TABLE": "unused"})
    try:
        _, other = _stream_mappings(account="999999999999")
        _, own = _stream_mappings(account="000000000000")

        assert other == {"mappings": {}}
        assert esm in [m["UUID"] for regions in own["mappings"].values() for ms in regions.values() for m in ms]
    finally:
        lam.delete_event_source_mapping(UUID=esm)


def test_stream_mappings_reject_a_bad_account():
    status, body = _stream_mappings(account="123")

    assert status == 400
    assert body["__type"] == "InvalidAccountID"
