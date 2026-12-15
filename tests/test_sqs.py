import asyncio
import base64
import copy
import io
import json
import os
import re
import time
import uuid
import uuid as _uuid_mod
import xml.etree.ElementTree as ET
import zipfile
from urllib.parse import urlencode, urlparse

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import REGION, inprocess_iam_user, routed_request, sqs_policy_allow_s3, sqs_policy_allow_sns

from ministack.core.iam_evaluator import EvalContext, evaluate_resource_policy
from ministack.core.responses import AccountRegionScopedDict, get_account_id, request_scope
from ministack.services import s3 as s3_svc
from ministack.services import sns as sns_svc
from ministack.services import sqs as sqs_svc


def _make_zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"


def _regional_sqs(region_name):
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    return boto3.client(
        "sqs",
        endpoint_url=endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region_name,
        config=Config(region_name=region_name, retries={"mode": "standard"}),
    )


def _server_queue_url(queue_url: str) -> str:
    # Predict the server-side canonical SQS URL. Under the matched-port protocol,
    # MINISTACK_ENDPOINT alone implies a direct connection (queue URL port == server port);
    # split-port topologies must export GATEWAY_PORT into the test env.
    host = os.environ.get("MINISTACK_HOST", "localhost")
    parsed = urlparse(queue_url)
    if gateway_port := os.environ.get("GATEWAY_PORT"):
        port = gateway_port
    elif os.environ.get("EDGE_PORT"):
        port = 4566
    else:
        port = parsed.port or 4566
    return parsed._replace(netloc=f"{host}:{port}").geturl()


def test_sqs_create_queue(sqs):
    resp = sqs.create_queue(QueueName="intg-sqs-create")
    assert "QueueUrl" in resp
    assert "intg-sqs-create" in resp["QueueUrl"]

def test_sqs_delete_queue(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-delete")["QueueUrl"]
    sqs.delete_queue(QueueUrl=url)
    with pytest.raises(ClientError):
        sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])

def test_sqs_delete_queue_nonexistent_raises(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-delete-404")["QueueUrl"]
    sqs.delete_queue(QueueUrl=url)
    with pytest.raises(ClientError) as exc:
        sqs.delete_queue(QueueUrl=url)          # second delete — queue is already gone
    assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.NonExistentQueue"
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400

def test_sqs_list_queues(sqs):
    sqs.create_queue(QueueName="intg-sqs-list-alpha")
    sqs.create_queue(QueueName="intg-sqs-list-beta")
    resp = sqs.list_queues(QueueNamePrefix="intg-sqs-list-")
    urls = resp.get("QueueUrls", [])
    assert len(urls) >= 2
    assert any("intg-sqs-list-alpha" in u for u in urls)
    assert any("intg-sqs-list-beta" in u for u in urls)


@pytest.mark.auth_contract
def test_sqs_list_queues_header_without_credential_contract(auth_enabled, iam_user):
    """Under AUTH=true a header signature without Credential answers IncompleteSignature."""
    client = iam_user(policy={"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "sqs:ListQueues", "Resource": "*"}]}).client("sqs")
    client.list_queues(QueueNamePrefix="intg-sqs-nocred-")

    def strip_credential(request, **_):
        algorithm, _, fields = request.headers["Authorization"].partition(b" ")
        request.headers["Authorization"] = algorithm + b" " + fields.partition(b", ")[2]

    client.meta.events.register_first("before-send", strip_credential)
    if auth_enabled:
        with pytest.raises(ClientError) as exc:
            client.list_queues(QueueNamePrefix="intg-sqs-nocred-")
        response = exc.value.response
        assert (response["Error"]["Code"], response["ResponseMetadata"]["HTTPStatusCode"]) == (
            "IncompleteSignature", 400)
        assert response["Error"]["Message"].startswith("Authorization header requires 'Credential' parameter.")
    else:
        client.list_queues(QueueNamePrefix="intg-sqs-nocred-")

def test_sqs_list_queues_paginates_with_max_results(sqs):
    prefix = f"intg-sqs-page-{_uuid_mod.uuid4().hex[:8]}-"
    for i in range(5):
        sqs.create_queue(QueueName=f"{prefix}{i}")

    first = sqs.list_queues(QueueNamePrefix=prefix, MaxResults=2)
    assert len(first["QueueUrls"]) == 2
    assert "NextToken" in first

    collected = list(first["QueueUrls"])
    token = first["NextToken"]
    while token:
        page = sqs.list_queues(QueueNamePrefix=prefix, MaxResults=2, NextToken=token)
        collected.extend(page["QueueUrls"])
        token = page.get("NextToken")

    assert len(collected) == 5
    assert len(set(collected)) == 5


def test_sqs_list_queues_no_next_token_without_max_results(sqs):
    prefix = f"intg-sqs-nopage-{_uuid_mod.uuid4().hex[:8]}-"
    sqs.create_queue(QueueName=f"{prefix}only")
    resp = sqs.list_queues(QueueNamePrefix=prefix)
    assert len(resp["QueueUrls"]) == 1
    assert "NextToken" not in resp


def test_sqs_list_queues_no_next_token_on_exact_fit(sqs):
    prefix = f"intg-sqs-exact-{_uuid_mod.uuid4().hex[:8]}-"
    for i in range(3):
        sqs.create_queue(QueueName=f"{prefix}{i}")
    resp = sqs.list_queues(QueueNamePrefix=prefix, MaxResults=3)
    assert len(resp["QueueUrls"]) == 3
    assert "NextToken" not in resp


def test_sqs_get_queue_url(sqs):
    sqs.create_queue(QueueName="intg-sqs-geturl")
    resp = sqs.get_queue_url(QueueName="intg-sqs-geturl")
    assert "intg-sqs-geturl" in resp["QueueUrl"]


def test_sqs_queues_are_region_scoped_by_name(sqs):
    name = f"mr-sqs-same-name-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sqs("us-west-2")

    east_url = sqs.create_queue(QueueName=name)["QueueUrl"]
    west_url = west.create_queue(QueueName=name)["QueueUrl"]

    east_arn = sqs.get_queue_attributes(
        QueueUrl=east_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]
    west_arn = west.get_queue_attributes(
        QueueUrl=west_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]
    assert east_arn == f"arn:aws:sqs:us-east-1:000000000000:{name}"
    assert west_arn == f"arn:aws:sqs:us-west-2:000000000000:{name}"

    sqs.send_message(QueueUrl=east_url, MessageBody="east")
    west.send_message(QueueUrl=west_url, MessageBody="west")

    east_msgs = sqs.receive_message(
        QueueUrl=east_url, MaxNumberOfMessages=1, WaitTimeSeconds=0
    )
    west_msgs = west.receive_message(
        QueueUrl=west_url, MaxNumberOfMessages=1, WaitTimeSeconds=0
    )
    assert [m["Body"] for m in east_msgs["Messages"]] == ["east"]
    assert [m["Body"] for m in west_msgs["Messages"]] == ["west"]

    west.delete_queue(QueueUrl=west_url)
    with pytest.raises(ClientError):
        west.get_queue_attributes(QueueUrl=west_url, AttributeNames=["QueueArn"])
    assert sqs.get_queue_attributes(
        QueueUrl=east_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"] == east_arn


def test_sqs_queue_url_reflects_env_host(sqs):
    """QueueUrl host must come from MINISTACK_HOST env var, not hardcoded localhost."""
    import os

    expected_host = os.environ.get(
        "MINISTACK_HOST",
        urlparse(os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")).hostname or "localhost",
    )
    resp = sqs.create_queue(QueueName="intg-sqs-urlhost")
    url = resp["QueueUrl"]
    assert expected_host in url
    assert "intg-sqs-urlhost" in url


# ── #1152: QueueUrl reflects the caller's Host header ───────────────────────
#
# AWS JS SDK v3 uses the QueueUrl itself as the request endpoint
# (useQueueUrlAsEndpoint), so a Lambda in the Docker executor needs a QueueUrl
# whose host resolves back to ministack (e.g. host.docker.internal), not the
# hardcoded `localhost`. When the operator pins MINISTACK_HOST the rewriting is
# intentionally off, so these tests are skipped in that configuration.

_DOCKER_HOST = "host.docker.internal:4566"

_skip_if_host_pinned = pytest.mark.skipif(
    bool(os.environ.get("MINISTACK_HOST")),
    reason="explicit MINISTACK_HOST pins the queue-url host; rewriting is off",
)


def _json_sqs_with_host(target, payload_dict, host_header):
    """Send a JSON-protocol SQS request with an explicit Host header and return
    (status, parsed_body). Uses raw http.client so the Host header can be forced
    to a value different from the TCP host boto3 would otherwise send."""
    import http.client

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    p = urlparse(endpoint)
    conn = http.client.HTTPConnection(p.hostname or "localhost", p.port or 4566)
    body = json.dumps(payload_dict)
    conn.putrequest("POST", "/", skip_host=True)
    conn.putheader("Host", host_header)
    conn.putheader("X-Amz-Target", f"AmazonSQS.{target}")
    conn.putheader("Content-Type", "application/x-amz-json-1.0")
    conn.putheader("Content-Length", str(len(body)))
    conn.endheaders()
    conn.send(body.encode())
    resp = conn.getresponse()
    status = resp.status
    data = json.loads(resp.read() or b"{}")
    conn.close()
    return status, data


@_skip_if_host_pinned
def test_sqs_create_queue_reflects_request_host_json(sqs):
    qname = f"intg-sqs-host-json-{_uuid_mod.uuid4().hex[:8]}"
    status, payload = _json_sqs_with_host(
        "CreateQueue", {"QueueName": qname}, _DOCKER_HOST)
    assert status == 200, payload
    assert payload["QueueUrl"].startswith(f"http://{_DOCKER_HOST}/")
    assert qname in payload["QueueUrl"]
    sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=qname)["QueueUrl"])


@_skip_if_host_pinned
def test_sqs_get_queue_url_reflects_request_host_json(sqs):
    qname = f"intg-sqs-host-geturl-{_uuid_mod.uuid4().hex[:8]}"
    sqs.create_queue(QueueName=qname)
    status, payload = _json_sqs_with_host(
        "GetQueueUrl", {"QueueName": qname}, _DOCKER_HOST)
    assert status == 200, payload
    assert payload["QueueUrl"].startswith(f"http://{_DOCKER_HOST}/")
    assert qname in payload["QueueUrl"]
    sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=qname)["QueueUrl"])


@_skip_if_host_pinned
def test_sqs_list_queues_reflects_request_host_json(sqs):
    prefix = f"intg-sqs-host-list-{_uuid_mod.uuid4().hex[:8]}-"
    sqs.create_queue(QueueName=f"{prefix}a")
    sqs.create_queue(QueueName=f"{prefix}b")
    status, payload = _json_sqs_with_host(
        "ListQueues", {"QueueNamePrefix": prefix}, _DOCKER_HOST)
    assert status == 200, payload
    urls = payload.get("QueueUrls", [])
    assert len(urls) >= 2
    assert all(u.startswith(f"http://{_DOCKER_HOST}/") for u in urls)
    for u in urls:
        sqs.delete_queue(QueueUrl=u)


@_skip_if_host_pinned
def test_sqs_host_rewritten_url_is_usable_roundtrip(sqs):
    """The rewritten host.docker.internal URL must still resolve to the queue via
    host-agnostic lookup — proves we only rewrite the response, not stored state."""
    qname = f"intg-sqs-host-rt-{_uuid_mod.uuid4().hex[:8]}"
    status, payload = _json_sqs_with_host(
        "CreateQueue", {"QueueName": qname}, _DOCKER_HOST)
    assert status == 200, payload
    docker_url = payload["QueueUrl"]
    assert docker_url.startswith(f"http://{_DOCKER_HOST}/")
    # boto3 is pointed at localhost; it passes QueueUrl in the request body, so
    # the server must resolve the host.docker.internal URL by name.
    sqs.send_message(QueueUrl=docker_url, MessageBody="via-docker-url")
    msgs = sqs.receive_message(
        QueueUrl=docker_url, MaxNumberOfMessages=1, WaitTimeSeconds=2)
    assert [m["Body"] for m in msgs.get("Messages", [])] == ["via-docker-url"]
    sqs.delete_queue(QueueUrl=docker_url)


def test_sqs_send_receive_delete(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-srd")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="test-body")
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert len(msgs["Messages"]) == 1
    assert msgs["Messages"][0]["Body"] == "test-body"
    sqs.delete_message(
        QueueUrl=url,
        ReceiptHandle=msgs["Messages"][0]["ReceiptHandle"],
    )
    empty = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=0,
    )
    assert len(empty.get("Messages", [])) == 0

def test_sqs_message_attributes(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-attrs")["QueueUrl"]
    sqs.send_message(
        QueueUrl=url,
        MessageBody="with-attrs",
        MessageAttributes={
            "color": {"DataType": "String", "StringValue": "blue"},
            "count": {"DataType": "Number", "StringValue": "42"},
        },
    )
    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        MessageAttributeNames=["All"],
    )
    attrs = msgs["Messages"][0]["MessageAttributes"]
    assert attrs["color"]["StringValue"] == "blue"
    assert attrs["count"]["StringValue"] == "42"

def test_sqs_receive_md5_of_filtered_message_attributes(sqs):
    """MD5OfMessageAttributes on ReceiveMessage must be the digest of the
    attributes actually returned, not of every attribute sent. SDKs that
    validate it recompute it from the attributes in the response."""
    url = sqs.create_queue(QueueName="intg-sqs-md5-filtered")["QueueUrl"]
    sqs.send_message(
        QueueUrl=url,
        MessageBody="md5-filtered",
        MessageAttributes={
            "item.color": {"DataType": "String", "StringValue": "red"},
            "size": {"DataType": "String", "StringValue": "large"},
        },
    )
    # Digests of the SQS binary encoding of the returned attributes.
    md5_color = "577bde534466fcc0f833e000d746308b"
    md5_size = "293ff4145d6b9021065be848a611037b"
    md5_all = "9906f4cd4d08bdd5cf9f22829f9e07f7"

    def receive(**kwargs):
        resp = sqs.receive_message(QueueUrl=url, VisibilityTimeout=0, **kwargs)
        return resp["Messages"][0]

    for names, returned, md5 in (
        (["item.color"], ["item.color"], md5_color),
        (["item.*"], ["item.color"], md5_color),
        (["size"], ["size"], md5_size),
        (["All"], ["item.color", "size"], md5_all),
    ):
        msg = receive(MessageAttributeNames=names)
        assert sorted(msg["MessageAttributes"]) == returned, names
        assert msg["MD5OfMessageAttributes"] == md5, names

    for kwargs in ({}, {"MessageAttributeNames": ["missing"]}):
        msg = receive(**kwargs)
        assert "MessageAttributes" not in msg
        assert "MD5OfMessageAttributes" not in msg
    sqs.delete_queue(QueueUrl=url)

def test_sqs_batch_send(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-batchsend")["QueueUrl"]
    resp = sqs.send_message_batch(
        QueueUrl=url,
        Entries=[
            {"Id": "m1", "MessageBody": "batch-1"},
            {"Id": "m2", "MessageBody": "batch-2"},
            {"Id": "m3", "MessageBody": "batch-3"},
        ],
    )
    assert len(resp["Successful"]) == 3
    assert len(resp.get("Failed", [])) == 0

def test_sqs_batch_delete(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-batchdel")["QueueUrl"]
    for i in range(3):
        sqs.send_message(QueueUrl=url, MessageBody=f"del-{i}")

    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    entries = [{"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]} for i, m in enumerate(msgs["Messages"])]
    resp = sqs.delete_message_batch(QueueUrl=url, Entries=entries)
    assert len(resp["Successful"]) == len(entries)

def test_sqs_purge_queue(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-purge")["QueueUrl"]
    for i in range(5):
        sqs.send_message(QueueUrl=url, MessageBody=f"purge-{i}")
    sqs.purge_queue(QueueUrl=url)
    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=0,
    )
    assert len(msgs.get("Messages", [])) == 0

def test_sqs_visibility_timeout(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-vis")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="vis-test")

    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    rh = msgs["Messages"][0]["ReceiptHandle"]
    sqs.change_message_visibility(
        QueueUrl=url,
        ReceiptHandle=rh,
        VisibilityTimeout=0,
    )
    msgs2 = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert len(msgs2["Messages"]) == 1
    assert msgs2["Messages"][0]["Body"] == "vis-test"

def test_sqs_change_visibility_batch(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-visbatch")["QueueUrl"]
    for i in range(2):
        sqs.send_message(QueueUrl=url, MessageBody=f"vb-{i}")

    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    entries = [
        {"Id": str(i), "ReceiptHandle": m["ReceiptHandle"], "VisibilityTimeout": 0}
        for i, m in enumerate(msgs["Messages"])
    ]
    resp = sqs.change_message_visibility_batch(QueueUrl=url, Entries=entries)
    assert len(resp["Successful"]) == len(entries)

    msgs2 = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    assert len(msgs2["Messages"]) == 2

def test_sqs_queue_attributes(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-qattr")["QueueUrl"]
    sqs.set_queue_attributes(
        QueueUrl=url,
        Attributes={"VisibilityTimeout": "60"},
    )
    resp = sqs.get_queue_attributes(
        QueueUrl=url,
        AttributeNames=["VisibilityTimeout"],
    )
    assert resp["Attributes"]["VisibilityTimeout"] == "60"

def test_sqs_queue_tags(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-tags")["QueueUrl"]
    sqs.tag_queue(QueueUrl=url, Tags={"env": "test", "team": "backend"})
    resp = sqs.list_queue_tags(QueueUrl=url)
    assert resp["Tags"]["env"] == "test"
    assert resp["Tags"]["team"] == "backend"

    sqs.untag_queue(QueueUrl=url, TagKeys=["team"])
    resp = sqs.list_queue_tags(QueueUrl=url)
    assert "team" not in resp.get("Tags", {})
    assert resp["Tags"]["env"] == "test"

def test_sqs_fifo_queue(sqs):
    url = sqs.create_queue(
        QueueName="intg-sqs-fifo.fifo",
        Attributes={
            "FifoQueue": "true",
            "ContentBasedDeduplication": "true",
        },
    )["QueueUrl"]

    for i in range(3):
        sqs.send_message(
            QueueUrl=url,
            MessageBody=f"fifo-msg-{i}",
            MessageGroupId="group-1",
        )

    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    assert len(msgs["Messages"]) >= 1
    assert msgs["Messages"][0]["Body"] == "fifo-msg-0"

def test_sqs_fifo_deduplication(sqs):
    url = sqs.create_queue(
        QueueName="intg-sqs-dedup.fifo",
        Attributes={
            "FifoQueue": "true",
            "ContentBasedDeduplication": "false",
        },
    )["QueueUrl"]

    r1 = sqs.send_message(
        QueueUrl=url,
        MessageBody="dedup-body",
        MessageGroupId="g1",
        MessageDeduplicationId="dedup-001",
    )
    r2 = sqs.send_message(
        QueueUrl=url,
        MessageBody="dedup-body",
        MessageGroupId="g1",
        MessageDeduplicationId="dedup-001",
    )
    assert r1["MessageId"] == r2["MessageId"]

def test_sqs_fifo_dedup_hit_returns_md5_of_current_request(sqs):
    """A dedup hit keeps the first message, but its response must carry the
    MD5s of the request just sent, as AWS does. SDKs that verify the digests
    (.NET, Java) reject a response that repeats the first message's."""
    url = sqs.create_queue(
        QueueName="intg-sqs-dedup-md5.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "false"},
    )["QueueUrl"]

    def send(body, sent_at):
        return sqs.send_message(
            QueueUrl=url,
            MessageBody=body,
            MessageGroupId="g1",
            MessageDeduplicationId="dedup-md5",
            MessageAttributes={
                "DateSent": {"DataType": "String", "StringValue": sent_at},
            },
        )

    r1 = send("body-one", "2026-10-15T00:00:01Z")
    r2 = send("body-one", "2026-10-15T00:00:02Z")  # same body, new attribute
    r3 = send("body-two", "2026-10-15T00:00:03Z")  # new body and attribute

    assert r1["MessageId"] == r2["MessageId"] == r3["MessageId"]
    # Digests of the SQS binary encoding of each request's attributes.
    assert r1["MD5OfMessageAttributes"] == "e9721848ab1db43af2ce7e25fce5d807"
    assert r2["MD5OfMessageAttributes"] == "4079b5e9650ac7c7fd23793b2f8450d7"
    assert r3["MD5OfMessageAttributes"] == "2a0cd9230604b4d3fcc365096e11817f"
    assert r1["MD5OfMessageBody"] == r2["MD5OfMessageBody"] == "58bc92401b7ad098acdab54fad72e79a"
    assert r3["MD5OfMessageBody"] == "6423099901cb7ed39e2a7a6517162e8d"

    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])
    assert attrs["Attributes"]["ApproximateNumberOfMessages"] == "1"
    sqs.delete_queue(QueueUrl=url)


def test_sqs_fifo_dedup_survives_consumption(sqs):
    """A FIFO dedup id is honored for its full 5-minute window even after the
    original message is received and deleted — the Lambda-ESM consume pattern
    (#1326). A byte-identical duplicate sent after consumption is deduped, not
    delivered again."""
    url = sqs.create_queue(
        QueueName="intg-sqs-dedup-consume.fifo",
        Attributes={
            "FifoQueue": "true",
            "ContentBasedDeduplication": "true",
        },
    )["QueueUrl"]

    r1 = sqs.send_message(QueueUrl=url, MessageBody="probe-1", MessageGroupId="g1")

    # Consume the original: receive, then delete (as an ESM does after work).
    recv = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert len(recv.get("Messages", [])) == 1
    sqs.delete_message(QueueUrl=url, ReceiptHandle=recv["Messages"][0]["ReceiptHandle"])

    # Byte-identical duplicate after consumption must dedup to the same id and
    # must NOT be re-enqueued.
    r2 = sqs.send_message(QueueUrl=url, MessageBody="probe-1", MessageGroupId="g1")
    assert r1["MessageId"] == r2["MessageId"]

    recv2 = sqs.receive_message(
        QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=1
    )
    assert recv2.get("Messages", []) == []

def test_sqs_fifo_dedup_scope_message_group(sqs):
    """DeduplicationScope=messageGroup: same body in different groups must both enqueue."""
    url = sqs.create_queue(
        QueueName="intg-sqs-dedup-scope-mg.fifo",
        Attributes={
            "FifoQueue": "true",
            "ContentBasedDeduplication": "true",
            "DeduplicationScope": "messageGroup",
            "FifoThroughputLimit": "perMessageGroupId",
        },
    )["QueueUrl"]

    r1 = sqs.send_message(
        QueueUrl=url,
        MessageBody="same-body",
        MessageGroupId="G1",
    )
    r2 = sqs.send_message(
        QueueUrl=url,
        MessageBody="same-body",
        MessageGroupId="G2",
    )
    # Different groups → different MessageIds
    assert r1["MessageId"] != r2["MessageId"]

    # Duplicate within the same group → same MessageId
    r3 = sqs.send_message(
        QueueUrl=url,
        MessageBody="same-body",
        MessageGroupId="G1",
    )
    assert r1["MessageId"] == r3["MessageId"]

    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    assert len(msgs.get("Messages", [])) == 2

def test_sqs_list_dead_letter_source_queues(sqs):
    """As captured on AWS: paging, MaxResults 0 counts as absent, the refusals, an empty answer is {}."""
    tag = _uuid_mod.uuid4().hex[:8]
    raw = boto3.client("sqs", endpoint_url=sqs.meta.endpoint_url, region_name=REGION,
                       aws_access_key_id="test", aws_secret_access_key="test",
                       config=Config(parameter_validation=False))
    dlq = sqs.create_queue(QueueName=f"lds-{tag}-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    lonely = sqs.create_queue(QueueName=f"lds-{tag}-lonely")["QueueUrl"]
    policy = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "5"})
    srcs = [sqs.create_queue(QueueName=f"lds-{tag}-src{i}", Attributes={"RedrivePolicy": policy})["QueueUrl"]
            for i in range(3)]
    try:
        r = sqs.list_dead_letter_source_queues(QueueUrl=lonely)
        assert "queueUrls" not in r and "NextToken" not in r
        assert sqs.list_dead_letter_source_queues(QueueUrl=dlq)["queueUrls"] == srcs
        assert "NextToken" not in raw.list_dead_letter_source_queues(QueueUrl=dlq, MaxResults=0)
        seen, kw = [], {}
        for _ in range(3):
            page = sqs.list_dead_letter_source_queues(QueueUrl=dlq, MaxResults=1, **kw)
            seen += page["queueUrls"]
            kw = {"NextToken": page.get("NextToken")}
        assert seen == srcs and kw == {"NextToken": None}
        refusals = [
            ({"NextToken": "x"}, "MaxResults is a mandatory parameter when you provide a value for NextToken."),
            ({"MaxResults": 1, "NextToken": "garbage"}, "Invalid or expired next token."),
            ({"MaxResults": 1001},
             "Value for parameter MaxResults is invalid. Reason: MaxResults must be an integer between 1 and 1000."),
        ]
        for kwargs, message in refusals:
            with pytest.raises(ClientError) as exc:
                raw.list_dead_letter_source_queues(QueueUrl=dlq, **kwargs)
            assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
            assert exc.value.response["Error"]["Message"] == message
        with pytest.raises(ClientError) as exc:
            sqs.list_dead_letter_source_queues(QueueUrl=dlq.rsplit("/", 1)[0] + f"/lds-{tag}-missing")
        assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.NonExistentQueue"
        sqs.set_queue_attributes(QueueUrl=srcs[0], Attributes={"RedrivePolicy": ""})
        assert sqs.list_dead_letter_source_queues(QueueUrl=dlq)["queueUrls"] == srcs[1:]
    finally:
        for u in [dlq, lonely, *srcs]:
            sqs.delete_queue(QueueUrl=u)


def test_sqs_dlq(sqs):
    dlq_url = sqs.create_queue(QueueName="intg-sqs-dlq-target")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(
        QueueUrl=dlq_url,
        AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    src_url = sqs.create_queue(
        QueueName="intg-sqs-dlq-source",
        Attributes={
            "RedrivePolicy": json.dumps(
                {
                    "deadLetterTargetArn": dlq_arn,
                    "maxReceiveCount": "2",
                }
            ),
        },
    )["QueueUrl"]

    sqs.send_message(QueueUrl=src_url, MessageBody="dlq-test")

    for _ in range(2):
        msgs = sqs.receive_message(QueueUrl=src_url, MaxNumberOfMessages=1)
        assert len(msgs["Messages"]) == 1
        rh = msgs["Messages"][0]["ReceiptHandle"]
        sqs.change_message_visibility(
            QueueUrl=src_url,
            ReceiptHandle=rh,
            VisibilityTimeout=0,
        )

    time.sleep(0.1)
    empty = sqs.receive_message(
        QueueUrl=src_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=0,
    )
    assert len(empty.get("Messages", [])) == 0

    dlq_msgs = sqs.receive_message(
        QueueUrl=dlq_url,
        MaxNumberOfMessages=1,
    )
    assert len(dlq_msgs["Messages"]) == 1
    assert dlq_msgs["Messages"][0]["Body"] == "dlq-test"

def test_sqs_delay_seconds(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-delay")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="delayed", DelaySeconds=2)

    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=0,
    )
    assert len(msgs.get("Messages", [])) == 0

    time.sleep(2.5)
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert len(msgs["Messages"]) == 1
    assert msgs["Messages"][0]["Body"] == "delayed"

def test_sqs_message_system_attributes(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-sysattr")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="sysattr-test")

    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        AttributeNames=["ApproximateReceiveCount"],
    )
    assert msgs["Messages"][0]["Attributes"]["ApproximateReceiveCount"] == "1"

    rh = msgs["Messages"][0]["ReceiptHandle"]
    sqs.change_message_visibility(
        QueueUrl=url,
        ReceiptHandle=rh,
        VisibilityTimeout=0,
    )
    msgs2 = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        AttributeNames=["ApproximateReceiveCount"],
    )
    assert msgs2["Messages"][0]["Attributes"]["ApproximateReceiveCount"] == "2"

def test_sqs_message_system_attribute_names_modern_field(sqs):
    """Regression: AWS SDK v2 / Java sends MessageSystemAttributeNames, not the
    deprecated AttributeNames. Ministack must honor the modern field name."""
    url = sqs.create_queue(QueueName="intg-sqs-msa-modern")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="msa-modern")

    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        MessageSystemAttributeNames=["All"],
    )
    attrs = msgs["Messages"][0].get("Attributes", {})
    assert attrs.get("ApproximateReceiveCount") == "1"
    assert "SentTimestamp" in attrs


def test_sqs_tag_queue_rejects_null_tag_value(sqs):
    """TagQueue rejects JSON null tag VALUES with InvalidParameterValue (400).

    boto3's Python client enforces the `string -> string` map shape locally so
    we can't trigger this through it directly. Java SDK v2, Go SDK, and raw
    HTTP callers can send `{"Tags": {"key": null}}`; previously the null was
    stored as Python None then serialised back as the literal string "null".
    Real AWS rejects at intake.
    """
    import json as _json
    import urllib.request
    url = sqs.create_queue(QueueName="intg-sqs-tag-null")["QueueUrl"]

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    req = urllib.request.Request(
        endpoint + "/",
        data=_json.dumps({
            "QueueUrl": url,
            "Tags": {"valid": "ok", "broken": None},
        }).encode(),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "AmazonSQS.TagQueue",
            "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request",
        },
        method="POST",
    )
    try:
        urllib.request.urlopen(req, timeout=5).read()
        pytest.fail("expected 400 InvalidParameterValue for null tag value")
    except urllib.error.HTTPError as e:
        assert e.code == 400
        body = e.read().decode()
        assert "InvalidParameterValue" in body, body[:300]
        assert "null" in body.lower(), body[:300]

    # And — the valid tag in the same call MUST NOT have been partially
    # applied. AWS is all-or-nothing on this validation.
    tags = sqs.list_queue_tags(QueueUrl=url).get("Tags", {})
    assert "valid" not in tags
    assert "broken" not in tags


def test_sqs_send_message_batch_rejects_oversized_aggregate(sqs):
    """SendMessageBatch's aggregate payload cap is 1 MiB. The contributor PR
    enforced per-message size against the queue's MaximumMessageSize but never
    checked the batch sum, so 10 × 150 KiB messages (queue allows them
    individually) snuck through. Real AWS returns BatchRequestTooLong (400)
    for the whole batch when the sum is over.
    See: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessageBatch.html
    """
    url = sqs.create_queue(
        QueueName="intg-sqs-batch-too-long",
        Attributes={"MaximumMessageSize": "262144"},  # below the 1 MiB default
    )["QueueUrl"]

    # 10 × 150 KiB → 1.5 MiB total. Each individual entry is within the queue's
    # 256-KiB MaximumMessageSize, but the batch aggregate exceeds the 1-MiB cap.
    body = "x" * (150 * 1024)
    entries = [{"Id": f"m{i}", "MessageBody": body} for i in range(10)]

    with pytest.raises(ClientError) as exc:
        sqs.send_message_batch(QueueUrl=url, Entries=entries)
    code = exc.value.response["Error"]["Code"]
    assert code in (
        "AWS.SimpleQueueService.BatchRequestTooLong",
        "BatchRequestTooLong",
    ), f"unexpected error code: {code}"
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400

    # Under-cap batch should succeed (5 × 150 KiB = 750 KiB).
    ok = sqs.send_message_batch(QueueUrl=url, Entries=entries[:5])
    assert len(ok["Successful"]) == 5
    assert not ok.get("Failed")


def test_sqs_send_message_preserves_awstraceheader(sqs):
    """SendMessage's MessageSystemAttributes.AWSTraceHeader carries an X-Ray
    trace context that AWS preserves through the queue and returns to the
    receiver via ReceiveMessage's MessageSystemAttributeNames=['AWSTraceHeader']
    (or 'All'). Previously this was captured then dropped silently.
    See: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
    """
    url = sqs.create_queue(QueueName="intg-sqs-trace-hdr")["QueueUrl"]
    trace = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1"
    sqs.send_message(
        QueueUrl=url,
        MessageBody="traced",
        MessageSystemAttributes={
            "AWSTraceHeader": {"DataType": "String", "StringValue": trace},
        },
    )

    # Explicit name
    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        MessageSystemAttributeNames=["AWSTraceHeader"],
    )
    assert msgs["Messages"][0]["Attributes"]["AWSTraceHeader"] == trace

    # Re-receive after the visibility window via "All"
    msg = msgs["Messages"][0]
    sqs.change_message_visibility(
        QueueUrl=url, ReceiptHandle=msg["ReceiptHandle"], VisibilityTimeout=0,
    )
    msgs2 = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        MessageSystemAttributeNames=["All"],
    )
    assert msgs2["Messages"][0]["Attributes"]["AWSTraceHeader"] == trace

def test_sqs_nonexistent_queue(sqs):
    with pytest.raises(ClientError) as exc:
        sqs.get_queue_url(QueueName="intg-sqs-does-not-exist")
    assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.NonExistentQueue"

def test_sqs_receive_empty(sqs):
    url = sqs.create_queue(QueueName="intg-sqs-empty")["QueueUrl"]
    msgs = sqs.receive_message(
        QueueUrl=url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=0,
    )
    assert len(msgs.get("Messages", [])) == 0

def test_sqs_batch_delete_invalid_receipt_handle(sqs):
    """DeleteMessageBatch with an invalid ReceiptHandle must populate the Failed list."""
    url = sqs.create_queue(QueueName="intg-sqs-batchdel-invalid")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="msg")
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    valid_rh = msgs["Messages"][0]["ReceiptHandle"]

    resp = sqs.delete_message_batch(
        QueueUrl=url,
        Entries=[
            {"Id": "good", "ReceiptHandle": valid_rh},
            {"Id": "bad", "ReceiptHandle": "INVALID-HANDLE-XYZ"},
        ],
    )
    successful_ids = [e["Id"] for e in resp["Successful"]]
    failed_ids = [e["Id"] for e in resp["Failed"]]
    assert "good" in successful_ids
    assert "bad" in failed_ids
    assert resp["Failed"][0]["Code"] == "ReceiptHandleIsInvalid"

def test_sqs_delete_message_invalid_receipt_handle(sqs):
    """DeleteMessage with an invalid ReceiptHandle must raise ReceiptHandleIsInvalid."""
    url = sqs.create_queue(QueueName="intg-sqs-del-invalid")["QueueUrl"]
    with pytest.raises(ClientError) as exc_info:
        sqs.delete_message(QueueUrl=url, ReceiptHandle="INVALID-HANDLE-XYZ")
    assert exc_info.value.response["Error"]["Code"] == "ReceiptHandleIsInvalid"
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_sqs_change_message_visibility_invalid_receipt_handle(sqs):
    """ChangeMessageVisibility with an invalid ReceiptHandle must raise ReceiptHandleIsInvalid."""
    url = sqs.create_queue(QueueName="intg-sqs-vis-invalid")["QueueUrl"]
    with pytest.raises(ClientError) as exc_info:
        sqs.change_message_visibility(QueueUrl=url, ReceiptHandle="INVALID-HANDLE-XYZ", VisibilityTimeout=60)
    assert exc_info.value.response["Error"]["Code"] == "ReceiptHandleIsInvalid"
    assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_sqs_visibility_timeout_zero_makes_visible(sqs):
    """ChangeMessageVisibility to 0 makes message immediately visible again."""
    url = sqs.create_queue(QueueName="qa-sqs-vis0")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="vis-test")
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, VisibilityTimeout=30)
    rh = msgs["Messages"][0]["ReceiptHandle"]
    sqs.change_message_visibility(QueueUrl=url, ReceiptHandle=rh, VisibilityTimeout=0)
    msgs2 = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert len(msgs2.get("Messages", [])) == 1

def test_sqs_batch_delete_invalid_receipt_handle_in_failed(sqs):
    """DeleteMessageBatch with invalid receipt handle puts entry in Failed."""
    url = sqs.create_queue(QueueName="qa-sqs-batchdel-fail")["QueueUrl"]
    resp = sqs.delete_message_batch(
        QueueUrl=url,
        Entries=[{"Id": "bad1", "ReceiptHandle": "totally-invalid-handle"}],
    )
    assert len(resp.get("Failed", [])) == 1
    assert resp["Failed"][0]["Id"] == "bad1"
    assert len(resp.get("Successful", [])) == 0

def test_sqs_fifo_group_ordering(sqs):
    """FIFO queue delivers messages in send order within a group."""
    url = sqs.create_queue(
        QueueName="qa-sqs-fifo-order.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"},
    )["QueueUrl"]
    for i in range(3):
        sqs.send_message(QueueUrl=url, MessageBody=f"msg{i}", MessageGroupId="g1")
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert msgs["Messages"][0]["Body"] == "msg0"

def test_sqs_approximate_message_count(sqs):
    """ApproximateNumberOfMessages reflects messages in queue."""
    url = sqs.create_queue(QueueName="qa-sqs-count")["QueueUrl"]
    for i in range(5):
        sqs.send_message(QueueUrl=url, MessageBody=f"m{i}")
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])
    count = int(attrs["Attributes"]["ApproximateNumberOfMessages"])
    assert count == 5

def test_sqs_purge_empties_queue(sqs):
    """PurgeQueue removes all messages."""
    url = sqs.create_queue(QueueName="qa-sqs-purge2")["QueueUrl"]
    for i in range(5):
        sqs.send_message(QueueUrl=url, MessageBody=f"m{i}")
    sqs.purge_queue(QueueUrl=url)
    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=0)
    assert len(msgs.get("Messages", [])) == 0

def test_sqs_send_message_batch_limit(sqs):
    import pytest
    from botocore.exceptions import ClientError

    q = sqs.create_queue(QueueName="batch-limit-regression")["QueueUrl"]
    entries = [{"Id": str(i), "MessageBody": f"msg {i}"} for i in range(11)]
    with pytest.raises(ClientError) as exc_info:
        sqs.send_message_batch(QueueUrl=q, Entries=entries)
    assert exc_info.value.response["Error"]["Code"] == "AWS.SimpleQueueService.TooManyEntriesInBatchRequest"
    sqs.delete_queue(QueueUrl=q)

_BATCH_ACTIONS = ("SendMessageBatch", "DeleteMessageBatch", "ChangeMessageVisibilityBatch")


def _batch_call(sqs, action, url, entries):
    if action == "SendMessageBatch":
        return sqs.send_message_batch(QueueUrl=url, Entries=entries)
    if action == "DeleteMessageBatch":
        return sqs.delete_message_batch(QueueUrl=url, Entries=entries)
    return sqs.change_message_visibility_batch(QueueUrl=url, Entries=entries)


def _batch_entry(action, entry_id):
    """An entry valid enough to reach the request-level checks.

    The receipt handle is deliberately bogus: every assertion below is about a
    check AWS runs on the request before it looks at an entry, so a batch that
    passes them lands in the per-entry results instead of raising.
    """
    if action == "SendMessageBatch":
        return {"Id": entry_id, "MessageBody": "m"}
    entry = {"Id": entry_id, "ReceiptHandle": "not-a-real-receipt-handle"}
    if action == "ChangeMessageVisibilityBatch":
        entry["VisibilityTimeout"] = 30
    return entry


@pytest.mark.parametrize("action", _BATCH_ACTIONS)
def test_sqs_batch_rejects_empty_request(sqs, action):
    """AWS answers a batch with no entries with EmptyBatchRequest."""
    url = sqs.create_queue(QueueName=f"batch-empty-{action.lower()}")["QueueUrl"]
    with pytest.raises(ClientError) as exc:
        _batch_call(sqs, action, url, [])
    assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.EmptyBatchRequest"
    sqs.delete_queue(QueueUrl=url)


@pytest.mark.parametrize("action", _BATCH_ACTIONS)
def test_sqs_batch_rejects_repeated_entry_ids(sqs, action):
    """Entry ids have to be distinct within one batch, or AWS fails the whole request."""
    url = sqs.create_queue(QueueName=f"batch-dup-{action.lower()}")["QueueUrl"]
    entries = [_batch_entry(action, "same"), _batch_entry(action, "same")]
    with pytest.raises(ClientError) as exc:
        _batch_call(sqs, action, url, entries)
    assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.BatchEntryIdsNotDistinct"
    sqs.delete_queue(QueueUrl=url)


@pytest.mark.parametrize("action", _BATCH_ACTIONS)
@pytest.mark.parametrize("entry_id", ["bad!id", "a" * 81])
def test_sqs_batch_rejects_malformed_entry_id(sqs, action, entry_id):
    """An entry id is at most 80 alphanumerics, hyphens and underscores."""
    url = sqs.create_queue(QueueName=f"batch-badid-{action.lower()}-{len(entry_id)}")["QueueUrl"]
    with pytest.raises(ClientError) as exc:
        _batch_call(sqs, action, url, [_batch_entry(action, entry_id)])
    assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.InvalidBatchEntryId"
    sqs.delete_queue(QueueUrl=url)


@pytest.mark.parametrize("action", ["DeleteMessageBatch", "ChangeMessageVisibilityBatch"])
def test_sqs_batch_rejects_more_than_ten_entries(sqs, action):
    """The ten-entry limit is the whole request's, not just SendMessageBatch's."""
    url = sqs.create_queue(QueueName=f"batch-limit-{action.lower()}")["QueueUrl"]
    entries = [_batch_entry(action, str(i)) for i in range(11)]
    with pytest.raises(ClientError) as exc:
        _batch_call(sqs, action, url, entries)
    assert exc.value.response["Error"]["Code"] == "AWS.SimpleQueueService.TooManyEntriesInBatchRequest"
    sqs.delete_queue(QueueUrl=url)


def test_sqs_batch_of_ten_distinct_entries_still_succeeds(sqs):
    """A full, well-formed batch is not caught by any of the checks above."""
    url = sqs.create_queue(QueueName="batch-ten-valid")["QueueUrl"]
    sent = sqs.send_message_batch(
        QueueUrl=url,
        Entries=[{"Id": f"id_{i}", "MessageBody": f"m{i}"} for i in range(10)],
    )
    assert len(sent["Successful"]) == 10
    assert not sent.get("Failed")

    handles = []
    while len(handles) < 10:
        received = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1)
        messages = received.get("Messages", [])
        if not messages:
            break
        handles.extend(m["ReceiptHandle"] for m in messages)

    deleted = sqs.delete_message_batch(
        QueueUrl=url,
        Entries=[{"Id": f"id_{i}", "ReceiptHandle": h} for i, h in enumerate(handles[:10])],
    )
    assert len(deleted["Successful"]) == 10
    assert not deleted.get("Failed")
    sqs.delete_queue(QueueUrl=url)


def test_sqs_typed_exception_queue_not_found(sqs):
    """client.exceptions.QueueDoesNotExist must be raised (not generic ClientError)
    when accessing a non-existent queue — requires <Type> in the XML error response."""
    import pytest

    with pytest.raises(sqs.exceptions.QueueDoesNotExist):
        sqs.get_queue_url(QueueName="queue-that-does-not-exist-typed-exc")

def test_sqs_query_compat_header_nonexistent_queue(sqs):
    """Error.Code must be the legacy 'AWS.SimpleQueueService.NonExistentQueue'
    (not 'QueueDoesNotExist') when x-amzn-query-error header is present."""
    with pytest.raises(ClientError) as exc:
        sqs.get_queue_url(QueueName="queue-compat-header-test-xyz")
    code = exc.value.response["Error"]["Code"]
    assert code == "AWS.SimpleQueueService.NonExistentQueue", f"Expected legacy query-compat code, got '{code}'"

def test_sqs_query_compat_header_batch_limit(sqs):
    """TooManyEntriesInBatchRequest must surface as the legacy namespaced code."""
    q = sqs.create_queue(QueueName="compat-batch-limit-q")["QueueUrl"]
    entries = [{"Id": str(i), "MessageBody": f"m{i}"} for i in range(11)]
    with pytest.raises(ClientError) as exc:
        sqs.send_message_batch(QueueUrl=q, Entries=entries)
    code = exc.value.response["Error"]["Code"]
    assert code == "AWS.SimpleQueueService.TooManyEntriesInBatchRequest", (
        f"Expected legacy query-compat code, got '{code}'"
    )
    sqs.delete_queue(QueueUrl=q)

def test_sqs_event_source_mapping_to_lambda(lam, sqs):
    """SQS messages trigger Lambda invocation via event source mapping."""
    queue_name = "intg-sqsesm-q"
    fn_name = "intg-sqsesm-fn"

    queue_url = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(
        QueueUrl=queue_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    code = (
        "import json\n"
        "def handler(event, context):\n"
        "    return {'received': len(event.get('Records', []))}\n"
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
        EventSourceArn=queue_arn,
        BatchSize=5,
    )
    assert esm["EventSourceArn"] == queue_arn
    assert esm["FunctionArn"].endswith(fn_name)

    # Send messages to SQS
    for i in range(3):
        sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"idx": i}))

    # Allow the ESM poller to pick up and process
    time.sleep(3)

    # Messages should have been consumed by the ESM (queue should be empty or near-empty)
    # Retry with backoff to account for variable Lambda invocation latency
    max_retries = 5
    retry_delay = 2
    for attempt in range(max_retries):
        msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1)
        remaining = len(msgs.get("Messages", []))
        if remaining == 0:
            break
        if attempt < max_retries - 1:
            time.sleep(retry_delay)
    
    assert remaining == 0, f"ESM should have consumed all messages, but {remaining} remain after {max_retries} retries"

    # Cleanup
    lam.delete_event_source_mapping(UUID=esm["UUID"])


def test_sqs_bare_queue_name_as_url(sqs):
    """Passing a bare queue name instead of a full URL should work (AWS compatibility)."""
    queue_name = "intg-sqs-bare-name"
    sqs.create_queue(QueueName=queue_name)

    # Send using full URL (normal)
    url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="via-url")

    # Send using bare queue name instead of full URL
    sqs.send_message(QueueUrl=queue_name, MessageBody="via-name")

    # Both messages should be receivable
    msgs = []
    for _ in range(2):
        resp = sqs.receive_message(QueueUrl=queue_name, MaxNumberOfMessages=10)
        msgs.extend(resp.get("Messages", []))
    assert len(msgs) == 2
    bodies = sorted(m["Body"] for m in msgs)
    assert bodies == ["via-name", "via-url"]


def test_sqs_localstack_queue_path_alias(sqs):
    queue_name = "intg-sqs-localstack-alias"
    sqs.create_queue(QueueName=queue_name)
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    alias_url = f"{endpoint}/queue/{queue_name}"

    sqs.send_message(QueueUrl=alias_url, MessageBody="via-alias")

    resp = sqs.receive_message(QueueUrl=queue_name, MaxNumberOfMessages=1)
    assert resp["Messages"][0]["Body"] == "via-alias"


# -- AWS-parity gaps from competitor audit ------------------------------
# Three regressions, all surfaced when comparing MS behaviour against the
# AWS SQS API reference: SendMessage size enforcement, AddPermission,
# RemovePermission.


def test_sqs_send_message_rejects_oversized_body(sqs):
    """SendMessage must reject bodies exceeding the queue's MaximumMessageSize
    attribute with InvalidParameterValue (400). MaximumMessageSize defaults to
    1048576 (1 MiB) — captured eu-north-1 2026-09-19; AWS raised it from 256 KiB.
    Before this fix MS silently accepted oversized messages locally while real
    AWS rejected — masking client bugs."""
    import pytest as _pytest

    q = sqs.create_queue(QueueName="intg-sqs-size-default")["QueueUrl"]
    body = "x" * (1048576 + 1)
    with _pytest.raises(ClientError) as exc:
        sqs.send_message(QueueUrl=q, MessageBody=body)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_sqs_send_message_respects_configured_maximum_message_size(sqs):
    """A queue with a tighter MaximumMessageSize must reject bodies that fit
    in the default 1048576 but exceed the configured value."""
    import pytest as _pytest

    q = sqs.create_queue(
        QueueName="intg-sqs-size-tight",
        Attributes={"MaximumMessageSize": "1024"},
    )["QueueUrl"]
    body = "x" * 2048
    with _pytest.raises(ClientError) as exc:
        sqs.send_message(QueueUrl=q, MessageBody=body)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert "1024" in exc.value.response["Error"]["Message"]


def test_sqs_add_permission_appends_policy_statement(sqs):
    """AddPermission appends an Allow statement to the queue's Policy
    attribute matching the AWS resource-policy shape."""
    q = sqs.create_queue(QueueName="intg-sqs-addperm-basic")["QueueUrl"]
    sqs.add_permission(
        QueueUrl=q,
        Label="perm-1",
        AWSAccountIds=["123456789012"],
        Actions=["SendMessage", "ReceiveMessage"],
    )
    attrs = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["Policy"])
    policy = json.loads(attrs["Attributes"]["Policy"])
    assert policy["Version"] == "2012-10-17"
    sids = [s["Sid"] for s in policy["Statement"]]
    assert "perm-1" in sids
    stmt = next(s for s in policy["Statement"] if s["Sid"] == "perm-1")
    assert stmt["Effect"] == "Allow"
    # AWS canonical Policy shape: bare 12-digit account ID, lowercase sqs: prefix.
    assert "123456789012" in stmt["Principal"]["AWS"]
    assert "sqs:SendMessage" in stmt["Action"]


def test_sqs_add_permission_rejects_duplicate_label(sqs):
    """Real AWS rejects duplicate Labels with InvalidParameterValue."""
    import pytest as _pytest

    q = sqs.create_queue(QueueName="intg-sqs-addperm-dup")["QueueUrl"]
    sqs.add_permission(
        QueueUrl=q, Label="dup", AWSAccountIds=["111111111111"],
        Actions=["SendMessage"],
    )
    with _pytest.raises(ClientError) as exc:
        sqs.add_permission(
            QueueUrl=q, Label="dup", AWSAccountIds=["222222222222"],
            Actions=["ReceiveMessage"],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_sqs_remove_permission_drops_matching_statement(sqs):
    """RemovePermission removes only the statement with the matching Label."""
    q = sqs.create_queue(QueueName="intg-sqs-remperm")["QueueUrl"]
    sqs.add_permission(
        QueueUrl=q, Label="keep", AWSAccountIds=["111111111111"],
        Actions=["SendMessage"],
    )
    sqs.add_permission(
        QueueUrl=q, Label="drop", AWSAccountIds=["222222222222"],
        Actions=["ReceiveMessage"],
    )
    sqs.remove_permission(QueueUrl=q, Label="drop")
    attrs = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["Policy"])
    policy = json.loads(attrs["Attributes"]["Policy"])
    sids = [s["Sid"] for s in policy["Statement"]]
    assert "keep" in sids
    assert "drop" not in sids


# ---------------------------------------------------------------------------
# RedrivePolicy validation (issue #644)
# ---------------------------------------------------------------------------

def _make_dlq(sqs, name="rp-dlq"):
    url = sqs.create_queue(QueueName=name)["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    return url, arn


def test_sqs_create_queue_rejects_double_encoded_redrive_policy(sqs):
    """Regression for #644: a double-JSON-encoded RedrivePolicy (jq tostring
    quirk) used to slip through CreateQueue, get stored as `"\\"{...}\\""`,
    and then crash ReceiveMessage with `'str' object has no attribute 'get'`
    when `_dlq_sweep` tried to `.get(...)` on the inner string. CreateQueue
    now rejects this at intake with InvalidAttributeValue, matching AWS.
    """
    _, dlq_arn = _make_dlq(sqs, name="rp-double-dlq")
    # Inner JSON wrapped in an additional pair of quotes — what `jq tostring`
    # produces if the caller doesn't realize it already serializes to JSON.
    bad = '"' + json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "2"}).replace('"', '\\"') + '"'
    with pytest.raises(ClientError) as exc:
        sqs.create_queue(
            QueueName="rp-double-src",
            Attributes={"RedrivePolicy": bad},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidAttributeValue"
    assert "RedrivePolicy" in exc.value.response["Error"]["Message"]


@pytest.mark.parametrize("bad_value,label", [
    ("not json at all",                          "non-json"),
    ("[1, 2, 3]",                                "json-array"),
    ('"just a string"',                          "json-string"),
    ("42",                                       "json-number"),
    ('{"maxReceiveCount":"2"}',                  "missing-arn"),
    ('{"deadLetterTargetArn":"arn:x"}',          "missing-mrc"),
    ('{"deadLetterTargetArn":"arn:x","maxReceiveCount":"NaN"}', "non-numeric-mrc"),
    ('{"deadLetterTargetArn":"arn:x","maxReceiveCount":0}',     "mrc-too-low"),
    ('{"deadLetterTargetArn":"arn:x","maxReceiveCount":1001}',  "mrc-too-high"),
    ('{"deadLetterTargetArn":"","maxReceiveCount":2}',          "empty-arn"),
])
def test_sqs_create_queue_redrive_policy_invalid_shape(sqs, bad_value, label):
    """All malformed RedrivePolicy shapes return InvalidAttributeValue (400),
    not InternalError (500) — covering every branch of the validator.
    """
    with pytest.raises(ClientError) as exc:
        sqs.create_queue(
            QueueName=f"rp-bad-{label}",
            Attributes={"RedrivePolicy": bad_value},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidAttributeValue", f"label={label}"


def test_sqs_create_queue_redrive_policy_accepts_int_max_receive_count(sqs):
    """maxReceiveCount as a JSON integer (not string) is accepted — AWS allows
    both, and the existing test in this file already uses the string form.
    """
    _, dlq_arn = _make_dlq(sqs, name="rp-int-dlq")
    sqs.create_queue(
        QueueName="rp-int-src",
        Attributes={"RedrivePolicy": json.dumps(
            {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 5}
        )},
    )


def test_sqs_redrive_policy_rejects_cross_region_dlq(sqs):
    west = _regional_sqs("us-west-2")
    west_dlq_url = west.create_queue(
        QueueName=f"rp-west-dlq-{_uuid_mod.uuid4().hex[:8]}"
    )["QueueUrl"]
    west_dlq_arn = west.get_queue_attributes(
        QueueUrl=west_dlq_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    with pytest.raises(ClientError) as exc:
        sqs.create_queue(
            QueueName=f"rp-east-src-{_uuid_mod.uuid4().hex[:8]}",
            Attributes={"RedrivePolicy": json.dumps({
                "deadLetterTargetArn": west_dlq_arn,
                "maxReceiveCount": "2",
            })},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidAttributeValue"


def test_sqs_set_queue_attributes_validates_redrive_policy(sqs):
    """SetQueueAttributes runs the same validator — otherwise CreateQueue
    rejects the bad value but SetQueueAttributes would let it through and
    crash later receives, defeating the gate.
    """
    _, dlq_arn = _make_dlq(sqs, name="rp-setattr-dlq")
    src_url = sqs.create_queue(QueueName="rp-setattr-src")["QueueUrl"]
    bad = '"' + json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "2"}).replace('"', '\\"') + '"'
    with pytest.raises(ClientError) as exc:
        sqs.set_queue_attributes(QueueUrl=src_url, Attributes={"RedrivePolicy": bad})
    assert exc.value.response["Error"]["Code"] == "InvalidAttributeValue"


def test_sqs_redrive_allow_policy_by_queue_refuses_unnamed_source(sqs):
    suffix = _uuid_mod.uuid4().hex[:8]
    dlq_url, dlq_arn = _make_dlq(sqs, name=f"rap-dlq-{suffix}")
    app_url, app_arn = _make_dlq(sqs, name=f"rap-app-{suffix}")
    other_url = sqs.create_queue(QueueName=f"rap-other-{suffix}")["QueueUrl"]
    sqs.set_queue_attributes(QueueUrl=dlq_url, Attributes={"RedriveAllowPolicy": json.dumps(
        {"redrivePermission": "byQueue", "sourceQueueArns": [app_arn]})})
    rp = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 1})
    message = (f"Value RedrivePolicy(maxReceiveCount=1, deadLetterTargetArn={dlq_arn}) for parameter RedrivePolicy "
               "is invalid. Reason: The value for the dead-letter queue's RedriveAllowPolicy attribute prevents you "
               "from completing this request.")
    try:
        sqs.set_queue_attributes(QueueUrl=app_url, Attributes={"RedrivePolicy": rp})
        with pytest.raises(ClientError) as exc:
            sqs.set_queue_attributes(QueueUrl=other_url, Attributes={"RedrivePolicy": rp})
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == message
        with pytest.raises(ClientError) as exc:
            sqs.create_queue(QueueName=f"rap-fresh-{suffix}", Attributes={"RedrivePolicy": rp})
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == message
        attrs = sqs.get_queue_attributes(QueueUrl=other_url, AttributeNames=["RedrivePolicy"]).get("Attributes", {})
        assert "RedrivePolicy" not in attrs

        for url, body in ((app_url, "from-app"), (other_url, "from-other")):
            sqs.send_message(QueueUrl=url, MessageBody=body)
            for _ in range(3):
                sqs.receive_message(QueueUrl=url, VisibilityTimeout=0, WaitTimeSeconds=1)
        moved = sqs.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", [])
        assert [m["Body"] for m in moved] == ["from-app"]
        left = sqs.get_queue_attributes(QueueUrl=other_url, AttributeNames=["ApproximateNumberOfMessages"])
        assert left["Attributes"]["ApproximateNumberOfMessages"] == "1"
    finally:
        for url in (other_url, app_url, dlq_url):
            sqs.delete_queue(QueueUrl=url)


def test_sqs_fifo_receive_with_redrive_policy_does_not_500(sqs):
    """The original symptom from #644: ReceiveMessage on a FIFO queue with a
    valid RedrivePolicy attached must not crash with InternalError.
    """
    _, dlq_arn = _make_dlq(sqs, name="rp-fifo-recv-dlq.fifo")  # name irrelevant
    # Actually make a FIFO DLQ for parity with the issue's repro.
    dlq_url = sqs.create_queue(
        QueueName="rp-fifo-dlq.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "false"},
    )["QueueUrl"]
    fifo_dlq_arn = sqs.get_queue_attributes(
        QueueUrl=dlq_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]
    src_url = sqs.create_queue(
        QueueName="rp-fifo-src.fifo",
        Attributes={
            "FifoQueue": "true",
            "ContentBasedDeduplication": "false",
            "VisibilityTimeout": "5",
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": fifo_dlq_arn, "maxReceiveCount": "2"}
            ),
        },
    )["QueueUrl"]

    # Empty-queue receive must not 500.
    r = sqs.receive_message(QueueUrl=src_url, MaxNumberOfMessages=1, WaitTimeSeconds=1)
    assert "Messages" not in r or r["Messages"] == []

    # After a SendMessage, the message must come back via ReceiveMessage.
    sqs.send_message(
        QueueUrl=src_url,
        MessageBody="hello",
        MessageGroupId="g1",
        MessageDeduplicationId="d-1",
    )
    r = sqs.receive_message(QueueUrl=src_url, MaxNumberOfMessages=1, WaitTimeSeconds=2)
    assert len(r["Messages"]) == 1
    assert r["Messages"][0]["Body"] == "hello"


def test_sqs_dlq_sweep_survives_legacy_double_encoded_policy():
    """Defence-in-depth unit test: if a legacy queue carried a double-encoded
    RedrivePolicy from a pre-fix MS version (persistence-load can't be
    rejected the way an API call is), `_dlq_sweep` must skip rather than
    crash. Called directly here — boto3 over HTTP would talk to a separately
    process with its own `_queues` instance, so we can't inject the bad state
    that way.
    """
    from ministack.services.sqs import _dlq_sweep

    bad_rp = '"' + json.dumps(
        {"deadLetterTargetArn": "arn:x", "maxReceiveCount": "2"}
    ).replace('"', '\\"') + '"'
    fake_q = {
        "messages": [],
        "attributes": {"RedrivePolicy": bad_rp},
    }
    # Pre-fix this raised: AttributeError: 'str' object has no attribute 'get'
    _dlq_sweep(fake_q)
    assert fake_q["messages"] == []  # nothing to sweep, no crash


# ---------------------------------------------------------------------------
# /_ministack/sqs/messages — pure introspection over the queue store
# ---------------------------------------------------------------------------

def test_sqs_messages_endpoint_basic(sqs):
    """GET /_ministack/sqs/messages returns sent messages grouped by account
    and queue URL, without affecting subsequent ReceiveMessage."""
    import urllib.parse
    import urllib.request
    qurl = sqs.create_queue(QueueName=f"intg-peek-{_uuid_mod.uuid4().hex[:8]}")["QueueUrl"]
    sqs.send_message(QueueUrl=qurl, MessageBody="hello-peek-1")
    sqs.send_message(QueueUrl=qurl, MessageBody="hello-peek-2")
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")

    admin_qurl = _server_queue_url(qurl)
    query = urllib.parse.urlencode({"QueueUrl": admin_qurl})
    with urllib.request.urlopen(f"{endpoint}/_ministack/sqs/messages?{query}") as r:
        data = json.loads(r.read())

    # One account, one queue, two messages.
    accts = list(data["messages"].keys())
    assert len(accts) == 1
    assert admin_qurl in data["messages"][accts[0]]["us-east-1"]
    msgs = data["messages"][accts[0]]["us-east-1"][admin_qurl]
    bodies = sorted(m["Body"] for m in msgs)
    assert bodies == ["hello-peek-1", "hello-peek-2"]
    # Peek must not have receive-counted the messages.
    for m in msgs:
        assert m["ReceiveCount"] == 0
        assert m["IsVisible"] is True

    # Subsequent ReceiveMessage still returns both — peek did not mutate.
    # (Fetch both in one call: an explicit VisibilityTimeout=0 is now honored,
    # so two single receives would re-return the same immediately-visible message.)
    resp = sqs.receive_message(QueueUrl=qurl, MaxNumberOfMessages=2, WaitTimeSeconds=0)
    received = resp.get("Messages", [])
    assert sorted(m["Body"] for m in received) == ["hello-peek-1", "hello-peek-2"]
    sqs.delete_queue(QueueUrl=qurl)


def test_sqs_messages_endpoint_separates_same_url_regions(sqs):
    """QueueUrl peeks keep same-name regional queues separate."""
    import urllib.parse
    import urllib.request

    name = f"intg-peek-region-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sqs("us-west-2")
    east_url = sqs.create_queue(QueueName=name)["QueueUrl"]
    west_url = west.create_queue(QueueName=name)["QueueUrl"]
    sqs.send_message(QueueUrl=east_url, MessageBody="east-peek")
    west.send_message(QueueUrl=west_url, MessageBody="west-peek")
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")

    admin_east_url = _server_queue_url(east_url)
    admin_west_url = _server_queue_url(west_url)
    query = urllib.parse.urlencode({"QueueUrl": admin_east_url})
    with urllib.request.urlopen(f"{endpoint}/_ministack/sqs/messages?{query}") as r:
        data = json.loads(r.read())

    acct = next(iter(data["messages"]))
    by_region = data["messages"][acct]
    assert [m["Body"] for m in by_region["us-east-1"][admin_east_url]] == ["east-peek"]
    assert [m["Body"] for m in by_region["us-west-2"][admin_west_url]] == ["west-peek"]


def test_sqs_messages_endpoint_invalid_account_rejected(sqs):
    """?account=<not-12-digit> returns 400 InvalidAccountID."""
    import urllib.error
    import urllib.request
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    try:
        urllib.request.urlopen(f"{endpoint}/_ministack/sqs/messages?account=abc")
        raise AssertionError("expected 400")
    except urllib.error.HTTPError as e:
        assert e.code == 400
        body = json.loads(e.read())
        assert body["__type"] == "InvalidAccountID"


def test_sqs_restore_rebuilds_legacy_name_index_from_queue_arn():
    import ministack.services.sqs as _sqs
    from ministack.core.responses import (
        AccountScopedDict,
        get_account_id,
        get_region,
        set_request_account_id,
        set_request_region,
    )

    original_account = get_account_id()
    original_region = get_region()
    original_queues = dict(_sqs._queues._data)
    original_names = dict(_sqs._queue_name_to_url._data)
    try:
        _sqs._queues.clear()
        _sqs._queue_name_to_url.clear()
        set_request_account_id("000000000000")
        set_request_region("us-east-1")

        legacy_queues = AccountScopedDict()
        legacy_names = AccountScopedDict()
        queue_name = f"legacy-west-{_uuid_mod.uuid4().hex[:8]}"
        queue_url = f"http://localhost:4566/000000000000/{queue_name}"
        legacy_queues[queue_url] = {
            "name": queue_name,
            "url": queue_url,
            "attributes": {"QueueArn": f"arn:aws:sqs:us-west-2:000000000000:{queue_name}"},
            "messages": [],
            "tags": {},
            "is_fifo": False,
            "dedup_cache": {},
            "fifo_seq": 0,
        }
        legacy_names[queue_name] = queue_url

        _sqs.load_persisted_state({"queues": legacy_queues, "queue_name_to_url": legacy_names})

        assert _sqs._queue_name_to_url.get(queue_name) is None
        set_request_region("us-west-2")
        assert _sqs._queue_name_to_url.get(queue_name) == queue_url
        assert _sqs._get_q(queue_url)["attributes"]["QueueArn"].endswith(queue_name)
    finally:
        _sqs._queues.clear()
        _sqs._queues._data.update(original_queues)
        _sqs._queue_name_to_url.clear()
        _sqs._queue_name_to_url._data.update(original_names)
        set_request_account_id(original_account)
        set_request_region(original_region)


# ── Numeric attribute range validation (#841) ────────────────────────


def test_sqs_create_queue_rejects_visibility_timeout_too_high(sqs):
    import botocore.exceptions
    try:
        sqs.create_queue(QueueName="q-vt-high", Attributes={"VisibilityTimeout": "99999"})
    except botocore.exceptions.ClientError as exc:
        assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
    else:
        sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName="q-vt-high")["QueueUrl"])
        raise AssertionError("expected InvalidAttributeValue for VisibilityTimeout=99999")


def test_sqs_create_queue_rejects_visibility_timeout_negative(sqs):
    import botocore.exceptions
    try:
        sqs.create_queue(QueueName="q-vt-neg", Attributes={"VisibilityTimeout": "-1"})
    except botocore.exceptions.ClientError as exc:
        assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
    else:
        raise AssertionError("expected InvalidAttributeValue for VisibilityTimeout=-1")


def test_sqs_create_queue_rejects_delay_seconds_out_of_range(sqs):
    import botocore.exceptions
    try:
        sqs.create_queue(QueueName="q-ds-bad", Attributes={"DelaySeconds": "901"})
    except botocore.exceptions.ClientError as exc:
        assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
    else:
        raise AssertionError("expected InvalidAttributeValue for DelaySeconds=901")


def test_sqs_create_queue_rejects_maximum_message_size_below_min(sqs):
    import botocore.exceptions
    try:
        sqs.create_queue(QueueName="q-mms-low", Attributes={"MaximumMessageSize": "512"})
    except botocore.exceptions.ClientError as exc:
        assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
    else:
        raise AssertionError("expected InvalidAttributeValue for MaximumMessageSize=512")


def test_sqs_create_queue_rejects_receive_wait_too_long(sqs):
    import botocore.exceptions
    try:
        sqs.create_queue(QueueName="q-rwt-bad",
                          Attributes={"ReceiveMessageWaitTimeSeconds": "21"})
    except botocore.exceptions.ClientError as exc:
        assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
    else:
        raise AssertionError("expected InvalidAttributeValue for ReceiveMessageWaitTimeSeconds=21")


def test_sqs_set_queue_attributes_rejects_visibility_timeout_too_high(sqs):
    import botocore.exceptions
    url = sqs.create_queue(QueueName="q-set-vt-bad")["QueueUrl"]
    try:
        try:
            sqs.set_queue_attributes(QueueUrl=url, Attributes={"VisibilityTimeout": "100000"})
        except botocore.exceptions.ClientError as exc:
            assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
        else:
            raise AssertionError("expected InvalidAttributeValue on SetQueueAttributes")
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_set_queue_attributes_accepts_valid_visibility_timeout(sqs):
    # Regression guard — must NOT reject in-range values.
    url = sqs.create_queue(QueueName="q-set-vt-ok")["QueueUrl"]
    try:
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"VisibilityTimeout": "120"})
        attrs = sqs.get_queue_attributes(
            QueueUrl=url, AttributeNames=["VisibilityTimeout"])["Attributes"]
        assert attrs["VisibilityTimeout"] == "120"
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_create_queue_rejects_non_numeric_visibility_timeout(sqs):
    import botocore.exceptions
    try:
        sqs.create_queue(QueueName="q-vt-nan", Attributes={"VisibilityTimeout": "abc"})
    except botocore.exceptions.ClientError as exc:
        assert exc.response["Error"]["Code"] == "InvalidAttributeValue"
    else:
        raise AssertionError("expected InvalidAttributeValue for non-numeric")


def test_sqs_send_message_rejects_control_chars(sqs):
    """SendMessage must reject message bodies containing XML 1.0 forbidden characters.

    AWS SQS only allows: #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF]
    Control characters like NULL, BEL, VT, etc. must result in InvalidMessageContents (400).
    See: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html
    """
    url = sqs.create_queue(QueueName="intg-sqs-invalid-chars")["QueueUrl"]

    forbidden = [
        "\x00",        # NULL
        "\x01",        # SOH
        "\x08",        # BS (last before tab)
        "\x0b",        # VT (vertical tab)
        "\x0c",        # FF (form feed)
        "\x0e",        # SO (first after CR)
        "\x1f",        # US (last C0 control char)
        "hello\x00world",  # control char embedded in normal text
        "\ufffe",      # non-character
        "\uffff",      # non-character
    ]
    for body in forbidden:
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=url, MessageBody=body)
        code = exc.value.response["Error"]["Code"]
        assert code == "InvalidMessageContents", (
            f"expected InvalidMessageContents for {repr(body)}, got {code}"
        )
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400


def test_sqs_send_message_allows_valid_chars(sqs):
    """SendMessage must allow all XML 1.0 valid characters including tab, LF, CR, and Unicode."""
    url = sqs.create_queue(QueueName="intg-sqs-valid-chars")["QueueUrl"]

    allowed = [
        "hello world",
        "tab\there",
        "newline\nhere",
        "cr\rhere",
        "こんにちは世界",
        "héllo wörld",
        "emoji \U0001f600",
        "!@#$%^&*()",
    ]
    for body in allowed:
        resp = sqs.send_message(QueueUrl=url, MessageBody=body)
        assert "MessageId" in resp, f"send failed for {repr(body)}"


def test_sqs_xml_query_error_code_uses_legacy_namespace():
    """XML Query API error responses must use legacy namespaced codes
    (e.g. AWS.SimpleQueueService.NonExistentQueue) not the short JSON codes
    (e.g. QueueDoesNotExist). .NET SDK and other XML-protocol callers match
    on the namespaced string (#1066)."""
    import urllib.error
    import urllib.request
    import xml.etree.ElementTree as ET

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    try:
        urllib.request.urlopen(f"{endpoint}/?Action=GetQueueUrl&QueueName=nonexistent-xml-test-queue")
        raise AssertionError("expected HTTP error")
    except urllib.error.HTTPError as e:
        body = e.read()
        root = ET.fromstring(body)
        ns = {"ns": "http://queue.amazonaws.com/doc/2012-11-05/"}
        code = root.find(".//ns:Code", ns).text
        assert code == "AWS.SimpleQueueService.NonExistentQueue", (
            f"XML error code must be legacy namespaced, got '{code}'"
        )


def test_sqs_invalid_chars_regex_matches_xml10_complement():
    """The forbidden-char regex must be the exact complement of AWS SQS's allowed
    set (#x9 | #xA | #xD | #x20-#xD7FF | #xE000-#xFFFD | #x10000-#x10FFFF), which
    excludes the surrogate block #xD800-#xDFFF. Lone surrogates can't be sent
    through boto3 (client-side UnicodeEncodeError), so this guards the regex
    directly rather than via the wire."""
    from ministack.services.sqs import _INVALID_SQS_CHARS_RE as rx

    # Forbidden: C0 controls (except tab/LF/CR), surrogates, #xFFFE/#xFFFF.
    for c in ("\x00", "\x08", "\x0b", "\x0c", "\x0e", "\x1f",
              "\ud800", "\udfff", "￾", "￿"):
        assert rx.search(c), f"must reject {c!r}"
    # Allowed: tab/LF/CR, the range boundaries, BMP, supplementary.
    for c in ("\t", "\n", "\r", "퟿", "", "�",
              "a", "こ", "\U0001f600"):
        assert not rx.search(c), f"must allow {c!r}"


def test_unicode_sqs_message(sqs):
    url = sqs.create_queue(QueueName="unicode-sqs")["QueueUrl"]
    msg = "こんにちは世界 héllo wörld"
    sqs.send_message(QueueUrl=url, MessageBody=msg)
    resp = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1)
    assert resp["Messages"][0]["Body"] == msg


# --- Queue and topic resource policies (in-process, AUTH toggled) ---

ACCT_A = "111111111111"
ACCT_B = "222222222222"
HOME = get_account_id()


def _reset_messaging_state():
    from ministack.core.iam_evaluator import _request_caller_arn
    from ministack.services import iam as iam_svc

    sqs_svc.reset()
    sns_svc.reset()
    s3_svc.reset()
    iam_svc.reset()
    _request_caller_arn.set("")


@pytest.fixture
def auth(monkeypatch):
    """AUTH=true with clean in-process SQS/SNS/S3 state."""
    import ministack.app as app_mod

    monkeypatch.setattr(app_mod, "AUTH", True)
    _reset_messaging_state()
    yield
    _reset_messaging_state()


@pytest.fixture
def noauth(monkeypatch):
    """AUTH=false with clean in-process SQS/SNS/S3 state."""
    import ministack.app as app_mod

    monkeypatch.setattr(app_mod, "AUTH", False)
    _reset_messaging_state()
    yield
    _reset_messaging_state()


def _uniq(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def _as(account, fn, *args, **kwargs):
    """Call an in-process service function as *account* in the test region."""
    with request_scope(account, REGION):
        return fn(*args, **kwargs)


def _resp_detail(resp):
    """``(status, code, message)`` of an in-process SNS/S3 response tuple."""
    status, _headers, body = resp
    text = body.decode("utf-8", errors="replace") if isinstance(body, bytes) else str(body)
    code = re.search(r"<Code>([^<]*)</Code>", text)
    msg = re.search(r"<Message>([^<]*)</Message>", text)
    return (status, code.group(1) if code else "",
            msg.group(1) if msg else "")


def _resp_code(resp):
    """``(status, code)`` of an in-process SNS/S3 response tuple."""
    status, code, _ = _resp_detail(resp)
    return status, code


def _qarn(account, name):
    return f"arn:aws:sqs:{REGION}:{account}:{name}"


def _tarn(account, name):
    return f"arn:aws:sns:{REGION}:{account}:{name}"


def _make_queue(account, name, policy=None):
    url = _as(account, sqs_svc._act_create_queue,
              {"QueueName": name}, "")["QueueUrl"]
    if policy is not None:
        _as(account, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": url,
             "Attributes": {"Policy": json.dumps(policy)}}, url)
    return url


def _queue_bodies(arn):
    q = sqs_svc._queue_by_arn(arn)
    assert q is not None
    return [m["body"] for m in q["messages"]]


def _deny_all(arn, action):
    return {"Version": "2012-10-17", "Statement": [{
        "Sid": "deny", "Effect": "Deny", "Principal": {"AWS": "*"},
        "Action": action, "Resource": arn}]}


def _allow_account(arn, account, action):
    return {"Version": "2012-10-17", "Statement": [{
        "Sid": "x", "Effect": "Allow", "Principal": {"AWS": account},
        "Action": action, "Resource": arn}]}


def _make_topic(account, name):
    assert _resp_code(_as(account, sns_svc._create_topic,
                           {"Name": name})) == (200, "")
    return _tarn(account, name)


def _set_topic_policy(account, arn, policy):
    assert _resp_code(_as(account, sns_svc._set_topic_attributes, {
        "TopicArn": arn, "AttributeName": "Policy",
        "AttributeValue": json.dumps(policy)})) == (200, "")


def _topic_policy(arn):
    topic = sns_svc._topic_by_arn_any_scope(arn)
    assert topic is not None
    return json.loads(topic["attributes"]["Policy"])


def _make_bucket(account, name):
    assert _resp_code(_as(account, s3_svc._create_bucket,
                           name, b"", {})) == (200, "")


def _notif_xml(kind, arn):
    tag = "Queue" if kind == "sqs" else "Topic"
    return (
        "<NotificationConfiguration>"
        f"<{tag}Configuration><{tag}>{arn}</{tag}>"
        "<Event>s3:ObjectCreated:*</Event>"
        f"</{tag}Configuration>"
        "</NotificationConfiguration>"
    ).encode()


def _put_notif(account, bucket, kind, arn, skip=False):
    headers = {"x-amz-skip-destination-validation": "true"} if skip else {}
    return _as(account, s3_svc._put_bucket_notification,
               bucket, _notif_xml(kind, arn), headers)


# ---------------------------------------------------------------------------
# Unit: evaluate_resource_policy Service principals
# ---------------------------------------------------------------------------

def _ctx(action="sqs:SendMessage", resource="arn:aws:sqs:us-east-1:1:q",
         source_arn="", source_account="", principal="arn:aws:iam::1:root"):
    return EvalContext(
        principal_arn=principal,
        principal_type="Service",
        principal_account="1",
        action=action,
        resource_arn=resource,
        region="us-east-1",
        service_context={"aws:sourcearn": source_arn,
                         "aws:sourceaccount": source_account,
                         "aws:sourceowner": source_account},
    )


def _svc_policy():
    return {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"Service": "s3.amazonaws.com"},
            "Action": "sqs:SendMessage",
            "Resource": "arn:aws:sqs:us-east-1:1:q",
            "Condition": {"ArnLike": {"aws:SourceArn": "arn:aws:s3:*:*:bkt"}},
        }],
    }


class TestEvaluateResourcePolicyService:
    def test_service_principal_allows_matching_service(self):
        assert evaluate_resource_policy(
            _svc_policy(), _ctx(source_arn="arn:aws:s3:::bkt"),
            service="s3.amazonaws.com").decision == "Allow"

    def test_service_principal_ignores_other_service(self):
        assert evaluate_resource_policy(
            _svc_policy(), _ctx(source_arn="arn:aws:s3:::bkt"),
            service="sns.amazonaws.com").decision == "ImplicitDeny"

    def test_service_principal_ignored_without_service_arg(self):
        # Legacy callers (Lambda layer policies, S3 bucket policies) keep the
        # old behaviour: Service entries never match.
        assert evaluate_resource_policy(
            _svc_policy(), _ctx(source_arn="arn:aws:s3:::bkt")).decision == "ImplicitDeny"

    def test_wrong_source_arn_denies(self):
        assert evaluate_resource_policy(
            _svc_policy(), _ctx(source_arn="arn:aws:s3:::other"),
            service="s3.amazonaws.com").decision == "ImplicitDeny"

    def test_aws_principal_still_matches(self):
        doc = {"Statement": [{
            "Effect": "Allow", "Principal": {"AWS": "222222222222"},
            "Action": "sqs:SendMessage", "Resource": "*"}]}
        ctx = _ctx(principal="arn:aws:iam::222222222222:root")
        assert evaluate_resource_policy(doc, ctx).decision == "Allow"

    def test_star_principal_matches(self):
        doc = {"Statement": [{
            "Effect": "Allow", "Principal": "*",
            "Action": "sqs:SendMessage", "Resource": "*"}]}
        assert evaluate_resource_policy(doc, _ctx()).decision == "Allow"


# ---------------------------------------------------------------------------
# Cross-account SQS
# ---------------------------------------------------------------------------

class TestCrossAccountSqs:
    def test_send_denied_without_policy(self, auth):
        url = _make_queue(ACCT_A, _uniq("xpol-q"))
        with pytest.raises(sqs_svc._Err) as exc:
            _as(ACCT_B, sqs_svc._act_send_message,
                {"QueueUrl": url, "MessageBody": "no-policy"}, url)
        assert exc.value.code == "AccessDenied"
        assert exc.value.status == 403

    def test_send_allowed_with_policy(self, auth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name, _allow_account(
            _qarn(ACCT_A, name), ACCT_B, "sqs:SendMessage"))
        _as(ACCT_B, sqs_svc._act_send_message,
            {"QueueUrl": url, "MessageBody": "with-policy"}, url)
        assert _queue_bodies(_qarn(ACCT_A, name)) == ["with-policy"]

    def test_send_allowed_via_add_permission(self, auth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name)
        _as(ACCT_A, sqs_svc._act_add_permission,
            {"QueueUrl": url, "Label": "xacct",
             "AWSAccountIds": [ACCT_B], "Actions": ["SendMessage"]}, url)
        _as(ACCT_B, sqs_svc._act_send_message,
            {"QueueUrl": url, "MessageBody": "via-add-permission"}, url)
        assert _queue_bodies(_qarn(ACCT_A, name)) == ["via-add-permission"]

    def test_explicit_deny_blocks_same_account(self, auth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name, _deny_all(
            _qarn(ACCT_A, name), "sqs:SendMessage"))
        with pytest.raises(sqs_svc._Err) as exc:
            _as(ACCT_A, sqs_svc._act_send_message,
                {"QueueUrl": url, "MessageBody": "deny-me"}, url)
        assert exc.value.code == "AccessDenied"

    def test_get_queue_url_with_owner_account(self, auth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name, _allow_account(
            _qarn(ACCT_A, name), ACCT_B, "sqs:GetQueueUrl"))
        found = _as(ACCT_B, sqs_svc._act_get_queue_url,
                    {"QueueName": name,
                     "QueueOwnerAWSAccountId": ACCT_A}, "")["QueueUrl"]
        assert found == url

    def test_get_queue_url_cross_account_denied_without_policy(self, auth):
        name = _uniq("xpol-q")
        _make_queue(ACCT_A, name)
        with pytest.raises(sqs_svc._Err) as exc:
            _as(ACCT_B, sqs_svc._act_get_queue_url,
                {"QueueName": name,
                 "QueueOwnerAWSAccountId": ACCT_A}, "")
        assert (exc.value.code, exc.value.status, exc.value.message) == (
            "QueueDoesNotExist", 400, "The specified queue does not exist or you do not have access to it.")

    def test_get_queue_url_same_account_denied_by_explicit_deny(self, auth):
        name = _uniq("xpol-q")
        _make_queue(ACCT_A, name, _deny_all(
            _qarn(ACCT_A, name), "sqs:GetQueueUrl"))
        with pytest.raises(sqs_svc._Err) as exc:
            _as(ACCT_A, sqs_svc._act_get_queue_url,
                {"QueueName": name}, "")
        assert exc.value.code == "AccessDenied"
        assert exc.value.status == 403

    def test_get_queue_url_same_account_passes_without_policy(self, auth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name)
        assert _as(ACCT_A, sqs_svc._act_get_queue_url,
                   {"QueueName": name}, "") == {"QueueUrl": url}


# ---------------------------------------------------------------------------
# Cross-account SNS (+ AddPermission/RemovePermission)
# ---------------------------------------------------------------------------

class TestCrossAccountSns:
    def test_publish_denied_by_default(self, auth):
        arn = _make_topic(ACCT_A, _uniq("xpol-t"))
        assert _resp_code(_as(ACCT_B, sns_svc._publish, {
            "TopicArn": arn, "Message": "no-grant"})) == (403, "AuthorizationError")

    def test_publish_allowed_with_policy(self, auth):
        name = _uniq("xpol-t")
        arn = _make_topic(ACCT_A, name)
        _set_topic_policy(ACCT_A, arn, _allow_account(
            arn, ACCT_B, "sns:Publish"))
        assert _resp_code(_as(ACCT_B, sns_svc._publish, {
            "TopicArn": arn, "Message": "granted"})) == (200, "")

    def test_explicit_deny_blocks_same_account(self, auth):
        name = _uniq("xpol-t")
        arn = _make_topic(ACCT_A, name)
        _set_topic_policy(ACCT_A, arn, _deny_all(arn, "sns:Publish"))
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": arn, "Message": "deny-me"})) == (403, "AuthorizationError")

    def test_add_permission_grants_cross_account_publish(self, auth):
        arn = _make_topic(ACCT_A, _uniq("xpol-t"))
        assert _resp_code(_as(ACCT_A, sns_svc._add_permission, {
            "TopicArn": arn, "Label": "perm-1",
            "AWSAccountId.member.1": ACCT_B,
            "ActionName.member.1": "Publish"})) == (200, "")
        stmt = next(s for s in _topic_policy(arn)["Statement"]
                    if s.get("Sid") == "perm-1")
        assert ACCT_B in stmt["Principal"]["AWS"]
        assert "sns:Publish" in stmt["Action"]
        assert _resp_code(_as(ACCT_B, sns_svc._publish, {
            "TopicArn": arn,
            "Message": "via-add-permission"})) == (200, "")

    def test_add_permission_rejects_duplicate_label(self, auth):
        arn = _make_topic(ACCT_A, _uniq("xpol-t"))
        params = {"TopicArn": arn, "Label": "dup",
                  "AWSAccountId.member.1": ACCT_B,
                  "ActionName.member.1": "Publish"}
        assert _resp_code(_as(ACCT_A, sns_svc._add_permission, params)) == (200, "")
        assert _resp_code(
            _as(ACCT_A, sns_svc._add_permission, params)) == (
                400, "InvalidParameter")

    def test_cross_account_tag_access_needs_grant(self, auth):
        name = _uniq("xpol-t")
        arn = _make_topic(ACCT_A, name)
        assert _resp_code(_as(ACCT_B, sns_svc._list_tags_for_resource, {
            "ResourceArn": arn})) == (403, "AuthorizationError")
        _set_topic_policy(ACCT_A, arn, _allow_account(
            arn, ACCT_B, ["sns:TagResource", "sns:ListTagsForResource"]))
        assert _resp_code(_as(ACCT_B, sns_svc._tag_resource, {
            "ResourceArn": arn, "Tags.member.1.Key": "k",
            "Tags.member.1.Value": "v"})) == (200, "")
        assert _resp_code(_as(ACCT_B, sns_svc._list_tags_for_resource, {
            "ResourceArn": arn})) == (200, "")
        assert sns_svc._topic_by_arn_any_scope(arn)["tags"] == {"k": "v"}

    def test_remove_permission_drops_statement(self, auth):
        arn = _make_topic(ACCT_A, _uniq("xpol-t"))
        _as(ACCT_A, sns_svc._add_permission, {
            "TopicArn": arn, "Label": "drop",
            "AWSAccountId.member.1": ACCT_B,
            "ActionName.member.1": "Publish"})
        assert _resp_code(_as(ACCT_B, sns_svc._publish, {
            "TopicArn": arn, "Message": "before"})) == (200, "")
        assert _resp_code(_as(ACCT_A, sns_svc._remove_permission, {
            "TopicArn": arn, "Label": "drop"})) == (200, "")
        assert all(s.get("Sid") != "drop"
                   for s in _topic_policy(arn)["Statement"])
        assert _resp_code(_as(ACCT_B, sns_svc._publish, {
            "TopicArn": arn, "Message": "after"})) == (403, "AuthorizationError")


# ---------------------------------------------------------------------------
# S3 notifications gated on the destination policy
# ---------------------------------------------------------------------------

def _bucket_and_queue(tag):
    bucket, qname = _uniq(f"{tag}-bkt"), _uniq(f"{tag}-q")
    _make_bucket(ACCT_A, bucket)
    url = _make_queue(ACCT_A, qname)
    return bucket, url, _qarn(ACCT_A, qname)


def _assert_put_rejected(bucket, kind, arn):
    status, code, msg = _resp_detail(_put_notif(ACCT_A, bucket, kind, arn))
    assert status == 400
    assert code == "InvalidArgument"
    assert "Unable to validate the following destination configurations" in msg


def _bucket_topic_queue(tag):
    bucket = _uniq(f"{tag}-bkt")
    _make_bucket(ACCT_A, bucket)
    topic = _make_topic(ACCT_A, _uniq(f"{tag}-t"))
    qname = _uniq(f"{tag}-q")
    qurl = _make_queue(ACCT_A, qname,
                       sqs_policy_allow_sns(_qarn(ACCT_A, qname), topic))
    assert _resp_code(_as(ACCT_A, sns_svc._subscribe, {
        "TopicArn": topic, "Protocol": "sqs",
        "Endpoint": _qarn(ACCT_A, qname)})) == (200, "")
    return bucket, topic, qurl, _qarn(ACCT_A, qname)


class TestS3NotificationPolicies:
    def test_s3_put_rejected_without_queue_policy(self, auth):
        bucket, _url, arn = _bucket_and_queue("xpol")
        _assert_put_rejected(bucket, "sqs", arn)

    def test_s3_put_rejected_by_unrelated_policy(self, auth):
        bucket, url, arn = _bucket_and_queue("xpol")
        _as(ACCT_A, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": url, "Attributes": {"Policy": json.dumps(
                _allow_account(arn, ACCT_B, "sqs:SendMessage"))}}, url)
        _assert_put_rejected(bucket, "sqs", arn)

    def test_s3_put_rejected_by_wrong_source_arn(self, auth):
        bucket, url, arn = _bucket_and_queue("xpol")
        _as(ACCT_A, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": url, "Attributes": {"Policy": json.dumps(
                sqs_policy_allow_s3(arn, "no-such-bucket", ACCT_A))}}, url)
        _assert_put_rejected(bucket, "sqs", arn)

    def test_s3_to_sqs_delivered_with_policy(self, auth):
        bucket, url, arn = _bucket_and_queue("xpol")
        _as(ACCT_A, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": url, "Attributes": {"Policy": json.dumps(
                sqs_policy_allow_s3(arn, bucket, ACCT_A))}}, url)
        assert _resp_code(_put_notif(ACCT_A, bucket, "sqs", arn)) == (200, "")
        bodies = _queue_bodies(arn)
        assert len(bodies) == 1
        assert "s3:TestEvent" in bodies[0]

    def test_s3_skip_validation_stores_but_delivery_blocked(self, auth):
        bucket, _url, arn = _bucket_and_queue("xpol")
        assert _resp_code(
            _put_notif(ACCT_A, bucket, "sqs", arn, skip=True)) == (200, "")
        assert _queue_bodies(arn) == []
        _as(ACCT_A, s3_svc._deliver_event_to_sqs,
            arn, {"Records": []}, REGION, bucket_name=bucket)
        assert _queue_bodies(arn) == []

    def test_s3_to_sns_default_policy_delivers(self, auth):
        bucket, topic, _qurl, qarn = _bucket_topic_queue("xpol")
        assert _resp_code(_put_notif(ACCT_A, bucket, "sns", topic)) == (200, "")
        bodies = _queue_bodies(qarn)
        assert len(bodies) == 1
        assert "s3:TestEvent" in bodies[0]

    def test_s3_put_rejected_by_topic_policy_without_s3(self, auth):
        bucket, topic, _qurl, _qarn = _bucket_topic_queue("xpol")
        _set_topic_policy(ACCT_A, topic, _allow_account(
            topic, ACCT_A, "sns:Publish"))
        _assert_put_rejected(bucket, "sns", topic)

    def test_s3_to_sns_skip_validation_delivery_blocked(self, auth):
        bucket, topic, _qurl, qarn = _bucket_topic_queue("xpol")
        _set_topic_policy(ACCT_A, topic, _allow_account(
            topic, ACCT_A, "sns:Publish"))
        assert _resp_code(
            _put_notif(ACCT_A, bucket, "sns", topic, skip=True)) == (200, "")
        _as(ACCT_A, s3_svc._deliver_event_to_sns,
            topic, {"Records": []}, REGION, bucket_name=bucket)
        assert _queue_bodies(qarn) == []

    def test_s3_to_cross_account_sns_topic_delivered_with_policy(self, auth):
        bucket = _uniq("xpol-xbkt")
        _make_bucket(ACCT_A, bucket)
        topic = _make_topic(ACCT_B, _uniq("xpol-xt"))
        _set_topic_policy(ACCT_B, topic, {
            "Version": "2012-10-17", "Statement": [{
                "Sid": "s3-xacct", "Effect": "Allow",
                "Principal": {"Service": "s3.amazonaws.com"},
                "Action": "sns:Publish", "Resource": topic,
                "Condition": {
                    "ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{bucket}"},
                    "StringEquals": {"aws:SourceAccount": ACCT_A}}}]})
        qname = _uniq("xpol-xq")
        _make_queue(ACCT_B, qname, sqs_policy_allow_sns(
            _qarn(ACCT_B, qname), topic))
        assert _resp_code(_as(ACCT_B, sns_svc._subscribe, {
            "TopicArn": topic, "Protocol": "sqs",
            "Endpoint": _qarn(ACCT_B, qname)})) == (200, "")
        # The topic lives in another account, but its policy allows this
        # bucket's deliveries, so the PUT validates instead of failing.
        assert _resp_code(_put_notif(ACCT_A, bucket, "sns", topic)) == (200, "")
        bodies = _queue_bodies(_qarn(ACCT_B, qname))
        assert len(bodies) == 1
        assert "s3:TestEvent" in bodies[0]

    def test_s3_to_cross_account_sqs_queue_delivered_with_policy(self, auth):
        bucket = _uniq("xpol-xbkt")
        _make_bucket(ACCT_A, bucket)
        qname = _uniq("xpol-xq")
        _make_queue(ACCT_B, qname, sqs_policy_allow_s3(
            _qarn(ACCT_B, qname), bucket, ACCT_A))
        assert _resp_code(
            _put_notif(ACCT_A, bucket, "sqs", _qarn(ACCT_B, qname))) == (200, "")
        bodies = _queue_bodies(_qarn(ACCT_B, qname))
        assert len(bodies) == 1
        assert "s3:TestEvent" in bodies[0]

    def test_s3_to_cross_account_topic_rejected_without_policy(self, auth):
        bucket = _uniq("xpol-xbkt")
        _make_bucket(ACCT_A, bucket)
        topic = _make_topic(ACCT_B, _uniq("xpol-xt"))
        _assert_put_rejected(bucket, "sns", topic)


# ---------------------------------------------------------------------------
# SNS→SQS fanout gated on the queue policy
# ---------------------------------------------------------------------------

def _topic_and_queue(tag):
    topic = _make_topic(ACCT_A, _uniq(f"{tag}-t"))
    qname = _uniq(f"{tag}-q")
    qurl = _make_queue(ACCT_A, qname)
    assert _resp_code(_as(ACCT_A, sns_svc._subscribe, {
        "TopicArn": topic, "Protocol": "sqs",
        "Endpoint": _qarn(ACCT_A, qname)})) == (200, "")
    return topic, qurl, _qarn(ACCT_A, qname)


class TestSnsFanoutPolicies:
    def test_fanout_blocked_without_policy(self, auth):
        topic, _qurl, qarn = _topic_and_queue("xpol-fan")
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": topic, "Message": "no-policy"})) == (200, "")
        assert _queue_bodies(qarn) == []

    def test_fanout_blocked_by_wrong_source_arn(self, auth):
        topic, qurl, qarn = _topic_and_queue("xpol-fan")
        _as(ACCT_A, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": qurl, "Attributes": {"Policy": json.dumps(
                sqs_policy_allow_sns(
                    qarn, f"arn:aws:sns:{REGION}:{ACCT_A}:wrong-topic"))}},
            qurl)
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": topic, "Message": "wrong-source"})) == (200, "")
        assert _queue_bodies(qarn) == []

    def test_fanout_delivered_with_policy(self, auth):
        topic, qurl, qarn = _topic_and_queue("xpol-fan")
        _as(ACCT_A, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": qurl, "Attributes": {"Policy": json.dumps(
                sqs_policy_allow_sns(qarn, topic))}}, qurl)
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": topic, "Message": "with-policy"})) == (200, "")
        bodies = _queue_bodies(qarn)
        assert len(bodies) == 1
        assert "with-policy" in bodies[0]

    def test_cross_account_fanout_needs_queue_policy(self, auth):
        topic = _make_topic(ACCT_A, _uniq("xpol-xfan"))
        _set_topic_policy(ACCT_A, topic, _allow_account(
            topic, ACCT_B, "sns:Subscribe"))
        qname = _uniq("xpol-xfanq")
        qurl = _make_queue(ACCT_B, qname)
        assert _resp_code(_as(ACCT_B, sns_svc._subscribe, {
            "TopicArn": topic, "Protocol": "sqs",
            "Endpoint": _qarn(ACCT_B, qname)})) == (200, "")
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": topic, "Message": "no-queue-policy"})) == (200, "")
        assert _queue_bodies(_qarn(ACCT_B, qname)) == []

        _as(ACCT_B, sqs_svc._act_set_queue_attributes,
            {"QueueUrl": qurl, "Attributes": {"Policy": json.dumps(
                sqs_policy_allow_sns(_qarn(ACCT_B, qname), topic))}}, qurl)
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": topic, "Message": "with-queue-policy"})) == (200, "")
        bodies = _queue_bodies(_qarn(ACCT_B, qname))
        assert len(bodies) == 1
        assert "with-queue-policy" in bodies[0]

    def test_cross_account_subscribe_denied_without_policy(self, auth):
        topic = _make_topic(ACCT_A, _uniq("xpol-xfan"))
        assert _resp_code(_as(ACCT_B, sns_svc._subscribe, {
            "TopicArn": topic, "Protocol": "email",
            "Endpoint": "x@example.com"})) == (403, "AuthorizationError")


# ---------------------------------------------------------------------------
# Identity policy and resource policy together, through the router
# ---------------------------------------------------------------------------

def _routed_send(key, url, body="m"):
    return routed_request(key, "sqs", "POST", "/", json.dumps({"QueueUrl": url, "MessageBody": body}).encode(), {
        "content-type": "application/x-amz-json-1.0", "x-amz-target": "AmazonSQS.SendMessage"})


def _routed_publish(key, arn):
    from urllib.parse import urlencode

    return routed_request(key, "sns", "POST", "/", urlencode({
        "Action": "Publish", "TopicArn": arn, "Message": "m"}).encode(),
        {"content-type": "application/x-www-form-urlencoded"})


def _grant(effect, principal, action, resource):
    return {"Version": "2012-10-17", "Statement": [{
        "Effect": effect, "Principal": {"AWS": principal}, "Action": action, "Resource": resource}]}


_ALLOW_MESSAGING = {"Version": "2012-10-17", "Statement": [{
    "Effect": "Allow", "Action": ["sqs:*", "sns:*"], "Resource": "*"}]}


class TestIdentityAndResourcePolicy:
    """Same-account cases run in the default account, where IAM users live."""

    def test_queue_policy_naming_the_user_allows_without_identity_policy(self, auth):
        key, user = inprocess_iam_user()
        name = _uniq("rp-q")
        url = _make_queue(HOME, name, _grant("Allow", user, "sqs:SendMessage", _qarn(HOME, name)))
        assert _routed_send(key, url, "granted")[0] == 200
        assert _queue_bodies(_qarn(HOME, name)) == ["granted"]

    def test_queue_policy_naming_the_account_needs_an_identity_policy(self, auth):
        key, _user = inprocess_iam_user()
        name = _uniq("rp-q")
        url = _make_queue(HOME, name, _grant("Allow", f"arn:aws:iam::{HOME}:root",
                                             "sqs:SendMessage", _qarn(HOME, name)))
        status, headers, _body = _routed_send(key, url)
        assert status == 403
        assert headers["x-amzn-query-error"] == "AccessDenied;Sender"
        key, _user = inprocess_iam_user(_ALLOW_MESSAGING)
        assert _routed_send(key, url)[0] == 200

    def test_queue_policy_deny_beats_an_identity_allow(self, auth):
        key, user = inprocess_iam_user(_ALLOW_MESSAGING)
        name = _uniq("rp-q")
        url = _make_queue(HOME, name, _grant("Deny", user, "sqs:SendMessage", _qarn(HOME, name)))
        status, headers, body = _routed_send(key, url)
        assert status == 403
        assert headers["x-amzn-query-error"] == "AccessDenied;Sender"
        assert json.loads(body)["message"] == (
            f"User: {user} is not authorized to perform: sqs:sendmessage on resource: {_qarn(HOME, name)} "
            "with an explicit deny in a resource-based policy")
        assert _queue_bodies(_qarn(HOME, name)) == []

    def test_topic_policy_naming_the_user_allows_without_identity_policy(self, auth):
        key, user = inprocess_iam_user()
        arn = _make_topic(HOME, _uniq("rp-t"))
        _set_topic_policy(HOME, arn, _grant("Allow", user, "sns:Publish", arn))
        assert _resp_code(_routed_publish(key, arn)) == (200, "")

    def test_topic_policy_naming_the_account_needs_an_identity_policy(self, auth):
        key, _user = inprocess_iam_user()
        arn = _make_topic(HOME, _uniq("rp-t"))
        _set_topic_policy(HOME, arn, _grant("Allow", HOME, "sns:Publish", arn))
        assert _resp_code(_routed_publish(key, arn)) == (403, "AuthorizationError")
        key, _user = inprocess_iam_user(_ALLOW_MESSAGING)
        assert _resp_code(_routed_publish(key, arn)) == (200, "")

    def test_topic_policy_deny_beats_an_identity_allow(self, auth):
        key, user = inprocess_iam_user(_ALLOW_MESSAGING)
        arn = _make_topic(HOME, _uniq("rp-t"))
        _set_topic_policy(HOME, arn, _grant("Deny", user, "sns:Publish", arn))
        assert _resp_detail(_routed_publish(key, arn)) == (403, "AuthorizationError", (
            f"User: {user} is not authorized to perform: SNS:Publish on resource: {arn} "
            "with an explicit deny in a resource-based policy"))

    def test_default_topic_policy_grants_nothing_to_a_user(self, auth):
        key, _user = inprocess_iam_user()
        arn = _make_topic(HOME, _uniq("rp-t"))
        assert _resp_code(_routed_publish(key, arn)) == (403, "AuthorizationError")

    def test_cross_account_needs_both_policies(self, auth):
        name = _uniq("rp-q")
        key, user = inprocess_iam_user()
        url = _make_queue(ACCT_A, name, _grant("Allow", user, "sqs:SendMessage", _qarn(ACCT_A, name)))
        assert _routed_send(key, url)[0] == 403
        key, user = inprocess_iam_user(_ALLOW_MESSAGING)
        _as(ACCT_A, sqs_svc._act_set_queue_attributes, {"QueueUrl": url, "Attributes": {
            "Policy": json.dumps(_grant("Allow", user, "sqs:SendMessage", _qarn(ACCT_A, name)))}}, url)
        assert _routed_send(key, url)[0] == 200

    def test_cross_account_ignores_a_same_named_queue_of_the_caller(self, auth):
        name = _uniq("rp-q")
        key, user = inprocess_iam_user()
        home = _make_queue(HOME, name, _grant("Allow", user, "sqs:SendMessage", _qarn(HOME, name)))
        url = _make_queue(ACCT_A, name, _grant("Allow", user, "sqs:SendMessage", _qarn(ACCT_A, name)))
        assert _routed_send(key, url)[0] == 403
        key, user = inprocess_iam_user(_ALLOW_MESSAGING)
        _as(HOME, sqs_svc._act_set_queue_attributes, {"QueueUrl": home, "Attributes": {
            "Policy": json.dumps(_grant("Deny", user, "sqs:SendMessage", _qarn(HOME, name)))}}, home)
        _as(ACCT_A, sqs_svc._act_set_queue_attributes, {"QueueUrl": url, "Attributes": {
            "Policy": json.dumps(_grant("Allow", user, "sqs:SendMessage", _qarn(ACCT_A, name)))}}, url)
        assert _routed_send(key, url, "foreign")[0] == 200
        assert _queue_bodies(_qarn(ACCT_A, name)) == ["foreign"]


# ---------------------------------------------------------------------------
# AUTH=false stays permissive
# ---------------------------------------------------------------------------

class TestAuthDisabledIsPermissive:
    def test_cross_account_send_passes_without_policy(self, noauth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name)
        _as(ACCT_B, sqs_svc._act_send_message,
            {"QueueUrl": url, "MessageBody": "open"}, url)
        assert _queue_bodies(_qarn(ACCT_A, name)) == ["open"]

    def test_cross_account_publish_passes_without_policy(self, noauth):
        arn = _make_topic(ACCT_A, _uniq("xpol-t"))
        assert _resp_code(_as(ACCT_B, sns_svc._publish, {
            "TopicArn": arn, "Message": "open"})) == (200, "")

    def test_explicit_deny_ignored(self, noauth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name, _deny_all(
            _qarn(ACCT_A, name), "sqs:SendMessage"))
        _as(ACCT_A, sqs_svc._act_send_message,
            {"QueueUrl": url, "MessageBody": "deny-ignored"}, url)
        assert _queue_bodies(_qarn(ACCT_A, name)) == ["deny-ignored"]

    def test_get_queue_url_ignores_deny(self, noauth):
        name = _uniq("xpol-q")
        url = _make_queue(ACCT_A, name, _deny_all(
            _qarn(ACCT_A, name), "sqs:GetQueueUrl"))
        assert _as(ACCT_A, sqs_svc._act_get_queue_url,
                   {"QueueName": name}, "") == {"QueueUrl": url}

    def test_s3_put_and_delivery_without_policy(self, noauth):
        bucket, _url, arn = _bucket_and_queue("xpol")
        assert _resp_code(_put_notif(ACCT_A, bucket, "sqs", arn)) == (200, "")
        bodies = _queue_bodies(arn)
        assert len(bodies) == 1
        assert "s3:TestEvent" in bodies[0]

    def test_fanout_without_policy(self, noauth):
        topic, _qurl, qarn = _topic_and_queue("xpol-fan")
        assert _resp_code(_as(ACCT_A, sns_svc._publish, {
            "TopicArn": topic, "Message": "open"})) == (200, "")
        assert len(_queue_bodies(qarn)) == 1


def test_queue_url_scheme_https_when_tls(monkeypatch):
    """With USE_SSL=1 the gateway serves TLS, so QueueUrl must be https —
    the AWS SDK v3 uses the QueueUrl itself as the request endpoint
    (useQueueUrlAsEndpoint defaults true), so an http:// QueueUrl would
    leave the TLS-only gateway."""
    monkeypatch.setenv("USE_SSL", "1")
    name = _uniq("tls-scheme")
    created = _as(ACCT_A, sqs_svc._act_create_queue, {"QueueName": name}, "")["QueueUrl"]
    assert created.startswith("https://"), created

    looked_up = _as(ACCT_A, sqs_svc._act_get_queue_url, {"QueueName": name}, "")["QueueUrl"]
    assert looked_up.startswith("https://"), looked_up

    # A request using the returned https URL resolves the same queue.
    q = _as(ACCT_A, sqs_svc._get_q, created)
    assert q["name"] == name


def test_cfn_sqs_queue_url_scheme_https_when_tls(monkeypatch):
    """The AWS::SQS::Queue provisioner builds the same QueueUrl as CreateQueue."""
    from ministack.services.cloudformation import provisioners

    monkeypatch.setenv("USE_SSL", "1")
    name = _uniq("cfn-tls-scheme")
    url, _attrs = provisioners._sqs_create("Queue", {"QueueName": name}, "stack")
    assert url.startswith("https://"), url


def test_queue_url_scheme_http_without_tls(monkeypatch):
    """Without TLS the QueueUrl keeps http (existing behaviour)."""
    monkeypatch.delenv("USE_SSL", raising=False)
    name = _uniq("plain-scheme")
    created = _as(ACCT_A, sqs_svc._act_create_queue, {"QueueName": name}, "")["QueueUrl"]
    assert created.startswith("http://"), created


def test_sqs_fifo_queue_delay_and_per_message_delay(sqs):
    name = f"delay-{_uuid_mod.uuid4().hex[:8]}"
    fifo = sqs.create_queue(QueueName=f"{name}.fifo", Attributes={
        "FifoQueue": "true", "ContentBasedDeduplication": "true", "DelaySeconds": "2"})["QueueUrl"]
    std = sqs.create_queue(QueueName=name, Attributes={"DelaySeconds": "2"})["QueueUrl"]
    try:
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=fifo, MessageBody="n", MessageGroupId="g", DelaySeconds=1)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == (
            "Value 1 for parameter DelaySeconds is invalid. "
            "Reason: The request include parameter that is not valid for this queue type.")
        sqs.send_message(QueueUrl=fifo, MessageBody="m", MessageGroupId="g", DelaySeconds=0)
        sqs.send_message(QueueUrl=std, MessageBody="now", DelaySeconds=0)
        assert "Messages" not in sqs.receive_message(QueueUrl=fifo)
        assert [m["Body"] for m in sqs.receive_message(QueueUrl=std)["Messages"]] == ["now"]
        time.sleep(2.2)
        assert [m["Body"] for m in sqs.receive_message(QueueUrl=fifo)["Messages"]] == ["m"]
    finally:
        sqs.delete_queue(QueueUrl=fifo)
        sqs.delete_queue(QueueUrl=std)


@pytest.mark.parametrize("value", [0, 11])
def test_sqs_receive_max_number_of_messages_out_of_range(sqs, value):
    url = sqs.create_queue(QueueName=f"maxn-{_uuid_mod.uuid4().hex[:8]}")["QueueUrl"]
    try:
        with pytest.raises(ClientError) as exc:
            sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=value)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValue"
        assert exc.value.response["Error"]["Message"] == (
            f"Value {value} for parameter MaxNumberOfMessages is invalid. "
            "Reason: Must be between 1 and 10, if provided.")
    finally:
        sqs.delete_queue(QueueUrl=url)


class _SqsClock:
    def __init__(self, start):
        self.now = start

    def time(self):
        return self.now


def _sqs_inproc(monkeypatch):
    import asyncio
    import time as _time

    from ministack.core.responses import set_request_account_id, set_request_region
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    clock = _SqsClock(_time.time())
    monkeypatch.setattr(sqs_svc.time, "time", clock.time)

    def create(name, **attrs):
        return sqs_svc._act_create_queue(
            {"QueueName": name, "Attributes": {k: str(v) for k, v in attrs.items()}}, "")["QueueUrl"]

    def counts(url):
        a = sqs_svc._act_get_queue_attributes({"QueueUrl": url, "AttributeNames": ["All"]}, url)["Attributes"]
        return int(a["ApproximateNumberOfMessages"]), int(a["ApproximateNumberOfMessagesNotVisible"])

    def receive(url, **kw):
        return asyncio.run(sqs_svc._act_receive_message({"QueueUrl": url, "WaitTimeSeconds": 0, **kw}, url))

    return clock, create, counts, receive


def test_sqs_retention_expires_messages(monkeypatch):
    clock, create, counts, receive = _sqs_inproc(monkeypatch)
    url = create(f"ret-{_uuid_mod.uuid4().hex[:8]}", MessageRetentionPeriod=60, VisibilityTimeout=120)
    sqs_svc._act_send_message({"QueueUrl": url, "MessageBody": "a"}, url)
    sqs_svc._act_send_message({"QueueUrl": url, "MessageBody": "b"}, url)
    receive(url, MaxNumberOfMessages=1)          # one message in flight
    clock.now += 59
    assert counts(url) == (1, 1)
    clock.now += 1
    assert counts(url) == (0, 0)
    # Lowering the period expires messages already in the queue.
    sqs_svc._act_send_message({"QueueUrl": url, "MessageBody": "c"}, url)
    sqs_svc._act_set_queue_attributes({"QueueUrl": url, "Attributes": {"MessageRetentionPeriod": "120"}}, url)
    clock.now += 70
    assert counts(url) == (1, 0)
    sqs_svc._act_set_queue_attributes({"QueueUrl": url, "Attributes": {"MessageRetentionPeriod": "60"}}, url)
    assert counts(url) == (0, 0)


@pytest.mark.parametrize("fifo", [False, True])
def test_sqs_dlq_move_enqueue_time_and_source_arn(monkeypatch, fifo):
    clock, create, counts, receive = _sqs_inproc(monkeypatch)
    sfx = ".fifo" if fifo else ""
    extra = {"FifoQueue": "true", "ContentBasedDeduplication": "true"} if fifo else {}
    dlq = create(f"dlq-{_uuid_mod.uuid4().hex[:8]}{sfx}", MessageRetentionPeriod=120, **extra)
    dlq_arn = sqs_svc._act_get_queue_attributes({"QueueUrl": dlq, "AttributeNames": ["QueueArn"]}, dlq)["Attributes"]["QueueArn"]
    src = create(f"src-{_uuid_mod.uuid4().hex[:8]}{sfx}", VisibilityTimeout=30, **extra,
                 RedrivePolicy=json.dumps({"maxReceiveCount": 1, "deadLetterTargetArn": dlq_arn}))
    src_arn = sqs_svc._act_get_queue_attributes({"QueueUrl": src, "AttributeNames": ["QueueArn"]}, src)["Attributes"]["QueueArn"]
    send = {"QueueUrl": src, "MessageBody": "x"}
    if fifo:
        send["MessageGroupId"] = "g"
    sent = sqs_svc._act_send_message(send, src)
    sent_at = clock.now
    receive(src)                                  # receive count 1
    clock.now += 31                               # visibility timeout over
    assert receive(src).get("Messages", []) == []  # the sweep moves it to the DLQ
    got = receive(dlq, AttributeNames=["All"])["Messages"][0]
    assert got["MessageId"] == sent["MessageId"]
    assert got["Attributes"]["DeadLetterQueueSourceArn"] == src_arn
    clock.now = sent_at + 120                     # 120 s after the original send
    remaining = sum(counts(dlq))
    # Standard keeps the original enqueue time (expired); FIFO reset it on the move (still there).
    assert remaining == (1 if fifo else 0)


@pytest.fixture
def queue(monkeypatch):
    monkeypatch.setattr(sqs_svc, "_queues", AccountRegionScopedDict())
    monkeypatch.setattr(sqs_svc, "_queue_name_to_url", AccountRegionScopedDict())
    url = sqs_svc._act_create_queue({"QueueName": "policy-removal"}, "")["QueueUrl"]
    dlq = sqs_svc._act_create_queue({"QueueName": "policy-removal-dlq"}, "")["QueueUrl"]
    arn = sqs_svc._act_get_queue_attributes({"QueueUrl": dlq}, "")["Attributes"]["QueueArn"]
    policies = {
        "Policy": json.dumps({"Version": "2012-10-17", "Statement": []}),
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": "3"}),
        "RedriveAllowPolicy": json.dumps({"redrivePermission": "denyAll"}),
    }
    sqs_svc._act_set_queue_attributes({"QueueUrl": url, "Attributes": policies}, "")
    return url, policies


def _request(protocol, action, url, attributes=None, names=None):
    if protocol == "json":
        data = {"QueueUrl": url}
        if attributes is not None:
            data["Attributes"] = attributes
        if names is not None:
            data["AttributeNames"] = names
        headers = {"x-amz-target": f"AmazonSQS.{action}"}
        body = json.dumps(data).encode()
    else:
        data = {"Action": action, "QueueUrl": url}
        for i, (key, value) in enumerate((attributes or {}).items(), 1):
            data[f"Attribute.{i}.Name"] = key
            data[f"Attribute.{i}.Value"] = value
        for i, name in enumerate(names or [], 1):
            data[f"AttributeName.{i}"] = name
        headers = {"content-type": "application/x-www-form-urlencoded"}
        body = urlencode(data).encode()
    return asyncio.run(sqs_svc.handle_request("POST", "/", headers, body, {}))


def _read(protocol, url, names):
    status, _, body = _request(protocol, "GetQueueAttributes", url, names=names)
    assert status == 200
    if protocol == "json":
        return json.loads(body)["Attributes"]
    ns = "{http://queue.amazonaws.com/doc/2012-11-05/}"
    return {entry.findtext(f"{ns}Name"): entry.findtext(f"{ns}Value")
            for entry in ET.fromstring(body).iter(f"{ns}Attribute")}


@pytest.mark.parametrize("protocol", ["json", "query"])
@pytest.mark.parametrize("attribute", ["Policy", "RedrivePolicy", "RedriveAllowPolicy"])
def test_empty_policy_removes_attribute_from_all_and_specific_reads(queue, protocol, attribute):
    url, policies = queue
    assert _read(protocol, url, [attribute]) == {attribute: policies[attribute]}
    for _ in range(2):
        status, _, body = _request(protocol, "SetQueueAttributes", url, {attribute: ""})
        assert status == 200, body
        assert _read(protocol, url, [attribute]) == {}
        remaining = _read(protocol, url, ["All"])
        assert attribute not in remaining
        for other in policies.keys() - {attribute}:
            assert remaining[other] == policies[other]
        assert remaining["VisibilityTimeout"] == "30"


@pytest.mark.parametrize("invalid", [{"RedrivePolicy": "not-json"},
                                   {"RedrivePolicy": '"double-encoded"'},
                                   {"VisibilityTimeout": "-1"}])
def test_invalid_update_preserves_all_attributes(queue, invalid):
    url, _ = queue
    before = copy.deepcopy(sqs_svc._queues[url])
    status, _, body = _request("json", "SetQueueAttributes", url, {"Policy": "", **invalid})
    assert status == 400
    assert json.loads(body)["__type"] == "com.amazonaws.sqs#InvalidAttributeValue"
    assert sqs_svc._queues[url] == before


def test_removed_policies_remain_absent_after_persistence_round_trip(queue):
    url, policies = queue
    assert _request("json", "SetQueueAttributes", url, dict.fromkeys(policies, ""))[0] == 200
    state = sqs_svc.get_state()
    sqs_svc._queues.clear()
    sqs_svc._queue_name_to_url.clear()
    sqs_svc.load_persisted_state(state)
    assert policies.keys().isdisjoint(_read("json", url, ["All"]))
    assert _read("json", url, ["QueueArn"])["QueueArn"].endswith(":policy-removal")


@pytest.mark.auth_contract
def test_sqs_get_queue_url_of_another_account_contract(auth_enabled):
    """GetQueueUrl with QueueOwnerAWSAccountId is checked on the owner's queue ARN; a refused or unknown
    cross-account lookup answers NonExistentQueue (AWS capture, #2689)."""
    if not auth_enabled:
        pytest.skip("needs AUTH=true")
    import json as _json
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(svc, key, secret="test"):
        return boto3.client(svc, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key=secret)

    owner, other = "111122223333", "444455556666"
    suffix = _uuid_mod.uuid4().hex[:8]
    granted, bare = f"xacct-granted-{suffix}", f"xacct-bare-{suffix}"
    iam_b = client("iam", other)

    def user(name, actions, queue):
        iam_b.create_user(UserName=name)
        iam_b.put_user_policy(UserName=name, PolicyName="sqs", PolicyDocument=_json.dumps({
            "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": actions,
                                                    "Resource": f"arn:aws:sqs:us-east-1:{owner}:*"}]}))
        key = iam_b.create_access_key(UserName=name)["AccessKey"]
        return client("sqs", key["AccessKeyId"], key["SecretAccessKey"]), f"arn:aws:iam::{other}:user/{name}"

    sqs_b, user_arn = user(f"xacct-user-{suffix}", ["sqs:GetQueueUrl", "sqs:SendMessage"], granted)
    noget_b, noget_arn = user(f"xacct-noget-{suffix}", ["sqs:SendMessage"], granted)
    sqs_a = client("sqs", owner)
    url = sqs_a.create_queue(QueueName=granted)["QueueUrl"]
    sqs_a.create_queue(QueueName=bare)
    sqs_a.set_queue_attributes(QueueUrl=url, Attributes={"Policy": _json.dumps({
        "Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"AWS": [user_arn, noget_arn]},
            "Action": ["sqs:GetQueueUrl", "sqs:SendMessage"],
            "Resource": f"arn:aws:sqs:us-east-1:{owner}:{granted}"}]})})

    assert sqs_b.get_queue_url(QueueName=granted, QueueOwnerAWSAccountId=owner)["QueueUrl"] == url
    for caller, name in ((sqs_b, bare), (sqs_b, f"xacct-missing-{suffix}"), (noget_b, granted)):
        with pytest.raises(ClientError) as exc:
            caller.get_queue_url(QueueName=name, QueueOwnerAWSAccountId=owner)
        error = exc.value.response
        assert (error["ResponseMetadata"]["HTTPStatusCode"], error["Error"]["Code"], error["Error"]["Message"]) == (
            400, "AWS.SimpleQueueService.NonExistentQueue",
            "The specified queue does not exist or you do not have access to it.")


def test_sqs_sender_id_is_the_user_or_role_session(sqs):
    """SenderId is the sender's user ID, or role ID and session name (AWS capture, #2693)."""
    import json as _json
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(svc, key, secret="test", token=None):
        return boto3.client(svc, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key=secret, aws_session_token=token)

    suffix = _uuid_mod.uuid4().hex[:8]
    iam = client("iam", "test")
    allow = _json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "sqs:*", "Resource": "*"}]})
    user = iam.create_user(UserName=f"sender-user-{suffix}")["User"]
    iam.put_user_policy(UserName=user["UserName"], PolicyName="sqs", PolicyDocument=allow)
    key = iam.create_access_key(UserName=user["UserName"])["AccessKey"]
    role = iam.create_role(RoleName=f"sender-role-{suffix}", AssumeRolePolicyDocument=_json.dumps({
        "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::000000000000:root"},
                                                "Action": "sts:AssumeRole"}]}))["Role"]
    iam.put_role_policy(RoleName=role["RoleName"], PolicyName="sqs", PolicyDocument=allow)
    creds = client("sts", "test").assume_role(RoleArn=role["Arn"], RoleSessionName="my-session")["Credentials"]
    url = sqs.create_queue(QueueName=f"sender-{suffix}")["QueueUrl"]
    client("sqs", key["AccessKeyId"], key["SecretAccessKey"]).send_message(QueueUrl=url, MessageBody="from-user")
    client("sqs", creds["AccessKeyId"], creds["SecretAccessKey"], creds["SessionToken"]).send_message_batch(
        QueueUrl=url, Entries=[{"Id": "1", "MessageBody": "from-role-session"}])
    seen = {}
    for _ in range(3):
        for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10,
                                     MessageSystemAttributeNames=["SenderId"]).get("Messages", []):
            seen[m["Body"]] = m["Attributes"]["SenderId"]
    assert seen == {"from-user": user["UserId"], "from-role-session": f"{role['RoleId']}:my-session"}


# ── Message move tasks (dead-letter queue redrive) ─────────

def _redrive_queues(sqs, fifo=False):
    """A DLQ, a queue that dead-letters into it after one receive, and an unrelated queue: (url, arn) each."""
    tag, sfx = _uuid_mod.uuid4().hex[:8], ".fifo" if fifo else ""
    base = {"FifoQueue": "true", "ContentBasedDeduplication": "true"} if fifo else {}

    def make(name, **extra):
        url = sqs.create_queue(QueueName=f"mv-{name}-{tag}{sfx}", Attributes={**base, **extra})["QueueUrl"]
        return url, sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    dlq = make("dlq")
    src = make("src", RedrivePolicy=json.dumps({"deadLetterTargetArn": dlq[1], "maxReceiveCount": "1"}))
    return dlq, src, make("other")


def _send_to_dlq(sqs, src_url, bodies, **kw):
    for body in bodies:
        sqs.send_message(QueueUrl=src_url, MessageBody=body, **kw)
    for _ in range(2):
        sqs.receive_message(QueueUrl=src_url, MaxNumberOfMessages=10, VisibilityTimeout=0)


def _depth(sqs, url):
    return int(sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])
               ["Attributes"]["ApproximateNumberOfMessages"])


def test_sqs_move_task_redrives_back_to_the_source(sqs):
    (dlq_url, dlq), (src_url, _src), _ = _redrive_queues(sqs)
    sqs.send_message(QueueUrl=src_url, MessageBody="a",
                     MessageAttributes={"k": {"DataType": "String", "StringValue": "v"}})
    _send_to_dlq(sqs, src_url, ["b"])
    dead = sqs.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=10, VisibilityTimeout=0)["Messages"]
    handle = sqs.start_message_move_task(SourceArn=dlq)["TaskHandle"]
    assert json.loads(base64.b64decode(handle))["sourceArn"] == dlq
    [task] = sqs.list_message_move_tasks(SourceArn=dlq)["Results"]
    assert task == {"Status": "COMPLETED", "SourceArn": dlq, "ApproximateNumberOfMessagesMoved": 2,
                    "ApproximateNumberOfMessagesToMove": 2, "StartedTimestamp": task["StartedTimestamp"]}
    moved = sqs.receive_message(QueueUrl=src_url, MaxNumberOfMessages=10, AttributeNames=["All"],
                                MessageAttributeNames=["All"])["Messages"]
    assert sorted(m["Body"] for m in moved) == ["a", "b"] and _depth(sqs, dlq_url) == 0
    assert not {m["MessageId"] for m in moved} & {m["MessageId"] for m in dead}
    for m in moved:
        assert m["Attributes"]["ApproximateReceiveCount"] == "1"
        assert "DeadLetterQueueSourceArn" not in m["Attributes"]
    assert next(m for m in moved if m["Body"] == "a")["MessageAttributes"] == {
        "k": {"StringValue": "v", "DataType": "String"}}


def test_sqs_move_task_to_a_destination_and_fifo(sqs):
    (dlq_url, dlq), _, (other_url, other) = _redrive_queues(sqs)
    for i in range(3):
        sqs.send_message(QueueUrl=dlq_url, MessageBody=f"m{i}")
    sqs.start_message_move_task(SourceArn=dlq, DestinationArn=other)
    [task] = sqs.list_message_move_tasks(SourceArn=dlq, MaxResults=10)["Results"]
    assert (task["Status"], task["DestinationArn"], task["ApproximateNumberOfMessagesMoved"]) == ("COMPLETED", other, 3)
    assert (_depth(sqs, dlq_url), _depth(sqs, other_url)) == (0, 3)

    (fdlq_url, fdlq), (fsrc_url, _), _ = _redrive_queues(sqs, fifo=True)
    _send_to_dlq(sqs, fsrc_url, ["f"], MessageGroupId="g", MessageDeduplicationId="d")
    [dead] = sqs.receive_message(QueueUrl=fdlq_url, AttributeNames=["All"], VisibilityTimeout=0)["Messages"]
    sqs.start_message_move_task(SourceArn=fdlq)
    [moved] = sqs.receive_message(QueueUrl=fsrc_url, AttributeNames=["All"])["Messages"]
    assert moved["MessageId"] != dead["MessageId"]
    assert all(moved["Attributes"][k] == dead["Attributes"][k] for k in ("MessageGroupId", "MessageDeduplicationId"))
    assert int(moved["Attributes"]["SequenceNumber"]) > int(dead["Attributes"]["SequenceNumber"])


def test_sqs_move_task_fails_for_a_message_without_a_source(sqs):
    (dlq_url, dlq), _, _ = _redrive_queues(sqs)
    sqs.send_message(QueueUrl=dlq_url, MessageBody="sent straight to the DLQ")
    sqs.start_message_move_task(SourceArn=dlq)
    [task] = sqs.list_message_move_tasks(SourceArn=dlq)["Results"]
    assert (task["Status"], task["FailureReason"], task["ApproximateNumberOfMessagesMoved"]) == (
        "FAILED", "CouldNotDetermineMessageSource", 0)
    assert _depth(sqs, dlq_url) == 1


def test_sqs_move_task_errors(sqs):
    (dlq_url, dlq), _, (_, other) = _redrive_queues(sqs)
    (_, fifo_dlq), _, _ = _redrive_queues(sqs, fifo=True)
    missing = dlq + "-missing"
    fmt = "You must use this format to specify the {}: arn:<partition>:<service>:<region>:<account-id>:<resource-id>"
    start, list_, cancel = sqs.start_message_move_task, sqs.list_message_move_tasks, sqs.cancel_message_move_task
    nf = 404

    def err(fn, **kw):
        with pytest.raises(ClientError) as exc:
            fn(**kw)
        r = exc.value.response
        return r["ResponseMetadata"]["HTTPStatusCode"], r["Error"]["Code"], r["Error"]["Message"]

    bad = (400, "InvalidParameterValue")
    assert err(start, SourceArn=other) == (*bad, "Source queue must be configured as a Dead Letter Queue.")
    assert err(start, SourceArn=missing) == (
        nf, "ResourceNotFoundException", "The resource that you specified for the SourceArn parameter doesn't exist.")
    assert err(start, SourceArn="not-an-arn") == (*bad, fmt.format("SourceArn"))
    assert err(start, SourceArn=dlq, DestinationArn="not-an-arn") == (*bad, fmt.format("DestinationArn"))
    assert err(start, SourceArn=dlq, DestinationArn=fifo_dlq) == (
        *bad, "The source queue and destination queue must be of the same queue type.")
    for rate in (0, 501):
        assert err(start, SourceArn=dlq, MaxNumberOfMessagesPerSecond=rate) == (
            *bad, "Value for parameter MaxNumberOfMessagesPerSecond is invalid. "
                  "Reason: You must enter a number that's between 1 and 500.")
    assert "Results" not in list_(SourceArn=dlq) and "Results" not in list_(SourceArn=other)
    for n in (0, 11):
        assert err(list_, SourceArn=dlq, MaxResults=n) == (
            *bad, "Value for parameter MaxResults is invalid. Reason: You must enter a number that's between 1 and 10.")
    assert err(cancel, TaskHandle="bm90LWEtaGFuZGxl") == (*bad, "Value for parameter TaskHandle is invalid.")
    unknown = base64.b64encode(json.dumps({"taskId": str(_uuid_mod.uuid4()), "sourceArn": dlq}).encode()).decode()
    assert err(cancel, TaskHandle=unknown) == (nf, "ResourceNotFoundException", "Task does not exist.")
    done = start(SourceArn=dlq)["TaskHandle"]  # an empty DLQ completes at once
    assert err(cancel, TaskHandle=done) == (*bad, "Only active tasks can be cancelled.")
    sqs.delete_queue(QueueUrl=dlq_url)
    assert err(cancel, TaskHandle=done) == (
        nf, "ResourceNotFoundException", "The resource that you specified for the SourceArn parameter doesn't exist.")


def _move_inproc(monkeypatch, n=20):
    monkeypatch.setattr(sqs_svc, "_move_tasks", AccountRegionScopedDict())
    clock, create, counts, _ = _sqs_inproc(monkeypatch)
    tag = _uuid_mod.uuid4().hex[:8]

    def arn(url):
        return sqs_svc._act_get_queue_attributes({"QueueUrl": url, "AttributeNames": ["QueueArn"]}, url)[
            "Attributes"]["QueueArn"]

    dlq = create(f"mv-dlq-{tag}")
    create(f"mv-src-{tag}", RedrivePolicy=json.dumps({"deadLetterTargetArn": arn(dlq), "maxReceiveCount": "1"}))
    dest = create(f"mv-dest-{tag}")
    for i in range(n):
        sqs_svc._act_send_message({"QueueUrl": dlq, "MessageBody": f"m{i}"}, dlq)

    def call(action, **data):
        return asyncio.run(sqs_svc._dispatch(action, data, ""))

    return clock, counts, call, (dlq, arn(dlq)), (dest, arn(dest))


def test_sqs_move_task_rate_and_cancel(monkeypatch):
    clock, counts, call, (dlq, dlq_arn), (dest, dest_arn) = _move_inproc(monkeypatch)
    handle = call("StartMessageMoveTask", SourceArn=dlq_arn, DestinationArn=dest_arn,
                  MaxNumberOfMessagesPerSecond=2)["TaskHandle"]
    clock.now += 3
    [task] = call("ListMessageMoveTasks", SourceArn=dlq_arn)["Results"]
    assert (task["Status"], task["TaskHandle"], task["MaxNumberOfMessagesPerSecond"]) == ("RUNNING", handle, 2)
    assert (task["ApproximateNumberOfMessagesMoved"], task["ApproximateNumberOfMessagesToMove"]) == (6, 20)
    assert (counts(dlq)[0], counts(dest)[0]) == (14, 6)
    with pytest.raises(sqs_svc._Err) as exc:
        call("StartMessageMoveTask", SourceArn=dlq_arn)
    assert exc.value.message.startswith("There is already a task running.")
    assert call("CancelMessageMoveTask", TaskHandle=handle) == {"ApproximateNumberOfMessagesMoved": 6}
    assert call("CancelMessageMoveTask", TaskHandle=handle) == {"ApproximateNumberOfMessagesMoved": 6}
    clock.now += 2  # CANCELLING goes on moving at the rate
    [task] = call("ListMessageMoveTasks", SourceArn=dlq_arn)["Results"]
    assert (task["Status"], task["ApproximateNumberOfMessagesMoved"]) == ("CANCELLING", 10)
    assert "TaskHandle" not in task
    with pytest.raises(sqs_svc._Err):
        call("StartMessageMoveTask", SourceArn=dlq_arn)
    clock.now += 20
    [task] = call("ListMessageMoveTasks", SourceArn=dlq_arn)["Results"]
    assert (task["Status"], task["ApproximateNumberOfMessagesMoved"]) == ("CANCELLED", 10)
    assert counts(dlq)[0] == 10
    assert call("CancelMessageMoveTask", TaskHandle=handle) == {"ApproximateNumberOfMessagesMoved": 10}
    call("StartMessageMoveTask", SourceArn=dlq_arn, DestinationArn=dest_arn)
    tasks = call("ListMessageMoveTasks", SourceArn=dlq_arn, MaxResults=10)["Results"]
    assert [(t["Status"], t["ApproximateNumberOfMessagesMoved"]) for t in tasks] == [
        ("COMPLETED", 10), ("CANCELLED", 10)]


def test_sqs_move_tasks_keep_the_ten_most_recent(monkeypatch):
    clock, _, call, (_, dlq_arn), _ = _move_inproc(monkeypatch, n=0)
    for _ in range(12):
        clock.now += 1
        call("StartMessageMoveTask", SourceArn=dlq_arn)
    assert len(sqs_svc._source_tasks(dlq_arn)) == 10


def test_sqs_move_task_query_protocol(monkeypatch):
    clock, _, _, (_, dlq_arn), (_, dest_arn) = _move_inproc(monkeypatch)

    def query(action, **params):
        body = urlencode({"Action": action, **params}).encode()
        status, _, raw = asyncio.run(sqs_svc.handle_request(
            "POST", "/", {"content-type": "application/x-www-form-urlencoded"}, body, {}))
        return status, ET.fromstring(raw)

    ns = "{http://queue.amazonaws.com/doc/2012-11-05/}"
    status, doc = query("StartMessageMoveTask", SourceArn=dlq_arn, DestinationArn=dest_arn,
                        MaxNumberOfMessagesPerSecond="5")
    assert status == 200 and doc.findtext(f"{ns}StartMessageMoveTaskResult/{ns}TaskHandle")
    clock.now += 1
    status, doc = query("ListMessageMoveTasks", SourceArn=dlq_arn, MaxResults="10")
    [entry] = doc.findall(f"{ns}ListMessageMoveTasksResult/{ns}ListMessageMoveTasksResultEntry")
    assert (entry.findtext(f"{ns}Status"), entry.findtext(f"{ns}ApproximateNumberOfMessagesMoved")) == ("RUNNING", "5")
    status, doc = query("StartMessageMoveTask", SourceArn=dest_arn)
    assert status == 400 and doc.findtext(f"{ns}Error/{ns}Code") == "InvalidParameterValue"


def test_sqs_move_tasks_survive_a_restore(monkeypatch):
    clock, _, call, (_, dlq_arn), (_, dest_arn) = _move_inproc(monkeypatch)
    call("StartMessageMoveTask", SourceArn=dlq_arn, DestinationArn=dest_arn, MaxNumberOfMessagesPerSecond=1)
    saved = copy.deepcopy(sqs_svc.get_state())
    monkeypatch.setattr(sqs_svc, "_move_tasks", AccountRegionScopedDict())
    sqs_svc.load_persisted_state(saved)
    clock.now += 5
    [task] = call("ListMessageMoveTasks", SourceArn=dlq_arn)["Results"]
    assert (task["Status"], task["ApproximateNumberOfMessagesMoved"]) == ("RUNNING", 5)


def _kms_queue(sqs, kms_client, *, fifo=False, key=None, state="Disabled", **attrs):
    key = key or kms_client.create_key()["KeyMetadata"]
    name = f"kms-{_uuid_mod.uuid4().hex[:8]}" + (".fifo" if fifo else "")
    a = {"KmsMasterKeyId": key["Arn"], **{k: str(v) for k, v in attrs.items()}}
    if fifo:
        a["FifoQueue"] = "true"
    url = sqs.create_queue(QueueName=name, Attributes=a)["QueueUrl"]
    if state == "Disabled":
        kms_client.disable_key(KeyId=key["KeyId"])
    elif state == "PendingDeletion":
        kms_client.schedule_key_deletion(KeyId=key["KeyId"], PendingWindowInDays=7)
    return url, key


_KMS_TAIL = r" \(Service: AWSKMS; Status Code: 400; Error Code: {}; Request ID: [0-9a-f-]{{36}}; Proxy: null\)"


def test_sqs_send_message_disabled_key_matches_aws(sqs, kms_client):
    url, key = _kms_queue(sqs, kms_client)
    try:
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=url, MessageBody="x")
        err, meta = exc.value.response["Error"], exc.value.response["ResponseMetadata"]
        assert (err["Code"], err["QueryErrorCode"], err["Type"]) == ("KMS.DisabledException", "KmsDisabled", "Sender")
        assert meta["HTTPStatusCode"] == 400
        assert meta["HTTPHeaders"]["x-amzn-query-error"] == "KMS.DisabledException;Sender"
        assert re.fullmatch(re.escape(f"{key['Arn']} is disabled.") + _KMS_TAIL.format("DisabledException"),
                            err["Message"])
        # An empty queue answers a receive without asking KMS for a data key.
        assert "Messages" not in sqs.receive_message(QueueUrl=url)
        # The request checks come first.
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=url, MessageBody="\x00")
        assert exc.value.response["Error"]["Code"] == "InvalidMessageContents"
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_send_message_batch_disabled_key_matches_aws(sqs, kms_client):
    url, key = _kms_queue(sqs, kms_client)
    try:
        r = sqs.send_message_batch(QueueUrl=url, Entries=[
            {"Id": "a", "MessageBody": "one"}, {"Id": "b", "MessageBody": "\x00"}, {"Id": "c", "MessageBody": "two"}])
        assert r.get("Successful", []) == []
        assert [(f["Id"], f["Code"], f["SenderFault"]) for f in r["Failed"]] == [
            ("b", "InvalidMessageContents", True),
            ("a", "KMS.DisabledException", True), ("c", "KMS.DisabledException", True)]
        assert r["Failed"][1]["Message"] == r["Failed"][2]["Message"]
        assert r["Failed"][1]["Message"].startswith(f"{key['Arn']} is disabled. (Service: AWSKMS;")
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_fifo_dedup_resend_still_needs_the_key(sqs, kms_client):
    key = kms_client.create_key()["KeyMetadata"]
    url, _ = _kms_queue(sqs, kms_client, fifo=True, key=key, state="Enabled")
    try:
        sqs.send_message(QueueUrl=url, MessageBody="x", MessageGroupId="g", MessageDeduplicationId="d")
        kms_client.disable_key(KeyId=key["KeyId"])
        # The queue's send-side data key is cached for the reuse period; a new queue on the key is not.
        url2, _ = _kms_queue(sqs, kms_client, fifo=True, key=key, state="Enabled")
        try:
            with pytest.raises(ClientError) as exc:
                sqs.send_message(QueueUrl=url2, MessageBody="x", MessageGroupId="g", MessageDeduplicationId="d")
            assert exc.value.response["Error"]["Code"] == "KMS.DisabledException"
        finally:
            sqs.delete_queue(QueueUrl=url2)
        # Inside the reuse period the first queue still answers the dedup hit with the first MessageId.
        assert sqs.send_message(QueueUrl=url, MessageBody="x", MessageGroupId="g", MessageDeduplicationId="d")
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_receive_with_messages_needs_the_key(sqs, kms_client):
    key = kms_client.create_key()["KeyMetadata"]
    url, _ = _kms_queue(sqs, kms_client, key=key, state="Enabled")
    try:
        sqs.send_message(QueueUrl=url, MessageBody="x")
        kms_client.disable_key(KeyId=key["KeyId"])
        with pytest.raises(ClientError) as exc:
            sqs.receive_message(QueueUrl=url, VisibilityTimeout=30)
        assert exc.value.response["Error"]["Code"] == "KMS.DisabledException"
        attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
        assert (attrs["ApproximateNumberOfMessages"], attrs["ApproximateNumberOfMessagesNotVisible"]) == ("1", "0")
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_send_missing_or_pending_deletion_key_matches_aws(sqs, kms_client):
    account, region = "000000000000", sqs.meta.region_name
    missing = "11111111-2222-3333-4444-555555555555"
    other_region = "us-west-2" if region != "us-west-2" else "eu-north-1"
    cases = [
        ("alias/sqs-missing", "KMS.NotFoundException", "KmsNotFound", "NotFoundException",
         f"Alias arn:aws:kms:{region}:{account}:alias/sqs-missing is not found."),
        (missing, "KMS.NotFoundException", "KmsNotFound", "NotFoundException",
         f"Key 'arn:aws:kms:{region}:{account}:key/{missing}' does not exist"),
        (f"arn:aws:kms:{region}:{account}:key/{missing}", "KMS.NotFoundException", "KmsNotFound",
         "NotFoundException", f"Key 'arn:aws:kms:{region}:{account}:key/{missing}' does not exist"),
        ("not-a-key", "KMS.NotFoundException", "KmsNotFound", "NotFoundException", "Invalid keyId not-a-key"),
        ("1234", "KMS.NotFoundException", "KmsNotFound", "NotFoundException", "Invalid keyId 1234"),
        ("alias/", "KMS.NotFoundException", "KmsNotFound", "NotFoundException",
         f"Alias arn:aws:kms:{region}:{account}:alias/ is not found."),
        (f"arn:aws:kms:{region}:{account}:key/bad", "KMS.NotFoundException", "KmsNotFound", "NotFoundException",
         "Invalid keyId bad"),
        (f"arn:aws:kms:{other_region}:{account}:key/{missing}", "KMS.NotFoundException", "KmsNotFound",
         "NotFoundException", f"Invalid arn {other_region}"),
        ("arn:aws:s3:::bucket", "KMS.NotFoundException", "KmsNotFound", "NotFoundException", "Invalid arn s3"),
        (f"arn:aws:kms:{region}:111122223333:key/{missing}", "KMS.AccessDeniedException", "KmsAccessDenied",
         "AccessDeniedException",
         f"User: arn:aws:iam::{account}:root is not authorized to perform: kms:GenerateDataKey on this resource "
         "because the resource does not exist in this Region, no resource-based policies allow access, or a "
         "resource-based policy explicitly denies access"),
    ]
    for key_ref, code, shape, kms_code, text in cases:
        url = sqs.create_queue(QueueName=f"kms-{_uuid_mod.uuid4().hex[:8]}",
                               Attributes={"KmsMasterKeyId": key_ref})["QueueUrl"]
        try:
            with pytest.raises(ClientError) as exc:
                sqs.send_message(QueueUrl=url, MessageBody="x")
            err = exc.value.response["Error"]
            assert (err["Code"], err["QueryErrorCode"]) == (code, shape)
            assert re.fullmatch(re.escape(text) + _KMS_TAIL.format(kms_code), err["Message"]), err["Message"]
        finally:
            sqs.delete_queue(QueueUrl=url)
    url, key = _kms_queue(sqs, kms_client, state="PendingDeletion")
    try:
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=url, MessageBody="x")
        err = exc.value.response["Error"]
        assert (err["Code"], err["QueryErrorCode"]) == ("KMS.InvalidStateException", "KmsInvalidState")
        assert re.fullmatch(re.escape(f"{key['Arn']} is pending deletion.")
                            + _KMS_TAIL.format("KMSInvalidStateException"), err["Message"])
        assert "Messages" not in sqs.receive_message(QueueUrl=url)
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_disabled_key_alias_names_the_key_arn(sqs, kms_client):
    key = kms_client.create_key()["KeyMetadata"]
    alias = f"alias/sqs-{_uuid_mod.uuid4().hex[:8]}"
    kms_client.create_alias(AliasName=alias, TargetKeyId=key["KeyId"])
    url, _ = _kms_queue(sqs, kms_client, key={**key, "Arn": alias})
    try:
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=url, MessageBody="x")
        assert exc.value.response["Error"]["Message"].startswith(f"{key['Arn']} is disabled. (Service: AWSKMS;")
    finally:
        sqs.delete_queue(QueueUrl=url)
        kms_client.delete_alias(AliasName=alias)


def test_sqs_disabled_key_error_envelopes_match_aws(sqs, kms_client):
    url, key = _kms_queue(sqs, kms_client)
    try:
        status, body = _sqs_query_raw({"Action": "SendMessage", "QueueUrl": url, "MessageBody": "x"})
        assert status == 400
        m = re.fullmatch(
            r'<\?xml version="1\.0"\?><ErrorResponse xmlns="http://queue\.amazonaws\.com/doc/2012-11-05/">'
            r"<Error><Type>Sender</Type><Code>KMS\.DisabledException</Code><Message>(.*)</Message><Detail/></Error>"
            r"<RequestId>[0-9a-f-]{36}</RequestId></ErrorResponse>", body)
        assert m, body
        # The queue repeats one KMS refusal, same Request ID, across protocols and SendMessageBatch.
        status, raw = _sqs_json_raw("SendMessage", {"QueueUrl": url, "MessageBody": "x"})
        assert status == 400
        assert json.loads(raw) == {"__type": "com.amazonaws.sqs#KmsDisabled", "message": m.group(1)}
        r = sqs.send_message_batch(QueueUrl=url, Entries=[{"Id": "a", "MessageBody": "one"}])
        assert r["Failed"][0]["Message"] == m.group(1)
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_queue_on_the_s3_managed_key_is_refused(sqs):
    url = sqs.create_queue(QueueName=f"kms-{_uuid_mod.uuid4().hex[:8]}",
                           Attributes={"KmsMasterKeyId": "alias/aws/s3"})["QueueUrl"]
    try:
        with pytest.raises(ClientError) as exc:
            sqs.send_message(QueueUrl=url, MessageBody="x")
        err = exc.value.response["Error"]
        assert (err["Code"], err["QueryErrorCode"]) == ("KMS.AccessDeniedException", "KmsAccessDenied")
        assert re.fullmatch(r"User: \S+ is not authorized to perform: kms:GenerateDataKey on resource: "
                            r"arn:aws:kms:[\w-]+:\d{12}:key/[0-9a-f-]{36} because no resource-based policy allows "
                            r"the kms:GenerateDataKey action" + _KMS_TAIL.format("AccessDeniedException"),
                            err["Message"]), err["Message"]
        assert "Messages" not in sqs.receive_message(QueueUrl=url)
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_sqs_kms_data_key_reuse_period_per_direction(monkeypatch):
    from ministack.services import kms as kms_svc
    clock, create, counts, receive = _sqs_inproc(monkeypatch)
    key = json.loads(kms_svc._create_key({})[2])["KeyMetadata"]
    url = create(f"kms-reuse-{_uuid_mod.uuid4().hex[:8]}", KmsMasterKeyId=key["Arn"], KmsDataKeyReusePeriodSeconds=60)
    try:
        sqs_svc._act_send_message({"MessageBody": "a"}, url)
        assert receive(url, VisibilityTimeout=0)["Messages"]
        kms_svc._disable_key({"KeyId": key["KeyId"]})
        clock.now += 59
        sqs_svc._act_send_message({"MessageBody": "b"}, url)
        assert receive(url, VisibilityTimeout=0)["Messages"]
        clock.now += 1
        for act in (lambda: sqs_svc._act_send_message({"MessageBody": "c"}, url),
                    lambda: receive(url, VisibilityTimeout=0)):
            with pytest.raises(sqs_svc._Err) as exc:
                act()
            assert exc.value.code == "KmsDisabled"
        assert counts(url) == (2, 0)
        # The refusal repeats for 7 s, even after EnableKey, then SQS asks KMS again.
        held = exc.value.message
        kms_svc._enable_key({"KeyId": key["KeyId"]})
        clock.now += 6
        with pytest.raises(sqs_svc._Err) as exc:
            receive(url, VisibilityTimeout=0)
        assert exc.value.message == held
        clock.now += 1
        assert receive(url, VisibilityTimeout=0)["Messages"]
        sqs_svc._act_send_message({"MessageBody": "d"}, url)
    finally:
        sqs_svc._act_delete_queue({"QueueUrl": url}, url)


def _sqs_query_raw(params: dict) -> tuple[int, str]:
    import urllib.error
    import urllib.request
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    req = urllib.request.Request(
        endpoint + "/", data=urlencode({"Version": "2012-11-05", **params}).encode(), method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded",
                 "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def _sqs_json_raw(action: str, payload: dict) -> tuple[int, str]:
    import urllib.error
    import urllib.request
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    req = urllib.request.Request(
        endpoint + "/", data=json.dumps(payload).encode(), method="POST",
        headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": f"AmazonSQS.{action}",
                 "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def test_sqs_missing_queue_message_per_protocol():
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    url = f"{endpoint}/000000000000/ms-missing-{_uuid_mod.uuid4().hex[:8]}"
    status, body = _sqs_json_raw("SendMessage", {"QueueUrl": url, "MessageBody": "x"})
    assert status == 400 and json.loads(body)["message"] == "The specified queue does not exist."
    status, body = _sqs_query_raw({"Action": "SendMessage", "QueueUrl": url, "MessageBody": "x"})
    assert status == 400 and "<Message>The specified queue does not exist for this wsdl version.</Message>" in body


@pytest.mark.auth_contract
def test_sqs_queue_policy_sees_the_role_arn_of_a_session(auth_enabled):
    """aws:PrincipalArn of a role session is the role ARN in the queue policy, here and across accounts (AWS capture, #2838)."""
    from test_sns import _auth_call, _auth_client, _role_sessions

    suffix = uuid.uuid4().hex[:8]
    roles, sessions = _role_sessions(suffix, ["sqs:SendMessage"])

    def queue(owner, name, statement):
        client = _auth_client("sqs", owner)
        url = client.create_queue(QueueName=f"{name}-{suffix}")["QueueUrl"]
        arn = f"arn:aws:sqs:us-east-1:{owner}:{name}-{suffix}"
        client.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps({"Version": "2012-10-17", "Statement": [
            dict(statement, Principal="*", Action="sqs:SendMessage", Resource=arn)]})})
        return url

    refused = "AccessDenied" if auth_enabled else "OK"
    here = queue("000000000000", "role-deny", {"Effect": "Deny",
                                               "Condition": {"ArnNotEquals": {"aws:PrincipalArn": roles["app"]}}})
    there = queue("444455556666", "role-allow", {"Effect": "Allow",
                                                 "Condition": {"ArnEquals": {"aws:PrincipalArn": roles["app"]}}})
    for url in (here, there):
        assert _auth_call(_auth_client("sqs", *sessions["app"]).send_message, QueueUrl=url, MessageBody="x") == "OK"
        assert _auth_call(_auth_client("sqs", *sessions["other"]).send_message, QueueUrl=url,
                          MessageBody="x") == refused
