import asyncio
import base64
import contextlib
import copy
import functools
import io
import json
import os
import shutil
import socket
import sys
import threading
import time
import urllib.error as _urlerr
import urllib.request as _urlreq
import uuid as _uuid_mod
import zipfile
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import Mock, patch
from urllib.parse import quote, urlparse

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import (
    CONCURRENCY_N_NESTED,
    ENDPOINT,
    LoopProbe,
    concurrent_burst,
    inprocess_iam_user,
    make_probe_lambda,
    patch_endpoint_dns,
    routed_request,
)

from ministack.core.responses import AccountRegionScopedDict, AccountScopedDict, request_scope
from ministack.services import lambda_svc as _lambda_mod

_endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")

_EXECUTE_PORT = urlparse(_endpoint).port or 4566

def _make_zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()

def _make_zip_js(code: str, filename: str = "index.js") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(filename, code)
    return buf.getvalue()


@contextlib.contextmanager
def _nodejs_lambda(lam, code, *, prefix="lam-node", runtime="nodejs20.x"):
    """Create a Node.js zip Lambda for the test, delete it on exit."""
    fname = f"{prefix}-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime=runtime,
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(code, "index.js")},
    )
    try:
        yield fname
    finally:
        lam.delete_function(FunctionName=fname)


def _invoke_lambda_payload(lam, fname, payload=None, **invoke_kw):
    """Invoke a function and return (response, parsed payload)."""
    resp = lam.invoke(
        FunctionName=fname,
        Payload=json.dumps(payload if payload is not None else {}),
        **invoke_kw,
    )
    return resp, json.loads(resp["Payload"].read())

_LAMBDA_CODE = 'def handler(event, context):\n    return {"statusCode": 200, "body": "ok"}\n'

_LAMBDA_CODE_V2 = 'def handler(event, context):\n    return {"statusCode": 200, "body": "v2"}\n'

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"


def _create_lambda_role(iam):
    """Create ``lambda-role`` in the account of *iam*'s key unless it exists: AUTH=true needs it to exist."""
    with contextlib.suppress(iam.exceptions.EntityAlreadyExistsException):
        iam.create_role(RoleName="lambda-role", AssumeRolePolicyDocument=json.dumps({"Statement": [{
            "Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}))


@pytest.fixture(autouse=True)
def _lambda_role(iam):
    """The role ``_LAMBDA_ROLE`` names, per test since some reset the server."""
    _create_lambda_role(iam)


_NODE_CODE = (
    "exports.handler = async (event, context) => {"
    " return { statusCode: 200, body: JSON.stringify({ hello: event.name || 'world' }) }; };"
)

def _zip_lambda(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()


def _regional_client(service: str, region: str):
    return boto3.client(
        service,
        endpoint_url=_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region,
        config=Config(
            region_name=region,
            retries={"mode": "standard"},
            max_pool_connections=50,
        ),
    )


def _list_all_functions(lam):
    return [
        function
        for page in lam.get_paginator("list_functions").paginate()
        for function in page["Functions"]
    ]


def _region_marker_code(marker: str) -> bytes:
    code = f"""
import os

def handler(event, context):
    return {{
        "marker": "{marker}",
        "region": os.environ.get("AWS_REGION"),
        "arn": context.invoked_function_arn,
        "event": event,
    }}
"""
    return _make_zip(code)


def _region_log_marker_code(marker: str) -> bytes:
    code = f"""
import os

def handler(event, context):
    print("{marker}")
    return {{
        "marker": "{marker}",
        "region": os.environ.get("AWS_REGION"),
        "arn": context.invoked_function_arn,
        "event": event,
    }}
"""
    return _make_zip(code)


def _wait_log_marker(logs, log_group: str, marker: str, timeout: float = 5.0) -> list[str]:
    end = time.time() + timeout
    messages: list[str] = []
    while time.time() < end:
        messages = _collect_log_messages(logs, log_group)
        if any(marker in msg for msg in messages):
            return messages
        time.sleep(0.2)
    return messages


def _collect_log_messages(logs, log_group: str) -> list[str]:
    try:
        streams = logs.describe_log_streams(logGroupName=log_group)["logStreams"]
    except ClientError:
        return []
    messages: list[str] = []
    for stream in streams:
        events = logs.get_log_events(
            logGroupName=log_group,
            logStreamName=stream["logStreamName"],
        )["events"]
        messages.extend(event["message"] for event in events)
    return messages


def test_lambda_functions_are_region_scoped():
    east = _regional_client("lambda", "us-east-1")
    west = _regional_client("lambda", "us-west-2")
    name = f"lambda-region-scope-{_uuid_mod.uuid4().hex}"

    east_created = east.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )
    west_created = west.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("west")},
    )

    assert ":us-east-1:" in east_created["FunctionArn"]
    assert ":us-west-2:" in west_created["FunctionArn"]
    assert east_created["FunctionArn"] != west_created["FunctionArn"]

    east_names = {fn["FunctionName"] for fn in _list_all_functions(east)}
    west_names = {fn["FunctionName"] for fn in _list_all_functions(west)}
    assert name in east_names
    assert name in west_names

    east_resp = east.invoke(FunctionName=name, Payload=json.dumps({"region": "east"}))
    west_resp = west.invoke(FunctionName=name, Payload=json.dumps({"region": "west"}))
    east_payload = json.loads(east_resp["Payload"].read())
    west_payload = json.loads(west_resp["Payload"].read())
    assert east_payload["marker"] == "east"
    assert west_payload["marker"] == "west"
    assert east_payload["region"] == "us-east-1"
    assert west_payload["region"] == "us-west-2"
    assert ":us-east-1:" in east_payload["arn"]
    assert ":us-west-2:" in west_payload["arn"]


def test_lambda_cloudwatch_logs_are_region_scoped():
    east = _regional_client("lambda", "us-east-1")
    west = _regional_client("lambda", "us-west-2")
    east_logs = _regional_client("logs", "us-east-1")
    west_logs = _regional_client("logs", "us-west-2")
    name = f"lambda-log-region-{_uuid_mod.uuid4().hex}"
    east_marker = f"east-{_uuid_mod.uuid4().hex}"
    west_marker = f"west-{_uuid_mod.uuid4().hex}"

    east.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_log_marker_code(east_marker)},
    )
    west.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_log_marker_code(west_marker)},
    )

    east.invoke(FunctionName=name, Payload=json.dumps({"region": "east"}))
    west.invoke(FunctionName=name, Payload=json.dumps({"region": "west"}))

    log_group = f"/aws/lambda/{name}"
    east_messages = _wait_log_marker(east_logs, log_group, east_marker)
    west_messages = _wait_log_marker(west_logs, log_group, west_marker)
    assert any(east_marker in msg for msg in east_messages)
    assert all(west_marker not in msg for msg in east_messages)
    assert any(west_marker in msg for msg in west_messages)
    assert all(east_marker not in msg for msg in west_messages)


@pytest.mark.serial
def test_lambda_cloudwatch_metrics_are_region_scoped():
    east = _regional_client("lambda", "us-east-1")
    west = _regional_client("lambda", "us-west-2")
    east_cw = _regional_client("cloudwatch", "us-east-1")
    west_cw = _regional_client("cloudwatch", "us-west-2")
    name = f"lambda-metric-region-{_uuid_mod.uuid4().hex}"

    east.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )
    west.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("west")},
    )

    east.invoke(FunctionName=name, Payload=json.dumps({"region": "east"}))

    end = time.time() + 1
    start = end - 600
    dims = [{"Name": "FunctionName", "Value": name}]
    east_metrics = east_cw.get_metric_statistics(
        Namespace="AWS/Lambda",
        MetricName="Invocations",
        Dimensions=dims,
        StartTime=start, EndTime=end,
        Period=60, Statistics=["Sum"],
    )
    west_metrics = west_cw.get_metric_statistics(
        Namespace="AWS/Lambda",
        MetricName="Invocations",
        Dimensions=dims,
        StartTime=start, EndTime=end,
        Period=60, Statistics=["Sum"],
    )

    assert sum(p["Sum"] for p in east_metrics["Datapoints"]) >= 1
    assert sum(p["Sum"] for p in west_metrics["Datapoints"]) == 0


def test_lambda_full_function_arn_must_match_request_region():
    east = _regional_client("lambda", "us-east-1")
    west = _regional_client("lambda", "us-west-2")
    name = f"lambda-arn-scope-{_uuid_mod.uuid4().hex}"

    east_created = east.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )
    west_created = west.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("west")},
    )

    same_region = east.get_function(FunctionName=east_created["FunctionArn"])
    assert same_region["Configuration"]["FunctionArn"] == east_created["FunctionArn"]

    with pytest.raises(ClientError) as exc:
        east.get_function(FunctionName=west_created["FunctionArn"])
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_lambda_direct_function_arns_do_not_fallback_to_local_names():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-direct-arn-scope-{_uuid_mod.uuid4().hex}"
    created = lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )

    bad_refs = [
        f"arn:aws:lambda:us-west-2:000000000000:function:{name}",
        f"arn:aws:lambda:us-east-1:111111111111:function:{name}",
        f"arn:aws:sns:us-east-1:000000000000:function:{name}",
        f"arn:aws:lambda:us-east-1:000000000000:not-function:{name}",
    ]
    try:
        for function_ref in bad_refs:
            with pytest.raises(ClientError) as exc:
                lam.get_function(FunctionName=function_ref)
            assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        same_region = lam.get_function(FunctionName=created["FunctionArn"])
        assert same_region["Configuration"]["FunctionArn"] == created["FunctionArn"]
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_direct_function_arn_missing_qualifier_does_not_fallback_to_latest():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-missing-qualifier-{_uuid_mod.uuid4().hex}"
    created = lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )

    try:
        with pytest.raises(ClientError) as exc:
            lam.get_function(FunctionName=f"{created['FunctionArn']}:missing")
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        latest = lam.get_function(FunctionName=created["FunctionArn"])
        assert latest["Configuration"]["FunctionArn"] == created["FunctionArn"]
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_direct_function_arn_missing_qualifier_mutations_fail():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-missing-qualifier-mutate-{_uuid_mod.uuid4().hex}"
    created = lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )
    missing_qualified_arn = f"{created['FunctionArn']}:missing"

    try:
        lam.add_permission(
            FunctionName=name,
            StatementId="base-policy",
            Action="lambda:InvokeFunction",
            Principal="s3.amazonaws.com",
        )

        with pytest.raises(ClientError) as delete_exc:
            lam.delete_function(FunctionName=missing_qualified_arn)
        assert delete_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        with pytest.raises(ClientError) as update_code_exc:
            lam.update_function_code(FunctionName=missing_qualified_arn, ZipFile=_region_marker_code("updated"))
        assert update_code_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        with pytest.raises(ClientError) as update_config_exc:
            lam.update_function_configuration(FunctionName=missing_qualified_arn, Description="updated")
        assert update_config_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        with pytest.raises(ClientError) as permission_exc:
            lam.add_permission(
                FunctionName=missing_qualified_arn,
                StatementId="missing-qualified-path",
                Action="lambda:InvokeFunction",
                Principal="s3.amazonaws.com",
            )
        assert permission_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        with pytest.raises(ClientError) as url_exc:
            lam.create_function_url_config(FunctionName=missing_qualified_arn, AuthType="NONE")
        assert url_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        with pytest.raises(ClientError) as get_policy_exc:
            lam.get_policy(FunctionName=missing_qualified_arn)
        assert get_policy_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        with pytest.raises(ClientError) as remove_policy_exc:
            lam.remove_permission(FunctionName=missing_qualified_arn, StatementId="base-policy")
        assert remove_policy_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        policy = json.loads(lam.get_policy(FunctionName=name)["Policy"])
        assert any(stmt["Sid"] == "base-policy" for stmt in policy["Statement"])

        latest = lam.get_function(FunctionName=created["FunctionArn"])
        assert latest["Configuration"]["FunctionArn"] == created["FunctionArn"]
        assert latest["Configuration"].get("Description") != "updated"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_direct_arn_path_qualifier_controls_version_delete():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-delete-qualified-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)

    lam.delete_function(FunctionName=version["FunctionArn"])

    latest = lam.get_function(FunctionName=name)
    assert latest["Configuration"]["FunctionName"] == name
    with pytest.raises(ClientError) as exc:
        lam.get_function(FunctionName=name, Qualifier=version["Version"])
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    lam.delete_function(FunctionName=name)


def test_lambda_direct_arn_alias_delete_does_not_succeed_as_noop():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-delete-alias-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)
    alias = lam.create_alias(FunctionName=name, Name="live", FunctionVersion=version["Version"])

    try:
        with pytest.raises(ClientError) as exc:
            lam.delete_function(FunctionName=alias["AliasArn"])
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        still_exists = lam.get_alias(FunctionName=name, Name="live")
        assert still_exists["AliasArn"] == alias["AliasArn"]
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_direct_arn_version_delete_rejects_aliased_version():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-delete-aliased-version-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)
    alias = lam.create_alias(FunctionName=name, Name="live", FunctionVersion=version["Version"])

    try:
        with pytest.raises(ClientError) as exc:
            lam.delete_function(FunctionName=version["FunctionArn"])
        assert exc.value.response["Error"]["Code"] == "ResourceConflictException"

        still_exists = lam.get_function(FunctionName=alias["AliasArn"])
        assert still_exists["Configuration"]["FunctionArn"] == version["FunctionArn"]
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_direct_arn_version_delete_rejects_weighted_alias_version():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-delete-weighted-alias-version-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    primary = lam.publish_version(FunctionName=name)
    lam.update_function_code(FunctionName=name, ZipFile=_region_marker_code("weighted"))
    weighted = lam.publish_version(FunctionName=name)
    lam.create_alias(
        FunctionName=name,
        Name="live",
        FunctionVersion=primary["Version"],
        RoutingConfig={"AdditionalVersionWeights": {weighted["Version"]: 0.1}},
    )

    try:
        with pytest.raises(ClientError) as exc:
            lam.delete_function(FunctionName=weighted["FunctionArn"])
        assert exc.value.response["Error"]["Code"] == "ResourceConflictException"

        still_exists = lam.get_function(FunctionName=name, Qualifier=weighted["Version"])
        assert still_exists["Configuration"]["FunctionArn"] == weighted["FunctionArn"]
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_direct_arn_path_qualifier_controls_permission_resource():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-permission-qualified-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)

    try:
        lam.add_permission(
            FunctionName=name,
            StatementId="base-path",
            Action="lambda:InvokeFunction",
            Principal="s3.amazonaws.com",
        )
        lam.add_permission(
            FunctionName=version["FunctionArn"],
            StatementId="qualified-path",
            Action="lambda:InvokeFunction",
            Principal="s3.amazonaws.com",
        )
        policy = json.loads(lam.get_policy(FunctionName=version["FunctionArn"])["Policy"])
        statement = next(stmt for stmt in policy["Statement"] if stmt["Sid"] == "qualified-path")
        assert statement["Resource"] == version["FunctionArn"]

        with pytest.raises(ClientError) as remove_base_exc:
            lam.remove_permission(FunctionName=version["FunctionArn"], StatementId="base-path")
        assert remove_base_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        base_policy = json.loads(lam.get_policy(FunctionName=name)["Policy"])
        assert any(stmt["Sid"] == "base-path" for stmt in base_policy["Statement"])

        lam.remove_permission(FunctionName=version["FunctionArn"], StatementId="qualified-path")
        with pytest.raises(ClientError) as missing_qualified_policy_exc:
            lam.get_policy(FunctionName=version["FunctionArn"])
        assert missing_qualified_policy_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_function_url_config_uses_direct_arn_path_qualifier():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-url-qualified-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)
    alias = lam.create_alias(FunctionName=name, Name="live", FunctionVersion=version["Version"])
    url_created = False

    try:
        created = lam.create_function_url_config(FunctionName=alias["AliasArn"], AuthType="NONE")
        url_created = True
        by_alias_arn = lam.get_function_url_config(FunctionName=alias["AliasArn"])
        assert by_alias_arn["FunctionUrl"] == created["FunctionUrl"]

        with pytest.raises(ClientError) as exc:
            lam.get_function_url_config(FunctionName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        if url_created:
            lam.delete_function_url_config(FunctionName=alias["AliasArn"])
        lam.delete_function(FunctionName=name)


def test_lambda_function_url_config_delete_allows_alias_cleanup_after_alias_delete():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-url-deleted-alias-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)
    alias = lam.create_alias(FunctionName=name, Name="live", FunctionVersion=version["Version"])
    url_created = False

    try:
        lam.create_function_url_config(FunctionName=alias["AliasArn"], AuthType="NONE")
        url_created = True

        lam.delete_alias(FunctionName=name, Name="live")
        lam.delete_function_url_config(FunctionName=alias["AliasArn"])
        url_created = False

        listed = lam.list_function_url_configs(FunctionName=name)["FunctionUrlConfigs"]
        assert listed == []
    finally:
        if url_created:
            try:
                lam.delete_function_url_config(FunctionName=alias["AliasArn"])
            except ClientError:
                pass
        lam.delete_function(FunctionName=name)


def test_lambda_function_url_config_treats_latest_arn_as_unqualified():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-url-latest-{_uuid_mod.uuid4().hex}"
    created_fn = lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    latest_arn = f"{created_fn['FunctionArn']}:$LATEST"
    url_created = False

    try:
        created = lam.create_function_url_config(FunctionName=name, AuthType="NONE")
        url_created = True
        by_latest_arn = lam.get_function_url_config(FunctionName=latest_arn)
        assert by_latest_arn["FunctionUrl"] == created["FunctionUrl"]

        updated = lam.update_function_url_config(FunctionName=latest_arn, AuthType="AWS_IAM")
        assert updated["AuthType"] == "AWS_IAM"
        assert lam.get_function_url_config(FunctionName=name)["AuthType"] == "AWS_IAM"

        lam.delete_function_url_config(FunctionName=latest_arn)
        url_created = False
        with pytest.raises(ClientError) as exc:
            lam.get_function_url_config(FunctionName=name)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        if url_created:
            lam.delete_function_url_config(FunctionName=name)
        lam.delete_function(FunctionName=name)


def test_lambda_function_url_config_rejects_direct_version_arn():
    lam = _regional_client("lambda", "us-east-1")
    name = f"lambda-url-version-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("latest")},
    )
    version = lam.publish_version(FunctionName=name)

    try:
        with pytest.raises(ClientError) as exc:
            lam.create_function_url_config(FunctionName=version["FunctionArn"], AuthType="NONE")
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

        with pytest.raises(ClientError) as get_version_exc:
            lam.get_function_url_config(FunctionName=version["FunctionArn"])
        assert get_version_exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

        with pytest.raises(ClientError) as missing_exc:
            lam.get_function_url_config(FunctionName=name)
        assert missing_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_versions_aliases_tags_and_urls_are_region_scoped():
    east = _regional_client("lambda", "us-east-1")
    west = _regional_client("lambda", "us-west-2")
    name = f"lambda-region-version-{_uuid_mod.uuid4().hex}"

    east_created = east.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
        Tags={"region": "east"},
    )
    west_created = west.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("west")},
        Tags={"region": "west"},
    )

    east_version = east.publish_version(FunctionName=name)
    west_version = west.publish_version(FunctionName=name)
    assert ":us-east-1:" in east_version["FunctionArn"]
    assert ":us-west-2:" in west_version["FunctionArn"]

    east_alias = east.create_alias(FunctionName=name, Name="live", FunctionVersion=east_version["Version"])
    west_alias = west.create_alias(FunctionName=name, Name="live", FunctionVersion=west_version["Version"])
    assert ":us-east-1:" in east_alias["AliasArn"]
    assert ":us-west-2:" in west_alias["AliasArn"]
    assert east.get_alias(FunctionName=name, Name="live")["AliasArn"] == east_alias["AliasArn"]
    assert west.get_alias(FunctionName=name, Name="live")["AliasArn"] == west_alias["AliasArn"]

    assert east.list_tags(Resource=east_created["FunctionArn"])["Tags"]["region"] == "east"
    assert west.list_tags(Resource=west_created["FunctionArn"])["Tags"]["region"] == "west"

    east_url = east.create_function_url_config(FunctionName=name, Qualifier="live", AuthType="NONE")
    west_url = west.create_function_url_config(FunctionName=name, Qualifier="live", AuthType="NONE")
    assert ".us-east-1." in east_url["FunctionUrl"]
    assert ".us-west-2." in west_url["FunctionUrl"]
    assert east.get_function_url_config(FunctionName=name, Qualifier="live")["FunctionUrl"] == east_url["FunctionUrl"]
    assert west.get_function_url_config(FunctionName=name, Qualifier="live")["FunctionUrl"] == west_url["FunctionUrl"]


def test_sfn_lambda_invoke_uses_execution_region():
    east_lam = _regional_client("lambda", "us-east-1")
    west_lam = _regional_client("lambda", "us-west-2")
    east_sfn = _regional_client("stepfunctions", "us-east-1")
    west_sfn = _regional_client("stepfunctions", "us-west-2")
    name = f"lambda-sfn-region-{_uuid_mod.uuid4().hex}"

    east = east_lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("east")},
    )
    west = west_lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _region_marker_code("west")},
    )

    def _definition(function_arn):
        return json.dumps(
            {
                "StartAt": "Invoke",
                "States": {
                    "Invoke": {
                        "Type": "Task",
                        "Resource": "arn:aws:states:::lambda:invoke",
                        "Parameters": {
                            "FunctionName": function_arn,
                            "Payload": {"hello": "region"},
                        },
                        "End": True,
                    }
                },
            }
        )

    east_sm = east_sfn.create_state_machine(
        name=name,
        definition=_definition(east["FunctionArn"]),
        roleArn="arn:aws:iam::000000000000:role/R",
    )
    west_sm = west_sfn.create_state_machine(
        name=name,
        definition=_definition(west["FunctionArn"]),
        roleArn="arn:aws:iam::000000000000:role/R",
    )

    east_ex = east_sfn.start_execution(stateMachineArn=east_sm["stateMachineArn"], input="{}")
    west_ex = west_sfn.start_execution(stateMachineArn=west_sm["stateMachineArn"], input="{}")

    def _wait(sfn, execution_arn):
        for _ in range(50):
            time.sleep(0.1)
            desc = sfn.describe_execution(executionArn=execution_arn)
            if desc["status"] != "RUNNING":
                return desc
        return desc

    east_desc = _wait(east_sfn, east_ex["executionArn"])
    west_desc = _wait(west_sfn, west_ex["executionArn"])
    assert east_desc["status"] == "SUCCEEDED"
    assert west_desc["status"] == "SUCCEEDED"
    assert json.loads(east_desc["output"])["Payload"]["marker"] == "east"
    assert json.loads(west_desc["output"])["Payload"]["marker"] == "west"


def test_lambda_create_invoke(lam):
    code = b'def handler(event, context):\n    return {"statusCode": 200, "body": "Hello!", "event": event}\n'
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName="test-func-1",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )
    funcs = _list_all_functions(lam)
    assert any(f["FunctionName"] == "test-func-1" for f in funcs)
    resp = lam.invoke(FunctionName="test-func-1", Payload=json.dumps({"key": "value"}))
    payload = json.loads(resp["Payload"].read())
    assert payload["statusCode"] == 200


def test_lambda_python_nested_handler_slash_form(lam):
    """AWS Python Lambda accepts both dot and slash separators in nested
    handler paths (``pkg/sub/mod.fn`` equivalent to ``pkg.sub.mod.fn``);
    real AWS resolves either form via the underlying file path. MiniStack
    previously imported the pre-rsplit string literally, so slash form
    failed with ``ModuleNotFoundError: No module named 'pkg/sub/mod'``.
    """
    code = b"def hello(event, context):\n    return {\"ok\": True, \"event\": event}\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("pkg/sub/mod.py", code)
    lam.create_function(
        FunctionName="slash-handler-fn",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="pkg/sub/mod.hello",
        Code={"ZipFile": buf.getvalue()},
    )
    resp = lam.invoke(
        FunctionName="slash-handler-fn",
        Payload=json.dumps({"k": "v"}),
    )
    assert "FunctionError" not in resp, resp
    payload = json.loads(resp["Payload"].read())
    assert payload.get("ok") is True


def test_create_function_missing_runtime_raises(lam):
    """Zip deployment without a Runtime should return InvalidParameterValueException."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", "def handler(e, c): return {}")
    with pytest.raises(ClientError) as exc:
        lam.create_function(
            FunctionName="no-runtime-fn",
            Role="arn:aws:iam::000000000000:role/role",
            Handler="index.handler",
            Code={"ZipFile": buf.getvalue()},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"


def test_lambda_esm_sqs(lam, sqs):
    """SQS → Lambda event source mapping: messages sent to SQS trigger Lambda."""
    import io
    import zipfile as zf

    # Clean up from previous runs
    try:
        lam.delete_function(FunctionName="esm-test-func")
    except Exception:
        pass

    # Lambda that records what it received
    code = (
        b"import json\n"
        b"received = []\n"
        b"def handler(event, context):\n"
        b"    received.extend(event.get('Records', []))\n"
        b"    return {'processed': len(event.get('Records', []))}\n"
    )
    buf = io.BytesIO()
    with zf.ZipFile(buf, "w") as z:
        z.writestr("index.py", code)

    lam.create_function(
        FunctionName="esm-test-func",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )

    q_url = sqs.create_queue(QueueName="esm-test-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    # Create event source mapping
    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-test-func",
        BatchSize=5,
        Enabled=True,
    )
    esm_uuid = resp["UUID"]
    assert resp["State"] == "Creating"  # as AWS answers CreateEventSourceMapping

    # Send a message to SQS
    sqs.send_message(QueueUrl=q_url, MessageBody="trigger-lambda")

    # Wait for poller to pick it up (max 5s)
    import time

    for _ in range(10):
        time.sleep(0.5)
        msgs = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=1)
        if not msgs.get("Messages"):
            break  # message was consumed by Lambda

    # Queue should be empty — Lambda consumed the message
    msgs = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=1)
    assert not msgs.get("Messages"), "Message should have been consumed by Lambda via ESM"

    # Cleanup
    lam.delete_event_source_mapping(UUID=esm_uuid)


def test_sqs_esm_message_attributes_to_camel_case_helper():
    """SQS PascalCase inner keys become Lambda-event camelCase (#1059)."""
    from ministack.services.lambda_svc import _sqs_message_attributes_to_camel_case as conv

    attrs = {
        "version": {"DataType": "String", "StringValue": "1.0"},
        "blob": {"DataType": "Binary", "BinaryValue": "aGk="},
        "lists": {"DataType": "String", "StringListValues": ["a"], "BinaryListValues": []},
    }
    out = conv(attrs)
    assert out["version"] == {"dataType": "String", "stringValue": "1.0"}
    assert out["blob"] == {"dataType": "Binary", "binaryValue": "aGk="}
    assert out["lists"] == {"dataType": "String", "stringListValues": ["a"], "binaryListValues": []}
    assert conv({}) == {}
    assert conv(None) == {}


def test_lambda_esm_sqs_message_attributes_camel_case(lam, sqs):
    """SQS → Lambda ESM delivers messageAttributes with camelCase inner keys (#1059).

    The handler raises on PascalCase input, so the message is only consumed
    (deleted from the queue) when the transformation happened."""
    try:
        lam.delete_function(FunctionName="esm-attr-func")
    except ClientError:
        pass

    code = (
        "def handler(event, context):\n"
        "    for r in event['Records']:\n"
        "        attr = r['messageAttributes']['version']\n"
        "        assert attr['stringValue'] == '1.0', attr\n"
        "        assert attr['dataType'] == 'String', attr\n"
        "        assert 'StringValue' not in attr, attr\n"
        "    return 'ok'\n"
    )
    lam.create_function(
        FunctionName="esm-attr-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    q_url = sqs.create_queue(QueueName="esm-attr-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]
    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-attr-func",
        BatchSize=1,
        Enabled=True,
    )
    esm_uuid = resp["UUID"]
    try:
        sqs.send_message(
            QueueUrl=q_url,
            MessageBody="attr-check",
            MessageAttributes={"version": {"DataType": "String", "StringValue": "1.0"}},
        )
        # Poll queue counters (not receive_message — that would race the poller).
        deadline = time.time() + 15
        remaining = None
        while time.time() < deadline:
            attrs = sqs.get_queue_attributes(
                QueueUrl=q_url,
                AttributeNames=[
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesNotVisible",
                ],
            )["Attributes"]
            remaining = (int(attrs["ApproximateNumberOfMessages"])
                         + int(attrs["ApproximateNumberOfMessagesNotVisible"]))
            if remaining == 0:
                break
            time.sleep(0.5)
        assert remaining == 0, (
            "message not consumed — handler rejected messageAttributes "
            "(inner keys not camelCase?)"
        )
    finally:
        lam.delete_event_source_mapping(UUID=esm_uuid)
        lam.delete_function(FunctionName="esm-attr-func")
        sqs.delete_queue(QueueUrl=q_url)


def test_lambda_create_function(lam):
    resp = lam.create_function(
        FunctionName="lam-create-test",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    assert resp["FunctionName"] == "lam-create-test"
    assert resp["Runtime"] == "python3.12"
    assert resp["Handler"] == "index.handler"
    # AWS: CreateFunction returns State=Pending and transitions to Active
    # asynchronously. Terraform's FunctionActive waiter polls GetFunction.
    assert resp["State"] in ("Pending", "Active")
    assert resp["LastUpdateStatus"] in ("InProgress", "Successful")
    assert "FunctionArn" in resp


def test_lambda_vpc_id_follows_subnets_on_create_and_update(lam, ec2):
    name = f"lam-vpc-id-{_uuid_mod.uuid4().hex[:8]}"
    networks = []
    try:
        for cidr, subnet_cidrs in (("10.91.0.0/16", ("10.91.1.0/24", "10.91.2.0/24")),
                                   ("10.92.0.0/16", ("10.92.1.0/24", "10.92.2.0/24"))):
            vpc_id = ec2.create_vpc(CidrBlock=cidr)["Vpc"]["VpcId"]
            subnet_ids = [ec2.create_subnet(VpcId=vpc_id, CidrBlock=subnet_cidr)["Subnet"]["SubnetId"]
                          for subnet_cidr in subnet_cidrs]
            group_id = ec2.create_security_group(
                GroupName=f"{name}-{len(networks)}", Description="Lambda VPC ID test", VpcId=vpc_id,
            )["GroupId"]
            networks.append((vpc_id, subnet_ids, group_id))

        first_vpc, first_subnets, first_group = networks[0]
        created = lam.create_function(
            FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
            Handler="index.handler", Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
            VpcConfig={"SubnetIds": first_subnets, "SecurityGroupIds": [first_group]},
            Publish=True,
        )
        assert created["VpcConfig"]["VpcId"] == first_vpc
        assert lam.get_function_configuration(FunctionName=name)["VpcConfig"]["VpcId"] == first_vpc
        assert lam.get_function(FunctionName=name)["Configuration"]["VpcConfig"]["VpcId"] == first_vpc

        second_vpc, second_subnets, second_group = networks[1]
        updated = lam.update_function_configuration(
            FunctionName=name,
            VpcConfig={"SubnetIds": second_subnets, "SecurityGroupIds": [second_group]},
        )
        assert updated["VpcConfig"]["VpcId"] == second_vpc
        assert lam.get_function_configuration(FunctionName=name)["VpcConfig"]["VpcId"] == second_vpc
        assert lam.get_function_configuration(FunctionName=name, Qualifier="1")["VpcConfig"]["VpcId"] == first_vpc
    finally:
        try:
            lam.delete_function(FunctionName=name)
        except ClientError:
            pass
        for vpc_id, subnet_ids, group_id in reversed(networks):
            ec2.delete_security_group(GroupId=group_id)
            for subnet_id in subnet_ids:
                ec2.delete_subnet(SubnetId=subnet_id)
            ec2.delete_vpc(VpcId=vpc_id)

def test_lambda_create_duplicate(lam):
    with pytest.raises(ClientError) as exc:
        lam.create_function(
            FunctionName="lam-create-test",
            Runtime="python3.12",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
        )
    assert exc.value.response["Error"]["Code"] == "ResourceConflictException"

def test_lambda_get_function(lam):
    resp = lam.get_function(FunctionName="lam-create-test")
    assert resp["Configuration"]["FunctionName"] == "lam-create-test"
    assert "Code" in resp
    assert "Tags" in resp

def test_lambda_get_function_not_found(lam):
    with pytest.raises(ClientError) as exc:
        lam.get_function(FunctionName="nonexistent-func-xyz")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    # Real AWS sends `x-amzn-errortype` on REST-JSON errors; Java/Go SDK v2 read it.
    assert exc.value.response["ResponseMetadata"]["HTTPHeaders"].get("x-amzn-errortype") == "ResourceNotFoundException"

def test_lambda_list_functions(lam):
    names = [f["FunctionName"] for f in _list_all_functions(lam)]
    assert "lam-create-test" in names


@pytest.mark.auth_contract
@pytest.mark.parametrize("credential, code, message", [
    (b"", "MissingAuthenticationTokenException", "Missing Authentication Token"),
    (b"Credential=, ", "IncompleteSignatureException", "Authorization header requires 'Credential' parameter."),
], ids=["left-out", "empty"])
def test_lambda_list_functions_header_without_credential_contract(auth_enabled, iam_user, credential, code, message):
    """Under AUTH=true Lambda answers a header without Credential as unauthenticated, an empty one as incomplete."""
    client = iam_user(policy={"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "lambda:ListFunctions", "Resource": "*"}]}).client("lambda")
    client.list_functions(MaxItems=1)

    def replace_credential(request, **_):
        algorithm, _, fields = request.headers["Authorization"].partition(b" ")
        request.headers["Authorization"] = algorithm + b" " + credential + fields.partition(b", ")[2]

    client.meta.events.register_first("before-send", replace_credential)
    if auth_enabled:
        with pytest.raises(ClientError) as exc:
            client.list_functions(MaxItems=1)
        response = exc.value.response
        assert (response["Error"]["Code"], response["ResponseMetadata"]["HTTPStatusCode"]) == (code, 403)
        assert response["Error"]["Message"].startswith(message)
    else:
        assert "Functions" in client.list_functions(MaxItems=1)

def test_lambda_delete_function(lam):
    lam.create_function(
        FunctionName="lam-to-delete",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    lam.delete_function(FunctionName="lam-to-delete")
    with pytest.raises(ClientError) as exc:
        lam.get_function(FunctionName="lam-to-delete")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_lambda_invoke(lam):
    lam.create_function(
        FunctionName="lam-invoke-test",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    resp = lam.invoke(
        FunctionName="lam-invoke-test",
        Payload=json.dumps({"hello": "world"}),
    )
    assert resp["StatusCode"] == 200
    payload = json.loads(resp["Payload"].read())
    assert payload["statusCode"] == 200
    assert payload["body"] == "ok"

@pytest.mark.parametrize("function_name,expected", [
    ("my-function", ("my-function", None)),
    ("my-function:v1", ("my-function", "v1")),
    ("123456789012:function:my-function", ("my-function", None)),
    ("123456789012:function:my-function:v1", ("my-function", "v1")),
    ("arn:aws:lambda:us-east-1:123456789012:function:my-function", ("my-function", None)),
    ("arn:aws:lambda:us-east-1:123456789012:function:my-function:v1", ("my-function", "v1")),
])
def test_lambda_resolve_name_accepts_every_function_name_form(function_name, expected):
    """Every FunctionName form that the Invoke API accepts resolves to the function name and qualifier."""
    from ministack.services.lambda_svc import _resolve_name, _resolve_name_and_qualifier

    assert _resolve_name_and_qualifier(function_name) == expected
    assert _resolve_name(function_name) == expected[0]


def test_lambda_invoke_with_a_partial_arn(lam):
    """A partial ARN invokes the function, and a missing function is reported by its name, not the account ID."""
    fname = f"lam-partial-arn-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
                        Handler="index.handler", Code={"ZipFile": _make_zip(_LAMBDA_CODE)})
    try:
        resp = lam.invoke(FunctionName=f"000000000000:function:{fname}", Payload=b"{}")
        assert json.loads(resp["Payload"].read())["body"] == "ok"

        with pytest.raises(ClientError) as exc:
            lam.invoke(FunctionName=f"000000000000:function:{fname}-missing", Payload=b"{}")
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        assert f":function:{fname}-missing" in exc.value.response["Error"]["Message"]
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.parametrize("returned,expected", [
    ("'hello'", b'"hello"'), ("None", b"null"), ("[1, 'a']", b'[1, "a"]'), ("7", b"7"),
])
def test_lambda_invoke_payload_is_the_json_of_the_return_value(lam, returned, expected):
    fname = f"lam-json-ret-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
                        Handler="index.handler",
                        Code={"ZipFile": _make_zip(f"def handler(event, context):\n    return {returned}\n")})
    try:
        assert lam.invoke(FunctionName=fname)["Payload"].read() == expected
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_invoke_node_string_return_is_json_encoded(lam):
    with _nodejs_lambda(lam, "exports.handler = async () => 'hello';\n") as fname:
        assert lam.invoke(FunctionName=fname)["Payload"].read() == b'"hello"'

def test_lambda_invoke_async(lam):
    resp = lam.invoke(
        FunctionName="lam-invoke-test",
        InvocationType="Event",
        Payload=json.dumps({"async": True}),
    )
    assert resp["StatusCode"] == 202


@pytest.mark.serial
def test_lambda_invoke_emits_cloudwatch_metrics(lam, cw):
    """After invocation, AWS/Lambda namespace must carry Invocations + Duration
    metrics dimensioned by FunctionName. Mirrors real Lambda observability —
    the four canonical metrics (Invocations, Errors, Duration, Throttles) are
    published per call.

    Marked ``serial`` because xdist workers share one ministack container, and
    any concurrent test calling ``/_ministack/reset`` would wipe the metric
    store between our invoke and query. The function name is also UUID-suffixed
    so re-runs against a persistent store don't pick up stale datapoints.
    """
    fname = f"lam-cw-metrics-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    try:
        lam.invoke(FunctionName=fname, Payload=json.dumps({"x": 1}))
        lam.invoke(FunctionName=fname, Payload=json.dumps({"x": 2}))

        # Botocore serializes Query-protocol timestamps at whole-second
        # precision and CloudWatch EndTime is exclusive, so leave a small
        # buffer for metrics emitted in the current second.
        end = time.time() + 1
        start = end - 600
        invocations = cw.get_metric_statistics(
            Namespace="AWS/Lambda",
            MetricName="Invocations",
            Dimensions=[{"Name": "FunctionName", "Value": fname}],
            StartTime=start, EndTime=end,
            Period=60, Statistics=["Sum"],
        )
        total = sum(p["Sum"] for p in invocations["Datapoints"])
        assert total >= 2, f"expected >=2 invocations, got {total}"

        duration = cw.get_metric_statistics(
            Namespace="AWS/Lambda",
            MetricName="Duration",
            Dimensions=[{"Name": "FunctionName", "Value": fname}],
            StartTime=start, EndTime=end,
            Period=60, Statistics=["Average", "Maximum"],
        )
        assert duration["Datapoints"], "no Duration datapoints recorded"
        assert duration["Datapoints"][0]["Average"] > 0
    finally:
        lam.delete_function(FunctionName=fname)

def test_lambda_update_code(lam):
    lam.update_function_code(
        FunctionName="lam-invoke-test",
        ZipFile=_make_zip(_LAMBDA_CODE_V2),
    )
    resp = lam.invoke(
        FunctionName="lam-invoke-test",
        Payload=json.dumps({}),
    )
    payload = json.loads(resp["Payload"].read())
    assert payload["body"] == "v2"

def test_lambda_update_config(lam):
    lam.update_function_configuration(
        FunctionName="lam-invoke-test",
        Handler="index.new_handler",
        Environment={"Variables": {"MY_VAR": "my_val"}},
    )
    resp = lam.get_function(FunctionName="lam-invoke-test")
    cfg = resp["Configuration"]
    assert cfg["Handler"] == "index.new_handler"
    assert cfg["Environment"]["Variables"]["MY_VAR"] == "my_val"

    lam.update_function_configuration(
        FunctionName="lam-invoke-test",
        Handler="index.handler",
    )

def test_lambda_tags(lam):
    arn = lam.get_function(FunctionName="lam-invoke-test")["Configuration"]["FunctionArn"]
    lam.tag_resource(Resource=arn, Tags={"env": "test", "team": "backend"})
    resp = lam.list_tags(Resource=arn)
    assert resp["Tags"]["env"] == "test"
    assert resp["Tags"]["team"] == "backend"

    lam.untag_resource(Resource=arn, TagKeys=["team"])
    resp = lam.list_tags(Resource=arn)
    assert "team" not in resp["Tags"]
    assert resp["Tags"]["env"] == "test"

def test_lambda_add_permission(lam):
    lam.add_permission(
        FunctionName="lam-invoke-test",
        StatementId="allow-s3",
        Action="lambda:InvokeFunction",
        Principal="s3.amazonaws.com",
        SourceArn="arn:aws:s3:::my-bucket",
    )
    resp = lam.get_policy(FunctionName="lam-invoke-test")
    policy = json.loads(resp["Policy"])
    sids = [s["Sid"] for s in policy["Statement"]]
    assert "allow-s3" in sids

def test_lambda_list_versions(lam):
    resp = lam.list_versions_by_function(FunctionName="lam-invoke-test")
    versions = resp["Versions"]
    assert any(v["Version"] == "$LATEST" for v in versions)

def test_lambda_publish_version_of_an_unchanged_function_returns_the_latest(lam):
    """Lambda doesn't publish a version when code and configuration are unchanged."""
    name = f"lambda-publish-unchanged-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
                        Handler="index.handler", Code={"ZipFile": _region_marker_code("one")})
    try:
        first = lam.publish_version(FunctionName=name, Description="one")
        again = lam.publish_version(FunctionName=name, Description="two")
        assert (again["Version"], again["Description"]) == (first["Version"], "one")
        lam.update_function_code(FunctionName=name, ZipFile=_region_marker_code("two"))
        second = lam.publish_version(FunctionName=name)
        assert int(second["Version"]) == int(first["Version"]) + 1
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_publish_version(lam):
    resp = lam.publish_version(
        FunctionName="lam-invoke-test",
        Description="first published version",
    )
    assert resp["Version"] == "1"
    assert resp["Description"] == "first published version"
    assert "FunctionArn" in resp

    versions = lam.list_versions_by_function(FunctionName="lam-invoke-test")["Versions"]
    version_nums = [v["Version"] for v in versions]
    assert "$LATEST" in version_nums
    assert "1" in version_nums

def test_lambda_esm_sqs_comprehensive(lam, sqs):
    try:
        lam.delete_function(FunctionName="esm-comp-func")
    except ClientError:
        pass

    code = 'def handler(event, context):\n    return {"processed": len(event.get("Records", []))}\n'
    lam.create_function(
        FunctionName="esm-comp-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    q_url = sqs.create_queue(QueueName="esm-comp-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url,
        AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-comp-func",
        BatchSize=5,
        Enabled=True,
    )
    esm_uuid = resp["UUID"]
    assert resp["State"] == "Creating"  # as AWS answers CreateEventSourceMapping
    assert lam.get_event_source_mapping(UUID=esm_uuid)["State"] == "Enabled"
    assert resp["BatchSize"] == 5
    assert resp["EventSourceArn"] == q_arn

    got = lam.get_event_source_mapping(UUID=esm_uuid)
    assert got["UUID"] == esm_uuid

    listed = lam.list_event_source_mappings(FunctionName="esm-comp-func")
    assert any(e["UUID"] == esm_uuid for e in listed["EventSourceMappings"])

    lam.delete_event_source_mapping(UUID=esm_uuid)


@pytest.mark.parametrize("event_source_arn", [
    "arn:aws:sns:us-east-1:000000000000:esm-wrong-service",
    "arn:aws:sqs:us-west-2:000000000000:esm-foreign-region",
    "arn:aws:sqs:us-east-1:000000000000:",
])
def test_lambda_create_event_source_mapping_rejects_invalid_event_source_arns(lam, event_source_arn):
    fn_name = f"esm-invalid-source-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fn_name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )

    try:
        with pytest.raises(ClientError) as exc:
            lam.create_event_source_mapping(
                EventSourceArn=event_source_arn,
                FunctionName=fn_name,
                BatchSize=1,
            )

        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
        listed = lam.list_event_source_mappings(FunctionName=fn_name)["EventSourceMappings"]
        assert all(e["EventSourceArn"] != event_source_arn for e in listed)
    finally:
        lam.delete_function(FunctionName=fn_name)


def test_lambda_esm_scaling_config_round_trip(lam, sqs):
    try:
        lam.delete_function(FunctionName="esm-scaling-func")
    except ClientError:
        pass

    lam.create_function(
        FunctionName="esm-scaling-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event, context):\n    return {}\n")},
    )
    q_url = sqs.create_queue(QueueName="esm-scaling-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-scaling-func",
        BatchSize=5,
        MaximumBatchingWindowInSeconds=20,
        ScalingConfig={"MaximumConcurrency": 7},
        Enabled=True,
    )
    esm_uuid = resp["UUID"]
    assert resp["ScalingConfig"] == {"MaximumConcurrency": 7}
    assert resp["MaximumBatchingWindowInSeconds"] == 20

    got = lam.get_event_source_mapping(UUID=esm_uuid)
    assert got["ScalingConfig"] == {"MaximumConcurrency": 7}

    listed = lam.list_event_source_mappings(FunctionName="esm-scaling-func")
    entry = next(e for e in listed["EventSourceMappings"] if e["UUID"] == esm_uuid)
    assert entry["ScalingConfig"] == {"MaximumConcurrency": 7}

    updated = lam.update_event_source_mapping(
        UUID=esm_uuid, ScalingConfig={"MaximumConcurrency": 50},
    )
    assert updated["ScalingConfig"] == {"MaximumConcurrency": 50}

    lam.delete_event_source_mapping(UUID=esm_uuid)

def test_lambda_esm_no_scaling_config_omits_field(lam, sqs):
    try:
        lam.delete_function(FunctionName="esm-noscaling-func")
    except ClientError:
        pass

    lam.create_function(
        FunctionName="esm-noscaling-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event, context):\n    return {}\n")},
    )
    q_url = sqs.create_queue(QueueName="esm-noscaling-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn, FunctionName="esm-noscaling-func", BatchSize=5,
    )
    assert "ScalingConfig" not in resp

    lam.delete_event_source_mapping(UUID=resp["UUID"])

def test_lambda_sqs_esm_refused_when_visibility_timeout_is_below_function_timeout(lam, sqs):
    """AWS (Lambda SQS docs, real-AWS check in aws-emulator-evaluation-suite): the queue visibility timeout
    must be at least the function timeout."""
    name = f"esm-vis-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": _make_zip("def handler(e, c):\n    return {}\n")}, Timeout=5)
    url = sqs.create_queue(QueueName=name, Attributes={"VisibilityTimeout": "2"})["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    try:
        with pytest.raises(ClientError) as exc:
            lam.create_event_source_mapping(EventSourceArn=arn, FunctionName=name, BatchSize=1)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
        assert exc.value.response["Error"]["Message"] == (
            "Queue visibility timeout: 2 seconds is less than Function timeout: 5 seconds")
        assert lam.list_event_source_mappings(FunctionName=name)["EventSourceMappings"] == []
    finally:
        lam.delete_function(FunctionName=name)
        sqs.delete_queue(QueueUrl=url)


def test_lambda_esm_batch_size_out_of_range_rejected(lam, sqs):
    """As captured on AWS: BatchSize outside 1 to 10000 is refused on create and update, and the mapping keeps
    its value; an SQS mapping over 10 records needs a batching window."""
    raw = boto3.client("lambda", endpoint_url=lam.meta.endpoint_url, region_name=lam.meta.region_name,
                       aws_access_key_id="test", aws_secret_access_key="test",
                       config=Config(parameter_validation=False))
    fname = f"esm-batchsize-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": _make_zip("def handler(event, context):\n    return {}\n")})
    q_url = sqs.create_queue(QueueName=fname)["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    uuid = None
    try:
        for size, constraint in ((0, "greater than or equal to 1"), (-1, "greater than or equal to 1"),
                                 (10001, "less than or equal to 10000")):
            message = (f"1 validation error detected: Value '{size}' at 'batchSize' failed to satisfy constraint: "
                       f"Member must have value {constraint}")
            with pytest.raises(ClientError) as exc:
                raw.create_event_source_mapping(EventSourceArn=q_arn, FunctionName=fname, BatchSize=size)
            assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
                "ValidationException", message)
        with pytest.raises(ClientError) as exc:
            lam.create_event_source_mapping(EventSourceArn=q_arn, FunctionName=fname, BatchSize=11)
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
        assert exc.value.response["Error"]["Message"] == (
            "Maximum batch window in seconds must be greater than 0 if maximum batch size is greater than 10")
        uuid = lam.create_event_source_mapping(EventSourceArn=q_arn, FunctionName=fname, BatchSize=5)["UUID"]
        with pytest.raises(ClientError) as exc:
            raw.update_event_source_mapping(UUID=uuid, BatchSize=0)
        assert exc.value.response["Error"]["Code"] == "ValidationException"
        assert lam.get_event_source_mapping(UUID=uuid)["BatchSize"] == 5
    finally:
        if uuid:
            lam.delete_event_source_mapping(UUID=uuid)
        lam.delete_function(FunctionName=fname)
        sqs.delete_queue(QueueUrl=q_url)


@pytest.mark.parametrize("bad_value", [1, 1001])
def test_lambda_esm_scaling_config_out_of_range_rejected(lam, sqs, bad_value):
    import urllib.error
    import urllib.request

    try:
        lam.delete_function(FunctionName="esm-badscaling-func")
    except ClientError:
        pass

    lam.create_function(
        FunctionName="esm-badscaling-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event, context):\n    return {}\n")},
    )
    q_url = sqs.create_queue(QueueName="esm-badscaling-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    payload = json.dumps({
        "EventSourceArn": q_arn,
        "FunctionName": "esm-badscaling-func",
        "ScalingConfig": {"MaximumConcurrency": bad_value},
    }).encode()
    req = urllib.request.Request(
        f"{_endpoint}/2015-03-31/event-source-mappings",
        data=payload,
        headers={
            "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/lambda/aws4_request",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        urllib.request.urlopen(req)
        assert False, "Expected a ValidationException error response"
    except urllib.error.HTTPError as e:
        assert e.code == 400
        body = json.loads(e.read())
        assert body.get("__type") == "ValidationException", body

def test_lambda_esm_scaling_config_rejected_on_non_sqs(lam, kin):
    """ScalingConfig is Amazon SQS-only; setting it on a Kinesis (or any non-SQS)
    event source must be rejected, not silently accepted — #1029."""
    fname = "esm-scaling-nonsqs-func"
    stream = "esm-scaling-nonsqs-stream"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    try:
        kin.delete_stream(StreamName=stream, EnforceConsumerDeletion=True)
    except ClientError:
        pass
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    kin.create_stream(StreamName=stream, ShardCount=1)
    stream_arn = kin.describe_stream(StreamName=stream)["StreamDescription"]["StreamARN"]
    with pytest.raises(ClientError) as exc:
        lam.create_event_source_mapping(
            EventSourceArn=stream_arn, FunctionName=fname,
            StartingPosition="LATEST",
            ScalingConfig={"MaximumConcurrency": 10},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"


def test_lambda_esm_filter_criteria_stored_on_create(lam, sqs):
    """FilterCriteria specified at CreateEventSourceMapping must be echoed
    back by GetEventSourceMapping — it was silently dropped before this fix."""
    try:
        lam.delete_function(FunctionName="esm-fc-func")
    except ClientError:
        pass
    lam.create_function(
        FunctionName="esm-fc-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    q_url = sqs.create_queue(QueueName="esm-fc-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    fc = {"Filters": [{"Pattern": json.dumps({"body": {"type": ["order"]}})}]}
    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-fc-func",
        FilterCriteria=fc,
    )
    esm_uuid = resp["UUID"]
    assert resp.get("FilterCriteria") == fc, "FilterCriteria must be in create response"

    got = lam.get_event_source_mapping(UUID=esm_uuid)
    assert got.get("FilterCriteria") == fc, "FilterCriteria must survive a GetEventSourceMapping round-trip"

    lam.delete_event_source_mapping(UUID=esm_uuid)



@pytest.mark.parametrize(("pattern", "refused"), [
    ("{bad", True),
    (json.dumps({"body": {"status": "active"}}), True),
    ("{}", True),
    (json.dumps({"body": {"status": []}}), True),
    (json.dumps({"body": {"status": [{"nope": "x"}]}}), True),
    (json.dumps({"body": {"status": [{"exists": "yes"}]}}), True),
    (json.dumps({"body": {"status": [{"wildcard": "act*"}]}}), False),
    (json.dumps({"body": {"$or": [{"a": ["1"]}, {"b": ["2"]}]}}), False),
])
def test_lambda_esm_refuses_invalid_filter_pattern(lam, sqs, pattern, refused):
    """CreateEventSourceMapping and UpdateEventSourceMapping refuse what EventBridge refuses (eu-north-1)."""
    fn = f"esm-badfc-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=fn, Runtime="python3.12", Role=_LAMBDA_ROLE,
                        Handler="index.handler", Code={"ZipFile": _make_zip(_LAMBDA_CODE)})
    q_url = sqs.create_queue(QueueName=fn)["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    fc = {"Filters": [{"Pattern": pattern}]}
    try:
        if refused:
            with pytest.raises(ClientError) as exc:
                lam.create_event_source_mapping(EventSourceArn=q_arn, FunctionName=fn, FilterCriteria=fc)
            assert exc.value.response["Error"] == {"Code": "InvalidParameterValueException",
                                                   "Message": "Invalid filter pattern definition."}
            esm_uuid = lam.create_event_source_mapping(EventSourceArn=q_arn, FunctionName=fn)["UUID"]
            with pytest.raises(ClientError) as exc:
                lam.update_event_source_mapping(UUID=esm_uuid, FilterCriteria=fc)
            assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
            assert "FilterCriteria" not in lam.get_event_source_mapping(UUID=esm_uuid)
        else:
            esm_uuid = lam.create_event_source_mapping(EventSourceArn=q_arn, FunctionName=fn, FilterCriteria=fc)["UUID"]
            assert lam.get_event_source_mapping(UUID=esm_uuid)["FilterCriteria"] == fc
        lam.delete_event_source_mapping(UUID=esm_uuid)
    finally:
        lam.delete_function(FunctionName=fn)
        sqs.delete_queue(QueueUrl=q_url)


def test_lambda_event_source_mapping_rejects_missing_function_qualifier(lam, sqs):
    fn_name = f"esm-missing-qualifier-{_uuid_mod.uuid4().hex[:8]}"
    created = lam.create_function(
        FunctionName=fn_name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    q_url = sqs.create_queue(QueueName=f"esm-missing-qualifier-{_uuid_mod.uuid4().hex[:8]}")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    missing_qualified_arn = f"{created['FunctionArn']}:missing"
    esm_uuid = None
    try:
        with pytest.raises(ClientError) as create_exc:
            lam.create_event_source_mapping(
                EventSourceArn=q_arn,
                FunctionName=missing_qualified_arn,
                BatchSize=1,
            )
        assert create_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        esm = lam.create_event_source_mapping(
            EventSourceArn=q_arn,
            FunctionName=fn_name,
            BatchSize=1,
        )
        esm_uuid = esm["UUID"]
        with pytest.raises(ClientError) as update_exc:
            lam.update_event_source_mapping(
                UUID=esm_uuid,
                FunctionName=missing_qualified_arn,
            )
        assert update_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        got = lam.get_event_source_mapping(UUID=esm_uuid)
        assert got["FunctionArn"] == created["FunctionArn"]
    finally:
        if esm_uuid:
            lam.delete_event_source_mapping(UUID=esm_uuid)
        lam.delete_function(FunctionName=fn_name)
        sqs.delete_queue(QueueUrl=q_url)


def test_lambda_esm_sqs_failure_respects_visibility_timeout(lam, sqs):
    """On Lambda failure, the message should remain in-flight until VisibilityTimeout expires."""
    import io
    import zipfile as zf

    for fn in ("esm-fail-func",):
        try:
            lam.delete_function(FunctionName=fn)
        except Exception:
            pass

    code = b"def handler(event, context):\n    raise Exception('boom')\n"
    buf = io.BytesIO()
    with zf.ZipFile(buf, "w") as z:
        z.writestr("index.py", code)

    lam.create_function(
        FunctionName="esm-fail-func",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
        Timeout=3,
    )

    q_url = sqs.create_queue(
        QueueName="esm-fail-queue",
        Attributes={"VisibilityTimeout": "30"},
    )["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    resp = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-fail-func",
        BatchSize=1,
        Enabled=True,
    )
    esm_uuid = resp["UUID"]

    sqs.send_message(QueueUrl=q_url, MessageBody="trigger-failure")

    # Wait until the mapping has taken the message (an SQS mapping has no LastProcessingResult)
    for _ in range(40):
        time.sleep(0.5)
        attrs = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["ApproximateNumberOfMessagesNotVisible"])
        if int(attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) >= 1:
            break
    else:
        pytest.fail("ESM did not receive the message in time")

    # Disable ESM immediately after failure confirmed
    lam.update_event_source_mapping(UUID=esm_uuid, Enabled=False)

    # Message should be invisible (VisibilityTimeout=30s, and ESM just received it)
    msgs = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=1, WaitTimeSeconds=0)
    assert not msgs.get("Messages"), "Message should be invisible during VisibilityTimeout after failed ESM invoke"

    lam.delete_event_source_mapping(UUID=esm_uuid)


def test_lambda_esm_sqs_report_batch_item_failures(lam, sqs):
    """ReportBatchItemFailures: failed messages stay on queue and reach DLQ."""
    for fn in ("esm-partial-func",):
        try:
            lam.delete_function(FunctionName=fn)
        except Exception:
            pass

    # Handler reports ALL messages as failed
    code = (
        "import json\n"
        "def handler(event, context):\n"
        "    failures = []\n"
        "    for r in event.get('Records', []):\n"
        "        failures.append({'itemIdentifier': r['messageId']})\n"
        "    return {'batchItemFailures': failures}\n"
    )
    lam.create_function(
        FunctionName="esm-partial-func",
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
        Timeout=1,
    )

    # DLQ + main queue with maxReceiveCount=1
    dlq_url = sqs.create_queue(QueueName="esm-partial-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(
        QueueUrl=dlq_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    q_url = sqs.create_queue(
        QueueName="esm-partial-queue",
        Attributes={
            "VisibilityTimeout": "1",
            "RedrivePolicy": json.dumps({
                "deadLetterTargetArn": dlq_arn,
                "maxReceiveCount": "1",
            }),
        },
    )["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    esm = lam.create_event_source_mapping(
        EventSourceArn=q_arn,
        FunctionName="esm-partial-func",
        FunctionResponseTypes=["ReportBatchItemFailures"],
        BatchSize=1,
        Enabled=True,
    )
    esm_uuid = esm["UUID"]
    assert "ReportBatchItemFailures" in esm["FunctionResponseTypes"]

    sqs.send_message(QueueUrl=q_url, MessageBody="partial-fail-test")

    # Wait for ESM to process and message to land in DLQ
    dlq_count = 0
    for _ in range(30):
        time.sleep(1)
        attrs = sqs.get_queue_attributes(
            QueueUrl=dlq_url,
            AttributeNames=["ApproximateNumberOfMessages"],
        )
        dlq_count = int(attrs["Attributes"]["ApproximateNumberOfMessages"])
        if dlq_count >= 1:
            break

    lam.update_event_source_mapping(UUID=esm_uuid, Enabled=False)
    lam.delete_event_source_mapping(UUID=esm_uuid)

    assert dlq_count >= 1, (
        f"Message should have reached DLQ after partial failure, "
        f"but DLQ has {dlq_count} messages"
    )


def test_lambda_warm_start(lam, apigw):
    """Warm worker via API Gateway execute-api: module-level state persists across invocations."""
    import urllib.request as _urlreq

    fname = f"intg-warm-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        b"import time\n"
        b"_boot_time = time.time()\n"
        b"def handler(event, context):\n"
        b"    return {'statusCode': 200, 'body': str(_boot_time)}\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )
    api_id = apigw.create_api(Name=f"warm-api-{fname}", ProtocolType="HTTP")["ApiId"]
    int_id = apigw.create_integration(
        ApiId=api_id,
        IntegrationType="AWS_PROXY",
        IntegrationUri=f"arn:aws:lambda:us-east-1:000000000000:function:{fname}",
        PayloadFormatVersion="2.0",
    )["IntegrationId"]
    apigw.create_route(ApiId=api_id, RouteKey="GET /ping", Target=f"integrations/{int_id}")
    apigw.create_stage(ApiId=api_id, StageName="$default")

    def call():
        req = _urlreq.Request(
            f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/$default/ping",
            method="GET",
        )
        req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
        return _urlreq.urlopen(req).read().decode()

    # The generated execute-api subdomain is not in DNS; only the literal
    # endpoint host is. patch_endpoint_dns maps *.{host} onto it.
    with patch_endpoint_dns():
        t1 = call()  # cold start — spawns worker, imports module
        t2 = call()  # warm — reuses worker, same module state
    assert t1 == t2, f"Warm worker should reuse module state: {t1} != {t2}"

    apigw.delete_api(ApiId=api_id)
    lam.delete_function(FunctionName=fname)

def test_lambda_invoke_log_includes_user_output_and_traceback_on_error(lam):
    """When a handler prints then raises, the decoded LogResult tail must contain
    BOTH the user output AND the exception traceback. Regression for the
    error-path log drop where only the traceback was returned."""
    fname = f"lam-log-err-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    print('user-step-1')\n"
        "    print('user-step-2')\n"
        "    raise ValueError('boom-from-handler')\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        import base64 as _b64
        resp = lam.invoke(
            FunctionName=fname,
            Payload=json.dumps({}),
            LogType="Tail",
        )
        assert resp.get("FunctionError") == "Unhandled"
        log_b64 = resp.get("LogResult", "")
        assert log_b64, "LogResult should be present when LogType=Tail"
        decoded = _b64.b64decode(log_b64).decode("utf-8", errors="replace")
        assert "user-step-1" in decoded, f"user print missing from log: {decoded!r}"
        assert "user-step-2" in decoded, f"second user print missing from log: {decoded!r}"
        assert "ValueError" in decoded or "boom-from-handler" in decoded, \
            f"traceback missing from log: {decoded!r}"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_uncaught_exception_is_unhandled_function_error(lam):
    """An uncaught exception in the handler must surface FunctionError=Unhandled
    (real AWS reserves Handled for errors the runtime reports as handled), with
    an error-shaped payload. This pins the default local executor, which already
    behaved this way — it is the contract the docker/RIE classifier was corrected
    to match, and the docker path is pinned by the LAMBDA_EXECUTOR=docker variant
    below plus the _classify_function_error unit tests."""
    fname = f"lam-unhandled-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    raise TypeError('bad-type-from-handler')\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
        assert resp["StatusCode"] == 200
        assert resp.get("FunctionError") == "Unhandled", resp.get("FunctionError")
        payload = json.loads(resp["Payload"].read())
        assert isinstance(payload, dict), payload
        assert payload.get("errorType"), payload
        assert "bad-type-from-handler" in payload.get("errorMessage", ""), payload
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() == "docker",
    reason="docker/RIE path cannot distinguish a returned error-shaped dict "
           "from a Go-style runtime error without the RIE header; it reports "
           "Unhandled there, erring towards the 502-for-Unhandled contract",
)
def test_lambda_returned_error_shaped_dict_is_not_a_function_error(lam):
    """A handler that *returns* an {errorType, errorMessage} dict without raising
    produced a normal successful invocation on real AWS: the dict is just the
    payload and NO X-Amz-Function-Error header is set."""
    fname = f"lam-errshape-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    return {'errorType': 'X', 'errorMessage': 'y'}\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, resp.get("FunctionError")
        payload = json.loads(resp["Payload"].read())
        assert payload == {"errorType": "X", "errorMessage": "y"}
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
def test_lambda_docker_uncaught_exception_is_unhandled_function_error(lam):
    """Docker/RIE executor variant: the RIE does not set an error header in
    practice, so the classifier must recognise the runtime's uncaught-exception
    payload shape ({errorType, errorMessage, stackTrace}, no statusCode) as
    Unhandled rather than defaulting to Handled."""
    fname = f"lam-docker-unhandled-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    raise TypeError('bad-type-from-docker-handler')\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
        assert resp["StatusCode"] == 200
        assert resp.get("FunctionError") == "Unhandled", resp.get("FunctionError")
        payload = json.loads(resp["Payload"].read())
        assert payload.get("errorType") == "TypeError", payload
        assert payload.get("stackTrace"), payload
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_warm_invoke_with_stderr_logging(lam):
    """Warm invoke should succeed repeatedly even when the worker writes to stderr."""
    fname = f"lam-warm-stderr-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "import sys\n"
        "def handler(event, context):\n"
        "    print(f'log:{event.get(\"n\", 0)}')\n"
        "    return {'statusCode': 200, 'value': event.get('n', 0)}\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        first = lam.invoke(FunctionName=fname, Payload=json.dumps({"n": 1}))
        second = lam.invoke(FunctionName=fname, Payload=json.dumps({"n": 2}))

        assert first["StatusCode"] == 200
        assert second["StatusCode"] == 200
        assert json.loads(first["Payload"].read())["value"] == 1
        assert json.loads(second["Payload"].read())["value"] == 2
    finally:
        lam.delete_function(FunctionName=fname)

def test_lambda_nodejs_create_and_invoke(lam):
    lam.create_function(
        FunctionName="lam-node-basic",
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(_NODE_CODE, "index.js")},
    )
    resp = lam.invoke(
        FunctionName="lam-node-basic",
        Payload=json.dumps({"name": "ministack"}),
    )
    assert resp["StatusCode"] == 200
    payload = json.loads(resp["Payload"].read())
    assert payload["statusCode"] == 200
    body = json.loads(payload["body"])
    assert body["hello"] == "ministack"

def test_lambda_nodejs22_runtime(lam):
    lam.create_function(
        FunctionName="lam-node22",
        Runtime="nodejs22.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(_NODE_CODE, "index.js")},
    )
    resp = lam.invoke(FunctionName="lam-node22", Payload=json.dumps({"name": "v22"}))
    assert resp["StatusCode"] == 200
    payload = json.loads(resp["Payload"].read())
    assert payload["statusCode"] == 200

def test_lambda_nodejs_update_code(lam):
    v2 = (
        "exports.handler = async (event) => {"
        " return { statusCode: 200, body: 'v2' }; };"
    )
    lam.update_function_code(
        FunctionName="lam-node-basic",
        ZipFile=_make_zip_js(v2, "index.js"),
    )
    resp = lam.invoke(FunctionName="lam-node-basic", Payload=b"{}")
    assert resp["StatusCode"] == 200
    payload = json.loads(resp["Payload"].read())
    assert payload["body"] == "v2"

def test_lambda_create_from_s3(lam, s3):
    bucket = "lambda-code-bucket"
    s3.create_bucket(Bucket=bucket)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", "def handler(event, context): return {'s3': True}")
    s3.put_object(Bucket=bucket, Key="fn.zip", Body=buf.getvalue())

    lam.create_function(
        FunctionName="lam-s3-code",
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"S3Bucket": bucket, "S3Key": "fn.zip"},
    )
    resp = lam.invoke(FunctionName="lam-s3-code", Payload=b"{}")
    assert resp["StatusCode"] == 200
    assert json.loads(resp["Payload"].read())["s3"] is True

_NOT_A_ZIP = b"this is not a zipfile, just a random string"
_UNZIP_MSG = "Could not unzip uploaded file. Please check your file, then try to upload again."


def _refused_package_errors(lam, s3, package, tag):
    """The error each operation answers to ``package``; UpdateFunctionCode reads it from S3."""
    bucket = "lambda-code-bucket"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key=f"{tag}-ok.zip", Body=_make_zip("def handler(event, context): return 1"))
    s3.put_object(Bucket=bucket, Key=f"{tag}-bad.zip", Body=package)
    created = lam.create_function(
        FunctionName=f"lam-{tag}-update", Runtime="python3.11", Role=_LAMBDA_ROLE, Handler="index.handler",
        Code={"S3Bucket": bucket, "S3Key": f"{tag}-ok.zip"},
    )
    calls = (
        lambda: lam.create_function(FunctionName=f"lam-{tag}-create", Runtime="python3.11", Role=_LAMBDA_ROLE,
                                    Handler="index.handler", Code={"ZipFile": package}),
        lambda: lam.update_function_code(FunctionName=f"lam-{tag}-update", S3Bucket=bucket, S3Key=f"{tag}-bad.zip"),
        lambda: lam.publish_layer_version(LayerName=f"lam-{tag}-layer", Content={"ZipFile": package}),
    )
    errors = []
    for call in calls:
        with pytest.raises(ClientError) as exc:
            call()
        errors.append(exc.value.response["Error"])
    # a refused update keeps the previous code, revision and modification time
    after = lam.get_function_configuration(FunctionName=f"lam-{tag}-update")
    assert {k: after[k] for k in ("CodeSha256", "RevisionId", "LastModified")} == {
        k: created[k] for k in ("CodeSha256", "RevisionId", "LastModified")}
    return errors


def test_lambda_rejects_a_package_that_is_not_a_zip(lam, s3):
    errors = _refused_package_errors(lam, s3, _NOT_A_ZIP, "notzip")
    assert [(e["Code"], e["Message"]) for e in errors] == [("InvalidParameterValueException", _UNZIP_MSG)] * 3


def test_lambda_rejects_an_empty_package(lam, s3):
    errors = _refused_package_errors(lam, s3, b"", "empty")
    assert [(e["Code"], e["Message"]) for e in errors] == [("InvalidParameterValueException", _UNZIP_MSG)] * 3


def test_lambda_update_code_from_s3(lam, s3):
    bucket = "lambda-code-bucket"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", "def handler(event, context): return {'v': 's3v2'}")
    s3.put_object(Bucket=bucket, Key="fn-v2.zip", Body=buf.getvalue())

    lam.update_function_code(
        FunctionName="lam-s3-code",
        S3Bucket=bucket,
        S3Key="fn-v2.zip",
    )
    resp = lam.invoke(FunctionName="lam-s3-code", Payload=b"{}")
    assert json.loads(resp["Payload"].read())["v"] == "s3v2"

def test_lambda_update_code_s3_missing_returns_error(lam):
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError) as exc:
        lam.update_function_code(
            FunctionName="lam-s3-code",
            S3Bucket="lambda-code-bucket",
            S3Key="does-not-exist.zip",
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

def test_lambda_publish_version_with_create(lam):
    code = "def handler(event, context): return {'ver': 1}"
    try:
        lam.get_function(FunctionName="lam-versioned-pub")
    except Exception:
        lam.create_function(
            FunctionName="lam-versioned-pub",
            Runtime="python3.11",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip(code)},
            Publish=True,
        )
    resp = lam.list_versions_by_function(FunctionName="lam-versioned-pub")
    versions = [v["Version"] for v in resp["Versions"]]
    assert any(v != "$LATEST" for v in versions)

def test_lambda_update_code_publish_version(lam):
    # Ensure function exists (may have been cleaned up)
    try:
        lam.get_function(FunctionName="lam-versioned")
    except Exception:
        lam.create_function(
            FunctionName="lam-versioned",
            Runtime="python3.11",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip("def handler(event, context): return {'ver': 1}")},
            Publish=True,
        )
    v2 = "def handler(event, context): return {'ver': 2}"
    lam.update_function_code(
        FunctionName="lam-versioned",
        ZipFile=_make_zip(v2),
        Publish=True,
    )
    resp = lam.list_versions_by_function(FunctionName="lam-versioned")
    versions = [v["Version"] for v in resp["Versions"] if v["Version"] != "$LATEST"]
    assert len(versions) >= 1

def test_lambda_publish_on_create_and_update_leaves_latest_unpublished(lam):
    name = "lam-publish-leaves-latest"
    created = lam.create_function(
        FunctionName=name,
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event, context): return 1")},
        Publish=True,
    )
    assert created["Version"] == "1"
    lam.update_function_code(FunctionName=name, ZipFile=_make_zip("def handler(event, context): return 2"), Publish=True)
    versions = [v["Version"] for v in lam.list_versions_by_function(FunctionName=name)["Versions"]]
    assert versions == ["$LATEST", "1", "2"]
    assert lam.get_function_configuration(FunctionName=name)["Version"] == "$LATEST"

def test_lambda_nodejs_promise_handler(lam):
    code = (
        "exports.handler = (event) => Promise.resolve({ promise: true, val: event.x });"
    )
    lam.create_function(
        FunctionName="lam-node-promise",
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(code, "index.js")},
    )
    resp = lam.invoke(FunctionName="lam-node-promise", Payload=json.dumps({"x": 42}))
    payload = json.loads(resp["Payload"].read())
    assert payload["promise"] is True
    assert payload["val"] == 42

def test_lambda_nodejs_callback_handler(lam):
    code = (
        "exports.handler = (event, context, cb) => cb(null, { cb: true, val: event.y });"
    )
    lam.create_function(
        FunctionName="lam-node-cb",
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(code, "index.js")},
    )
    resp = lam.invoke(FunctionName="lam-node-cb", Payload=json.dumps({"y": 7}))
    payload = json.loads(resp["Payload"].read())
    assert payload["cb"] is True
    assert payload["val"] == 7


def test_lambda_nodejs24_refuses_a_callback_handler(lam):
    """AWS's Node.js 24 runtime refuses a handler that takes a callback (aws-lambda-nodejs-runtime-interface-client,
    callback-deprecation.ts); Node.js 20 still runs it (test_lambda_nodejs_callback_handler)."""
    code = "exports.handler = (event, context, cb) => cb(null, { cb: true });"
    with _nodejs_lambda(lam, code, prefix="lam-node24-cb", runtime="nodejs24.x") as fname:
        resp, payload = _invoke_lambda_payload(lam, fname)
        assert resp["FunctionError"] == "Unhandled"
        assert payload["errorType"] == "Runtime.CallbackHandlerDeprecated"
        assert payload["errorMessage"].startswith(
            "ERROR: AWS Lambda has removed support for callback-based function handlers starting with Node.js 24.")


def test_lambda_nodejs_fd_write_sync_invoke_succeeds(lam):
    """fs.writeSync(1) logging must not fail the invocation (issue #1093)."""
    code = (
        "exports.handler = async () => {\n"
        "  require('fs').writeSync(1, 'hi\\n');\n"
        "  return { ok: true };\n"
        "};\n"
    )
    with _nodejs_lambda(lam, code, prefix="lam-node-fdsync") as fname:
        resp, payload = _invoke_lambda_payload(lam, fname)
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp
        assert payload == {"ok": True}


def test_lambda_nodejs_fd_write_sync_warm_reinvoke(lam):
    """Warm re-invoke after fd-1 logging must keep returning the handler result."""
    code = (
        "let n = 0;\n"
        "exports.handler = async () => {\n"
        "  require('fs').writeSync(1, 'tick\\n');\n"
        "  return { count: ++n };\n"
        "};\n"
    )
    with _nodejs_lambda(lam, code, prefix="lam-node-fdsync-warm") as fname:
        first, body1 = _invoke_lambda_payload(lam, fname)
        second, body2 = _invoke_lambda_payload(lam, fname)
        assert "FunctionError" not in first
        assert "FunctionError" not in second
        assert body1 == {"count": 1}
        assert body2 == {"count": 2}


def test_lambda_nodejs_pino_style_json_log_invoke_succeeds(lam):
    """Structured JSON logs on fd 1 (pino sync) must not break invoke."""
    import base64

    marker = f"PINO-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "exports.handler = async () => {\n"
        f"  require('fs').writeSync(1, JSON.stringify({{level:30,msg:'{marker}'}}) + '\\n');\n"
        "  return { ok: true };\n"
        "};\n"
    )
    with _nodejs_lambda(lam, code, prefix="lam-node-pino") as fname:
        resp, payload = _invoke_lambda_payload(lam, fname, LogType="Tail")
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp
        assert payload == {"ok": True}

        log_result = resp.get("LogResult", "")
        assert log_result, "stdout logging should appear in execution logs"
        decoded = base64.b64decode(log_result).decode("utf-8")
        assert marker in decoded


def test_lambda_nodejs_fd_write_sync_no_log_type(lam):
    """Default invoke must return the handler payload even when fd 1 is written."""
    code = (
        "exports.handler = async () => {\n"
        "  require('fs').writeSync(1, 'noise\\n');\n"
        "  return { ok: true };\n"
        "};\n"
    )
    with _nodejs_lambda(lam, code, prefix="lam-node-fdsync-notail") as fname:
        resp, payload = _invoke_lambda_payload(lam, fname)
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp
        assert payload == {"ok": True}


def test_lambda_nodejs_fd_write_and_console_log_invoke_succeeds(lam):
    """console.log and fd-1 writes in one handler must both work."""
    import base64

    marker = f"MIXED-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "exports.handler = async () => {\n"
        f"  console.log('{marker}-console');\n"
        "  require('fs').writeSync(1, 'sync-line\\n');\n"
        "  return { mixed: true };\n"
        "};\n"
    )
    with _nodejs_lambda(lam, code, prefix="lam-node-mixed-log") as fname:
        resp, payload = _invoke_lambda_payload(lam, fname, LogType="Tail")
        assert "FunctionError" not in resp
        assert payload == {"mixed": True}
        decoded = base64.b64decode(resp["LogResult"]).decode("utf-8")
        assert marker in decoded
        assert "sync-line" in decoded


def test_lambda_nodejs_env_vars_at_spawn(lam):
    """Lambda env vars are available at process startup (NODE_OPTIONS, etc.)."""
    code = (
        "exports.handler = async (event) => ({"
        " myVar: process.env.MY_CUSTOM_VAR,"
        " region: process.env.AWS_REGION"
        "});"
    )
    lam.create_function(
        FunctionName="lam-node-env-spawn",
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(code, "index.js")},
        Environment={"Variables": {"MY_CUSTOM_VAR": "from-spawn"}},
    )
    resp = lam.invoke(FunctionName="lam-node-env-spawn", Payload=b"{}")
    payload = json.loads(resp["Payload"].read())
    assert payload["myVar"] == "from-spawn"

def test_lambda_python_env_vars_at_spawn(lam):
    """Python Lambda env vars are available at process startup."""
    code = (
        "import os\n"
        "def handler(event, context):\n"
        "    return {'myVar': os.environ.get('MY_PY_VAR', 'missing')}\n"
    )
    lam.create_function(
        FunctionName="lam-py-env-spawn",
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
        Environment={"Variables": {"MY_PY_VAR": "from-spawn-py"}},
    )
    resp = lam.invoke(FunctionName="lam-py-env-spawn", Payload=b"{}")
    payload = json.loads(resp["Payload"].read())
    assert payload["myVar"] == "from-spawn-py"

def test_lambda_standard_runtime_env_vars_injected(lam):
    """Warm-worker Lambdas must inject the same env vars as the Docker
    execution path (lambda_svc.py:_execute_function_docker), which in turn
    matches the standard AWS Lambda runtime environment per AWS docs:
      https://docs.aws.amazon.com/lambda/latest/dg/configuration-envvars.html

    This is the regression test for the warm-worker env var gap.  The vars
    asserted below are the full set the Docker path injects — any var the
    Docker path sets but the warm-worker doesn't is a divergence bug.
    """
    code = (
        "import os\n"
        "def handler(event, context):\n"
        "    keys = [\n"
        "        'AWS_REGION', 'AWS_DEFAULT_REGION',\n"
        "        'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN',\n"
        "        'AWS_LAMBDA_FUNCTION_NAME', 'AWS_LAMBDA_FUNCTION_MEMORY_SIZE',\n"
        "        'AWS_LAMBDA_FUNCTION_VERSION', 'AWS_LAMBDA_LOG_STREAM_NAME',\n"
        "        'AWS_ENDPOINT_URL',\n"
        "    ]\n"
        "    return {k: os.environ.get(k, '<UNSET>') for k in keys}\n"
    )
    name = f"lam-runtime-env-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    resp = lam.invoke(FunctionName=name, Payload=b"{}")
    payload = json.loads(resp["Payload"].read())

    # Vars that must be non-empty (AWS spec requires a value).
    must_be_nonempty = [
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_LAMBDA_FUNCTION_NAME",
        "AWS_LAMBDA_FUNCTION_MEMORY_SIZE",
        "AWS_LAMBDA_FUNCTION_VERSION",
        "AWS_LAMBDA_LOG_STREAM_NAME",
        "AWS_ENDPOINT_URL",
    ]
    for key in must_be_nonempty:
        val = payload.get(key, "<UNSET>")
        assert val and val != "<UNSET>", (
            f"{key} must be set and non-empty (got {val!r}). "
            f"The Docker execution path sets this; warm-worker must too."
        )

    # AWS_SESSION_TOKEN must be PRESENT (set in the env) but may be empty
    # when no session creds are configured.  Real AWS sets it to the role
    # session token; Ministack mirrors what the host process has, defaulting
    # to "".  The key matters because boto3's credential chain checks for
    # its presence.
    assert payload.get("AWS_SESSION_TOKEN", "<UNSET>") != "<UNSET>", (
        "AWS_SESSION_TOKEN must be present in the env (may be empty string). "
        "boto3's credential chain looks for this key explicitly."
    )

    # Function-identity vars must match the configured function.
    assert payload["AWS_LAMBDA_FUNCTION_NAME"] == name, (
        f"AWS_LAMBDA_FUNCTION_NAME must equal the function name "
        f"(got {payload['AWS_LAMBDA_FUNCTION_NAME']!r}, expected {name!r})"
    )
    # MEMORY_SIZE defaults to 128 in CreateFunction when unspecified.
    assert payload["AWS_LAMBDA_FUNCTION_MEMORY_SIZE"] == "128"
    # VERSION defaults to $LATEST for unpublished functions.
    assert payload["AWS_LAMBDA_FUNCTION_VERSION"] == "$LATEST"

def test_lambda_function_env_overrides_endpoint_url(lam):
    """Function ``Environment.Variables.AWS_ENDPOINT_URL`` wins over the
    host process value, matching real AWS Lambda behavior.

    Real AWS does not inject ``AWS_ENDPOINT_URL`` — it is an SDK/testing
    convention — so a function-level value is the user's authoritative
    configuration and must not be silently overridden by MiniStack.
    Precedence is: function Environment.Variables → host AWS_ENDPOINT_URL
    → MiniStack's internal default.
    """
    code = (
        "import os\n"
        "def handler(event, context):\n"
        "    return {'endpoint': os.environ.get('AWS_ENDPOINT_URL', 'unset')}\n"
    )
    fname = f"lam-endpoint-override-{_uuid_mod.uuid4().hex[:8]}"
    function_endpoint = "http://function-scoped-endpoint:9999"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
        Environment={"Variables": {
            "AWS_ENDPOINT_URL": function_endpoint,
        }},
    )
    resp = lam.invoke(FunctionName=fname, Payload=b"{}")
    payload = json.loads(resp["Payload"].read())
    assert payload["endpoint"] == function_endpoint, (
        "Function-level AWS_ENDPOINT_URL must win over host/internal default"
    )


def test_lambda_dynamodb_stream_esm(lam, ddb):
    # Create table with streams enabled
    ddb.create_table(
        TableName="stream-test-table",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    stream_arn = ddb.describe_table(TableName="stream-test-table")["Table"]["LatestStreamArn"]

    # Create Lambda that captures stream records
    code = "def handler(event, context): return len(event['Records'])"
    lam.create_function(
        FunctionName="lam-ddb-stream",
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    esm = lam.create_event_source_mapping(
        FunctionName="lam-ddb-stream",
        EventSourceArn=stream_arn,
        StartingPosition="TRIM_HORIZON",
        BatchSize=10,
    )
    assert esm["EventSourceArn"] == stream_arn
    assert esm["FunctionArn"].endswith("lam-ddb-stream")

    # Verify ESM is registered and retrievable
    esm_resp = lam.get_event_source_mapping(UUID=esm["UUID"])
    assert esm_resp["EventSourceArn"] == stream_arn
    assert esm_resp["StartingPosition"] == "TRIM_HORIZON"

    # Write items — stream should capture them
    ddb.put_item(TableName="stream-test-table", Item={"pk": {"S": "k1"}, "val": {"S": "v1"}})
    ddb.put_item(TableName="stream-test-table", Item={"pk": {"S": "k2"}, "val": {"S": "v2"}})
    ddb.delete_item(TableName="stream-test-table", Key={"pk": {"S": "k1"}})

    # Verify table still has expected state
    scan = ddb.scan(TableName="stream-test-table")
    pks = [item["pk"]["S"] for item in scan["Items"]]
    assert "k2" in pks
    assert "k1" not in pks


def test_lambda_dynamodb_stream_esm_latest_processes_first_record(lam, ddb):
    table_name = "ddb-latest-race-test"
    fn_name = "ddb-latest-race-fn"

    ddb.create_table(
        TableName=table_name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    stream_arn = ddb.describe_table(TableName=table_name)["Table"]["LatestStreamArn"]

    code = "def handler(event, context):\n    return {'count': len(event['Records'])}\n"
    lam.create_function(
        FunctionName=fn_name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    esm = lam.create_event_source_mapping(
        FunctionName=fn_name,
        EventSourceArn=stream_arn,
        StartingPosition="LATEST",
        BatchSize=10,
    )
    esm_uuid = esm["UUID"]

    # Let the poller tick at least once with an empty stream so position is
    # eagerly initialised to 0.
    time.sleep(2)
    ddb.put_item(TableName=table_name, Item={"pk": {"S": "first"}, "val": {"S": "x"}})

    for _ in range(10):
        time.sleep(0.5)
        resp = lam.get_event_source_mapping(UUID=esm_uuid)
        if resp.get("LastProcessingResult") != "No records processed":
            break

    result = lam.get_event_source_mapping(UUID=esm_uuid)
    assert result.get("LastProcessingResult") != "No records processed", (
        "LATEST ESM skipped the first record on an initially-empty table"
    )

    lam.delete_event_source_mapping(UUID=esm_uuid)


def test_lambda_function_url_config(lam):
    """CreateFunctionUrlConfig / Get / Update / Delete / List lifecycle."""
    import uuid as _uuid_mod

    fn = f"intg-url-cfg-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )

    # Create
    resp = lam.create_function_url_config(FunctionName=fn, AuthType="NONE")
    assert resp["AuthType"] == "NONE"
    assert "FunctionUrl" in resp
    url = resp["FunctionUrl"]

    # Get
    got = lam.get_function_url_config(FunctionName=fn)
    assert got["FunctionUrl"] == url

    # Update
    updated = lam.update_function_url_config(
        FunctionName=fn,
        AuthType="AWS_IAM",
        Cors={"AllowOrigins": ["*"]},
    )
    assert updated["AuthType"] == "AWS_IAM"
    assert updated["Cors"]["AllowOrigins"] == ["*"]

    # List
    listed = lam.list_function_url_configs(FunctionName=fn)
    assert any(c["FunctionUrl"] == url for c in listed["FunctionUrlConfigs"])

    # Delete
    lam.delete_function_url_config(FunctionName=fn)
    with pytest.raises(ClientError) as exc:
        lam.get_function_url_config(FunctionName=fn)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_lambda_unknown_path_returns_404(lam):
    """Requests to an unrecognised Lambda path must return 404, not 400 InvalidRequest."""
    import urllib.error
    import urllib.request

    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    req = urllib.request.Request(
        f"{endpoint}/2015-03-31/functions/nonexistent-fn/completely-unknown-subpath",
        headers={"Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/lambda/aws4_request"},
        method="GET",
    )
    try:
        urllib.request.urlopen(req)
        assert False, "Expected an error response"
    except urllib.error.HTTPError as e:
        assert e.code == 404

def test_lambda_reset_terminates_workers(lam, iam):
    """/_ministack/reset must cleanly terminate warm Lambda workers."""
    import urllib.request

    fn = f"intg-reset-worker-{__import__('uuid').uuid4().hex[:8]}"
    code = "import time\n_boot = time.time()\ndef handler(event, context):\n    return {'boot': _boot}\n"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    # Warm the worker
    r1 = lam.invoke(FunctionName=fn, Payload=b"{}")
    boot1 = json.loads(r1["Payload"].read())["boot"]

    # Reset — must terminate worker without error
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    req = urllib.request.Request(f"{endpoint}/_ministack/reset", data=b"", method="POST")
    for _attempt in range(3):
        try:
            urllib.request.urlopen(req, timeout=15)
            break
        except Exception:
            if _attempt == 2:
                raise
    _create_lambda_role(iam)

    # Re-create and invoke — new worker means new boot time
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    r2 = lam.invoke(FunctionName=fn, Payload=b"{}")
    boot2 = json.loads(r2["Payload"].read())["boot"]
    assert boot2 > boot1, "Worker should have been reset — new boot time expected"

def test_lambda_alias_crud(lam):
    """CreateAlias, GetAlias, UpdateAlias, DeleteAlias."""
    code = _zip_lambda("def handler(e,c): return {'v': 1}")
    lam.create_function(
        FunctionName="qa-lam-alias",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    lam.publish_version(FunctionName="qa-lam-alias")
    lam.create_alias(
        FunctionName="qa-lam-alias",
        Name="prod",
        FunctionVersion="1",
        Description="production alias",
    )
    alias = lam.get_alias(FunctionName="qa-lam-alias", Name="prod")
    assert alias["Name"] == "prod"
    assert alias["FunctionVersion"] == "1"
    lam.update_alias(FunctionName="qa-lam-alias", Name="prod", Description="updated")
    alias2 = lam.get_alias(FunctionName="qa-lam-alias", Name="prod")
    assert alias2["Description"] == "updated"
    aliases = lam.list_aliases(FunctionName="qa-lam-alias")["Aliases"]
    assert any(a["Name"] == "prod" for a in aliases)
    lam.delete_alias(FunctionName="qa-lam-alias", Name="prod")
    aliases2 = lam.list_aliases(FunctionName="qa-lam-alias")["Aliases"]
    assert not any(a["Name"] == "prod" for a in aliases2)


def test_lambda_alias_no_phantom_routing_config(lam):
    """Regression for #440: when Terraform sends RoutingConfig with an empty
    AdditionalVersionWeights map (its default payload when no weighted routing
    is declared), ministack must NOT echo RoutingConfig back — real AWS omits
    the field. Otherwise Terraform plans to remove the block on every apply."""
    code = _zip_lambda("def handler(e,c): return 'v1'")
    fn = "qa-lam-alias-rc"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    lam.publish_version(FunctionName=fn)
    # CreateAlias with the exact payload terraform-provider-aws sends when
    # there is no `routing_config` block in HCL — outer dict present, inner
    # weights empty.
    created = lam.create_alias(
        FunctionName=fn,
        Name="live",
        FunctionVersion="1",
        RoutingConfig={"AdditionalVersionWeights": {}},
    )
    assert "RoutingConfig" not in created, f"phantom RoutingConfig echoed back: {created.get('RoutingConfig')!r}"
    fetched = lam.get_alias(FunctionName=fn, Name="live")
    assert "RoutingConfig" not in fetched, f"phantom RoutingConfig on GetAlias: {fetched.get('RoutingConfig')!r}"

    # But a real weighted config MUST survive.
    lam.publish_version(FunctionName=fn)
    updated = lam.update_alias(
        FunctionName=fn,
        Name="live",
        RoutingConfig={"AdditionalVersionWeights": {"2": 0.1}},
    )
    assert updated["RoutingConfig"]["AdditionalVersionWeights"] == {"2": 0.1}

    # Clearing it back to empty removes it.
    cleared = lam.update_alias(
        FunctionName=fn,
        Name="live",
        RoutingConfig={"AdditionalVersionWeights": {}},
    )
    assert "RoutingConfig" not in cleared

    lam.delete_function(FunctionName=fn)


def test_lambda_event_source_mapping_tags(lam, sqs):
    """Regression for #442: CreateEventSourceMapping accepts Tags; ListTags
    returns them by ESM ARN. Without this, Terraform replans tags on every apply."""
    code = _zip_lambda("def handler(e,c): return 'ok'")
    fn = "qa-esm-tags-fn"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    q = sqs.create_queue(QueueName="qa-esm-tags-queue")
    q_arn = sqs.get_queue_attributes(QueueUrl=q["QueueUrl"], AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    esm = lam.create_event_source_mapping(
        FunctionName=fn,
        EventSourceArn=q_arn,
        Tags={"Team": "billing", "Env": "prod"},
    )
    esm_arn = f"arn:aws:lambda:us-east-1:000000000000:event-source-mapping:{esm['UUID']}"
    tags = lam.list_tags(Resource=esm_arn)["Tags"]
    assert tags == {"Team": "billing", "Env": "prod"}

    # TagResource / UntagResource must also work on an ESM ARN.
    lam.tag_resource(Resource=esm_arn, Tags={"Team": "platform"})
    tags = lam.list_tags(Resource=esm_arn)["Tags"]
    assert tags["Team"] == "platform"
    assert tags["Env"] == "prod"

    lam.untag_resource(Resource=esm_arn, TagKeys=["Env"])
    tags = lam.list_tags(Resource=esm_arn)["Tags"]
    assert "Env" not in tags
    assert tags["Team"] == "platform"

    wrong_region = esm_arn.replace(":us-east-1:", ":us-west-2:")
    wrong_account = esm_arn.replace(":000000000000:", ":111111111111:")
    wrong_service = esm_arn.replace(":lambda:", ":sns:")
    wrong_resource = esm_arn.replace(":event-source-mapping:", ":function:")
    for bad_ref in (wrong_region, wrong_account, wrong_service, wrong_resource):
        with pytest.raises(ClientError) as exc:
            lam.list_tags(Resource=bad_ref)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    lam.delete_event_source_mapping(UUID=esm["UUID"])
    lam.delete_function(FunctionName=fn)
    sqs.delete_queue(QueueUrl=q["QueueUrl"])


def test_lambda_publish_version_snapshot(lam):
    """PublishVersion creates a numbered version snapshot."""
    code = _zip_lambda("def handler(e,c): return 'v1'")
    lam.create_function(
        FunctionName="qa-lam-version",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    ver = lam.publish_version(FunctionName="qa-lam-version")
    assert ver["Version"] == "1"
    versions = lam.list_versions_by_function(FunctionName="qa-lam-version")["Versions"]
    version_nums = [v["Version"] for v in versions]
    assert "1" in version_nums
    assert "$LATEST" in version_nums


def test_lambda_published_version_readiness_follows_function(lam):
    """Published versions created during function bootstrap become Active."""
    fn = f"qa-lam-version-ready-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": _zip_lambda("def handler(e,c): return 'v1'")},
        Publish=True,
    )

    deadline = time.time() + 10
    latest = version = None
    while time.time() < deadline:
        latest = lam.get_function_configuration(FunctionName=fn)
        version = lam.get_function_configuration(FunctionName=fn, Qualifier="1")
        if (
            latest["State"] == "Active"
            and latest["LastUpdateStatus"] == "Successful"
            and version["State"] == "Active"
            and version["LastUpdateStatus"] == "Successful"
        ):
            break
        time.sleep(0.1)

    assert latest["State"] == "Active"
    assert latest["LastUpdateStatus"] == "Successful"
    assert version["Version"] == "1"
    assert version["State"] == "Active"
    assert version["LastUpdateStatus"] == "Successful"


def test_lambda_function_concurrency(lam):
    """PutFunctionConcurrency / GetFunctionConcurrency / DeleteFunctionConcurrency."""
    code = _zip_lambda("def handler(e,c): return {}")
    lam.create_function(
        FunctionName="qa-lam-concurrency",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    lam.put_function_concurrency(
        FunctionName="qa-lam-concurrency",
        ReservedConcurrentExecutions=5,
    )
    resp = lam.get_function_concurrency(FunctionName="qa-lam-concurrency")
    assert resp["ReservedConcurrentExecutions"] == 5
    lam.delete_function_concurrency(FunctionName="qa-lam-concurrency")
    resp2 = lam.get_function_concurrency(FunctionName="qa-lam-concurrency")
    assert resp2.get("ReservedConcurrentExecutions") is None


def test_lambda_function_recursion_config(lam):
    """PutFunctionRecursionConfig / GetFunctionRecursionConfig round-trip; the
    default is Terminate and a missing function is a ResourceNotFoundException."""
    code = _zip_lambda("def handler(e,c): return {}")
    lam.create_function(
        FunctionName="qa-lam-recursion",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    assert lam.get_function_recursion_config(FunctionName="qa-lam-recursion")["RecursiveLoop"] == "Terminate"
    assert lam.put_function_recursion_config(
        FunctionName="qa-lam-recursion", RecursiveLoop="Allow"
    )["RecursiveLoop"] == "Allow"
    assert lam.get_function_recursion_config(FunctionName="qa-lam-recursion")["RecursiveLoop"] == "Allow"
    with pytest.raises(ClientError) as exc:
        lam.get_function_recursion_config(FunctionName="does-not-exist")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_lambda_add_remove_permission(lam):
    """AddPermission / RemovePermission / GetPolicy."""
    code = _zip_lambda("def handler(e,c): return {}")
    lam.create_function(
        FunctionName="qa-lam-policy",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    lam.add_permission(
        FunctionName="qa-lam-policy",
        StatementId="allow-s3",
        Action="lambda:InvokeFunction",
        Principal="s3.amazonaws.com",
    )
    policy = json.loads(lam.get_policy(FunctionName="qa-lam-policy")["Policy"])
    assert any(s["Sid"] == "allow-s3" for s in policy["Statement"])
    lam.remove_permission(FunctionName="qa-lam-policy", StatementId="allow-s3")
    with pytest.raises(ClientError) as gone:
        lam.get_policy(FunctionName="qa-lam-policy")
    assert gone.value.response["Error"]["Message"] == "The resource you requested does not exist."

def test_lambda_add_permission_keeps_event_source_token_and_invoked_via_function_url(lam):
    """EventSourceToken lands as a StringEquals on lambda:EventSourceToken and
    InvokedViaFunctionUrl as a Bool on lambda:InvokedViaFunctionUrl with a
    string value, the shape Lambda writes for function URL statements
    (https://docs.aws.amazon.com/lambda/latest/dg/urls-auth.html)."""
    fn = f"qa-lam-policy-cond-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": _zip_lambda("def handler(e,c): return {}")},
    )
    try:
        added = json.loads(lam.add_permission(
            FunctionName=fn,
            StatementId="alexa",
            Action="lambda:InvokeFunction",
            Principal="alexa-appkit.amazon.com",
            EventSourceToken="amzn1.ask.skill.qa-lam-policy-cond",
            InvokedViaFunctionUrl=True,
        )["Statement"])
        assert added["Condition"] == {
            "StringEquals": {"lambda:EventSourceToken": "amzn1.ask.skill.qa-lam-policy-cond"},
            "Bool": {"lambda:InvokedViaFunctionUrl": "true"},
        }
        policy = json.loads(lam.get_policy(FunctionName=fn)["Policy"])
        assert [s["Condition"] for s in policy["Statement"]] == [added["Condition"]]
    finally:
        lam.delete_function(FunctionName=fn)

def test_lambda_list_functions_pagination(lam):
    """ListFunctions pagination with Marker works correctly."""
    for i in range(5):
        code = _zip_lambda("def handler(e,c): return {}")
        try:
            lam.create_function(
                FunctionName=f"qa-lam-page-{i}",
                Runtime="python3.12",
                Role="arn:aws:iam::000000000000:role/r",
                Handler="index.handler",
                Code={"ZipFile": code},
            )
        except ClientError:
            pass
    resp1 = lam.list_functions(MaxItems=2)
    assert len(resp1["Functions"]) <= 2
    if "NextMarker" in resp1:
        resp2 = lam.list_functions(MaxItems=2, Marker=resp1["NextMarker"])
        names1 = {f["FunctionName"] for f in resp1["Functions"]}
        names2 = {f["FunctionName"] for f in resp2["Functions"]}
        assert not names1 & names2

def test_lambda_invoke_event_type_returns_202(lam):
    """Invoke with InvocationType=Event returns 202 immediately."""
    code = _zip_lambda("def handler(e,c): return {}")
    try:
        lam.create_function(
            FunctionName="qa-lam-event-invoke",
            Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/r",
            Handler="index.handler",
            Code={"ZipFile": code},
        )
    except ClientError:
        pass
    resp = lam.invoke(
        FunctionName="qa-lam-event-invoke",
        InvocationType="Event",
        Payload=json.dumps({}),
    )
    assert resp["StatusCode"] == 202

def test_lambda_invoke_dry_run_returns_204(lam):
    """Invoke with InvocationType=DryRun returns 204."""
    code = _zip_lambda("def handler(e,c): return {}")
    try:
        lam.create_function(
            FunctionName="qa-lam-dryrun",
            Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/r",
            Handler="index.handler",
            Code={"ZipFile": code},
        )
    except ClientError:
        pass
    resp = lam.invoke(
        FunctionName="qa-lam-dryrun",
        InvocationType="DryRun",
        Payload=json.dumps({}),
    )
    assert resp["StatusCode"] == 204

def test_lambda_layer_publish(lam):
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("layer.py", "# layer")
    zip_bytes = buf.getvalue()
    resp = lam.publish_layer_version(
        LayerName="my-test-layer",
        Description="Test layer",
        Content={"ZipFile": zip_bytes},
        CompatibleRuntimes=["python3.12"],
    )
    assert resp["Version"] == 1
    assert "my-test-layer" in resp["LayerVersionArn"]

def test_lambda_layer_publish_from_s3(lam, s3):
    """PublishLayerVersion with S3Bucket/S3Key. Contributed by @Baptiste-Garcin (#356)."""
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("s3layer.py", "# layer from s3")
    zip_bytes = buf.getvalue()

    bucket = "layer-bucket"
    key = "layers/my-layer.zip"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key=key, Body=zip_bytes)

    resp = lam.publish_layer_version(
        LayerName="s3-layer",
        Description="Layer from S3",
        Content={"S3Bucket": bucket, "S3Key": key},
        CompatibleRuntimes=["python3.12"],
    )
    assert resp["Version"] == 1
    assert "s3-layer" in resp["LayerVersionArn"]
    assert resp["Content"]["CodeSize"] == len(zip_bytes)
    assert resp["Content"]["CodeSha256"]

def test_lambda_layer_get_version(lam):
    resp = lam.get_layer_version(LayerName="my-test-layer", VersionNumber=1)
    assert resp["Version"] == 1
    assert resp["Description"] == "Test layer"

def test_lambda_layer_list_versions(lam):
    resp = lam.list_layer_versions(LayerName="my-test-layer")
    assert len(resp["LayerVersions"]) >= 1
    assert resp["LayerVersions"][0]["Version"] == 1

def test_lambda_layer_list_layers(lam):
    resp = lam.list_layers()
    names = [l["LayerName"] for l in resp["Layers"]]
    assert "my-test-layer" in names

def test_lambda_layer_delete_version(lam):
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("tmp.py", "")
    lam.publish_layer_version(LayerName="delete-layer-test", Content={"ZipFile": buf.getvalue()})
    lam.delete_layer_version(LayerName="delete-layer-test", VersionNumber=1)
    resp = lam.list_layer_versions(LayerName="delete-layer-test")
    assert len(resp["LayerVersions"]) == 0

def test_lambda_function_with_layer(lam):
    # Publish layer
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("layer.py", "")
    layer_resp = lam.publish_layer_version(LayerName="fn-layer", Content={"ZipFile": buf.getvalue()})
    layer_arn = layer_resp["LayerVersionArn"]
    # Create function using the layer
    fn_zip = io.BytesIO()
    with zipfile.ZipFile(fn_zip, "w") as z:
        z.writestr("index.py", "def handler(e, c): return {}")
    lam.create_function(
        FunctionName="fn-with-layer",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test",
        Handler="index.handler",
        Code={"ZipFile": fn_zip.getvalue()},
        Layers=[layer_arn],
    )
    fn = lam.get_function(FunctionName="fn-with-layer")
    assert layer_arn in fn["Configuration"]["Layers"][0]["Arn"]


def test_lambda_unzipped_limit_counts_code_plus_layers(lam):
    """The 250 MB unzipped quota is the total of function code + all attached
    layers, not each package on its own (#1414)."""
    MB = 1024 * 1024

    def _zip_reporting(nbytes):
        # Zeros compress away, so the archive stays tiny while its single member
        # reports nbytes uncompressed — enough to exercise the quota without
        # materializing hundreds of MB (the check reads the zip header, not the
        # decompressed bytes).
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("index.py", b"\0" * nbytes)
        return buf.getvalue()

    role = "arn:aws:iam::000000000000:role/test"
    big = _zip_reporting(150 * MB)  # 150 MB unzipped — under 250 on its own

    # A 150 MB layer and 150 MB of code each pass the per-package limit.
    layer = lam.publish_layer_version(
        LayerName="big-1414-layer", Content={"ZipFile": big}
    )["LayerVersionArn"]
    lam.create_function(
        FunctionName="fn-1414-code-only", Runtime="python3.12", Role=role,
        Handler="index.handler", Code={"ZipFile": big},
    )

    # But 150 MB code + the 150 MB layer = 300 MB unzipped, which AWS rejects.
    with pytest.raises(ClientError) as ei:
        lam.create_function(
            FunctionName="fn-1414-over", Runtime="python3.12", Role=role,
            Handler="index.handler", Code={"ZipFile": big}, Layers=[layer],
        )
    assert ei.value.response["Error"]["Code"] == "InvalidParameterValueException"

    # 150 MB code + a 1 MB layer (151 MB total) stays under the limit — no
    # false positive now that code and layers are summed.
    small_layer = lam.publish_layer_version(
        LayerName="small-1414-layer", Content={"ZipFile": _zip_reporting(1 * MB)}
    )["LayerVersionArn"]
    lam.create_function(
        FunctionName="fn-1414-under", Runtime="python3.12", Role=role,
        Handler="index.handler", Code={"ZipFile": big}, Layers=[small_layer],
    )


def test_lambda_rejects_cross_region_layers_on_create_and_update():
    east = _regional_client("lambda", "us-east-1")
    west = _regional_client("lambda", "us-west-2")
    suffix = _uuid_mod.uuid4().hex[:8]

    layer_buf = io.BytesIO()
    with zipfile.ZipFile(layer_buf, "w") as z:
        z.writestr("layer.py", "")
    layer_arn = west.publish_layer_version(
        LayerName=f"cross-region-layer-{suffix}",
        Content={"ZipFile": layer_buf.getvalue()},
    )["LayerVersionArn"]

    create_name = f"cross-layer-create-{suffix}"
    with pytest.raises(ClientError) as create_exc:
        east.create_function(
            FunctionName=create_name,
            Runtime="python3.12",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
            Layers=[layer_arn],
        )
    assert create_exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

    update_name = f"cross-layer-update-{suffix}"
    east.create_function(
        FunctionName=update_name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    try:
        with pytest.raises(ClientError) as update_exc:
            east.update_function_configuration(FunctionName=update_name, Layers=[layer_arn])
        assert update_exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
        assert update_exc.value.response["Error"]["Message"] == (
            "Layers are not in the same region as the function. "
            "Layers are expected to be in region us-east-1."
        )
    finally:
        east.delete_function(FunctionName=update_name)


def test_lambda_wrong_account_layer_attaches_empty_not_local_content(lam):
    """Rewriting the account field of an ARN this account published must not hand
    back that layer's content. The store is keyed by account and region, and
    MiniStack holds no layer of that name in the other account, so the ARN
    attaches as an empty layer, {Arn, CodeSize: 0}, on create and on update alike
    (#2313 maintainer (3) and (4); the key set AWS gives an unsigned layer, C12).
    """
    suffix = _uuid_mod.uuid4().hex[:8]

    layer_buf = io.BytesIO()
    with zipfile.ZipFile(layer_buf, "w") as z:
        z.writestr("layer.py", "")
    layer_arn = lam.publish_layer_version(
        LayerName=f"wrong-account-layer-{suffix}",
        Content={"ZipFile": layer_buf.getvalue()},
    )["LayerVersionArn"]
    arn_parts = layer_arn.split(":")
    arn_parts[4] = "111111111111" if arn_parts[4] != "111111111111" else "222222222222"
    wrong_account_arn = ":".join(arn_parts)

    create_name = f"wrong-account-layer-create-{suffix}"
    update_name = f"wrong-account-layer-update-{suffix}"
    empty = [{"Arn": wrong_account_arn, "CodeSize": 0}]
    try:
        created = lam.create_function(
            FunctionName=create_name,
            Runtime="python3.12",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
            Layers=[wrong_account_arn],
        )
        assert created["Layers"] == empty

        lam.create_function(
            FunctionName=update_name,
            Runtime="python3.12",
            Role=_LAMBDA_ROLE,
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
        )
        updated = lam.update_function_configuration(FunctionName=update_name, Layers=[wrong_account_arn])
        assert updated["Layers"] == empty

        # The layer this account really published still resolves to its bytes.
        lam.update_function_configuration(FunctionName=update_name, Layers=[layer_arn])
        own = lam.get_function_configuration(FunctionName=update_name)
        assert own["Layers"][0]["Arn"] == layer_arn
        assert own["Layers"][0]["CodeSize"] > 0
    finally:
        for name in (create_name, update_name):
            try:
                lam.delete_function(FunctionName=name)
            except ClientError:
                pass


def test_lambda_docker_cp_dir_arcname_creates_subdir_in_existing_parent():
    """Docker's put_archive requires dest_dir to exist. For /opt/layer_N
    (which doesn't exist in the base RIE image), the fix is to extract into
    the existing /opt with the layer dir baked into the arcname so the tar
    materialises the subdir. Regression for issue #816 docker-executor 404."""
    import io as _io
    import tarfile as _tarfile
    import tempfile

    from ministack.services.lambda_svc import _docker_cp_dir

    captured = {}

    class _FakeContainer:
        def put_archive(self, path, data):
            captured["path"] = path
            captured["data"] = data.read() if hasattr(data, "read") else data

    with tempfile.TemporaryDirectory() as src_dir:
        os.makedirs(os.path.join(src_dir, "python"))
        with open(os.path.join(src_dir, "python", "mod.py"), "w") as f:
            f.write("X = 1\n")

        _docker_cp_dir(_FakeContainer(), src_dir, "/opt", arcname="layer_0")

    assert captured["path"] == "/opt"
    tar_bytes = captured["data"]
    with _tarfile.open(fileobj=_io.BytesIO(tar_bytes), mode="r") as tar:
        names = tar.getnames()
    # Entries must be rooted at "layer_0/..." so extraction into /opt produces /opt/layer_0/...
    assert any(n.startswith("layer_0/python") or n == "layer_0/python/mod.py" for n in names), names
    assert "layer_0" in names or any(n.startswith("layer_0/") for n in names)


def test_lambda_docker_cp_releases_tar_buffer():
    """The tar built for put_archive is released when the copy returns. tarfile
    keeps a reference cycle to its fileobj (TarInfo._tarfile), so an unclosed
    buffer stayed in memory until a full garbage collection: the size of the
    function's unpacked code on every cold start."""
    import gc
    import tempfile
    import tracemalloc

    from ministack.services.lambda_svc import _docker_cp_dir, _docker_cp_file

    class _FakeContainer:
        def put_archive(self, path, data):
            data.read()

    with tempfile.TemporaryDirectory() as src_dir:
        path = os.path.join(src_dir, "code.bin")
        with open(path, "wb") as f:
            f.write(os.urandom(4 * 1024 * 1024))
        started = not tracemalloc.is_tracing()
        if started:
            tracemalloc.start()
        gc_enabled = gc.isenabled()
        gc.disable()
        try:
            base = tracemalloc.get_traced_memory()[0]
            _docker_cp_dir(_FakeContainer(), src_dir, "/var/task")
            _docker_cp_file(_FakeContainer(), path, "/etc/code.bin")
            held = tracemalloc.get_traced_memory()[0] - base
        finally:
            if started:
                tracemalloc.stop()
            if gc_enabled:
                gc.enable()
    assert held < 1024 * 1024, held


def test_lambda_pool_kill_function_reaps_all_qualifiers():
    """_pool_kill_function must remove every pooled docker container for a
    function across all qualifiers (the pool key includes CodeSha256, so
    config-only updates leave stale entries unless explicitly reaped). Issue
    #816 docker-executor follow-up. Wired into _update_config / _delete_function
    so layer attach via UpdateFunctionConfiguration displaces the pre-attach
    container before the next invoke.

    Regression for #1118: the warm-pool key is region-scoped
    ({account}:{region}:{func}:zip:{sha}), so the keys here MUST carry the region
    segment. A previous prefix match of ``{account}:{func}:`` silently matched
    nothing once the key gained a region, so UpdateFunctionConfiguration left the
    old docker container running with stale config."""
    from ministack.services import lambda_svc as _svc

    class _StubContainer:
        def __init__(self):
            self.stopped = False
            self.removed = False
        def stop(self, timeout=2):
            self.stopped = True
        def remove(self, force=False, v=False):
            self.removed = True

    stubs = [_StubContainer() for _ in range(3)]
    keys = [
        "111122223333:us-east-1:fn-A:zip:sha-v1",
        "111122223333:us-east-1:fn-A:zip:sha-v2",
        "111122223333:us-east-1:fn-B:zip:sha-v1",   # different function — must NOT be touched
    ]
    with _svc._warm_pool_lock:
        for k, s in zip(keys, stubs):
            _svc._warm_pool.setdefault(k, []).append(
                {"container": s, "tmpdir": None, "in_use": False,
                 "last_used": 0, "created": 0}
            )

    try:
        _svc._pool_kill_function("111122223333", "fn-A")

        with _svc._warm_pool_lock:
            assert _svc._warm_pool.get("111122223333:us-east-1:fn-A:zip:sha-v1", []) == []
            assert _svc._warm_pool.get("111122223333:us-east-1:fn-A:zip:sha-v2", []) == []
            # fn-B must be untouched
            assert len(_svc._warm_pool.get("111122223333:us-east-1:fn-B:zip:sha-v1", [])) == 1

        assert stubs[0].stopped and stubs[0].removed, "fn-A v1 container not killed"
        assert stubs[1].stopped and stubs[1].removed, "fn-A v2 container not killed"
        assert not stubs[2].stopped, "fn-B container was killed (should be untouched)"
    finally:
        # Clean up any leftover stub entries so this test doesn't pollute siblings.
        with _svc._warm_pool_lock:
            for k in keys:
                _svc._warm_pool.pop(k, None)


def test_lambda_function_with_layer_reports_real_code_size(lam):
    """GetFunctionConfiguration.Layers[*].CodeSize must mirror the layer's
    actual zip size, not hardcoded 0 (issue #816)."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("mod.py", "X = 'hello' * 1000")  # non-trivial size
    layer_zip = buf.getvalue()
    layer_resp = lam.publish_layer_version(
        LayerName="codesize-layer",
        Content={"ZipFile": layer_zip},
    )
    layer_arn = layer_resp["LayerVersionArn"]
    expected_size = layer_resp["Content"]["CodeSize"]
    assert expected_size > 0

    fn_zip = io.BytesIO()
    with zipfile.ZipFile(fn_zip, "w") as z:
        z.writestr("index.py", "def handler(e, c): return {}")
    created = lam.create_function(
        FunctionName="codesize-fn",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test",
        Handler="index.handler",
        Code={"ZipFile": fn_zip.getvalue()},
        Layers=[layer_arn],
    )
    assert created["Layers"][0]["Arn"] == layer_arn
    assert created["Layers"][0]["CodeSize"] == expected_size
    cfg = lam.get_function_configuration(FunctionName="codesize-fn")
    assert cfg["Layers"][0]["Arn"] == layer_arn
    assert cfg["Layers"][0]["CodeSize"] == expected_size


def test_lambda_update_function_configuration_layer_attachment_invokes_with_layer(lam):
    """UpdateFunctionConfiguration(Layers=[arn]) must:
      (a) surface the layer's real CodeSize on the next GetFunctionConfiguration, and
      (b) recycle the warm worker so the next invoke actually loads the layer.
    Regression for issue #816 (layer not found after association)."""
    # Layer publishes a Python module the handler imports.
    layer_buf = io.BytesIO()
    with zipfile.ZipFile(layer_buf, "w") as z:
        z.writestr("python/mylayermod.py", "VALUE = 'from-layer'")
    layer_resp = lam.publish_layer_version(
        LayerName="late-attach-layer",
        Content={"ZipFile": layer_buf.getvalue()},
        CompatibleRuntimes=["python3.12"],
    )
    layer_arn = layer_resp["LayerVersionArn"]
    expected_size = layer_resp["Content"]["CodeSize"]

    # Function created WITHOUT the layer first — handler tolerates the absence
    # so the initial invoke can warm a worker.
    fn_src = (
        "def handler(event, context):\n"
        "    try:\n"
        "        import mylayermod\n"
        "        return {'layer_value': mylayermod.VALUE}\n"
        "    except ImportError:\n"
        "        return {'layer_value': None}\n"
    )
    fn_buf = io.BytesIO()
    with zipfile.ZipFile(fn_buf, "w") as z:
        z.writestr("index.py", fn_src)
    lam.create_function(
        FunctionName="late-attach-fn",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test",
        Handler="index.handler",
        Code={"ZipFile": fn_buf.getvalue()},
    )

    # Pre-attach invoke warms a worker without the layer.
    pre = lam.invoke(FunctionName="late-attach-fn", Payload=b"{}")
    pre_body = json.loads(pre["Payload"].read())
    assert pre_body == {"layer_value": None}

    # Attach the layer via UpdateFunctionConfiguration.
    update_resp = lam.update_function_configuration(FunctionName="late-attach-fn", Layers=[layer_arn])
    assert update_resp["Layers"][0]["Arn"] == layer_arn
    assert update_resp["Layers"][0]["CodeSize"] == expected_size

    # (a) CodeSize on GetFunctionConfiguration matches the layer's real size.
    cfg = lam.get_function_configuration(FunctionName="late-attach-fn")
    assert cfg["Layers"][0]["Arn"] == layer_arn
    assert cfg["Layers"][0]["CodeSize"] == expected_size

    # (b) Next invoke must use a fresh worker that has the layer mounted on
    #     /opt/python — the import succeeds and the handler returns the layer value.
    post = lam.invoke(FunctionName="late-attach-fn", Payload=b"{}")
    post_body = json.loads(post["Payload"].read())
    assert post_body == {"layer_value": "from-layer"}

def test_lambda_layer_content_location(lam):
    """Content.Location should be a non-empty URL pointing to the layer zip."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("mod.py", "X=1")
    resp = lam.publish_layer_version(
        LayerName="loc-layer",
        Content={"ZipFile": buf.getvalue()},
    )
    assert resp["Content"]["Location"]
    assert "loc-layer" in resp["Content"]["Location"]
    # Verify the URL actually serves zip data
    import urllib.request

    data = urllib.request.urlopen(resp["Content"]["Location"]).read()
    assert len(data) == resp["Content"]["CodeSize"]

def test_lambda_layer_pagination(lam):
    """Publish 3 versions, paginate with MaxItems=1."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("p.py", "")
    for _ in range(3):
        lam.publish_layer_version(LayerName="page-layer", Content={"ZipFile": buf.getvalue()})
    # List with MaxItems=1 (newest first)
    resp = lam.list_layer_versions(LayerName="page-layer", MaxItems=1)
    assert len(resp["LayerVersions"]) == 1
    assert "NextMarker" in resp

def test_lambda_layer_list_filter_runtime(lam):
    """Filter list_layer_versions by CompatibleRuntime."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("r.py", "")
    lam.publish_layer_version(
        LayerName="rt-filter-layer",
        Content={"ZipFile": buf.getvalue()},
        CompatibleRuntimes=["python3.12"],
    )
    lam.publish_layer_version(
        LayerName="rt-filter-layer",
        Content={"ZipFile": buf.getvalue()},
        CompatibleRuntimes=["nodejs18.x"],
    )
    resp = lam.list_layer_versions(
        LayerName="rt-filter-layer",
        CompatibleRuntime="python3.12",
    )
    assert all("python3.12" in v["CompatibleRuntimes"] for v in resp["LayerVersions"])

def test_lambda_layer_list_filter_architecture(lam):
    """Filter list_layer_versions by CompatibleArchitecture."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("a.py", "")
    lam.publish_layer_version(
        LayerName="arch-filter-layer",
        Content={"ZipFile": buf.getvalue()},
        CompatibleArchitectures=["x86_64"],
    )
    lam.publish_layer_version(
        LayerName="arch-filter-layer",
        Content={"ZipFile": buf.getvalue()},
        CompatibleArchitectures=["arm64"],
    )
    resp = lam.list_layer_versions(
        LayerName="arch-filter-layer",
        CompatibleArchitecture="x86_64",
    )
    assert all("x86_64" in v["CompatibleArchitectures"] for v in resp["LayerVersions"])

def test_lambda_layer_list_layers_pagination(lam):
    """Multiple layers, paginate ListLayers."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("x.py", "")
    for i in range(3):
        lam.publish_layer_version(
            LayerName=f"ll-page-{i}",
            Content={"ZipFile": buf.getvalue()},
        )
    resp = lam.list_layers(MaxItems=1)
    assert len(resp["Layers"]) == 1
    assert "NextMarker" in resp

def test_lambda_layer_list_layers_filter_runtime(lam):
    """ListLayers filtered by CompatibleRuntime."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("f.py", "")
    lam.publish_layer_version(
        LayerName="ll-rt-py",
        Content={"ZipFile": buf.getvalue()},
        CompatibleRuntimes=["python3.12"],
    )
    lam.publish_layer_version(
        LayerName="ll-rt-node",
        Content={"ZipFile": buf.getvalue()},
        CompatibleRuntimes=["nodejs18.x"],
    )
    resp = lam.list_layers(CompatibleRuntime="python3.12")
    names = [l["LayerName"] for l in resp["Layers"]]
    assert "ll-rt-py" in names
    assert "ll-rt-node" not in names

def test_lambda_layer_get_version_not_found(lam):
    """Getting a nonexistent layer should raise 404."""
    from botocore.exceptions import ClientError

    with pytest.raises(ClientError) as exc:
        lam.get_layer_version(LayerName="no-such-layer-xyz", VersionNumber=1)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

def test_lambda_layer_get_version_by_arn(lam):
    """GetLayerVersionByArn resolves by full ARN."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("ba.py", "")
    pub = lam.publish_layer_version(
        LayerName="by-arn-layer",
        Content={"ZipFile": buf.getvalue()},
    )
    arn = pub["LayerVersionArn"]
    resp = lam.get_layer_version_by_arn(Arn=arn)
    assert resp["LayerVersionArn"] == arn
    assert resp["Version"] == pub["Version"]


def test_lambda_layer_version_arn_errors_do_not_fallback_to_local_layer(lam):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("ba.py", "")
    pub = lam.publish_layer_version(
        LayerName=f"by-arn-guard-{_uuid_mod.uuid4().hex}",
        Content={"ZipFile": buf.getvalue()},
    )
    arn = pub["LayerVersionArn"]
    wrong_region = arn.replace(":us-east-1:", ":us-west-2:")
    wrong_account = arn.replace(":000000000000:", ":111111111111:")
    wrong_service = arn.replace(":lambda:", ":sns:")
    missing_version = arn.rsplit(":", 1)[0]

    bad_refs = [
        (wrong_region, "ResourceNotFoundException"),
        (wrong_service, "ValidationException"),
        (missing_version, "ValidationException"),
    ]
    for layer_ref, expected_code in bad_refs:
        with pytest.raises(ClientError) as exc:
            lam.get_layer_version_by_arn(Arn=layer_ref)
        assert exc.value.response["Error"]["Code"] == expected_code

    # The same name in another account is a layer MiniStack does not hold: it reads
    # as an empty version, never as this account's content (#2313 maintainer (3)).
    other = lam.get_layer_version_by_arn(Arn=wrong_account)
    other.pop("ResponseMetadata")
    assert other == {"LayerArn": wrong_account.rsplit(":", 1)[0], "LayerVersionArn": wrong_account,
                     "Version": pub["Version"], "Content": {"CodeSize": 0}}

    same_layer = lam.get_layer_version_by_arn(Arn=arn)
    assert same_layer["LayerVersionArn"] == arn


def test_lambda_layer_version_permission_add(lam):
    """Add a layer version permission and verify response."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("perm.py", "")
    pub = lam.publish_layer_version(
        LayerName="perm-layer",
        Content={"ZipFile": buf.getvalue()},
    )
    resp = lam.add_layer_version_permission(
        LayerName="perm-layer",
        VersionNumber=pub["Version"],
        StatementId="allow-all",
        Action="lambda:GetLayerVersion",
        Principal="*",
    )
    assert "Statement" in resp
    import json

    stmt = json.loads(resp["Statement"])
    assert stmt["Sid"] == "allow-all"
    assert stmt["Action"] == "lambda:GetLayerVersion"

def test_lambda_layer_version_permission_get_policy(lam):
    """Get policy after adding a permission."""
    import json

    resp = lam.get_layer_version_policy(LayerName="perm-layer", VersionNumber=1)
    policy = json.loads(resp["Policy"])
    assert len(policy["Statement"]) >= 1
    assert policy["Statement"][0]["Sid"] == "allow-all"

def test_lambda_layer_version_permission_remove(lam):
    """Remove a layer version permission."""
    lam.remove_layer_version_permission(
        LayerName="perm-layer",
        VersionNumber=1,
        StatementId="allow-all",
    )
    from botocore.exceptions import ClientError

    with pytest.raises(ClientError) as exc:
        lam.get_layer_version_policy(LayerName="perm-layer", VersionNumber=1)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

def test_lambda_layer_version_permission_duplicate_sid(lam):
    """Adding a duplicate StatementId should raise conflict."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("dup.py", "")
    pub = lam.publish_layer_version(
        LayerName="dup-sid-layer",
        Content={"ZipFile": buf.getvalue()},
    )
    lam.add_layer_version_permission(
        LayerName="dup-sid-layer",
        VersionNumber=pub["Version"],
        StatementId="s1",
        Action="lambda:GetLayerVersion",
        Principal="*",
    )
    from botocore.exceptions import ClientError

    with pytest.raises(ClientError) as exc:
        lam.add_layer_version_permission(
            LayerName="dup-sid-layer",
            VersionNumber=pub["Version"],
            StatementId="s1",
            Action="lambda:GetLayerVersion",
            Principal="*",
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 409

def test_lambda_layer_version_permission_invalid_action(lam):
    """Only lambda:GetLayerVersion is a valid action."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("inv.py", "")
    pub = lam.publish_layer_version(
        LayerName="inv-act-layer",
        Content={"ZipFile": buf.getvalue()},
    )
    from botocore.exceptions import ClientError

    with pytest.raises(ClientError) as exc:
        lam.add_layer_version_permission(
            LayerName="inv-act-layer",
            VersionNumber=pub["Version"],
            StatementId="s1",
            Action="lambda:InvokeFunction",
            Principal="*",
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] in (400, 403)

def test_lambda_layer_delete_idempotent(lam):
    """Deleting a nonexistent version should not error."""
    lam.delete_layer_version(LayerName="no-such-layer-del", VersionNumber=999)


def _publish_perm_layer(lam, layer_name):
    """Publish a one-file layer and return its version number."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("perm.py", "")
    return lam.publish_layer_version(
        LayerName=layer_name,
        Content={"ZipFile": buf.getvalue()},
    )["Version"]


def test_lambda_layer_version_permission_roundtrip(lam):
    """Add → get → remove, with the policy document in AWS's shape.

    An account principal is reported as that account's root user ARN, and the
    statement's Resource is the layer version ARN.
    """
    layer_name = "perm-roundtrip-layer"
    version = _publish_perm_layer(lam, layer_name)

    added = lam.add_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="xaccount",
        Action="lambda:GetLayerVersion",
        Principal="210987654321",
    )
    assert added["RevisionId"]

    got = lam.get_layer_version_policy(LayerName=layer_name, VersionNumber=version)
    policy = json.loads(got["Policy"])
    assert policy["Version"] == "2012-10-17"
    assert len(policy["Statement"]) == 1
    statement = policy["Statement"][0]
    assert statement["Sid"] == "xaccount"
    assert statement["Effect"] == "Allow"
    assert statement["Action"] == "lambda:GetLayerVersion"
    assert statement["Principal"] == {"AWS": "arn:aws:iam::210987654321:root"}
    assert statement["Resource"].endswith(f":layer:{layer_name}:{version}")

    # The revision id is the policy's, not a fresh value per read.
    assert got["RevisionId"] == added["RevisionId"]
    again = lam.get_layer_version_policy(LayerName=layer_name, VersionNumber=version)
    assert again["RevisionId"] == got["RevisionId"]

    lam.remove_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="xaccount",
    )
    with pytest.raises(ClientError) as exc:
        lam.get_layer_version_policy(LayerName=layer_name, VersionNumber=version)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_lambda_layer_version_permission_wildcard_principal(lam):
    """A ``*`` principal stays the bare wildcard, and an OrganizationId
    narrows it with an aws:PrincipalOrgID condition."""
    layer_name = "perm-wildcard-layer"
    version = _publish_perm_layer(lam, layer_name)

    lam.add_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="org-wide",
        Action="lambda:GetLayerVersion",
        Principal="*",
        OrganizationId="o-a1b2c3d4e5",
    )
    policy = json.loads(
        lam.get_layer_version_policy(LayerName=layer_name, VersionNumber=version)["Policy"]
    )
    statement = policy["Statement"][0]
    assert statement["Principal"] == "*"
    assert statement["Condition"] == {"StringEquals": {"aws:PrincipalOrgID": "o-a1b2c3d4e5"}}


def test_lambda_layer_version_permission_stale_revision_id(lam):
    """A RevisionId that isn't the current one fails the call — on add and on
    remove — leaving the policy untouched."""
    layer_name = "perm-revision-layer"
    version = _publish_perm_layer(lam, layer_name)

    first = lam.add_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="s1",
        Action="lambda:GetLayerVersion",
        Principal="*",
    )
    stale = first["RevisionId"]

    second = lam.add_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="s2",
        Action="lambda:GetLayerVersion",
        Principal="*",
        RevisionId=stale,
    )
    assert second["RevisionId"] != stale

    with pytest.raises(ClientError) as exc:
        lam.add_layer_version_permission(
            LayerName=layer_name,
            VersionNumber=version,
            StatementId="s3",
            Action="lambda:GetLayerVersion",
            Principal="*",
            RevisionId=stale,
        )
    assert exc.value.response["Error"]["Code"] == "PreconditionFailedException"
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412

    with pytest.raises(ClientError) as exc:
        lam.remove_layer_version_permission(
            LayerName=layer_name,
            VersionNumber=version,
            StatementId="s1",
            RevisionId=stale,
        )
    assert exc.value.response["Error"]["Code"] == "PreconditionFailedException"

    policy = json.loads(
        lam.get_layer_version_policy(LayerName=layer_name, VersionNumber=version)["Policy"]
    )
    assert sorted(s["Sid"] for s in policy["Statement"]) == ["s1", "s2"]

    # The current revision id is accepted.
    current = lam.get_layer_version_policy(LayerName=layer_name, VersionNumber=version)["RevisionId"]
    lam.remove_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="s1",
        RevisionId=current,
    )


def test_lambda_layer_version_permission_not_found(lam):
    """Unknown layer, unknown version, and unknown statement all 404."""
    layer_name = "perm-404-layer"
    version = _publish_perm_layer(lam, layer_name)

    with pytest.raises(ClientError) as exc:
        lam.get_layer_version_policy(LayerName="perm-404-no-such-layer", VersionNumber=1)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    with pytest.raises(ClientError) as exc:
        lam.add_layer_version_permission(
            LayerName=layer_name,
            VersionNumber=version + 99,
            StatementId="s1",
            Action="lambda:GetLayerVersion",
            Principal="*",
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    with pytest.raises(ClientError) as exc:
        lam.remove_layer_version_permission(
            LayerName=layer_name,
            VersionNumber=version,
            StatementId="never-added",
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_lambda_layer_version_permission_invalid_principal(lam):
    """A principal that is neither an account id, ``*``, nor a root ARN is
    rejected; an OrganizationId is only valid alongside ``*``."""
    layer_name = "perm-bad-principal-layer"
    version = _publish_perm_layer(lam, layer_name)

    with pytest.raises(ClientError) as exc:
        lam.add_layer_version_permission(
            LayerName=layer_name,
            VersionNumber=version,
            StatementId="s1",
            Action="lambda:GetLayerVersion",
            Principal="not-an-account",
        )
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400

    with pytest.raises(ClientError) as exc:
        lam.add_layer_version_permission(
            LayerName=layer_name,
            VersionNumber=version,
            StatementId="s2",
            Action="lambda:GetLayerVersion",
            Principal="210987654321",
            OrganizationId="o-a1b2c3d4e5",
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

    # The root-user ARN form the model allows is accepted.
    lam.add_layer_version_permission(
        LayerName=layer_name,
        VersionNumber=version,
        StatementId="s3",
        Action="lambda:GetLayerVersion",
        Principal="arn:aws:iam::210987654321:root",
    )


def test_lambda_layer_version_permission_survives_persistence_roundtrip(lambda_svc_isolated):
    """A layer version's permission policy is part of the persisted state:
    gone after the layers are cleared, back after restore_state."""
    svc, _ = lambda_svc_isolated
    original_layers = dict(svc._layers._data)
    layer_name = "perm-persist-layer"

    try:
        svc._layers._data.clear()
        status, _headers, _body = svc._publish_layer_version(layer_name, {"Content": {}})
        assert status == 201

        status, _headers, _body = svc._add_layer_version_permission(
            layer_name,
            1,
            {"StatementId": "persisted", "Action": "lambda:GetLayerVersion", "Principal": "*"},
        )
        assert status == 201
        revision_id = json.loads(_body)["RevisionId"]

        state = svc.get_state()
        svc._layers._data.clear()
        status, _headers, _body = svc._get_layer_version_policy(layer_name, 1)
        assert status == 404

        svc.load_persisted_state(state)
        status, _headers, body = svc._get_layer_version_policy(layer_name, 1)
        assert status == 200
        restored = json.loads(body)
        assert json.loads(restored["Policy"])["Statement"][0]["Sid"] == "persisted"
        assert restored["RevisionId"] == revision_id
    finally:
        svc._layers._data.clear()
        svc._layers._data.update(original_layers)

def test_lambda_warm_worker_invalidation(lam):
    """Create function with code v1, invoke, update code to v2, invoke again — must see v2."""
    import io as _io
    import zipfile as _zf

    fname = "lambda-worker-invalidation-test"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass

    # v1 code
    code_v1 = b'def handler(event, context):\n    return {"version": 1}\n'
    buf1 = _io.BytesIO()
    with _zf.ZipFile(buf1, "w") as z:
        z.writestr("index.py", code_v1)
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf1.getvalue()},
    )

    # Invoke v1
    resp1 = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
    payload1 = json.loads(resp1["Payload"].read())
    assert payload1["version"] == 1

    # Update to v2
    code_v2 = b'def handler(event, context):\n    return {"version": 2}\n'
    buf2 = _io.BytesIO()
    with _zf.ZipFile(buf2, "w") as z:
        z.writestr("index.py", code_v2)
    lam.update_function_code(FunctionName=fname, ZipFile=buf2.getvalue())

    # Invoke v2
    resp2 = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
    payload2 = json.loads(resp2["Payload"].read())
    assert payload2["version"] == 2

def test_lambda_event_invoke_config_crud(lam):
    """Put/Get/Delete EventInvokeConfig lifecycle."""
    code = "def handler(e,c): return {}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName="eic-fn", Runtime="python3.11",
        Role=_LAMBDA_ROLE, Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )

    lam.put_function_event_invoke_config(
        FunctionName="eic-fn",
        MaximumRetryAttempts=1,
        MaximumEventAgeInSeconds=300,
    )
    cfg = lam.get_function_event_invoke_config(FunctionName="eic-fn")
    assert cfg["MaximumRetryAttempts"] == 1
    assert cfg["MaximumEventAgeInSeconds"] == 300

    lam.delete_function_event_invoke_config(FunctionName="eic-fn")
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError) as exc:
        lam.get_function_event_invoke_config(FunctionName="eic-fn")
    arn = lam.get_function(FunctionName="eic-fn")["Configuration"]["FunctionArn"] + ":$LATEST"
    assert exc.value.response["Error"]["Message"] == f"The function {arn} doesn't have an EventInvokeConfig"

    # A setting never given is left out, Update merges, and a Put with no setting is refused (AWS capture).
    put = lam.put_function_event_invoke_config(FunctionName="eic-fn", MaximumRetryAttempts=1)
    assert (put["FunctionArn"], put["MaximumRetryAttempts"], put["DestinationConfig"]) == (
        arn, 1, {"OnSuccess": {}, "OnFailure": {}})
    assert "MaximumEventAgeInSeconds" not in lam.get_function_event_invoke_config(FunctionName="eic-fn")
    updated = lam.update_function_event_invoke_config(FunctionName="eic-fn", MaximumEventAgeInSeconds=120)
    assert (updated["MaximumRetryAttempts"], updated["MaximumEventAgeInSeconds"]) == (1, 120)
    with pytest.raises(ClientError) as exc:
        lam.put_function_event_invoke_config(FunctionName="eic-fn")
    assert exc.value.response["Error"] == {
        "Code": "InvalidParameterValueException",
        "Message": "You must specify at least one of error handling or destination setting."}

    lam.delete_function(FunctionName="eic-fn")


def test_lambda_event_invoke_configs_are_isolated_by_qualifier(lam):
    """Versions and $LATEST retain independent async invocation configs."""
    suffix = _uuid_mod.uuid4().hex[:8]
    fn = f"eic-qualified-{suffix}"
    code = "def handler(e,c): return {}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.11",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )
    version = lam.publish_version(FunctionName=fn)["Version"]

    try:
        lam.put_function_event_invoke_config(
            FunctionName=fn,
            Qualifier="$LATEST",
            MaximumRetryAttempts=0,
        )
        lam.put_function_event_invoke_config(
            FunctionName=fn,
            Qualifier=version,
            MaximumRetryAttempts=1,
        )

        latest = lam.get_function_event_invoke_config(
            FunctionName=fn, Qualifier="$LATEST"
        )
        published = lam.get_function_event_invoke_config(
            FunctionName=fn, Qualifier=version
        )
        assert latest["MaximumRetryAttempts"] == 0
        assert latest["FunctionArn"].endswith(":$LATEST")
        assert published["MaximumRetryAttempts"] == 1
        assert published["FunctionArn"].endswith(f":{version}")

        configs = lam.list_function_event_invoke_configs(FunctionName=fn)[
            "FunctionEventInvokeConfigs"
        ]
        assert {config["FunctionArn"] for config in configs} == {
            latest["FunctionArn"], published["FunctionArn"]
        }

        lam.delete_function_event_invoke_config(
            FunctionName=fn, Qualifier="$LATEST"
        )
        assert lam.get_function_event_invoke_config(
            FunctionName=fn, Qualifier=version
        )["MaximumRetryAttempts"] == 1
    finally:
        lam.delete_function(FunctionName=fn)


def test_lambda_provisioned_concurrency_crud(lam):
    """Put/Get/Delete ProvisionedConcurrencyConfig lifecycle."""
    code = "def handler(e,c): return {}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName="pc-fn", Runtime="python3.11",
        Role=_LAMBDA_ROLE, Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
        Publish=True,
    )
    versions = lam.list_versions_by_function(FunctionName="pc-fn")["Versions"]
    ver = [v for v in versions if v["Version"] != "$LATEST"][0]["Version"]

    lam.put_provisioned_concurrency_config(
        FunctionName="pc-fn",
        Qualifier=ver,
        ProvisionedConcurrentExecutions=5,
    )
    cfg = lam.get_provisioned_concurrency_config(
        FunctionName="pc-fn", Qualifier=ver,
    )
    assert cfg["RequestedProvisionedConcurrentExecutions"] == 5

    lam.delete_provisioned_concurrency_config(
        FunctionName="pc-fn", Qualifier=ver,
    )
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError):
        lam.get_provisioned_concurrency_config(FunctionName="pc-fn", Qualifier=ver)

    lam.delete_function(FunctionName="pc-fn")

def test_lambda_image_create_invoke(lam):
    """CreateFunction with PackageType Image + GetFunction returns ImageUri."""
    lam.create_function(
        FunctionName="img-test-v39",
        PackageType="Image",
        Code={"ImageUri": "my-repo/my-image:latest"},
        Role="arn:aws:iam::000000000000:role/test",
        Timeout=30,
    )
    desc = lam.get_function(FunctionName="img-test-v39")
    assert desc["Configuration"]["PackageType"] == "Image"
    assert desc["Code"]["RepositoryType"] == "ECR"
    assert desc["Code"]["ImageUri"] == "my-repo/my-image:latest"
    lam.delete_function(FunctionName="img-test-v39")

def test_lambda_update_code_image_uri(lam):
    """UpdateFunctionCode with ImageUri updates the image."""
    lam.create_function(
        FunctionName="img-update-v39",
        PackageType="Image",
        Code={"ImageUri": "my-repo/my-image:v1"},
        Role="arn:aws:iam::000000000000:role/test",
    )
    lam.update_function_code(FunctionName="img-update-v39", ImageUri="my-repo/my-image:v2")
    desc = lam.get_function(FunctionName="img-update-v39")
    assert desc["Code"]["ImageUri"] == "my-repo/my-image:v2"
    lam.delete_function(FunctionName="img-update-v39")

def test_lambda_provided_runtime_create(lam):
    """CreateFunction with provided.al2023 runtime accepts bootstrap handler."""
    import io
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("bootstrap", "#!/bin/sh\necho ok\n")
    lam.create_function(
        FunctionName="provided-test-v39",
        Runtime="provided.al2023",
        Handler="bootstrap",
        Code={"ZipFile": buf.getvalue()},
        Role="arn:aws:iam::000000000000:role/test",
    )
    desc = lam.get_function_configuration(FunctionName="provided-test-v39")
    assert desc["Runtime"] == "provided.al2023"
    assert desc["Handler"] == "bootstrap"
    lam.delete_function(FunctionName="provided-test-v39")


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
def test_lambda_provided_runtime_docker_invoke(lam):
    """Invoke a provided.al2023 Lambda via the Docker executor.

    Uses a shell-script bootstrap that implements the Lambda Runtime API
    (GET /invocation/next, POST /invocation/{id}/response).
    """
    # Shell bootstrap implementing the Lambda Runtime API protocol.
    # Must loop: the RIE expects the bootstrap to poll for invocations.
    bootstrap_script = (
        "#!/bin/sh\n"
        'RUNTIME_API="${AWS_LAMBDA_RUNTIME_API}"\n'
        "while true; do\n"
        '  RESP=$(curl -s -D /tmp/headers '
        '"http://${RUNTIME_API}/2018-06-01/runtime/invocation/next")\n'
        '  REQUEST_ID=$(grep -i "Lambda-Runtime-Aws-Request-Id" /tmp/headers '
        '| tr -d "\\r" | cut -d" " -f2)\n'
        '  curl -s -X POST '
        '"http://${RUNTIME_API}/2018-06-01/runtime/invocation/${REQUEST_ID}/response" '
        "-d '{\"statusCode\":200,\"body\":\"hello from provided\"}'\n"
        "done\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("bootstrap")
        info.external_attr = 0o755 << 16  # executable
        zf.writestr(info, bootstrap_script)

    func_name = f"provided-docker-test-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=func_name,
        Runtime="provided.al2023",
        Handler="bootstrap",
        Code={"ZipFile": buf.getvalue()},
        Role="arn:aws:iam::000000000000:role/test",
        Timeout=30,
    )
    try:
        resp = lam.invoke(FunctionName=func_name, Payload=json.dumps({"key": "value"}))
        payload = json.loads(resp["Payload"].read())
        assert payload["statusCode"] == 200
        assert payload["body"] == "hello from provided"
    finally:
        lam.delete_function(FunctionName=func_name)


def test_lambda_provided_runtime_env_has_function_vars(monkeypatch, tmp_path):
    """_execute_function_provided re-injects AWS_LAMBDA_FUNCTION_MEMORY_SIZE /
    _VERSION / LOG_STREAM_NAME from the function config (#1060).

    _runtime_env_vars() strips these reserved names from the user env, so the
    executor must set them itself — the Rust lambda_runtime crate panics when
    AWS_LAMBDA_FUNCTION_MEMORY_SIZE is absent. The bootstrap here echoes the
    env back through the Runtime API."""
    from ministack.services import lambda_svc as lmod

    bootstrap_script = (
        "#!/usr/bin/env python3\n"
        "import json, os, urllib.request\n"
        "api = os.environ['AWS_LAMBDA_RUNTIME_API']\n"
        "nxt = urllib.request.urlopen(f'http://{api}/2018-06-01/runtime/invocation/next')\n"
        "rid = nxt.headers['Lambda-Runtime-Aws-Request-Id']\n"
        "body = json.dumps({\n"
        "    'memory': os.environ.get('AWS_LAMBDA_FUNCTION_MEMORY_SIZE'),\n"
        "    'version': os.environ.get('AWS_LAMBDA_FUNCTION_VERSION'),\n"
        "    'log_stream': os.environ.get('AWS_LAMBDA_LOG_STREAM_NAME'),\n"
        "}).encode()\n"
        "urllib.request.urlopen(urllib.request.Request(\n"
        "    f'http://{api}/2018-06-01/runtime/invocation/{rid}/response',\n"
        "    data=body, method='POST'))\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("bootstrap")
        info.external_attr = 0o755 << 16
        zf.writestr(info, bootstrap_script)

    func = {
        "config": {
            "FunctionName": "provided-env-1060",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:provided-env-1060",
            "MemorySize": 512,
            "Version": "$LATEST",
            "Timeout": 20,
            "Handler": "bootstrap",
            # Reserved names are stripped from the user env — the runtime
            # values must come from the function config, not from here.
            "Environment": {"Variables": {"AWS_LAMBDA_FUNCTION_MEMORY_SIZE": "9999"}},
        },
        "code_zip": buf.getvalue(),
    }
    # This process shares the server's cache directory, which a reset on the server removes; use a private one.
    monkeypatch.setattr(lmod, "_PROVIDED_CODE_CACHE", str(tmp_path / "provided"))
    monkeypatch.setattr(lmod, "_provided_code_dirs", {})
    result = lmod._execute_function_provided(func, {"ping": "pong"}, request_id="request-1")
    assert not result.get("error"), result
    body = result["body"]
    assert body["memory"] == "512"
    assert body["version"] == "$LATEST"
    assert body["log_stream"]


def test_lambda_provided_one_shot_logs_more_than_a_pipe_holds(monkeypatch, tmp_path):
    """The one-shot executor reads the log only after the reply, so it must not fill a pipe."""
    from ministack.services import lambda_svc as lmod

    bootstrap_script = (
        "#!/usr/bin/env python3\n"
        "import os, urllib.request\n"
        "api = os.environ['AWS_LAMBDA_RUNTIME_API']\n"
        "nxt = urllib.request.urlopen(f'http://{api}/2018-06-01/runtime/invocation/next')\n"
        "rid = nxt.headers['Lambda-Runtime-Aws-Request-Id']\n"
        "for i in range(50000):\n"
        "    print('upload', i, flush=True)\n"
        "urllib.request.urlopen(urllib.request.Request(\n"
        "    f'http://{api}/2018-06-01/runtime/invocation/{rid}/response',\n"
        "    data=b'{\"ok\": true}', method='POST'))\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("bootstrap")
        info.external_attr = 0o755 << 16
        zf.writestr(info, bootstrap_script)
    func = {
        "config": {
            "FunctionName": "provided-log",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:provided-log",
            "Timeout": 15,
            "Handler": "bootstrap",
        },
        "code_zip": buf.getvalue(),
    }
    monkeypatch.setattr(lmod, "_PROVIDED_CODE_CACHE", str(tmp_path / "provided"))
    monkeypatch.setattr(lmod, "_provided_code_dirs", {})
    result = lmod._execute_function_provided(func, {}, request_id="request-1")
    assert result["body"] == {"ok": True}, result
    assert "upload 49999" in result["log"]


def test_lambda_provided_runtime_parallel_invocations(monkeypatch, tmp_path):
    """Concurrent provided.* invocations must not fail with ETXTBSY (#1051).

    Pre-fix, every invocation extracted the code zip into its own tempdir;
    while one thread still held the extraction's write fd on ``bootstrap``,
    another thread's Popen fork let the child inherit it and execve failed
    with 'Text file busy'. Post-fix all invocations share one read-only
    per-sha extraction and spawns are serialized against extraction."""
    import concurrent.futures
    import hashlib

    from ministack.services import lambda_svc as lmod

    bootstrap_script = (
        "#!/usr/bin/env python3\n"
        "import json, os, urllib.request\n"
        "api = os.environ['AWS_LAMBDA_RUNTIME_API']\n"
        "nxt = urllib.request.urlopen(f'http://{api}/2018-06-01/runtime/invocation/next')\n"
        "rid = nxt.headers['Lambda-Runtime-Aws-Request-Id']\n"
        "event = json.loads(nxt.read())\n"
        "urllib.request.urlopen(urllib.request.Request(\n"
        "    f'http://{api}/2018-06-01/runtime/invocation/{rid}/response',\n"
        "    data=json.dumps({'echo': event.get('n')}).encode(), method='POST'))\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("bootstrap")
        info.external_attr = 0o755 << 16
        zf.writestr(info, bootstrap_script)

    func = {
        "config": {
            "FunctionName": "provided-parallel-1051",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:provided-parallel-1051",
            "MemorySize": 128,
            "Timeout": 20,
            "Handler": "bootstrap",
        },
        "code_zip": buf.getvalue(),
    }

    # This process shares the server's cache directory, which a reset on the server removes; use a private one.
    monkeypatch.setattr(lmod, "_PROVIDED_CODE_CACHE", str(tmp_path / "provided"))
    monkeypatch.setattr(lmod, "_provided_code_dirs", {})
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(
            lambda i: lmod._execute_function_provided(func, {"n": i}, request_id=f"request-{i}"), range(8)))

    for i, r in enumerate(results):
        assert not r.get("error"), f"invocation {i} failed: {r}"
        assert r["body"]["echo"] == i

    # All invocations shared a single per-sha extraction directory.
    sha = hashlib.sha256(func["code_zip"]).hexdigest()
    code_dir = lmod._provided_code_dirs.get(sha)
    assert code_dir and os.path.isdir(code_dir)


def test_apigwv2_nodejs_lambda_proxy(lam, apigw):
    """API Gateway v2 HTTP API should invoke Node.js Lambda via warm worker, not return mock."""
    import urllib.request as _urlreq

    from botocore.exceptions import ClientError

    fname = f"apigwv2-node-{_uuid_mod.uuid4().hex[:8]}"
    api_id = None
    code = (
        "exports.handler = async (event) => ({"
        " statusCode: 200,"
        " body: JSON.stringify({ route: event.routeKey, method: event.requestContext.http.method })"
        "});"
    )
    try:
        lam.create_function(
            FunctionName=fname,
            Runtime="nodejs20.x",
            Role="arn:aws:iam::000000000000:role/test-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip_js(code, "index.js")},
        )
        api_id = apigw.create_api(Name=f"v2-node-{fname}", ProtocolType="HTTP")["ApiId"]
        int_id = apigw.create_integration(
            ApiId=api_id,
            IntegrationType="AWS_PROXY",
            IntegrationUri=f"arn:aws:lambda:us-east-1:000000000000:function:{fname}",
            PayloadFormatVersion="2.0",
        )["IntegrationId"]
        apigw.create_route(ApiId=api_id, RouteKey="GET /test", Target=f"integrations/{int_id}")
        apigw.create_stage(ApiId=api_id, StageName="$default")

        req = _urlreq.Request(
            f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/$default/test",
            method="GET",
        )
        req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
        with patch_endpoint_dns():
            resp = _urlreq.urlopen(req).read().decode()
        body = json.loads(resp)

        assert body.get("route") == "GET /test", f"Expected handler result, got: {resp}"
        assert body.get("method") == "GET"
    finally:
        if api_id is not None:
            try:
                apigw.delete_api(ApiId=api_id)
            except ClientError:
                pass
        try:
            lam.delete_function(FunctionName=fname)
        except ClientError:
            pass


def test_lambda_nodejs_esm_mjs_handler(lam):
    """Node.js .mjs (ESM) handlers should be loaded via dynamic import() fallback.

    Creates a ZIP with two .mjs files:
      - utils.mjs: exports a helper function using ESM `export` syntax
      - index.mjs: imports utils.mjs via ESM `import` statement and uses it

    This verifies that:
      1. .mjs files are loaded via import() instead of require()
      2. ESM import/export syntax works between modules
      3. The handler's return value is correctly propagated
    """
    fname = f"lam-esm-{_uuid_mod.uuid4().hex[:8]}"

    utils_code = (
        "export function greet(name) {\n"
        "  return `Hello, ${name} from ESM!`;\n"
        "}\n"
        "\n"
        "export const VERSION = '1.0.0';\n"
    )

    handler_code = (
        "import { greet, VERSION } from './utils.mjs';\n"
        "\n"
        "export const handler = async (event) => {\n"
        "  const name = event.name || 'World';\n"
        "  return {\n"
        "    statusCode: 200,\n"
        "    body: JSON.stringify({\n"
        "      message: greet(name),\n"
        "      version: VERSION,\n"
        "      esm: true,\n"
        "    }),\n"
        "  };\n"
        "};\n"
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.mjs", handler_code)
        z.writestr("utils.mjs", utils_code)

    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )
    try:
        resp = lam.invoke(
            FunctionName=fname,
            Payload=json.dumps({"name": "MiniStack"}),
        )
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, f"Lambda error: {resp['Payload'].read().decode()}"
        payload = json.loads(resp["Payload"].read())
        assert payload["statusCode"] == 200
        body = json.loads(payload["body"])
        assert body["message"] == "Hello, MiniStack from ESM!"
        assert body["version"] == "1.0.0"
        assert body["esm"] is True
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_warm_worker_uses_layer(lam):
    """Warm worker should extract layers and make their code available to the handler."""
    # Create a layer with a Python module
    layer_buf = io.BytesIO()
    with zipfile.ZipFile(layer_buf, "w") as z:
        z.writestr("python/myhelper.py", "LAYER_VALUE = 'from-layer'\n")
    layer_resp = lam.publish_layer_version(
        LayerName="warm-layer-test",
        Content={"ZipFile": layer_buf.getvalue()},
        CompatibleRuntimes=["python3.12"],
    )
    layer_arn = layer_resp["LayerVersionArn"]

    # Create a function that imports from the layer
    func_code = (
        "import myhelper\n"
        "def handler(event, context):\n"
        "    return {'value': myhelper.LAYER_VALUE}\n"
    )
    func_buf = io.BytesIO()
    with zipfile.ZipFile(func_buf, "w") as z:
        z.writestr("index.py", func_code)

    fname = f"warm-layer-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test",
        Handler="index.handler",
        Code={"ZipFile": func_buf.getvalue()},
        Layers=[layer_arn],
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, f"Lambda error: {resp.get('FunctionError')}"
        payload = json.loads(resp["Payload"].read())
        assert payload["value"] == "from-layer"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_nodejs_esm_type_module(lam):
    """Node.js ESM via package.json type:module should trigger ERR_REQUIRE_ESM fallback."""
    fname = f"lam-esm-type-{_uuid_mod.uuid4().hex[:8]}"

    handler_code = (
        "export const handler = async (event) => ({\n"
        "  statusCode: 200,\n"
        "  body: 'type-module-works',\n"
        "});\n"
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.js", handler_code)
        z.writestr("package.json", '{"type": "module"}')

    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )
    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, f"Lambda error: {resp['Payload'].read().decode()}"
        payload = json.loads(resp["Payload"].read())
        assert payload["statusCode"] == 200
        assert payload["body"] == "type-module-works"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_nodejs_esm_top_level_await(lam):
    """Node.js ESM handlers using top-level await must load via ERR_REQUIRE_ASYNC_MODULE fallback.

    Node's `require(esm)` interop throws ERR_REQUIRE_ASYNC_MODULE — a
    distinct error code from ERR_REQUIRE_ESM — specifically when the
    required module's graph contains a top-level `await`, since a
    synchronous require() can never wait on an async operation. This is
    AWS's own documented Lambda cold-start pattern (module-scope
    `await someClient.send(...)` to force connection setup during Init,
    before the first invocation), so handlers using it must still load.
    """
    fname = f"lam-esm-tla-{_uuid_mod.uuid4().hex[:8]}"

    handler_code = (
        "await Promise.resolve();\n"
        "export const handler = async (event) => ({\n"
        "  statusCode: 200,\n"
        "  body: 'top-level-await-works',\n"
        "});\n"
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.mjs", handler_code)

    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )
    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, f"Lambda error: {resp['Payload'].read().decode()}"
        payload = json.loads(resp["Payload"].read())
        assert payload["statusCode"] == 200
        assert payload["body"] == "top-level-await-works"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_warm_worker_nodejs_uses_layer(lam):
    """Warm worker should extract Node.js layers and make packages available via require()."""
    # Create a layer with a Node.js module under nodejs/node_modules/
    layer_buf = io.BytesIO()
    with zipfile.ZipFile(layer_buf, "w") as z:
        z.writestr(
            "nodejs/node_modules/layerhelper/index.js",
            "module.exports.LAYER_VALUE = 'from-node-layer';\n",
        )
    layer_resp = lam.publish_layer_version(
        LayerName="warm-node-layer-test",
        Content={"ZipFile": layer_buf.getvalue()},
        CompatibleRuntimes=["nodejs20.x"],
    )
    layer_arn = layer_resp["LayerVersionArn"]

    # Create a Node.js function that requires the layer package
    handler_code = (
        "const helper = require('layerhelper');\n"
        "exports.handler = async (event) => {\n"
        "  return { value: helper.LAYER_VALUE };\n"
        "};\n"
    )
    func_buf = io.BytesIO()
    with zipfile.ZipFile(func_buf, "w") as z:
        z.writestr("index.js", handler_code)

    fname = f"warm-node-layer-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": func_buf.getvalue()},
        Layers=[layer_arn],
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, f"Lambda error: {resp['Payload'].read().decode()}"
        payload = json.loads(resp["Payload"].read())
        assert payload["value"] == "from-node-layer"
    finally:
        lam.delete_function(FunctionName=fname)

def test_lambda_warm_worker_nodejs_esm_uses_layer(lam):
    """ESM .mjs handler must be able to import packages from a Lambda Layer.

    This is the combined case of ESM support (PR #238) and Layer extraction
    (PR #236). Node.js ESM import() does not use NODE_PATH, so the runtime
    symlinks layer packages into code/node_modules/ for ancestor-tree resolution.
    """
    # Create a layer with a Node.js package under nodejs/node_modules/
    layer_buf = io.BytesIO()
    with zipfile.ZipFile(layer_buf, "w") as z:
        z.writestr(
            "nodejs/node_modules/esmhelper/index.js",
            "module.exports.LAYER_VALUE = 'from-esm-layer';\n",
        )
    layer_resp = lam.publish_layer_version(
        LayerName="warm-esm-layer-test",
        Content={"ZipFile": layer_buf.getvalue()},
        CompatibleRuntimes=["nodejs20.x"],
    )
    layer_arn = layer_resp["LayerVersionArn"]

    # Create an ESM handler that uses native import to load the layer package.
    # The layer package exports via CJS but Node.js ESM can import CJS modules.
    # Native import does NOT use NODE_PATH — this is the bug we are testing.
    handler_code = (
        "import helper from 'esmhelper';\n"
        "export const handler = async (event) => {\n"
        "  return { value: helper.LAYER_VALUE, esm: true };\n"
        "};\n"
    )
    func_buf = io.BytesIO()
    with zipfile.ZipFile(func_buf, "w") as z:
        z.writestr("index.mjs", handler_code)

    fname = f"warm-esm-layer-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": func_buf.getvalue()},
        Layers=[layer_arn],
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        assert resp["StatusCode"] == 200
        assert "FunctionError" not in resp, f"Lambda error: {resp['Payload'].read().decode()}"
        payload = json.loads(resp["Payload"].read())
        assert payload["value"] == "from-esm-layer"
        assert payload["esm"] is True
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.parametrize("runtime", ["python3.12", "nodejs20.x"])
def test_lambda_one_shot_child_process_stdout_is_log(runtime):
    if runtime.startswith("nodejs"):
        if not shutil.which("node"):
            pytest.skip("needs node")
        code = _make_zip_js(
            "const { spawnSync } = require('child_process');\n"
            "exports.handler = async () => {\n"
            "  spawnSync(process.execPath, ['-e', 'console.log(\\'upload 1\\')'], { stdio: 'inherit' });\n"
            "  return { ok: true };\n"
            "};\n")
    else:
        code = _make_zip(
            "import subprocess, sys\n"
            "def handler(event, context):\n"
            "    subprocess.run([sys.executable, '-c', 'print(\\'upload 1\\')'], check=True)\n"
            "    return {'ok': True}\n")
    config = {"FunctionName": "one-shot", "Runtime": runtime, "Handler": "index.handler",
              "MemorySize": 128, "Timeout": 30,
              "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:one-shot"}
    result = _lambda_mod._execute_function_local({"config": config, "code_zip": code}, {}, "req-1")
    assert result["body"] == {"ok": True}, result
    assert "upload 1" in result["log"]


def test_lambda_one_shot_crash_with_a_detached_child_is_an_exit():
    code = _make_zip(
        "import os, subprocess, sys\n"
        "def handler(event, context):\n"
        "    subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(20)'], start_new_session=True)\n"
        "    os._exit(3)\n")
    config = {"FunctionName": "one-shot", "Runtime": "python3.12", "Handler": "index.handler",
              "MemorySize": 128, "Timeout": 15,
              "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:one-shot"}
    started = time.monotonic()
    result = _lambda_mod._execute_function_local({"config": config, "code_zip": code}, {}, "req-2")
    assert time.monotonic() - started < 10
    assert result["body"]["errorType"] == "Runtime.ExitError", result


# ---------------------------------------------------------------------------
# Terraform compatibility tests
# ---------------------------------------------------------------------------


def test_lambda_image_no_default_runtime_handler(lam):
    """Image-based functions must not get default runtime/handler values."""
    fname = "tf-compat-image-no-defaults"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    resp = lam.create_function(
        FunctionName=fname,
        PackageType="Image",
        Code={"ImageUri": "my-repo/my-image:latest"},
        Role=_LAMBDA_ROLE,
        Timeout=30,
    )
    try:
        assert resp["PackageType"] == "Image"
        assert resp["Runtime"] == "", f"Expected empty Runtime for Image, got {resp['Runtime']!r}"
        assert resp["Handler"] == "", f"Expected empty Handler for Image, got {resp['Handler']!r}"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_image_preserves_image_config(lam):
    """ImageConfig provided at creation must be preserved in the GetFunction response."""
    fname = "tf-compat-image-config"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    lam.create_function(
        FunctionName=fname,
        PackageType="Image",
        Code={"ImageUri": "my-repo/my-image:latest"},
        Role=_LAMBDA_ROLE,
        ImageConfig={"Command": ["main.lambda_handler"]},
    )
    try:
        get_resp = lam.get_function(FunctionName=fname)
        cfg = get_resp["Configuration"]
        assert "ImageConfigResponse" in cfg, "ImageConfigResponse missing from get_function response"
        assert cfg["ImageConfigResponse"]["ImageConfig"]["Command"] == ["main.lambda_handler"]
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_empty_dead_letter_config(lam):
    """Functions without DeadLetterConfig must return empty dict, not {TargetArn: ''}."""
    fname = "tf-compat-no-dlc"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    resp = lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Handler="index.handler",
        Role=_LAMBDA_ROLE,
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    try:
        dlc = resp.get("DeadLetterConfig", {})
        assert dlc == {} or "TargetArn" not in dlc or dlc.get("TargetArn") == "", \
            f"Expected empty DeadLetterConfig, got {dlc!r}"
        assert dlc.get("TargetArn") is None or dlc == {}, \
            f"DeadLetterConfig should not have TargetArn when unconfigured, got {dlc!r}"
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.parametrize("target_arn", [
    "arn:aws:lambda:us-east-1:000000000000:function:not-a-dlq",
    "arn:aws:sqs:us-west-2:000000000000:foreign-dlq",
    "arn:aws:sqs:us-east-1:000000000000:",
])
def test_lambda_dead_letter_config_rejects_invalid_target_arns(lam, target_arn):
    fname = f"tf-compat-invalid-dlq-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Handler="index.handler",
        Role=_LAMBDA_ROLE,
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    try:
        with pytest.raises(ClientError) as exc:
            lam.update_function_configuration(
                FunctionName=fname,
                DeadLetterConfig={"TargetArn": target_arn},
            )

        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
        cfg = lam.get_function_configuration(FunctionName=fname)
        assert "DeadLetterConfig" not in cfg or not cfg["DeadLetterConfig"].get("TargetArn")
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.parametrize("destination_arn", [
    "arn:aws:states:us-east-1:000000000000:stateMachine:not-a-destination",
    "arn:aws:sqs:us-west-2:000000000000:foreign-destination",
    "arn:aws:sqs:us-east-1:000000000000:",
])
def test_lambda_event_invoke_config_rejects_invalid_destination_arns(lam, destination_arn):
    fname = f"tf-compat-invalid-dest-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Handler="index.handler",
        Role=_LAMBDA_ROLE,
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    try:
        with pytest.raises(ClientError) as exc:
            lam.put_function_event_invoke_config(
                FunctionName=fname,
                MaximumRetryAttempts=0,
                DestinationConfig={"OnFailure": {"Destination": destination_arn}},
            )

        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
        with pytest.raises(ClientError) as get_exc:
            lam.get_function_event_invoke_config(FunctionName=fname)
        assert get_exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        lam.delete_function(FunctionName=fname)


def test_esm_sqs_no_starting_position(lam, sqs):
    """SQS event source mappings must not include StartingPosition."""
    fname = "tf-compat-esm-sqs"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Handler="index.handler",
        Role=_LAMBDA_ROLE,
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    q_url = sqs.create_queue(QueueName="tf-compat-esm-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    esm_uuid = None
    try:
        resp = lam.create_event_source_mapping(
            EventSourceArn=q_arn,
            FunctionName=fname,
            BatchSize=5,
            Enabled=True,
        )
        esm_uuid = resp["UUID"]
        assert "StartingPosition" not in resp, \
            f"SQS ESM should not have StartingPosition, got {resp.get('StartingPosition')!r}"

        get_resp = lam.get_event_source_mapping(UUID=esm_uuid)
        assert "StartingPosition" not in get_resp, \
            "StartingPosition should not appear in get_event_source_mapping for SQS"
    finally:
        if esm_uuid:
            lam.delete_event_source_mapping(UUID=esm_uuid)
        lam.delete_function(FunctionName=fname)
        sqs.delete_queue(QueueUrl=q_url)


def test_esm_kinesis_has_starting_position(lam, kin):
    """Kinesis event source mappings must include StartingPosition."""
    fname = "tf-compat-esm-kinesis"
    stream_name = "tf-compat-esm-stream"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    try:
        kin.delete_stream(StreamName=stream_name, EnforceConsumerDeletion=True)
    except ClientError:
        pass

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Handler="index.handler",
        Role=_LAMBDA_ROLE,
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    kin.create_stream(StreamName=stream_name, ShardCount=1)
    stream_arn = kin.describe_stream(
        StreamName=stream_name
    )["StreamDescription"]["StreamARN"]

    esm_uuid = None
    try:
        resp = lam.create_event_source_mapping(
            EventSourceArn=stream_arn,
            FunctionName=fname,
            StartingPosition="TRIM_HORIZON",
            BatchSize=100,
            Enabled=True,
        )
        esm_uuid = resp["UUID"]
        assert "StartingPosition" in resp, "Kinesis ESM must include StartingPosition"
        assert resp["StartingPosition"] == "TRIM_HORIZON"
    finally:
        if esm_uuid:
            lam.delete_event_source_mapping(UUID=esm_uuid)
        lam.delete_function(FunctionName=fname)
        try:
            kin.delete_stream(StreamName=stream_name, EnforceConsumerDeletion=True)
        except ClientError:
            pass


def test_esm_response_no_function_name_field(lam, sqs):
    """ESM API responses should contain FunctionArn but not FunctionName (matching AWS)."""
    fname = "tf-compat-esm-no-fname"
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Handler="index.handler",
        Role=_LAMBDA_ROLE,
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
    )
    q_url = sqs.create_queue(QueueName="tf-compat-esm-fname-queue")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    esm_uuid = None
    try:
        resp = lam.create_event_source_mapping(
            EventSourceArn=q_arn,
            FunctionName=fname,
            BatchSize=5,
            Enabled=True,
        )
        esm_uuid = resp["UUID"]
        assert "FunctionArn" in resp, "ESM response must include FunctionArn"
        assert fname in resp["FunctionArn"], "FunctionArn must contain the function name"
    finally:
        if esm_uuid:
            lam.delete_event_source_mapping(UUID=esm_uuid)
        lam.delete_function(FunctionName=fname)
        sqs.delete_queue(QueueUrl=q_url)


# Cross-account layers (#2313). Capture keys refer to the AWS captures listed in the issue's
# evidence comment: "C.." (lambda-public-layer-accounts), "U.." (2313-uncertainties, -2),
# "X:.." (2313-uncertainties-4) and "Y:.." (2313-uncertainties-5). "Maintainer (n)" is a
# decision on the issue for what MiniStack cannot know offline.
# CloudWatch Lambda Insights, the layer people reference cross-account; nothing resolves the version locally.
_AWS_MANAGED_LAYER = "arn:aws:lambda:us-east-1:580247275435:layer:LambdaInsightsExtension:38"
_OTHER_REGION_LAYER = "arn:aws:lambda:eu-central-1:580247275435:layer:LambdaInsightsExtension:38"
_FOREIGN_ACCOUNT = "580247275435"
_FOREIGN_REGION = "us-east-1"
_FOREIGN_CODE_SIZE = 4198176
_CALLER_ACCOUNT = "000000000000"


def _via_endpoint(url):
    """Content.Location names MINISTACK_HOST/GATEWAY_PORT; aim it at MINISTACK_ENDPOINT."""
    endpoint = urlparse(_endpoint)
    return urlparse(url)._replace(scheme=endpoint.scheme, netloc=endpoint.netloc).geturl()


def _foreign_arn(layer_name, version=7, account=_FOREIGN_ACCOUNT):
    return f"arn:aws:lambda:{_FOREIGN_REGION}:{account}:layer:{layer_name}:{version}"


def _layer_access_denied(arn, caller=f"arn:aws:iam::{_CALLER_ACCOUNT}:root"):
    return (f"User: {caller} is not authorized to perform: lambda:GetLayerVersion on resource: {arn} "
            "because no resource-based policy allows the lambda:GetLayerVersion action")


def _import_handler(module):
    """Handler code reporting whether a layer module imports, and its VALUE."""
    return _make_zip(
        "def handler(e, c):\n    try:\n"
        f"        import {module}\n        return {{'value': getattr({module}, 'VALUE', True)}}\n"
        "    except ImportError:\n        return {'value': None}\n"
    )


def _layer_verdicts(arn):
    """(attach config, attach error, GetLayerVersionByArn payload, read error), in process;
    an error is (code, message) or None."""
    import ministack.services.lambda_svc as _lsvc

    version_config, err = _lsvc._resolve_layer_version_for_attachment(arn)
    status, _headers, body = _lsvc._get_layer_version_by_arn(arn)
    payload = json.loads(body)

    def error(response_body):
        parsed = json.loads(response_body)
        return parsed["__type"], parsed.get("message", "")
    return (version_config, err and error(err[2]),
            None if status >= 400 else payload, error(body) if status >= 400 else None)


@contextlib.contextmanager
def _foreign_layer(layer_name, version=7, granted_to=None, org_id=None, owner=_FOREIGN_ACCOUNT):
    """Seed one layer version in *owner*'s scope, grant it through the real
    AddLayerVersionPermission, and run the block as the consumer account."""
    import ministack.services.lambda_svc as _lsvc
    from ministack.core.responses import request_scope

    version_config = None
    if layer_name is not None:
        arn = _foreign_arn(layer_name, version, owner)
        version_config = {"LayerArn": arn.rsplit(":", 1)[0], "LayerVersionArn": arn, "Version": version,
                          "Content": {"CodeSize": _FOREIGN_CODE_SIZE}}
        _lsvc._layers.set_scoped(owner, _FOREIGN_REGION, layer_name,
                                 {"versions": [version_config], "next_version": version + 1})
    try:
        if granted_to is not None:
            grant = {"StatementId": "shared", "Action": "lambda:GetLayerVersion", "Principal": granted_to}
            if org_id:
                grant["OrganizationId"] = org_id
            with request_scope(owner, _FOREIGN_REGION):
                status, _headers, body = _lsvc._add_layer_version_permission(layer_name, version, grant)
            assert status == 201, body
        with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION):
            yield version_config
    finally:
        if layer_name is not None:
            _lsvc._layers.pop_scoped(owner, _FOREIGN_REGION, layer_name, None)


_DENIED = "AccessDeniedException"


# (seeded layer name, grant principal, explicit ARN, attachment error code, GetLayerVersionByArn error code)
@pytest.mark.parametrize(("layer_name", "granted_to", "arn", "attach_error", "read_error"), [
    pytest.param("owner-granted", _CALLER_ACCOUNT, None, None, None, id="account-grant"),
    pytest.param("root-granted", f"arn:aws:iam::{_CALLER_ACCOUNT}:root", None, None, None,
                 id="account-root-arn-grant"),
    pytest.param("everyone-granted", "*", None, None, None, id="wildcard-grant"),
    pytest.param("ungranted", None, None, _DENIED, _DENIED, id="no-grant"),  # C11
    pytest.param("granted-elsewhere", "111111111111", None, _DENIED, _DENIED, id="grant-to-another-account"),
    # A layer MiniStack holds refuses a version it does not hold, as AWS refuses a
    # version that does not exist (C5, U10) (maintainer (1)).
    pytest.param("partly-seeded", "*", _foreign_arn("partly-seeded", 35), _DENIED, _DENIED,
                 id="missing-version-of-held-layer"),
    # A layer MiniStack does not hold resolves as an empty version (maintainer (4)):
    # a public vendor layer (Datadog, C1) or an AWS extension (C3) answers 200 on
    # AWS, and offline a made-up ARN looks the same as a real one, though AWS
    # refuses the made-up one (C5, C6). CodeSize is 0 and the layer does not run.
    pytest.param(None, None, _foreign_arn("Datadog-Extension-ARM", 101, "464622532012"), None, None,
                 id="unheld-vendor-layer"),
    pytest.param(None, None, _foreign_arn("example-missing", 99999, "111111111111"), None, None,
                 id="unheld-made-up-layer"),
    # C3 captured :68 on AWS (200); any version resolves here (maintainer (4)).
    pytest.param(None, None, _AWS_MANAGED_LAYER, None, None, id="aws-published-extension"),
    # Another region is refused with the same denial on read and attach (C13, U6:cross-region).
    pytest.param(None, None, _OTHER_REGION_LAYER, _DENIED, _DENIED, id="another-region"),
    # Versions and names that cannot exist on AWS are refused with the same denial,
    # on read and attach (X:version-0, X:version-leading-zero, X:name-141-chars).
    pytest.param(None, None, _foreign_arn("Datadog-Extension-ARM", 0, "464622532012"), _DENIED, _DENIED,
                 id="version-0"),
    pytest.param(None, None, _foreign_arn("Datadog-Extension-ARM", "0101", "464622532012"), _DENIED, _DENIED,
                 id="version-leading-zero"),
    pytest.param(None, None, _foreign_arn("a" * 141, 1, "464622532012"), _DENIED, _DENIED, id="name-141-chars"),
    # An ARN AWS rejects on shape (X:account-11-digits: 400 ValidationException) is not
    # resolved empty; it keeps the denial it had before #2313.
    pytest.param(None, None, _foreign_arn("Datadog-Extension-ARM", 101, "46462253201"), _DENIED, _DENIED,
                 id="malformed-account-keeps-denial"),
    # 12 non-ASCII digits: AWS's \d is ASCII, so presumably 400 there too (inferred from X:account-letters).
    pytest.param(None, None, _foreign_arn("Datadog-Extension-ARM", 101, "\u0664" * 12), _DENIED, _DENIED,
                 id="non-ascii-digit-account-keeps-denial"),
    pytest.param(None, None, _foreign_arn("Datadog.Extension", 101, "464622532012"), _DENIED, _DENIED,
                 id="name-with-dot-keeps-denial"),  # X:name-with-dot (AWS: 400 ValidationException)
    pytest.param(None, None, _foreign_arn("Datadog-Extension-ARM", 101, "464622532012").replace("arn:aws:", "arn:aws-cn:"),
                 _DENIED, _DENIED, id="partition-cn-keeps-denial"),  # X:partition-cn (AWS: 400 / 500)
    pytest.param(None, None, _foreign_arn("nope-not-here", 1, _CALLER_ACCOUNT),
                 "InvalidParameterValueException", "ResourceNotFoundException", id="own-account-layer-missing"),
])
def test_lambda_cross_account_layer_verdicts(layer_name, granted_to, arn, attach_error, read_error):
    """A held foreign layer answers through its grant: AWS resolves a `*` grant (C12)
    and denies an unshared layer (C11); account and root-ARN grants and a grant to
    another account follow the policy evaluator. Denials carry AWS's
    AccessDeniedException message (C11, C5, C13). A layer MiniStack does not hold
    resolves empty (maintainer (4)). The resolver does not read AUTH (see the next
    tests)."""
    arn = arn or _foreign_arn(layer_name)
    with _foreign_layer(layer_name, granted_to=granted_to):
        version_config, attach, payload, read = _layer_verdicts(arn)
    assert ((attach or [None])[0], (read or [None])[0]) == (attach_error, read_error)
    messages = {"InvalidParameterValueException": f"Layer version {arn} does not exist.",
                "ResourceNotFoundException": "The resource you requested does not exist."}
    for error in filter(None, (attach, read)):
        assert error[1] == messages.get(error[0], _layer_access_denied(arn))
    if attach_error is None:
        assert version_config["Content"]["CodeSize"] == (_FOREIGN_CODE_SIZE if layer_name else 0)
    if read_error is None:
        expected_size = _FOREIGN_CODE_SIZE if layer_name else 0
        assert (payload["LayerVersionArn"], payload["Content"]["CodeSize"]) == (arn, expected_size)
        assert not [key for key in payload if key.startswith("_")]


_UNHELD_LAYER = "arn:aws:lambda:us-east-1:464622532012:layer:Datadog-Extension-ARM:101"


def test_lambda_unheld_cross_account_layer_reads_as_empty_version(caplog):
    """GetLayerVersionByArn, and GetLayerVersion with the layer ARN as LayerName,
    answer the same body, as on AWS (C14 calls[0] equals C1 calls[0]; maintainer (2)).
    The body is the maintainer's empty layer (maintainer (3)): LayerArn derived from
    the ARN as AWS derives it (C1), LayerVersionArn, Version, and Content.CodeSize 0
    where AWS reports the real size. What only the publisher knows (C1: CodeSha256,
    Location, CreatedDate, Description, CompatibleArchitectures, signing ARNs) is
    left out. The log says the layer will not run."""
    import ministack.services.lambda_svc as _lsvc
    from ministack.core.responses import request_scope

    expected = {"LayerArn": _UNHELD_LAYER.rsplit(":", 1)[0], "LayerVersionArn": _UNHELD_LAYER,
                "Version": 101, "Content": {"CodeSize": 0}}
    with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION), caplog.at_level("WARNING", logger="lambda"):
        by_arn = _lsvc._get_layer_version_by_arn(_UNHELD_LAYER)
        by_name = _lsvc._get_layer_version(_UNHELD_LAYER.rsplit(":", 1)[0], 101)
    for status, _headers, body in (by_arn, by_name):
        assert status == 200, body
        assert json.loads(body) == expected
    assert any("is not held by MiniStack" in record.getMessage() and _UNHELD_LAYER in record.getMessage()
               for record in caplog.records)


def test_lambda_unheld_cross_account_layer_attaches(monkeypatch):
    """CreateFunction, GetFunction, GetFunctionConfiguration and
    UpdateFunctionConfiguration accept an unheld layer, as AWS does (C7 to C10: 201
    and 200). AWS reports its real CodeSize and, for a signed layer, both signing
    ARNs (C7 to C10). MiniStack reports {Arn, CodeSize: 0} (maintainer (3)), the key
    set AWS gives an unsigned layer (C12)."""
    import ministack.app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import lambda_svc

    # In process, so the execution role is not created; AUTH=true would refuse it.
    monkeypatch.setattr(app_mod, "AUTH", False)
    monkeypatch.setattr(lambda_svc, "_functions", AccountRegionScopedDict())
    x86_layer = "arn:aws:lambda:us-east-1:464622532012:layer:Datadog-Extension:101"
    with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION):
        status, _headers, body = lambda_svc._create_function({
            "FunctionName": "unheld-layer-fn", "Runtime": "python3.12", "Role": _LAMBDA_ROLE,
            "Handler": "index.handler", "Layers": [_UNHELD_LAYER],
            "Code": {"ZipFile": base64.b64encode(_make_zip("def handler(e, c): return 1")).decode()}})
        assert status == 201, body
        created = json.loads(body)
        assert created["Layers"] == [{"Arn": _UNHELD_LAYER, "CodeSize": 0}]
        _status, _headers, body = lambda_svc._get_function("unheld-layer-fn")
        assert json.loads(body)["Configuration"]["Layers"] == [{"Arn": _UNHELD_LAYER, "CodeSize": 0}]
        status, _headers, body = lambda_svc._update_config(
            "unheld-layer-fn", {"Layers": [x86_layer]})
        assert status == 200, body
        assert json.loads(body)["Layers"] == [{"Arn": x86_layer, "CodeSize": 0}]
        _status, _headers, body = lambda_svc._get_function_config("unheld-layer-fn")
        assert json.loads(body)["Layers"] == [{"Arn": x86_layer, "CodeSize": 0}]


_LAYER_ARN_PREFIX = "arn:aws:lambda:us-east-1:464622532012:layer:"  # 44 characters


@pytest.mark.parametrize(("layer_name", "version", "expected_status"), [
    pytest.param(_LAYER_ARN_PREFIX + "a" * 96, 1, 200, id="arn-140-chars"),   # Y:arn-total-140 (AWS 403; M(4))
    pytest.param(_LAYER_ARN_PREFIX + "a" * 97, 1, 400, id="arn-141-chars"),   # Y:arn-total-141
    pytest.param(_LAYER_ARN_PREFIX + "a" * 97, 0, 400, id="arn-141-chars-version-0"),  # Y:arn-total-141-version-0
    pytest.param("a" * 141, 1, 400, id="bare-name-141-chars"),                # Y:bare-name-141
    pytest.param("a" * 140, 1, 404, id="bare-name-140-chars"),                # Y:bare-name-140
])
def test_lambda_get_layer_version_layer_name_length(lam, layer_name, version, expected_status):
    """GetLayerVersion limits the whole LayerName, a layer ARN included, to 140
    characters, before it checks the version (Y:*). A layer ARN of 140 characters
    goes on to the by-ARN path, where an unheld layer resolves empty (maintainer (4);
    AWS answers 403 for this made-up name, Y:arn-total-140)."""
    if expected_status == 200:
        assert lam.get_layer_version(LayerName=layer_name, VersionNumber=version)["Content"] == {"CodeSize": 0}
        return
    with pytest.raises(ClientError) as exc:
        lam.get_layer_version(LayerName=layer_name, VersionNumber=version)
    error = exc.value.response
    assert error["ResponseMetadata"]["HTTPStatusCode"] == expected_status
    if expected_status == 400:
        assert error["Error"]["Code"] == "ValidationException"
        assert error["Error"]["Message"] == (
            f"1 validation error detected: Value '{layer_name}' at 'layerName' failed to satisfy "
            "constraint: Member must have length less than or equal to 140")
    else:
        assert error["Error"]["Message"] == "The resource you requested does not exist."


def test_lambda_get_layer_version_by_arn_has_no_layer_name_limit(lam):
    """GetLayerVersionByArn has no LayerName member, so a 141-character name in
    this account's ARN keeps the not-found answer it had before. AWS applies no
    length check on the by-ARN path (X:name-141-chars, Y:arn-total-141 by_arn: 403
    for a foreign ARN, past validation); the own-account 404 is main's behavior,
    inferred to match, not captured."""
    arn = f"arn:aws:lambda:us-east-1:{_CALLER_ACCOUNT}:layer:{'a' * 141}:1"
    with pytest.raises(ClientError) as exc:
        lam.get_layer_version_by_arn(Arn=arn)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_lambda_held_cross_account_layer_with_every_version_deleted_is_denied():
    """A layer MiniStack holds whose versions were all deleted is still held, so the
    reference is denied (maintainer (1)), as AWS denies a version that does not
    exist (C5)."""
    arn = _foreign_arn("all-deleted")
    with _foreign_layer("all-deleted", granted_to="*") as version_config:
        version_config["_deleted"] = True
        _config, attach, payload, read = _layer_verdicts(arn)
    assert attach == read == (_DENIED, _layer_access_denied(arn))
    assert payload is None


def test_lambda_layer_attached_empty_never_loads_content_later():
    """A layer attached while MiniStack did not hold it stays empty at cold start,
    even if a version is published under that ARN afterwards: its content was never
    granted at attach time. MiniStack-only, following maintainer (0) ("not run");
    nothing on AWS corresponds."""
    import ministack.services.lambda_svc as _lsvc

    arn = _foreign_arn("published-later")
    with _foreign_layer("published-later", granted_to="*") as version_config:
        version_config["_zip_data"] = b"layer-bytes"
        assert _lsvc._resolve_layer_zip({"Arn": arn, "CodeSize": 0}) is None
        assert _lsvc._resolve_layer_zip({"Arn": arn, "CodeSize": _FOREIGN_CODE_SIZE}) == b"layer-bytes"


def test_lambda_cross_account_layer_under_auth_names_the_calling_user(monkeypatch):
    """Through the app with AUTH=true as an IAM user of the consuming account: the
    layer policy decides, and a denial names that user the way AWS does."""
    from urllib.parse import quote

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    import ministack.app as app_mod
    from ministack.services import iam as iam_svc

    monkeypatch.setattr(app_mod, "AUTH", True)
    key, user = "AKIALAYERCONSUMER001", "layer-consumer"
    user_arn = f"arn:aws:iam::{_CALLER_ACCOUNT}:user/{user}"
    seeded = [
        (iam_svc._users, user, {"UserName": user, "Arn": user_arn, "UserId": "AIDALAYER", "AttachedPolicies": []}),
        (iam_svc._user_inline_policies, user,
         {"lambda": {"Statement": [{"Effect": "Allow", "Action": "lambda:*", "Resource": "*"}]}}),
        (iam_svc._access_keys, key, {"AccessKeyId": key, "SecretAccessKey": "s", "Status": "Active", "UserName": user}),
    ]
    for store, name, record in seeded:
        store.set_scoped(_CALLER_ACCOUNT, None, name, record)
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    try:
        for granted_to in ("*", None):
            sent.clear()
            arn = _foreign_arn("auth-layer")
            query = f"find=LayerVersion&Arn={quote(arn, safe='')}"
            request = AWSRequest(method="GET", url=f"http://lambda.localhost/2018-10-31/layers?{query}")
            SigV4Auth(Credentials(key, "s"), "lambda", _FOREIGN_REGION).add_auth(request)
            with _foreign_layer("auth-layer", granted_to=granted_to):
                asyncio.run(app_mod.app({
                    "type": "http", "method": "GET", "path": "/2018-10-31/layers",
                    "query_string": query.encode(),
                    "headers": [(b"host", b"lambda.localhost")] + [
                        (name.lower().encode(), value.encode()) for name, value in request.headers.items()],
                }, receive, send))
            status, body = sent[0]["status"], json.loads(sent[1]["body"])
            if granted_to:
                assert (status, body["Content"]["CodeSize"]) == (200, _FOREIGN_CODE_SIZE)
            else:
                assert (status, body["message"]) == (403, _layer_access_denied(arn, user_arn))
    finally:
        for store, name, _record in seeded:
            store.pop_scoped(_CALLER_ACCOUNT, None, name, None)


@pytest.fixture
def granted_function(monkeypatch):
    """A function whose policy grants lambda:GetFunction to the given principal, under AUTH=true."""
    import ministack.app as app_mod
    from ministack.services import lambda_svc

    names = []

    def make(principal):
        name = f"rp-fn-{_uuid_mod.uuid4().hex[:8]}"
        names.append(name)
        monkeypatch.setattr(app_mod, "AUTH", False)
        assert lambda_svc._create_function({
            "FunctionName": name, "Runtime": "python3.12", "Role": _LAMBDA_ROLE, "Handler": "index.handler",
            "Code": {"ZipFile": base64.b64encode(_make_zip("def handler(e, c): return 1")).decode()}})[0] == 201
        lambda_svc._add_permission(name, {"StatementId": "s", "Action": "lambda:GetFunction", "Principal": principal})
        monkeypatch.setattr(app_mod, "AUTH", True)
        return name

    yield make
    for name in names:
        lambda_svc._functions.pop(name, None)


def test_function_policy_naming_the_user_allows_without_identity_policy(granted_function):
    key, user = inprocess_iam_user()
    name = granted_function(user)
    assert routed_request(key, "lambda", "GET", f"/2015-03-31/functions/{name}")[0] == 200
    status, _headers, body = routed_request(key, "lambda", "GET", f"/2015-03-31/functions/{name}/configuration")
    assert (status, json.loads(body)["__type"]) == (403, "AccessDeniedException")


def test_function_policy_applies_to_a_call_naming_the_function_by_arn(granted_function):
    key, user = inprocess_iam_user()
    name = granted_function(user)
    arn = quote(f"arn:aws:lambda:us-east-1:000000000000:function:{name}", safe="")
    assert routed_request(key, "lambda", "GET", f"/2015-03-31/functions/{arn}")[0] == 200


def test_function_policy_naming_the_account_needs_an_identity_policy(granted_function):
    name = granted_function("000000000000")
    key, _user = inprocess_iam_user()
    status, _headers, body = routed_request(key, "lambda", "GET", f"/2015-03-31/functions/{name}")
    assert (status, json.loads(body)["__type"]) == (403, "AccessDeniedException")
    key, _user = inprocess_iam_user({"Statement": [{"Effect": "Allow", "Action": "lambda:GetFunction", "Resource": "*"}]})
    assert routed_request(key, "lambda", "GET", f"/2015-03-31/functions/{name}")[0] == 200


@pytest.fixture
def shared_layer():
    """Publish real layer bytes and provision the consumer's execution role."""
    owner_id = str(100000000000 + _uuid_mod.uuid4().int % 400000000000)
    caller_id = str(int(owner_id) + 400000000000)
    owner = _account_context_client("lambda", owner_id)
    caller = _account_context_client("lambda", caller_id)
    iam = _account_context_client("iam", caller_id)
    name = f"shared-layer-{_uuid_mod.uuid4().hex[:8]}"
    role = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps({"Statement": [{
        "Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}),
    )["Role"]["Arn"]
    published = owner.publish_layer_version(
        LayerName=name, Content={"ZipFile": _make_zip_js("VALUE = 'shared bytes'\n", "python/shared_module.py")})
    try:
        yield owner, caller, published, role
    finally:
        # Functions first: a deleted layer version is retained while one is still attached.
        for fn in caller.list_functions()["Functions"]:
            caller.delete_function(FunctionName=fn["FunctionName"])
        owner.delete_layer_version(LayerName=name, VersionNumber=published["Version"])
        iam.delete_role(RoleName=name)


def test_lambda_shared_layer_execution_and_lifecycle(shared_layer):
    owner, caller, published, role = shared_layer
    arn, layer_arn, version = published["LayerVersionArn"], published["LayerArn"], published["Version"]
    layer_name = arn.split(":")[-2]
    owner.add_layer_version_permission(LayerName=layer_name, VersionNumber=version, StatementId="shared",
                                       Action="lambda:GetLayerVersion", Principal=role.split(":")[4])
    for result in [caller.get_layer_version_by_arn(Arn=arn),
                   caller.get_layer_version(LayerName=layer_arn, VersionNumber=version)]:
        assert (result["LayerVersionArn"], result["Content"]["CodeSize"]) == (arn, published["Content"]["CodeSize"])
        assert not any(key.startswith("_") for key in result)
        with _urlreq.urlopen(_via_endpoint(result["Content"]["Location"])) as response:
            assert len(response.read()) == published["Content"]["CodeSize"]

    code = _import_handler("shared_module")
    for name, layers in [("created", [arn]), ("updated", [])]:
        caller.create_function(FunctionName=name, Runtime="python3.13", Handler="index.handler",
                               Role=role, Code={"ZipFile": code}, Layers=layers)
    assert _invoke_lambda_payload(caller, "created")[1] == {"value": "shared bytes"}
    assert _invoke_lambda_payload(caller, "updated")[1] == {"value": None}
    caller.update_function_configuration(FunctionName="updated", Layers=[arn])
    assert _invoke_lambda_payload(caller, "updated")[1] == {"value": "shared bytes"}
    fn_version = caller.publish_version(FunctionName="updated")["Version"]

    owner.remove_layer_version_permission(LayerName=layer_name, VersionNumber=version, StatementId="shared")
    for deleted in [False, True]:
        if deleted:
            owner.delete_layer_version(LayerName=layer_name, VersionNumber=version)
            assert owner.list_layer_versions(LayerName=layer_name)["LayerVersions"] == []
            assert owner.list_layers()["Layers"] == []
            with pytest.raises(ClientError) as missing:
                owner.get_layer_version(LayerName=layer_name, VersionNumber=version)
            assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"
        for call in [
            lambda: caller.create_function(FunctionName="denied", Runtime="python3.13", Handler="index.handler",
                                           Role=role, Code={"ZipFile": code}, Layers=[arn]),
            lambda: caller.update_function_configuration(FunctionName="updated", Layers=[arn]),
            lambda: caller.get_layer_version_by_arn(Arn=arn),
            lambda: caller.get_layer_version(LayerName=layer_arn, VersionNumber=version),
        ]:
            with pytest.raises(ClientError) as denied:
                call()
            assert denied.value.response["Error"]["Code"] == _DENIED
        # Force a cold start after revocation/deletion without reattaching the layer.
        caller.update_function_configuration(FunctionName="updated", Environment={"Variables": {"D": str(deleted)}})
        assert _invoke_lambda_payload(caller, "updated")[1] == {"value": "shared bytes"}
        assert caller.get_function_configuration(FunctionName="updated")["Layers"] == [
            {"Arn": arn, "CodeSize": published["Content"]["CodeSize"]}]

    caller.update_function_configuration(FunctionName="updated", Layers=[])
    caller.delete_function(FunctionName="created")
    assert _invoke_lambda_payload(caller, "updated")[1] == {"value": None}
    # First invocation of the published version is cold, after deletion and detach.
    assert _invoke_lambda_payload(caller, "updated", Qualifier=fn_version)[1] == {"value": "shared bytes"}


@pytest.mark.parametrize(("membership", "allowed"), [("matching", True), ("different", False), ("absent", False)])
def test_lambda_shared_layer_organization_condition(monkeypatch, membership, allowed):
    """A wildcard grant carrying OrganizationId reaches org members only, and
    asking the question must not enrol the caller in an organization."""
    from ministack.core.responses import AccountScopedDict
    from ministack.services import lambda_svc, organizations

    orgs = AccountScopedDict()
    monkeypatch.setattr(organizations, "_orgs", orgs)
    if membership != "absent":
        orgs.set_scoped(_CALLER_ACCOUNT, None, "self",
                        {"Id": "o-0123456789" if membership == "matching" else "o-9876543210"})
    with _foreign_layer("org-layer", granted_to="*", org_id="o-0123456789"):
        arn = _foreign_arn("org-layer")
        assert (_layer_verdicts(arn)[1] is None) is allowed
        for response in [lambda_svc._get_layer_version_by_arn(arn),
                         lambda_svc._get_layer_version(arn.rsplit(":", 1)[0], 7)]:
            assert response[0] == (200 if allowed else 403)
    assert len(orgs._data) == (0 if membership == "absent" else 1)


@pytest.fixture
def isolated_layers(lambda_svc_isolated, monkeypatch):
    """lambda_svc with an empty layer store and extraction cache."""
    from ministack.core.responses import AccountRegionScopedDict

    svc, _ = lambda_svc_isolated
    monkeypatch.setattr(svc, "_layers", AccountRegionScopedDict())
    monkeypatch.setattr(svc, "_docker_extract_dirs", {})
    return svc


def test_lambda_deleted_shared_layer_retention_and_restore(isolated_layers):
    """A deleted version keeps serving the functions attached to it, survives a
    state round trip while one still is, and is reaped when the last goes."""
    import base64

    from ministack.core.responses import request_scope

    svc = isolated_layers
    layer_zip = _make_zip("retained bytes")
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        _, _, body = svc._publish_layer_version("retained", {"Content": {"ZipFile": base64.b64encode(layer_zip).decode()}})
        arn = json.loads(body)["LayerVersionArn"]
        svc._add_layer_version_permission(
            "retained", 1, {"StatementId": "shared", "Action": "lambda:GetLayerVersion", "Principal": "*"})
    with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION):
        svc._functions["retains-version"] = {
            "config": {"FunctionName": "retains-version", "Layers": []},
            "versions": {"1": {"config": {"Layers": [{"Arn": arn, "CodeSize": len(layer_zip)}]}}},
        }
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        svc._delete_layer_version("retained", 1)
        # A deleted version reads back the way AWS reports it; the two APIs word it differently.
        status, _, body = svc._get_layer_version("retained", 1)
        assert (status, json.loads(body)["message"]) == (404, "The resource you requested does not exist.")
        status, _, body = svc._get_layer_version_policy("retained", 1)
        assert (status, json.loads(body)["message"]) == (404, f"Layer version {arn} does not exist.")
        assert svc.serve_layer_content("retained", 1)[0] == 404
        assert [vc["Version"] for vc in svc._layers["retained"]["versions"]] == [1]

    state = svc.get_state()
    svc._layers.clear()
    svc._functions.clear()
    svc.load_persisted_state(state)
    with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION):
        assert svc._resolve_layer_zip(arn) == layer_zip
        assert svc._layer_unzipped_size(arn) == len("retained bytes")
        assert _layer_verdicts(arn)[1][0] == _DENIED
        svc._delete_function("retains-version", {}, path_qualifier="1")
        assert svc._resolve_layer_zip(arn) is None
        assert _layer_verdicts(arn)[1][0] == _DENIED
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        assert svc._layers["retained"]["versions"] == []
    assert not [vc for layer in svc.get_state()["layers"]._data.values() for vc in layer["versions"]]


def _seed_attached_layer(svc, name, attached, deleted):
    from ministack.core.responses import request_scope

    arn = _foreign_arn(name, 1)
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        svc._layers[name] = {"versions": [{"Version": 1, "LayerVersionArn": arn, "Content": {"CodeSize": 4096},
                                           "_zip_data": _make_zip("x"), "_deleted": deleted}], "next_version": 2}
    with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION):
        svc._functions["attached"] = {"config": {
            "FunctionName": "attached",
            "Layers": [{"Arn": arn, "CodeSize": 4096}] if attached else []}}
    return arn


@pytest.mark.parametrize(("attached", "reaped"), [
    pytest.param(True, False, id="attached-version-retained"),
    pytest.param(False, True, id="unreferenced-version-reaped"),
])
def test_lambda_deleted_layer_version_reaping(isolated_layers, attached, reaped):
    """A deleted version lives on exactly while a function still references it."""
    from ministack.core.responses import request_scope

    _seed_attached_layer(isolated_layers, "reaped-layer", attached, deleted=True)
    isolated_layers._sweep_extract_cache()
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        assert (isolated_layers._layers["reaped-layer"]["versions"] == []) is reaped


def test_lambda_cfn_deletes_and_restore_reap_unreferenced_layer_versions(isolated_layers):
    """CloudFormation deletes tombstone and sweep like the Lambda API, and a
    restored snapshot drops a tombstone nothing references."""
    from ministack.core.responses import AccountRegionScopedDict, request_scope
    from ministack.services.cloudformation import provisioners

    svc = isolated_layers
    arn = _seed_attached_layer(svc, "cfn-layer", True, deleted=False)
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        provisioners._lambda_layer_delete(arn, {})
        assert svc._layers["cfn-layer"]["versions"][0]["_deleted"]
    state = svc.get_state()
    with request_scope(_CALLER_ACCOUNT, _FOREIGN_REGION):
        provisioners._lambda_delete("attached", {})
    state["functions"] = AccountRegionScopedDict()
    with request_scope(_FOREIGN_ACCOUNT, _FOREIGN_REGION):
        assert svc._layers["cfn-layer"]["versions"] == []
        svc._layers.clear()
        svc.load_persisted_state(state)
        assert svc._layers["cfn-layer"]["versions"] == []


@pytest.mark.parametrize("owner", [_FOREIGN_ACCOUNT, _CALLER_ACCOUNT], ids=["shared-layer", "own-layer"])
def test_lambda_layer_attachment_checks_total_unzipped_size(monkeypatch, owner):
    """The function-plus-layers unzipped limit covers create and update, for a
    granted foreign layer and an own one; a rejected update changes nothing."""
    import base64

    from ministack.core.responses import AccountRegionScopedDict
    from ministack.services import lambda_svc

    monkeypatch.setattr(lambda_svc, "_functions", AccountRegionScopedDict())
    monkeypatch.setattr(lambda_svc, "_UNZIPPED_LIMIT_BYTES", 30)
    with _foreign_layer("quota-layer", granted_to="*" if owner != _CALLER_ACCOUNT else None, owner=owner) as vc:
        vc["_zip_data"] = _make_zip("x" * 20)
        arn = _foreign_arn("quota-layer", account=owner)
        fname = f"quota-{_uuid_mod.uuid4().hex[:8]}"
        original = {"FunctionName": fname, "Layers": [], "Description": "before"}
        lambda_svc._functions[fname] = {"config": original.copy(), "code_zip": _make_zip("x" * 20)}
        response = lambda_svc._update_config(fname, {"Layers": [arn], "Description": "after"})
        assert (response[0], json.loads(response[2])["__type"]) == (400, "InvalidParameterValueException")
        assert lambda_svc._functions[fname]["config"] == original
        response = lambda_svc._create_function({
            "FunctionName": "too-large", "Runtime": "python3.13", "Role": _LAMBDA_ROLE, "Handler": "index.handler",
            "Code": {"ZipFile": base64.b64encode(_make_zip("x" * 20)).decode()}, "Layers": [arn]})
        assert response[0] == 400
        assert "too-large" not in lambda_svc._functions


def test_lambda_update_function_configuration_layers(lam):
    """Attaching a layer via update-function-configuration should normalize ARN strings
    to {Arn, CodeSize} dicts — regression test for 'str' object has no attribute 'get'."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("util.py", "# layer code")
    layer_resp = lam.publish_layer_version(
        LayerName="update-cfg-layer", Content={"ZipFile": buf.getvalue()},
    )
    layer_arn = layer_resp["LayerVersionArn"]

    fn_zip = io.BytesIO()
    with zipfile.ZipFile(fn_zip, "w") as z:
        z.writestr("index.py", "def handler(e, c): return {}")
    lam.create_function(
        FunctionName="fn-update-layer-test",
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test",
        Handler="index.handler",
        Code={"ZipFile": fn_zip.getvalue()},
    )

    resp = lam.update_function_configuration(
        FunctionName="fn-update-layer-test",
        Layers=[layer_arn],
    )
    # Response Layers must be dicts with Arn key, not raw strings
    assert len(resp["Layers"]) == 1
    assert isinstance(resp["Layers"][0], dict)
    assert resp["Layers"][0]["Arn"] == layer_arn

    # GetFunction must also return normalized layer dicts
    fn = lam.get_function(FunctionName="fn-update-layer-test")
    assert fn["Configuration"]["Layers"][0]["Arn"] == layer_arn


# ============================================================================
# Unit tests — Lambda warm-container pool, ESM filter, CW Logs emitter,
# event-stream framing, throttle response shape. These mock containers and
# don't hit the live ministack server, so they run even without Docker.
# Originally lived in tests/test_lambda_pool.py — merged here for one-file-per-service.
# ============================================================================

import time
from unittest.mock import MagicMock

import pytest

import ministack.services.lambda_svc as lsvc
from ministack.core.responses import get_account_id, get_region, set_request_account_id, set_request_region


@pytest.fixture(autouse=True)
def _clear_pool():
    """Fresh pool before every test; also clear after so later tests don't see residue."""
    lsvc._warm_pool.clear()
    yield
    lsvc._warm_pool.clear()


def _mk_container(running: bool = True):
    """Fake container with a .reload() that sets status, matching docker-py interface."""
    c = MagicMock()
    c.status = "running" if running else "exited"
    def _reload():
        # No-op — container.status stays at whatever was set last.
        pass
    c.reload.side_effect = _reload
    return c


def test_lambda_function_config_account_region_rejects_malformed_arn():
    from ministack.core.arn import ArnParseError
    from ministack.core.lambda_runtime import _account_region_from_function_config as _runtime_account_region
    from ministack.services.lambda_svc import _account_region_from_function_config

    with pytest.raises(ArnParseError):
        _account_region_from_function_config({
            "FunctionArn": "arn:aws:lambda:us-east-1:not-a-number:function:my-func",
        })
    with pytest.raises(ArnParseError):
        _account_region_from_function_config({})
    with pytest.raises(ArnParseError):
        _runtime_account_region({
            "FunctionArn": "arn:aws:lambda:us-east-1:not-a-number:function:my-func",
        })
    with pytest.raises(ArnParseError):
        _runtime_account_region({})


def test_lambda_integration_lookup_preserves_full_arn_region():
    account_id = "000000000000"
    function_name = f"integration-arn-scope-{_uuid_mod.uuid4().hex}"
    function_arn = f"arn:aws:lambda:us-west-2:{account_id}:function:{function_name}"
    original_account = get_account_id()
    original_region = get_region()

    lsvc._functions.set_scoped(
        account_id,
        "us-west-2",
        function_name,
        {
            "config": {"FunctionName": function_name, "FunctionArn": function_arn},
            "versions": {},
            "aliases": {},
        },
    )
    try:
        set_request_account_id(account_id)
        set_request_region("us-east-1")

        record, config, resolved_name = lsvc._get_func_record_for_ref(function_arn)
        assert record is not None
        assert resolved_name == function_name
        assert config["FunctionArn"] == function_arn

        request_scoped_name, request_scoped_qualifier = lsvc._resolve_request_scoped_name_and_qualifier(function_arn)
        request_record, request_config = lsvc._get_func_record_for_qualifier(
            request_scoped_name,
            request_scoped_qualifier,
        )
        assert request_record is None
        assert request_config is None
    finally:
        lsvc._functions.pop_scoped(account_id, "us-west-2", function_name, None)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_lambda_restore_legacy_plain_functions_uses_arn_region():
    account_id = "000000000000"
    function_name = f"restore-legacy-region-{_uuid_mod.uuid4().hex}"
    function_arn = f"arn:aws:lambda:us-west-2:{account_id}:function:{function_name}"
    original_account = get_account_id()
    original_region = get_region()
    original_functions = dict(lsvc._functions._data)

    legacy_func = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": function_arn,
        },
        "versions": {},
        "aliases": {},
    }
    try:
        lsvc._functions.clear()
        set_request_account_id(account_id)
        set_request_region("us-east-1")

        lsvc.load_persisted_state({"functions": {function_name: legacy_func}})

        assert lsvc._functions.get_scoped(account_id, "us-west-2", function_name) is legacy_func
        assert lsvc._functions.get_scoped(account_id, "us-east-1", function_name) is None
    finally:
        lsvc._functions._data.clear()
        lsvc._functions._data.update(original_functions)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_execute_function_uses_function_config_region_for_logs(monkeypatch):
    from ministack.services import cloudwatch_logs as cwl

    account_id = "000000000000"
    function_name = f"indirect-exec-region-{_uuid_mod.uuid4().hex}"
    log_group = f"/aws/lambda/{function_name}"
    function_arn = f"arn:aws:lambda:us-west-2:{account_id}:function:{function_name}"
    original_account = get_account_id()
    original_region = get_region()

    func = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": function_arn,
            "Runtime": "python3.12",
            "MemorySize": 128,
            "LoggingConfig": {"LogGroup": log_group},
        },
        "code_zip": b"dummy",
        "versions": {},
        "aliases": {},
    }

    monkeypatch.setattr(
        lsvc,
        "_execute_function_warm",
        lambda _func, _event, request_id: {"body": {"ok": True}, "log": "ran in target region"},
    )
    cwl.reset()
    try:
        set_request_account_id(account_id)
        set_request_region("us-east-1")
        result = lsvc._execute_function(func, {})
        assert result["body"] == {"ok": True}

        set_request_region("us-west-2")
        assert log_group in cwl._log_groups
        set_request_region("us-east-1")
        assert log_group not in cwl._log_groups
    finally:
        cwl.reset()
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_lambda_runtime_env_vars_filters_reserved_scope_values():
    env = lsvc._runtime_env_vars({
        "Environment": {
            "Variables": {
                "AWS_REGION": "us-west-2",
                "AWS_DEFAULT_REGION": "us-west-2",
                "AWS_ACCESS_KEY_ID": "999999999999",
                "AWS_SECRET_ACCESS_KEY": "not-used",
                "AWS_ENDPOINT_URL": "http://example.com",
                "CUSTOM_VAR": "kept",
            }
        }
    })

    assert env == {
        "AWS_ENDPOINT_URL": "http://example.com",
        "CUSTOM_VAR": "kept",
    }


def test_lambda_sqs_poller_does_not_tail_match_foreign_region_event_source(monkeypatch):
    import ministack.services.sqs as _sqs

    original_account = get_account_id()
    original_region = get_region()
    original_functions = dict(lsvc._functions._data)
    original_esms = dict(lsvc._esms._data)
    original_queues = dict(_sqs._queues._data)
    called = {"value": False}

    def _unexpected_invoke(_func, _event):
        called["value"] = True
        return {"error": False, "body": {}}

    try:
        set_request_account_id("000000000000")
        set_request_region("us-east-1")
        lsvc._functions.clear()
        lsvc._esms.clear()
        _sqs._queues.clear()

        queue_name = "esm-runtime-region-guard"
        queue_url = _sqs._queue_url(queue_name)
        _sqs._queues[queue_url] = {
            "name": queue_name,
            "messages": [{
                "id": "msg-1",
                "body": "payload",
                "md5_body": "",
                "receipt_handle": "rh-1",
                "sent_at": time.time(),
                "visible_at": 0,
                "receive_count": 0,
                "first_receive_at": None,
                "message_attributes": {},
            }],
            "attributes": {"QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}"},
            "is_fifo": False,
            "dedup_cache": {},
            "fifo_seq": 0,
        }
        lsvc._functions["esm-runtime-region-guard-fn"] = {
            "config": {
                "FunctionName": "esm-runtime-region-guard-fn",
                "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-runtime-region-guard-fn",
            },
            "versions": {},
            "aliases": {},
        }
        lsvc._esms["esm-runtime-region-guard"] = {
            "UUID": "esm-runtime-region-guard",
            "EventSourceArn": f"arn:aws:sqs:us-west-2:000000000000:{queue_name}",
            "FunctionName": "esm-runtime-region-guard-fn",
            "State": "Enabled",
            "Enabled": True,
            "BatchSize": 1,
        }
        monkeypatch.setattr(lsvc, "_execute_function", _unexpected_invoke)

        lsvc._poll_sqs()

        assert called["value"] is False
        assert len(_sqs._queues[queue_url]["messages"]) == 1
    finally:
        lsvc._functions.clear()
        lsvc._functions._data.update(original_functions)
        lsvc._esms.clear()
        lsvc._esms._data.update(original_esms)
        _sqs._queues.clear()
        _sqs._queues._data.update(original_queues)
        set_request_account_id(original_account)
        set_request_region(original_region)


def _kinesis_stream_record(stream_name: str, stream_arn: str) -> dict:
    return {
        "StreamName": stream_name,
        "StreamARN": stream_arn,
        "StreamStatus": "ACTIVE",
        "shards": {
            "shardId-000000000000": {
                "records": [{
                    "SequenceNumber": "1",
                    "ApproximateArrivalTimestamp": int(time.time()),
                    "Data": b"payload",
                    "PartitionKey": "pk",
                }],
            },
        },
    }


_INVALID_KINESIS_ESM_ARNS = [
    "arn:aws:kinesis:us-east-1:000000000000:esm-kinesis-source",
    "arn:aws:kinesis:us-west-2:000000000000:stream/esm-kinesis-source",
    "arn:aws:kinesis:us-east-1:111111111111:stream/esm-kinesis-source",
    "arn:aws:sns:us-east-1:000000000000:stream/esm-kinesis-source",
]


@pytest.mark.parametrize("event_source_arn", _INVALID_KINESIS_ESM_ARNS)
def test_lambda_create_esm_rejects_invalid_kinesis_arns_without_stream_name_fallback(event_source_arn):
    from ministack.services import kinesis as _kin

    original_account = get_account_id()
    original_region = get_region()
    original_functions = dict(lsvc._functions._data)
    original_esms = dict(lsvc._esms._data)
    original_streams = dict(_kin._streams._data)

    stream_name = "esm-kinesis-source"
    local_stream_arn = f"arn:aws:kinesis:us-east-1:000000000000:stream/{stream_name}"
    function_name = "esm-kinesis-source-fn"

    try:
        set_request_account_id("000000000000")
        set_request_region("us-east-1")
        lsvc._functions.clear()
        lsvc._esms.clear()
        _kin._streams.clear()

        lsvc._functions[function_name] = {
            "config": {
                "FunctionName": function_name,
                "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
            },
            "versions": {},
            "aliases": {},
        }
        _kin._streams[stream_name] = _kinesis_stream_record(stream_name, local_stream_arn)

        status, _headers, body = lsvc._create_esm({
            "EventSourceArn": event_source_arn,
            "FunctionName": function_name,
            "StartingPosition": "TRIM_HORIZON",
        })

        assert status == 400
        assert json.loads(body)["__type"] == "InvalidParameterValueException"
        assert not lsvc._esms.values()
    finally:
        lsvc._functions.clear()
        lsvc._functions._data.update(original_functions)
        lsvc._esms.clear()
        lsvc._esms._data.update(original_esms)
        _kin._streams.clear()
        _kin._streams._data.update(original_streams)
        set_request_account_id(original_account)
        set_request_region(original_region)


@pytest.mark.parametrize("event_source_arn", _INVALID_KINESIS_ESM_ARNS)
def test_lambda_kinesis_poller_does_not_tail_match_invalid_event_source_arn(
    monkeypatch,
    event_source_arn,
):
    from ministack.services import kinesis as _kin

    original_account = get_account_id()
    original_region = get_region()
    original_functions = dict(lsvc._functions._data)
    original_esms = dict(lsvc._esms._data)
    original_streams = dict(_kin._streams._data)
    original_positions = dict(lsvc._kinesis_positions._data)
    called = {"value": False}

    def _unexpected_invoke(_func, _event):
        called["value"] = True
        return {"error": False, "body": {}}

    stream_name = "esm-kinesis-source"
    local_stream_arn = f"arn:aws:kinesis:us-east-1:000000000000:stream/{stream_name}"
    function_name = "esm-kinesis-source-fn"

    try:
        set_request_account_id("000000000000")
        set_request_region("us-east-1")
        lsvc._functions.clear()
        lsvc._esms.clear()
        lsvc._kinesis_positions.clear()
        _kin._streams.clear()

        lsvc._functions[function_name] = {
            "config": {
                "FunctionName": function_name,
                "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
            },
            "versions": {},
            "aliases": {},
        }
        _kin._streams[stream_name] = _kinesis_stream_record(stream_name, local_stream_arn)
        lsvc._esms["esm-kinesis-source"] = {
            "UUID": "esm-kinesis-source",
            "EventSourceArn": event_source_arn,
            "FunctionName": function_name,
            "State": "Enabled",
            "Enabled": True,
            "BatchSize": 1,
            "StartingPosition": "TRIM_HORIZON",
        }
        monkeypatch.setattr(lsvc, "_execute_function", _unexpected_invoke)

        lsvc._poll_kinesis()

        assert called["value"] is False
        assert lsvc._kinesis_positions.get("esm-kinesis-source") is None
    finally:
        lsvc._functions.clear()
        lsvc._functions._data.update(original_functions)
        lsvc._esms.clear()
        lsvc._esms._data.update(original_esms)
        lsvc._kinesis_positions.clear()
        lsvc._kinesis_positions._data.update(original_positions)
        _kin._streams.clear()
        _kin._streams._data.update(original_streams)
        set_request_account_id(original_account)
        set_request_region(original_region)


@pytest.fixture
def esm_poll_state(tmp_path, monkeypatch):
    """Snapshot Lambda/SQS/Kinesis/DynamoDB state via each module's own
    get_state()/restore_state() (the same pair ``lambda_svc_isolated`` and
    the real persistence path use), hand back the emptied modules for a
    test to populate, then restore on teardown.

    Like ``lambda_svc_isolated``, redirects ``CODE_BLOB_DIR`` to ``tmp_path``
    before calling ``lsvc.get_state()`` — otherwise get_state()'s blob
    externalization/orphan-pruning would touch the real on-disk
    CODE_BLOB_DIR/STATE_DIR as a side effect of an unrelated ESM-poller test.

    dynamodb's ``_stream_records`` isn't part of its get_state()/
    restore_state() contract (stream backlogs aren't persisted), so it's
    snapshotted/restored by hand alongside the rest.
    """
    from ministack.services import dynamodb as _ddb
    from ministack.services import kinesis as _kin
    from ministack.services import sqs as _sqs

    monkeypatch.setattr(lsvc, "CODE_BLOB_DIR", str(tmp_path / "lambda-blobs"))
    lambda_state = lsvc.get_state()
    sqs_state = _sqs.get_state()
    kinesis_state = _kin.get_state()
    dynamodb_state = _ddb.get_state()
    stream_records = dict(_ddb._stream_records._data)
    trimmed = dict(_ddb._stream_trimmed._data)

    def _clear_all():
        lsvc._functions._data.clear()
        lsvc._esms._data.clear()
        lsvc._kinesis_positions._data.clear()
        lsvc._kinesis_retry_segments._data.clear()
        lsvc._dynamodb_stream_positions._data.clear()
        lsvc._dynamodb_stream_retries._data.clear()
        lsvc._esm_backoff_until._data.clear()
        lsvc._sqs_esm_pending._data.clear()
        lsvc._esm_inflight.clear()
        _sqs._queues._data.clear()
        _kin._streams._data.clear()
        _ddb._tables._data.clear()
        _ddb._stream_records._data.clear()
        _ddb._stream_trimmed._data.clear()

    # Run dispatched SQS batches inline so a poll pass finishes its invokes before returning.
    monkeypatch.setattr(lsvc, "spawn_background", lambda task, **_: task())
    _clear_all()
    try:
        yield lsvc, _sqs, _kin, _ddb
    finally:
        _clear_all()
        lsvc.load_persisted_state(lambda_state)
        _sqs.load_persisted_state(sqs_state)
        _kin.load_persisted_state(kinesis_state)
        _ddb.load_persisted_state(dynamodb_state)
        _ddb._stream_records._data.update(stream_records)
        _ddb._stream_trimmed._data.update(trimmed)


def test_poll_sqs_returns_true_when_batch_processed(esm_poll_state, monkeypatch):
    """_poll_loop uses this return value to skip its idle sleep and keep
    draining a burst immediately instead of throttling to one batch/tick."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    queue_name = "esm-drain-signal"
    queue_url = _sqs._queue_url(queue_name)
    _sqs._queues[queue_url] = {
        "name": queue_name,
        "messages": [{
            "id": "msg-1",
            "body": "payload",
            "md5_body": "",
            "receipt_handle": "rh-1",
            "sent_at": time.time(),
            "visible_at": 0,
            "receive_count": 0,
            "first_receive_at": None,
            "message_attributes": {},
        }],
        "attributes": {"QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}"},
        "is_fifo": False,
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    _lsvc._functions["esm-drain-signal-fn"] = {
        "config": {
            "FunctionName": "esm-drain-signal-fn",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-drain-signal-fn",
        },
        "versions": {},
        "aliases": {},
    }
    _lsvc._esms["esm-drain-signal"] = {
        "UUID": "esm-drain-signal",
        "EventSourceArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}",
        "FunctionName": "esm-drain-signal-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
    }
    monkeypatch.setattr(_lsvc, "_execute_function", lambda _func, _event: {"error": False, "body": {}})

    assert _lsvc._poll_sqs() is True


def test_poll_kinesis_returns_true_when_batch_processed(esm_poll_state, monkeypatch):
    """_poll_loop uses this return value to skip its idle sleep and keep
    draining a burst immediately instead of throttling to one batch/tick."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    stream_name = "esm-kinesis-drain-signal"
    stream_arn = f"arn:aws:kinesis:us-east-1:000000000000:stream/{stream_name}"
    function_name = "esm-kinesis-drain-signal-fn"

    _lsvc._functions[function_name] = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
        },
        "versions": {},
        "aliases": {},
    }
    _kin._streams[stream_name] = _kinesis_stream_record(stream_name, stream_arn)
    _lsvc._esms["esm-kinesis-drain-signal"] = {
        "UUID": "esm-kinesis-drain-signal",
        "EventSourceArn": stream_arn,
        "FunctionName": function_name,
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
        "StartingPosition": "TRIM_HORIZON",
    }
    monkeypatch.setattr(_lsvc, "_execute_function", lambda _func, _event: {"error": False, "body": {}})

    assert _lsvc._poll_kinesis() is True


@pytest.mark.parametrize("ids,esm_extra,respond,expected", [
    # AWS capture: with more records waiting, the retry holds only the rest of the failed batch.
    (list(range(15)), {"FunctionResponseTypes": ["ReportBatchItemFailures"]},
     lambda ids, seq: {"batchItemFailures": [{"itemIdentifier": seq[4]}]} if ids[0] == 0 else {},
     [list(range(10)), list(range(4, 10)), list(range(10, 15))]),
    # AWS capture: failures reported on 7 and 4 retry from 4.
    (list(range(10)), {"FunctionResponseTypes": ["ReportBatchItemFailures"]},
     lambda ids, seq: {"batchItemFailures": [{"itemIdentifier": seq[7]}, {"itemIdentifier": seq[4]}]}
     if ids[0] == 0 else {}, [list(range(10)), list(range(4, 10))]),
    # AWS capture: an identifier that is not in the batch fails the whole batch.
    (list(range(10)), {"FunctionResponseTypes": ["ReportBatchItemFailures"]},
     lambda ids, seq: {"batchItemFailures": [{"itemIdentifier": "1"}]}, [list(range(10))] * 3),
    # AWS capture: a failed batch of 3 splits into 1 then 2, the 2 into 1 then 1.
    ([0, 4, 5], {"BisectBatchOnFunctionError": True},
     lambda ids, seq: None if 4 in ids else {}, [[0, 4, 5], [0], [4, 5], [4]]),
])
def test_poll_kinesis_item_failures_and_bisect(esm_poll_state, monkeypatch, ids, esm_extra, respond, expected):
    _lsvc, _sqs, _kin, _ddb = esm_poll_state
    stream_arn = "arn:aws:kinesis:us-east-1:000000000000:stream/esm-kin-retry"
    _lsvc._functions["esm-kin-retry-fn"] = {
        "config": {"FunctionName": "esm-kin-retry-fn",
                   "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-kin-retry-fn"},
        "versions": {}, "aliases": {},
    }
    stream = _kinesis_stream_record("esm-kin-retry", stream_arn)
    stream["shards"]["shardId-000000000000"]["records"] = [{
        "SequenceNumber": f"10{i}", "ApproximateArrivalTimestamp": int(time.time()),
        "Data": json.dumps({"i": i}).encode(), "PartitionKey": "pk"} for i in ids]
    _kin._streams["esm-kin-retry"] = stream
    _lsvc._esms["esm-kin-retry"] = {
        "UUID": "esm-kin-retry", "EventSourceArn": stream_arn, "FunctionName": "esm-kin-retry-fn",
        "State": "Enabled", "Enabled": True, "BatchSize": 10, "StartingPosition": "TRIM_HORIZON", **esm_extra,
    }
    seen = []

    def fake_execute(_func, event):
        got = [json.loads(base64.b64decode(r["kinesis"]["data"]))["i"] for r in event["Records"]]
        seen.append(got)
        body = respond(got, {i: r["kinesis"]["sequenceNumber"] for i, r in zip(got, event["Records"])})
        return {"error": True, "body": {}} if body is None else {"body": body}

    monkeypatch.setattr(_lsvc, "_execute_function", fake_execute)
    monkeypatch.setattr(_lsvc, "_ESM_BACKOFF_SECONDS", 0)
    for _ in expected:
        _lsvc._esm_backoff_until.pop("esm-kin-retry", None)
        _lsvc._poll_kinesis()
    assert seen == expected


def test_poll_dynamodb_streams_returns_true_when_batch_processed(esm_poll_state, monkeypatch):
    """_poll_loop uses this return value to skip its idle sleep and keep
    draining a burst immediately instead of throttling to one batch/tick."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    table_name = "esm-ddb-drain-signal"
    stream_arn = f"arn:aws:dynamodb:us-east-1:000000000000:table/{table_name}/stream/2024-01-01T00:00:00.000"
    function_name = "esm-ddb-drain-signal-fn"

    _lsvc._functions[function_name] = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
        },
        "versions": {},
        "aliases": {},
    }
    _ddb._tables[table_name] = {"LatestStreamArn": stream_arn}
    _ddb._stream_records[table_name] = [{
        "eventID": "1",
        "eventName": "INSERT",
        "eventSource": "aws:dynamodb",
        "dynamodb": {
            "Keys": {},
            "SequenceNumber": "1",
            "SizeBytes": 1,
            "StreamViewType": "NEW_AND_OLD_IMAGES",
        },
        "eventSourceARN": stream_arn,
    }]
    _lsvc._esms["esm-ddb-drain-signal"] = {
        "UUID": "esm-ddb-drain-signal",
        "EventSourceArn": stream_arn,
        "FunctionName": function_name,
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
        "StartingPosition": "TRIM_HORIZON",
    }
    monkeypatch.setattr(_lsvc, "_execute_function", lambda _func, _event: {"error": False, "body": {}})

    assert _lsvc._poll_dynamodb_streams() is True


def test_poll_sqs_backs_off_after_invoke_fails(esm_poll_state, monkeypatch):
    """A failed invoke leaves the message undeleted (just invisible for its
    visibility timeout) and puts the ESM in backoff, so the next pass finds
    nothing to take and _poll_loop goes back to waiting instead of spinning."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    queue_name = "esm-drain-signal-failure"
    queue_url = _sqs._queue_url(queue_name)
    _sqs._queues[queue_url] = {
        "name": queue_name,
        "messages": [{
            "id": "msg-1",
            "body": "payload",
            "md5_body": "",
            "receipt_handle": "rh-1",
            "sent_at": time.time(),
            "visible_at": 0,
            "receive_count": 0,
            "first_receive_at": None,
            "message_attributes": {},
        }],
        "attributes": {"QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}"},
        "is_fifo": False,
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    _lsvc._functions["esm-drain-signal-failure-fn"] = {
        "config": {
            "FunctionName": "esm-drain-signal-failure-fn",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-drain-signal-failure-fn",
        },
        "versions": {},
        "aliases": {},
    }
    _lsvc._esms["esm-drain-signal-failure"] = {
        "UUID": "esm-drain-signal-failure",
        "EventSourceArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}",
        "FunctionName": "esm-drain-signal-failure-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
    }
    monkeypatch.setattr(
        _lsvc, "_execute_function",
        lambda _func, _event: {"error": True, "body": {"errorType": "Error", "errorMessage": "boom"}},
    )

    assert _lsvc._poll_sqs() is True
    assert len(_sqs._queues[queue_url]["messages"]) == 1
    assert _lsvc._poll_sqs() is False


def test_poll_sqs_backs_off_failing_esm_without_starving_other_esms(esm_poll_state, monkeypatch):
    """A broken ESM must not be retried at full loop speed just because some
    other healthy ESM keeps _poll_loop from sleeping — each ESM paces its own
    retries independently via a per-ESM backoff, not a single loop-wide flag."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    def make_queue(name):
        queue_url = _sqs._queue_url(name)
        _sqs._queues[queue_url] = {
            "name": name,
            "messages": [{
                "id": "msg-1",
                "body": "payload",
                "md5_body": "",
                "receipt_handle": "rh-1",
                "sent_at": time.time(),
                "visible_at": 0,
                "receive_count": 0,
                "first_receive_at": None,
                "message_attributes": {},
            }],
            "attributes": {"QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{name}"},
            "is_fifo": False,
            "dedup_cache": {},
            "fifo_seq": 0,
        }
        return queue_url

    healthy_queue_url = make_queue("esm-healthy")
    broken_queue_url = make_queue("esm-broken")

    _lsvc._functions["esm-healthy-fn"] = {
        "config": {
            "FunctionName": "esm-healthy-fn",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-healthy-fn",
        },
        "versions": {}, "aliases": {},
    }
    _lsvc._functions["esm-broken-fn"] = {
        "config": {
            "FunctionName": "esm-broken-fn",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-broken-fn",
        },
        "versions": {}, "aliases": {},
    }
    _lsvc._esms["esm-healthy"] = {
        "UUID": "esm-healthy",
        "EventSourceArn": "arn:aws:sqs:us-east-1:000000000000:esm-healthy",
        "FunctionName": "esm-healthy-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
    }
    _lsvc._esms["esm-broken"] = {
        "UUID": "esm-broken",
        "EventSourceArn": "arn:aws:sqs:us-east-1:000000000000:esm-broken",
        "FunctionName": "esm-broken-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
    }

    invoke_calls = []

    def fake_execute(func, _event):
        func_name = func["config"]["FunctionName"]
        invoke_calls.append(func_name)
        if func_name == "esm-broken-fn":
            return {"error": True, "body": {"errorType": "Error", "errorMessage": "boom"}}
        # Refill the healthy queue so every pass keeps finding work, mirroring
        # the sustained-traffic scenario that starves _poll_loop's idle sleep.
        _sqs._queues[healthy_queue_url]["messages"].append({
            "id": f"msg-{len(invoke_calls)}",
            "body": "payload",
            "md5_body": "",
            "receipt_handle": f"rh-{len(invoke_calls)}",
            "sent_at": time.time(),
            "visible_at": 0,
            "receive_count": 0,
            "first_receive_at": None,
            "message_attributes": {},
        })
        return {"error": False, "body": {}}

    monkeypatch.setattr(_lsvc, "_execute_function", fake_execute)

    assert _lsvc._poll_sqs() is True
    assert invoke_calls.count("esm-broken-fn") == 1

    # Second pass: the healthy ESM keeps reporting True (so _poll_loop would
    # never sleep), but the broken ESM must still be skipped — it's within
    # its own backoff window regardless of what the healthy ESM is doing.
    assert _lsvc._poll_sqs() is True
    assert invoke_calls.count("esm-broken-fn") == 1
    assert len(_sqs._queues[broken_queue_url]["messages"]) == 1


def test_poll_sqs_record_carries_trace_header_and_fifo_attributes(esm_poll_state, monkeypatch):
    """The record's attributes map carries AWSTraceHeader when the producer set
    it, and the FIFO sequencing attributes on a FIFO message — the keys AWS
    documents in the SQS event shape, which X-Ray/OpenTelemetry consumers read.
    A message without them omits the keys rather than sending empty ones."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    queue_name = "esm-trace-attrs"
    queue_url = _sqs._queue_url(queue_name)
    trace = "Root=1-6893a2b4-aaaabbbbccccddddeeeeffff;Parent=0123456789abcdef;Sampled=1"
    base = {
        "md5_body": "", "sent_at": time.time(), "visible_at": 0,
        "receive_count": 0, "first_receive_at": None, "message_attributes": {},
    }
    _sqs._queues[queue_url] = {
        "name": queue_name,
        "messages": [
            {**base, "id": "msg-plain", "body": "plain", "receipt_handle": "rh-1"},
            {**base, "id": "msg-traced", "body": "traced", "receipt_handle": "rh-2",
             "sys": {"SenderId": "000000000000", "SentTimestamp": "0",
                     "AWSTraceHeader": trace},
             "group_id": "g1", "dedup_id": "d1", "seq": 18849496460467696128},
        ],
        "attributes": {
            "QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}",
            "VisibilityTimeout": "0",
        },
        "is_fifo": False,
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    _lsvc._functions["esm-trace-attrs-fn"] = {
        "config": {
            "FunctionName": "esm-trace-attrs-fn",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-trace-attrs-fn",
        },
        "versions": {}, "aliases": {},
    }
    _lsvc._esms["esm-trace-attrs"] = {
        "UUID": "esm-trace-attrs",
        "EventSourceArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}",
        "FunctionName": "esm-trace-attrs-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
    }
    events = []
    monkeypatch.setattr(
        _lsvc, "_execute_function",
        lambda _func, event: (events.append(event), {"body": "ok"})[1],
    )

    _lsvc._poll_sqs()

    records = {r["messageId"]: r for e in events for r in e["Records"]}
    plain = records["msg-plain"]["attributes"]
    assert "AWSTraceHeader" not in plain
    assert "MessageGroupId" not in plain and "SequenceNumber" not in plain

    traced = records["msg-traced"]["attributes"]
    assert traced["AWSTraceHeader"] == trace
    assert traced["MessageGroupId"] == "g1"
    assert traced["MessageDeduplicationId"] == "d1"
    assert traced["SequenceNumber"] == "18849496460467696128"
    # The standard four are still present alongside.
    for key in ("ApproximateReceiveCount", "SentTimestamp", "SenderId",
                "ApproximateFirstReceiveTimestamp"):
        assert key in traced, key


def test_poll_sqs_retries_esm_after_backoff_expires(esm_poll_state, monkeypatch):
    """Once the cooldown elapses, a previously-failing ESM is retried again —
    the backoff paces retries, it doesn't disable the ESM."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    queue_name = "esm-drain-signal-recovers"
    queue_url = _sqs._queue_url(queue_name)
    _sqs._queues[queue_url] = {
        "name": queue_name,
        "messages": [{
            "id": "msg-1",
            "body": "payload",
            "md5_body": "",
            "receipt_handle": "rh-1",
            "sent_at": time.time(),
            "visible_at": 0,
            "receive_count": 0,
            "first_receive_at": None,
            "message_attributes": {},
        }],
        # VisibilityTimeout=0 so the message is immediately re-receivable —
        # isolates the assertions below to the backoff mechanism itself
        # rather than real-world SQS visibility timing.
        "attributes": {
            "QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}",
            "VisibilityTimeout": "0",
        },
        "is_fifo": False,
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    _lsvc._functions["esm-drain-signal-recovers-fn"] = {
        "config": {
            "FunctionName": "esm-drain-signal-recovers-fn",
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:esm-drain-signal-recovers-fn",
        },
        "versions": {}, "aliases": {},
    }
    _lsvc._esms["esm-drain-signal-recovers"] = {
        "UUID": "esm-drain-signal-recovers",
        "EventSourceArn": f"arn:aws:sqs:us-east-1:000000000000:{queue_name}",
        "FunctionName": "esm-drain-signal-recovers-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
    }
    invoke_calls = []
    monkeypatch.setattr(
        _lsvc, "_execute_function",
        lambda _func, _event: (invoke_calls.append(1), {"error": True, "body": {"errorType": "Error", "errorMessage": "boom"}})[1],
    )

    fake_now = [1_000_000.0]
    monkeypatch.setattr(_lsvc.time, "time", lambda: fake_now[0])

    assert _lsvc._poll_sqs() is True
    assert len(invoke_calls) == 1

    # Still within the backoff window — skipped before it would even receive.
    fake_now[0] += _lsvc._ESM_BACKOFF_SECONDS / 2
    assert _lsvc._poll_sqs() is False
    assert len(invoke_calls) == 1

    # Backoff has elapsed — the ESM is retried (and fails again).
    fake_now[0] += _lsvc._ESM_BACKOFF_SECONDS
    assert _lsvc._poll_sqs() is True
    assert len(invoke_calls) == 2


def test_poll_kinesis_returns_false_when_invoke_fails(esm_poll_state, monkeypatch):
    """A failed invoke doesn't advance the shard position, so the next pass
    would refetch the same batch — _poll_loop must not skip its idle sleep
    for a pass that made no real progress, or it spins retrying forever."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    stream_name = "esm-kinesis-drain-signal-failure"
    stream_arn = f"arn:aws:kinesis:us-east-1:000000000000:stream/{stream_name}"
    function_name = "esm-kinesis-drain-signal-failure-fn"

    _lsvc._functions[function_name] = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
        },
        "versions": {},
        "aliases": {},
    }
    _kin._streams[stream_name] = _kinesis_stream_record(stream_name, stream_arn)
    _lsvc._esms["esm-kinesis-drain-signal-failure"] = {
        "UUID": "esm-kinesis-drain-signal-failure",
        "EventSourceArn": stream_arn,
        "FunctionName": function_name,
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
        "StartingPosition": "TRIM_HORIZON",
    }
    monkeypatch.setattr(
        _lsvc, "_execute_function",
        lambda _func, _event: {"error": True, "body": {"errorType": "Error", "errorMessage": "boom"}},
    )

    assert _lsvc._poll_kinesis() is False
    # Position didn't advance, so a second pass sees the exact same batch.
    assert _lsvc._poll_kinesis() is False


def test_ttl_delete_writes_a_service_remove_record(esm_poll_state, monkeypatch):
    """GetRecords keys userIdentity PrincipalId/Type, the Lambda event principalId/type."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state
    _ddb._create_table({"TableName": "ttl-t", "BillingMode": "PAY_PER_REQUEST",
                        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                        "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}})
    _ddb._update_ttl({"TableName": "ttl-t", "TimeToLiveSpecification": {"Enabled": True, "AttributeName": "exp"}})
    now = time.time()
    _ddb._put_item({"TableName": "ttl-t", "Item": {"pk": {"S": "old"}, "exp": {"N": str(int(now) - 5)}}})
    _ddb._put_item({"TableName": "ttl-t", "Item": {"pk": {"S": "new"}, "exp": {"N": str(int(now) + 3600)}}})
    _ddb._put_item({"TableName": "ttl-t", "Item": {"pk": {"S": "user"}}})
    _ddb._delete_item({"TableName": "ttl-t", "Key": {"pk": {"S": "user"}}})
    _ddb._reap_expired_items(now)

    records = _ddb.stream_live_records("ttl-t")
    ttl = [r for r in records if r.get("userIdentity")]
    assert [(r["eventName"], r["dynamodb"]["Keys"]) for r in ttl] == [("REMOVE", {"pk": {"S": "old"}})]
    assert ttl[0]["userIdentity"] == {"PrincipalId": "dynamodb.amazonaws.com", "Type": "Service"}
    assert ttl[0]["dynamodb"]["OldImage"]["pk"] == {"S": "old"}
    assert "Item" in _ddb._get_item({"TableName": "ttl-t", "Key": {"pk": {"S": "new"}}})[2].decode()

    stream_arn = _ddb._tables["ttl-t"]["LatestStreamArn"]
    _lsvc._functions["ttl-fn"] = {"config": {"FunctionName": "ttl-fn",
                                             "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:ttl-fn"},
                                  "versions": {}, "aliases": {}}
    pattern = {"userIdentity": {"type": ["Service"], "principalId": ["dynamodb.amazonaws.com"]}}
    _lsvc._esms["ttl-esm"] = {"UUID": "ttl-esm", "EventSourceArn": stream_arn, "FunctionName": "ttl-fn",
                              "State": "Enabled", "Enabled": True, "BatchSize": 100, "StartingPosition": "TRIM_HORIZON",
                              "FilterCriteria": {"Filters": [{"Pattern": json.dumps(pattern)}]}}
    events = []
    monkeypatch.setattr(_lsvc, "_execute_function", lambda _f, event: events.append(event) or {"error": False, "body": {}})
    assert _lsvc._poll_dynamodb_streams() is True
    [event] = events
    assert [(r["eventName"], r["userIdentity"]) for r in event["Records"]] == [
        ("REMOVE", {"principalId": "dynamodb.amazonaws.com", "type": "Service"})]
    assert ttl[0]["userIdentity"] == {"PrincipalId": "dynamodb.amazonaws.com", "Type": "Service"}


def test_poll_dynamodb_streams_returns_false_when_invoke_fails(esm_poll_state, monkeypatch):
    """A failed invoke doesn't advance the stream position, so the next pass
    would refetch the same batch — _poll_loop must not skip its idle sleep
    for a pass that made no real progress, or it spins retrying forever."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    table_name = "esm-ddb-drain-signal-failure"
    stream_arn = f"arn:aws:dynamodb:us-east-1:000000000000:table/{table_name}/stream/2024-01-01T00:00:00.000"
    function_name = "esm-ddb-drain-signal-failure-fn"

    _lsvc._functions[function_name] = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
        },
        "versions": {},
        "aliases": {},
    }
    _ddb._tables[table_name] = {"LatestStreamArn": stream_arn}
    _ddb._stream_records[table_name] = [{
        "eventID": "1",
        "eventName": "INSERT",
        "eventSource": "aws:dynamodb",
        "dynamodb": {
            "Keys": {},
            "SequenceNumber": "1",
            "SizeBytes": 1,
            "StreamViewType": "NEW_AND_OLD_IMAGES",
        },
        "eventSourceARN": stream_arn,
    }]
    _lsvc._esms["esm-ddb-drain-signal-failure"] = {
        "UUID": "esm-ddb-drain-signal-failure",
        "EventSourceArn": stream_arn,
        "FunctionName": function_name,
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
        "StartingPosition": "TRIM_HORIZON",
    }
    monkeypatch.setattr(
        _lsvc, "_execute_function",
        lambda _func, _event: {"error": True, "body": {"errorType": "Error", "errorMessage": "boom"}},
    )

    assert _lsvc._poll_dynamodb_streams() is False
    # Position didn't advance, so a second pass sees the exact same batch.
    assert _lsvc._poll_dynamodb_streams() is False


def test_pollers_return_false_when_idle(esm_poll_state):
    """No enabled ESMs -> every poller's per-pass loop body never runs, so
    each reports nothing processed."""
    lsvc, _sqs, _kin, _ddb = esm_poll_state
    assert lsvc._poll_sqs() is False
    assert lsvc._poll_kinesis() is False
    assert lsvc._poll_dynamodb_streams() is False


def test_poll_dynamodb_streams_returns_false_when_stream_records_unavailable(monkeypatch):
    from ministack.services import dynamodb as _ddb

    monkeypatch.delattr(_ddb, "_stream_records")

    assert lsvc._poll_dynamodb_streams() is False


class _StopPollLoop(BaseException):
    """Sentinel used to break out of _poll_loop's `while True` after the
    iteration under test — raised from a spot _poll_loop doesn't wrap in a
    bare ``except Exception``, so it isn't swallowed and logged away like a
    real poller error would be."""


def test_poll_loop_skips_sleep_when_a_poller_processed_work(monkeypatch):
    calls = {"sqs": 0}

    def fake_poll_sqs():
        calls["sqs"] += 1
        if calls["sqs"] > 1:
            raise _StopPollLoop()
        return True

    sleep_calls = []
    monkeypatch.setattr(lsvc, "_poll_sqs", fake_poll_sqs)
    monkeypatch.setattr(lsvc, "_poll_kinesis", lambda: False)
    monkeypatch.setattr(lsvc, "_poll_dynamodb_streams", lambda: False)
    monkeypatch.setattr(lsvc._esm_wake, "wait", lambda secs: sleep_calls.append(secs))

    with pytest.raises(_StopPollLoop):
        lsvc._poll_loop()

    # First pass processed a batch, so it must loop again immediately
    # instead of sleeping; the second pass is what raises _StopPollLoop.
    assert sleep_calls == []
    assert calls["sqs"] == 2


def test_poll_loop_sleeps_when_no_poller_processed_work(esm_poll_state, monkeypatch):
    sleep_calls = []

    def fake_sleep(secs):
        sleep_calls.append(secs)
        raise _StopPollLoop()

    # esm_poll_state clears _esms, so has_any() -> False and an idle pass
    # sleeps 5s (not 1s).
    monkeypatch.setattr(lsvc, "_poll_sqs", lambda: False)
    monkeypatch.setattr(lsvc, "_poll_kinesis", lambda: False)
    monkeypatch.setattr(lsvc, "_poll_dynamodb_streams", lambda: False)
    monkeypatch.setattr(lsvc._esm_wake, "wait", fake_sleep)

    with pytest.raises(_StopPollLoop):
        lsvc._poll_loop()

    assert sleep_calls == [5]


def test_esm_batch_completion_wakes_poll_loop(esm_poll_state):
    """A finished batch frees a concurrency slot; the poll loop must refill it
    right away rather than waiting out its idle cadence."""
    lsvc._esm_wake.clear()
    lsvc._dispatch_esm_batch("esm-wake", lambda: None)
    assert lsvc._esm_wake.is_set()
    assert "esm-wake" not in lsvc._esm_inflight


def _sqs_esm_fixture(_lsvc, _sqs, name, *, messages=1, esm_extra=None, func_extra=None):
    queue_url = _sqs._queue_url(name)
    _sqs._queues[queue_url] = {
        "name": name,
        "messages": [{
            "id": f"msg-{i}", "body": "payload", "md5_body": "", "receipt_handle": None,
            "sent_at": time.time(), "visible_at": 0, "receive_count": 0,
            "first_receive_at": None, "message_attributes": {},
        } for i in range(messages)],
        "attributes": {"QueueArn": f"arn:aws:sqs:us-east-1:000000000000:{name}"},
        "is_fifo": False,
        "dedup_cache": {},
        "fifo_seq": 0,
    }
    _lsvc._functions[f"{name}-fn"] = {
        "config": {
            "FunctionName": f"{name}-fn",
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{name}-fn",
        },
        "versions": {}, "aliases": {},
        **(func_extra or {}),
    }
    _lsvc._esms[name] = {
        "UUID": name,
        "EventSourceArn": f"arn:aws:sqs:us-east-1:000000000000:{name}",
        "FunctionName": f"{name}-fn",
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 1,
        **(esm_extra or {}),
    }
    return queue_url


@pytest.fixture
def esm_threaded_dispatch(esm_poll_state, monkeypatch):
    """Real worker threads instead of the inline dispatch esm_poll_state installs."""
    from ministack.core.concurrency import spawn_background

    threads = []
    monkeypatch.setattr(lsvc, "spawn_background", lambda task, **kw: threads.append(spawn_background(task, **kw)))
    release = threading.Event()
    try:
        yield esm_poll_state, release
    finally:
        release.set()
        for t in threads:
            t.join(10)


def test_poll_sqs_slow_handler_does_not_block_other_esms(esm_threaded_dispatch, monkeypatch):
    (_lsvc, _sqs, _kin, _ddb), release = esm_threaded_dispatch
    _sqs_esm_fixture(_lsvc, _sqs, "esm-slow")
    _sqs_esm_fixture(_lsvc, _sqs, "esm-fast")
    fast_done = threading.Event()

    def fake_execute(func, _event):
        if func["config"]["FunctionName"] == "esm-slow-fn":
            release.wait(10)
        else:
            fast_done.set()
        return {"body": {}}

    monkeypatch.setattr(_lsvc, "_execute_function", fake_execute)

    assert _lsvc._poll_sqs() is True
    assert fast_done.wait(5), "fast ESM waited on the slow ESM's handler"


def test_poll_sqs_batching_window_gathers_past_ten_records(esm_poll_state, monkeypatch):
    """Lambda SQS batching: with a window the mapping receives 10 at a time and invokes once the
    batch is full or the window ends, not on every receive."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state
    _sqs_esm_fixture(_lsvc, _sqs, "esm-window", messages=25,
                     esm_extra={"BatchSize": 50, "MaximumBatchingWindowInSeconds": 1})
    _sqs_esm_fixture(_lsvc, _sqs, "esm-full", messages=30,
                     esm_extra={"BatchSize": 20, "MaximumBatchingWindowInSeconds": 60})
    sizes = {}
    monkeypatch.setattr(_lsvc, "_execute_function", lambda func, event: (
        sizes.setdefault(func["config"]["FunctionName"], []).append(len(event["Records"])), {"body": {}})[1])

    _lsvc._poll_sqs()
    assert sizes == {"esm-full-fn": [20]}
    time.sleep(1.1)
    _lsvc._poll_sqs()
    assert sizes == {"esm-full-fn": [20], "esm-window-fn": [25]}


@pytest.mark.parametrize("esm_extra,func_extra,expected", [
    ({}, {}, 5),
    ({"ScalingConfig": {"MaximumConcurrency": 3}}, {}, 3),
    ({"ScalingConfig": {"MaximumConcurrency": 8}}, {"concurrency": 2}, 2),
])
def test_poll_sqs_caps_in_flight_batches_per_esm(esm_threaded_dispatch, monkeypatch, esm_extra, func_extra, expected):
    """MaximumConcurrency (default 5) bounds one ESM's in-flight batches, and a
    lower ReservedConcurrentExecutions wins so the ESM doesn't throttle itself."""
    (_lsvc, _sqs, _kin, _ddb), release = esm_threaded_dispatch
    _sqs_esm_fixture(_lsvc, _sqs, "esm-capped", messages=20, esm_extra=esm_extra, func_extra=func_extra)
    monkeypatch.setattr(_lsvc, "_execute_function", lambda _func, _event: (release.wait(10), {"body": {}})[1])

    for _ in range(20):
        _lsvc._poll_sqs()

    assert _lsvc._esm_inflight["esm-capped"] == expected


def test_poll_sqs_keeps_a_fifo_queue_serial(esm_threaded_dispatch, monkeypatch):
    """A FIFO queue gets one batch in flight whatever MaximumConcurrency says.

    "Amazon SQS ensures that messages in the same group are delivered to Lambda
    in order", and a batch here spans groups, so two in flight at once reorder
    a group. The cap is not MaximumConcurrency for FIFO: on AWS concurrency is
    bounded by the number of message group IDs, and the poller does not
    partition batches by MessageGroupId, so serial is the only safe setting.
    """
    (_lsvc, _sqs, _kin, _ddb), release = esm_threaded_dispatch
    _sqs_esm_fixture(
        _lsvc, _sqs, "esm-fifo", messages=20,
        esm_extra={"ScalingConfig": {"MaximumConcurrency": 8}},
    )
    _sqs._queues[_sqs._queue_url("esm-fifo")]["is_fifo"] = True
    monkeypatch.setattr(_lsvc, "_execute_function", lambda _func, _event: (release.wait(10), {"body": {}})[1])

    for _ in range(20):
        _lsvc._poll_sqs()

    assert _lsvc._esm_inflight["esm-fifo"] == 1


def test_lambda_create_esm_rejects_unresolved_function_arn():
    original_account = get_account_id()
    original_region = get_region()
    original_functions = dict(lsvc._functions._data)
    original_esms = dict(lsvc._esms._data)
    west_arn = "arn:aws:lambda:us-west-2:000000000000:function:esm-west-fn"

    try:
        lsvc._functions.clear()
        lsvc._esms.clear()
        lsvc._functions.set_scoped(
            "000000000000",
            "us-west-2",
            "esm-west-fn",
            {"config": {"FunctionName": "esm-west-fn", "FunctionArn": west_arn}, "versions": {}},
        )
        set_request_account_id("000000000000")
        set_request_region("us-east-1")

        status, _headers, body = lsvc._create_esm({
            "EventSourceArn": "arn:aws:sqs:us-east-1:000000000000:source",
            "FunctionName": west_arn,
        })

        assert status == 404
        assert json.loads(body)["__type"] == "ResourceNotFoundException"
        assert not lsvc._esms.values()
    finally:
        lsvc._functions.clear()
        lsvc._functions._data.update(original_functions)
        lsvc._esms.clear()
        lsvc._esms._data.update(original_esms)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_lambda_update_esm_rejects_unresolved_function_arn():
    original_account = get_account_id()
    original_region = get_region()
    original_functions = dict(lsvc._functions._data)
    original_esms = dict(lsvc._esms._data)
    east_arn = "arn:aws:lambda:us-east-1:000000000000:function:esm-east-fn"
    west_arn = "arn:aws:lambda:us-west-2:000000000000:function:esm-west-fn"

    try:
        lsvc._functions.clear()
        lsvc._esms.clear()
        lsvc._functions.set_scoped(
            "000000000000",
            "us-east-1",
            "esm-east-fn",
            {"config": {"FunctionName": "esm-east-fn", "FunctionArn": east_arn}, "versions": {}},
        )
        lsvc._functions.set_scoped(
            "000000000000",
            "us-west-2",
            "esm-west-fn",
            {"config": {"FunctionName": "esm-west-fn", "FunctionArn": west_arn}, "versions": {}},
        )
        set_request_account_id("000000000000")
        set_request_region("us-east-1")
        lsvc._esms["esm-1"] = {
            "UUID": "esm-1",
            "EventSourceArn": "arn:aws:sqs:us-east-1:000000000000:source",
            "FunctionArn": east_arn,
            "FunctionName": "esm-east-fn",
            "Qualifier": None,
            "State": "Enabled",
            "Enabled": True,
        }

        status, _headers, body = lsvc._update_esm("esm-1", {"FunctionName": west_arn})

        assert status == 404
        assert json.loads(body)["__type"] == "ResourceNotFoundException"
        assert lsvc._esms["esm-1"]["FunctionArn"] == east_arn
        assert lsvc._esms["esm-1"]["FunctionName"] == "esm-east-fn"
    finally:
        lsvc._functions.clear()
        lsvc._functions._data.update(original_functions)
        lsvc._esms.clear()
        lsvc._esms._data.update(original_esms)
        set_request_account_id(original_account)
        set_request_region(original_region)


def _install_region_scoped_lambda(function_name, region, account_id="000000000000"):
    function_arn = f"arn:aws:lambda:{region}:{account_id}:function:{function_name}"
    config = {
        "FunctionName": function_name,
        "FunctionArn": function_arn,
        "Runtime": "python3.12",
        "Handler": "index.handler",
        "Timeout": 3,
        "MemorySize": 128,
        "CodeSha256": "test",
    }
    func = {
        "config": config,
        "versions": {},
        "aliases": {},
    }
    lsvc._functions.set_scoped(account_id, region, function_name, func)
    return function_arn


def _remove_region_scoped_lambda(function_name, region, account_id="000000000000"):
    lsvc._functions.pop_scoped(account_id, region, function_name, None)


def test_apigatewayv2_plain_lambda_name_uses_api_owner_region(monkeypatch):
    """HTTP API plain-name integrations resolve in the API's owning Region."""
    from ministack.services import apigateway as _apigw

    account_id = "000000000000"
    region = "us-west-2"
    function_name = f"apigw-v2-plain-region-{_uuid_mod.uuid4().hex}"
    expected_arn = _install_region_scoped_lambda(function_name, region, account_id)
    original_account = get_account_id()
    original_region = get_region()
    captured = {}

    def _fake_execute(exec_record, event):
        captured["arn"] = exec_record["config"]["FunctionArn"]
        return {"body": {"statusCode": 207, "headers": {}, "body": "v2-ok"}}

    monkeypatch.setattr(lsvc, "_execute_function_with_config_scope", _fake_execute)
    set_request_account_id(account_id)
    set_request_region("us-east-1")
    try:
        status, _headers, body = asyncio.run(_apigw._invoke_lambda_proxy(
            {"integrationUri": function_name},
            "api123",
            "$default",
            "/test",
            "GET",
            {},
            b"",
            {},
            owner_account_id=account_id,
            owner_region=region,
        ))
        assert status == 207
        assert body == b"v2-ok"
        assert captured["arn"] == expected_arn
    finally:
        _remove_region_scoped_lambda(function_name, region, account_id)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_apigatewayv1_plain_lambda_name_uses_api_owner_region(monkeypatch):
    """REST API plain-name integrations resolve in the API's owning Region."""
    from ministack.services import apigateway_v1 as _apigw_v1

    account_id = "000000000000"
    region = "us-west-2"
    function_name = f"apigw-v1-plain-region-{_uuid_mod.uuid4().hex}"
    expected_arn = _install_region_scoped_lambda(function_name, region, account_id)
    original_account = get_account_id()
    original_region = get_region()
    captured = {}

    def _fake_execute(exec_record, event):
        captured["arn"] = exec_record["config"]["FunctionArn"]
        return {"body": {"statusCode": 208, "headers": {}, "body": "v1-ok"}}

    monkeypatch.setattr(lsvc, "_execute_function_with_config_scope", _fake_execute)
    set_request_account_id(account_id)
    set_request_region("us-east-1")
    try:
        status, _headers, body = asyncio.run(_apigw_v1._invoke_lambda_proxy_v1(
            {"uri": function_name},
            "rest123",
            "prod",
            {"variables": {}},
            {"id": "resource123", "path": "/test"},
            "/test",
            "GET",
            {},
            b"",
            {},
            {},
            owner_account_id=account_id,
            owner_region=region,
        ))
        assert status == 208
        assert body == b"v1-ok"
        assert captured["arn"] == expected_arn
    finally:
        _remove_region_scoped_lambda(function_name, region, account_id)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_alb_plain_lambda_target_uses_target_group_region(monkeypatch):
    """ALB Lambda target names resolve in the target group's owning Region."""
    from ministack.services import alb as _alb

    account_id = "000000000000"
    region = "us-west-2"
    function_name = f"alb-plain-region-{_uuid_mod.uuid4().hex}"
    expected_arn = _install_region_scoped_lambda(function_name, region, account_id)
    target_group_arn = f"arn:aws:elasticloadbalancing:{region}:{account_id}:targetgroup/test/abc123"
    original_account = get_account_id()
    original_region = get_region()
    captured = {}

    def _fake_execute(exec_record, event):
        captured["arn"] = exec_record["config"]["FunctionArn"]
        return {"body": {"statusCode": 209, "headers": {}, "body": "alb-ok"}}

    monkeypatch.setattr(lsvc, "_execute_function_with_config_scope", _fake_execute)
    monkeypatch.setattr(lsvc, "_emit_lambda_metrics", lambda *args, **kwargs: None)
    set_request_account_id(account_id)
    set_request_region("us-east-1")
    try:
        status, _headers, body = asyncio.run(_alb._invoke_lambda_target(
            function_name,
            target_group_arn,
            "GET",
            "/test",
            {},
            b"",
            {},
        ))
        assert status == 209
        assert body == b"alb-ok"
        assert captured["arn"] == expected_arn
    finally:
        _remove_region_scoped_lambda(function_name, region, account_id)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_alb_lambda_target_preserves_plain_json_payload(monkeypatch):
    """ALB Lambda targets keep non-proxy JSON returns as response bodies."""
    from ministack.services import alb as _alb

    account_id = "000000000000"
    region = "us-west-2"
    function_name = f"alb-json-payload-{_uuid_mod.uuid4().hex}"
    _install_region_scoped_lambda(function_name, region, account_id)
    target_group_arn = f"arn:aws:elasticloadbalancing:{region}:{account_id}:targetgroup/test/abc123"
    original_account = get_account_id()
    original_region = get_region()

    monkeypatch.setattr(lsvc, "_execute_function_with_config_scope", lambda _exec_record, _event: {"body": {"ok": True}})
    monkeypatch.setattr(lsvc, "_emit_lambda_metrics", lambda *args, **kwargs: None)
    set_request_account_id(account_id)
    set_request_region("us-east-1")
    try:
        status, headers, body = asyncio.run(_alb._invoke_lambda_target(
            function_name,
            target_group_arn,
            "GET",
            "/test",
            {},
            b"",
            {},
        ))
        assert status == 200
        assert headers == {}
        assert json.loads(body) == {"ok": True}
    finally:
        _remove_region_scoped_lambda(function_name, region, account_id)
        set_request_account_id(original_account)
        set_request_region(original_region)


# ──────────────────────────────── pool key ──────────────────────────────────

def _pool_config(account_id: str, function_name: str = "fn", **overrides):
    config = {
        "FunctionArn": f"arn:aws:lambda:us-east-1:{account_id}:function:{function_name}",
    }
    config.update(overrides)
    return config


def test_pool_key_scopes_by_account():
    """Same function in two accounts → two distinct keys → two distinct pools."""
    set_request_account_id("111111111111")
    k_a = lsvc._warm_pool_key("fn", _pool_config("111111111111", CodeSha256="abc"))
    set_request_account_id("222222222222")
    k_b = lsvc._warm_pool_key("fn", _pool_config("222222222222", CodeSha256="abc"))
    assert k_a != k_b
    assert k_a.startswith("111111111111:")
    assert k_b.startswith("222222222222:")


def test_pool_key_differs_by_package_type():
    set_request_account_id("111111111111")
    k_zip = lsvc._warm_pool_key("fn", _pool_config("111111111111", CodeSha256="abc"))
    k_img = lsvc._warm_pool_key("fn", _pool_config("111111111111", PackageType="Image", ImageUri="my/img:v1"))
    assert k_zip != k_img
    assert ":zip:" in k_zip
    assert ":image:" in k_img


def test_pool_key_differs_by_code_sha():
    """Code update → new key → cold start (doesn't accidentally reuse old container)."""
    set_request_account_id("111111111111")
    k1 = lsvc._warm_pool_key("fn", _pool_config("111111111111", CodeSha256="sha-v1"))
    k2 = lsvc._warm_pool_key("fn", _pool_config("111111111111", CodeSha256="sha-v2"))
    assert k1 != k2


def test_pool_key_differs_by_image_uri():
    set_request_account_id("111111111111")
    k1 = lsvc._warm_pool_key("fn", _pool_config("111111111111", PackageType="Image", ImageUri="img:v1"))
    k2 = lsvc._warm_pool_key("fn", _pool_config("111111111111", PackageType="Image", ImageUri="img:v2"))
    assert k1 != k2


# ──────────────────────────── acquire / spawn / release ─────────────────────

def test_acquire_on_empty_pool_signals_spawn():
    entry, reason = lsvc._pool_acquire("k", max_concurrency=None)
    assert entry is None
    assert reason == "spawn"


def test_register_then_reacquire_reuses_same_entry():
    c = _mk_container()
    entry1 = lsvc._pool_register("k", c, tmpdir=None)
    assert entry1["in_use"] is True

    # While in_use, next acquire can't reuse it — signals spawn.
    entry2, reason = lsvc._pool_acquire("k", max_concurrency=None)
    assert entry2 is None
    assert reason == "spawn"

    # After release, the same container is reused.
    lsvc._pool_release(entry1)
    assert entry1["in_use"] is False
    entry3, reason = lsvc._pool_acquire("k", max_concurrency=None)
    assert entry3 is entry1
    assert reason == "reused"
    assert entry3["in_use"] is True


def test_multiple_concurrent_invocations_get_separate_entries():
    """Two concurrent invocations must land on two distinct pool entries (not the same container)."""
    c1 = _mk_container()
    c2 = _mk_container()
    e1 = lsvc._pool_register("k", c1, tmpdir=None)
    # e1 is in_use — next acquire signals spawn, simulating cold start
    _, reason = lsvc._pool_acquire("k", max_concurrency=None)
    assert reason == "spawn"
    e2 = lsvc._pool_register("k", c2, tmpdir=None)
    assert e1 is not e2
    assert e1["container"] is c1
    assert e2["container"] is c2
    assert len(lsvc._warm_pool["k"]) == 2


def test_function_concurrency_cap_rejects_when_full():
    """ReservedConcurrentExecutions=2 → 3rd concurrent invocation gets func_cap."""
    for _ in range(2):
        lsvc._pool_register("k", _mk_container(), tmpdir=None)
    entry, reason = lsvc._pool_acquire("k", max_concurrency=2)
    assert entry is None
    assert reason == "func_cap"


def test_function_concurrency_cap_none_is_unbounded():
    """No ReservedConcurrentExecutions → can always spawn."""
    for _ in range(50):
        lsvc._pool_register("k", _mk_container(), tmpdir=None)
    entry, reason = lsvc._pool_acquire("k", max_concurrency=None)
    assert entry is None
    assert reason == "spawn"


def test_function_concurrency_cap_zero_disables():
    """ReservedConcurrentExecutions=0 → every invoke throttles, even on an empty pool."""
    entry, reason = lsvc._pool_acquire("k", max_concurrency=0)
    assert entry is None
    assert reason == "func_cap"


def test_execution_slot_zero_reserved_throttles():
    """ReservedConcurrentExecutions=0 → _acquire_execution_slot refuses the first slot."""
    func = {"concurrency": 0}
    config = {
        "FunctionName": "cap-zero-unit",
        "Version": "$LATEST",
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:cap-zero-unit",
    }
    slot, limit = lsvc._acquire_execution_slot(func, config)
    assert slot is None
    assert limit == "function"


def test_execution_slot_reserved_concurrency_shared_across_versions():
    """A published version and $LATEST share the function's reserved limit."""
    name = f"cap-version-{_uuid_mod.uuid4().hex[:8]}"
    func = {"concurrency": 1}
    latest_config = {
        "FunctionName": name,
        "Version": "$LATEST",
        "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{name}",
    }
    published_config = {**latest_config, "Version": "1"}

    latest_slot, limit = lsvc._acquire_execution_slot(func, latest_config)
    assert latest_slot is not None
    assert limit is None
    try:
        published_slot, limit = lsvc._acquire_execution_slot(func, published_config)
        if published_slot is not None:
            lsvc._release_execution_slot(published_slot)
        assert published_slot is None
        assert limit == "function"
    finally:
        lsvc._release_execution_slot(latest_slot)


def test_account_concurrency_cap_rejects(monkeypatch):
    """Global account cap: 3 in-use total → 4th is throttled as acct_cap."""
    monkeypatch.setattr(lsvc, "_ACCOUNT_CONCURRENCY_CAP", 3)
    # 3 in-use entries across two pool keys
    lsvc._pool_register("k1", _mk_container(), tmpdir=None)
    lsvc._pool_register("k1", _mk_container(), tmpdir=None)
    lsvc._pool_register("k2", _mk_container(), tmpdir=None)
    entry, reason = lsvc._pool_acquire("k2", max_concurrency=None)
    assert entry is None
    assert reason == "acct_cap"


# ──────────────────────────── lifecycle: dead, remove, evict, clear ─────────

def test_dead_containers_are_pruned_on_acquire():
    """Pool must not hand out a dead container on reuse."""
    dead = _mk_container(running=False)
    alive_entry = lsvc._pool_register("k", _mk_container(running=True), tmpdir=None)
    # Release alive so it becomes reusable
    lsvc._pool_release(alive_entry)
    # Sneak a dead one into the pool directly
    lsvc._warm_pool["k"].append({
        "container": dead, "tmpdir": None, "in_use": False,
        "last_used": time.time(), "created": time.time(),
    })
    assert len(lsvc._warm_pool["k"]) == 2

    # Acquire — dead one pruned, alive one reused
    entry, reason = lsvc._pool_acquire("k", max_concurrency=None)
    assert reason == "reused"
    assert entry["container"] is alive_entry["container"]
    assert len(lsvc._warm_pool["k"]) == 1


def test_pool_remove_kills_and_unregisters():
    entry = lsvc._pool_register("k", _mk_container(), tmpdir=None)
    lsvc._pool_remove(entry)
    assert entry not in lsvc._warm_pool.get("k", [])
    entry["container"].stop.assert_called()
    entry["container"].remove.assert_called()


def test_pool_evict_idle_removes_only_expired_and_not_in_use(monkeypatch):
    monkeypatch.setattr(lsvc, "_WARM_CONTAINER_TTL", 60)
    busy = lsvc._pool_register("k", _mk_container(), tmpdir=None)  # in_use=True
    idle_old = lsvc._pool_register("k", _mk_container(), tmpdir=None)
    lsvc._pool_release(idle_old)
    idle_old["last_used"] = time.time() - 300  # past TTL
    idle_fresh = lsvc._pool_register("k", _mk_container(), tmpdir=None)
    lsvc._pool_release(idle_fresh)  # last_used = now, within TTL

    lsvc._pool_evict_idle()

    remaining = lsvc._warm_pool.get("k", [])
    assert busy in remaining        # still in use — must not be evicted
    assert idle_fresh in remaining  # under TTL — kept
    assert idle_old not in remaining
    idle_old["container"].stop.assert_called()


def test_pool_clear_all_kills_everything():
    for key in ("a", "b", "c"):
        lsvc._pool_register(key, _mk_container(), tmpdir=None)
    victims = [e for lst in lsvc._warm_pool.values() for e in lst]
    assert len(victims) == 3

    lsvc._pool_clear_all()

    assert lsvc._warm_pool == {}
    for v in victims:
        v["container"].stop.assert_called()
        v["container"].remove.assert_called()


# ──────────────────────────── multi-tenancy ─────────────────────────────────

def test_two_accounts_get_independent_pools():
    """Invocations in account A must not pick up account B's containers."""
    set_request_account_id("111111111111")
    k_a = lsvc._warm_pool_key("fn", _pool_config("111111111111", CodeSha256="sha"))
    c_a = _mk_container()
    e_a = lsvc._pool_register(k_a, c_a, tmpdir=None)
    lsvc._pool_release(e_a)

    set_request_account_id("222222222222")
    k_b = lsvc._warm_pool_key("fn", _pool_config("222222222222", CodeSha256="sha"))
    assert k_a != k_b

    entry, reason = lsvc._pool_acquire(k_b, max_concurrency=None)
    assert entry is None
    assert reason == "spawn"   # account B must cold-start; can't reuse A's container


def test_throttle_response_shape_matches_aws():
    """The throttle response body must match the AWS TooManyRequestsException shape."""
    r = lsvc._throttle_response(
        reason_code="ReservedFunctionConcurrentInvocationLimitExceeded",
        msg="Rate Exceeded",
        retry_after=1,
    )
    assert r["throttle"] is True
    assert r["error"] is True
    body = r["body"]
    assert body["__type"] == "TooManyRequestsException"
    assert body["Reason"] == "ReservedFunctionConcurrentInvocationLimitExceeded"
    assert body["retryAfterSeconds"] == "1"  # a string in the Lambda API model, not an int
    assert "message" in body


# ──────────────────── async retry + DLQ routing ─────────────────────────────

def test_route_async_failure_to_sqs_dlq():
    """Async invoke final failure routes an AWS-shaped envelope to the SQS DLQ."""
    import ministack.services.sqs as _sqs

    original_account = get_account_id()
    original_region = get_region()
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    # Create a queue directly in the internal state
    url = _sqs._queue_url("dlq-test")
    arn = "arn:aws:sqs:us-east-1:000000000000:dlq-test"
    _sqs._queues[url] = {
        "messages": [], "attributes": {"QueueArn": arn},
        "is_fifo": False, "dedup_cache": {}, "fifo_seq": 0,
    }
    try:
        lsvc._route_async_failure(
            target_arn=arn,
            func_name="doesnt-matter",
            event={"input": "hi"},
            result={"error": True, "function_error": "Unhandled",
                    "body": {"errorType": "Handler", "errorMessage": "boom"}},
        )
        assert len(_sqs._queues[url]["messages"]) == 1
        import json as _json
        envelope = _json.loads(_sqs._queues[url]["messages"][0]["body"])
        assert envelope["requestPayload"] == {"input": "hi"}
        assert envelope["requestContext"]["condition"] == "RetriesExhausted"
        assert envelope["responseContext"]["functionError"] == "Unhandled"
        assert envelope["responsePayload"]["errorMessage"] == "boom"
    finally:
        _sqs._queues.pop(url, None)
        set_request_account_id(original_account)
        set_request_region(original_region)


@pytest.mark.parametrize("payload", [b'[1,2,3]', b'"a string"', b'42', b'{"k":"v"}'])
def test_warm_worker_context_reaches_every_payload_shape(lam, payload):
    """On AWS the per-invocation context is the execution environment and the
    context object, not the event: `_X_AMZN_TRACE_ID` is a reserved variable
    that "changes with each invocation" (configuration-envvars) and the payload
    reaches the handler as sent, whatever its JSON type. The pooled worker
    carries those values beside the payload, so a list or a bare string is
    served exactly like an object."""
    fname = f"warm-ctx-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "import os\n"
        "def handler(event, context):\n"
        "    return {'event': event,\n"
        "            'trace': os.environ.get('_X_AMZN_TRACE_ID'),\n"
        "            'req': context.aws_request_id}\n"
    )
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip(code)},
        Timeout=10, TracingConfig={"Mode": "Active"},
    )
    try:
        body = json.loads(lam.invoke(FunctionName=fname, Payload=payload)["Payload"].read())
        assert body["event"] == json.loads(payload)
        assert body["trace"], "the trace header did not reach a non-dict payload"
        assert body["req"]
    finally:
        lam.delete_function(FunctionName=fname)


def test_nodejs_warm_context_object_is_populated(lam):
    """The properties nodejs-context.html documents, on the warm pool: the
    bootstrap read them off the event, where nothing ever set them, so every
    one was empty and getRemainingTimeInMillis() was a constant."""
    fname = f"warm-jsctx-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "exports.handler = async (event, context) => ({\n"
        "  name: context.functionName, version: context.functionVersion,\n"
        "  mem: context.memoryLimitInMB, arn: context.invokedFunctionArn,\n"
        "  req: context.awsRequestId, group: context.logGroupName,\n"
        "  stream: context.logStreamName, remaining: context.getRemainingTimeInMillis(),\n"
        "  waits: context.callbackWaitsForEmptyEventLoop});\n"
    )
    lam.create_function(
        FunctionName=fname, Runtime="nodejs20.x", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip_js(code)},
        Timeout=7, MemorySize=256,
    )
    try:
        first = json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        assert first["name"] == fname
        assert first["version"] == "$LATEST"
        assert first["mem"] == "256"
        assert first["arn"].endswith(f":function:{fname}")
        assert first["group"] == f"/aws/lambda/{fname}"
        assert first["stream"]
        assert first["waits"] is True
        # Counts down from the configured timeout rather than a constant.
        assert 0 < first["remaining"] <= 7000
        # The request id is per invocation; the log stream is per environment.
        second = json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        assert second["req"] != first["req"]
        assert second["stream"] == first["stream"]
    finally:
        lam.delete_function(FunctionName=fname)


def test_warm_invocation_leaves_the_caller_event_untouched(monkeypatch):
    """The per-invocation values (trace header, invoke depth, durable context)
    travel beside the payload, so the handler's event is the caller's and
    nothing ministack-shaped survives the call — the async retry path hands
    the very same object to `_route_async_failure`, which puts it in the DLQ
    envelope as `requestPayload`."""
    seen = {}
    worker = Mock()

    def _invoke(event, request_id, **ctx):
        seen["event"] = event
        seen["ctx"] = ctx
        return {"status": "ok", "result": {"ok": True}, "log": ""}

    worker.invoke.side_effect = _invoke
    monkeypatch.setattr(lsvc, "_ensure_reaper_thread", lambda: None)
    monkeypatch.setattr(lsvc, "acquire_worker", Mock(return_value=(worker, "reuse")))
    monkeypatch.setattr(lsvc, "release_worker", Mock())
    monkeypatch.setattr(lsvc, "_emit_lambda_logs", Mock())
    config = {
        "FunctionName": "warm-carrier-copy",
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:warm-carrier-copy",
        "Runtime": "python3.12", "Handler": "index.handler", "Timeout": 3,
    }
    event = {"input": "hi"}
    token = lsvc._durable_ctx.set({"arn": "exec-arn", "token": "tok", "name": "exec"})
    try:
        result = lsvc._execute_function_warm({"config": config, "code_zip": b"zip"}, event, request_id="request-1")
    finally:
        lsvc._durable_ctx.reset(token)

    assert result["body"] == {"ok": True}
    # The per-invocation values reached the worker beside the payload...
    assert seen["ctx"]["depth"] is not None
    assert seen["ctx"]["durable"]["AWS_LAMBDA_DURABLE_EXECUTION_ARN"] == "exec-arn"
    # ...and the payload is the caller's, untouched.
    assert seen["event"] == {"input": "hi"}
    assert event == {"input": "hi"}


def test_route_async_failure_to_sqs_does_not_tail_match_foreign_region():
    """A stale foreign-Region target ARN must not route to a same-named local queue."""
    import ministack.services.sqs as _sqs

    original_account = get_account_id()
    original_region = get_region()
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    url = _sqs._queue_url("dlq-region-guard")
    arn = "arn:aws:sqs:us-east-1:000000000000:dlq-region-guard"
    _sqs._queues[url] = {
        "messages": [], "attributes": {"QueueArn": arn},
        "is_fifo": False, "dedup_cache": {}, "fifo_seq": 0,
    }
    try:
        lsvc._route_async_failure(
            target_arn="arn:aws:sqs:us-west-2:000000000000:dlq-region-guard",
            func_name="doesnt-matter",
            event={"input": "hi"},
            result={"error": True, "body": {}},
        )
        assert _sqs._queues[url]["messages"] == []
    finally:
        _sqs._queues.pop(url, None)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_route_async_failure_to_sns_topic():
    """Async invoke final failure can target an SNS topic (OnFailure destination)."""
    import ministack.services.sns as _sns

    original_account = get_account_id()
    original_region = get_region()
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    arn = "arn:aws:sns:us-east-1:000000000000:async-fail"
    _sns._topics[arn] = {
        "arn": arn, "name": "async-fail",
        "subscriptions": [], "messages": [], "tags": {}, "attributes": {},
    }
    try:
        # Monkey-patch _fanout to observe the call without needing subscribers
        called = {}
        real_fanout = _sns._fanout
        def _capture(topic_arn, msg_id, message, subject, *args, **kwargs):
            called["topic_arn"] = topic_arn
            called["message"] = message
            called["subject"] = subject
        _sns._fanout = _capture
        try:
            lsvc._route_async_failure(
                target_arn=arn,
                func_name="doesnt-matter",
                event={"k": "v"},
                result={"error": True, "function_error": "Handled",
                        "body": {"errorType": "X"}},
            )
            assert called.get("topic_arn") == arn
            assert "requestPayload" in called.get("message", "")
        finally:
            _sns._fanout = real_fanout
    finally:
        _sns._topics.pop(arn, None)
        set_request_account_id(original_account)
        set_request_region(original_region)


def test_route_async_failure_unknown_target_logs_and_returns():
    """Unknown DLQ ARN must not raise — just logs."""
    original_account = get_account_id()
    original_region = get_region()
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    # Should NOT raise
    try:
        lsvc._route_async_failure(
            target_arn="arn:aws:sqs:us-east-1:000000000000:does-not-exist",
            func_name="x", event={}, result={"error": True, "body": {}},
        )
    finally:
        set_request_account_id(original_account)
        set_request_region(original_region)


# ──────────────────── RIE result → function_error classification ────────────

def test_lambda_strict_hard_fails_when_docker_unavailable(monkeypatch):
    """LAMBDA_STRICT=1 + no Docker → ServiceException (the service failed), NO fallback to warm/local."""
    monkeypatch.setattr(lsvc, "LAMBDA_STRICT", True)
    monkeypatch.setattr(lsvc, "_docker_available", False)
    func = {"config": {
        "FunctionName": "strict-test",
        "Runtime": "python3.12",
        "PackageType": "Zip",
        "CodeSha256": "abc",
        "Timeout": 3,
        "MemorySize": 128,
    }, "code_zip": b"\x00"}
    result = lsvc._execute_function_docker(func, {"k": "v"}, request_id="request-1")
    assert result.get("error") is True
    assert result.get("service_error") is True
    assert result["body"]["__type"] == "ServiceException"


def test_lambda_permissive_falls_back_to_warm_without_docker(monkeypatch):
    """Default (LAMBDA_STRICT=False) + no Docker + python runtime → warm fallback."""
    monkeypatch.setattr(lsvc, "LAMBDA_STRICT", False)
    monkeypatch.setattr(lsvc, "_docker_available", False)
    called = {"warm": False}
    def _fake_warm(func, event, request_id):
        called["warm"] = True
        return {"body": {"ok": True}}
    monkeypatch.setattr(lsvc, "_execute_function_warm", _fake_warm)
    func = {"config": {
        "FunctionName": "perm-test",
        "Runtime": "python3.12",
        "PackageType": "Zip",
        "CodeSha256": "abc",
        "Timeout": 3,
        "MemorySize": 128,
    }, "code_zip": b"\x00"}
    lsvc._execute_function_docker(func, {}, request_id="request-1")
    assert called["warm"] is True


def test_emit_lambda_logs_writes_start_end_report_to_cw_logs():
    """Lambda → CW Logs emits AWS-shaped START / body / END / REPORT lines."""
    import ministack.services.cloudwatch_logs as _cwl
    set_request_account_id("000000000000")
    _cwl._log_groups.clear()

    func = {"config": {"FunctionName": "emit-test", "Version": "$LATEST", "MemorySize": 128}}
    lsvc._emit_lambda_logs(
        func, request_id="abc-1234",
        log_text="user print line 1\nuser print line 2",
        error=False, duration_ms=42,
    )

    assert "/aws/lambda/emit-test" in _cwl._log_groups
    streams = _cwl._log_groups["/aws/lambda/emit-test"]["streams"]
    assert len(streams) == 1
    stream_name = next(iter(streams))
    assert stream_name.startswith(tuple(f"{y:04d}/" for y in range(2024, 2031)))
    assert "[$LATEST]" in stream_name
    msgs = [e["message"] for e in streams[stream_name]["events"]]
    assert any(m.startswith("START RequestId: abc-1234") and "$LATEST" in m for m in msgs)
    assert "user print line 1" in msgs
    assert "user print line 2" in msgs
    assert any(m == "END RequestId: abc-1234" for m in msgs)
    assert any(m.startswith("REPORT RequestId: abc-1234") and "Duration: 42 ms" in m for m in msgs)


def test_emit_lambda_logs_autocreate_is_per_function():
    """Each function gets its own /aws/lambda/{name} group."""
    import ministack.services.cloudwatch_logs as _cwl
    set_request_account_id("000000000000")
    _cwl._log_groups.clear()

    lsvc._emit_lambda_logs(
        {"config": {"FunctionName": "fn-a", "Version": "$LATEST", "MemorySize": 128}},
        "r1", "", False, 1,
    )
    lsvc._emit_lambda_logs(
        {"config": {"FunctionName": "fn-b", "Version": "$LATEST", "MemorySize": 128}},
        "r2", "", False, 1,
    )
    assert "/aws/lambda/fn-a" in _cwl._log_groups
    assert "/aws/lambda/fn-b" in _cwl._log_groups


def test_emit_lambda_logs_honors_logging_config_log_group():
    """LoggingConfig.LogGroup routes logs to the named (e.g. shared) group, not
    the default per-function group (#895)."""
    import ministack.services.cloudwatch_logs as _cwl
    set_request_account_id("000000000000")
    _cwl._log_groups.clear()

    func = {"config": {
        "FunctionName": "log-cfg-fn", "Version": "$LATEST", "MemorySize": 128,
        "LoggingConfig": {"LogFormat": "Text", "LogGroup": "/aws/lambda/shared-logs"},
    }}
    lsvc._emit_lambda_logs(func, "r1", "hello", False, 1)

    # Logs land in the configured group, with events...
    assert "/aws/lambda/shared-logs" in _cwl._log_groups
    streams = _cwl._log_groups["/aws/lambda/shared-logs"]["streams"]
    assert sum(len(s["events"]) for s in streams.values()) > 0
    # ...and the default per-function group is NOT created.
    assert "/aws/lambda/log-cfg-fn" not in _cwl._log_groups


def test_emit_lambda_logs_failure_is_best_effort(monkeypatch):
    """A broken CW Logs module must not bubble into the Lambda invocation."""
    import ministack.services.cloudwatch_logs as _cwl
    # Nuke the target to force a write failure
    monkeypatch.setattr(_cwl, "_log_groups", None)
    # Must not raise
    lsvc._emit_lambda_logs(
        {"config": {"FunctionName": "crash", "Version": "$LATEST", "MemorySize": 128}},
        "r", "", False, 1,
    )


@pytest.mark.parametrize(("pattern", "matches"), [
    ({"status": ["active"]}, True),
    ({"status": ["closed"]}, False),
    ({"tags": ["b"]}, True),
    ({"note": [None]}, True),
    ({"missing": [None]}, False),
    ({"status": [{"prefix": "act"}]}, True),
    ({"status": [{"suffix": "act"}]}, False),
    ({"status": [{"equals-ignore-case": "ACTIVE"}]}, True),
    ({"status": [{"anything-but": ["closed"]}]}, True),
    ({"status": [{"anything-but": ["active"]}]}, False),
    ({"missing": [{"anything-but": ["closed"]}]}, False),
    ({"count": [{"numeric": [">", 5, "<=", 7]}]}, True),
    ({"count": [{"numeric": [">", 7]}]}, False),
    ({"status": [{"exists": True}]}, True),
    ({"status": [{"exists": False}]}, False),
    ({"missing": [{"exists": False}]}, True),
    ({"missing": {"S": [{"exists": False}]}}, True),
    ({"address": [{"exists": True}]}, False),
    ({"$or": [{"status": ["closed"]}, {"count": [7]}]}, True),
])
def test_apply_filter_criteria_operators(pattern, matches):
    body = {"status": "active", "count": 7, "tags": ["a", "b"], "note": None, "address": {"city": "x"}}
    records = [{"messageId": "a", "body": json.dumps(body)}]
    esm = {"FilterCriteria": {"Filters": [{"Pattern": json.dumps({"body": pattern})}]}}
    assert lsvc._apply_filter_criteria(records, esm) == (records if matches else [])


def test_apply_filter_criteria_drops_non_matching_sqs_records():
    """SQS bodies are JSON-parsed before matching, matching AWS behaviour."""
    import json as _json
    esm = {"FilterCriteria": {"Filters": [
        {"Pattern": _json.dumps({"body": {"orderType": ["Premium"]}})},
    ]}}
    records = [
        {"messageId": "a", "body": _json.dumps({"orderType": "Premium"})},
        {"messageId": "b", "body": _json.dumps({"orderType": "Basic"})},
    ]
    filtered = lsvc._apply_filter_criteria(records, esm)
    assert [r["messageId"] for r in filtered] == ["a"]


def test_apply_filter_criteria_no_filters_passes_through():
    records = [{"messageId": "x"}, {"messageId": "y"}]
    assert lsvc._apply_filter_criteria(records, {}) == records
    assert lsvc._apply_filter_criteria(records, {"FilterCriteria": {}}) == records


def test_apply_filter_criteria_ddb_eventname_filter():
    """DynamoDB stream records are filtered by top-level eventName, matching AWS behaviour."""
    import json as _json
    esm = {"FilterCriteria": {"Filters": [
        {"Pattern": _json.dumps({"eventName": ["INSERT"]})},
    ]}}
    records = [
        {"eventName": "INSERT", "dynamodb": {"NewImage": {"pk": {"S": "a"}}}},
        {"eventName": "MODIFY", "dynamodb": {"NewImage": {"pk": {"S": "b"}}}},
        {"eventName": "REMOVE", "dynamodb": {"OldImage": {"pk": {"S": "c"}}}},
    ]
    filtered = lsvc._apply_filter_criteria(records, esm)
    assert [r["eventName"] for r in filtered] == ["INSERT"]


def test_apply_filter_criteria_ddb_newimage_filter():
    """DynamoDB stream records are filtered by nested dynamodb.NewImage data."""
    import json as _json
    esm = {"FilterCriteria": {"Filters": [
        {"Pattern": _json.dumps({"dynamodb": {"NewImage": {"status": {"S": ["active"]}}}})},
    ]}}
    records = [
        {"eventName": "INSERT", "dynamodb": {"NewImage": {"pk": {"S": "1"}, "status": {"S": "active"}}}},
        {"eventName": "INSERT", "dynamodb": {"NewImage": {"pk": {"S": "2"}, "status": {"S": "inactive"}}}},
        {"eventName": "REMOVE", "dynamodb": {"OldImage": {"pk": {"S": "3"}, "status": {"S": "active"}}}},
    ]
    filtered = lsvc._apply_filter_criteria(records, esm)
    assert len(filtered) == 1
    assert filtered[0]["dynamodb"]["NewImage"]["pk"]["S"] == "1"


def test_event_stream_encode_roundtrip():
    """The vnd.amazon.eventstream encoder must produce a valid framed message
    that boto3's own EventStream parser can decode."""
    from botocore.eventstream import EventStreamBuffer
    msg = lsvc._es_encode_message({
        ":message-type": "event",
        ":event-type": "PayloadChunk",
        ":content-type": "application/octet-stream",
    }, b"hello-world")
    buf = EventStreamBuffer()
    buf.add_data(msg)
    events = list(buf)
    assert len(events) == 1
    event = events[0]
    # botocore surfaces headers as a dict[str, Any] on the parsed event
    assert event.headers[":event-type"] == "PayloadChunk"
    assert event.payload == b"hello-world"


def test_classify_function_error_header_present_is_unhandled():
    """An RIE error header always wins: Unhandled regardless of payload shape."""
    assert lsvc._classify_function_error({"errorType": "E", "errorMessage": "m"}, "Unhandled") == "Unhandled"
    # Even a non-dict body is Unhandled when the header says so.
    assert lsvc._classify_function_error("boom", "Unhandled") == "Unhandled"


def test_classify_function_error_python_traceback_shape_is_unhandled():
    """No header + the python3.12 runtime's uncaught-exception serialization
    (errorType/errorMessage/stackTrace, no statusCode) → Unhandled."""
    payload = {
        "errorMessage": "bad-type-from-handler",
        "errorType": "TypeError",
        "requestId": "f5657518-62cc-48d1-826e-736c5e8bbeab",
        "stackTrace": ["  File \"/var/task/index.py\", line 2, in handler\n"],
    }
    assert lsvc._classify_function_error(payload, "") == "Unhandled"


def test_classify_function_error_python_import_error_is_unhandled():
    """A broken zip or a wrong Handler makes the python runtime report
    Runtime.ImportModuleError with an EMPTY stackTrace — classification keys on
    the shape, not on the traceback being non-empty."""
    payload = {
        "errorMessage": "Unable to import module 'nosuchmodule': No module named 'nosuchmodule'",
        "errorType": "Runtime.ImportModuleError",
        "requestId": "",
        "stackTrace": [],
    }
    assert lsvc._classify_function_error(payload, "") == "Unhandled"


def test_classify_function_error_node_trace_shape_is_unhandled():
    """The nodejs runtime names its traceback field "trace", not "stackTrace"
    (as stepfunctions._call_lambda also documents), so keying on stackTrace
    alone would misreport every raised Node error as Handled."""
    payload = {
        "errorType": "TypeError",
        "errorMessage": "bad-type-from-node",
        "trace": [
            "TypeError: bad-type-from-node",
            "    at Runtime.handler (file:///var/task/index.mjs:1:44)",
        ],
    }
    assert lsvc._classify_function_error(payload, "") == "Unhandled"


def test_classify_function_error_without_any_trace_field_is_unhandled():
    """Go and the provided.* runtimes report errors with no traceback field at
    all — including when the runtime POSTs its own error-type header to
    /runtime/invocation/<id>/error, which the RIE does not forward."""
    payload = {"errorMessage": "bad-from-custom-runtime", "errorType": "MyCustomError"}
    assert lsvc._classify_function_error(payload, "") == "Unhandled"


def test_classify_function_error_statuscode_payload_is_handled():
    """No header + an HTTP-style dict carrying statusCode → Handled: an
    envelope the handler returned itself, not the runtime's error shape."""
    payload = {
        "errorType": "E",
        "errorMessage": "m",
        "stackTrace": ["tb"],
        "statusCode": 502,
    }
    assert lsvc._classify_function_error(payload, "") == "Handled"


def test_classify_function_error_non_error_payloads_are_none():
    """No header + a body without errorType (dict, non-dict, or unparsed
    string) is not a function error at all."""
    assert lsvc._classify_function_error({"statusCode": 200, "body": "ok"}, "") is None
    assert lsvc._classify_function_error("plain text body", "") is None
    assert lsvc._classify_function_error(None, "") is None
    assert lsvc._classify_function_error({"errorType": ""}, "") is None


def _invoke_with_log_output(monkeypatch, headers, log_output):
    from ministack.services import lambda_svc as lsvc

    name = f"lam-log-result-{_uuid_mod.uuid4().hex}"
    monkeypatch.setitem(lsvc._functions, name, {"config": {}, "versions": {}})
    monkeypatch.setattr(
        lsvc,
        "_execute_function_with_config_scope",
        lambda *_: {"body": {"ok": True}, "log": log_output},
    )
    monkeypatch.setattr(lsvc, "_emit_lambda_metrics", lambda *args, **kwargs: None)
    return asyncio.run(lsvc._invoke(name, {}, headers))


def test_lambda_invoke_log_result_requires_tail(monkeypatch):
    import base64

    _, default_headers, _ = _invoke_with_log_output(monkeypatch, {}, "function output")
    _, tail_headers, _ = _invoke_with_log_output(
        monkeypatch,
        {"X-Amz-Log-Type": "Tail"},
        "function output",
    )

    assert "X-Amz-Log-Result" not in default_headers
    assert base64.b64decode(tail_headers["X-Amz-Log-Result"]) == b"function output"


def test_lambda_invoke_log_result_is_limited_to_last_4kb(monkeypatch):
    import base64

    _, headers, _ = _invoke_with_log_output(
        monkeypatch,
        {"x-amz-log-type": "tail"},
        "discarded" + "x" * 4096,
    )

    assert base64.b64decode(headers["X-Amz-Log-Result"]) == b"x" * 4096


def test_lambda_invoke_stderr_captured_in_log_result(lam):
    """Direct Lambda.Invoke captures print() output in X-Amz-Log-Result header."""
    import base64

    fname = f"lam-log-capture-{_uuid_mod.uuid4().hex[:8]}"
    marker_1 = f"LINE1-{_uuid_mod.uuid4().hex[:8]}"
    marker_2 = f"LINE2-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        f"    print('{marker_1}')\n"
        f"    print('{marker_2}')\n"
        "    return {'statusCode': 200, 'body': 'ok'}\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        resp = lam.invoke(
            FunctionName=fname,
            Payload=json.dumps({}),
            LogType="Tail",
        )
        assert resp["StatusCode"] == 200

        log_result = resp.get("LogResult", "")
        assert log_result, "X-Amz-Log-Result header should be non-empty"
        decoded = base64.b64decode(log_result).decode("utf-8")
        assert marker_1 in decoded, f"Expected '{marker_1}' in log output: {decoded}"
        assert marker_2 in decoded, f"Expected '{marker_2}' in log output: {decoded}"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_invoke_emits_cloudwatch_logs(lam, logs):
    """Direct Lambda.Invoke emits START/body/END/REPORT to CloudWatch Logs."""
    fname = f"lam-cwl-direct-{_uuid_mod.uuid4().hex[:8]}"
    marker = f"CWL-MARKER-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        f"    print('{marker}')\n"
        "    return {'statusCode': 200, 'body': 'ok'}\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
        assert resp["StatusCode"] == 200

        log_group = f"/aws/lambda/{fname}"
        streams = logs.describe_log_streams(logGroupName=log_group)["logStreams"]
        assert len(streams) >= 1

        all_messages = []
        for stream in streams:
            events = logs.get_log_events(
                logGroupName=log_group,
                logStreamName=stream["logStreamName"],
            )["events"]
            all_messages.extend(e["message"] for e in events)

        assert any(marker in msg for msg in all_messages), (
            f"Marker '{marker}' not found in CW Logs: {all_messages}"
        )
        assert any(msg.startswith("START RequestId:") for msg in all_messages)
        assert any(msg.startswith("END RequestId:") for msg in all_messages)
        assert any(msg.startswith("REPORT RequestId:") for msg in all_messages)
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_invoke_stderr_captured_in_log_result_nodejs(lam):
    """Node.js Lambda console.log output is captured in X-Amz-Log-Result header."""
    import base64

    fname = f"lam-log-capture-js-{_uuid_mod.uuid4().hex[:8]}"
    marker_1 = f"JSLINE1-{_uuid_mod.uuid4().hex[:8]}"
    marker_2 = f"JSLINE2-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "exports.handler = async (event) => {\n"
        f"  console.log('{marker_1}');\n"
        f"  console.log('{marker_2}');\n"
        "  return { statusCode: 200, body: 'ok' };\n"
        "};\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(code)},
    )

    try:
        resp = lam.invoke(
            FunctionName=fname,
            Payload=json.dumps({}),
            LogType="Tail",
        )
        assert resp["StatusCode"] == 200

        log_result = resp.get("LogResult", "")
        assert log_result, "X-Amz-Log-Result header should be non-empty"
        decoded = base64.b64decode(log_result).decode("utf-8")
        assert marker_1 in decoded, f"Expected '{marker_1}' in log output: {decoded}"
        assert marker_2 in decoded, f"Expected '{marker_2}' in log output: {decoded}"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_invoke_emits_cloudwatch_logs_nodejs(lam, logs):
    """Node.js Lambda console.log emits to CloudWatch Logs on direct invoke."""
    fname = f"lam-cwl-direct-js-{_uuid_mod.uuid4().hex[:8]}"
    marker = f"JSCWL-MARKER-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "exports.handler = async (event) => {\n"
        f"  console.log('{marker}');\n"
        "  return { statusCode: 200, body: 'ok' };\n"
        "};\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(code)},
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
        assert resp["StatusCode"] == 200

        log_group = f"/aws/lambda/{fname}"
        streams = logs.describe_log_streams(logGroupName=log_group)["logStreams"]
        assert len(streams) >= 1

        all_messages = []
        for stream in streams:
            events = logs.get_log_events(
                logGroupName=log_group,
                logStreamName=stream["logStreamName"],
            )["events"]
            all_messages.extend(e["message"] for e in events)

        assert any(marker in msg for msg in all_messages), (
            f"Marker '{marker}' not found in CW Logs: {all_messages}"
        )
        assert any(msg.startswith("START RequestId:") for msg in all_messages)
        assert any(msg.startswith("END RequestId:") for msg in all_messages)
        assert any(msg.startswith("REPORT RequestId:") for msg in all_messages)
    finally:
        lam.delete_function(FunctionName=fname)


# ──────────────────── host.docker.internal → host-gateway ────────────────────


def _spawn_capture_run_kwargs(monkeypatch, *, endpoint, docker_flags="", config_overrides=None):
    """Spawn one Lambda container against fakes and return the docker kwargs.

    Captures both entry points: the DinD path uses ``containers.create`` (code
    is docker-cp'd rather than bind-mounted) and everything else uses
    ``containers.run``, and which one a runner takes is not this test's point.
    """
    monkeypatch.setattr(lsvc, "LAMBDA_DOCKER_FLAGS", docker_flags)
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint)

    captured = {}
    fake_container = _mk_container()
    fake_container.ports = {"8080/tcp": [{"HostPort": "9999"}]}

    def _capture(**kwargs):
        captured.update(kwargs)
        return fake_container

    fake_client = MagicMock()
    fake_client.containers.run = _capture
    fake_client.containers.create = _capture
    fake_client.images.get = MagicMock()
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: fake_client)

    config = {
        "FunctionName": "test-hg-fn", "Runtime": "python3.12",
        "Handler": "index.handler", "PackageType": "Zip", "Timeout": 3,
        "MemorySize": 128,
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:test-hg-fn",
    }
    config.update(config_overrides or {})
    container, tmpdir = lsvc._spawn_lambda_container(config, _make_zip("def handler(e, c): pass"))
    lsvc._kill_pool_entry({"container": container, "tmpdir": tmpdir})
    return captured


@pytest.mark.parametrize("network", ["", "example-net"])
def test_lambda_container_publishes_its_runtime_port_on_loopback_only(monkeypatch, network):
    """With DOCKER_NETWORK the runtime is reached on that network and no port is published (#2365)."""
    monkeypatch.setattr(lsvc, "LAMBDA_DOCKER_NETWORK", network)
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: False)
    captured = _spawn_capture_run_kwargs(monkeypatch, endpoint="http://localhost:4566")
    if network:
        assert captured["network"] == network
        assert "ports" not in captured
    else:
        assert captured["ports"] == {"8080/tcp": ("127.0.0.1", None)}


@pytest.mark.parametrize("timeout", [3, 301, 900])
@pytest.mark.parametrize("package_type", ["Zip", "Image"])
@pytest.mark.parametrize("in_container", [False, True])
def test_lambda_container_passes_configured_timeout_to_rie(monkeypatch, timeout, package_type, in_container):
    """RIE reads AWS_LAMBDA_FUNCTION_TIMEOUT, otherwise it defaults to 300s (#1844)."""
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: in_container)
    captured = _spawn_capture_run_kwargs(
        monkeypatch, endpoint="http://localhost:4566",
        config_overrides={
            "Timeout": timeout,
            "PackageType": package_type,
            "ImageUri": "public.ecr.aws/lambda/python:3.12",
            "Environment": {"Variables": {
                "AWS_LAMBDA_FUNCTION_TIMEOUT": "1",
                "_LAMBDA_TIMEOUT": "1",
            }},
        },
    )
    assert captured["environment"]["AWS_LAMBDA_FUNCTION_TIMEOUT"] == str(timeout)
    assert captured["environment"]["_LAMBDA_TIMEOUT"] == str(timeout)


@pytest.mark.parametrize("package_type", ["Zip", "Image"])
@pytest.mark.parametrize("old_timeout,new_timeout", [(3, 10), (10, 3)])
def test_lambda_timeout_update_evicts_warm_container(monkeypatch, package_type, old_timeout, new_timeout):
    """A warm RIE container must not keep its previous invocation deadline."""
    name = f"lam-timeout-update-{_uuid_mod.uuid4().hex[:8]}"
    config = {
        "FunctionName": name, "Timeout": old_timeout, "PackageType": package_type,
        "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{name}",
        "ImageUri": "public.ecr.aws/lambda/python:3.12",
    }
    monkeypatch.setattr(lsvc, "_functions", {name: {"config": config}})
    monkeypatch.setattr(lsvc, "invalidate_worker", Mock())
    monkeypatch.setattr(lsvc, "_schedule_state_transition", Mock())
    key = lsvc._warm_pool_key(name, config)
    container = _mk_container()
    entry = lsvc._pool_register(key, container, None)
    lsvc._pool_release(entry)

    response = lsvc._update_config(name, {"Timeout": new_timeout})

    assert response[0] == 200
    assert config["Timeout"] == new_timeout
    acquired, reason = lsvc._pool_acquire(key, max_concurrency=None)
    assert acquired is None
    assert reason == "spawn"
    container.stop.assert_called_once()
    container.remove.assert_called_once()


@pytest.mark.parametrize("use_ssl, scheme", [("1", "https"), ("", "http")])
def test_lambda_container_default_endpoint_follows_gateway_scheme(monkeypatch, use_ssl, scheme):
    """With no endpoint configured, a Docker Lambda is pointed at the gateway with the scheme it serves."""
    monkeypatch.setenv("USE_SSL", use_ssl)
    monkeypatch.setenv("GATEWAY_PORT", "4566")
    captured = _spawn_capture_run_kwargs(monkeypatch, endpoint="")

    assert captured["environment"]["AWS_ENDPOINT_URL"] == f"{scheme}://host.docker.internal:4566"


def test_lambda_container_maps_host_docker_internal_to_host_gateway(monkeypatch):
    """A container pointed at host.docker.internal gets the name mapped.

    AWS_ENDPOINT_URL is rewritten from localhost to host.docker.internal for
    the container, but that name only resolves out of the box on Docker
    Desktop. On a native Linux engine it is undefined unless mapped to the
    magic `host-gateway` address, so a handler's callback dies on DNS.
    """
    captured = _spawn_capture_run_kwargs(
        monkeypatch, endpoint="http://localhost:4566"
    )

    assert captured["environment"]["AWS_ENDPOINT_URL"] == (
        "http://host.docker.internal:4566"
    )
    assert captured["extra_hosts"] == {"host.docker.internal": "host-gateway",
                                       "s3.us-east-1.host.docker.internal": "host-gateway"}


def test_lambda_container_host_gateway_yields_to_an_explicit_add_host(monkeypatch):
    """An explicit --add-host for the same name still wins."""
    captured = _spawn_capture_run_kwargs(
        monkeypatch,
        endpoint="http://localhost:4566",
        docker_flags="--add-host host.docker.internal:10.5.0.1",
    )

    assert captured["extra_hosts"] == {"host.docker.internal": "10.5.0.1",
                                       "s3.us-east-1.host.docker.internal": "10.5.0.1"}


def test_lambda_container_without_host_docker_internal_gets_no_mapping(monkeypatch):
    """An endpoint that names something else is left alone.

    A Docker-network deployment points AWS_ENDPOINT_URL at a container name,
    which resolves on the network's own DNS; mapping host.docker.internal
    there would be noise at best.
    """
    captured = _spawn_capture_run_kwargs(
        monkeypatch, endpoint="http://ministack:4566"
    )

    assert "extra_hosts" not in captured


# ──────────────────── LAMBDA_DOCKER_FLAGS ────────────────────

def test_lambda_docker_flags_applied_to_run_kwargs(monkeypatch):
    """LAMBDA_DOCKER_FLAGS env/volume/dns/network/cap/memory flags end up in containers.run() kwargs."""
    monkeypatch.setattr(lsvc, "LAMBDA_DOCKER_FLAGS", (
        '-v /host/ca:/opt/ca:ro -e SSL_CERT_FILE=/opt/ca/ca.crt -e NODE_EXTRA_CA_CERTS=/opt/ca/ca.crt '
        '--dns 172.30.0.2 --network=my-net --memory 512m --shm-size=256m '
        '--cap-add SYS_PTRACE --add-host myhost:10.0.0.1 --tmpfs /run:size=100m '
        '--privileged --read-only --unknown-flag ignored'
    ))
    monkeypatch.setattr(lsvc, "_docker_available", True)
    captured = {}
    fake_container = _mk_container()
    fake_container.ports = {"8080/tcp": [{"HostPort": "9999"}]}

    def _fake_run(**kwargs):
        captured.update(kwargs)
        return fake_container

    fake_client = MagicMock()
    fake_client.containers.run = _fake_run
    # A runner that is itself containerised takes the docker-cp path, which
    # calls containers.create; the flags land in the same kwargs either way.
    fake_client.containers.create = _fake_run
    fake_client.images.get = MagicMock()
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: fake_client)

    code = b""
    import io
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", "def handler(e,c): pass")
    code = buf.getvalue()

    lsvc._spawn_lambda_container(
        {"FunctionName": "test-fn", "Runtime": "python3.12", "Handler": "index.handler",
         "PackageType": "Zip", "Timeout": 3, "MemorySize": 128,
         "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:test-fn",
         "Environment": {"Variables": {
             "AWS_REGION": "us-west-2",
             "AWS_DEFAULT_REGION": "us-west-2",
             "AWS_ACCESS_KEY_ID": "999999999999",
             "MY_VAR": "kept",
         }}},
        code,
    )

    assert captured["environment"]["AWS_REGION"] == "us-east-1"
    assert captured["environment"]["AWS_DEFAULT_REGION"] == "us-east-1"
    assert captured["environment"]["AWS_ACCESS_KEY_ID"] == "000000000000"
    assert captured["environment"]["MY_VAR"] == "kept"
    assert captured["environment"]["SSL_CERT_FILE"] == "/opt/ca/ca.crt"
    assert captured["environment"]["NODE_EXTRA_CA_CERTS"] == "/opt/ca/ca.crt"
    ca_mount = [m for m in captured["mounts"] if m["Target"] == "/opt/ca"]
    assert len(ca_mount) == 1
    assert ca_mount[0]["Source"] == "/host/ca"
    assert ca_mount[0]["ReadOnly"] is True
    assert captured["dns"] == ["172.30.0.2"]
    assert captured["network"] == "my-net"
    assert captured["mem_limit"] == "512m"
    assert captured["shm_size"] == "256m"
    assert captured["cap_add"] == ["SYS_PTRACE"]
    # The host-gateway mapping is merged in alongside an explicit --add-host.
    assert captured["extra_hosts"] == {
        "myhost": "10.0.0.1", "host.docker.internal": "host-gateway",
        "s3.us-east-1.host.docker.internal": "host-gateway",
    }
    assert captured["tmpfs"] == {"/run": "size=100m"}
    assert captured["privileged"] is True
    assert captured["read_only"] is True
    assert "unknown_flag" not in captured


def test_lambda_filesystem_configs_s3_mount_round_trip(lam):
    """FileSystemConfigs accept-and-echo: AWS added S3-bucket ARN support
    in 2026-04 alongside the original EFS access-point ARNs. The emulator
    doesn't mount anything; it just round-trips the config so SDK/CFN reads
    see what was set."""
    fn = f"fs-mount-{int(time.time()*1000)}"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LAMBDA_CODE)},
        FileSystemConfigs=[{
            "Arn": "arn:aws:s3:::my-bucket",
            "LocalMountPath": "/mnt/data",
        }],
    )
    cfg = lam.get_function_configuration(FunctionName=fn)
    assert cfg["FileSystemConfigs"] == [{"Arn": "arn:aws:s3:::my-bucket",
                                          "LocalMountPath": "/mnt/data"}]
    lam.delete_function(FunctionName=fn)


# ============================================================================
# Lambda Account Context tests — Non-Default Account AWS_ACCESS_KEY_ID.
# Originally in tests/test_lambda_account_context.py — merged here for
# one-file-per-service.
#
# Validates that Lambda functions deployed under non-default accounts receive
# AWS_ACCESS_KEY_ID set to the owning account's 12-digit ID (derived from
# the function ARN), NOT the host process's AWS_ACCESS_KEY_ID.
# ============================================================================

_ACCOUNT_CONTEXT_ENDPOINT = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
_ACCOUNT_CONTEXT_REGION = "us-east-1"


def _account_context_client(service, access_key="test"):
    """Create a boto3 client with a specific access key for account context tests."""
    return boto3.client(
        service,
        endpoint_url=_ACCOUNT_CONTEXT_ENDPOINT,
        aws_access_key_id=access_key,
        aws_secret_access_key="test",
        region_name=_ACCOUNT_CONTEXT_REGION,
        config=Config(region_name=_ACCOUNT_CONTEXT_REGION, retries={"max_attempts": 0}),
    )


# Lambda code that returns env vars for account context verification
_STS_CALLER_CODE = """\
import json
import os
import urllib.request

def handler(event, context):
    # Call STS GetCallerIdentity via the ministack endpoint
    endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "unknown")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "test")
    region = os.environ.get("AWS_REGION", "us-east-1")

    # Return the raw env vars so the test can verify them
    return {
        "aws_access_key_id": access_key,
        "aws_region": region,
        "function_arn": os.environ.get("_LAMBDA_FUNCTION_ARN", ""),
    }
"""


# ---------------------------------------------------------------------------
# Bug Condition Tests: Non-default account should get ARN-derived account ID
# ---------------------------------------------------------------------------


def test_account_context_non_default_gets_arn_account_id():
    """Deploy a function under account 000000000001, invoke it, and verify
    AWS_ACCESS_KEY_ID is set to '000000000001' (not the host's key)."""
    lam = _account_context_client("lambda", access_key="000000000001")

    func_name = "account-context-test-nondefault"
    try:
        lam.create_function(
            FunctionName=func_name,
            Runtime="python3.12",
            Role="arn:aws:iam::000000000001:role/lambda-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_STS_CALLER_CODE)},
        )

        resp = lam.invoke(FunctionName=func_name, Payload=json.dumps({}))
        payload = json.loads(resp["Payload"].read())

        assert payload["aws_access_key_id"] == "000000000001", (
            f"Expected AWS_ACCESS_KEY_ID='000000000001' (from ARN), "
            f"got '{payload['aws_access_key_id']}'"
        )
    finally:
        try:
            lam.delete_function(FunctionName=func_name)
        except Exception:
            pass


def test_account_context_another_non_default_account():
    """Deploy under a different non-default account (123456789012) to confirm
    the fix works for arbitrary 12-digit account IDs."""
    lam = _account_context_client("lambda", access_key="123456789012")

    func_name = "account-context-test-123"
    try:
        lam.create_function(
            FunctionName=func_name,
            Runtime="python3.12",
            Role="arn:aws:iam::123456789012:role/lambda-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_STS_CALLER_CODE)},
        )

        resp = lam.invoke(FunctionName=func_name, Payload=json.dumps({}))
        payload = json.loads(resp["Payload"].read())

        assert payload["aws_access_key_id"] == "123456789012", (
            f"Expected AWS_ACCESS_KEY_ID='123456789012' (from ARN), "
            f"got '{payload['aws_access_key_id']}'"
        )
    finally:
        try:
            lam.delete_function(FunctionName=func_name)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Preservation Tests: Default account works and reserved AWS env stays scoped.
# ---------------------------------------------------------------------------


def test_account_context_default_account_still_works():
    """Deploy a function under the default account (000000000000) and verify
    AWS_ACCESS_KEY_ID is '000000000000' (derived from the ARN)."""
    lam = _account_context_client("lambda", access_key="000000000000")

    func_name = "account-context-test-default"
    try:
        lam.create_function(
            FunctionName=func_name,
            Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/lambda-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_STS_CALLER_CODE)},
        )

        resp = lam.invoke(FunctionName=func_name, Payload=json.dumps({}))
        payload = json.loads(resp["Payload"].read())

        assert payload["aws_access_key_id"] == "000000000000", (
            f"Expected AWS_ACCESS_KEY_ID='000000000000' for default account, "
            f"got '{payload['aws_access_key_id']}'"
        )
    finally:
        try:
            lam.delete_function(FunctionName=func_name)
        except Exception:
            pass


def test_account_context_explicit_reserved_env_override_does_not_cross_scope():
    """Deploy a function with an explicit AWS_ACCESS_KEY_ID in Environment.Variables.
    Lambda's reserved AWS env values should still come from the function ARN."""
    lam = _account_context_client("lambda", access_key="000000000001")

    func_name = "account-context-test-override"
    try:
        lam.create_function(
            FunctionName=func_name,
            Runtime="python3.12",
            Role="arn:aws:iam::000000000001:role/lambda-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_STS_CALLER_CODE)},
            Environment={
                "Variables": {
                    "AWS_ACCESS_KEY_ID": "999999999999",
                    "AWS_REGION": "us-west-2",
                }
            },
        )

        resp = lam.invoke(FunctionName=func_name, Payload=json.dumps({}))
        payload = json.loads(resp["Payload"].read())

        assert payload["aws_access_key_id"] == "000000000001", (
            f"Expected AWS_ACCESS_KEY_ID='000000000001' (from ARN), "
            f"got '{payload['aws_access_key_id']}'"
        )
        assert payload["aws_region"] == _ACCOUNT_CONTEXT_REGION, (
            f"Expected AWS_REGION='{_ACCOUNT_CONTEXT_REGION}' (from ARN), "
            f"got '{payload['aws_region']}'"
        )
    finally:
        try:
            lam.delete_function(FunctionName=func_name)
        except Exception:
            pass


def test_account_context_other_env_vars_unchanged():
    """Verify that AWS_REGION and _LAMBDA_FUNCTION_ARN are still set correctly
    regardless of the account context fix."""
    lam = _account_context_client("lambda", access_key="000000000001")

    func_name = "account-context-test-other-env"
    try:
        lam.create_function(
            FunctionName=func_name,
            Runtime="python3.12",
            Role="arn:aws:iam::000000000001:role/lambda-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip(_STS_CALLER_CODE)},
        )

        resp = lam.invoke(FunctionName=func_name, Payload=json.dumps({}))
        payload = json.loads(resp["Payload"].read())

        assert payload["aws_region"] == _ACCOUNT_CONTEXT_REGION, (
            f"Expected AWS_REGION='{_ACCOUNT_CONTEXT_REGION}', got '{payload['aws_region']}'"
        )
        assert "000000000001" in payload["function_arn"], (
            f"Expected account '000000000001' in function ARN, "
            f"got '{payload['function_arn']}'"
        )
        assert func_name in payload["function_arn"], (
            f"Expected function name in ARN, got '{payload['function_arn']}'"
        )
    finally:
        try:
            lam.delete_function(FunctionName=func_name)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Unit Tests: _account_from_arn helper
# ---------------------------------------------------------------------------


def test_account_from_arn_valid_arn_extracts_account():
    """Valid ARN returns the 12-digit account ID."""
    from ministack.services.lambda_svc import _account_from_arn

    result = _account_from_arn("arn:aws:lambda:us-east-1:123456789012:function:myFunc")
    assert result == "123456789012"


def test_account_from_arn_various_valid_accounts():
    """Various valid 12-digit account IDs are extracted correctly."""
    from ministack.services.lambda_svc import _account_from_arn

    assert _account_from_arn("arn:aws:lambda:us-east-1:000000000000:function:f") == "000000000000"
    assert _account_from_arn("arn:aws:lambda:eu-west-1:000000000001:function:f") == "000000000001"
    assert _account_from_arn("arn:aws:lambda:ap-southeast-1:999999999999:function:f") == "999999999999"


def test_account_from_arn_empty_string_falls_back():
    """Empty string falls back to host env var."""
    from ministack.services.lambda_svc import _account_from_arn

    with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "fallback_key"}):
        result = _account_from_arn("")
        assert result == "fallback_key"


def test_account_from_arn_too_few_segments_falls_back():
    """ARN with too few segments falls back to host env var."""
    from ministack.services.lambda_svc import _account_from_arn

    with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "fallback_key"}):
        result = _account_from_arn("arn:aws:lambda")
        assert result == "fallback_key"


def test_account_from_arn_non_numeric_falls_back():
    """ARN with non-numeric account segment falls back to host env var."""
    from ministack.services.lambda_svc import _account_from_arn

    with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "fallback_key"}):
        result = _account_from_arn("arn:aws:lambda:us-east-1:not-a-number:function:f")
        assert result == "fallback_key"


def test_account_from_arn_none_input_falls_back():
    """None input falls back to host env var without crashing."""
    from ministack.services.lambda_svc import _account_from_arn

    with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "fallback_key"}):
        result = _account_from_arn(None)
        assert result == "fallback_key"


def test_account_from_arn_no_env_var_falls_back_to_test():
    """When AWS_ACCESS_KEY_ID is not set, falls back to 'test'."""
    from ministack.services.lambda_svc import _account_from_arn

    with patch.dict(os.environ, {}, clear=True):
        result = _account_from_arn("")
        assert result == "test"


def test_account_from_arn_lambda_runtime_helper_matches():
    """The lambda_runtime.py local helper produces the same results."""
    from ministack.core.lambda_runtime import _account_from_arn as runtime_helper

    assert runtime_helper("arn:aws:lambda:us-east-1:123456789012:function:f") == "123456789012"
    assert runtime_helper("arn:aws:lambda:us-east-1:000000000001:function:f") == "000000000001"

    with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "fallback_key"}):
        assert runtime_helper("") == "fallback_key"
        assert runtime_helper(None) == "fallback_key"
        assert runtime_helper("arn:aws:lambda") == "fallback_key"


def _run_nodejs_worker(handler_js, event_payload=None, env_extra=None):
    """Spin up a Node.js Lambda worker with the given handler, return invoke result."""
    import io
    import json
    import os
    import shutil
    import subprocess
    import tempfile
    import zipfile

    from ministack.core.lambda_runtime import _NODEJS_WORKER_SCRIPT

    node = shutil.which("node")
    if not node:
        pytest.skip("node not found on PATH")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.js", handler_js)
    code_zip = buf.getvalue()

    tmpdir = tempfile.mkdtemp(prefix="test-node-worker-")
    try:
        worker_path = os.path.join(tmpdir, "_worker.js")
        with open(worker_path, "w") as f:
            f.write(_NODEJS_WORKER_SCRIPT)

        code_dir = os.path.join(tmpdir, "code")
        os.makedirs(code_dir)
        zip_path = os.path.join(tmpdir, "code.zip")
        with open(zip_path, "wb") as f:
            f.write(code_zip)
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(code_dir)

        from ministack.core.lambda_runtime import RESPONSE_FD_ENV

        resp_r, resp_w = os.pipe()
        env = {**os.environ, "AWS_ENDPOINT_URL": _endpoint, RESPONSE_FD_ENV: str(resp_w)}
        if env_extra:
            env.update(env_extra)

        proc = subprocess.Popen(
            [node, worker_path],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            pass_fds=(resp_w,),
            text=True,
            bufsize=1,
            env=env,
        )
        os.close(resp_w)
        replies = open(resp_r, encoding="utf-8")

        init = json.dumps({
            "code_dir": code_dir,
            "module": "index",
            "handler": "handler",
            "env": {},
            "function_name": "test-worker",
            "memory": 128,
            "arn": "arn:aws:lambda:us-east-1:000000000000:function:test-worker",
        })
        proc.stdin.write(init + "\n")
        proc.stdin.flush()

        init_resp = json.loads(replies.readline())
        assert init_resp.get("status") == "ready", (
            f"Worker init failed: {init_resp}; stderr: {proc.stderr.read(2048)}"
        )

        event = json.dumps({"event": event_payload or {}, "ctx": {"request_id": "test-req-1"}})
        proc.stdin.write(event + "\n")
        proc.stdin.flush()

        invoke_resp = json.loads(replies.readline())
        proc.terminate()
        replies.close()
        return invoke_resp
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_nodejs_worker_fd_write_sync_succeeds():
    """fs.writeSync(1) must not break the worker protocol (issue #1093)."""
    handler_js = """\
exports.handler = async () => {
  require('fs').writeSync(1, 'hi\\n');
  return { ok: true };
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", result
    assert result["result"] == {"ok": True}


def test_nodejs_worker_fs_write_async_succeeds():
    """fs.write(1, ...) must be redirected like fs.writeSync."""
    handler_js = """\
const fs = require('fs');
exports.handler = async () => {
  await new Promise((resolve, reject) => {
    fs.write(1, 'async\\n', (err) => (err ? reject(err) : resolve()));
  });
  return { async: true };
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", result
    assert result["result"] == {"async": True}


def test_nodejs_worker_fd_write_stdout_fd_succeeds():
    """Writes via process.stdout.fd must be treated as stdout."""
    handler_js = """\
exports.handler = async () => {
  require('fs').writeSync(process.stdout.fd, 'via-fd\\n');
  return { viaFd: true };
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", result
    assert result["result"] == {"viaFd": True}


def test_nodejs_worker_fd_write_many_lines_succeeds():
    """Many fd-1 writes in one invocation must not break the worker."""
    handler_js = """\
exports.handler = async () => {
  const fs = require('fs');
  for (let i = 0; i < 20; i++) fs.writeSync(1, `line-${i}\\n`);
  return { lines: 20 };
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", result
    assert result["result"] == {"lines": 20}


def test_nodejs_worker_json_log_with_status_field_succeeds():
    """JSON logs with an unrelated status field must not break invoke."""
    handler_js = """\
exports.handler = async () => {
  const entry = JSON.stringify({ status: 200, message: 'logged' });
  require('fs').writeSync(1, entry + '\\n');
  return { ok: true };
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", result
    assert result["result"] == {"ok": True}


def test_nodejs_worker_fd_write_then_handler_error():
    """Logging to fd 1 must not mask a real handler failure."""
    handler_js = """\
exports.handler = async () => {
  require('fs').writeSync(1, 'before-throw\\n');
  throw new Error('on purpose');
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "error", result
    assert "on purpose" in result.get("error", "")


def test_nodejs_worker_aws_sdk_v3_stub_resolves():
    """Lambda, OpenSearch, SFN, and SSM SDK v3 packages resolve.

    Real AWS Lambda (Node.js 18+) ships these built-in. Ministack injects
    stubs: Lambda uses a dedicated REST stub; sfn/ssm use the generic JSON-RPC
    stub backed by Ministack's own service implementations.
    """
    handler_js = """\
const { Lambda, LambdaClient, InvokeCommand, ListTagsCommand, waitUntilFunctionActiveV2 } = require("@aws-sdk/client-lambda");
const { OpenSearch, OpenSearchClient, UpdateDomainConfigCommand } = require("@aws-sdk/client-opensearch");
const { SFN, SFNClient } = require("@aws-sdk/client-sfn");
const { SSM, SSMClient, PutParameterCommand, GetParameterCommand } = require("@aws-sdk/client-ssm");
exports.handler = async (_event, _ctx) => ({
  hasLambda: typeof Lambda === "function",
  hasLambdaClient: typeof LambdaClient === "function",
  hasInvokeCommand: typeof InvokeCommand === "function",
  hasListTagsCommand: typeof ListTagsCommand === "function",
  hasLambdaSend: typeof new Lambda().send === "function",
  hasWaiter: typeof waitUntilFunctionActiveV2 === "function",
  hasOpenSearch: typeof OpenSearch === "function",
  hasOpenSearchClient: typeof OpenSearchClient === "function",
  hasUpdateDomainConfigCommand: typeof UpdateDomainConfigCommand === "function",
  hasSFN: typeof SFN === "function",
  hasSFNClient: typeof SFNClient === "function",
  hasSSM: typeof SSM === "function",
  hasSSMClient: typeof SSMClient === "function",
  hasPutParameterCommand: typeof PutParameterCommand === "function",
  hasGetParameterCommand: typeof GetParameterCommand === "function",
});
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", f"Invocation failed: {result}"
    r = result["result"]
    assert r["hasLambda"] is True
    assert r["hasLambdaClient"] is True
    assert r["hasInvokeCommand"] is True
    assert r["hasListTagsCommand"] is True
    assert r["hasLambdaSend"] is True
    assert r["hasWaiter"] is True
    assert r["hasOpenSearch"] is True
    assert r["hasOpenSearchClient"] is True
    assert r["hasUpdateDomainConfigCommand"] is True
    assert r["hasSFN"] is True
    assert r["hasSFNClient"] is True
    assert r["hasSSM"] is True
    assert r["hasSSMClient"] is True
    assert r["hasPutParameterCommand"] is True
    assert r["hasGetParameterCommand"] is True


def test_nodejs_worker_lambda_send_list_tags_command(lam):
    """Lambda.send(new ListTagsCommand(...)) round-trips real tags.

    This is the call shape Amplify's AmplifyTableManager custom resource uses
    (new Lambda(), then .send(new ListTagsCommand({ Resource: arn }))), which
    needs both the ListTagsCommand class and Lambda.send to exist.
    """
    name = f"lambda-list-tags-send-{_uuid_mod.uuid4().hex[:8]}"
    created = lam.create_function(
        FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _region_marker_code("one")},
    )
    arn = created["FunctionArn"]
    try:
        lam.tag_resource(Resource=arn, Tags={"env": "test", "team": "backend"})

        handler_js = """\
const { Lambda, ListTagsCommand } = require("@aws-sdk/client-lambda");
exports.handler = async (event) => {
  const client = new Lambda();
  const command = new ListTagsCommand({ Resource: event.arn });
  const resp = await client.send(command);
  return { tags: resp.Tags };
};
"""
        result = _run_nodejs_worker(handler_js, event_payload={"arn": arn})
        assert result.get("status") == "ok", f"Invocation failed: {result}"
        assert result["result"]["tags"]["env"] == "test"
        assert result["result"]["tags"]["team"] == "backend"
    finally:
        lam.delete_function(FunctionName=name)


def test_nodejs_worker_opensearch_sdk_v3_stub_uses_rest_json():
    """The OpenSearch shim serializes UpdateDomainConfig like the real SDK."""
    handler_js = """\
const http = require("http");

exports.handler = async () => {
  let received;
  const srv = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => body += chunk);
    req.on("end", () => {
      received = {
        method: req.method,
        path: req.url,
        host: req.headers.host,
        body: JSON.parse(body),
      };
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({
        DomainConfig: {
          AccessPolicies: {
            Options: body && JSON.parse(body).AccessPolicies,
            Status: { State: "Active", UpdateVersion: 2 },
          },
        },
      }));
    });
  });
  await new Promise((resolve) => srv.listen(0, "127.0.0.1", resolve));
  process.env.AWS_ENDPOINT_URL = "http://localhost:" + srv.address().port;

  const {
    OpenSearchClient,
    UpdateDomainConfigCommand,
  } = require("@aws-sdk/client-opensearch");
  const client = new OpenSearchClient({ apiVersion: "2021-01-01", region: "eu-west-2" });
  const result = await client.send(new UpdateDomainConfigCommand({
    DomainName: "domain with spaces",
    AccessPolicies: "policy-json",
  }));
  const config = {
    apiVersion: client.config.apiVersion,
    region: await client.config.region(),
  };
  await new Promise((resolve) => srv.close(resolve));
  return { received, result, config };
};
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", result
    received = result["result"]["received"]
    assert received["method"] == "POST"
    assert received["path"] == "/2021-01-01/opensearch/domain/domain%20with%20spaces/config"
    assert received["host"].startswith("localhost:")
    assert received["body"] == {"AccessPolicies": "policy-json"}
    access_policies = result["result"]["result"]["DomainConfig"]["AccessPolicies"]
    assert access_policies["Options"] == "policy-json"
    assert access_policies["Status"]["State"] == "Active"
    assert result["result"]["config"] == {
        "apiVersion": "2021-01-01",
        "region": "eu-west-2",
    }


def test_nodejs_worker_json_rpc_error_has_name():
    """Service errors from the JSON-RPC stub expose err.name (not just err.code).

    AWS SDK v3 handlers typically catch errors by name, e.g.:
      if (e.name !== 'ParameterNotFound') throw e;
    The stub must set both .name and .code so that pattern works.
    """
    handler_js = """\
const http = require("http");
// Spin up a tiny server that returns a ParameterNotFound error body.
const srv = http.createServer((req, res) => {
  res.writeHead(400, { "Content-Type": "application/x-amz-json-1.1" });
  res.end(JSON.stringify({ __type: "ParameterNotFound", Message: "param not found" }));
});
srv.listen(0, "127.0.0.1", () => {
  const port = srv.address().port;
  process.env.AWS_ENDPOINT_URL = "http://127.0.0.1:" + port;
  const { SSMClient, GetParameterCommand } = require("@aws-sdk/client-ssm");
  const client = new SSMClient({});
  client.send(new GetParameterCommand({ Name: "/does/not/exist" }))
    .catch((e) => {
      srv.close();
      exports._result = { name: e.name, code: e.code };
    });
});
exports.handler = () => new Promise((res) => {
  const wait = () => exports._result ? res(exports._result) : setTimeout(wait, 10);
  wait();
});
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", f"Invocation failed: {result}"
    r = result["result"]
    assert r["name"] == "ParameterNotFound", f"err.name was {r['name']!r}, expected 'ParameterNotFound'"
    assert r["code"] == "ParameterNotFound", f"err.code was {r['code']!r}"


def test_nodejs_worker_aws_sdk_v3_stub_resolves_extended():
    """JSON-RPC service stubs resolve for all awsJson1.x services.

    sts, sns, cloudwatch are intentionally excluded: they use query/smithy-rpc-v2-cbor
    protocols, not awsJson1.x, so their real SDK packages format requests correctly
    without a stub.
    """
    handler_js = """\
const { SQSClient, SendMessageCommand } = require("@aws-sdk/client-sqs");
const { KMSClient, EncryptCommand } = require("@aws-sdk/client-kms");
const { CognitoIdentityProviderClient, AdminGetUserCommand } = require("@aws-sdk/client-cognito-identity-provider");
const { CognitoIdentityClient } = require("@aws-sdk/client-cognito-identity");
const { ECRClient, DescribeRepositoriesCommand } = require("@aws-sdk/client-ecr");
const { GlueClient, GetDatabaseCommand } = require("@aws-sdk/client-glue");
const { AthenaClient, StartQueryExecutionCommand } = require("@aws-sdk/client-athena");
const { FirehoseClient, PutRecordCommand } = require("@aws-sdk/client-firehose");
const { ACMClient, ListCertificatesCommand } = require("@aws-sdk/client-acm");
const { OrganizationsClient, ListAccountsCommand } = require("@aws-sdk/client-organizations");
const { CodeBuildClient, ListProjectsCommand } = require("@aws-sdk/client-codebuild");
const { CloudTrailClient, LookupEventsCommand } = require("@aws-sdk/client-cloudtrail");
const { ServiceDiscoveryClient, ListServicesCommand } = require("@aws-sdk/client-servicediscovery");
const { TranslateClient, StartTextTranslationJobCommand } = require("@aws-sdk/client-translate");
exports.handler = async () => ({
  sqs:   typeof SQSClient === "function" && typeof SendMessageCommand === "function",
  kms:   typeof KMSClient === "function" && typeof EncryptCommand === "function",
  cidp:  typeof CognitoIdentityProviderClient === "function" && typeof AdminGetUserCommand === "function",
  ci:    typeof CognitoIdentityClient === "function",
  ecr:   typeof ECRClient === "function" && typeof DescribeRepositoriesCommand === "function",
  glue:  typeof GlueClient === "function" && typeof GetDatabaseCommand === "function",
  ath:   typeof AthenaClient === "function" && typeof StartQueryExecutionCommand === "function",
  fh:    typeof FirehoseClient === "function" && typeof PutRecordCommand === "function",
  acm:   typeof ACMClient === "function" && typeof ListCertificatesCommand === "function",
  org:   typeof OrganizationsClient === "function" && typeof ListAccountsCommand === "function",
  cb:    typeof CodeBuildClient === "function" && typeof ListProjectsCommand === "function",
  ct:    typeof CloudTrailClient === "function" && typeof LookupEventsCommand === "function",
  sd:    typeof ServiceDiscoveryClient === "function" && typeof ListServicesCommand === "function",
  tr:    typeof TranslateClient === "function" && typeof StartTextTranslationJobCommand === "function",
});
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", f"Invocation failed: {result}"
    r = result["result"]
    for svc, ok in r.items():
        assert ok is True, f"Stub not resolved for service key: {svc!r}"


def test_nodejs_worker_translate_stub_sends_shine_target():
    """The Translate stub addresses the service by its real target prefix.

    Translate's awsJson1.1 target prefix is AWSShineFrontendService_20170701,
    which is what router.py matches on, so a handler that never bundles
    @aws-sdk/client-translate still reaches the service module.
    """
    handler_js = """\
const http = require("http");
const srv = http.createServer((req, res) => {
  const target = req.headers["x-amz-target"];
  let body = "";
  req.on("data", (c) => { body += c; });
  req.on("end", () => {
    res.writeHead(200, { "Content-Type": "application/x-amz-json-1.1" });
    res.end(JSON.stringify({ JobId: "abc", JobStatus: "SUBMITTED", _target: target, _body: body }));
  });
});
srv.listen(0, "127.0.0.1", () => {
  process.env.AWS_ENDPOINT_URL = "http://127.0.0.1:" + srv.address().port;
  const { TranslateClient, StartTextTranslationJobCommand } = require("@aws-sdk/client-translate");
  new TranslateClient({})
    .send(new StartTextTranslationJobCommand({ JobName: "job" }))
    .then((out) => { srv.close(); exports._result = out; })
    .catch((e) => { srv.close(); exports._result = { error: String(e) }; });
});
exports.handler = () => new Promise((res) => {
  const wait = () => exports._result ? res(exports._result) : setTimeout(wait, 10);
  wait();
});
"""
    result = _run_nodejs_worker(handler_js)
    assert result.get("status") == "ok", f"Invocation failed: {result}"
    r = result["result"]
    assert r.get("_target") == "AWSShineFrontendService_20170701.StartTextTranslationJob", (
        f"X-Amz-Target was {r.get('_target')!r}"
    )
    assert json.loads(r["_body"]) == {"JobName": "job"}
    assert r["JobId"] == "abc"


def test_nodejs_worker_https_localhost_downgraded_to_http():
    """https.request to localhost is downgraded to HTTP so cfn-response.js works.

    The CDK Provider Framework's cfn-response.js calls https.request
    unconditionally for the ResponseURL PUT and drops the port from the URL.
    patchAwsSdk() intercepts this and redirects to HTTP on the Ministack port.
    """
    import http.server
    import threading

    # Start a tiny HTTP server to catch the PUT
    received = {}

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            length = int(self.headers.get("Content-Length", 0))
            received["body"] = self.rfile.read(length).decode()
            received["path"] = self.path
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.handle_request, daemon=True)
    t.start()

    handler_js = f"""\
const https = require("https");
exports.handler = (event, ctx, cb) => {{
  // Simulate cfn-response.js: https.request with no port (port dropped from URL)
  const req = https.request({{
    hostname: "127.0.0.1",
    port: {port},
    path: "/test-cfn-response",
    method: "PUT",
    headers: {{"content-type": "", "content-length": 4}},
  }}, (res) => {{
    res.resume();
    cb(null, {{ statusCode: res.statusCode }});
  }});
  req.on("error", (e) => cb(e.message));
  req.write("test");
  req.end();
}};
"""
    result = _run_nodejs_worker(handler_js)
    t.join(timeout=5)
    srv.server_close()

    assert result.get("status") == "ok", f"Handler failed: {result}"
    assert received.get("path") == "/test-cfn-response", "PUT not received by HTTP server"
    assert received.get("body") == "test"


@pytest.mark.parametrize("use_ssl", [False, True], ids=["plain", "use_ssl"])
def test_nodejs_worker_https_call_forms_reach_the_gateway(tmp_path, use_ssl):
    """Every https.request/https.get form and the SDK stubs reach the gateway, over TLS when its endpoint is https."""
    import ssl
    import subprocess
    from http.server import ThreadingHTTPServer

    seen = []

    class _Handler(BaseHTTPRequestHandler):
        def _answer(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            seen.append((self.command, self.path, self.headers.get("X-Amz-Target")))
            body = b"{}"
            self.send_response(200)
            self.send_header("Content-Type", "application/x-amz-json-1.1")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_PUT = do_POST = _answer

        def log_message(self, *args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    env = {"AWS_ENDPOINT_URL": f"http://127.0.0.1:{port}"}
    if use_ssl:
        cert, key = tmp_path / "gw.crt", tmp_path / "gw.key"
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(cert),
            "-days", "1", "-subj", "/CN=gateway", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        ], check=True, capture_output=True)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(str(cert), str(key))
        # A TLS-only listener, like the gateway under USE_SSL: a plain request fails the handshake.
        srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
        env = {"AWS_ENDPOINT_URL": f"https://127.0.0.1:{port}", "NODE_EXTRA_CA_CERTS": str(cert)}
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    handler_js = f"""\
const https = require("https");
const {{ SSMClient, DescribeParametersCommand }} = require("@aws-sdk/client-ssm");
const base = "https://127.0.0.1:{port}";
const call = (start) => new Promise((resolve) => {{
  let req;
  try {{
    req = start((res) => {{ res.resume(); res.on("end", () => resolve(res.statusCode)); }});
  }} catch (e) {{
    return resolve(e.code || String(e));
  }}
  req.on("error", (e) => resolve(e.code || e.message));
  if (!req.writableEnded) req.end();
}});
exports.handler = async () => ({{
  urlOptions: await call((cb) => https.request(base + "/url-options", {{ method: "PUT" }}, cb)),
  urlObject: await call((cb) => https.request(new URL(base + "/url-object"), cb)),
  noPort: await call((cb) => https.request({{ hostname: "127.0.0.1", path: "/no-port", method: "PUT" }}, cb)),
  port443: await call((cb) => https.request({{ hostname: "127.0.0.1", port: 443, path: "/port-443",
    method: "PUT" }}, cb)),
  getUrlOptions: await call((cb) => https.get(base + "/get", {{ headers: {{ "x-probe": "1" }} }}, cb)),
  awsHost: await call((cb) => https.request({{ hostname: "ssm.us-east-1.amazonaws.com", path: "/aws-host",
    method: "POST", headers: {{ host: "ssm.us-east-1.amazonaws.com" }} }}, cb)),
  sdkStub: await new SSMClient({{}}).send(new DescribeParametersCommand({{}}))
    .then(() => 200, (e) => e.code || String(e)),
}});
"""
    try:
        result = _run_nodejs_worker(handler_js, env_extra=env)
    finally:
        srv.shutdown()
        srv.server_close()

    assert result.get("status") == "ok", f"Handler failed: {result}"
    assert set(result["result"].values()) == {200}, result["result"]
    assert sorted(seen) == sorted([
        ("PUT", "/url-options", None), ("GET", "/url-object", None), ("PUT", "/no-port", None),
        ("PUT", "/port-443", None), ("GET", "/get", None), ("POST", "/aws-host", None),
        ("POST", "/", "AmazonSSM.DescribeParameters"),
    ])


def test_nodejs_worker_aws_sdk_v3_stub_wire_roundtrip(lam, ssm):
    """End-to-end: a Node.js Lambda using @aws-sdk/client-ssm's
    PutParameterCommand actually creates a parameter on MiniStack's SSM
    service. Guards against the JSON-RPC stub silently 404'ing or routing
    to the wrong target prefix (the per-service hardcoded map can drift from
    router.py undetected by the resolution-only tests).
    """
    import shutil

    if not shutil.which("node"):
        pytest.skip("node not found on PATH")

    fname = f"sdk-roundtrip-{_uuid_mod.uuid4().hex[:8]}"
    param_name = f"/ministack-test/{_uuid_mod.uuid4().hex[:8]}"
    param_value = f"value-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "const { SSMClient, PutParameterCommand } = require('@aws-sdk/client-ssm');\n"
        "exports.handler = async (event) => {\n"
        "  const client = new SSMClient({});\n"
        "  await client.send(new PutParameterCommand({\n"
        "    Name: event.name, Value: event.value, Type: 'String', Overwrite: true,\n"
        "  }));\n"
        "  return { ok: true };\n"
        "};\n"
    )
    try:
        lam.create_function(
            FunctionName=fname,
            Runtime="nodejs20.x",
            Role="arn:aws:iam::000000000000:role/test-role",
            Handler="index.handler",
            Code={"ZipFile": _make_zip_js(code, "index.js")},
        )
        resp = lam.invoke(
            FunctionName=fname,
            Payload=json.dumps({"name": param_name, "value": param_value}).encode(),
        )
        body = resp["Payload"].read().decode()
        assert resp["StatusCode"] == 200, f"Invoke failed: {body}"
        assert "FunctionError" not in resp, f"Handler errored: {body}"
        assert json.loads(body) == {"ok": True}, f"Unexpected body: {body}"

        # The stub must have actually called SSM. Verify via boto3 — if the
        # X-Amz-Target was wrong or the body didn't reach MS, this raises
        # ParameterNotFound and the test fails.
        fetched = ssm.get_parameter(Name=param_name)["Parameter"]
        assert fetched["Value"] == param_value
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass
        try:
            ssm.delete_parameter(Name=param_name)
        except Exception:
            pass


@pytest.mark.skipif(os.environ.get("LAMBDA_EXECUTOR", "").lower() == "docker",
                    reason="the SDK stubs belong to the local Node executor")
def test_nodejs_worker_aws_sdk_v3_stub_calls_the_functions_own_account():
    """A stub call signs with the function's credentials, so it lands in the function's account."""
    from conftest import make_client

    if not shutil.which("node"):
        pytest.skip("node not found on PATH")
    account = "123456789012"
    own = {name: boto3.client(name, endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id=account,
                              aws_secret_access_key="test") for name in ("lambda", "ssm", "iam")}
    fname = f"sdk-account-{_uuid_mod.uuid4().hex[:8]}"
    param_name = f"/ministack-test/{fname}"
    code = (
        "const { SSMClient, PutParameterCommand } = require('@aws-sdk/client-ssm');\n"
        "exports.handler = async (event) => {\n"
        "  await new SSMClient({}).send(new PutParameterCommand({\n"
        "    Name: event.name, Value: 'v', Type: 'String', Overwrite: true }));\n"
        "  return { ok: true };\n"
        "};\n"
    )
    role = own["iam"].create_role(RoleName=fname, AssumeRolePolicyDocument=json.dumps({
        "Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}))["Role"]
    own["iam"].put_role_policy(RoleName=fname, PolicyName="ssm", PolicyDocument=json.dumps({
        "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "ssm:PutParameter", "Resource": "*"}]}))
    own["lambda"].create_function(FunctionName=fname, Runtime="nodejs20.x", Role=role["Arn"],
                                  Handler="index.handler", Code={"ZipFile": _make_zip_js(code, "index.js")})
    try:
        resp = own["lambda"].invoke(FunctionName=fname, Payload=json.dumps({"name": param_name}).encode())
        assert json.loads(resp["Payload"].read()) == {"ok": True}
        assert own["ssm"].get_parameter(Name=param_name)["Parameter"]["Value"] == "v"
        with pytest.raises(ClientError):
            make_client("ssm").get_parameter(Name=param_name)
    finally:
        own["lambda"].delete_function(FunctionName=fname)
        with contextlib.suppress(ClientError):
            own["ssm"].delete_parameter(Name=param_name)
        own["iam"].delete_role_policy(RoleName=fname, PolicyName="ssm")
        own["iam"].delete_role(RoleName=fname)


@pytest.mark.auth_contract
@pytest.mark.skipif(os.environ.get("LAMBDA_EXECUTOR", "").lower() == "docker",
                    reason="the SDK stubs belong to the local Node executor")
def test_nodejs_sdk_stub_calls_run_as_the_execution_role_contract(auth_enabled, lam):
    """The Node SDK stubs sign with the function's credentials, so the execution role's policy decides."""
    from conftest import make_client

    if not shutil.which("node"):
        pytest.skip("node not found on PATH")
    iam, suffix = make_client("iam"), _uuid_mod.uuid4().hex[:8]
    trust = json.dumps({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]})
    roles = {}
    for kind in ("allowed", "bare"):
        roles[kind] = iam.create_role(RoleName=f"stub-{kind}-{suffix}", AssumeRolePolicyDocument=trust)["Role"]
    iam.put_role_policy(RoleName=roles["allowed"]["RoleName"], PolicyName="calls", PolicyDocument=json.dumps({
        "Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["lambda:InvokeFunction", "ssm:PutParameter"], "Resource": "*"}]}))
    callee = f"stub-callee-{suffix}"
    code = (
        "const { LambdaClient, InvokeCommand } = require('@aws-sdk/client-lambda');\n"
        "const { SSMClient, PutParameterCommand } = require('@aws-sdk/client-ssm');\n"
        "exports.handler = async (event) => {\n"
        "  const r = await new LambdaClient({}).send(\n"
        "    new InvokeCommand({ FunctionName: event.target, Payload: '{}' }));\n"
        "  let ssm = 'ok';\n"
        "  try {\n"
        "    await new SSMClient({}).send(new PutParameterCommand({\n"
        "      Name: event.name, Value: 'v', Type: 'String', Overwrite: true }));\n"
        "  } catch (e) { ssm = e.name; }\n"
        "  return { status: r.StatusCode, ssm: ssm };\n"
        "};\n"
    )
    callers = {kind: f"stub-{kind}-{suffix}" for kind in roles}
    try:
        lam.create_function(FunctionName=callee, Runtime="python3.12", Role=roles["allowed"]["Arn"],
                            Handler="index.handler",
                            Code={"ZipFile": _make_zip("def handler(event, context):\n    return 1\n")})
        answers = {}
        for kind, name in callers.items():
            lam.create_function(FunctionName=name, Runtime="nodejs20.x", Role=roles[kind]["Arn"],
                                Handler="index.handler", Code={"ZipFile": _make_zip_js(code, "index.js")})
            resp = lam.invoke(FunctionName=name, Payload=json.dumps(
                {"target": callee, "name": f"/stub-roles/{suffix}/{kind}"}).encode())
            answers[kind] = json.loads(resp["Payload"].read())
        assert answers["allowed"] == {"status": 200, "ssm": "ok"}
        assert answers["bare"] == ({"status": 403, "ssm": "AccessDeniedException"} if auth_enabled
                                   else {"status": 200, "ssm": "ok"})
    finally:
        for name in (callee, *callers.values()):
            with contextlib.suppress(Exception):
                lam.delete_function(FunctionName=name)
        for kind in callers:
            with contextlib.suppress(Exception):
                make_client("ssm").delete_parameter(Name=f"/stub-roles/{suffix}/{kind}")
        iam.delete_role_policy(RoleName=roles["allowed"]["RoleName"], PolicyName="calls")
        for role in roles.values():
            iam.delete_role(RoleName=role["RoleName"])


def test_lambda_ruby_4_0_runtime_maps_to_official_image():
    """Lambda Ruby 4.0 runtime support (botocore 1.42.94 added the runtime).
    Maps to AWS's official Lambda Ruby 4.0 base image."""
    from ministack.services.lambda_svc import _RUNTIME_IMAGE_MAP

    assert _RUNTIME_IMAGE_MAP.get("ruby4.0") == "public.ecr.aws/lambda/ruby:4.0"


def test_lambda_nodejs_26_runtime_maps_to_official_image():
    """nodejs26.x is in botocore's Runtime enum, runs on AWS (capture 2026-11-18) and has public.ecr.aws/lambda/nodejs:26."""
    from ministack.services.lambda_svc import _RUNTIME_IMAGE_MAP

    assert _RUNTIME_IMAGE_MAP.get("nodejs26.x") == "public.ecr.aws/lambda/nodejs:26"



# ---------------------------------------------------------------------------
# Lambda Durable Functions (Durable Execution).
# Shapes verified against:
#   https://docs.aws.amazon.com/lambda/latest/api/API_CheckpointDurableExecution.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_GetDurableExecutionState.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_GetDurableExecution.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_ListDurableExecutionsByFunction.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_GetDurableExecutionHistory.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_StopDurableExecution.html
# ---------------------------------------------------------------------------

import urllib.error
import urllib.request


def _ms_endpoint():
    return os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")


def _raw_durable(method: str, path: str, body: dict | None = None,
                 query: dict | None = None):
    """Hit ministack with a raw HTTP call for the durable-execution surface.
    Boto3 doesn't carry the preview shapes yet, so use urllib."""
    import json as _json
    from urllib.parse import urlencode
    qstr = ("?" + urlencode(query)) if query else ""
    req = urllib.request.Request(
        f"{_ms_endpoint()}{path}{qstr}",
        method=method,
        data=(_json.dumps(body).encode("utf-8") if body is not None else None),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as r:
            payload = r.read()
            return r.getcode(), _json.loads(payload) if payload else {}
    except urllib.error.HTTPError as e:
        body_bytes = e.read()
        try:
            return e.code, _json.loads(body_bytes) if body_bytes else {}
        except Exception:
            return e.code, {"raw": body_bytes.decode("utf-8", "replace")}


def _create_durable_execution_directly(lam):
    """Create a function with DurableConfig.Enabled, invoke it, and read
    the resulting DurableExecutionArn from the X-Amz-Durable-Execution-Arn
    response header. Returns (function_name, function_arn, dict with
    DurableExecutionArn + CheckpointToken)."""
    import base64 as _b64
    fname = f"durable-fn-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    zip_b64 = _b64.b64encode(_make_zip("def handler(e,c): return e")).decode()
    code, body = _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"Enabled": True},
    })
    fn_arn = body["FunctionArn"]
    # Invoke to create a durable execution.
    invoke_req = urllib.request.Request(
        f"{_ms_endpoint()}/2015-03-31/functions/{fname}/invocations",
        method="POST",
        data=b'{"hello":"world"}',
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(invoke_req) as r:
        arn = r.headers.get("X-Amz-Durable-Execution-Arn")
        token = r.headers.get("X-Amz-Durable-Checkpoint-Token")
        r.read()
    assert arn, "expected X-Amz-Durable-Execution-Arn header on invoke response"
    assert token, "expected X-Amz-Durable-Checkpoint-Token header on invoke response"
    return fname, fn_arn, {"DurableExecutionArn": arn, "CheckpointToken": token}


def test_lambda_durable_function_config_round_trip(lam):
    """CreateFunction accepts DurableConfig via raw HTTP (boto3 client-side
    rejects unknown params until its model is updated) and GetFunction
    echoes it back."""
    fname = f"durable-cfg-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    import base64 as _b64
    zip_b64 = _b64.b64encode(_make_zip("def handler(e,c): return e")).decode()
    code, body = _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"ExecutionTimeout": 900},
    })
    try:
        assert code in (200, 201), body
        assert body.get("DurableConfig") == {"ExecutionTimeout": 900, "RetentionPeriodInDays": 14}
        # Boto3 strips unknown fields, so verify the round-trip via raw HTTP.
        code, gf = _raw_durable("GET", f"/2015-03-31/functions/{fname}")
        assert code == 200
        assert gf["Configuration"].get("DurableConfig") == {"ExecutionTimeout": 900, "RetentionPeriodInDays": 14}
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_durable_get_execution(lam):
    fname, fn_arn, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        path = f"/2025-12-01/durable-executions/{quote(rec['DurableExecutionArn'], safe='/:$')}"
        code, body = _raw_durable("GET", path)
        assert code == 200
        assert body["DurableExecutionArn"] == rec["DurableExecutionArn"]
        assert body["Status"] == "RUNNING"
        assert json.loads(body["InputPayload"]) == {"hello": "world"}
        assert body["FunctionArn"] == fn_arn
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_get_state_requires_token(lam):
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        arn = quote(rec["DurableExecutionArn"], safe="/:$")
        # Wrong token rejected.
        code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/state",
                                  query={"CheckpointToken": "wrong"})
        assert code == 400
        # Correct token succeeds. AWS seeds an EXECUTION-type operation on
        # invoke so the SDK can read the input payload via
        # state.get_execution_operation; expect exactly that op here.
        code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/state",
                                  query={"CheckpointToken": rec["CheckpointToken"]})
        assert code == 200
        assert len(body["Operations"]) == 1
        assert body["Operations"][0]["Type"] == "EXECUTION"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_checkpoint_rotates_token_and_records_operations(lam):
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        arn = quote(rec["DurableExecutionArn"], safe="/:$")
        original_token = rec["CheckpointToken"]
        # Checkpoint a single Step succeed.
        code, body = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn}/checkpoint", body={
            "CheckpointToken": original_token,
            "Updates": [{
                "Id": "step-1",
                "Type": "STEP",
                "Action": "SUCCEED",
                "Name": "first-step",
                "Payload": '{"value":42}',
            }],
        })
        assert code == 200
        assert body["CheckpointToken"] != original_token
        ops = body["NewExecutionState"]["Operations"]
        assert any(op["Id"] == "step-1" and op["Status"] == "SUCCEEDED" for op in ops)
        # Replaying with the OLD token must fail.
        code, _ = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn}/checkpoint", body={
            "CheckpointToken": original_token,
            "Updates": [],
        })
        assert code == 400
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_get_history(lam):
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        arn = quote(rec["DurableExecutionArn"], safe="/:$")
        # Run a checkpoint so we have a non-trivial history.
        _raw_durable("POST", f"/2025-12-01/durable-executions/{arn}/checkpoint", body={
            "CheckpointToken": rec["CheckpointToken"],
            "Updates": [{"Id": "s", "Type": "STEP", "Action": "SUCCEED",
                         "Name": "n", "Payload": "1"}],
        })
        code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/history")
        assert code == 200
        events = body["Events"]
        assert any(e["EventType"] == "ExecutionStarted" for e in events)
        assert any(e["EventType"] == "StepSucceeded" for e in events)
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_stop(lam):
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        arn = quote(rec["DurableExecutionArn"], safe="/:$")
        code, body = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn}/stop", body={
            "ErrorMessage": "stop-test",
        })
        assert code == 200
        assert "StopTimestamp" in body
        # GetDurableExecution reflects the STOPPED status + error.
        code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}")
        assert body["Status"] == "STOPPED"
        assert body["Error"]["ErrorMessage"] == "stop-test"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_invocation_completed_recorded(lam):
    """Every handler invocation of a durable execution ends with an
    InvocationCompleted history event (a real EventType on the model,
    previously never emitted), carrying a RequestId and both timestamps."""
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        arn = quote(rec["DurableExecutionArn"], safe="/:$")
        code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/history")
        assert code == 200
        completed = [e for e in body["Events"] if e["EventType"] == "InvocationCompleted"]
        assert completed, [e["EventType"] for e in body["Events"]]
        details = completed[0]["InvocationCompletedDetails"]
        assert details["RequestId"]
        assert details["EndTimestamp"] >= details["StartTimestamp"] - 1
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.serial
def test_lambda_durable_execution_timeout_enforced(lam):
    """DurableConfig.ExecutionTimeout (a real field, seconds) caps the whole
    execution: it was stored and ignored, so a RUNNING execution could out-
    live its cap forever. It now lands TIMED_OUT with an ExecutionTimedOut
    event once the deadline passes. The wait below is the 1-second timeout
    itself firing, not a contention budget."""
    import base64 as _b64
    fname = f"durable-timeout-{_uuid_mod.uuid4().hex[:8]}"
    zip_b64 = _b64.b64encode(_make_zip("def handler(e,c): return {}")).decode()
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname, "Runtime": "python3.12", "Role": _LAMBDA_ROLE,
        "Handler": "index.handler", "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"Enabled": True, "ExecutionTimeout": 1},
    })
    try:
        invoke_req = urllib.request.Request(
            f"{_ms_endpoint()}/2015-03-31/functions/{fname}/invocations",
            method="POST", data=b"{}", headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(invoke_req) as r:
            arn_raw = r.headers.get("X-Amz-Durable-Execution-Arn")
            r.read()
        from urllib.parse import quote
        arn = quote(arn_raw, safe="/:$")
        deadline = time.time() + 10
        status = None
        while time.time() < deadline:
            code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}")
            status = body["Status"]
            if status != "RUNNING":
                break
            time.sleep(0.2)
        assert status == "TIMED_OUT", status
        code, hist = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/history")
        assert any(e["EventType"] == "ExecutionTimedOut" for e in hist["Events"]), (
            [e["EventType"] for e in hist["Events"]])
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.serial
def test_lambda_durable_stop_reaches_inflight_chained_invoke(lam):
    """StopDurableExecution reaches an in-flight chained invoke: the op lands
    STOPPED with a ChainedInvokeStopped event (a real EventType, previously
    never emitted), and the child's late result is discarded instead of
    appending ChainedInvokeSucceeded onto a stopped execution."""
    import base64 as _b64
    child = f"durable-stopchild-{_uuid_mod.uuid4().hex[:8]}"
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": child, "Runtime": "python3.12", "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": _b64.b64encode(_make_zip(
            "import time\ndef handler(e,c):\n    time.sleep(2)\n    return {'late': True}")).decode()},
        "Timeout": 30,
    })
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        from urllib.parse import quote
        arn = quote(rec["DurableExecutionArn"], safe="/:$")
        code, _b = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn}/checkpoint", body={
            "CheckpointToken": rec["CheckpointToken"],
            "Updates": [{"Id": "chain-stop", "Type": "CHAINED_INVOKE",
                         "Action": "START", "Name": "slow-child",
                         "ChainedInvokeOptions": {"FunctionName": child}}],
        })
        assert code == 200
        code, _b = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn}/stop", body={
            "ErrorMessage": "stopping with child in flight",
        })
        assert code == 200
        code, hist = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/history")
        types = [e["EventType"] for e in hist["Events"]]
        assert "ChainedInvokeStarted" in types, types
        assert "ChainedInvokeStopped" in types, types
        # Past the child's 2s sleep: its late result must not have been applied.
        time.sleep(3)
        code, hist = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}/history")
        types = [e["EventType"] for e in hist["Events"]]
        assert "ChainedInvokeSucceeded" not in types, types
        code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{arn}")
        assert body["Status"] == "STOPPED"
    finally:
        lam.delete_function(FunctionName=fname)
        lam.delete_function(FunctionName=child)


def test_lambda_durable_list_by_function(lam):
    fname, fn_arn, rec = _create_durable_execution_directly(lam)
    try:
        code, body = _raw_durable("GET", f"/2025-12-01/functions/{fname}/durable-executions")
        assert code == 200
        arns = [s["DurableExecutionArn"] for s in body["DurableExecutions"]]
        assert rec["DurableExecutionArn"] in arns
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_unknown_execution_404(lam):
    code, body = _raw_durable(
        "GET",
        "/2025-12-01/durable-executions/arn:aws:lambda:us-east-1:000000000000:function:nofn:$LATEST/durable-execution/aaa/bbb",
    )
    assert code == 404
    assert "ResourceNotFoundException" in body.get("__type", "")


# ---------------------------------------------------------------------------
# Durable Lambda — runtime env injection + chained invoke + persistence.
# ---------------------------------------------------------------------------

def test_lambda_durable_runtime_env_vars_present(lam):
    """A function with DurableConfig.Enabled gets the durable ARN + initial
    CheckpointToken injected as env vars in its execution environment."""
    import base64 as _b64
    import json as _json
    fname = f"durable-env-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    # Handler echoes the durable env vars back so the test can verify them.
    code = """
import os, json
def handler(event, context):
    return {
        "arn": os.environ.get("AWS_LAMBDA_DURABLE_EXECUTION_ARN"),
        "token": os.environ.get("AWS_LAMBDA_DURABLE_CHECKPOINT_TOKEN"),
        "name": os.environ.get("AWS_LAMBDA_DURABLE_EXECUTION_NAME"),
    }
"""
    zip_b64 = _b64.b64encode(_make_zip(code)).decode()
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"Enabled": True},
    })
    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        body = _json.loads(resp["Payload"].read())
        assert body["arn"] and body["arn"].startswith("arn:aws:lambda:")
        assert "/durable-execution/" in body["arn"]
        assert body["token"]
        assert body["name"]
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_durable_invocation_reuses_the_warm_worker(lam):
    """Durable invocations go through the warm pool like every other
    python/nodejs invocation: the second call reuses the worker (module state
    survives) and still gets its own execution ARN and checkpoint token."""
    import base64 as _b64
    import json as _json
    fname = f"durable-warm-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    # The counter lives in the module, so it only survives if the same worker
    # process serves both invocations.
    code = """
import os
_CALLS = 0
def handler(event, context):
    global _CALLS
    _CALLS += 1
    return {
        "calls": _CALLS,
        "arn": os.environ.get("AWS_LAMBDA_DURABLE_EXECUTION_ARN"),
        "token": os.environ.get("AWS_LAMBDA_DURABLE_CHECKPOINT_TOKEN"),
    }
"""
    zip_b64 = _b64.b64encode(_make_zip(code)).decode()
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        # A one-shot subprocess pays interpreter start plus the botocore import
        # inside this budget; a warm worker pays it once, before the invoke.
        "Timeout": 1,
        "DurableConfig": {"Enabled": True},
    })
    try:
        first = _json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        second = _json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        assert first["calls"] == 1
        assert second["calls"] == 2, "durable invocation did not reuse the warm worker"
        assert first["arn"] and second["arn"]
        assert first["arn"] != second["arn"]
        assert first["token"] != second["token"]
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_durable_context_is_dropped_when_the_next_invocation_is_not_durable(lam):
    """A worker that served a durable invocation is reused for a non-durable one
    of the same function, and the bootstrap deletes the three variables the
    previous invocation set, so the handler cannot read a stale context."""
    import base64 as _b64
    import json as _json
    fname = f"durable-drop-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    code = """
import os
_CALLS = 0
_NAMES = (
    "AWS_LAMBDA_DURABLE_EXECUTION_ARN",
    "AWS_LAMBDA_DURABLE_CHECKPOINT_TOKEN",
    "AWS_LAMBDA_DURABLE_EXECUTION_NAME",
)
def handler(event, context):
    global _CALLS
    _CALLS += 1
    return {"calls": _CALLS, "env": {n: os.environ.get(n) for n in _NAMES}}
"""
    zip_b64 = _b64.b64encode(_make_zip(code)).decode()
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        "Timeout": 5,
        "DurableConfig": {"Enabled": True},
    })
    try:
        first = _json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        assert first["calls"] == 1
        assert all(first["env"].values()), first
        # Switching the function off durable does not respawn its worker: the
        # counter must keep counting in the same process.
        code, body = _raw_durable("PUT", f"/2015-03-31/functions/{fname}/configuration",
                                  body={"DurableConfig": {"Enabled": False}})
        assert code == 200, body
        second = _json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        assert second["calls"] == 2, "the non-durable invocation did not reuse the worker"
        assert not any(second["env"].values()), second
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


@pytest.mark.serial
def test_lambda_durable_chained_invoke_runs_child(lam):
    """A CHAINED_INVOKE checkpoint update with Action=START actually spawns
    the child function and records the result back into the parent's
    operation log."""
    import base64 as _b64
    parent = f"durable-parent-{_uuid_mod.uuid4().hex[:8]}"
    child = f"durable-child-{_uuid_mod.uuid4().hex[:8]}"
    for n in (parent, child):
        try:
            lam.delete_function(FunctionName=n)
        except Exception:
            pass
    # Child handler returns a deterministic marker.
    child_code = "def handler(e,c): return {'child_marker': 'CHILD_OK'}"
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": child,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": _b64.b64encode(_make_zip(child_code)).decode()},
    })
    parent_code = "def handler(e,c): return {}"
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": parent,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": _b64.b64encode(_make_zip(parent_code)).decode()},
        "DurableConfig": {"Enabled": True},
    })
    try:
        # Invoke parent to spin up its durable execution.
        invoke_req = urllib.request.Request(
            f"{_ms_endpoint()}/2015-03-31/functions/{parent}/invocations",
            method="POST", data=b"{}", headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(invoke_req) as r:
            arn = r.headers.get("X-Amz-Durable-Execution-Arn")
            token = r.headers.get("X-Amz-Durable-Checkpoint-Token")
            r.read()
        from urllib.parse import quote
        arn_enc = quote(arn, safe="/:$")
        # Post a CHAINED_INVOKE START targeting the child.
        code, body = _raw_durable("POST",
            f"/2025-12-01/durable-executions/{arn_enc}/checkpoint", body={
                "CheckpointToken": token,
                "Updates": [{
                    "Id": "chain-1",
                    "Type": "CHAINED_INVOKE",
                    "Action": "START",
                    "Name": "call-child",
                    "ChainedInvokeOptions": {"FunctionName": child},
                }],
            })
        assert code == 200
        # ChainedInvokeStarted is recorded synchronously when the checkpoint
        # accepts the START update, so it must already be on the log — no
        # polling, no budget.
        code, history = _raw_durable("GET",
            f"/2025-12-01/durable-executions/{arn_enc}/history")
        started = [e for e in history["Events"] if e["EventType"] == "ChainedInvokeStarted"]
        assert started, [e["EventType"] for e in history["Events"]]
        assert started[0]["ChainedInvokeStartedDetails"]["FunctionName"] == child
        # The child completes in a background thread; serial keeps the box
        # quiet so the short poll is honest. Breaking on Failed keeps a real
        # child error visible instead of reading as a timeout.
        import time as _time
        deadline = _time.time() + 20
        while _time.time() < deadline:
            code, history = _raw_durable("GET",
                f"/2025-12-01/durable-executions/{arn_enc}/history")
            if any(e["EventType"] in ("ChainedInvokeSucceeded", "ChainedInvokeFailed")
                   for e in history.get("Events", [])):
                break
            _time.sleep(0.2)
        events = history["Events"]
        assert any(e["EventType"] == "ChainedInvokeSucceeded" for e in events), \
            f"expected ChainedInvokeSucceeded, got {[e['EventType'] for e in events]}"
        # Confirm the child's marker is in the result payload.
        for e in events:
            if e["EventType"] == "ChainedInvokeSucceeded":
                payload = e["ChainedInvokeSucceededDetails"]["Result"]["Payload"]
                assert "CHILD_OK" in payload
                break
    finally:
        for n in (parent, child):
            try:
                lam.delete_function(FunctionName=n)
            except Exception:
                pass


def test_lambda_durable_persistence_round_trip():
    """get_state / restore_state round-trip preserves the executions map."""
    from ministack.services import lambda_durable
    # Snapshot original state.
    original = lambda_durable.get_state()
    try:
        # Create a synthetic execution.
        lambda_durable._executions.clear()
        rec = lambda_durable.create_execution_for_invoke(
            function_arn="arn:aws:lambda:us-east-1:000000000000:function:persist-test",
            version="$LATEST",
            input_payload='{"k":"v"}',
        )
        snap = lambda_durable.get_state()
        # Wipe and restore.
        lambda_durable._executions.clear()
        assert not lambda_durable._executions
        lambda_durable.load_persisted_state(snap)
        assert rec["DurableExecutionArn"] in lambda_durable._executions
        restored = lambda_durable._executions[rec["DurableExecutionArn"]]
        assert restored["Status"] == "RUNNING"
        assert restored["InputPayload"] == '{"k":"v"}'
    finally:
        lambda_durable._executions.clear()
        lambda_durable.load_persisted_state(original)


# ---------------------------------------------------------------------------
# Lambda code_zip persistence — content-addressed blob storage.
# code_zip bytes are written to ${STATE_DIR}/lambda-blobs/{sha256}.zip; the
# returned state holds only the sha reference. The in-memory _functions
# shape is unchanged (still bytes after restore) so invoke / update / delete
# paths see no difference.
# ---------------------------------------------------------------------------


def _make_lambda_record(name: str, code_zip: bytes, versions: dict | None = None) -> dict:
    """Build a _functions entry matching what CreateFunction stores."""
    return {
        "config": {
            "FunctionName": name,
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{name}",
            "Runtime": "python3.12",
            "Handler": "index.handler",
        },
        "code_zip": code_zip,
        "versions": versions or {},
        "next_version": 1,
        "tags": {},
        "policy": {"Version": "2012-10-17", "Id": "default", "Statement": []},
    }


@pytest.fixture
def lambda_svc_isolated(tmp_path, monkeypatch):
    """Snapshot lambda_svc state and redirect its blob storage to tmp_path.
    Restores the original state at teardown so tests don't pollute the
    shared in-process module that serves the running ministack."""
    from ministack.services import lambda_svc

    monkeypatch.setattr(lambda_svc, "CODE_BLOB_DIR", str(tmp_path / "lambda-blobs"))
    original = lambda_svc.get_state()
    try:
        lambda_svc._functions._data.clear()
        yield lambda_svc, tmp_path / "lambda-blobs"
    finally:
        lambda_svc._functions._data.clear()
        lambda_svc.load_persisted_state(original)


def test_lambda_code_zip_round_trip_through_blob_storage(lambda_svc_isolated):
    """Bytes survive an exact get_state → clear → restore_state round-trip."""
    svc, _ = lambda_svc_isolated
    code = b"\x89PNG\r\n\x1a\n" + b"\x00" * 1000  # non-UTF8 bytes
    svc._functions["fn"] = _make_lambda_record("fn", code)

    state = svc.get_state()
    svc._functions._data.clear()
    svc.load_persisted_state(state)

    restored = svc._functions._data[("000000000000", svc.get_region(), "fn")]
    assert restored["code_zip"] == code
    assert isinstance(restored["code_zip"], bytes)


def test_lambda_get_state_replaces_code_zip_with_blob_ref(lambda_svc_isolated):
    """The returned state must not inline bytes or base64 — only a sha ref."""
    import hashlib
    svc, blob_dir = lambda_svc_isolated
    code = b"def handler(event, ctx): return 'ok'\n" * 256
    svc._functions["fn"] = _make_lambda_record("fn", code)

    state = svc.get_state()
    fn_state = state["functions"]._data[("000000000000", svc.get_region(), "fn")]

    assert fn_state["code_zip"] == {"code_blob_ref": hashlib.sha256(code).hexdigest()}
    blob_path = blob_dir / f"{hashlib.sha256(code).hexdigest()}.zip"
    assert blob_path.exists()
    assert blob_path.read_bytes() == code


def test_lambda_per_version_code_zip_also_externalized(lambda_svc_isolated):
    """PublishVersion-created versions also store code_zip externally."""
    import hashlib
    svc, _ = lambda_svc_isolated
    v1, v2 = b"v1 body", b"v2 body"
    svc._functions["fn"] = _make_lambda_record(
        "fn", v2, versions={"1": {"code_zip": v1, "config": {"Version": "1"}}}
    )

    state = svc.get_state()
    fn_state = state["functions"]._data[("000000000000", svc.get_region(), "fn")]
    assert fn_state["versions"]["1"]["code_zip"] == {
        "code_blob_ref": hashlib.sha256(v1).hexdigest()
    }

    svc._functions._data.clear()
    svc.load_persisted_state(state)
    restored = svc._functions._data[("000000000000", svc.get_region(), "fn")]
    assert restored["code_zip"] == v2
    assert restored["versions"]["1"]["code_zip"] == v1


def test_lambda_identical_code_dedups_to_single_blob(lambda_svc_isolated):
    """Content-addressing means two functions with identical bytes share one
    file. Important when the deps-bundled-into-every-zip pattern produces
    many functions with byte-identical layer payloads."""
    svc, blob_dir = lambda_svc_isolated
    code = b"shared body across two functions"
    svc._functions["fn-a"] = _make_lambda_record("fn-a", code)
    svc._functions["fn-b"] = _make_lambda_record("fn-b", code)

    svc.get_state()

    files = sorted(blob_dir.iterdir())
    assert len(files) == 1, [f.name for f in files]


def test_lambda_restore_shares_one_bytes_object_per_blob(lambda_svc_isolated):
    """Versions and functions whose code is one blob restore to one bytes object, as they are live
    (PublishVersion reuses $LATEST's), not one copy each."""
    svc, _ = lambda_svc_isolated
    code, other = b"shared code" * 100, b"other code" * 100
    versions = {str(n): {"code_zip": code, "config": {"Version": str(n)}} for n in (1, 2, 3)}
    svc._functions["fn-a"] = _make_lambda_record("fn-a", code, versions=versions)
    svc._functions["fn-b"] = _make_lambda_record("fn-b", other, versions={"1": {"code_zip": code, "config": {}}})
    state = svc.get_state()
    svc._functions._data.clear()
    svc.load_persisted_state(state)

    a = svc._functions._data[("000000000000", svc.get_region(), "fn-a")]
    b = svc._functions._data[("000000000000", svc.get_region(), "fn-b")]
    copies = [a["code_zip"], *(v["code_zip"] for v in a["versions"].values()), b["versions"]["1"]["code_zip"]]
    assert all(c == code for c in copies)
    assert len({id(c) for c in copies}) == 1
    assert b["code_zip"] == other


def test_lambda_legacy_inline_base64_persistence_still_loads(lambda_svc_isolated):
    """Pre-existing lambda.json files (written before content-addressed
    storage) stored code_zip as inline base64. restore_state must accept
    that shape so an in-place upgrade requires no migration step."""
    import base64 as _b64

    from ministack.core.responses import AccountScopedDict
    svc, _ = lambda_svc_isolated

    code = b"legacy persisted bytes"
    legacy = {
        "functions": AccountScopedDict(),
        "layers": AccountScopedDict(),
        "esms": AccountScopedDict(),
        "function_urls": AccountScopedDict(),
        "kinesis_positions": {},
        "dynamodb_stream_positions": {},
    }
    legacy["functions"]._data[("000000000000", "old-fn")] = {
        "config": {"FunctionName": "old-fn"},
        "code_zip": _b64.b64encode(code).decode(),
        "versions": {},
    }

    svc.load_persisted_state(legacy)

    restored = svc._functions._data[("000000000000", svc.get_region(), "old-fn")]
    assert restored["code_zip"] == code


def test_lambda_missing_blob_degrades_without_aborting_restore(lambda_svc_isolated):
    """If a blob file is missing (corrupted volume / partial mount), restore
    must downgrade the affected function (code_zip=None) and continue,
    rather than raise and prevent the whole server from starting."""
    from ministack.core.responses import AccountScopedDict
    svc, _ = lambda_svc_isolated

    state = {
        "functions": AccountScopedDict(),
        "layers": AccountScopedDict(),
        "esms": AccountScopedDict(),
        "function_urls": AccountScopedDict(),
        "kinesis_positions": {},
        "dynamodb_stream_positions": {},
    }
    state["functions"]._data[("000000000000", "orphan")] = {
        "config": {"FunctionName": "orphan"},
        "code_zip": {"code_blob_ref": "0" * 64},  # sha pointing at nothing
        "versions": {},
    }

    svc.load_persisted_state(state)

    assert svc._functions._data[("000000000000", svc.get_region(), "orphan")]["code_zip"] is None


def test_lambda_get_state_prunes_orphan_blobs(lambda_svc_isolated):
    """When a function's code is updated, the previous generation's blob
    becomes orphan. The next get_state sweeps it. Without this, repeated
    UpdateFunctionCode (e.g. iterative sandbox redeploys) leaks blob files
    across restarts."""
    import hashlib
    svc, blob_dir = lambda_svc_isolated

    old_code = b"old code"
    new_code = b"new code"
    svc._functions["fn"] = _make_lambda_record("fn", old_code)
    svc.get_state()  # writes blob(old_code)
    assert (blob_dir / f"{hashlib.sha256(old_code).hexdigest()}.zip").exists()

    # Simulate UpdateFunctionCode.
    svc._functions["fn"]["code_zip"] = new_code
    svc.get_state()  # writes blob(new_code), should remove blob(old_code)

    assert (blob_dir / f"{hashlib.sha256(new_code).hexdigest()}.zip").exists()
    assert not (blob_dir / f"{hashlib.sha256(old_code).hexdigest()}.zip").exists()


def test_lambda_durable_invocation_reuses_the_warm_worker_nodejs(lam):
    """The nodejs bootstrap takes the same durable context off the event: the
    second call reuses the worker (module state survives) and still gets its
    own execution ARN and checkpoint token."""
    import base64 as _b64
    import json as _json
    fname = f"durable-warm-js-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    code = """
let calls = 0;
exports.handler = async () => ({
  calls: ++calls,
  arn: process.env.AWS_LAMBDA_DURABLE_EXECUTION_ARN,
  token: process.env.AWS_LAMBDA_DURABLE_CHECKPOINT_TOKEN,
});
"""
    zip_b64 = _b64.b64encode(_make_zip_js(code)).decode()
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "nodejs20.x",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        "Timeout": 3,
        "DurableConfig": {"Enabled": True},
    })
    try:
        first = _json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        second = _json.loads(lam.invoke(FunctionName=fname, Payload=b"{}")["Payload"].read())
        assert first["calls"] == 1
        assert second["calls"] == 2, "durable nodejs invocation did not reuse the warm worker"
        assert first["arn"] and second["arn"]
        assert first["arn"] != second["arn"]
        assert first["token"] != second["token"]
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_durable_event_wrapped_with_sdk_fields(lam):
    """A durable invocation's event payload is wrapped with the fields the
    aws-durable-execution-sdk-python SDK reads from the Lambda event:
    DurableExecutionArn, CheckpointToken, InitialExecutionState.
    Without this wrapping the SDK's `@durable_execution` decorator raises
    ExecutionError on the first line of its wrapper."""
    import base64 as _b64
    import json as _json
    fname = f"durable-wrap-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    # Handler echoes the keys it received.
    code = """
def handler(event, context):
    return {"keys": sorted(list(event.keys())), "event": event}
"""
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": _b64.b64encode(_make_zip(code)).decode()},
        "DurableConfig": {"Enabled": True},
    })
    try:
        resp = lam.invoke(FunctionName=fname, Payload=b'{"user":"data"}')
        body = _json.loads(resp["Payload"].read())
        # SDK requires these three top-level keys.
        for key in ("DurableExecutionArn", "CheckpointToken", "InitialExecutionState"):
            assert key in body["keys"], f"missing {key} in {body['keys']}"
        # The emulator's own carrier keys (durable context, depth, trace) are
        # popped by the bootstrap before the handler sees the event.
        assert not any(k.startswith("_ministack") for k in body["keys"]), body["keys"]
        ops = body["event"]["InitialExecutionState"]["Operations"]
        # AWS seeds the synthetic EXECUTION-type op with the input payload.
        assert len(ops) == 1 and ops[0]["Type"] == "EXECUTION"
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Durable execution — external callbacks (SendCallback{Success,Failure,Heartbeat}).
# Spec: callbacks suspend the SDK; external systems resolve them via REST.
#   https://docs.aws.amazon.com/lambda/latest/api/API_SendDurableExecutionCallbackSuccess.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_SendDurableExecutionCallbackFailure.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_SendDurableExecutionCallbackHeartbeat.html
# ---------------------------------------------------------------------------

def _start_callback(lam):
    """Create a durable execution and checkpoint a CALLBACK START so a callback
    is registered and resolvable externally. Returns (fname, arn, callback_id,
    new_checkpoint_token)."""
    fname, _, rec = _create_durable_execution_directly(lam)
    from urllib.parse import quote
    arn_q = quote(rec["DurableExecutionArn"], safe="/:$")
    code, body = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn_q}/checkpoint", body={
        "CheckpointToken": rec["CheckpointToken"],
        "Updates": [{
            "Id": "cbop1aaaaaaaaaaaaaaaaaaaaaaaaaa",
            "Type": "CALLBACK",
            "Action": "START",
            "Name": "ext-cb",
            "CallbackOptions": {"TimeoutSeconds": 120, "HeartbeatTimeoutSeconds": 30},
        }],
    })
    assert code == 200, body
    ops = body["NewExecutionState"]["Operations"]
    op = next(o for o in ops if o["Id"] == "cbop1aaaaaaaaaaaaaaaaaaaaaaaaaa")
    cb_id = (op.get("CallbackDetails") or {}).get("CallbackId")
    assert cb_id, f"no CallbackId in {op}"
    return fname, rec["DurableExecutionArn"], cb_id, body["CheckpointToken"]


def test_lambda_durable_concurrent_executions_get_their_own_callback(lam):
    """Two executions of one function reach the same workflow position, so the
    SDK checkpoints the same operation id for both. The CallbackId is the
    emulator's to mint and must be unique per execution: completing the first
    execution's callback must resolve that execution and leave the second one
    waiting. Reported by @Nhollas."""
    import base64 as _b64
    from urllib.parse import quote

    fname = f"durable-cb-iso-{_uuid_mod.uuid4().hex[:8]}"
    zip_b64 = _b64.b64encode(_make_zip("def handler(e,c): return e")).decode()
    _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname,
        "Runtime": "python3.12",
        "Role": _LAMBDA_ROLE,
        "Handler": "index.handler",
        "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"Enabled": True},
    })
    op_id = "cbsharedaaaaaaaaaaaaaaaaaaaaaa"

    def start(payload):
        """Invoke, then checkpoint a CALLBACK START under the shared op id."""
        req = urllib.request.Request(
            f"{_ms_endpoint()}/2015-03-31/functions/{fname}/invocations",
            method="POST", data=payload, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as r:
            arn = r.headers.get("X-Amz-Durable-Execution-Arn")
            token = r.headers.get("X-Amz-Durable-Checkpoint-Token")
            r.read()
        code, body = _raw_durable(
            "POST", f"/2025-12-01/durable-executions/{quote(arn, safe='/:$')}/checkpoint",
            body={"CheckpointToken": token, "Updates": [{
                "Id": op_id, "Type": "CALLBACK", "Action": "START", "Name": "answer",
                "CallbackOptions": {"TimeoutSeconds": 120},
            }]})
        assert code == 200, body
        op = next(o for o in body["NewExecutionState"]["Operations"] if o["Id"] == op_id)
        return arn, (op.get("CallbackDetails") or {}).get("CallbackId")

    try:
        arn_a, cb_a = start(b'{"runId":"A"}')
        arn_b, cb_b = start(b'{"runId":"B"}')
        assert arn_a != arn_b
        assert cb_a and cb_b
        assert cb_a != cb_b, "two executions were handed the same CallbackId"

        # Completing A's callback resolves A...
        req = urllib.request.Request(
            f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/"
            f"{quote(cb_a, safe='')}/succeed",
            method="POST", data=b'{"answer":"A"}',
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as r:
            assert r.status == 200

        def events(arn):
            code, hist = _raw_durable(
                "GET", f"/2025-12-01/durable-executions/{quote(arn, safe='/:$')}/history")
            assert code == 200, hist
            return hist["Events"]

        succeeded_a = [e for e in events(arn_a) if e["EventType"] == "CallbackSucceeded"]
        assert len(succeeded_a) == 1
        assert succeeded_a[0]["CallbackSucceededDetails"]["Result"]["Payload"] == (
            '{"answer":"A"}')
        # ...and leaves B waiting: no CallbackSucceeded of A's answer on B.
        assert not [e for e in events(arn_b) if e["EventType"] == "CallbackSucceeded"], (
            "the second execution received the first execution's answer")

        # B's own id still resolves B.
        req = urllib.request.Request(
            f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/"
            f"{quote(cb_b, safe='')}/succeed",
            method="POST", data=b'{"answer":"B"}',
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as r:
            assert r.status == 200
        succeeded_b = [e for e in events(arn_b) if e["EventType"] == "CallbackSucceeded"]
        assert len(succeeded_b) == 1
        assert succeeded_b[0]["CallbackSucceededDetails"]["Result"]["Payload"] == (
            '{"answer":"B"}')
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_durable_send_callback_success_then_already_closed(lam):
    """First succeed returns 200; second call against the same closed callback
    must return CallbackTimeoutException (400) per the spec."""
    import urllib.error
    import urllib.request
    from urllib.parse import quote

    fname, arn, cb_id, _ = _start_callback(lam)
    try:
        url = f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/{quote(cb_id, safe='')}/succeed"
        req = urllib.request.Request(url, method="POST", data=b'"first"',
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as r:
            assert r.status == 200
        # Re-fire: already-closed callback → 400.
        req2 = urllib.request.Request(url, method="POST", data=b'"second"',
                                      headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req2)
            assert False, "expected 400 on already-closed callback"
        except urllib.error.HTTPError as e:
            assert e.code == 400
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_send_callback_success_records_result(lam):
    fname, arn, cb_id, _ = _start_callback(lam)
    try:
        import urllib.request
        from urllib.parse import quote
        req = urllib.request.Request(
            f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/{quote(cb_id, safe='')}/succeed",
            method="POST", data=b'"forty-two"',
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req) as r:
            assert r.status == 200
        # History should include CallbackSucceeded with the Result payload.
        code, hist = _raw_durable("GET",
            f"/2025-12-01/durable-executions/{quote(arn, safe='/:$')}/history")
        assert code == 200
        types = [e["EventType"] for e in hist["Events"]]
        assert "CallbackSucceeded" in types
        ev = next(e for e in hist["Events"] if e["EventType"] == "CallbackSucceeded")
        assert ev["CallbackSucceededDetails"]["Result"]["Payload"] == '"forty-two"'
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_send_callback_failure(lam):
    fname, arn, cb_id, _ = _start_callback(lam)
    try:
        import json as _json
        import urllib.request
        from urllib.parse import quote

        req = urllib.request.Request(
            f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/{quote(cb_id, safe='')}/fail",
            method="POST",
            data=_json.dumps({
                "ErrorType": "ExternalTimeout",
                "ErrorMessage": "third-party timed out",
                "ErrorData": "extra-context",
            }).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req) as r:
            assert r.status == 200
        code, hist = _raw_durable("GET",
            f"/2025-12-01/durable-executions/{quote(arn, safe='/:$')}/history")
        assert code == 200
        ev = next(e for e in hist["Events"] if e["EventType"] == "CallbackFailed")
        err = ev["CallbackFailedDetails"]["Error"]["Payload"]
        assert err["ErrorType"] == "ExternalTimeout"
        assert err["ErrorMessage"] == "third-party timed out"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_send_callback_heartbeat(lam):
    """Heartbeat must return 200 and must NOT close the callback — a
    subsequent succeed on the same id must still work."""
    import urllib.request
    from urllib.parse import quote
    fname, arn, cb_id, _ = _start_callback(lam)
    try:
        hb_url = f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/{quote(cb_id, safe='')}/heartbeat"
        for _ in range(3):
            req = urllib.request.Request(hb_url, method="POST", data=b"",
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as r:
                assert r.status == 200
        # Callback should still be live → succeed returns 200.
        ok_url = f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/{quote(cb_id, safe='')}/succeed"
        req = urllib.request.Request(ok_url, method="POST", data=b'"done"',
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as r:
            assert r.status == 200
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_send_callback_unknown_id_400(lam):
    """Unknown CallbackId returns InvalidParameterValueException, not 500."""
    import urllib.error
    import urllib.request

    req = urllib.request.Request(
        f"{_ms_endpoint()}/2025-12-01/durable-execution-callbacks/does-not-exist/succeed",
        method="POST", data=b'"x"',
        headers={"Content-Type": "application/json"},
    )
    try:
        urllib.request.urlopen(req)
        assert False, "expected 400"
    except urllib.error.HTTPError as e:
        assert e.code == 400


def test_lambda_durable_get_execution_rejects_malformed_arn(lam):
    """Malformed DurableExecutionArn → 400 InvalidParameterValueException."""
    code, body = _raw_durable("GET", "/2025-12-01/durable-executions/not-a-real-arn")
    assert code == 400
    assert body.get("__type") == "InvalidParameterValueException"


# ---------------------------------------------------------------------------
# Resume scheduler — fires WAIT/CALLBACK expiries and survives restart.
# These exercise lambda_durable._resume_execution and restore_state directly
# (they're internal but they ARE the AWS-parity contract for in-flight
# durable executions: timers keep ticking, callbacks stay resolvable across
# restarts).
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def _preserved_lambda_durable_state(_ld):
    from ministack.core.responses import AccountScopedDict

    pre_index = (
        _ld._callback_index.to_dict()
        if hasattr(_ld._callback_index, "to_dict")
        else dict(_ld._callback_index)
    )
    pre_execs = _ld._executions.to_dict()
    pre_queue = list(_ld._resume_queue)
    _ld._executions.clear()
    _ld._callback_index.clear()
    with _ld._resume_lock:
        _ld._resume_queue.clear()
    try:
        yield
    finally:
        _ld._executions.clear()
        _ld._executions.update(AccountScopedDict.from_dict(pre_execs))
        _ld._callback_index.clear()
        if hasattr(_ld._callback_index, "to_dict"):
            _ld._callback_index.update(AccountScopedDict.from_dict(pre_index))
        else:
            _ld._callback_index.update(pre_index)
        with _ld._resume_lock:
            _ld._resume_queue.clear()
            for e in pre_queue:
                _ld._resume_queue.append(e)


def _durable_restore_record(arn: str, operations: list[dict]) -> dict:
    return {
        "DurableExecutionArn": arn,
        "FunctionArn": ":".join(arn.split(":")[:7]),
        "Status": "RUNNING",
        "Operations": operations,
        "History": [],
        "NextEventId": 1,
        "CheckpointToken": "tok",
        "InputPayload": "{}",
    }


def test_lambda_durable_heartbeat_extends_callback_timeout():
    """Pushing the HeartbeatDeadline forward must actually delay the
    CallbackTimedOut firing. Stale heap entries must be no-ops."""
    from ministack.services import lambda_durable as _ld
    arn = "arn:aws:lambda:us-east-1:000000000000:function:hb-test:$LATEST/durable-execution/" \
          "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    now = _ld._now()
    op_id = "hbop1aaaaaaaaaaaaaaaaaaaaaaaaaaa"
    rec = {
        "DurableExecutionArn": arn,
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:hb-test",
        "Status": "RUNNING",
        "Operations": [{
            "Id": op_id, "Type": "CALLBACK", "Status": "STARTED",
            "CallbackDetails": {
                "CallbackId": op_id,
                "HeartbeatTimeoutSeconds": 30.0,
                "HeartbeatDeadline": now - 5,  # already past
                "TimeoutDeadline": now + 600,
            },
        }],
        "History": [], "NextEventId": 1, "CheckpointToken": "tok",
        "InputPayload": "{}",
    }
    _ld._executions[arn] = rec
    _ld._callback_index[op_id] = (arn, op_id)
    try:
        # Heartbeat now → pushes HeartbeatDeadline to now+30s.
        status, _, _ = _ld.handle_callback_heartbeat(op_id, b"")
        assert status == 200
        new_deadline = rec["Operations"][0]["CallbackDetails"]["HeartbeatDeadline"]
        assert new_deadline > _ld._now() + 25
        # Simulate the stale heap entry firing now — must be a no-op
        # (callback not timed out, status still STARTED).
        _ld._resume_execution(arn)
        assert rec["Operations"][0]["Status"] == "STARTED"
        assert (rec["Operations"][0].get("CallbackDetails") or {}).get("Error") is None
    finally:
        _ld._executions.pop(arn, None)
        _ld._callback_index.pop(op_id, None)


def test_lambda_durable_restore_rebuilds_callback_index_and_rearms_timers():
    """After restore_state, in-flight callbacks must be resolvable and
    pending timers must be back on the heap."""
    from ministack.services import lambda_durable as _ld
    arn = "arn:aws:lambda:us-east-1:000000000000:function:restore-test:$LATEST/durable-execution/" \
          "cccccccccccccccccccccccccccccccc/dddddddddddddddddddddddddddddddd"
    cb_op_id = "rstcbaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    wait_op_id = "rstwaitaaaaaaaaaaaaaaaaaaaaaaaaa"
    now = _ld._now()
    rec = {
        "DurableExecutionArn": arn,
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:restore-test",
        "Status": "RUNNING",
        "Operations": [
            {"Id": cb_op_id, "Type": "CALLBACK", "Status": "STARTED",
             "CallbackDetails": {"CallbackId": cb_op_id,
                                 "TimeoutDeadline": now + 300}},
            {"Id": wait_op_id, "Type": "WAIT", "Status": "STARTED",
             "WaitDetails": {"ScheduledEndTimestamp": now + 60, "Duration": 60}},
        ],
        "History": [], "NextEventId": 1, "CheckpointToken": "tok",
        "InputPayload": "{}",
    }
    with _preserved_lambda_durable_state(_ld):
        # Pretend ministack just booted and read this rec from disk.
        _ld.load_persisted_state({"executions": {arn: rec}})
        # Index must contain the STARTED callback.
        assert cb_op_id in _ld._callback_index
        assert _ld._callback_index[cb_op_id] == (arn, cb_op_id)
        # Heap must have at least one entry for this arn at or before the
        # earliest deadline (the WAIT at now+60).
        with _ld._resume_lock:
            entries = [e for e in _ld._resume_queue if e[1] == arn]
        assert entries, "no resume entry queued after restore"
        assert min(t for t, *_ in entries) <= now + 60 + 1
        assert any(acct == "000000000000" and region == "us-east-1"
                   for _t, _a, acct, region in entries)
        # And Send*Callback resolves the restored callback (no 404).
        target, op, err = _ld._resolve_callback(cb_op_id)
        assert err is None and target is rec and op["Id"] == cb_op_id


def test_lambda_durable_restore_rearms_non_boot_region_from_arn():
    """Restored RUNNING executions must resume in their ARN's region, not
    the boot/default region active during module import."""
    from ministack.services import lambda_durable as _ld
    arn = "arn:aws:lambda:us-west-2:000000000000:function:restore-west:$LATEST/durable-execution/" \
          "11111111111111111111111111111111/22222222222222222222222222222222"
    wait_op_id = "westwaitaaaaaaaaaaaaaaaaaaaaaaaa"
    now = _ld._now()
    rec = _durable_restore_record(arn, [{
        "Id": wait_op_id, "Type": "WAIT", "Status": "STARTED",
        "WaitDetails": {"ScheduledEndTimestamp": now + 3600, "Duration": 3600},
    }])

    with _preserved_lambda_durable_state(_ld):
        _ld.load_persisted_state({"executions": {arn: rec}})
        with _ld._resume_lock:
            entries = [e for e in _ld._resume_queue if e[1] == arn]
        assert entries, "no resume entry queued after restore"
        assert any(acct == "000000000000" and region == "us-west-2"
                   for _t, _a, acct, region in entries)


def test_lambda_durable_restore_rebuilds_non_default_account_records():
    """Restore must rebuild callback indexes and timers for every persisted
    account, not just the account in the import-time request context."""
    from ministack.core.responses import AccountScopedDict
    from ministack.services import lambda_durable as _ld

    account_id = "111111111111"
    region = "us-west-2"
    arn = f"arn:aws:lambda:{region}:{account_id}:function:restore-cross:$LATEST/durable-execution/" \
          "33333333333333333333333333333333/44444444444444444444444444444444"
    cb_op_id = "crosscbaaaaaaaaaaaaaaaaaaaaaaaaa"
    wait_op_id = "crosswaitaaaaaaaaaaaaaaaaaaaaaa"
    now = _ld._now()
    rec = _durable_restore_record(arn, [
        {"Id": cb_op_id, "Type": "CALLBACK", "Status": "STARTED",
         "CallbackDetails": {"CallbackId": cb_op_id,
                             "TimeoutDeadline": now + 300}},
        {"Id": wait_op_id, "Type": "WAIT", "Status": "STARTED",
         "WaitDetails": {"ScheduledEndTimestamp": now + 3600, "Duration": 3600}},
    ])
    executions = AccountScopedDict.from_dict({(account_id, arn): rec})
    original_account = get_account_id()
    original_region = get_region()

    with _preserved_lambda_durable_state(_ld):
        try:
            _ld.load_persisted_state({"executions": executions})
            set_request_account_id(account_id)
            set_request_region(region)
            assert _ld._callback_index[cb_op_id] == (arn, cb_op_id)
            target, op, err = _ld._resolve_callback(cb_op_id)
            assert err is None
            assert target is rec
            assert op["Id"] == cb_op_id
            with _ld._resume_lock:
                entries = [e for e in _ld._resume_queue if e[1] == arn]
            assert entries, "no resume entry queued after restore"
            assert any(acct == account_id and queued_region == region
                       for _t, _a, acct, queued_region in entries)
        finally:
            set_request_account_id(original_account)
            set_request_region(original_region)


def test_lambda_durable_restore_callback_index_is_account_scoped():
    """Same CallbackId in two accounts must remain resolvable after restore."""
    from ministack.core.responses import AccountScopedDict
    from ministack.services import lambda_durable as _ld

    account_a = "111111111111"
    account_b = "222222222222"
    region = "us-west-2"
    cb_op_id = "samecbaaaaaaaaaaaaaaaaaaaaaaaaa"
    now = _ld._now()
    arn_a = f"arn:aws:lambda:{region}:{account_a}:function:restore-a:$LATEST/durable-execution/" \
            "55555555555555555555555555555555/66666666666666666666666666666666"
    arn_b = f"arn:aws:lambda:{region}:{account_b}:function:restore-b:$LATEST/durable-execution/" \
            "77777777777777777777777777777777/88888888888888888888888888888888"
    rec_a = _durable_restore_record(arn_a, [{
        "Id": cb_op_id, "Type": "CALLBACK", "Status": "STARTED",
        "CallbackDetails": {"CallbackId": cb_op_id,
                            "TimeoutDeadline": now + 300},
    }])
    rec_b = _durable_restore_record(arn_b, [{
        "Id": cb_op_id, "Type": "CALLBACK", "Status": "STARTED",
        "CallbackDetails": {"CallbackId": cb_op_id,
                            "TimeoutDeadline": now + 300},
    }])
    executions = AccountScopedDict.from_dict({
        (account_a, arn_a): rec_a,
        (account_b, arn_b): rec_b,
    })

    original_account = get_account_id()
    original_region = get_region()
    with _preserved_lambda_durable_state(_ld):
        try:
            _ld.load_persisted_state({"executions": executions})

            set_request_account_id(account_a)
            set_request_region(region)
            target, op, err = _ld._resolve_callback(cb_op_id)
            assert err is None
            assert target is rec_a
            assert op["Id"] == cb_op_id

            set_request_account_id(account_b)
            set_request_region(region)
            target, op, err = _ld._resolve_callback(cb_op_id)
            assert err is None
            assert target is rec_b
            assert op["Id"] == cb_op_id
        finally:
            set_request_account_id(original_account)
            set_request_region(original_region)


def test_lambda_durable_restore_skips_non_running_executions():
    """SUCCEEDED/FAILED/STOPPED executions must NOT be re-armed (they would
    pin a function arn that may not exist anymore) and their callbacks must
    NOT be re-indexed."""
    from ministack.services import lambda_durable as _ld
    arn_done = "arn:aws:lambda:us-east-1:000000000000:function:done-fn:$LATEST/durable-execution/" \
               "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee/ffffffffffffffffffffffffffffffff"
    cb_op_id = "donecbaaaaaaaaaaaaaaaaaaaaaaaaaa"
    rec = {
        "DurableExecutionArn": arn_done,
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:done-fn",
        "Status": "SUCCEEDED",
        "Operations": [
            {"Id": cb_op_id, "Type": "CALLBACK", "Status": "SUCCEEDED",
             "CallbackDetails": {"CallbackId": cb_op_id, "Result": "x"}},
        ],
        "History": [], "NextEventId": 1, "CheckpointToken": "tok",
        "InputPayload": "{}",
    }
    with _preserved_lambda_durable_state(_ld):
        _ld.load_persisted_state({"executions": {arn_done: rec}})
        # SUCCEEDED callback must NOT be indexed (only STARTED ones).
        assert cb_op_id not in _ld._callback_index


def test_lambda_durable_restore_malformed_arn_falls_back_and_continues(caplog):
    """One malformed restored ARN must not abort restore of the rest of the
    durable state. It falls back to the persisted account and boot region."""
    from ministack.core.responses import AccountScopedDict
    from ministack.services import lambda_durable as _ld

    account_id = "222222222222"
    arn = "not-a-durable-execution-arn"
    now = _ld._now()
    rec = _durable_restore_record(arn, [{
        "Id": "badwaitaaaaaaaaaaaaaaaaaaaaaaa",
        "Type": "WAIT",
        "Status": "STARTED",
        "WaitDetails": {"ScheduledEndTimestamp": now + 3600, "Duration": 3600},
    }])
    executions = AccountScopedDict.from_dict({(account_id, arn): rec})

    with _preserved_lambda_durable_state(_ld), caplog.at_level("WARNING"):
        _ld.load_persisted_state({"executions": executions})
        assert "Malformed DurableExecutionArn during restore" in caplog.text
        with _ld._resume_lock:
            entries = [e for e in _ld._resume_queue if e[1] == arn]
        assert entries, "no resume entry queued after malformed ARN restore"
        assert any(acct == account_id and region == "us-east-1"
                   for _t, _a, acct, region in entries)


# ---------------------------------------------------------------------------
# Edge-case coverage for the 7 ops in issue #670 — written so we can close
# the ticket with confidence rather than just on happy-path verification.
# ---------------------------------------------------------------------------

def test_lambda_durable_stop_on_terminal_returns_invalid_parameter(lam):
    """Per AWS docs ('Stops a running durable execution'), Stop on a
    non-running execution must return 400 InvalidParameterValueException —
    the only 4xx-class error the API documents for input failures."""
    from urllib.parse import quote
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        arn_q = quote(rec["DurableExecutionArn"], safe="/:$")
        code1, _ = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn_q}/stop", body={})
        assert code1 == 200
        code2, body2 = _raw_durable("POST", f"/2025-12-01/durable-executions/{arn_q}/stop", body={})
        assert code2 == 400, f"expected 400, got {code2}: {body2}"
        assert body2.get("__type") == "InvalidParameterValueException", body2
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_checkpoint_malformed_updates_rejected(lam):
    """A Checkpoint with garbage Updates (missing required fields, unknown
    Type) must 400, not 500 or silent accept."""
    from urllib.parse import quote
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        arn_q = quote(rec["DurableExecutionArn"], safe="/:$")
        # Missing Id, Type, Action.
        code, body = _raw_durable("POST",
            f"/2025-12-01/durable-executions/{arn_q}/checkpoint",
            body={"CheckpointToken": rec["CheckpointToken"],
                  "Updates": [{"banana": "split"}]})
        assert code == 400 or (code == 200 and body.get("NewExecutionState", {}).get("Operations") == []), \
            f"malformed update accepted as valid update: code={code} body={body}"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_checkpoint_unknown_op_type_rejected(lam):
    """Unknown Type (not in EXECUTION/CONTEXT/STEP/WAIT/CALLBACK/CHAINED_INVOKE)
    must not silently create an Op with that bogus Type."""
    from urllib.parse import quote
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        arn_q = quote(rec["DurableExecutionArn"], safe="/:$")
        code, body = _raw_durable("POST",
            f"/2025-12-01/durable-executions/{arn_q}/checkpoint",
            body={"CheckpointToken": rec["CheckpointToken"],
                  "Updates": [{"Id": "x" * 32, "Type": "NOT_A_REAL_TYPE",
                               "Action": "START"}]})
        # Either 400-reject, or the bogus type must not create a recognised op.
        if code == 200:
            ops = body["NewExecutionState"]["Operations"]
            bogus = [o for o in ops if o.get("Type") == "NOT_A_REAL_TYPE"]
            assert not bogus, "ministack silently created an Op with an invalid Type"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_list_pagination_max_items(lam):
    """Per AWS docs, ListDurableExecutionsByFunction uses MaxItems (not
    MaxResults) with 'Valid Range: Minimum 0, Maximum 1000'. Out-of-range
    must 400 with InvalidParameterValueException."""
    fname, _, _ = _create_durable_execution_directly(lam)
    try:
        # Out-of-range → 400 InvalidParameterValueException.
        code, body = _raw_durable("GET",
            f"/2025-12-01/functions/{fname}/durable-executions",
            query={"MaxItems": "9999999"})
        assert code == 400, f"expected 400, got {code}: {body}"
        assert body.get("__type") == "InvalidParameterValueException", body
        # MaxItems=1 with a single execution → still returns it.
        code, body = _raw_durable("GET",
            f"/2025-12-01/functions/{fname}/durable-executions",
            query={"MaxItems": "1"})
        assert code == 200, f"got {code}: {body}"
        assert len(body.get("DurableExecutions", [])) >= 1
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_get_history_pagination_marker(lam):
    """Per AWS docs, the Lambda pagination contract uses Marker (not
    NextToken) and MaxItems (not MaxResults). MaxItems > 1000 must 400."""
    from urllib.parse import quote
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        arn_q = quote(rec["DurableExecutionArn"], safe="/:$")
        code, body = _raw_durable("GET",
            f"/2025-12-01/durable-executions/{arn_q}/history",
            query={"MaxItems": "1"})
        assert code == 200, body
        assert "Events" in body
        code, body = _raw_durable("GET",
            f"/2025-12-01/durable-executions/{arn_q}/history",
            query={"MaxItems": "9999999"})
        assert code == 400, body
        assert body.get("__type") == "InvalidParameterValueException", body
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_get_execution_state_old_token_rejected(lam):
    """GetDurableExecutionState with a stale CheckpointToken must 400 —
    SDKs rely on this to detect they've been preempted."""
    from urllib.parse import quote
    fname, _, rec = _create_durable_execution_directly(lam)
    try:
        arn_q = quote(rec["DurableExecutionArn"], safe="/:$")
        original_token = rec["CheckpointToken"]
        # Rotate the token via a Checkpoint.
        code, body = _raw_durable("POST",
            f"/2025-12-01/durable-executions/{arn_q}/checkpoint",
            body={"CheckpointToken": original_token, "Updates": []})
        assert code == 200
        # Old token must now be rejected on GetState.
        code, body = _raw_durable("GET",
            f"/2025-12-01/durable-executions/{arn_q}/state",
            query={"CheckpointToken": original_token})
        assert code == 400, f"stale token accepted: code={code} body={body}"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_get_unknown_arn_404(lam):
    """GetDurableExecution with a syntactically-valid but unknown ARN must
    return 404 (ResourceNotFoundException), not 500."""
    fake = ("arn:aws:lambda:us-east-1:000000000000:function:does-not-exist:"
            "$LATEST/durable-execution/" + ("a" * 32) + "/" + ("b" * 32))
    from urllib.parse import quote
    code, body = _raw_durable("GET", f"/2025-12-01/durable-executions/{quote(fake, safe='/:$')}")
    assert code == 404, f"expected 404, got {code}: {body}"


def test_lambda_durable_create_function_durable_config_round_trip_with_update(lam):
    """DurableConfig must survive UpdateFunctionConfiguration that touches
    unrelated fields (timeout, memory)."""
    import base64 as _b64

    fname = f"dur-upd-{_uuid_mod.uuid4().hex[:8]}"
    try:
        lam.delete_function(FunctionName=fname)
    except Exception:
        pass
    zip_b64 = _b64.b64encode(_make_zip("def handler(e,c): return e")).decode()
    code, _ = _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname, "Runtime": "python3.12", "Role": _LAMBDA_ROLE,
        "Handler": "index.handler", "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"ExecutionTimeout": 900},
    })
    assert code == 201
    try:
        # Touch unrelated config.
        lam.update_function_configuration(FunctionName=fname, Timeout=60, MemorySize=256)
        code, body = _raw_durable("GET", f"/2015-03-31/functions/{fname}")
        assert body["Configuration"].get("DurableConfig") == {"ExecutionTimeout": 900, "RetentionPeriodInDays": 14}, \
            f"DurableConfig lost after Update: {body['Configuration'].get('DurableConfig')}"
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# X-Ray active tracing — _X_AMZN_TRACE_ID injection per invocation.
#
# Real AWS injects this env var into the runtime when TracingConfig.Mode is
# Active; the aws-xray-sdk reads it per-segment via os.getenv() and raises
# "Missing AWS Lambda trace data for X-Ray" on absence. The warm Python
# executor is the default for python3.* runtimes, so these tests pin its
# behavior end-to-end. AWS RIE (the docker executor) does NOT support X-Ray
# upstream, so the corresponding "supported here" guarantee is warm/local/
# provided only.
# ---------------------------------------------------------------------------

_XRAY_TRACE_HEADER_RE = (
    r"^Root=1-[0-9a-f]{8}-[0-9a-f]{24};Parent=[0-9a-f]{16};Sampled=1$"
)

_XRAY_ECHO_HANDLER = (
    "import os\n"
    "def handler(event, context):\n"
    "    return {'trace_id': os.environ.get('_X_AMZN_TRACE_ID', '<UNSET>')}\n"
)


def _create_xray_fn(lam, name: str, mode: str) -> None:
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_XRAY_ECHO_HANDLER)},
        TracingConfig={"Mode": mode},
    )


def _invoke_trace_id(lam, name: str) -> str:
    resp = lam.invoke(FunctionName=name, Payload=b"{}")
    return json.loads(resp["Payload"].read())["trace_id"]


def test_lambda_xray_active_injects_trace_id(lam):
    """TracingConfig.Mode=Active → handler sees a properly-formatted
    _X_AMZN_TRACE_ID (`Root=1-<8hex>-<24hex>;Parent=<16hex>;Sampled=1`)."""
    import re as _re

    fname = f"xray-active-{_uuid_mod.uuid4().hex[:8]}"
    _create_xray_fn(lam, fname, "Active")
    try:
        trace_id = _invoke_trace_id(lam, fname)
        assert _re.match(_XRAY_TRACE_HEADER_RE, trace_id), trace_id
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_xray_passthrough_does_not_set_trace_id(lam):
    """TracingConfig.Mode=PassThrough (default) → no _X_AMZN_TRACE_ID. The
    AWS X-Ray SDK opts itself out when the env var is absent, which is the
    expected behavior for non-Active functions."""
    fname = f"xray-pt-{_uuid_mod.uuid4().hex[:8]}"
    _create_xray_fn(lam, fname, "PassThrough")
    try:
        assert _invoke_trace_id(lam, fname) == "<UNSET>"
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_xray_active_fresh_id_per_invocation(lam):
    """Each invocation gets a distinct trace ID — the warm worker's
    persistent subprocess must NOT cache the env var across invocations.
    AWS contract: every Lambda invocation is a new root segment."""
    import re as _re

    fname = f"xray-fresh-{_uuid_mod.uuid4().hex[:8]}"
    _create_xray_fn(lam, fname, "Active")
    try:
        t1 = _invoke_trace_id(lam, fname)
        t2 = _invoke_trace_id(lam, fname)
        assert _re.match(_XRAY_TRACE_HEADER_RE, t1), t1
        assert _re.match(_XRAY_TRACE_HEADER_RE, t2), t2
        assert t1 != t2, f"Trace ID was reused: {t1}"
    finally:
        try:
            lam.delete_function(FunctionName=fname)
        except Exception:
            pass


def test_lambda_xray_does_not_leak_across_functions(lam):
    """Active on function A must not leave _X_AMZN_TRACE_ID set when
    function B (PassThrough) runs afterward — verifies the worker bootstrap
    clears the env var when no trace ID is injected for the call."""
    fa = f"xray-leak-a-{_uuid_mod.uuid4().hex[:8]}"
    fb = f"xray-leak-b-{_uuid_mod.uuid4().hex[:8]}"
    _create_xray_fn(lam, fa, "Active")
    _create_xray_fn(lam, fb, "PassThrough")
    try:
        # Prime A so its worker has _X_AMZN_TRACE_ID in os.environ.
        _invoke_trace_id(lam, fa)
        # B must not see the env var from A's invocation.
        assert _invoke_trace_id(lam, fb) == "<UNSET>"
    finally:
        for f in (fa, fb):
            try:
                lam.delete_function(FunctionName=f)
            except Exception:
                pass


def test_xray_trace_id_helper_unit():
    """Direct unit test of the helper used by all executors."""
    import re as _re

    from ministack.services.lambda_svc import _xray_trace_id_for_invocation

    # PassThrough / missing → None
    assert _xray_trace_id_for_invocation({}) is None
    assert _xray_trace_id_for_invocation({"TracingConfig": {"Mode": "PassThrough"}}) is None
    # Active → synthesizes proper format
    h = _xray_trace_id_for_invocation({"TracingConfig": {"Mode": "Active"}})
    assert _re.match(_XRAY_TRACE_HEADER_RE, h), h
    # Inbound header propagates regardless of mode (chained Lambda → Lambda
    # invocation: parent's trace ID stitches into child via header).
    inbound = "Root=1-12345678-aaaabbbbccccddddeeeeffff;Parent=1111222233334444;Sampled=1"
    assert _xray_trace_id_for_invocation({}, inbound) == inbound
    assert _xray_trace_id_for_invocation({"TracingConfig": {"Mode": "Active"}}, inbound) == inbound


# ---------------------------------------------------------------------------
# Layer / code zip extraction preserves unix mode bits — issue #888. AWS keeps
# layer file permissions; the +x on /opt/bin tools and bundled binaries must
# survive extraction (ZipFile.extractall drops them).
# ---------------------------------------------------------------------------


def test_extract_zip_preserves_executable_bit():
    import tempfile

    from ministack.services.lambda_svc import _extract_zip_preserving_mode

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        exe = zipfile.ZipInfo("bin/tool")
        exe.external_attr = 0o755 << 16
        zf.writestr(exe, "#!/bin/sh\necho hi\n")
        mod = zipfile.ZipInfo("python/mymod.py")
        mod.external_attr = 0o644 << 16
        zf.writestr(mod, "X = 1\n")
    buf.seek(0)

    dest = tempfile.mkdtemp()
    with zipfile.ZipFile(buf) as zf:
        _extract_zip_preserving_mode(zf, dest)

    tool_mode = os.stat(os.path.join(dest, "bin/tool")).st_mode & 0o777
    assert tool_mode == 0o755, f"executable bit dropped: {oct(tool_mode)}"
    assert os.stat(os.path.join(dest, "python/mymod.py")).st_mode & 0o777 == 0o644


def test_extract_zip_windows_zip_keeps_default_mode():
    """Windows-created zips (PowerShell Compress-Archive) carry no unix mode
    (external_attr high bits = 0) — we must NOT chmod them to 0, which would
    make the extracted files unreadable."""
    import tempfile

    from ministack.services.lambda_svc import _extract_zip_preserving_mode

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("python/winmod.py", "Y = 2\n")  # external_attr defaults to 0
    buf.seek(0)

    dest = tempfile.mkdtemp()
    with zipfile.ZipFile(buf) as zf:
        _extract_zip_preserving_mode(zf, dest)

    mode = os.stat(os.path.join(dest, "python/winmod.py")).st_mode & 0o777
    assert mode != 0, "file left unreadable (chmod 0) on a windows-style zip"


def test_lambda_local_executor_site_packages_layer(lam):
    """Local executor exposes <layer>/python/lib/python*/site-packages as a
    *site directory* (AWS's documented semantics), so pip-style (`pip install
    -t`) dependency layers import — including `.pth`-driven paths, which require
    `site.addsitedir` rather than a plain `sys.path.insert` (#888)."""
    sp = "python/lib/python3.12/site-packages"
    lbuf = io.BytesIO()
    with zipfile.ZipFile(lbuf, "w") as z:
        # regular package directly in site-packages
        z.writestr(f"{sp}/sitelib888.py", "def hi():\n    return 'sp-ok'\n")
        # a .pth file that adds a sibling dir — only resolves via site.addsitedir
        z.writestr(f"{sp}/extra888.pth", "vendored888\n")
        z.writestr(f"{sp}/vendored888/pthmod888.py", "def hi():\n    return 'pth-ok'\n")
    lv = lam.publish_layer_version(
        LayerName="sp-layer-888", Content={"ZipFile": lbuf.getvalue()},
        CompatibleRuntimes=["python3.12"])
    fbuf = io.BytesIO()
    with zipfile.ZipFile(fbuf, "w") as z:
        z.writestr("index.py",
                   "import sitelib888, pthmod888\n"
                   "def handler(e, c):\n"
                   "    return {'sp': sitelib888.hi(), 'pth': pthmod888.hi()}\n")
    lam.create_function(
        FunctionName="sp-fn-888", Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r", Handler="index.handler",
        Code={"ZipFile": fbuf.getvalue()}, Layers=[lv["LayerVersionArn"]])
    resp = lam.invoke(FunctionName="sp-fn-888", Payload=b"{}")
    assert "FunctionError" not in resp, resp
    payload = json.loads(resp["Payload"].read())
    assert payload["sp"] == "sp-ok"
    assert payload["pth"] == "pth-ok"


def test_lambda_durable_resume_captures_region_and_account():
    """B1: schedule_resume must capture the caller's account+region into the
    resume queue so the background resume thread (which has no request
    contextvars) re-establishes the right tenant scope. Without it, durable
    executions in a non-default region/account never resume. In-process."""
    from ministack.core.responses import _request_account_id, _request_region
    from ministack.services import lambda_durable as d

    tok_a = _request_account_id.set("111111111111")
    tok_r = _request_region.set("eu-west-1")
    saved = list(d._resume_queue)
    arn = "arn:aws:lambda:eu-west-1:111111111111:function:durfn/exec/abc123"
    try:
        d._resume_queue.clear()
        d._executions[arn] = {
            "DurableExecutionArn": arn,
            "FunctionArn": "arn:aws:lambda:eu-west-1:111111111111:function:durfn",
            "Status": "RUNNING",
            "InputPayload": "{}",
            "CheckpointToken": "tok",
            "Operations": [{
                "Type": "WAIT", "Status": "STARTED",
                "WaitDetails": {"ScheduledEndTimestamp": d._now() + 3600},
            }],
            "History": [],
            "NextEventId": 1,
        }
        assert d.schedule_resume(arn) is True
        when, q_arn, acct, region = d._resume_queue[0]
        assert q_arn == arn
        assert acct == "111111111111"
        assert region == "eu-west-1"
    finally:
        d._resume_queue.clear()
        d._resume_queue.extend(saved)
        d._executions._data.pop(("111111111111", arn), None)
        _request_account_id.reset(tok_a)
        _request_region.reset(tok_r)


# ---------------------------------------------------------------------------
# Durable execution: parity with how AWS runs, retries and resumes a durable
# function.
#   https://docs.aws.amazon.com/lambda/latest/api/API_DurableConfig.html
#   https://docs.aws.amazon.com/lambda/latest/dg/durable-execution-sdk-retries.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_Operation.html
#   https://docs.aws.amazon.com/lambda/latest/api/API_StepDetails.html
# ---------------------------------------------------------------------------

_DURABLE_TEST_ARN_PREFIX = "arn:aws:lambda:us-east-1:000000000000:function:"


def _durable_test_record(fn_name: str, version: str = "$LATEST",
                         operations: list[dict] | None = None) -> dict:
    arn = (f"{_DURABLE_TEST_ARN_PREFIX}{fn_name}:{version}/durable-execution/"
           f"{_uuid_mod.uuid4().hex}/{_uuid_mod.uuid4().hex}")
    return {
        "DurableExecutionArn": arn,
        "DurableExecutionName": "run",
        "FunctionArn": f"{_DURABLE_TEST_ARN_PREFIX}{fn_name}",
        "Version": version,
        "Status": "RUNNING",
        "StartTimestamp": time.time(),
        "Operations": operations or [],
        "History": [], "NextEventId": 1, "CheckpointToken": "tok-original",
        "InputPayload": "{}",
    }


def _durable_test_function(fn_name: str) -> dict:
    def _cfg(version):
        return {"FunctionName": fn_name, "Version": version,
                "FunctionArn": f"{_DURABLE_TEST_ARN_PREFIX}{fn_name}",
                "Runtime": "python3.12", "Handler": "index.handler",
                "DurableConfig": {"ExecutionTimeout": 3600}}
    return {"config": _cfg("$LATEST"), "versions": {"1": {"config": _cfg("1")}}}


def test_lambda_durable_config_execution_timeout_alone_enables_durable(lam):
    """AWS's DurableConfig has ExecutionTimeout and RetentionPeriodInDays and
    no Enabled field, so SDKs never send one. A function created with
    ExecutionTimeout alone must start a durable execution on invoke."""
    import base64 as _b64
    fname = f"durable-to-{_uuid_mod.uuid4().hex[:8]}"
    zip_b64 = _b64.b64encode(_make_zip("def handler(e,c): return e")).decode()
    code, _ = _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname, "Runtime": "python3.12", "Role": _LAMBDA_ROLE,
        "Handler": "index.handler", "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"ExecutionTimeout": 60, "RetentionPeriodInDays": 1},
    })
    assert code == 201
    try:
        req = urllib.request.Request(
            f"{_ms_endpoint()}/2015-03-31/functions/{fname}:$LATEST/invocations",
            method="POST", data=b"{}", headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as r:
            arn = r.headers.get("X-Amz-Durable-Execution-Arn")
            r.read()
        assert arn and "/durable-execution/" in arn
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_create_function_defaults_durable_retention_to_14_days(lam):
    """RetentionPeriodInDays left out of CreateFunction's DurableConfig reads back as 14."""
    fname = f"durable-ret-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": _make_zip("def handler(e,c): return e")},
                        DurableConfig={"ExecutionTimeout": 60})
    try:
        assert lam.get_function_configuration(FunctionName=fname)["DurableConfig"] == {
            "ExecutionTimeout": 60, "RetentionPeriodInDays": 14}
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_async_invoke_settles_execution(lam):
    """An Event (async) invoke of a durable function must settle the
    execution from the handler's durable status, as the sync path does.
    Before the fix the async path ignored it and the run stayed RUNNING."""
    import base64 as _b64
    fname = f"durable-async-{_uuid_mod.uuid4().hex[:8]}"
    src = ("def handler(e,c):\n"
           "    return {'Status': 'SUCCEEDED', 'Result': '\"done\"'}\n")
    zip_b64 = _b64.b64encode(_make_zip(src)).decode()
    code, _ = _raw_durable("POST", "/2015-03-31/functions", body={
        "FunctionName": fname, "Runtime": "python3.12", "Role": _LAMBDA_ROLE,
        "Handler": "index.handler", "Code": {"ZipFile": zip_b64},
        "DurableConfig": {"ExecutionTimeout": 60},
    })
    assert code == 201
    try:
        req = urllib.request.Request(
            f"{_ms_endpoint()}/2015-03-31/functions/{fname}:$LATEST/invocations",
            method="POST", data=b"{}",
            headers={"Content-Type": "application/json",
                     "X-Amz-Invocation-Type": "Event"})
        with urllib.request.urlopen(req) as r:
            assert r.getcode() == 202
            arn = r.headers.get("X-Amz-Durable-Execution-Arn")
            r.read()
        assert arn, "async invoke must return the durable execution ARN"
        from urllib.parse import quote
        status = None
        for _ in range(100):
            _, body = _raw_durable(
                "GET", f"/2025-12-01/durable-executions/{quote(arn, safe='')}")
            status = body.get("Status")
            if status != "RUNNING":
                break
            time.sleep(0.1)
        assert status == "SUCCEEDED"
        assert body.get("Result") == '"done"'
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_durable_resume_runs_the_version_the_execution_started_on():
    """AWS pins a durable execution to the function version it started on,
    so a deploy cannot change a run halfway through. The resume scheduler
    must re-invoke that version, not $LATEST."""
    from ministack.services import lambda_durable as _ld
    from ministack.services import lambda_svc as _ls
    fname = f"pin-{_uuid_mod.uuid4().hex[:8]}"
    func = _durable_test_function(fname)
    rec = _durable_test_record(fname, version="1", operations=[{
        "Id": "w1", "Type": "WAIT", "Status": "STARTED",
        "WaitDetails": {"ScheduledEndTimestamp": time.time() - 1}}])
    ran = []

    def _fake_execute(f, event):
        ran.append((f.get("config") or f)["Version"])
        return {"body": {"Status": "SUCCEEDED", "Result": "1"}}

    _ls._functions[fname] = func
    try:
        with _preserved_lambda_durable_state(_ld), \
                patch.object(_ls, "_execute_function", _fake_execute):
            _ld._executions[rec["DurableExecutionArn"]] = rec
            _ld._resume_execution(rec["DurableExecutionArn"])
        assert ran == ["1"]
    finally:
        _ls._functions.pop(fname, None)


def test_invoke_rie_does_not_resend_an_event_the_runtime_received():
    """When the runtime exits mid-invoke the RIE drops the connection. The
    event was delivered, so re-POSTing it runs the handler a second time with
    a stale payload (for a durable function, a stale CheckpointToken that
    fails the whole execution). Only undelivered requests may be retried."""
    import http.client

    from ministack.services.lambda_svc import _invoke_rie

    class _Container:
        status = "running"
        attrs = {"NetworkSettings": {"Networks": {}}}
        ports = {"8080/tcp": [{"HostPort": "12345"}]}

        def reload(self):
            pass

        def logs(self, **_kw):
            # What RIE logs when the runtime exits mid-invoke.
            return (b"START RequestId: r1 Version: $LATEST\n"
                    b"[WARNING] (rapid) First fatal error stored in appctx: Runtime.ExitError\n"
                    b"[ERROR] (rapid) Invoke failed error=Runtime exited with error: "
                    b"exit status 1 InvokeID=r1\n")

    calls = []

    def _urlopen(req, timeout=None):
        calls.append(1)
        raise http.client.RemoteDisconnected("Remote end closed connection")

    with patch("urllib.request.urlopen", _urlopen):
        result = _invoke_rie(_Container(), {"k": "v"}, timeout=1, request_id="r1")
    assert len(calls) == 1
    assert result["error"] is True
    assert result["body"]["errorType"] == "Runtime.ExitError"
    assert result["body"]["errorMessage"] == \
        "RequestId: r1 Error: Runtime exited with error: exit status 1"


def test_invoke_rie_retries_until_the_runtime_is_listening():
    """The startup case the retry loop exists for: a connection that fails
    before the RIE received the event is retried."""
    from ministack.services.lambda_svc import _invoke_rie

    class _Container:
        status = "running"
        attrs = {"NetworkSettings": {"Networks": {}}}
        ports = {"8080/tcp": [{"HostPort": "12345"}]}

        def reload(self):
            pass

        def logs(self, **_kw):
            return b""

    class _Resp:
        headers = {}

        def read(self):
            return b'{"ok": true}'

    calls = []

    def _urlopen(req, timeout=None):
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionRefusedError()
        return _Resp()

    with patch("urllib.request.urlopen", _urlopen):
        result = _invoke_rie(_Container(), {}, timeout=1, request_id="r1")
    assert len(calls) == 3
    assert result["body"] == {"ok": True}


def test_lambda_durable_failed_invocation_is_retried_with_replay():
    """A runtime crash, out-of-memory or timeout fails the invocation, not
    the execution: Lambda retries the invocation and the SDK replays from the
    last checkpoint, until the execution timeout. The execution stays RUNNING,
    a retry is queued, and the retry gets a fresh CheckpointToken."""
    from ministack.services import lambda_durable as _ld
    from ministack.services import lambda_svc as _ls
    fname = f"crash-{_uuid_mod.uuid4().hex[:8]}"
    func = _durable_test_function(fname)
    rec = _durable_test_record(fname, version="1")
    arn = rec["DurableExecutionArn"]
    seen_tokens = []

    def _crash(f, event):
        seen_tokens.append(event["CheckpointToken"])
        return {"body": {"errorType": "Runtime.ExitError",
                         "errorMessage": "exit status 1"}, "error": True}

    _ls._functions[fname] = func
    try:
        with _preserved_lambda_durable_state(_ld), \
                patch.object(_ls, "_execute_function", _crash):
            _ld._executions[arn] = rec
            _ls.invoke_durable_resume(fname, arn, {}, version="1")
            assert rec["Status"] == "RUNNING"
            with _ld._resume_lock:
                queued = [e for e in _ld._resume_queue if e[1] == arn]
            assert queued, "a failed invocation must queue a retry"
            # The retry fires: it must carry a new token, not the old one.
            rec["InvocationRetryAt"] = time.time() - 1
            _ld._resume_execution(arn)
        assert len(seen_tokens) == 2
        assert seen_tokens[0] != seen_tokens[1]
    finally:
        _ls._functions.pop(fname, None)


def test_lambda_durable_failed_invocation_past_execution_timeout_times_out():
    """Invocation retries stop at the execution timeout, which ends the
    execution as TIMED_OUT rather than retrying forever."""
    from ministack.services import lambda_durable as _ld
    from ministack.services import lambda_svc as _ls
    fname = f"crash-to-{_uuid_mod.uuid4().hex[:8]}"
    func = _durable_test_function(fname)
    rec = _durable_test_record(fname, version="1")
    rec["_TimeoutDeadline"] = time.time() - 1  # ExecutionTimeout already passed
    arn = rec["DurableExecutionArn"]

    def _crash(f, event):
        return {"body": {"errorType": "Runtime.ExitError"}, "error": True}

    _ls._functions[fname] = func
    try:
        with _preserved_lambda_durable_state(_ld), \
                patch.object(_ls, "_execute_function", _crash):
            _ld._executions[arn] = rec
            _ls.invoke_durable_resume(fname, arn, {}, version="1")
            assert rec.get("InvocationRetryAt") is not None
            _ld._resume_execution(arn)  # the retry fires after the deadline
            assert rec["Status"] == "TIMED_OUT"
    finally:
        _ls._functions.pop(fname, None)


def test_lambda_durable_step_retry_counts_attempts_and_waits_pending():
    """A RETRY checkpoint ends an attempt: the step goes PENDING until
    NextAttemptTimestamp, then READY, and StepDetails.Attempt counts the
    attempt so the SDK's retryStrategy(error, attempt) sees it grow. The
    RETRY payload (waitForCondition's state) is kept for the next attempt."""
    from ministack.services import lambda_durable as _ld
    from ministack.services import lambda_svc as _ls
    with _preserved_lambda_durable_state(_ld):
        rec = _ld.create_execution_for_invoke(
            f"{_DURABLE_TEST_ARN_PREFIX}retry-fn", "$LATEST", "{}")
        arn = rec["DurableExecutionArn"]

        def _checkpoint(update):
            status, _, body = _ld.handle_checkpoint(arn, json.dumps({
                "CheckpointToken": rec["CheckpointToken"], "Updates": [update],
            }).encode())
            assert status == 200, body

        step = {"Id": "s1", "Type": "STEP", "Name": "flaky"}
        _checkpoint({**step, "Action": "START"})
        _checkpoint({**step, "Action": "RETRY", "Payload": '{"checks": 1}',
                     "StepOptions": {"NextAttemptDelaySeconds": 1}})
        op = next(o for o in rec["Operations"] if o["Id"] == "s1")
        assert op["Status"] == "PENDING"
        assert op["StepDetails"]["Attempt"] == 1
        assert op["StepDetails"]["Result"] == '{"checks": 1}'

        op["StepDetails"]["NextAttemptTimestamp"] = time.time() - 1
        with patch.object(_ls, "invoke_durable_resume", lambda *a, **k: None):
            _ld._resume_execution(arn)
        assert op["Status"] == "READY"

        _checkpoint({**step, "Action": "START"})
        _checkpoint({**step, "Action": "RETRY",
                     "StepOptions": {"NextAttemptDelaySeconds": 1}})
        assert op["StepDetails"]["Attempt"] == 2


def test_lambda_durable_restore_replays_an_invocation_cut_off_by_shutdown():
    """An execution whose invocation was still running when ministack stopped
    has no timer to re-arm (its step is READY or STARTED). Lambda retries an
    interrupted invocation, so restore must queue a replay for it."""
    from ministack.services import lambda_durable as _ld
    arn = (f"{_DURABLE_TEST_ARN_PREFIX}cut-fn:$LATEST/durable-execution/"
           "abababababababababababababababab/cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd")
    rec = _durable_restore_record(arn, [{
        "Id": "s1", "Type": "STEP", "Status": "READY",
        "StepDetails": {"Attempt": 3}}])
    with _preserved_lambda_durable_state(_ld):
        _ld.load_persisted_state({"executions": {arn: rec}})
        with _ld._resume_lock:
            entries = [e for e in _ld._resume_queue if e[1] == arn]
        assert entries, "an interrupted invocation must be replayed after restore"
        assert min(t for t, *_ in entries) <= time.time() + 1

def test_rewrite_host_for_container_rewrites_localhost():
    from ministack.services.lambda_svc import _rewrite_host_for_container as rw
    assert rw("http://localhost:4566/_ministack/cfn-response/tok") == \
        "http://host.docker.internal:4566/_ministack/cfn-response/tok"
    assert rw("http://127.0.0.1:4566/x") == "http://host.docker.internal:4566/x"
    # Explicit Docker-network hostnames and empty values are left untouched.
    assert rw("http://ministack:4566/x") == "http://ministack:4566/x"
    assert rw("http://host.docker.internal:4566/x") == "http://host.docker.internal:4566/x"
    assert rw("") == ""


def test_invoke_rie_rewrites_custom_resource_response_url():
    """Regression for #1149: a docker-executed custom resource's ResponseURL
    (default localhost) must be rewritten to host.docker.internal before the
    event is POSTed to the RIE, or the callback hits the container itself and
    the stack hangs to ServiceTimeout."""
    from ministack.services.lambda_svc import _invoke_rie

    class _FakeContainer:
        status = "running"
        attrs = {"NetworkSettings": {"Networks": {}}}
        ports = {"8080/tcp": [{"HostPort": "12345"}]}

        def reload(self):
            pass

        def logs(self, **_kw):
            return b""

    class _FakeResp:
        headers = {}

        def read(self):
            return json.dumps({"Status": "SUCCESS"}).encode()

    captured = {}

    def _fake_urlopen(req, timeout=None):
        captured["body"] = json.loads(req.data.decode())
        return _FakeResp()

    event = {
        "RequestType": "Create",
        "ResponseURL": "http://localhost:4566/_ministack/cfn-response/tok",
        "ResourceProperties": {},
    }
    with patch("urllib.request.urlopen", _fake_urlopen):
        _invoke_rie(_FakeContainer(), event, timeout=5, request_id="request-1")

    assert captured["body"]["ResponseURL"] == \
        "http://host.docker.internal:4566/_ministack/cfn-response/tok"
    # The caller's event dict must not be mutated in place.
    assert event["ResponseURL"] == "http://localhost:4566/_ministack/cfn-response/tok"


# ---------------------------------------------------------------------------
# RIE invoke — an init failure is terminal, a cold start is not
# ---------------------------------------------------------------------------


class _RieFakeContainer:
    """Minimal docker-py container stand-in for the RIE invoke path."""

    status = "running"
    attrs = {"NetworkSettings": {"Networks": {}}}
    ports = {"8080/tcp": [{"HostPort": "12345"}]}

    def reload(self):
        pass

    def logs(self, **_kw):
        return b"[ERROR] Runtime.ImportModuleError"


_INIT_ERROR_PAYLOAD = {
    "errorMessage": "Unable to import module 'index': No module named 'missing_dep'",
    "errorType": "Runtime.ImportModuleError",
    "requestId": "",
    "stackTrace": [],
}


def _rie_init_error(url):
    """The 502 AWS RIE answers with when the handler module will not import."""
    return _urlerr.HTTPError(
        url,
        502,
        "Bad Gateway",
        {"Lambda-Runtime-Function-Error-Type": "Runtime.ImportModuleError"},
        io.BytesIO(json.dumps(_INIT_ERROR_PAYLOAD).encode()),
    )


@pytest.mark.parametrize(
    "exc,retryable",
    [
        (_urlerr.HTTPError("http://x", 502, "Bad Gateway", {}, io.BytesIO(b"{}")), False),
        (TimeoutError("timed out"), False),
        (_urlerr.URLError(ConnectionRefusedError(111, "Connection refused")), True),
        (_urlerr.URLError(TimeoutError("connect timed out")), True),
        (ConnectionResetError(104, "Connection reset by peer"), True),
        (OSError("no route to host"), True),
    ],
)
def test_rie_failure_is_retryable_classification(exc, retryable):
    """Only a connection-level failure means the container is still coming up."""
    from ministack.services.lambda_svc import _rie_failure_is_retryable

    assert _rie_failure_is_retryable(exc) is retryable


def test_invoke_rie_reports_an_init_error_instead_of_retrying_it():
    """A reported init error is terminal: one request, and the payload survives.

    RIE answers a failed INIT with a 502 — an `HTTPError`, which is a subclass
    of `URLError` and so used to land in the connection-refused retry arm. Every
    retry re-ran INIT and failed identically, for `Timeout * 10 + 20` attempts.
    """
    from ministack.services.lambda_svc import _invoke_rie

    calls = []

    def _fake_urlopen(req, timeout=None):
        calls.append(req.full_url)
        raise _rie_init_error(req.full_url)

    started = time.time()
    with patch("urllib.request.urlopen", _fake_urlopen):
        # Timeout=900 is legal on AWS, and used to buy 9020 retries at 0.1s.
        result = _invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=900, request_id="request-1")
    elapsed = time.time() - started

    assert len(calls) == 1
    assert elapsed < 5
    assert result["error"] is True
    assert result["function_error"] == "Unhandled"
    assert result["body"] == _INIT_ERROR_PAYLOAD
    assert "Runtime.ImportModuleError" in result["log"]


def test_invoke_rie_still_retries_a_container_that_is_still_starting():
    """The cold-start retry stays: a refused connection is not a function error."""
    from ministack.services.lambda_svc import _invoke_rie

    calls = []

    class _FakeResp:
        headers = {}

        def read(self):
            return json.dumps({"ok": True}).encode()

    def _fake_urlopen(req, timeout=None):
        calls.append(req.full_url)
        if len(calls) < 3:
            raise _urlerr.URLError(ConnectionRefusedError(111, "Connection refused"))
        return _FakeResp()

    with patch("urllib.request.urlopen", _fake_urlopen):
        result = _invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=5, request_id="request-1")

    assert len(calls) == 3
    assert result["body"] == {"ok": True}
    assert "error" not in result


def test_invoke_rie_does_not_re_run_a_handler_that_timed_out():
    """A read timeout means the handler ran; re-POSTing it just runs it again."""
    from ministack.services.lambda_svc import _invoke_rie

    calls = []

    def _fake_urlopen(req, timeout=None):
        calls.append(req.full_url)
        raise TimeoutError("timed out")

    with patch("urllib.request.urlopen", _fake_urlopen):
        result = _invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=3, request_id="request-1")

    assert len(calls) == 1
    assert result["error"] is True
    assert result["function_error"] == "Unhandled"
    # The message and type the local and catch-all docker paths already emit.
    assert result["body"] == {
        "errorMessage": "Task timed out after 3.00 seconds",
        "errorType": "Sandbox.Timedout",
    }
    # Internal signal to _execute_function_docker: do not pool this container.
    assert result["timeout"] is True


def test_invoke_rie_reports_a_non_json_502_body():
    """A 502 whose body is not the RIE error payload still reports a function error.

    RIE answers a failed INIT with JSON, but a 502 can also come from something
    else in front of the port (a proxy, a half-written body). The fallback keeps
    the response shape and carries the header's error type when there is one.
    """
    from ministack.services.lambda_svc import _invoke_rie

    def _fake_urlopen(req, timeout=None):
        raise _urlerr.HTTPError(
            req.full_url, 502, "Bad Gateway",
            {"Lambda-Runtime-Function-Error-Type": "Runtime.InvalidEntrypoint"},
            io.BytesIO(b"<html>502 Bad Gateway</html>"),
        )

    with patch("urllib.request.urlopen", _fake_urlopen):
        result = _invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=3, request_id="request-1")

    assert result["error"] is True
    assert result["function_error"] == "Unhandled"
    assert result["body"]["errorType"] == "Runtime.InvalidEntrypoint"
    assert "502" in result["body"]["errorMessage"]
    assert "<html>502 Bad Gateway</html>" in result["body"]["errorMessage"]
    # Not a timeout — the container is answering, so it stays poolable.
    assert "timeout" not in result


def test_invoke_rie_non_json_502_without_an_error_type_header():
    """No error-type header either: the shape holds, with the generic type."""
    from ministack.services.lambda_svc import _invoke_rie

    def _fake_urlopen(req, timeout=None):
        raise _urlerr.HTTPError(
            req.full_url, 502, "Bad Gateway", {}, io.BytesIO(b"not json"),
        )

    with patch("urllib.request.urlopen", _fake_urlopen):
        result = _invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=3, request_id="request-1")

    assert result["body"] == {
        "errorMessage": "Lambda RIE returned HTTP 502: not json",
        "errorType": "Runtime.ExitError",
    }


def test_lambda_docker_timeout_recycles_the_container(monkeypatch):
    """A timed-out container is discarded, not handed to the next invocation.

    Its handler is still running inside the RIE, so pooling it would queue the
    next invocation behind a zombie. AWS terminates the execution environment
    on a timeout; this is the same bargain — the next call cold-starts.
    """
    from ministack.services import lambda_svc as lsvc

    name = f"lam-timeout-recycle-{_uuid_mod.uuid4().hex[:8]}"
    config = {
        "FunctionName": name,
        "Runtime": "python3.12",
        "Handler": "index.handler",
        "Timeout": 3,
        "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{name}",
    }
    spawned = []
    removed = []

    def _fake_spawn(*_a, **_kw):
        container = _RieFakeContainer()
        spawned.append(container)
        return container, None

    monkeypatch.setattr(lsvc, "LAMBDA_EXECUTOR", "docker")
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: object())
    monkeypatch.setattr(lsvc, "_ensure_reaper_thread", lambda: None)
    monkeypatch.setattr(lsvc, "_spawn_lambda_container", _fake_spawn)
    monkeypatch.setattr(lsvc, "_kill_pool_entry", lambda entry: removed.append(entry))

    def _fake_urlopen(req, timeout=None):
        raise TimeoutError("timed out")

    try:
        with patch("urllib.request.urlopen", _fake_urlopen):
            first = lsvc._execute_function_docker(
                {"config": config, "code_zip": b"zip"}, {}, "request-1",
            )
            second = lsvc._execute_function_docker(
                {"config": config, "code_zip": b"zip"}, {}, "request-1",
            )
    finally:
        lsvc._pool_kill_function("000000000000", name)

    for result in (first, second):
        assert result["error"] is True
        assert result["body"]["errorType"] == "Sandbox.Timedout"
        assert result["body"]["errorMessage"] == "Task timed out after 3.00 seconds"
        # The recycle signal is internal and must not reach the caller.
        assert "timeout" not in result

    # The reaper runs off the response path, so wait for it rather than racing.
    deadline = time.time() + 5
    while len(removed) < 2 and time.time() < deadline:
        time.sleep(0.05)

    assert len(spawned) == 2, "second invoke reused the timed-out container"
    assert spawned[0] is not spawned[1]
    assert len(removed) == 2, "timed-out containers were not torn down"


def test_invoke_rie_gives_up_on_an_unreachable_container(monkeypatch):
    """An endless refusal is bounded by the reconnect deadline, not by Timeout."""
    from ministack.services import lambda_svc as lsvc

    monkeypatch.setattr(lsvc, "_RIE_CONNECT_RETRY_SECONDS", 0.5)

    def _fake_urlopen(req, timeout=None):
        raise _urlerr.URLError(ConnectionRefusedError(111, "Connection refused"))

    started = time.time()
    with patch("urllib.request.urlopen", _fake_urlopen):
        result = lsvc._invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=900, request_id="request-1")
    elapsed = time.time() - started

    assert elapsed < 5
    assert result["error"] is True
    assert result["body"]["errorType"] == "Runtime.ExitError"


def test_lambda_invoke_returns_a_rie_init_error_to_the_caller(monkeypatch):
    """End to end: Invoke answers 200 + X-Amz-Function-Error, and answers now."""
    from ministack.services import lambda_svc as lsvc

    name = f"lam-init-error-{_uuid_mod.uuid4().hex[:8]}"
    config = {
        "FunctionName": name,
        "Runtime": "python3.12",
        "Handler": "index.handler",
        "Timeout": 900,
        "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{name}",
    }
    monkeypatch.setattr(lsvc, "LAMBDA_EXECUTOR", "docker")
    # Pin the docker branch: _get_docker_client() returning None (no daemon on
    # the runner) would silently fall back to the warm executor and test nothing.
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: object())
    monkeypatch.setattr(lsvc, "_ensure_reaper_thread", lambda: None)
    monkeypatch.setattr(
        lsvc, "_spawn_lambda_container", lambda *_a, **_kw: (_RieFakeContainer(), None)
    )
    monkeypatch.setattr(lsvc, "_emit_lambda_metrics", lambda *a, **kw: None)
    monkeypatch.setitem(
        lsvc._functions, name,
        {"config": config, "code_zip": b"zip", "versions": {}},
    )

    def _fake_urlopen(req, timeout=None):
        raise _rie_init_error(req.full_url)

    started = time.time()
    try:
        with patch("urllib.request.urlopen", _fake_urlopen):
            status, headers, body = asyncio.run(lsvc._invoke(name, {}, {}))
    finally:
        lsvc._pool_kill_function("000000000000", name)
    elapsed = time.time() - started

    assert elapsed < 5
    assert status == 200
    assert headers["X-Amz-Function-Error"] == "Unhandled"
    assert json.loads(body)["errorType"] == "Runtime.ImportModuleError"


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
def test_lambda_docker_rie_uses_configured_deadline(lam):
    """Check the real RIE deadline without waiting for its old 300s limit (#1844)."""
    fname = f"lam-rie-deadline-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Handler="index.handler",
        Role=_LAMBDA_ROLE, Timeout=900,
        Code={"ZipFile": _make_zip(
            "def handler(event, context):\n"
            "    return {'remaining_ms': context.get_remaining_time_in_millis()}\n"
        )},
    )
    try:
        # Both cold and warm invocations must receive the configured deadline.
        for _ in range(2):
            resp, payload = _invoke_lambda_payload(lam, fname, {})
            assert not resp.get("FunctionError"), payload
            assert 850_000 < payload["remaining_ms"] <= 900_000, payload
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
@pytest.mark.parametrize("old_timeout,new_timeout", [(3, 10), (10, 3)])
def test_lambda_docker_timeout_update_changes_rie_deadline(lam, old_timeout, new_timeout):
    """Timeout updates replace the warm container and reach the real RIE."""
    fname = f"lam-rie-update-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Handler="index.handler",
        Role=_LAMBDA_ROLE, Timeout=old_timeout,
        Code={"ZipFile": _make_zip(
            "import time\n"
            "def handler(event, context):\n"
            "    remaining = context.get_remaining_time_in_millis()\n"
            "    time.sleep(event.get('sleep', 0))\n"
            "    return {'remaining_ms': remaining, 'ok': True}\n"
        )},
    )
    try:
        resp, payload = _invoke_lambda_payload(lam, fname, {})
        assert not resp.get("FunctionError"), payload
        assert payload["ok"] is True
        lam.update_function_configuration(FunctionName=fname, Timeout=new_timeout)
        lam.get_waiter("function_updated_v2").wait(
            FunctionName=fname, WaiterConfig={"Delay": 1, "MaxAttempts": 10},
        )
        resp, payload = _invoke_lambda_payload(lam, fname, {})
        assert not resp.get("FunctionError"), payload
        assert new_timeout * 500 < payload["remaining_ms"] <= new_timeout * 1000, payload
        if new_timeout > old_timeout:
            resp, payload = _invoke_lambda_payload(lam, fname, {"sleep": old_timeout + 1})
            assert not resp.get("FunctionError"), payload
            assert isinstance(payload, dict) and payload.get("ok") is True, payload
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
def test_lambda_handler_error_mentioning_timed_out_is_not_a_timeout(lam):
    fname = f"lam-read-timeout-{_uuid_mod.uuid4().hex[:8]}"
    code = "def handler(event, context):\n    raise Exception('Read timed out. (read timeout=5)')\n"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Handler="index.handler",
        Role=_LAMBDA_ROLE, Code={"ZipFile": _make_zip(code)}, Timeout=10,
    )
    try:
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        payload = json.loads(resp["Payload"].read())
        assert resp.get("FunctionError") == "Unhandled"
        assert payload["errorMessage"] == "Read timed out. (read timeout=5)"
        assert payload["errorType"] != "Sandbox.Timedout"
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_docker_timeout_returns_task_timed_out_promptly(lam):
    """The real RIE end of the timeout story: one AWS-style error, promptly.

    The read timeout must not fall into the cold-start connection poll and
    re-POST — which re-runs the handler — up to ``timeout * 10 + 20`` times.
    """
    fname = f"lam-docker-sleeper-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "import time\n"
        "def handler(event, context):\n"
        "    time.sleep(event.get('sleep', 0))\n"
        "    return {'slept': event.get('sleep', 0)}\n"
    )
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Handler="index.handler",
        Role=_LAMBDA_ROLE, Code={"ZipFile": _make_zip(code)}, Timeout=3,
    )
    try:
        # Warm the container so the timing below excludes the cold start.
        resp, payload = _invoke_lambda_payload(lam, fname, {"sleep": 0})
        assert payload == {"slept": 0}

        started = time.time()
        resp, payload = _invoke_lambda_payload(lam, fname, {"sleep": 10})
        elapsed = time.time() - started
        assert resp.get("FunctionError") == "Unhandled"
        assert payload["errorMessage"] == "Task timed out after 3.00 seconds"
        assert payload["errorType"] == "Sandbox.Timedout"
        # One timeout, not a retry storm (broken code took 4x+ the Timeout and
        # surfaced a raw "Lambda RIE failed" instead).
        assert elapsed < 9, f"timeout took {elapsed:.1f}s — retry storm?"

        # The timed-out container is recycled, and the function stays usable.
        resp, payload = _invoke_lambda_payload(lam, fname, {"sleep": 0})
        assert not resp.get("FunctionError"), payload
        assert payload == {"slept": 0}
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
def test_lambda_docker_init_error_is_reported_not_retried(lam):
    """The real RIE end of the same story: a handler that cannot import.

    RIE answers such an invocation with a 502 and re-runs INIT on every
    retry, so this used to spin at ten invocations a second for the whole
    of `Timeout` before answering.
    """
    fname = f"lam-init-err-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(
            "import missing_dep_xyz\n\n"
            "def handler(event, context):\n"
            "    return {'ok': True}\n"
        )},
        Timeout=120,
    )
    try:
        started = time.time()
        resp = lam.invoke(FunctionName=fname, Payload=b"{}")
        elapsed = time.time() - started

        assert elapsed < 60, "invoke did not return promptly"
        assert resp["StatusCode"] == 200
        assert resp["FunctionError"] == "Unhandled"
        payload = json.loads(resp["Payload"].read())
        assert payload["errorType"] == "Runtime.ImportModuleError"
        assert "missing_dep_xyz" in payload["errorMessage"]
    finally:
        lam.delete_function(FunctionName=fname)


def _ddb_stream_record(seq, stream_arn, created_at=None):
    return {
        "eventID": str(seq),
        "eventName": "INSERT",
        "eventSource": "aws:dynamodb",
        "dynamodb": {
            "ApproximateCreationDateTime": int(created_at if created_at is not None else time.time()),
            "Keys": {},
            "SequenceNumber": str(seq),
            "SizeBytes": 1,
            "StreamViewType": "NEW_AND_OLD_IMAGES",
        },
        "eventSourceARN": stream_arn,
    }


def test_delete_esm_releases_poller_state(esm_poll_state):
    """A deleted ESM's poller bookkeeping is dropped, so a container that
    cycles ESMs doesn't accumulate one entry per create/delete."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    esm_id = "esm-release-poll-state"
    _lsvc._esms[esm_id] = {
        "UUID": esm_id,
        "EventSourceArn": "arn:aws:dynamodb:us-east-1:000000000000:table/t/stream/2024-01-01T00:00:00.000",
        "FunctionName": "fn",
        "State": "Enabled",
        "Enabled": True,
    }
    _lsvc._dynamodb_stream_positions[esm_id] = 7
    _lsvc._kinesis_positions[esm_id] = {"shard-0": 3}
    _lsvc._esm_backoff_until[esm_id] = time.time() + 60

    _lsvc._delete_esm(esm_id)

    assert esm_id not in _lsvc._dynamodb_stream_positions
    assert esm_id not in _lsvc._kinesis_positions
    assert esm_id not in _lsvc._esm_backoff_until


def test_poll_dynamodb_streams_resumes_at_trim_horizon(esm_poll_state, monkeypatch):
    """Records that expired since the last pass are gone; a consumer sitting
    behind the trim horizon resumes at the horizon instead of replaying a
    stale offset into the surviving slice."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    table_name = "esm-ddb-trim-horizon"
    stream_arn = f"arn:aws:dynamodb:us-east-1:000000000000:table/{table_name}/stream/2024-01-01T00:00:00.000"
    function_name = "esm-ddb-trim-horizon-fn"
    esm_id = "esm-ddb-trim-horizon"

    _lsvc._functions[function_name] = {
        "config": {
            "FunctionName": function_name,
            "FunctionArn": f"arn:aws:lambda:us-east-1:000000000000:function:{function_name}",
        },
        "versions": {},
        "aliases": {},
    }
    _ddb._tables[table_name] = {"LatestStreamArn": stream_arn}
    _ddb._stream_records[table_name] = [_ddb_stream_record(i, stream_arn) for i in range(3)]
    # Ten records already aged out of this stream.
    _ddb._stream_trimmed[table_name] = 10

    _lsvc._esms[esm_id] = {
        "UUID": esm_id,
        "EventSourceArn": stream_arn,
        "FunctionName": function_name,
        "State": "Enabled",
        "Enabled": True,
        "BatchSize": 10,
        "StartingPosition": "TRIM_HORIZON",
    }
    _lsvc._dynamodb_stream_positions[esm_id] = 2

    seen = []
    monkeypatch.setattr(
        _lsvc, "_execute_function",
        lambda _func, event: seen.append(event) or {"body": {}},
    )

    assert _lsvc._poll_dynamodb_streams() is True
    assert [r["dynamodb"]["SequenceNumber"] for r in seen[0]["Records"]] == ["0", "1", "2"]
    assert _lsvc._dynamodb_stream_positions[esm_id] == 13
    assert _lsvc._poll_dynamodb_streams() is False


def test_poll_dynamodb_streams_latest_anchors_past_trimmed_records(esm_poll_state):
    """LATEST anchors past every record the stream still holds, counting the
    ones already trimmed — otherwise a trimmed stream replays its backlog."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state

    table_name = "esm-ddb-latest-anchor"
    stream_arn = f"arn:aws:dynamodb:us-east-1:000000000000:table/{table_name}/stream/2024-01-01T00:00:00.000"
    esm_id = "esm-ddb-latest-anchor"

    _ddb._tables[table_name] = {"LatestStreamArn": stream_arn}
    _ddb._stream_records[table_name] = [_ddb_stream_record(i, stream_arn) for i in range(2)]
    _ddb._stream_trimmed[table_name] = 5

    _lsvc._init_stream_position(esm_id, stream_arn, "LATEST")
    assert _lsvc._dynamodb_stream_positions[esm_id] == 7

    _lsvc._dynamodb_stream_positions.pop(esm_id, None)
    _lsvc._init_stream_position(esm_id, stream_arn, "TRIM_HORIZON")
    assert _lsvc._dynamodb_stream_positions[esm_id] == 5
# ---------------------------------------------------------------------------
# Function URL data plane
# ---------------------------------------------------------------------------

_FUNCTION_URL_ECHO_JS = """
exports.handler = async (event) => ({
  statusCode: 200,
  headers: { "content-type": "application/json" },
  body: JSON.stringify({
    version: event.version,
    routeKey: event.routeKey,
    rawPath: event.rawPath,
    rawQueryString: event.rawQueryString,
    method: event.requestContext.http.method,
    stage: event.requestContext.stage,
    domainName: event.requestContext.domainName,
    body: event.body ?? null,
    hasQueryStringParameters: "queryStringParameters" in event,
  }),
});
"""

_FUNCTION_URL_STREAM_JS = """
exports.handler = awslambda.streamifyResponse(async (event, responseStream) => {
  const stream = awslambda.HttpResponseStream.from(responseStream, {
    statusCode: 201,
    headers: { "content-type": "text/event-stream", "x-from-prelude": "yes" },
  });
  stream.write("data: one\\n\\n");
  stream.write("data: two\\n\\n");
  stream.end();
});
"""


def _function_url_id(function_url: str) -> str:
    """Return the URL id (first host label) of a ``FunctionUrl``."""
    return function_url.split("://", 1)[-1].split(".", 1)[0]


def _function_url_request(url_id: str, path="/", method="GET", data=None, headers=None):
    """Call a Function URL through the AWS-shaped host, returning the raw response."""
    host = f"{url_id}.lambda-url.us-east-1.localhost:{_EXECUTE_PORT}"
    req = _urlreq.Request(f"{_endpoint}{path}", method=method, data=data)
    req.add_header("Host", host)
    for name, value in (headers or {}).items():
        req.add_header(name, value)
    return req


def test_lambda_function_url_data_plane_invokes_with_payload_format_2(lam):
    with _nodejs_lambda(lam, _FUNCTION_URL_ECHO_JS, prefix="fu-echo") as fname:
        created = lam.create_function_url_config(FunctionName=fname, AuthType="NONE")
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            req = _function_url_request(url_id, path="/orders/42?q=a%20b")
            with _urlreq.urlopen(req) as resp:
                assert resp.status == 200
                payload = json.loads(resp.read())

            assert payload["version"] == "2.0"
            # Function URLs always report the $default route and stage.
            assert payload["routeKey"] == "$default"
            assert payload["stage"] == "$default"
            assert payload["rawPath"] == "/orders/42"
            assert payload["rawQueryString"] == "q=a%20b"
            assert payload["method"] == "GET"
            assert payload["domainName"].startswith(f"{url_id}.lambda-url.")
            # A bodyless request omits `body` rather than sending null.
            assert payload["body"] is None
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def test_lambda_function_url_data_plane_omits_query_string_parameters_when_absent(lam):
    with _nodejs_lambda(lam, _FUNCTION_URL_ECHO_JS, prefix="fu-noqs") as fname:
        created = lam.create_function_url_config(FunctionName=fname, AuthType="NONE")
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            with _urlreq.urlopen(_function_url_request(url_id)) as resp:
                payload = json.loads(resp.read())
            assert payload["hasQueryStringParameters"] is False
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def test_lambda_function_url_data_plane_forwards_request_body(lam):
    with _nodejs_lambda(lam, _FUNCTION_URL_ECHO_JS, prefix="fu-post") as fname:
        created = lam.create_function_url_config(FunctionName=fname, AuthType="NONE")
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            req = _function_url_request(
                url_id,
                path="/submit",
                method="POST",
                data=b'{"hello":"world"}',
                headers={"Content-Type": "application/json"},
            )
            with _urlreq.urlopen(req) as resp:
                payload = json.loads(resp.read())
            assert payload["method"] == "POST"
            assert payload["body"] == '{"hello":"world"}'
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def test_lambda_function_url_data_plane_path_based_addressing(lam):
    """`/_aws/lambda-url/{urlId}/...` works where `*.localhost` won't resolve."""
    with _nodejs_lambda(lam, _FUNCTION_URL_ECHO_JS, prefix="fu-path") as fname:
        created = lam.create_function_url_config(FunctionName=fname, AuthType="NONE")
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            req = _urlreq.Request(f"{_endpoint}/_aws/lambda-url/{url_id}/orders/42", method="GET")
            with _urlreq.urlopen(req) as resp:
                payload = json.loads(resp.read())
            assert payload["rawPath"] == "/orders/42"
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def test_lambda_function_url_data_plane_unknown_url_id_returns_404(lam):
    unknown = "00000000-0000-0000-0000-000000000000"
    with pytest.raises(_urlerr.HTTPError) as exc:
        _urlreq.urlopen(_function_url_request(unknown))
    assert exc.value.code == 404


def test_lambda_function_url_data_plane_aws_iam_rejects_unsigned(lam):
    with _nodejs_lambda(lam, _FUNCTION_URL_ECHO_JS, prefix="fu-iam") as fname:
        created = lam.create_function_url_config(FunctionName=fname, AuthType="AWS_IAM")
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            with pytest.raises(_urlerr.HTTPError) as exc:
                _urlreq.urlopen(_function_url_request(url_id))
            assert exc.value.code == 403

            signed = _function_url_request(
                url_id, headers={"Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/lambda/aws4_request"}
            )
            with _urlreq.urlopen(signed) as resp:
                assert resp.status == 200
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def test_lambda_function_url_data_plane_applies_cors_config(lam):
    cors = {
        "AllowOrigins": ["https://app.example.com"],
        "AllowMethods": ["GET", "POST"],
        "AllowHeaders": ["content-type"],
        "MaxAge": 600,
    }
    with _nodejs_lambda(lam, _FUNCTION_URL_ECHO_JS, prefix="fu-cors") as fname:
        created = lam.create_function_url_config(FunctionName=fname, AuthType="NONE", Cors=cors)
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            preflight = _function_url_request(
                url_id,
                method="OPTIONS",
                headers={"Origin": "https://app.example.com", "Access-Control-Request-Method": "POST"},
            )
            with _urlreq.urlopen(preflight) as resp:
                assert resp.status == 200
                assert resp.headers["Access-Control-Allow-Origin"] == "https://app.example.com"
                assert resp.headers["Access-Control-Allow-Methods"] == "GET,POST"
                assert resp.headers["Access-Control-Max-Age"] == "600"

            # An origin outside AllowOrigins gets no CORS headers, as on AWS.
            disallowed = _function_url_request(
                url_id, method="OPTIONS", headers={"Origin": "https://evil.example.com"}
            )
            with _urlreq.urlopen(disallowed) as resp:
                assert resp.headers.get("Access-Control-Allow-Origin") is None
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def test_lambda_function_url_response_stream_consumes_prelude_without_streamify(lam):
    """The prelude framing is consumed whatever produced it.

    Runs on every executor: the handler returns the framed payload directly
    rather than going through `awslambda.streamifyResponse`, which only exists
    in the real Lambda runtime.
    """
    prelude = '{"statusCode":201,"headers":{"content-type":"text/event-stream","x-from-prelude":"yes"}}'
    code = (
        "def handler(event, context):\n"
        f"    return {prelude!r} + '\\x00' * 8 + 'data: one\\n\\ndata: two\\n\\n'\n"
    )
    fname = f"fu-framed-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    try:
        created = lam.create_function_url_config(
            FunctionName=fname, AuthType="NONE", InvokeMode="RESPONSE_STREAM"
        )
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            with _urlreq.urlopen(_function_url_request(url_id)) as resp:
                assert resp.status == 201
                assert resp.headers["content-type"] == "text/event-stream"
                assert resp.headers["x-from-prelude"] == "yes"
                body = resp.read()
            assert body == b"data: one\n\ndata: two\n\n"
            assert b"\x00" not in body
            assert b"statusCode" not in body
        finally:
            lam.delete_function_url_config(FunctionName=fname)
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_function_url_response_stream_without_prelude_defaults_to_200(lam):
    """A stream carrying no prelude is served whole, with a 200."""
    code = "def handler(event, context):\n    return 'raw stream body'\n"
    fname = f"fu-noprelude-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
    )
    try:
        created = lam.create_function_url_config(
            FunctionName=fname, AuthType="NONE", InvokeMode="RESPONSE_STREAM"
        )
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            with _urlreq.urlopen(_function_url_request(url_id)) as resp:
                assert resp.status == 200
                assert resp.read() == b"raw stream body"
        finally:
            lam.delete_function_url_config(FunctionName=fname)
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
def test_lambda_function_url_response_stream_consumes_prelude(lam):
    """RESPONSE_STREAM status/headers come from the prelude, and it never reaches the body.

    `awslambda.streamifyResponse` is provided by the Lambda runtime interface
    client, so this end-to-end variant needs the Docker executor.
    """
    with _nodejs_lambda(lam, _FUNCTION_URL_STREAM_JS, prefix="fu-stream", runtime="nodejs22.x") as fname:
        created = lam.create_function_url_config(
            FunctionName=fname, AuthType="NONE", InvokeMode="RESPONSE_STREAM"
        )
        url_id = _function_url_id(created["FunctionUrl"])
        try:
            with _urlreq.urlopen(_function_url_request(url_id)) as resp:
                assert resp.status == 201
                assert resp.headers["content-type"] == "text/event-stream"
                assert resp.headers["x-from-prelude"] == "yes"
                body = resp.read()
            assert body == b"data: one\n\ndata: two\n\n"
            # The eight-NUL separator and the JSON prelude must be consumed.
            assert b"\x00" not in body
            assert b"statusCode" not in body
        finally:
            lam.delete_function_url_config(FunctionName=fname)


def _lambda_raw(method, path, body=None):
    """Raw Lambda REST call — needed for params the installed (pre-July)
    botocore rejects client-side, e.g. Code.S3ObjectStorageMode."""
    headers = {
        "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260806/us-east-1/lambda/aws4_request",
        "Content-Type": "application/json",
    }
    req = _urlreq.Request(
        _endpoint + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers=headers, method=method,
    )
    try:
        return _urlreq.urlopen(req).read()
    except _urlerr.HTTPError as exc:
        return b"ERR " + str(exc.code).encode() + b" " + exc.read()


def test_lambda_s3_object_storage_mode_reference(lam):
    """July 2026 self-managed code storage: Code.S3ObjectStorageMode=REFERENCE is
    accepted and GetFunction echoes ResolvedS3Object; internal tracking must not
    leak into GetFunctionConfiguration. Driven over raw HTTP because the pinned
    botocore rejects the new field client-side."""
    s3 = boto3.client(
        "s3", endpoint_url=_endpoint, region_name="us-east-1",
        aws_access_key_id="test", aws_secret_access_key="test",
        config=Config(s3={"addressing_style": "path"}),
    )
    suffix = _uuid_mod.uuid4().hex[:8]
    bucket, key, fn = f"lam-ref-bkt-{suffix}", "fn.zip", f"lam-ref-{suffix}"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key=key, Body=_make_zip(_LAMBDA_CODE))
    try:
        _lambda_raw("POST", "/2015-03-31/functions/", {
            "FunctionName": fn, "Runtime": "python3.13", "Handler": "index.handler",
            "Role": _LAMBDA_ROLE,
            "Code": {"S3Bucket": bucket, "S3Key": key, "S3ObjectStorageMode": "REFERENCE"},
        })
        gf = json.loads(_lambda_raw("GET", f"/2015-03-31/functions/{fn}"))
        code = gf["Code"]
        assert code["RepositoryType"] == "S3"
        assert code["ResolvedS3Object"] == {"S3Bucket": bucket, "S3Key": key}
        cfg = gf["Configuration"]
        assert not any("s3_object" in k.lower() or "storage_mode" in k.lower() for k in cfg)
    finally:
        lam.delete_function(FunctionName=fn)


@pytest.mark.serial
def test_lambda_esm_dynamodb_max_record_age_to_failure_destination(lam, ddb, sqs):
    """July 2026: a DynamoDB-stream ESM enforces MaximumRecordAgeInSeconds — an
    aged-out failing batch is discarded to the OnFailure destination with the
    AWS DDBStreamBatchInfo record (condition=MaxRecordAgeExceeded), so a poison
    batch cannot block the shard. Also asserts CreateEventSourceMapping now
    persists MaximumRecordAgeInSeconds/DestinationConfig."""
    suffix = _uuid_mod.uuid4().hex[:8]
    fn, table = f"esm-age-fn-{suffix}", f"esm-age-tbl-{suffix}"
    lam.create_function(
        FunctionName=fn, Runtime="python3.13", Role=_LAMBDA_ROLE, Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(e, c):\n raise Exception('always fail')")},
    )
    ddb.create_table(
        TableName=table,
        AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    ddb.get_waiter("table_exists").wait(TableName=table)
    stream_arn = ddb.describe_table(TableName=table)["Table"]["LatestStreamArn"]
    q = sqs.create_queue(QueueName=f"esm-onfail-{suffix}")["QueueUrl"]
    qarn = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    try:
        m = lam.create_event_source_mapping(
            FunctionName=fn, EventSourceArn=stream_arn, BatchSize=1,
            StartingPosition="TRIM_HORIZON", MaximumRecordAgeInSeconds=2,
            DestinationConfig={"OnFailure": {"Destination": qarn}},
        )
        # Create must persist these (previously only Update did).
        got = lam.get_event_source_mapping(UUID=m["UUID"])
        assert got["MaximumRecordAgeInSeconds"] == 2
        assert got["DestinationConfig"]["OnFailure"]["Destination"] == qarn

        ddb.put_item(TableName=table, Item={"id": {"S": "1"}})
        rec = None
        for _ in range(10):
            time.sleep(2)
            msgs = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1, WaitTimeSeconds=1).get("Messages", [])
            if msgs:
                rec = json.loads(msgs[0]["Body"])
                break
        assert rec is not None, "no OnFailure record delivered within the age window"
        assert rec["requestContext"]["condition"] == "MaxRecordAgeExceeded"
        assert rec["version"] == "1.0"
        info = rec["DDBStreamBatchInfo"]
        assert info["streamArn"] == stream_arn
        assert info["batchSize"] == 1
        assert info["startSequenceNumber"] and info["endSequenceNumber"]
    finally:
        for esm in lam.list_event_source_mappings(FunctionName=fn).get("EventSourceMappings", []):
            lam.delete_event_source_mapping(UUID=esm["UUID"])
        lam.delete_function(FunctionName=fn)
        ddb.delete_table(TableName=table)


@pytest.mark.parametrize("max_retries", [0, 2])
def test_lambda_esm_dynamodb_maximum_retry_attempts(lam, ddb, sqs, logs, max_retries):
    """Discard the failed batch when retries run out and deliver the next record."""
    suffix = _uuid_mod.uuid4().hex[:8]
    fn, table = f"esm-retries-fn-{suffix}", f"esm-retries-tbl-{suffix}"
    log_group = f"/aws/lambda/{fn}"
    code = (
        "def handler(event, context):\n"
        "    record_id = event['Records'][0]['dynamodb']['Keys']['id']['S']\n"
        "    print(f'RECORD={record_id} REQUEST={context.aws_request_id}', flush=True)\n"
        "    if record_id == 'fail':\n"
        "        raise RuntimeError('intentional failure')\n"
    )

    with contextlib.ExitStack() as cleanup:
        logs.create_log_group(logGroupName=log_group)
        cleanup.callback(logs.delete_log_group, logGroupName=log_group)
        lam.create_function(
            FunctionName=fn, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
            Code={"ZipFile": _make_zip(code)},
        )
        cleanup.callback(lam.delete_function, FunctionName=fn)
        ddb.create_table(
            TableName=table,
            AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
        )
        cleanup.callback(ddb.delete_table, TableName=table)
        ddb.get_waiter("table_exists").wait(TableName=table)
        stream_arn = ddb.describe_table(TableName=table)["Table"]["LatestStreamArn"]
        queue = sqs.create_queue(QueueName=f"esm-retries-onfail-{suffix}")["QueueUrl"]
        cleanup.callback(sqs.delete_queue, QueueUrl=queue)
        queue_arn = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        mapping = lam.create_event_source_mapping(
            FunctionName=fn, EventSourceArn=stream_arn, BatchSize=10,
            StartingPosition="TRIM_HORIZON", MaximumRetryAttempts=max_retries,
            DestinationConfig={"OnFailure": {"Destination": queue_arn}},
        )
        cleanup.callback(lam.delete_event_source_mapping, UUID=mapping["UUID"])

        ddb.put_item(TableName=table, Item={"id": {"S": "fail"}})
        deadline = time.monotonic() + 10
        failure = None
        next_written = False
        while time.monotonic() < deadline:
            events = logs.filter_log_events(logGroupName=log_group)["events"]
            attempts = {
                line.split("REQUEST=", 1)[1]
                for event in events
                for line in event["message"].splitlines()
                if "RECORD=fail REQUEST=" in line
            }
            assert len(attempts) <= max_retries + 1, f"Failing record exceeded its retry budget: {attempts}"
            if attempts and not next_written:
                # This write belongs to the next batch, even if the first batch is still retrying.
                ddb.put_item(TableName=table, Item={"id": {"S": "next"}})
                next_written = True
            messages = sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=1).get("Messages", [])
            if messages:
                failure = json.loads(messages[0]["Body"])
            if failure and any("RECORD=next REQUEST=" in event["message"] for event in events):
                break
            time.sleep(0.1)
        else:
            pytest.fail("Mapping did not discard the failed batch and deliver the next record")

        assert len(attempts) == max_retries + 1
        assert failure["requestContext"]["condition"] == "RetryAttemptsExhausted"
        assert failure["requestContext"]["approximateInvokeCount"] == max_retries + 1
        assert failure["DDBStreamBatchInfo"]["streamArn"] == stream_arn
        assert failure["DDBStreamBatchInfo"]["batchSize"] == 1


@pytest.mark.serial
def test_lambda_keepalive_zero_forces_cold_start(monkeypatch):
    """LAMBDA_KEEPALIVE_MS=0 tears the Docker RIE container down on release, so
    the next invocation is a cold start instead of reusing the warm container.
    Regression for #1300 (LocalStack-compat cold-start isolation)."""
    from ministack.services import lambda_svc as _svc

    class _StubContainer:
        status = "running"
        def __init__(self):
            self.stopped = False
            self.removed = False
        def reload(self):
            pass
        def stop(self, timeout=2):
            self.stopped = True
        def remove(self, force=False, v=False):
            self.removed = True

    stub = _StubContainer()
    entry = {"container": stub, "tmpdir": None, "in_use": True,
             "last_used": 0, "created": 0}
    key = "111122223333:us-east-1:fn-keepalive:zip:sha-v1"
    with _svc._warm_pool_lock:
        _svc._warm_pool.setdefault(key, []).append(entry)
    try:
        # Default (keepalive off): release keeps the container warm in the pool.
        monkeypatch.setattr(_svc, "_KEEPALIVE_KILL_ON_RELEASE", False)
        _svc._pool_release(entry)
        with _svc._warm_pool_lock:
            assert entry in _svc._warm_pool.get(key, [])
        assert not stub.stopped and entry["in_use"] is False

        # LAMBDA_KEEPALIVE_MS=0: release tears the container down and drops it.
        monkeypatch.setattr(_svc, "_KEEPALIVE_KILL_ON_RELEASE", True)
        _svc._pool_release(entry)
        with _svc._warm_pool_lock:
            assert entry not in _svc._warm_pool.get(key, [])
        assert stub.stopped and stub.removed
    finally:
        with _svc._warm_pool_lock:
            _svc._warm_pool.pop(key, None)


# ---------------------------------------------------------------------------
# Re-entrant invocation — a handler that calls back into the emulator during
# its own invocation, including into its own function.
#
# Every synchronous execution used to hold one worker out of the event loop's
# bounded default pool for the whole handler duration, so a handler's nested
# call queued behind the invocations waiting on it and wedged at exactly the
# pool size. Separately, the local executor kept a single Worker per function
# whose lock was held for the whole handler, so a function invoking *itself*
# deadlocked on the first hop regardless of threading.
#
# Executions now run on a dedicated thread each (core.concurrency.run_reentrant)
# and draw a warm worker from a per-function pool, with AWS's concurrency model
# enforced once, in lambda_svc._acquire_execution_slot.
# ---------------------------------------------------------------------------

_SELF_INVOKE_CODE = """
import json, os, urllib.request

def handler(event, context):
    depth = int(event.get("depth", 0))
    limit = int(event.get("limit", 3))
    if depth >= limit:
        return {"depth": depth, "leaf": True}
    req = urllib.request.Request(
        os.environ["AWS_ENDPOINT_URL"]
        + "/2015-03-31/functions/" + context.function_name + "/invocations",
        data=json.dumps({"depth": depth + 1, "limit": limit}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        return {"depth": depth, "child": json.loads(resp.read().decode())}
"""


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() == "docker",
    reason="exercises the in-process warm worker pool; the docker executor "
    "spawns a container per concurrent invocation and has no shared lock",
)
def test_lambda_self_invoking_handler_does_not_deadlock(lam):
    """A handler that invokes its own function completes.

    Real AWS allows this and only intervenes at the ~16-hop recursive-loop
    limit. Before the per-function worker pool this deadlocked at the *first*
    hop, with a single caller and no concurrency involved: the nested invoke
    waited on the worker lock its own parent held, and the invocation burned
    its whole timeout.
    """
    name = f"lam-self-invoke-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=name, Runtime="python3.12", Handler="index.handler",
        Role=_LAMBDA_ROLE, Code={"ZipFile": _make_zip(_SELF_INVOKE_CODE)},
        Timeout=30,
    )
    try:
        resp = lam.invoke(
            FunctionName=name,
            Payload=json.dumps({"depth": 0, "limit": 4}).encode(),
        )
        assert resp.get("FunctionError", "") == "", resp.get("FunctionError")
        payload = json.loads(resp["Payload"].read())
        # Four nested levels, each reporting its own depth, innermost a leaf.
        for expected in range(4):
            assert payload["depth"] == expected
            payload = payload["child"]
        assert payload == {"depth": 4, "leaf": True}
    finally:
        with contextlib.suppress(Exception):
            lam.delete_function(FunctionName=name)


def test_lambda_reserved_concurrency_throttles_rather_than_queues(lam):
    """At ReservedConcurrentExecutions the extra invocation is throttled.

    AWS returns TooManyRequestsException rather than queueing. Queueing would
    also reintroduce the deadlock: an invocation waiting for a unit its own
    caller holds waits forever.
    """
    import concurrent.futures

    name = f"lam-reserved-{_uuid_mod.uuid4().hex[:8]}"
    code = "import time\ndef handler(event, context):\n    time.sleep(1.5)\n    return {'ok': True}\n"
    lam.create_function(
        FunctionName=name, Runtime="python3.12", Handler="index.handler",
        Role=_LAMBDA_ROLE, Code={"ZipFile": _make_zip(code)}, Timeout=30,
    )
    try:
        lam.put_function_concurrency(
            FunctionName=name, ReservedConcurrentExecutions=1)

        def _invoke(_i):
            try:
                resp = lam.invoke(FunctionName=name, Payload=b"{}")
                resp["Payload"].read()
                return resp["StatusCode"], "", ""
            except ClientError as exc:
                return (exc.response["ResponseMetadata"]["HTTPStatusCode"],
                        exc.response["Error"]["Code"],
                        exc.response.get("Reason", ""))

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
            results = list(ex.map(_invoke, range(3)))

        throttled = [r for r in results if r[0] == 429]
        succeeded = [r for r in results if r[0] == 200 and not r[1]]
        assert succeeded, f"reservation of 1 must still admit one invoke: {results}"
        assert throttled, (
            f"invocations beyond ReservedConcurrentExecutions=1 must throttle, "
            f"not queue or hang: {results}"
        )
        # The code, not just the status. AWS models exactly one throttle shape
        # for Invoke; anything else is a string AWS never sends, and
        # ``except lambda.exceptions.TooManyRequestsException`` would not catch
        # it — a 429 alone passes on the wrong shape.
        for status, code, reason in throttled:
            assert code == "TooManyRequestsException", (
                f"expected TooManyRequestsException, got {code!r}")
            assert reason == "ReservedFunctionConcurrentInvocationLimitExceeded", (
                f"expected the function-limit Reason, got {reason!r}")
    finally:
        with contextlib.suppress(Exception):
            lam.delete_function(FunctionName=name)
# Recursive-loop detection — PutFunctionRecursionConfig made real.
#
# AWS drops an invocation once a request has gone around the same function
# more than 16 times, unless RecursiveLoop is set to Allow, and surfaces the
# drop as RecursiveInvocationException. It counts lineage carried on the
# request rather than concurrent executions, which is what catches the loop
# shape that has nothing to exhaust: an async self-invoke returns 202 and
# releases the warm worker immediately, so it recurses forever with a single
# execution in flight. These tests drive that through a real chain, so they
# cover the whole path — depth into the child env, the botocore hook that
# stamps it onto the nested call, and the counter check back on the gateway.
#
# Every test here is bounded in wall clock: a regression that reopens the
# runaway must fail, not hang.
# ---------------------------------------------------------------------------

_RECURSION_LIMIT = 16

# Logs its hop number, then invokes itself asynchronously with the next one.
# `stop` is a backstop so a broken guard ends the chain instead of running
# until the test session is killed.
_LOOP_HANDLER = (
    "import json, os, sys, boto3\n"
    "def handler(event, context):\n"
    "    n = int(event.get('n', 0))\n"
    "    stop = int(event.get('stop', 40))\n"
    "    print('LOOPHOP %d' % n, file=sys.stderr)\n"
    "    if n >= stop:\n"
    "        return {'done': n}\n"
    "    c = boto3.client('lambda', endpoint_url=os.environ['AWS_ENDPOINT_URL'],\n"
    "                     region_name=os.environ['AWS_REGION'])\n"
    "    try:\n"
    "        c.invoke(FunctionName=os.environ['AWS_LAMBDA_FUNCTION_NAME'],\n"
    "                 InvocationType='Event',\n"
    "                 Payload=json.dumps({'n': n + 1, 'stop': stop}))\n"
    "    except Exception as exc:\n"
    "        print('LOOPDROP %s' % type(exc).__name__, file=sys.stderr)\n"
    "    return {'n': n}\n"
)


def _create_loop_fn(lam, name: str) -> None:
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(_LOOP_HANDLER)},
        Timeout=10,
    )


def _drain_loop(logs, name: str, budget_s: float = 60.0, settle_s: float = 4.0):
    """Run the chain to a standstill; return (hops seen, drop markers seen).

    Polls the function's log group until nothing new shows up for `settle_s`,
    so the assertions describe a finished chain rather than a snapshot of one
    still in flight. Gives up at `budget_s` — a chain that never settles is a
    failed guard, and saying so beats hanging the suite.
    """
    hops: set = set()
    drops: set = set()
    started = time.time()
    last_change = started
    while time.time() - started < budget_s:
        time.sleep(0.5)
        try:
            events = logs.filter_log_events(
                logGroupName=f"/aws/lambda/{name}", limit=1000
            ).get("events", [])
        except ClientError:
            continue  # log group not created until the first hop runs
        seen_hops, seen_drops = set(), set()
        for ev in events:
            for line in ev["message"].splitlines():
                if line.startswith("LOOPHOP"):
                    seen_hops.add(int(line.split()[1]))
                elif line.startswith("LOOPDROP"):
                    seen_drops.add(line)
        if (seen_hops, seen_drops) != (hops, drops):
            hops, drops = seen_hops, seen_drops
            last_change = time.time()
        elif hops and time.time() - last_change >= settle_s:
            return hops, drops
    pytest.fail(
        f"recursion chain for {name} never settled within {budget_s}s "
        f"(hops seen: {sorted(hops)})"
    )


def test_lambda_recursive_loop_terminates_self_invoking_chain(lam, logs):
    """A function that async-invokes itself forever stops at the AWS limit.

    Terminate is the default, so this function never calls
    PutFunctionRecursionConfig — the guard has to apply it on its own.
    """
    name = f"qa-loop-term-{_uuid_mod.uuid4().hex[:8]}"
    _create_loop_fn(lam, name)
    try:
        lam.invoke(FunctionName=name, InvocationType="Event",
                   Payload=json.dumps({"n": 0, "stop": 40}).encode())
        hops, drops = _drain_loop(logs, name)
        # Hops are 0-based, so the 16 permitted executions are 0..15 and the
        # 17th request is dropped before the handler ever runs.
        assert max(hops) == _RECURSION_LIMIT - 1, sorted(hops)
        assert hops == set(range(_RECURSION_LIMIT)), sorted(hops)
        # The caller of the dropped invoke sees the AWS error, not a silence.
        assert drops, "no LOOPDROP marker — chain ended without an error"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_recursive_loop_allow_lets_the_chain_through(lam, logs):
    """RecursiveLoop=Allow opts out — the same chain runs past the limit.

    Pins that the limit is driven by the function's config rather than
    hardcoded; the chain ends on its own `stop`, well beyond 16.
    """
    name = f"qa-loop-allow-{_uuid_mod.uuid4().hex[:8]}"
    _create_loop_fn(lam, name)
    try:
        lam.put_function_recursion_config(FunctionName=name, RecursiveLoop="Allow")
        stop = _RECURSION_LIMIT + 5
        lam.invoke(FunctionName=name, InvocationType="Event",
                   Payload=json.dumps({"n": 0, "stop": stop}).encode())
        hops, drops = _drain_loop(logs, name)
        assert max(hops) == stop, sorted(hops)
        assert not drops, f"invocation dropped despite RecursiveLoop=Allow: {drops}"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_recursive_loop_drop_is_recursive_invocation_exception(lam):
    """The dropped invocation fails fast with the AWS-modelled error.

    Stamping the depth header directly starts the caller at the limit, so the
    drop is reached in one hop — which also pins the wire contract the child
    processes use to carry lineage back to the gateway.
    """
    name = f"qa-loop-shape-{_uuid_mod.uuid4().hex[:8]}"
    client = _regional_client("lambda", "us-east-1")

    def _stamp_depth(params, **kwargs):
        params["headers"]["X-Ministack-Invoke-Depth"] = str(_RECURSION_LIMIT)

    _create_loop_fn(lam, name)
    try:
        client.meta.events.register("before-call.lambda.Invoke", _stamp_depth)
        started = time.time()
        with pytest.raises(ClientError) as exc:
            client.invoke(FunctionName=name, Payload=b'{"n": 0, "stop": 0}')
        elapsed = time.time() - started
        assert exc.value.response["Error"]["Code"] == "RecursiveInvocationException"
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        # Dropped means never executed: the answer comes back immediately
        # rather than after the handler's 10s timeout.
        assert elapsed < 5, f"drop took {elapsed:.1f}s — did the handler run?"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_nested_invoke_below_limit_is_unaffected(lam):
    """A → B stays legal. The guard counts hops, so ordinary nesting — the
    re-entrancy the executor exists to support — must pass straight through."""
    callee = f"qa-nest-callee-{_uuid_mod.uuid4().hex[:8]}"
    caller = f"qa-nest-caller-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=callee,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event, context):\n"
                                   "    return {'from': 'callee'}\n")},
        Timeout=10,
    )
    lam.create_function(
        FunctionName=caller,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(
            "import json, os, boto3\n"
            "def handler(event, context):\n"
            "    c = boto3.client('lambda', endpoint_url=os.environ['AWS_ENDPOINT_URL'],\n"
            "                     region_name=os.environ['AWS_REGION'])\n"
            "    r = c.invoke(FunctionName=event['target'],\n"
            "                 Payload=json.dumps({}))\n"
            "    return json.loads(r['Payload'].read())\n"
        )},
        Timeout=10,
    )
    try:
        started = time.time()
        resp = lam.invoke(FunctionName=caller,
                          Payload=json.dumps({"target": callee}).encode())
        body = json.loads(resp["Payload"].read())
        assert resp.get("FunctionError") is None, body
        assert body == {"from": "callee"}
        assert time.time() - started < 20
    finally:
        for fn in (caller, callee):
            lam.delete_function(FunctionName=fn)


def test_lambda_recursive_loop_counts_nodejs_hops(lam):
    """A Node hop carries the counter too, and never sees it in its event.

    The Node worker takes the depth off the event exactly like the Python one,
    and its bundled Lambda client stamps it back onto the nested Invoke.
    Starting the caller one hop below the limit trips the guard on that single
    nested call, so the whole Node path is pinned without chaining 16 hops
    (each of which would cost a cold start).
    """
    callee = f"qa-node-callee-{_uuid_mod.uuid4().hex[:8]}"
    caller = f"qa-node-caller-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=callee,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event, context):\n"
                                   "    return {'from': 'callee'}\n")},
        Timeout=10,
    )
    lam.create_function(
        FunctionName=caller,
        Runtime="nodejs20.x",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_js(
            'const { Lambda } = require("@aws-sdk/client-lambda");\n'
            "exports.handler = async (event) => {\n"
            "  const keys = Object.keys(event);\n"
            "  const r = await new Lambda({}).invoke({\n"
            "    FunctionName: event.target, Payload: JSON.stringify({}),\n"
            "  });\n"
            "  return { keys: keys, status: r.StatusCode, body: String(r.Payload) };\n"
            "};\n"
        )},
        Timeout=10,
    )
    client = _regional_client("lambda", "us-east-1")

    def _stamp_depth(params, **kwargs):
        params["headers"]["X-Ministack-Invoke-Depth"] = str(_RECURSION_LIMIT - 1)

    try:
        client.meta.events.register("before-call.lambda.Invoke", _stamp_depth)
        resp = client.invoke(FunctionName=caller,
                             Payload=json.dumps({"target": callee}).encode())
        body = json.loads(resp["Payload"].read())
        assert resp.get("FunctionError") is None, body
        # The depth rides in the event, so the handler must never see the key.
        assert body["keys"] == ["target"], body["keys"]
        # The caller is at the limit, so its nested hop is the one over it.
        assert body["status"] == 400, body
        assert "RecursiveInvocationException" in body["body"], body
    finally:
        for fn in (caller, callee):
            lam.delete_function(FunctionName=fn)


@pytest.mark.parametrize(
    "headers,expected",
    [
        pytest.param({}, 0, id="absent"),
        pytest.param({"x-ministack-invoke-depth": "3"}, 3, id="normal"),
        pytest.param({"x-ministack-invoke-depth": "16"}, 16, id="at-limit"),
        # Nothing caps the inbound value: a request already past the limit is
        # dropped rather than clamped, so the number has to survive intact.
        pytest.param({"x-ministack-invoke-depth": "999"}, 999, id="over-limit"),
        pytest.param({"x-ministack-invoke-depth": "-5"}, 0, id="negative"),
        pytest.param({"x-ministack-invoke-depth": ""}, 0, id="empty"),
        pytest.param({"x-ministack-invoke-depth": "not-a-number"}, 0, id="garbage"),
        pytest.param({"x-ministack-invoke-depth": "1.5"}, 0, id="float"),
        pytest.param({"x-ministack-invoke-depth": None}, 0, id="none"),
        # ASGI lowercases request headers, and every other header read in
        # ministack assumes it; a capitalised key is simply not there.
        pytest.param({"X-Ministack-Invoke-Depth": "4"}, 0, id="wrong-case"),
    ],
)
def test_lambda_inbound_invoke_depth_parsing(headers, expected):
    """A forged or malformed depth header must never break the invoke path.

    The header is client-supplied, so every shape has to land somewhere sane:
    junk reads as "fresh lineage" (0) rather than raising, and a legitimate
    count passes through unclamped so the limit check can see it.
    """
    from ministack.services.lambda_svc import _inbound_invoke_depth

    assert _inbound_invoke_depth(headers) == expected


# ---------------------------------------------------------------------------
# Re-entrancy under concurrency — the rest of the suite issues one request at
# a time, so a service whose blocking work is misclassified passes serially
# and only wedges under load. These fire N callers at once and assert both
# that every caller completes and that the event loop keeps serving.
# ---------------------------------------------------------------------------
@pytest.mark.serial
def test_concurrent_nested_lambda_invocations_do_not_starve(lam):
    """Callers that each invoke another function must never wedge.

    Three details make this discriminate; without any one of them a build with
    the bug still passes:

    - **distinct caller functions.** One function invoked N times serialises on
      its own worker lock and never reaches the shared pool.
    - **a hold before the nested call**, so every caller is in flight at once
      rather than completing before the next starts.
    - **N above the pool size**, since starvation begins at exactly the pool
      bound.

    A throttle is a correct answer and is allowed — the account concurrency cap
    is deliberately below N on small hosts. What must never happen is a caller
    getting no answer at all, which is what starvation looks like.
    """
    callee = make_probe_lambda(lam, "def handler(event, context):\n    return {'pong': True}\n")
    caller_src = f"""
import json, os, time, urllib.request

def handler(event, context):
    time.sleep(float(event.get("hold", 1.5)))
    ep = os.environ["AWS_ENDPOINT_URL"]
    req = urllib.request.Request(
        ep + "/2015-03-31/functions/{callee}/invocations",
        data=json.dumps({{}}).encode(),
        headers={{"Content-Type": "application/json"}},
    )
    return {{"nested": json.loads(urllib.request.urlopen(req, timeout=25).read().decode())}}
"""
    callers = [make_probe_lambda(lam, caller_src, timeout=40) for _ in range(CONCURRENCY_N_NESTED)]

    # A client sized for the burst. The shared fixture client pools far fewer
    # connections than we fire, and the resulting client-side queueing shows up
    # as latency that looks like server stall but is not.
    import boto3
    from botocore.config import Config as _Config

    burst_client = boto3.client(
        "lambda", endpoint_url=ENDPOINT, aws_access_key_id="test",
        aws_secret_access_key="test", region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        config=_Config(retries={"max_attempts": 0}, read_timeout=120,
                       max_pool_connections=CONCURRENCY_N_NESTED + 8),
    )

    def invoke(name, hold=1.5):
        try:
            payload = burst_client.invoke(
                FunctionName=name, Payload=json.dumps({"hold": hold}).encode())
            body = payload["Payload"].read().decode() or "{}"
            if payload.get("FunctionError"):
                # A timeout is the starvation signature: the nested call never
                # got a slot. Anything else is the handler's own failure.
                return "wedged" if "timed out" in body.lower() else "error"
            return "ok"
        except Exception as exc:
            return "throttled" if "TooManyRequests" in str(exc) else "wedged"

    # Warm every caller first, in small batches. Otherwise the measured burst
    # pays 70 simultaneous cold starts, which a 2-core CI runner cannot finish
    # inside the function timeout — 16 of 70 timed out that way, which reads as
    # starvation but is only the box running out of CPU. Warm workers make the
    # burst measure scheduling, which is what this test is about.
    for i in range(0, len(callers), 10):
        concurrent_burst(lambda n: invoke(n, hold=0.0), items=callers[i:i + 10])

    with LoopProbe() as probe:
        results = concurrent_burst(invoke, items=callers)
    probe.assert_responsive("nested lambda burst")

    wedged = results.count("wedged")
    assert wedged == 0, (
        f"{wedged}/{CONCURRENCY_N_NESTED} nested invocations never completed — re-entrant work is "
        f"queueing behind itself (ok={results.count('ok')}, "
        f"throttled={results.count('throttled')}, error={results.count('error')})"
    )
    assert results.count("ok") > 0, "no invocation succeeded at all"


def test_lambda_invoke_with_response_stream_missing_function_is_plain_error(lam):
    """An HTTP-level failure never streams: AWS answers a plain JSON
    ResourceNotFoundException, and an eventstream-framed error body would
    crash the SDK's stream parser with a decode error."""
    with pytest.raises(ClientError) as exc:
        lam.invoke_with_response_stream(FunctionName="stream-does-not-exist")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_lambda_event_source_mapping_response_carries_its_arn(lam, sqs):
    """CreateEventSourceMapping / Get / List must return EventSourceMappingArn.

    ListTags already works when given the ARN, but a caller has no way to build
    that ARN itself — the Terraform provider reads EventSourceMappingArn off the
    ESM and calls ListTags with it. With the field absent the provider reads no
    tags at all, so `tags_all` comes back empty and every plan shows a tag diff
    on every mapping, forever.
    """
    code = _zip_lambda("def handler(e,c): return 'ok'")
    fn = "qa-esm-arn-fn"
    lam.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/r",
        Handler="index.handler",
        Code={"ZipFile": code},
    )
    q = sqs.create_queue(QueueName="qa-esm-arn-queue")
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q["QueueUrl"], AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    created = lam.create_event_source_mapping(
        FunctionName=fn, EventSourceArn=q_arn, Tags={"Team": "billing"}
    )
    uuid = created["UUID"]
    expected = f"arn:aws:lambda:us-east-1:000000000000:event-source-mapping:{uuid}"

    assert created.get("EventSourceMappingArn") == expected

    got = lam.get_event_source_mapping(UUID=uuid)
    assert got.get("EventSourceMappingArn") == expected

    listed = [
        m for m in lam.list_event_source_mappings(FunctionName=fn)["EventSourceMappings"]
        if m["UUID"] == uuid
    ]
    assert listed and listed[0].get("EventSourceMappingArn") == expected

    # The ARN the response hands back must be the one ListTags accepts, which is
    # the whole point of returning it.
    assert lam.list_tags(Resource=created["EventSourceMappingArn"])["Tags"] == {
        "Team": "billing"
    }
@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
@pytest.mark.parametrize(
    "declared,expected_machine",
    [("arm64", "aarch64"), ("x86_64", "x86_64")],
)
def test_lambda_runs_on_the_architecture_it_declares(lam, declared, expected_machine):
    """A function runs as the architecture it declares, not as the host's.

    The container was created without a platform, so Docker used the host's
    architecture whatever the function said. That is invisible until a layer
    carries a native wheel: an arm64 layer in an x86_64 container fails at
    import, naming the library rather than the mismatch.

    The handler reports what it is actually running on, which is the only thing
    that distinguishes the fix from the bug on a host of either architecture.
    """
    fname = f"lam-arch-{declared}-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "import platform\n"
        "def handler(event, context):\n"
        "    return {'machine': platform.machine()}\n"
    )

    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip(code)},
        Architectures=[declared],
    )

    try:
        resp = lam.invoke(FunctionName=fname, Payload=json.dumps({}))
        payload = json.loads(resp["Payload"].read())
        if resp.get("FunctionError") and "exec format" in str(payload).lower():
            pytest.skip(f"host cannot run linux/{declared} — no binfmt handler registered")
        # With no emulation for a foreign architecture, MiniStack falls back to the host's.
        import platform as _platform
        import sys as _sys
        native = {"x86_64": "x86_64", "amd64": "x86_64", "arm64": "aarch64", "aarch64": "aarch64"}.get(
            _platform.machine().lower())
        emulated = _sys.platform == "darwin" or os.path.exists(f"/proc/sys/fs/binfmt_misc/qemu-{expected_machine}")
        if expected_machine != native and not emulated and payload.get("machine") == native:
            pytest.skip(f"host cannot run linux/{declared} — MiniStack fell back to the host architecture")
        assert resp.get("FunctionError") is None, payload
        assert payload.get("machine") == expected_machine, payload
    finally:
        lam.delete_function(FunctionName=fname)


def test_lambda_platform_pinned_only_when_architectures_declared(monkeypatch):
    """The Docker platform is pinned only for an explicitly chosen architecture.

    Every stored config carries Architectures because the x86_64 default is
    echoed on the wire, so the executor must not read the config alone: pinning
    the stored default onto functions that never declared one would break arm64
    hosts without an amd64 binfmt handler, whose functions ran natively before.
    A record persisted before the marker existed counts as undeclared.
    """
    from ministack.services import lambda_svc as _lam

    monkeypatch.setattr(_lam, "_functions", {
        "declared-arm": {"architectures_declared": True},
        "declared-x86": {"architectures_declared": True},
        "undeclared": {"architectures_declared": False},
        "pre-marker-record": {},
    })

    assert _lam._declared_docker_platform(
        {"FunctionName": "declared-arm", "Architectures": ["arm64"]}) == "linux/arm64"
    assert _lam._declared_docker_platform(
        {"FunctionName": "declared-x86", "Architectures": ["x86_64"]}) == "linux/amd64"
    assert _lam._declared_docker_platform(
        {"FunctionName": "undeclared", "Architectures": ["x86_64"]}) is None
    assert _lam._declared_docker_platform(
        {"FunctionName": "pre-marker-record", "Architectures": ["x86_64"]}) is None
    assert _lam._declared_docker_platform({"FunctionName": "never-created"}) is None


def test_lambda_host_docker_arch_names_the_image_architecture(monkeypatch):
    """The daemon reports x86_64/aarch64; image metadata says amd64/arm64."""
    from ministack.services import lambda_svc as _lam

    for daemon, expected in (("x86_64", "amd64"), ("aarch64", "arm64")):
        monkeypatch.setattr(_lam, "_host_docker_arch_cache", [])
        client = type("C", (), {"info": staticmethod(lambda d=daemon: {"Architecture": d})})()
        assert _lam._host_docker_arch(client) == expected


def test_lambda_docker_flags_platform_wins_and_never_falls_back(monkeypatch):
    """--platform in LAMBDA_DOCKER_FLAGS is parsed (it was silently ignored), beats the declared
    platform, and a host that cannot run it raises instead of falling back to the host's."""
    assert lsvc._parse_docker_flags("--platform linux/amd64 -m 256m") == {"platform": "linux/amd64", "mem_limit": "256m"}
    assert lsvc._parse_docker_flags("--platform=linux/arm64")["platform"] == "linux/arm64"
    assert "platform" not in lsvc._parse_docker_flags("--privileged")

    monkeypatch.setattr(lsvc, "LAMBDA_DOCKER_FLAGS", "--platform linux/amd64")
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: False)
    monkeypatch.setattr(lsvc, "_host_docker_arch_cache", [])
    monkeypatch.setattr(lsvc, "_unrunnable_docker_platforms", set())
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    monkeypatch.setattr(lsvc, "_functions", lsvc.AccountRegionScopedDict())
    lsvc._functions["flag-fn"] = {"architectures_declared": True}
    runs, pulls = [], []

    def _run(**kwargs):
        runs.append(kwargs.get("platform"))
        container = _mk_container(running=False)
        container.logs.return_value = b"exec /lambda-entrypoint.sh: exec format error"
        container.ports = {"8080/tcp": [{"HostPort": "9999"}]}
        return container

    client = MagicMock()
    client.info.return_value = {"Architecture": "aarch64"}
    client.containers.run = client.containers.create = _run
    client.images.get.return_value = MagicMock(attrs={"Architecture": "arm64"})
    client.images.pull.side_effect = lambda image, platform=None: pulls.append(platform)
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: client)
    config = {"FunctionName": "flag-fn", "Runtime": "python3.12", "Handler": "index.handler", "PackageType": "Zip",
              "Timeout": 3, "MemorySize": 128, "Architectures": ["arm64"],
              "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:flag-fn"}
    with pytest.raises(Exception, match="LAMBDA_DOCKER_FLAGS --platform linux/amd64"):
        lsvc._spawn_lambda_container(config, _make_zip("def handler(e, c): pass"))
    assert runs == ["linux/amd64"] and pulls == ["linux/amd64"] and not lsvc._unrunnable_docker_platforms


@pytest.mark.parametrize("failure,remembered", [
    # What the runtime image logged as it died on GitHub's x86_64 and arm64
    # runners (no binfmt handler) for a function declaring the other platform.
    (b"exec /lambda-entrypoint.sh: exec format error", True),
    (b"some unrelated crash", False),
    # An Image function's own entrypoint, broken whatever the platform.
    (b"exec /app/entry.sh: exec format error", False),
    # Docker's error carries the request URL, ?platform=linux%2Famd64 included.
    ('400 Client Error for http+docker://localhost/v1.53/containers/create?platform=linux%2Famd64: '
     'Bad Request ("invalid mount config for type "bind": bind source path does not exist")', False),
    # Another spawn swapped the runtime tag between this one's pull and create.
    ("404 Client Error: image with reference public.ecr.aws/lambda/python:3.12 was found "
     "but does not match the specified platform: wanted linux/amd64, actual: linux/arm64", False),
])
def test_lambda_unrunnable_declared_platform_is_remembered(monkeypatch, tmp_path, failure, remembered):
    """A host that cannot run a declared platform falls back to its own once.

    On an arm64 host with no amd64 emulation, a function declaring x86_64 used
    to relearn that on every cold start: pull the amd64 image over the runtime
    tag, start a container that dies with an exec-format error, then pull the
    host's image back. Once a container has failed for its architecture, later
    spawns run on the host's straight away. A container that died for another
    reason, or could not be created for one, says nothing about the host, so
    the platform is pinned again.
    """
    monkeypatch.setattr(lsvc, "LAMBDA_DOCKER_FLAGS", "")
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: False)
    monkeypatch.setattr(lsvc, "_host_docker_arch_cache", [])
    monkeypatch.setattr(lsvc, "_unrunnable_docker_platforms", set())
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    monkeypatch.setattr(lsvc, "_functions", lsvc.AccountRegionScopedDict())
    lsvc._functions["arch-x86-fn"] = {"architectures_declared": True}

    runs, pulls = [], []

    def _run(**kwargs):
        runs.append(kwargs.get("platform"))
        if kwargs.get("platform") == "linux/amd64" and isinstance(failure, str):
            raise RuntimeError(failure)
        container = _mk_container(running=kwargs.get("platform") != "linux/amd64")
        container.logs.return_value = failure
        container.ports = {"8080/tcp": [{"HostPort": "9999"}]}
        return container

    client = MagicMock()
    client.info.return_value = {"Architecture": "aarch64"}
    client.containers.run = _run
    client.containers.create = _run
    client.images.get.return_value = MagicMock(attrs={"Architecture": "arm64"})
    client.images.pull.side_effect = lambda image, platform=None: pulls.append(platform)
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: client)

    config = {
        "FunctionName": "arch-x86-fn", "Runtime": "python3.12", "Handler": "index.handler",
        "PackageType": "Zip", "Timeout": 3, "MemorySize": 128, "Architectures": ["x86_64"],
        "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:arch-x86-fn",
    }
    code = _make_zip("def handler(e, c): pass")
    # A refused bind mount is retried once with the code copied in.
    pinned = ["linux/amd64"] * (2 if "bind source path" in str(failure) else 1)
    lsvc._spawn_lambda_container(config, code)
    assert runs == pinned + [None]
    assert pulls == ["linux/amd64"]

    runs.clear(), pulls.clear()
    lsvc._spawn_lambda_container(config, code)
    if remembered:
        assert runs == [None] and pulls == []
        # A handler installed since takes effect after a reset. The reset runs
        # on throwaway state: the code caches are shared with the live server.
        _fresh_extract_cache(monkeypatch, tmp_path)
        for name in ("_layers", "_esms", "_function_urls", "_kinesis_positions",
                     "_dynamodb_stream_positions", "_dynamodb_stream_retries", "_esm_backoff_until"):
            monkeypatch.setattr(lsvc, name, lsvc.AccountRegionScopedDict())
        monkeypatch.setattr(lsvc, "_pool_clear_all", lambda: None)
        lsvc.reset()
        assert lsvc._unrunnable_docker_platforms == set()
    else:
        assert runs == pinned + [None] and pulls == ["linux/amd64"]


# ─────────────────────────────── SnapStart ───────────────────────────────


def _snap_wait_active(lam, fname, qualifier=None):
    kw = {"FunctionName": fname}
    if qualifier:
        kw["Qualifier"] = qualifier
    for _ in range(40):
        cfg = lam.get_function_configuration(**kw)
        if cfg["State"] == "Active":
            return cfg
        time.sleep(0.25)
    raise AssertionError(f"{fname}:{qualifier} never became Active")


def test_snapstart_defaults_off(lam):
    fname = f"snap-default-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _zip_lambda(_LAMBDA_CODE)},
    )
    try:
        cfg = lam.get_function_configuration(FunctionName=fname)
        assert cfg["SnapStart"] == {"ApplyOn": "None", "OptimizationStatus": "Off"}
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_lifecycle_published_version_reports_on(lam):
    """AWS: $LATEST echoes ApplyOn with OptimizationStatus Off; publishing
    takes the snapshot, so the version reports On and transitions
    Pending → Active."""
    fname = f"snap-life-{_uuid_mod.uuid4().hex[:8]}"
    created = lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _zip_lambda(_LAMBDA_CODE)},
        SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        assert created["SnapStart"] == {
            "ApplyOn": "PublishedVersions", "OptimizationStatus": "Off",
        }
        _snap_wait_active(lam, fname)

        ver = lam.publish_version(FunctionName=fname)
        assert ver["SnapStart"] == {
            "ApplyOn": "PublishedVersions", "OptimizationStatus": "On",
        }
        vcfg = _snap_wait_active(lam, fname, qualifier=ver["Version"])
        assert vcfg["SnapStart"]["OptimizationStatus"] == "On"

        # $LATEST never has a snapshot.
        latest = lam.get_function_configuration(FunctionName=fname)
        assert latest["SnapStart"] == {
            "ApplyOn": "PublishedVersions", "OptimizationStatus": "Off",
        }
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_create_with_publish_stamps_version_one(lam):
    fname = f"snap-pub1-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _zip_lambda(_LAMBDA_CODE)},
        SnapStart={"ApplyOn": "PublishedVersions"}, Publish=True,
    )
    try:
        vcfg = _snap_wait_active(lam, fname, qualifier="1")
        assert vcfg["SnapStart"] == {
            "ApplyOn": "PublishedVersions", "OptimizationStatus": "On",
        }
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_update_function_configuration_roundtrip(lam):
    fname = f"snap-upd-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _zip_lambda(_LAMBDA_CODE)},
    )
    try:
        _snap_wait_active(lam, fname)
        updated = lam.update_function_configuration(
            FunctionName=fname, SnapStart={"ApplyOn": "PublishedVersions"},
        )
        assert updated["SnapStart"] == {
            "ApplyOn": "PublishedVersions", "OptimizationStatus": "Off",
        }
        _snap_wait_active(lam, fname)
        back = lam.update_function_configuration(
            FunctionName=fname, SnapStart={"ApplyOn": "None"},
        )
        assert back["SnapStart"] == {"ApplyOn": "None", "OptimizationStatus": "Off"}
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_rejected_for_unsupported_runtime(lam):
    fname = f"snap-badrt-{_uuid_mod.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        lam.create_function(
            FunctionName=fname, Runtime="nodejs20.x", Role=_LAMBDA_ROLE,
            Handler="index.handler", Code={"ZipFile": _make_zip_js(_NODE_CODE)},
            SnapStart={"ApplyOn": "PublishedVersions"},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

    # Enabling it later on an unsupported runtime is refused the same way.
    lam.create_function(
        FunctionName=fname, Runtime="nodejs20.x", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip_js(_NODE_CODE)},
    )
    try:
        _snap_wait_active(lam, fname)
        with pytest.raises(ClientError) as exc:
            lam.update_function_configuration(
                FunctionName=fname, SnapStart={"ApplyOn": "PublishedVersions"},
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_rejected_with_large_ephemeral_storage(lam):
    fname = f"snap-eph-{_uuid_mod.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        lam.create_function(
            FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
            Handler="index.handler", Code={"ZipFile": _zip_lambda(_LAMBDA_CODE)},
            SnapStart={"ApplyOn": "PublishedVersions"},
            EphemeralStorage={"Size": 1024},
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"

    # Raising ephemeral storage past 512 MB while SnapStart is on is refused.
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _zip_lambda(_LAMBDA_CODE)},
        SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        _snap_wait_active(lam, fname)
        with pytest.raises(ClientError) as exc:
            lam.update_function_configuration(
                FunctionName=fname, EphemeralStorage={"Size": 1024},
            )
        assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
    finally:
        lam.delete_function(FunctionName=fname)


# ──────────── docker executor: shared extraction cache (issue #1600) ────────────


_SPAWN_LEAK_CONFIG = {
    "FunctionName": "leak-fn", "Runtime": "python3.12",
    "Handler": "index.handler", "PackageType": "Zip", "Timeout": 3,
    "MemorySize": 128,
    "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:leak-fn",
}


def _fresh_extract_cache(monkeypatch, tmp_path):
    """Point the extraction cache at an empty per-test root."""
    monkeypatch.setattr(lsvc, "_DOCKER_EXTRACT_CACHE", str(tmp_path / "extract"))
    monkeypatch.setattr(lsvc, "_docker_extract_dirs", {})
    # reset() below also removes the provided-runtime cache, which this process shares with its server.
    monkeypatch.setattr(lsvc, "_PROVIDED_CODE_CACHE", str(tmp_path / "provided"))
    monkeypatch.setattr(lsvc, "_provided_code_dirs", {})


def _count_extractions(monkeypatch):
    calls = []
    real = lsvc._extract_zip_preserving_mode

    def counting(zf, dest):
        calls.append(dest)
        return real(zf, dest)

    monkeypatch.setattr(lsvc, "_extract_zip_preserving_mode", counting)
    return calls


def test_spawn_failure_on_corrupt_zip_leaves_no_extraction(monkeypatch, tmp_path):
    """A corrupt code zip raises out of the cache build; no partial tree may
    linger on disk and nothing may be registered in the cache (issue #1600)."""
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: object())
    _fresh_extract_cache(monkeypatch, tmp_path)

    with pytest.raises(zipfile.BadZipFile):
        lsvc._spawn_lambda_container(dict(_SPAWN_LEAK_CONFIG), b"this is not a zip")

    assert lsvc._docker_extract_dirs == {}
    assert not os.path.exists(lsvc._DOCKER_EXTRACT_CACHE) or not os.listdir(
        lsvc._DOCKER_EXTRACT_CACHE)


def test_spawn_failure_after_extraction_keeps_the_cache(monkeypatch, tmp_path):
    """images.get raising anything other than ImageNotFound (the reported
    case: a socket read timeout) propagates after extraction. The extracted
    tree stays in the content-addressed cache — that is the point of it — and
    the retry reuses it without a second unpack (issue #1600)."""
    monkeypatch.setattr(lsvc, "_docker_available", True)
    fake_client = MagicMock()
    fake_client.images.get.side_effect = TimeoutError("Read timed out.")
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: fake_client)
    _fresh_extract_cache(monkeypatch, tmp_path)
    extractions = _count_extractions(monkeypatch)
    code = _make_zip("def handler(e, c): pass")

    for _ in range(2):
        with pytest.raises(TimeoutError):
            lsvc._spawn_lambda_container(dict(_SPAWN_LEAK_CONFIG), code)

    assert len(extractions) == 1, "second cold start must reuse the cached tree"
    (key,) = lsvc._docker_extract_dirs
    assert key.startswith("code-") and os.path.isdir(lsvc._docker_extract_dirs[key])



def _pinned_arm64_spawn(monkeypatch, tmp_path, containers):
    """A fake daemon for an arm64-pinned function on an arm64 host whose
    ``containers.create`` hands out ``containers`` in order. MiniStack runs in
    a container (the Testcontainers case), so code goes in by docker cp."""
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: True)
    monkeypatch.setattr(lsvc, "_functions", {"leak-fn": {"architectures_declared": True}})
    monkeypatch.setattr(lsvc, "_host_docker_arch_cache", [])
    fake_client = MagicMock()
    fake_client.info.return_value = {"Architecture": "aarch64"}
    fake_client.images.get.return_value.attrs = {"Architecture": "arm64"}
    fake_client.containers.create.side_effect = list(containers)
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: fake_client)
    _fresh_extract_cache(monkeypatch, tmp_path)
    config = dict(_SPAWN_LEAK_CONFIG, Architectures=["arm64"])
    return fake_client, config


@pytest.mark.parametrize("error", [
    pytest.param(lambda: __import__("requests").exceptions.ReadTimeout(
        "UnixHTTPConnectionPool(host='localhost', port=None): Read timed out."), id="requests-read-timeout"),
    pytest.param(lambda: __import__("requests").exceptions.ConnectionError("Connection aborted."),
                 id="requests-connection-error"),
    pytest.param(lambda: TimeoutError("timed out"), id="socket-timeout"),
])
def test_spawn_start_transport_error_removes_container_without_platform_fallback(
        monkeypatch, tmp_path, caplog, error):
    """A daemon transport failure after create() must not leave the created
    container behind, and is not evidence the host cannot run the declared
    platform: it propagates instead of spawning a second, host-arch container."""
    exc = error()
    leaked = MagicMock(id="c-timeout")
    leaked.start.side_effect = exc
    fake_client, config = _pinned_arm64_spawn(monkeypatch, tmp_path, [leaked])

    with caplog.at_level("WARNING", logger=lsvc.logger.name):
        with pytest.raises(type(exc)):
            lsvc._spawn_lambda_container(config, _make_zip("def handler(e, c): pass"))

    leaked.remove.assert_called_once_with(force=True, v=True)
    assert fake_client.containers.create.call_count == 1
    assert fake_client.containers.create.call_args.kwargs["platform"] == "linux/arm64"
    assert "cannot run it" not in caplog.text


def test_spawn_platform_error_removes_container_then_falls_back(monkeypatch, tmp_path):
    """A daemon refusal that is about the platform still falls back to the
    host's architecture, and the refused container is removed first."""
    import docker

    refused = MagicMock(id="c-refused")
    refused.start.side_effect = docker.errors.APIError(
        "exec /lambda-entrypoint.sh: exec format error")
    fallback = MagicMock(id="c-fallback")
    fake_client, config = _pinned_arm64_spawn(monkeypatch, tmp_path, [refused, fallback])

    container, _tmpdir = lsvc._spawn_lambda_container(config, _make_zip("def handler(e, c): pass"))

    assert container is fallback
    refused.remove.assert_called_once_with(force=True, v=True)
    fallback.remove.assert_not_called()
    first, second = fake_client.containers.create.call_args_list
    assert first.kwargs["platform"] == "linux/arm64"
    assert second.kwargs.get("platform") != "linux/arm64"


def test_docker_extracted_dir_is_content_addressed(monkeypatch, tmp_path):
    """Identical blobs share one tree; different blobs and kinds get their
    own. The dirs are what every container of that code receives (read-only
    bind mount or docker cp), so sharing is invisible from inside."""
    _fresh_extract_cache(monkeypatch, tmp_path)
    extractions = _count_extractions(monkeypatch)
    code_a = _make_zip("def handler(e, c): return 1")
    code_b = _make_zip("def handler(e, c): return 2")

    d1 = lsvc._docker_extracted_dir(code_a, "code")
    d2 = lsvc._docker_extracted_dir(code_a, "code")
    d3 = lsvc._docker_extracted_dir(code_b, "code")
    d4 = lsvc._docker_extracted_dir(code_a, "layer")
    assert d1 == d2 and len({d1, d3, d4}) == 3
    assert len(extractions) == 3
    assert os.path.exists(os.path.join(d1, "index.py"))


def test_context_arn_shim_survives_a_cached_code_dir(tmp_path):
    """On a shared cached code dir the shim file already exists from the first
    cold start; recognizing our own content must return the shim handler
    rather than silently running the container without the shim."""
    code_dir = tmp_path / "code"
    code_dir.mkdir()
    first = lsvc._write_context_arn_shim(str(code_dir), "python3.12", "index.handler")
    second = lsvc._write_context_arn_shim(str(code_dir), "python3.12", "index.handler")
    assert first == second == "_msctx_shim.handler"
    # A same-named file that came from the user's own zip is left alone.
    (code_dir / "_msctx_shim.js").write_text("// user's own module")
    assert lsvc._write_context_arn_shim(str(code_dir), "nodejs20.x", "index.handler") is None


def test_context_arn_shim_concurrent_cold_starts_all_get_the_shim(tmp_path):
    """Concurrent cold starts of one function write the shim into the same code dir; each gets it."""
    import threading

    code_dir = tmp_path / "code"
    code_dir.mkdir()
    barrier = threading.Barrier(8)
    results = []

    def cold_start():
        barrier.wait()
        results.append(lsvc._write_context_arn_shim(str(code_dir), "nodejs22.x", "lambda.handler"))

    threads = [threading.Thread(target=cold_start) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == ["_msctx_shim.handler"] * 8
    assert sorted(p.name for p in code_dir.iterdir()) == ["_msctx_shim.cjs"]



@pytest.mark.skipif(not shutil.which("node"), reason="node not installed")
def test_node_context_shim_runs_in_a_type_module_package(tmp_path):
    """A package.json with "type": "module" makes Node load every .js file as
    ESM, so a CommonJS shim named .js failed on `require` before the handler
    ran (#2504). On AWS the same zip runs; the shim is now a .cjs file."""
    import subprocess

    code_dir = tmp_path / "task"
    (code_dir / "dist").mkdir(parents=True)
    (code_dir / "package.json").write_text('{"type": "module"}')
    (code_dir / "dist" / "index.js").write_text(
        "export const handler = async (event, context) =>\n"
        "  ({ ok: true, arn: context.invokedFunctionArn, x: event.x });\n"
    )
    assert lsvc._write_context_arn_shim(str(code_dir), "nodejs24.x", "dist/index.handler") == "_msctx_shim.handler"
    assert not (code_dir / "_msctx_shim.js").exists()
    arn = "arn:aws:lambda:us-east-1:000000000000:function:esm"
    env = {**os.environ, "LAMBDA_TASK_ROOT": str(code_dir), "_MS_REAL_HANDLER": "dist/index.handler",
           "_LAMBDA_FUNCTION_ARN": arn}
    script = ("require(process.argv[1]).handler({x: 7}, {})"
              ".then((r) => process.stdout.write(JSON.stringify(r)));")
    proc = subprocess.run(["node", "-e", script, str(code_dir / "_msctx_shim.cjs")],
                          env=env, capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == {"ok": True, "arn": arn, "x": 7}
    # The runtime tries .js and .mjs before .cjs: a user's module of either name
    # would shadow the shim, so the handler then runs unwrapped.
    for ext in (".js", ".mjs"):
        (code_dir / f"_msctx_shim{ext}").write_text("// user's own module")
        assert lsvc._write_context_arn_shim(str(code_dir), "nodejs24.x", "dist/index.handler") is None
        (code_dir / f"_msctx_shim{ext}").unlink()


@pytest.mark.skipif(not shutil.which("node"), reason="node not installed")
def test_node_context_shim_downgrades_https_to_the_gateway(tmp_path):
    """The response submitters the CDK bundles into its custom-resource
    handlers build the ResponseURL PUT from the URL's hostname and path only
    and hand it to https.request, so it goes out over TLS to port 443
    whatever the URL says, and in the docker executor a Node custom resource
    never signalled its stack. The shim the executor injects turns that into a plain
    HTTP request on the gateway port for the gateway hosts, and only those."""
    import http.server
    import subprocess
    import threading

    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            seen.append((self.command, self.path, self.headers.get("Host")))
            self.send_response(200)
            self.end_headers()

        do_GET = do_PUT

        def log_message(self, *args):
            pass

    # The advertised-host case below dials a second loopback address the shim
    # does not know by default; Linux answers on all of 127/8, so bind wide
    # there and stay on 127.0.0.1 elsewhere.
    on_linux = sys.platform.startswith("linux")
    server = http.server.HTTPServer(("0.0.0.0" if on_linux else "127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        code_dir = tmp_path / "task"
        code_dir.mkdir()
        (code_dir / "index.js").write_text(
            "const https = require('https');\n"
            "exports.handler = (event) => new Promise((resolve, reject) => {\n"
            "  const done = (res) => resolve({status: res.statusCode});\n"
            "  let req;\n"
            "  if (event.form === 'string') {\n"
            "    req = https.request('https://' + event.host + '/_ministack/cfn-response/tok', {method: 'PUT'}, done);\n"
            "  } else if (event.form === 'get') {\n"
            "    req = https.get({hostname: event.host, path: '/_ministack/cfn-response/tok'}, done);\n"
            "  } else {\n"
            "    const opts = {hostname: event.host, path: '/_ministack/cfn-response/tok', method: 'PUT'};\n"
            "    if (event.port) opts.port = event.port;\n"
            "    req = https.request(opts, done);\n"
            "  }\n"
            "  req.on('error', reject);\n"
            "  if (event.form !== 'get') req.end('{}');\n"
            "});\n"
        )
        assert lsvc._write_context_arn_shim(str(code_dir), "nodejs20.x", "index.handler") == "_msctx_shim.handler"
        env = {
            **os.environ,
            "LAMBDA_TASK_ROOT": str(code_dir),
            "_MS_REAL_HANDLER": "index.handler",
            "AWS_ENDPOINT_URL": f"http://127.0.0.1:{port}",
            "_MS_GATEWAY_HOSTS": "127.0.0.2",
        }
        script = (
            "const s = require(process.argv[1]);"
            "const event = {host: process.argv[2], port: process.argv[3] ? Number(process.argv[3]) : undefined,"
            "  form: process.argv[4] || 'options'};"
            "s.handler(event, {}).then("
            "  (r) => process.stdout.write(JSON.stringify(r)),"
            "  (e) => process.stdout.write(JSON.stringify({error: e.code || String(e)})));"
        )

        def run(host, hport=None, form="options"):
            proc = subprocess.run(
                ["node", "-e", script, str(code_dir / "_msctx_shim.cjs"), host, str(hport or ""), form],
                env=env, capture_output=True, text=True, timeout=30,
            )
            assert proc.returncode == 0, proc.stderr
            return json.loads(proc.stdout)

        # The CDK shape: hostname and path only, https default port. The gateway
        # host becomes http on the gateway port.
        assert run("127.0.0.1") == {"status": 200}
        assert seen[-1] == ("PUT", "/_ministack/cfn-response/tok", f"127.0.0.1:{port}")
        # An explicit 443 is the same case; so is the advertised gateway host
        # the container learns through _MS_GATEWAY_HOSTS.
        assert run("127.0.0.1", 443) == {"status": 200}
        if on_linux:
            assert run("127.0.0.2") == {"status": 200}
            assert seen[-1] == ("PUT", "/_ministack/cfn-response/tok", f"127.0.0.2:{port}")
        # The string-URL and https.get forms take the same path.
        assert run("127.0.0.1", form="string") == {"status": 200}
        assert seen[-1][0] == "PUT"
        assert run("127.0.0.1", form="get") == {"status": 200}
        assert seen[-1][0] == "GET"
        # An explicit other port on a gateway host keeps TLS: the request is
        # not downgraded and finds no TLS listener there.
        assert "error" in run("127.0.0.1", port + 1)
        assert seen[-1][2] != f"127.0.0.1:{port + 1}"
        # Every other host keeps real TLS on 443 (here: nothing listens).
        assert "error" in run("localhost.invalid")
    finally:
        server.shutdown()
        server.server_close()


def test_node_context_shim_keeps_https_to_a_tls_gateway(tmp_path):
    """Under USE_SSL the gateway speaks only TLS: the container shim must not downgrade a request to it."""
    import http.server
    import subprocess
    import threading

    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        code_dir = tmp_path / "task"
        code_dir.mkdir()
        (code_dir / "index.js").write_text(
            "const https = require('https');\n"
            "exports.handler = (event) => new Promise((resolve) => {\n"
            "  https.get({hostname: '127.0.0.1', port: event.port, path: '/probe'}, (res) => resolve({status: res.statusCode}))\n"
            "    .on('error', (e) => resolve({error: e.code || String(e)}));\n"
            "});\n"
        )
        assert lsvc._write_context_arn_shim(str(code_dir), "nodejs20.x", "index.handler") == "_msctx_shim.handler"
        env = {**os.environ, "LAMBDA_TASK_ROOT": str(code_dir), "_MS_REAL_HANDLER": "index.handler",
               "AWS_ENDPOINT_URL": f"https://127.0.0.1:{port}"}
        script = ("require(process.argv[1]).handler({port: Number(process.argv[2])}, {})"
                  ".then((r) => process.stdout.write(JSON.stringify(r)));")
        proc = subprocess.run(["node", "-e", script, str(code_dir / "_msctx_shim.cjs"), str(port)],
                              env=env, capture_output=True, text=True, timeout=30)
        assert proc.returncode == 0, proc.stderr
        # Still TLS: the plain-HTTP listener never sees the request as HTTP.
        assert "error" in json.loads(proc.stdout)
        assert seen == []
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.skipif(not shutil.which("node"), reason="node not installed")
def test_node_context_shim_sends_the_https_default_port_to_a_tls_gateway(tmp_path):
    """Under USE_SSL a CDK or cfn-response style PUT (no port, or 443) reaches the gateway port over TLS."""
    import http.server
    import ssl
    import subprocess
    import threading

    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            seen.append((self.path, self.headers.get("Host")))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    cert, key = tmp_path / "gw.crt", tmp_path / "gw.key"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(cert),
        "-days", "1", "-subj", "/CN=gateway", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    ], check=True, capture_output=True)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(str(cert), str(key))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        code_dir = tmp_path / "task"
        code_dir.mkdir()
        (code_dir / "index.js").write_text(
            "const https = require('https');\n"
            "exports.handler = (event) => new Promise((resolve) => {\n"
            "  const opts = {hostname: '127.0.0.1', path: '/_ministack/cfn-response/tok', method: 'PUT'};\n"
            "  if (event.port) opts.port = event.port;\n"
            "  const req = event.url ? https.request(event.url, {method: 'PUT'}) : https.request(opts);\n"
            "  req.on('response', (res) => resolve({status: res.statusCode}));\n"
            "  req.on('error', (e) => resolve({error: e.code || String(e)}));\n"
            "  req.end('{}');\n"
            "});\n"
        )
        assert lsvc._write_context_arn_shim(str(code_dir), "nodejs20.x", "index.handler") == "_msctx_shim.handler"
        env = {**os.environ, "LAMBDA_TASK_ROOT": str(code_dir), "_MS_REAL_HANDLER": "index.handler",
               "AWS_ENDPOINT_URL": f"https://127.0.0.1:{port}", "NODE_EXTRA_CA_CERTS": str(cert)}
        script = ("require(process.argv[1]).handler(JSON.parse(process.argv[2]), {})"
                  ".then((r) => process.stdout.write(JSON.stringify(r)));")

        def run(event):
            proc = subprocess.run(["node", "-e", script, str(code_dir / "_msctx_shim.cjs"), json.dumps(event)],
                                  env=env, capture_output=True, text=True, timeout=30)
            assert proc.returncode == 0, proc.stderr
            return json.loads(proc.stdout)

        # The CDK shape (no port), the cfn-response shape (443) and a URL without a port.
        assert run({}) == {"status": 200}
        assert run({"port": 443}) == {"status": 200}
        assert run({"url": "https://127.0.0.1/_ministack/cfn-response/tok"}) == {"status": 200}
        assert [path for path, _host in seen] == ["/_ministack/cfn-response/tok"] * 3
        assert all(host == f"127.0.0.1:{port}" for _path, host in seen)
        # Any other explicit port is left alone.
        assert "error" in run({"port": port + 1})
        assert len(seen) == 3
    finally:
        server.shutdown()
        server.server_close()


def test_extract_cache_sweep_is_reference_based(monkeypatch, tmp_path):
    """The sweep drops extracted trees whose blob no longer backs any
    function, version, or layer version — and only those. References are read
    from stored CodeSha256 values (base64), never by re-hashing blobs."""
    import base64 as _b64
    import hashlib as _hashlib

    from ministack.core.responses import AccountRegionScopedDict
    _fresh_extract_cache(monkeypatch, tmp_path)
    code_a, code_b = _make_zip("def handler(e,c): return 1"), _make_zip("def handler(e,c): return 2")
    layer_z = _make_zip("def handler(e,c): return 3")
    d_a = lsvc._docker_extracted_dir(code_a, "code")
    d_b = lsvc._docker_extracted_dir(code_b, "code")
    d_l = lsvc._docker_extracted_dir(layer_z, "layer")

    def b64(blob):
        return _b64.b64encode(_hashlib.sha256(blob).digest()).decode()

    funcs = AccountRegionScopedDict()
    funcs["fn-a"] = {"config": {"CodeSha256": b64(code_a)},
                     "versions": {"1": {"config": {"CodeSha256": b64(code_a)}}}}
    layers = AccountRegionScopedDict()
    layers["shared"] = {"versions": [{"Content": {"CodeSha256": b64(layer_z)}}]}
    monkeypatch.setattr(lsvc, "_functions", funcs)
    monkeypatch.setattr(lsvc, "_layers", layers)

    lsvc._sweep_extract_cache()
    assert os.path.isdir(d_a) and os.path.isdir(d_l)
    assert not os.path.isdir(d_b), "unreferenced code tree must be evicted"
    assert set(lsvc._docker_extract_dirs) == {f"code-{_hashlib.sha256(code_a).hexdigest()}",
                                              f"layer-{_hashlib.sha256(layer_z).hexdigest()}"}

    # Last references gone -> everything evicted.
    del funcs["fn-a"]
    layers["shared"]["versions"] = []
    lsvc._sweep_extract_cache()
    assert lsvc._docker_extract_dirs == {}
    assert not os.path.isdir(d_a) and not os.path.isdir(d_l)


def test_delete_and_update_paths_trigger_the_sweep(lam, monkeypatch):
    """DeleteFunction, UpdateFunctionCode and DeleteLayerVersion are the
    moments references disappear; each must run the cache sweep."""
    calls = []
    monkeypatch.setattr(lsvc, "_sweep_extract_cache", lambda: calls.append(1))
    import base64 as _b64
    fname = f"sweep-hooks-{_uuid_mod.uuid4().hex[:8]}"
    lsvc._create_function({"FunctionName": fname, "Runtime": "python3.12",
                           "Role": _LAMBDA_ROLE, "Handler": "index.handler",
                           "Code": {"ZipFile": _b64.b64encode(
                               _make_zip("def handler(e,c): return 1")).decode()}})
    lsvc._update_code(fname, {"ZipFile": _b64.b64encode(
        _make_zip("def handler(e,c): return 2")).decode()})
    lsvc._delete_function(fname, {})
    lsvc._publish_layer_version("sweep-layer", {"Content": {"ZipFile": _b64.b64encode(
        _make_zip("x = 1")).decode()}})
    lsvc._delete_layer_version("sweep-layer", 1)
    assert len(calls) >= 3, calls


def test_reset_clears_the_extraction_cache(monkeypatch, tmp_path):
    _fresh_extract_cache(monkeypatch, tmp_path)
    lsvc._docker_extracted_dir(_make_zip("def handler(e, c): pass"), "code")
    assert lsvc._docker_extract_dirs
    lsvc.reset()
    assert lsvc._docker_extract_dirs == {}
    assert not os.path.exists(lsvc._DOCKER_EXTRACT_CACHE)


def _make_zip_multi(files: dict) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, code in files.items():
            zf.writestr(name, code)
    return buf.getvalue()


def _snap_wait_state(lam, fname, qualifier, want, attempts=60):
    for _ in range(attempts):
        cfg = lam.get_function_configuration(FunctionName=fname, Qualifier=qualifier)
        if cfg["State"] == want:
            return cfg
        time.sleep(0.25)
    raise AssertionError(f"{fname}:{qualifier} never reached {want} (last: {cfg['State']})")


def test_snapstart_publish_initializes_and_pending_version_conflicts(lam):
    """SnapStart moves init to PublishVersion: while the environment spins up
    the version is Pending and Invoke answers ResourceConflictException; once
    Active the first invoke hits the pre-warmed environment."""
    fname = f"snap-pend-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "import time\n"
        "time.sleep(2)\n"
        "def handler(event, context):\n"
        "    return {'ok': True}\n"
    )
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _zip_lambda(code)},
        SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        _snap_wait_active(lam, fname)
        ver = lam.publish_version(FunctionName=fname)
        assert ver["State"] == "Pending"
        with pytest.raises(ClientError) as exc:
            lam.invoke(FunctionName=fname, Qualifier=ver["Version"], Payload=b"{}")
        assert exc.value.response["Error"]["Code"] == "ResourceConflictException"

        _snap_wait_state(lam, fname, ver["Version"], "Active")
        resp = lam.invoke(FunctionName=fname, Qualifier=ver["Version"], Payload=b"{}")
        assert json.loads(resp["Payload"].read()) == {"ok": True}
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_publish_fails_version_on_broken_init(lam):
    """An init that raises fails the *publish*: the version lands State=Failed
    (AWS's failed-snapshot surface) instead of erroring at first invoke."""
    fname = f"snap-fail-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _zip_lambda("raise RuntimeError('boom-init')\n")},
        SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        _snap_wait_active(lam, fname)
        ver = lam.publish_version(FunctionName=fname)
        cfg = _snap_wait_state(lam, fname, ver["Version"], "Failed")
        assert cfg["StateReasonCode"] == "FunctionError"
        assert cfg["StateReason"] == "An error occurred during function initialization."
    finally:
        lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
def test_snapstart_docker_publish_runs_init_once_and_fails_a_broken_init(lam):
    fname = f"snap-docker-{_uuid_mod.uuid4().hex[:8]}"
    good = ("import os\n_path = '/tmp/inits'\nopen(_path, 'a').write('x')\n"
            "def handler(event, context):\n    return len(open(_path).read())\n")
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
        Code={"ZipFile": _zip_lambda(good)}, SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        _snap_wait_active(lam, fname)
        ver = lam.publish_version(FunctionName=fname)["Version"]
        _snap_wait_state(lam, fname, ver, "Active", attempts=240)
        out = lam.invoke(FunctionName=fname, Qualifier=ver)
        assert json.loads(out["Payload"].read()) == 1
        lam.update_function_code(FunctionName=fname, ZipFile=_zip_lambda("raise RuntimeError('boom-init')\n"))
        lam.get_waiter("function_updated_v2").wait(FunctionName=fname)
        bad = lam.publish_version(FunctionName=fname)["Version"]
        cfg = _snap_wait_state(lam, fname, bad, "Failed", attempts=240)
        assert cfg["StateReasonCode"] == "FunctionError"
        assert "LastUpdateStatus" not in cfg
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_version_reports_last_update_status_only_when_active(lam):
    fname = f"snap-lus-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _zip_lambda(
            "import time\ntime.sleep(2)\ndef handler(event, context):\n    return 1\n")},
        SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        _snap_wait_active(lam, fname)
        good = lam.publish_version(FunctionName=fname)
        assert good["State"] == "Pending"
        assert "LastUpdateStatus" not in good
        pending = lam.get_function_configuration(FunctionName=fname, Qualifier=good["Version"])
        assert pending["State"] == "Pending"
        assert "LastUpdateStatus" not in pending
        active = _snap_wait_state(lam, fname, good["Version"], "Active")
        assert active["LastUpdateStatus"] == "Successful"
        for key in ("StateReason", "StateReasonCode", "LastUpdateStatusReason", "LastUpdateStatusReasonCode"):
            assert key not in active
        latest = lam.get_function_configuration(FunctionName=fname)
        assert latest["State"] == "Active"
        for key in ("StateReason", "StateReasonCode", "LastUpdateStatusReason", "LastUpdateStatusReasonCode"):
            assert key not in latest

        lam.update_function_code(
            FunctionName=fname,
            ZipFile=_zip_lambda("raise RuntimeError('init fails')\n"),
        )
        lam.get_waiter("function_updated_v2").wait(FunctionName=fname)
        bad = lam.publish_version(FunctionName=fname)
        assert "LastUpdateStatus" not in bad
        failed = _snap_wait_state(lam, fname, bad["Version"], "Failed")
        assert "LastUpdateStatus" not in failed
        assert "LastUpdateStatusReason" not in failed
        assert "LastUpdateStatusReasonCode" not in failed
    finally:
        lam.delete_function(FunctionName=fname)


_SNAP_HOOK_LIB = (
    "_before = []\n"
    "_after = []\n"
    "def register_before_snapshot(func, *args, **kwargs):\n"
    "    _before.append((func, args, kwargs))\n"
    "    return func\n"
    "def register_after_restore(func, *args, **kwargs):\n"
    "    _after.append((func, args, kwargs))\n"
    "    return func\n"
    "def get_before_snapshot():\n"
    "    return _before\n"
    "def get_after_restore():\n"
    "    return _after\n"
)

_SNAP_HOOK_HANDLER = (
    "import snapshot_restore_py as srp\n"
    "CALLS = []\n"
    "srp.register_before_snapshot(lambda: CALLS.append('before1'))\n"
    "srp.register_before_snapshot(lambda: CALLS.append('before2'))\n"
    "srp.register_after_restore(lambda: CALLS.append('after1'))\n"
    "srp.register_after_restore(lambda: CALLS.append('after2'))\n"
    "def handler(event, context):\n"
    "    return {'calls': CALLS}\n"
)


def test_snapstart_runtime_hooks_fire_on_published_version_only(lam):
    """snapshot-restore-py hooks run during a published version's init —
    before-snapshot hooks in reverse registration order, after-restore hooks
    in registration order — and never for $LATEST, which has no snapshot."""
    fname = f"snap-hook-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _make_zip_multi({
            "index.py": _SNAP_HOOK_HANDLER,
            "snapshot_restore_py.py": _SNAP_HOOK_LIB,
        })},
        SnapStart={"ApplyOn": "PublishedVersions"},
    )
    try:
        _snap_wait_active(lam, fname)
        ver = lam.publish_version(FunctionName=fname)
        _snap_wait_state(lam, fname, ver["Version"], "Active")

        resp = lam.invoke(FunctionName=fname, Qualifier=ver["Version"], Payload=b"{}")
        payload = json.loads(resp["Payload"].read())
        assert payload == {"calls": ["before2", "before1", "after1", "after2"]}

        latest = lam.invoke(FunctionName=fname, Payload=b"{}")
        assert json.loads(latest["Payload"].read()) == {"calls": []}
    finally:
        lam.delete_function(FunctionName=fname)


def test_snapstart_version_worker_is_reapable():
    """A published SnapStart version's pre-warmed worker must not be pinned by
    the keep-the-first-worker rule, or every publish holds a subprocess
    forever; the $LATEST first worker keeps its exemption."""
    from ministack.core import lambda_runtime as lr

    def _mk(version, snap_status):
        cfg = {
            "FunctionName": "reap-probe", "Runtime": "python3.12",
            "Version": version,
            "SnapStart": {"ApplyOn": "PublishedVersions",
                          "OptimizationStatus": snap_status},
            "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:reap-probe",
        }
        w = lr.Worker("reap-probe", cfg, b"")
        w.in_use = False
        w.last_used = time.time() - 10_000
        return w

    latest = _mk("$LATEST", "Off")
    snap_ver = _mk("1", "On")
    with lr._lock:
        lr._workers["000000000000:us-east-1:reap-probe:$LATEST"] = [latest]
        lr._workers["000000000000:us-east-1:reap-probe:1"] = [snap_ver]
    try:
        lr.reap_idle_workers(ttl=1)
        with lr._lock:
            assert lr._workers.get("000000000000:us-east-1:reap-probe:$LATEST") == [latest]
            assert "000000000000:us-east-1:reap-probe:1" not in lr._workers
    finally:
        with lr._lock:
            lr._workers.pop("000000000000:us-east-1:reap-probe:$LATEST", None)
            lr._workers.pop("000000000000:us-east-1:reap-probe:1", None)


def test_snapstart_pending_version_reprovisions_on_load():
    """A SnapStart version persisted while Pending (crash mid-publish) must be
    re-provisioned by load_persisted_state — otherwise it answers 409 forever."""
    import copy as _copy

    arn = "arn:aws:lambda:us-east-1:000000000000:function:snap-restore-fn"
    ver_cfg = {
        "FunctionName": "snap-restore-fn", "FunctionArn": f"{arn}:1",
        "Runtime": "python3.12", "Handler": "index.handler",
        "MemorySize": 128, "Timeout": 3, "Version": "1",
        "State": "Pending", "StateReason": "The function is being created.",
        "StateReasonCode": "Creating",
        "SnapStart": {"ApplyOn": "PublishedVersions", "OptimizationStatus": "On"},
        "PackageType": "Zip",
    }
    func = {
        "config": {**_copy.deepcopy(ver_cfg), "FunctionArn": arn,
                   "Version": "$LATEST", "State": "Active",
                   "SnapStart": {"ApplyOn": "PublishedVersions",
                                 "OptimizationStatus": "Off"}},
        "code_zip": _make_zip("def handler(e, c):\n    return {}\n"),
        "versions": {"1": {"config": ver_cfg,
                           "code_zip": _make_zip("def handler(e, c):\n    return {}\n")}},
        "next_version": 2, "tags": {}, "aliases": {},
        "policy": {"Version": "2012-10-17", "Id": "default", "Statement": []},
        "event_invoke_config": None, "event_invoke_configs": {},
        "concurrency": None, "provisioned_concurrency": {},
    }
    key = ("000000000000", "us-east-1", "snap-restore-fn")
    try:
        lsvc.load_persisted_state({"functions": {"snap-restore-fn": func}})
        for _ in range(60):
            state = ver_cfg["State"]
            if state != "Pending":
                break
            time.sleep(0.25)
        assert ver_cfg["State"] == "Active", f"stuck in {ver_cfg['State']}"
    finally:
        lsvc._functions._data.pop(key, None)
        from ministack.core import lambda_runtime as _lr
        _lr.invalidate_worker("snap-restore-fn", account="000000000000",
                              region="us-east-1")


def test_lambda_rie_sentinel_arn_resolves_in_caller_scope():
    """An ARN carrying the RIE's hardcoded scope (us-east-1 / 012345678912 —
    what context.invoked_function_arn reports inside an unshimmed docker
    container) resolves as "self": in the caller's own account and region."""
    account_id = "555566667777"
    function_name = f"rie-sentinel-{_uuid_mod.uuid4().hex}"
    real_arn = f"arn:aws:lambda:eu-central-1:{account_id}:function:{function_name}"
    sentinel_arn = f"arn:aws:lambda:us-east-1:012345678912:function:{function_name}"
    original_account = get_account_id()
    original_region = get_region()

    lsvc._functions.set_scoped(
        account_id, "eu-central-1", function_name,
        {
            "config": {"FunctionName": function_name, "FunctionArn": real_arn},
            "versions": {},
            "aliases": {},
        },
    )
    try:
        set_request_account_id(account_id)
        set_request_region("eu-central-1")

        record, config, resolved_name = lsvc._get_func_record_for_ref(sentinel_arn)
        assert record is not None
        assert resolved_name == function_name
        assert config["FunctionArn"] == real_arn

        base_record, base_config, _ = lsvc._get_base_func_record_for_ref(sentinel_arn)
        assert base_record is not None
        assert base_config["FunctionArn"] == real_arn

        # Any OTHER foreign account is still rejected — the fallback is only
        # for the exact RIE-manufactured scope.
        other = f"arn:aws:lambda:eu-central-1:999999999999:function:{function_name}"
        rejected, _, _ = lsvc._get_func_record_for_ref(other)
        assert rejected is None
    finally:
        lsvc._functions.pop_scoped(account_id, "eu-central-1", function_name, None)
        set_request_account_id(original_account)
        set_request_region(original_region)


# ---------------------------------------------------------------------------
# provided.* (custom runtime) local execution: warm environment and dispatch
#
# Every test drives a *real* bootstrap — a stdlib-only Python script that
# speaks the Lambda Runtime API over ``AWS_LAMBDA_RUNTIME_API`` exactly as a Go
# or Rust binary would. No Go toolchain, no Docker, no running MiniStack.
# ---------------------------------------------------------------------------

from ministack.core import lambda_runtime
from ministack.services import lambda_svc

# ---------------------------------------------------------------------------
# Bootstrap fixtures (stdlib only, run by the host Python interpreter)
# ---------------------------------------------------------------------------

_PREAMBLE = '''#!{python}
import json, os, sys, time, urllib.request, urllib.error

API = os.environ["AWS_LAMBDA_RUNTIME_API"]
PORT = int(API.rsplit(":", 1)[1])


def _call(path, data=None, method=None):
    url = "http://%s/2018-06-01%s" % (API, path)
    req = urllib.request.Request(url, data=data, method=method)
    try:
        resp = urllib.request.urlopen(req, timeout=30)
        return resp.getcode(), resp.headers, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


def next_invocation():
    code, headers, body = _call("/runtime/invocation/next")
    if code != 200:
        raise SystemExit(0)
    return headers, json.loads(body or b"null")


def post_response(rid, payload):
    return _call("/runtime/invocation/%s/response" % rid,
                 data=json.dumps(payload).encode(), method="POST")[0]


def post_error(rid, payload):
    return _call("/runtime/invocation/%s/error" % rid,
                 data=json.dumps(payload).encode(), method="POST")[0]


def post_init_error(payload):
    return _call("/runtime/init/error",
                 data=json.dumps(payload).encode(), method="POST")[0]
'''


def _bootstrap(body: str) -> bytes:
    """Zip a bootstrap script whose body follows the Runtime API preamble."""
    script = _PREAMBLE.format(python=sys.executable) + "\n" + body
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        archive.writestr("bootstrap", script)
    return buf.getvalue()


ECHO_BOOTSTRAP = _bootstrap('''
n = 0
while True:
    headers, event = next_invocation()
    n += 1
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    post_response(rid, {
        "pid": os.getpid(),
        "n": n,
        "port": PORT,
        "event": event,
        "request_id": rid,
        "trace": headers.get("Lambda-Runtime-Trace-Id"),
        "arn": headers.get("Lambda-Runtime-Invoked-Function-Arn"),
        "deadline": headers.get("Lambda-Runtime-Deadline-Ms"),
    })
''')


def _provided_worker_config(**overrides):
    config = {
        "Runtime": "provided.al2023",
        "Handler": "bootstrap",
        "FunctionName": "provided-fn",
        "FunctionArn": "arn:aws:lambda:us-east-1:123456789012:function:provided-fn",
        "Timeout": 10,
        "MemorySize": 128,
    }
    config.update(overrides)
    return config


@pytest.fixture
def isolated_runtime(monkeypatch, tmp_path):
    """Pool isolation for the provided-runtime tests.

    Requested explicitly rather than autouse: these tests now sit beside the
    rest of the Lambda suite, which shares the warm pool with the live server.
    """
    from ministack.services import lambda_svc

    monkeypatch.setattr(lambda_runtime, "_workers", {})
    monkeypatch.setattr(lambda_svc, "_PROVIDED_CODE_CACHE", str(tmp_path / "code"))
    monkeypatch.setattr(lambda_svc, "_provided_code_dirs", {})
    yield
    lambda_runtime.reset()


@pytest.fixture
def worker_factory(isolated_runtime):
    """Build ProvidedWorkers and guarantee they are torn down."""
    built: list = []

    def _make(code_zip: bytes, **config_overrides) -> lambda_runtime.ProvidedWorker:
        worker = lambda_runtime.ProvidedWorker("provided-fn", _provided_worker_config(**config_overrides), code_zip)
        built.append(worker)
        return worker

    yield _make
    lambda_runtime.kill_workers(built)
    lambda_runtime.reset()


def _port_is_closed(port: int) -> bool:
    for _ in range(50):
        sock = socket.socket()
        sock.settimeout(0.5)
        try:
            sock.connect(("127.0.0.1", port))
        except OSError:
            return True
        finally:
            sock.close()
        time.sleep(0.05)
    return False


# ---------------------------------------------------------------------------
# Reuse + per-invocation trace context
# ---------------------------------------------------------------------------


def test_environment_is_reused_and_trace_is_per_invocation(worker_factory):
    """Second invocation lands on the same process, with its own trace ID."""
    worker = worker_factory(ECHO_BOOTSTRAP)

    first = worker.invoke({"k": 1}, "req-1", trace_id="Root=1-aaa;Sampled=1")
    second = worker.invoke({"k": 2}, "req-2", trace_id="Root=1-bbb;Sampled=1")
    third = worker.invoke({"k": 3}, "req-3")

    assert first["status"] == "ok" and second["status"] == "ok"
    assert first["cold_start"] is True
    assert second["cold_start"] is False and third["cold_start"] is False

    assert first["result"]["pid"] == second["result"]["pid"] == third["result"]["pid"]
    assert [r["result"]["n"] for r in (first, second, third)] == [1, 2, 3]

    # Request IDs and trace IDs are per invocation, never carried over.
    assert first["result"]["request_id"] == "req-1"
    assert second["result"]["request_id"] == "req-2"
    assert first["result"]["trace"] == "Root=1-aaa;Sampled=1"
    assert second["result"]["trace"] == "Root=1-bbb;Sampled=1"
    assert third["result"]["trace"] is None
    assert first["result"]["arn"] == worker.config["FunctionArn"]


def test_trace_id_does_not_touch_the_event_payload(worker_factory):
    """The event is the caller's; trace context rides the Runtime API header.

    A user event that happens to contain the key the old implementation
    reserved must reach the handler untouched.
    """
    worker = worker_factory(ECHO_BOOTSTRAP)
    event = {"_x_amzn_trace_id": "user-supplied", "hello": "world"}

    result = worker.invoke(event, "req-1", trace_id="Root=1-ccc")

    assert result["status"] == "ok"
    # Delivered verbatim ...
    assert result["result"]["event"] == {
        "_x_amzn_trace_id": "user-supplied", "hello": "world"}
    # ... and the header carries the real trace ID.
    assert result["result"]["trace"] == "Root=1-ccc"
    # The caller's dict was not mutated.
    assert event == {"_x_amzn_trace_id": "user-supplied", "hello": "world"}


# ---------------------------------------------------------------------------
# Logs: both pipes drained continuously, buffer bounded
# ---------------------------------------------------------------------------


CHATTY_BOOTSTRAP = _bootstrap('''
LINE = "x" * 120
while True:
    headers, event = next_invocation()
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    count = event["lines"]
    for i in range(count):
        sys.stdout.write("OUT-%d %s\\n" % (i, LINE))
        sys.stderr.write("ERR-%d %s\\n" % (i, LINE))
    sys.stdout.flush()
    sys.stderr.flush()
    time.sleep(0.2)
    post_response(rid, {"logged": count})
''')


def test_large_log_volume_does_not_wedge_the_bootstrap(worker_factory):
    """~500KB across both pipes: an undrained pipe would block the child.

    stdout is drained as logs too — a custom runtime writes there — and both
    streams are merged into one log buffer.
    """
    worker = worker_factory(CHATTY_BOOTSTRAP, Timeout=30)

    result = worker.invoke({"lines": 2000}, "req-1")

    assert result["status"] == "ok"
    assert result["result"] == {"logged": 2000}
    log = result["log"]
    assert "OUT-0 " in log and "ERR-0 " in log
    assert "OUT-1999 " in log and "ERR-1999 " in log

    # And the environment survives it.
    again = worker.invoke({"lines": 1}, "req-2")
    assert again["status"] == "ok"
    assert again["cold_start"] is False


def test_log_buffer_is_bounded_and_keeps_the_newest_lines(worker_factory, monkeypatch):
    monkeypatch.setattr(lambda_runtime, "_PROVIDED_LOG_MAX_LINES", 50)
    worker = worker_factory(CHATTY_BOOTSTRAP, Timeout=30)

    result = worker.invoke({"lines": 400}, "req-1")

    assert result["status"] == "ok"
    lines = [line for line in result["log"].splitlines() if line]
    assert len(lines) <= 50
    # Oldest dropped, newest kept.
    assert "OUT-0 " not in result["log"]
    assert any(line.startswith("ERR-399 ") or line.startswith("OUT-399 ")
               for line in lines)


# ---------------------------------------------------------------------------
# Crash / restart
# ---------------------------------------------------------------------------


CRASH_BOOTSTRAP = _bootstrap('''
headers, event = next_invocation()
rid = headers["Lambda-Runtime-Aws-Request-Id"]
post_response(rid, {"pid": os.getpid(), "port": PORT})
sys.stderr.write("bye\\n")
sys.stderr.flush()
os._exit(9)
''')


def test_crashed_bootstrap_is_replaced_without_leaking_its_server(worker_factory):
    worker = worker_factory(CRASH_BOOTSTRAP)
    threads_before = threading.active_count()

    first = worker.invoke({}, "req-1")
    assert first["status"] == "ok"
    first_port = first["result"]["port"]
    first_pid = first["result"]["pid"]

    # The bootstrap exits right after responding; the next invocation gets a
    # brand new environment, and the dead one's HTTP server is gone.
    second = worker.invoke({}, "req-2")
    assert second["status"] == "ok"
    assert second["cold_start"] is True
    assert second["result"]["pid"] != first_pid
    assert second["result"]["port"] != first_port
    assert _port_is_closed(first_port), "leaked Runtime API server from dead generation"

    worker.kill()
    assert _port_is_closed(second["result"]["port"])
    # Two generations, no accumulated threads.
    for _ in range(50):
        if threading.active_count() <= threads_before + 1:
            break
        time.sleep(0.1)
    assert threading.active_count() <= threads_before + 1


# ---------------------------------------------------------------------------
# Init failures are detected promptly
# ---------------------------------------------------------------------------


INIT_ERROR_BOOTSTRAP = _bootstrap('''
sys.stderr.write("init blew up\\n")
sys.stderr.flush()
post_init_error({"errorMessage": "cannot load config", "errorType": "Init.Error"})
sys.exit(1)
''')

INSTANT_EXIT_BOOTSTRAP = _bootstrap('''
sys.stderr.write("missing shared library\\n")
sys.stderr.flush()
sys.exit(3)
''')


def test_init_error_fails_fast_and_leaves_nothing_running(worker_factory):
    worker = worker_factory(INIT_ERROR_BOOTSTRAP)

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="init error"):
        worker.invoke({}, "req-1")
    elapsed = time.monotonic() - started

    assert elapsed < lambda_runtime._PROVIDED_INIT_TIMEOUT / 2
    assert worker._proc is None
    assert worker._server is None
    assert worker._server_thread is None


def test_bootstrap_that_exits_immediately_fails_fast(worker_factory):
    worker = worker_factory(INSTANT_EXIT_BOOTSTRAP)

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="^Runtime exited with error: exit status 3$"):
        worker.invoke({}, "req-1")
    elapsed = time.monotonic() - started

    assert elapsed < lambda_runtime._PROVIDED_INIT_TIMEOUT / 2
    assert worker._proc is None and worker._server is None


def test_init_overrun_reruns_init_under_the_function_timeout(worker_factory, monkeypatch):
    """AWS does not fail the call when init overruns its budget: "Lambda
    retries the Init phase at the time of the first function invocation with
    the configured function timeout". Only the second overrun gives up."""
    monkeypatch.setattr(lambda_runtime, "_PROVIDED_INIT_TIMEOUT", 0.5)
    silent = _bootstrap('time.sleep(60)\n')
    worker = worker_factory(silent, Timeout=2)

    started = time.monotonic()
    with pytest.raises(lambda_runtime.ProvidedInitTimeout,
                       match="did not reach the Runtime API"):
        worker.invoke({}, "req-1")
    elapsed = time.monotonic() - started

    # Both budgets were spent: the 0.5s init, then a re-init under Timeout=2.
    assert 2.5 <= elapsed < 10.0
    assert worker._proc is None and worker._server is None


def test_a_missing_bootstrap_is_runtime_invalid_entrypoint(worker_factory):
    """"If the bootstrap file doesn't exist or isn't executable, your function
    returns a Runtime.InvalidEntrypoint error upon invocation"."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        archive.writestr("not-bootstrap", "noop")
    worker = worker_factory(buf.getvalue())

    with pytest.raises(lambda_runtime.ProvidedRuntimeError) as excinfo:
        worker.invoke({}, "req-1")
    assert excinfo.value.error_type == "Runtime.InvalidEntrypoint"
    assert str(excinfo.value) == "Couldn't find valid bootstrap(s): [/var/task/bootstrap /opt/bootstrap]"


# ---------------------------------------------------------------------------
# Timeout + recovery
# ---------------------------------------------------------------------------


SLOW_ONCE_BOOTSTRAP_TEMPLATE = '''
MARKER = {marker!r}
while True:
    headers, event = next_invocation()
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    if not os.path.exists(MARKER):
        open(MARKER, "w").close()
        sys.stderr.write("going to sleep\\n")
        sys.stderr.flush()
        time.sleep(30)
    post_response(rid, {{"pid": os.getpid(), "port": PORT}})
'''


def test_timeout_kills_environment_and_next_invocation_recovers(worker_factory, tmp_path):
    marker = str(tmp_path / "slept")
    worker = worker_factory(
        _bootstrap(SLOW_ONCE_BOOTSTRAP_TEMPLATE.format(marker=marker)),
        Timeout=1,
    )

    started = time.monotonic()
    timed_out = worker.invoke({}, "req-1")
    elapsed = time.monotonic() - started

    assert timed_out["status"] == "error"
    assert timed_out["error"] == "Task timed out after 1.00 seconds"
    assert "going to sleep" in timed_out["log"]
    assert elapsed < 8.0
    assert worker._proc is None and worker._server is None

    # A fresh environment serves the next invocation, and the marker makes the
    # replacement take the fast path.
    recovered = worker.invoke({}, "req-2")
    assert recovered["status"] == "ok"
    assert recovered["cold_start"] is True


# ---------------------------------------------------------------------------
# Request-ID validation and stale-response isolation
# ---------------------------------------------------------------------------


BAD_REQUEST_ID_BOOTSTRAP = _bootstrap('''
while True:
    headers, event = next_invocation()
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    codes = {
        "bogus": post_response("not-a-real-request-id", {"stolen": True}),
        "empty": post_error("", {"errorMessage": "nope"}),
    }
    codes["real"] = post_response(rid, {"codes": codes, "request_id": rid})
    if codes["real"] != 202:
        post_error(rid, {"errorMessage": "response rejected: %s" % codes})
''')


def test_unknown_request_ids_are_rejected_not_delivered(worker_factory):
    worker = worker_factory(BAD_REQUEST_ID_BOOTSTRAP)

    result = worker.invoke({}, "req-1")

    assert result["status"] == "ok"
    # The forged IDs got 400s; only the real one was accepted.
    assert result["result"]["codes"] == {"bogus": 400, "empty": 404}
    assert result["result"]["request_id"] == "req-1"


DUPLICATE_RESPONSE_BOOTSTRAP = _bootstrap('''
while True:
    headers, event = next_invocation()
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    first = post_response(rid, {"which": "first"})
    second = post_response(rid, {"which": "second", "first_code": first})
    sys.stderr.write("dup-code=%s\\n" % second)
    sys.stderr.flush()
''')


def test_duplicate_response_for_same_request_id_is_rejected(worker_factory):
    worker = worker_factory(DUPLICATE_RESPONSE_BOOTSTRAP)

    first = worker.invoke({}, "req-1")
    assert first["status"] == "ok"
    assert first["result"] == {"which": "first"}

    # The duplicate got a 400 and, crucially, did not become the *next*
    # invocation's result.
    second = worker.invoke({}, "req-2")
    assert second["status"] == "ok"
    assert second["result"] == {"which": "first"}
    assert "dup-code=400" in "\n".join([first["log"], second["log"]])


def test_results_from_a_dead_generation_are_ignored(isolated_runtime):
    """A late POST from a torn-down environment cannot satisfy its successor."""
    worker = lambda_runtime.ProvidedWorker("provided-fn", _provided_worker_config(), b"")
    worker._generation = 7
    worker._current_request_id = "req-live"

    # Same request ID, previous generation.
    assert worker._record_result(6, "req-live", "response", {"stale": True}) is False
    assert worker._response_ready.is_set() is False
    assert worker._result == {}

    # Wrong request ID, current generation.
    assert worker._record_result(7, "req-old", "response", {"stale": True}) is False
    assert worker._response_ready.is_set() is False

    # The live one is accepted exactly once.
    assert worker._record_result(7, "req-live", "response", {"ok": True}) is True
    assert worker._result == {"response": {"ok": True}}
    assert worker._record_result(7, "req-live", "response", {"again": True}) is False
    assert worker._result == {"response": {"ok": True}}


def test_init_error_from_a_dead_generation_is_ignored(isolated_runtime):
    worker = lambda_runtime.ProvidedWorker("provided-fn", _provided_worker_config(), b"")
    worker._generation = 3

    worker._record_init_error(2, {"errorMessage": "stale"})
    assert worker._init_error is None
    assert worker._init_settled.is_set() is False

    worker._record_init_error(3, {"errorMessage": "live"})
    assert worker._init_error == {"errorMessage": "live"}
    assert worker._init_settled.is_set() is True


# ---------------------------------------------------------------------------
# Cleanup / pool contract
# ---------------------------------------------------------------------------


def test_kill_reaps_process_server_and_threads(worker_factory):
    worker = worker_factory(ECHO_BOOTSTRAP)
    threads_before = threading.active_count()

    result = worker.invoke({}, "req-1")
    port = result["result"]["port"]
    proc = worker._proc
    log_thread = worker._log_thread
    assert proc.poll() is None

    worker.kill()

    assert proc.poll() is not None, "bootstrap process not reaped"
    assert worker._proc is None
    assert worker._server is None and worker._server_thread is None
    assert worker._log_thread is None
    assert _port_is_closed(port), "Runtime API socket still listening after kill"
    log_thread.join(timeout=2.0)
    assert not log_thread.is_alive()
    for _ in range(50):
        if threading.active_count() <= threads_before:
            break
        time.sleep(0.1)
    assert threading.active_count() <= threads_before


def test_pool_contract_lease_reuse_and_reset(isolated_runtime):
    """provided.* functions use the same acquire/release pool as the rest."""
    config = _provided_worker_config()
    try:
        worker, reason = lambda_runtime.acquire_worker("provided-fn", config, ECHO_BOOTSTRAP)
        assert isinstance(worker, lambda_runtime.ProvidedWorker)
        assert reason == "spawn"
        assert worker.in_use is True

        first = worker.invoke({}, "req-1")
        assert first["status"] == "ok"
        port = first["result"]["port"]

        # A second lease while the first is held gets a *separate* environment.
        other, other_reason = lambda_runtime.acquire_worker("provided-fn", config, ECHO_BOOTSTRAP)
        assert other is not worker and other_reason == "spawn"
        lambda_runtime.release_worker(other)

        lambda_runtime.release_worker(worker)
        again, reason = lambda_runtime.acquire_worker("provided-fn", config, ECHO_BOOTSTRAP)
        assert reason == "reused"
        assert again is worker
        assert again.invoke({}, "req-2")["result"]["port"] == port
        lambda_runtime.release_worker(again)
    finally:
        lambda_runtime.reset()

    assert _port_is_closed(port)


def test_concurrent_invocations_use_separate_leased_environments(isolated_runtime):
    """Two leases run at the same time on two processes, results not crossed."""
    config = _provided_worker_config()
    barrier = threading.Barrier(2, timeout=30)
    results: dict = {}

    try:
        workers = []
        for _ in range(2):
            worker, reason = lambda_runtime.acquire_worker("provided-fn", config, ECHO_BOOTSTRAP)
            assert reason == "spawn"
            workers.append(worker)

        def _run(index, worker):
            barrier.wait()
            results[index] = worker.invoke({"i": index}, f"req-{index}",
                                           trace_id=f"Root=1-{index}")

        threads = [threading.Thread(target=_run, args=(i, w))
                   for i, w in enumerate(workers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
            assert not thread.is_alive()

        assert set(results) == {0, 1}
        assert all(r["status"] == "ok" for r in results.values())
        assert results[0]["result"]["pid"] != results[1]["result"]["pid"]
        for index, result in results.items():
            assert result["result"]["event"] == {"i": index}
            assert result["result"]["request_id"] == f"req-{index}"
            assert result["result"]["trace"] == f"Root=1-{index}"
        for worker in workers:
            lambda_runtime.release_worker(worker)
    finally:
        lambda_runtime.reset()

    for result in results.values():
        assert _port_is_closed(result["result"]["port"])


def test_idle_reaper_and_reset_release_provided_environments(isolated_runtime):
    config = _provided_worker_config()
    try:
        first, _ = lambda_runtime.acquire_worker("provided-fn", config, ECHO_BOOTSTRAP)
        second, _ = lambda_runtime.acquire_worker("provided-fn", config, ECHO_BOOTSTRAP)
        ports = [w.invoke({}, "req-1")["result"]["port"] for w in (first, second)]
        procs = [first._proc, second._proc]
        lambda_runtime.release_worker(first)
        lambda_runtime.release_worker(second)

        # ttl=0 reaps every surplus environment; the first per key stays warm.
        assert lambda_runtime.reap_idle_workers(ttl=0) == 1
        assert procs[1].poll() is not None
        assert _port_is_closed(ports[1])
        assert second._server is None
        assert procs[0].poll() is None

        lambda_runtime.reset()
        assert procs[0].poll() is not None
        assert _port_is_closed(ports[0])
        assert first._server is None and first._log_thread is None
    finally:
        lambda_runtime.reset()


def test_invoke_signature_keeps_trace_out_of_the_positional_contract(isolated_runtime):
    """``trace_id`` and ``invoked_function_arn`` are keyword-only, so no caller
    can pass either as the event."""
    import inspect

    sig = inspect.signature(lambda_runtime.ProvidedWorker.invoke)
    assert list(sig.parameters) == [
        "self", "event", "request_id", "trace_id", "invoked_function_arn"]
    for name in ("trace_id", "invoked_function_arn"):
        assert sig.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        assert sig.parameters[name].default is None


def test_json_only_bootstrap_output_is_not_parsed_as_protocol(worker_factory):
    """stdout is logs, not a protocol channel: JSON there must not confuse us."""
    noisy = _bootstrap('''
while True:
    headers, event = next_invocation()
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    sys.stdout.write(json.dumps({"status": "ok", "result": "from-stdout"}) + "\\n")
    sys.stdout.flush()
    post_response(rid, {"real": True})
''')
    worker = worker_factory(noisy)

    result = worker.invoke({}, "req-1")

    assert result["status"] == "ok"
    assert result["result"] == {"real": True}
    assert "from-stdout" in result["log"]


def test_handler_error_does_not_poison_warm_environment(worker_factory):
    code = _bootstrap('''
n = 0
while True:
    headers, event = next_invocation()
    n += 1
    rid = headers["Lambda-Runtime-Aws-Request-Id"]
    if event.get("fail"):
        post_error(rid, {"errorMessage": "handler failed", "errorType": "Test.Error"})
    else:
        post_response(rid, {"n": n})
''')
    worker = worker_factory(code)
    failed = worker.invoke({"fail": True}, "req-1")
    assert failed["status"] == "error"
    assert failed["error_payload"]["errorType"] == "Test.Error"
    recovered = worker.invoke({}, "req-2")
    assert recovered["status"] == "ok"
    assert recovered["cold_start"] is False
    assert recovered["result"] == {"n": 2}


def test_exit_during_invocation_fails_without_waiting_for_timeout(worker_factory):
    worker = worker_factory(_bootstrap('''
next_invocation()
sys.stderr.write("crashed during handler\\n")
sys.stderr.flush()
sys.exit(9)
'''), Timeout=30)
    started = time.monotonic()
    result = worker.invoke({}, "req-1")
    assert time.monotonic() - started < 8
    assert result["status"] == "error"
    assert result["error_payload"]["errorType"] == "Runtime.ExitError"
    assert "crashed during handler" in result["log"]
    assert worker._proc is None and worker._server is None


def test_response_recorded_just_after_process_exit_is_preserved(worker_factory, monkeypatch):
    from unittest.mock import Mock

    worker = worker_factory(ECHO_BOOTSTRAP)
    proc = Mock()
    statuses = iter([None, 0])
    proc.poll.side_effect = lambda: next(statuses, 0)
    worker._proc = proc
    ready = Mock()
    waits = iter([False, True])

    def wait(timeout):
        settled = next(waits)
        if settled:
            worker._result = {"response": {"ok": True}}
        return settled

    ready.wait.side_effect = wait
    worker._response_ready = ready
    monkeypatch.setattr(worker, "_drain_stderr_bounded", lambda: "")
    result = worker.invoke({}, "req-1")
    assert result["status"] == "ok"
    assert result["result"] == {"ok": True}
    assert ready.wait.call_count == 2
    assert worker._proc is None


def test_spawn_failure_closes_the_already_started_server(worker_factory, monkeypatch):
    worker = worker_factory(ECHO_BOOTSTRAP)
    resources = []

    def failed_popen(*args, **kwargs):
        resources.extend([worker._server, worker._server_thread])
        raise OSError("cannot execute bootstrap")

    monkeypatch.setattr(lambda_runtime.subprocess, "Popen", failed_popen)
    # A bootstrap the host cannot exec is Runtime.InvalidEntrypoint on AWS, so
    # the OSError is re-raised carrying that type rather than as itself.
    with pytest.raises(lambda_runtime.ProvidedRuntimeError,
                       match="cannot execute bootstrap") as excinfo:
        worker.invoke({}, "req-1")
    assert excinfo.value.error_type == "Runtime.InvalidEntrypoint"
    server, thread = resources
    assert server.fileno() == -1
    assert not thread.is_alive()
    assert worker._proc is None and worker._server is None


def _provided_dispatch_config(account="111122223333", region="us-east-1", version="$LATEST"):
    return {
        "FunctionName": "provided-pool-test",
        "FunctionArn": f"arn:aws:lambda:{region}:{account}:function:provided-pool-test",
        "Runtime": "provided.al2023",
        "Version": version,
        "Timeout": 2,
        "Handler": "bootstrap",
    }


@pytest.fixture
def isolated_pool(monkeypatch):
    monkeypatch.setattr(lambda_runtime, "_workers", {})
    monkeypatch.setattr(lambda_svc, "_ensure_reaper_thread", lambda: None)
    try:
        yield
    finally:
        lambda_runtime.reset()


@pytest.mark.parametrize("event", [
    {"_x_amzn_trace_id": "user data", "value": 1}, [1, 2], "text", None,
])
def test_provided_metadata_does_not_mutate_payload(monkeypatch, event):
    worker = Mock()
    worker.invoke.return_value = {"status": "ok", "result": event, "log": "handler log"}
    monkeypatch.setattr(lambda_svc, "_ensure_reaper_thread", lambda: None)
    monkeypatch.setattr(lambda_svc, "acquire_worker", Mock(return_value=(worker, "spawn")))
    release = Mock()
    monkeypatch.setattr(lambda_svc, "release_worker", release)
    monkeypatch.setattr(lambda_svc, "_xray_trace_id_for_invocation", lambda config: "trace-1")
    result = lambda_svc._execute_function_provided_warm(
        {"config": _provided_dispatch_config(), "code_zip": b"zip"}, event, "request-1",
    )
    worker.invoke.assert_called_once_with(
        event, "request-1", trace_id="trace-1",
        invoked_function_arn=_provided_dispatch_config()["FunctionArn"],
    )
    release.assert_called_once_with(worker)
    assert result == {"body": event, "log": "handler log"}
    if isinstance(event, dict):
        assert event["_x_amzn_trace_id"] == "user data"


def test_provided_failure_is_scoped_and_not_retried(monkeypatch, isolated_pool):
    config = _provided_dispatch_config()
    failed, _ = lambda_runtime.acquire_worker(config["FunctionName"], config, b"zip")
    lambda_runtime.release_worker(failed)
    fail = Mock(side_effect=RuntimeError("bootstrap crashed"))
    monkeypatch.setattr(failed, "invoke", fail)
    unrelated = []
    for account, region, version in [
        ("999900001111", "us-east-1", "$LATEST"),
        ("111122223333", "eu-west-1", "$LATEST"),
        ("111122223333", "us-east-1", "1"),
    ]:
        other = _provided_dispatch_config(account, region, version)
        worker, _ = lambda_runtime.acquire_worker(
            other["FunctionName"], other, b"zip", qualifier=version,
        )
        unrelated.append(worker)
    fallback = Mock()
    monkeypatch.setattr(lambda_svc, "_execute_function_provided", fallback)
    result = lambda_svc._execute_function_provided_warm({"config": config, "code_zip": b"zip"}, {}, request_id="request-1")
    assert result["error"] is True
    assert result["service_error"] is True
    assert result["body"] == {"__type": "ServiceException",
                              "message": "MiniStack could not run the function's bootstrap: bootstrap crashed"}
    assert fail.call_count == 1
    fallback.assert_not_called()
    remaining = [w for entries in lambda_runtime._workers.values() for w in entries]
    assert remaining == unrelated
    assert all(w.in_use for w in unrelated)


def test_provided_concurrent_leases_and_reuse(isolated_pool):
    config = _provided_dispatch_config()
    first, _ = lambda_runtime.acquire_worker(config["FunctionName"], config, b"zip")
    second, _ = lambda_runtime.acquire_worker(config["FunctionName"], config, b"zip")
    assert isinstance(first, lambda_runtime.ProvidedWorker)
    assert isinstance(second, lambda_runtime.ProvidedWorker)
    assert first is not second
    lambda_runtime.release_worker(first)
    reused, reason = lambda_runtime.acquire_worker(config["FunctionName"], config, b"zip")
    assert reused is first
    assert reason == "reused"
    lambda_runtime.release_worker(reused)
    lambda_runtime.release_worker(second)


@pytest.mark.parametrize("mode,target", [
    ("local", "_execute_function_provided_warm"),
    ("durable", "_execute_function_provided"),
    ("docker", "_execute_function_docker"),
    ("strict", "_execute_function_docker"),
    ("image", "_execute_function_docker"),
    ("proxy", "_execute_function_proxy"),
])
def test_provided_dispatch_preserves_other_executors(monkeypatch, mode, target):
    monkeypatch.setattr(lambda_svc, "LAMBDA_EXECUTOR", "docker" if mode == "docker" else "local")
    monkeypatch.setattr(lambda_svc, "LAMBDA_STRICT", mode == "strict")
    monkeypatch.setattr(lambda_svc, "_proxy_url_for", lambda config: "http://proxy" if mode == "proxy" else None)
    monkeypatch.setattr(lambda_svc, "_emit_lambda_logs", Mock())
    names = ["_execute_function_provided_warm", "_execute_function_provided",
             "_execute_function_docker", "_execute_function_proxy"]
    executors = {name: Mock(return_value={"body": name}) for name in names}
    for name, executor in executors.items():
        monkeypatch.setattr(lambda_svc, name, executor)
    config = _provided_dispatch_config()
    if mode == "image":
        config.update(PackageType="Image", ImageUri="example:latest")
    func = {"config": config, "code_zip": b"zip"}
    token = lambda_svc._durable_ctx.set({"test": True} if mode == "durable" else None)
    try:
        result = lambda_svc._execute_function_dispatch(func, config, {}, "request-1", time.time())
    finally:
        lambda_svc._durable_ctx.reset(token)
    assert result["body"] == target
    for name, executor in executors.items():
        assert executor.call_count == (1 if name == target else 0)
    if mode == "local":
        executors[target].assert_called_once_with(func, {}, "request-1")


@pytest.mark.parametrize("runtime", ["python3.12", "nodejs20.x"])
@pytest.mark.parametrize("durable", [False, True])
def test_python_and_nodejs_dispatch_to_the_warm_pool_durable_or_not(
        monkeypatch, runtime, durable):
    """The sibling of the provided.* routing above: python and nodejs reach
    _execute_function_warm whether or not the invocation is durable, because
    their per-call durable context rides in the event rather than in the
    worker's spawn environment."""
    monkeypatch.setattr(lambda_svc, "LAMBDA_EXECUTOR", "local")
    monkeypatch.setattr(lambda_svc, "LAMBDA_STRICT", False)
    monkeypatch.setattr(lambda_svc, "_proxy_url_for", lambda config: None)
    monkeypatch.setattr(lambda_svc, "_emit_lambda_logs", Mock())
    names = ["_execute_function_warm", "_execute_function_local",
             "_execute_function_provided", "_execute_function_provided_warm",
             "_execute_function_docker", "_execute_function_proxy"]
    executors = {name: Mock(return_value={"body": name}) for name in names}
    for name, executor in executors.items():
        monkeypatch.setattr(lambda_svc, name, executor)
    config = _provided_dispatch_config()
    config["Runtime"] = runtime
    func = {"config": config, "code_zip": b"zip"}
    token = lambda_svc._durable_ctx.set({"test": True} if durable else None)
    try:
        result = lambda_svc._execute_function_dispatch(func, config, {}, "request-1", time.time())
    finally:
        lambda_svc._durable_ctx.reset(token)
    assert result["body"] == "_execute_function_warm"
    for name, executor in executors.items():
        assert executor.call_count == (1 if name == "_execute_function_warm" else 0)


@pytest.mark.parametrize("unavailable", ["sdk", "daemon"])
def test_docker_unavailable_fallback_carries_the_durable_context(monkeypatch, unavailable):
    """Both permissive Docker fallbacks send python and nodejs to the warm
    pool, so the durable context reaches the handler there too. Before the
    carrier moved into the event they invoked with the three variables unset."""
    monkeypatch.setattr(lambda_svc, "_docker_available", unavailable != "sdk")
    monkeypatch.setattr(lambda_svc, "_get_docker_client",
                        lambda: None if unavailable == "daemon" else object())
    monkeypatch.setattr(lambda_svc, "LAMBDA_STRICT", False)
    warm = Mock(return_value={"body": "warm"})
    one_shot = Mock(return_value={"body": "one-shot"})
    monkeypatch.setattr(lambda_svc, "_execute_function_warm", warm)
    monkeypatch.setattr(lambda_svc, "_execute_function_local", one_shot)
    config = _provided_dispatch_config()
    config["Runtime"] = "python3.12"
    func = {"config": config, "code_zip": b"zip"}
    token = lambda_svc._durable_ctx.set({"arn": "exec-arn", "token": "tok", "name": "exec"})
    try:
        assert lambda_svc._execute_function_docker(func, {}, request_id="request-1") == {"body": "warm"}
        overlay = lambda_svc._durable_env_overlay()
    finally:
        lambda_svc._durable_ctx.reset(token)
    warm.assert_called_once_with(func, {}, "request-1")
    one_shot.assert_not_called()
    assert overlay == {
        "AWS_LAMBDA_DURABLE_EXECUTION_ARN": "exec-arn",
        "AWS_LAMBDA_DURABLE_CHECKPOINT_TOKEN": "tok",
        "AWS_LAMBDA_DURABLE_EXECUTION_NAME": "exec",
    }


def test_provided_env_keeps_function_vars_and_endpoint_precedence(monkeypatch):
    config = _provided_dispatch_config()
    config.update(MemorySize=256, Environment={"Variables": {
        "CUSTOM": "value", "AWS_ENDPOINT_URL": "http://wrong:4566",
    }})
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://ministack:4566")
    monkeypatch.setattr(lambda_svc, "get_region", lambda: "us-east-1")
    token = lambda_svc._durable_ctx.set(None)
    try:
        env = lambda_svc._provided_worker_env(config, "/code", 12345)
    finally:
        lambda_svc._durable_ctx.reset(token)
    assert env["AWS_LAMBDA_RUNTIME_API"] == "127.0.0.1:12345"
    assert env["AWS_LAMBDA_FUNCTION_NAME"] == config["FunctionName"]
    assert env["AWS_LAMBDA_FUNCTION_MEMORY_SIZE"] == "256"
    assert env["AWS_ACCESS_KEY_ID"] == "111122223333"
    assert env["AWS_REGION"] == "us-east-1"
    assert env["LAMBDA_TASK_ROOT"] == "/code"
    assert env["CUSTOM"] == "value"
    assert env["AWS_ENDPOINT_URL"] == "http://ministack:4566"


def test_provided_env_uses_execution_role_credentials(monkeypatch):
    config = _provided_dispatch_config()
    credentials = {
        "AWS_ACCESS_KEY_ID": "ASIATESTROLE",
        "AWS_SECRET_ACCESS_KEY": "role-secret",
        "AWS_SESSION_TOKEN": "role-session",
    }
    resolve = Mock(return_value=credentials)
    monkeypatch.setattr(lambda_svc, "execution_credentials", resolve)
    env = lambda_svc._provided_worker_env(config, "/code", 12345)
    resolve.assert_called_once_with(config)
    assert {key: env[key] for key in credentials} == credentials


@pytest.mark.parametrize("operation", ["code", "configuration", "timeout", "delete"])
def test_function_changes_invalidate_provided_workers(monkeypatch, isolated_pool, operation):
    config = _provided_dispatch_config()
    name = config["FunctionName"]
    monkeypatch.setattr(lambda_svc, "_functions", {name: {"config": config, "code_zip": b"zip"}})
    monkeypatch.setattr(lambda_svc, "get_account_id", lambda: "111122223333")
    monkeypatch.setattr(lambda_svc, "get_region", lambda: "us-east-1")
    monkeypatch.setattr(lambda_svc, "_pool_kill_function", Mock())
    monkeypatch.setattr(lambda_svc, "_sweep_extract_cache", Mock())
    monkeypatch.setattr(lambda_svc, "_schedule_state_transition", Mock())
    worker, _ = lambda_runtime.acquire_worker(name, config, b"zip")
    lambda_runtime.release_worker(worker)
    if operation == "code":
        result = lambda_svc._update_code(name, {})
    elif operation == "configuration":
        result = lambda_svc._update_config(name, {"Environment": {"Variables": {"UPDATED": "yes"}}})
    elif operation == "timeout":
        result = lambda_svc._update_config(name, {"Timeout": config["Timeout"] + 1})
    else:
        result = lambda_svc._delete_function(name, {})
    assert result[0] in (200, 204)
    assert not lambda_runtime._workers


# ---------------------------------------------------------------------------
# Reaching Cognito at the host its tokens name. AWS's own CognitoJwtVerifier
# derives the expected issuer and the JWKS URL from the pool id and overrides
# neither, so a verifying handler must find the gateway at
# cognito-idp.{region}.amazonaws.com.
# ---------------------------------------------------------------------------


def _wire(monkeypatch, **env):
    from ministack.services import lambda_svc as lsvc

    for key, value in env.items():
        monkeypatch.setenv(key, value)
    run_kwargs, container_env, mounts = {}, {}, []
    lsvc._wire_cognito_issuer_host(run_kwargs, container_env, mounts)
    return run_kwargs, container_env, mounts


def test_cognito_issuer_host_is_not_wired_without_use_ssl(monkeypatch, tmp_path):
    """`iss` is https, so with a plain gateway there is nothing for the name to
    usefully resolve to and the container must be left alone."""
    monkeypatch.delenv("USE_SSL", raising=False)
    run_kwargs, container_env, mounts = _wire(monkeypatch, TMPDIR=str(tmp_path))
    assert (run_kwargs, container_env, mounts) == ({}, {}, [])


def test_cognito_issuer_host_resolves_to_the_gateway_under_use_ssl(monkeypatch, tmp_path):
    from ministack.services import lambda_svc as lsvc

    run_kwargs, container_env, mounts = _wire(
        monkeypatch, USE_SSL="1", TMPDIR=str(tmp_path), MINISTACK_REGION="us-east-1")
    assert run_kwargs["extra_hosts"]["cognito-idp.us-east-1.amazonaws.com"] == "host-gateway"
    assert run_kwargs["extra_hosts"]["cognito-idp.eu-west-2.amazonaws.com"] == "host-gateway"
    # NODE_EXTRA_CA_CERTS adds to node's roots, so it takes the bare certificate.
    assert container_env["NODE_EXTRA_CA_CERTS"] == lsvc._CONTAINER_CA_PATH
    # The other two replace the trust store, so they take the public roots with
    # ours appended, or the handler loses every other HTTPS endpoint.
    for var in ("AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE"):
        assert container_env[var] == lsvc._CONTAINER_BUNDLE_PATH
    assert [(m["Target"], m["ReadOnly"]) for m in mounts] == [
        (lsvc._CONTAINER_CA_PATH, True), (lsvc._CONTAINER_BUNDLE_PATH, True)]


def test_lambda_container_python_ssl_trusts_the_gateway_under_use_ssl(monkeypatch, tmp_path):
    """urllib reads SSL_CERT_FILE, not the *_CA_BUNDLE vars, e.g. for a custom-resource ResponseURL PUT."""
    from ministack.services import lambda_svc as lsvc

    _rk, container_env, _mounts = _wire(
        monkeypatch, USE_SSL="1", TMPDIR=str(tmp_path), MINISTACK_REGION="us-east-1")
    assert container_env["SSL_CERT_FILE"] == lsvc._CONTAINER_BUNDLE_PATH


def test_lambda_trust_files_are_copied_not_mounted_when_ministack_runs_in_docker(monkeypatch, tmp_path):
    """In a container the trust files are docker cp'd, not bind-mounted; a symlink is followed."""
    import tarfile

    real = tmp_path / "real.crt"
    real.write_text("-----BEGIN CERTIFICATE-----\n")
    (tmp_path / "server.crt").symlink_to(real)
    (tmp_path / "server.key").write_text("key")
    monkeypatch.setenv("USE_SSL", "1")
    monkeypatch.setenv("MINISTACK_SSL_CERT", str(tmp_path / "server.crt"))
    monkeypatch.setenv("MINISTACK_SSL_KEY", str(tmp_path / "server.key"))
    monkeypatch.setattr(lsvc, "_is_in_container", True)
    monkeypatch.setattr(lsvc, "_docker_available", True)
    monkeypatch.setattr(lsvc, "LAMBDA_DOCKER_FLAGS", "")

    captured, archived = {}, {}
    container = _mk_container()
    container.ports = {"8080/tcp": [{"HostPort": "9999"}]}

    def _put_archive(path, data):
        with tarfile.open(fileobj=data) as tar:
            archived.update({(path, m.name): m.isfile() for m in tar.getmembers()})

    container.put_archive.side_effect = _put_archive

    def _capture(**kwargs):
        captured.update(kwargs)
        return container

    client = MagicMock()
    client.containers.run = _capture
    client.containers.create = _capture
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: client)

    lsvc._spawn_lambda_container(
        {"FunctionName": "trust-fn", "PackageType": "Image", "ImageUri": "my-repo/my-image:latest",
         "Timeout": 3, "MemorySize": 128,
         "FunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:trust-fn"},
        None,
    )
    assert [m["Target"] for m in captured.get("mounts", []) if m["Target"].startswith("/var/ministack/")] == []
    assert archived[("/", "var/ministack/ministack-ca.pem")] is True


def test_cognito_issuer_wiring_never_overrides_the_caller(monkeypatch, tmp_path):
    """LAMBDA_DOCKER_FLAGS --add-host and a function's own env come first."""
    from ministack.services import lambda_svc as lsvc

    monkeypatch.setenv("USE_SSL", "1")
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setenv("MINISTACK_REGION", "us-east-1")
    host = "cognito-idp.us-east-1.amazonaws.com"
    run_kwargs = {"extra_hosts": {host: "10.0.0.9"}}
    container_env = {"NODE_EXTRA_CA_CERTS": "/opt/mine.pem"}
    lsvc._wire_cognito_issuer_host(run_kwargs, container_env, [])
    assert run_kwargs["extra_hosts"][host] == "10.0.0.9"
    assert container_env["NODE_EXTRA_CA_CERTS"] == "/opt/mine.pem"


def test_cognito_issuer_wiring_gives_a_java_runtime_its_own_truststore(monkeypatch, tmp_path):
    """JAVA_TOOL_OPTIONS makes every JVM announce itself on stderr, so it is
    set only where a JVM will read it."""
    pytest.importorskip("cryptography")
    from ministack.services import lambda_svc as lsvc

    _rk, java_env, java_mounts = _wire(
        monkeypatch, USE_SSL="1", TMPDIR=str(tmp_path), MINISTACK_REGION="us-east-1")
    java_env.clear(), java_mounts.clear()
    lsvc._wire_cognito_issuer_host({}, java_env, java_mounts, "java21")
    assert lsvc._CONTAINER_TRUSTSTORE_PATH in java_env["JAVA_TOOL_OPTIONS"]
    assert "trustStoreType=pkcs12" in java_env["JAVA_TOOL_OPTIONS"]
    assert lsvc._CONTAINER_TRUSTSTORE_PATH in [m["Target"] for m in java_mounts]

    _rk2, py_env, py_mounts = {}, {}, []
    lsvc._wire_cognito_issuer_host(_rk2, py_env, py_mounts, "python3.12")
    assert "JAVA_TOOL_OPTIONS" not in py_env
    assert lsvc._CONTAINER_TRUSTSTORE_PATH not in [m["Target"] for m in py_mounts]
class _ProxyHandler(BaseHTTPRequestHandler):
    received: list[dict] = []
    response: tuple[int, bytes, dict] = (200, b'{"ok":true}', {"Content-Type": "application/json"})
    sleep_seconds: float = 0.0

    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        type(self).received.append({
            "path": self.path,
            "headers": {k: v for k, v in self.headers.items()},
            "body": body,
        })
        if type(self).sleep_seconds:
            time.sleep(type(self).sleep_seconds)
        status, payload, headers = type(self).response
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args, **_kwargs):
        pass


@pytest.fixture
def proxy_server():
    server = HTTPServer(("127.0.0.1", 0), _ProxyHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    _ProxyHandler.received = []
    _ProxyHandler.response = (200, b'{"ok":true}', {"Content-Type": "application/json"})
    _ProxyHandler.sleep_seconds = 0.0
    try:
        yield port
    finally:
        server.shutdown()


def _make_client():
    return boto3.client(
        "lambda",
        endpoint_url=_endpoint,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


def _create_proxy_function(client, name: str, url: str | None):
    env = {"Variables": {"MINISTACK_LAMBDA_PROXY_URL": url}} if url else None
    kwargs = dict(
        FunctionName=name,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/x",
        Handler="index.handler",
        Code={"ZipFile": _make_zip("def handler(event,context):\n    return event\n")},
    )
    if env is not None:
        kwargs["Environment"] = env
    client.create_function(**kwargs)


def test_proxy_invoke_forwards_event_and_returns_response(proxy_server):
    name = "proxy_echo"
    client = _make_client()
    _create_proxy_function(client, name, f"http://127.0.0.1:{proxy_server}/invoke")

    event = {"hello": "world", "n": 42}
    resp = client.invoke(FunctionName=name, Payload=json.dumps(event).encode())
    body = json.loads(resp["Payload"].read())

    assert body == {"ok": True}
    assert _ProxyHandler.received, "container never received the invocation"
    forwarded = _ProxyHandler.received[-1]
    assert forwarded["path"] == "/invoke"
    assert json.loads(forwarded["body"]) == event
    h = forwarded["headers"]
    assert h.get("X-Amzn-Lambda-Function-Name") == name
    assert h.get("X-Amzn-Lambda-Request-Id")
    assert h.get("X-Amzn-Lambda-Function-Arn", "").endswith(f":function:{name}")


def test_proxy_invoke_passes_through_response_payload(proxy_server):
    name = "proxy_payload"
    client = _make_client()
    _create_proxy_function(client, name, f"http://127.0.0.1:{proxy_server}/invoke")
    _ProxyHandler.response = (200, b'{"statusCode":201,"body":"created"}', {"Content-Type": "application/json"})

    resp = client.invoke(FunctionName=name, Payload=b"{}")
    body = json.loads(resp["Payload"].read())
    assert body == {"statusCode": 201, "body": "created"}


def test_proxy_invoke_non_2xx_returns_lambda_error_shape(proxy_server):
    name = "proxy_500"
    client = _make_client()
    _create_proxy_function(client, name, f"http://127.0.0.1:{proxy_server}/invoke")
    _ProxyHandler.response = (500, b"boom", {"Content-Type": "text/plain"})

    resp = client.invoke(FunctionName=name, Payload=b"{}")
    assert resp.get("FunctionError") == "Unhandled"
    body = json.loads(resp["Payload"].read())
    assert body.get("errorType") == "Runtime.HandlerError"
    assert "HTTP 500" in body.get("errorMessage", "")


def test_proxy_invoke_unreachable_returns_lambda_error_shape():
    name = "proxy_unreachable"
    client = _make_client()
    _create_proxy_function(client, name, "http://127.0.0.1:1/invoke")

    resp = client.invoke(FunctionName=name, Payload=b"{}")
    assert resp.get("FunctionError") == "Unhandled"
    body = json.loads(resp["Payload"].read())
    assert body.get("errorType") in ("Runtime.HandlerError", "Sandbox.Timedout")
    assert "errorMessage" in body


def test_proxy_unset_falls_back_to_normal_executor():
    name = "proxy_unset"
    client = _make_client()
    _create_proxy_function(client, name, None)
    resp = client.invoke(FunctionName=name, Payload=b'{"a":1}')
    body = json.loads(resp["Payload"].read())
    assert body == {"a": 1}


def test_proxy_via_apigw_aws_proxy_integration(proxy_server):
    """API Gateway HTTP API routes through to a proxy Lambda's container and returns its response."""
    import urllib.request as _urlreq
    from urllib.parse import urlparse

    name = "proxy_apigw_fn"
    lam = _make_client()
    _create_proxy_function(lam, name, f"http://127.0.0.1:{proxy_server}/invoke")

    # Container replies with a Lambda Proxy response shape, which APIGW unwraps.
    _ProxyHandler.response = (
        200,
        b'{"statusCode":200,"headers":{"Content-Type":"application/json"},"body":"{\\"hi\\":\\"from-php\\"}"}',
        {"Content-Type": "application/json"},
    )

    apigw = boto3.client(
        "apigatewayv2",
        endpoint_url=_endpoint,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    api_id = apigw.create_api(Name=f"proxy-api-{name}", ProtocolType="HTTP")["ApiId"]
    int_id = apigw.create_integration(
        ApiId=api_id,
        IntegrationType="AWS_PROXY",
        IntegrationUri=f"arn:aws:lambda:us-east-1:000000000000:function:{name}",
        PayloadFormatVersion="2.0",
    )["IntegrationId"]
    apigw.create_route(ApiId=api_id, RouteKey="GET /hello", Target=f"integrations/{int_id}")
    apigw.create_stage(ApiId=api_id, StageName="$default")

    port = urlparse(_endpoint).port or 4566
    url = f"http://{api_id}.execute-api.localhost:{port}/$default/hello"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{port}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    assert json.loads(resp.read()) == {"hi": "from-php"}

    # The container should have received an APIGW v2 event JSON, not a raw HTTP request.
    forwarded = json.loads(_ProxyHandler.received[-1]["body"])
    assert forwarded.get("rawPath") == "/hello"
    assert forwarded.get("requestContext", {}).get("http", {}).get("method") == "GET"


def test_invoke_rie_reports_a_bare_string_timeout_as_a_function_error():
    """RIE can end a run with a plain-text "Task timed out" body and HTTP 200.

    That body is not JSON, so it reached callers as a successful payload:
    Step Functions recorded TaskSucceeded and never ran Catch. It must take
    the same shape as the read-timeout path.
    """
    from ministack.services.lambda_svc import _invoke_rie

    class _FakeResp:
        headers = {}

        def read(self):
            return b"Task timed out after 300.00 seconds"

    with patch("urllib.request.urlopen", lambda req, timeout=None: _FakeResp()):
        result = _invoke_rie(_RieFakeContainer(), {"k": "v"}, timeout=900, request_id="request-1")

    assert result["error"] is True
    assert result["function_error"] == "Unhandled"
    assert result["body"] == {
        "errorMessage": "Task timed out after 300.00 seconds",
        "errorType": "Sandbox.Timedout",
    }
    assert result["timeout"] is True


def test_classify_function_error_bare_timeout_string_is_unhandled():
    import ministack.services.lambda_svc as lsvc

    assert lsvc._classify_function_error("Task timed out after 300.00 seconds", "") == "Unhandled"
    # Only the exact runtime message counts; other handler strings stay successes.
    assert lsvc._classify_function_error("the Task timed out after 3.00 seconds today", "") is None


def test_provided_invocation_arn_is_per_request(worker_factory):
    worker = worker_factory(_bootstrap('''
while True:
    headers, event = next_invocation()
    post_response(headers["Lambda-Runtime-Aws-Request-Id"],
                  headers["Lambda-Runtime-Invoked-Function-Arn"])
'''))
    for qualifier in ("worker", "other", "1", "worker"):
        arn = worker.config["FunctionArn"] + ":" + qualifier
        result = worker.invoke({}, "request-" + qualifier, invoked_function_arn=arn)
        assert result["status"] == "ok", result
        assert result["result"] == arn


@pytest.mark.parametrize("source", ["sqs", "sqs-visibility", "dynamodb", "kinesis"])
def test_new_event_source_work_wakes_poll_loop(esm_poll_state, source):
    """New work for an event source is picked up at once, not on the poller's idle tick."""
    _lsvc, _sqs, _kin, _ddb = esm_poll_state
    if source == "sqs":
        _sqs._queues[_sqs._queue_url("wake-q")] = {"name": "wake-q", "messages": [], "attributes": {}, "is_fifo": False,
                                                  "dedup_cache": {}, "fifo_seq": 0}
        produce = lambda: _sqs._act_send_message({"MessageBody": "x"}, _sqs._queue_url("wake-q"))  # noqa: E731
    elif source == "sqs-visibility":
        url = _sqs_esm_fixture(_lsvc, _sqs, "wake-v")
        _sqs._queues[url]["messages"][0]["receipt_handle"] = "rh"
        produce = lambda: _sqs._act_change_visibility({"ReceiptHandle": "rh", "VisibilityTimeout": "0"}, url)  # noqa: E731
    elif source == "dynamodb":
        _ddb._create_table({"TableName": "wake-t", "BillingMode": "PAY_PER_REQUEST",
                            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                            "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}})
        produce = lambda: _ddb._put_item({"TableName": "wake-t", "Item": {"pk": {"S": "1"}}})  # noqa: E731
    else:
        _kin._create_stream({"StreamName": "wake-s", "ShardCount": 1})
        _kin._streams["wake-s"]["StreamStatus"] = "ACTIVE"
        produce = lambda: _kin._put_record({"StreamName": "wake-s", "PartitionKey": "k", "Data": "eA=="})  # noqa: E731
    _lsvc._esm_wake.clear()
    produce()
    assert _lsvc._esm_wake.is_set()


def test_poll_loop_paces_wakes_that_find_nothing(esm_poll_state, monkeypatch):
    """Traffic the poller has no mapping for must not keep it scanning back to back."""
    waits, sleeps = [], []

    def fake_wait(secs):
        waits.append(secs)
        if len(waits) > 2:
            raise _StopPollLoop()
        return True

    monkeypatch.setattr(lsvc, "_poll_sqs", lambda: False)
    monkeypatch.setattr(lsvc, "_poll_kinesis", lambda: False)
    monkeypatch.setattr(lsvc, "_poll_dynamodb_streams", lambda: False)
    monkeypatch.setattr(lsvc._esm_wake, "wait", fake_wait)
    monkeypatch.setattr(lsvc.time, "sleep", sleeps.append)
    with pytest.raises(_StopPollLoop):
        lsvc._poll_loop()
    assert sleeps == [lsvc._ESM_IDLE_WAKE_GAP_SECONDS] * 2


@pytest.mark.parametrize("runtime", ["python3.12", "nodejs20.x"])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_invocation_retains_alias_without_mutating_version(monkeypatch, asynchronous, runtime):
    """Invoke identity follows the caller's qualifier, not alias resolution."""
    from copy import deepcopy

    from ministack.core.lambda_runtime import invalidate_worker
    from ministack.services import lambda_svc as svc

    name = "identity-" + _uuid_mod.uuid4().hex
    arn = svc._func_arn(name)
    config = {"FunctionName": name, "FunctionArn": arn, "Runtime": runtime,
              "Handler": "index.handler", "Timeout": 10, "Version": "$LATEST"}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        archive.writestr("index.py", "def handler(event, context):\n"
                         "    return [context.invoked_function_arn, context.function_version, event]\n")
        archive.writestr("index.js", "exports.handler = async (event, context) => [context.invokedFunctionArn, context.functionVersion, event];")
    version = {"config": {**config, "FunctionArn": arn + ":1", "Version": "1"},
               "code_zip": buf.getvalue()}
    function = {"config": config, "code_zip": buf.getvalue(), "versions": {"1": version},
                "aliases": {"worker": {"FunctionVersion": "1"}, "other": {"FunctionVersion": "1"}}}
    original = deepcopy(function)
    monkeypatch.setitem(svc._functions, name, function)
    monkeypatch.setattr(svc, "_emit_lambda_metrics", lambda *args, **kwargs: None)
    monkeypatch.setattr(svc, "LAMBDA_EXECUTOR", "local")
    monkeypatch.setattr(svc, "LAMBDA_STRICT", False)
    monkeypatch.setattr(svc, "_proxy_url_for", lambda config: None)
    monkeypatch.setattr(svc, "_emit_lambda_logs", lambda *args, **kwargs: None)
    captured = []
    monkeypatch.setattr(
        svc,
        "invoke_async_with_retry",
        lambda f, e, request_id=None: captured.append(
            svc._execute_function_with_config_scope(f, e, request_id)
        ),
    )
    try:
        # Alternate aliases sharing one published version, including warm reuse.
        for qualifier in ["worker", "other", "1", "worker", None, "$LATEST"]:
            headers = {"x-amz-invocation-type": "Event"} if asynchronous else {}
            status, response_headers, body = asyncio.run(svc._invoke(name, {"value": 1}, headers, qualifier))
            expected_version = "1" if qualifier in ("worker", "other", "1") else "$LATEST"
            assert response_headers["X-Amz-Executed-Version"] == expected_version
            assert status == (202 if asynchronous else 200)
            result = captured[-1]["body"] if asynchronous else json.loads(body)
            assert result == [arn + (":" + qualifier if qualifier else ""), expected_version, {"value": 1}]
            assert function == original
    finally:
        invalidate_worker(name)


# ---------------------------------------------------------------------------
# Invocation IDs and platform logs (one RequestId; RIE's own START/END/REPORT kept)
# ---------------------------------------------------------------------------

import asyncio
import base64
import io
import json
import re
import shutil
import time
import urllib.error
import uuid
import zipfile
from unittest.mock import Mock

import pytest

from ministack.core import lambda_runtime
from ministack.core.responses import AccountRegionScopedDict
from ministack.services import cloudwatch_logs as cwl
from ministack.services import lambda_svc as _svc


@pytest.fixture
def log_state(monkeypatch):
    monkeypatch.setattr(cwl, "_log_groups", AccountRegionScopedDict())
    monkeypatch.setattr(cwl, "_fanout_to_subscription_filters", Mock())
    monkeypatch.setattr(_svc, "_probe_peak_memory_mb", lambda func: 12)
    monkeypatch.setattr(_svc, "_ensure_reaper_thread", lambda: None)
    monkeypatch.setattr(_svc, "_proxy_url_for", lambda config: None)
    monkeypatch.setattr(_svc, "LAMBDA_STRICT", False)
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "local")


def _function(runtime="python3.12", code_zip=None):
    name = "invocation-logs-" + uuid.uuid4().hex
    return {"config": {
        "FunctionName": name,
        "FunctionArn": _svc._func_arn(name),
        "Runtime": runtime, "Handler": "index.handler", "Version": "$LATEST",
        "MemorySize": 128, "Timeout": 10, "PackageType": "Zip",
    }, "code_zip": code_zip}


def _messages(func):
    group = cwl._log_groups["/aws/lambda/" + func["config"]["FunctionName"]]
    return [e["message"] for s in group["streams"].values() for e in s["events"]]


def _assert_platform_lines(messages, request_id):
    for kind in ("START", "END", "REPORT"):
        ids = [m.group(1) for line in messages
               if (m := re.match(rf"^{kind} RequestId: (\S+)", line))]
        assert ids == [request_id]


@pytest.mark.parametrize("mode,target", [
    ("python", "_execute_function_warm"), ("node", "_execute_function_warm"),
    ("docker", "_execute_function_docker"), ("strict", "_execute_function_docker"),
    ("image", "_execute_function_docker"), ("other", "_execute_function_docker"),
    ("provided", "_execute_function_provided_warm"),
    ("durable", "_execute_function_provided"), ("proxy", "_execute_function_proxy"),
])
def test_execute_function_generates_one_request_id(monkeypatch, log_state, mode, target):
    func = _function()
    if mode == "node":
        func["config"]["Runtime"] = "nodejs22.x"
    elif mode == "other":
        func["config"]["Runtime"] = "ruby3.3"
    elif mode in ("provided", "durable"):
        func["config"]["Runtime"] = "provided.al2023"
    elif mode == "image":
        func["config"].update(PackageType="Image", ImageUri="example:latest")
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "docker" if mode == "docker" else "local")
    monkeypatch.setattr(_svc, "LAMBDA_STRICT", mode == "strict")
    if mode == "proxy":
        monkeypatch.setattr(_svc, "_proxy_url_for", lambda config: "http://proxy")
    generated = Mock(return_value="invocation-id")
    executor = Mock(return_value={"body": {"ok": True}, "log": "user output"})
    emit = Mock()
    monkeypatch.setattr(_svc, "new_uuid", generated)
    monkeypatch.setattr(_svc, target, executor)
    monkeypatch.setattr(_svc, "_emit_lambda_logs", emit)
    token = _svc._durable_ctx.set({"arn": "execution"} if mode == "durable" else None)
    try:
        _svc._execute_function(func, {"input": 1})
    finally:
        _svc._durable_ctx.reset(token)
    generated.assert_called_once_with()
    args = (func, {"input": 1}, "http://proxy", "invocation-id") if mode == "proxy" else (
        func, {"input": 1}, "invocation-id")
    executor.assert_called_once_with(*args)
    assert emit.call_args.args[1] == "invocation-id"


@pytest.mark.parametrize("unavailable", ["sdk", "daemon"])
@pytest.mark.parametrize("runtime,target", [
    ("python3.12", "_execute_function_warm"),
    ("nodejs22.x", "_execute_function_warm"),
    ("ruby3.3", "_execute_function_local"),
])
def test_docker_fallback_preserves_id_and_synthetic_logs(
        monkeypatch, log_state, unavailable, runtime, target):
    func = _function(runtime, b"zip")
    monkeypatch.setattr(_svc, "_docker_available", unavailable != "sdk")
    monkeypatch.setattr(_svc, "_get_docker_client", lambda: None)
    executor = Mock(return_value={"body": {}, "log": "USER_PRINT fallback"})
    monkeypatch.setattr(_svc, target, executor)
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "docker")
    _svc._execute_function_dispatch(func, func["config"], {}, "same-id", time.time())
    executor.assert_called_once_with(func, {}, "same-id")
    _assert_platform_lines(_messages(func), "same-id")


@pytest.mark.parametrize("log_source,error", [(None, False), ("rie", False), ("rie", True)])
def test_invoke_preserves_log_provenance_and_tail(monkeypatch, log_state, log_source, error):
    func = _function()
    raw = "START RequestId: same-id Version: $LATEST\nUSER_PRINT once\nEND RequestId: same-id\nREPORT RequestId: same-id\tDuration: 1.25 ms"
    monkeypatch.setitem(_svc._functions, func["config"]["FunctionName"], func)
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "docker")
    monkeypatch.setattr(_svc, "_execute_function_docker", Mock(return_value={
        "body": {}, "log": raw, "log_source": log_source, "error": error}))
    monkeypatch.setattr(_svc, "_emit_lambda_metrics", lambda *args, **kwargs: None)
    monkeypatch.setattr(_svc, "new_uuid", lambda: "same-id")
    status, headers, _ = asyncio.run(_svc._invoke(func["config"]["FunctionName"], {}, {"x-amz-log-type": "Tail"}))
    assert status == 200
    assert ("X-Amz-Function-Error" in headers) == error
    tail = base64.b64decode(headers["X-Amz-Log-Result"]).decode().splitlines()
    messages = _messages(func)
    # The Tail carries the lines CloudWatch gets; user-written platform-looking lines remain user logs.
    assert tail == messages
    assert (messages if log_source == "rie" else messages[1:-2]) == raw.splitlines()
    if log_source == "rie":
        _assert_platform_lines(messages, "same-id")
    else:
        _assert_platform_lines([messages[0], *messages[-2:]], "same-id")
        assert len(messages) == len(raw.splitlines()) + 3
    forwarded = cwl._fanout_to_subscription_filters.call_args.args[2]
    assert [e["message"] for e in forwarded] == messages


@pytest.mark.parametrize("raw", ["", "partial runtime output"])
def test_rie_empty_and_partial_logs_get_one_platform_sequence(log_state, raw):
    func = _function()
    _svc._emit_lambda_logs(func, "same-id", raw, True, 1, log_source="rie")
    messages = _messages(func)
    _assert_platform_lines(messages, "same-id")
    if raw:
        assert messages[1:-2] == [raw]


def test_rie_failure_output_gets_its_missing_end_and_report(log_state):
    """RIE prints START but no END/REPORT when init or the invoke fails (502)."""
    func = _function()
    raw = "START RequestId: same-id Version: $LATEST\nRuntime.ImportModuleError: no module"
    _svc._emit_lambda_logs(func, "same-id", raw, True, 1, log_source="rie")
    messages = _messages(func)
    _assert_platform_lines(messages, "same-id")
    assert messages[:2] == raw.splitlines()


@pytest.mark.parametrize("outcome", ["ok", "handler-error", "init-error", "read-timeout", "not-running"])
def test_invoke_rie_passes_request_id_and_marks_actual_rie_output(monkeypatch, outcome):
    container = Mock()
    container.status = "exited" if outcome == "not-running" else "running"
    container.attrs = {"NetworkSettings": {"Networks": {}}}
    container.ports = {"8080/tcp": [{"HostPort": "12345"}]}
    container.logs.return_value = b"opaque output"
    monkeypatch.setattr(_svc, "_running_in_container", lambda: False)
    monkeypatch.setattr(_svc, "LAMBDA_DOCKER_NETWORK", "")
    response = Mock(headers={})
    response.read.return_value = json.dumps(
        {"errorType": "ValueError", "errorMessage": "failed"} if outcome == "handler-error" else {"ok": True}
    ).encode()
    seen = []

    def post(req, timeout):
        seen.append(req)
        if outcome == "init-error":
            raise urllib.error.HTTPError(req.full_url, 502, "Bad Gateway", {}, io.BytesIO(b"{}"))
        if outcome == "read-timeout":
            raise TimeoutError("timed out")
        return response

    monkeypatch.setattr(_svc.urllib.request, "urlopen", post)
    result = _svc._invoke_rie(container, {"input": 1}, 3, "same-id")
    assert result["log"] == "opaque output"
    if outcome == "not-running":
        assert not seen
        assert "log_source" not in result
    else:
        assert len(seen) == 1
        assert dict(seen[0].header_items())["X-amzn-requestid"] == "same-id"
        assert json.loads(seen[0].data) == {"input": 1}
        assert result["log_source"] == "rie"


_PYTHON_HANDLER = """import logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger()
logger.setLevel(logging.INFO)
def handler(event, context):
    print('USER_PRINT ' + event['marker'], flush=True)
    logger.info('USER_INFO %s', event['marker'])
    return {'request_id': context.aws_request_id, 'stream': context.log_stream_name}
"""
_NODE_HANDLER = """exports.handler = async (event, context) => {
    return {request_id: context.awsRequestId, stream: context.logStreamName};
};
"""
_PROVIDED_BOOTSTRAP = """#!/usr/bin/env python3
import json, os, urllib.request
base = 'http://' + os.environ['AWS_LAMBDA_RUNTIME_API'] + '/2018-06-01/runtime/'
while True:
    response = urllib.request.urlopen(base + 'invocation/next')
    request_id = response.headers['Lambda-Runtime-Aws-Request-Id']
    response.read()
    payload = json.dumps({'request_id': request_id}).encode()
    urllib.request.urlopen(urllib.request.Request(base + 'invocation/' + request_id + '/response', data=payload)).read()
    if os.environ.get('PROBE_ONE_SHOT'):
        break
"""


def _code_zip():
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("index.py", _PYTHON_HANDLER)
        archive.writestr("index.js", _NODE_HANDLER)
        bootstrap = zipfile.ZipInfo("bootstrap")
        bootstrap.external_attr = 0o100755 << 16
        archive.writestr(bootstrap, _PROVIDED_BOOTSTRAP)
    return output.getvalue()


def _assert_two_invocations(func, *, rie=False):
    previous_id = None
    for seq in range(2):
        marker = str(seq)
        before = len(_messages(func)) if seq else 0
        result = _svc._execute_function(func, {"marker": marker})
        assert not result.get("error"), result
        request_id = result["body"]["request_id"]
        assert request_id != previous_id
        if func["config"]["Runtime"].startswith(("python", "nodejs")):
            assert request_id != result["body"]["stream"]
        messages = _messages(func)[before:]
        _assert_platform_lines(messages, request_id)
        if rie:
            assert result["log_source"] == "rie"
            assert messages == result["log"].splitlines()
        if func["config"]["Runtime"].startswith("python"):
            for kind in ("USER_PRINT", "USER_INFO"):
                assert sum(kind + " " + marker in line for line in messages) == 1
        previous_id = request_id


@pytest.mark.parametrize("runtime", ["python3.12", "nodejs22.x"])
@pytest.mark.parametrize("executor", ["warm", "local"])
def test_real_python_and_node_invocations_share_platform_request_id(monkeypatch, log_state, runtime, executor):
    if runtime.startswith("nodejs") and not shutil.which("node"):
        pytest.skip("Node.js is required")
    if executor == "local" and runtime.startswith("python") and not shutil.which("python3"):
        pytest.skip("local executor requires python3")
    if executor == "local":
        monkeypatch.setattr(_svc, "_execute_function_warm", _svc._execute_function_local)
    func = _function(runtime, _code_zip())
    try:
        _assert_two_invocations(func)
    finally:
        lambda_runtime.invalidate_worker(func["config"]["FunctionName"])


@pytest.mark.parametrize("one_shot", [False, True])
def test_real_provided_runtime_receives_platform_request_id(monkeypatch, log_state, one_shot):
    if not shutil.which("python3"):
        pytest.skip("provided bootstrap requires /usr/bin/env python3")
    func = _function("provided.al2023", _code_zip())
    if one_shot:
        func["config"]["Environment"] = {"Variables": {"PROBE_ONE_SHOT": "1"}}
    token = _svc._durable_ctx.set({"arn": "execution"} if one_shot else None)
    try:
        _assert_two_invocations(func)
    finally:
        _svc._durable_ctx.reset(token)
        lambda_runtime.invalidate_worker(func["config"]["FunctionName"])


@pytest.fixture(scope="module")
def python_lambda_image(tmp_path_factory):
    docker = pytest.importorskip("docker")
    try:
        client = docker.from_env()
        client.ping()
    except docker.errors.DockerException as exc:
        pytest.skip(f"Docker daemon unavailable: {exc}")
    base = "public.ecr.aws/lambda/python:3.12"
    try:
        client.images.get(base)
    except docker.errors.ImageNotFound:
        client.images.pull(base)
    tag = "ministack-log-test:" + uuid.uuid4().hex
    build_dir = tmp_path_factory.mktemp("lambda-image")
    (build_dir / "Dockerfile").write_text(
        'FROM ' + base + '\nCOPY index.py /var/task/index.py\nCMD ["index.handler"]\n', encoding="utf-8")
    (build_dir / "index.py").write_text(_PYTHON_HANDLER, encoding="utf-8")
    client.images.build(path=str(build_dir), tag=tag, rm=True)
    try:
        yield tag
    finally:
        client.images.remove(tag)
        client.close()


# A runtime that speaks the Lambda Runtime API directly, as a non-AWS base image's runtime interface
# client does: it reads AWS_LAMBDA_RUNTIME_API, polls /next and posts /response or /error.
_IMAGE_RUNTIME = """import json, os, urllib.request
api = os.environ['AWS_LAMBDA_RUNTIME_API']
base = 'http://' + api + '/2018-06-01/runtime/'
while True:
    response = urllib.request.urlopen(base + 'invocation/next')
    request_id = response.headers['Lambda-Runtime-Aws-Request-Id']
    event = json.loads(response.read())
    print('RUNTIME_LOG ' + str(event.get('marker')), flush=True)
    if event.get('action') == 'exit':
        os._exit(3)
    if event.get('action') == 'error':
        document = {'errorMessage': 'boom', 'errorType': 'ValueError', 'stackTrace': []}
        url, data = base + 'invocation/' + request_id + '/error', json.dumps(document).encode()
        headers = {'Lambda-Runtime-Function-Error-Type': 'Unhandled'}
    else:
        body = {'request_id': request_id, 'runtime_api': api, 'event': event,
                'arn': response.headers['Lambda-Runtime-Invoked-Function-Arn'],
                'deadline_ms': int(response.headers['Lambda-Runtime-Deadline-Ms'])}
        url, data, headers = base + 'invocation/' + request_id + '/response', json.dumps(body).encode(), {}
    urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers)).read()
"""


@pytest.fixture(scope="module")
def runtime_api_image(tmp_path_factory):
    """Run a Runtime API client directly as the image entrypoint."""
    docker = pytest.importorskip("docker")
    try:
        client = docker.from_env()
        client.ping()
    except docker.errors.DockerException as exc:
        pytest.skip(f"Docker daemon unavailable: {exc}")
    base = "public.ecr.aws/lambda/python:3.12"
    try:
        client.images.get(base)
    except docker.errors.ImageNotFound:
        client.images.pull(base)
    tag = "ministack-runtime-api-test:" + uuid.uuid4().hex
    build_dir = tmp_path_factory.mktemp("runtime-api-image")
    (build_dir / "Dockerfile").write_text(
        'FROM ' + base + '\nCOPY runtime.py /runtime.py\nENTRYPOINT ["python3", "-u", "/runtime.py"]\nCMD []\n',
        encoding="utf-8")
    (build_dir / "runtime.py").write_text(_IMAGE_RUNTIME, encoding="utf-8")
    client.images.build(path=str(build_dir), tag=tag, rm=True)
    try:
        yield tag
    finally:
        client.images.remove(tag, force=True)
        client.close()


@pytest.fixture
def image_function(monkeypatch, log_state, runtime_api_image):
    if _svc._get_docker_client() is None:
        pytest.skip("Docker daemon unavailable")
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "docker")
    monkeypatch.setattr(_svc, "_KEEPALIVE_KILL_ON_RELEASE", False)
    func = _function()
    func["config"].update(PackageType="Image", ImageUri=runtime_api_image, Runtime="", Handler="")
    try:
        yield func
    finally:
        _svc._pool_kill_function("000000000000", func["config"]["FunctionName"])


@pytest.mark.parametrize("method,path,status,expected", [
    ("GET", "invocation/nextx", 404, b"404 page not found\n"),
    ("GET", "invocation/id/response", 405, b""),
    ("POST", "invocation/bad/response", 400, b'{"errorMessage":"Invalid request ID","errorType":"InvalidRequestID"}\n'),
    ("POST", "invocation/bad/error", 400, b'{"errorMessage":"Invalid request ID","errorType":"InvalidRequestID"}\n'),
    ("POST", "init/error", 403, b'{"errorMessage":"State transition from Running to InitError failed for runtime. '
                                b'Error: State transition is not allowed","errorType":"InvalidStateTransition"}\n'),
    ("POST", "invocation/id/response", 202, b'{"status":"OK"}\n'),
    ("POST", "invocation/id/error", 202, b'{"status":"OK"}\n'),
    ("POST", "invocation/id/response", 403,
     b'{"errorMessage":"State transition from RuntimeResponseSentState to InvocationResponse failed for runtime. '
     b'Error: State transition is not allowed","errorType":"InvalidStateTransition"}\n'),
    ("POST", "invocation/id/error", 403,
     b'{"errorMessage":"State transition from RuntimeResponseSentState to InvocationErrorResponse failed for runtime. '
     b'Error: State transition is not allowed","errorType":"InvalidStateTransition"}\n'),
])
def test_container_runtime_api_recorded_replies(image_api, method, path, status, expected):
    """AWS image runtime, us-east-1, 2026-12-14. Date and invocation identifiers vary."""
    import http.client

    api = image_api
    conn = http.client.HTTPConnection("127.0.0.1", api.port, timeout=3)
    event = b'{"mode": "report", "hello": "world"}'
    arn = "arn:aws:lambda:us-east-1:111111111111:function:image-probe"
    trace = "Root=1-12345678-1234567890abcdef12345678;Sampled=0"

    def call(verb, route):
        conn.request(verb, "/2018-06-01/runtime/" + route, b"{}" if verb == "POST" else None)
        response = conn.getresponse()
        headers = {k.lower(): v for k, v in response.getheaders()}
        assert headers.pop("date")
        return response.status, headers, response.read()

    try:
        api.submit("id", event, deadline_ms=1797278487597, function_arn=arn, trace_id=trace)
        code, headers, body = call("GET", "invocation/next")
        assert (code, body) == (200, event)
        assert headers == {
            "content-type": "application/json", "content-length": "36",
            "lambda-runtime-aws-request-id": "id", "lambda-runtime-deadline-ms": "1797278487597",
            "lambda-runtime-invocation-id": str(uuid.UUID(headers["lambda-runtime-invocation-id"])),
            "lambda-runtime-invoked-function-arn": arn, "lambda-runtime-trace-id": trace,
        }
        if status == 403 and path != "init/error":
            assert call("POST", "invocation/id/response")[0] == 202
        reply_headers = {"content-length": str(len(expected))}
        if status == 404:
            reply_headers.update({"content-type": "text/plain; charset=utf-8", "x-content-type-options": "nosniff"})
        elif expected:
            reply_headers["content-type"] = "application/json"
        sock = conn.sock
        if status == 202 and path.endswith("/response"):
            time.sleep(2 * api.BODY_TIMEOUT)
        assert call(method, path) == (status, reply_headers, expected)
        if status == 202:
            assert conn.sock is sock
            assert api.wait(0) == (path.split("/")[-1], {}, None)
        elif status != 403 or path == "init/error":
            assert api.wait(0) is None
    finally:
        conn.close()


@pytest.fixture
def image_api():
    api = lambda_runtime.ContainerRuntimeAPI("127.0.0.1")
    api.allow({"127.0.0.1"})
    api.BODY_TIMEOUT = 0.1
    try:
        yield api
    finally:
        api.close()


def test_container_runtime_api_plain_error(image_api, monkeypatch, log_state):
    func = _function()
    name = func["config"]["FunctionName"]
    monkeypatch.setitem(_svc._functions, name, func)
    base = f"http://127.0.0.1:{image_api.port}/2018-06-01/runtime/invocation/"
    submit = image_api.submit

    def respond(*args, **kwargs):
        submit(*args, **kwargs)
        _urlreq.urlopen(base + "next", timeout=2).read()
        _urlreq.urlopen(base + "id/error", data=b"not json", timeout=2).read()

    image_api.submit = respond
    result = _svc._invoke_runtime_api(Mock(), image_api, {}, 2, "id", func["config"])
    monkeypatch.setattr(_svc, "_execute_function", Mock(return_value=result))
    status, headers, body = asyncio.run(_svc._invoke(name, {}, {}))
    assert (status, headers["X-Amz-Function-Error"], body) == (200, "Unhandled", b"not json")


@pytest.mark.parametrize("header,data,status", [
    ("Content-Length: 6291557", b"", 413),
    ("Content-Length: 6291556", b"", 400),  # allowed size, stalled body
    ("Content-Length: -1", b"", 400),
    ("Content-Length: bad", b"", 400),
    ("Transfer-Encoding: chunked", b"0\r\n" + b"X: a\r\n" * 101 + b"\r\n", 400),
    ("Transfer-Encoding: chunked", b"0\r\nX: " + b"a" * 8192 + b"\r\n\r\n", 400),
    ("Transfer-Encoding: chunked", b"1\r\nx\r\n600064\r\n", 413),
    ("Transfer-Encoding: chunked", b"2\r\n{}\r\n0\r\n\r\n", 202),
    ("Transfer-Encoding: chunked", b"2\r\n{}\r\n0\r\nLambda-Runtime-Function-Error-Type: X\r\n"
                                   b"Lambda-Runtime-Function-Error-Body: e30=\r\n\r\n", 202),
])
def test_container_runtime_api_body_limit(image_api, header, data, status):
    api = image_api
    api.submit("id", b"{}", deadline_ms=1, function_arn="arn")

    def post(rid):
        with socket.create_connection(("127.0.0.1", api.port), timeout=3) as sock:
            sock.sendall(f"POST /2018-06-01/runtime/invocation/{rid}/response HTTP/1.1\r\n{header}\r\n\r\n".encode() + data)
            assert int(sock.recv(1024).split()[1]) == status

    if status == 413:
        post("id")
        assert api.wait(0) is None
    api._take()
    if status == 413:
        post("other")
        assert api.wait(0) is None
    post("id")
    if status == 413:
        assert api.wait(0) == ("error", {
            "errorMessage": "Response payload size exceeded maximum allowed payload size (6291556 bytes).",
            "errorType": "Function.ResponseSizeTooLarge",
        }, None)
    elif status == 202:
        assert api.wait(0) == ("response", {}, None)


def test_container_runtime_api_closed_on_drop(monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(lsvc, "_get_docker_client", lambda: client)
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: False)
    config = _function()["config"]
    config.update(PackageType="Image", ImageUri="example/probe:latest")
    container, tmpdir = lsvc._spawn_lambda_container(config, None)
    try:
        kwargs = client.containers.create.call_args.kwargs
        env = kwargs["environment"]
        host, port = env["AWS_LAMBDA_RUNTIME_API"].split(":")
        assert kwargs["extra_hosts"][host] == "host-gateway"
        url = f"http://127.0.0.1:{port}/2018-06-01/runtime/init/error"
        with pytest.raises(_urlerr.HTTPError) as refused:
            _urlreq.urlopen(url, data=b"{}", timeout=2)
        assert refused.value.code == 403
        request = _urlreq.Request(url, data=b"{}", headers={"Host": env["AWS_LAMBDA_RUNTIME_API"]})
        with _urlreq.urlopen(request, timeout=2) as reply:
            assert reply.status == 202
    finally:
        lsvc._kill_pool_entry({"container": container, "tmpdir": tmpdir})
    assert env["AWS_LAMBDA_INITIALIZATION_TYPE"] == "on-demand"
    assert env["AWS_LAMBDA_LOG_GROUP_NAME"] == "/aws/lambda/" + config["FunctionName"]
    assert env["LAMBDA_TASK_ROOT"] == "/var/task"
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", int(port)), timeout=2)


def test_container_runtime_api_on_the_host_network(monkeypatch):
    """MiniStack in a `network_mode: host` container has no address of its own: it listens on the bridge gateway."""
    client = MagicMock()
    client.containers.get.side_effect = Exception("not found")
    client.networks.get.return_value.attrs = {"IPAM": {"Config": [{"Gateway": "172.30.0.1"}]}}
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: True)
    monkeypatch.setattr(lsvc.socket, "socket", MagicMock())
    assert lsvc._runtime_api_address(client, "") == ("172.30.0.1", "host.docker.internal")


def test_container_runtime_api_preserves_snapstart(monkeypatch):
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: False)
    env = _spawn_capture_run_kwargs(monkeypatch, endpoint="http://localhost", config_overrides={
        "PackageType": "Image", "ImageUri": "example/probe:latest", "_ms_runtime_api": "1234/token",
    })["environment"]
    assert env["AWS_LAMBDA_RUNTIME_API"] == "host.docker.internal:1234/token"
    assert env["AWS_LAMBDA_INITIALIZATION_TYPE"] == "snap-start"


def test_container_runtime_api_refuses_other_callers(image_api):
    image_api.allow({"10.255.255.1"})
    image_api.submit("id", b"{}", deadline_ms=1, function_arn="arn")
    base = f"http://127.0.0.1:{image_api.port}/2018-06-01/runtime/"
    for path in ("invocation/next", "invocation/id/response", "invocation/id/error", "init/error"):
        with pytest.raises(_urlerr.HTTPError) as refused:
            _urlreq.urlopen(base + path, data=None if path.endswith("/next") else b"{}", timeout=2)
        assert refused.value.code == 403
    assert image_api.taken_at is None
    assert image_api.wait(0) is None


def test_container_runtime_api_before_first_next(image_api):
    image_api.submit("id", b"{}", deadline_ms=1, function_arn="arn")
    base = f"http://127.0.0.1:{image_api.port}/2018-06-01/runtime/"
    with pytest.raises(_urlerr.HTTPError) as early:
        _urlreq.urlopen(base + "invocation/id/response", data=b"{}", timeout=2)
    assert early.value.code == 400
    assert image_api.wait(0) is None
    error = {"errorMessage": "Unable to import module", "errorType": "Runtime.ImportModuleError"}
    with _urlreq.urlopen(base + "init/error", data=json.dumps(error).encode(), timeout=2) as resp:
        assert resp.status == 202
    assert image_api.wait(0) == ("init_error", error, None)


@pytest.mark.data_plane
def test_image_function_runtime_reaches_the_runtime_api(monkeypatch, image_function):
    spawn = Mock(wraps=_svc._spawn_lambda_container)
    monkeypatch.setattr(_svc, "_spawn_lambda_container", spawn)
    seen = set()
    for marker in ("0", "1"):
        before = time.time() * 1000
        logged = len(_messages(image_function)) if seen else 0
        result = _svc._execute_function(image_function, {"marker": marker})
        assert not result.get("error"), result
        body = result["body"]
        assert body["event"] == {"marker": marker}
        assert body["runtime_api"]
        assert body["arn"] == image_function["config"]["FunctionArn"]
        assert before + 9_000 < body["deadline_ms"] < time.time() * 1000 + 10_000
        seen.add(body["request_id"])
        messages = _messages(image_function)[logged:]
        _assert_platform_lines(messages, body["request_id"])
        assert sum("RUNTIME_LOG " + marker in m for m in messages) == 1
    assert len(seen) == 2
    spawn.assert_called_once()  # The second invocation reused the environment.
    apis = list(_svc._image_runtime_apis.values())
    assert apis and all(api.bind_host not in ("0.0.0.0", "", "::") for api in apis)


@pytest.mark.data_plane
def test_image_function_runtime_error_is_the_function_error(image_function):
    """A runtime's POST to /runtime/invocation/<id>/error is the invocation's error, returned as Unhandled."""
    result = _svc._execute_function(image_function, {"action": "error"})
    assert result.get("error")
    assert result["function_error"] == "Unhandled"
    assert result["body"] == {"errorMessage": "boom", "errorType": "ValueError", "stackTrace": []}


@pytest.mark.data_plane
def test_image_function_runtime_exit_is_runtime_exit_error(image_function):
    """A runtime that exits mid-invocation fails it with Runtime.ExitError, and the environment is replaced."""
    result = _svc._execute_function(image_function, {"action": "exit"})
    assert result.get("error")
    assert result["body"]["errorType"] == "Runtime.ExitError"
    assert result["body"]["errorMessage"].endswith("Error: Runtime exited with error: exit status 3")
    again = _svc._execute_function(image_function, {"marker": "after"})
    assert not again.get("error"), again
    assert again["body"]["event"] == {"marker": "after"}


@pytest.mark.data_plane
@pytest.mark.parametrize("package_type", ["Zip", "Image"])
def test_real_docker_invocations_have_one_platform_log_sequence(monkeypatch, log_state, request, package_type):
    if _svc._get_docker_client() is None:
        pytest.skip("Docker daemon unavailable")
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "docker")
    monkeypatch.setattr(_svc, "_KEEPALIVE_KILL_ON_RELEASE", False)
    spawn = Mock(wraps=_svc._spawn_lambda_container)
    monkeypatch.setattr(_svc, "_spawn_lambda_container", spawn)
    func = _function(code_zip=_code_zip())
    if package_type == "Image":
        func["config"].update(PackageType="Image", ImageUri=request.getfixturevalue("python_lambda_image"))
    try:
        _assert_two_invocations(func, rie=package_type == "Zip")
        spawn.assert_called_once()  # The second invocation must reuse the environment.
    finally:
        _svc._pool_kill_function("000000000000", func["config"]["FunctionName"])


# One-shot local Node executor, bypassing warm workers.

def _local_node_function(source, *, filename="index.js"):
    name = "local-node-logs-" + _uuid_mod.uuid4().hex
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as package:
        package.writestr(filename, source)
    return {
        "config": {
            "FunctionName": name,
            "FunctionArn": _svc._func_arn(name),
            "Runtime": "nodejs20.x",
            "Handler": "index.handler",
            "MemorySize": 128,
            "Timeout": 10,
        },
        "code_zip": archive.getvalue(),
    }


def _invoke_local_node(source, event=None, *, filename="index.js"):
    # Dispatch normally prefers a warm worker for Node. Call the one-shot
    # fallback directly so a working warm executor cannot hide this regression.
    return _svc._execute_function_local(
        _local_node_function(source, filename=filename),
        event if event is not None else {},
        request_id=_uuid_mod.uuid4().hex,
    )


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not installed")
@pytest.mark.parametrize("filename,export", [("index.js", "exports.handler ="), ("index.mjs", "export const handler =")])
def test_local_node_stdout_uses_log_channel(filename, export):
    source = "console.log('module-initialization');\n" + export + """ async (event) => {
  console.log('log-message');
  console.info('info-message');
  console.debug('debug-message');
  console.warn('warn-message');
  console.error('error-message');
  process.stdout.write('stdout-message\\n');
  process.stderr.write('stderr-message\\n');
  await new Promise(resolve => setTimeout(resolve, 10));
  console.log('after-await-message');
  return {ok: true, event};
};
"""
    result = _invoke_local_node(source, {"value": 42}, filename=filename)

    assert not result.get("error")
    assert result["body"] == {"ok": True, "event": {"value": 42}}
    assert result["log"].splitlines() == [
        "module-initialization", "log-message", "info-message", "debug-message", "warn-message",
        "error-message", "stdout-message", "stderr-message", "after-await-message",
    ]


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not installed")
@pytest.mark.parametrize("filename,imports,export", [
    ("index.js", "const {writeSync, write} = require('fs');", "exports.handler ="),
    ("index.mjs", "import {writeSync, write} from 'node:fs';", "export const handler ="),
])
def test_local_node_fd_stdout_uses_log_channel(filename, imports, export):
    source = imports + "\n" + export + """ async () => {
  writeSync(1, 'fd-message\\n');
  writeSync(1, JSON.stringify({level: 30, msg: 'pino-message'}) + '\\n');
  await new Promise((resolve, reject) =>
    write(1, 'async-fd-message\\n', err => err ? reject(err) : resolve()));
  const fs = await import('node:fs');
  const fd = fs.openSync('fd-output.txt', 'w');
  try {
    writeSync(fd, 'sync-file');
    await new Promise((resolve, reject) =>
      write(fd, Buffer.from('-async-file'), err => err ? reject(err) : resolve()));
  } finally {
    fs.closeSync(fd);
  }
  return {ok: true, file: fs.readFileSync('fd-output.txt', 'utf8')};
};
"""
    result = _invoke_local_node(source, filename=filename)

    assert not result.get("error")
    assert result["body"] == {"ok": True, "file": "sync-file-async-file"}
    messages = result["log"].splitlines()
    assert messages[0] == "fd-message"
    assert json.loads(messages[1]) == {"level": 30, "msg": "pino-message"}
    assert messages[2] == "async-fd-message"
    assert len(messages) == 3


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not installed")
def test_local_node_logs_reach_invoke_tail(monkeypatch):
    function = _local_node_function("""
exports.handler = async () => {
  console.log('invoke-console-message');
  console.error('invoke-stderr-message');
  return {ok: true};
};
""")
    name = function["config"]["FunctionName"]
    monkeypatch.setitem(_svc._functions, name, function)
    monkeypatch.setattr(_svc, "LAMBDA_EXECUTOR", "local")
    monkeypatch.setattr(_svc, "LAMBDA_STRICT", False)
    monkeypatch.setattr(_svc, "_execute_function_warm", _svc._execute_function_local)
    monkeypatch.setattr(_svc, "_emit_lambda_logs", lambda *args, **kwargs: None)
    monkeypatch.setattr(_svc, "_emit_lambda_metrics", lambda *args, **kwargs: None)

    status, headers, payload = asyncio.run(_svc._invoke(name, {}, {"x-amz-log-type": "Tail"}, None))

    assert status == 200
    assert "X-Amz-Function-Error" not in headers
    assert json.loads(payload) == {"ok": True}
    tail = base64.b64decode(headers["X-Amz-Log-Result"]).decode().splitlines()
    # The handler output sits between START, and END and REPORT, as on AWS.
    assert tail[1:-2] == ["invoke-console-message", "invoke-stderr-message"]
    assert tail[0].startswith("START RequestId: ") and tail[-2].startswith("END RequestId: ")
    assert tail[-1].startswith("REPORT RequestId: ")


def _regional(service, region):
    return boto3.client(service, endpoint_url=os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566"),
                        region_name=region, aws_access_key_id="test", aws_secret_access_key="test")


_S3_CODE_REDIRECT = ("Error occurred while GetObject. S3 Error Code: PermanentRedirect. S3 Error Message: "
                     "The bucket you are attempting to access must be addressed using the specified endpoint. "
                     "Please send all future requests to this endpoint.")


@pytest.fixture
def use1_code_bucket(s3):
    bucket = f"code-use1-{_uuid_mod.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="fn.zip", Body=_make_zip("def handler(e, c):\n    return 1\n"))
    yield bucket
    s3.delete_object(Bucket=bucket, Key="fn.zip")
    s3.delete_bucket(Bucket=bucket)


def test_lambda_s3_code_region_create_and_update(lam, use1_code_bucket):
    """S3 code must come from a bucket in the function's region (observed on
    AWS 2026-10-12: eu-west-1 function, us-east-1 bucket)."""
    euw1 = _regional("lambda", "eu-west-1")
    name = f"s3-code-region-{_uuid_mod.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        euw1.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                             Code={"S3Bucket": use1_code_bucket, "S3Key": "fn.zip"})
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
    assert exc.value.response["Error"]["Message"] == _S3_CODE_REDIRECT
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400

    euw1.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                         Code={"ZipFile": _make_zip("def handler(e, c):\n    return 0\n")})
    try:
        with pytest.raises(ClientError) as exc:
            euw1.update_function_code(FunctionName=name, S3Bucket=use1_code_bucket, S3Key="fn.zip")
        assert exc.value.response["Error"]["Message"] == _S3_CODE_REDIRECT
        # A same-region bucket still works.
        lam.create_function(FunctionName=f"{name}-use1", Runtime="python3.12", Role=_LAMBDA_ROLE,
                            Handler="index.handler", Code={"S3Bucket": use1_code_bucket, "S3Key": "fn.zip"})
        lam.delete_function(FunctionName=f"{name}-use1")
    finally:
        euw1.delete_function(FunctionName=name)


def test_lambda_s3_code_region_publish_layer_version(use1_code_bucket):
    euw1 = _regional("lambda", "eu-west-1")
    layer = f"s3-code-region-{_uuid_mod.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        euw1.publish_layer_version(LayerName=layer, Content={"S3Bucket": use1_code_bucket, "S3Key": "fn.zip"})
    assert exc.value.response["Error"]["Code"] == "InvalidParameterValueException"
    assert exc.value.response["Error"]["Message"] == (
        "Error occurred while GetObject. S3 Error Code: PermanentRedirect. S3 Error Message: "
        "The bucket is in this region: us-east-1. Please use this region to retry the request")
    # The refused publish didn't consume a version number.
    published = euw1.publish_layer_version(LayerName=layer, Content={"ZipFile": _make_zip("x = 1\n")})
    assert published["Version"] == 1
    euw1.delete_layer_version(LayerName=layer, VersionNumber=1)


def test_lambda_env_disables_host_prefix_injection_by_default(lam):
    """WriteGetObjectResponse's host prefix (<route>.<host>) doesn't resolve
    from inside a Lambda, so boto3 in a handler is told not to inject it
    unless the function sets the variable itself (#2159)."""
    code = _make_zip("import os\ndef handler(e, c):\n    return os.environ.get('AWS_DISABLE_HOST_PREFIX_INJECTION')\n")
    name = f"host-prefix-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": code})
    own = f"{name}-own"
    lam.create_function(FunctionName=own, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": code},
                        Environment={"Variables": {"AWS_DISABLE_HOST_PREFIX_INJECTION": "false"}})
    try:
        assert json.loads(lam.invoke(FunctionName=name)["Payload"].read()) == "true"
        assert json.loads(lam.invoke(FunctionName=own)["Payload"].read()) == "false"
    finally:
        lam.delete_function(FunctionName=name)
        lam.delete_function(FunctionName=own)


@functools.cache
def _revision_zip(content):
    """One zip per content, so equal content compares equal (zip entries carry a timestamp)."""
    return _make_zip(content)


@pytest.fixture
def functions(monkeypatch):
    store = AccountRegionScopedDict()
    for name in ("revision-test", "unrelated"):
        store[name] = {
            "config": {"RevisionId": "function-before", "Architectures": ["x86_64"],
                       "Description": "original", "Version": "$LATEST"},
            "code_zip": _revision_zip("original-code"), "versions": {}, "next_version": 1,
            "aliases": {alias: {"RevisionId": "alias-before", "FunctionVersion": "1",
                                "Description": "original"} for alias in ("live", "other")},
        }
    monkeypatch.setattr(_lambda_mod, "_functions", store)
    for helper in ("invalidate_worker", "_pool_kill_function", "_sweep_extract_cache",
                   "_schedule_state_transition", "_snapstart_provision_version_async"):
        monkeypatch.setattr(_lambda_mod, helper, Mock())
    return store


def _update(operation, revision="function-before", value="changed", name="revision-test"):
    data = {"RevisionId": revision} if revision is not None else {}
    if operation == "code":
        return _lambda_mod._update_code(name, {**data, "ZipFile": base64.b64encode(_revision_zip(value)).decode()})
    if operation == "config":
        return _lambda_mod._update_config(name, {**data, "Description": value})
    return _lambda_mod._update_alias(name, "live", {**data, "Description": value, "FunctionVersion": "2"})


@pytest.mark.parametrize("operation", ["code", "config", "alias"])
def test_stale_revision_rejects_before_mutation_or_side_effects(functions, monkeypatch, operation):
    fetch = Mock(side_effect=AssertionError("stale request fetched code"))
    monkeypatch.setattr(_lambda_mod, "_fetch_code_from_s3", fetch)
    before = copy.deepcopy(functions._data)
    if operation == "code":
        result = _lambda_mod._update_code("revision-test", {
            "RevisionId": "stale", "S3Bucket": "unused", "S3Key": "unused",
            "Architectures": ["arm64"], "Publish": True,
            "S3ObjectStorageMode": "CustomerManaged", "SourceKMSKeyArn": "changed",
        })
    elif operation == "config":
        result = _lambda_mod._update_config("revision-test", {
            "RevisionId": "stale", "Description": "changed", "MemorySize": 512,
            "Environment": {"Variables": {"CHANGED": "true"}},
        })
    else:
        result = _lambda_mod._update_alias("revision-test", "live", {
            "RevisionId": "stale", "FunctionVersion": "2", "Description": "changed",
            "RoutingConfig": {"AdditionalVersionWeights": {"3": 0.1}},
        })
    status, _, body = result
    assert status == 412
    assert json.loads(body)["__type"] == "PreconditionFailedException"
    assert functions._data == before
    fetch.assert_not_called()
    for helper in (_lambda_mod.invalidate_worker, _lambda_mod._pool_kill_function, _lambda_mod._sweep_extract_cache,
                   _lambda_mod._schedule_state_transition, _lambda_mod._snapstart_provision_version_async):
        helper.assert_not_called()


@pytest.mark.parametrize("operation", ["code", "config", "alias"])
def test_matching_and_omitted_revisions_allow_updates(functions, operation):
    revision = "alias-before" if operation == "alias" else "function-before"
    status, _, body = _update(operation, revision)
    assert status == 200
    updated = json.loads(body)
    assert updated["RevisionId"] != revision
    assert _update(operation, revision)[0] == 412
    assert _update(operation, updated["RevisionId"])[0] == 200
    assert _update(operation, None)[0] == 200


@pytest.mark.parametrize("style", ["keyword", "mixed", "data-keyword"])
def test_revision_updates_preserve_keyword_call_support(functions, style):
    assert _lambda_mod._update_code(name="revision-test", data={"RevisionId": "function-before"})[0] == 200
    revision = functions["revision-test"]["config"]["RevisionId"]
    assert _lambda_mod._update_config(name="revision-test", data={"RevisionId": revision})[0] == 200
    data = {"RevisionId": "alias-before"}
    if style == "keyword":
        result = _lambda_mod._update_alias(func_name="revision-test", alias_name="live", data=data)
    elif style == "mixed":
        result = _lambda_mod._update_alias("revision-test", alias_name="live", data=data)
    else:
        result = _lambda_mod._update_alias("revision-test", "live", data=data)
    assert result[0] == 200


@pytest.mark.parametrize("first,second", [("code", "code"), ("code", "config"),
                                        ("config", "code"), ("config", "config"),
                                        ("alias", "alias")])
def test_competing_updates_with_same_revision_have_one_winner(functions, monkeypatch, first, second):
    entered, release, second_started, second_done = (threading.Event() for _ in range(4))
    helper = "new_uuid" if first == "alias" else "_now_iso"
    original = getattr(_lambda_mod, helper)
    first_thread = []

    def pause_first():
        if threading.get_ident() == first_thread[0] and not entered.is_set():
            entered.set()
            assert release.wait(5), "first update was not released"
        return original()

    monkeypatch.setattr(_lambda_mod, helper, pause_first)
    revision = "alias-before" if first == "alias" else "function-before"

    def run_first():
        first_thread.append(threading.get_ident())
        return _update(first, revision, "winner")

    def run_second():
        second_started.set()
        try:
            return _update(second, revision, "loser")
        finally:
            second_done.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        winner = pool.submit(run_first)
        try:
            assert entered.wait(5), "first update never reached mutation"
            loser = pool.submit(run_second)
            assert second_started.wait(5)
            # Let an unguarded contender finish while the first revision is
            # still current; a correctly serialized contender must wait.
            second_done.wait(0.3)
        finally:
            release.set()
        assert winner.result(timeout=5)[0] == 200
        assert loser.result(timeout=5)[0] == 412
    record = functions["revision-test"]
    if first == "alias":
        assert record["aliases"]["live"]["Description"] == "winner"
    elif first == "code":
        assert record["code_zip"] == _revision_zip("winner")
        assert record["config"]["Description"] == "original"
    else:
        assert record["config"]["Description"] == "winner"
        assert record["code_zip"] == _revision_zip("original-code")


def test_slow_code_update_does_not_block_independent_resources(functions, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    prototype = copy.deepcopy(functions["revision-test"])

    def fetch(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return _revision_zip("new-code")

    monkeypatch.setattr(_lambda_mod, "_fetch_code_from_s3", fetch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        slow = pool.submit(_lambda_mod._update_code, "revision-test", {
            "RevisionId": "function-before", "S3Bucket": "unused", "S3Key": "unused"})
        try:
            assert entered.wait(5)
            assert pool.submit(_update, "config", name="unrelated").result(timeout=2)[0] == 200
            assert pool.submit(_update, "alias", "alias-before").result(timeout=2)[0] == 200
            for account, region in (("222222222222", "us-east-1"), ("000000000000", "eu-west-1")):
                def other_tenant():
                    with request_scope(account, region):
                        functions["revision-test"] = copy.deepcopy(prototype)
                        return _update("config")
                assert pool.submit(other_tenant).result(timeout=2)[0] == 200
        finally:
            release.set()
        assert slow.result(timeout=5)[0] == 200


@pytest.mark.parametrize("operation", ["code", "config", "alias"])
def test_missing_resource_keeps_not_found_response(functions, operation):
    assert _update(operation, "stale", name="missing")[0] == 404
    assert _lambda_mod._update_alias("revision-test", "missing", {"RevisionId": "stale"})[0] == 404


def test_lambda_function_url_event_and_response_follow_aws(lam):
    """Captured on AWS: the URL id, the front end's request fields, accountId and the response ids."""
    name = f"fu-aws-{_uuid_mod.uuid4().hex[:10]}"
    code = ("import json\n"
            "def handler(event, context):\n"
            "    return {'statusCode': 200,\n"
            "            'body': json.dumps({**event, 'aws_request_id': context.aws_request_id})}\n")
    lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": _make_zip(code)})
    try:
        url = lam.create_function_url_config(FunctionName=name, AuthType="NONE")["FunctionUrl"]
        url_id = _function_url_id(url)
        assert re.fullmatch(r"https://[a-z0-9]{32}\.lambda-url\.us-east-1\.on\.aws/", url)
        req = _function_url_request(url_id, path="/echo", headers={"X-Forwarded-For": "203.0.113.9, 198.51.100.1"})
        with _urlreq.urlopen(req) as resp:
            event = json.loads(resp.read())
            request_id, trace = resp.headers["x-amzn-RequestId"], resp.headers["X-Amzn-Trace-Id"]
        headers = event["headers"]
        assert headers["host"] == f"{url_id}.lambda-url.us-east-1.on.aws"
        assert (headers["x-forwarded-for"], headers["x-forwarded-port"], headers["x-forwarded-proto"]) == (
            "203.0.113.9", "443", "https")
        assert event["requestContext"]["accountId"] == "anonymous"
        assert event["requestContext"]["requestId"] == request_id
        assert event["aws_request_id"] == request_id
        assert trace.startswith(headers["x-amzn-trace-id"] + ";Parent=")
        assert len(resp.headers.get_all("x-amzn-RequestId")) == 1 and resp.headers.get("x-amz-request-id") is None
        assert re.fullmatch(r"Root=1-[0-9a-f]{8}-[0-9a-f]{24};Parent=[0-9a-f]{16};Sampled=0;Lineage=1:[0-9a-f]{8}:0", trace)
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_code_caches_belong_to_this_instance():
    """The code caches are named for the instance's gateway port, so two MiniStacks on one host keep apart."""
    from ministack.services import lambda_svc as lsvc

    port = os.environ.get("GATEWAY_PORT") or os.environ.get("EDGE_PORT") or "4566"
    assert os.path.basename(lsvc._PROVIDED_CODE_CACHE) == f"ministack-provided-code-{port}"
    assert os.path.basename(lsvc._DOCKER_EXTRACT_CACHE) == f"ministack-lambda-extract-{port}"


@pytest.mark.parametrize("event_source_arn, message", [
    ("arn:aws:kinesis:us-west-2:000000000000:stream/esm-kinesis-source",
     "Event source region must match Lambda region us-east-1"),
    # An account that holds nothing in this MiniStack, as AWS answered for an account that does not exist.
    ("arn:aws:kinesis:us-east-1:987654321098:stream/esm-kinesis-source",
     "Received Exception while reading from provided stream. No account found for the given parameters"),
])
def test_lambda_create_esm_kinesis_scope_messages_follow_aws(lam, event_source_arn, message):
    """Captured on AWS (us-east-1, 2026-10-26)."""
    name = f"esm-scope-{_uuid_mod.uuid4().hex[:8]}"
    lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": _make_zip("def handler(e, c): return None")})
    try:
        with pytest.raises(ClientError) as exc:
            lam.create_event_source_mapping(EventSourceArn=event_source_arn, FunctionName=name, StartingPosition="LATEST")
        err = exc.value.response["Error"]
        assert (err["Code"], err["Message"]) == ("InvalidParameterValueException", message)
    finally:
        lam.delete_function(FunctionName=name)


# ---------------------------------------------------------------------------
# Event source mapping responses, states and results as AWS answers them
# (recorded against Lambda in us-east-1)
# ---------------------------------------------------------------------------

def _esm_function(lam, code):
    name = f"esm-aws-{_uuid_mod.uuid4().hex[:8]}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
                        Code={"ZipFile": buf.getvalue()})
    return name


def test_esm_stream_and_sqs_mappings_have_aws_shape(lam, kin, sqs):
    fn = _esm_function(lam, "def handler(e, c):\n    return None\n")
    stream = f"esm-aws-{_uuid_mod.uuid4().hex[:8]}"
    kin.create_stream(StreamName=stream, ShardCount=1)
    stream_arn = kin.describe_stream_summary(StreamName=stream)["StreamDescriptionSummary"]["StreamARN"]
    queue_url = sqs.create_queue(QueueName=f"esm-aws-{_uuid_mod.uuid4().hex[:8]}")["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    try:
        created = lam.create_event_source_mapping(FunctionName=fn, EventSourceArn=stream_arn,
                                                  StartingPosition="LATEST")
        assert created["ResponseMetadata"]["HTTPStatusCode"] == 202
        assert {k: created[k] for k in (
            "State", "StateTransitionReason", "BatchSize", "MaximumRetryAttempts", "MaximumRecordAgeInSeconds",
            "BisectBatchOnFunctionError", "ParallelizationFactor", "TumblingWindowInSeconds", "DestinationConfig",
            "LastProcessingResult", "MaximumBatchingWindowInSeconds")} == {
            "State": "Creating", "StateTransitionReason": "User action", "BatchSize": 100,
            "MaximumRetryAttempts": -1, "MaximumRecordAgeInSeconds": -1, "BisectBatchOnFunctionError": False,
            "ParallelizationFactor": 1, "TumblingWindowInSeconds": 0, "DestinationConfig": {"OnFailure": {}},
            "LastProcessingResult": "No records processed", "MaximumBatchingWindowInSeconds": 0}
        uuid = created["UUID"]
        assert lam.get_event_source_mapping(UUID=uuid)["State"] == "Enabled"
        assert lam.update_event_source_mapping(UUID=uuid, BatchSize=5)["State"] == "Updating"
        assert lam.update_event_source_mapping(UUID=uuid, Enabled=False)["State"] == "Disabling"
        assert lam.update_event_source_mapping(UUID=uuid, BatchSize=7)["State"] == "Updating"
        assert lam.get_event_source_mapping(UUID=uuid)["State"] == "Disabled"
        assert lam.update_event_source_mapping(UUID=uuid, Enabled=True)["State"] == "Enabling"
        with pytest.raises(ClientError) as exc:
            lam.create_event_source_mapping(FunctionName=fn, EventSourceArn=stream_arn, StartingPosition="LATEST")
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 409
        assert exc.value.response["Error"] == {
            "Code": "ResourceConflictException",
            "Message": f'The event source arn (" {stream_arn} ") and function (" {fn} ") provided mapping already '
                       f"exists. Please update or delete the existing mapping with UUID {uuid}"}
        assert lam.delete_event_source_mapping(UUID=uuid)["State"] == "Deleting"
        with pytest.raises(ClientError) as exc:
            lam.get_event_source_mapping(UUID=uuid)
        assert exc.value.response["Error"] == {"Code": "ResourceNotFoundException",
                                               "Message": "The resource you requested does not exist."}

        created = lam.create_event_source_mapping(FunctionName=fn, EventSourceArn=queue_arn)
        assert created["State"] == "Creating"
        assert created["StateTransitionReason"] == "USER_INITIATED"
        assert created["BatchSize"] == 10
        for absent in ("LastProcessingResult", "MaximumRetryAttempts", "ParallelizationFactor", "StartingPosition"):
            assert absent not in created
        uuid = created["UUID"]
        assert lam.update_event_source_mapping(UUID=uuid, Enabled=False)["State"] == "Disabling"
        assert lam.update_event_source_mapping(UUID=uuid, BatchSize=5)["State"] == "Disabled"
        with pytest.raises(ClientError) as exc:
            lam.create_event_source_mapping(FunctionName=fn, EventSourceArn=queue_arn)
        assert exc.value.response["Error"]["Message"] == (
            f'An event source mapping with SQS arn (" {queue_arn} ") and function (" {fn} ") already exists. '
            f"Please update or delete the existing mapping with UUID {uuid}")
        lam.delete_event_source_mapping(UUID=uuid)
        created = lam.create_event_source_mapping(FunctionName=fn, EventSourceArn=queue_arn, Enabled=False)
        assert created["State"] == "Disabled"
        lam.delete_event_source_mapping(UUID=created["UUID"])
    finally:
        lam.delete_function(FunctionName=fn)
        kin.delete_stream(StreamName=stream)
        sqs.delete_queue(QueueUrl=queue_url)


@pytest.mark.parametrize("code,result", [
    ("def handler(e, c):\n    return None\n", "OK"),
    ("def handler(e, c):\n    raise Exception('boom')\n", "PROBLEM: Function call failed"),
])
def test_esm_kinesis_last_processing_result_is_aws_wording(lam, kin, code, result):
    fn = _esm_function(lam, code)
    stream = f"esm-aws-{_uuid_mod.uuid4().hex[:8]}"
    kin.create_stream(StreamName=stream, ShardCount=1)
    arn = kin.describe_stream_summary(StreamName=stream)["StreamDescriptionSummary"]["StreamARN"]
    kin.put_record(StreamName=stream, Data=b"x", PartitionKey="pk")
    try:
        uuid = lam.create_event_source_mapping(FunctionName=fn, EventSourceArn=arn, StartingPosition="TRIM_HORIZON",
                                               MaximumRetryAttempts=0)["UUID"]
        got, deadline = "", time.time() + 30
        while time.time() < deadline:
            got = lam.get_event_source_mapping(UUID=uuid)["LastProcessingResult"]
            if got != "No records processed":
                break
            time.sleep(0.5)
        assert got == result
        lam.delete_event_source_mapping(UUID=uuid)
    finally:
        lam.delete_function(FunctionName=fn)
        kin.delete_stream(StreamName=stream)


def test_lambda_log_events_carry_an_event_id(lam, logs):
    """Every event FilterLogEvents returns has a unique eventId, as on AWS (FilteredLogEvent);
    `aws logs tail --follow` relies on it. Events a Lambda writes came without one."""
    name = f"log-event-id-{_uuid_mod.uuid4().hex[:8]}"
    marker = f"marker-{_uuid_mod.uuid4().hex}"
    lam.create_function(
        FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE, Handler="index.handler",
        Code={"ZipFile": _make_zip(f"def handler(event, context):\n    print('{marker}')\n    return 1\n")},
    )
    try:
        for _ in range(2):
            lam.invoke(FunctionName=name, Payload=b"{}")
        assert any(marker in m for m in _wait_log_marker(logs, f"/aws/lambda/{name}", marker))

        events = logs.filter_log_events(logGroupName=f"/aws/lambda/{name}")["events"]
        assert events
        ids = [event.get("eventId") for event in events]
        assert all(ids), events
        assert len(set(ids)) == len(ids)
    finally:
        lam.delete_function(FunctionName=name)


@pytest.mark.auth_contract
def test_lambda_create_function_checks_pass_role_and_the_function_arn_contract(auth_enabled):
    """CreateFunction is checked on the new function's ARN, and the execution role as iam:PassRole with
    iam:PassedToService lambda.amazonaws.com (AWS captures, #2695, #2698)."""
    if not auth_enabled:
        pytest.skip("needs AUTH=true")
    import uuid as _uuid
    import zipfile as _zipfile

    import boto3
    from botocore.exceptions import ClientError
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(svc, key="test", secret="test"):
        return boto3.client(svc, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key=secret)

    iam, suffix = client("iam"), _uuid.uuid4().hex[:8]
    role_arn = iam.create_role(RoleName=f"pr-fn-{suffix}", AssumeRolePolicyDocument=json.dumps({
        "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"},
                                                "Action": "sts:AssumeRole"}]}))["Role"]["Arn"]
    buf = io.BytesIO()
    with _zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.py", "def handler(e, c):\n    return 'ok'\n")
    code = {"ZipFile": buf.getvalue()}
    base = {"Effect": "Allow", "Action": ["lambda:CreateFunction", "lambda:GetFunction"], "Resource": "*"}

    def caller(tag, statements):
        name = f"pr-{tag}-{suffix}"
        iam.create_user(UserName=name)
        iam.put_user_policy(UserName=name, PolicyName="p", PolicyDocument=json.dumps(
            {"Version": "2012-10-17", "Statement": statements}))
        key = iam.create_access_key(UserName=name)["AccessKey"]
        return client("lambda", key["AccessKeyId"], key["SecretAccessKey"]), f"arn:aws:iam::000000000000:user/{name}"

    def create(lam, name):
        return lam.create_function(FunctionName=name, Runtime="python3.12", Role=role_arn, Handler="index.handler",
                                   Code=code)

    def refused(lam, name, action, resource, reason):
        with pytest.raises(ClientError) as exc:
            create(lam, name)
        error = exc.value.response
        assert (error["ResponseMetadata"]["HTTPStatusCode"], error["Error"]["Code"]) == (403, "AccessDeniedException")
        assert error["Error"]["Message"].endswith(f"is not authorized to perform: {action} on resource: {resource} "
                                                  f"{reason}")

    no_pass, _ = caller("none", [base])
    refused(no_pass, f"pr-f0-{suffix}", "iam:PassRole", role_arn,
            "because no identity-based policy allows the iam:PassRole action")
    denied, _ = caller("deny", [base, {"Effect": "Allow", "Action": "iam:PassRole", "Resource": role_arn},
                                {"Effect": "Deny", "Action": "iam:PassRole", "Resource": "*"}])
    refused(denied, f"pr-f1-{suffix}", "iam:PassRole", role_arn, "with an explicit deny in an identity-based policy")
    to_lambda, _ = caller("lam", [base, {"Effect": "Allow", "Action": "iam:PassRole", "Resource": role_arn,
                                         "Condition": {"StringEquals": {"iam:PassedToService": "lambda.amazonaws.com"}}}])
    create(to_lambda, f"pr-f2-{suffix}")
    to_ec2, _ = caller("ec2", [base, {"Effect": "Allow", "Action": "iam:PassRole", "Resource": role_arn,
                                      "Condition": {"StringEquals": {"iam:PassedToService": "ec2.amazonaws.com"}}}])
    refused(to_ec2, f"pr-f3-{suffix}", "iam:PassRole", role_arn,
            "because no identity-based policy allows the iam:PassRole action")
    own = f"pr-own-{suffix}"
    scoped, _ = caller("own", [
        {"Effect": "Allow", "Action": ["lambda:CreateFunction", "lambda:GetFunction"],
         "Resource": f"arn:aws:lambda:us-east-1:000000000000:function:{own}"},
        {"Effect": "Allow", "Action": "iam:PassRole", "Resource": role_arn}])
    create(scoped, own)
    scoped.get_function(FunctionName=own)
    other = f"pr-other-{suffix}"
    refused(scoped, other, "lambda:CreateFunction", f"arn:aws:lambda:us-east-1:000000000000:function:{other}",
            "because no identity-based policy allows the lambda:CreateFunction action")


@pytest.mark.skipif(not shutil.which("node"), reason="needs node")
@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("host", ["localhost", "000000000000.localhost", "data-localhost", "sync-localhost",
                                  "abc123.appsync-api.us-east-1.localhost"])
def test_lambda_node_worker_reaches_an_ipv4_gateway_through_prefixed_hosts(tmp_path, scheme, host):
    """The Node worker sends localhost and the SDK v3 prefixed hosts to 127.0.0.1, also over TLS."""
    import ssl
    import subprocess

    from ministack.core import tls
    from ministack.core.lambda_runtime import GATEWAY_LOOPBACK_ENV, NODE_GATEWAY_LOOPBACK_BOOTSTRAP

    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.headers["Host"])
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    env = {**os.environ, GATEWAY_LOOPBACK_ENV: "1"}
    if scheme == "https":
        cert, key = tls.resolve_tls_material()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        env["NODE_EXTRA_CA_CERTS"] = cert
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    script = tmp_path / "call.js"
    script.write_text(NODE_GATEWAY_LOOPBACK_BOOTSTRAP + (
        "require('%s').get('%s://%s:%d/', (res) => { res.resume(); console.log(res.statusCode); })"
        ".on('error', (e) => console.log(e.code));\n" % (scheme, scheme, host, port)))
    try:
        out = subprocess.run(["node", str(script)], capture_output=True, text=True, timeout=20, env=env)
    finally:
        server.shutdown()
    assert out.stdout.strip() == "200", out.stdout + out.stderr
    assert seen == [f"{host}:{port}"]


def test_lambda_container_gets_regional_s3_endpoint_and_bucket_hosts(monkeypatch):
    from ministack.services import lambda_svc
    from ministack.services import s3 as s3_svc

    buckets = AccountScopedDict()
    with request_scope("111111111111", "us-east-2"):
        buckets["own-bucket"] = {}
        buckets["Not_DNS"] = {}
    with request_scope("222222222222", "eu-west-1"):
        buckets["other.account.bucket"] = {}
    monkeypatch.setattr(s3_svc, "_buckets", buckets)
    run_kwargs = {"extra_hosts": {"host.docker.internal": "host-gateway"}}
    env = {"AWS_REGION": "us-east-2"}
    with request_scope("111111111111", "us-east-2"):
        s3_host, names = lambda_svc._plumb_s3_regional_endpoint(run_kwargs, env, {}, "http://host.docker.internal:4566")
    assert s3_host == "s3.us-east-2.host.docker.internal"
    assert env["AWS_ENDPOINT_URL_S3"] == "http://s3.us-east-2.host.docker.internal:4566"
    assert names == ["own-bucket"]
    assert run_kwargs["extra_hosts"] == {
        "host.docker.internal": "host-gateway", s3_host: "host-gateway", f"own-bucket.{s3_host}": "host-gateway"}

    assert lambda_svc._plumb_s3_regional_endpoint(
        {"extra_hosts": {"host.docker.internal": "host-gateway"}}, {"AWS_REGION": "us-east-2"},
        {"AWS_ENDPOINT_URL_S3": "http://mine:1"}, "http://host.docker.internal:4566") == (None, None)
    assert lambda_svc._plumb_s3_regional_endpoint(
        {"extra_hosts": {}}, {"AWS_REGION": "us-east-2"}, {}, "http://10.0.0.5:4566") == (None, None)
    assert lambda_svc._plumb_s3_regional_endpoint(
        {}, {"AWS_REGION": "us-east-2"}, {}, "http://ministack:4566") == (None, None)


def test_lambda_bucket_hosts_only_grow():
    from ministack.services import lambda_svc

    class _Exec:
        def __init__(self, output=b"", exit_code=0):
            self.output, self.exit_code = output, exit_code

    class _Container:
        id = "c1"

        def __init__(self, hosts):
            self.hosts, self.writes = hosts, 0

        def exec_run(self, cmd, environment=None, user=None):
            if cmd == ["cat", "/etc/hosts"]:
                return _Exec(self.hosts.encode())
            self.hosts, self.writes = environment["H"] + "\n", self.writes + 1
            return _Exec()

    h = "s3.us-east-2.host.docker.internal"
    c = _Container(f"127.0.0.1\tlocalhost\n192.168.65.254\t{h}\nfdc4::254\t{h}\n192.168.65.254\told.{h}\n")
    assert lambda_svc._write_s3_bucket_hosts(c, h, ["new"])
    assert f"192.168.65.254\tnew.{h}" in c.hosts and f"fdc4::254\tnew.{h}" in c.hosts
    assert f"192.168.65.254\told.{h}" in c.hosts and "127.0.0.1\tlocalhost" in c.hosts
    assert lambda_svc._write_s3_bucket_hosts(c, h, ["new", "old"]) and c.writes == 1


def test_cfn_bucket_create_refreshes_lambda_bucket_hosts(monkeypatch):
    """A bucket made by CloudFormation reaches running Lambda containers' bucket hosts, as CreateBucket's does."""
    from ministack.services import s3 as s3_svc
    from ministack.services.cloudformation import provisioners

    name = f"cfn-hosts-{_uuid_mod.uuid4().hex[:8]}"
    seen = []
    monkeypatch.setattr(_lambda_mod, "refresh_s3_bucket_hosts", lambda: seen.append(name in s3_svc._buckets))
    with request_scope("000000000000", "us-east-1"):
        provisioners._s3_create("Bucket", {"BucketName": name}, "stack")
        try:
            assert seen == [True]
        finally:
            provisioners._s3_delete(name, {})


_S3_PYTHON_HANDLER = """
import boto3

def handler(event, context):
    if event["op"] == "noop":
        return {}
    s3 = boto3.client("s3")
    s3.put_object(Bucket=event["bucket"], Key="k", Body=b"v")
    listed = [o["Key"] for o in s3.list_objects_v2(Bucket=event["bucket"]).get("Contents", [])]
    s3.delete_object(Bucket=event["bucket"], Key="k")
    after = s3.list_objects_v2(Bucket=event["bucket"]).get("KeyCount")
    return {"listed": listed, "after": after}
"""

_S3_NODE_HANDLER = """
const { S3Client, PutObjectCommand, ListObjectsV2Command, DeleteObjectCommand } = require("@aws-sdk/client-s3");

exports.handler = async (event) => {
  if (event.op === "noop") return {};
  const s3 = new S3Client({});
  await s3.send(new PutObjectCommand({ Bucket: event.bucket, Key: "k", Body: "v" }));
  const listed = (await s3.send(new ListObjectsV2Command({ Bucket: event.bucket }))).Contents.map((o) => o.Key);
  await s3.send(new DeleteObjectCommand({ Bucket: event.bucket, Key: "k" }));
  const after = (await s3.send(new ListObjectsV2Command({ Bucket: event.bucket }))).KeyCount;
  return { listed, after };
};
"""


@pytest.mark.skipif(
    os.environ.get("LAMBDA_EXECUTOR", "").lower() != "docker",
    reason="requires LAMBDA_EXECUTOR=docker and Docker daemon",
)
@pytest.mark.data_plane
@pytest.mark.parametrize("runtime,handler,source,filename", [
    ("python3.12", "index.handler", _S3_PYTHON_HANDLER, "index.py"),
    ("nodejs22.x", "index.handler", _S3_NODE_HANDLER, "index.js"),
])
def test_lambda_docker_sdk_reaches_bucket_made_by_cloudformation_after_cold_start(lam, cfn, runtime, handler, source, filename):
    """A running container's default SDK client reaches a bucket CloudFormation made after the container started."""
    suffix = _uuid_mod.uuid4().hex[:8]
    fname = f"lam-s3-vhost-{suffix}"
    stack_name = f"lam-s3-vhost-{suffix}"
    bucket = f"lam-s3-vhost-{suffix}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(filename, source)
    lam.create_function(
        FunctionName=fname, Runtime=runtime, Handler=handler, Role=_LAMBDA_ROLE,
        Code={"ZipFile": buf.getvalue()}, Timeout=30,
    )
    try:
        resp, payload = _invoke_lambda_payload(lam, fname, {"op": "noop"})
        assert not resp.get("FunctionError"), payload

        cfn.create_stack(StackName=stack_name, TemplateBody=json.dumps({
            "Resources": {"Bucket": {"Type": "AWS::S3::Bucket", "Properties": {"BucketName": bucket}}}}))
        deadline = time.time() + 30
        while cfn.describe_stacks(StackName=stack_name)["Stacks"][0]["StackStatus"] == "CREATE_IN_PROGRESS":
            assert time.time() < deadline, "stack did not finish"
            time.sleep(0.5)
        assert cfn.describe_stacks(StackName=stack_name)["Stacks"][0]["StackStatus"] == "CREATE_COMPLETE"

        resp, payload = _invoke_lambda_payload(lam, fname, {"op": "s3", "bucket": bucket})
        assert not resp.get("FunctionError"), payload
        assert payload == {"listed": ["k"], "after": 0}
    finally:
        lam.delete_function(FunctionName=fname)
        cfn.delete_stack(StackName=stack_name)


def test_invoke_request_id_matches_context_sync_and_stream(lam):
    """Direct RequestResponse and InvokeWithResponseStream expose the execution's aws_request_id."""
    name = f"reqid-sync-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    return {'request_id': context.aws_request_id}\n"
    )
    lam.create_function(
        FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip(code)}, Timeout=10,
    )
    try:
        seen_ids = []
        for _ in range(2):
            resp = lam.invoke(FunctionName=name, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
            req_id = resp["ResponseMetadata"]["RequestId"]
            body = json.loads(resp["Payload"].read())
            assert body["request_id"] == req_id
            log_text = base64.b64decode(resp["LogResult"]).decode("utf-8", errors="replace")
            assert f"REPORT RequestId: {req_id}" in log_text
            seen_ids.append(req_id)
        assert len(set(seen_ids)) == 2

        stream_resp = lam.invoke_with_response_stream(FunctionName=name, Payload=b"{}")
        stream_req_id = stream_resp["ResponseMetadata"]["RequestId"]
        chunks = [ev["PayloadChunk"]["Payload"] for ev in stream_resp["EventStream"] if "PayloadChunk" in ev]
        stream_body = json.loads(b"".join(chunks))
        assert stream_body["request_id"] == stream_req_id
        assert stream_req_id not in seen_ids
    finally:
        lam.delete_function(FunctionName=name)


def test_invoke_event_request_id_matches_context_and_concurrent(lam, logs):
    """Async Event invocations (cold, warm, and concurrent) match ResponseMetadata.RequestId."""
    name = f"reqid-async-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    print(f\"MARKER={event['id']} REQ_ID={context.aws_request_id}\", flush=True)\n"
        "    return {'request_id': context.aws_request_id}\n"
    )
    lam.create_function(
        FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip(code)}, Timeout=10,
    )
    try:
        expected: dict[str, str] = {}
        for seq in range(2):
            marker = f"seq-{seq}"
            resp = lam.invoke(FunctionName=name, InvocationType="Event", Payload=json.dumps({"id": marker}).encode())
            assert resp["StatusCode"] == 202
            expected[marker] = resp["ResponseMetadata"]["RequestId"]

        def _fire(idx: int) -> tuple[str, str]:
            marker = f"par-{idx}"
            resp = lam.invoke(FunctionName=name, InvocationType="Event", Payload=json.dumps({"id": marker}).encode())
            assert resp["StatusCode"] == 202
            return marker, resp["ResponseMetadata"]["RequestId"]

        with ThreadPoolExecutor(max_workers=4) as pool:
            for marker, req_id in pool.map(_fire, range(4)):
                expected[marker] = req_id

        assert len(set(expected.values())) == len(expected)

        observed: dict[str, str] = {}
        deadline = time.time() + 15.0
        while time.time() < deadline and len(observed) < len(expected):
            try:
                events = logs.filter_log_events(logGroupName=f"/aws/lambda/{name}", limit=1000).get("events", [])
            except ClientError:
                events = []
            for ev in events:
                for line in ev.get("message", "").splitlines():
                    if "MARKER=" in line and "REQ_ID=" in line:
                        parts = dict(tok.split("=", 1) for tok in line.strip().split() if "=" in tok)
                        if "MARKER" in parts and "REQ_ID" in parts:
                            observed[parts["MARKER"]] = parts["REQ_ID"]
            if len(observed) < len(expected):
                time.sleep(0.2)

        assert observed == expected
    finally:
        lam.delete_function(FunctionName=name)


def test_invoke_event_retry_reuses_request_id(lam, logs):
    """Async Event retries keep the original Invoke RequestId across attempts."""
    name = f"reqid-retry-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "def handler(event, context):\n"
        "    print(f'ATTEMPT REQ_ID={context.aws_request_id}', flush=True)\n"
        "    raise RuntimeError('boom')\n"
    )
    lam.create_function(
        FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
        Handler="index.handler", Code={"ZipFile": _make_zip(code)}, Timeout=10,
    )
    try:
        lam.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=1)
        resp = lam.invoke(FunctionName=name, InvocationType="Event", Payload=b"{}")
        assert resp["StatusCode"] == 202
        expected_id = resp["ResponseMetadata"]["RequestId"]

        seen_attempts: list[str] = []
        deadline = time.time() + 15.0
        while time.time() < deadline:
            try:
                events = logs.filter_log_events(logGroupName=f"/aws/lambda/{name}", limit=1000).get("events", [])
            except ClientError:
                events = []
            seen_attempts = []
            for ev in events:
                for line in ev.get("message", "").splitlines():
                    if "ATTEMPT REQ_ID=" in line:
                        seen_attempts.append(line.split("ATTEMPT REQ_ID=", 1)[1].strip())
            if len(seen_attempts) >= 2:
                break
            time.sleep(0.2)

        assert len(seen_attempts) == 2
        assert seen_attempts == [expected_id, expected_id]
    finally:
        lam.delete_function(FunctionName=name)


@pytest.mark.parametrize("memory", [128, 1024, 10240])
@pytest.mark.parametrize("package_type", ["Zip", "Image"])
def test_lambda_container_memory_is_the_function_memory_size(monkeypatch, memory, package_type):
    """The container gets the function's MemorySize as its memory and no swap on top (#2890)."""
    monkeypatch.setattr(lsvc, "_running_in_container", lambda: False)
    captured = _spawn_capture_run_kwargs(monkeypatch, endpoint="http://localhost:4566", config_overrides={
        "MemorySize": memory, "PackageType": package_type, "ImageUri": "public.ecr.aws/lambda/python:3.12"})
    assert captured["mem_limit"] == captured["memswap_limit"] == f"{memory}m"


def test_lambda_memory_size_is_validated_as_on_aws(lam):
    """MemorySize below 128 or above 32768 fails the model constraint; 10241..32768 the 10240 quota; a string is a
    SerializationException (#2890, AWS capture)."""
    raw = boto3.client("lambda", endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id="test",
                       aws_secret_access_key="test", config=Config(parameter_validation=False))
    name = f"mem-{_uuid_mod.uuid4().hex[:8]}"
    zip_bytes = _make_zip("def handler(e, c):\n    return 1\n")

    def create(memory):
        return raw.create_function(FunctionName=name, Runtime="python3.12", Handler="index.handler",
                                   Role="arn:aws:iam::000000000000:role/r", Code={"ZipFile": zip_bytes},
                                   MemorySize=memory)

    def refusal(call):
        with pytest.raises(ClientError) as exc:
            call()
        return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

    low = "1 validation error detected: Value '{}' at 'memorySize' failed to satisfy constraint: " \
          "Member must have value greater than or equal to 128"
    quota = "'MemorySize' value failed to satisfy constraint: Member must have value less than or equal to 10240"
    for memory in (-1, 0, 64, 127):
        assert refusal(lambda: create(memory)) == ("ValidationException", low.format(memory))
    for memory in (10241, 32768):
        assert refusal(lambda: create(memory)) == ("ValidationException", quota)
    assert refusal(lambda: create(32769)) == ("ValidationException", (
        "1 validation error detected: Value '32769' at 'memorySize' failed to satisfy constraint: "
        "Member must have value less than or equal to 32768"))
    assert refusal(lambda: create("abc")) == ("SerializationException", "STRING_VALUE can not be converted to an Integer")
    try:
        assert create(129)["MemorySize"] == 129
        assert refusal(lambda: raw.update_function_configuration(FunctionName=name, MemorySize=64)) == (
            "ValidationException", low.format(64))
        assert refusal(lambda: raw.update_function_configuration(FunctionName=name, MemorySize=10241)) == (
            "ValidationException", quota)
        assert raw.get_function_configuration(FunctionName=name)["MemorySize"] == 129
        assert raw.update_function_configuration(FunctionName=name, MemorySize=10240)["MemorySize"] == 10240
    finally:
        raw.delete_function(FunctionName=name)
