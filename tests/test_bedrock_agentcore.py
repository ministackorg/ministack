"""Amazon Bedrock AgentCore emulator tests.

Covers the v1 surface: agent-runtime CRUD, runtime-endpoint CRUD,
InvokeAgentRuntime (deterministic echo), region isolation, and validation.
"""
import asyncio
import datetime
import json
import os
import re
import sys
import threading
import types
import urllib.request
import uuid as _uuid_mod
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.utils import parse_timestamp

from ministack.core.responses import StreamingResponse
from ministack.services import bedrock_agentcore as agentcore

ENDPOINT = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

_ARTIFACT = {"containerConfiguration": {"containerUri": "0.dkr.ecr.us-east-1.amazonaws.com/agent:latest"}}
_ROLE = "arn:aws:iam::000000000000:role/agentcore"
_NET = {"networkMode": "PUBLIC"}
_AUTH_ENABLED = os.environ.get("AUTH", "").lower() == "true"


def _client(service, region="us-east-1", access_key="test"):
    return boto3.client(
        service,
        endpoint_url=ENDPOINT,
        aws_access_key_id=access_key,
        aws_secret_access_key="test",
        region_name=region,
        config=Config(region_name=region, retries={"mode": "standard"}),
    )


_CODE_ARTIFACT = {"codeConfiguration": {
    "code": {"s3": {"bucket": "agent-code", "prefix": "agent.zip"}},
    "runtime": "PYTHON_3_12", "entryPoint": ["main.py"]}}


def _create(ctl, name, artifact=_ARTIFACT):
    return ctl.create_agent_runtime(
        agentRuntimeName=name, agentRuntimeArtifact=artifact,
        roleArn=_ROLE, networkConfiguration=_NET,
    )


def _collect_pages(operation, result_key, **request):
    items = []
    token = None
    while True:
        if token:
            request["nextToken"] = token
        page = operation(**request)
        items.extend(page[result_key])
        token = page.get("nextToken")
        if not token:
            return items


def test_agentcore_runtime_lifecycle():
    ctl = _client("bedrock-agentcore-control")
    name = f"rt_{_uuid_mod.uuid4().hex[:8]}"
    created = _create(ctl, name)
    rid = created["agentRuntimeId"]
    assert created["status"] == "CREATING"
    assert created["agentRuntimeVersion"] == "1"
    assert created["agentRuntimeArn"] == f"arn:aws:bedrock-agentcore:us-east-1:000000000000:runtime/{rid}"
    assert created["workloadIdentityDetails"]["workloadIdentityArn"]
    try:
        got = ctl.get_agent_runtime(agentRuntimeId=rid)
        assert got["status"] == "READY"
        assert got["agentRuntimeName"] == name
        assert got["roleArn"] == _ROLE

        ids = [r["agentRuntimeId"] for r in ctl.list_agent_runtimes()["agentRuntimes"]]
        assert rid in ids

        updated = ctl.update_agent_runtime(
            agentRuntimeId=rid, agentRuntimeArtifact=_CODE_ARTIFACT,
            roleArn=_ROLE, networkConfiguration=_NET,
        )
        assert updated["agentRuntimeVersion"] == "2"
        assert updated["status"] == "UPDATING"
        assert updated["agentRuntimeArn"] == created["agentRuntimeArn"]
        default = ctl.get_agent_runtime_endpoint(agentRuntimeId=rid, endpointName="DEFAULT")
        assert (default["liveVersion"], default["targetVersion"]) == ("2", "2")
        assert ctl.get_agent_runtime(agentRuntimeId=rid)["agentRuntimeVersion"] == "2"
        assert ctl.get_agent_runtime(agentRuntimeId=rid, agentRuntimeVersion="1")[
            "agentRuntimeArtifact"
        ] == _ARTIFACT
        assert ctl.get_agent_runtime(agentRuntimeId=rid, agentRuntimeVersion="2")[
            "agentRuntimeArtifact"
        ] == _CODE_ARTIFACT

        first_page = ctl.list_agent_runtime_versions(
            agentRuntimeId=rid, maxResults=1
        )
        assert first_page["agentRuntimes"][0]["agentRuntimeVersion"] == "2"
        second_page = ctl.list_agent_runtime_versions(
            agentRuntimeId=rid, maxResults=1, nextToken=first_page["nextToken"]
        )
        assert second_page["agentRuntimes"][0]["agentRuntimeVersion"] == "1"
    finally:
        deleted = ctl.delete_agent_runtime(agentRuntimeId=rid)
        assert deleted["status"] == "DELETING"

    with pytest.raises(ClientError) as exc:
        ctl.get_agent_runtime(agentRuntimeId=rid)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_agentcore_runtime_and_endpoint_lists_paginate():
    ctl = _client("bedrock-agentcore-control")
    suffix = _uuid_mod.uuid4().hex[:8]
    runtimes = []
    try:
        for index in range(2):
            runtime = _create(ctl, f"page_{suffix}_{index}")
            runtimes.append(runtime["agentRuntimeId"])

        endpoint_names = [f"ep_{suffix}_{index}" for index in range(2)]
        for name in endpoint_names:
            ctl.create_agent_runtime_endpoint(
                agentRuntimeId=runtimes[0], name=name,
            )

        assert ctl.list_agent_runtimes(maxResults=1).get("nextToken")
        assert ctl.list_agent_runtime_endpoints(
            agentRuntimeId=runtimes[0], maxResults=1,
        ).get("nextToken")

        listed_runtimes = _collect_pages(
            ctl.list_agent_runtimes, "agentRuntimes", maxResults=1,
        )
        listed_runtime_ids = [
            runtime["agentRuntimeId"] for runtime in listed_runtimes
        ]
        assert len(listed_runtime_ids) == len(set(listed_runtime_ids))
        assert set(runtimes).issubset(listed_runtime_ids)

        listed_endpoints = _collect_pages(
            ctl.list_agent_runtime_endpoints,
            "runtimeEndpoints", agentRuntimeId=runtimes[0], maxResults=1,
        )
        listed_endpoint_names = [endpoint["name"] for endpoint in listed_endpoints]
        assert sorted(listed_endpoint_names) == sorted(["DEFAULT", *endpoint_names])
    finally:
        for runtime_id in runtimes:
            ctl.delete_agent_runtime(agentRuntimeId=runtime_id)


@pytest.mark.parametrize("query_params", [
    {"maxResults": ["0"]},
    {"maxResults": ["101"]},
    {"maxResults": ["invalid"]},
    {"nextToken": ["invalid!"]},
    {"nextToken": ["//8"]},
])
def test_agentcore_list_pagination_rejects_invalid_query(query_params):
    status, _, _ = asyncio.run(agentcore.handle_request(
        "POST", "/runtimes", {}, b"", query_params,
    ))
    assert status == 400
def test_agentcore_invocation_uses_endpoint_version(monkeypatch):
    runtime_id = None
    observed_runtimes = []

    def capture(runtime, headers, body):
        observed_runtimes.append(runtime)
        return 200, {"Content-Type": "application/json"}, b"{}"

    monkeypatch.setattr(agentcore, "_invoke_agent_runtime_in_owner", capture)
    monkeypatch.setattr(agentcore, "_resource_policy_allows_invocation", lambda *args: True)

    with agentcore.request_scope("000000000000", "us-east-1"):
        status, _, payload = agentcore._create_agent_runtime(json.dumps({
            "agentRuntimeName": f"version_{_uuid_mod.uuid4().hex[:8]}",
            "agentRuntimeArtifact": _CODE_ARTIFACT,
            "roleArn": _ROLE,
            "networkConfiguration": _NET,
        }).encode())
        assert status == 200
        runtime = json.loads(payload)
        runtime_id = runtime["agentRuntimeId"]
        arn = runtime["agentRuntimeArn"]
        try:
            status, _, _ = agentcore._create_agent_runtime_endpoint(
                runtime_id, json.dumps({"name": "prod", "agentRuntimeVersion": "1"}).encode()
            )
            assert status == 200
            status, _, _ = agentcore._update_agent_runtime(runtime_id, json.dumps({
                "agentRuntimeArtifact": _ARTIFACT,
                "roleArn": _ROLE,
                "networkConfiguration": _NET,
            }).encode())
            assert status == 200

            status, _, v1_payload = asyncio.run(agentcore.handle_request(
                "GET", f"/runtimes/{runtime_id}", {}, b"", {"version": ["1"]}
            ))
            assert status == 200
            assert json.loads(v1_payload)["agentRuntimeArtifact"] == _CODE_ARTIFACT

            status, _, first_payload = asyncio.run(agentcore.handle_request(
                "POST", f"/runtimes/{runtime_id}/versions", {}, b"",
                {"maxResults": ["1"]},
            ))
            first_page = json.loads(first_payload)
            assert status == 200
            assert first_page["agentRuntimes"][0]["agentRuntimeVersion"] == "2"
            status, _, second_payload = asyncio.run(agentcore.handle_request(
                "POST", f"/runtimes/{runtime_id}/versions", {}, b"",
                {"maxResults": ["1"], "nextToken": [first_page["nextToken"]]},
            ))
            second_page = json.loads(second_payload)
            assert status == 200
            assert second_page["agentRuntimes"][0]["agentRuntimeVersion"] == "1"

            agentcore._invoke_agent_runtime(arn, {}, b"{}", {"qualifier": ["prod"]})
            agentcore._invoke_agent_runtime(arn, {}, b"{}", {})
            assert [item["agentRuntimeVersion"] for item in observed_runtimes] == ["1", "2"]
            assert observed_runtimes[0]["agentRuntimeArtifact"] == _CODE_ARTIFACT
            assert observed_runtimes[1]["agentRuntimeArtifact"] == _ARTIFACT

            status, _, _ = agentcore._update_agent_runtime_endpoint(
                runtime_id, "prod", json.dumps({"agentRuntimeVersion": "2"}).encode()
            )
            assert status == 200
            agentcore._invoke_agent_runtime(arn, {}, b"{}", {"qualifier": ["prod"]})
            assert [item["agentRuntimeVersion"] for item in observed_runtimes] == ["1", "2", "2"]
            assert observed_runtimes[-1]["agentRuntimeArtifact"] == _ARTIFACT
        finally:
            agentcore._delete_agent_runtime(runtime_id)


def test_agentcore_version_errors_and_state_restore():
    original_state = agentcore.get_state()
    runtime_id = None
    try:
        with agentcore.request_scope("000000000000", "us-east-1"):
            status, _, payload = agentcore._create_agent_runtime(json.dumps({
                "agentRuntimeName": f"restore_{_uuid_mod.uuid4().hex[:8]}",
                "agentRuntimeArtifact": _CODE_ARTIFACT,
                "roleArn": _ROLE,
                "networkConfiguration": _NET,
            }).encode())
            assert status == 200
            runtime_id = json.loads(payload)["agentRuntimeId"]
            status, _, _ = agentcore._update_agent_runtime(runtime_id, json.dumps({
                "agentRuntimeArtifact": _ARTIFACT,
                "roleArn": _ROLE,
                "networkConfiguration": _NET,
            }).encode())
            assert status == 200

            saved_state = agentcore.get_state()
            agentcore.load_persisted_state(saved_state)
            status, _, versions_payload = agentcore._list_agent_runtime_versions(runtime_id, {})
            assert status == 200
            assert [item["agentRuntimeVersion"] for item in json.loads(versions_payload)[
                "agentRuntimes"
            ]] == ["2", "1"]

            legacy_state = agentcore.get_state()
            legacy_runtime = legacy_state["runtimes"].get_scoped(
                "000000000000", "us-east-1", runtime_id
            )
            legacy_runtime.pop("_versions")
            agentcore.load_persisted_state(legacy_state)
            status, _, versions_payload = agentcore._list_agent_runtime_versions(runtime_id, {})
            assert status == 200
            versions = json.loads(versions_payload)["agentRuntimes"]
            assert [item["agentRuntimeVersion"] for item in versions] == ["2"]

            status, _, _ = agentcore._get_agent_runtime(runtime_id, {"version": ["99"]})
            assert status == 404
            status, _, _ = agentcore._create_agent_runtime_endpoint(
                runtime_id, json.dumps({"name": "missing", "agentRuntimeVersion": "99"}).encode()
            )
            assert status == 400
            _, error = agentcore._paginate_agentcore_results([], {"maxResults": ["101"]})
            assert error[0] == 400
            _, error = agentcore._paginate_agentcore_results([], {"nextToken": ["invalid!"]})
            assert error[0] == 400
    finally:
        if runtime_id is not None:
            with agentcore.request_scope("000000000000", "us-east-1"):
                agentcore._delete_agent_runtime(runtime_id)
        agentcore.load_persisted_state(original_state)


def test_agentcore_endpoint_lifecycle():
    ctl = _client("bedrock-agentcore-control")
    name = f"rt_{_uuid_mod.uuid4().hex[:8]}"
    rid = _create(ctl, name)["agentRuntimeId"]
    try:
        ep = ctl.create_agent_runtime_endpoint(
            agentRuntimeId=rid, name="prod", agentRuntimeVersion="1"
        )
        assert ep["endpointName"] == "prod"
        assert ep["status"] == "CREATING"
        assert ep["agentRuntimeEndpointArn"] == (
            f"arn:aws:bedrock-agentcore:us-east-1:000000000000:runtime/{rid}/runtime-endpoint/prod")

        got = ctl.get_agent_runtime_endpoint(agentRuntimeId=rid, endpointName="prod")
        assert got["status"] == "READY"
        assert got["name"] == "prod"
        assert got["liveVersion"] == got["targetVersion"] == "1"

        names = [e["name"] for e in
                 ctl.list_agent_runtime_endpoints(agentRuntimeId=rid)["runtimeEndpoints"]]
        assert sorted(names) == ["DEFAULT", "prod"]

        ctl.update_agent_runtime(
            agentRuntimeId=rid, agentRuntimeArtifact=_CODE_ARTIFACT,
            roleArn=_ROLE, networkConfiguration=_NET,
        )
        got = ctl.get_agent_runtime_endpoint(agentRuntimeId=rid, endpointName="prod")
        assert got["liveVersion"] == got["targetVersion"] == "1"

        upd = ctl.update_agent_runtime_endpoint(
            agentRuntimeId=rid, endpointName="prod",
            agentRuntimeVersion="2", description="live",
        )
        assert upd["status"] == "UPDATING"
        assert (upd["liveVersion"], upd["targetVersion"]) == ("2", "2")

        assert ctl.delete_agent_runtime_endpoint(
            agentRuntimeId=rid, endpointName="prod")["status"] == "DELETING"
        with pytest.raises(ClientError):
            ctl.get_agent_runtime_endpoint(agentRuntimeId=rid, endpointName="prod")
    finally:
        ctl.delete_agent_runtime(agentRuntimeId=rid)


def test_agentcore_invoke_returns_deterministic_echo():
    ctl = _client("bedrock-agentcore-control")
    rt = _client("bedrock-agentcore")
    # A code artifact never starts a container, so this echoes with or without Docker.
    rid_resp = _create(ctl, f"rt_{_uuid_mod.uuid4().hex[:8]}", _CODE_ARTIFACT)
    arn = rid_resp["agentRuntimeArn"]
    try:
        resp = rt.invoke_agent_runtime(
            agentRuntimeArn=arn, payload=json.dumps({"prompt": "hello"}).encode())
        assert resp["contentType"] == "application/json"
        body = json.loads(resp["response"].read())
        assert body["agentRuntimeArn"] == arn
        assert body["input"] == {"prompt": "hello"}

        with pytest.raises(ClientError) as exc:
            rt.invoke_agent_runtime(
                agentRuntimeArn="arn:aws:bedrock-agentcore:us-east-1:000000000000:"
                                "agent/00000000-0000-0000-0000-000000000000:1",
                payload=b"{}")
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        ctl.delete_agent_runtime(agentRuntimeId=rid_resp["agentRuntimeId"])


@pytest.mark.skipif(
    not _AUTH_ENABLED,
    reason="resource-policy authorization requires a MiniStack server with AUTH=true",
)
def test_agentcore_resource_policy_cross_account_requires_runtime_and_endpoint():
    owner = "111111111111"
    caller = "222222222222"
    ctl = _client("bedrock-agentcore-control", access_key=owner)
    caller_iam = _client("iam", access_key=caller)
    caller_sts = _client("sts", access_key=caller)
    created = _create(ctl, f"policy_{_uuid_mod.uuid4().hex[:8]}", _CODE_ARTIFACT)
    runtime_arn = created["agentRuntimeArn"]
    runtime_id = created["agentRuntimeId"]
    role_name = f"worker_{_uuid_mod.uuid4().hex[:8]}"
    role_arn = f"arn:aws:iam::{caller}:role/{role_name}"
    worker_rt = None
    try:
        endpoint = ctl.create_agent_runtime_endpoint(
            agentRuntimeId=runtime_id, name="prod"
        )
        endpoint_arn = endpoint["agentRuntimeEndpointArn"]

        caller_iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": f"arn:aws:iam::{caller}:root"},
                    "Action": "sts:AssumeRole",
                }],
            }),
        )

        def identity_policy(resources):
            return json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": "bedrock-agentcore:InvokeAgentRuntime",
                    "Resource": resources,
                }],
            })

        caller_iam.put_role_policy(
            RoleName=role_name,
            PolicyName="invoke-runtime",
            PolicyDocument=identity_policy([runtime_arn, endpoint_arn]),
        )
        credentials = caller_sts.assume_role(
            RoleArn=role_arn, RoleSessionName="investigator"
        )["Credentials"]
        worker_rt = boto3.client(
            "bedrock-agentcore",
            endpoint_url=ENDPOINT,
            aws_access_key_id=credentials["AccessKeyId"],
            aws_secret_access_key=credentials["SecretAccessKey"],
            aws_session_token=credentials["SessionToken"],
            region_name="us-east-1",
            config=Config(region_name="us-east-1", retries={"mode": "standard"}),
        )

        def policy(resource):
            return json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": role_arn},
                    "Action": "bedrock-agentcore:InvokeAgentRuntime",
                    "Resource": resource,
                }],
            })

        assert ctl.put_resource_policy(
            resourceArn=runtime_arn, policy=policy(runtime_arn)
        )["policy"] == policy(runtime_arn)
        ctl.put_resource_policy(
            resourceArn=endpoint_arn, policy=policy(endpoint_arn)
        )

        response = worker_rt.invoke_agent_runtime(
            agentRuntimeArn=runtime_arn,
            qualifier="prod",
            payload=b"{}",
        )
        assert json.loads(response["response"].read())["agentRuntimeArn"] == runtime_arn

        ctl.delete_resource_policy(resourceArn=endpoint_arn)
        with pytest.raises(ClientError) as exc:
            worker_rt.invoke_agent_runtime(
                agentRuntimeArn=runtime_arn, qualifier="prod", payload=b"{}"
            )
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"

        ctl.put_resource_policy(
            resourceArn=endpoint_arn, policy=policy(endpoint_arn)
        )
        caller_iam.put_role_policy(
            RoleName=role_name,
            PolicyName="invoke-runtime",
            PolicyDocument=identity_policy([runtime_arn]),
        )
        with pytest.raises(ClientError) as exc:
            worker_rt.invoke_agent_runtime(
                agentRuntimeArn=runtime_arn, qualifier="prod", payload=b"{}"
            )
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
        caller_iam.put_role_policy(
            RoleName=role_name,
            PolicyName="invoke-runtime",
            PolicyDocument=identity_policy([runtime_arn, endpoint_arn]),
        )
        assert ctl.get_resource_policy(resourceArn=runtime_arn)["policy"]
        ctl.delete_resource_policy(resourceArn=runtime_arn)
        with pytest.raises(ClientError) as exc:
            worker_rt.invoke_agent_runtime(
                agentRuntimeArn=runtime_arn, qualifier="prod", payload=b"{}"
            )
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
    finally:
        for resource_arn in (
            locals().get("endpoint_arn"),
            locals().get("runtime_arn"),
        ):
            if resource_arn:
                try:
                    ctl.delete_resource_policy(resourceArn=resource_arn)
                except ClientError:
                    pass
        try:
            caller_iam.delete_role_policy(
                RoleName=role_name, PolicyName="invoke-runtime"
            )
            caller_iam.delete_role(RoleName=role_name)
        except ClientError:
            pass
        ctl.delete_agent_runtime(agentRuntimeId=runtime_id)


@pytest.mark.skipif(
    not _AUTH_ENABLED,
    reason="resource-policy authorization requires a MiniStack server with AUTH=true",
)
def test_agentcore_resource_policy_rejects_wildcard_resource():
    ctl = _client("bedrock-agentcore-control")
    created = _create(ctl, f"invalid_policy_{_uuid_mod.uuid4().hex[:8]}", _CODE_ARTIFACT)
    runtime_arn = created["agentRuntimeArn"]
    try:
        policy = json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": "*",
                "Action": "bedrock-agentcore:InvokeAgentRuntime",
                "Resource": "*",
            }],
        })
        with pytest.raises(ClientError) as exc:
            ctl.put_resource_policy(resourceArn=runtime_arn, policy=policy)
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    finally:
        ctl.delete_agent_runtime(agentRuntimeId=created["agentRuntimeId"])


@pytest.mark.skipif(
    not _AUTH_ENABLED,
    reason="resource-policy authorization requires a MiniStack server with AUTH=true",
)
def test_agentcore_resource_policy_explicit_deny_overrides_identity_allow():
    ctl = _client("bedrock-agentcore-control")
    rt = _client("bedrock-agentcore")
    created = _create(ctl, f"deny_policy_{_uuid_mod.uuid4().hex[:8]}", _CODE_ARTIFACT)
    runtime_arn = created["agentRuntimeArn"]
    policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Deny",
            "Principal": "*",
            "Action": "bedrock-agentcore:InvokeAgentRuntime",
            "Resource": runtime_arn,
        }],
    })
    try:
        ctl.put_resource_policy(resourceArn=runtime_arn, policy=policy)
        with pytest.raises(ClientError) as exc:
            rt.invoke_agent_runtime(agentRuntimeArn=runtime_arn, payload=b"{}")
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
    finally:
        ctl.delete_resource_policy(resourceArn=runtime_arn)
        ctl.delete_agent_runtime(agentRuntimeId=created["agentRuntimeId"])


def test_agentcore_runtimes_are_region_scoped():
    east = _client("bedrock-agentcore-control", "us-east-1")
    west = _client("bedrock-agentcore-control", "us-west-2")
    name = f"shared_{_uuid_mod.uuid4().hex[:8]}"
    e = _create(east, name)
    w = _create(west, name)
    try:
        east_ids = {r["agentRuntimeId"] for r in east.list_agent_runtimes()["agentRuntimes"]}
        west_ids = {r["agentRuntimeId"] for r in west.list_agent_runtimes()["agentRuntimes"]}
        assert e["agentRuntimeId"] in east_ids and e["agentRuntimeId"] not in west_ids
        assert w["agentRuntimeId"] in west_ids and w["agentRuntimeId"] not in east_ids
        assert ":us-east-1:" in e["agentRuntimeArn"]
        assert ":us-west-2:" in w["agentRuntimeArn"]
        with pytest.raises(ClientError):
            west.get_agent_runtime(agentRuntimeId=e["agentRuntimeId"])
    finally:
        east.delete_agent_runtime(agentRuntimeId=e["agentRuntimeId"])
        west.delete_agent_runtime(agentRuntimeId=w["agentRuntimeId"])


def test_agentcore_create_validation():
    ctl = _client("bedrock-agentcore-control")
    with pytest.raises(ClientError) as exc:
        ctl.create_agent_runtime(
            agentRuntimeName="bad name!", agentRuntimeArtifact=_ARTIFACT,
            roleArn=_ROLE, networkConfiguration=_NET)
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def _raw(method, path, body=None):
    """The wire bytes, not boto3's parse: botocore accepts a number for an
    iso8601 timestamp, so only the raw JSON shows what the SDKs actually get."""
    request = urllib.request.Request(
        f"{ENDPOINT}{path}", method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={
            "Content-Type": "application/json",
            "Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/"
                             "us-east-1/bedrock-agentcore/aws4_request",
        },
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read() or b"{}")


def test_agentcore_timestamps_are_iso8601_strings_on_the_wire():
    """DateTimestamp carries timestampFormat iso8601, so every timestamp this
    service answers is an RFC 3339 string. A JSON number fails the Go SDK's
    deserializer outright, so Terraform cannot record the resource."""
    ctl = _client("bedrock-agentcore-control")
    name = f"rt_{_uuid_mod.uuid4().hex[:8]}"
    created = _raw("PUT", "/runtimes", {
        "agentRuntimeName": name, "roleArn": _ROLE,
        "networkConfiguration": _NET, "agentRuntimeArtifact": _ARTIFACT,
    })
    rid = created["agentRuntimeId"]
    try:
        def check(payload, *fields, where=""):
            for field in fields:
                value = payload[field]
                assert isinstance(value, str), f"{where}{field} is {type(value).__name__}"
                # botocore parses what it is handed; a float would also parse,
                # so the type assertion above is the one that matters.
                assert parse_timestamp(value).tzinfo is not None, f"{where}{field}"

        check(created, "createdAt", where="CreateAgentRuntime.")
        check(_raw("GET", f"/runtimes/{rid}"), "createdAt", "lastUpdatedAt",
              where="GetAgentRuntime.")
        listed = _raw("POST", "/runtimes?maxResults=10", {})["agentRuntimes"]
        check(next(r for r in listed if r["agentRuntimeId"] == rid),
              "lastUpdatedAt", where="ListAgentRuntimes.")
        updated = _raw("PUT", f"/runtimes/{rid}", {
            "roleArn": _ROLE, "networkConfiguration": _NET,
            "agentRuntimeArtifact": _ARTIFACT,
        })
        check(updated, "createdAt", "lastUpdatedAt", where="UpdateAgentRuntime.")

        endpoint = _raw("PUT", f"/runtimes/{rid}/runtime-endpoints", {"name": "ep1"})
        check(endpoint, "createdAt", where="CreateAgentRuntimeEndpoint.")
        check(_raw("GET", f"/runtimes/{rid}/runtime-endpoints/ep1"),
              "createdAt", "lastUpdatedAt", where="GetAgentRuntimeEndpoint.")
        eps = _raw("POST", f"/runtimes/{rid}/runtime-endpoints?maxResults=10", {})
        check(eps["runtimeEndpoints"][0], "createdAt", "lastUpdatedAt",
              where="ListAgentRuntimeEndpoints.")
    finally:
        ctl.delete_agent_runtime(agentRuntimeId=rid)


# --- InvokeAgentRuntime against the runtime container (in-process) ---

def _runtime(name="container_test", image="example.local/worker:1"):
    status, _, body = agentcore._create_agent_runtime(json.dumps({
        "agentRuntimeName": name,
        "agentRuntimeArtifact": {"containerConfiguration": {"containerUri": image}},
        "roleArn": "arn:aws:iam::000000000000:role/agentcore",
        "networkConfiguration": {"networkMode": "PUBLIC"},
        "environmentVariables": {"WORKER_MODE": "test"},
    }).encode())
    assert status == 200
    return json.loads(body)


def _invoke(arn, headers=None, body=b"{}"):
    return asyncio.run(agentcore.handle_request(
        "POST", f"/runtimes/{arn}/invocations",
        headers or {"content-type": "application/json"}, body, {},
    ))


def _fake_docker(monkeypatch, port, *, fail=False, network=None,
                 fail_on_start=False, fail_after_create=False, missing_image=False):
    started = []
    removed = []
    created = []
    pulled = []

    class ImageNotFound(Exception):
        pass

    class Container:
        status = "running"
        attrs = {"NetworkSettings": {
            "Ports": {"8080/tcp": [{"HostPort": str(port)}]},
            "Networks": {network: {"IPAddress": "127.0.0.1"}} if network else {},
        }}

        def reload(self):
            pass

        def start(self):
            if fail_on_start:
                raise TimeoutError("Docker start timed out")

        def remove(self, force=False):
            removed.append(force)

    class Containers:
        def get(self, _name):
            if not network:
                raise RuntimeError("MiniStack is not in Docker")
            return Container()

        def create(self, image, **kwargs):
            if fail:
                raise RuntimeError("image unavailable")
            if missing_image and not pulled:
                raise ImageNotFound(image)
            started.append((image, kwargs))
            container = Container()
            created.append(container)
            if fail_after_create:
                raise TimeoutError("Docker create timed out after allocation")
            return container

        def list(self, **_kwargs):
            return created

    fake_docker = types.SimpleNamespace(
        errors=types.SimpleNamespace(ImageNotFound=ImageNotFound),
        from_env=lambda **_kwargs: types.SimpleNamespace(
            containers=Containers(),
            images=types.SimpleNamespace(pull=lambda image: pulled.append(image)),
            ping=lambda: True,
        ),
    )
    monkeypatch.setitem(sys.modules, "docker", fake_docker)
    from ministack.services import bedrock_agentcore
    monkeypatch.setattr(bedrock_agentcore, "_docker", None)
    return started, removed


def _worker(response_status=200):
    requests = []

    class Worker(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if self.path == "/ping" else 404)
            self.end_headers()

        def do_POST(self):
            requests.append((self.path, dict(self.headers),
                             self.rfile.read(int(self.headers["Content-Length"]))))
            payload = b'{"evidence":[{"id":"deployment-1"}]}'
            self.send_response(response_status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Worker)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, requests


async def _discard(_message):
    pass


def test_container_image_invoked_and_removed(monkeypatch):
    server, thread, requests = _worker()
    started, removed = _fake_docker(monkeypatch, server.server_port)
    runtime = _runtime()
    try:
        headers = {"content-type": "application/json", "authorization": "secret",
                   "x-amzn-bedrock-agentcore-runtime-session-id": "session-1"}
        status, response_headers, body = _invoke(runtime["agentRuntimeArn"], headers,
                                                 b'{"prompt":"why?"}')
        assert status == 200
        assert isinstance(body, StreamingResponse)
        messages = []

        async def send(message):
            messages.append(message)

        asyncio.run(body.runner(send, None))
        assert json.loads(b"".join(m["body"] for m in messages)) == {
            "evidence": [{"id": "deployment-1"}]}
        assert response_headers["x-amzn-bedrock-agentcore-runtime-session-id"] == "session-1"
        assert started[0][0] == "example.local/worker:1"
        assert started[0][1]["ports"] == {"8080/tcp": ("127.0.0.1", None)}
        assert started[0][1]["environment"] == {"WORKER_MODE": "test"}
        from ministack.core.container_reaper import INSTANCE_LABEL
        assert started[0][1]["labels"]["ministack"] == "agentcore"
        assert INSTANCE_LABEL in started[0][1]["labels"]
        path, forwarded, payload = requests[0]
        assert path == "/invocations" and payload == b'{"prompt":"why?"}'
        assert "authorization" not in {key.lower() for key in forwarded}
        _, _, second_body = _invoke(runtime["agentRuntimeArn"])
        asyncio.run(second_body.runner(_discard, None))
        assert len(started) == 1
        version_two = dict(agentcore._runtimes[runtime["agentRuntimeId"]])
        version_two["agentRuntimeVersion"] = "2"
        agentcore._container_invocations_url(version_two)
        assert len(started) == 2
        assert [item[1]["labels"]["ministack.agentcore.runtime-version"]
                for item in started] == ["1", "2"]
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])
        server.shutdown()
        server.server_close()
        thread.join()
    assert removed == [True, True]


def test_container_joins_ministack_network(monkeypatch):
    started, _ = _fake_docker(monkeypatch, 8080, network="ministack-net")
    class Healthy:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

    monkeypatch.setattr(agentcore, "_local_open", lambda *_args, **_kwargs: Healthy())
    runtime = _runtime("network_test")
    try:
        url = agentcore._container_invocations_url(agentcore._runtimes[runtime["agentRuntimeId"]])
        assert url == "http://127.0.0.1:8080/invocations"
        assert started[0][1]["network"] == "ministack-net"
        assert "ports" not in started[0][1]
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])


def test_worker_error_is_runtime_client_error(monkeypatch):
    server, thread, _ = _worker(400)
    _fake_docker(monkeypatch, server.server_port)
    runtime = _runtime("worker_error")
    try:
        status, headers, body = _invoke(runtime["agentRuntimeArn"])
        assert status == 424
        assert headers["x-amzn-errortype"] == "RuntimeClientError"
        assert json.loads(body)["__type"] == "RuntimeClientError"
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])
        server.shutdown()
        server.server_close()
        thread.join()


def test_container_start_failure_is_not_echo(monkeypatch):
    _fake_docker(monkeypatch, 1, fail=True)
    runtime = _runtime("image_failure")
    try:
        status, headers, body = _invoke(runtime["agentRuntimeArn"])
        assert status == 424
        assert headers["x-amzn-errortype"] == "RuntimeClientError"
        assert b"image unavailable" in body
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])


def test_container_is_removed_if_start_times_out(monkeypatch):
    _, removed = _fake_docker(monkeypatch, 1, fail_on_start=True)
    runtime = _runtime("start_timeout")
    try:
        status, _, _ = _invoke(runtime["agentRuntimeArn"])
        assert status == 424
        assert removed == [True]
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])


def test_missing_image_is_pulled_then_started(monkeypatch):
    server, thread, _ = _worker()
    started, _ = _fake_docker(monkeypatch, server.server_port, missing_image=True)
    runtime = _runtime("pull_image")
    try:
        status, _, response = _invoke(runtime["agentRuntimeArn"])
        assert status == 200
        asyncio.run(response.runner(_discard, None))
        assert [image for image, _ in started] == ["example.local/worker:1"]
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])
        server.shutdown()
        server.server_close()
        thread.join()


def test_orphan_is_removed_if_create_times_out(monkeypatch):
    _, removed = _fake_docker(monkeypatch, 1, fail_after_create=True)
    runtime = _runtime("create_timeout")
    try:
        status, _, _ = _invoke(runtime["agentRuntimeArn"])
        assert status == 424
        assert removed == [True]
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])


def test_connection_reset_maps_to_runtime_client_error(monkeypatch):
    server, thread, _ = _worker()
    _fake_docker(monkeypatch, server.server_port)
    runtime = _runtime("connection_reset")
    try:
        agentcore._container_invocations_url(agentcore._runtimes[runtime["agentRuntimeId"]])
        monkeypatch.setattr(agentcore, "_local_open", lambda *_args, **_kwargs:
                            (_ for _ in ()).throw(ConnectionResetError("peer reset")))
        status, headers, _ = _invoke(runtime["agentRuntimeArn"])
        assert status == 424
        assert headers["x-amzn-errortype"] == "RuntimeClientError"
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])
        server.shutdown()
        server.server_close()
        thread.join()


def test_stream_failure_leaves_response_truncated(monkeypatch):
    class BrokenResponse:
        status = 200
        headers = {"Content-Type": "text/event-stream"}
        closed = False
        reads = 0

        def read1(self, _size):
            self.reads += 1
            if self.reads == 1:
                return b"first\n"
            raise ConnectionResetError("stream interrupted")

        def close(self):
            self.closed = True

    response = BrokenResponse()
    monkeypatch.setattr(agentcore, "_local_open", lambda *_args, **_kwargs: response)
    status, _, stream = agentcore._invoke_container(
        "http://127.0.0.1:8080/invocations", b"{}", {}, "application/json", "session-1")
    assert status == 200
    frames = []

    async def send(frame):
        frames.append(frame)

    asyncio.run(stream.runner(send, None))
    assert frames == [{"type": "http.response.body", "body": b"first\n", "more_body": True}]
    assert response.closed


def test_update_restarts_image(monkeypatch):
    server, thread, _ = _worker()
    started, removed = _fake_docker(monkeypatch, server.server_port)
    runtime = _runtime("update_image")
    try:
        status, _, response = _invoke(runtime["agentRuntimeArn"])
        assert status == 200
        asyncio.run(response.runner(_discard, None))
        agentcore._update_agent_runtime(runtime["agentRuntimeId"], json.dumps({
            "agentRuntimeArtifact": {"containerConfiguration": {"containerUri": "example.local/worker:2"}},
            "roleArn": "arn:aws:iam::000000000000:role/agentcore",
            "networkConfiguration": {"networkMode": "PUBLIC"},
        }).encode())
        assert removed == [True]
        current = agentcore._runtimes[runtime["agentRuntimeId"]]
        status, _, response = _invoke(current["agentRuntimeArn"])
        assert status == 200
        assert [image for image, _ in started] == ["example.local/worker:1", "example.local/worker:2"]
        asyncio.run(response.runner(_discard, None))
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])
        server.shutdown()
        server.server_close()
        thread.join()


def test_without_docker_the_invocation_echoes(monkeypatch):
    monkeypatch.setitem(sys.modules, "docker", None)
    monkeypatch.setattr(agentcore, "_docker", None)
    runtime = _runtime(name="no_docker_echo")
    try:
        status, _, body = _invoke(runtime["agentRuntimeArn"], body=b'{"prompt":"hi"}')
        assert status == 200
        assert json.loads(body)["input"] == {"prompt": "hi"}
    finally:
        agentcore._delete_agent_runtime(runtime["agentRuntimeId"])


def test_agentcore_resource_policy_survives_update_and_default_endpoint_takes_one():
    ctl = _client("bedrock-agentcore-control")
    created = _create(ctl, f"rt_{_uuid_mod.uuid4().hex[:8]}")
    rid, arn = created["agentRuntimeId"], created["agentRuntimeArn"]
    default_arn = f"{arn}/runtime-endpoint/DEFAULT"

    def policy(resource):
        return json.dumps({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::111111111111:root"},
            "Action": "bedrock-agentcore:InvokeAgentRuntime", "Resource": resource}]})

    try:
        ctl.put_resource_policy(resourceArn=arn, policy=policy(arn))
        ctl.put_resource_policy(resourceArn=default_arn, policy=policy(default_arn))
        ctl.update_agent_runtime(agentRuntimeId=rid, agentRuntimeArtifact=_ARTIFACT,
                                 roleArn=_ROLE, networkConfiguration=_NET)
        assert ctl.get_resource_policy(resourceArn=arn)["policy"] == policy(arn)
        assert ctl.get_resource_policy(resourceArn=default_arn)["policy"] == policy(default_arn)
    finally:
        ctl.delete_agent_runtime(agentRuntimeId=rid)


def test_agentcore_state_with_legacy_arns_moves_to_aws_arns():
    from ministack.core.responses import AccountRegionScopedDict
    from ministack.services import bedrock_agentcore as svc

    runtimes, endpoints = AccountRegionScopedDict(), AccountRegionScopedDict()
    runtimes.set_scoped("000000000000", "us-east-1", "old-AbCdEfGhIj", {
        "agentRuntimeId": "old-AbCdEfGhIj", "agentRuntimeVersion": "3",
        "agentRuntimeArn": "arn:aws:bedrock-agentcore:us-east-1:000000000000:agent/1234:3",
        "_uuid": "1234",
    })
    endpoints.set_scoped("000000000000", "us-east-1", "old-AbCdEfGhIj", {"prod": {
        "name": "prod", "agentRuntimeArn": "x",
        "agentRuntimeEndpointArn": "arn:aws:bedrock-agentcore:us-east-1:000000000000:agentEndpoint/5678",
    }})
    saved = svc.get_state()
    try:
        svc.load_persisted_state({"runtimes": runtimes, "endpoints": endpoints})
        runtime_arn = "arn:aws:bedrock-agentcore:us-east-1:000000000000:runtime/old-AbCdEfGhIj"
        record = svc._runtimes.get_scoped("000000000000", "us-east-1", "old-AbCdEfGhIj")
        assert record["agentRuntimeArn"] == runtime_arn and "_uuid" not in record
        eps = svc._endpoints.get_scoped("000000000000", "us-east-1", "old-AbCdEfGhIj")
        assert eps["prod"]["agentRuntimeEndpointArn"] == f"{runtime_arn}/runtime-endpoint/prod"
        assert eps["DEFAULT"]["agentRuntimeEndpointArn"] == f"{runtime_arn}/runtime-endpoint/DEFAULT"
        assert eps["DEFAULT"]["liveVersion"] == "3"
    finally:
        svc.load_persisted_state(saved)


def test_agentcore_memory_lifecycle_and_pagination():
    control = _client("bedrock-agentcore-control")
    name = f"memory_{_uuid_mod.uuid4().hex[:8]}"
    created = control.create_memory(name=name, eventExpiryDuration=30, tags={"team": "a"})
    memory_id = created["memory"]["id"]
    assert created["memory"]["status"] == "CREATING"
    assert isinstance(created["memory"]["createdAt"], datetime.datetime)
    second_memory_id = None

    try:
        memory = control.get_memory(memoryId=memory_id)["memory"]
        assert memory["name"] == name
        assert memory["eventExpiryDuration"] == 30

        second = control.create_memory(
            name=f"memory_{_uuid_mod.uuid4().hex[:8]}", eventExpiryDuration=14
        )
        second_memory_id = second["memory"]["id"]
        assert control.list_memories(maxResults=1)["nextToken"]

        updated = control.update_memory(
            memoryId=memory_id,
            description="Explicit long-term records",
            eventExpiryDuration=60,
            addIndexedKeys=[{"key": "source", "type": "STRING"}],
            namespaceKeys=[{"key": "tenant"}],
        )["memory"]
        assert updated["status"] == "UPDATING"
        memory = control.get_memory(memoryId=memory_id)["memory"]
        assert memory["description"] == "Explicit long-term records"
        assert memory["eventExpiryDuration"] == 60
        assert memory["indexedKeys"] == [{"key": "source", "type": "STRING"}]
        assert memory["namespaceKeys"] == [{"key": "tenant"}]

        with pytest.raises(ClientError) as exc:
            control.update_memory(
                memoryId=memory_id,
                eventExpiryDuration=90,
                memoryStrategies={
                    "deleteMemoryStrategies": [{"memoryStrategyId": "missing_strategy-abcdefghij"}]
                },
            )
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        assert control.get_memory(memoryId=memory_id)["memory"][
            "eventExpiryDuration"
        ] == 60
        with pytest.raises(ClientError) as exc:
            control.get_memory(memoryId=created["memory"]["arn"])
        assert exc.value.response["Error"]["Code"] == "ValidationException"
    finally:
        control.delete_memory(memoryId=memory_id)
        if second_memory_id:
            control.delete_memory(memoryId=second_memory_id)


def test_agentcore_memory_strategies_are_recorded():
    control = _client("bedrock-agentcore-control")
    memory = control.create_memory(
        name=f"memory_{_uuid_mod.uuid4().hex[:8]}",
        eventExpiryDuration=7,
        memoryStrategies=[{"semanticMemoryStrategy": {
            "name": "facts", "namespaces": ["/facts/{actorId}"],
        }}],
    )["memory"]
    try:
        [strategy] = memory["strategies"]
        assert strategy["type"] == "SEMANTIC"
        assert strategy["name"] == "facts"
        assert strategy["namespaces"] == ["/facts/{actorId}"]
        assert strategy["status"] == "ACTIVE"
        assert re.fullmatch(r"facts-[a-zA-Z0-9]{10}", strategy["strategyId"])

        updated = control.update_memory(memoryId=memory["id"], memoryStrategies={
            "modifyMemoryStrategies": [{
                "memoryStrategyId": strategy["strategyId"], "description": "changed",
            }],
            "addMemoryStrategies": [{"summaryMemoryStrategy": {"name": "summary"}}],
        })["memory"]
        assert [(s["type"], s.get("description")) for s in updated["strategies"]] == [
            ("SEMANTIC", "changed"), ("SUMMARIZATION", None)]

        control.update_memory(memoryId=memory["id"], memoryStrategies={
            "deleteMemoryStrategies": [{"memoryStrategyId": strategy["strategyId"]}],
        })
        remaining = control.get_memory(memoryId=memory["id"])["memory"]["strategies"]
        assert [s["type"] for s in remaining] == ["SUMMARIZATION"]
    finally:
        control.delete_memory(memoryId=memory["id"])


# --- Memory data plane (bedrock-agentcore) ---

def _memory(control, **overrides):
    args = {"name": f"memory_{_uuid_mod.uuid4().hex[:8]}",
            "eventExpiryDuration": 30}
    args.update(overrides)
    return control.create_memory(**args)["memory"]


_TS = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)


def _convo(role, text):
    return {"conversational": {"role": role, "content": {"text": text}}}


def test_agentcore_memory_events_data_plane():
    control = _client("bedrock-agentcore-control")
    dp = _client("bedrock-agentcore")
    memory = _memory(control)
    memory_id = memory["id"]
    try:
        with pytest.raises(ClientError) as exc:
            dp.create_event(
                memoryId=f"missing-{_uuid_mod.uuid4().hex[:10]}",
                actorId="user-1", eventTimestamp=_TS, payload=[_convo("USER", "hi")])
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        resp = dp.create_event(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            eventTimestamp=_TS, payload=[_convo("USER", "hello")],
            metadata={"source": {"stringValue": "test"}},
        )
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == 201
        event = resp["event"]
        assert re.fullmatch(r"[0-9]+#[a-fA-F0-9]+", event["eventId"])
        assert event["sessionId"] == "s1" and event["actorId"] == "user-1"
        assert event["metadata"] == {"source": {"stringValue": "test"}}

        # A repeated clientToken replays the stored event.
        once = dp.create_event(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            eventTimestamp=_TS, payload=[_convo("USER", "dup")],
            clientToken="tok-1")["event"]
        twice = dp.create_event(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            eventTimestamp=_TS, payload=[_convo("USER", "dup")],
            clientToken="tok-1")["event"]
        assert twice["eventId"] == once["eventId"]

        # No sessionId generates one.
        auto = dp.create_event(
            memoryId=memory_id, actorId="user-2", eventTimestamp=_TS,
            payload=[_convo("USER", "x")])["event"]
        assert auto["sessionId"]

        branched = dp.create_event(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            eventTimestamp=_TS, payload=[_convo("ASSISTANT", "alt reply")],
            branch={"name": "alt", "rootEventId": event["eventId"]})["event"]

        # The memory ARN is accepted where the id is.
        via_arn = dp.create_event(
            memoryId=memory["arn"], actorId="user-1", sessionId="s2",
            eventTimestamp=_TS, payload=[_convo("USER", "arn path")])["event"]
        assert via_arn["memoryId"] == memory_id

        listed = dp.list_events(
            memoryId=memory_id, actorId="user-1", sessionId="s1")["events"]
        ids = [e["eventId"] for e in listed]
        assert ids == [event["eventId"], once["eventId"], branched["eventId"]]

        without = dp.list_events(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            includePayloads=False)["events"]
        assert all("payload" not in e for e in without)

        only_branch = dp.list_events(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            filter={"branch": {"name": "alt"}})["events"]
        assert [e["eventId"] for e in only_branch] == [branched["eventId"]]
        with_parents = dp.list_events(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            filter={"branch": {"name": "alt", "includeParentBranches": True}})["events"]
        assert {e["eventId"] for e in with_parents} == {
            event["eventId"], branched["eventId"]}

        filtered = dp.list_events(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            filter={"eventMetadata": [
                {"left": {"metadataKey": "source"}, "operator": "EQUALS_TO",
                 "right": {"metadataValue": {"stringValue": "test"}}}]})["events"]
        assert [e["eventId"] for e in filtered] == [event["eventId"]]

        got = dp.get_event(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            eventId=event["eventId"])["event"]
        assert got["payload"][0]["conversational"]["role"] == "USER"

        sessions = dp.list_sessions(
            memoryId=memory_id, actorId="user-1")["sessionSummaries"]
        assert [s["sessionId"] for s in sessions] == ["s1", "s2"]
        assert all(isinstance(s["createdAt"], datetime.datetime) for s in sessions)

        actors = {a["actorId"] for a in
                  dp.list_actors(memoryId=memory_id)["actorSummaries"]}
        assert {"user-1", "user-2"} <= actors

        assert dp.delete_event(
            memoryId=memory_id, actorId="user-1", sessionId="s1",
            eventId=branched["eventId"])["eventId"] == branched["eventId"]
        with pytest.raises(ClientError) as exc:
            dp.get_event(
                memoryId=memory_id, actorId="user-1", sessionId="s1",
                eventId=branched["eventId"])
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        control.delete_memory(memoryId=memory_id)


def test_agentcore_memory_records_data_plane():
    control = _client("bedrock-agentcore-control")
    dp = _client("bedrock-agentcore")
    memory = _memory(control, memoryStrategies=[{"semanticMemoryStrategy": {
        "name": "facts", "namespaces": ["/facts"]}}])
    memory_id = memory["id"]
    strategy_id = memory["strategies"][0]["strategyId"]
    try:
        created = dp.batch_create_memory_records(
            memoryId=memory_id,
            records=[
                {"requestIdentifier": "r1", "namespaces": ["/facts/user-1"],
                 "content": {"text": "the user likes dogs"},
                 "timestamp": _TS, "memoryStrategyId": strategy_id,
                 "metadata": {"kind": {"stringValue": "fact"}}},
                {"requestIdentifier": "r2", "namespaces": ["/facts/user-2"],
                 "content": {"text": "the user prefers cats"},
                 "timestamp": _TS, "memoryStrategyId": strategy_id},
                {"requestIdentifier": "bad id!", "namespaces": ["/x"],
                 "content": {"text": "y"}, "timestamp": _TS},
            ])
        assert [r["status"] for r in created["successfulRecords"]] == [
            "SUCCEEDED", "SUCCEEDED"]
        assert [r["status"] for r in created["failedRecords"]] == ["FAILED"]
        ids = {r["requestIdentifier"]: r["memoryRecordId"]
               for r in created["successfulRecords"]}
        assert all(re.fullmatch(r"mem-.{40}", rid) for rid in ids.values())
        assert created["ResponseMetadata"]["HTTPStatusCode"] == 201

        got = dp.get_memory_record(
            memoryId=memory_id, memoryRecordId=ids["r1"])["memoryRecord"]
        assert got["content"]["text"] == "the user likes dogs"
        assert got["namespaces"] == ["/facts/user-1"]
        assert got["metadata"] == {"kind": {"stringValue": "fact"}}

        listed = dp.list_memory_records(memoryId=memory_id)["memoryRecordSummaries"]
        assert len(listed) == 2
        one_ns = dp.list_memory_records(
            memoryId=memory_id, namespace="/facts/user-1")["memoryRecordSummaries"]
        assert [r["memoryRecordId"] for r in one_ns] == [ids["r1"]]
        wild = dp.list_memory_records(
            memoryId=memory_id, namespace="/facts/*")["memoryRecordSummaries"]
        assert len(wild) == 2
        by_meta = dp.list_memory_records(
            memoryId=memory_id,
            metadataFilters=[{"left": {"metadataKey": "kind"},
                              "operator": "EQUALS_TO",
                              "right": {"metadataValue": {"stringValue": "fact"}}}],
        )["memoryRecordSummaries"]
        assert [r["memoryRecordId"] for r in by_meta] == [ids["r1"]]

        hits = dp.retrieve_memory_records(
            memoryId=memory_id, namespace="/facts/*",
            searchCriteria={"searchQuery": "dogs",
                            "memoryStrategyId": strategy_id},
        )["memoryRecordSummaries"]
        assert [r["memoryRecordId"] for r in hits] == [ids["r1"]]
        assert hits[0]["score"] > 0

        updated = dp.batch_update_memory_records(
            memoryId=memory_id,
            records=[{"memoryRecordId": ids["r1"], "timestamp": _TS,
                      "content": {"text": "the user likes dogs and cats"}}])
        assert updated["successfulRecords"][0]["status"] == "SUCCEEDED"
        assert dp.get_memory_record(
            memoryId=memory_id, memoryRecordId=ids["r1"]
        )["memoryRecord"]["content"]["text"] == "the user likes dogs and cats"
        missing = dp.batch_update_memory_records(
            memoryId=memory_id,
            records=[{"memoryRecordId": "mem-" + "0" * 40, "timestamp": _TS}])
        assert missing["failedRecords"][0]["status"] == "FAILED"

        assert dp.delete_memory_record(
            memoryId=memory_id, memoryRecordId=ids["r2"]
        )["memoryRecordId"] == ids["r2"]
        deleted = dp.batch_delete_memory_records(
            memoryId=memory_id, records=[{"memoryRecordId": ids["r1"]}])
        assert deleted["successfulRecords"][0]["status"] == "SUCCEEDED"
        assert dp.list_memory_records(
            memoryId=memory_id)["memoryRecordSummaries"] == []
        with pytest.raises(ClientError) as exc:
            dp.get_memory_record(memoryId=memory_id, memoryRecordId=ids["r1"])
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        control.delete_memory(memoryId=memory_id)


def test_agentcore_memory_extraction_jobs_and_region_scope():
    control = _client("bedrock-agentcore-control")
    dp = _client("bedrock-agentcore")
    memory = _memory(control)
    memory_id = memory["id"]
    try:
        # Only FAILED extractions are listed and restartable; none ever run here.
        with pytest.raises(ClientError) as exc:
            dp.start_memory_extraction_job(
                memoryId=memory_id, extractionJob={"jobId": "job-1"})
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        assert dp.list_memory_extraction_jobs(memoryId=memory_id)["jobs"] == []

        west = _client("bedrock-agentcore", "us-west-2")
        with pytest.raises(ClientError) as exc:
            west.list_actors(memoryId=memory_id)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        control.delete_memory(memoryId=memory_id)


def test_agentcore_memory_delete_purges_data_plane_state():
    control = _client("bedrock-agentcore-control")
    dp = _client("bedrock-agentcore")
    memory = _memory(control)
    memory_id = memory["id"]
    dp.create_event(
        memoryId=memory_id, actorId="user-1", sessionId="s1",
        eventTimestamp=_TS, payload=[_convo("USER", "bye")])
    control.delete_memory(memoryId=memory_id)
    with pytest.raises(ClientError) as exc:
        dp.list_events(memoryId=memory_id, actorId="user-1", sessionId="s1")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


@pytest.mark.skipif(
    not _AUTH_ENABLED,
    reason="cross-account authorization requires a MiniStack server with AUTH=true",
)
def test_agentcore_memory_arn_from_another_account_is_denied():
    """Memory takes no resource policy, so another account's ARN is refused."""
    control = _client("bedrock-agentcore-control", access_key="111111111111")
    memory = _memory(control)
    try:
        other = _client("bedrock-agentcore", access_key="222222222222")
        with pytest.raises(ClientError) as exc:
            other.list_actors(memoryId=memory["arn"])
        assert exc.value.response["Error"]["Code"] == "AccessDeniedException"
        owner = _client("bedrock-agentcore", access_key="111111111111")
        assert owner.list_actors(memoryId=memory["arn"])["actorSummaries"] == []
    finally:
        control.delete_memory(memoryId=memory["id"])


# ---------------------------------------------------------------------------
# CloudFormation: AWS::BedrockAgentCore::Runtime
# ---------------------------------------------------------------------------

def _cfn_stack(cfn, name, resources, outputs=None, action="create"):
    body = json.dumps({
        "AWSTemplateFormatVersion": "2010-09-09",
        "Resources": resources,
        "Outputs": {k: {"Value": v} for k, v in (outputs or {}).items()},
    })
    getattr(cfn, f"{action}_stack")(StackName=name, TemplateBody=body)
    waiter = "stack_create_complete" if action == "create" else "stack_update_complete"
    try:
        cfn.get_waiter(waiter).wait(StackName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 30})
    except Exception:
        pass
    stack = cfn.describe_stacks(StackName=name)["Stacks"][0]
    return stack, {o["OutputKey"]: o["OutputValue"] for o in stack.get("Outputs", [])}


def _cfn_delete(cfn, name):
    cfn.delete_stack(StackName=name)
    try:
        cfn.get_waiter("stack_delete_complete").wait(
            StackName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 30})
    except Exception:
        pass


def _runtime_resource(**props):
    base = {
        "AgentRuntimeName": props.pop("name"),
        "AgentRuntimeArtifact": {"ContainerConfiguration": {
            "ContainerUri": "000000000000.dkr.ecr.us-east-1.amazonaws.com/agent:v1"}},
        "RoleArn": _ROLE,
        "NetworkConfiguration": {"NetworkMode": "PUBLIC"},
    }
    base.update(props)
    return {"Type": "AWS::BedrockAgentCore::Runtime", "Properties": base}


_RUNTIME_OUTPUTS = {
    "Ref": {"Ref": "Rt"},
    "Arn": {"Fn::GetAtt": ["Rt", "AgentRuntimeArn"]},
    "Id": {"Fn::GetAtt": ["Rt", "AgentRuntimeId"]},
    "Version": {"Fn::GetAtt": ["Rt", "AgentRuntimeVersion"]},
    "Status": {"Fn::GetAtt": ["Rt", "Status"]},
    "CreatedAt": {"Fn::GetAtt": ["Rt", "CreatedAt"]},
    "LastUpdatedAt": {"Fn::GetAtt": ["Rt", "LastUpdatedAt"]},
}


def test_cfn_agentcore_runtime_create_update_delete():
    cfn = _client("cloudformation")
    ctl = _client("bedrock-agentcore-control")
    stack_name = f"cfn-rt-{_uuid_mod.uuid4().hex[:8]}"
    rt_name = f"rt_{_uuid_mod.uuid4().hex[:8]}"
    full = dict(
        name=rt_name,
        Description="first",
        ProtocolConfiguration="MCP",
        EnvironmentVariables={"LOG_level": "debug"},
        LifecycleConfiguration={"IdleRuntimeSessionTimeout": 900, "MaxLifetime": 3600},
        RequestHeaderConfiguration={"RequestHeaderAllowlist": ["X-Amzn-Bedrock-AgentCore-Runtime-Custom-A"]},
        AuthorizerConfiguration={"CustomJWTAuthorizer": {
            "DiscoveryUrl": "https://idp.example.com/.well-known/openid-configuration",
            "AllowedAudience": ["aud"], "AllowedClients": ["client"]}},
        Tags={"env": "test"},
    )
    stack, out = _cfn_stack(cfn, stack_name, {"Rt": _runtime_resource(**full)}, _RUNTIME_OUTPUTS)
    try:
        assert stack["StackStatus"] == "CREATE_COMPLETE", stack.get("StackStatusReason")
        rid = out["Id"]
        assert re.fullmatch(rf"{rt_name}-[a-zA-Z0-9]{{10}}", rid)
        # Ref is the runtime id (measured on AWS); AgentRuntimeArn is the ARN.
        assert out["Ref"] == rid
        assert out["Arn"] == f"arn:aws:bedrock-agentcore:us-east-1:000000000000:runtime/{rid}"
        assert out["Version"] == "1"
        assert out["Status"] == "READY"
        assert out["CreatedAt"] and out["LastUpdatedAt"]

        got = ctl.get_agent_runtime(agentRuntimeId=rid)
        assert got["agentRuntimeName"] == rt_name
        assert got["agentRuntimeArtifact"] == {"containerConfiguration": {
            "containerUri": "000000000000.dkr.ecr.us-east-1.amazonaws.com/agent:v1"}}
        assert got["roleArn"] == _ROLE
        assert got["networkConfiguration"] == {"networkMode": "PUBLIC"}
        assert got["description"] == "first"
        assert got["protocolConfiguration"] == {"serverProtocol": "MCP"}
        assert got["environmentVariables"] == {"LOG_level": "debug"}
        assert got["lifecycleConfiguration"] == {
            "idleRuntimeSessionTimeout": 900, "maxLifetime": 3600}
        assert got["requestHeaderConfiguration"] == {
            "requestHeaderAllowlist": ["X-Amzn-Bedrock-AgentCore-Runtime-Custom-A"]}
        assert got["authorizerConfiguration"]["customJWTAuthorizer"]["allowedClients"] == ["client"]

        # An in-place property creates a new runtime version under the same id.
        updated = dict(full, Description="second", EnvironmentVariables={"LOG_level": "info"})
        updated.pop("ProtocolConfiguration")
        stack, out = _cfn_stack(cfn, stack_name, {"Rt": _runtime_resource(**updated)},
                                _RUNTIME_OUTPUTS, action="update")
        assert stack["StackStatus"] == "UPDATE_COMPLETE", stack.get("StackStatusReason")
        assert out["Id"] == rid and out["Ref"] == rid
        assert out["Version"] == "2"
        got = ctl.get_agent_runtime(agentRuntimeId=rid)
        assert got["agentRuntimeVersion"] == "2"
        assert got["description"] == "second"
        assert got["environmentVariables"] == {"LOG_level": "info"}
        assert "protocolConfiguration" not in got  # dropped from the template
        assert ctl.get_agent_runtime(agentRuntimeId=rid, agentRuntimeVersion="1")[
            "description"] == "first"

        # AgentRuntimeName is replacement-only: a rename creates a new runtime
        # and removes the old one.
        renamed = dict(updated, name=f"{rt_name}x")
        stack, out = _cfn_stack(cfn, stack_name, {"Rt": _runtime_resource(**renamed)},
                                _RUNTIME_OUTPUTS, action="update")
        assert stack["StackStatus"] == "UPDATE_COMPLETE", stack.get("StackStatusReason")
        assert out["Id"] != rid
        assert out["Version"] == "1"
        assert ctl.get_agent_runtime(agentRuntimeId=out["Id"])["agentRuntimeName"] == f"{rt_name}x"
        with pytest.raises(ClientError) as exc:
            ctl.get_agent_runtime(agentRuntimeId=rid)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        rid = out["Id"]
    finally:
        _cfn_delete(cfn, stack_name)
    with pytest.raises(ClientError) as exc:
        ctl.get_agent_runtime(agentRuntimeId=rid)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def _failed_stack_reason(cfn, stack_name):
    events = cfn.describe_stack_events(StackName=stack_name)["StackEvents"]
    return " ".join(e.get("ResourceStatusReason", "") for e in events)


def _failed_reason(cfn, stack_name, logical_id):
    events = cfn.describe_stack_events(StackName=stack_name)["StackEvents"]
    return next(e["ResourceStatusReason"] for e in events
                if e["LogicalResourceId"] == logical_id and e["ResourceStatus"] == "CREATE_FAILED")


def test_cfn_agentcore_runtime_requires_network_configuration():
    """AWS refuses a Runtime without NetworkConfiguration although the resource reference lists it as
    "Required: No" (measured: CREATE_FAILED, HandlerErrorCode InvalidRequest, stack ROLLBACK_COMPLETE)."""
    cfn = _client("cloudformation")
    stack_name = f"cfn-rtn-{_uuid_mod.uuid4().hex[:8]}"
    minimal = _runtime_resource(name=f"rt_{_uuid_mod.uuid4().hex[:8]}")
    minimal["Properties"].pop("NetworkConfiguration")
    stack, _ = _cfn_stack(cfn, stack_name, {"Rt": minimal})
    try:
        assert stack["StackStatus"] == "ROLLBACK_COMPLETE"
        assert re.fullmatch(
            r'Resource handler returned message: "Invalid request provided: NetworkConfiguration is required '
            r'\(Service: BedrockAgentCoreControl, Status Code: 400, Request ID: [0-9a-f-]{36}\) '
            r'\(SDK Attempt Count: 1\)" \(RequestToken: [0-9a-f-]{36}, HandlerErrorCode: InvalidRequest\)',
            _failed_reason(cfn, stack_name, "Rt"))
    finally:
        _cfn_delete(cfn, stack_name)


def test_agentcore_runtime_network_configuration_is_required_on_create_and_update():
    ctl = _client("bedrock-agentcore-control")
    name = f"rt_{_uuid_mod.uuid4().hex[:8]}"
    request = dict(agentRuntimeArtifact={"containerConfiguration": {
        "containerUri": "000000000000.dkr.ecr.us-east-1.amazonaws.com/agent:v1"}}, roleArn=_ROLE)
    with pytest.raises(ClientError) as exc:
        ctl.create_agent_runtime(agentRuntimeName=name, **request)
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == "NetworkConfiguration is required"
    created = ctl.create_agent_runtime(
        agentRuntimeName=name, networkConfiguration={"networkMode": "PUBLIC"}, **request)
    try:
        with pytest.raises(ClientError) as exc:
            ctl.update_agent_runtime(agentRuntimeId=created["agentRuntimeId"], **request)
        assert exc.value.response["Error"]["Code"] == "ValidationException"
        assert exc.value.response["Error"]["Message"] == "NetworkConfiguration is required"
    finally:
        ctl.delete_agent_runtime(agentRuntimeId=created["agentRuntimeId"])


def test_cfn_agentcore_runtime_workload_identity_attributes():
    """AWS rejects the nested WorkloadIdentityDetails.WorkloadIdentityArn (not a read-only schema property)
    and resolves the plain WorkloadIdentityDetails to an object, which no String target accepts."""
    cfn = _client("cloudformation")
    ctl = _client("bedrock-agentcore-control")
    resource = _runtime_resource(name=f"rt_{_uuid_mod.uuid4().hex[:8]}")

    nested = f"cfn-rtw-{_uuid_mod.uuid4().hex[:8]}"
    stack, _ = _cfn_stack(cfn, nested, {"Rt": resource}, {
        "Workload": {"Fn::GetAtt": ["Rt", "WorkloadIdentityDetails.WorkloadIdentityArn"]}})
    try:
        assert stack["StackStatus"] == "ROLLBACK_COMPLETE"
        assert ("Requested attribute WorkloadIdentityDetails.WorkloadIdentityArn must be a readonly "
                "property in schema for AWS::BedrockAgentCore::Runtime") in _failed_stack_reason(cfn, nested)
    finally:
        _cfn_delete(cfn, nested)

    plain = f"cfn-rtw-{_uuid_mod.uuid4().hex[:8]}"
    stack, _ = _cfn_stack(cfn, plain, {"Rt": resource}, {
        "Workload": {"Fn::GetAtt": ["Rt", "WorkloadIdentityDetails"]}})
    try:
        # The attribute resolves (it is not reported as missing); an Output must be a String.
        assert stack["StackStatus"] == "ROLLBACK_COMPLETE"
        reason = _failed_stack_reason(cfn, plain)
        assert "does not exist in schema" not in reason
        assert "must evaluate to a String" in reason
    finally:
        _cfn_delete(cfn, plain)


def test_agentcore_runtime_workload_identity_details_attribute_is_an_object():
    from ministack.services.cloudformation.engine import _resolve_refs
    from ministack.services.cloudformation.provisioners import _agentcore_runtime_attrs
    record = {
        "agentRuntimeArn": "arn", "agentRuntimeId": "id", "agentRuntimeVersion": "1", "status": "READY",
        "createdAt": 0, "lastUpdatedAt": 0,
        "workloadIdentityDetails": {"workloadIdentityArn": "wi-arn"},
    }
    resources = {"Rt": {"PhysicalResourceId": "id", "Attributes": _agentcore_runtime_attrs(record)}}
    resolved = _resolve_refs({"Fn::GetAtt": ["Rt", "WorkloadIdentityDetails"]}, resources, {}, {}, {}, "s", "sid")
    assert resolved == {"WorkloadIdentityArn": "wi-arn"}


def test_cfn_agentcore_runtime_vpc_network_and_code_artifact():
    cfn = _client("cloudformation")
    ctl = _client("bedrock-agentcore-control")
    stack_name = f"cfn-rtv-{_uuid_mod.uuid4().hex[:8]}"
    rt_name = f"rtv_{_uuid_mod.uuid4().hex[:8]}"
    resource = _runtime_resource(
        name=rt_name,
        AgentRuntimeArtifact={"CodeConfiguration": {
            "Code": {"S3": {"Bucket": "agent-code", "Prefix": "agent.zip"}},
            "Runtime": "PYTHON_3_12", "EntryPoint": ["main.py"]}},
        NetworkConfiguration={"NetworkMode": "VPC", "NetworkModeConfig": {
            "Subnets": ["subnet-0123456789abcdef0"],
            "SecurityGroups": ["sg-0123456789abcdef0"]}},
    )
    stack, out = _cfn_stack(cfn, stack_name, {"Rt": resource}, _RUNTIME_OUTPUTS)
    try:
        assert stack["StackStatus"] == "CREATE_COMPLETE", stack.get("StackStatusReason")
        got = ctl.get_agent_runtime(agentRuntimeId=out["Id"])
        assert got["agentRuntimeArtifact"] == _CODE_ARTIFACT
        assert got["networkConfiguration"] == {
            "networkMode": "VPC",
            "networkModeConfig": {"subnets": ["subnet-0123456789abcdef0"],
                                  "securityGroups": ["sg-0123456789abcdef0"]}}
    finally:
        _cfn_delete(cfn, stack_name)


def test_cfn_agentcore_runtime_failure_reason_and_timestamps():
    """AWS capture (eu-north-1, 2026-12-28): FailureReason is "" on a READY runtime, timestamps carry nine digits."""
    cfn = _client("cloudformation")
    stack_name = f"cfn-rt-{_uuid_mod.uuid4().hex[:8]}"
    outputs = dict(_RUNTIME_OUTPUTS, FailureReason={"Fn::GetAtt": ["Rt", "FailureReason"]})
    stack, out = _cfn_stack(cfn, stack_name, {"Rt": _runtime_resource(name=f"rt_{_uuid_mod.uuid4().hex[:8]}")}, outputs)
    try:
        assert stack["StackStatus"] == "CREATE_COMPLETE", stack.get("StackStatusReason")
        assert out.get("FailureReason", "") == ""
        for key in ("CreatedAt", "LastUpdatedAt"):
            assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{9}Z", out[key]), out[key]
    finally:
        _cfn_delete(cfn, stack_name)


# ---------------------------------------------------------------------------
# Code interpreter control plane and AWS::BedrockAgentCore::CodeInterpreterCustom
# ---------------------------------------------------------------------------

def _agentcore_error(operation, **request):
    with pytest.raises(ClientError) as exc:
        operation(**request)
    response = exc.value.response
    return response["ResponseMetadata"]["HTTPStatusCode"], response["Error"]["Code"], response["Error"]["Message"]


def test_agentcore_code_interpreter_lifecycle():
    ctl = _client("bedrock-agentcore-control")
    name = f"ci_{_uuid_mod.uuid4().hex[:8]}"
    created = ctl.create_code_interpreter(name=name, networkConfiguration={"networkMode": "SANDBOX"})
    cid = created["codeInterpreterId"]
    assert re.fullmatch(rf"{name}-[a-zA-Z0-9]{{10}}", cid)
    assert created["ResponseMetadata"]["HTTPStatusCode"] == 202
    arn = f"arn:aws:bedrock-agentcore:us-east-1:000000000000:code-interpreter-custom/{cid}"
    del created["ResponseMetadata"]
    assert created == {"codeInterpreterArn": arn, "codeInterpreterId": cid,
                       "createdAt": created["createdAt"], "status": "READY"}

    got = ctl.get_code_interpreter(codeInterpreterId=cid)
    del got["ResponseMetadata"]
    assert got == {**created, "lastUpdatedAt": created["createdAt"], "name": name,
                   "networkConfiguration": {"networkMode": "SANDBOX"}}

    deleted = ctl.delete_code_interpreter(codeInterpreterId=cid)
    assert deleted["ResponseMetadata"]["HTTPStatusCode"] == 202
    del deleted["ResponseMetadata"]
    assert deleted == {"codeInterpreterId": cid, "lastUpdatedAt": deleted["lastUpdatedAt"], "status": "DELETED"}
    for operation in (ctl.get_code_interpreter, ctl.delete_code_interpreter):
        assert _agentcore_error(operation, codeInterpreterId=cid) == (
            404, "ResourceNotFoundException", f"Code interpreter with ID {cid} does not exist")


def test_agentcore_code_interpreter_name_and_client_token_conflicts():
    ctl = _client("bedrock-agentcore-control")
    name = f"ci_{_uuid_mod.uuid4().hex[:8]}"
    request = dict(name=name, networkConfiguration=_NET, clientToken=f"token-{_uuid_mod.uuid4()}")
    created = ctl.create_code_interpreter(**request)
    cid = created["codeInterpreterId"]
    try:
        again = ctl.create_code_interpreter(**request)
        assert again["ResponseMetadata"]["HTTPStatusCode"] == 202
        assert {**again, "ResponseMetadata": None} == {**created, "ResponseMetadata": None}
        assert _agentcore_error(ctl.create_code_interpreter, **request, description="x") == (
            409, "ConflictException",
            f"Same client token used with different request parameters for resource id: {cid}")
        assert _agentcore_error(ctl.create_code_interpreter, name=name, networkConfiguration=_NET) == (
            409, "ConflictException", f"CodeInterpreter with name '{name}' already exists in this account")
    finally:
        ctl.delete_code_interpreter(codeInterpreterId=cid)


@pytest.mark.parametrize("request_body,message", [
    ({"name": "ci_bad"},
     "1 validation error detected: Value null at 'networkConfiguration' failed to satisfy constraint: "
     "Member must not be null"),
    ({"name": "ci_bad", "networkConfiguration": {"networkMode": "NOPE"}},
     "1 validation error detected: Value 'NOPE' at 'networkConfiguration.networkMode' failed to satisfy "
     "constraint: Member must satisfy enum value set: [SANDBOX, VPC, PUBLIC, ISOLATED]"),
    ({"name": "ci-bad", "networkConfiguration": {"networkMode": "SANDBOX"}},
     "1 validation error detected: Value 'ci-bad' at 'name' failed to satisfy constraint: "
     "Member must satisfy regular expression pattern: [a-zA-Z][a-zA-Z0-9_]{0,47}"),
    ({"name": "ci_bad", "networkConfiguration": {"networkMode": "VPC"}},
     "VpcConfig is required for VPC mode"),
    ({"name": "ci_bad", "networkConfiguration": {"networkMode": "ISOLATED"}},
     "ISOLATED network mode is not supported for Code Interpreter"),
], ids=["no-network", "bad-mode", "bad-name", "vpc-without-config", "isolated"])
def test_agentcore_code_interpreter_validation(request_body, message):
    ctl = boto3.client(
        "bedrock-agentcore-control", endpoint_url=ENDPOINT, region_name="us-east-1",
        aws_access_key_id="test", aws_secret_access_key="test", config=Config(parameter_validation=False))
    assert _agentcore_error(ctl.create_code_interpreter, **request_body) == (400, "ValidationException", message)


def test_agentcore_code_interpreter_list_and_built_in():
    # An account of its own, so no other test's interpreters are listed.
    ctl = _client("bedrock-agentcore-control", access_key="333333333333")
    prefix = f"ci_{_uuid_mod.uuid4().hex[:8]}"
    plain = ctl.create_code_interpreter(name=prefix, networkConfiguration=_NET)
    described = ctl.create_code_interpreter(name=f"{prefix}_d", description="d", networkConfiguration=_NET)
    ids = [plain["codeInterpreterId"], described["codeInterpreterId"]]
    try:
        summaries = ctl.list_code_interpreters()["codeInterpreterSummaries"]
        assert summaries == ctl.list_code_interpreters(type="CUSTOM")["codeInterpreterSummaries"]
        by_id = {summary["codeInterpreterId"]: summary for summary in summaries}
        assert sorted(by_id) == sorted(ids)
        common = {"codeInterpreterArn", "codeInterpreterId", "createdAt", "lastUpdatedAt", "name", "status"}
        assert by_id[ids[0]].keys() == common
        assert by_id[ids[1]].keys() == common | {"description"}
        assert _collect_pages(ctl.list_code_interpreters, "codeInterpreterSummaries", maxResults=1) == summaries

        built_in = {
            "codeInterpreterArn": "arn:aws:bedrock-agentcore:us-east-1:aws:code-interpreter/aws.codeinterpreter.v1",
            "codeInterpreterId": "aws.codeinterpreter.v1",
            "description": "AWS built-in code interpreter sandbox for secure code execution",
            "name": "AgentCore Code Interpreter",
            "status": "READY",
        }
        assert ctl.list_code_interpreters(type="SYSTEM")["codeInterpreterSummaries"] == [built_in]
        got = ctl.get_code_interpreter(codeInterpreterId="aws.codeinterpreter.v1")
        del got["ResponseMetadata"]
        assert got == built_in
    finally:
        for cid in ids:
            ctl.delete_code_interpreter(codeInterpreterId=cid)


def test_agentcore_code_interpreter_state_is_scoped_and_persisted():
    from ministack.core.responses import request_scope

    def get(account_id, region, cid):
        with request_scope(account_id, region):
            status, _headers, body = agentcore._get_code_interpreter(cid)
        return status, json.loads(body)

    saved = agentcore.get_state()
    try:
        ids = {}
        for scope in (("111111111111", "us-east-1"), ("222222222222", "eu-west-1")):
            with request_scope(*scope):
                _status, _headers, body = agentcore._create_code_interpreter(
                    json.dumps({"name": "ci", "description": "kept", "networkConfiguration": _NET}))
            ids[scope] = json.loads(body)["codeInterpreterId"]
        state = agentcore.get_state()
        agentcore.reset()
        for scope, cid in ids.items():
            assert get(*scope, cid)[0] == 404
        agentcore.load_persisted_state(state)
        for scope, cid in ids.items():
            status, record = get(*scope, cid)
            assert status == 200
            assert record["description"] == "kept"
            assert record["codeInterpreterArn"] == (
                f"arn:aws:bedrock-agentcore:{scope[1]}:{scope[0]}:code-interpreter-custom/{cid}")
            for key in ("createdAt", "lastUpdatedAt"):
                assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{9}Z", record[key]), record[key]
        assert get("222222222222", "eu-west-1", ids[("111111111111", "us-east-1")])[0] == 404
    finally:
        agentcore.reset()
        agentcore.load_persisted_state(saved)


_CODE_INTERPRETER_OUTPUTS = {
    "Ref": {"Ref": "Ci"},
    "Arn": {"Fn::GetAtt": ["Ci", "CodeInterpreterArn"]},
    "Id": {"Fn::GetAtt": ["Ci", "CodeInterpreterId"]},
    "Status": {"Fn::GetAtt": ["Ci", "Status"]},
    "CreatedAt": {"Fn::GetAtt": ["Ci", "CreatedAt"]},
    "LastUpdatedAt": {"Fn::GetAtt": ["Ci", "LastUpdatedAt"]},
    "FailureReason": {"Fn::GetAtt": ["Ci", "FailureReason"]},
}


def _code_interpreter_resource(name, **props):
    return {"Type": "AWS::BedrockAgentCore::CodeInterpreterCustom", "Properties": {
        "Name": name, "NetworkConfiguration": {"NetworkMode": "PUBLIC"}, **props}}


def test_cfn_agentcore_code_interpreter_create_delete():
    cfn = _client("cloudformation")
    ctl = _client("bedrock-agentcore-control")
    stack_name = f"cfn-ci-{_uuid_mod.uuid4().hex[:8]}"
    name = f"ci_{_uuid_mod.uuid4().hex[:8]}"
    stack, out = _cfn_stack(cfn, stack_name, {"Ci": _code_interpreter_resource(name)}, _CODE_INTERPRETER_OUTPUTS)
    try:
        assert stack["StackStatus"] == "CREATE_COMPLETE", stack.get("StackStatusReason")
        cid = out["Ref"]
        assert re.fullmatch(rf"{name}-[a-zA-Z0-9]{{10}}", cid)
        assert out["Arn"] == f"arn:aws:bedrock-agentcore:us-east-1:000000000000:code-interpreter-custom/{cid}"
        got = ctl.get_code_interpreter(codeInterpreterId=cid)
        assert got["name"] == name
        assert got["networkConfiguration"] == {"networkMode": "PUBLIC"}
        assert "executionRoleArn" not in got
        assert (out["Id"], out["Status"], out["FailureReason"]) == (cid, "READY", "")
        assert parse_timestamp(out["CreatedAt"]) == got["createdAt"]
        assert parse_timestamp(out["LastUpdatedAt"]) == got["lastUpdatedAt"]
    finally:
        _cfn_delete(cfn, stack_name)
    assert _agentcore_error(ctl.get_code_interpreter, codeInterpreterId=cid)[1] == "ResourceNotFoundException"


def test_cfn_agentcore_code_interpreter_update():
    """Captured on AWS (us-east-1, 2026-12-29): a changed property replaces the interpreter, changed Tags keep it."""
    cfn = _client("cloudformation")
    ctl = _client("bedrock-agentcore-control")
    stack_name = f"cfn-ci-{_uuid_mod.uuid4().hex[:8]}"
    name = f"ci_{_uuid_mod.uuid4().hex[:8]}"

    def deploy(action, status, **props):
        stack, out = _cfn_stack(cfn, stack_name, {"Ci": _code_interpreter_resource(**props)},
                                _CODE_INTERPRETER_OUTPUTS, action=action)
        assert stack["StackStatus"] == status, stack.get("StackStatusReason")
        return out

    try:
        first = deploy("create", "CREATE_COMPLETE", name=name, Description="one", Tags={"env": "a"})
        assert deploy("update", "UPDATE_COMPLETE", name=name, Description="one", Tags={"env": "b"}) == first

        # The replacement is created first, so under a kept name it meets the old interpreter's name.
        assert deploy("update", "UPDATE_ROLLBACK_COMPLETE", name=name, Description="two") == first
        reason = _failed_stack_reason(cfn, stack_name)
        assert ("Resource handler returned message: \"Resource of type 'AWS::BedrockAgentCore::CodeInterpreterCustom' "
                f"with identifier '{name}' already exists.\" (RequestToken: ") in reason
        assert "HandlerErrorCode: AlreadyExists)" in reason
        assert ctl.get_code_interpreter(codeInterpreterId=first["Ref"])["description"] == "one"

        renamed = deploy("update", "UPDATE_COMPLETE", name=f"{name}x", Description="two")
        assert renamed["Ref"].startswith(f"{name}x-")
        assert ctl.get_code_interpreter(codeInterpreterId=renamed["Ref"])["description"] == "two"
        assert _agentcore_error(ctl.get_code_interpreter, codeInterpreterId=first["Ref"])[1] == (
            "ResourceNotFoundException")
    finally:
        _cfn_delete(cfn, stack_name)
    names = [s["name"] for s in ctl.list_code_interpreters(maxResults=100)["codeInterpreterSummaries"]]
    assert not [n for n in names if n.startswith(name)]
