import asyncio
import contextlib
import io
import json
import os
import re
import shutil
import time
import urllib.request
import uuid as _uuid_mod
import zipfile
from urllib.parse import urlparse

import boto3
import pytest
import yaml
from botocore.exceptions import ClientError
from conftest import inprocess_iam_user, make_client, routed_request, second_access_key

from ministack.core.responses import set_request_region
from ministack.services import apigateway_v1

_endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

_EXECUTE_PORT = urlparse(_endpoint).port or 4566

def test_apigwv1_create_rest_api(apigw_v1):
    """CreateRestApi returns id, name, and createdDate as datetime."""
    import datetime

    resp = apigw_v1.create_rest_api(name="v1-create-test")
    assert "id" in resp
    assert resp["name"] == "v1-create-test"
    assert "createdDate" in resp
    assert isinstance(resp["createdDate"], datetime.datetime), "createdDate must be a datetime, not a float"
    apigw_v1.delete_rest_api(restApiId=resp["id"])

def test_apigwv1_get_rest_api(apigw_v1):
    """GetRestApi returns the created API."""
    api_id = apigw_v1.create_rest_api(name="v1-get-test")["id"]
    resp = apigw_v1.get_rest_api(restApiId=api_id)
    assert resp["id"] == api_id
    assert resp["name"] == "v1-get-test"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_get_rest_apis(apigw_v1):
    """GetRestApis returns item list containing created APIs."""
    id1 = apigw_v1.create_rest_api(name="v1-list-a")["id"]
    id2 = apigw_v1.create_rest_api(name="v1-list-b")["id"]
    resp = apigw_v1.get_rest_apis()
    ids = [a["id"] for a in resp["items"]]
    assert id1 in ids
    assert id2 in ids
    apigw_v1.delete_rest_api(restApiId=id1)
    apigw_v1.delete_rest_api(restApiId=id2)

def test_apigwv1_rest_api_reports_status_and_root_resource(apigw_v1):
    """Every RestApi response carries apiStatus AVAILABLE and the id of its / resource, which Terraform waits on."""
    created = apigw_v1.create_rest_api(name="v1-status-test")
    api_id = created["id"]
    try:
        root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        updated = apigw_v1.update_rest_api(
            restApiId=api_id, patchOperations=[{"op": "replace", "path": "/description", "value": "d"}])
        listed = next(a for a in apigw_v1.get_rest_apis()["items"] if a["id"] == api_id)
        for api in (created, apigw_v1.get_rest_api(restApiId=api_id), listed, updated):
            assert (api["apiStatus"], api["rootResourceId"]) == ("AVAILABLE", root_id)
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_get_account_defaults_and_update_roundtrip(apigw_v1):
    """GetAccount returns AWS-shaped defaults; UpdateAccount with /cloudwatchRoleArn
    patch op round-trips. Single test to avoid cross-test state bleed on the
    singleton per-account /account settings."""
    # Clear any prior state on the singleton (singleton per account, shared across tests)
    apigw_v1.update_account(patchOperations=[
        {"op": "replace", "path": "/cloudwatchRoleArn", "value": ""}
    ])

    resp = apigw_v1.get_account()
    assert resp["throttleSettings"] == {"burstLimit": 5000, "rateLimit": 10000}
    assert resp["features"] == ["UsagePlans"]
    assert resp["apiKeyVersion"] == "4"

    # Mirrors Terraform aws_api_gateway_account: single cloudwatchRoleArn replace.
    role_arn = "arn:aws:iam::000000000000:role/apigw-cloudwatch-test"
    apigw_v1.update_account(patchOperations=[
        {"op": "replace", "path": "/cloudwatchRoleArn", "value": role_arn}
    ])
    resp = apigw_v1.get_account()
    assert resp["cloudwatchRoleArn"] == role_arn
    # Defaults still present after the patch
    assert resp["throttleSettings"] == {"burstLimit": 5000, "rateLimit": 10000}


def test_apigwv1_account_settings_are_region_isolated():
    west_role = "arn:aws:iam::000000000000:role/apigw-cloudwatch-west"
    east_role = "arn:aws:iam::000000000000:role/apigw-cloudwatch-east"

    set_request_region("us-west-2")
    status, _headers, _body = apigateway_v1._update_account(
        {"patchOperations": [{"op": "replace", "path": "/cloudwatchRoleArn", "value": west_role}]}
    )
    assert status == 200

    set_request_region("us-east-1")
    status, _headers, body = apigateway_v1._get_account()
    assert status == 200
    assert "cloudwatchRoleArn" not in json.loads(body)

    status, _headers, _body = apigateway_v1._update_account(
        {"patchOperations": [{"op": "replace", "path": "/cloudwatchRoleArn", "value": east_role}]}
    )
    assert status == 200

    set_request_region("us-west-2")
    status, _headers, body = apigateway_v1._get_account()
    assert status == 200
    assert json.loads(body)["cloudwatchRoleArn"] == west_role


def test_apigwv1_rest_api_policy_terraform_roundtrip(apigw_v1):
    """GetRestApi must return `policy` JSON-string-escape-encoded, matching
    real AWS. Terraform-provider-aws's flattenAPIPolicy wraps the SDK-decoded
    policy in outer quotes and re-parses as JSON; if ministack returns the
    raw policy (unescaped) the provider fails with
    ``invalid character 'S' after top-level value``. Regression for #430."""
    import urllib.request
    raw_policy = '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"execute-api:Invoke","Resource":"*"}]}'
    api_id = apigw_v1.create_rest_api(name="v1-policy-roundtrip", policy=raw_policy)["id"]
    try:
        # What the AWS SDK v2 deserializer hands to the Terraform provider
        # is the outer-JSON-decoded string. Fetch it raw (bypass botocore
        # which may further manipulate the field).
        endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
        with urllib.request.urlopen(f"{endpoint}/restapis/{api_id}") as r:
            body = json.loads(r.read().decode())
        sdk_decoded_policy = body["policy"]

        # The Terraform provider does:
        #   NormalizeJsonString(`"` + *out.Policy + `"`) -> strconv.Unquote
        # which is equivalent to: json.loads('"' + policy + '"')
        recovered = json.loads('"' + sdk_decoded_policy + '"')
        assert recovered == raw_policy, f"provider roundtrip lost fidelity: {recovered!r} vs {raw_policy!r}"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_update_rest_api(apigw_v1):
    """UpdateRestApi (PATCH) modifies the API name."""
    api_id = apigw_v1.create_rest_api(name="v1-update-before")["id"]
    apigw_v1.update_rest_api(
        restApiId=api_id,
        patchOperations=[{"op": "replace", "path": "/name", "value": "v1-update-after"}],
    )
    resp = apigw_v1.get_rest_api(restApiId=api_id)
    assert resp["name"] == "v1-update-after"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_rest_api(apigw_v1):
    """DeleteRestApi removes the API; subsequent GetRestApi raises."""
    api_id = apigw_v1.create_rest_api(name="v1-delete-test")["id"]
    apigw_v1.delete_rest_api(restApiId=api_id)
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_rest_api(restApiId=api_id)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404


def test_apigwv1_gateway_response_crud_resets_to_default(apigw_v1):
    """GatewayResponse customizations round-trip and deletion restores AWS defaults."""
    api_id = apigw_v1.create_rest_api(name="v1-gateway-response-test")["id"]
    response_type = "BAD_REQUEST_BODY"
    response_parameters = {
        "gatewayresponse.header.Access-Control-Allow-Origin": "'*'",
    }
    response_templates = {
        "application/json": '{"error":"$context.error.messageString"}',
    }

    try:
        default = apigw_v1.get_gateway_response(
            restApiId=api_id,
            responseType=response_type,
        )
        assert default["defaultResponse"] is True
        assert default["statusCode"] == "400"

        created = apigw_v1.put_gateway_response(
            restApiId=api_id,
            responseType=response_type,
            statusCode="422",
            responseParameters=response_parameters,
            responseTemplates=response_templates,
        )
        assert created["defaultResponse"] is False
        assert created["statusCode"] == "422"

        fetched = apigw_v1.get_gateway_response(
            restApiId=api_id,
            responseType=response_type,
        )
        assert fetched["responseParameters"] == response_parameters
        assert fetched["responseTemplates"] == response_templates

        listed = apigw_v1.get_gateway_responses(restApiId=api_id)["items"]
        listed_response = next(item for item in listed if item["responseType"] == response_type)
        assert listed_response["defaultResponse"] is False
        assert listed_response["statusCode"] == "422"

        apigw_v1.delete_gateway_response(
            restApiId=api_id,
            responseType=response_type,
        )
        reset_response = apigw_v1.get_gateway_response(
            restApiId=api_id,
            responseType=response_type,
        )
        assert reset_response["defaultResponse"] is True
        assert reset_response["statusCode"] == "400"
        assert reset_response["responseParameters"] == {}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_gateway_response_state_survives_persistence_roundtrip():
    """Customized gateway responses participate in API Gateway v1 persistence."""
    from ministack.services import apigateway_v1 as service

    service.reset()
    try:
        _status, _headers, body = service._create_rest_api({"name": "persist-gateway-response"})
        api_id = json.loads(body)["id"]
        service._put_gateway_response(
            api_id,
            "BAD_REQUEST_BODY",
            {
                "statusCode": "422",
                "responseParameters": {"gatewayresponse.header.X-Test": "'yes'"},
                "responseTemplates": {"application/json": '{"persisted":true}'},
            },
        )
        _status, _headers, body = service._create_deployment(api_id, {})
        deployment_id = json.loads(body)["id"]

        snapshot = service.get_state()
        service.reset()
        service.load_persisted_state(snapshot)

        restored = service._gateway_responses[api_id]["BAD_REQUEST_BODY"]
        assert restored["statusCode"] == "422"
        assert restored["responseTemplates"] == {"application/json": '{"persisted":true}'}
        assert service._deployed_gateway_responses[api_id][deployment_id] == {"BAD_REQUEST_BODY": restored}
    finally:
        service.reset()


def test_apigwv1_control_plane_resources_are_region_isolated():
    set_request_region("us-west-2")
    status, _headers, body = apigateway_v1._create_rest_api({"name": "regional-v1-api"})
    assert status == 201
    api_id = json.loads(body)["id"]
    root_id = next(
        resource["id"]
        for resource in apigateway_v1._resources[api_id].values()
        if resource["path"] == "/"
    )
    apigateway_v1._create_resource(api_id, root_id, {"pathPart": "west"})
    apigateway_v1._create_api_key({"name": "west-key"})
    apigateway_v1._create_usage_plan({"name": "west-plan"})
    apigateway_v1._create_domain_name({"domainName": "shared.example.com"})

    set_request_region("us-east-1")
    status, _headers, _body = apigateway_v1._get_rest_api(api_id)
    assert status == 404
    status, _headers, body = apigateway_v1._get_rest_apis({})
    assert status == 200
    assert api_id not in {api["id"] for api in json.loads(body)["item"]}
    status, _headers, _body = apigateway_v1._get_resources(api_id, {})
    assert status == 404
    assert json.loads(apigateway_v1._get_api_keys({})[2])["item"] == []
    assert json.loads(apigateway_v1._get_usage_plans({})[2])["item"] == []
    assert json.loads(apigateway_v1._get_domain_names({})[2])["item"] == []

    status, _headers, body = apigateway_v1._create_domain_name(
        {"domainName": "shared.example.com"}
    )
    assert status == 201
    assert json.loads(body)["regionalDomainName"].endswith(
        ".execute-api.us-east-1.amazonaws.com"
    )

    set_request_region("us-west-2")
    status, _headers, body = apigateway_v1._get_domain_name("shared.example.com")
    assert status == 200
    assert json.loads(body)["regionalDomainName"].endswith(
        ".execute-api.us-west-2.amazonaws.com"
    )


def test_apigwv1_execute_api_resolves_api_owner_region():
    set_request_region("us-west-2")
    status, _headers, body = apigateway_v1._create_rest_api({"name": "west-execute-api"})
    assert status == 201
    api_id = json.loads(body)["id"]
    root_id = next(
        resource["id"]
        for resource in apigateway_v1._resources[api_id].values()
        if resource["path"] == "/"
    )
    status, _headers, body = apigateway_v1._create_resource(
        api_id, root_id, {"pathPart": "mock"}
    )
    assert status == 201
    resource_id = json.loads(body)["id"]
    apigateway_v1._put_method(
        api_id, resource_id, "GET", {"authorizationType": "NONE"}
    )
    apigateway_v1._put_integration(
        api_id,
        resource_id,
        "GET",
        {
            "type": "MOCK",
            "requestTemplates": {"application/json": '{"statusCode": 200}'},
        },
    )
    apigateway_v1._put_method_response(api_id, resource_id, "GET", "200", {})
    apigateway_v1._put_integration_response(
        api_id,
        resource_id,
        "GET",
        "200",
        {"responseTemplates": {"application/json": '{"region":"west"}'}},
    )
    status, _headers, body = apigateway_v1._create_deployment(api_id, {})
    assert status == 201
    deployment_id = json.loads(body)["id"]
    apigateway_v1._create_stage(
        api_id, {"stageName": "prod", "deploymentId": deployment_id}
    )

    set_request_region("us-east-1")
    status, _headers, body = asyncio.run(
        apigateway_v1.handle_execute(api_id, "prod", "GET", "/mock", {}, b"", {})
    )
    assert status == 200
    assert json.loads(body)["region"] == "west"

    status, _headers, _body = asyncio.run(
        apigateway_v1.handle_execute("missing", "prod", "GET", "/mock", {}, b"", {})
    )
    assert status == 404


def test_apigwv1_documentation_part_crud(apigw_v1):
    """Documentation parts create, list, update, and delete through the SDK."""
    api_id = apigw_v1.create_rest_api(name="v1-documentation-part-test")["id"]
    created = apigw_v1.create_documentation_part(
        restApiId=api_id,
        location={"type": "RESOURCE", "path": "/pets"},
        properties='{"description":"Pet operations"}',
    )
    part_id = created["id"]

    try:
        fetched = apigw_v1.get_documentation_part(
            restApiId=api_id,
            documentationPartId=part_id,
        )
        assert fetched["location"] == {"type": "RESOURCE", "path": "/pets"}
        assert fetched["properties"] == '{"description":"Pet operations"}'

        listed = apigw_v1.get_documentation_parts(
            restApiId=api_id,
            type="RESOURCE",
            path="/pets",
        )["items"]
        assert [part["id"] for part in listed] == [part_id]

        updated = apigw_v1.update_documentation_part(
            restApiId=api_id,
            documentationPartId=part_id,
            patchOperations=[
                {
                    "op": "replace",
                    "path": "/properties",
                    "value": '{"description":"Updated pet operations"}',
                },
            ],
        )
        assert updated["id"] == part_id
        assert updated["properties"] == '{"description":"Updated pet operations"}'

        apigw_v1.delete_documentation_part(
            restApiId=api_id,
            documentationPartId=part_id,
        )
        with pytest.raises(ClientError) as exc:
            apigw_v1.get_documentation_part(
                restApiId=api_id,
                documentationPartId=part_id,
            )
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_documentation_part_state_survives_persistence_roundtrip():
    from ministack.services import apigateway_v1 as service

    service.reset()
    try:
        _status, _headers, body = service._create_rest_api({"name": "persist-doc-part"})
        api_id = json.loads(body)["id"]
        _status, _headers, body = service._create_documentation_part(
            api_id,
            {
                "location": {"type": "API"},
                "properties": '{"description":"Persisted"}',
            },
        )
        part_id = json.loads(body)["id"]

        snapshot = service.get_state()
        service.reset()
        service.load_persisted_state(snapshot)

        restored = service._documentation_parts[api_id][part_id]
        assert restored["location"] == {"type": "API"}
        assert restored["properties"] == '{"description":"Persisted"}'
    finally:
        service.reset()


def test_apigwv1_create_resource(apigw_v1):
    """CreateResource creates a child resource with computed path."""
    api_id = apigw_v1.create_rest_api(name="v1-resource-create")["id"]
    # Get root resource id
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resp = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="users",
    )
    assert resp["pathPart"] == "users"
    assert resp["path"] == "/users"
    assert "id" in resp
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_get_resources(apigw_v1):
    """GetResources returns the root resource plus any created children."""
    api_id = apigw_v1.create_rest_api(name="v1-get-resources")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.create_resource(restApiId=api_id, parentId=root["id"], pathPart="items")
    resources = apigw_v1.get_resources(restApiId=api_id)["items"]
    paths = [r["path"] for r in resources]
    assert "/" in paths
    assert "/items" in paths
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_put_get_method(apigw_v1):
    """PutMethod creates a method; GetMethod returns it."""
    api_id = apigw_v1.create_rest_api(name="v1-method-test")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="ping",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    resp = apigw_v1.get_method(restApiId=api_id, resourceId=resource_id, httpMethod="GET")
    assert resp["httpMethod"] == "GET"
    assert resp["authorizationType"] == "NONE"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_put_integration(apigw_v1):
    """PutIntegration sets AWS_PROXY integration on a method."""
    api_id = apigw_v1.create_rest_api(name="v1-integration-test")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="ping",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    resp = apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri="arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:myFunc/invocations",
    )
    assert resp["type"] == "AWS_PROXY"
    # Real AWS returns HTTP 201 Created for PutIntegration.
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == 201
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_put_method_response(apigw_v1):
    """PutMethodResponse sets a 200 method response."""
    api_id = apigw_v1.create_rest_api(name="v1-method-response-test")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="things",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    resp = apigw_v1.put_method_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        statusCode="200",
    )
    assert resp["statusCode"] == "200"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_put_integration_response(apigw_v1):
    """PutIntegrationResponse sets a 200 integration response."""
    api_id = apigw_v1.create_rest_api(name="v1-int-response-test")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="things",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="MOCK",
        integrationHttpMethod="POST",
        uri="",
    )
    resp = apigw_v1.put_integration_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        statusCode="200",
        selectionPattern="",
    )
    assert resp["statusCode"] == "200"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_create_deployment(apigw_v1):
    """CreateDeployment returns a deployment with id and createdDate."""
    api_id = apigw_v1.create_rest_api(name="v1-deployment-test")["id"]
    resp = apigw_v1.create_deployment(restApiId=api_id, description="initial deployment")
    assert "id" in resp
    assert "createdDate" in resp
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_create_stage(apigw_v1):
    """CreateStage creates a named stage linked to a deployment."""
    api_id = apigw_v1.create_rest_api(name="v1-stage-test")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    resp = apigw_v1.create_stage(
        restApiId=api_id,
        stageName="prod",
        deploymentId=dep_id,
    )
    assert resp["stageName"] == "prod"
    assert resp["deploymentId"] == dep_id
    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_get_export_oas30_json(apigw_v1):
    """GetExport returns an OpenAPI 3 document instead of matching GetStage."""
    api_id = apigw_v1.create_rest_api(
        name="v1-export-oas30",
        description="Export regression test",
        version="2026-07-22",
    )["id"]
    try:
        apigw_v1.create_model(
            restApiId=api_id,
            name="Thing",
            contentType="application/json",
            schema=json.dumps({
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "required": ["id"],
            }),
        )
        root = next(
            resource
            for resource in apigw_v1.get_resources(restApiId=api_id)["items"]
            if resource["path"] == "/"
        )
        things_id = apigw_v1.create_resource(
            restApiId=api_id,
            parentId=root["id"],
            pathPart="things",
        )["id"]
        thing_id = apigw_v1.create_resource(
            restApiId=api_id,
            parentId=things_id,
            pathPart="{thingId}",
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id,
            resourceId=thing_id,
            httpMethod="GET",
            authorizationType="NONE",
            operationName="GetThing",
            requestParameters={
                "method.request.path.thingId": True,
                "method.request.querystring.verbose": False,
            },
            requestModels={"application/json": "Thing"},
        )
        apigw_v1.put_method_response(
            restApiId=api_id,
            resourceId=thing_id,
            httpMethod="GET",
            statusCode="200",
            responseModels={"application/json": "Thing"},
            responseParameters={"method.response.header.X-Request-Id": False},
        )
        apigw_v1.put_integration(
            restApiId=api_id,
            resourceId=thing_id,
            httpMethod="GET",
            type="MOCK",
            integrationHttpMethod="POST",
            requestTemplates={"application/json": '{"statusCode": 200}'},
        )
        apigw_v1.put_integration_response(
            restApiId=api_id,
            resourceId=thing_id,
            httpMethod="GET",
            statusCode="200",
        )
        deployment_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(
            restApiId=api_id,
            stageName="prod",
            deploymentId=deployment_id,
        )

        response = apigw_v1.get_export(
            restApiId=api_id,
            stageName="prod",
            exportType="oas30",
            accepts="application/json",
            parameters={"extensions": "integrations"},
        )
        document = json.loads(response["body"].read())

        assert response["contentType"] == "application/json"
        assert response["contentDisposition"].endswith('v1-export-oas30-prod-oas30.json"')
        assert document["openapi"] == "3.0.1"
        assert document["info"] == {
            "title": "v1-export-oas30",
            "version": "2026-07-22",
            "description": "Export regression test",
        }
        assert document["servers"] == [{
            "url": f"https://{api_id}.execute-api.us-east-1.amazonaws.com/prod"
        }]
        assert document["components"]["schemas"]["Thing"]["required"] == ["id"]

        operation = document["paths"]["/things/{thingId}"]["get"]
        assert operation["operationId"] == "GetThing"
        assert operation["requestBody"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/Thing"
        }
        assert operation["responses"]["200"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/Thing"
        }
        assert operation["responses"]["200"]["headers"]["X-Request-Id"] == {
            "schema": {"type": "string"}
        }
        assert {parameter["name"] for parameter in operation["parameters"]} == {
            "thingId", "verbose"
        }
        assert operation["x-amazon-apigateway-integration"]["type"] == "mock"
        assert operation["x-amazon-apigateway-integration"]["responses"]["default"] == {
            "statusCode": "200"
        }
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigatewayv1_get_export_swagger_yaml(apigw_v1):
    """GetExport supports Swagger 2.0 and YAML response bodies."""
    api_id = apigw_v1.create_rest_api(name="v1-export-swagger")["id"]
    try:
        apigw_v1.create_model(
            restApiId=api_id,
            name="Result",
            contentType="application/json",
            schema='{"type":"object"}',
        )
        root = next(
            resource
            for resource in apigw_v1.get_resources(restApiId=api_id)["items"]
            if resource["path"] == "/"
        )
        apigw_v1.put_method(
            restApiId=api_id,
            resourceId=root["id"],
            httpMethod="ANY",
            authorizationType="NONE",
            apiKeyRequired=True,
            requestModels={"application/json": "Result"},
        )
        apigw_v1.put_method_response(
            restApiId=api_id,
            resourceId=root["id"],
            httpMethod="ANY",
            statusCode="200",
            responseModels={"application/json": "Result"},
        )
        deployment_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(
            restApiId=api_id,
            stageName="local",
            deploymentId=deployment_id,
        )

        response = apigw_v1.get_export(
            restApiId=api_id,
            stageName="local",
            exportType="swagger",
            accepts="application/yaml",
        )
        document = yaml.safe_load(response["body"].read())

        assert response["contentType"] == "application/yaml"
        assert document["swagger"] == "2.0"
        assert document["host"] == f"{api_id}.execute-api.us-east-1.amazonaws.com"
        assert document["basePath"] == "/local"
        assert document["definitions"]["Result"] == {"type": "object"}
        assert document["securityDefinitions"]["api_key"] == {
            "type": "apiKey",
            "name": "x-api-key",
            "in": "header",
        }
        operation = document["paths"]["/"]["x-amazon-apigateway-any-method"]
        assert operation["security"] == [{"api_key": []}]
        assert operation["parameters"][0]["schema"] == {"$ref": "#/definitions/Result"}
        assert operation["responses"]["200"]["schema"] == {"$ref": "#/definitions/Result"}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigatewayv1_get_export_validates_stage_and_format(apigw_v1):
    api_id = apigw_v1.create_rest_api(name="v1-export-validation")["id"]
    try:
        with pytest.raises(ClientError) as missing_stage:
            apigw_v1.get_export(
                restApiId=api_id,
                stageName="missing",
                exportType="oas30",
                accepts="application/json",
            )
        assert missing_stage.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

        deployment_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(
            restApiId=api_id,
            stageName="prod",
            deploymentId=deployment_id,
        )
        empty_export = apigw_v1.get_export(
            restApiId=api_id,
            stageName="prod",
            exportType="oas30",
            accepts="application/json",
        )
        assert json.loads(empty_export["body"].read())["components"]["schemas"] == {}

        with pytest.raises(ClientError) as invalid_export_type:
            apigw_v1.get_export(
                restApiId=api_id,
                stageName="prod",
                exportType="invalid",
                accepts="application/json",
            )
        assert invalid_export_type.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400

        with pytest.raises(ClientError) as invalid_accept:
            apigw_v1.get_export(
                restApiId=api_id,
                stageName="prod",
                exportType="oas30",
                accepts="text/plain",
            )
        assert invalid_accept.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


_AUTHORIZER_URI = (
    "arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
    "arn:aws:lambda:us-east-1:000000000000:function:auth/invocations"
)


def _deploy(apigw_v1, api_id):
    deployment_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="prod", deploymentId=deployment_id)


def _export(apigw_v1, api_id, export_type="oas30", extensions=None):
    response = apigw_v1.get_export(
        restApiId=api_id,
        stageName="prod",
        exportType=export_type,
        accepts="application/json",
        parameters={"extensions": extensions} if extensions else {},
    )
    return json.loads(response["body"].read())


def test_apigatewayv1_get_export_token_authorizer(apigw_v1):
    """Methods that use a Lambda authorizer get a security scheme and an operation security field."""
    api_id = apigw_v1.create_rest_api(name="v1-export-token-auth")["id"]
    try:
        root_id = apigw_v1.get_resources(restApiId=api_id)["items"][0]["id"]
        token_auth_id = apigw_v1.create_authorizer(
            restApiId=api_id,
            name="TokenAuth",
            type="TOKEN",
            authorizerUri=_AUTHORIZER_URI,
            identitySource="method.request.header.Authorization",
            authorizerResultTtlInSeconds=300,
        )["id"]
        apigw_v1.create_authorizer(
            restApiId=api_id,
            name="UnusedAuth",
            type="TOKEN",
            authorizerUri=_AUTHORIZER_URI,
            identitySource="method.request.header.Authorization",
        )
        apigw_v1.put_method(
            restApiId=api_id,
            resourceId=root_id,
            httpMethod="GET",
            authorizationType="CUSTOM",
            authorizerId=token_auth_id,
        )
        apigw_v1.put_method(
            restApiId=api_id, resourceId=root_id, httpMethod="OPTIONS", authorizationType="NONE"
        )
        _deploy(apigw_v1, api_id)

        document = _export(apigw_v1, api_id)
        assert document["components"]["securitySchemes"] == {
            "TokenAuth": {
                "type": "apiKey",
                "name": "Authorization",
                "in": "header",
                "x-amazon-apigateway-authtype": "custom",
            }
        }
        assert document["paths"]["/"]["get"]["security"] == [{"TokenAuth": []}]
        assert "security" not in document["paths"]["/"]["options"]

        document = _export(apigw_v1, api_id, extensions="authorizers")
        assert document["components"]["securitySchemes"]["TokenAuth"]["x-amazon-apigateway-authorizer"] == {
            "type": "token",
            "authorizerUri": _AUTHORIZER_URI,
            "authorizerResultTtlInSeconds": 300,
        }

        document = _export(apigw_v1, api_id, export_type="swagger", extensions="apigateway")
        assert "x-amazon-apigateway-authorizer" in document["securityDefinitions"]["TokenAuth"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigatewayv1_get_export_request_authorizer_with_two_sources(apigw_v1):
    """A REQUEST authorizer with two identity sources uses the name Unused, as the AWS docs show."""
    api_id = apigw_v1.create_rest_api(name="v1-export-request-auth")["id"]
    try:
        root_id = apigw_v1.get_resources(restApiId=api_id)["items"][0]["id"]
        identity_source = "method.request.header.Auth, method.request.querystring.token"
        authorizer_id = apigw_v1.create_authorizer(
            restApiId=api_id,
            name="RequestAuth",
            type="REQUEST",
            authorizerUri=_AUTHORIZER_URI,
            identitySource=identity_source,
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id,
            resourceId=root_id,
            httpMethod="GET",
            authorizationType="CUSTOM",
            authorizerId=authorizer_id,
        )
        _deploy(apigw_v1, api_id)

        scheme = _export(apigw_v1, api_id, extensions="authorizers")["components"]["securitySchemes"]["RequestAuth"]
        assert scheme["name"] == "Unused"
        assert scheme["in"] == "header"
        assert scheme["x-amazon-apigateway-authorizer"]["type"] == "request"
        assert scheme["x-amazon-apigateway-authorizer"]["identitySource"] == identity_source
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigatewayv1_get_export_skips_deleted_authorizer(apigw_v1):
    """A method whose authorizer was deleted is exported without security."""
    api_id = apigw_v1.create_rest_api(name="v1-export-deleted-auth")["id"]
    try:
        root_id = apigw_v1.get_resources(restApiId=api_id)["items"][0]["id"]
        authorizer_id = apigw_v1.create_authorizer(
            restApiId=api_id,
            name="TokenAuth",
            type="TOKEN",
            authorizerUri=_AUTHORIZER_URI,
            identitySource="method.request.header.Authorization",
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id,
            resourceId=root_id,
            httpMethod="GET",
            authorizationType="CUSTOM",
            authorizerId=authorizer_id,
        )
        apigw_v1.delete_authorizer(restApiId=api_id, authorizerId=authorizer_id)
        _deploy(apigw_v1, api_id)

        document = _export(apigw_v1, api_id)
        assert "security" not in document["paths"]["/"]["get"]
        assert "securitySchemes" not in document["components"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_update_stage(apigw_v1):
    """UpdateStage (PATCH) updates stage variables."""
    api_id = apigw_v1.create_rest_api(name="v1-stage-update")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)
    apigw_v1.update_stage(
        restApiId=api_id,
        stageName="dev",
        patchOperations=[
            {"op": "replace", "path": "/variables/myVar", "value": "myVal"},
            {"op": "replace", "path": "/tracingEnabled", "value": "true"},
        ],
    )
    resp = apigw_v1.get_stage(restApiId=api_id, stageName="dev")
    assert resp["variables"]["myVar"] == "myVal"
    assert resp["tracingEnabled"] is True
    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_update_stage_method_settings_wildcard(apigw_v1):
    """UpdateStage paths like ``/*/*/metrics/enabled`` map to ``methodSettings['*/*']`` (Terraform)."""
    api_id = apigw_v1.create_rest_api(name="v1-method-settings")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="local", deploymentId=dep_id)
    apigw_v1.update_stage(
        restApiId=api_id,
        stageName="local",
        patchOperations=[
            {"op": "replace", "path": "/*/*/metrics/enabled", "value": "true"},
            {"op": "replace", "path": "/*/*/logging/loglevel", "value": "INFO"},
        ],
    )
    stage = apigw_v1.get_stage(restApiId=api_id, stageName="local")
    assert "*/*" in stage.get("methodSettings", {})
    ms = stage["methodSettings"]["*/*"]
    assert ms["metricsEnabled"] is True
    assert ms["loggingLevel"] == "INFO"
    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_authorizer_crud(apigw_v1):
    """Authorizer full lifecycle: create, get, update (patch), delete."""
    api_id = apigw_v1.create_rest_api(name="v1-auth-crud")["id"]
    auth = apigw_v1.create_authorizer(
        restApiId=api_id,
        name="my-auth",
        type="TOKEN",
        authorizerUri="arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:auth/invocations",
        identitySource="method.request.header.Authorization",
    )
    auth_id = auth["id"]
    assert auth["name"] == "my-auth"

    got = apigw_v1.get_authorizer(restApiId=api_id, authorizerId=auth_id)
    assert got["id"] == auth_id

    apigw_v1.update_authorizer(
        restApiId=api_id,
        authorizerId=auth_id,
        patchOperations=[{"op": "replace", "path": "/name", "value": "renamed-auth"}],
    )
    got2 = apigw_v1.get_authorizer(restApiId=api_id, authorizerId=auth_id)
    assert got2["name"] == "renamed-auth"

    listed = apigw_v1.get_authorizers(restApiId=api_id)["items"]
    assert any(a["id"] == auth_id for a in listed)

    apigw_v1.delete_authorizer(restApiId=api_id, authorizerId=auth_id)
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_authorizer(restApiId=api_id, authorizerId=auth_id)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_model_crud(apigw_v1):
    """CreateModel, GetModel, DeleteModel lifecycle."""
    api_id = apigw_v1.create_rest_api(name="v1-model-crud")["id"]
    resp = apigw_v1.create_model(
        restApiId=api_id,
        name="MyModel",
        contentType="application/json",
        schema='{"type": "object"}',
    )
    assert resp["name"] == "MyModel"

    got = apigw_v1.get_model(restApiId=api_id, modelName="MyModel")
    assert got["name"] == "MyModel"

    listed = apigw_v1.get_models(restApiId=api_id)["items"]
    assert any(m["name"] == "MyModel" for m in listed)

    apigw_v1.delete_model(restApiId=api_id, modelName="MyModel")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_model(restApiId=api_id, modelName="MyModel")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_update_model(apigw_v1):
    """UpdateModel applies patchOperations. Terraform aws_api_gateway_model
    issues PATCH on description / schema changes; the dispatcher previously
    fell through to 404."""
    api_id = apigw_v1.create_rest_api(name="v1-update-model")["id"]
    apigw_v1.create_model(
        restApiId=api_id,
        name="PatchMe",
        description="initial",
        contentType="application/json",
        schema='{"type": "object"}',
    )
    apigw_v1.update_model(
        restApiId=api_id,
        modelName="PatchMe",
        patchOperations=[{"op": "replace", "path": "/description", "value": "updated"}],
    )
    got = apigw_v1.get_model(restApiId=api_id, modelName="PatchMe")
    assert got["description"] == "updated"
    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_tags(apigw_v1):
    """TagResource, GetTags, UntagResource."""
    api_id = apigw_v1.create_rest_api(name="v1-tags-test")["id"]
    arn = f"arn:aws:apigateway:us-east-1::/restapis/{api_id}"

    apigw_v1.tag_resource(resourceArn=arn, tags={"env": "test", "team": "platform"})
    resp = apigw_v1.get_tags(resourceArn=arn)
    assert resp["tags"]["env"] == "test"
    assert resp["tags"]["team"] == "platform"

    apigw_v1.untag_resource(resourceArn=arn, tagKeys=["env"])
    resp2 = apigw_v1.get_tags(resourceArn=arn)
    assert "env" not in resp2["tags"]
    assert resp2["tags"]["team"] == "platform"

    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_apikey_crud(apigw_v1):
    """ApiKey full lifecycle: create, get, delete."""
    resp = apigw_v1.create_api_key(name="v1-test-key", enabled=True)
    key_id = resp["id"]
    assert resp["name"] == "v1-test-key"
    assert "value" in resp

    got = apigw_v1.get_api_key(apiKey=key_id, includeValue=True)
    assert got["id"] == key_id

    listed = apigw_v1.get_api_keys()["items"]
    assert any(k["id"] == key_id for k in listed)

    apigw_v1.delete_api_key(apiKey=key_id)
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_api_key(apiKey=key_id)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

def test_apigwv1_usage_plan_crud(apigw_v1):
    """UsagePlan full lifecycle: create, get, delete."""
    resp = apigw_v1.create_usage_plan(
        name="v1-plan",
        throttle={"rateLimit": 100, "burstLimit": 200},
        quota={"limit": 10000, "period": "MONTH"},
    )
    plan_id = resp["id"]
    assert resp["name"] == "v1-plan"

    got = apigw_v1.get_usage_plan(usagePlanId=plan_id)
    assert got["id"] == plan_id

    listed = apigw_v1.get_usage_plans()["items"]
    assert any(p["id"] == plan_id for p in listed)

    apigw_v1.delete_usage_plan(usagePlanId=plan_id)
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_usage_plan(usagePlanId=plan_id)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

def test_apigwv1_execute_lambda_proxy(apigw_v1, lam):
    """End-to-end: create API + resource + method + integration + deploy + invoke Lambda."""
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-proxy-{_uuid.uuid4().hex[:8]}"
    code = b"import json\ndef handler(event, context):\n    return {'statusCode': 200, 'body': 'pong'}\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-exec-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="ping",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/ping"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    body = resp.read()
    assert body == b"pong"

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_token_authorizer(apigw_v1, lam):
    """A CUSTOM TOKEN authorizer is invoked on the data path and enforced. (#1345)

    - No identity-source header  -> 401 without invoking the authorizer.
    - Deny policy                -> 403.
    - Authorizer raises Unauthorized -> 401.
    - Allow policy               -> 200, with the returned context (values
      stringified) plus principalId injected into requestContext.authorizer.
    """
    import urllib.error as _urlerr
    import urllib.request as _urlreq
    import uuid as _uuid

    suffix = _uuid.uuid4().hex[:8]
    auth_fn = f"intg-v1-authfn-{suffix}"
    int_fn = f"intg-v1-intfn-{suffix}"

    auth_code = (
        b"def handler(event, context):\n"
        b"    tok = event.get('authorizationToken')\n"
        b"    arn = event['methodArn']\n"
        b"    if tok == 'deny-me':\n"
        b"        return _p('alice', 'Deny', arn, {})\n"
        b"    if tok == 'unauth':\n"
        b"        raise Exception('Unauthorized')\n"
        b"    return _p('alice', 'Allow', arn, {'user': 'alice', 'admin': True, 'count': 3})\n"
        b"def _p(pid, effect, arn, ctx):\n"
        b"    return {'principalId': pid, 'context': ctx, 'policyDocument': {\n"
        b"        'Version': '2012-10-17', 'Statement': [\n"
        b"            {'Action': 'execute-api:Invoke', 'Effect': effect, 'Resource': arn}]}}\n"
    )
    int_code = (
        b"import json\n"
        b"def handler(event, context):\n"
        b"    auth = event.get('requestContext', {}).get('authorizer')\n"
        b"    return {'statusCode': 200, 'body': json.dumps(auth)}\n"
    )

    def _mkfn(name, code):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("index.py", code)
        lam.create_function(
            FunctionName=name, Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/test-role",
            Handler="index.handler", Code={"ZipFile": buf.getvalue()},
        )

    _mkfn(auth_fn, auth_code)
    _mkfn(int_fn, int_code)

    api_id = apigw_v1.create_rest_api(name=f"v1-authz-{suffix}")["id"]
    try:
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root["id"], pathPart="private",
        )["id"]

        auth_uri = (
            f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
            f"arn:aws:lambda:us-east-1:000000000000:function:{auth_fn}/invocations"
        )
        authorizer_id = apigw_v1.create_authorizer(
            restApiId=api_id, name="tok-auth", type="TOKEN",
            authorizerUri=auth_uri,
            identitySource="method.request.header.Authorization",
            authorizerResultTtlInSeconds=0,
        )["id"]

        apigw_v1.put_method(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            authorizationType="CUSTOM", authorizerId=authorizer_id,
        )
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=(
                f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                f"arn:aws:lambda:us-east-1:000000000000:function:{int_fn}/invocations"
            ),
        )
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)

        host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
        url = f"http://{host}/dev/private"

        def _call(token):
            req = _urlreq.Request(url, method="GET")
            req.add_header("Host", host)
            if token is not None:
                req.add_header("Authorization", token)
            try:
                r = _urlreq.urlopen(req)
                return r.status, r.read()
            except _urlerr.HTTPError as e:
                return e.code, e.read()

        # No Authorization header -> 401, authorizer not invoked.
        status, _ = _call(None)
        assert status == 401

        # Deny policy -> 403.
        status, _ = _call("deny-me")
        assert status == 403

        # Authorizer raises "Unauthorized" -> 401.
        status, _ = _call("unauth")
        assert status == 401

        # Allow policy -> 200; context stringified + principalId injected.
        status, body = _call("allow-me")
        assert status == 200
        auth = json.loads(body)
        assert auth is not None
        assert auth["principalId"] == "alice"
        assert auth["user"] == "alice"
        assert auth["admin"] == "true"
        assert auth["count"] == "3"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=auth_fn)
        lam.delete_function(FunctionName=int_fn)


def test_apigwv1_execute_aws_iam_requires_auth_header(apigw_v1, lam):
    """AWS_IAM methods reject requests without an Authorization header (403). (#1345)

    We do not verify the SigV4 signature; only the presence check is enforced.
    """
    import urllib.error as _urlerr
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-iam-{_uuid.uuid4().hex[:8]}"
    code = b"def handler(event, context):\n    return {'statusCode': 200, 'body': 'ok'}\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )

    api_id = apigw_v1.create_rest_api(name=f"v1-iam-{fname}")["id"]
    try:
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root["id"], pathPart="secure",
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            authorizationType="AWS_IAM",
        )
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=(
                f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
            ),
        )
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)

        host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
        url = f"http://{host}/dev/secure"

        req = _urlreq.Request(url, method="GET")
        req.add_header("Host", host)
        try:
            r = _urlreq.urlopen(req)
            status = r.status
        except _urlerr.HTTPError as e:
            status = e.code
        assert status == 403

        req = _urlreq.Request(url, method="GET")
        req.add_header("Host", host)
        req.add_header("Authorization", "AWS4-HMAC-SHA256 Credential=...")
        r = _urlreq.urlopen(req)
        assert r.status == 200
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)


def _signed_rest_get(url, key, secret, *, session=False, header=False, expires=300, skew=0):
    """Status and x-amzn-ErrorType of a GET signed by botocore for execute-api, in its query string by default."""
    import datetime as dt
    import urllib.error
    import urllib.request
    from unittest import mock

    import botocore.auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    token = None
    if session:
        credentials = boto3.client("sts", endpoint_url=_endpoint, aws_access_key_id=key, aws_secret_access_key=secret,
                                   region_name="us-east-1").get_session_token()["Credentials"]
        key, secret, token = credentials["AccessKeyId"], credentials["SecretAccessKey"], credentials["SessionToken"]
    request = AWSRequest(method="GET", url=url)
    signer = botocore.auth.SigV4Auth(Credentials(key, secret, token), "execute-api", "us-east-1") if header else (
        botocore.auth.SigV4QueryAuth(Credentials(key, secret, token), "execute-api", "us-east-1", expires=expires))
    now = botocore.auth.get_current_datetime() + dt.timedelta(seconds=skew)
    with mock.patch.object(botocore.auth, "get_current_datetime", return_value=now):
        signer.add_auth(request)
    prepared = request.prepare()
    try:
        with urllib.request.urlopen(urllib.request.Request(prepared.url, headers=dict(prepared.headers))) as resp:
            return resp.status, None
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("x-amzn-ErrorType", "").split(":")[0]


_MISSING_TOKEN = (403, "MissingAuthenticationTokenException")
_REST_SIGNED_CASES = {  # case: (signing arguments, answer under AUTH=true, answer with AUTH off)
    "presigned": ({}, (200, None), _MISSING_TOKEN),
    "presigned-4-min-ago-expires-60": ({"skew": -240, "expires": 60}, (200, None), _MISSING_TOKEN),
    "presigned-session": ({"session": True}, (200, None), _MISSING_TOKEN),
    "presigned-wrong-secret": ({"secret": "wrong"}, (403, "InvalidSignatureException"), _MISSING_TOKEN),
    "header-signed": ({"header": True}, (200, None), (200, None)),
}


@pytest.mark.auth_contract
@pytest.mark.parametrize("case", list(_REST_SIGNED_CASES))
def test_apigwv1_aws_iam_presigned_call_contract(auth_enabled, iam_user, apigw_v1, case):
    """Under AUTH=true a verified presigned call reaches an AWS_IAM method, as a header-signed one does."""
    api_id = apigw_v1.create_rest_api(name=f"v1-presigned-{_uuid_mod.uuid4().hex[:8]}")["id"]
    try:
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        apigw_v1.put_method(restApiId=api_id, resourceId=root["id"], httpMethod="GET", authorizationType="AWS_IAM")
        apigw_v1.put_integration(restApiId=api_id, resourceId=root["id"], httpMethod="GET", type="MOCK",
                                 requestTemplates={"application/json": '{"statusCode": 200}'})
        apigw_v1.put_method_response(restApiId=api_id, resourceId=root["id"], httpMethod="GET", statusCode="200")
        apigw_v1.put_integration_response(restApiId=api_id, resourceId=root["id"], httpMethod="GET",
                                          statusCode="200")
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["execute-api:Invoke", "sts:GetSessionToken"], "Resource": "*"}]}
        args, strict, permissive = _REST_SIGNED_CASES[case]
        with second_access_key(iam_user(policy=policy)) as (key, secret):
            args = {"key": key, "secret": secret, **args}
            answer = _signed_rest_get(f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/p/",
                                      args.pop("key"), args.pop("secret"), **args)
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
    assert answer == (strict if auth_enabled else permissive)


def _policy_api(policy, region="us-east-1"):
    """A deployed REST API with GET /iam (AWS_IAM) and GET /open (NONE), both MOCK, and *policy*."""
    set_request_region(region)
    data = {"name": f"rp-{_uuid_mod.uuid4().hex[:8]}"}
    if policy:
        data["policy"] = json.dumps(policy)
    api_id = json.loads(apigateway_v1._create_rest_api(data)[2])["id"]
    root_id = next(r["id"] for r in apigateway_v1._resources[api_id].values() if r["path"] == "/")
    for part, auth in (("iam", "AWS_IAM"), ("open", "NONE")):
        resource_id = json.loads(apigateway_v1._create_resource(api_id, root_id, {"pathPart": part})[2])["id"]
        apigateway_v1._put_method(api_id, resource_id, "GET", {"authorizationType": auth})
        apigateway_v1._put_integration(api_id, resource_id, "GET", {
            "type": "MOCK", "requestTemplates": {"application/json": '{"statusCode": 200}'}})
        apigateway_v1._put_method_response(api_id, resource_id, "GET", "200", {})
        apigateway_v1._put_integration_response(api_id, resource_id, "GET", "200", {})
    apigateway_v1._create_deployment(api_id, {"stageName": "s"})
    return api_id


def _invoke(api_id, path, key=None, headers=None):
    """GET /s/<path> through the app, SigV4-signed with *key* or sent unsigned with *headers*."""
    return routed_request(key, "execute-api", "GET", f"/s/{path}", headers=headers,
                          host=f"{api_id}.execute-api.localhost:4566")


def _api_policy(*statements):
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": effect, "Principal": principal, "Action": "execute-api:Invoke", "Resource": "execute-api:/*"}
        for effect, principal in statements]}


_ACCOUNT = {"AWS": "arn:aws:iam::000000000000:root"}
_ALLOW_INVOKE = {"Statement": [{"Effect": "Allow", "Action": "execute-api:Invoke", "Resource": "*"}]}


def test_api_policy_naming_the_user_allows_without_identity_policy(auth):
    key, user = inprocess_iam_user()
    api_id = _policy_api(_api_policy(("Allow", {"AWS": user})))
    assert _invoke(api_id, "iam", key)[0] == 200


def test_api_policy_naming_the_account_needs_an_identity_policy(auth):
    api_id = _policy_api(_api_policy(("Allow", _ACCOUNT)))
    key, _user = inprocess_iam_user()
    assert _invoke(api_id, "iam", key)[0] == 403
    key, _user = inprocess_iam_user(_ALLOW_INVOKE)
    assert _invoke(api_id, "iam", key)[0] == 200


def test_api_policy_deny_beats_an_identity_allow(auth):
    key, user = inprocess_iam_user(_ALLOW_INVOKE)
    api_id = _policy_api(_api_policy(("Allow", _ACCOUNT), ("Deny", {"AWS": user})))
    status, _headers, body = _invoke(api_id, "iam", key)
    assert status == 403
    assert json.loads(body)["message"] == (
        f"User: {user} is not authorized to perform: execute-api:Invoke on resource: "
        f"arn:aws:execute-api:us-east-1:********0000:{api_id}/s/GET/iam "
        "with an explicit deny in a resource-based policy")


def test_api_policy_applies_to_a_call_signed_for_another_region(auth):
    key, user = inprocess_iam_user(_ALLOW_INVOKE)
    try:
        api_id = _policy_api(_api_policy(("Allow", _ACCOUNT), ("Deny", {"AWS": user})), region="eu-west-1")
    finally:
        set_request_region("us-east-1")
    assert _invoke(api_id, "iam", key)[0] == 403


def test_api_policy_applies_to_an_unsigned_call_on_a_method_without_authorization(auth):
    api_id = _policy_api(_api_policy(("Allow", _ACCOUNT)))
    status, headers, body = _invoke(api_id, "open")
    assert (status, headers["x-amzn-errortype"]) == (403, "AccessDeniedException")
    assert json.loads(body)["Message"] == (
        "User: anonymous is not authorized to perform: execute-api:Invoke on resource: "
        f"arn:aws:execute-api:us-east-1:********0000:{api_id}/s/GET/open "
        "because no resource-based policy allows the execute-api:Invoke action")
    assert _invoke(_policy_api(_api_policy(("Allow", "*"))), "open")[0] == 200
    assert _invoke(_policy_api(None), "open")[0] == 200


def test_api_policy_treats_a_bearer_token_on_a_method_without_authorization_as_anonymous(auth):
    api_id = _policy_api(_api_policy(("Allow", _ACCOUNT)))
    assert _invoke(api_id, "open", headers={"authorization": "Bearer abc.def.ghi"})[0] == 403


@contextlib.contextmanager
def _contract_signing_credentials(user):
    """A second access key of an ``iam_user`` for raw SigV4 calls, deleted before the fixture's cleanup."""
    from botocore.credentials import Credentials

    admin = make_client("iam")
    key = admin.create_access_key(UserName=user.name)["AccessKey"]
    try:
        yield Credentials(key["AccessKeyId"], key["SecretAccessKey"])
    finally:
        admin.delete_access_key(UserName=user.name, AccessKeyId=key["AccessKeyId"])


def _contract_invoke(api_id, path, credentials=None):
    """GET /s/<path> of a deployed API over HTTP, SigV4-signed with *credentials* unless None."""
    import urllib.error
    import urllib.request

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest

    host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
    request = AWSRequest("GET", f"http://{host}/s/{path}", headers={"host": host})
    if credentials:
        SigV4Auth(credentials, "execute-api", "us-east-1").add_auth(request)
    try:
        with urllib.request.urlopen(urllib.request.Request(
                request.url, headers=dict(request.headers.items()), method="GET"), timeout=10) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


@pytest.mark.auth_contract
def test_api_policy_signed_call_on_a_method_without_authorization_contract(auth_enabled, iam_user, apigw_v1):
    """A signed call to a NONE method meets the REST API policy as anonymous, even by the user it allows."""
    user = iam_user(policy=_ALLOW_INVOKE)
    api_id = apigw_v1.create_rest_api(
        name=f"auth-none-{_uuid_mod.uuid4().hex[:8]}", policy=json.dumps(_api_policy(("Allow", {"AWS": user.arn}))),
    )["id"]
    try:
        root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        for part, authorization in (("iam", "AWS_IAM"), ("open", "NONE")):
            resource_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart=part)["id"]
            method = {"restApiId": api_id, "resourceId": resource_id, "httpMethod": "GET"}
            apigw_v1.put_method(**method, authorizationType=authorization)
            apigw_v1.put_integration(
                **method, type="MOCK", requestTemplates={"application/json": '{"statusCode": 200}'})
            apigw_v1.put_method_response(**method, statusCode="200")
            apigw_v1.put_integration_response(**method, statusCode="200")
        apigw_v1.create_deployment(restApiId=api_id, stageName="s")
        with _contract_signing_credentials(user) as credentials:
            assert _contract_invoke(api_id, "iam", credentials)[0] == 200
            for signer in (credentials, None):
                status, headers, body = _contract_invoke(api_id, "open", signer)
                if auth_enabled:
                    assert (status, headers.get("x-amzn-ErrorType")) == (403, "AccessDeniedException")
                    assert json.loads(body)["Message"].startswith(
                        "User: anonymous is not authorized to perform: execute-api:Invoke")
                else:
                    assert status == 200
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def _account_client(service, account):
    """A client whose 12-digit access key selects the MiniStack account."""
    return boto3.client(service, endpoint_url=_endpoint, aws_access_key_id=account,
                        aws_secret_access_key="test", region_name="us-east-1")


def _mock_ping_api(apigw, authorization):
    """A REST API deployed to stage ``s`` whose GET /ping answers 200 {"pong": true} from a MOCK."""
    api_id = apigw.create_rest_api(name=f"any-caller-{_uuid_mod.uuid4().hex[:8]}")["id"]
    root_id = next(r["id"] for r in apigw.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw.create_resource(restApiId=api_id, parentId=root_id, pathPart="ping")["id"]
    method = {"restApiId": api_id, "resourceId": resource_id, "httpMethod": "GET"}
    apigw.put_method(**method, authorizationType=authorization)
    apigw.put_integration(**method, type="MOCK", requestTemplates={"application/json": '{"statusCode": 200}'})
    apigw.put_method_response(**method, statusCode="200")
    apigw.put_integration_response(**method, statusCode="200",
                                   responseTemplates={"application/json": '{"pong": true}'})
    apigw.create_deployment(restApiId=api_id, stageName="s")
    return api_id


def _http_get(api_id, path, headers):
    """GET /s/<path> of a deployed API over HTTP with *headers*, unsigned."""
    import urllib.error
    import urllib.request

    host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
    request = urllib.request.Request(f"http://{host}/s/{path}", headers={"Host": host, **headers}, method="GET")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


@pytest.mark.auth_contract
def test_apigwv1_method_without_authorization_answers_any_caller_account_contract(auth_enabled):
    """A REST API in another account answers an unsigned call (capture A1) and one carrying another
    account's Authorization header (capture A2): AWS answered 200 {"pong": true} to both."""
    owner = _account_client("apigateway", "111122223333")
    api_id = _mock_ping_api(owner, "NONE")
    other_account = ("AWS4-HMAC-SHA256 Credential=444455556666/20260101/us-east-1/execute-api/aws4_request, "
                     "SignedHeaders=host, Signature=0")
    try:
        for headers in ({}, {"Authorization": other_account}):
            status, body = _http_get(api_id, "ping", headers)
            assert (status, json.loads(body)) == (200, {"pong": True}), (headers, body)
    finally:
        owner.delete_rest_api(restApiId=api_id)


@contextlib.contextmanager
def _other_account_user(account):
    """``(credentials, ARN)`` of an IAM user in *account* allowed to invoke any API; deleted on exit."""
    from botocore.credentials import Credentials

    iam = _account_client("iam", account)
    name = f"other-account-{_uuid_mod.uuid4().hex[:8]}"
    arn = iam.create_user(UserName=name)["User"]["Arn"]
    iam.put_user_policy(UserName=name, PolicyName="invoke", PolicyDocument=json.dumps(_ALLOW_INVOKE))
    key = iam.create_access_key(UserName=name)["AccessKey"]
    try:
        yield Credentials(key["AccessKeyId"], key["SecretAccessKey"]), arn
    finally:
        iam.delete_access_key(UserName=name, AccessKeyId=key["AccessKeyId"])
        iam.delete_user_policy(UserName=name, PolicyName="invoke")
        iam.delete_user(UserName=name)


@pytest.mark.auth_contract
def test_apigwv1_method_without_authorization_answers_another_accounts_user_contract(auth_enabled):
    """A call signed by an IAM user of another account reaches a method without authorization
    (capture A3: AWS answered 200 {"pong": true}); its valid key is checked in its own account."""
    owner = _account_client("apigateway", "111122223333")
    api_id = _mock_ping_api(owner, "NONE")
    try:
        with _other_account_user("444455556666") as (credentials, _arn):
            status, _headers, body = _contract_invoke(api_id, "ping", credentials)
        assert (status, json.loads(body)) == (200, {"pong": True}), body
    finally:
        owner.delete_rest_api(restApiId=api_id)


@pytest.mark.auth_contract
def test_apigwv1_aws_iam_method_of_another_account_contract(auth_enabled):
    """An AWS_IAM method of another account with no REST API policy refuses the caller under AUTH=true
    (capture A4: 403 AccessDeniedException {"Message": "User: <caller> is not authorized to access this resource"})."""
    owner = _account_client("apigateway", "111122223333")
    api_id = _mock_ping_api(owner, "AWS_IAM")
    try:
        with _other_account_user("444455556666") as (credentials, arn):
            status, headers, body = _contract_invoke(api_id, "ping", credentials)
        if auth_enabled:
            assert (status, headers.get("x-amzn-ErrorType")) == (403, "AccessDeniedException"), body
            assert json.loads(body) == {"Message": f"User: {arn} is not authorized to access this resource"}
        else:
            assert (status, json.loads(body)) == (200, {"pong": True}), body
    finally:
        owner.delete_rest_api(restApiId=api_id)


@pytest.mark.auth_contract
def test_apigwv1_aws_iam_method_allowed_to_another_account_by_api_policy_contract(auth_enabled):
    """A REST API policy allowing another account lets its user call an AWS_IAM method
    (capture A5: AWS answered 200 {"pong": true})."""
    owner = _account_client("apigateway", "111122223333")
    api_id = _mock_ping_api(owner, "AWS_IAM")
    owner.update_rest_api(restApiId=api_id, patchOperations=[{
        "op": "replace", "path": "/policy",
        "value": json.dumps(_api_policy(("Allow", {"AWS": "arn:aws:iam::444455556666:root"})))}])
    owner.create_deployment(restApiId=api_id, stageName="s")
    try:
        with _other_account_user("444455556666") as (credentials, _arn):
            status, _headers, body = _contract_invoke(api_id, "ping", credentials)
        assert (status, json.loads(body)) == (200, {"pong": True}), body
    finally:
        owner.delete_rest_api(restApiId=api_id)


def test_apigwv1_execute_lambda_proxy_multi_value_headers(apigw_v1, lam):
    """Payload format 1.0 `multiValueHeaders` yields one header line per value.

    Real APIGW v1 carries multi-value headers (notably Set-Cookie) in
    `multiValueHeaders`; each value must reach the wire as a separate header.
    """
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-mvh-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    return {\n"
        b"        'statusCode': 200,\n"
        b"        'multiValueHeaders': {'Set-Cookie': ['a=1; Path=/', 'b=2; Path=/']},\n"
        b"        'body': 'ok',\n"
        b"    }\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-mvh-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="cookie",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/cookie"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    assert (resp.headers.get_all("Set-Cookie") or []) == ["a=1; Path=/", "b=2; Path=/"]

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_lambda_proxy_mvh_wins_case_insensitive(apigw_v1, lam):
    """Case-insensitive collision between `headers` and `multiValueHeaders`.

    Per AWS docs: "If the same key-value pair is specified in both, only the
    values from `multiValueHeaders` will appear in the merged list." HTTP
    headers are case-insensitive, so `Set-Cookie` in `headers` plus
    `set-cookie` in `multiValueHeaders` must NOT both ship — only the MVH
    values win.
    """
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-mvh-case-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    return {\n"
        b"        'statusCode': 200,\n"
        b"        'headers': {'Set-Cookie': 'should-be-dropped=1; Path=/'},\n"
        b"        'multiValueHeaders': {'set-cookie': ['a=1; Path=/', 'b=2; Path=/']},\n"
        b"        'body': 'ok',\n"
        b"    }\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-mvh-case-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="cookie",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/cookie"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    set_cookies = resp.headers.get_all("Set-Cookie") or []
    # Only MVH values ship; the scalar `Set-Cookie` from `headers` is dropped.
    assert set_cookies == ["a=1; Path=/", "b=2; Path=/"]
    # And the scalar value is not somewhere else in the response.
    assert all("should-be-dropped" not in c for c in set_cookies)

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_lambda_proxy_header_case_override(apigw_v1, lam):
    """A lowercase `content-type` overrides the default, not duplicates it.

    Follow-up to #750: the multiValueHeaders merge there case-folds collisions,
    but a plain-`headers` `content-type` vs the seeded default `Content-Type`
    was still emitted twice. HTTP field names are case-insensitive (RFC 9110
    §5.1), so the function's header must win as a single header.
    """
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-ctcase-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    return {\n"
        b"        'statusCode': 200,\n"
        b"        'headers': {'content-type': 'text/plain'},\n"
        b"        'body': 'ok',\n"
        b"    }\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-ctcase-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="ct",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/ct"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    # Exactly one Content-Type, and it's the Lambda's value (not the default).
    assert (resp.headers.get_all("Content-Type") or []) == ["text/plain"]

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


def _deploy_custom_integration_api(
    apigw_v1, lam, fname, code, path_part,
    *, integration_type="AWS", with_integration_response=True,
):
    """Deploy a REST API whose GET method integrates a freshly created Lambda.

    Defaults to the non-proxy `AWS` integration with the default (empty
    selectionPattern) integration response. `integration_type="AWS_PROXY"` and
    `with_integration_response=False` cover the two contrasting cases.
    Returns (api_id, url)."""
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

    api_id = apigw_v1.create_rest_api(name=f"v1-custom-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart=path_part,
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type=integration_type,
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    if with_integration_response:
        apigw_v1.put_integration_response(
            restApiId=api_id,
            resourceId=resource_id,
            httpMethod="GET",
            statusCode="200",
            selectionPattern="",
        )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/{path_part}"
    return api_id, url


def test_apigwv1_execute_lambda_custom_returns_raw_output(apigw_v1, lam):
    """A non-proxy (custom) `AWS` integration returns the handler output verbatim.

    Unlike AWS_PROXY there is no `{statusCode, headers, body}` envelope to
    interpret: the return value IS the response body, serialized as JSON, and
    the status comes from the integration response (200). A handler that
    happens to return a `statusCode` key ships that key to the client inside
    the body — it must NOT be promoted to the HTTP status.
    """
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-custom-raw-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    return {'statusCode': 418, 'body': 'x', 'nested': {'ok': True}}\n"
    )
    api_id, url = _deploy_custom_integration_api(apigw_v1, lam, fname, code, "custom")
    try:
        req = _urlreq.Request(url, method="GET")
        req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
        resp = _urlreq.urlopen(req)
        # The handler's `statusCode` is data, not the HTTP status.
        assert resp.status == 200
        assert resp.headers.get("Content-Type") == "application/json"
        assert json.loads(resp.read()) == {"statusCode": 418, "body": "x", "nested": {"ok": True}}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_lambda_custom_function_error_passes_through_200(apigw_v1, lam):
    """A standard Lambda error on a non-proxy integration is returned through the
    default (200) integration response with the raw error document as the body.

    AWS only maps a Lambda error to a 5xx when an integration-response
    selectionPattern matches it; with none configured — the only shape modeled —
    the error is "returned as 200 OK by default"
    (https://docs.aws.amazon.com/apigateway/latest/developerguide/handle-errors-in-lambda-integration.html)."""
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-custom-err-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    raise RuntimeError('kaboom')\n"
    )
    api_id, url = _deploy_custom_integration_api(apigw_v1, lam, fname, code, "boom")
    try:
        req = _urlreq.Request(url, method="GET")
        req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
        resp = _urlreq.urlopen(req)
        assert resp.status == 200
        body = json.loads(resp.read())
        # The standard Lambda error document is passed through as the body,
        # rather than being hidden behind a generic gateway message.
        assert body.get("errorMessage") == "kaboom"
        assert "errorType" in body
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_lambda_custom_without_integration_responses_is_200(
    apigw_v1, lam
):
    """A method with no integrationResponses at all still answers 200.

    put_integration_response is optional, and a method that never called it has
    nothing to select a status from. AWS answers 200; the status lookup must
    fall back rather than fail or invent one from the payload.
    """
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-custom-noresp-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    return {'statusCode': 418, 'body': 'x'}\n"
    )
    api_id, url = _deploy_custom_integration_api(
        apigw_v1, lam, fname, code, "noresp", with_integration_response=False,
    )
    try:
        req = _urlreq.Request(url, method="GET")
        req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
        resp = _urlreq.urlopen(req)
        assert resp.status == 200
        assert json.loads(resp.read()) == {"statusCode": 418, "body": "x"}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_lambda_proxy_envelope_still_interpreted(apigw_v1, lam):
    """The AWS_PROXY contract is untouched by the non-proxy split.

    The same handler payload that a custom integration must return verbatim is
    a response envelope here: `statusCode` becomes the HTTP status and `body`
    becomes the body. Pinned against the identical handler so a future change
    to the shared event builder or the type dispatch cannot quietly swap the
    two contracts.
    """
    import urllib.error as _urlerr
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-proxy-pin-{_uuid.uuid4().hex[:8]}"
    code = (
        b"def handler(event, context):\n"
        b"    return {'statusCode': 418, 'body': 'x'}\n"
    )
    api_id, url = _deploy_custom_integration_api(
        apigw_v1, lam, fname, code, "proxypin", integration_type="AWS_PROXY",
    )
    try:
        req = _urlreq.Request(url, method="GET")
        req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
        with pytest.raises(_urlerr.HTTPError) as exc:
            _urlreq.urlopen(req)
        assert exc.value.code == 418
        assert exc.value.read() == b"x"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_lambda_proxy_binary_media_types(apigw_v1, lam):
    """REST API (v1) binary support keyed off `binaryMediaTypes`.

    Verified against real AWS: a request body whose Content-Type matches a
    configured binaryMediaType is delivered base64 (isBase64Encoded=true); a
    base64 response body is decoded only when the request Accept also matches.
    """
    import base64 as _b64
    import hashlib
    import json as _json
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-binmedia-{_uuid.uuid4().hex[:8]}"
    code = (
        b"import json, base64, hashlib\n"
        b"def handler(event, context):\n"
        b"    qs = event.get('queryStringParameters') or {}\n"
        b"    if qs.get('mode') == 'resp':\n"
        b"        return {'statusCode': 200, 'isBase64Encoded': True,\n"
        b"                'headers': {'Content-Type': 'application/octet-stream'},\n"
        b"                'body': base64.b64encode(bytes(range(8))).decode('ascii')}\n"
        b"    b = event.get('body'); isb = bool(event.get('isBase64Encoded'))\n"
        b"    if b is None: raw = b''\n"
        b"    elif isb: raw = base64.b64decode(b)\n"
        b"    else: raw = b.encode('utf-8', 'surrogateescape')\n"
        b"    return {'statusCode': 200, 'headers': {'Content-Type': 'application/json'},\n"
        b"            'body': json.dumps({'isB64': isb, 'sha': hashlib.sha256(raw).hexdigest()})}\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )

    api_id = apigw_v1.create_rest_api(
        name=f"v1-binmedia-{fname}", binaryMediaTypes=["application/octet-stream"],
    )["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id, parentId=root["id"], pathPart="echo",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id, resourceId=resource_id, httpMethod="ANY", authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod="ANY",
        type="AWS_PROXY", integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    base = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/echo"
    host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"

    # Request: Content-Type matches binaryMediaTypes -> base64-encoded body.
    payload = bytes(range(256))
    req = _urlreq.Request(base, data=payload, method="POST")
    req.add_header("Host", host)
    req.add_header("Content-Type", "application/octet-stream")
    got = _json.loads(_urlreq.urlopen(req).read())
    assert got["isB64"] is True
    assert got["sha"] == hashlib.sha256(payload).hexdigest()

    # Request: Content-Type does NOT match -> UTF-8 string.
    req2 = _urlreq.Request(base, data=b'{"x":1}', method="POST")
    req2.add_header("Host", host)
    req2.add_header("Content-Type", "application/json")
    assert _json.loads(_urlreq.urlopen(req2).read())["isB64"] is False

    # Response: Accept matches binaryMediaTypes -> base64 decoded to raw bytes.
    req3 = _urlreq.Request(base + "?mode=resp", method="GET")
    req3.add_header("Host", host)
    req3.add_header("Accept", "application/octet-stream")
    assert _urlreq.urlopen(req3).read() == bytes(range(8))

    # Response: Accept does NOT match -> literal base64 string passed through.
    req4 = _urlreq.Request(base + "?mode=resp", method="GET")
    req4.add_header("Host", host)
    req4.add_header("Accept", "application/json")
    assert _urlreq.urlopen(req4).read() == _b64.b64encode(bytes(range(8)))

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


@pytest.mark.skipif(not shutil.which("curl"), reason="provided bootstrap uses curl for Runtime API")
def test_apigwv1_execute_lambda_proxy_provided_runtime(apigw_v1, lam):
    """execute-api AWS_PROXY must run provided.* zips via lambda_svc (Go/terraform parity)."""
    import urllib.request as _urlreq
    import uuid as _uuid

    bootstrap_script = (
        "#!/bin/sh\n"
        'RUNTIME_API="${AWS_LAMBDA_RUNTIME_API}"\n'
        "while true; do\n"
        '  RESP=$(curl -s -D /tmp/hdr '
        '"http://${RUNTIME_API}/2018-06-01/runtime/invocation/next")\n'
        '  REQUEST_ID=$(grep -i "Lambda-Runtime-Aws-Request-Id" /tmp/hdr '
        '| tr -d "\\r" | cut -d" " -f2)\n'
        '  curl -s -X POST '
        '"http://${RUNTIME_API}/2018-06-01/runtime/invocation/${REQUEST_ID}/response" '
        "-d '{\"statusCode\":200,\"body\":\"from-provided-bootstrap\"}'\n"
        "done\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("bootstrap")
        info.external_attr = 0o755 << 16
        zf.writestr(info, bootstrap_script)

    fname = f"intg-v1-provided-{_uuid.uuid4().hex[:8]}"
    lam.create_function(
        FunctionName=fname,
        Runtime="provided.al2023",
        Handler="bootstrap",
        Code={"ZipFile": buf.getvalue()},
        Role="arn:aws:iam::000000000000:role/test-role",
        Timeout=30,
    )

    api_id = apigw_v1.create_rest_api(name=f"v1-provided-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="hit",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=(
            "arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
            f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
        ),
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/hit"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req, timeout=60)
    assert resp.status == 200
    assert resp.read() == b"from-provided-bootstrap"

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


def test_apigwv1_execute_path_params(apigw_v1, lam):
    """Path parameter {userId} is passed correctly in event['pathParameters']."""
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"intg-v1-params-{_uuid.uuid4().hex[:8]}"
    code = (
        b"import json\n"
        b"def handler(event, context):\n"
        b"    uid = (event.get('pathParameters') or {}).get('userId', 'missing')\n"
        b"    return {'statusCode': 200, 'body': uid}\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-params-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    users_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="users",
    )["id"]
    user_id_res = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=users_id,
        pathPart="{userId}",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=user_id_res,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=user_id_res,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="v1", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/v1/users/alice123"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    assert resp.read() == b"alice123"

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)

def test_apigwv1_literal_sibling_wins_over_param_registered_first(apigw_v1, lam):
    """A literal segment must resolve to its own method even when a {param}
    sibling under the same parent was created first (#970). AWS routes by
    specificity (literal > {param}), not by resource-creation order, so the
    literal path must not be shadowed into a 405."""
    import urllib.request as _urlreq
    import uuid as _uuid

    def _make_fn(label):
        fname = f"intg-v1-{label}-{_uuid.uuid4().hex[:8]}"
        code = (
            b"def handler(event, context):\n"
            b"    return {'statusCode': 200, 'body': '" + label.encode() + b"'}\n"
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
        return fname

    get_fn = _make_fn("getuser")
    verify_fn = _make_fn("verify")

    api_id = apigw_v1.create_rest_api(name=f"v1-precedence-{_uuid.uuid4().hex[:8]}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    users_id = apigw_v1.create_resource(restApiId=api_id, parentId=root["id"], pathPart="users")["id"]

    def _wire(parent, path_part, http_method, fname):
        rid = apigw_v1.create_resource(restApiId=api_id, parentId=parent, pathPart=path_part)["id"]
        apigw_v1.put_method(restApiId=api_id, resourceId=rid, httpMethod=http_method, authorizationType="NONE")
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=rid, httpMethod=http_method,
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
        )

    # {id} registered BEFORE the literal sibling — the order that triggered #970.
    _wire(users_id, "{id}", "GET", get_fn)
    _wire(users_id, "verifyUserEmail", "POST", verify_fn)

    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="v1", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/v1/users/verifyUserEmail"
    req = _urlreq.Request(url, method="POST", data=b"{}")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    assert resp.read() == b"verify"

    # The {param} sibling still resolves for its own path.
    url2 = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/v1/users/alice123"
    req2 = _urlreq.Request(url2, method="GET")
    req2.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp2 = _urlreq.urlopen(req2)
    assert resp2.status == 200
    assert resp2.read() == b"getuser"

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=get_fn)
    lam.delete_function(FunctionName=verify_fn)

def test_apigwv1_execute_mock_integration(apigw_v1):
    """MOCK integration returns fixed JSON from integration response template."""
    import urllib.request as _urlreq

    api_id = apigw_v1.create_rest_api(name="v1-mock-test")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="mock",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="MOCK",
        integrationHttpMethod="GET",
        uri="",
        requestTemplates={"application/json": '{"statusCode": 200}'},
    )
    apigw_v1.put_method_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        statusCode="200",
    )
    apigw_v1.put_integration_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        statusCode="200",
        selectionPattern="",
        responseTemplates={"application/json": '{"mocked": true}'},
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/mock"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    body = json.loads(resp.read())
    assert body["mocked"] is True

    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_execute_missing_resource_403(apigw_v1):
    """Request to a non-existent path returns 403 Missing Authentication Token —
    real API Gateway (REST) treats an unsupported resource as
    MISSING_AUTHENTICATION_TOKEN (403), not 404."""
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    api_id = apigw_v1.create_rest_api(name="v1-missing-resource")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/nonexistent"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    try:
        _urlreq.urlopen(req)
        assert False, "Expected 403"
    except _urlerr.HTTPError as e:
        assert e.code == 403

    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_http_proxy_does_not_block_parallel_ddb(monkeypatch):
    import asyncio

    from ministack.services import apigateway as apigw_mod
    from ministack.services import apigateway_v1 as apigw_v1_mod
    from ministack.services import dynamodb as ddb_mod

    def _slow_urlopen(_request_or_url, _timeout_seconds):
        time.sleep(0.4)
        return 200, {"Content-Type": "application/json"}, b"{}"

    # _urlopen_async lives on apigateway and is reused by v1; patch the sync
    # helper there so both v1 and v2 tests target the same offload point.
    monkeypatch.setattr(apigw_mod, "_urlopen_sync", _slow_urlopen)

    async def _run():
        slow_call = asyncio.create_task(
            apigw_v1_mod._invoke_http_proxy_v1(
                {"uri": "http://example.test"},
                "/slow",
                "GET",
                {},
                None,
                {},
            )
        )
        await asyncio.sleep(0.05)
        started = time.perf_counter()
        status, _, _ = await ddb_mod.handle_request(
            "POST",
            "/",
            {"x-amz-target": "DynamoDB_20120810.ListTables"},
            b"{}",
            {},
        )
        elapsed = time.perf_counter() - started
        await slow_call
        return status, elapsed

    status, elapsed = asyncio.run(_run())
    assert status == 200
    assert elapsed < 0.2, f"Parallel DDB request was delayed for {elapsed:.2f}s"


def test_apigwv1_http_proxy_substitutes_path_params_and_forwards_query(monkeypatch):
    """HTTP_PROXY uses the substituted integration URI as the upstream URL."""
    import asyncio

    from ministack.services import apigateway_v1 as apigw_v1_mod

    captured = {}

    def _capture(req, _timeout_seconds):
        captured["url"] = req.full_url
        return 200, {"Content-Type": "application/json"}, b'{"ok": true}'

    monkeypatch.setattr(apigw_v1_mod, "_open_http_proxy", _capture)

    status, _headers, body = apigw_v1_mod._create_rest_api({"name": "qa-v1-httpproxy-subst"})
    assert status == 201
    api_id = json.loads(body)["id"]

    try:
        status, _headers, body = apigw_v1_mod._get_resources(api_id, {})
        assert status == 200
        root = next(r for r in json.loads(body)["item"] if r["path"] == "/")

        status, _headers, body = apigw_v1_mod._create_resource(
            api_id,
            root["id"],
            {"pathPart": "things"},
        )
        assert status == 201
        things = json.loads(body)

        status, _headers, body = apigw_v1_mod._create_resource(
            api_id,
            things["id"],
            {"pathPart": "{thingId}"},
        )
        assert status == 201
        thing = json.loads(body)

        status, _headers, _body = apigw_v1_mod._put_method(
            api_id,
            thing["id"],
            "GET",
            {
                "authorizationType": "NONE",
                "requestParameters": {"method.request.path.thingId": True},
            },
        )
        assert status == 201

        status, _headers, _body = apigw_v1_mod._put_integration(
            api_id,
            thing["id"],
            "GET",
            {
                "type": "HTTP_PROXY",
                "httpMethod": "GET",
                "uri": "http://upstream.test/items/{thingId}",
                "requestParameters": {"integration.request.path.thingId": "method.request.path.thingId"},
            },
        )
        assert status == 201

        status, _headers, _body = apigw_v1_mod._create_deployment(api_id, {"stageName": "test"})
        assert status == 201

        status, _headers, _body = asyncio.run(
            apigw_v1_mod.handle_execute(
                api_id,
                "test",
                "GET",
                "/things/abc-123",
                {"host": "test"},
                b"",
                {"limit": ["10"]},
            )
        )

        assert status == 200
        assert captured["url"] == "http://upstream.test/items/abc-123?limit=10"

    finally:
        apigw_v1_mod._delete_rest_api(api_id)


def test_apigwv1_http_proxy_timeout_is_configurable(monkeypatch):
    """`_timeout_from_env` honours the env var and falls back on bad input.
    Tested directly instead of via importlib.reload so the suite-wide
    apigateway_v1 module state is not rebuilt mid-run."""
    from ministack.services.apigateway import _timeout_from_env

    monkeypatch.setenv("MINISTACK_APIGW_PROXY_TIMEOUT_SECONDS", "55")
    assert _timeout_from_env("MINISTACK_APIGW_PROXY_TIMEOUT_SECONDS", 30.0) == 55.0
    monkeypatch.setenv("MINISTACK_APIGW_PROXY_TIMEOUT_SECONDS", "not-a-number")
    assert _timeout_from_env("MINISTACK_APIGW_PROXY_TIMEOUT_SECONDS", 30.0) == 30.0
    monkeypatch.setenv("MINISTACK_APIGW_PROXY_TIMEOUT_SECONDS", "0")
    assert _timeout_from_env("MINISTACK_APIGW_PROXY_TIMEOUT_SECONDS", 30.0) == 30.0


@contextlib.contextmanager
def _slow_upstream(delay_seconds, trickle=False):
    """An HTTP backend that answers after `delay_seconds`. With `trickle` it
    sends the headers at once and one body byte every 0.2s for that long."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = b'{"slow": true}'
            if trickle:
                count = int(delay_seconds / 0.2)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(count))
                self.end_headers()
                try:
                    for _ in range(count):
                        self.wfile.write(b" ")
                        self.wfile.flush()
                        time.sleep(0.2)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            time.sleep(delay_seconds)
            try:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/slow"
    finally:
        server.shutdown()
        server.server_close()


def _http_proxy_api(apigw_v1, uri, **integration_args):
    """A REST API whose GET /slow is an HTTP_PROXY to `uri`, deployed to `test`."""
    api_id = apigw_v1.create_rest_api(name=f"v1-proxy-timeout-{_uuid_mod.uuid4().hex[:8]}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(restApiId=api_id, parentId=root["id"], pathPart="slow")["id"]
    apigw_v1.put_method(restApiId=api_id, resourceId=resource_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod="GET",
        type=integration_args.pop("type", "HTTP_PROXY"), integrationHttpMethod="GET", uri=uri, **integration_args,
    )
    apigw_v1.create_deployment(restApiId=api_id, stageName="test")
    return api_id, resource_id


def _invoke_slow(api_id):
    """(status, headers, body, elapsed seconds) of GET /test/slow."""
    import urllib.error as _urlerr

    host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
    req = urllib.request.Request(f"http://{host}/test/slow", method="GET")
    req.add_header("Host", host)
    started = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return resp.status, resp.headers, resp.read(), time.monotonic() - started
    except _urlerr.HTTPError as e:
        return e.code, e.headers, e.read(), time.monotonic() - started


def test_apigwv1_http_proxy_waits_for_the_integration_timeout(apigw_v1):
    """A backend slower than 30s still answers when timeoutInMillis allows it."""
    with _slow_upstream(35) as uri:
        api_id, _ = _http_proxy_api(apigw_v1, uri, timeoutInMillis=60000)
        try:
            status, _headers, body, elapsed = _invoke_slow(api_id)
        finally:
            apigw_v1.delete_rest_api(restApiId=api_id)
    assert status == 200, body
    assert json.loads(body) == {"slow": True}
    assert elapsed >= 35


def test_apigwv1_http_proxy_past_the_integration_timeout_answers_504(apigw_v1):
    """INTEGRATION_TIMEOUT: 504 {"message": "Endpoint request timed out"}, at timeoutInMillis."""
    with _slow_upstream(6) as uri:
        api_id, _ = _http_proxy_api(apigw_v1, uri, timeoutInMillis=1000)
        try:
            status, headers, body, elapsed = _invoke_slow(api_id)
        finally:
            apigw_v1.delete_rest_api(restApiId=api_id)
    assert status == 504
    assert json.loads(body) == {"message": "Endpoint request timed out"}
    assert headers["Content-Type"] == "application/json"
    assert headers["x-amzn-RequestId"]
    assert elapsed < 4


def test_apigwv1_http_proxy_timeout_bounds_the_whole_response(apigw_v1):
    """A backend that keeps sending bytes past timeoutInMillis still times out."""
    with _slow_upstream(6, trickle=True) as uri:
        api_id, _ = _http_proxy_api(apigw_v1, uri, timeoutInMillis=1000)
        try:
            status, _headers, body, elapsed = _invoke_slow(api_id)
        finally:
            apigw_v1.delete_rest_api(restApiId=api_id)
    assert status == 504
    assert json.loads(body) == {"message": "Endpoint request timed out"}
    assert elapsed < 4


def test_apigwv1_http_proxy_timeout_set_by_update_integration(apigw_v1):
    """UpdateIntegration's string patch value is the timeout the data plane uses."""
    with _slow_upstream(6) as uri:
        api_id, resource_id = _http_proxy_api(apigw_v1, uri)
        try:
            apigw_v1.update_integration(
                restApiId=api_id, resourceId=resource_id, httpMethod="GET",
                patchOperations=[{"op": "replace", "path": "/timeoutInMillis", "value": "1000"}],
            )
            assert apigw_v1.get_integration(
                restApiId=api_id, resourceId=resource_id, httpMethod="GET")["timeoutInMillis"] == 1000
            apigw_v1.create_deployment(restApiId=api_id, stageName="test")
            status, _headers, body, elapsed = _invoke_slow(api_id)
        finally:
            apigw_v1.delete_rest_api(restApiId=api_id)
    assert status == 504
    assert json.loads(body) == {"message": "Endpoint request timed out"}
    assert elapsed < 4


def test_apigwv1_http_proxy_unreachable_backend_is_not_a_timeout(apigw_v1):
    """A refused connection stays API_CONFIGURATION_ERROR (500), not 504."""
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    api_id, _ = _http_proxy_api(apigw_v1, f"http://127.0.0.1:{port}/slow", timeoutInMillis=5000)
    try:
        status, _headers, body, _elapsed = _invoke_slow(api_id)
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
    assert status == 500
    assert json.loads(body) == {"message": "Internal server error"}


@contextlib.contextmanager
def _echo_upstream(chunked=False, extra=()):
    """An HTTP/1.1 backend answering /<status> with the request headers it received. Its own
    response headers are the ones a Lambda function URL sent API Gateway on AWS."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            status = int(self.path.strip("/"))
            body = json.dumps({k.lower(): v for k, v in self.headers.items()}).encode()
            self.send_response_only(status)
            self.send_header("Date", "Mon, 14 Dec 2026 20:09:09 GMT")
            self.send_header("Content-Type", "text/plain")
            if chunked:
                self.send_header("Transfer-Encoding", "chunked")
            elif status != 204:
                self.send_header("Content-Length", str(len(body)))
            for name, value in [
                ("Connection", "keep-alive"), ("x-amzn-RequestId", "backend-request-id"),
                ("X-Amzn-Trace-Id", "Root=1-backend"), ("x-probe", "echo"), ("location", "https://example.com/"),
                ("apigw-requestid", "mine"), ("x-amz-apigw-id", "mine"), ("x-amzn-Remapped-server", "probe"),
                ("Set-Cookie", "a=1; Path=/"), ("Set-Cookie", "b=2"), *extra,
            ]:
                self.send_header(name, value)
            self.end_headers()
            if status != 204:
                self.wfile.write(b"%x\r\n%s\r\n0\r\n\r\n" % (len(body), body) if chunked else body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def _get_through_http_proxy(apigw_v1, uri, headers=None, **integration_args):
    """(API id, status, headers, body) of GET /test/slow on an HTTP_PROXY to `uri`. Unlike urllib,
    http.client follows no redirect and sends no User-Agent of its own."""
    import http.client

    api_id, _ = _http_proxy_api(apigw_v1, uri, **integration_args)
    conn = http.client.HTTPConnection("localhost", _EXECUTE_PORT, timeout=10)
    try:
        conn.request("GET", "/test/slow", headers={
            "Host": f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}", **(headers or {})})
        resp = conn.getresponse()
        return api_id, resp.status, resp.headers, resp.read()
    finally:
        conn.close()
        apigw_v1.delete_rest_api(restApiId=api_id)


@pytest.mark.parametrize("backend_status", [200, 201, 204, 302, 400, 404, 500, 503])
def test_apigwv1_http_proxy_returns_the_backend_status_and_headers(apigw_v1, backend_status):
    """Captured on AWS (us-east-1, 2026-12-29): every backend status comes back with its headers and
    no redirect is followed. Those the gateway sets itself are renamed to x-amzn-Remapped-*."""
    with _echo_upstream() as uri:
        _, status, headers, body = _get_through_http_proxy(apigw_v1, f"{uri}/{backend_status}")
    assert status == backend_status
    assert headers["Content-Type"] == "text/plain"
    assert headers["x-probe"] == "echo"
    assert headers["location"] == "https://example.com/"
    assert headers["apigw-requestid"] == "mine"
    assert headers["X-Amzn-Trace-Id"] == "Root=1-backend"
    assert headers.get_all("Set-Cookie") == ["a=1; Path=/", "b=2"]
    assert headers["x-amzn-Remapped-Date"] == "Mon, 14 Dec 2026 20:09:09 GMT"
    assert headers["x-amzn-Remapped-Connection"] == "keep-alive"
    assert headers["x-amzn-Remapped-Content-Length"] == (None if backend_status == 204 else str(len(body)))
    assert headers["x-amzn-Remapped-x-amzn-RequestId"] == "backend-request-id"
    assert headers["x-amzn-Remapped-x-amzn-Remapped-server"] == "probe"
    assert headers["x-amzn-Remapped-server"] is None
    assert len(headers.get_all("Date")) == 1
    assert len(headers.get_all("x-amzn-RequestId")) == 1
    assert headers["x-amzn-RequestId"] != "backend-request-id"
    assert len(headers.get_all("x-amz-apigw-id")) == 1
    assert re.fullmatch(r"[A-Za-z0-9+/]{15}=", headers["x-amz-apigw-id"])
    assert headers["x-amz-request-id"] is None


def test_apigwv1_http_proxy_remaps_and_drops_headers_as_the_aws_header_table(apigw_v1):
    """AWS's header table for REST APIs, HTTP_PROXY response column, and the capture (eu-north-1, 2026-12-29):
    these come back remapped, as they are, or not at all."""
    remapped = ["Authorization", "Content-MD5", "Max-Forwards", "Server", "User-Agent", "WWW-Authenticate"]
    dropped = ["Proxy-Authenticate", "TE"]
    kept = ["Via", "Accept", "Age", "Content-Encoding"]
    with _echo_upstream(extra=[(name, f"v-{name}") for name in remapped + dropped + kept]) as uri:
        _, status, headers, _ = _get_through_http_proxy(apigw_v1, f"{uri}/401")
    assert status == 401
    for name in kept:
        assert headers[name] == f"v-{name}"
    for name in remapped:
        assert headers[f"x-amzn-Remapped-{name}"] == f"v-{name}"
        assert headers[name] != f"v-{name}"
    for name in dropped:
        assert headers[name] is None
        assert headers[f"x-amzn-Remapped-{name}"] is None


def test_apigwv1_http_proxy_drops_request_headers_as_the_aws_header_table(apigw_v1):
    """AWS's header table for REST APIs, HTTP_PROXY request column: these never reach the backend."""
    dropped = {"Content-MD5": "x", "Expect": "x", "Max-Forwards": "3", "Proxy-Authenticate": "x", "Server": "x",
               "Via": "1.1 x", "WWW-Authenticate": "x", "Authorization": "AWS4-HMAC-SHA256 Credential=x"}
    with _echo_upstream() as uri:
        _, _, _, body = _get_through_http_proxy(apigw_v1, f"{uri}/200", {**dropped, "X-Kept": "k"})
    received = json.loads(body)
    assert received["x-kept"] == "k"
    for name in dropped:
        assert name.lower() not in received


def test_apigwv1_http_proxy_chunked_backend_gets_a_content_length(apigw_v1):
    """Captured on AWS (us-east-1, 2026-12-14): a chunked backend response is returned with the
    gateway's Content-Length, and there is no Content-Length to remap."""
    with _echo_upstream(chunked=True) as uri:
        _, status, headers, body = _get_through_http_proxy(apigw_v1, f"{uri}/201")
    assert status == 201
    assert headers["Content-Length"] == str(len(body))
    assert headers["x-probe"] == "echo"
    assert headers["x-amzn-Remapped-Content-Length"] is None
    assert headers["Transfer-Encoding"] is None
    assert headers["x-amzn-Remapped-Transfer-Encoding"] is None


def test_apigwv1_http_proxy_adds_request_headers(apigw_v1):
    """Captured on AWS (us-east-1, 2026-12-29): the backend also gets the API id, a trace root and
    a default User-Agent."""
    with _echo_upstream() as uri:
        api_id, _, _, body = _get_through_http_proxy(apigw_v1, f"{uri}/200", {"X-Custom": "abc"})
    received = json.loads(body)
    assert received["x-amzn-apigateway-api-id"] == api_id
    assert received["user-agent"] == f"AmazonAPIGateway_{api_id}"
    assert re.fullmatch(r"Root=1-[0-9a-f]{8}-[0-9a-f]{24}", received["x-amzn-trace-id"])
    assert received["x-custom"] == "abc"


def test_apigwv1_http_proxy_keeps_the_callers_request_headers(apigw_v1):
    """Captured on AWS (us-east-1, 2026-12-29): a caller's own User-Agent and trace root win."""
    sent = {"User-Agent": "probe/1", "X-Amzn-Trace-Id": "Root=1-67891233-abcdef012345678912345678"}
    with _echo_upstream() as uri:
        api_id, _, _, body = _get_through_http_proxy(apigw_v1, f"{uri}/200", sent)
    received = json.loads(body)
    assert received["x-amzn-apigateway-api-id"] == api_id
    assert received["user-agent"] == "probe/1"
    assert received["x-amzn-trace-id"] == "Root=1-67891233-abcdef012345678912345678"


def test_apigwv1_http_proxy_maps_fixed_request_headers(apigw_v1):
    """Captured on AWS (us-east-1, 2026-12-29): fixed integration.request.header values reach the
    backend, a User-Agent instead of the default one."""
    with _echo_upstream() as uri:
        _, _, _, body = _get_through_http_proxy(apigw_v1, f"{uri}/200", requestParameters={
            "integration.request.header.x-added": "'yes'",
            "integration.request.header.user-agent": "'mapped'",
        })
    received = json.loads(body)
    assert received["x-added"] == "yes"
    assert received["user-agent"] == "mapped"


def test_apigwv1_no_conflict_with_v2(apigw_v1, apigw, lam):
    """v1 and v2 APIs can coexist; execute-api routes them independently."""
    import urllib.request as _urlreq
    import uuid as _uuid

    # Create v1 Lambda
    fname_v1 = f"intg-coexist-v1-{_uuid.uuid4().hex[:8]}"
    code_v1 = b"def handler(event, context):\n    return {'statusCode': 200, 'body': 'v1-response'}\n"
    buf_v1 = io.BytesIO()
    with zipfile.ZipFile(buf_v1, "w") as zf:
        zf.writestr("index.py", code_v1)
    lam.create_function(
        FunctionName=fname_v1,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf_v1.getvalue()},
    )

    # Create v2 Lambda
    fname_v2 = f"intg-coexist-v2-{_uuid.uuid4().hex[:8]}"
    code_v2 = b"def handler(event, context):\n    return {'statusCode': 200, 'body': 'v2-response'}\n"
    buf_v2 = io.BytesIO()
    with zipfile.ZipFile(buf_v2, "w") as zf:
        zf.writestr("index.py", code_v2)
    lam.create_function(
        FunctionName=fname_v2,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf_v2.getvalue()},
    )

    # Set up v1 API
    v1_api_id = apigw_v1.create_rest_api(name="coexist-v1")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=v1_api_id)["items"] if r["path"] == "/")
    res_id = apigw_v1.create_resource(restApiId=v1_api_id, parentId=root["id"], pathPart="hit")["id"]
    apigw_v1.put_method(
        restApiId=v1_api_id,
        resourceId=res_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=v1_api_id,
        resourceId=res_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname_v1}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=v1_api_id)["id"]
    apigw_v1.create_stage(restApiId=v1_api_id, stageName="s", deploymentId=dep_id)

    # Set up v2 API
    v2_api_id = apigw.create_api(Name="coexist-v2", ProtocolType="HTTP")["ApiId"]
    int_id = apigw.create_integration(
        ApiId=v2_api_id,
        IntegrationType="AWS_PROXY",
        IntegrationUri=f"arn:aws:lambda:us-east-1:000000000000:function:{fname_v2}",
        PayloadFormatVersion="2.0",
    )["IntegrationId"]
    apigw.create_route(ApiId=v2_api_id, RouteKey="GET /hit", Target=f"integrations/{int_id}")
    apigw.create_stage(ApiId=v2_api_id, StageName="$default")

    # Invoke v1
    url_v1 = f"http://{v1_api_id}.execute-api.localhost:{_EXECUTE_PORT}/s/hit"
    req_v1 = _urlreq.Request(url_v1, method="GET")
    req_v1.add_header("Host", f"{v1_api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp_v1 = _urlreq.urlopen(req_v1)
    assert resp_v1.status == 200
    assert resp_v1.read() == b"v1-response"

    # Invoke v2
    url_v2 = f"http://{v2_api_id}.execute-api.localhost:{_EXECUTE_PORT}/$default/hit"
    req_v2 = _urlreq.Request(url_v2, method="GET")
    req_v2.add_header("Host", f"{v2_api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp_v2 = _urlreq.urlopen(req_v2)
    assert resp_v2.status == 200
    assert resp_v2.read() == b"v2-response"

    # Cleanup
    apigw_v1.delete_rest_api(restApiId=v1_api_id)
    apigw.delete_api(ApiId=v2_api_id)
    lam.delete_function(FunctionName=fname_v1)
    lam.delete_function(FunctionName=fname_v2)

def test_apigwv1_update_rest_api_name(apigw_v1):
    """UpdateRestApi renames the API via patchOperations."""
    api_id = apigw_v1.create_rest_api(name="v1-update-name-before")["id"]
    apigw_v1.update_rest_api(
        restApiId=api_id,
        patchOperations=[{"op": "replace", "path": "/name", "value": "v1-update-name-after"}],
    )
    assert apigw_v1.get_rest_api(restApiId=api_id)["name"] == "v1-update-name-after"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_resource(apigw_v1):
    """DeleteResource removes a resource; subsequent GetResource raises 404."""
    api_id = apigw_v1.create_rest_api(name="v1-del-resource")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    child_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="todel")["id"]
    apigw_v1.delete_resource(restApiId=api_id, resourceId=child_id)
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_resource(restApiId=api_id, resourceId=child_id)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_method(apigw_v1):
    """DeleteMethod removes method; GetMethod raises 404 after."""
    api_id = apigw_v1.create_rest_api(name="v1-del-method")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.put_method(restApiId=api_id, resourceId=root_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.delete_method(restApiId=api_id, resourceId=root_id, httpMethod="GET")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_method(restApiId=api_id, resourceId=root_id, httpMethod="GET")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_integration(apigw_v1):
    """DeleteIntegration removes integration; GetIntegration raises 404 after."""
    api_id = apigw_v1.create_rest_api(name="v1-del-integration")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.put_method(restApiId=api_id, resourceId=root_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_integration(restApiId=api_id, resourceId=root_id, httpMethod="GET", type="MOCK")
    apigw_v1.delete_integration(restApiId=api_id, resourceId=root_id, httpMethod="GET")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_integration(restApiId=api_id, resourceId=root_id, httpMethod="GET")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_method_response(apigw_v1):
    """DeleteMethodResponse removes the method response entry."""
    api_id = apigw_v1.create_rest_api(name="v1-del-mresp")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.put_method(restApiId=api_id, resourceId=root_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_method_response(restApiId=api_id, resourceId=root_id, httpMethod="GET", statusCode="200")
    apigw_v1.delete_method_response(restApiId=api_id, resourceId=root_id, httpMethod="GET", statusCode="200")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_method_response(restApiId=api_id, resourceId=root_id, httpMethod="GET", statusCode="200")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_integration_response(apigw_v1):
    """DeleteIntegrationResponse removes the integration response entry."""
    api_id = apigw_v1.create_rest_api(name="v1-del-iresp")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.put_method(restApiId=api_id, resourceId=root_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_integration(restApiId=api_id, resourceId=root_id, httpMethod="GET", type="MOCK")
    apigw_v1.put_integration_response(
        restApiId=api_id,
        resourceId=root_id,
        httpMethod="GET",
        statusCode="200",
        selectionPattern="",
    )
    apigw_v1.delete_integration_response(restApiId=api_id, resourceId=root_id, httpMethod="GET", statusCode="200")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_integration_response(restApiId=api_id, resourceId=root_id, httpMethod="GET", statusCode="200")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_deployment(apigw_v1):
    """DeleteDeployment removes deployment; GetDeployment raises 404 after."""
    api_id = apigw_v1.create_rest_api(name="v1-del-deploy")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.delete_deployment(restApiId=api_id, deploymentId=dep_id)
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_deployment(restApiId=api_id, deploymentId=dep_id)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_delete_stage(apigw_v1):
    """DeleteStage removes stage; GetStage raises 404 after."""
    api_id = apigw_v1.create_rest_api(name="v1-del-stage")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="todel", deploymentId=dep_id)
    apigw_v1.delete_stage(restApiId=api_id, stageName="todel")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_stage(restApiId=api_id, stageName="todel")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_update_api_key(apigw_v1):
    """UpdateApiKey updates name and sets lastUpdatedDate."""
    import datetime

    key_id = apigw_v1.create_api_key(name="v1-key-update-before")["id"]
    resp = apigw_v1.update_api_key(
        apiKey=key_id,
        patchOperations=[{"op": "replace", "path": "/name", "value": "v1-key-update-after"}],
    )
    assert resp["name"] == "v1-key-update-after"
    assert isinstance(resp["lastUpdatedDate"], datetime.datetime)
    apigw_v1.delete_api_key(apiKey=key_id)

def test_apigwv1_get_api_keys_filters_by_name_query(apigw_v1):
    """GetApiKeys with nameQuery returns only the keys whose names start with it."""
    key_ids = [
        apigw_v1.create_api_key(name=name)["id"]
        for name in ("v1-namequery-other", "v1-namequery-target", "v1-namequery-target-2")
    ]
    resp = apigw_v1.get_api_keys(nameQuery="v1-namequery-target")
    assert sorted(item["name"] for item in resp["items"]) == ["v1-namequery-target", "v1-namequery-target-2"]
    for key_id in key_ids:
        apigw_v1.delete_api_key(apiKey=key_id)

def test_apigwv1_update_usage_plan(apigw_v1):
    """UpdateUsagePlan updates name via patchOperations."""
    plan_id = apigw_v1.create_usage_plan(name="v1-plan-update-before")["id"]
    resp = apigw_v1.update_usage_plan(
        usagePlanId=plan_id,
        patchOperations=[{"op": "replace", "path": "/name", "value": "v1-plan-update-after"}],
    )
    assert resp["name"] == "v1-plan-update-after"
    apigw_v1.delete_usage_plan(usagePlanId=plan_id)

def test_apigwv1_deployment_api_summary(apigw_v1):
    """CreateDeployment apiSummary reflects methods configured on resources."""
    api_id = apigw_v1.create_rest_api(name="v1-api-summary")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.put_method(restApiId=api_id, resourceId=root_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_integration(restApiId=api_id, resourceId=root_id, httpMethod="GET", type="MOCK")
    dep = apigw_v1.create_deployment(restApiId=api_id)
    assert "/" in dep.get("apiSummary", {}), "apiSummary must include root resource path"
    assert "GET" in dep["apiSummary"]["/"], "apiSummary must include configured HTTP method"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_domain_name_crud(apigw_v1):
    """DomainName create, get, list, delete lifecycle."""
    resp = apigw_v1.create_domain_name(
        domainName="api.example.com",
        endpointConfiguration={"types": ["REGIONAL"]},
    )
    assert resp["domainName"] == "api.example.com"
    got = apigw_v1.get_domain_name(domainName="api.example.com")
    assert got["domainName"] == "api.example.com"
    listed = apigw_v1.get_domain_names()["items"]
    assert any(d["domainName"] == "api.example.com" for d in listed)
    apigw_v1.delete_domain_name(domainName="api.example.com")
    with pytest.raises(ClientError) as exc:
        apigw_v1.get_domain_name(domainName="api.example.com")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

def test_apigwv1_base_path_mapping_crud(apigw_v1):
    """BasePathMapping create, get, list, delete lifecycle."""
    apigw_v1.create_domain_name(domainName="bpm.example.com")
    api_id = apigw_v1.create_rest_api(name="v1-bpm-api")["id"]
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="prod", deploymentId=dep_id)

    mapping = apigw_v1.create_base_path_mapping(
        domainName="bpm.example.com",
        basePath="v1",
        restApiId=api_id,
        stage="prod",
    )
    assert mapping["basePath"] == "v1"
    assert mapping["restApiId"] == api_id

    got = apigw_v1.get_base_path_mapping(domainName="bpm.example.com", basePath="v1")
    assert got["basePath"] == "v1"

    listed = apigw_v1.get_base_path_mappings(domainName="bpm.example.com")["items"]
    assert any(m["basePath"] == "v1" for m in listed)

    apigw_v1.delete_base_path_mapping(domainName="bpm.example.com", basePath="v1")
    apigw_v1.delete_rest_api(restApiId=api_id)
    apigw_v1.delete_domain_name(domainName="bpm.example.com")



def _mock_api(apigw_v1, name, path_part, body_marker, stage):
    """A deployed v1 API whose GET /<path_part> answers a fixed MOCK body."""
    api_id = apigw_v1.create_rest_api(name=name)["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id, parentId=root["id"], pathPart=path_part
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id, resourceId=resource_id, httpMethod="GET", authorizationType="NONE"
    )
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod="GET", type="MOCK",
        integrationHttpMethod="GET", uri="",
        requestTemplates={"application/json": '{"statusCode": 200}'},
    )
    apigw_v1.put_method_response(
        restApiId=api_id, resourceId=resource_id, httpMethod="GET", statusCode="200"
    )
    apigw_v1.put_integration_response(
        restApiId=api_id, resourceId=resource_id, httpMethod="GET", statusCode="200",
        selectionPattern="", responseTemplates={"application/json": body_marker},
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName=stage, deploymentId=dep_id)
    return api_id


def _request_via_host(host, path):
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    url = f"http://localhost:{_EXECUTE_PORT}{path}"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", host)
    try:
        resp = _urlreq.urlopen(req)
        return resp.status, resp.read()
    except _urlerr.HTTPError as e:
        return e.code, e.read()


def test_apigwv1_custom_domain_routes_the_data_plane(apigw_v1):
    """A request addressed by a registered custom domain routes through its
    base-path mappings: longest base path wins, "(none)" is the root mapping,
    the mapping's stage is authoritative. The domain deliberately contains
    the substring `iot.` — a registered domain must win before any
    host-pattern service guessing (an unregistered host with that substring
    lands in the IoT service)."""
    domain = "svc.iot.example.com"
    feature_api = _mock_api(apigw_v1, "v1-cd-feature", "health", '{"api": "feature"}', "prod")
    root_api = _mock_api(apigw_v1, "v1-cd-root", "status", '{"api": "root"}', "live")

    apigw_v1.create_domain_name(domainName=domain)
    apigw_v1.create_base_path_mapping(
        domainName=domain, basePath="feature", restApiId=feature_api, stage="prod"
    )
    apigw_v1.create_base_path_mapping(
        domainName=domain, restApiId=root_api, stage="live"
    )

    # Longest-prefix: /feature/... strips the base path, stage from the mapping.
    status, body = _request_via_host(domain, "/feature/health")
    assert status == 200, body
    assert b'"feature"' in body
    # Everything else falls to the root "(none)" mapping, whole path forwarded.
    # (/health would be swallowed by the emulator's own health endpoint, which
    # answers before the data-plane chain — use a non-reserved path.)
    status, body = _request_via_host(domain, "/status")
    assert status == 200, body
    assert b'"root"' in body

    # An unregistered host keeps today's fallthrough behaviour.
    status, body = _request_via_host("unregistered.example.com", "/feature/health")
    assert status != 200

    apigw_v1.delete_base_path_mapping(domainName=domain, basePath="feature")
    apigw_v1.delete_base_path_mapping(domainName=domain, basePath="(none)")
    apigw_v1.delete_domain_name(domainName=domain)
    apigw_v1.delete_rest_api(restApiId=feature_api)
    apigw_v1.delete_rest_api(restApiId=root_api)


def test_apigwv1_custom_domain_stage_less_mapping_takes_stage_from_path(apigw_v1):
    """A base-path mapping created without a stage takes the stage from the
    first path segment after the base path, like a plain execute-api URL.
    The domain is registered with mixed case but requested lowercase — the
    Host lookup must be case-insensitive."""
    domain = "StageLess.Example.Com"
    api_id = _mock_api(apigw_v1, "v1-cd-stageless", "ping", '{"api": "stageless"}', "dev")

    apigw_v1.create_domain_name(domainName=domain)
    apigw_v1.create_base_path_mapping(domainName=domain, basePath="svc", restApiId=api_id)

    status, body = _request_via_host("stageless.example.com", "/svc/dev/ping")
    assert status == 200, body
    assert b'"stageless"' in body

    apigw_v1.delete_base_path_mapping(domainName=domain, basePath="svc")
    apigw_v1.delete_domain_name(domainName=domain)
    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_custom_domain_empty_base_path_is_root_mapping(apigw_v1):
    """An explicit basePath of "" behaves exactly like the "(none)" sentinel:
    it is the root mapping and the whole path is forwarded to the API."""
    domain = "emptybase.example.com"
    api_id = _mock_api(apigw_v1, "v1-cd-emptybase", "status", '{"api": "emptybase"}', "live")

    apigw_v1.create_domain_name(domainName=domain)
    apigw_v1.create_base_path_mapping(
        domainName=domain, basePath="", restApiId=api_id, stage="live"
    )

    status, body = _request_via_host(domain, "/status")
    assert status == 200, body
    assert b'"emptybase"' in body

    # DeleteDomainName drops the mapping store with it — the "" base path is
    # not addressable as a URI path parameter.
    apigw_v1.delete_domain_name(domainName=domain)
    apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_execute_missing_stage_403(apigw_v1):
    """execute-api answers an unknown stage with 403 Forbidden, outside the
    gateway responses."""
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    api_id = apigw_v1.create_rest_api(name="v1-no-stage")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    apigw_v1.put_method(restApiId=api_id, resourceId=root_id, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_integration(restApiId=api_id, resourceId=root_id, httpMethod="GET", type="MOCK")
    apigw_v1.create_deployment(restApiId=api_id)
    # Do NOT create a stage — request to a nonexistent stage should 403

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/nonexistent/"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    with pytest.raises(_urlerr.HTTPError) as exc:
        _urlreq.urlopen(req)
    assert exc.value.code == 403
    assert exc.value.headers["x-amzn-ErrorType"] == "ForbiddenException"
    assert exc.value.read() == b'{"message":"Forbidden"}'
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_execute_missing_method_403(apigw_v1):
    """execute-api returns 403 Missing Authentication Token when the resource
    exists but the method is not configured — real API Gateway treats an
    unsupported method as MISSING_AUTHENTICATION_TOKEN (403), not 405."""
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    api_id = apigw_v1.create_rest_api(name="v1-no-method")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="noop")["id"]
    # PUT method for POST only — GET not configured
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="POST",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(restApiId=api_id, resourceId=resource_id, httpMethod="POST", type="MOCK")
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/noop"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    with pytest.raises(_urlerr.HTTPError) as exc:
        _urlreq.urlopen(req)
    assert exc.value.code == 403
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_execute_lambda_arn_uri(apigw_v1, lam):
    """execute-api Lambda proxy works with plain arn:aws:lambda ARN as integration URI."""
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"v1-arn-uri-{_uuid.uuid4().hex[:8]}"
    code = b"import json\ndef handler(event, context):\n    return {'statusCode': 200, 'body': 'arn-ok'}\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-arn-{fname}")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="hit")["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    # Use plain arn:aws:lambda ARN (not apigateway URI form)
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:lambda:us-east-1:000000000000:function:{fname}",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/hit"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200
    assert resp.read() == b"arn-ok"

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)

def test_apigwv1_execute_lambda_requestcontext(apigw_v1, lam):
    """execute-api Lambda event includes required requestContext fields."""
    import urllib.request as _urlreq
    import uuid as _uuid

    fname = f"v1-reqctx-{_uuid.uuid4().hex[:8]}"
    code = (
        b"import json\n"
        b"def handler(event, context):\n"
        b"    ctx = event.get('requestContext', {})\n"
        b"    body = json.dumps({\n"
        b"        'stage': ctx.get('stage'),\n"
        b"        'httpMethod': ctx.get('httpMethod'),\n"
        b"        'apiId': ctx.get('apiId'),\n"
        b"        'has_requestTime': 'requestTime' in ctx,\n"
        b"        'has_requestTimeEpoch': 'requestTimeEpoch' in ctx,\n"
        b"        'has_protocol': 'protocol' in ctx,\n"
        b"        'has_path': 'path' in ctx,\n"
        b"        'has_mvh': 'multiValueHeaders' in event,\n"
        b"    })\n"
        b"    return {'statusCode': 200, 'body': body}\n"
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

    api_id = apigw_v1.create_rest_api(name=f"v1-ctx-{fname}")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="ctx")["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="prod", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/prod/ctx"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    data = json.loads(resp.read())
    assert data["stage"] == "prod"
    assert data["httpMethod"] == "GET"
    assert data["apiId"] == api_id
    assert data["has_requestTime"] is True
    assert data["has_requestTimeEpoch"] is True
    assert data["has_protocol"] is True
    assert data["has_path"] is True
    assert data["has_mvh"] is True

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)

def test_apigwv1_execute_mock_response_parameters(apigw_v1):
    """MOCK integration responseParameters are applied as HTTP response headers."""
    import urllib.request as _urlreq

    api_id = apigw_v1.create_rest_api(name="v1-mock-params")["id"]
    root_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="rp")["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_method_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        statusCode="200",
        responseParameters={"method.response.header.X-Custom-Header": False},
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="MOCK",
        requestTemplates={"application/json": '{"statusCode": 200}'},
    )
    apigw_v1.put_integration_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        statusCode="200",
        selectionPattern="",
        responseTemplates={"application/json": '{"ok": true}'},
        responseParameters={"method.response.header.X-Custom-Header": "'myvalue'"},
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/rp"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.headers.get("X-Custom-Header") == "myvalue"
    apigw_v1.delete_rest_api(restApiId=api_id)

def test_apigwv1_usage_plan_key_crud(apigw_v1):
    """CreateUsagePlanKey / GetUsagePlanKeys / DeleteUsagePlanKey."""
    api_key = apigw_v1.create_api_key(name="qa-v1-key", enabled=True)
    key_id = api_key["id"]
    plan = apigw_v1.create_usage_plan(
        name="qa-v1-plan",
        throttle={"rateLimit": 100, "burstLimit": 200},
    )
    plan_id = plan["id"]
    apigw_v1.create_usage_plan_key(usagePlanId=plan_id, keyId=key_id, keyType="API_KEY")
    keys = apigw_v1.get_usage_plan_keys(usagePlanId=plan_id)["items"]
    assert any(k["id"] == key_id for k in keys)
    apigw_v1.delete_usage_plan_key(usagePlanId=plan_id, keyId=key_id)
    keys2 = apigw_v1.get_usage_plan_keys(usagePlanId=plan_id)["items"]
    assert not any(k["id"] == key_id for k in keys2)

def test_apigwv1_get_usage_plan_key(apigw_v1):
    """GetUsagePlanKey returns the per-key entry. The Terraform AWS provider
    issues this call immediately after CreateUsagePlanKey to verify the
    resource exists; before the handler was added the request fell through
    to a 404 and aws_api_gateway_usage_plan_key applies aborted with
    'couldn't find resource'."""
    api_key = apigw_v1.create_api_key(name="qa-v1-gupk-key", enabled=True)
    key_id = api_key["id"]
    plan_id = apigw_v1.create_usage_plan(
        name="qa-v1-gupk-plan",
        throttle={"rateLimit": 100, "burstLimit": 200},
    )["id"]
    apigw_v1.create_usage_plan_key(usagePlanId=plan_id, keyId=key_id, keyType="API_KEY")

    got = apigw_v1.get_usage_plan_key(usagePlanId=plan_id, keyId=key_id)
    assert got["id"] == key_id
    assert got["type"] == "API_KEY"

    with pytest.raises(ClientError) as exc:
        apigw_v1.get_usage_plan_key(usagePlanId=plan_id, keyId="missing-key-id")
    assert exc.value.response["Error"]["Code"] == "NotFoundException"

    with pytest.raises(ClientError) as exc:
        apigw_v1.get_usage_plan_key(usagePlanId="missing-plan-id", keyId=key_id)
    assert exc.value.response["Error"]["Code"] == "NotFoundException"

    apigw_v1.delete_usage_plan_key(usagePlanId=plan_id, keyId=key_id)

def test_apigwv1_created_date_is_unix_timestamp(apigw_v1):
    resp = apigw_v1.create_rest_api(name="tf-date-test")
    created = resp["createdDate"]
    # boto3 parses numeric timestamps as datetime.datetime — if it were a string
    # botocore would raise a deserialization error before we even get here.
    import datetime

    assert isinstance(created, datetime.datetime), (
        f"createdDate should be datetime (parsed from Unix int), got {type(created)}"
    )
    apigw_v1.delete_rest_api(restApiId=resp["id"])


# ========== Custom/predictable REST API IDs via tags (issue #400) ==========

def test_apigwv1_custom_id_via_ms_custom_id_tag(apigw_v1):
    resp = apigw_v1.create_rest_api(
        name="ms-custom-v1", tags={"ms-custom-id": "v1pinned"},
    )
    assert resp["id"] == "v1pinned"


def test_apigwv1_custom_id_rejects_ls_custom_id(apigw_v1):
    """ls-custom-id is not supported; caller must use ms-custom-id."""
    with pytest.raises(ClientError) as exc_info:
        apigw_v1.create_rest_api(
            name="ls-reject-v1", tags={"ls-custom-id": "should-fail"},
        )
    assert exc_info.value.response["Error"]["Code"] == "BadRequestException"
    assert "ms-custom-id" in exc_info.value.response["Error"]["Message"]


def test_apigwv1_custom_id_duplicate_rejected(apigw_v1):
    apigw_v1.create_rest_api(
        name="v1-dup-1", tags={"ms-custom-id": "v1dup"},
    )
    with pytest.raises(ClientError) as exc_info:
        apigw_v1.create_rest_api(
            name="v1-dup-2", tags={"ms-custom-id": "v1dup"},
        )
    assert exc_info.value.response["Error"]["Code"] == "ConflictException"


def test_apigwv1_custom_id_duplicate_rejected_across_regions():
    set_request_region("us-west-2")
    status, _headers, body = apigateway_v1._create_rest_api(
        {"name": "v1-dup-west", "tags": {"ms-custom-id": "v1regionaldup"}}
    )
    assert status == 201
    assert json.loads(body)["id"] == "v1regionaldup"

    set_request_region("us-east-1")
    status, _headers, body = apigateway_v1._create_rest_api(
        {"name": "v1-dup-east", "tags": {"ms-custom-id": "v1regionaldup"}}
    )
    assert status == 409
    assert json.loads(body)["__type"] == "ConflictException"
    assert apigateway_v1.find_api_scope("v1regionaldup") == (
        "000000000000",
        "us-west-2",
    )


def test_apigwv1_custom_id_absent_uses_random(apigw_v1):
    resp = apigw_v1.create_rest_api(name="v1-random")
    # _new_id() returns up to 10 hex chars; trimmed to [:8] in _create_rest_api.
    assert 8 <= len(resp["id"]) <= 10


def test_apigwv1_lambda_proxy_emits_cloudwatch_logs(apigw_v1, lam, logs):
    """Lambda invoked via API Gateway v1 REST proxy must emit CloudWatch Logs."""
    import urllib.request as _urlreq

    fname = f"intg-v1-cwl-{_uuid_mod.uuid4().hex[:8]}"
    marker = f"MARKER-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        f"import sys\n"
        f"def handler(event, context):\n"
        f"    print('{marker}')\n"
        f"    return {{'statusCode': 200, 'body': 'ok'}}\n"
    ).encode()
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

    api_id = apigw_v1.create_rest_api(name=f"v1-cwl-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="cwltest",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/cwltest"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200

    # Verify CloudWatch Logs contain the marker text
    log_group = f"/aws/lambda/{fname}"
    streams = logs.describe_log_streams(logGroupName=log_group)["logStreams"]
    assert len(streams) >= 1, f"Expected at least one log stream in {log_group}"

    all_messages = []
    for stream in streams:
        events = logs.get_log_events(
            logGroupName=log_group,
            logStreamName=stream["logStreamName"],
        )["events"]
        all_messages.extend(e["message"] for e in events)

    assert any(marker in msg for msg in all_messages), (
        f"Marker '{marker}' not found in CloudWatch Logs. Messages: {all_messages}"
    )
    assert any(msg.startswith("START RequestId:") for msg in all_messages)
    assert any(msg.startswith("END RequestId:") for msg in all_messages)
    assert any(msg.startswith("REPORT RequestId:") for msg in all_messages)

    # Cleanup
    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


def test_apigwv1_lambda_proxy_emits_cloudwatch_logs_nodejs(apigw_v1, lam, logs):
    """Node.js Lambda invoked via API Gateway v1 REST proxy must emit CloudWatch Logs."""
    import urllib.request as _urlreq

    fname = f"intg-v1-cwl-js-{_uuid_mod.uuid4().hex[:8]}"
    marker = f"JSMARKER-{_uuid_mod.uuid4().hex[:8]}"
    code = (
        "exports.handler = async (event) => {\n"
        f"  console.log('{marker}');\n"
        "  return { statusCode: 200, body: 'ok' };\n"
        "};\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.js", code)
    lam.create_function(
        FunctionName=fname,
        Runtime="nodejs20.x",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Code={"ZipFile": buf.getvalue()},
    )

    api_id = apigw_v1.create_rest_api(name=f"v1-cwl-js-{fname}")["id"]
    root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
    resource_id = apigw_v1.create_resource(
        restApiId=api_id,
        parentId=root["id"],
        pathPart="cwljs",
    )["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="NONE",
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations",
    )
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

    url = f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/test/cwljs"
    req = _urlreq.Request(url, method="GET")
    req.add_header("Host", f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}")
    resp = _urlreq.urlopen(req)
    assert resp.status == 200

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
        f"Marker '{marker}' not found in CloudWatch Logs. Messages: {all_messages}"
    )
    assert any(msg.startswith("START RequestId:") for msg in all_messages)
    assert any(msg.startswith("END RequestId:") for msg in all_messages)
    assert any(msg.startswith("REPORT RequestId:") for msg in all_messages)

    apigw_v1.delete_rest_api(restApiId=api_id)
    lam.delete_function(FunctionName=fname)


# ========== from test_apigatewayv1_content_handling.py ==========
# Regression tests for API Gateway v1 (REST API) ContentHandling fidelity.
# H-8: PutIntegration was dropping contentHandling (same family as #439 for v2).
# M-6: PutIntegrationResponse pin (already fixed; pinned here so it stays fixed).


@pytest.fixture
def method_setup(apigw_v1):
    """Create a fresh REST API + resource + method as a foundation for
    integration tests. Yields (api_id, resource_id, http_method) and
    deletes the REST API in teardown so the session-scoped client
    doesn't leak state across tests."""
    api = apigw_v1.create_rest_api(name="ch-test-api")
    api_id = api["id"]
    root_id = apigw_v1.get_resources(restApiId=api_id)["items"][0]["id"]
    res = apigw_v1.create_resource(
        restApiId=api_id, parentId=root_id, pathPart="ch",
    )
    resource_id = res["id"]
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="POST",
        authorizationType="NONE",
    )
    apigw_v1.put_method_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="POST",
        statusCode="200",
    )
    try:
        yield api_id, resource_id, "POST"
    finally:
        try:
            apigw_v1.delete_rest_api(restApiId=api_id)
        except Exception:
            pass


# ── H-8: PutIntegration / GetIntegration round-trip ───────────────────

@pytest.mark.parametrize("ch_value", ["CONVERT_TO_TEXT", "CONVERT_TO_BINARY"])
def test_put_integration_persists_content_handling(apigw_v1, method_setup, ch_value):
    """PutIntegration accepting `contentHandling` must store the value
    so subsequent GetIntegration returns it. Without the fix, the field
    was silently dropped — breaking Terraform's
    `aws_api_gateway_integration.content_handling` round-trip."""
    api_id, resource_id, method = method_setup
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        type="HTTP",
        integrationHttpMethod="POST",
        uri="https://httpbin.org/anything",
        contentHandling=ch_value,
    )

    got = apigw_v1.get_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod=method,
    )
    assert got.get("contentHandling") == ch_value, (
        f"PutIntegration silently dropped contentHandling={ch_value!r}; "
        "GetIntegration returned: " + repr(got.get("contentHandling"))
    )


def test_put_integration_omits_content_handling_when_not_set(apigw_v1, method_setup):
    """When the caller does NOT pass contentHandling, the response must
    not invent one. Real AWS omits the field; some boto3-driven
    Terraform plans diff against an emulator that returns an empty
    string or other default."""
    api_id, resource_id, method = method_setup
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        type="HTTP",
        integrationHttpMethod="POST",
        uri="https://httpbin.org/anything",
    )

    got = apigw_v1.get_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod=method,
    )
    # Either the key is absent or its value is None/null (boto3 strips
    # null fields). Anything else (empty string, "NONE") would be a
    # fabricated value that misleads consumers.
    assert got.get("contentHandling") in (None, ), (
        "GetIntegration returned a fabricated contentHandling value "
        f"{got.get('contentHandling')!r} when none was set."
    )


def test_update_integration_can_patch_content_handling(apigw_v1, method_setup):
    """Terraform's apply path uses UpdateIntegration with a JSON Patch
    op (`replace /contentHandling`). The updated contentHandling value
    must persist and be returned by GetIntegration."""
    api_id, resource_id, method = method_setup
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        type="HTTP",
        integrationHttpMethod="POST",
        uri="https://httpbin.org/anything",
        contentHandling="CONVERT_TO_TEXT",
    )
    apigw_v1.update_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        patchOperations=[
            {"op": "replace", "path": "/contentHandling", "value": "CONVERT_TO_BINARY"},
        ],
    )

    got = apigw_v1.get_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod=method,
    )
    assert got.get("contentHandling") == "CONVERT_TO_BINARY"


# ── M-6 regression lock: PutIntegrationResponse still works ───────────

@pytest.mark.parametrize("ch_value", ["CONVERT_TO_TEXT", "CONVERT_TO_BINARY"])
def test_put_integration_response_persists_content_handling(apigw_v1, method_setup, ch_value):
    """PutIntegrationResponse persisting `contentHandling` was already
    implemented in `_put_integration_response` (commit 0ef45048).
    This test pins that behaviour so a future refactor can't silently
    regress it (the audit's M-6 listed it as missing, which was wrong —
    keep it covered to make sure it stays right)."""
    api_id, resource_id, method = method_setup
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        type="HTTP",
        integrationHttpMethod="POST",
        uri="https://httpbin.org/anything",
    )
    apigw_v1.put_integration_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        statusCode="200",
        contentHandling=ch_value,
    )

    got = apigw_v1.get_integration_response(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod=method,
        statusCode="200",
    )
    assert got.get("contentHandling") == ch_value


def test_apigateway_v1_create_domain_name_accepts_new_tls_policy(apigw_v1):
    """securityPolicy must accept the 2026-03 added enum value
    SecurityPolicy-TLS13-1-2-FIPS-PFS-PQ-2025-09 and any future opaque values."""
    domain = f"api-tls-{_uuid_mod.uuid4().hex[:8]}.example.com"
    new_policy = "SecurityPolicy-TLS13-1-2-FIPS-PFS-PQ-2025-09"
    r = apigw_v1.create_domain_name(
        domainName=domain,
        certificateName="c1",
        certificateArn=f"arn:aws:acm:us-east-1:000000000000:certificate/{_uuid_mod.uuid4().hex[:8]}",
        securityPolicy=new_policy,
    )
    assert r["securityPolicy"] == new_policy
    got = apigw_v1.get_domain_name(domainName=domain)
    assert got["securityPolicy"] == new_policy


def test_apigateway_v1_create_domain_name_default_tls_policy(apigw_v1):
    """When securityPolicy is omitted, AWS defaults to TLS_1_2."""
    domain = f"api-tls-default-{_uuid_mod.uuid4().hex[:8]}.example.com"
    r = apigw_v1.create_domain_name(
        domainName=domain,
        certificateName="c2",
    )
    assert r["securityPolicy"] == "TLS_1_2"


# ---------------------------------------------------------------------------
# ARN-parser / tag-scope in-process unit tests. Folded from
# test_apigatewayv1_arn_parser.py.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_apigateway_v1():
    set_request_region("us-east-1")
    apigateway_v1.reset()
    yield
    apigateway_v1.reset()
    set_request_region("us-east-1")


def _payload(response):
    status, _headers, body = response
    return status, json.loads(body.decode("utf-8")) if body else {}


def _create_rest_api():
    status, body = _payload(
        apigateway_v1._create_rest_api(
            {"name": "arn-parser-test", "tags": {"created": "true"}}
        )
    )
    assert status == 201
    api_id = body["id"]
    return api_id, f"arn:aws:apigateway:us-east-1::/restapis/{api_id}"


def _create_stage_arn():
    api_id, _resource_arn = _create_rest_api()
    status, body = _payload(
        apigateway_v1._create_stage(
            api_id,
            {"stageName": "prod", "tags": {"created": "stage"}},
        )
    )
    assert status == 201
    return f"arn:aws:apigateway:us-east-1::/restapis/{api_id}/stages/{body['stageName']}"


def _create_api_key_arn():
    status, body = _payload(
        apigateway_v1._create_api_key(
            {"name": "arn-parser-key", "tags": {"created": "api-key"}}
        )
    )
    assert status == 201
    return f"arn:aws:apigateway:us-east-1::/apikeys/{body['id']}"


def _create_usage_plan_arn():
    status, body = _payload(
        apigateway_v1._create_usage_plan(
            {"name": "arn-parser-plan", "tags": {"created": "usage-plan"}}
        )
    )
    assert status == 201
    return f"arn:aws:apigateway:us-east-1::/usageplans/{body['id']}"


def _create_domain_name_arn():
    status, body = _payload(
        apigateway_v1._create_domain_name(
            {"domainName": "arn-parser.example.com", "tags": {"created": "domain"}}
        )
    )
    assert status == 201
    return f"arn:aws:apigateway:us-east-1::/domainnames/{body['domainName']}"


def _tag_store():
    return dict(apigateway_v1._v1_tags.items())


@pytest.mark.parametrize(
    "resource_arn_factory",
    [
        lambda: _create_rest_api()[1],
        _create_stage_arn,
        _create_api_key_arn,
        _create_usage_plan_arn,
        _create_domain_name_arn,
    ],
)
def test_apigatewayv1_tag_resource_accepts_existing_local_resource_arn(
    resource_arn_factory,
):
    resource_arn = resource_arn_factory()

    status, body = _payload(
        apigateway_v1._tag_v1_resource(
            resource_arn,
            {"tags": {"env": "test", "team": "platform"}},
        )
    )
    assert status == 204
    assert body == {}

    status, body = _payload(apigateway_v1._get_v1_tags(resource_arn))
    assert status == 200
    assert body["tags"]["env"] == "test"
    assert body["tags"]["team"] == "platform"

    status, body = _payload(apigateway_v1._untag_v1_resource(resource_arn, ["env"]))
    assert status == 204
    assert body == {}

    status, body = _payload(apigateway_v1._get_v1_tags(resource_arn))
    assert status == 200
    assert "env" not in body["tags"]
    assert body["tags"]["team"] == "platform"


@pytest.mark.parametrize(
    ("resource_arn_factory", "expected_status", "expected_code"),
    [
        (lambda api_id: "not-an-arn", 400, "BadRequestException"),
        (lambda api_id: "arn:aws:apigateway:us-east-1::", 400, "BadRequestException"),
        (
            lambda api_id: f"arn:aws-us-gov:apigateway:us-east-1::/restapis/{api_id}",
            400,
            "BadRequestException",
        ),
        (
            lambda api_id: f"arn:aws:lambda:us-east-1::/restapis/{api_id}",
            400,
            "BadRequestException",
        ),
        (
            lambda api_id: f"arn:aws:apigateway:us-west-2::/restapis/{api_id}",
            400,
            "BadRequestException",
        ),
        (
            lambda api_id: f"arn:aws:apigateway:us-east-1:000000000000:/restapis/{api_id}",
            400,
            "BadRequestException",
        ),
        (
            lambda api_id: f"arn:aws:apigateway:us-east-1::/domainnames/{api_id}.example.com",
            404,
            "NotFoundException",
        ),
        (
            lambda api_id: f"arn:aws:apigateway:us-east-1::/restapis/{api_id}/resources/root",
            400,
            "BadRequestException",
        ),
        (
            lambda api_id: "arn:aws:apigateway:us-east-1::/restapis/missing-api",
            404,
            "NotFoundException",
        ),
        (
            lambda api_id: f"arn:aws:apigateway:us-east-1::/restapis/{api_id}/stages/missing-stage",
            404,
            "NotFoundException",
        ),
        (
            lambda api_id: "arn:aws:apigateway:us-east-1::/apikeys/missing-key",
            404,
            "NotFoundException",
        ),
        (
            lambda api_id: "arn:aws:apigateway:us-east-1::/usageplans/missing-plan",
            404,
            "NotFoundException",
        ),
        (
            lambda api_id: "arn:aws:apigateway:us-east-1::/domainnames/missing.example.com",
            404,
            "NotFoundException",
        ),
    ],
)
def test_apigatewayv1_tag_resource_rejects_invalid_or_missing_arns_before_tags_change(
    resource_arn_factory,
    expected_status,
    expected_code,
):
    api_id, _resource_arn = _create_rest_api()
    bad_arn = resource_arn_factory(api_id)
    before = _tag_store()

    for response in (
        apigateway_v1._get_v1_tags(bad_arn),
        apigateway_v1._tag_v1_resource(bad_arn, {"tags": {"mutated": "true"}}),
        apigateway_v1._untag_v1_resource(bad_arn, ["created"]),
    ):
        status, body = _payload(response)
        assert status == expected_status
        assert body["__type"] == expected_code
        assert _tag_store() == before


@pytest.mark.parametrize(
    "resource_arn_factory",
    [
        lambda: _create_rest_api()[1],
        _create_stage_arn,
        _create_api_key_arn,
        _create_usage_plan_arn,
        _create_domain_name_arn,
    ],
)
def test_apigatewayv1_tag_resource_rejects_cross_region_local_resource_arns(
    resource_arn_factory,
):
    resource_arn = resource_arn_factory()
    cross_region_arn = resource_arn.replace(":us-east-1:", ":us-west-2:")
    before = _tag_store()

    set_request_region("us-west-2")
    for response in (
        apigateway_v1._get_v1_tags(cross_region_arn),
        apigateway_v1._tag_v1_resource(cross_region_arn, {"tags": {"mutated": "true"}}),
        apigateway_v1._untag_v1_resource(cross_region_arn, ["created"]),
    ):
        status, body = _payload(response)
        assert status == 404
        assert body["__type"] == "NotFoundException"
        assert _tag_store() == before


def test_apigatewayv1_load_persisted_state_backfills_taggable_resource_regions():
    apigateway_v1.load_persisted_state(
        {
            "rest_apis": {
                "legacy-api": {"id": "legacy-api", "name": "legacy api"},
            },
            "rest_api_regions": {
                "legacy-api": "us-west-2",
            },
            "stages_v1": {
                "legacy-api": {"prod": {"stageName": "prod", "tags": {}}},
            },
            "resources": {
                "legacy-api": {"root": {"id": "root", "path": "/"}},
            },
            "api_keys": {
                "legacy-key": {"id": "legacy-key", "name": "legacy key", "tags": {}},
                "legacy-key-west": {"id": "legacy-key-west", "name": "legacy key west", "tags": {}},
            },
            "api_key_regions": {
                "legacy-key-west": "us-west-2",
            },
            "usage_plans": {
                "legacy-plan": {"id": "legacy-plan", "name": "legacy plan", "tags": {}},
                "legacy-plan-west": {"id": "legacy-plan-west", "name": "legacy plan west", "tags": {}},
            },
            "usage_plan_regions": {
                "legacy-plan-west": "us-west-2",
            },
            "usage_plan_keys": {
                "legacy-plan-west": {
                    "legacy-key-west": {"id": "legacy-key-west", "type": "API_KEY"}
                },
            },
            "domain_names": {
                "legacy.example.com": {
                    "domainName": "legacy.example.com",
                    "regionalDomainName": "legacy.example.com.execute-api.us-west-2.amazonaws.com",
                    "tags": {},
                },
            },
            "base_path_mappings": {
                "legacy.example.com": {
                    "v1": {"basePath": "v1", "restApiId": "legacy-api", "stage": "prod"}
                },
            },
            "v1_tags": {
                "arn:aws:apigateway:us-west-2::/restapis/legacy-api": {"legacy": "true"},
                "arn:aws:apigateway:us-west-2::/apikeys/legacy-key-west": {"legacy": "true"},
                "arn:aws:apigateway:us-west-2::/usageplans/legacy-plan-west": {"legacy": "true"},
            },
        }
    )

    account_id = "000000000000"
    assert apigateway_v1._rest_apis.get_scoped(account_id, "us-west-2", "legacy-api")
    assert apigateway_v1._resources.get_scoped(
        account_id, "us-west-2", "legacy-api"
    )["root"]["path"] == "/"
    assert (
        apigateway_v1._usage_plan_keys.get_scoped(
            account_id, "us-west-2", "legacy-plan-west"
        )["legacy-key-west"]["type"]
        == "API_KEY"
    )
    assert apigateway_v1._base_path_mappings.get_scoped(
        account_id, "us-west-2", "legacy.example.com"
    )["v1"]["stage"] == "prod"
    assert apigateway_v1._rest_apis.get_scoped(account_id, "us-east-1", "legacy-api") is None

    for resource_arn in (
        "arn:aws:apigateway:us-east-1::/apikeys/legacy-key",
        "arn:aws:apigateway:us-east-1::/usageplans/legacy-plan",
    ):
        status, body = _payload(
            apigateway_v1._tag_v1_resource(resource_arn, {"tags": {"env": "test"}})
        )
        assert status == 204
        assert body == {}

    set_request_region("us-west-2")
    for resource_arn in (
        "arn:aws:apigateway:us-west-2::/apikeys/legacy-key-west",
        "arn:aws:apigateway:us-west-2::/usageplans/legacy-plan-west",
    ):
        status, body = _payload(
            apigateway_v1._tag_v1_resource(resource_arn, {"tags": {"env": "test"}})
        )
        assert status == 204
        assert body == {}

    status, body = _payload(
        apigateway_v1._get_v1_tags(
            "arn:aws:apigateway:us-west-2::/restapis/legacy-api"
        )
    )
    assert status == 200
    assert body["tags"] == {"legacy": "true"}

    status, body = _payload(
        apigateway_v1._tag_v1_resource(
            "arn:aws:apigateway:us-west-2::/restapis/legacy-api/stages/prod",
            {"tags": {"env": "test"}},
        )
    )
    assert status == 204
    assert body == {}

    status, body = _payload(
        apigateway_v1._tag_v1_resource(
            "arn:aws:apigateway:us-west-2::/domainnames/legacy.example.com",
            {"tags": {"env": "test"}},
        )
    )
    assert status == 204
    assert body == {}


# ---- Data plane: Lambda-authorizer result caching ----

_AUTH_ECHO_BACKEND = (
    "import json\n"
    "def handler(event, context):\n"
    "    return {'statusCode': 200,\n"
    "            'body': json.dumps(event['requestContext'].get('authorizer'))}\n"
)

# Prelude for authorizer sources: counts invocations by pushing one SQS message
# per call. The counter has to live INSIDE the emulator — writing to a
# ``tmp_path`` file only works while the server runs in-process, and silently
# breaks (FileNotFoundError on every counted test) under the documented
# ``docker compose up`` workflow where the Lambda runs in its own container.
_AUTH_MARK_PRELUDE = (
    "import os, boto3\n"
    "def _mark(qname):\n"
    "    sqs = boto3.client('sqs', endpoint_url=os.environ['AWS_ENDPOINT_URL'])\n"
    "    url = sqs.get_queue_url(QueueName=qname)['QueueUrl']\n"
    "    sqs.send_message(QueueUrl=url, MessageBody='1')\n"
)


def _auth_counter_queue(sqs):
    """Create the SQS queue an authorizer marks on every invocation."""
    qname = f"v1-auth-count-{_uuid_mod.uuid4().hex[:8]}"
    sqs.create_queue(QueueName=qname)
    return qname


def _auth_count(sqs, qname):
    """How many times the authorizer behind ``qname`` has run."""
    url = sqs.get_queue_url(QueueName=qname)["QueueUrl"]
    attrs = sqs.get_queue_attributes(
        QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"]
    )["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"])


def _auth_delete_queue(sqs, qname):
    try:
        sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=qname)["QueueUrl"])
    except ClientError:
        pass


def _auth_make_lambda(lam, label, code):
    fname = f"v1-auth-{label}-{_uuid_mod.uuid4().hex[:8]}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Timeout=30,
        Code={"ZipFile": buf.getvalue()},
    )
    return fname


# ---- Data plane: {proxy+} fallthrough from a methodless intermediate node ----


def _proxy_fb_make_lambda(lam, label, code):
    fname = f"v1-proxyfb-{label}-{_uuid_mod.uuid4().hex[:8]}"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname,
        Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler",
        Timeout=30,
        Code={"ZipFile": buf.getvalue()},
    )
    return fname


def _auth_drop_lambda(lam, fname):
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass


def _auth_drop_api(apigw_v1, api_id):
    try:
        apigw_v1.delete_rest_api(restApiId=api_id)
    except ClientError:
        pass


def _auth_lambda_uri(fname):
    return (
        "arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
        f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
    )


def _proxy_fb_uri(fname):
    return (
        "arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
        f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
    )


def _auth_token_authorizer_code(qname):
    """TOKEN authorizer: Allow for `allow*` tokens, Deny otherwise.

    The policy's ``Resource`` is the canonical ``event['methodArn']`` — the
    shape every AWS sample emits, and the one whose per-request evaluation
    keeps a cached policy from granting another method or stage. The methodArn
    is echoed through ``context`` so a test can see which one was issued.
    """
    return (
        _AUTH_MARK_PRELUDE
        + "def handler(event, context):\n"
        f"    _mark({qname!r})\n"
        "    token = event.get('authorizationToken', '')\n"
        "    effect = 'Allow' if token.startswith('allow') else 'Deny'\n"
        "    return {\n"
        "        'principalId': 'user|' + token,\n"
        "        'policyDocument': {'Version': '2012-10-17', 'Statement': [\n"
        "            {'Action': 'execute-api:Invoke', 'Effect': effect,\n"
        "             'Resource': event['methodArn']}]},\n"
        "        'context': {'arn': event['methodArn']},\n"
        "    }\n"
    )


def _auth_http(url, method="GET", headers=None, timeout=30):
    """(status, body_bytes) without raising on 4xx/5xx.

    An explicit timeout keeps a wedged request from hanging the whole session.
    """
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    req = _urlreq.Request(url, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        resp = _urlreq.urlopen(req, timeout=timeout)
        return resp.status, resp.read()
    except _urlerr.HTTPError as e:
        return e.code, e.read()
def _proxy_fb_http(url, method="GET", headers=None, timeout=30):
    """(status, body_bytes) without raising on 4xx/5xx."""
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    req = _urlreq.Request(url, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        resp = _urlreq.urlopen(req, timeout=timeout)
        return resp.status, resp.read()
    except _urlerr.HTTPError as e:
        return e.code, e.read()


def _auth_root_id(apigw_v1, api_id):
    return next(
        r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/"
    )


def _auth_execute_url(api_id, stage, path):
    # Path-based execute form: no *.localhost DNS needed.
    return f"http://localhost:{_EXECUTE_PORT}/_aws/execute-api/{api_id}/{stage}/{path}"


def _auth_wire_lambda_method(apigw_v1, api_id, resource_id, backend_fname, authorizer_id):
    apigw_v1.put_method(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        authorizationType="CUSTOM",
        authorizerId=authorizer_id,
    )
    apigw_v1.put_integration(
        restApiId=api_id,
        resourceId=resource_id,
        httpMethod="GET",
        type="AWS_PROXY",
        integrationHttpMethod="POST",
        uri=_auth_lambda_uri(backend_fname),
    )


def _auth_build_api(apigw_v1, backend_fname, authorizer_kwargs, path_parts=("secure",)):
    """API with a CUSTOM-guarded `GET /{part}` per entry in ``path_parts``."""
    api_id = apigw_v1.create_rest_api(name=f"v1-auth-{_uuid_mod.uuid4().hex[:6]}")["id"]
    root_id = _auth_root_id(apigw_v1, api_id)
    authorizer_id = apigw_v1.create_authorizer(restApiId=api_id, **authorizer_kwargs)["id"]
    for part in path_parts:
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart=part
        )["id"]
        _auth_wire_lambda_method(apigw_v1, api_id, resource_id, backend_fname, authorizer_id)
    dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
    apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)
    return api_id, authorizer_id


def test_apigwv1_authorizer_cache_is_scoped_per_method_arn(apigw_v1, lam, sqs):
    """A cached Allow grants only the method it was issued for.

    The canonical `Resource: event['methodArn']` policy covers exactly one
    method. Caching the allow/deny *decision* under a key without the method ARN
    replays that Allow on every other method the same token touches; caching the
    *policy* and re-evaluating it per request does not.
    """
    qname = _auth_counter_queue(sqs)
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(lam, "tok", _auth_token_authorizer_code(qname))
    api_id, _ = _auth_build_api(
        apigw_v1, backend,
        dict(name="tok", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
             authorizerResultTtlInSeconds=300),
        path_parts=("alpha", "beta"),
    )
    try:
        status, _ = _auth_http(
            _auth_execute_url(api_id, "test", "alpha"), headers={"Authorization": "allow-abc"}
        )
        assert status == 200
        assert _auth_count(sqs, qname) == 1

        status, body = _auth_http(
            _auth_execute_url(api_id, "test", "beta"), headers={"Authorization": "allow-abc"}
        )
        assert status == 403, "an Allow issued for /alpha must not carry over to /beta"
        assert json.loads(body) == {"Message": "User is not authorized to access this resource"}
        assert _auth_count(sqs, qname) == 1, "the cached policy is what gets re-evaluated"
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)
        _auth_delete_queue(sqs, qname)


_AUTH_IDENTITY_REQUEST_AUTHORIZER = (
    "def handler(event, context):\n"
    "    identity = event['requestContext']['identity']\n"
    "    return {\n"
    "        'principalId': 'u1',\n"
    "        'policyDocument': {'Version': '2012-10-17', 'Statement': [\n"
    "            {'Action': 'execute-api:Invoke', 'Effect': 'Allow',\n"
    "             'Resource': event['methodArn']}]},\n"
    "        'context': {'sourceIp': identity['sourceIp'],\n"
    "                    'userAgent': identity['userAgent']},\n"
    "    }\n"
)


def test_apigwv1_request_authorizer_event_has_identity(apigw_v1, lam):
    """A REQUEST authorizer event carries requestContext.identity, as in the
    AWS docs' REQUEST authorizer input example. Authorizers that read the
    caller's sourceIp or userAgent from it must not crash."""
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(lam, "req", _AUTH_IDENTITY_REQUEST_AUTHORIZER)
    api_id, _ = _auth_build_api(
        apigw_v1, backend,
        dict(name="req", type="REQUEST", authorizerUri=_auth_lambda_uri(authz),
             identitySource="method.request.header.Authorization",
             authorizerResultTtlInSeconds=0),
    )
    try:
        status, body = _auth_http(
            _auth_execute_url(api_id, "test", "secure"),
            headers={
                "Authorization": "anything",
                "User-Agent": "identity-test/1.0",
                "X-Forwarded-For": "203.0.113.7, 10.0.0.1",
            },
        )
        assert status == 200, body
        authorizer = json.loads(body)
        assert authorizer["sourceIp"] == "203.0.113.7"
        assert authorizer["userAgent"] == "identity-test/1.0"
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)


def test_apigwv1_authorizer_cache_is_scoped_per_stage(apigw_v1, lam, sqs):
    """API Gateway caches authorizer results per stage: a verdict computed on
    one stage never answers the same token on another."""
    qname = _auth_counter_queue(sqs)
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(lam, "tok", _auth_token_authorizer_code(qname))
    api_id, _ = _auth_build_api(
        apigw_v1, backend,
        dict(name="tok", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
             authorizerResultTtlInSeconds=300),
    )
    try:
        dep_id = apigw_v1.get_deployments(restApiId=api_id)["items"][0]["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="prod", deploymentId=dep_id)

        status, body = _auth_http(
            _auth_execute_url(api_id, "test", "secure"), headers={"Authorization": "allow-abc"}
        )
        assert status == 200
        assert "/test/GET/secure" in json.loads(body)["arn"]
        assert _auth_count(sqs, qname) == 1

        status, body = _auth_http(
            _auth_execute_url(api_id, "prod", "secure"), headers={"Authorization": "allow-abc"}
        )
        assert status == 200, body
        assert _auth_count(sqs, qname) == 2, "the test-stage entry must not serve prod"
        assert "/prod/GET/secure" in json.loads(body)["arn"]

        # The per-stage entries are independent: both now answer from cache.
        for stage in ("test", "prod"):
            status, _ = _auth_http(
                _auth_execute_url(api_id, stage, "secure"), headers={"Authorization": "allow-abc"}
            )
            assert status == 200
        assert _auth_count(sqs, qname) == 2
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)
        _auth_delete_queue(sqs, qname)


def test_apigwv1_authorizer_invalid_validation_expression_is_500(apigw_v1, lam):
    """CreateAuthorizer stores identityValidationExpression verbatim, so an
    uncompilable expression only fails on the data path — as a 500
    AUTHORIZER_CONFIGURATION_ERROR, not an exception out of the handler."""
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(
        lam, "tok",
        "def handler(event, context):\n"
        "    return {'principalId': 'p',\n"
        "            'policyDocument': {'Version': '2012-10-17', 'Statement': [\n"
        "                {'Action': 'execute-api:Invoke', 'Effect': 'Allow',\n"
        "                 'Resource': event['methodArn']}]}}\n",
    )
    api_id, _ = _auth_build_api(
        apigw_v1, backend,
        dict(name="tok", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
             identityValidationExpression="allow-[a-z",
             authorizerResultTtlInSeconds=0),
    )
    try:
        status, body = _auth_http(
            _auth_execute_url(api_id, "test", "secure"), headers={"Authorization": "allow-abc"}
        )
        assert status == 500
        assert json.loads(body) == {"message": "Internal server error"}
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)


def test_apigwv1_authorizer_without_principal_id_reaches_the_backend(apigw_v1, lam, sqs):
    """An Allow policy with no principalId is NOT a configuration error: the
    request reaches the backend with 200 and an authorizer context carrying no
    principalId (captured eu-north-1 2026-09-20 — HTTP 200, body "ok").

    Restores the coverage #1756 dropped. The sibling below is the contrast: a
    response with no policyDocument IS a configuration error, because API
    Gateway has nothing to authorize against.
    """
    qname = _auth_counter_queue(sqs)
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(
        lam, "noprincipal",
        _AUTH_MARK_PRELUDE
        + "def handler(event, context):\n"
        f"    _mark({qname!r})\n"
        "    return {'policyDocument': {'Version': '2012-10-17', 'Statement': [\n"
        "        {'Action': 'execute-api:Invoke', 'Effect': 'Allow',\n"
        "         'Resource': event['methodArn']}]}}\n",
    )
    api_id, _ = _auth_build_api(
        apigw_v1, backend,
        dict(name="noprincipal", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
             authorizerResultTtlInSeconds=0),
    )
    try:
        url = _auth_execute_url(api_id, "test", "secure")
        status, body = _auth_http(url, headers={"Authorization": "allow-abc"})
        assert status == 200, body
        context = json.loads(body)
        assert not (context or {}).get("principalId")
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)
        _auth_delete_queue(sqs, qname)


def test_apigwv1_authorizer_without_policy_document_is_500_and_not_cached(apigw_v1, lam, sqs):
    """A response with no policyDocument is a misconfigured authorizer: AWS
    answers 500 AuthorizerConfigurationException, not an implicit deny — and
    the malformed response is never cached."""
    qname = _auth_counter_queue(sqs)
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(
        lam, "nopolicy",
        _AUTH_MARK_PRELUDE
        + "def handler(event, context):\n"
        f"    _mark({qname!r})\n"
        "    return {'principalId': 'user|abc'}\n",
    )
    api_id, _ = _auth_build_api(
        apigw_v1, backend,
        dict(name="nopolicy", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
             authorizerResultTtlInSeconds=300),
    )
    try:
        url = _auth_execute_url(api_id, "test", "secure")
        for _ in range(2):
            status, body = _auth_http(url, headers={"Authorization": "allow-abc"})
            assert status == 500
            assert json.loads(body) == {"message": "Internal server error"}
        assert _auth_count(sqs, qname) == 2, "a configuration error must not be cached"
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)
        _auth_delete_queue(sqs, qname)


def test_apigwv1_authorizer_unparsable_ttl_falls_back_to_the_default(apigw_v1, lam, sqs):
    """UpdateAuthorizer applies JSON Patch without validating, so the TTL can be
    any string by the time the data plane reads it. An unparsable value falls
    back to the same default an absent one does (and does not raise).

    The PATCH goes over raw HTTP: botocore models the field as an integer and
    would raise while parsing the *response*, after the server already stored
    the string — which is exactly how an authorizer ends up in this state.
    """
    import urllib.request as _urlreq

    qname = _auth_counter_queue(sqs)
    backend = _auth_make_lambda(lam, "be", _AUTH_ECHO_BACKEND)
    authz = _auth_make_lambda(lam, "tok", _auth_token_authorizer_code(qname))
    api_id, authorizer_id = _auth_build_api(
        apigw_v1, backend,
        dict(name="tok", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
             authorizerResultTtlInSeconds=300),
    )
    try:
        patch = _urlreq.Request(
            f"{_endpoint}/restapis/{api_id}/authorizers/{authorizer_id}",
            data=json.dumps({"patchOperations": [{
                "op": "replace",
                "path": "/authorizerResultTtlInSeconds",
                "value": "not-a-number",
            }]}).encode(),
            headers={"Content-Type": "application/json"},
            method="PATCH",
        )
        patched = json.loads(_urlreq.urlopen(patch, timeout=30).read())
        assert patched["authorizerResultTtlInSeconds"] == "not-a-number"

        url = _auth_execute_url(api_id, "test", "secure")
        for _ in range(2):
            status, _ = _auth_http(url, headers={"Authorization": "allow-abc"})
            assert status == 200
        assert _auth_count(sqs, qname) == 1, "caching stays on at the default TTL"
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, backend)
        _auth_drop_lambda(lam, authz)
        _auth_delete_queue(sqs, qname)


def test_apigwv1_authorizer_cache_is_bounded():
    """The result cache is keyed on caller-supplied tokens, so it is capped
    rather than left to grow for the life of the process. Expired entries go
    first; beyond that the oldest insertions are evicted."""
    cache = apigateway_v1._authorizer_cache
    cap = apigateway_v1._AUTHORIZER_CACHE_MAX
    saved = dict(cache)
    cache.clear()
    try:
        expired_at = time.time() - 1
        for i in range(cap):
            apigateway_v1._cache_authorizer_result(("stale", i), expired_at, {}, {})
        assert len(cache) == cap

        # The next write is over the cap and prunes the expired entries first.
        apigateway_v1._cache_authorizer_result(("live", 0), time.time() + 300, {}, {})
        assert len(cache) == 1
        assert ("live", 0) in cache

        # With nothing expired to reclaim, the oldest insertions are evicted.
        for i in range(cap + 50):
            apigateway_v1._cache_authorizer_result(("live", i), time.time() + 300, {}, {})
        assert len(cache) <= cap
        assert ("live", cap + 49) in cache
    finally:
        cache.clear()
        cache.update(saved)
def _proxy_fb_wire(apigw_v1, api_id, resource_id, http_method, backend, **method_kwargs):
    apigw_v1.put_method(
        restApiId=api_id, resourceId=resource_id, httpMethod=http_method,
        **method_kwargs,
    )
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod=http_method,
        type="AWS_PROXY", integrationHttpMethod="POST", uri=_proxy_fb_uri(backend),
    )


def _proxy_fb_drop_lambda(lam, fname):
    try:
        lam.delete_function(FunctionName=fname)
    except ClientError:
        pass


def _proxy_fb_drop_api(apigw_v1, api_id):
    try:
        apigw_v1.delete_rest_api(restApiId=api_id)
    except ClientError:
        pass


def test_apigwv1_methodless_resource_falls_through_to_proxy(apigw_v1, lam):
    """A path-matched resource that does not serve the requested verb falls
    through to a `{proxy+}` elsewhere in the tree instead of failing the
    request. That covers an implicit intermediate node like `/jobs`, which
    exists only as the parent of `/jobs/{operation_type}`.

    Measured against real API Gateway (eu-central-1, MOCK integrations): only an
    exact resource+method match keeps a request on the specific resource."""
    proxy_backend = _proxy_fb_make_lambda(
        lam, "prx",
        "def handler(event, context):\n"
        "    return {'statusCode': 200,\n"
        "            'body': 'via-proxy:' + event['pathParameters']['proxy']}\n",
    )
    jobs_backend = _proxy_fb_make_lambda(
        lam, "job",
        "def handler(event, context):\n"
        "    return {'statusCode': 200,\n"
        "            'body': 'job:' + event['pathParameters']['operation_type']}\n",
    )
    api_id = apigw_v1.create_rest_api(name=f"v1-proxyfb-{_uuid_mod.uuid4().hex[:6]}")["id"]
    try:
        root_id = next(
            r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"]
            if r["path"] == "/"
        )
        proxy_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart="{proxy+}"
        )["id"]
        _proxy_fb_wire(apigw_v1, api_id, proxy_id, "ANY", proxy_backend,
                       authorizationType="NONE")
        jobs_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart="jobs"
        )["id"]
        op_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=jobs_id, pathPart="{operation_type}"
        )["id"]
        _proxy_fb_wire(apigw_v1, api_id, op_id, "GET", jobs_backend,
                       authorizationType="NONE")
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

        base = f"http://localhost:{_EXECUTE_PORT}/_aws/execute-api/{api_id}/test"

        # The specific resource still wins where it serves the verb.
        assert _proxy_fb_http(f"{base}/jobs/reboot") == (200, b"job:reboot")

        # /jobs itself declares no methods -> the sibling {proxy+} serves it.
        assert _proxy_fb_http(f"{base}/jobs", method="POST") == (200, b"via-proxy:jobs")
        assert _proxy_fb_http(f"{base}/jobs") == (200, b"via-proxy:jobs")

        # /jobs/{operation_type} declares GET only, so POST does not match it
        # either and lands on the proxy as well. Measured on real AWS: routing
        # is on the resource+method pair, not on the resource alone.
        assert _proxy_fb_http(f"{base}/jobs/reboot", method="POST") == (
            200, b"via-proxy:jobs/reboot")
    finally:
        _proxy_fb_drop_api(apigw_v1, api_id)
        _proxy_fb_drop_lambda(lam, proxy_backend)
        _proxy_fb_drop_lambda(lam, jobs_backend)


def test_apigwv1_proxy_fallthrough_reaches_past_a_guarded_sibling(apigw_v1, lam):
    """A guarded sibling method does not stop the fallthrough, because routing
    happens before authorization: an open root `{proxy+} ANY` alongside a
    protected `/admin POST` serves `GET /admin` from the unauthenticated proxy.

    This reads like an auth bypass, so it was measured rather than assumed. On
    real API Gateway (eu-central-1), with `/admin POST` at `AWS_IAM` and an open
    `{proxy+} ANY`, an unsigned `GET /admin` answered 200 from the proxy. The
    guarded verb itself stays guarded; it is the verbs the resource does not
    declare that leave it. Protecting a path therefore means protecting every
    method on it, or not putting an open `{proxy+}` above it."""
    proxy_backend = _proxy_fb_make_lambda(
        lam, "openprx",
        "def handler(event, context):\n"
        "    return {'statusCode': 200,\n"
        "            'body': 'via-proxy:' + event['pathParameters']['proxy']}\n",
    )
    admin_backend = _proxy_fb_make_lambda(
        lam, "admin",
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'body': 'admin-secret'}\n",
    )
    authz = _proxy_fb_make_lambda(
        lam, "denyall",
        "def handler(event, context):\n"
        "    return {'principalId': 'p',\n"
        "            'policyDocument': {'Version': '2012-10-17', 'Statement': [\n"
        "                {'Action': 'execute-api:Invoke', 'Effect': 'Deny',\n"
        "                 'Resource': event['methodArn']}]}}\n",
    )
    api_id = apigw_v1.create_rest_api(name=f"v1-proxyfb-{_uuid_mod.uuid4().hex[:6]}")["id"]
    try:
        root_id = next(
            r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"]
            if r["path"] == "/"
        )
        proxy_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart="{proxy+}"
        )["id"]
        _proxy_fb_wire(apigw_v1, api_id, proxy_id, "ANY", proxy_backend,
                       authorizationType="NONE")
        admin_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart="admin"
        )["id"]
        auth_id = apigw_v1.create_authorizer(
            restApiId=api_id, name="denyall", type="TOKEN",
            authorizerUri=_proxy_fb_uri(authz), authorizerResultTtlInSeconds=0,
        )["id"]
        _proxy_fb_wire(apigw_v1, api_id, admin_id, "POST", admin_backend,
                       authorizationType="CUSTOM", authorizerId=auth_id)
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

        base = f"http://localhost:{_EXECUTE_PORT}/_aws/execute-api/{api_id}/test"

        # The guarded verb is enforced by the authorizer.
        status, body = _proxy_fb_http(f"{base}/admin", method="POST",
                                      headers={"Authorization": "t"})
        assert status == 403
        assert b"admin-secret" not in body

        # /admin declares POST only, so every other verb leaves the resource and
        # lands on the open proxy — authorization on the sibling method does not
        # hold the path. Verified against real AWS before pinning it here.
        for verb in ("GET", "DELETE"):
            assert _proxy_fb_http(f"{base}/admin", method=verb) == (
                200, b"via-proxy:admin"), f"{verb} /admin did not reach the proxy"

        # The proxy still serves paths that are genuinely its own.
        assert _proxy_fb_http(f"{base}/public/thing") == (200, b"via-proxy:public/thing")
    finally:
        _proxy_fb_drop_api(apigw_v1, api_id)
        _proxy_fb_drop_lambda(lam, proxy_backend)
        _proxy_fb_drop_lambda(lam, admin_backend)
        _proxy_fb_drop_lambda(lam, authz)


def test_apigwv1_cors_preflight_only_resource_falls_through(apigw_v1, lam):
    """The shape real deployments actually have: an intermediate that carries a
    CORS `OPTIONS` preflight and nothing else.

    CDK and Serverless both add that preflight, so the intermediate is never
    method-less in practice — it simply does not serve the verb being asked
    for. Real AWS falls through here too (measured, eu-central-1), which is why
    the fallthrough triggers on "does not serve this verb" rather than on "has
    no methods": the narrower rule would miss every API we deploy."""
    proxy_backend = _proxy_fb_make_lambda(
        lam, "corsprx",
        "def handler(event, context):\n"
        "    return {'statusCode': 200,\n"
        "            'body': 'via-proxy:' + event['pathParameters']['proxy']}\n",
    )
    preflight_backend = _proxy_fb_make_lambda(
        lam, "corspre",
        "def handler(event, context):\n"
        "    return {'statusCode': 200, 'body': 'preflight'}\n",
    )
    api_id = apigw_v1.create_rest_api(name=f"v1-proxyfb-{_uuid_mod.uuid4().hex[:6]}")["id"]
    try:
        root_id = next(
            r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"]
            if r["path"] == "/"
        )
        proxy_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart="{proxy+}"
        )["id"]
        _proxy_fb_wire(apigw_v1, api_id, proxy_id, "ANY", proxy_backend,
                       authorizationType="NONE")
        cors_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root_id, pathPart="remote_connection"
        )["id"]
        _proxy_fb_wire(apigw_v1, api_id, cors_id, "OPTIONS", preflight_backend,
                       authorizationType="NONE")
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="test", deploymentId=dep_id)

        base = f"http://localhost:{_EXECUTE_PORT}/_aws/execute-api/{api_id}/test"

        # OPTIONS is declared, so it stays on the resource.
        assert _proxy_fb_http(f"{base}/remote_connection", method="OPTIONS") == (
            200, b"preflight")

        # GET is not, so it falls through to the sibling proxy.
        assert _proxy_fb_http(f"{base}/remote_connection") == (
            200, b"via-proxy:remote_connection")
    finally:
        _proxy_fb_drop_api(apigw_v1, api_id)
        _proxy_fb_drop_lambda(lam, proxy_backend)
        _proxy_fb_drop_lambda(lam, preflight_backend)


def test_apigwv1_aws_iam_method_fills_caller_identity(apigw_v1, lam, cognito_idp, cognito_identity):
    """An AWS_IAM method reports the resolved caller in requestContext.identity:
    accessKey/accountId/caller/user/userArn for any resolvable key, plus the
    four cognito* fields (documented CognitoSignIn format) when the request is
    signed with identity-pool credentials."""
    import http.client as _http
    import uuid as _uuid

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    fname = f"intg-v1-iam-ident-{_uuid.uuid4().hex[:8]}"
    code = (b"import json\n"
            b"def handler(event, context):\n"
            b"    return {'statusCode': 200, 'body': json.dumps(event['requestContext']['identity'])}\n")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )

    api_id = apigw_v1.create_rest_api(name=f"v1-iam-ident-{fname}")["id"]
    pool_id = client_id = None
    try:
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root["id"], pathPart="whoami",
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            authorizationType="AWS_IAM",
        )
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=(
                f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
            ),
        )
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)

        host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"

        def signed_call(creds):
            req = AWSRequest(method="GET", url=f"http://{host}/dev/whoami", headers={"Host": host})
            SigV4Auth(creds, "execute-api", "us-east-1").add_auth(req)
            conn = _http.HTTPConnection("127.0.0.1", _EXECUTE_PORT)
            conn.request("GET", "/dev/whoami", headers=dict(req.headers))
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read().decode())

        status, ident = signed_call(Credentials("test", "test"))
        assert status == 200
        assert ident["accessKey"] == "test"
        assert ident["accountId"] == "000000000000"
        assert ident["userArn"] == "arn:aws:iam::000000000000:root"
        assert ident["cognitoIdentityId"] is None

        # Identity-pool credentials carry the cognito* fields.
        pool_id = cognito_idp.create_user_pool(PoolName=f"iam-ident-{fname}")["UserPool"]["Id"]
        client_id = cognito_idp.create_user_pool_client(
            UserPoolId=pool_id, ClientName="c",
            ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
        cognito_idp.admin_create_user(UserPoolId=pool_id, Username="u", MessageAction="SUPPRESS")
        cognito_idp.admin_set_user_password(
            UserPoolId=pool_id, Username="u", Password="Passw0rd!x", Permanent=True)
        id_token = cognito_idp.initiate_auth(
            ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": "u", "PASSWORD": "Passw0rd!x"},
        )["AuthenticationResult"]["IdToken"]
        provider = f"cognito-idp.us-east-1.amazonaws.com/{pool_id}"
        idpool = cognito_identity.create_identity_pool(
            IdentityPoolName=f"ip-{fname}", AllowUnauthenticatedIdentities=False,
            CognitoIdentityProviders=[{"ProviderName": provider, "ClientId": client_id}],
        )["IdentityPoolId"]
        cognito_identity.set_identity_pool_roles(
            IdentityPoolId=idpool,
            Roles={"authenticated": "arn:aws:iam::000000000000:role/AuthPoolRole"})
        logins = {provider: id_token}
        identity_id = cognito_identity.get_id(IdentityPoolId=idpool, Logins=logins)["IdentityId"]
        c = cognito_identity.get_credentials_for_identity(
            IdentityId=identity_id, Logins=logins)["Credentials"]

        status, ident = signed_call(
            Credentials(c["AccessKeyId"], c["SecretKey"], c["SessionToken"]))
        assert status == 200
        assert ident["userArn"] == (
            "arn:aws:sts::000000000000:assumed-role/AuthPoolRole/CognitoIdentityCredentials")
        assert ident["cognitoIdentityId"] == identity_id
        assert ident["cognitoIdentityPoolId"] == idpool
        assert ident["cognitoAuthenticationType"] == "authenticated"
        assert ident["cognitoAuthenticationProvider"].startswith(f"{provider},{provider}:CognitoSignIn:")
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)


def test_apigwv1_aws_iam_identity_names_cross_account_callers_account(apigw_v1, lam):
    import http.client as _http
    import uuid as _uuid

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    caller_account = "444455556666"
    fname = f"intg-v1-iam-xacct-{_uuid.uuid4().hex[:8]}"
    code = (b"import json\n"
            b"def handler(event, context):\n"
            b"    rc = event['requestContext']\n"
            b"    return {'statusCode': 200, 'body': json.dumps({'identity': rc['identity'], 'accountId': rc['accountId']})}\n")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    iam_c = _account_client("iam", caller_account)
    role_name = f"xacct-caller-{fname[-8:]}"
    with contextlib.ExitStack() as cleanup:
        lam.create_function(
            FunctionName=fname, Runtime="python3.12",
            Role="arn:aws:iam::000000000000:role/test-role",
            Handler="index.handler", Code={"ZipFile": buf.getvalue()},
        )
        cleanup.callback(lam.delete_function, FunctionName=fname)
        iam_c.create_role(RoleName=role_name, AssumeRolePolicyDocument=json.dumps({
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Principal": {"AWS": f"arn:aws:iam::{caller_account}:root"},
                           "Action": "sts:AssumeRole"}],
        }))
        cleanup.callback(iam_c.delete_role, RoleName=role_name)
        api_id = apigw_v1.create_rest_api(name=f"v1-iam-xacct-{fname}")["id"]
        cleanup.callback(apigw_v1.delete_rest_api, restApiId=api_id)
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root["id"], pathPart="whoami",
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            authorizationType="AWS_IAM",
        )
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=(
                f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
            ),
        )
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)

        c = _account_client("sts", caller_account).assume_role(
            RoleArn=f"arn:aws:iam::{caller_account}:role/{role_name}", RoleSessionName="xacct",
        )["Credentials"]
        host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
        req = AWSRequest(method="GET", url=f"http://{host}/dev/whoami", headers={"Host": host})
        SigV4Auth(Credentials(c["AccessKeyId"], c["SecretAccessKey"], c["SessionToken"]),
                  "execute-api", "us-east-1").add_auth(req)
        conn = _http.HTTPConnection("127.0.0.1", _EXECUTE_PORT)
        conn.request("GET", "/dev/whoami", headers=dict(req.headers))
        resp = conn.getresponse()
        body = json.loads(resp.read().decode())
        assert resp.status == 200
        assert body["identity"]["userArn"] == f"arn:aws:sts::{caller_account}:assumed-role/{role_name}/xacct"
        assert body["identity"]["accountId"] == caller_account
        assert body["accountId"] == "000000000000"


@pytest.mark.auth_contract
def test_apigwv1_methods_without_aws_iam_read_no_credentials(auth_enabled, iam_user, apigw_v1, apigw, cognito_idp):
    """NONE and COGNITO_USER_POOLS methods and an HTTP API route without authorization ignore the SigV4 signer."""
    import http.client as _http

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    pool = cognito_idp.create_user_pool(PoolName="none-methods")["UserPool"]
    api = apigw_v1.create_rest_api(name="none-methods")["id"]
    http_api = apigw.create_api(Name="none-route", ProtocolType="HTTP")["ApiId"]
    try:
        root = apigw_v1.get_resources(restApiId=api)["items"][0]["id"]
        authorizer = apigw_v1.create_authorizer(
            restApiId=api, name="pool", type="COGNITO_USER_POOLS", providerARNs=[pool["Arn"]],
            identitySource="method.request.header.Authorization")["id"]
        for part, kind in ((None, "NONE"), ("cognito", "COGNITO_USER_POOLS"), ("iam", "AWS_IAM")):
            resource = apigw_v1.create_resource(restApiId=api, parentId=root, pathPart=part)["id"] if part else root
            method = {"restApiId": api, "resourceId": resource, "httpMethod": "GET"}
            extra = {"authorizerId": authorizer} if kind == "COGNITO_USER_POOLS" else {}
            apigw_v1.put_method(**method, authorizationType=kind, **extra)
            apigw_v1.put_integration(
                **method, type="MOCK", requestTemplates={"application/json": '{"statusCode": 200}'})
            apigw_v1.put_method_response(**method, statusCode="200")
            apigw_v1.put_integration_response(**method, statusCode="200", responseTemplates={"application/json": "{}"})
        apigw_v1.create_deployment(restApiId=api, stageName="p")
        integration = apigw.create_integration(  # nothing listens there: reaching it answers 502
            ApiId=http_api, IntegrationType="HTTP_PROXY", IntegrationMethod="GET", IntegrationUri="http://127.0.0.1:9",
            PayloadFormatVersion="1.0")["IntegrationId"]
        apigw.create_route(ApiId=http_api, RouteKey="GET /open", Target=f"integrations/{integration}")
        apigw.create_stage(ApiId=http_api, StageName="$default", AutoDeploy=True)

        def status(api_id, path, credentials):
            host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
            request = AWSRequest(method="GET", url=f"http://{host}{path}", headers={"Host": host})
            SigV4Auth(credentials, "execute-api", "us-east-1").add_auth(request)
            conn = _http.HTTPConnection("127.0.0.1", _EXECUTE_PORT, timeout=10)
            try:
                conn.request("GET", path, headers=dict(request.headers))
                return conn.getresponse().status
            finally:
                conn.close()

        allowed = iam_user(policy={"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "execute-api:Invoke", "Resource": "*"}]})
        with _contract_signing_credentials(allowed) as allowed_key, \
                _contract_signing_credentials(iam_user()) as bare_key:
            assert status(api, "/p/iam", allowed_key) == 200
            assert status(api, "/p/iam", bare_key) == (403 if auth_enabled else 200)
            unknown = Credentials("AKIAUNKNOWNKEY000001", "secret")
            for signer in (bare_key, Credentials(bare_key.access_key, "wrong-secret"), unknown):
                assert status(api, "/p/", signer) == 200
                assert status(api, "/p/cognito", signer) == 401
                assert status(http_api, "/open", signer) == 502
    finally:
        apigw_v1.delete_rest_api(restApiId=api)
        apigw.delete_api(ApiId=http_api)
        cognito_idp.delete_user_pool(UserPoolId=pool["Id"])


@pytest.mark.auth_contract
def test_apigwv1_aws_iam_method_refuses_an_authorization_header_that_is_not_sigv4(auth_enabled, iam_user, apigw_v1):
    """An AWS_IAM method refuses an Authorization header that is not SigV4, with API Gateway's message for each."""
    import http.client as _http
    from urllib.parse import urlsplit

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest

    api = apigw_v1.create_rest_api(name="foreign-authorization")["id"]
    try:
        root = apigw_v1.get_resources(restApiId=api)["items"][0]["id"]
        for part, kind in (("iam", "AWS_IAM"), ("open", "NONE")):
            resource = apigw_v1.create_resource(restApiId=api, parentId=root, pathPart=part)["id"]
            method = {"restApiId": api, "resourceId": resource, "httpMethod": "GET"}
            apigw_v1.put_method(**method, authorizationType=kind)
            apigw_v1.put_integration(
                **method, type="MOCK", requestTemplates={"application/json": '{"statusCode": 200}'})
            apigw_v1.put_method_response(**method, statusCode="200")
            apigw_v1.put_integration_response(**method, statusCode="200", responseTemplates={"application/json": "{}"})
        apigw_v1.create_deployment(restApiId=api, stageName="s")
        host = f"{api}.execute-api.localhost:{_EXECUTE_PORT}"

        edits = {
            "bearer": lambda v: "Bearer x",
            "lower-case": lambda v: v.replace("AWS4-HMAC-SHA256", "aws4-hmac-sha256", 1),
            "sha512": lambda v: v.replace("AWS4-HMAC-SHA256", "AWS4-HMAC-SHA512", 1),
            "sigv4a-name": lambda v: v.replace("AWS4-HMAC-SHA256", "AWS4-ECDSA-P256-SHA256", 1),
            "leading-space": lambda v: " " + v,
        }

        def call(path, credentials, change=""):
            request = AWSRequest(method="GET", url=f"http://{host}{path}", headers={"Host": host})
            SigV4Auth(credentials, "execute-api", "us-east-1").add_auth(request)
            if change:
                request.headers.replace_header("Authorization", edits[change](request.headers["Authorization"]))
            conn = _http.HTTPConnection("127.0.0.1", _EXECUTE_PORT, timeout=10)
            try:
                conn.request("GET", urlsplit(request.url).path, headers=dict(request.headers))
                response = conn.getresponse()
                body = json.loads(response.read() or b"{}")
                return response.status, response.getheader("x-amzn-ErrorType"), body.get("message")
            finally:
                conn.close()

        user = iam_user(policy=_ALLOW_INVOKE)
        with _contract_signing_credentials(user) as key:
            assert call("/s/iam", key)[0] == 200
            assert call("/s/iam", key, "leading-space")[0] == 200
            foreign = {change: call("/s/iam", key, change) for change in list(edits)[:4]}
            if auth_enabled:
                assert {change: answer[:2] for change, answer in foreign.items()} == dict.fromkeys(
                    foreign, (403, "IncompleteSignatureException"))
                assert foreign["bearer"][2].startswith("Invalid key=value pair (missing equal-sign) in Authorization")
                assert foreign["lower-case"][2] == "Algorithm must start with 'AWS4-'; got 'aws4-hmac-sha256'"
                assert foreign["sha512"][2] == "Unsupported AWS 'algorithm': 'AWS4-HMAC-SHA512'. "
                assert foreign["sigv4a-name"][2] == (
                    "'x-amz-region-set' must be a 'SignedHeader' in Authorization or passed as a Query Parameter "
                    "'X-Amz-Region-Set'")
            else:
                assert {answer[0] for answer in foreign.values()} == {200}
            for change in edits:
                assert call("/s/open", key, change)[0] == 200
    finally:
        apigw_v1.delete_rest_api(restApiId=api)


def _v1_signed_token(claims: dict) -> str:
    """Mint an RS256 token signed with the local Cognito pool key."""
    import base64 as _b64

    from ministack.services import cognito as _cognito

    pool_id = str(claims.get("iss", "")).rsplit("/", 1)[-1]
    key, jwk = _cognito._pool_signing_key(pool_id, "id" if claims.get("token_use") == "id" else "access")
    if key is None:
        pytest.skip("cryptography-backed Cognito signing key unavailable")

    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding

    header = {"alg": "RS256", "kid": jwk["kid"]}
    h = _b64.urlsafe_b64encode(json.dumps(header).encode()).rstrip(b"=").decode()
    p = _b64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    sig = key.sign(f"{h}.{p}".encode(), padding.PKCS1v15(), hashes.SHA256())
    s = _b64.urlsafe_b64encode(sig).rstrip(b"=").decode()
    return f"{h}.{p}.{s}"


def test_apigwv1_cognito_user_pools_authorizer_enforced(apigw_v1, lam, cognito_idp):
    """A COGNITO_USER_POOLS method verifies the pool token and injects claims.

    The REST path previously served these methods unconditionally, so an
    anonymous request reached the backend and requestContext.authorizer.claims
    was never populated.
    """
    import urllib.error as _urlerr
    import urllib.request as _urlreq
    import uuid as _uuid

    suffix = _uuid.uuid4().hex[:8]
    fname = f"intg-v1-cognito-{suffix}"
    code = (
        b"import json\n"
        b"def handler(event, context):\n"
        b"    auth = event.get('requestContext', {}).get('authorizer')\n"
        b"    return {'statusCode': 200, 'body': json.dumps(auth)}\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )

    pool_id = cognito_idp.create_user_pool(PoolName=f"apigwv1-{suffix}")["UserPool"]["Id"]
    pool_region = pool_id.split("_")[0]
    issuer = f"https://cognito-idp.{pool_region}.amazonaws.com/{pool_id}"
    pool_arn = f"arn:aws:cognito-idp:{pool_region}:000000000000:userpool/{pool_id}"

    api_id = apigw_v1.create_rest_api(name=f"v1-cognito-{suffix}")["id"]
    try:
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root["id"], pathPart="private",
        )["id"]
        authorizer_id = apigw_v1.create_authorizer(
            restApiId=api_id, name="pool-auth", type="COGNITO_USER_POOLS",
            providerARNs=[pool_arn],
            identitySource="method.request.header.Authorization",
        )["id"]
        apigw_v1.put_method(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            authorizationType="COGNITO_USER_POOLS", authorizerId=authorizer_id,
        )
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=(
                f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
            ),
        )
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)

        host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
        url = f"http://{host}/dev/private"

        def _call(token):
            req = _urlreq.Request(url, method="GET")
            req.add_header("Host", host)
            if token is not None:
                req.add_header("Authorization", token)
            try:
                r = _urlreq.urlopen(req)
                return r.status, r.read()
            except _urlerr.HTTPError as e:
                return e.code, e.read()

        now = int(time.time())

        def _claims(**overrides):
            base = {
                "sub": "user-123", "iss": issuer, "aud": "client-1",
                "token_use": "id", "iat": now, "exp": now + 3600,
                "cognito:username": "alice", "cognito:groups": ["admins", "staff"],
            }
            base.update(overrides)
            return base

        # No token at all: the gap this closes — previously a 200.
        assert _call(None)[0] == 401
        # Structurally invalid token.
        assert _call("not-a-jwt")[0] == 401
        # Correctly signed but expired.
        assert _call(_v1_signed_token(_claims(exp=now - 60)))[0] == 401
        # Signed by this pool's key but claiming another pool as issuer.
        other = f"https://cognito-idp.{pool_region}.amazonaws.com/{pool_region}_ffffffff"
        assert _call(_v1_signed_token(_claims(iss=other)))[0] == 401
        # Tampered payload fails the signature check.
        good = _v1_signed_token(_claims())
        h, _p, s = good.split(".")
        forged = json.dumps(_claims(sub="attacker")).encode()
        import base64 as _b64
        tampered = f"{h}.{_b64.urlsafe_b64encode(forged).rstrip(b'=').decode()}.{s}"
        assert _call(tampered)[0] == 401

        # Valid token: 200, with claims stringified as the backend sees them.
        status, body = _call(good)
        assert status == 200
        auth = json.loads(body)
        assert auth["claims"]["sub"] == "user-123"
        assert auth["claims"]["cognito:username"] == "alice"
        # A list claim arrives space-joined in brackets, as on AWS.
        assert auth["claims"]["cognito:groups"] == "[admins staff]"

        # The Bearer prefix is tolerated.
        assert _call(f"Bearer {good}")[0] == 200
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def test_apigwv1_cognito_authorization_scopes(apigw_v1, lam, cognito_idp):
    """authorizationScopes on the method turns the check into an OAuth one."""
    import urllib.error as _urlerr
    import urllib.request as _urlreq
    import uuid as _uuid

    suffix = _uuid.uuid4().hex[:8]
    fname = f"intg-v1-scope-{suffix}"
    code = b"def handler(event, context):\n    return {'statusCode': 200, 'body': 'ok'}\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam.create_function(
        FunctionName=fname, Runtime="python3.12",
        Role="arn:aws:iam::000000000000:role/test-role",
        Handler="index.handler", Code={"ZipFile": buf.getvalue()},
    )

    pool_id = cognito_idp.create_user_pool(PoolName=f"apigwv1-scope-{suffix}")["UserPool"]["Id"]
    pool_region = pool_id.split("_")[0]
    issuer = f"https://cognito-idp.{pool_region}.amazonaws.com/{pool_id}"
    pool_arn = f"arn:aws:cognito-idp:{pool_region}:000000000000:userpool/{pool_id}"

    api_id = apigw_v1.create_rest_api(name=f"v1-scope-{suffix}")["id"]
    try:
        root = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/")
        resource_id = apigw_v1.create_resource(
            restApiId=api_id, parentId=root["id"], pathPart="files",
        )["id"]
        authorizer_id = apigw_v1.create_authorizer(
            restApiId=api_id, name="pool-auth", type="COGNITO_USER_POOLS",
            providerARNs=[pool_arn],
        )["id"]
        method = apigw_v1.put_method(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            authorizationType="COGNITO_USER_POOLS", authorizerId=authorizer_id,
            authorizationScopes=["files/read"],
        )
        # PutMethod used to discard the field, so GetMethod never reported it.
        assert method["authorizationScopes"] == ["files/read"]

        apigw_v1.put_integration(
            restApiId=api_id, resourceId=resource_id, httpMethod="GET",
            type="AWS_PROXY", integrationHttpMethod="POST",
            uri=(
                f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                f"arn:aws:lambda:us-east-1:000000000000:function:{fname}/invocations"
            ),
        )
        dep_id = apigw_v1.create_deployment(restApiId=api_id)["id"]
        apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=dep_id)

        host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
        url = f"http://{host}/dev/files"
        now = int(time.time())

        def _call(token):
            req = _urlreq.Request(url, method="GET")
            req.add_header("Host", host)
            req.add_header("Authorization", token)
            try:
                return _urlreq.urlopen(req).status
            except _urlerr.HTTPError as e:
                return e.code

        base = {"sub": "u1", "iss": issuer, "iat": now, "exp": now + 3600}

        assert _call(_v1_signed_token({**base, "scope": "files/read files/write"})) == 200
        # AWS documents 401 when none of the method's OAuth scopes match.
        assert _call(_v1_signed_token({**base, "scope": "other/scope"})) == 401
        assert json.loads(_auth_http(url, headers={"Host": host, "Authorization": _v1_signed_token({**base, "scope": "other/scope"})})[1]) == {"message": "Unauthorized"}
        # An ID token carries no scopes at all, so it can never satisfy one.
        assert _call(_v1_signed_token({**base, "token_use": "id", "aud": "c1"})) == 401
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        lam.delete_function(FunctionName=fname)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


@pytest.mark.parametrize("basic", [False, True])
def test_apigwv1_cognito_client_credentials_http(apigw_v1, cognito_idp, basic):
    """Real token endpoint -> REST Cognito authorizer, including OAuth refusals."""
    import base64
    import urllib.error
    import urllib.request
    from urllib.parse import urlencode

    suffix = _uuid_mod.uuid4().hex[:8]
    pool = cognito_idp.create_user_pool(PoolName=f"m2m-rest-{suffix}")["UserPool"]
    pool_id = pool["Id"]
    api_id = apigw_v1.create_rest_api(name=f"m2m-rest-{suffix}")["id"]
    try:
        cognito_idp.create_user_pool_domain(UserPoolId=pool_id, Domain=f"m2m-rest-{suffix}")
        cognito_idp.create_resource_server(
            UserPoolId=pool_id, Identifier="api", Name="api",
            Scopes=[{"ScopeName": s, "ScopeDescription": s} for s in ("read", "write", "admin")],
        )
        client = cognito_idp.create_user_pool_client(
            UserPoolId=pool_id, ClientName="m2m", GenerateSecret=True,
            AllowedOAuthFlowsUserPoolClient=True, AllowedOAuthFlows=["client_credentials"],
            AllowedOAuthScopes=["api/read", "api/write"],
        )["UserPoolClient"]
        authorizer = apigw_v1.create_authorizer(
            restApiId=api_id, name="pool", type="COGNITO_USER_POOLS", providerARNs=[pool["Arn"]],
            identitySource="method.request.header.Authorization", authorizerResultTtlInSeconds=0,
        )
        root_id = _auth_root_id(apigw_v1, api_id)
        args = dict(restApiId=api_id, resourceId=root_id, httpMethod="GET")
        apigw_v1.put_method(**args, authorizationType="COGNITO_USER_POOLS", authorizerId=authorizer["id"],
                            authorizationScopes=["api/read", "api/admin"])
        apigw_v1.put_integration(**args, type="MOCK", requestTemplates={"application/json": '{"statusCode":200}'})
        apigw_v1.put_method_response(**args, statusCode="200")
        apigw_v1.put_integration_response(**args, statusCode="200", responseTemplates={"application/json": '{"ok":true}'})
        apigw_v1.create_deployment(restApiId=api_id, stageName="dev")
        assert apigw_v1.get_method(**args)["authorizationScopes"] == ["api/read", "api/admin"]

        def get_token(scope):
            form = {"grant_type": "client_credentials"}
            if scope is not None:
                form["scope"] = scope
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
            if basic:
                credentials = base64.b64encode(f"{client['ClientId']}:{client['ClientSecret']}".encode()).decode()
                headers["Authorization"] = f"Basic {credentials}"
            else:
                form.update(client_id=client["ClientId"], client_secret=client["ClientSecret"])
            request = urllib.request.Request(f"{_endpoint}/oauth2/token", data=urlencode(form).encode(), headers=headers)
            try:
                response = urllib.request.urlopen(request, timeout=30)
            except urllib.error.HTTPError as exc:
                response = exc
            with response:
                return response.status, json.loads(response.read())

        def call(token=None):
            headers = {"Host": f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"}
            if token is not None:
                headers["Authorization"] = f"Bearer {token}"
            request = urllib.request.Request(f"{_endpoint}/dev/", headers=headers)
            try:
                response = urllib.request.urlopen(request, timeout=30)
            except urllib.error.HTTPError as exc:
                response = exc
            with response:
                return response.status, json.loads(response.read()), {k.lower(): v for k, v in response.headers.items()}

        for scope in ("api/read", "api/read api/write", None):
            status, response = get_token(scope)
            assert status == 200, response
            jwt = response["access_token"]
            payload = jwt.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
            assert claims["iss"] == f"https://cognito-idp.us-east-1.amazonaws.com/{pool_id}"
            assert claims["token_use"] == "access"
            assert claims["client_id"] == client["ClientId"]
            assert set(claims["scope"].split()) == set((scope or "api/read api/write").split())
            assert call(jwt)[:2] == (200, {"ok": True})
        status, response = get_token("api/write")
        assert status == 200, response
        insufficient = response["access_token"]
        for jwt in (insufficient, None):
            status, body, headers = call(jwt)
            assert (status, body) == (401, {"message": "Unauthorized"})
            assert headers["x-amzn-errortype"] == "UnauthorizedException"
        for scope, error in (("api/admin", "invalid_grant"), ("api/missing", "invalid_scope"),
                             ("api/read api/admin", "invalid_grant"), ("api/admin bogus/x", "invalid_grant")):
            status, response = get_token(scope)
            assert status == 400, response
            assert response["error"] == error
            assert "access_token" not in response

        # A scope failure must use UNAUTHORIZED, including a deployed override.
        for kind, code in (("UNAUTHORIZED", "418"), ("ACCESS_DENIED", "419")):
            apigw_v1.put_gateway_response(
                restApiId=api_id, responseType=kind, statusCode=code,
                responseTemplates={"application/json": '{"type":"' + kind + '"}'},
            )
        apigw_v1.create_deployment(restApiId=api_id, stageName="dev")
        assert call(insufficient)[:2] == (418, {"type": "UNAUTHORIZED"})
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


# ---- Data plane: gateway responses ----

_GWRESP_AUTHORIZER = (
    "def handler(event, context):\n"
    "    headers = {k.lower(): v for k, v in (event.get('headers') or {}).items()}\n"
    "    token = event.get('authorizationToken') or headers.get('authorization', '')\n"
    "    if token == 'unauth':\n"
    "        raise Exception('Unauthorized')\n"
    "    if token == 'crash':\n"
    "        raise ValueError('boom')\n"
    "    effect = 'Deny' if token == 'deny' else 'Allow'\n"
    "    policy = {'policyDocument': {'Version': '2012-10-17', 'Statement': [\n"
    "        {'Action': 'execute-api:Invoke', 'Effect': effect,\n"
    "         'Resource': event['methodArn'].split('/')[0] + '/*'}]}}\n"
    "    if token != 'noprincipal':\n"
    "        policy['principalId'] = 'u1'\n"
    "    return policy\n"
)
_GWRESP_MISSING_FN = "v1-gwresp-does-not-exist"


@pytest.fixture(scope="module")
def gwresp_api(apigw_v1, lam):
    """A deployed API (stage s1, variable sv) serving MOCK /mock and /mock500,
    TOKEN-guarded /auth/{x}, AWS_IAM /iam and an AWS_PROXY /nolambda naming a
    missing function."""
    authz = _auth_make_lambda(lam, "gwresp", _GWRESP_AUTHORIZER)
    api_id = apigw_v1.create_rest_api(name=f"v1-gwresp-{_uuid_mod.uuid4().hex[:6]}")["id"]
    root_id = _auth_root_id(apigw_v1, api_id)
    authorizer_id = apigw_v1.create_authorizer(
        restApiId=api_id, name="tok", type="TOKEN", authorizerUri=_auth_lambda_uri(authz),
        identitySource="method.request.header.Authorization", authorizerResultTtlInSeconds=0,
    )["id"]

    def mock(path_part, parent=root_id, status="200", **method_kwargs):
        rid = apigw_v1.create_resource(restApiId=api_id, parentId=parent, pathPart=path_part)["id"]
        method_kwargs.setdefault("authorizationType", "NONE")
        apigw_v1.put_method(restApiId=api_id, resourceId=rid, httpMethod="GET", **method_kwargs)
        apigw_v1.put_integration(
            restApiId=api_id, resourceId=rid, httpMethod="GET", type="MOCK",
            requestTemplates={"application/json": f'{{"statusCode": {status}}}'},
        )
        apigw_v1.put_integration_response(
            restApiId=api_id, resourceId=rid, httpMethod="GET", statusCode="200",
            responseTemplates={"application/json": '{"ok":true}'},
        )
        apigw_v1.put_integration_response(
            restApiId=api_id, resourceId=rid, httpMethod="GET", statusCode="500", selectionPattern="500",
            responseTemplates={"application/json": '{"mock":"500"}'},
        )
        return rid

    request_authorizer_id = apigw_v1.create_authorizer(
        restApiId=api_id, name="req", type="REQUEST", authorizerUri=_auth_lambda_uri(authz),
        identitySource="method.request.header.Authorization", authorizerResultTtlInSeconds=0,
    )["id"]
    missing_authorizer_id = apigw_v1.create_authorizer(
        restApiId=api_id, name="missing", type="TOKEN", authorizerUri=_auth_lambda_uri(_GWRESP_MISSING_FN),
        identitySource="method.request.header.Authorization", authorizerResultTtlInSeconds=0,
    )["id"]

    mock("mock")
    mock("mock500", status="500")
    auth_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="auth")["id"]
    mock("{x}", parent=auth_id, authorizationType="CUSTOM", authorizerId=authorizer_id)
    req_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="req")["id"]
    mock("{x}", parent=req_id, authorizationType="CUSTOM", authorizerId=request_authorizer_id)
    missing_id = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="authmissing")["id"]
    mock("{x}", parent=missing_id, authorizationType="CUSTOM", authorizerId=missing_authorizer_id)
    mock("iam", authorizationType="AWS_IAM")
    rid = apigw_v1.create_resource(restApiId=api_id, parentId=root_id, pathPart="nolambda")["id"]
    apigw_v1.put_method(restApiId=api_id, resourceId=rid, httpMethod="GET", authorizationType="NONE")
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=rid, httpMethod="GET", type="AWS_PROXY",
        integrationHttpMethod="POST", uri=_auth_lambda_uri(_GWRESP_MISSING_FN),
    )
    apigw_v1.create_deployment(restApiId=api_id, stageName="s1", variables={"sv": "stagevar-v"})
    try:
        yield api_id
    finally:
        _auth_drop_api(apigw_v1, api_id)
        _auth_drop_lambda(lam, authz)


def _gwresp_deploy(apigw_v1, api_id, responses):
    """Replace the API's customized gateway responses and redeploy stage s1."""
    for item in apigw_v1.get_gateway_responses(restApiId=api_id)["items"]:
        if not item["defaultResponse"]:
            apigw_v1.delete_gateway_response(restApiId=api_id, responseType=item["responseType"])
    for response_type, kwargs in responses.items():
        apigw_v1.put_gateway_response(restApiId=api_id, responseType=response_type, **kwargs)
    apigw_v1.create_deployment(restApiId=api_id, stageName="s1")


def _gwresp_call(api_id, path, headers=None, stage="s1"):
    """(status, lower-cased headers, raw body) without raising on errors."""
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    req = _urlreq.Request(_auth_execute_url(api_id, stage, path), headers=headers or {})
    try:
        resp = _urlreq.urlopen(req, timeout=30)
    except _urlerr.HTTPError as e:
        resp = e
    return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()


_GWRESP_DENY = "User is not authorized to access this resource with an explicit deny in an identity-based policy"


@pytest.mark.parametrize(
    "path,headers,status,response_type,error_type,builtin_body",
    [
        ("mock", {}, 200, None, None, b'{"ok":true}'),
        # The MOCK request template's statusCode selects the integration response.
        ("mock500", {}, 500, None, None, b'{"mock":"500"}'),
        ("nope", {}, 403, "MISSING_AUTHENTICATION_TOKEN", "MissingAuthenticationTokenException",
         b'{"message":"Missing Authentication Token"}'),
        ("iam", {}, 403, "MISSING_AUTHENTICATION_TOKEN", "MissingAuthenticationTokenException",
         b'{"message":"Missing Authentication Token"}'),
        ("auth/abc", {}, 401, "UNAUTHORIZED", "UnauthorizedException", b'{"message":"Unauthorized"}'),
        ("auth/abc", {"Authorization": "unauth"}, 401, "UNAUTHORIZED", "UnauthorizedException",
         b'{"message":"Unauthorized"}'),
        ("auth/abc", {"Authorization": "deny"}, 403, "ACCESS_DENIED", "AccessDeniedException",
         b'{"Message":"%s"}' % _GWRESP_DENY.encode()),
        ("auth/abc", {"Authorization": "crash"}, 500, "AUTHORIZER_FAILURE", "AuthorizerConfigurationException",
         b'{"message":null}'),
        ("auth/abc", {"Authorization": "allow"}, 200, None, None, b'{"ok":true}'),
        # An authorizer returning no principalId still has its policy evaluated, TOKEN and REQUEST alike.
        ("auth/abc", {"Authorization": "noprincipal"}, 200, None, None, b'{"ok":true}'),
        ("req/abc", {"Authorization": "noprincipal"}, 200, None, None, b'{"ok":true}'),
        ("req/abc", {"Authorization": "allow"}, 200, None, None, b'{"ok":true}'),
        # An authorizer naming a missing function; AWS renders its messageString with a leading space too.
        ("authmissing/abc", {"Authorization": "x"}, 500, "AUTHORIZER_CONFIGURATION_ERROR",
         "AuthorizerConfigurationException", b'{"message": "Internal server error"}'),
        # AWS renders this type's messageString with a leading space.
        ("nolambda", {}, 500, "API_CONFIGURATION_ERROR", "InternalServerErrorException",
         b'{"message": "Internal server error"}'),
    ],
)
def test_apigwv1_gateway_response_types(
    apigw_v1, gwresp_api, path, headers, status, response_type, error_type, builtin_body
):
    """Each gateway error resolves to its response type: built-in body without
    customization, the type's own customized response once every type is
    tagged. Integration responses never carry x-amzn-ErrorType."""
    _gwresp_deploy(apigw_v1, gwresp_api, {})
    got_status, got_headers, body = _gwresp_call(gwresp_api, path, headers)
    assert (got_status, got_headers.get("x-amzn-errortype"), body) == (status, error_type, builtin_body)

    tagged = {t: {"responseParameters": {"gatewayresponse.header.X-Gw-Type": f"'{t}'"}}
              for t in apigateway_v1._DEFAULT_GATEWAY_RESPONSE_STATUS_CODES}
    tagged["DEFAULT_4XX"] = {"responseParameters": {"gatewayresponse.header.X-Default": "'4'"}}
    tagged["DEFAULT_5XX"] = {"responseParameters": {"gatewayresponse.header.X-Default": "'5'"}}
    _gwresp_deploy(apigw_v1, gwresp_api, tagged)
    got_status, got_headers, body = _gwresp_call(gwresp_api, path, headers)
    assert got_headers.get("x-gw-type") == response_type
    assert "x-default" not in got_headers
    assert got_headers.get("x-amzn-errortype") == error_type
    if response_type:
        # A customized response keeps the type's default status and template.
        assert got_status == int(apigateway_v1._DEFAULT_GATEWAY_RESPONSE_STATUS_CODES[response_type])
        assert json.loads(body) == {"message": next(iter(json.loads(builtin_body).values()))}


_GWRESP_D4 = {
    "responseParameters": {"gatewayresponse.header.X-Default": "'d4'"},
    "responseTemplates": {"application/json": '{"d4":$context.error.messageString,"type":"$context.error.responseType"}'},
}
_GWRESP_D5 = {
    "responseParameters": {"gatewayresponse.header.X-Default": "'d5'"},
    "responseTemplates": {"application/json": '{"d5":$context.error.messageString,"type":"$context.error.responseType"}'},
}


@pytest.mark.parametrize(
    "path,headers,responses,status,x_default,body",
    [
        # A specific response replaces DEFAULT_4XX (no header merge) and may override the status.
        ("nope", {}, {"DEFAULT_4XX": _GWRESP_D4, "MISSING_AUTHENTICATION_TOKEN": {
            "statusCode": "404", "responseParameters": {"gatewayresponse.header.X-Mat": "'mat'"},
            "responseTemplates": {"application/json": '{"notfound":$context.error.messageString}'}}},
         404, None, {"notfound": "Missing Authentication Token"}),
        ("nope", {}, {"DEFAULT_4XX": _GWRESP_D4}, 403, "d4",
         {"d4": "Missing Authentication Token", "type": "MISSING_AUTHENTICATION_TOKEN"}),
        ("nope", {}, {"DEFAULT_5XX": _GWRESP_D5}, 403, None, {"message": "Missing Authentication Token"}),
        ("auth/abc", {"Authorization": "deny"}, {"DEFAULT_4XX": _GWRESP_D4}, 403, "d4",
         {"d4": _GWRESP_DENY, "type": "ACCESS_DENIED"}),
        ("auth/abc", {"Authorization": "crash"}, {"DEFAULT_4XX": _GWRESP_D4, "DEFAULT_5XX": _GWRESP_D5}, 500, "d5",
         {"d5": None, "type": "AUTHORIZER_FAILURE"}),
    ],
)
def test_apigwv1_gateway_response_precedence(
    apigw_v1, gwresp_api, path, headers, responses, status, x_default, body
):
    _gwresp_deploy(apigw_v1, gwresp_api, responses)
    got_status, got_headers, got_body = _gwresp_call(gwresp_api, path, headers)
    assert (got_status, got_headers.get("x-default"), json.loads(got_body)) == (status, x_default, body)
    assert ("x-mat" in got_headers) == ("MISSING_AUTHENTICATION_TOKEN" in responses)


@pytest.mark.parametrize(
    "path,headers,expected",
    [
        ("auth/abc?q=qv", {"Origin": "https://probe.example", "Accept": "application/xml"},
         {"x-origin": "https://probe.example", "x-query": "qv"}),
        # A missing source omits the header; an empty one keeps it empty.
        ("auth/abc", {"Origin": ""}, {"x-origin": "", "x-query": None}),
        ("auth/abc", {}, {"x-origin": None, "x-query": None}),
    ],
)
def test_apigwv1_gateway_response_mappings(apigw_v1, gwresp_api, path, headers, expected):
    _gwresp_deploy(apigw_v1, gwresp_api, {"UNAUTHORIZED": {
        "statusCode": "418",
        "responseParameters": {
            "gatewayresponse.header.Access-Control-Allow-Origin": "'*'",
            "gatewayresponse.header.X-Origin": "method.request.header.origin",
            "gatewayresponse.header.X-Path": "method.request.path.x",
            "gatewayresponse.header.X-Query": "method.request.querystring.q",
            "gatewayresponse.header.X-Stagevar": "stageVariables.sv",
            "gatewayresponse.header.X-Req": "context.requestId",
        },
        "responseTemplates": {"application/json": (
            '{"msg":$context.error.messageString,"type":"$context.error.responseType",'
            '"raw":"$context.error.message","rid":"$context.requestId",'
            '"rpath":"$context.resourcePath","stage":"$context.stage"}'
        )},
    }})
    status, got_headers, body = _gwresp_call(gwresp_api, path, headers)
    assert status == 418
    assert got_headers["content-type"] == "application/json"
    assert got_headers["access-control-allow-origin"] == "*"
    assert (got_headers["x-path"], got_headers["x-stagevar"]) == ("abc", "stagevar-v")
    assert {k: got_headers.get(k) for k in expected} == expected
    request_id = got_headers["x-amzn-requestid"]
    assert got_headers["x-req"] == request_id
    assert json.loads(body) == {"msg": "Unauthorized", "type": "UNAUTHORIZED", "raw": "Unauthorized",
                    "rid": request_id, "rpath": "/auth/{x}", "stage": "s1"}


def test_apigwv1_gateway_response_configuration_error_variables(apigw_v1, gwresp_api):
    """$context.error.responseType of an authorizer configuration error renders as
    API_CONFIGURATION_ERROR while the entry, status and x-amzn-ErrorType stay the
    authorizer's; $context.status renders empty (both measured)."""
    template = '{"t":"$context.error.responseType","m":$context.error.messageString,"s":"$context.status"}'
    _gwresp_deploy(apigw_v1, gwresp_api, {
        "AUTHORIZER_CONFIGURATION_ERROR": {"statusCode": "503", "responseTemplates": {"application/json": template}},
        "DEFAULT_5XX": {"responseTemplates": {"application/json": template}},
    })
    status, headers, body = _gwresp_call(gwresp_api, "authmissing/abc", {"Authorization": "x"})
    assert (status, headers.get("x-amzn-errortype")) == (503, "AuthorizerConfigurationException")
    assert body == b'{"t":"API_CONFIGURATION_ERROR","m": "Internal server error","s":""}'
    status, headers, body = _gwresp_call(gwresp_api, "nolambda")
    assert (status, headers.get("x-amzn-errortype")) == (500, "InternalServerErrorException")
    assert body == b'{"t":"API_CONFIGURATION_ERROR","m": "Internal server error","s":""}'


def test_apigwv1_gateway_responses_take_effect_on_deployment(apigw_v1, gwresp_api):
    """The data plane answers with the responses of the stage's last deployment."""
    _gwresp_deploy(apigw_v1, gwresp_api, {})

    def marker():
        return _gwresp_call(gwresp_api, "nope")[1].get("x-mark")

    apigw_v1.put_gateway_response(
        restApiId=gwresp_api, responseType="MISSING_AUTHENTICATION_TOKEN",
        responseParameters={"gatewayresponse.header.X-Mark": "'v1'"},
    )
    assert marker() is None
    apigw_v1.create_deployment(restApiId=gwresp_api, stageName="s1")
    assert marker() == "v1"
    apigw_v1.delete_gateway_response(restApiId=gwresp_api, responseType="MISSING_AUTHENTICATION_TOKEN")
    assert marker() == "v1"
    apigw_v1.create_deployment(restApiId=gwresp_api, stageName="s1")
    assert marker() is None


def test_apigwv1_gateway_response_defaults_on_the_control_plane(apigw_v1, gwresp_api):
    """PutGatewayResponse without templates stores the default template; an
    uncustomized type reports the DEFAULT_4XX / DEFAULT_5XX it inherits."""
    _gwresp_deploy(apigw_v1, gwresp_api, {"DEFAULT_4XX": _GWRESP_D4})
    put = apigw_v1.put_gateway_response(
        restApiId=gwresp_api, responseType="ACCESS_DENIED",
        responseParameters={"gatewayresponse.header.X-A": "'a'"},
    )
    assert put["responseTemplates"] == {"application/json": '{"message":$context.error.messageString}'}

    expected_unauthorized = {
        "responseType": "UNAUTHORIZED", "statusCode": "401", "defaultResponse": True,
        "responseParameters": _GWRESP_D4["responseParameters"],
        "responseTemplates": _GWRESP_D4["responseTemplates"],
    }
    got = apigw_v1.get_gateway_response(restApiId=gwresp_api, responseType="UNAUTHORIZED")
    got.pop("ResponseMetadata")
    assert got == expected_unauthorized
    items = {i["responseType"]: i for i in apigw_v1.get_gateway_responses(restApiId=gwresp_api)["items"]}
    assert items["UNAUTHORIZED"] == expected_unauthorized
    assert items["API_CONFIGURATION_ERROR"]["responseParameters"] == {}

    apigw_v1.delete_gateway_response(restApiId=gwresp_api, responseType="DEFAULT_4XX")
    got = apigw_v1.get_gateway_response(restApiId=gwresp_api, responseType="UNAUTHORIZED")
    assert (got["defaultResponse"], got["responseParameters"]) == (True, {})


# The checks API Gateway runs before the integration.

def _mock_method(apigw_v1, api_id, resource_id, http_method, **method_kwargs):
    apigw_v1.put_method(restApiId=api_id, resourceId=resource_id,
                        httpMethod=http_method, authorizationType="NONE",
                        **method_kwargs)
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource_id, httpMethod=http_method,
        type="MOCK", requestTemplates={"application/json": '{"statusCode":200}'})
    apigw_v1.put_method_response(restApiId=api_id, resourceId=resource_id,
                                 httpMethod=http_method, statusCode="200")
    apigw_v1.put_integration_response(
        restApiId=api_id, resourceId=resource_id, httpMethod=http_method,
        statusCode="200", responseTemplates={"application/json": '{"ok":true}'})


def _stage_call(api_id, path, method="GET", body=None, headers=()):
    import urllib.error as _urlerr
    import urllib.request as _urlreq

    host = f"{api_id}.execute-api.localhost:{_EXECUTE_PORT}"
    req = _urlreq.Request(f"http://{host}/p{path}", method=method,
                          data=body.encode() if isinstance(body, str) else body)
    req.add_header("Host", host)
    for name, value in headers:
        req.add_header(name, value)
    try:
        response = _urlreq.urlopen(req)
        return response.status, response.read().decode()
    except _urlerr.HTTPError as e:
        return e.code, e.read().decode()


def _gw_api(apigw_v1, name):
    api_id = apigw_v1.create_rest_api(name=name)["id"]
    root = apigw_v1.get_resources(restApiId=api_id)["items"][0]["id"]
    return api_id, root


def test_apigwv1_api_key_required_refuses_a_missing_or_unknown_key(apigw_v1):
    """403 INVALID_API_KEY for a missing or unknown key."""
    api_id, root = _gw_api(apigw_v1, f"gwkey-{_uuid_mod.uuid4().hex[:8]}")
    try:
        resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                            pathPart="key")["id"]
        _mock_method(apigw_v1, api_id, resource, "GET", apiKeyRequired=True)
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")

        assert _stage_call(api_id, "/key") == (403, '{"message":"Forbidden"}')
        assert _stage_call(api_id, "/key", headers=[("x-api-key", "nope")]) == (
            403, '{"message":"Forbidden"}')

        key = apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}",
                                      enabled=True)
        assert _stage_call(api_id, "/key",
                           headers=[("x-api-key", key["value"])])[0] == 403
        plan = apigw_v1.create_usage_plan(
            name=f"p-{_uuid_mod.uuid4().hex[:6]}",
            apiStages=[{"apiId": api_id, "stage": "p"}])["id"]
        apigw_v1.create_usage_plan_key(usagePlanId=plan, keyId=key["id"],
                                       keyType="API_KEY")
        assert _stage_call(api_id, "/key",
                           headers=[("x-api-key", key["value"])]) == (200, '{"ok":true}')
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_create_api_key_keeps_the_given_value(apigw_v1):
    wanted = f"own-key-value-{_uuid_mod.uuid4().hex[:12]}"
    api_id, root = _gw_api(apigw_v1, f"gwkey-{_uuid_mod.uuid4().hex[:8]}")
    key = apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}", enabled=True,
                                  value=wanted, customerId="customer-1")
    try:
        assert key["value"] == wanted
        assert key["customerId"] == "customer-1"
        stored = apigw_v1.get_api_key(apiKey=key["id"], includeValue=True)
        assert stored["value"] == wanted
        assert stored["customerId"] == "customer-1"

        resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                            pathPart="key")["id"]
        _mock_method(apigw_v1, api_id, resource, "GET", apiKeyRequired=True)
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        plan = apigw_v1.create_usage_plan(
            name=f"p-{_uuid_mod.uuid4().hex[:6]}",
            apiStages=[{"apiId": api_id, "stage": "p"}])["id"]
        apigw_v1.create_usage_plan_key(usagePlanId=plan, keyId=key["id"],
                                       keyType="API_KEY")
        assert _stage_call(api_id, "/key",
                           headers=[("x-api-key", wanted)]) == (200, '{"ok":true}')
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        apigw_v1.delete_api_key(apiKey=key["id"])


def test_apigwv1_create_api_key_refuses_a_value_under_20_characters(apigw_v1):
    with pytest.raises(ClientError) as exc:
        apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}",
                                value="x" * 19)
    err = exc.value.response
    assert err["Error"]["Code"] == "BadRequestException"
    assert err["Error"]["Message"] == "API Key value should be at least 20 characters"
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    key = apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}", value="x" * 20)
    assert key["value"] == "x" * 20
    apigw_v1.delete_api_key(apiKey=key["id"])


def test_apigwv1_usage_plan_quota_is_enforced_per_key(apigw_v1):
    """Quota 1 serves one request, then 429 QUOTA_EXCEEDED."""
    api_id, root = _gw_api(apigw_v1, f"gwquota-{_uuid_mod.uuid4().hex[:8]}")
    try:
        resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                            pathPart="key")["id"]
        _mock_method(apigw_v1, api_id, resource, "GET", apiKeyRequired=True)
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        key = apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}",
                                      enabled=True)
        plan = apigw_v1.create_usage_plan(
            name=f"p-{_uuid_mod.uuid4().hex[:6]}",
            apiStages=[{"apiId": api_id, "stage": "p"}],
            quota={"limit": 1, "offset": 0, "period": "DAY"})["id"]
        apigw_v1.create_usage_plan_key(usagePlanId=plan, keyId=key["id"],
                                       keyType="API_KEY")
        headers = [("x-api-key", key["value"])]
        assert _stage_call(api_id, "/key", headers=headers) == (200, '{"ok":true}')
        assert _stage_call(api_id, "/key", headers=headers) == (
            429, '{"message":"Limit Exceeded"}')
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_method_and_stage_throttling_answer_429(apigw_v1):
    """A 0/0 limit refuses everything with TooManyRequestsException; a real limit does not."""
    api_id, root = _gw_api(apigw_v1, f"gwthr-{_uuid_mod.uuid4().hex[:8]}")
    try:
        resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                            pathPart="thr")["id"]
        _mock_method(apigw_v1, api_id, resource, "GET")
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        assert _stage_call(api_id, "/thr") == (200, '{"ok":true}')

        def throttle(path_prefix, rate, burst):
            apigw_v1.update_stage(restApiId=api_id, stageName="p", patchOperations=[
                {"op": "replace", "path": f"{path_prefix}/throttling/rateLimit",
                 "value": str(rate)},
                {"op": "replace", "path": f"{path_prefix}/throttling/burstLimit",
                 "value": str(burst)},
            ])

        throttle("/~1thr/GET", 0, 0)
        assert _stage_call(api_id, "/thr") == (429, '{"message":"Too Many Requests"}')
        assert _gwresp_call(api_id, "thr", stage="p")[1].get(
            "x-amzn-errortype") == "TooManyRequestsException"
        throttle("/~1thr/GET", 100, 50)
        assert _stage_call(api_id, "/thr") == (200, '{"ok":true}')
        apigw_v1.update_stage(restApiId=api_id, stageName="p", patchOperations=[
            {"op": "remove", "path": "/~1thr/GET"}])
        throttle("/*/*", 0, 0)
        assert _stage_call(api_id, "/thr") == (429, '{"message":"Too Many Requests"}')
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def _plan_key(apigw_v1, api_id, **plan_kwargs):
    """The value of a new key in a new usage plan on stage p."""
    key = apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}", enabled=True)
    stage = {"apiId": api_id, "stage": "p"}
    if "method_throttle" in plan_kwargs:
        stage["throttle"] = plan_kwargs.pop("method_throttle")
    plan = apigw_v1.create_usage_plan(name=f"p-{_uuid_mod.uuid4().hex[:6]}",
                                      apiStages=[stage], **plan_kwargs)["id"]
    apigw_v1.create_usage_plan_key(usagePlanId=plan, keyId=key["id"], keyType="API_KEY")
    return [("x-api-key", key["value"])]


def test_apigwv1_usage_plan_throttle_answers_429(apigw_v1):
    """The plan limit applies to every method the key calls, stage limits too."""
    api_id, root = _gw_api(apigw_v1, f"gwplthr-{_uuid_mod.uuid4().hex[:8]}")
    try:
        for part, required in (("a", True), ("open", False)):
            resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                                pathPart=part)["id"]
            _mock_method(apigw_v1, api_id, resource, "GET", apiKeyRequired=required)
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        apigw_v1.update_stage(restApiId=api_id, stageName="p", patchOperations=[
            {"op": "replace", "path": "/*/*/throttling/rateLimit", "value": "1000"},
            {"op": "replace", "path": "/*/*/throttling/burstLimit", "value": "500"},
        ])
        closed = _plan_key(apigw_v1, api_id, throttle={"rateLimit": 0, "burstLimit": 0})
        tiny = _plan_key(apigw_v1, api_id, throttle={"rateLimit": 0.01, "burstLimit": 1})
        free = _plan_key(apigw_v1, api_id)
        throttled = (429, '{"message":"Too Many Requests"}')

        assert _stage_call(api_id, "/a", headers=closed) == throttled
        assert _stage_call(api_id, "/open", headers=closed) == throttled
        assert _stage_call(api_id, "/open") == (200, '{"ok":true}')
        assert _stage_call(api_id, "/a", headers=free) == (200, '{"ok":true}')
        assert _stage_call(api_id, "/a", headers=tiny) == (200, '{"ok":true}')
        assert _stage_call(api_id, "/open", headers=tiny) == throttled
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_usage_plan_method_throttle_adds_to_the_plan_limit(apigw_v1):
    """A per-method plan limit throttles that method and never lifts the plan limit."""
    api_id, root = _gw_api(apigw_v1, f"gwplmthr-{_uuid_mod.uuid4().hex[:8]}")
    try:
        for part in ("a", "b"):
            resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                                pathPart=part)["id"]
            _mock_method(apigw_v1, api_id, resource, "GET", apiKeyRequired=True)
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        closed_a = _plan_key(apigw_v1, api_id,
                             throttle={"rateLimit": 1000, "burstLimit": 500},
                             method_throttle={"/a/GET": {"rateLimit": 0, "burstLimit": 0}})
        open_a = _plan_key(apigw_v1, api_id,
                           throttle={"rateLimit": 0, "burstLimit": 0},
                           method_throttle={"/a/GET": {"rateLimit": 1000, "burstLimit": 500}})
        throttled = (429, '{"message":"Too Many Requests"}')

        assert _stage_call(api_id, "/a", headers=closed_a) == throttled
        assert _stage_call(api_id, "/b", headers=closed_a) == (200, '{"ok":true}')
        assert _stage_call(api_id, "/a", headers=open_a) == throttled
        assert _stage_call(api_id, "/b", headers=open_a) == throttled
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_usage_plan_method_throttle_is_per_api_stage(apigw_v1):
    """The same method on two API stages of one plan has two buckets."""
    apis = [_gw_api(apigw_v1, f"gwplstg-{_uuid_mod.uuid4().hex[:8]}") for _ in range(2)]
    try:
        for api_id, root in apis:
            resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                                pathPart="a")["id"]
            _mock_method(apigw_v1, api_id, resource, "GET", apiKeyRequired=True)
            apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        key = apigw_v1.create_api_key(name=f"k-{_uuid_mod.uuid4().hex[:6]}", enabled=True)
        limits = {"/a/GET": {"rateLimit": 0.01, "burstLimit": 1}}
        plan = apigw_v1.create_usage_plan(
            name=f"p-{_uuid_mod.uuid4().hex[:6]}",
            apiStages=[{"apiId": api_id, "stage": "p", "throttle": limits} for api_id, _ in apis])["id"]
        apigw_v1.create_usage_plan_key(usagePlanId=plan, keyId=key["id"], keyType="API_KEY")
        headers = [("x-api-key", key["value"])]
        first, second = (api_id for api_id, _ in apis)

        assert _stage_call(first, "/a", headers=headers) == (200, '{"ok":true}')
        assert _stage_call(second, "/a", headers=headers) == (200, '{"ok":true}')
        assert _stage_call(first, "/a", headers=headers) == (429, '{"message":"Too Many Requests"}')
    finally:
        for api_id, _ in apis:
            apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_request_validator_checks_parameters_and_body(apigw_v1):
    """BAD_REQUEST_PARAMETERS and BAD_REQUEST_BODY."""
    api_id, root = _gw_api(apigw_v1, f"gwval-{_uuid_mod.uuid4().hex[:8]}")
    try:
        apigw_v1.create_model(
            restApiId=api_id, name="m1", contentType="application/json",
            schema=json.dumps({"type": "object", "required": ["name"],
                               "properties": {"name": {"type": "string"}}}))
        validator = apigw_v1.create_request_validator(
            restApiId=api_id, name="v", validateRequestBody=True,
            validateRequestParameters=True)["id"]
        resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                            pathPart="val")["id"]
        _mock_method(apigw_v1, api_id, resource, "POST",
                     requestValidatorId=validator,
                     requestModels={"application/json": "m1"},
                     requestParameters={"method.request.querystring.q": True})
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        json_header = [("Content-Type", "application/json")]

        assert _stage_call(api_id, "/val", "POST", '{"name":"x"}', json_header) == (
            400, '{"message": "Missing required request parameters: [q]"}')
        assert _stage_call(api_id, "/val?q=1", "POST", "{}", json_header) == (
            400, '{"message": "Invalid request body"}')
        assert _stage_call(api_id, "/val?q=1", "POST", "not json", json_header) == (
            400, '{"message": "Invalid request body"}')
        assert _stage_call(api_id, "/val?q=1", "POST", '{"name":123}', json_header) == (
            400, '{"message": "Invalid request body"}')
        assert _stage_call(api_id, "/val?q=1", "POST", '{"name":"x"}',
                           json_header) == (200, '{"ok":true}')
        import urllib.error as _urlerr
        import urllib.request as _urlreq

        for path in ("/val", "/val?q=1"):
            with pytest.raises(_urlerr.HTTPError) as exc:
                _urlreq.urlopen(_urlreq.Request(
                    f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/p{path}",
                    method="POST", data=b"{}", headers=dict(json_header)))
            assert exc.value.headers["x-amzn-ErrorType"] == "BadRequestException"
        apigw_v1.put_gateway_response(
            restApiId=api_id, responseType="BAD_REQUEST_BODY", responseTemplates={
                "application/json":
                    '{"m":$context.error.messageString,"e":"$context.error.message"}'})
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        assert _stage_call(api_id, "/val?q=1", "POST", "{}", json_header) == (
            400, '{"m": "Invalid request body","e":"Invalid request body"}')
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_request_validator_applies_json_schema_draft4(apigw_v1):
    """The body is checked against the draft 4 keywords of the model."""
    api_id, root = _gw_api(apigw_v1, f"gwjs-{_uuid_mod.uuid4().hex[:8]}")

    def prop(schema, ok, bad):
        return ({"type": "object", "properties": {"v": schema}},
                [f'{{"v":{b}}}' for b in ok], [f'{{"v":{b}}}' for b in bad])

    cases = {
        "Enum": prop({"enum": ["red", "blue"]}, ['"red"'], ['"green"']),
        "Pattern": prop({"type": "string", "pattern": "[0-9]"}, ['"a1b"'], ['"abc"']),
        "Length": prop({"type": "string", "minLength": 2, "maxLength": 2},
                       ['"ab"', '"\U0001F600\U0001F600"'], ['"a"', '"abc"']),
        "Range": prop({"minimum": 1, "maximum": 10, "exclusiveMaximum": True},
                      ["1", "9.5", '"x"'], ["0", "10"]),
        "Multiple": prop({"multipleOf": 0.5}, ["1.5"], ["1.2"]),
        "Int": prop({"type": "integer"}, ["3", "-0"], ["3.0", "3.5", "1e2", "true", '"3"']),
        "Num": prop({"type": "number"}, ["1e2"], ["true", '"1"']),
        "Bool": prop({"type": "boolean"}, ["false"], ['"true"', "0"]),
        "Nullable": prop({"type": ["string", "null"]}, ["null", '"x"'], ["1"]),
        "List": prop({"type": "array", "items": {"type": "string"}, "minItems": 1,
                      "maxItems": 2, "uniqueItems": True},
                     ['["a"]'], ["[]", '["a","b","c"]', "[1]", '["a","a"]']),
        "Tuple": prop({"type": "array", "items": [{"type": "string"}, {"type": "integer"}],
                       "additionalItems": False}, ['["a",1]', '["a"]'], ["[1,1]", '["a",1,2]']),
        "Combined": prop({"anyOf": [{"type": "string"}, {"allOf": [{"minimum": 1}, {"maximum": 2}]}],
                          "not": {"enum": ["no"]}}, ['"x"', "1.5"], ["3", '"no"']),
        "OneOf": prop({"oneOf": [{"type": "integer"}, {"minimum": 2}]}, ["1"], ["3", "1.5"]),
        "Formats": ({"type": "object", "properties": {
            "email": {"format": "email"}, "time": {"format": "date-time"},
            "ip": {"format": "ipv4"}, "ip6": {"format": "ipv6"},
            "host": {"format": "hostname"}, "uri": {"format": "uri"}}},
            ['{"email":"a@b.io","time":"2026-09-30T12:00:00Z","ip":"10.0.0.1","ip6":"::1",'
             '"host":"a_b.example","uri":"rel/path"}'],
            ['{"email":"nope"}', '{"time":"2026-09-30"}', '{"ip":"999.0.0.1"}',
             '{"ip6":"zz::"}', '{"host":"-bad-"}', '{"uri":"not a uri"}']),
        "Closed": ({"type": "object", "properties": {"a": {}}, "additionalProperties": False},
                   ['{"a":1}'], ['{"a":1,"b":2}']),
        "Extra": ({"type": "object", "patternProperties": {"^n_": {"type": "number"}},
                   "additionalProperties": {"type": "string"}},
                  ['{"n_a":1,"b":"x"}'], ['{"n_a":"x"}', '{"b":1}']),
        "Count": ({"type": "object", "minProperties": 1, "maxProperties": 2,
                   "dependencies": {"a": ["b"]}},
                  ['{"a":1,"b":1}', '{"b":1}'], ["{}", '{"a":1}', '{"a":1,"b":2,"c":3}']),
        "Local": ({"definitions": {"s": {"type": "string"}}, "type": "object",
                   "properties": {"v": {"$ref": "#/definitions/s"}}}, ['{"v":"x"}'], ['{"v":1}']),
        "Ref": prop({"$ref": f"https://apigateway.amazonaws.com/restapis/{api_id}/models/Other"},
                    ['{"id":"x"}'], ["{}", '{"id":1}']),
        "Any": ({}, ["1", '"x"', "[" * 1000 + "]" * 1000],
                ["", "not json", "[" * 1001 + "]" * 1001, "[" * 100000 + "]" * 100000]),
        "Deep": ({"definitions": {"a": {"type": "array", "items": {"$ref": "#/definitions/a"}}},
                  "$ref": "#/definitions/a"}, ["[[]]", "[" * 1000 + "]" * 1000], ["[1]", "[" * 1001 + "]" * 1001]),
    }
    try:
        validator = apigw_v1.create_request_validator(
            restApiId=api_id, name="v", validateRequestBody=True)["id"]
        apigw_v1.create_model(
            restApiId=api_id, name="Other", contentType="application/json",
            schema=json.dumps({"type": "object", "required": ["id"],
                               "properties": {"id": {"type": "string"}}}))
        for name, (schema, _ok, _bad) in cases.items():
            apigw_v1.create_model(restApiId=api_id, name=name,
                                  contentType="application/json", schema=json.dumps(schema))
            resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                                pathPart=name)["id"]
            _mock_method(apigw_v1, api_id, resource, "POST", requestValidatorId=validator,
                         requestModels={"application/json": name})
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        json_header = [("Content-Type", "application/json")]
        for name, (_schema, ok, bad) in cases.items():
            for body in ok:
                assert _stage_call(api_id, f"/{name}", "POST", body, json_header) == (
                    200, '{"ok":true}'), (name, body)
            for body in bad:
                assert _stage_call(api_id, f"/{name}", "POST", body, json_header) == (
                    400, '{"message": "Invalid request body"}'), (name, body)
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_request_validator_schema_loop_answers_500(apigw_v1):
    """A schema that applies itself to the same value answers 500; a pure $ref cycle passes."""
    api_id, root = _gw_api(apigw_v1, f"gwloop-{_uuid_mod.uuid4().hex[:8]}")
    models = f"https://apigateway.amazonaws.com/restapis/{api_id}/models"

    def defs(a, b=None):
        return {"definitions": {"a": a, "b": b or {}}, "$ref": "#/definitions/a"}

    loop = {"allOf": [{"$ref": "#/definitions/a"}]}
    cases = {
        "PureRef": (defs({"$ref": "#/definitions/b"}, {"$ref": "#/definitions/a"}), ["{}"], [], []),
        "AllOf": (defs(loop), [], [], ["{}", "1"]),
        "AnyOf": (defs({"anyOf": [{"type": "object"}, {"$ref": "#/definitions/a"}]}), [], [], ["{}"]),
        "Not": (defs({"not": {"$ref": "#/definitions/a"}}), [], [], ["{}"]),
        "TypeFirst": (defs({"type": "string", "allOf": [{"$ref": "#/definitions/a"}]}), [], [], ["{}"]),
        "Depends": (defs({"dependencies": {"x": {"$ref": "#/definitions/a"}}}), ["{}"], [], ['{"x":1}']),
        "Nested": ({"definitions": {"a": loop}, "type": "object", "required": ["n"],
                    "properties": {"c": {"$ref": "#/definitions/a"}}}, ['{"n":1}'], ['{"c":1}'],
                   ['{"n":1,"c":1}']),
        "Twice": (defs({"allOf": [{"$ref": "#/definitions/b"}] * 2}, {"type": "object"}),
                  ["{}"], ["1"], []),
        "Siblings": ({"definitions": {"a": loop}, "properties": {
            "a": {"type": "string"}, "c": {"$ref": "#/definitions/a"}}},
            ['{"a":"x"}'], ['{"a":1}'], ['{"a":1,"c":1}', '{"c":1,"a":1}']),
        "Closed": ({"definitions": {"a": loop}, "properties": {"c": {"$ref": "#/definitions/a"}},
                    "additionalProperties": False}, [], ['{"c":1,"z":1}', '{"z":1,"c":1}'], ['{"c":1}']),
        "Items": ({"definitions": {"a": loop}, "items": [{"type": "string"}, {"$ref": "#/definitions/a"}]},
                  [], ["[1]"], ["[1,1]"]),
        "Yy": ({"type": "object"}, [], [], ["{}"]),
        "Xx": ({"allOf": [{"$ref": f"{models}/Yy"}]}, [], [], ["{}"]),
        "Py": ({"type": "object"}, ["{}"], [], []),
        "Px": ({"$ref": f"{models}/Py"}, ["{}", "1"], [], []),
        "Self": ({"type": "object"}, ["{}"], [], []),
    }
    updates = {"Yy": {"allOf": [{"$ref": f"{models}/Xx"}]}, "Py": {"$ref": f"{models}/Px"},
               "Self": defs({"$ref": f"{models}/Self"})}
    try:
        validator = apigw_v1.create_request_validator(
            restApiId=api_id, name="v", validateRequestBody=True)["id"]
        for name, (schema, *_bodies) in cases.items():
            apigw_v1.create_model(restApiId=api_id, name=name,
                                  contentType="application/json", schema=json.dumps(schema))
            resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                                pathPart=name)["id"]
            _mock_method(apigw_v1, api_id, resource, "POST", requestValidatorId=validator,
                         requestModels={"application/json": name})
        for name, schema in updates.items():
            apigw_v1.update_model(restApiId=api_id, modelName=name, patchOperations=[{
                "op": "replace", "path": "/schema", "value": json.dumps(schema)}])
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        json_header = [("Content-Type", "application/json")]
        expected = ((200, '{"ok":true}'), (400, '{"message": "Invalid request body"}'),
                    (500, '{"message": "Internal server error"}'))
        for name, (_schema, *bodies) in cases.items():
            for answer, sent in zip(expected, bodies):
                for body in sent:
                    assert _stage_call(api_id, f"/{name}", "POST", body, json_header) == answer, (
                        name, body)
        import urllib.error as _urlerr
        import urllib.request as _urlreq

        with pytest.raises(_urlerr.HTTPError) as exc:
            _urlreq.urlopen(_urlreq.Request(
                f"http://{api_id}.execute-api.localhost:{_EXECUTE_PORT}/p/AllOf",
                method="POST", data=b"{}", headers=dict(json_header)))
        assert exc.value.headers["x-amzn-ErrorType"] == "InternalServerErrorException"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_strict_passthrough_refuses_an_unmatched_media_type(apigw_v1):
    """415 UNSUPPORTED_MEDIA_TYPE."""
    api_id, root = _gw_api(apigw_v1, f"gwmedia-{_uuid_mod.uuid4().hex[:8]}")
    try:
        resource = apigw_v1.create_resource(restApiId=api_id, parentId=root,
                                            pathPart="media")["id"]
        _mock_method(apigw_v1, api_id, resource, "POST")
        apigw_v1.update_integration(
            restApiId=api_id, resourceId=resource, httpMethod="POST",
            patchOperations=[{"op": "replace", "path": "/passthroughBehavior",
                              "value": "NEVER"}])
        apigw_v1.create_deployment(restApiId=api_id, stageName="p")
        assert _stage_call(api_id, "/media", "POST", "hello",
                           [("Content-Type", "text/plain")]) == (
            415, '{"message":"Unsupported Media Type"}')
        assert _stage_call(api_id, "/media", "POST", "{}",
                           [("Content-Type", "application/json")]) == (200, '{"ok":true}')
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_request_validator_crud(apigw_v1):
    api_id, _root = _gw_api(apigw_v1, f"gwrv-{_uuid_mod.uuid4().hex[:8]}")
    try:
        created = apigw_v1.create_request_validator(
            restApiId=api_id, name="v1", validateRequestBody=True,
            validateRequestParameters=True)
        assert created["name"] == "v1"
        assert created["validateRequestBody"] is True
        assert [v["name"] for v in apigw_v1.get_request_validators(
            restApiId=api_id)["items"]] == ["v1"]
        assert apigw_v1.get_request_validator(
            restApiId=api_id, requestValidatorId=created["id"])["name"] == "v1"
        updated = apigw_v1.update_request_validator(
            restApiId=api_id, requestValidatorId=created["id"], patchOperations=[
                {"op": "replace", "path": "/name", "value": "renamed"},
                {"op": "replace", "path": "/validateRequestBody", "value": "false"}])
        assert (updated["name"], updated["validateRequestBody"]) == ("renamed", False)
        apigw_v1.delete_request_validator(
            restApiId=api_id, requestValidatorId=created["id"])
        assert apigw_v1.get_request_validators(restApiId=api_id)["items"] == []
        with pytest.raises(ClientError) as exc:
            apigw_v1.get_request_validator(restApiId=api_id,
                                           requestValidatorId=created["id"])
        assert exc.value.response["Error"]["Code"] == "NotFoundException"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def _sqs_api(apigw_v1, queue_name, *, path_part="send", account="000000000000",
             region="us-east-1", request_templates=None,
             integration_responses=None, passthrough=None):
    """REST API with POST /<path_part> backed by a non-proxy AWS integration
    pointing at ``sqs:path/{account}/{queue_name}`` (#2045)."""
    api_id, root = _gw_api(apigw_v1, f"gwsqs-{_uuid_mod.uuid4().hex[:8]}")
    resource = apigw_v1.create_resource(
        restApiId=api_id, parentId=root, pathPart=path_part)["id"]
    apigw_v1.put_method(restApiId=api_id, resourceId=resource,
                        httpMethod="POST", authorizationType="NONE")
    apigw_v1.put_method_response(restApiId=api_id, resourceId=resource,
                                 httpMethod="POST", statusCode="200")
    kwargs = {}
    if passthrough:
        kwargs["passthroughBehavior"] = passthrough
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource, httpMethod="POST", type="AWS",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:{region}:sqs:path/{account}/{queue_name}",
        credentials=f"arn:aws:iam::{account}:role/apigw-sqs",
        requestParameters={
            "integration.request.header.Content-Type":
                "'application/x-www-form-urlencoded'"},
        requestTemplates=request_templates or {},
        **kwargs)
    for status_code, extra in (integration_responses or {}).items():
        apigw_v1.put_integration_response(
            restApiId=api_id, resourceId=resource, httpMethod="POST",
            statusCode=status_code, **extra)
    apigw_v1.create_deployment(restApiId=api_id, stageName="p")
    return api_id


def test_apigwv1_execute_sqs_integration_delivers_message(apigw_v1, sqs):
    """#2045 repro: AWS -> sqs:path renders the request template, sends the
    message, and flows the reply through the integration response."""
    queue_name = f"apigw-q-{_uuid_mod.uuid4().hex[:8]}"
    qurl = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    api_id = _sqs_api(
        apigw_v1, queue_name,
        request_templates={
            "application/json":
                "Action=SendMessage&MessageBody=$util.urlEncode($input.body)"},
        integration_responses={"200": {
            "responseTemplates": {"application/json": '{"message":"accepted"}'}}})
    try:
        status, text = _stage_call(
            api_id, "/send", method="POST", body='{"hello":"world"}',
            headers=[("Content-Type", "application/json")])
        assert status == 200
        assert json.loads(text) == {"message": "accepted"}
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=1).get(
            "Messages", [])
        assert [m["Body"] for m in msgs] == ['{"hello":"world"}']
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sqs_integration_vtl_subset(apigw_v1, sqs):
    """$input.json / $input.params render inside the request template."""
    queue_name = f"apigw-q-{_uuid_mod.uuid4().hex[:8]}"
    qurl = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    api_id = _sqs_api(
        apigw_v1, queue_name,
        request_templates={
            "application/json":
                "Action=SendMessage"
                "&MessageBody=$util.urlEncode($input.json('$.msg'))"
                "-$input.params('tenant')"},
        integration_responses={"200": {}})
    try:
        status, _ = _stage_call(
            api_id, "/send?tenant=blue", method="POST",
            body='{"msg":"hi there"}',
            headers=[("Content-Type", "application/json")])
        assert status == 200
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=1).get(
            "Messages", [])
        assert [m["Body"] for m in msgs] == ["hi there-blue"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sqs_integration_cognito_claims_template(apigw_v1, sqs, cognito_idp):
    """#set, interpolated "" strings and $context.authorizer.claims, as in the
    template CDK users pass through an AwsIntegration to SQS."""
    suffix = _uuid_mod.uuid4().hex[:8]
    queue_name = f"apigw-q-{suffix}"
    qurl = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    pool_id = cognito_idp.create_user_pool(PoolName=f"sqs-claims-{suffix}")["UserPool"]["Id"]
    client_id = cognito_idp.create_user_pool_client(
        UserPoolId=pool_id, ClientName="c",
        ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH"])["UserPoolClient"]["ClientId"]
    cognito_idp.admin_create_user(
        UserPoolId=pool_id, Username="test-user", MessageAction="SUPPRESS",
        UserAttributes=[{"Name": "email", "Value": "user@example.com"}])
    cognito_idp.admin_set_user_password(
        UserPoolId=pool_id, Username="test-user", Password="Passw0rd!", Permanent=True)
    token = cognito_idp.initiate_auth(
        ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "test-user", "PASSWORD": "Passw0rd!"},
    )["AuthenticationResult"]["IdToken"]

    template = (
        "#set($body = $input.json('$'))\n"
        "#set($id = $input.params('id'))\n"
        "Action=SendMessage&MessageBody=$util.urlEncode(\"{\"\"body\"\":$body,"
        "\"\"pathParameters\"\":{\"\"id\"\":\"\"$id\"\"},\"\"requestContext\"\":"
        "{\"\"authorizer\"\":{\"\"claims\"\":{\"\"cognito:username\"\":"
        "\"\"$!context.authorizer.claims.get('cognito:username')\"\",\"\"email\"\":"
        "\"\"$!context.authorizer.claims.get('email')\"\"}}}}\")")
    api_id, root = _gw_api(apigw_v1, f"gwsqs-{suffix}")
    items = apigw_v1.create_resource(restApiId=api_id, parentId=root, pathPart="items")["id"]
    resource = apigw_v1.create_resource(restApiId=api_id, parentId=items, pathPart="{id}")["id"]
    authorizer = apigw_v1.create_authorizer(
        restApiId=api_id, name="cog", type="COGNITO_USER_POOLS",
        providerARNs=[f"arn:aws:cognito-idp:us-east-1:000000000000:userpool/{pool_id}"],
        identitySource="method.request.header.Authorization")["id"]
    apigw_v1.put_method(restApiId=api_id, resourceId=resource, httpMethod="PUT",
                        authorizationType="COGNITO_USER_POOLS", authorizerId=authorizer)
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource, httpMethod="PUT", type="AWS",
        integrationHttpMethod="POST",
        uri=f"arn:aws:apigateway:us-east-1:sqs:path/000000000000/{queue_name}",
        credentials="arn:aws:iam::000000000000:role/apigw-sqs",
        requestParameters={"integration.request.header.Content-Type":
                           "'application/x-www-form-urlencoded'"},
        requestTemplates={"application/json": template})
    for code in ("200", "400"):
        apigw_v1.put_method_response(restApiId=api_id, resourceId=resource,
                                     httpMethod="PUT", statusCode=code)
    apigw_v1.put_integration_response(
        restApiId=api_id, resourceId=resource, httpMethod="PUT", statusCode="200",
        responseTemplates={"application/json": '{"message": "Request accepted"}'})
    apigw_v1.put_integration_response(
        restApiId=api_id, resourceId=resource, httpMethod="PUT", statusCode="400",
        selectionPattern=r"4\d{2}",
        responseTemplates={"application/json": '{"message": "Bad Request"}'})
    apigw_v1.create_deployment(restApiId=api_id, stageName="p")
    try:
        status, text = _stage_call(
            api_id, "/items/item-1", method="PUT", body='{"name":"example"}',
            headers=[("Content-Type", "application/json"), ("Authorization", token)])
        assert (status, json.loads(text)) == (200, {"message": "Request accepted"})
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=1).get("Messages", [])
        assert [m["Body"] for m in msgs] == [
            '{"body":{"name":"example"},"pathParameters":{"id":"item-1"},'
            '"requestContext":{"authorizer":{"claims":{"cognito:username":"test-user",'
            '"email":"user@example.com"}}}}']
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sqs.delete_queue(QueueUrl=qurl)
        cognito_idp.delete_user_pool(UserPoolId=pool_id)


def _render_v1(template, body="", params=None, context=None):
    return apigateway_v1._render_request_template_v1(template, body, params or {}, context)


def test_apigwv1_template_set_lines_render_nothing():
    assert _render_v1("#set($a = 'x')\n  #set ($b = \"$a/y\")\r\nA=$a&B=$b") == "A=x&B=x/y"


def test_apigwv1_template_comments_strip_through_end_of_line():
    assert _render_v1("Action=SendMessage##\n&MessageBody=x## tail\n#* block\n*#&k=v") == (
        "Action=SendMessage&MessageBody=x&k=v")


def test_apigwv1_template_string_literals():
    template = "#set($v = \"in\")$util.urlEncode(\"a \"\"$v\"\" b\")|$util.urlEncode('$v ''q''')"
    assert _render_v1(template) == "a+%22in%22+b|%24v+%27q%27"


def test_apigwv1_template_set_null_keeps_the_previous_value():
    ctx = {"authorizer": {"claims": {}}}
    assert _render_v1("#set($a = 'kept')#set($a = $context.authorizer.claims.get('nope'))$a",
                      context=ctx) == "kept"


def test_apigwv1_template_undefined_references():
    assert _render_v1("$undefined|$!undefined|$!{undefined}|$10") == "$undefined|||$10"


def test_apigwv1_template_context_authorizer_values():
    claims_ctx = {"authorizer": {"claims": {"email": "a@b.c", "cognito:username": "u"}}}
    assert _render_v1(
        "$context.authorizer.claims.email|$context.authorizer.claims.get('cognito:username')"
        "|$!context.authorizer.claims.missing|$!context.authorizer.claims",
        context=claims_ctx) == "a@b.c|u||"
    lambda_ctx = {"authorizer": {"principalId": "p1", "numKey": "1"}}
    assert _render_v1("$context.authorizer.principalId-$context.authorizer.numKey",
                      context=lambda_ctx) == "p1-1"


def test_apigwv1_execute_sqs_integration_passthrough(apigw_v1, sqs):
    """No matching request template: the body passes through as the Query
    call itself (WHEN_NO_MATCH default)."""
    queue_name = f"apigw-q-{_uuid_mod.uuid4().hex[:8]}"
    qurl = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    api_id = _sqs_api(
        apigw_v1, queue_name,
        request_templates={"application/json": "Action=SendMessage&MessageBody=x"},
        integration_responses={"200": {}})
    try:
        status, _ = _stage_call(
            api_id, "/send", method="POST",
            body="Action=SendMessage&MessageBody=raw-form-body",
            headers=[("Content-Type", "application/x-www-form-urlencoded")])
        assert status == 200
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=1).get(
            "Messages", [])
        assert [m["Body"] for m in msgs] == ["raw-form-body"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sqs_integration_backend_errors_map(apigw_v1, sqs):
    """selectionPattern matches the backend status code; unmatched statuses
    land on the default (patternless) response."""
    missing = f"missing-q-{_uuid_mod.uuid4().hex[:8]}"
    api_id = _sqs_api(
        apigw_v1, missing,
        request_templates={
            "application/json":
                "Action=SendMessage&MessageBody=$util.urlEncode($input.body)"},
        integration_responses={
            "200": {"responseTemplates": {"application/json": '{"ok":true}'}},
            "502": {"selectionPattern": "400",
                    "responseTemplates": {"application/json": '{"ok":false}'}}})
    try:
        status, text = _stage_call(
            api_id, "/send", method="POST", body='{"x":1}',
            headers=[("Content-Type", "application/json")])
        assert status == 502
        assert json.loads(text) == {"ok": False}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)

    # No pattern matches the MissingAction 400: the default response absorbs it.
    api_id = _sqs_api(
        apigw_v1, missing,
        request_templates={"application/json": "Action=&MessageBody=x"},
        integration_responses={
            "200": {"responseTemplates": {"application/json": '{"ok":true}'}}})
    try:
        status, text = _stage_call(
            api_id, "/send", method="POST", body='{"x":1}',
            headers=[("Content-Type", "application/json")])
        assert status == 200
        assert json.loads(text) == {"ok": True}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_execute_sqs_integration_send_message_reply_is_json(apigw_v1, sqs):
    """The SendMessage reply reaches the response template as SQS's JSON envelope."""
    queue_name = f"apigw-q-{_uuid_mod.uuid4().hex[:8]}"
    qurl = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    api_id = _sqs_api(
        apigw_v1, queue_name,
        request_templates={"application/json": "Action=SendMessage&MessageBody=$util.urlEncode($input.body)"},
        integration_responses={"200": {"responseTemplates": {
            "application/json": "$input.path('$.SendMessageResponse.SendMessageResult.MessageId')"}}})
    try:
        status, text = _stage_call(api_id, "/send", method="POST", body='{"a":1}',
                                   headers=[("Content-Type", "application/json")])
        assert status == 200
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=1)["Messages"]
        assert text == msgs[0]["MessageId"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sqs_integration_without_integration_responses_is_500(apigw_v1, sqs):
    """No integration response to map the reply: AWS answers 500 Internal server error."""
    queue_name = f"apigw-q-{_uuid_mod.uuid4().hex[:8]}"
    qurl = sqs.create_queue(QueueName=queue_name)["QueueUrl"]
    api_id = _sqs_api(
        apigw_v1, queue_name,
        request_templates={"application/json": "Action=SendMessage&MessageBody=x"})
    try:
        status, text = _stage_call(api_id, "/send", method="POST", body="{}",
                                   headers=[("Content-Type", "application/json")])
        assert status == 500
        assert json.loads(text) == {"message": "Internal server error"}
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_domain_name_status_and_private_id(apigw_v1):
    """A domain reports domainNameStatus AVAILABLE; only a private one has a domainNameId, and its ARN carries
    the account and id (AWS CLI reference, create-domain-name examples)."""
    public = apigw_v1.create_domain_name(domainName=f"pub-{_uuid_mod.uuid4().hex[:6]}.example.com",
                                         endpointConfiguration={"types": ["REGIONAL"]})
    try:
        # Captured on AWS: a REGIONAL domain has an ARN with no account, and only the fields below;
        # GetDomainName adds tags.
        regional_keys = {"domainName", "domainNameArn", "certificateUploadDate", "regionalDomainName",
                         "regionalHostedZoneId", "endpointConfiguration", "domainNameStatus", "securityPolicy",
                         "routingMode"}
        assert set(public) - {"ResponseMetadata"} == regional_keys
        assert public["domainNameArn"] == f"arn:aws:apigateway:us-east-1::/domainnames/{public['domainName']}"
        assert re.fullmatch(r"d-[a-z0-9]{10}\.execute-api\.us-east-1\.amazonaws\.com", public["regionalDomainName"])
        assert public["endpointConfiguration"] == {"types": ["REGIONAL"], "ipAddressType": "ipv4"}
        assert (public["domainNameStatus"], public["securityPolicy"], public["routingMode"]) == (
            "AVAILABLE", "TLS_1_2", "BASE_PATH_MAPPING_ONLY")
        got = apigw_v1.get_domain_name(domainName=public["domainName"])
        assert set(got) - {"ResponseMetadata"} == regional_keys | {"tags"} and got["tags"] == {}
        listed = {d["domainName"]: d for d in apigw_v1.get_domain_names()["items"]}
        assert set(listed[public["domainName"]]) == regional_keys

        name = f"priv-{_uuid_mod.uuid4().hex[:6]}.example.com"
        private = apigw_v1.create_domain_name(domainName=name, endpointConfiguration={"types": ["PRIVATE"]})
        try:
            assert re.fullmatch(r"[a-z0-9]{10}", private["domainNameId"])
            assert private["endpointConfiguration"] == {"types": ["PRIVATE"], "ipAddressType": "dualstack"}
            account = make_client("sts").get_caller_identity()["Account"]
            assert private["domainNameArn"] == (
                f"arn:aws:apigateway:us-east-1:{account}:/domainnames/{name}+{private['domainNameId']}")
            got = apigw_v1.get_domain_name(domainName=name)
            assert (got["domainNameId"], got["domainNameArn"]) == (private["domainNameId"], private["domainNameArn"])
        finally:
            apigw_v1.delete_domain_name(domainName=name)
    finally:
        apigw_v1.delete_domain_name(domainName=public["domainName"])


_PUT_REST_API_SPEC = {
    "openapi": "3.0.1", "info": {"title": "repro", "version": "1"},
    "paths": {"/ping": {"get": {"x-amazon-apigateway-integration": {
        "type": "mock", "requestTemplates": {"application/json": "{\"statusCode\": 200}"}}}}},
}


def _api_paths(apigw_v1, api_id):
    return sorted(r["path"] for r in apigw_v1.get_resources(restApiId=api_id)["items"])


def test_apigwv1_put_rest_api_names_the_api_from_the_definition(apigw_v1):
    """Captured on AWS: PutRestApi, in either mode, takes the API's name and description from info, removes a
    description the definition doesn't give, clears authorizers on overwrite, and ignores unknown extensions."""
    api_id = apigw_v1.create_rest_api(name=f"put-name-{_uuid_mod.uuid4().hex[:8]}", description="before")["id"]
    try:
        apigw_v1.create_authorizer(restApiId=api_id, name="keep-me", type="TOKEN",
                                   identitySource="method.request.header.Authorization",
                                   authorizerUri="arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                                                 "arn:aws:lambda:us-east-1:000000000000:function:none/invocations")
        spec = {**_PUT_REST_API_SPEC, "info": {"title": "renamed", "description": "from the definition", "version": "1"}}
        api = apigw_v1.put_rest_api(restApiId=api_id, mode="overwrite", body=json.dumps(spec))
        assert (api["name"], api["description"], api["version"]) == ("renamed", "from the definition", "1")
        assert apigw_v1.get_authorizers(restApiId=api_id)["items"] == []
        api = apigw_v1.put_rest_api(restApiId=api_id, body=b"openapi: 3.0.1\ninfo: {title: y, version: '1'}\npaths: {}\n")
        assert api["name"] == "y" and "description" not in api
        api = apigw_v1.put_rest_api(restApiId=api_id, mode="merge", failOnWarnings=True,
                                    body=json.dumps({**spec, "x-unknown-ext": 1}))
        assert api["name"] == "renamed"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_private_domain_policy_names_the_domain(apigw_v1):
    """Captured on AWS: a private domain's policy is stored compact, with an execute-api:/* resource
    rewritten to the domain's execute-api ARN."""
    name = f"pol-{_uuid_mod.uuid4().hex[:6]}.example.internal"
    policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": "*",
                                                                  "Action": "execute-api:Invoke",
                                                                  "Resource": ["execute-api:/*"]}]})
    domain = apigw_v1.create_domain_name(domainName=name, endpointConfiguration={"types": ["PRIVATE"]}, policy=policy)
    try:
        region, account = domain["domainNameArn"].split(":")[3:5]
        assert domain["policy"] == json.dumps({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": "*", "Action": "execute-api:Invoke",
            "Resource": f"arn:aws:execute-api:{region}:{account}:/domainnames/{name}+{domain['domainNameId']}"}]},
            separators=(",", ":"))
    finally:
        apigw_v1.delete_domain_name(domainName=name)


def test_apigwv1_update_stage_needs_an_existing_client_certificate(apigw_v1):
    """Captured on AWS: UpdateStage with a clientCertificateId that does not exist answers 400."""
    api_id = apigw_v1.create_rest_api(name=f"stage-cc-{_uuid_mod.uuid4().hex[:8]}")["id"]
    try:
        root = apigw_v1.get_resources(restApiId=api_id)["items"][0]["id"]
        apigw_v1.put_method(restApiId=api_id, resourceId=root, httpMethod="GET", authorizationType="NONE")
        apigw_v1.put_integration(restApiId=api_id, resourceId=root, httpMethod="GET", type="MOCK")
        apigw_v1.create_deployment(restApiId=api_id, stageName="s")
        with pytest.raises(ClientError) as exc:
            apigw_v1.update_stage(restApiId=api_id, stageName="s", patchOperations=[
                {"op": "replace", "path": "/clientCertificateId", "value": "zzzzzz"}])
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "BadRequestException", "Invalid client certificate id specified")
        cert = apigw_v1.generate_client_certificate(description="stage")["clientCertificateId"]
        stage = apigw_v1.update_stage(restApiId=api_id, stageName="s", patchOperations=[
            {"op": "replace", "path": "/clientCertificateId", "value": cert}])
        assert stage["clientCertificateId"] == cert
        apigw_v1.delete_client_certificate(clientCertificateId=cert)
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_put_rest_api_merge_and_overwrite(apigw_v1):
    """#2485: PutRestApi loads an OpenAPI body into an existing API, as Terraform's
    aws_api_gateway_rest_api with a body does; merge (the default) adds, overwrite replaces."""
    api_id = apigw_v1.create_rest_api(name=f"put-{_uuid_mod.uuid4().hex[:8]}")["id"]
    try:
        api = apigw_v1.put_rest_api(restApiId=api_id, mode="overwrite", body=json.dumps(_PUT_REST_API_SPEC))
        assert api["id"] == api_id and api["rootResourceId"]
        assert _api_paths(apigw_v1, api_id) == ["/", "/ping"]
        ping = next(r for r in apigw_v1.get_resources(restApiId=api_id)["items"] if r["path"] == "/ping")
        assert apigw_v1.get_integration(restApiId=api_id, resourceId=ping["id"], httpMethod="GET")["type"] == "MOCK"

        more = {**_PUT_REST_API_SPEC, "paths": {"/pong": {"post": {}}}}
        apigw_v1.put_rest_api(restApiId=api_id, body=yaml.safe_dump(more))
        assert _api_paths(apigw_v1, api_id) == ["/", "/ping", "/pong"]
        apigw_v1.put_rest_api(restApiId=api_id, mode="overwrite", body=json.dumps(more), failOnWarnings=True)
        assert _api_paths(apigw_v1, api_id) == ["/", "/pong"]

        # Errors as captured on AWS (us-east-1, 2026-10-29).
        account = make_client("sts").get_caller_identity()["Account"]
        for kwargs, code, message in (
                ({"restApiId": "nosuchapi", "body": json.dumps(_PUT_REST_API_SPEC)}, "NotFoundException",
                 f"Invalid API identifier specified {account}:nosuchapi"),
                ({"restApiId": api_id, "body": b"not an api definition"}, "BadRequestException",
                 "Unable to determine OAS/Swagger version"),
                ({"restApiId": api_id, "mode": "replace", "body": json.dumps(_PUT_REST_API_SPEC)}, "ValidationException",
                 "1 validation error detected: Value 'replace' at 'mode' failed to satisfy constraint: "
                 "Member must satisfy enum value set: [overwrite, merge]")):
            with pytest.raises(ClientError) as exc:
                apigw_v1.put_rest_api(**kwargs)
            assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (code, message)
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_import_rest_api_loads_the_definition(apigw_v1):
    """ImportRestApi creates the API from the definition: its title as the name and its paths as resources."""
    api = apigw_v1.import_rest_api(body=json.dumps(_PUT_REST_API_SPEC))
    try:
        assert api["name"] == "repro"
        assert _api_paths(apigw_v1, api["id"]) == ["/", "/ping"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api["id"])


_PATH_PARAMS_SPEC = {
    "swagger": "2.0", "info": {"title": "path-params", "version": "1"},
    "paths": {"/orgs/{orgId}/{proxy+}": {"options": {
        "parameters": [
            {"name": "orgId", "in": "path", "required": True, "type": "string"},
            {"name": "proxy", "in": "path", "required": True, "type": "string"},
        ],
        "x-amazon-apigateway-integration": {"type": "mock"},
    }}},
}


@pytest.mark.parametrize("mode", ["import", "put"])
def test_apigwv1_import_keeps_the_path_parameters(apigw_v1, mode):
    """Captured on AWS: ImportRestApi and PutRestApi turn an operation's path parameters into the method's
    requestParameters."""
    body = json.dumps(_PATH_PARAMS_SPEC)
    if mode == "import":
        api_id = apigw_v1.import_rest_api(body=body)["id"]
    else:
        api_id = apigw_v1.create_rest_api(name=f"params-{_uuid_mod.uuid4().hex[:8]}")["id"]
        apigw_v1.put_rest_api(restApiId=api_id, mode="overwrite", body=body)
    try:
        proxy_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"]
                        if r["path"] == "/orgs/{orgId}/{proxy+}")
        method = apigw_v1.get_method(restApiId=api_id, resourceId=proxy_id, httpMethod="OPTIONS")
        assert method["requestParameters"] == {
            "method.request.path.orgId": True,
            "method.request.path.proxy": True,
        }
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


_MOCK_OPERATION = {"x-amazon-apigateway-integration": {
    "type": "mock", "requestTemplates": {"application/json": "{\"statusCode\": 200}"},
    "responses": {"default": {"statusCode": "200"}}}}
_ANY_METHOD_SPEC = {
    "swagger": "2.0", "info": {"title": "any-method", "version": "1"},
    "paths": {
        "/orgs/{proxy+}": {"x-amazon-apigateway-any-method": _MOCK_OPERATION, "options": _MOCK_OPERATION},
        "/both": {"get": _MOCK_OPERATION, "x-amazon-apigateway-any-method": _MOCK_OPERATION},
    },
}


def _resource_methods(apigw_v1, api_id):
    return {r["path"]: sorted(r.get("resourceMethods") or {})
            for r in apigw_v1.get_resources(restApiId=api_id, limit=500)["items"]}


@pytest.mark.parametrize("mode", ["import", "put"])
def test_apigwv1_import_creates_the_any_method(apigw_v1, mode):
    """Captured on AWS: ImportRestApi and PutRestApi make x-amazon-apigateway-any-method an ANY method,
    and a request with a verb that has no method of its own goes to ANY."""
    body = json.dumps(_ANY_METHOD_SPEC)
    if mode == "import":
        api_id = apigw_v1.import_rest_api(body=body)["id"]
    else:
        api_id = apigw_v1.create_rest_api(name=f"any-{_uuid_mod.uuid4().hex[:8]}")["id"]
        apigw_v1.put_rest_api(restApiId=api_id, mode="overwrite", body=body)
    try:
        methods = _resource_methods(apigw_v1, api_id)
        assert methods["/orgs/{proxy+}"] == ["ANY", "OPTIONS"]
        assert methods["/both"] == ["ANY", "GET"]

        proxy_id = next(r["id"] for r in apigw_v1.get_resources(restApiId=api_id)["items"]
                        if r["path"] == "/orgs/{proxy+}")
        method = apigw_v1.get_method(restApiId=api_id, resourceId=proxy_id, httpMethod="ANY")
        assert method["httpMethod"] == "ANY"
        assert method["methodIntegration"]["type"] == "MOCK"

        apigw_v1.create_deployment(restApiId=api_id, stageName="test")
        url = f"{_endpoint}/restapis/{api_id}/test/_user_request_/orgs/org1/a"
        req = urllib.request.Request(url, data=b"{}", method="POST", headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            assert resp.status == 200
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


def test_apigwv1_client_certificate_lifecycle(apigw_v1):
    """#2486: GenerateClientCertificate and the get, list, update and delete calls, tags included,
    and a stage takes the certificate."""
    cert = apigw_v1.generate_client_certificate(description="repro", tags={"env": "dev"})
    cert_id = cert["clientCertificateId"]
    try:
        assert cert["description"] == "repro" and cert["tags"] == {"env": "dev"}
        # As captured on AWS: a 6-character id, valid until the same date next year, self-signed
        # C=US, L=Seattle, CN=ApiGateway with CRLF line endings.
        assert len(cert_id) == 6 and cert_id.isalnum() and cert_id == cert_id.lower()
        created, expires = cert["createdDate"], cert["expirationDate"]
        assert (expires.year, expires.month, expires.day) == (created.year + 1, created.month, created.day)
        if cert.get("pemEncodedCertificate"):
            pem = cert["pemEncodedCertificate"]
            assert pem.startswith("-----BEGIN CERTIFICATE-----\r\n") and "\n" not in pem.replace("\r\n", "")
            from cryptography import x509
            parsed = x509.load_pem_x509_certificate(pem.encode())
            assert parsed.subject.rfc4514_string() == parsed.issuer.rfc4514_string() == "CN=ApiGateway,L=Seattle,C=US"
        with pytest.raises(ClientError) as exc:
            apigw_v1.update_client_certificate(
                clientCertificateId=cert_id, patchOperations=[{"op": "replace", "path": "/nope", "value": "x"}])
        assert exc.value.response["Error"]["Message"] == (
            "Invalid patch path  '/nope' specified for op 'replace'. Must be one of: [/description]")
        assert apigw_v1.get_client_certificate(clientCertificateId=cert_id)["description"] == "repro"
        assert cert_id in [c["clientCertificateId"] for c in apigw_v1.get_client_certificates()["items"]]
        updated = apigw_v1.update_client_certificate(
            clientCertificateId=cert_id, patchOperations=[{"op": "replace", "path": "/description", "value": "new"}])
        assert updated["description"] == "new"
        region = apigw_v1.meta.region_name
        assert apigw_v1.get_tags(resourceArn=f"arn:aws:apigateway:{region}::/clientcertificates/{cert_id}")[
            "tags"] == {"env": "dev"}

        api_id = apigw_v1.create_rest_api(name=f"cert-{_uuid_mod.uuid4().hex[:8]}")["id"]
        try:
            deployment = apigw_v1.create_deployment(restApiId=api_id)["id"]
            apigw_v1.create_stage(restApiId=api_id, stageName="dev", deploymentId=deployment)
            stage = apigw_v1.update_stage(restApiId=api_id, stageName="dev", patchOperations=[
                {"op": "replace", "path": "/clientCertificateId", "value": cert_id}])
            assert stage["clientCertificateId"] == cert_id
        finally:
            apigw_v1.delete_rest_api(restApiId=api_id)
    finally:
        apigw_v1.delete_client_certificate(clientCertificateId=cert_id)
    for call in (apigw_v1.get_client_certificate, apigw_v1.delete_client_certificate):
        with pytest.raises(ClientError) as exc:
            call(clientCertificateId=cert_id)
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "NotFoundException", "Invalid client certificate id specified")


def test_apigwv1_domain_name_access_association_lifecycle(apigw_v1, ec2):
    """#2487: a VPC endpoint is associated with a private custom domain name by its domainNameArn,
    listed, tagged, rejected and deleted."""
    name = f"assoc-{_uuid_mod.uuid4().hex[:6]}.example.internal"
    domain = apigw_v1.create_domain_name(domainName=name, endpointConfiguration={"types": ["PRIVATE"]})
    vpc = ec2.describe_vpcs()["Vpcs"][0]["VpcId"]
    vpce, vpce2 = (ec2.create_vpc_endpoint(VpcId=vpc, ServiceName="com.amazonaws.us-east-1.execute-api",
                                           VpcEndpointType="Interface")["VpcEndpoint"]["VpcEndpointId"]
                   for _ in range(2))
    try:
        created = apigw_v1.create_domain_name_access_association(
            domainNameArn=domain["domainNameArn"], accessAssociationSourceType="VPCE",
            accessAssociationSource=vpce, tags={"k": "v"})
        arn = created["domainNameAccessAssociationArn"]
        region, account = domain["domainNameArn"].split(":")[3:5]
        assert arn == (f"arn:aws:apigateway:{region}:{account}:/domainnameaccessassociations/"
                       f"domainname/{name}+{domain['domainNameId']}/vpcesource/{vpce}")
        assert (created["domainNameArn"], created["tags"]) == (domain["domainNameArn"], {"k": "v"})
        listed = apigw_v1.get_domain_name_access_associations(resourceOwner="SELF")["items"]
        assert arn in [a["domainNameAccessAssociationArn"] for a in listed]
        assert apigw_v1.get_domain_name_access_associations(resourceOwner="OTHER_ACCOUNTS")["items"] == []
        assert apigw_v1.get_tags(resourceArn=arn)["tags"] == {"k": "v"}

        # Captured on AWS: all three are 400 BadRequestException.
        for domain_arn, source, message in (
                (domain["domainNameArn"], vpce,
                 "The domain name access association between this VPC endpoint and domain name already exists."),
                (domain["domainNameArn"] + "x", vpce, "Domain not found"),
                (domain["domainNameArn"], "vpce-0123456789abcdef0",
                 "vpce-0123456789abcdef0 is not a valid VPC endpoint id")):
            with pytest.raises(ClientError) as exc:
                apigw_v1.create_domain_name_access_association(
                    domainNameArn=domain_arn, accessAssociationSourceType="VPCE", accessAssociationSource=source)
            assert (exc.value.response["ResponseMetadata"]["HTTPStatusCode"], exc.value.response["Error"]["Code"],
                    exc.value.response["Error"]["Message"]) == (400, "BadRequestException", message)

        # Captured on AWS: rejecting an association of your own answers 404 and keeps it.
        with pytest.raises(ClientError) as exc:
            apigw_v1.reject_domain_name_access_association(domainNameAccessAssociationArn=arn,
                                                          domainNameArn=domain["domainNameArn"])
        assert exc.value.response["Error"]["Code"] == "NotFoundException"
        assert arn in [a["domainNameAccessAssociationArn"]
                       for a in apigw_v1.get_domain_name_access_associations()["items"]]
        apigw_v1.delete_domain_name_access_association(domainNameAccessAssociationArn=arn)
        assert arn not in [a["domainNameAccessAssociationArn"]
                           for a in apigw_v1.get_domain_name_access_associations()["items"]]

        # Captured on AWS (us-east-1, 2026-10-29): a domain with associations can be deleted; afterwards
        # reject answers 404, delete still answers 202 once, then 404.
        last = apigw_v1.create_domain_name_access_association(
            domainNameArn=domain["domainNameArn"], accessAssociationSourceType="VPCE",
            accessAssociationSource=vpce2)["domainNameAccessAssociationArn"]
        apigw_v1.delete_domain_name(domainName=name)
        no_associations = "This private custom domain name doesn't have any domain name access associations."
        with pytest.raises(ClientError) as exc:
            apigw_v1.reject_domain_name_access_association(domainNameAccessAssociationArn=last,
                                                          domainNameArn=domain["domainNameArn"])
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "NotFoundException", no_associations)
        apigw_v1.delete_domain_name_access_association(domainNameAccessAssociationArn=last)
        with pytest.raises(ClientError) as exc:
            apigw_v1.delete_domain_name_access_association(domainNameAccessAssociationArn=last)
        assert exc.value.response["Error"]["Message"] == no_associations
    finally:
        try:
            apigw_v1.delete_domain_name(domainName=name)
        except ClientError:
            pass
        ec2.delete_vpc_endpoints(VpcEndpointIds=[vpce, vpce2])


def _sns_api(apigw_v1, uri, *, request_templates=None, request_parameters=None,
             integration_responses=None):
    """REST API with POST /ingest backed by a non-proxy AWS integration to SNS."""
    api_id, root = _gw_api(apigw_v1, f"gwsns-{_uuid_mod.uuid4().hex[:8]}")
    resource = apigw_v1.create_resource(restApiId=api_id, parentId=root, pathPart="ingest")["id"]
    apigw_v1.put_method(restApiId=api_id, resourceId=resource, httpMethod="POST",
                        authorizationType="NONE")
    apigw_v1.put_method_response(restApiId=api_id, resourceId=resource,
                                 httpMethod="POST", statusCode="200")
    apigw_v1.put_integration(
        restApiId=api_id, resourceId=resource, httpMethod="POST", type="AWS",
        integrationHttpMethod="POST", uri=uri,
        credentials="arn:aws:iam::000000000000:role/sns-publish-role",
        requestParameters=request_parameters or {
            "integration.request.header.Content-Type": "'application/x-www-form-urlencoded'"},
        requestTemplates=request_templates or {})
    for status_code, extra in (integration_responses or {}).items():
        apigw_v1.put_integration_response(restApiId=api_id, resourceId=resource,
                                          httpMethod="POST", statusCode=status_code, **extra)
    apigw_v1.create_deployment(restApiId=api_id, stageName="p")
    return api_id


def _sns_topic_with_queue(sns, sqs):
    topic_arn = sns.create_topic(Name=f"apigw-t-{_uuid_mod.uuid4().hex[:8]}")["TopicArn"]
    qurl = sqs.create_queue(QueueName=f"apigw-tq-{_uuid_mod.uuid4().hex[:8]}")["QueueUrl"]
    qarn = sqs.get_queue_attributes(QueueUrl=qurl, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    sns.subscribe(TopicArn=topic_arn, Protocol="sqs", Endpoint=qarn,
                  Attributes={"RawMessageDelivery": "true"})
    return topic_arn, qurl


def test_apigwv1_execute_sns_path_integration_publishes(apigw_v1, sns, sqs):
    """sns:path// sends the rendered template as a Publish call (localstack-samples apigateway-sns-deploy)."""
    topic_arn, qurl = _sns_topic_with_queue(sns, sqs)
    api_id = _sns_api(
        apigw_v1, "arn:aws:apigateway:us-east-1:sns:path//",
        request_templates={"application/json":
            f"Action=Publish&TopicArn=$util.urlEncode('{topic_arn}')&Message=$util.urlEncode($input.body)"},
        integration_responses={"200": {"selectionPattern": "", "responseTemplates": {
            "application/json": '{"status": "message published"}'}}})
    try:
        status, text = _stage_call(api_id, "/ingest", method="POST", body='{"order":1}',
                                   headers=[("Content-Type", "application/json")])
        assert status == 200
        assert json.loads(text) == {"status": "message published"}
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=2).get("Messages", [])
        assert [m["Body"] for m in msgs] == ['{"order":1}']
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sns.delete_topic(TopicArn=topic_arn)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sns_publish_reply_is_json(apigw_v1, sns, sqs):
    """The Publish reply reaches the response template as SNS's JSON envelope."""
    topic_arn, qurl = _sns_topic_with_queue(sns, sqs)
    api_id = _sns_api(
        apigw_v1, "arn:aws:apigateway:us-east-1:sns:path//",
        request_templates={"application/json":
            f"Action=Publish&TopicArn=$util.urlEncode('{topic_arn}')&Message=$util.urlEncode($input.body)"},
        integration_responses={"200": {"responseTemplates": {
            "application/json": "$input.path('$.PublishResponse.PublishResult.MessageId')"}}})
    try:
        status, text = _stage_call(api_id, "/ingest", method="POST", body='{"a":1}',
                                   headers=[("Content-Type", "application/json")])
        assert status == 200
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=2,
                                   MessageAttributeNames=["All"])["Messages"]
        assert len(msgs) == 1 and text and text != "None"
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sns.delete_topic(TopicArn=topic_arn)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sns_action_integration_with_querystring(apigw_v1, sns, sqs):
    """sns:action/Publish takes TopicArn and Message from mapped query string parameters."""
    topic_arn, qurl = _sns_topic_with_queue(sns, sqs)
    api_id = _sns_api(
        apigw_v1, "arn:aws:apigateway:us-east-1:sns:action/Publish",
        request_parameters={
            "integration.request.querystring.TopicArn": f"'{topic_arn}'",
            "integration.request.querystring.Message": "method.request.querystring.message"},
        integration_responses={"200": {"responseTemplates": {"application/json": '{"ok":true}'}}})
    try:
        status, text = _stage_call(api_id, "/ingest?message=hello", method="POST", body="")
        assert status == 200 and json.loads(text) == {"ok": True}
        msgs = sqs.receive_message(QueueUrl=qurl, WaitTimeSeconds=2).get("Messages", [])
        assert [m["Body"] for m in msgs] == ["hello"]
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)
        sns.delete_topic(TopicArn=topic_arn)
        sqs.delete_queue(QueueUrl=qurl)


def test_apigwv1_execute_sns_backend_error_maps_through_responses(apigw_v1, sns):
    """An SNS error flows to the integration responses; with only a 200 default it answers 200."""
    api_id = _sns_api(
        apigw_v1, "arn:aws:apigateway:us-east-1:sns:path//",
        request_templates={"application/json":
            "Action=Publish&TopicArn=arn:aws:sns:us-east-1:000000000000:missing&Message=x"},
        integration_responses={"200": {"responseTemplates": {"application/json": "$input.body"}},
                               "404": {"selectionPattern": "404"}})
    try:
        status, text = _stage_call(api_id, "/ingest", method="POST", body="{}",
                                   headers=[("Content-Type", "application/json")])
        assert status == 404
        assert "<Code>NotFound</Code>" in text
    finally:
        apigw_v1.delete_rest_api(restApiId=api_id)


@pytest.mark.parametrize("mode", ["HTTP_PROXY", "HTTP", "v2"])
def test_apigw_integration_timeout_matches_aws(apigw_v1, apigw, mode):
    """Status, body and headers captured on AWS (us-east-1, 2026-12-14) with a 1s timeout and a 5s backend."""
    with _slow_upstream(5) as backend:
        if mode == "v2":
            api_id = apigw.create_api(Name="proxy-timeout", ProtocolType="HTTP")["ApiId"]
            try:
                integration_id = apigw.create_integration(
                    ApiId=api_id, IntegrationType="HTTP_PROXY", IntegrationMethod="GET",
                    IntegrationUri=backend, TimeoutInMillis=1000,
                )["IntegrationId"]
                apigw.create_route(ApiId=api_id, RouteKey="GET /slow", Target=f"integrations/{integration_id}")
                apigw.create_stage(ApiId=api_id, StageName="test", AutoDeploy=True)
                status, headers, body, elapsed = _invoke_slow(api_id)
            finally:
                apigw.delete_api(ApiId=api_id)
        else:
            api_id, _ = _http_proxy_api(apigw_v1, backend, type=mode, timeoutInMillis=1000)
            try:
                status, headers, body, elapsed = _invoke_slow(api_id)
            finally:
                apigw_v1.delete_rest_api(restApiId=api_id)
    if mode == "v2":
        assert (status, body) == (503, b'{"message":"Service Unavailable"}')
        assert headers.get("x-amzn-ErrorType") is None
    else:
        assert (status, body) == (504, b'{"message": "Endpoint request timed out"}')
        assert headers["x-amzn-ErrorType"] == "InternalServerErrorException"
    assert headers["Content-Type"] == "application/json"
    assert headers["apigw-requestid" if mode == "v2" else "x-amz-apigw-id"]
    assert 0.8 < elapsed < 3
