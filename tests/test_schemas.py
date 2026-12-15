import json
import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import make_client

_DRAFT4 = json.dumps({"$schema": "http://json-schema.org/draft-04/schema#", "type": "object", "properties": {"id": {"type": "string"}}})
_DRAFT4_B = json.dumps({"$schema": "http://json-schema.org/draft-04/schema#", "type": "object",
                        "properties": {"id": {"type": "string"}, "n": {"type": "number"}}})
_OPENAPI = json.dumps({"openapi": "3.0.0", "info": {"title": "x", "version": "1"}, "paths": {}})


def _err(exc):
    e = exc.value.response
    return e["ResponseMetadata"]["HTTPStatusCode"], e["Error"]["Code"], e["Error"]["Message"]


@pytest.fixture
def raw():
    return make_client("schemas", {"parameter_validation": False})


def test_registries(schemas, raw):
    run = uuid.uuid4().hex[:6]
    reg, reg2 = f"orders-{run}", f"orders2-{run}"
    with pytest.raises(ClientError) as e:
        schemas.describe_registry(RegistryName=reg)
    assert _err(e) == (404, "NotFoundException", f"Registry with name {reg} does not exist.")
    created = schemas.create_registry(RegistryName=reg, Description="order events", Tags={"team": "x"})
    assert created["RegistryArn"].endswith(f":registry/{reg}") and created["Tags"] == {"team": "x"}
    assert schemas.create_registry(RegistryName=reg2)["Tags"] == {}
    assert "Description" not in schemas.describe_registry(RegistryName=reg2)
    for kwargs, expected in [
        ({"RegistryName": reg}, (409, "ConflictException", f"Registry with name {reg} already exists.")),
        ({"RegistryName": "aws.x"}, (403, "ForbiddenException",
                                     "You do not have the permission to create/modify an AWS managed registry with name prefixed with 'aws.'.")),
        ({"RegistryName": "r" * 65}, (400, "BadRequestException", "Parameter RegistryName length can not exceed 64 characters")),
        ({"RegistryName": f"d-{run}", "Description": "d" * 257}, (400, "BadRequestException", "Malformed request.")),
    ]:
        with pytest.raises(ClientError) as e:
            raw.create_registry(**kwargs)
        assert _err(e) == expected
    assert schemas.update_registry(RegistryName=reg, Description="changed")["Description"] == "changed"
    with pytest.raises(ClientError) as e:
        raw.update_registry(RegistryName=reg)
    assert _err(e) == (400, "BadRequestException", "Invalid request. Please provide at least one field to update.")

    listed = schemas.list_registries(RegistryNamePrefix=f"orders")["Registries"]
    assert [r["RegistryName"] for r in listed if r["RegistryName"].endswith(run)] == [reg, reg2]
    page = schemas.list_registries(RegistryNamePrefix=f"orders", Scope="LOCAL", Limit=1)
    assert len(page["Registries"]) == 1 and page["NextToken"]
    assert schemas.list_registries(Scope="AWS")["Registries"] == [{"RegistryName": "aws.events", "Tags": {}}]
    with pytest.raises(ClientError) as e:
        raw.list_registries(Scope="NOPE")
    assert _err(e)[2] == "Invalid Scope in ListRegistries request, valid scopes are LOCAL, AWS and ALL."
    with pytest.raises(ClientError) as e:
        raw.list_registries(Limit=0)
    assert _err(e)[2] == "Parameter Limit value cannot be less than 1"
    with pytest.raises(ClientError) as e:
        raw.list_registries(NextToken="nope")
    assert _err(e) == (400, "BadRequestException", "Malformed request.")
    aws = schemas.describe_registry(RegistryName="aws.events")
    assert "RegistryArn" not in aws and aws["Description"].startswith("Registry for managing schemas supported by EventBridge.")
    for r in (reg, reg2):
        schemas.delete_registry(RegistryName=r)


def test_schemas_and_versions(schemas, raw):
    run = uuid.uuid4().hex[:6]
    reg = f"s-{run}"
    schemas.create_registry(RegistryName=reg)
    for kwargs, expected in [
        ({"RegistryName": f"nope-{run}", "SchemaName": "x", "Type": "JSONSchemaDraft4", "Content": _DRAFT4},
         (404, "NotFoundException", f"Registry with name nope-{run} does not exist.")),
        ({"RegistryName": reg, "SchemaName": "x", "Type": "Avro", "Content": _DRAFT4},
         (400, "BadRequestException", "Invalid schema type: Avro. Schema type must be one of: [OpenApi3 JSONSchemaDraft4].")),
        ({"RegistryName": reg, "SchemaName": "x", "Type": "JSONSchemaDraft4", "Content": "{nope"},
         (400, "BadRequestException", "Content is not valid JSON: invalid character 'n' looking for beginning of object key string at offset 2")),
        ({"RegistryName": reg, "SchemaName": "x", "Type": "OpenApi3", "Content": _DRAFT4},
         (400, "BadRequestException", "Content is not valid OpenAPI 3.0: missing properties 'openapi', 'info', 'paths'")),
        ({"RegistryName": reg, "SchemaName": "bad name", "Type": "JSONSchemaDraft4", "Content": _DRAFT4},
         (400, "BadRequestException", "Parameter SchemaName doesn't match pattern ^[a-zA-Z0-9_\\.\\-\\@]+$")),
    ]:
        with pytest.raises(ClientError) as e:
            raw.create_schema(**kwargs)
        assert _err(e) == expected
    assert schemas.create_schema(RegistryName=reg, SchemaName="mix", Type="JSONSchemaDraft4", Content=_OPENAPI)["SchemaVersion"] == "1"
    c = schemas.create_schema(RegistryName=reg, SchemaName="orders.created", Type="JSONSchemaDraft4", Content=_DRAFT4,
                              Description="v1", Tags={"k": "v"})
    assert (c["SchemaVersion"], c["Tags"], c["SchemaArn"].endswith(f":schema/{reg}/orders.created")) == ("1", {"k": "v"}, True)
    schemas.create_schema(RegistryName=reg, SchemaName="orders.paid", Type="OpenApi3", Content=_OPENAPI)
    with pytest.raises(ClientError) as e:
        schemas.create_schema(RegistryName=reg, SchemaName="orders.created", Type="JSONSchemaDraft4", Content=_DRAFT4)
    assert _err(e) == (409, "ConflictException", "Schema with name orders.created already exists.")

    with pytest.raises(ClientError) as e:
        schemas.update_schema(RegistryName=reg, SchemaName="orders.created", Type="JSONSchemaDraft4", Content=_DRAFT4)
    assert _err(e) == (409, "ConflictException", "The request processing has failed. No change since the previous schema version.")
    assert schemas.update_schema(RegistryName=reg, SchemaName="orders.created", Type="JSONSchemaDraft4", Content=_DRAFT4_B)["SchemaVersion"] == "2"
    u = schemas.update_schema(RegistryName=reg, SchemaName="orders.created", Description="v2 desc")
    assert (u["SchemaVersion"], u["Description"]) == ("2", "v2 desc")
    with pytest.raises(ClientError) as e:
        raw.update_schema(RegistryName=reg, SchemaName="orders.created", Content=_DRAFT4)
    assert _err(e)[2] == "Invalid request. Please provide both Content and Type fields to update schema content."
    with pytest.raises(ClientError) as e:
        schemas.update_schema(RegistryName=reg, SchemaName="orders.created", Type="OpenApi3", Content=_OPENAPI)
    assert _err(e)[2] == "Updating schema type across different specifications is not allowed."

    assert schemas.describe_schema(RegistryName=reg, SchemaName="orders.created")["Content"] == _DRAFT4_B
    v1 = schemas.describe_schema(RegistryName=reg, SchemaName="orders.created", SchemaVersion="1")
    assert (v1["Content"], v1["Description"]) == (_DRAFT4, "v2 desc")
    with pytest.raises(ClientError) as e:
        schemas.describe_schema(RegistryName=reg, SchemaName="orders.created", SchemaVersion="99")
    assert _err(e) == (404, "NotFoundException", "Schema with name orders.created and version 99 does not exist.")
    with pytest.raises(ClientError) as e:
        raw.describe_schema(RegistryName=reg, SchemaName="orders.created", SchemaVersion="abc")
    assert _err(e)[2] == "Parameter SchemaVersion doesn't match pattern ^([1-9][0-9]*)*$"

    versions = schemas.list_schema_versions(RegistryName=reg, SchemaName="orders.created")["SchemaVersions"]
    assert [v["SchemaVersion"] for v in versions] == ["2", "1"]
    listed = schemas.list_schemas(RegistryName=reg)["Schemas"]
    assert [(s["SchemaName"], s["VersionCount"]) for s in listed] == [("mix", 1), ("orders.created", 2), ("orders.paid", 1)]
    assert [s["SchemaName"] for s in schemas.list_schemas(RegistryName=reg, SchemaNamePrefix="orders.c")["Schemas"]] == ["orders.created"]

    with pytest.raises(ClientError) as e:
        schemas.delete_registry(RegistryName=reg)
    assert _err(e) == (409, "ConflictException", "The registry you tried to delete is not empty.")
    schemas.delete_schema(RegistryName=reg, SchemaName="orders.paid")
    with pytest.raises(ClientError) as e:
        schemas.delete_schema(RegistryName=reg, SchemaName="orders.paid")
    assert _err(e) == (404, "NotFoundException", "Schema with name orders.paid does not exist.")
    for name in ("mix", "orders.created"):
        schemas.delete_schema(RegistryName=reg, SchemaName=name)
    schemas.delete_registry(RegistryName=reg)


def test_tags(schemas, raw):
    run = uuid.uuid4().hex[:6]
    reg = f"t-{run}"
    arn = schemas.create_registry(RegistryName=reg, Tags={"team": "x"})["RegistryArn"]
    sarn = schemas.create_schema(RegistryName=reg, SchemaName="s", Type="JSONSchemaDraft4", Content=_DRAFT4, Tags={"k": "v"})["SchemaArn"]
    assert schemas.list_tags_for_resource(ResourceArn=sarn)["Tags"] == {"k": "v"}
    schemas.tag_resource(ResourceArn=arn, Tags={"k2": "v2"})
    schemas.untag_resource(ResourceArn=arn, TagKeys=["team"])
    assert schemas.list_tags_for_resource(ResourceArn=arn)["Tags"] == {"k2": "v2"}
    for call, expected in [
        (lambda: raw.tag_resource(ResourceArn=arn, Tags={"aws:x": "v"}),
         (400, "BadRequestException", "Invalid tag key. Customers cannot set tag keys starting with aws: (case insensitive)")),
        (lambda: raw.tag_resource(ResourceArn=arn, Tags={}), (400, "BadRequestException", "Invalid request input, expected non-empty tags map")),
        (lambda: schemas.list_tags_for_resource(ResourceArn=arn.replace(reg, f"nope-{run}")), (404, "NotFoundException", "Resource was not found")),
        (lambda: schemas.list_tags_for_resource(ResourceArn="nope"), (400, "BadRequestException", "Invalid input resource arn: bad syntax")),
        (lambda: schemas.list_tags_for_resource(ResourceArn=sarn + "/1"), (400, "BadRequestException", "Invalid input resource arn")),
    ]:
        with pytest.raises(ClientError) as e:
            call()
        assert _err(e) == expected
    schemas.delete_schema(RegistryName=reg, SchemaName="s")
    schemas.delete_registry(RegistryName=reg)
