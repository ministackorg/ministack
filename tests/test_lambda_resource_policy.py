import io
import json
import uuid as _uuid_mod
import zipfile

import pytest
from botocore.exceptions import ClientError

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"
_NOT_FOUND = "The resource you requested does not exist."
_SYNTAX = "Policy has syntax errors."


def _code() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.py", "def handler(event, context):\n    return {}\n")
    return buf.getvalue()


def _doc(resource, sid, **extra):
    return json.dumps({"Statement": [{"Action": "lambda:InvokeFunction", "Effect": "Allow",
                                      "Principal": {"Service": "s3.amazonaws.com"}, "Resource": resource,
                                      "Sid": sid}], "Version": "2012-10-17", **extra})


def _error(call):
    with pytest.raises(ClientError) as exc:
        call()
    err = exc.value.response
    return err["ResponseMetadata"]["HTTPStatusCode"], err["Error"]["Code"], err["Error"]["Message"]


@pytest.fixture
def function(lam):
    name = f"lambda-resource-policy-{_uuid_mod.uuid4().hex[:8]}"
    arn = lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
                              Handler="index.handler", Code={"ZipFile": _code()})["FunctionArn"]
    version = lam.publish_version(FunctionName=name)["Version"]
    lam.create_alias(FunctionName=name, Name="live", FunctionVersion=version)
    yield name, arn, version
    lam.delete_function(FunctionName=name)


def test_lambda_resource_policy_unqualified(lam, function):
    name, arn, _ = function
    assert _error(lambda: lam.get_policy(FunctionName=name)) == (404, "ResourceNotFoundException", _NOT_FOUND)
    assert _error(lambda: lam.get_resource_policy(ResourceArn=arn)) == (404, "ResourceNotFoundException", _NOT_FOUND)
    lam.delete_resource_policy(ResourceArn=arn)

    put = lam.put_resource_policy(ResourceArn=arn, Policy=_doc(arn, "u1"))
    assert put["Policy"] == (
        '{"Version":"2012-10-17","Statement":[{"Sid":"u1","Effect":"Allow","Principal":{"Service":"s3.amazonaws.com"},'
        f'"Action":"lambda:InvokeFunction","Resource":"{arn}"}}]}}'
    )
    assert put["RevisionId"] != lam.get_function(FunctionName=name)["Configuration"]["RevisionId"]
    got = lam.get_policy(FunctionName=name)
    assert (got["Policy"], got["RevisionId"]) == (put["Policy"], put["RevisionId"])

    lam.add_permission(FunctionName=name, StatementId="added", Action="lambda:InvokeFunction",
                       Principal="sns.amazonaws.com")
    after = lam.get_resource_policy(ResourceArn=arn)
    assert [s["Sid"] for s in json.loads(after["Policy"])["Statement"]] == ["u1", "added"]
    assert after["RevisionId"] != put["RevisionId"]

    with_id = lam.put_resource_policy(ResourceArn=arn, Policy=_doc(arn, "u3", Id="mine"))["Policy"]
    assert with_id.startswith('{"Version":"2012-10-17","Id":"mine","Statement":')

    lam.delete_resource_policy(ResourceArn=arn)
    assert _error(lambda: lam.get_policy(FunctionName=name))[1] == "ResourceNotFoundException"


def test_lambda_resource_policy_is_per_alias_and_version(lam, function):
    name, arn, version = function
    alias = f"{arn}:live"
    lam.put_resource_policy(ResourceArn=arn, Policy=_doc(arn, "u1"))
    lam.add_permission(FunctionName=name, Qualifier="live", StatementId="aliasadd",
                       Action="lambda:InvokeFunction", Principal="sns.amazonaws.com")
    put = lam.put_resource_policy(ResourceArn=alias, Policy=_doc(alias, "a1"))
    for got in (lam.get_resource_policy(ResourceArn=alias), lam.get_policy(FunctionName=name, Qualifier="live")):
        assert [s["Sid"] for s in json.loads(got["Policy"])["Statement"]] == ["a1"]
        assert got["RevisionId"] == put["RevisionId"]
    assert [s["Sid"] for s in json.loads(lam.get_resource_policy(ResourceArn=arn)["Policy"])["Statement"]] == ["u1"]

    lam.put_resource_policy(ResourceArn=f"{arn}:{version}", Policy=_doc(f"{arn}:{version}", "v1"))
    assert _error(lambda: lam.put_resource_policy(ResourceArn=alias, Policy=_doc(arn, "a2"))) == (
        400, "InvalidParameterValueException", _SYNTAX)

    lam.delete_resource_policy(ResourceArn=alias)
    assert _error(lambda: lam.get_resource_policy(ResourceArn=alias))[1] == "ResourceNotFoundException"
    assert [s["Sid"] for s in json.loads(lam.get_resource_policy(ResourceArn=arn)["Policy"])["Statement"]] == ["u1"]


def test_lambda_resource_policy_revision_and_errors(lam, function):
    name, arn, _ = function
    current = lam.put_resource_policy(ResourceArn=arn, Policy=_doc(arn, "u1"))["RevisionId"]
    stale = (412, "PreconditionFailedException",
             "The value of RevisionId provided doesn't match the policy's latest revision ID. "
             "Use the GetResourcePolicy API action to retrieve the current revision ID and try again.")
    assert _error(lambda: lam.put_resource_policy(ResourceArn=arn, Policy=_doc(arn, "u2"),
                                                  RevisionId=str(_uuid_mod.uuid4()))) == stale
    assert _error(lambda: lam.delete_resource_policy(ResourceArn=arn, RevisionId=str(_uuid_mod.uuid4()))) == stale
    for bad in ("not json", json.dumps({"Version": "2012-10-17", "Statement": []})):
        assert _error(lambda bad=bad: lam.put_resource_policy(ResourceArn=arn, Policy=bad)) == (
            400, "InvalidParameterValueException", _SYNTAX)
    for bad_arn in (f"{arn}:*", name):
        status, code, message = _error(lambda bad_arn=bad_arn: lam.put_resource_policy(
            ResourceArn=bad_arn, Policy=_doc(arn, "w")))
        assert (status, code) == (400, "ValidationException")
        assert message.startswith(f"1 validation error detected: Value '{bad_arn}' at 'resourceArn' failed to satisfy "
                                  "constraint: Member must satisfy regular expression pattern: arn:(aws[a-zA-Z-]*)?:")
    missing = arn.replace(name, f"missing-{_uuid_mod.uuid4().hex[:8]}")
    assert _error(lambda: lam.put_resource_policy(ResourceArn=missing, Policy=_doc(arn, "m"))) == (
        400, "InvalidParameterValueException", _SYNTAX)
    assert _error(lambda: lam.get_resource_policy(ResourceArn=missing)) == (
        404, "ResourceNotFoundException", _NOT_FOUND)
    lam.delete_resource_policy(ResourceArn=arn, RevisionId=current)
