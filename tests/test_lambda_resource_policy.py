import io
import json
import uuid as _uuid_mod
import zipfile

import pytest
from botocore.exceptions import ClientError

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"


def _code() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.py", "def handler(event, context):\n    return {}\n")
    return buf.getvalue()


def test_lambda_put_resource_policy_replaces_the_whole_policy(lam):
    """PutResourcePolicy replaces the function's resource policy, which GetPolicy
    and GetResourcePolicy then return; DeleteResourcePolicy removes it."""
    name = f"lambda-resource-policy-{_uuid_mod.uuid4().hex[:8]}"
    created = lam.create_function(FunctionName=name, Runtime="python3.12", Role=_LAMBDA_ROLE,
                                  Handler="index.handler", Code={"ZipFile": _code()})
    arn = created["FunctionArn"]
    try:
        lam.add_permission(FunctionName=name, StatementId="old", Action="lambda:InvokeFunction",
                           Principal="s3.amazonaws.com")
        document = {
            "Version": "2012-10-17",
            "Statement": [{
                "Sid": "DenyInvocationExceptProvisioner",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["lambda:InvokeFunction"],
                "Resource": [arn, arn + ":*"],
                "Condition": {"ArnNotEquals": {"aws:PrincipalArn": "arn:aws:iam::000000000000:role/provisioner"}},
            }],
        }
        put = lam.put_resource_policy(ResourceArn=arn, Policy=json.dumps(document))
        assert json.loads(put["Policy"])["Statement"] == document["Statement"]
        assert put["RevisionId"]
        got = json.loads(lam.get_policy(FunctionName=name)["Policy"])
        assert [s["Sid"] for s in got["Statement"]] == ["DenyInvocationExceptProvisioner"]
        assert json.loads(lam.get_resource_policy(ResourceArn=arn)["Policy"])["Statement"] == document["Statement"]
        with pytest.raises(ClientError) as stale:
            lam.put_resource_policy(ResourceArn=arn, Policy=json.dumps(document), RevisionId=str(_uuid_mod.uuid4()))
        assert stale.value.response["Error"]["Code"] == "PreconditionFailedException"
        with pytest.raises(ClientError) as invalid:
            lam.put_resource_policy(ResourceArn=arn, Policy="not json")
        assert invalid.value.response["Error"]["Code"] == "InvalidParameterValueException"
        lam.delete_resource_policy(ResourceArn=arn)
        with pytest.raises(ClientError) as gone:
            lam.delete_resource_policy(ResourceArn=arn)
        assert gone.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        lam.delete_function(FunctionName=name)


def test_lambda_put_resource_policy_unknown_function(lam):
    with pytest.raises(ClientError) as missing:
        lam.put_resource_policy(
            ResourceArn="arn:aws:lambda:us-east-1:000000000000:function:no-such-function",
            Policy=json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": "*", "Action": "lambda:InvokeFunction", "Resource": "*"}]}),
        )
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"
