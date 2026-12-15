import io
import json
import os
import re
import shutil
import time
import urllib.error
import urllib.request
import uuid
import zipfile

import pytest
from botocore.exceptions import ClientError

from conftest import make_client

_APP = r"""
const http = require('http');
const [host, port] = process.env.AWS_LAMBDA_HTTP_ENDPOINT.split(':');
console.log('booting');
http.createServer((req, res) => {
  let body = '';
  req.on('data', c => body += c);
  req.on('end', () => {
    const u = new URL(req.url, 'http://x');
    if (u.pathname === '/slow') return setTimeout(() => { res.end('late'); }, 5000);
    if (u.pathname === '/crash') process.exit(3);
    res.writeHead(200, {'content-type': 'application/json', 'set-cookie': ['a=1', 'b=2']});
    res.end(JSON.stringify({method: req.method, url: req.url, headers: req.headers, body, rev: REV, env: process.env.MY_VAR}));
  });
}).listen(port, host);
"""


def _zip(rev):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("index.js", _APP.replace("REV", json.dumps(rev)))
    return b.getvalue()


def _err(exc):
    e = exc.value.response
    return e["ResponseMetadata"]["HTTPStatusCode"], e["Error"]["Code"], e["Error"]["Message"]


@pytest.fixture(scope="module")
def lw():
    return make_client("lambda-web", {"parameter_validation": False})


@pytest.fixture(scope="module")
def setup(s3, iam):
    run = uuid.uuid4().hex[:6]
    bucket = f"lw-{run}"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    v1 = s3.put_object(Bucket=bucket, Key="app.zip", Body=_zip("r1"))["VersionId"]
    v2 = s3.put_object(Bucket=bucket, Key="app.zip", Body=_zip("r2"))["VersionId"]
    s3.put_object(Bucket=bucket, Key="notzip.zip", Body=b"not a zip")
    trust = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}
    role = iam.create_role(RoleName=f"lw-{run}", AssumeRolePolicyDocument=json.dumps(trust))["Role"]["Arn"]
    code = lambda v: {"codeConfig": {"s3Object": {"bucket": bucket, "key": "app.zip", "versionId": v}}, "runtimeConfig": {"runtime": "nodejs24.x"}}
    svc = {"executionRoleArn": role, "timeoutSeconds": 3, "environmentVariables": {"MY_VAR": "hello"}}
    return {"run": run, "bucket": bucket, "role": role, "code1": code(v1), "code2": code(v2), "svc": svc}


def test_create_validation(lw, setup):
    rc = {"buildConfig": setup["code1"], "serviceConfig": setup["svc"]}
    ep = {"endpointName": "web", "endpointType": "HomeRegion", "authType": "ApplicationManaged"}
    region = lw.meta.region_name
    cases = [
        ({"functionName": "bad name!", "revisionConfig": rc, "endpointConfig": ep}, "Invalid function name or ARN 'bad name!'"),
        ({"functionName": "x"}, "The revisionConfig and endpointConfig must be specified."),
        ({"functionName": "x", "revisionConfig": {**rc, "serviceConfig": {**setup["svc"], "timeoutSeconds": 0}}},
         "1 validation error detected: Value '0' at 'revisionConfig.serviceConfig.timeoutSeconds' failed to satisfy constraint: "
         "Member must have value greater than or equal to 3"),
        ({"functionName": "x", "revisionConfig": {"buildConfig": {**setup["code1"], "runtimeConfig": {"runtime": "nodejs18.x"}}, "serviceConfig": setup["svc"]}, "endpointConfig": ep},
         "The runtime nodejs18.x is invalid."),
        ({"functionName": "x", "revisionConfig": {"buildConfig": {**setup["code1"], "codeConfig": {"s3Object": {"bucket": "nope-x", "key": "k"}}}, "serviceConfig": setup["svc"]}, "endpointConfig": ep},
         "The specified S3 object does not exist: s3://nope-x/k. Verify the object exists in the bucket."),
        ({"functionName": "x", "revisionConfig": {**rc, "serviceConfig": {**setup["svc"], "environmentVariables": {"AWS_REGION": "x"}}}, "endpointConfig": ep},
         "The environmentVariables cannot contain reserved keys. The request specified the reserved keys [AWS_REGION]."),
        ({"functionName": "x", "revisionConfig": {**rc, "serviceConfig": {**setup["svc"], "executionRoleArn": "arn:aws:iam::000000000000:role/nope"}}, "endpointConfig": ep},
         "The execution role arn:aws:iam::000000000000:role/nope cannot be assumed by lambda.amazonaws.com. Verify its trust policy. If the role was just created, retry in a few seconds."),
        ({"functionName": "x", "revisionConfig": rc, "endpointConfig": {**ep, "endpointType": "MultiRegion"}},
         f"The endpointType MultiRegion requires at least 2 distinct regions. The home region {region} is added automatically, "
         f"so specify at least 1 additional region. The request results in the regions [{region}]."),
        ({"functionName": "x", "revisionConfig": rc, "endpointConfig": {**ep, "regions": ["eu-west-3"]}},
         f"The endpointType HomeRegion supports only the home region {region}. The request results in the regions [{region}, eu-west-3]."),
        ({"functionName": "x", "revisionConfig": rc, "endpointConfig": {**ep, "throttleConfig": {"rateLimit": 50}}},
         "The rateLimit 50 is invalid. Supported rate limits are: [0, 100, 200, 300, 400, 500, 600, 700, 800, 900, 1000, 2000, 3000, "
         "4000, 5000, 6000, 7000, 8000, 9000, 10000]."),
    ]
    for kwargs, message in cases:
        with pytest.raises(ClientError) as e:
            lw.create_web_function(**kwargs)
        assert _err(e) == (400, "ValidationException", message)
    with pytest.raises(ClientError) as e:
        lw.get_web_function(functionName="nope")
    assert _err(e) == (404, "ResourceNotFoundException", f"The function arn:aws:lambda:{region}:000000000000:web-function/nope does not exist.")


def test_lifecycle(lw, setup):
    fn = f"wf-{setup['run']}"
    c = lw.create_web_function(functionName=fn, tags={"team": "x"},
                               revisionConfig={"description": "r1", "buildConfig": setup["code1"], "serviceConfig": setup["svc"]},
                               endpointConfig={"endpointName": "web", "endpointType": "HomeRegion", "authType": "ApplicationManaged",
                                               "autoDeploymentMode": "LatestRevision", "scalingConfig": {"maxEnvironments": 2},
                                               "throttleConfig": {"rateLimit": 100}})
    assert c["state"] == "Active" and c["revision"]["state"] == "Pending" and c["endpoint"]["state"] == "Pending"
    assert re.fullmatch(r"rev-[a-z0-9]{5}", c["revision"]["revisionId"]) and c["tags"] == {"team": "x"}
    assert re.fullmatch(r"[a-z0-9]{16}\.x3y\.lambda-web\.[a-z0-9-]+\.on\.aws", c["endpoint"]["domainName"])
    rev1 = c["revision"]["revisionId"]
    with pytest.raises(ClientError) as e:
        lw.create_web_function(functionName=fn, revisionConfig={"buildConfig": setup["code1"], "serviceConfig": setup["svc"]},
                               endpointConfig={"endpointName": "web", "endpointType": "HomeRegion", "authType": "ApplicationManaged"})
    assert _err(e) == (409, "ConflictException", f"The function {c['functionArn']} already exists.")
    assert lw.get_web_function(functionName=c["functionArn"])["functionName"] == fn
    r = lw.get_web_function_revision(functionName=fn, revisionId=rev1)
    assert r["state"] == "Active" and r["serviceConfig"]["maxConcurrencyPerEnvironment"] == 64
    assert r["serviceConfig"]["telemetryConfig"]["loggingConfig"] == {"logGroup": f"/aws/lambda/web/{fn}", "applicationLogLevel": "INFO", "systemLogLevel": "INFO"}
    ep = lw.get_web_function_endpoint(functionName=fn, endpointName="web")
    assert ep["state"] == "Active" and list(ep["regionalEndpoints"]) == [lw.meta.region_name]

    r2 = lw.create_web_function_revision(functionName=fn, description="r2", buildConfig=setup["code2"], serviceConfig=setup["svc"])
    ep = lw.get_web_function_endpoint(functionName=fn, endpointName="web")
    assert ep["revisionWeights"] == [{"revisionId": r2["revisionId"], "weight": 100}]
    assert ep["updateStatusReason"] == f"The endpoint was auto deployed with revision {r2['revisionId']}."
    bad = lw.create_web_function_revision(functionName=fn, buildConfig={**setup["code1"], "codeConfig": {"s3Object": {"bucket": setup["bucket"], "key": "notzip.zip"}}},
                                          serviceConfig=setup["svc"])
    got = lw.get_web_function_revision(functionName=fn, revisionId=bad["revisionId"])
    assert (got["state"], got["stateReason"]) == ("Failed", "Failed to read zip file: zip: not a valid zip file")
    failed = lw.list_web_function_revisions(functionName=fn, filters=[{"name": "state", "values": ["Failed"]}])["revisions"]
    assert [x["revisionId"] for x in failed] == [bad["revisionId"]]
    page = lw.list_web_function_revisions(functionName=fn, maxResults=1)
    assert len(page["revisions"]) == 1 and re.fullmatch(r"[0-9a-f-]{36}", page["nextToken"])

    for kwargs, status, code, message in [
        ({"autoDeploymentMode": "Disabled"}, 400, "ValidationException", "The revisionWeights must be specified when the autoDeploymentMode is Disabled."),
        ({"autoDeploymentMode": "Disabled", "revisionWeights": [{"revisionId": rev1, "weight": 60}, {"revisionId": r2["revisionId"], "weight": 39}]},
         400, "ValidationException", "The revisionWeights must contain unique revisionIds, and the weights must total exactly 100."),
        ({"autoDeploymentMode": "LatestRevision", "revisionWeights": [{"revisionId": rev1, "weight": 100}]},
         400, "ValidationException", "The revisionWeights cannot be specified when the autoDeploymentMode is LatestRevision."),
        ({"autoDeploymentMode": "Disabled", "revisionWeights": [{"revisionId": "rev-zzzzz", "weight": 100}]},
         404, "ResourceNotFoundException", "The revision rev-zzzzz does not exist."),
        ({"autoDeploymentMode": "Disabled", "revisionWeights": [{"weight": 50}, {"weight": 50}]}, 400, "ValidationException",
         "2 validation errors detected: Value null at 'revisionWeights.1.member.revisionId' failed to satisfy constraint: Member must not be null; "
         "Value null at 'revisionWeights.2.member.revisionId' failed to satisfy constraint: Member must not be null"),
    ]:
        with pytest.raises(ClientError) as e:
            lw.create_web_function_endpoint(functionName=fn, endpointName="x", endpointType="HomeRegion", authType="IamAuth", **kwargs)
        assert _err(e) == (status, code, message)
    iam_ep = lw.create_web_function_endpoint(functionName=fn, endpointName="iam", endpointType="HomeRegion", authType="IamAuth", autoDeploymentMode="Disabled",
                                             revisionWeights=[{"revisionId": rev1, "weight": 50}, {"revisionId": r2["revisionId"], "weight": 50}])
    assert iam_ep["state"] == "Pending"
    upd = lw.update_web_function_endpoint(functionName=fn, endpointName="iam", revisionWeights=[{"revisionId": r2["revisionId"], "weight": 100}])
    assert upd["updateStatus"] == "InProgress" and upd["regionalEndpoints"][lw.meta.region_name]["revisionWeights"][0]["weight"] == 50
    with pytest.raises(ClientError) as e:
        lw.update_web_function_endpoint(functionName=fn, endpointName="web", scalingConfig={"maxEnvironments": 1})
    assert _err(e)[2] == ("1 validation error detected: Value '1' at 'scalingConfig.maxEnvironments' failed to satisfy constraint: "
                          "Member must have value greater than or equal to 2")
    with pytest.raises(ClientError) as e:
        lw.update_web_function_endpoint(functionName=fn, endpointName="nope", description="x")
    assert _err(e) == (404, "ResourceNotFoundException", "The endpoint nope does not exist.")
    assert [x["endpointName"] for x in lw.list_web_function_endpoints(functionName=fn)["endpoints"]] == ["iam", "web"]
    with pytest.raises(ClientError) as e:
        lw.list_web_functions(filters=[{"name": "nope", "values": ["x"]}])
    assert _err(e)[2] == "The filter names [nope] are invalid. Supported filter names are: [state]."

    farn = c["functionArn"]
    assert lw.list_tags(resource=farn)["tags"] == {"team": "x"}
    lw.tag_resource(resource=farn, tags={"k2": "v2"})
    lw.untag_resource(resource=farn, tagKeys=["team"])
    assert lw.list_tags(resource=farn)["tags"] == {"k2": "v2"}
    with pytest.raises(ClientError) as e:
        lw.list_tags(resource=farn + "/endpoint/web")
    assert "at 'resource' failed to satisfy constraint" in _err(e)[2]
    with pytest.raises(ClientError) as e:
        lw.get_resource_policy(resourceArn=farn)
    assert _err(e) == (404, "ResourceNotFoundException", "The function does not have a policy.")
    pol = json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": "*", "Action": "lambda:InvokeWebFunctionEndpoint", "Resource": "*"}]})
    put = lw.put_resource_policy(resourceArn=farn, policy=pol)
    assert put["policy"] == pol and re.fullmatch(r"[0-9a-f-]{36}", put["revisionId"])
    with pytest.raises(ClientError) as e:
        lw.put_resource_policy(resourceArn=farn, policy="{nope")
    assert _err(e)[2] == "Policy has syntax errors."
    lw.delete_resource_policy(resourceArn=farn)

    with pytest.raises(ClientError) as e:
        lw.delete_web_function_revision(functionName=fn, revisionId=r2["revisionId"])
    assert _err(e) == (409, "ConflictException", f"The revision {r2['revisionId']} cannot be deleted because the endpoints [iam, web] are using it. "
                                                 "Update the endpoints to use other revisions first.")
    with pytest.raises(ClientError) as e:
        lw.delete_web_function_revision(functionName=fn, revisionId="00000000-0000-0000-0000-000000000000")
    assert _err(e)[2] == "Invalid revision id or ARN '00000000-0000-0000-0000-000000000000'"
    lw.delete_web_function_endpoint(functionName=fn, endpointName="iam")
    with pytest.raises(ClientError) as e:
        lw.get_web_function_endpoint(functionName=fn, endpointName="iam")
    assert _err(e) == (404, "ResourceNotFoundException", "The endpoint iam does not exist.")
    lw.delete_web_function_revision(functionName=fn, revisionId=rev1)
    with pytest.raises(ClientError) as e:
        lw.get_web_function_revision(functionName=fn, revisionId=rev1)
    assert _err(e) == (404, "ResourceNotFoundException", f"The revision {rev1} does not exist.")
    lw.delete_web_function(functionName=fn)
    with pytest.raises(ClientError) as e:
        lw.get_web_function(functionName=fn)
    assert _err(e)[1] == "ResourceNotFoundException"


def _call(url, method="GET", headers=None, data=None):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        r = urllib.request.urlopen(req, timeout=30)
        return r.status, r.headers, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read()


@pytest.mark.skipif(shutil.which("node") is None, reason="needs node on the host")
def test_endpoint_serves_traffic(lw, setup, logs):
    fn = f"wt-{setup['run']}"
    c = lw.create_web_function(functionName=fn, revisionConfig={"buildConfig": setup["code1"], "serviceConfig": setup["svc"]},
                               endpointConfig={"endpointName": "web", "endpointType": "HomeRegion", "authType": "ApplicationManaged"})
    base = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566") + "/_aws/lambda-web/" + c["endpoint"]["domainName"]
    status, headers, body = _call(base + "/hello?a=1&a=2", headers={"X-Custom": "v", "lambda-web-spoof": "x", "X-Real-IP": "1.2.3.4",
                                                                    "X-Forwarded-For": "9.9.9.9"})
    got = json.loads(body)
    assert status == 200 and got["rev"] == "r1" and got["env"] == "hello" and got["url"] == "/hello?a=1&a=2"
    assert got["headers"]["x-custom"] == "v" and "lambda-web-spoof" not in got["headers"] and "x-real-ip" not in got["headers"]
    assert got["headers"]["x-forwarded-for"].startswith("9.9.9.9, ") and got["headers"]["lambda-web-endpoint-name"] == "web"
    assert got["headers"]["host"] == c["endpoint"]["domainName"]
    assert re.fullmatch(r"[A-Z2-7]{26}", headers["lambda-web-request-id"]) and f"/{fn}[" in headers["lambda-web-logstream"]
    assert headers.get_all("set-cookie") == ["a=1", "b=2"]
    status, _, body = _call(base + "/p", method="POST", headers={"Content-Type": "application/json"}, data=b'{"k":1}')
    assert json.loads(body)["body"] == '{"k":1}'

    status, headers, body = _call(base + "/slow")
    assert (status, headers["lambda-web-error-type"]) == (504, "Runtime.RequestTimeout")
    assert b"<h1>504 Gateway Timeout</h1>" in body and len(body) == int(headers["content-length"])
    status, headers, body = _call(base + "/crash")
    assert (status, headers["lambda-web-error-type"]) == (503, "Runtime.OriginRequestError")
    assert b"Request failed due to an application error." in body
    assert _call(base + "/")[0] == 200

    lw.update_web_function_endpoint(functionName=fn, endpointName="web", throttleConfig={"rateLimit": 0})
    status, headers, _ = _call(base + "/")
    assert (status, headers["lambda-web-error-type"]) == (503, "Platform.EndpointDisabled")

    iam_ep = lw.create_web_function_endpoint(functionName=fn, endpointName="iam", endpointType="HomeRegion", authType="IamAuth",
                                             autoDeploymentMode="LatestRevision")
    ib = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566") + "/_aws/lambda-web/" + iam_ep["domainName"]
    status, headers, body = _call(ib + "/")
    assert status == 403 and b"You are not authorized to access this endpoint." in body and "lambda-web-error-type" not in headers
    signed = {"Authorization": "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/lambda/aws4_request, SignedHeaders=host, Signature=x",
              "X-Amz-Date": "20260101T000000Z", "X-Amz-Content-SHA256": "UNSIGNED-PAYLOAD"}
    status, _, body = _call(ib + "/", headers=signed)
    assert status == 200 and "authorization" not in json.loads(body)["headers"]

    deadline = time.time() + 5
    while time.time() < deadline:
        groups = logs.describe_log_groups(logGroupNamePrefix=f"/aws/lambda/web/{fn}")["logGroups"]
        if groups:
            break
        time.sleep(0.2)
    assert groups and groups[0]["logGroupName"] == f"/aws/lambda/web/{fn}"
    lw.delete_web_function(functionName=fn)
