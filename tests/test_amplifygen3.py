import base64
import hashlib
import io
import json
import time
import urllib.request
import uuid
import zipfile

import pytest
from botocore.exceptions import ClientError

from conftest import ENDPOINT, make_client

ROLE = "arn:aws:iam::000000000000:role/amp"
PROD = [{"EnvironmentType": "PRODUCTION", "EnvironmentPermissionsConfig": {"ExecutionRoleArn": ROLE}}]
PREVIEW = [{"EnvironmentType": "PREVIEW", "EnvironmentPermissionsConfig": {"ExecutionRoleArn": ROLE, "PermissionMode": "SCOPED"}}]


def _err(exc):
    e = exc.value.response
    return e["ResponseMetadata"]["HTTPStatusCode"], e["Error"]["Code"], e["Error"]["Message"]


def _raises(call, expected):
    with pytest.raises(ClientError) as e:
        call()
    assert _err(e) == expected


@pytest.fixture
def raw():
    return make_client("amplifygen3", {"parameter_validation": False})


def _zip(files):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, text in files.items():
            z.writestr(name, text)
    return buf.getvalue()


def _upload(client, files):
    data = _zip(files)
    digest = base64.b64encode(hashlib.sha256(data).digest()).decode()
    out = client.create_source_upload(ZipUpload={"Digest": digest})
    req = urllib.request.Request(out["ZipUpload"]["UploadUrl"], data=data, method="PUT",
                                 headers={"Content-Type": "application/zip", "x-amz-checksum-sha256": digest})
    assert urllib.request.urlopen(req).status == 200
    return out["SourceUploadId"]


def _wait(client, app, env, dep_id):
    for _ in range(60):
        d = client.get_deployment(AppName=app, EnvironmentName=env, DeploymentId=dep_id)
        if d["Status"] in ("SUCCEEDED", "FAILED"):
            return d
        time.sleep(0.25)
    raise AssertionError("deployment did not finish")


def _fetch(path, host=None):
    req = urllib.request.Request(ENDPOINT + path, headers={"Host": host} if host else {})
    with urllib.request.urlopen(req) as r:
        return r.status, r.headers.get("Content-Type"), r.read()


def test_apps(amplifygen3, raw):
    run = uuid.uuid4().hex[:6]
    app = f"web-{run}"
    _raises(lambda: raw.create_app(AppName=app), (400, "ValidationException",
            "1 validation error detected: Value null at 'defaultEnvironmentsConfiguration' failed to satisfy constraint: Member must not be null"))
    _raises(lambda: amplifygen3.create_app(AppName="Bad Name!", DefaultEnvironmentsConfiguration=PROD + PREVIEW), (400, "ValidationException",
            "App name 'Bad Name!' is invalid. Names can only include letters (a-z, A-Z), numbers (0-9), hyphens (-) and underscores (_). "
            "Cannot start or end with a hyphen or underscore."))
    _raises(lambda: amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=[{**PROD[0], "Backend": {"Auth": "nope"}}] + PREVIEW),
            (400, "ValidationException", f"backend.auth is not allowed because app '{app}' has no backend. Remove backend.auth from "
             "the request, or add a backend to the app and try again."))
    arn = amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW, Tags={"team": "x"},
                                 Web={"BuildConfig": {"InstallCommand": "true", "BuildCommand": "true", "OutputDirectory": "dist"}})["AppArn"]
    assert arn.endswith(f":app/{app}") and arn.startswith("arn:aws:amplifygen3:")
    _raises(lambda: amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW),
            (409, "ConflictException", f"App with name '{app}' already exists"))
    got = amplifygen3.get_app(AppName=app)
    assert got["Web"] == {"BuildConfig": {"InstallCommand": "true", "BuildCommand": "true", "OutputDirectory": "dist"}}
    amplifygen3.update_app(AppName=app, Web={"BuildConfig": {"BuildCommand": "echo built", "OutputDirectory": "out"}})
    updated = amplifygen3.get_app(AppName=app)
    assert updated["Web"]["BuildConfig"] == {"InstallCommand": "true", "BuildCommand": "echo built", "OutputDirectory": "out"}
    assert updated["UpdatedAt"] >= got["UpdatedAt"]
    assert any(a["AppName"] == app for a in amplifygen3.list_apps()["Apps"])
    amplifygen3.create_app(AppName=f"{app}-2", DefaultEnvironmentsConfiguration=PROD + PREVIEW)
    assert amplifygen3.list_apps(MaxResults=1)["NextToken"]

    assert amplifygen3.list_tags_for_resource(resourceArn=arn)["Tags"] == {"team": "x"}
    amplifygen3.tag_resource(resourceArn=arn, Tags={"k": "v"})
    amplifygen3.untag_resource(resourceArn=arn, TagKeys=["team"])
    assert amplifygen3.list_tags_for_resource(resourceArn=arn)["Tags"] == {"k": "v"}
    _raises(lambda: amplifygen3.list_tags_for_resource(resourceArn=arn.replace(app, f"nope-{run}")),
            (404, "NotFoundException", "Resource was not found"))
    assert amplifygen3.list_plan_violations(TargetPlan="BASIC")["Violations"] == []

    for name in (app, f"{app}-2"):
        amplifygen3.delete_app(AppName=name)
    missing = (404, "ResourceNotFoundException", f"App with name '{app}' not found")
    _raises(lambda: amplifygen3.get_app(AppName=app), missing)
    _raises(lambda: amplifygen3.delete_app(AppName=app), missing)
    _raises(lambda: amplifygen3.list_environments(AppName=app), missing)


def test_environments_and_variables(amplifygen3, raw):
    run = uuid.uuid4().hex[:6]
    app = f"env-{run}"
    amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW)
    envs = amplifygen3.list_environments(AppName=app)["Environments"]
    assert [(e["EnvironmentName"], e["Type"]) for e in envs] == [("preview", "PREVIEW"), ("production", "PRODUCTION")]
    assert envs[0]["Web"] == {"AccessLogConfig": {}}
    assert envs[1]["Web"]["AccessLogConfig"]["CloudWatchLogsConfig"]["LogGroupArn"].endswith(
        f":log-group:/aws/amplifygen3/{app}/production/access-logs")
    prod = amplifygen3.get_environment(AppName=app, EnvironmentName="production")
    assert prod["EnvironmentRolePermissionMode"] == "SCOPED"
    assert prod["GradualRolloutConfig"] == {"PresetConfig": {"Preset": "ALL_AT_ONCE"}}
    assert prod["Web"]["SkewProtectionConfig"] == {"Status": "ENABLED", "CookieMaxAgeSeconds": 86400}
    assert prod["Web"]["EnvironmentAliasConfig"] == {"RoutingMode": "AUTO_ROUTE_TO_LATEST"}
    assert prod["NetworkConfig"] == {}

    _raises(lambda: amplifygen3.create_environment(AppName=app, EnvironmentName="Bad Name", EnvironmentRoleArn=ROLE),
            (400, "ValidationException", "Environment name 'Bad Name' is invalid. Names can only include letters (a-z, A-Z), numbers "
             "(0-9), hyphens (-) and underscores (_). Cannot start or end with a hyphen or underscore."))
    with pytest.raises(ClientError) as e:
        amplifygen3.create_environment(AppName=app, EnvironmentName="staging", EnvironmentRoleArn=ROLE)
    assert _err(e) == (402, "ServiceQuotaExceededException", "You've reached the maximum number of environments for this app. "
                       "Delete an unused environment before creating a new one, or upgrade your plan.")
    for env in ("preview", "production"):
        _raises(lambda: amplifygen3.delete_environment(AppName=app, EnvironmentName=env), (400, "ValidationException",
                f"The '{env}' environment cannot be deleted because 'Production' and 'Preview' are reserved environments. "
                "Only custom environments can be deleted."))
    _raises(lambda: amplifygen3.get_environment(AppName=app, EnvironmentName="nope"),
            (404, "ResourceNotFoundException", f"Environment with name 'nope' not found in app '{app}'"))
    amplifygen3.update_environment(AppName=app, EnvironmentName="production", Web={"SkewProtectionConfig": {"Status": "DISABLED"}})
    assert amplifygen3.get_environment(AppName=app, EnvironmentName="production")["Web"]["SkewProtectionConfig"]["Status"] == "DISABLED"

    amplifygen3.put_environment_variables(AppName=app, EnvironmentName="production", EnvironmentVariables=[
        {"Key": "PLAIN", "Value": "v1", "Type": "PLAINTEXT", "Comment": "c", "Scope": "ALL"},
        {"Key": "SECRET", "Value": "s3cr3t", "Type": "SENSITIVE", "Scope": "BACKEND"}])
    assert amplifygen3.list_environment_variables(AppName=app, EnvironmentName="production")["EnvironmentVariables"] == [
        {"Key": "PLAIN", "Value": "v1", "Type": "PLAINTEXT", "Comment": "c", "Scope": "ALL"},
        {"Key": "SECRET", "Type": "SENSITIVE", "Scope": "BACKEND"}]
    amplifygen3.put_environment_variables(AppName=app, EnvironmentName="production",
                                          EnvironmentVariables=[{"Key": "PLAIN", "Value": "v2", "Type": "PLAINTEXT"}])
    assert amplifygen3.list_environment_variables(AppName=app, EnvironmentName="production")["EnvironmentVariables"][0] == \
        {"Key": "PLAIN", "Value": "v2", "Type": "PLAINTEXT", "Scope": "ALL"}
    for var, message in [
        ({"Key": "X1", "Value": "v", "Type": "PLAINTEXT", "Scope": "RUNTIME"},
         "Environment variable scope 'RUNTIME' for key 'X1' is invalid. Valid values are: ALL, BACKEND"),
        ({"Key": "AWS_REGION", "Value": "v", "Type": "PLAINTEXT"}, "Environment variable key 'AWS_REGION' is reserved and cannot be used"),
        ({"Key": "bad key", "Value": "v", "Type": "PLAINTEXT"},
         "1 validation error detected: Value 'bad key' at 'environmentVariables.1.member.key' failed to satisfy constraint: "
         "Member must satisfy regular expression pattern: [a-zA-Z]([a-zA-Z0-9_])*"),
    ]:
        _raises(lambda: raw.put_environment_variables(AppName=app, EnvironmentName="production", EnvironmentVariables=[var]),
                (400, "ValidationException", message))
    _raises(lambda: amplifygen3.delete_environment_variables(AppName=app, EnvironmentName="production", Keys=["NOPE"]),
            (404, "ResourceNotFoundException", "The following environment variables for environment 'production' do not exist: NOPE"))
    amplifygen3.delete_environment_variables(AppName=app, EnvironmentName="production", Keys=["SECRET"])
    assert [v["Key"] for v in amplifygen3.list_environment_variables(AppName=app, EnvironmentName="production")["EnvironmentVariables"]] == ["PLAIN"]
    amplifygen3.delete_app(AppName=app)


def test_quota_extra_fields(amplifygen3):
    app = f"q-{uuid.uuid4().hex[:6]}"
    amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW)
    req = urllib.request.Request(f"{ENDPOINT}/apps/{app}/environments", method="POST",
                                 data=json.dumps({"EnvironmentName": "staging", "EnvironmentRoleArn": ROLE}).encode(),
                                 headers={"Content-Type": "application/json", "Authorization":
                                          "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/amplifygen3/aws4_request, "
                                          "SignedHeaders=host, Signature=x"})
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(req)
    assert e.value.code == 402
    assert json.loads(e.value.read())["quotaCode"] == "L-591DCE19"
    amplifygen3.delete_app(AppName=app)


def test_source_uploads_deployments_and_serving(amplifygen3, raw):
    run = uuid.uuid4().hex[:6]
    app = f"site-{run}"
    amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW)
    up1 = _upload(amplifygen3, {"index.html": "<html><body>v1</body></html>", "about/index.html": "about"})
    got = amplifygen3.get_source_upload(SourceUploadId=up1)
    assert got["SizeInBytes"] == 0 and got["ZipUpload"]["UploadUrl"]
    assert got["UploadExpiresAt"] > got["ZipUpload"]["UrlExpiresAt"]
    assert amplifygen3.list_source_uploads()["SourceUploads"][0]["SourceUploadId"] == up1

    _raises(lambda: amplifygen3.create_deployment(AppName=app, EnvironmentName="production", SourceConfig={
        "ManualUploadSource": {"SourceUploadId": f"nope-{run}", "SourceType": "PREBUILT_ARTIFACT"}}),
        (400, "ValidationException", "The specified sourceUploadId does not exist. Verify the ID is correct or create a new source upload."))
    _raises(lambda: amplifygen3.create_deployment(AppName=app, EnvironmentName="production"), (400, "ValidationException",
            "Neither the request nor the environment provides a source configuration. Provide a sourceConfig in the request."))
    src = {"ManualUploadSource": {"SourceUploadId": up1, "SourceType": "PREBUILT_ARTIFACT"}}
    d1 = amplifygen3.create_deployment(AppName=app, EnvironmentName="production", SourceConfig=src, Description="first")
    assert d1["Status"] == "QUEUED" and len(d1["DeploymentId"]) == 10
    assert d1["DeploymentArn"].endswith(f"/environment/production/deployment/{d1['DeploymentId']}")
    queued = amplifygen3.get_deployment(AppName=app, EnvironmentName="production", DeploymentId=d1["DeploymentId"])
    assert queued["Steps"] == {"Build": {"Status": "NOT_STARTED"}, "Deploy": {"Status": "NOT_STARTED"}}
    done = _wait(amplifygen3, app, "production", d1["DeploymentId"])
    assert done["Status"] == "SUCCEEDED" and done["DomainName"] == f"https://{d1['DeploymentId']}--{app}.amplify.app"
    assert done["Steps"]["Build"]["Status"] == done["Steps"]["Deploy"]["Status"] == "SUCCEEDED"
    policy = json.loads(done["SessionPolicy"])
    assert policy["Statement"][1]["Resource"] == [
        f"arn:aws:amplifygen3:us-east-1:${{aws:PrincipalAccount}}:app/{app}/environment/production/deployment/*"]
    assert done["Description"] == "first"

    up2 = _upload(amplifygen3, {"index.html": "<html><body>v2</body></html>"})
    d2 = amplifygen3.create_deployment(AppName=app, EnvironmentName="production",
                                       SourceConfig={"ManualUploadSource": {"SourceUploadId": up2, "SourceType": "PREBUILT_ARTIFACT"}})
    _wait(amplifygen3, app, "production", d2["DeploymentId"])
    listed = amplifygen3.list_deployments_for_environment(AppName=app, EnvironmentName="production")["Deployments"]
    assert [d["DeploymentId"] for d in listed] == [d2["DeploymentId"], d1["DeploymentId"]]
    assert len(amplifygen3.list_deployments_for_app(AppName=app)["Deployments"]) == 2

    alias = amplifygen3.get_alias(AppName=app, EnvironmentName="production", AliasName="production")
    assert alias["Url"] == f"https://{app}.amplify.app" and alias["Type"] == "ENVIRONMENT"
    assert alias["RoutingConfig"] == [{"DeploymentId": d2["DeploymentId"], "Weight": 100}]
    assert _fetch(f"/_aws/amplify/{app}.amplify.app/") == (200, "text/html", b"<html><body>v2</body></html>")
    assert _fetch("/", host=f"{app}.amplify.app")[2] == b"<html><body>v2</body></html>"
    assert _fetch(f"/_aws/amplify/{d1['DeploymentId']}--{app}.amplify.app/about/")[2] == b"about"

    _raises(lambda: amplifygen3.update_alias_routing(AppName=app, EnvironmentName="production", AliasName="production", RoutingConfig=[
        {"DeploymentId": d1["DeploymentId"], "Weight": 50}, {"DeploymentId": d2["DeploymentId"], "Weight": 50}]),
        (400, "ValidationException", f"1 validation error detected: Value '[RoutingConfigEntry(deploymentId={d1['DeploymentId']}, "
         f"weight=50), RoutingConfigEntry(deploymentId={d2['DeploymentId']}, weight=50)]' at 'routingConfig' failed to satisfy "
         "constraint: Member must have length less than or equal to 1"))
    _raises(lambda: amplifygen3.update_alias_routing(AppName=app, EnvironmentName="production", AliasName="production",
                                                     RoutingConfig=[{"DeploymentId": d1["DeploymentId"], "Weight": 100}],
                                                     GradualRolloutConfig={"PresetConfig": {"Preset": "CANARY_10_PERCENT_5_MINUTES"}}),
            (400, "ValidationException", "Gradual rollout via UpdateAliasRouting is not supported. Rollouts start on deployment. "
             "Pass ALL_AT_ONCE or omit the gradual rollout configuration."))
    amplifygen3.update_alias_routing(AppName=app, EnvironmentName="production", AliasName="production",
                                     RoutingConfig=[{"DeploymentId": d1["DeploymentId"], "Weight": 100}])
    assert _fetch(f"/_aws/amplify/{app}.amplify.app/")[2] == b"<html><body>v1</body></html>"
    _raises(lambda: amplifygen3.cancel_gradual_rollout(AppName=app, EnvironmentName="production", AliasName="production"),
            (400, "ValidationException", "There is no active gradual rollout on this alias to stop."))
    _raises(lambda: amplifygen3.get_alias(AppName=app, EnvironmentName="production", AliasName="nope"),
            (404, "ResourceNotFoundException", f"Alias 'nope' not found in environment 'production' of app '{app}'"))
    amplifygen3.reset_cache(AppName=app, EnvironmentName="production", DeploymentId=d1["DeploymentId"], CacheTags=["t1"])
    amplifygen3.start_cache_revalidation(AppName=app, EnvironmentName="production", DeploymentId=d1["DeploymentId"], CacheTags=["t1"])
    _raises(lambda: raw.get_deployment(AppName=app, EnvironmentName="production", DeploymentId="nope"), (400, "ValidationException",
            "2 validation errors detected: Value 'nope' at 'deploymentId' failed to satisfy constraint: Member must have length greater "
            "than or equal to 10; Value 'nope' at 'deploymentId' failed to satisfy constraint: Member must satisfy regular expression "
            "pattern: [a-z0-9]{10}"))

    amplifygen3.delete_deployment(AppName=app, EnvironmentName="production", DeploymentId=d1["DeploymentId"])
    _raises(lambda: amplifygen3.get_deployment(AppName=app, EnvironmentName="production", DeploymentId=d1["DeploymentId"]),
            (404, "ResourceNotFoundException", f"Deployment with id '{d1['DeploymentId']}' not found in environment 'production' of "
             f"app '{app}'. Verify the deployment ID, environment name, and app name are correct."))
    amplifygen3.delete_source_upload(SourceUploadId=up1)
    _raises(lambda: amplifygen3.delete_source_upload(SourceUploadId=up1), (404, "ResourceNotFoundException", "SourceUpload not found."))
    amplifygen3.delete_app(AppName=app)


def test_backend_branches_and_keys(amplifygen3):
    run = uuid.uuid4().hex[:6]
    app = f"be-{run}"
    amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=[{**PROD[0], "Backend": {"Database": {}}}] + PREVIEW,
                           Backend={"MigrationsDirectory": "migrations"})
    assert amplifygen3.get_app(AppName=app)["Backend"] == {"MigrationsDirectory": "migrations", "Status": "READY",
                                                           "DatabaseUsage": {"MonthlyBackendCapacityUnitHours": 0.0}}
    up = _upload(amplifygen3, {"index.html": "<html>b</html>", "migrations/0001_init.sql": "create table t (id int primary key);"})
    d = amplifygen3.create_deployment(AppName=app, EnvironmentName="preview", PublishableKeyAction="CREATE_NEW",
                                      SourceConfig={"ManualUploadSource": {"SourceUploadId": up, "SourceType": "PREBUILT_ARTIFACT"}})
    done = _wait(amplifygen3, app, "preview", d["DeploymentId"])
    assert (done["Status"], done["StatusReasonCode"]) == ("FAILED", "MIGRATION_FAILED")
    assert done["StatusReason"] == ("1 migration file(s) end in .sql but do not match the required <14-digit-timestamp>_<name>.sql "
                                    "migration convention: 0001_init.sql")
    assert done["Steps"] == {"Build": {"Status": "NOT_STARTED"}, "Migration": {**done["Steps"]["Migration"], "Status": "FAILED"},
                             "Deploy": {"Status": "NOT_STARTED"}}
    keys = [v["Key"] for v in done["EnvironmentVariables"]]
    assert keys[:3] == ["AMPLIFY_BACKEND_BRANCH_ARN", "AMPLIFY_BACKEND_PUBLISHABLE_KEY", "AMPLIFY_BACKEND_URL"]
    assert done["Branch"]["BranchName"] == "source-upload" and done["Backend"] == {"MigrationsDirectory": "migrations"}
    assert len(json.loads(done["SessionPolicy"])["Statement"]) == 4

    branch = amplifygen3.list_branches(AppName=app, EnvironmentName="preview")["Branches"][0]
    got = amplifygen3.get_branch(AppName=app, EnvironmentName="preview", BranchName=branch["BranchName"])
    assert got["Backend"]["DatabaseConnection"]["Username"] == "amplify_admin"
    barn = branch["BranchArn"]
    key = amplifygen3.list_api_keys(BranchArn=barn)["ApiKeys"][0]
    assert key["Status"] == "ACTIVE"
    assert amplifygen3.get_api_key(BranchArn=barn, ApiKeyId=key["ApiKeyId"])["ApiKey"].count(".") == 2
    for _ in range(2):
        assert amplifygen3.revoke_api_key(BranchArn=barn, ApiKeyId=key["ApiKeyId"])["Status"] == "INACTIVE"
    assert len(amplifygen3.list_api_keys(BranchArn=barn, Status="INACTIVE")["ApiKeys"]) == 1
    _raises(lambda: amplifygen3.get_api_key(BranchArn=barn, ApiKeyId="nope"),
            (400, "ValidationException", "The request is not valid. Review the request and try again."))
    _raises(lambda: amplifygen3.get_restore_window(BranchArn=barn), (400, "ValidationException",
            "Only the production branch of the Production environment can be restored. Provide the ARN of that branch."))
    _raises(lambda: amplifygen3.restore_branch(BranchArn=barn, RestoreToTime=time.time()), (400, "ValidationException",
            "The Amplify Basic plan does not support point-in-time restore. Upgrade the plan to use this feature."))
    amplifygen3.delete_branch(AppName=app, EnvironmentName="preview", BranchName=branch["BranchName"])
    missing = (404, "ResourceNotFoundException", "The specified branch does not exist.")
    _raises(lambda: amplifygen3.delete_branch(AppName=app, EnvironmentName="preview", BranchName="nope"), missing)
    _raises(lambda: amplifygen3.list_api_keys(BranchArn=barn), missing)
    _raises(lambda: amplifygen3.resume_backend(AppName=app), (409, "ConflictException", f"The backend for app '{app}' can be resumed "
            "only when its status is PAUSED or PAUSING. Check the backend status with GetApp and try again."))
    amplifygen3.delete_backend_from_app(AppName=app)
    assert "Backend" not in amplifygen3.get_app(AppName=app)
    amplifygen3.delete_backend_from_app(AppName=app)
    _raises(lambda: amplifygen3.resume_backend(AppName=app), (404, "ResourceNotFoundException", f"App '{app}' has no backend."))
    amplifygen3.delete_app(AppName=app)


def test_access_control(amplifygen3):
    app = f"ac-{uuid.uuid4().hex[:6]}"
    amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW)
    _raises(lambda: amplifygen3.get_identity_provider_config(AppName=app), (404, "ResourceNotFoundException",
            f"No identity provider configured for app '{app}'. Call PutIdentityProviderConfig first."))
    _raises(lambda: amplifygen3.put_identity_provider_config(AppName=app, IdentityProviderName="oidc", IdentityProviderConfig={"Oidc": {
        "ClientId": "c", "ClientSecret": "s", "IssuerUrl": "https://issuer.example.com"}}),
        (400, "ValidationException", "The Amplify Basic plan does not support access control. Upgrade the plan to use this feature."))
    _raises(lambda: amplifygen3.rotate_identity_provider_secret(AppName=app, ClientSecret="x"), (400, "ValidationException",
            "Cannot rotate secret for an IDC identity provider. Secret rotation is only supported for OIDC providers."))
    assert amplifygen3.enable_access_control(AppName=app, EnvironmentName="production", Scope="ALL_DEPLOYMENTS",
                                             Rule={"AnyAuthenticatedUser": {}})["Status"] == "ENABLING"
    assert amplifygen3.get_identity_provider_config(AppName=app)["IdentityProviderName"] == f"{app}-Team-IdentityProvider"
    _raises(lambda: amplifygen3.delete_identity_provider_config(AppName=app), (409, "ConflictException",
            f"Cannot delete the identity provider config because an access control enable is in progress for app '{app}'. Wait for "
            "the enable to settle, then retry."))
    _raises(lambda: amplifygen3.enable_access_control(AppName=app, EnvironmentName="preview",
                                                      Rule={"UserClaims": [{"Key": "email", "Value": "x"}]}),
            (400, "ValidationException", "USER_CLAIMS rules are not supported with IDC identity providers. Only ANY_AUTHENTICATED_USER is supported."))
    _raises(lambda: amplifygen3.enable_access_control(AppName=app, EnvironmentName="production"), (409, "ConflictException",
            "Access control is already enabled on environment 'production'. Use UpdateAccessControl to modify or DisableAccessControl to remove."))
    time.sleep(0.3)
    got = amplifygen3.get_access_control(AppName=app, EnvironmentName="production")
    assert (got["ProviderType"], got["Scope"], got["Rule"], got["Status"]) == ("IAM_IDENTITY_CENTER", "ALL_DEPLOYMENTS",
                                                                                {"AnyAuthenticatedUser": {}}, "ENABLED")
    assert len(amplifygen3.list_access_controls(AppName=app)["AccessControls"]) == 1
    assert amplifygen3.update_access_control(AppName=app, EnvironmentName="production", Scope="ALL_DEPLOYMENTS",
                                             Rule={"AnyAuthenticatedUser": {}})["Status"] == "UPDATING"
    _raises(lambda: amplifygen3.disable_access_control(AppName=app, EnvironmentName="production"), (409, "ConflictException",
            "Cannot disable access control while an update is in progress on environment 'production'. Wait for the update to settle first."))
    amplifygen3.delete_app(AppName=app)


def test_domains_integrations_connectors_git(amplifygen3, raw):
    run = uuid.uuid4().hex[:6]
    app = f"dom-{run}"
    amplifygen3.create_app(AppName=app, DefaultEnvironmentsConfiguration=PROD + PREVIEW)
    dom = f"{run}.example.com"
    _raises(lambda: amplifygen3.create_domain_association(AppName=app, DomainName=f"www.{dom}", DnsManagementType="MANUAL",
                                                          Routing={"redirect": {"TargetUrl": f"https://{dom}", "StatusCode": "HTTP_301"}}),
            (400, "ValidationException", f"Redirect target '{dom}' is not a domain of app '{app}'. A domain can only redirect to an "
             "ACTIVE domain or an environment's alias hostname of the same app."))
    _raises(lambda: amplifygen3.get_domain_association(AppName=app, DomainName=dom), (404, "ResourceNotFoundException",
            f"Domain '{dom}' not found in app '{app}'. Verify the domain name and app name are correct."))
    assert amplifygen3.list_domain_associations_for_app(AppName=app)["DomainAssociations"] == []

    types = amplifygen3.list_integration_types()["IntegrationTypes"]
    assert [t["Id"] for t in types] == ["aws:s3:bucket", "aws:dsql:cluster", "aws:bedrock:model", "custom"]
    _raises(lambda: amplifygen3.create_integration_configuration(IntegrationName=f"i-{run}", IntegrationTypeId="nope"),
            (400, "ValidationException", "Integration type 'nope' is not supported. Use a supported integration type, then retry."))
    integ = f"i-{run}"
    iarn = amplifygen3.create_integration_configuration(
        IntegrationName=integ, IntegrationTypeId="aws:s3:bucket", ResourceConfiguration={"S3": {"BucketArn": f"arn:aws:s3:::b-{run}"}},
        EnvironmentVariables=[{"Key": "BUCKET_NAME", "KeyOverride": "MY_BUCKET", "Type": "PLAINTEXT"}])["IntegrationArn"]
    assert amplifygen3.get_integration_configuration(IntegrationName=integ)["EnvironmentVariables"] == [
        {"Key": "BUCKET_NAME", "KeyOverride": "MY_BUCKET", "Value": f"b-{run}", "Type": "PLAINTEXT"},
        {"Key": "BUCKET_REGION", "Value": "us-east-1", "Type": "PLAINTEXT"}]
    _raises(lambda: amplifygen3.update_integration_configuration(IntegrationName=integ, RemoveEnvironmentVariableKeys=["BUCKET_NAME"]),
            (400, "ValidationException", "Environment variable 'BUCKET_NAME' is provided by integration type 'aws:s3:bucket' and cannot be removed."))
    earn = amplifygen3.get_environment(AppName=app, EnvironmentName="production")["EnvironmentArn"]
    cid = amplifygen3.create_integration_connection(IntegrationArn=iarn, EnvironmentArn=earn)["ConnectionId"]
    _raises(lambda: amplifygen3.create_integration_connection(IntegrationArn=iarn, EnvironmentArn=earn), (409, "ConflictException",
            f"A connection already exists between integration '{integ}' and environment 'production' in app '{app}'. Delete the "
            "existing connection before creating a new one, or use the existing connection."))
    _raises(lambda: amplifygen3.delete_integration_configuration(IntegrationName=integ), (409, "ConflictException",
            f"Cannot delete integration configuration '{integ}' while it has connections. Delete its connections first."))
    amplifygen3.delete_integration_connection(ConnectionId=cid)
    _raises(lambda: amplifygen3.get_integration_connection(ConnectionId=cid),
            (404, "ResourceNotFoundException", f"Integration connection '{cid}' not found"))
    amplifygen3.delete_integration_configuration(IntegrationName=integ)
    _raises(lambda: amplifygen3.get_integration_configuration(IntegrationName=integ),
            (404, "ResourceNotFoundException", f"Integration configuration '{integ}' not found"))

    _raises(lambda: amplifygen3.create_network_connector(NetworkConnectorName=f"nc-{run}", SubnetIds=["subnet-0123456789abcdef0"], SecurityGroupIds=["sg-0123456789abcdef0"],
                                                         NetworkConnectorRoleArn=ROLE),
            (400, "ValidationException", "Invalid input for CreateNetworkConnector: The service is unable to assume the provided "
             "NetworkConnectorOperatorRole. Please verify the trust policy on the role."))
    _raises(lambda: amplifygen3.get_network_connector(NetworkConnectorName=f"nc-{run}"),
            (404, "ResourceNotFoundException", f"Network connector 'nc-{run}' not found"))

    assert amplifygen3.list_git_connections()["GitConnections"] == []
    _raises(lambda: amplifygen3.start_authorization_flow(Provider="GITHUB", RedirectUrl="https://example.com/cb"),
            (400, "ValidationException", "redirectUrl is not in the allowed origins list"))
    _raises(lambda: raw.start_authorization_flow(Provider="BITBUCKET", RedirectUrl="https://example.com/cb"), (400, "ValidationException",
            "1 validation error detected: Value 'BITBUCKET' at 'provider' failed to satisfy constraint: Member must satisfy enum value set: [GITHUB, GITLAB]"))
    _raises(lambda: amplifygen3.list_repositories(Provider="GITHUB", Owner="nope"), (409, "GitConnectionDisconnectedException",
            "The connection to your GitHub account is disconnected or the token has been revoked. Reconnect your GitHub account and try again."))
    amplifygen3.delete_git_connection(Provider="GITHUB", Owner="nope")
    assert amplifygen3.accept_fork_pull_request_deployment(AppName=app, EnvironmentName="production", CommitSha="0" * 40,
                                                           PullRequestNumber="1")["Outcome"] == "ACCEPTED"
    amplifygen3.delete_app(AppName=app)
