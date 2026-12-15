import asyncio
import hashlib
import json
import time
import uuid

import pytest
from botocore.exceptions import ClientError

from ministack.services import codedeploy as cd_mod


def _wait(cfn, name, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        stack = cfn.describe_stacks(StackName=name)["Stacks"][0]
        if not stack["StackStatus"].endswith("IN_PROGRESS"):
            return stack
        time.sleep(0.3)
    raise AssertionError(f"{name} still in progress")


def _sam_expanded(code, config="AllAtOnce"):
    """The template the SAM transform makes of a function with AutoPublishAlias and DeploymentPreference
    (AWS capture, eu-north-1), with the version's logical id following the code as SAM's does."""
    version = "ListFunctionVersion" + hashlib.md5(code.encode()).hexdigest()[:10]
    assume = {"Version": "2012-10-17", "Statement": [{"Action": ["sts:AssumeRole"], "Effect": "Allow",
                                                      "Principal": {"Service": ["lambda.amazonaws.com"]}}]}
    return json.dumps({"Resources": {
        "ListFunction": {"Type": "AWS::Lambda::Function", "Properties": {
            "Code": {"ZipFile": code}, "Handler": "index.handler", "Runtime": "python3.12",
            "Role": {"Fn::GetAtt": ["ListFunctionRole", "Arn"]}}},
        version: {"Type": "AWS::Lambda::Version", "DeletionPolicy": "Retain",
                  "Properties": {"FunctionName": {"Ref": "ListFunction"}}},
        "ListFunctionAliaslatest": {"Type": "AWS::Lambda::Alias", "UpdatePolicy": {"CodeDeployLambdaAliasUpdate": {
            "ApplicationName": {"Ref": "ServerlessDeploymentApplication"},
            "DeploymentGroupName": {"Ref": "ListFunctionDeploymentGroup"}}},
            "Properties": {"Name": "latest", "FunctionName": {"Ref": "ListFunction"},
                           "FunctionVersion": {"Fn::GetAtt": [version, "Version"]}}},
        "ListFunctionRole": {"Type": "AWS::IAM::Role", "Properties": {"AssumeRolePolicyDocument": assume}},
        "ServerlessDeploymentApplication": {"Type": "AWS::CodeDeploy::Application",
                                            "Properties": {"ComputePlatform": "Lambda"}},
        "CodeDeployServiceRole": {"Type": "AWS::IAM::Role", "Properties": {"AssumeRolePolicyDocument": assume}},
        "ListFunctionDeploymentGroup": {"Type": "AWS::CodeDeploy::DeploymentGroup", "Properties": {
            "ApplicationName": {"Ref": "ServerlessDeploymentApplication"},
            "AutoRollbackConfiguration": {"Enabled": True, "Events": [
                "DEPLOYMENT_FAILURE", "DEPLOYMENT_STOP_ON_ALARM", "DEPLOYMENT_STOP_ON_REQUEST"]},
            "DeploymentConfigName": {"Fn::Sub": ["CodeDeployDefault.Lambda${ConfigName}", {"ConfigName": config}]},
            "DeploymentStyle": {"DeploymentType": "BLUE_GREEN", "DeploymentOption": "WITH_TRAFFIC_CONTROL"},
            "ServiceRoleArn": {"Fn::GetAtt": ["CodeDeployServiceRole", "Arn"]}}}},
        "Outputs": {"App": {"Value": {"Ref": "ServerlessDeploymentApplication"}},
                    "Group": {"Value": {"Ref": "ListFunctionDeploymentGroup"}},
                    "Fn": {"Value": {"Ref": "ListFunction"}}}})


def test_codedeploy_sam_all_at_once_moves_the_alias_through_a_deployment(cfn, codedeploy, lam):
    """A DeploymentPreference stack creates the application and group without a deployment; an update that
    publishes a new version moves the alias through a recorded AllAtOnce deployment (#2404, AWS capture)."""
    name = f"cdsam-{uuid.uuid4().hex[:8]}"
    cfn.create_stack(StackName=name, TemplateBody=_sam_expanded("def handler(e, c):\n    return 'v1'\n"))
    stack = _wait(cfn, name)
    assert stack["StackStatus"] == "CREATE_COMPLETE", stack.get("StackStatusReason")
    out = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}
    try:
        assert out["App"].startswith(f"{name}-ServerlessDeploymentApplication-")
        app = codedeploy.get_application(applicationName=out["App"])["application"]
        assert (app["applicationName"], app["computePlatform"], app["linkedToGitHub"]) == (out["App"], "Lambda", False)
        assert codedeploy.list_deployment_groups(applicationName=out["App"])["deploymentGroups"] == [out["Group"]]
        group = codedeploy.get_deployment_group(applicationName=out["App"], deploymentGroupName=out["Group"])[
            "deploymentGroupInfo"]
        assert group["deploymentConfigName"] == "CodeDeployDefault.LambdaAllAtOnce"
        assert group["deploymentStyle"] == {"deploymentType": "BLUE_GREEN", "deploymentOption": "WITH_TRAFFIC_CONTROL"}
        assert group["autoRollbackConfiguration"]["enabled"] is True
        assert (group["outdatedInstancesStrategy"], group["computePlatform"], group["terminationHookEnabled"]) == (
            "UPDATE", "Lambda", False)
        assert group["ec2TagFilters"] == group["autoScalingGroups"] == group["triggerConfigurations"] == []
        assert codedeploy.list_deployments(applicationName=out["App"], deploymentGroupName=out["Group"])[
            "deployments"] == []
        assert lam.get_alias(FunctionName=out["Fn"], Name="latest")["FunctionVersion"] == "1"

        cfn.update_stack(StackName=name, TemplateBody=_sam_expanded("def handler(e, c):\n    return 'v2'\n"))
        stack = _wait(cfn, name)
        assert stack["StackStatus"] == "UPDATE_COMPLETE", stack.get("StackStatusReason")
        alias = lam.get_alias(FunctionName=out["Fn"], Name="latest")
        assert alias["FunctionVersion"] == "2" and "RoutingConfig" not in alias
        assert lam.invoke(FunctionName=out["Fn"], Qualifier="latest")["Payload"].read() == b'"v2"'
        (deployment_id,) = codedeploy.list_deployments(applicationName=out["App"],
                                                       deploymentGroupName=out["Group"])["deployments"]
        assert deployment_id.startswith("d-") and len(deployment_id) == 11
        info = codedeploy.get_deployment(deploymentId=deployment_id)["deploymentInfo"]
        assert (info["status"], info["deploymentConfigName"], info["creator"], info["computePlatform"]) == (
            "Succeeded", "CodeDeployDefault.LambdaAllAtOnce", "user", "Lambda")
        assert info["revision"]["revisionType"] == "String" and len(info["revision"]["string"]["sha256"]) == 64
        assert info["deploymentOverview"] == {"Pending": 0, "InProgress": 0, "Succeeded": 1, "Failed": 0,
                                              "Skipped": 0, "Ready": 0}
        assert info["description"].startswith(f"CloudFormation Deployment - {stack['StackId']} - ")
        assert (info["fileExistsBehavior"], info["deploymentStatusMessages"]) == ("DISALLOW", [])
        group = codedeploy.get_deployment_group(applicationName=out["App"], deploymentGroupName=out["Group"])[
            "deploymentGroupInfo"]
        assert group["targetRevision"] == info["revision"]
        assert group["lastSuccessfulDeployment"] == group["lastAttemptedDeployment"] == {
            "deploymentId": deployment_id, "status": "Succeeded", "endTime": info["completeTime"],
            "createTime": info["createTime"]}
        assert list(group).index("targetRevision") == list(group).index("serviceRoleArn") + 1
        with pytest.raises(ClientError) as exc:
            codedeploy.list_deployments(applicationName=out["App"])
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "DeploymentGroupNameRequiredException", "Deployment Group name is missing")
        started = [e for e in cfn.describe_stack_events(StackName=name)["StackEvents"]
                   if e.get("ResourceStatusReason") == f"CodeDeploy deployment started: {deployment_id}"]
        assert [(e["LogicalResourceId"], e["ResourceStatus"]) for e in started] == [
            ("ListFunctionAliaslatest", "UPDATE_IN_PROGRESS")] * 2
    finally:
        cfn.delete_stack(StackName=name)
    with pytest.raises(ClientError) as exc:
        codedeploy.get_application(applicationName=out["App"])
    assert exc.value.response["Error"]["Code"] == "ApplicationDoesNotExistException"


def test_codedeploy_resources_by_hand_names_replacement_and_failures(cfn, codedeploy):
    """Named and generated names, Ref is the name, a rename replaces the application and with it the groups
    that name it, and the refusals AWS answered (capture)."""
    name = f"cdhand-{uuid.uuid4().hex[:8]}"
    app_name = f"named-{name}"

    def template(app):
        return json.dumps({"Resources": {
            "AppAuto": {"Type": "AWS::CodeDeploy::Application"},
            "AppNamed": {"Type": "AWS::CodeDeploy::Application",
                         "Properties": {"ApplicationName": app, "ComputePlatform": "Lambda"}},
            "Group": {"Type": "AWS::CodeDeploy::DeploymentGroup", "Properties": {
                "ApplicationName": {"Ref": "AppNamed"}, "ServiceRoleArn": "arn:aws:iam::000000000000:role/r",
                "DeploymentConfigName": "CodeDeployDefault.LambdaCanary10Percent5Minutes",
                "DeploymentStyle": {"DeploymentType": "BLUE_GREEN", "DeploymentOption": "WITH_TRAFFIC_CONTROL"},
                "AutoRollbackConfiguration": {"Enabled": True, "Events": ["DEPLOYMENT_FAILURE"]}}},
            "GroupNamed": {"Type": "AWS::CodeDeploy::DeploymentGroup", "Properties": {
                "ApplicationName": {"Ref": "AppNamed"}, "DeploymentGroupName": f"g-{name}",
                "ServiceRoleArn": "arn:aws:iam::000000000000:role/r",
                "DeploymentStyle": {"DeploymentType": "BLUE_GREEN", "DeploymentOption": "WITH_TRAFFIC_CONTROL"}}},
            "ServerGroup": {"Type": "AWS::CodeDeploy::DeploymentGroup", "Properties": {
                "ApplicationName": {"Ref": "AppAuto"}, "DeploymentGroupName": "bare",
                "ServiceRoleArn": "arn:aws:iam::000000000000:role/r"}}},
            "Outputs": {k: {"Value": {"Ref": k}} for k in ("AppAuto", "AppNamed", "Group", "GroupNamed")}})

    def outputs():
        return {o["OutputKey"]: o["OutputValue"] for o in cfn.describe_stacks(StackName=name)["Stacks"][0]["Outputs"]}

    cfn.create_stack(StackName=name, TemplateBody=template(app_name))
    assert _wait(cfn, name)["StackStatus"] == "CREATE_COMPLETE"
    try:
        out = outputs()
        assert out["AppNamed"] == app_name and out["GroupNamed"] == f"g-{name}"
        assert out["AppAuto"].startswith(f"{name}-AppAuto-")
        assert codedeploy.get_application(applicationName=out["AppAuto"])["application"]["computePlatform"] == "Server"
        group = codedeploy.get_deployment_group(applicationName=app_name, deploymentGroupName=out["Group"])[
            "deploymentGroupInfo"]
        assert group["autoRollbackConfiguration"] == {"enabled": True, "events": ["DEPLOYMENT_FAILURE"]}
        server = codedeploy.get_deployment_group(applicationName=out["AppAuto"], deploymentGroupName="bare")[
            "deploymentGroupInfo"]
        assert (server["deploymentConfigName"], server["deploymentStyle"]) == (
            "CodeDeployDefault.OneAtATime", {"deploymentType": "IN_PLACE", "deploymentOption": "WITHOUT_TRAFFIC_CONTROL"})
        assert "autoRollbackConfiguration" not in server

        cfn.update_stack(StackName=name, TemplateBody=template(f"renamed-{name}"))
        assert _wait(cfn, name)["StackStatus"] == "UPDATE_COMPLETE"
        after = outputs()
        assert after["AppNamed"] == f"renamed-{name}" and after["Group"] != out["Group"]
        assert after["GroupNamed"] == f"g-{name}"
        assert sorted(codedeploy.list_deployment_groups(applicationName=f"renamed-{name}")["deploymentGroups"]) == \
            sorted([after["Group"], f"g-{name}"])
        with pytest.raises(ClientError) as exc:
            codedeploy.get_application(applicationName=app_name)
        assert exc.value.response["Error"]["Message"] == f"No application found for name: {app_name}"
    finally:
        cfn.delete_stack(StackName=name)

    for resources, reason in (
            ({"A": {"Type": "AWS::CodeDeploy::Application", "Properties": {"ComputePlatform": "Nope"}}},
             "ComputePlatform 'Nope' is not valid. Valid values are [Server, Lambda, ECS, Kubernetes]"),
            ({"G": {"Type": "AWS::CodeDeploy::DeploymentGroup", "Properties": {
                "ApplicationName": f"nope-{name}", "ServiceRoleArn": "arn:aws:iam::000000000000:role/r"}}},
             f"No application found for name: nope-{name}"),
            ({"A": {"Type": "AWS::CodeDeploy::Application", "Properties": {"ComputePlatform": "Lambda"}},
              "G": {"Type": "AWS::CodeDeploy::DeploymentGroup", "Properties": {
                  "ApplicationName": {"Ref": "A"}, "ServiceRoleArn": "arn:aws:iam::000000000000:role/r"}}},
             "For LAMBDA deployment, the deployment type must be BLUE_GREEN, and deployment option must be "
             "WITH_TRAFFIC_CONTROL.")):
        bad = f"cdbad-{uuid.uuid4().hex[:8]}"
        cfn.create_stack(StackName=bad, TemplateBody=json.dumps({"Resources": resources}))
        try:
            _wait(cfn, bad)
            logical_id = list(resources)[-1]
            failed = [e.get("ResourceStatusReason", "") for e in cfn.describe_stack_events(StackName=bad)["StackEvents"]
                      if e["LogicalResourceId"] == logical_id and e["ResourceStatus"] == "CREATE_FAILED"]
            assert failed and reason in failed[0], failed
        finally:
            cfn.delete_stack(StackName=bad)


def test_codedeploy_api_refusals(codedeploy):
    """The refusals AWS answered (capture, eu-north-1)."""
    from conftest import make_client
    raw = make_client("codedeploy", {"parameter_validation": False})

    def refusal(call):
        with pytest.raises(ClientError) as exc:
            call()
        return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

    assert refusal(lambda: codedeploy.get_application(applicationName="cd-none-app")) == (
        "ApplicationDoesNotExistException", "No application found for name: cd-none-app")
    assert refusal(lambda: raw.get_application(applicationName="")) == (
        "ApplicationNameRequiredException", "Application name is missing")
    assert refusal(lambda: codedeploy.list_deployment_groups(applicationName="cd-none-app"))[0] == \
        "ApplicationDoesNotExistException"
    assert refusal(lambda: codedeploy.get_deployment(deploymentId="d-ABCDEFGHI")) == (
        "DeploymentDoesNotExistException", "The deployment d-ABCDEFGHI could not be found")
    assert refusal(lambda: codedeploy.get_deployment(deploymentId="nope")) == (
        "InvalidDeploymentIdException", "Specified DeploymentId is not in the valid format: nope")
    assert refusal(lambda: codedeploy.list_deployments(deploymentGroupName="g")) == (
        "ApplicationNameRequiredException", "Application name is missing")
    assert refusal(lambda: codedeploy.list_deployments(applicationName="cd-none-app"))[0] == \
        "ApplicationDoesNotExistException"


@pytest.mark.parametrize("config,expected", [
    ("CodeDeployDefault.LambdaAllAtOnce", []),
    ("CodeDeployDefault.LambdaCanary10Percent5Minutes", [(0.1, 300)]),
    ("CodeDeployDefault.LambdaCanary10Percent30Minutes", [(0.1, 1800)]),
    ("CodeDeployDefault.LambdaLinear10PercentEvery1Minute", [(p / 10, 60) for p in range(1, 10)]),
    ("CodeDeployDefault.LambdaLinear10PercentEvery10Minutes", [(p / 10, 600) for p in range(1, 10)]),
])
def test_codedeploy_lambda_configurations_shift_in_their_steps(config, expected):
    assert cd_mod._traffic_steps(config) == expected


def test_codedeploy_canary_holds_ten_percent_then_moves_the_alias():
    """Canary10Percent5Minutes: the alias keeps the old version with 10% on the new one for 5 minutes, then
    moves (AWS capture); the deployment is InProgress until then."""
    cd_mod.reset()
    cd_mod.create_application("canary-app", "Lambda")
    cd_mod.put_deployment_group("canary-app", "canary-group", {
        "DeploymentConfigName": "CodeDeployDefault.LambdaCanary10Percent5Minutes", "ServiceRoleArn": "r",
        "DeploymentStyle": {"DeploymentType": "BLUE_GREEN", "DeploymentOption": "WITH_TRAFFIC_CONTROL"}})
    updates, waits, seen = [], [], {}

    async def sleep(seconds):
        waits.append(seconds)
        seen["status"] = cd_mod._deployments[seen["id"]]["status"]

    deployment = asyncio.run(cd_mod.shift_alias(
        {"ApplicationName": "canary-app", "DeploymentGroupName": "canary-group"}, "fn", "live", "2", "3",
        "arn:aws:cloudformation:us-east-1:000000000000:stack/s/x", on_started=lambda d: seen.update(id=d),
        update_alias=updates.append, sleep=sleep))
    assert updates == [
        {"FunctionVersion": "2", "RoutingConfig": {"AdditionalVersionWeights": {"3": 0.1}}},
        {"FunctionVersion": "3", "RoutingConfig": {"AdditionalVersionWeights": {}}}]
    assert waits == [300] and seen["status"] == "InProgress"
    assert deployment["status"] == "Succeeded"
    group = cd_mod._groups["canary-app"]["canary-group"]
    assert group["lastSuccessfulDeployment"]["deploymentId"] == deployment["deploymentId"]
    cd_mod.reset()
