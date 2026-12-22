import json
import uuid

import pytest
from botocore.exceptions import ClientError

D = "ecs:service:DesiredCount"
BASE = {"ServiceNamespace": "ecs", "ScalableDimension": D}
TT = {"TargetValue": 50.0, "PredefinedMetricSpecification": {"PredefinedMetricType": "ECSServiceAverageCPUUtilization"}}
STEP = {"AdjustmentType": "ChangeInCapacity", "StepAdjustments": [{"MetricIntervalLowerBound": 0.0, "ScalingAdjustment": 1}]}


@pytest.fixture
def cluster(ecs):
    name = f"aas-{uuid.uuid4().hex[:8]}"
    ecs.create_cluster(clusterName=name)
    td = ecs.register_task_definition(family=name, containerDefinitions=[
        {"name": "c", "image": "busybox", "memory": 64, "essential": True}])["taskDefinition"]["taskDefinitionArn"]
    for n in ("sa", "sb"):
        ecs.create_service(cluster=name, serviceName=n, taskDefinition=td, desiredCount=0, launchType="EC2")
    yield name
    for n in ("sa", "sb"):
        ecs.delete_service(cluster=name, service=n, force=True)
    ecs.delete_cluster(cluster=name)


def _error(call):
    with pytest.raises(ClientError) as e:
        call()
    err = e.value.response["Error"]
    return e.value.response["ResponseMetadata"]["HTTPStatusCode"], err["Code"], err["Message"]


def test_register_validation(appautoscaling, cluster):
    rid = f"service/{cluster}/sa"
    reg = appautoscaling.register_scalable_target
    assert _error(lambda: reg(ResourceId=f"service/{cluster}/nope", MinCapacity=1, MaxCapacity=2, **BASE)) == (
        400, "ValidationException", f"ECS service doesn't exist: service/{cluster}/nope")
    assert _error(lambda: reg(ResourceId="sa", MinCapacity=1, MaxCapacity=2, **BASE)) == (
        400, "ValidationException", "Unsupported service namespace, resource type or scalable dimension")
    assert _error(lambda: reg(ServiceNamespace="nope", ResourceId=rid, ScalableDimension=D, MinCapacity=1, MaxCapacity=2))[2] == (
        "1 validation error detected: Value 'nope' at 'serviceNamespace' failed to satisfy constraint: Member must "
        "satisfy enum value set: [comprehend, rds, sagemaker, appstream, elasticmapreduce, dynamodb, lambda, ecs, "
        "cassandra, ec2, neptune, kafka, custom-resource, elasticache]")
    assert _error(lambda: reg(ServiceNamespace="ecs", ResourceId=rid, ScalableDimension="dynamodb:table:ReadCapacityUnits",
                              MinCapacity=1, MaxCapacity=2)) == (400, "AccessDeniedException", "Account is not authorized")
    assert _error(lambda: reg(ResourceId=f"service/{cluster}/nope", **BASE))[2] == "Minimum capacity must be specified"
    assert _error(lambda: reg(ResourceId=rid, **BASE))[2] == "Minimum capacity must be specified"
    assert _error(lambda: reg(ResourceId=rid, MinCapacity=1, **BASE))[2] == "Maximum capacity must be specified"
    assert _error(lambda: reg(ResourceId=rid, MinCapacity=5, MaxCapacity=2, **BASE))[2] == (
        "Maximum capacity cannot be less than minimum capacity")
    assert _error(lambda: reg(ResourceId=rid, MinCapacity=-1, MaxCapacity=2, **BASE))[2] == (
        "Minimum capacity cannot be less than 0")


def test_register_describe_deregister(appautoscaling, cluster):
    rid = f"service/{cluster}/sa"
    arn = appautoscaling.register_scalable_target(ResourceId=rid, MinCapacity=1, MaxCapacity=3, Tags={"team": "x"}, **BASE)["ScalableTargetARN"]
    assert arn.startswith("arn:aws:application-autoscaling:us-east-1:") and ":scalable-target/0ec5" in arn
    again = appautoscaling.register_scalable_target(ResourceId=rid, MaxCapacity=4, **BASE)
    assert again["ScalableTargetARN"] == arn
    assert _error(lambda: appautoscaling.register_scalable_target(ResourceId=rid, Tags={"o": "y"}, **BASE)) == (
        400, "ValidationException", "The scalable target that you tried to tag already exists. To update tags on an "
                                    "existing scalable target, use the TagResource API.")
    assert _error(lambda: appautoscaling.register_scalable_target(ResourceId=rid, RoleARN="arn:aws:iam::123456789012:role/nope", **BASE)) == (
        400, "AccessDeniedException", "Cross-account pass role is not allowed.")
    appautoscaling.register_scalable_target(ResourceId=rid, SuspendedState={"DynamicScalingInSuspended": True}, **BASE)

    [t] = appautoscaling.describe_scalable_targets(ServiceNamespace="ecs", ResourceIds=[rid])["ScalableTargets"]
    assert (t["MinCapacity"], t["MaxCapacity"]) == (1, 4)
    assert t["RoleARN"].endswith(":role/aws-service-role/ecs.application-autoscaling.amazonaws.com/"
                                 "AWSServiceRoleForApplicationAutoScaling_ECSService")
    assert t["SuspendedState"] == {"DynamicScalingInSuspended": True, "DynamicScalingOutSuspended": False,
                                   "ScheduledScalingSuspended": False}
    assert t["ScalableTargetARN"] == arn
    assert appautoscaling.describe_scalable_targets(ServiceNamespace="ecs", ResourceIds=[f"service/{cluster}/nope"])["ScalableTargets"] == []
    assert appautoscaling.describe_scalable_targets(ServiceNamespace="ecs", MaxResults=0)["ScalableTargets"] == []
    assert _error(lambda: appautoscaling.describe_scalable_targets(ServiceNamespace="ecs", NextToken="garbage")) == (
        400, "InvalidNextTokenException", "The NextToken value is not valid")

    appautoscaling.deregister_scalable_target(ResourceId=rid, **BASE)
    assert _error(lambda: appautoscaling.deregister_scalable_target(ResourceId=rid, **BASE)) == (
        400, "ObjectNotFoundException",
        f"No scalable target found for service namespace: ecs, resource ID: {rid}, scalable dimension: {D}")


def test_register_moves_desired_count_into_range(appautoscaling, ecs, cluster):
    ecs.update_service(cluster=cluster, service="sa", desiredCount=3)
    steps = (("sb", 1, 2, 1), ("sb", 0, 2, 1), ("sb", 0, 0, 0), ("sb", 2, 3, 2), ("sb", 1, 1, 1), ("sa", 1, 2, 2))
    try:
        for name, lo, hi, want in steps:
            appautoscaling.register_scalable_target(
                ResourceId=f"service/{cluster}/{name}", MinCapacity=lo, MaxCapacity=hi, **BASE)
            [svc] = ecs.describe_services(cluster=cluster, services=[name])["services"]
            assert svc["desiredCount"] == want, (name, lo, hi)
            assert len(ecs.list_tasks(cluster=cluster, serviceName=name)["taskArns"]) == want, (name, lo, hi)
    finally:
        for name in ("sa", "sb"):
            appautoscaling.deregister_scalable_target(ResourceId=f"service/{cluster}/{name}", **BASE)


def test_scaling_policies(appautoscaling, cluster):
    rid = f"service/{cluster}/sa"
    put = appautoscaling.put_scaling_policy
    assert _error(lambda: put(PolicyName="p", ResourceId=f"service/{cluster}/nope", PolicyType="TargetTrackingScaling",
                              TargetTrackingScalingPolicyConfiguration=TT, **BASE)) == (
        400, "ObjectNotFoundException", f"No scalable target registered for service namespace: ecs, resource ID: "
                                        f"service/{cluster}/nope, scalable dimension: {D}")
    appautoscaling.register_scalable_target(ResourceId=rid, MinCapacity=1, MaxCapacity=3, **BASE)
    assert _error(lambda: put(PolicyName="p", ResourceId=rid, TargetTrackingScalingPolicyConfiguration=TT, **BASE))[2] == (
        "Scaling policy type must be specified")
    assert _error(lambda: put(PolicyName="p", ResourceId=rid, PolicyType="TargetTrackingScaling", **BASE))[2] == (
        "TargetTrackingScaling policy configuration must be specified")
    assert _error(lambda: put(PolicyName="p", ResourceId=rid, PolicyType="StepScaling", **BASE))[2] == (
        "StepScaling policy configuration must be specified")
    assert _error(lambda: put(PolicyName="p", ResourceId=rid, PolicyType="Nope", TargetTrackingScalingPolicyConfiguration=TT, **BASE))[2] == (
        "1 validation error detected: Value 'Nope' at 'policyType' failed to satisfy constraint: Member must satisfy "
        "enum value set: [PredictiveScaling, RightSizing, StepScaling, TargetTrackingScaling]")
    assert _error(lambda: put(PolicyName="p", ResourceId=rid, PolicyType="TargetTrackingScaling", **BASE,
                              TargetTrackingScalingPolicyConfiguration={"TargetValue": 50.0, "PredefinedMetricSpecification": {
                                  "PredefinedMetricType": "DynamoDBReadCapacityUtilization"}}))[2] == (
        "Scalable dimension ecs:service:DesiredCount only supports the following predefined metric types: "
        "ECSServiceAverageMemoryUtilizationHighResolution, ECSServiceAverageMemoryUtilization, "
        "ECSServiceAverageCPUUtilizationHighResolution, ALBRequestCountPerTarget, ECSServiceAverageCPUUtilization")
    assert _error(lambda: put(PolicyName="p", ResourceId=rid, PolicyType="TargetTrackingScaling", TargetTrackingScalingPolicyConfiguration=TT,
                              StepScalingPolicyConfiguration=STEP, **BASE))[2] == (
        "You must only provide a single scaling policy configuration, which must match the scaling policy type specified.")

    cpu = put(PolicyName="cpu", ResourceId=rid, PolicyType="TargetTrackingScaling", TargetTrackingScalingPolicyConfiguration=TT, **BASE)
    assert cpu["PolicyARN"].endswith(f":resource/ecs/{rid}:policyName/cpu")
    assert [a["AlarmName"].rsplit("-", 5)[0] for a in cpu["Alarms"]] == [
        f"TargetTracking-{rid}-AlarmHigh", f"TargetTracking-{rid}-AlarmLow"]
    updated = put(PolicyName="cpu", ResourceId=rid, PolicyType="TargetTrackingScaling",
                  TargetTrackingScalingPolicyConfiguration={**TT, "DisableScaleIn": True}, **BASE)
    assert updated["PolicyARN"] == cpu["PolicyARN"] and len(updated["Alarms"]) == 1
    assert put(PolicyName="step", ResourceId=rid, PolicyType="StepScaling", StepScalingPolicyConfiguration=STEP, **BASE)["Alarms"] == []
    assert _error(lambda: put(PolicyName="cpu", ResourceId=rid, PolicyType="StepScaling", StepScalingPolicyConfiguration=STEP, **BASE))[2] == (
        "You cannot change a TargetTrackingScaling policy to a non TargetTrackingScaling policy, or vice versa.")
    assert _error(lambda: put(PolicyName="cpu2", ResourceId=rid, PolicyType="TargetTrackingScaling",
                              TargetTrackingScalingPolicyConfiguration=TT, **BASE))[2] == (
        "Only one TargetTrackingScaling policy for a given metric specification is allowed.")

    assert [p["PolicyName"] for p in appautoscaling.describe_scaling_policies(ServiceNamespace="ecs", ResourceId=rid)["ScalingPolicies"]] == ["step", "cpu"]
    assert _error(lambda: appautoscaling.delete_scaling_policy(PolicyName="nope", ResourceId=rid, **BASE)) == (
        400, "ObjectNotFoundException", f"No scaling policy found for service namespace: ecs, resource ID: {rid}, "
                                        f"scalable dimension: {D}, policy name: nope")
    names = {p["PolicyName"] for p in appautoscaling.describe_scaling_policies(ServiceNamespace="ecs", ResourceId=rid)["ScalingPolicies"]}
    assert names == {"cpu", "step"}
    [p] = appautoscaling.describe_scaling_policies(ServiceNamespace="ecs", PolicyNames=["cpu", "nope"])["ScalingPolicies"]
    assert p["TargetTrackingScalingPolicyConfiguration"] == {**TT, "DisableScaleIn": True}

    appautoscaling.delete_scaling_policy(PolicyName="step", ResourceId=rid, **BASE)
    appautoscaling.deregister_scalable_target(ResourceId=rid, **BASE)
    assert appautoscaling.describe_scaling_policies(ServiceNamespace="ecs", ResourceId=rid)["ScalingPolicies"] == []


def test_cfn_scalable_target_and_policy(appautoscaling, cfn, cluster):
    rid = f"service/{cluster}/sb"
    name = f"aas-{uuid.uuid4().hex[:8]}"

    def tpl(maxc, target):
        return json.dumps({"Resources": {
            "Target": {"Type": "AWS::ApplicationAutoScaling::ScalableTarget", "Properties": {
                "ServiceNamespace": "ecs", "ScalableDimension": D, "ResourceId": rid, "MinCapacity": 0, "MaxCapacity": maxc}},
            "Policy": {"Type": "AWS::ApplicationAutoScaling::ScalingPolicy", "Properties": {
                "PolicyName": "cfn-cpu", "PolicyType": "TargetTrackingScaling", "ScalingTargetId": {"Ref": "Target"},
                "TargetTrackingScalingPolicyConfiguration": {**TT, "TargetValue": target}}}},
            "Outputs": {"TargetRef": {"Value": {"Ref": "Target"}}, "PolicyRef": {"Value": {"Ref": "Policy"}},
                        "PolicyArn": {"Value": {"Fn::GetAtt": ["Policy", "Arn"]}}}})

    from test_cfn import _delete_cfn_test_stack, _output, _wait_stack
    try:
        cfn.create_stack(StackName=name, TemplateBody=tpl(3, 50.0))
        stack = _wait_stack(cfn, name)
        assert stack["StackStatus"] == "CREATE_COMPLETE", stack.get("StackStatusReason")
        assert _output(stack, "TargetRef") == f"{rid}|{D}|ecs"
        arn = _output(stack, "PolicyRef")
        assert arn.endswith(f":resource/ecs/{rid}:policyName/cfn-cpu") and _output(stack, "PolicyArn") == arn

        cfn.update_stack(StackName=name, TemplateBody=tpl(5, 70.0))
        stack = _wait_stack(cfn, name)
        assert stack["StackStatus"] == "UPDATE_COMPLETE", stack.get("StackStatusReason")
        assert _output(stack, "PolicyRef") == arn
        [t] = appautoscaling.describe_scalable_targets(ServiceNamespace="ecs", ResourceIds=[rid])["ScalableTargets"]
        assert t["MaxCapacity"] == 5
        [p] = appautoscaling.describe_scaling_policies(ServiceNamespace="ecs", ResourceId=rid)["ScalingPolicies"]
        assert p["TargetTrackingScalingPolicyConfiguration"]["TargetValue"] == 70.0
    finally:
        _delete_cfn_test_stack(cfn, name)
    assert appautoscaling.describe_scalable_targets(ServiceNamespace="ecs", ResourceIds=[rid])["ScalableTargets"] == []


def test_cfn_failures(appautoscaling, cfn, cluster):
    from test_cfn import _delete_cfn_test_stack, _wait_stack
    taken = f"service/{cluster}/sb"
    appautoscaling.register_scalable_target(ResourceId=taken, MinCapacity=0, MaxCapacity=2, **BASE)
    cases = {
        "T": ({"Type": "AWS::ApplicationAutoScaling::ScalableTarget", "Properties": {
            **BASE, "ResourceId": f"service/{cluster}/nope", "MinCapacity": 0, "MaxCapacity": 1}},
              f'Resource handler returned message: "ECS service doesn\'t exist: service/{cluster}/nope '
              "(Service: ApplicationAutoScaling, Status Code: 400, ", "HandlerErrorCode: InvalidRequest)"),
        "P": ({"Type": "AWS::ApplicationAutoScaling::ScalingPolicy", "Properties": {
            "PolicyName": "x", "PolicyType": "TargetTrackingScaling", "ScalingTargetId": f"service/{cluster}/nope|{D}|ecs",
            "TargetTrackingScalingPolicyConfiguration": TT}},
              f'Resource handler returned message: "No scalable target registered for service namespace: ecs, '
              f"resource ID: service/{cluster}/nope, scalable dimension: {D} (Service: ApplicationAutoScaling, Status Code: 400, ",
              "HandlerErrorCode: NotFound)"),
        "E": ({"Type": "AWS::ApplicationAutoScaling::ScalableTarget", "Properties": {
            **BASE, "ResourceId": taken, "MinCapacity": 3, "MaxCapacity": 1}},
              "Resource handler returned message: \"Resource of type 'AWS::ApplicationAutoScaling::ScalableTarget' "
              f"with identifier '{taken}|{D}|ecs' already exists.\" (RequestToken: ", "HandlerErrorCode: AlreadyExists)"),
    }
    try:
        for logical, (resource, start, end) in cases.items():
            name = f"aasbad-{uuid.uuid4().hex[:8]}"
            try:
                cfn.create_stack(StackName=name, OnFailure="DO_NOTHING", TemplateBody=json.dumps({"Resources": {logical: resource}}))
                assert _wait_stack(cfn, name)["StackStatus"] == "CREATE_FAILED"
                reason = next(e["ResourceStatusReason"] for e in cfn.describe_stack_events(StackName=name)["StackEvents"]
                              if e["LogicalResourceId"] == logical and e["ResourceStatus"] == "CREATE_FAILED")
                assert reason.startswith(start) and reason.endswith(end), reason
            finally:
                _delete_cfn_test_stack(cfn, name)
    finally:
        appautoscaling.deregister_scalable_target(ResourceId=taken, **BASE)


def test_list_tags_for_resource(appautoscaling, cluster):
    rid = f"service/{cluster}/sa"
    arn = appautoscaling.register_scalable_target(ResourceId=rid, MinCapacity=1, MaxCapacity=3,
                                                  Tags={"team": "platform"}, **BASE)["ScalableTargetARN"]
    try:
        assert appautoscaling.list_tags_for_resource(ResourceARN=arn)["Tags"] == {"team": "platform"}
        missing = arn.rsplit("/", 1)[0] + "/0ec5" + "0" * 32
        assert _error(lambda: appautoscaling.list_tags_for_resource(ResourceARN=missing)) == (
            400, "ResourceNotFoundException", "Scalable Target not found")
    finally:
        appautoscaling.deregister_scalable_target(ResourceId=rid, **BASE)
