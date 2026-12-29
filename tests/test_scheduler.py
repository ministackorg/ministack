import asyncio
import datetime as _dt
import json
import os
import re
import time
import uuid

import boto3
import pytest
from botocore.exceptions import ClientError

import ministack.services.scheduler as scheduler_mod
from ministack.core.responses import (
    get_account_id,
    get_region,
    set_request_account_id,
    set_request_region,
)

ENDPOINT = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
REGION = "us-east-1"


def _scheduler_client(region):
    return boto3.client(
        "scheduler",
        endpoint_url=ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region,
    )


@pytest.fixture(scope="module")
def scheduler():
    return _scheduler_client(REGION)


@pytest.fixture(scope="module")
def cfn():
    return boto3.client("cloudformation", endpoint_url=ENDPOINT,
                        aws_access_key_id="test", aws_secret_access_key="test",
                        region_name=REGION)


def _uid():
    import uuid
    return uuid.uuid4().hex[:8]


# ---------------------------------------------------------------------------
# Schedule Groups
# ---------------------------------------------------------------------------

def test_scheduler_default_group_exists(scheduler):
    """The 'default' group should always exist."""
    resp = scheduler.get_schedule_group(Name="default")
    assert resp["Name"] == "default"
    assert resp["State"] == "ACTIVE"
    assert "Arn" in resp
    assert "schedule-group/default" in resp["Arn"]


def test_scheduler_create_get_delete_group(scheduler):
    name = f"test-group-{_uid()}"
    resp = scheduler.create_schedule_group(Name=name)
    arn = resp["ScheduleGroupArn"]
    assert f"schedule-group/{name}" in arn

    # Get
    resp = scheduler.get_schedule_group(Name=name)
    assert resp["Name"] == name
    assert resp["State"] == "ACTIVE"
    assert resp["Arn"] == arn

    # Delete
    scheduler.delete_schedule_group(Name=name)
    with pytest.raises(ClientError) as exc:
        scheduler.get_schedule_group(Name=name)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_scheduler_groups_schedules_and_tags_are_region_scoped(scheduler):
    west = _scheduler_client("us-west-2")
    group = f"region-group-{_uid()}"
    name = f"region-schedule-{_uid()}"

    east_group_arn = scheduler.create_schedule_group(Name=group)["ScheduleGroupArn"]
    west_group_arn = west.create_schedule_group(Name=group)["ScheduleGroupArn"]
    assert east_group_arn == f"arn:aws:scheduler:us-east-1:000000000000:schedule-group/{group}"
    assert west_group_arn == f"arn:aws:scheduler:us-west-2:000000000000:schedule-group/{group}"
    assert [item["Arn"] for item in scheduler.list_schedule_groups(NamePrefix=group)["ScheduleGroups"]] == [
        east_group_arn
    ]
    assert [item["Arn"] for item in west.list_schedule_groups(NamePrefix=group)["ScheduleGroups"]] == [
        west_group_arn
    ]

    east_schedule_arn = scheduler.create_schedule(
        Name=name,
        GroupName=group,
        ScheduleExpression="rate(1 hour)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={
            "Arn": "arn:aws:lambda:us-east-1:000000000000:function:east-target",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
        },
    )["ScheduleArn"]
    west_schedule_arn = west.create_schedule(
        Name=name,
        GroupName=group,
        ScheduleExpression="rate(2 hours)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={
            "Arn": "arn:aws:lambda:us-west-2:000000000000:function:west-target",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
        },
    )["ScheduleArn"]
    assert east_schedule_arn == f"arn:aws:scheduler:us-east-1:000000000000:schedule/{group}/{name}"
    assert west_schedule_arn == f"arn:aws:scheduler:us-west-2:000000000000:schedule/{group}/{name}"

    assert scheduler.get_schedule(Name=name, GroupName=group)["ScheduleExpression"] == "rate(1 hour)"
    assert west.get_schedule(Name=name, GroupName=group)["ScheduleExpression"] == "rate(2 hours)"
    assert [item["Arn"] for item in scheduler.list_schedules(GroupName=group)["Schedules"]] == [
        east_schedule_arn
    ]
    assert [item["Arn"] for item in west.list_schedules(GroupName=group)["Schedules"]] == [
        west_schedule_arn
    ]

    scheduler.tag_resource(ResourceArn=east_schedule_arn, Tags=[{"Key": "region", "Value": "east"}])
    west.tag_resource(ResourceArn=west_schedule_arn, Tags=[{"Key": "region", "Value": "west"}])
    assert scheduler.list_tags_for_resource(ResourceArn=east_schedule_arn)["Tags"] == [
        {"Key": "region", "Value": "east"}
    ]
    assert west.list_tags_for_resource(ResourceArn=west_schedule_arn)["Tags"] == [
        {"Key": "region", "Value": "west"}
    ]

    scheduler.update_schedule(
        Name=name,
        GroupName=group,
        ScheduleExpression="rate(3 hours)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={
            "Arn": "arn:aws:lambda:us-east-1:000000000000:function:east-target-updated",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
        },
    )
    assert scheduler.get_schedule(Name=name, GroupName=group)["ScheduleExpression"] == "rate(3 hours)"
    assert west.get_schedule(Name=name, GroupName=group)["ScheduleExpression"] == "rate(2 hours)"

    scheduler.delete_schedule(Name=name, GroupName=group)
    with pytest.raises(ClientError) as exc:
        scheduler.get_schedule(Name=name, GroupName=group)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as exc:
        scheduler.update_schedule(
            Name=name,
            GroupName=group,
            ScheduleExpression="rate(4 hours)",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={
                "Arn": "arn:aws:lambda:us-east-1:000000000000:function:missing",
                "RoleArn": "arn:aws:iam::000000000000:role/test",
            },
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    with pytest.raises(ClientError) as exc:
        scheduler.delete_schedule(Name=name, GroupName=group)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    scheduler.delete_schedule_group(Name=group)
    assert west.get_schedule_group(Name=group)["Arn"] == west_group_arn
    assert west.get_schedule(Name=name, GroupName=group)["Arn"] == west_schedule_arn
    assert west.list_tags_for_resource(ResourceArn=west_schedule_arn)["Tags"] == [
        {"Key": "region", "Value": "west"}
    ]
    west.delete_schedule_group(Name=group)


def test_scheduler_create_duplicate_group(scheduler):
    name = f"dup-group-{_uid()}"
    scheduler.create_schedule_group(Name=name)
    with pytest.raises(ClientError) as exc:
        scheduler.create_schedule_group(Name=name)
    assert exc.value.response["Error"]["Code"] == "ConflictException"
    scheduler.delete_schedule_group(Name=name)


def test_scheduler_cannot_delete_default_group(scheduler):
    with pytest.raises(ClientError) as exc:
        scheduler.delete_schedule_group(Name="default")
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_scheduler_list_groups(scheduler):
    name = f"list-group-{_uid()}"
    scheduler.create_schedule_group(Name=name)
    resp = scheduler.list_schedule_groups()
    names = [g["Name"] for g in resp["ScheduleGroups"]]
    assert "default" in names
    assert name in names
    scheduler.delete_schedule_group(Name=name)


def test_scheduler_list_groups_name_prefix(scheduler):
    prefix = f"pfx-{_uid()}"
    scheduler.create_schedule_group(Name=f"{prefix}-a")
    scheduler.create_schedule_group(Name=f"{prefix}-b")
    resp = scheduler.list_schedule_groups(NamePrefix=prefix)
    names = [g["Name"] for g in resp["ScheduleGroups"]]
    assert len(names) == 2
    assert all(n.startswith(prefix) for n in names)
    scheduler.delete_schedule_group(Name=f"{prefix}-a")
    scheduler.delete_schedule_group(Name=f"{prefix}-b")


# ---------------------------------------------------------------------------
# Schedules — CRUD
# ---------------------------------------------------------------------------

def test_scheduler_create_get_delete_schedule(scheduler):
    name = f"test-sched-{_uid()}"
    resp = scheduler.create_schedule(
        Name=name,
        ScheduleExpression="rate(1 hour)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={
            "Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
        },
    )
    arn = resp["ScheduleArn"]
    assert f"schedule/default/{name}" in arn

    # Get
    resp = scheduler.get_schedule(Name=name)
    assert resp["Name"] == name
    assert resp["GroupName"] == "default"
    assert resp["ScheduleExpression"] == "rate(1 hour)"
    assert resp["State"] == "ENABLED"
    assert resp["FlexibleTimeWindow"]["Mode"] == "OFF"
    assert resp["Target"]["Arn"] == "arn:aws:lambda:us-east-1:000000000000:function:noop"
    assert resp["Target"]["RoleArn"] == "arn:aws:iam::000000000000:role/test"
    assert "CreationDate" in resp
    assert "LastModificationDate" in resp

    # Delete
    scheduler.delete_schedule(Name=name)
    with pytest.raises(ClientError) as exc:
        scheduler.get_schedule(Name=name)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_scheduler_create_schedule_in_custom_group(scheduler):
    group = f"custom-group-{_uid()}"
    name = f"sched-{_uid()}"
    scheduler.create_schedule_group(Name=group)

    resp = scheduler.create_schedule(
        Name=name,
        GroupName=group,
        ScheduleExpression="cron(0 12 * * ? *)",
        FlexibleTimeWindow={"Mode": "FLEXIBLE", "MaximumWindowInMinutes": 15},
        Target={
            "Arn": "arn:aws:sqs:us-east-1:000000000000:my-queue",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
            "Input": '{"key":"value"}',
        },
    )
    assert f"schedule/{group}/{name}" in resp["ScheduleArn"]

    resp = scheduler.get_schedule(Name=name, GroupName=group)
    assert resp["GroupName"] == group
    assert resp["ScheduleExpression"] == "cron(0 12 * * ? *)"
    assert resp["FlexibleTimeWindow"]["Mode"] == "FLEXIBLE"
    assert resp["FlexibleTimeWindow"]["MaximumWindowInMinutes"] == 15
    assert resp["Target"]["Input"] == '{"key":"value"}'

    scheduler.delete_schedule(Name=name, GroupName=group)
    scheduler.delete_schedule_group(Name=group)


def test_scheduler_create_duplicate_schedule(scheduler):
    name = f"dup-sched-{_uid()}"
    scheduler.create_schedule(
        Name=name,
        ScheduleExpression="rate(5 minutes)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
    )
    with pytest.raises(ClientError) as exc:
        scheduler.create_schedule(
            Name=name,
            ScheduleExpression="rate(10 minutes)",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                    "RoleArn": "arn:aws:iam::000000000000:role/test"},
        )
    assert exc.value.response["Error"]["Code"] == "ConflictException"
    scheduler.delete_schedule(Name=name)


def test_scheduler_delete_nonexistent_schedule(scheduler):
    with pytest.raises(ClientError) as exc:
        scheduler.delete_schedule(Name="nonexistent-schedule-xyz")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_scheduler_get_nonexistent_schedule(scheduler):
    with pytest.raises(ClientError) as exc:
        scheduler.get_schedule(Name="nonexistent-schedule-xyz")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


# ---------------------------------------------------------------------------
# UpdateSchedule
# ---------------------------------------------------------------------------

def test_scheduler_update_schedule(scheduler):
    name = f"upd-sched-{_uid()}"
    scheduler.create_schedule(
        Name=name,
        ScheduleExpression="rate(1 hour)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:old",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
        State="ENABLED",
    )

    resp = scheduler.update_schedule(
        Name=name,
        ScheduleExpression="rate(30 minutes)",
        FlexibleTimeWindow={"Mode": "FLEXIBLE", "MaximumWindowInMinutes": 5},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:new",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
        State="DISABLED",
        Description="Updated schedule",
    )
    assert "ScheduleArn" in resp

    resp = scheduler.get_schedule(Name=name)
    assert resp["ScheduleExpression"] == "rate(30 minutes)"
    assert resp["State"] == "DISABLED"
    assert resp["Description"] == "Updated schedule"
    assert resp["Target"]["Arn"] == "arn:aws:lambda:us-east-1:000000000000:function:new"

    scheduler.delete_schedule(Name=name)


def test_scheduler_update_nonexistent_schedule(scheduler):
    with pytest.raises(ClientError) as exc:
        scheduler.update_schedule(
            Name="nonexistent-xyz",
            ScheduleExpression="rate(1 hour)",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                    "RoleArn": "arn:aws:iam::000000000000:role/test"},
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


# ---------------------------------------------------------------------------
# ListSchedules
# ---------------------------------------------------------------------------

def test_scheduler_list_schedules(scheduler):
    prefix = f"ls-{_uid()}"
    for i in range(3):
        scheduler.create_schedule(
            Name=f"{prefix}-{i}",
            ScheduleExpression="rate(1 hour)",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                    "RoleArn": "arn:aws:iam::000000000000:role/test"},
        )
    resp = scheduler.list_schedules(NamePrefix=prefix)
    names = [s["Name"] for s in resp["Schedules"]]
    assert len(names) == 3
    # Each item should have abbreviated Target with just Arn
    for s in resp["Schedules"]:
        assert "Arn" in s["Target"]
        assert "CreationDate" in s

    for i in range(3):
        scheduler.delete_schedule(Name=f"{prefix}-{i}")


def test_scheduler_list_schedules_filter_by_group(scheduler):
    group = f"filter-group-{_uid()}"
    scheduler.create_schedule_group(Name=group)
    scheduler.create_schedule(
        Name=f"in-group-{_uid()}", GroupName=group,
        ScheduleExpression="rate(1 hour)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
    )
    scheduler.create_schedule(
        Name=f"in-default-{_uid()}",
        ScheduleExpression="rate(1 hour)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
    )

    resp = scheduler.list_schedules(GroupName=group)
    assert all(s["GroupName"] == group for s in resp["Schedules"])
    assert len(resp["Schedules"]) == 1

    # Cleanup
    scheduler.delete_schedule_group(Name=group)


def test_scheduler_list_schedules_filter_by_state(scheduler):
    name_e = f"enabled-{_uid()}"
    name_d = f"disabled-{_uid()}"
    for n, s in [(name_e, "ENABLED"), (name_d, "DISABLED")]:
        scheduler.create_schedule(
            Name=n, State=s,
            ScheduleExpression="rate(1 hour)",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                    "RoleArn": "arn:aws:iam::000000000000:role/test"},
        )
    resp = scheduler.list_schedules(State="DISABLED", NamePrefix="disabled-")
    assert all(s["State"] == "DISABLED" for s in resp["Schedules"])
    scheduler.delete_schedule(Name=name_e)
    scheduler.delete_schedule(Name=name_d)


# ---------------------------------------------------------------------------
# Schedule with at() expression
# ---------------------------------------------------------------------------

def test_scheduler_at_expression(scheduler):
    name = f"at-sched-{_uid()}"
    scheduler.create_schedule(
        Name=name,
        ScheduleExpression="at(2030-01-01T00:00:00)",
        ScheduleExpressionTimezone="America/New_York",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
        ActionAfterCompletion="DELETE",
    )
    resp = scheduler.get_schedule(Name=name)
    assert resp["ScheduleExpression"] == "at(2030-01-01T00:00:00)"
    assert resp["ScheduleExpressionTimezone"] == "America/New_York"
    assert resp["ActionAfterCompletion"] == "DELETE"
    scheduler.delete_schedule(Name=name)


@pytest.mark.parametrize("expression", [
    "at(2030-01-01T00:00:00Z)", "at(2030-01-01T00:00:00.123)", "at(2030-01-01T00:00:00+00:00)",
    "at(2030-01-01)", "at(tomorrow)",
], ids=["zulu", "millis", "offset", "date-only", "word"])
def test_scheduler_at_expression_invalid(scheduler, expression):
    """Real AWS (us-east-2, 2026-12-07): an at() value outside at(yyyy-mm-ddThh:mm:ss) is
    refused before anything is stored."""
    name = f"at-bad-{_uid()}"
    with pytest.raises(ClientError) as exc:
        scheduler.create_schedule(
            Name=name, ScheduleExpression=expression, FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                    "RoleArn": "arn:aws:iam::000000000000:role/test"})
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == f"Invalid Schedule Expression {expression}."
    with pytest.raises(ClientError) as missing:
        scheduler.get_schedule(Name=name)
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

def test_scheduler_tag_schedule(scheduler):
    name = f"tag-sched-{_uid()}"
    resp = scheduler.create_schedule(
        Name=name,
        ScheduleExpression="rate(1 hour)",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                "RoleArn": "arn:aws:iam::000000000000:role/test"},
    )
    arn = resp["ScheduleArn"]

    scheduler.tag_resource(ResourceArn=arn, Tags=[
        {"Key": "env", "Value": "test"},
        {"Key": "team", "Value": "platform"},
    ])

    resp = scheduler.list_tags_for_resource(ResourceArn=arn)
    tags = {t["Key"]: t["Value"] for t in resp["Tags"]}
    assert tags == {"env": "test", "team": "platform"}

    scheduler.untag_resource(ResourceArn=arn, TagKeys=["team"])
    resp = scheduler.list_tags_for_resource(ResourceArn=arn)
    tags = {t["Key"]: t["Value"] for t in resp["Tags"]}
    assert tags == {"env": "test"}

    scheduler.delete_schedule(Name=name)


def test_scheduler_tag_group(scheduler):
    name = f"tag-group-{_uid()}"
    scheduler.create_schedule_group(Name=name, Tags=[
        {"Key": "env", "Value": "prod"},
    ])
    arn = scheduler.get_schedule_group(Name=name)["Arn"]
    resp = scheduler.list_tags_for_resource(ResourceArn=arn)
    tags = {t["Key"]: t["Value"] for t in resp["Tags"]}
    assert tags == {"env": "prod"}
    scheduler.delete_schedule_group(Name=name)


# ---------------------------------------------------------------------------
# Delete group cascades to schedules
# ---------------------------------------------------------------------------

def test_scheduler_delete_group_deletes_schedules(scheduler):
    group = f"cascade-group-{_uid()}"
    scheduler.create_schedule_group(Name=group)
    for i in range(3):
        scheduler.create_schedule(
            Name=f"cascade-{i}", GroupName=group,
            ScheduleExpression="rate(1 hour)",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
                    "RoleArn": "arn:aws:iam::000000000000:role/test"},
        )
    resp = scheduler.list_schedules(GroupName=group)
    assert len(resp["Schedules"]) == 3

    scheduler.delete_schedule_group(Name=group)

    # Group gone
    with pytest.raises(ClientError) as exc:
        scheduler.get_schedule_group(Name=group)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


# ---------------------------------------------------------------------------
# CloudFormation integration
# ---------------------------------------------------------------------------

def test_scheduler_cfn_creates_schedule(cfn, scheduler):
    """AWS::Scheduler::Schedule via CFN should be queryable via Scheduler API."""
    uid = _uid()
    sched_name = f"cfn-sched-{uid}"
    group_name = f"cfn-group-{uid}"

    template = json.dumps({
        "AWSTemplateFormatVersion": "2010-09-09",
        "Resources": {
            "Group": {
                "Type": "AWS::Scheduler::ScheduleGroup",
                "Properties": {"Name": group_name},
            },
            "Schedule": {
                "Type": "AWS::Scheduler::Schedule",
                "Properties": {
                    "Name": sched_name,
                    "GroupName": group_name,
                    "ScheduleExpression": "rate(10 minutes)",
                    "FlexibleTimeWindow": {"Mode": "OFF"},
                    "Target": {
                        "Arn": "arn:aws:lambda:us-east-1:000000000000:function:cfn-target",
                        "RoleArn": "arn:aws:iam::000000000000:role/test",
                    },
                },
            },
        },
    })

    stack_name = f"sched-stack-{uid}"
    cfn.create_stack(StackName=stack_name, TemplateBody=template)
    time.sleep(2)

    stack = cfn.describe_stacks(StackName=stack_name)["Stacks"][0]
    assert stack["StackStatus"] == "CREATE_COMPLETE"

    # Verify via Scheduler API
    resp = scheduler.get_schedule(Name=sched_name, GroupName=group_name)
    assert resp["Name"] == sched_name
    assert resp["GroupName"] == group_name
    assert resp["ScheduleExpression"] == "rate(10 minutes)"

    resp = scheduler.get_schedule_group(Name=group_name)
    assert resp["Name"] == group_name

    # Delete stack
    cfn.delete_stack(StackName=stack_name)
    time.sleep(1)


def test_scheduler_fires_at_expression_to_sqs(scheduler):
    """A standalone schedule must actually fire: an at() schedule in the near past
    delivers to its SQS target within one tick of the daemon — #958."""
    import datetime as _dt

    sqs = boto3.client("sqs", endpoint_url=ENDPOINT, aws_access_key_id="test",
                       aws_secret_access_key="test", region_name=REGION)
    name = f"fire-{_uid()}"
    q_url = sqs.create_queue(QueueName=f"sched-target-{_uid()}")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(
        QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    past = (_dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%S")
    scheduler.create_schedule(
        Name=name,
        ScheduleExpression=f"at({past})",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": q_arn, "RoleArn": "arn:aws:iam::000000000000:role/r",
                "Input": "hello-from-schedule"},
    )
    try:
        deadline = time.time() + 20
        body = None
        while time.time() < deadline:
            msgs = sqs.receive_message(
                QueueUrl=q_url, WaitTimeSeconds=1, MaxNumberOfMessages=1
            ).get("Messages", [])
            if msgs:
                body = msgs[0]["Body"]
                break
        assert body == "hello-from-schedule", f"schedule did not fire (body={body!r})"
    finally:
        try:
            scheduler.delete_schedule(Name=name)
        except ClientError:
            pass
        sqs.delete_queue(QueueUrl=q_url)


# ---------------------------------------------------------------------------
# ARN adoption, region scoping, and the firing ticker. Folded from
# test_scheduler_arn_adoption.py: these drive the scheduler module
# in-process (scheduler_mod.*) rather than through boto3.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_scheduler():
    set_request_account_id("000000000000")
    set_request_region("us-east-1")
    scheduler_mod.reset()
    scheduler_mod._schedule_last_fired.clear()
    scheduler_mod._ticker_thread = None
    yield
    scheduler_mod.reset()
    scheduler_mod._schedule_last_fired.clear()
    scheduler_mod._ticker_thread = None


def _request(method, path, body=None, query=None):
    payload = json.dumps(body or {}).encode()
    return asyncio.run(
        scheduler_mod.handle_request(method, path, {}, payload, query or {})
    )


def _body(resp):
    return json.loads(resp[2].decode())


def _create_schedule(group="default"):
    name = f"sched-{_uid()}"
    body = {
        "ScheduleExpression": "rate(1 hour)",
        "FlexibleTimeWindow": {"Mode": "OFF"},
        "Target": {
            "Arn": "arn:aws:lambda:us-east-1:000000000000:function:noop",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
        },
    }
    if group != "default":
        body["GroupName"] = group
    resp = _request("POST", f"/schedules/{name}", body)
    assert resp[0] == 200
    return name, _body(resp)["ScheduleArn"]


def _create_group():
    name = f"group-{_uid()}"
    resp = _request("POST", f"/schedule-groups/{name}")
    assert resp[0] == 200
    return name, _body(resp)["ScheduleGroupArn"]


def _assert_error(resp, status, code):
    assert resp[0] == status
    assert _body(resp)["__type"] == code


def test_scheduler_tag_apis_accept_local_schedule_arn():
    name, arn = _create_schedule()

    resp = _request("POST", f"/tags/{arn}", {"Tags": [{"Key": "env", "Value": "test"}]})
    assert resp[0] == 200

    resp = _request("GET", f"/tags/{arn}")
    assert _body(resp)["Tags"] == [{"Key": "env", "Value": "test"}]

    resp = _request("DELETE", f"/tags/{arn}", query={"TagKeys": ["env"]})
    assert resp[0] == 200
    assert _body(_request("GET", f"/tags/{arn}"))["Tags"] == []
    assert f"default/{name}" in scheduler_mod._schedules


def test_scheduler_tag_apis_accept_local_schedule_group_arn():
    _name, arn = _create_group()

    resp = _request("POST", f"/tags/{arn}", {"Tags": [{"Key": "team", "Value": "platform"}]})
    assert resp[0] == 200

    resp = _request("GET", f"/tags/{arn}")
    assert _body(resp)["Tags"] == [{"Key": "team", "Value": "platform"}]


def test_scheduler_tag_apis_accept_default_schedule_group_arn():
    arn = "arn:aws:scheduler:us-east-1:000000000000:schedule-group/default"

    resp = _request("POST", f"/tags/{arn}", {"Tags": [{"Key": "default", "Value": "yes"}]})
    assert resp[0] == 200

    resp = _request("GET", f"/tags/{arn}")
    assert _body(resp)["Tags"] == [{"Key": "default", "Value": "yes"}]


def test_scheduler_tag_apis_do_not_resolve_same_named_resources_from_other_region():
    set_request_region("us-west-2")
    _schedule_name, west_schedule_arn = _create_schedule()
    _group_name, west_group_arn = _create_group()

    set_request_region("us-east-1")
    east_schedule_arn = west_schedule_arn.replace(":us-west-2:", ":us-east-1:")
    east_group_arn = west_group_arn.replace(":us-west-2:", ":us-east-1:")

    for arn in (east_schedule_arn, east_group_arn):
        resp = _request("POST", f"/tags/{arn}", {"Tags": [{"Key": "env", "Value": "bad"}]})
        _assert_error(resp, 404, "ResourceNotFoundException")
        assert scheduler_mod._tags.get(arn) is None

    assert scheduler_mod._tags.get(west_schedule_arn) is None
    assert scheduler_mod._tags.get(west_group_arn) is None


def test_scheduler_ticker_dispatches_in_schedule_region_and_restores_context(monkeypatch):
    from ministack.services import eventbridge

    account_id = "000000000000"
    name = f"ticker-{_uid()}"
    key = f"default/{name}"
    expected = {}
    for region in ("us-east-1", "us-west-2"):
        schedule_arn = f"arn:aws:scheduler:{region}:{account_id}:schedule/{key}"
        target_arn = f"arn:aws:lambda:{region}:{account_id}:function:ticker-target"
        expected[region] = (schedule_arn, target_arn)
        scheduler_mod._schedules.set_scoped(
            account_id,
            region,
            key,
            {
                "Arn": schedule_arn,
                "Name": name,
                "GroupName": "default",
                "ScheduleExpression": "at(1970-01-01T00:00:01)",
                "Target": {"Arn": target_arn},
                "State": "ENABLED",
                "ActionAfterCompletion": "NONE",
                "CreationDate": 1,
            },
        )
    set_request_account_id("111111111111")
    set_request_region("eu-west-1")

    calls = []

    def _capture_target(target, event, schedule, from_rule=True):
        calls.append((get_account_id(), get_region(), target, event, schedule))

    monkeypatch.setattr(eventbridge, "_invoke_target", _capture_target)
    monkeypatch.setattr(scheduler_mod.time, "time", lambda: 2.0)

    scheduler_mod._tick_schedules()

    assert len(calls) == 2
    calls_by_region = {call[1]: call for call in calls}
    assert set(calls_by_region) == set(expected)
    for region, (schedule_arn, target_arn) in expected.items():
        dispatch_account, dispatch_region, target, event, schedule = calls_by_region[region]
        assert (dispatch_account, dispatch_region) == (account_id, region)
        assert target["Arn"] == target_arn
        assert event["Account"] == account_id
        assert event["Region"] == region
        assert event["Resources"] == [schedule_arn]
        assert schedule["Arn"] == schedule_arn
    assert (get_account_id(), get_region()) == ("111111111111", "eu-west-1")


def test_scheduler_reset_clears_last_run_of_one_time_schedule(monkeypatch):
    from ministack.services import eventbridge

    calls = []
    monkeypatch.setattr(
        eventbridge, "_invoke_target",
        lambda target, event, schedule, from_rule=True: calls.append(target["Input"]),
    )

    for text in ("before reset", "after reset"):
        resp = _request("POST", "/schedules/one-time", {
            "ScheduleExpression": "at(1970-01-01T00:00:01)",
            "FlexibleTimeWindow": {"Mode": "OFF"},
            "Target": {
                "Arn": "arn:aws:sqs:us-east-1:000000000000:target",
                "RoleArn": "arn:aws:iam::000000000000:role/test",
                "Input": text,
            },
        })
        assert resp[0] == 200
        scheduler_mod._tick_schedules()
        scheduler_mod.reset()

    assert calls == ["before reset", "after reset"]


@pytest.fixture
def tick(monkeypatch):
    """Run the ticker at a given second of 1970 and return the inputs it delivered."""
    from ministack.services import eventbridge

    delivered = []
    monkeypatch.setattr(
        eventbridge, "_invoke_target",
        lambda target, event, schedule, from_rule=True: delivered.append(target["Input"]),
    )

    def _tick(second):
        delivered.clear()
        monkeypatch.setattr(scheduler_mod.time, "time", lambda: float(second))
        scheduler_mod._tick_schedules()
        return list(delivered)

    return _tick


def _schedule_props(expression, text, group="default"):
    return {
        "GroupName": group,
        "ScheduleExpression": expression,
        "FlexibleTimeWindow": {"Mode": "OFF"},
        "Target": {
            "Arn": "arn:aws:sqs:us-east-1:000000000000:target",
            "RoleArn": "arn:aws:iam::000000000000:role/test",
            "Input": text,
        },
    }


@pytest.mark.parametrize("removed_by", ["DeleteSchedule", "DeleteScheduleGroup", "stack", "stack with group"])
def test_scheduler_recreated_one_time_schedule_fires(tick, removed_by):
    """#3025, observed on AWS (us-east-1, 2026-12-20): a schedule that has fired fires again when it is
    deleted and created with the same name, also through its group or its stack."""
    from ministack.services.cloudformation import provisioners

    remove = {
        "DeleteSchedule": lambda: _request("DELETE", "/schedules/job", query={"groupName": "jobs"}),
        "DeleteScheduleGroup": lambda: _request("DELETE", "/schedule-groups/jobs"),
        "stack": lambda: provisioners._scheduler_schedule_delete("job", {"GroupName": "jobs"}),
        "stack with group": lambda: provisioners._scheduler_group_delete("jobs", {}),
    }[removed_by]

    for text in ("first", "re-created"):
        _request("POST", "/schedule-groups/jobs")
        resp = _request("POST", "/schedules/job", _schedule_props("at(1970-01-01T00:00:10)", text, "jobs"))
        assert resp[0] == 200
        assert tick(10) == [text]
        assert tick(20) == []
        remove()
        assert not scheduler_mod._schedules


@pytest.mark.parametrize("updated_by", ["UpdateSchedule", "stack"])
@pytest.mark.parametrize("first", ["at(1970-01-01T00:00:10)", "rate(1 hour)"])
def test_scheduler_updated_one_time_schedule_fires_at_its_new_time(tick, updated_by, first):
    """#3025, observed on AWS (us-east-1, 2026-12-20): an update to another at() time fires again, at once
    when that time has passed. An update that keeps the time does not."""
    from ministack.services.cloudformation import provisioners

    def update(old, new):
        if updated_by == "stack":
            provisioners._scheduler_schedule_update("job", old, new, "stack")
        else:
            assert _request("PUT", "/schedules/job", new)[0] == 200

    tick(0)
    old = _schedule_props(first, "first")
    assert _request("POST", "/schedules/job", old)[0] == 200
    assert tick(10) == ["first"]

    new = _schedule_props("at(1970-01-01T00:00:30)", "new time")
    update(old, new)
    assert tick(20) == []
    assert tick(30) == ["new time"]

    same = _schedule_props("at(1970-01-01T00:00:30)", "same time")
    update(new, same)
    assert tick(40) == []

    update(same, _schedule_props("at(1970-01-01T00:00:05)", "passed time"))
    assert tick(50) == ["passed time"]
    assert tick(60) == []


def test_scheduler_rate_schedule_runs_at_once_then_every_interval(tick):
    """#3027, observed on AWS (us-east-1, 2026-12-20): new rate() schedules without a StartDate first ran 41-42 s
    after their creation; rate(2 minutes) ran 41, 132 and 252 s after it. Later runs count from the first
    run's time, not from when it was sent (see test_scheduler_scheduled_time_is_when_the_run_was_due)."""
    tick(0)
    assert _request("POST", "/schedules/job", _schedule_props("rate(1 hour)", "job"))[0] == 200
    assert tick(10) == ["job"]
    assert tick(20) == []
    assert tick(3599) == []
    assert tick(3600) == ["job"]


@pytest.mark.parametrize("start, first_run", [(1100, 1100), (880, 1010)], ids=["ahead", "passed"])
def test_scheduler_rate_schedule_runs_first_at_its_start_date(tick, start, first_run):
    """#3027, observed on AWS (us-east-1, 2026-12-20): with a StartDate 150 s ahead, rate(1 hour) first ran
    42 s after the StartDate; with one 2 minutes in the past, 41 s after its creation. Both count their
    runs from the StartDate (see test_scheduler_scheduled_time_is_when_the_run_was_due)."""
    tick(1000)
    props = {**_schedule_props("rate(1 hour)", "job"), "StartDate": start}
    assert _request("POST", "/schedules/job", props)[0] == 200
    seconds = (1010, 1090, 1100)
    assert [tick(second) for second in seconds] == [["job"] if second == first_run else [] for second in seconds]
    assert tick(start + 3599) == []
    assert tick(start + 3600) == ["job"]


def test_scheduler_rate_schedule_created_disabled_runs_once_enabled(tick):
    """#3027, observed on AWS (us-east-1, 2026-12-20): created DISABLED, rate(1 hour) did not run, and ran
    42 s after an update to ENABLED."""
    tick(0)
    props = _schedule_props("rate(1 hour)", "job")
    assert _request("POST", "/schedules/job", {**props, "State": "DISABLED"})[0] == 200
    assert tick(50) == []
    assert _request("PUT", "/schedules/job", {**props, "State": "ENABLED"})[0] == 200
    assert tick(60) == ["job"]
    assert tick(70) == []


@pytest.mark.parametrize("updated_by", ["UpdateSchedule", "stack"])
@pytest.mark.parametrize("first, update, runs_again", [
    pytest.param("rate(1 hour)", ("rate(1 hour)", "job"), False, id="same request"),
    pytest.param("rate(1 hour)", ("rate(1 hour)", "new input"), False, id="another Input"),
    pytest.param("rate(1 hour)", ("rate(2 hours)", "job"), True, id="another rate"),
    pytest.param("at(1970-01-01T00:00:05)", ("rate(1 hour)", "job"), True, id="at() to rate()"),
])
def test_scheduler_update_starts_a_schedule_over_only_with_another_expression(
    tick, updated_by, first, update, runs_again
):
    """#3027, observed on AWS (us-east-1, 2026-12-20): after its first run, a schedule updated to rate(2 hours)
    or from at() to rate(1 hour) ran again 41 s after the update. Updated with the same expression, also
    with another Input, it did not run again."""
    from ministack.services.cloudformation import provisioners

    tick(0)
    old = _schedule_props(first, "job")
    assert _request("POST", "/schedules/job", old)[0] == 200
    assert tick(10) == ["job"]
    new = _schedule_props(*update)
    if updated_by == "stack":
        provisioners._scheduler_schedule_update("job", old, new, "stack")
    else:
        assert _request("PUT", "/schedules/job", new)[0] == 200
    assert tick(20) == ([update[1]] if runs_again else [])
    assert tick(30) == []


def test_scheduler_recreated_rate_schedule_runs_at_once(tick):
    """The last run of a deleted schedule does not delay a new one with the same name."""
    tick(0)
    for second in (10, 20):
        assert _request("POST", "/schedules/job", _schedule_props("rate(1 hour)", "job"))[0] == 200
        assert tick(second) == ["job"]
        assert _request("DELETE", "/schedules/job")[0] == 200


@pytest.mark.parametrize("updated_by", ["UpdateSchedule", "stack"])
def test_scheduler_schedule_moved_to_another_cron_time(tick, monkeypatch, updated_by):
    """It runs at the new time, also when that comes before the next tick, and not for a time that has passed."""
    from ministack.services.cloudformation import provisioners

    def update(second, old, new):
        monkeypatch.setattr(scheduler_mod.time, "time", lambda: float(second))
        if updated_by == "stack":
            provisioners._scheduler_schedule_update("job", old, new, "stack")
        else:
            assert _request("PUT", "/schedules/job", new)[0] == 200

    at_10, at_30, at_20 = (_schedule_props(f"cron({minute} * * * ? *)", f"at :{minute}") for minute in (10, 30, 20))
    tick(0)
    assert _request("POST", "/schedules/job", at_10)[0] == 200
    assert tick(5) == []
    assert tick(605) == ["at :10"]

    update(1795, at_10, at_30)
    assert tick(1802) == ["at :30"]

    update(1810, at_30, at_20)
    assert tick(1812) == []
    assert tick(4805) == ["at :20"]


def test_scheduler_fills_in_context_attributes(tick):
    """Observed on AWS (us-east-1, 2026-12-22): the four context attributes went into the Input as plain text,
    also outside JSON strings, with one execution ID per run. Other names, letter case and spacing stayed as
    written, and GetSchedule returned the Input unchanged."""
    text = ('{"arn": "<aws.scheduler.schedule-arn>", "time": <aws.scheduler.scheduled-time>, '
            '"ids": "<aws.scheduler.execution-id> <aws.scheduler.execution-id>", '
            '"attempt": <aws.scheduler.attempt-number>} <aws.scheduler.foo> <AWS.SCHEDULER.SCHEDULE-ARN> '
            '<aws.scheduler.schedule-arn > <aws.scheduler.schedule-arn<aws.scheduler.attempt-number>>')
    arn = "arn:aws:scheduler:us-east-1:000000000000:schedule/default/job"
    tick(0)
    assert _request("POST", "/schedules/job", _schedule_props("rate(1 hour)", text))[0] == 200

    run_ids = []
    for second, scheduled in ((10, "1970-01-01T00:00:00Z"), (3600, "1970-01-01T01:00:00Z")):
        [delivered] = tick(second)
        run_id = re.search(r'"ids": "(\S+) ', delivered).group(1)
        assert str(uuid.UUID(run_id)) == run_id
        run_ids.append(run_id)
        assert delivered == (
            f'{{"arn": "{arn}", "time": {scheduled}, "ids": "{run_id} {run_id}", "attempt": 1}} '
            "<aws.scheduler.foo> <AWS.SCHEDULER.SCHEDULE-ARN> <aws.scheduler.schedule-arn > "
            "<aws.scheduler.schedule-arn1>"
        )
    assert run_ids[0] != run_ids[1]
    resp = _request("GET", "/schedules/job")
    assert _body(resp)["Target"]["Input"] == text


def test_scheduler_input_object_from_a_stack_is_passed_on(tick):
    """A stack can store Target.Input as an object. It reaches the target as before, and the schedules
    after it still run."""
    from ministack.services.cloudformation import provisioners

    tick(0)
    props = _schedule_props("rate(1 hour)", {"arn": "<aws.scheduler.schedule-arn>"})
    provisioners._scheduler_schedule_create("Job", {"Name": "object", **props}, "stack")
    text = _schedule_props("rate(1 hour)", "<aws.scheduler.attempt-number>")
    assert _request("POST", "/schedules/text", text)[0] == 200
    assert tick(10) == [{"arn": "<aws.scheduler.schedule-arn>"}, "1"]


@pytest.mark.parametrize("expression, start, runs", [
    pytest.param("rate(2 minutes)", None, [(105, "00:01:40"), (220, None), (221, "00:03:40"), (345, "00:05:40")],
                 id="rate"),
    pytest.param("rate(1 hour)", 160, [(105, None), (160, "00:02:40"), (3759, None), (3760, "01:02:40")],
                 id="StartDate ahead"),
    pytest.param("rate(1 hour)", 40, [(105, "00:00:40"), (3639, None), (3640, "01:00:40")],
                 id="StartDate passed"),
    pytest.param("cron(* * * * ? *)", None, [(105, None), (125, "00:02:00"), (185, "00:03:00")], id="cron"),
    pytest.param("at(1970-01-01T00:03:00)", None, [(105, None), (185, "00:03:00"), (245, None)], id="at"),
])
def test_scheduler_scheduled_time_is_when_the_run_was_due(tick, expression, start, runs):
    """Observed on AWS (us-east-1, 2026-12-22): <aws.scheduler.scheduled-time> was the time a run was due, to
    the second, not when it was sent. rate(2 minutes) gave its creation time, then exactly 2 and 4 minutes
    later; with a StartDate, rate(1 hour) gave the StartDate, also for one 2 minutes before the creation;
    cron(* * * * ? *) gave each full minute and at() its own time."""
    tick(100.5)
    props = _schedule_props(expression, "<aws.scheduler.scheduled-time>")
    if start is not None:
        props["StartDate"] = start
    assert _request("POST", "/schedules/job", props)[0] == 200
    assert [tick(second) for second, _ in runs] == [
        [f"1970-01-01T{scheduled}Z"] if scheduled else [] for _, scheduled in runs
    ]


@pytest.mark.parametrize("created_state, updated_expression", [
    pytest.param("DISABLED", "rate(1 hour)", id="enabled"),
    pytest.param("ENABLED", "rate(2 hours)", id="another rate"),
])
def test_scheduler_scheduled_time_after_a_schedule_starts_over(tick, created_state, updated_expression):
    """Observed on AWS (us-east-1, 2026-12-22): rate(1 hour) enabled 60 s after it was created DISABLED, or
    updated to rate(2 hours) after its first run, gave the time of the update as scheduled time."""
    tick(0)
    props = _schedule_props("rate(1 hour)", "<aws.scheduler.scheduled-time>")
    assert _request("POST", "/schedules/job", {**props, "State": created_state})[0] == 200
    assert tick(10) == ([] if created_state == "DISABLED" else ["1970-01-01T00:00:00Z"])
    assert tick(61.5) == []
    assert _request("PUT", "/schedules/job", {**props, "ScheduleExpression": updated_expression})[0] == 200
    assert tick(70) == ["1970-01-01T00:01:01Z"]
    assert tick(80) == []


@pytest.fixture
def queues(monkeypatch):
    """Two empty queues, "target" and "dlq", and what a consumer reads from them in the test's own process."""
    from ministack.services import sqs

    sqs.reset()
    for name in ("target", "dlq"):
        sqs._act_create_queue({"QueueName": name}, "")

    def _tick(second):
        monkeypatch.setattr(scheduler_mod.time, "time", lambda: float(second))
        scheduler_mod._tick_schedules()
        read = {}
        for name in ("target", "dlq"):
            queue = sqs._queue_by_arn(f"arn:aws:sqs:us-east-1:000000000000:{name}")
            read[name] = [(m["body"], {k: v["StringValue"] for k, v in m["message_attributes"].items()})
                          for m in queue["messages"]]
            queue["messages"].clear()
        return read

    yield _tick
    sqs.reset()


@pytest.mark.parametrize("created_by", ["CreateSchedule", "stack"])
@pytest.mark.parametrize("retry_policy, exhausted", [
    ({"MaximumRetryAttempts": 0}, {"EXHAUSTED_RETRY_CONDITION": "MaximumRetryAttempts"}),
    (None, {}),
])
def test_scheduler_missing_queue_goes_to_the_dead_letter_queue(queues, created_by, retry_policy, exhausted):
    """Observed on AWS (us-east-1, 2026-12-23): with either retry policy, one message arrived, without retries.
    Its body was the SendMessage call and its attributes were these."""
    from ministack.services.cloudformation import provisioners
    from ministack.services.sqs import _queue_url

    props = _schedule_props("rate(1 hour)", "<aws.scheduler.scheduled-time> <aws.scheduler.execution-id>")
    props["Target"].update(Arn="arn:aws:sqs:us-east-1:000000000000:missing",
                           DeadLetterConfig={"Arn": "arn:aws:sqs:us-east-1:000000000000:dlq"})
    if retry_policy:
        props["Target"]["RetryPolicy"] = retry_policy
    queues(0)
    if created_by == "stack":
        provisioners._scheduler_schedule_create("Job", {"Name": "job", **props}, "stack")
    else:
        assert _request("POST", "/schedules/job", props)[0] == 200

    read = queues(10)
    assert read["target"] == []
    [(body, attributes)] = read["dlq"]
    execution_id = attributes.pop("EXECUTION_ID")
    assert str(uuid.UUID(execution_id)) == execution_id
    assert body == (f'{{"MessageBody":"1970-01-01T00:00:00Z {execution_id}",'
                    f'"QueueUrl":"{_queue_url("missing")}"}}')
    assert attributes == {
        "CONTAINS_INVALID_PAYLOAD": "false",
        "ERROR_CODE": "AWS.SimpleQueueService.NonExistentQueue",
        "ERROR_MESSAGE": "The specified queue does not exist.",
        "IS_PAYLOAD_TRUNCATED": "false",
        "RETRY_ATTEMPTS": "0",
        "SCHEDULED_TIME": "1970-01-01T00:00:00Z",
        "SCHEDULE_ARN": "arn:aws:scheduler:us-east-1:000000000000:schedule/default/job",
        "TARGET_ARN": "arn:aws:sqs:us-east-1:000000000000:missing",
        **exhausted,
    }
    assert queues(20) == {"target": [], "dlq": []}


@pytest.mark.parametrize("dead_letter_config", [
    None, {"Arn": "arn:aws:sqs:us-east-1:000000000000:missing-too"}, {"Arn": "not-an-arn"}, "not an object",
])
def test_scheduler_failed_delivery_does_not_stop_the_other_schedules(queues, dead_letter_config):
    lost = _schedule_props("rate(1 hour)", "lost")
    lost["Target"].update(Arn="arn:aws:sqs:us-east-1:000000000000:missing", DeadLetterConfig=dead_letter_config)
    delivered = _schedule_props("rate(1 hour)", "delivered")
    delivered["Target"]["DeadLetterConfig"] = {"Arn": "arn:aws:sqs:us-east-1:000000000000:dlq"}
    queues(0)
    for name, props in (("lost", lost), ("delivered", delivered)):
        # An older version could store an ARN that is refused now.
        accepted = {**props, "Target": {**props["Target"], "DeadLetterConfig": None}}
        assert _request("POST", f"/schedules/{name}", accepted)[0] == 200
        scheduler_mod._schedules[f"default/{name}"]["Target"] = props["Target"]
    assert queues(10) == {"target": [("delivered", {})], "dlq": []}


def _epoch(utc):
    return _dt.datetime.fromisoformat(utc).replace(tzinfo=_dt.timezone.utc).timestamp()


def _zone_props(expression, zone, text="<aws.scheduler.scheduled-time>"):
    return {**_schedule_props(expression, text), "ScheduleExpressionTimezone": zone}


@pytest.mark.parametrize("created_by", ["CreateSchedule", "stack"])
@pytest.mark.parametrize("expression, zone, runs", [
    ("at(2026-12-23T16:11:00)", "America/New_York", ["21:11:00"]),
    ("at(2026-12-24T02:41:00)", "Asia/Kolkata", ["21:11:00"]),
    ("at(2026-12-23T21:11:00)", "America/New_York", []),
    ("at(2026-12-23T21:11:00)", "Asia/Tokyo", ["12:11:00"]),
    ("cron(11 16 * * ? *)", "America/New_York", ["21:11:00"]),
    ("cron(11 6 * * ? *)", "Asia/Tokyo", ["21:11:00"]),
    ("cron(11 21 * * ? *)", "America/New_York", []),
    ("cron(11 21 * * ? *)", None, ["21:11:00"]),
])
def test_scheduler_runs_at_the_local_time_of_its_time_zone(tick, monkeypatch, created_by, expression, zone, runs):
    """Observed on AWS (us-east-1, 2026-12-23): the same schedules, created at 21:10:03 UTC and watched until
    21:12:40, ran with these scheduled times. The at() time that had already passed in Tokyo ran right away."""
    from ministack.services.cloudformation import provisioners

    tick(_epoch("2026-12-23T21:10:03"))
    props = _zone_props(expression, zone)
    if zone is None:
        del props["ScheduleExpressionTimezone"]
    if created_by == "stack":
        provisioners._scheduler_schedule_create("Job", {"Name": "job", **props}, "stack")
    else:
        assert _request("POST", "/schedules/job", props)[0] == 200
    assert _body(_request("GET", "/schedules/job"))["ScheduleExpressionTimezone"] == (zone or "UTC")
    delivered = [run for second in range(10, 160, 10) for run in tick(_epoch("2026-12-23T21:10:03") + second)]
    assert delivered == [f"2026-12-23T{run}Z" for run in runs]


@pytest.mark.parametrize("expression, start, end, runs", [
    pytest.param("cron(30 2 * * ? *)", "2026-03-07T12:00:00", "2026-03-09T12:00:00", ["2026-03-09T06:30:00Z"],
                 id="skipped in spring"),
    pytest.param("cron(30 1 * * ? *)", "2026-10-31T12:00:00", "2026-11-02T12:00:00",
                 ["2026-11-01T06:30:00Z", "2026-11-02T06:30:00Z"], id="twice in autumn"),
    pytest.param("cron(30 1 * * ? *)", "2026-11-01T05:50:00", "2026-11-02T12:00:00",
                 ["2026-11-01T06:30:00Z", "2026-11-02T06:30:00Z"], id="created between the two"),
    pytest.param("cron(0/30 * * * ? *)", "2026-11-01T04:10:00", "2026-11-01T07:40:00",
                 [f"2026-11-01T{run}:00Z" for run in ("04:30", "06:00", "06:30", "07:00", "07:30")],
                 id="every half hour in autumn"),
    pytest.param("cron(0 8 * * ? *)", "2026-03-07T00:00:00", "2026-03-09T00:00:00",
                 ["2026-03-07T13:00:00Z", "2026-03-08T12:00:00Z"], id="same local time after the change"),
])
def test_scheduler_cron_across_a_clock_change(tick, expression, start, end, runs):
    """From the AWS documentation, not observed: a cron() time that the change in spring skips does not run,
    and one that occurs twice in autumn runs only the second time. New York changed on 2026-03-08 and 2026-11-01."""
    tick(_epoch(start))
    assert _request("POST", "/schedules/job", _zone_props(expression, "America/New_York"))[0] == 200
    ticks = range(int(_epoch(start)), int(_epoch(end)), 600)
    assert [run for second in ticks for run in tick(second)] == runs


def test_scheduler_cron_only_at_skipped_times_does_not_stop_the_others(tick):
    """New York skips 2:30 on the second Sunday of every March, so this cron() schedule never runs."""
    tick(_epoch("2026-12-23T12:00:00"))
    for name, expression in (("never", "cron(30 2 ? 3 1#2 *)"), ("other", "cron(5 7 * * ? *)")):
        assert _request("POST", f"/schedules/{name}", _zone_props(expression, "America/New_York", name))[0] == 200
    assert tick(_epoch("2026-12-23T12:00:10")) == []
    assert tick(_epoch("2026-12-23T12:05:00")) == ["other"]


@pytest.mark.parametrize("zone, message", [
    ("Mars/Base", "Invalid timezone Mars/Base."),
    ("america/new_york", "Invalid timezone america/new_york."),
    ("", "1 validation error detected: Value '' at 'scheduleExpressionTimezone' failed to satisfy constraint: "
         "Member must have length greater than or equal to 1"),
])
def test_scheduler_refuses_an_unknown_time_zone(zone, message):
    """Observed on AWS (us-east-1, 2026-12-23), for Mars/Base also from UpdateSchedule and together with an
    invalid expression."""
    from ministack.services.cloudformation import provisioners

    refused = _zone_props("at(tomorrow)", zone)
    assert _request("POST", "/schedules/job", _schedule_props("rate(1 hour)", "job"))[0] == 200
    for method, name in (("POST", "new"), ("PUT", "job")):
        resp = _request(method, f"/schedules/{name}", refused)
        assert (resp[0], _body(resp)["__type"], _body(resp)["Message"]) == (400, "ValidationException", message)
    with pytest.raises(ValueError, match=re.escape(message)):
        provisioners._scheduler_schedule_create("Job", {"Name": "new", **refused}, "stack")
    with pytest.raises(ValueError, match=re.escape(message)):
        provisioners._scheduler_schedule_update("job", {}, refused, "stack")
    assert _request("GET", "/schedules/new")[0] == 404
    assert _body(_request("GET", "/schedules/job"))["ScheduleExpressionTimezone"] == "UTC"


_ENUM_ERROR = ("1 validation error detected: Value 'MAYBE' at '{}' failed to satisfy constraint: "
               "Member must satisfy enum value set: [{}]")


@pytest.mark.parametrize("change, message", [
    *(({"ScheduleExpression": expression}, f"Invalid Schedule Expression {expression}.") for expression in (
        "rate(banana)", "rate(0 minutes)", "rate(-1 minutes)", "rate(30 seconds)", "rate(1.5 hours)", "cron(nope)",
        "cron(0 25 * * ? *)", "cron(0 12 * * * *)", "every day", "at(2030-13-01T00:00:00)")),
    ({"ScheduleExpression": "cron(0 12 1 1 ? 2020)"},
     "The schedule expression cron(0 12 1 1 ? 2020), with StartDate null and EndDate null, is invalid because it "
     "will never schedule an invocation."),
    ({"State": "MAYBE"}, _ENUM_ERROR.format("state", "ENABLED, DISABLED")),
    ({"ActionAfterCompletion": "MAYBE"}, _ENUM_ERROR.format("actionAfterCompletion", "DELETE, NONE")),
    ({"FlexibleTimeWindow": {"Mode": "MAYBE"}}, _ENUM_ERROR.format("flexibleTimeWindow.mode", "FLEXIBLE, OFF")),
    ({"Target": {"Arn": "arn:aws:sqs:us-east-1:000000000000:target", "RoleArn": "arn:aws:iam::000000000000:role/test",
                 "DeadLetterConfig": {"Arn": "arn:aws:sns:us-east-1:123456789012:x"}}},
     "1 validation error detected: Value 'arn:aws:sns:us-east-1:123456789012:x' at 'target.deadLetterConfig.arn' "
     "failed to satisfy constraint: Member must satisfy regular expression pattern: "
     r"arn:aws[a-z-]*:sqs:[a-z0-9\-]+:\d{12}:[a-zA-Z0-9\-_]+"),
])
def test_scheduler_refuses_invalid_values(change, message):
    """Observed on AWS (us-east-1, 2026-12-23): from CreateSchedule, for rate(banana) and the State also from
    UpdateSchedule, and for the dead-letter queue only from UpdateSchedule."""
    from ministack.services.cloudformation import provisioners

    valid = _schedule_props("rate(1 hour)", "job")
    refused = {**valid, **change}
    assert _request("POST", "/schedules/job", valid)[0] == 200
    before = _body(_request("GET", "/schedules/job"))
    for method, name in (("POST", "new"), ("PUT", "job")):
        resp = _request(method, f"/schedules/{name}", refused)
        assert (resp[0], _body(resp)["__type"], _body(resp)["Message"]) == (400, "ValidationException", message)
    with pytest.raises(ValueError, match=re.escape(message)):
        provisioners._scheduler_schedule_create("Job", {"Name": "new", **refused}, "stack")
    if "ActionAfterCompletion" in change:  # not a property of the CloudFormation resource
        message = "#: extraneous key [ActionAfterCompletion] is not permitted"
    with pytest.raises(ValueError, match=re.escape(message)):
        provisioners._scheduler_schedule_update("job", valid, refused, "stack")
    assert _request("GET", "/schedules/new")[0] == 404
    assert _body(_request("GET", "/schedules/job")) == before


@pytest.mark.parametrize("expression", [
    "cron(60 0 * * ? *)", "cron(70/5 * * * ? *)", "cron(0-99999999999 * * * ? *)", "cron(0 0 0 * ? *)",
    "cron(0 0 1 13/1 ? *)", "cron(0 0 ? * 8 *)", "cron(0 0 1 1 ? 2200)", "cron(0 0 * * ? *",
])
def test_scheduler_refuses_cron_values_out_of_range(expression):
    """AWS was only observed to refuse the hour 25."""
    resp = _request("POST", "/schedules/job", _schedule_props(expression, "job"))
    assert (resp[0], _body(resp)["Message"]) == (400, f"Invalid Schedule Expression {expression}.")


@pytest.mark.parametrize("expression", [
    "rate(1 minutes)", "rate(5 minute)",  # observed on AWS (us-east-1, 2026-12-23), the others were not
    "cron(0 12 L * ? *)", "cron(0 12 15W * ? *)", "cron(0/5 8-17 ? JAN,FEB MON-FRI *)", "cron(0 12 ? * 2#1 *)",
    "cron(0 12 ? * 6L *)", "cron(0 12 1 1 ? 2199)",
])
def test_scheduler_accepts_valid_expressions(expression):
    assert _request("POST", "/schedules/job", _schedule_props(expression, "job"))[0] == 200


def test_scheduler_cron_without_a_year_runs_every_year(tick):
    """Observed on AWS (us-east-1, 2026-12-23): cron(0 12 * * ?) was accepted. When it runs was not observed."""
    tick(_epoch("2026-12-31T11:59:50"))
    assert _request("POST", "/schedules/job", _schedule_props("cron(0 12 * * ?)", "job"))[0] == 200
    assert tick(_epoch("2026-12-31T11:59:55")) == []
    assert tick(_epoch("2026-12-31T12:00:05")) == ["job"]
    assert tick(_epoch("2027-01-01T12:00:05")) == ["job"]


@pytest.mark.parametrize("last_year, refused", [("2026", True), ("2027", False), ("2040", False)])
def test_scheduler_cron_that_never_runs_again(tick, last_year, refused):
    tick(_epoch("2026-12-23T12:00:00"))
    resp = _request("POST", "/schedules/job", _schedule_props(f"cron(0 0 1 1 ? 2020-{last_year})", "job"))
    assert resp[0] == (400 if refused else 200)


@pytest.mark.parametrize("expression", ["cron(0 0 1 NOV-FEB ? *)", "rate(0 minutes)", "cron(99 99 * * ? *)"])
def test_scheduler_saved_expression_that_never_runs_does_not_stop_the_others(tick, expression):
    """An older version could save the last two."""
    tick(0)
    for name in ("never", "other"):
        assert _request("POST", f"/schedules/{name}", _schedule_props("rate(1 minute)", name))[0] == 200
    scheduler_mod._schedules["default/never"]["ScheduleExpression"] = expression
    assert [tick(second) for second in (10, 70)] == [["other"], ["other"]]


@pytest.mark.parametrize("zone, due", [
    ("EST", "17:00:00"), ("US/Eastern", "17:00:00"), ("+02:00", "10:00:00"), ("GMT+2", "10:00:00"),
])
def test_scheduler_accepts_old_names_and_offsets_as_time_zone(tick, zone, due):
    """Observed on AWS (us-east-1, 2026-12-23): these were accepted. The times they run at were not observed."""
    tick(_epoch("2026-12-23T00:00:00"))
    assert _request("POST", "/schedules/job", _zone_props("at(2026-12-23T12:00:00)", zone))[0] == 200
    assert tick(_epoch(f"2026-12-23T{due}") - 1) == []
    assert tick(_epoch(f"2026-12-23T{due}")) == [f"2026-12-23T{due}Z"]


@pytest.mark.parametrize("updated_by", ["UpdateSchedule", "stack"])
@pytest.mark.parametrize("expression, runs_again", [("at(2026-12-23T12:00:00)", True), ("rate(1 day)", False)])
def test_scheduler_schedule_moved_to_another_time_zone(tick, updated_by, expression, runs_again):
    """A one-time schedule that has run gets a new time and runs again. rate() does not depend on the zone."""
    from ministack.services.cloudformation import provisioners

    tick(_epoch("2026-12-23T12:00:00"))
    old, new = _zone_props(expression, "UTC", "job"), _zone_props(expression, "America/New_York", "job")
    assert _request("POST", "/schedules/job", old)[0] == 200
    assert tick(_epoch("2026-12-23T12:00:10")) == ["job"]
    if updated_by == "stack":
        provisioners._scheduler_schedule_update("job", old, new, "stack")
    else:
        assert _request("PUT", "/schedules/job", new)[0] == 200
    assert tick(_epoch("2026-12-23T16:59:59")) == []
    assert tick(_epoch("2026-12-23T17:00:00")) == (["job"] if runs_again else [])


def test_scheduler_start_scheduler_starts_daemon_once(monkeypatch):
    created_threads = []

    class _FakeThread:
        def __init__(self, *, target, daemon, name):
            self.target = target
            self.daemon = daemon
            self.name = name
            self.started = False
            created_threads.append(self)

        def start(self):
            self.started = True

        def is_alive(self):
            return self.started

    monkeypatch.setattr(scheduler_mod.threading, "Thread", _FakeThread)

    scheduler_mod.start_scheduler()
    scheduler_mod.start_scheduler()

    assert len(created_threads) == 1
    thread = created_threads[0]
    assert thread.target is scheduler_mod._ticker_loop
    assert thread.daemon is True
    assert thread.name == "evb-scheduler-ticker"
    assert thread.started is True


def test_scheduler_unknown_route_returns_validation_error():
    response = _request("GET", "/unknown")

    _assert_error(response, 400, "ValidationException")


@pytest.mark.parametrize(
    "bad_arn, expected_status, expected_code",
    [
        ("not-an-arn", 400, "ValidationException"),
        (
            "arn:aws-us-gov:scheduler:us-east-1:000000000000:schedule/default/{name}",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:events:us-east-1:000000000000:schedule/default/{name}",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-east-1:111111111111:schedule/default/{name}",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-west-2:000000000000:schedule/default/{name}",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-east-1:000000000000:schedule/default",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-east-1:000000000000:schedule/default/{name}/extra",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-east-1:000000000000:rule/default/{name}",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-east-1:000000000000:schedule/default/missing-{name}",
            404,
            "ResourceNotFoundException",
        ),
        (
            "arn:aws:scheduler:us-east-1:000000000000:schedule-group/missing-{name}",
            404,
            "ResourceNotFoundException",
        ),
    ],
)
@pytest.mark.parametrize("method", ["GET", "POST", "DELETE"])
def test_scheduler_tag_apis_reject_invalid_resource_arns_before_touching_tags(
    method, bad_arn, expected_status, expected_code
):
    name, good_arn = _create_schedule()
    _request("POST", f"/tags/{good_arn}", {"Tags": [{"Key": "env", "Value": "good"}]})
    baseline = dict(scheduler_mod._tags.get(good_arn, {}))
    arn = bad_arn.format(name=name)

    body = {"Tags": [{"Key": "env", "Value": "bad"}]} if method == "POST" else None
    query = {"TagKeys": ["env"]} if method == "DELETE" else None
    resp = _request(method, f"/tags/{arn}", body=body, query=query)

    _assert_error(resp, expected_status, expected_code)
    assert scheduler_mod._tags.get(good_arn, {}) == baseline
    assert scheduler_mod._tags.get(arn) is None


def test_scheduler_schedule_error_messages(scheduler):
    """Real AWS (us-east-1, #2467 r2 q12/q13/q15/q16/q17): schedule messages do not name the group."""
    import uuid as _uuid

    group = f"msg-grp-{_uuid.uuid4().hex[:8]}"
    name, missing = f"msg-{_uuid.uuid4().hex[:8]}", f"msg-missing-{_uuid.uuid4().hex[:8]}"
    scheduler.create_schedule_group(Name=group)
    common = {
        "GroupName": group,
        "ScheduleExpression": "at(2030-01-01T00:00:00)",
        "FlexibleTimeWindow": {"Mode": "OFF"},
        "Target": {"Arn": "arn:aws:sqs:us-east-1:000000000000:q", "RoleArn": "arn:aws:iam::000000000000:role/r"},
    }
    try:
        scheduler.create_schedule(Name=name, **common)
        calls = [
            (lambda: scheduler.get_schedule(Name=missing, GroupName=group), "ResourceNotFoundException",
             f"Schedule {missing} does not exist."),
            (lambda: scheduler.create_schedule(Name=name, **common), "ConflictException",
             f"Schedule {name} already exists."),
            (lambda: scheduler.update_schedule(Name=missing, **common), "ResourceNotFoundException",
             f"Schedule {missing} does not exist."),
            (lambda: scheduler.delete_schedule(Name=missing, GroupName=group), "ResourceNotFoundException",
             f"Schedule {missing} does not exist."),
            (lambda: scheduler.get_schedule(Name=name), "ResourceNotFoundException",
             f"Schedule {name} does not exist."),
        ]
        for call, code, message in calls:
            with pytest.raises(ClientError) as exc:
                call()
            assert exc.value.response["Error"]["Code"] == code
            assert exc.value.response["Error"]["Message"] == message
    finally:
        scheduler.delete_schedule_group(Name=group)


def test_scheduler_event_bus_target_uses_eventbridge_parameters(scheduler):
    """#2466: a schedule whose target is an event bus publishes with the Source and DetailType of
    its EventBridgeParameters, and Input as the detail, so a rule matching them sees the event."""
    import datetime as _dt
    import json as _json

    kw = dict(endpoint_url=ENDPOINT, aws_access_key_id="test", aws_secret_access_key="test", region_name=REGION)
    sqs, events = boto3.client("sqs", **kw), boto3.client("events", **kw)
    bus = f"sched-bus-{_uid()}"
    bus_arn = events.create_event_bus(Name=bus)["EventBusArn"]
    q_url = sqs.create_queue(QueueName=f"sched-bus-q-{_uid()}")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    events.put_rule(Name="obs", EventBusName=bus,
                    EventPattern=_json.dumps({"source": ["my.source"], "detail-type": ["delayed-event-publish"]}))
    events.put_targets(Rule="obs", EventBusName=bus, Targets=[{"Id": "1", "Arn": q_arn}])
    name = f"fire-bus-{_uid()}"
    past = (_dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%S")
    scheduler.create_schedule(
        Name=name, ScheduleExpression=f"at({past})", FlexibleTimeWindow={"Mode": "OFF"},
        Target={"Arn": bus_arn, "RoleArn": "arn:aws:iam::000000000000:role/r",
                "EventBridgeParameters": {"DetailType": "delayed-event-publish", "Source": "my.source"},
                "Input": _json.dumps({"run": "x"})})
    try:
        deadline, event = time.time() + 20, None
        while time.time() < deadline and event is None:
            msgs = sqs.receive_message(QueueUrl=q_url, WaitTimeSeconds=1, MaxNumberOfMessages=1).get("Messages", [])
            if msgs:
                event = _json.loads(msgs[0]["Body"])
        assert event is not None, "the rule matching EventBridgeParameters never saw the event"
        assert (event["source"], event["detail-type"], event["detail"]) == (
            "my.source", "delayed-event-publish", {"run": "x"})
    finally:
        try:
            scheduler.delete_schedule(Name=name)
        except ClientError:
            pass
        events.remove_targets(Rule="obs", EventBusName=bus, Ids=["1"])
        events.delete_rule(Name="obs", EventBusName=bus)
        events.delete_event_bus(Name=bus)
        sqs.delete_queue(QueueUrl=q_url)


_EB_PATTERN = r"(?=[/\.\-_A-Za-z0-9]+)((?!aws\.).*)|(\$(\.[\w_-]+(\[(\d+|\*)\])*)*)"
_EB_SOURCE = "at 'target.eventBridgeParameters.source' failed to satisfy constraint"
_EB_DETAIL_TYPE = "at 'target.eventBridgeParameters.detailType' failed to satisfy constraint"
_EMOJI = "\U0001F600"  # one code point, two UTF-16 units


@pytest.fixture(scope="module")
def scheduler_raw():
    from botocore.config import Config

    return boto3.client("scheduler", endpoint_url=ENDPOINT, aws_access_key_id="test",
                        aws_secret_access_key="test", region_name=REGION,
                        config=Config(parameter_validation=False))


def _eb_target(arn="arn:aws:events:us-east-1:000000000000:event-bus/default", **params):
    return {"Arn": arn, "RoleArn": "arn:aws:iam::000000000000:role/r", "EventBridgeParameters": params}


def _eb_schedule(client, name, target, **extra):
    return client.create_schedule(Name=name, ScheduleExpression="at(2030-01-01T00:00:00)",
                                  FlexibleTimeWindow={"Mode": "OFF"}, Target=target, **extra)


@pytest.mark.parametrize("params, message", [
    ({"DetailType": "dt", "Source": "aws.verify"},
     f"1 validation error detected: Value 'aws.verify' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ({"DetailType": "dt", "Source": "aws."},
     f"1 validation error detected: Value 'aws.' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ({"DetailType": "dt", "Source": "!bad"},
     f"1 validation error detected: Value '!bad' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ({"DetailType": "dt", "Source": " x"},
     f"1 validation error detected: Value ' x' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ({"DetailType": "dt", "Source": "$foo"},
     f"1 validation error detected: Value '$foo' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ({"DetailType": "d" * 129, "Source": "ministack.verify"},
     f"1 validation error detected: Value '{'d' * 129}' {_EB_DETAIL_TYPE}: "
     "Member must have length less than or equal to 128"),
    ({"DetailType": "dt", "Source": "a" * 257},
     f"1 validation error detected: Value '{'a' * 257}' {_EB_SOURCE}: "
     "Member must have length less than or equal to 256"),
    ({"DetailType": "", "Source": "ministack.verify"},
     f"1 validation error detected: Value '' {_EB_DETAIL_TYPE}: "
     "Member must have length greater than or equal to 1"),
    ({"DetailType": "dt", "Source": ""},
     f"2 validation errors detected: Value '' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}; Value '' {_EB_SOURCE}: "
     "Member must have length greater than or equal to 1"),
    ({"DetailType": "", "Source": "aws.verify"},
     f"2 validation errors detected: Value '' {_EB_DETAIL_TYPE}: "
     f"Member must have length greater than or equal to 1; Value 'aws.verify' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ({"Source": "ministack.verify"},
     f"1 validation error detected: Value null {_EB_DETAIL_TYPE}: Member must not be null"),
    ({"DetailType": "dt"},
     f"1 validation error detected: Value null {_EB_SOURCE}: Member must not be null"),
    ({"DetailType": _EMOJI * 129, "Source": "ministack.verify"},
     f"1 validation error detected: Value '{_EMOJI * 129}' {_EB_DETAIL_TYPE}: "
     "Member must have length less than or equal to 128"),
], ids=["aws-prefix", "aws-dot", "bang", "leading-space", "dollar-no-path", "detail-type-129",
        "source-257", "detail-type-empty", "source-empty", "detail-type-empty-and-aws",
        "detail-type-null", "source-null", "detail-type-129-emoji"])
def test_scheduler_eventbridge_parameters_validation(scheduler_raw, params, message):
    """Real AWS (us-east-1, #2466 r1 v1, r2 v4/v7/v8, r3 w5..w10/w12/w13, r7 d2): CreateSchedule checks
    Target.EventBridgeParameters and aggregates the errors."""
    name = f"ebp-bad-{_uid()}"
    with pytest.raises(ClientError) as exc:
        _eb_schedule(scheduler_raw, name, _eb_target(**params))
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"]["Code"] == "ValidationException"
    assert exc.value.response["Error"]["Message"] == message


@pytest.mark.parametrize("source, detail_type", [
    ("$.detail.src", "dt"), ("AWS.verify", "dt"), ("aws", "dt"), ("a!b", "dt"), ("d" * 256, "d" * 128),
    ("ministack.verify", _EMOJI * 128),
], ids=["json-path", "upper-aws", "aws-no-dot", "bang-inside", "max-lengths", "detail-type-128-emoji"])
def test_scheduler_eventbridge_parameters_accepted(scheduler, source, detail_type):
    """Real AWS (us-east-1, #2466 r1 v3, r2 v5/v6, r3 w4/w11, r7 d1): these EventBridgeParameters are accepted;
    DetailType length counts code points."""
    name = f"ebp-ok-{_uid()}"
    _eb_schedule(scheduler, name, _eb_target(DetailType=detail_type, Source=source))
    try:
        got = scheduler.get_schedule(Name=name)["Target"]["EventBridgeParameters"]
        assert got == {"DetailType": detail_type, "Source": source}
    finally:
        scheduler.delete_schedule(Name=name)


def test_scheduler_eventbridge_parameters_checked_before_lookups(scheduler, scheduler_raw):
    """Real AWS (us-east-1, #2466 r2 u1, r3 w1/w2/w3/w14): an aws. Source is refused before the
    conflict, missing schedule and missing group checks, for any target, and an update leaves
    the schedule unchanged."""
    message = (f"1 validation error detected: Value 'aws.verify' {_EB_SOURCE}: "
               f"Member must satisfy regular expression pattern: {_EB_PATTERN}")
    bad = _eb_target(DetailType="dt", Source="aws.verify")
    name = f"ebp-order-{_uid()}"
    _eb_schedule(scheduler, name, _eb_target(DetailType="dt", Source="ministack.verify"))
    common = {"ScheduleExpression": "at(2030-01-01T00:00:00)", "FlexibleTimeWindow": {"Mode": "OFF"}}
    calls = [
        lambda: _eb_schedule(scheduler_raw, name, bad),
        lambda: scheduler_raw.update_schedule(Name=name, Target=bad, **common),
        lambda: scheduler_raw.update_schedule(Name=f"ebp-missing-{_uid()}", Target=bad, **common),
        lambda: _eb_schedule(scheduler_raw, f"ebp-g-{_uid()}", bad, GroupName=f"ebp-nogroup-{_uid()}"),
        lambda: _eb_schedule(scheduler_raw, f"ebp-q-{_uid()}",
                             {**bad, "Arn": "arn:aws:sqs:us-east-1:000000000000:q"}),
    ]
    try:
        for call in calls:
            with pytest.raises(ClientError) as exc:
                call()
            assert exc.value.response["Error"]["Code"] == "ValidationException"
            assert exc.value.response["Error"]["Message"] == message
        got = scheduler.get_schedule(Name=name)["Target"]["EventBridgeParameters"]
        assert got == {"DetailType": "dt", "Source": "ministack.verify"}
    finally:
        scheduler.delete_schedule(Name=name)


def test_scheduler_event_bus_target_envelope(scheduler):
    """Real AWS (us-east-1, #2466 r1 f1/f2, r2 f3/f4): an event bus target publishes with no
    resources, Input as the detail or {} without it, and publishes nothing without
    EventBridgeParameters."""
    import datetime as _dt
    import json as _json

    kw = dict(endpoint_url=ENDPOINT, aws_access_key_id="test", aws_secret_access_key="test", region_name=REGION)
    sqs, events = boto3.client("sqs", **kw), boto3.client("events", **kw)
    account = boto3.client("sts", **kw).get_caller_identity()["Account"]
    bus = f"sched-env-{_uid()}"
    bus_arn = events.create_event_bus(Name=bus)["EventBusArn"]
    q_url = sqs.create_queue(QueueName=f"sched-env-q-{_uid()}")["QueueUrl"]
    q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    events.put_rule(Name="all", EventBusName=bus, EventPattern=_json.dumps({"account": [account]}))
    events.put_targets(Rule="all", EventBusName=bus, Targets=[{"Id": "q", "Arn": q_arn}])
    past = (_dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%S")
    role = "arn:aws:iam::000000000000:role/r"
    ebp = {"EventBridgeParameters": {"DetailType": "verify-detail-type", "Source": "ministack.verify"}}
    targets = {
        "f1": {"Arn": bus_arn, "RoleArn": role, **ebp, "Input": _json.dumps({"run": "f1", "n": 1})},
        "f2": {"Arn": bus_arn, "RoleArn": role, **ebp},
        "f3": {"Arn": bus_arn, "RoleArn": role, "Input": _json.dumps({"run": "f3"})},
        "f4": {"Arn": bus_arn, "RoleArn": role},
    }
    names = {k: f"env-{k}-{_uid()}" for k in targets}
    for k, target in targets.items():
        scheduler.create_schedule(Name=names[k], ScheduleExpression=f"at({past})",
                                  FlexibleTimeWindow={"Mode": "OFF"}, Target=target)
    try:
        received, deadline = [], time.time() + 25
        while time.time() < deadline and len(received) < 2:
            msgs = sqs.receive_message(QueueUrl=q_url, WaitTimeSeconds=1, MaxNumberOfMessages=10).get("Messages", [])
            received += [_json.loads(m["Body"]) for m in msgs]
        # f1..f4 fire in the same sweep; give it a moment for anything extra to land.
        received += [_json.loads(m["Body"]) for m in
                     sqs.receive_message(QueueUrl=q_url, WaitTimeSeconds=2, MaxNumberOfMessages=10).get("Messages", [])]
        got = sorted(((e["source"], e["detail-type"], _json.dumps(e["detail"], sort_keys=True), e["resources"])
                      for e in received), key=lambda t: t[2])
        assert got == [
            ("ministack.verify", "verify-detail-type", '{"n": 1, "run": "f1"}', []),
            ("ministack.verify", "verify-detail-type", "{}", []),
        ]
    finally:
        for name in names.values():
            try:
                scheduler.delete_schedule(Name=name)
            except ClientError:
                pass
        events.remove_targets(Rule="all", EventBusName=bus, Ids=["q"])
        events.delete_rule(Name="all", EventBusName=bus)
        events.delete_event_bus(Name=bus)
        sqs.delete_queue(QueueUrl=q_url)


def _create_raw_eb(client, name, eb_params_json, op="CreateSchedule"):
    """CreateSchedule (or UpdateSchedule) whose Target.EventBridgeParameters is the raw JSON text given."""
    import uuid as _uuid

    body = ('{"ScheduleExpression": "at(2030-01-01T00:00:00)", "FlexibleTimeWindow": {"Mode": "OFF"}, '
            f'"ClientToken": "{_uuid.uuid4().hex}", "Target": {{"Arn": '
            '"arn:aws:events:us-east-1:000000000000:event-bus/default", '
            f'"RoleArn": "arn:aws:iam::000000000000:role/r", "EventBridgeParameters": {eb_params_json}}}}}')

    def override(params, **_):
        params["body"] = body.encode("utf-8")

    event = f"before-call.scheduler.{op}"
    call = client.create_schedule if op == "CreateSchedule" else client.update_schedule
    client.meta.events.register(event, override)
    try:
        return call(Name=name, ScheduleExpression="at(2030-01-01T00:00:00)",
                    FlexibleTimeWindow={"Mode": "OFF"}, Target={"Arn": "x", "RoleArn": "x"})
    finally:
        client.meta.events.unregister(event, override)


_SRC = '"Source": "ministack.verify"'


@pytest.mark.parametrize("eb_json, code, message", [
    ('{"DetailType": 5, %s}' % _SRC, "SerializationException", "NUMBER_VALUE can not be converted to a String"),
    ('{"DetailType": 1.5, %s}' % _SRC, "SerializationException", "NUMBER_VALUE can not be converted to a String"),
    ('{"DetailType": "dt", "Source": true}', "SerializationException", "TRUE_VALUE can not be converted to a String"),
    ('{"DetailType": false, %s}' % _SRC, "SerializationException", "FALSE_VALUE can not be converted to a String"),
    ('{"DetailType": {}, %s}' % _SRC, "SerializationException", "Start of structure or map found where not expected."),
    ('{"DetailType": [], %s}' % _SRC, "SerializationException", "Start of list found where not expected"),
    ('{"DetailType": "", "Source": 7}', "SerializationException", "NUMBER_VALUE can not be converted to a String"),
    ('{"Source": true, "DetailType": 5}', "SerializationException", "NUMBER_VALUE can not be converted to a String"),
    ('"str"', "SerializationException", "Expected null"),
    ("5", "SerializationException", "Expected null"),
    ("1.5", "SerializationException", "Expected null"),
    ("true", "SerializationException", "Expected null"),
    ("false", "SerializationException", "Expected null"),
    ("[]", "SerializationException", "Start of list found where not expected"),
    ("{}", "ValidationException",
     f"2 validation errors detected: Value null {_EB_DETAIL_TYPE}: Member must not be null; "
     f"Value null {_EB_SOURCE}: Member must not be null"),
    ('{"DetailType": null, %s}' % _SRC, "ValidationException",
     f"1 validation error detected: Value null {_EB_DETAIL_TYPE}: Member must not be null"),
    ('{"DetailType": "dt", "Source": "aws.%s"}' % ("a" * 253), "ValidationException",
     f"2 validation errors detected: Value 'aws.{'a' * 253}' {_EB_SOURCE}: Member must satisfy regular "
     f"expression pattern: {_EB_PATTERN}; Value 'aws.{'a' * 253}' {_EB_SOURCE}: "
     "Member must have length less than or equal to 256"),
    ('{"DetailType": "dt", "Source": "$.\\u00e9"}', "ValidationException",
     f"1 validation error detected: Value '$.é' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
    ('{"DetailType": "dt", "Source": "%s"}' % ("\\u00e9" * 129 + "a"), "ValidationException",
     f"1 validation error detected: Value '{chr(0xe9) * 129}a' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}"),
] + [
    ('{"DetailType": "dt", "Source": "a%sb"}' % esc, "ValidationException",
     f"1 validation error detected: Value 'a{char}b' {_EB_SOURCE}: "
     f"Member must satisfy regular expression pattern: {_EB_PATTERN}")
    for esc, char in (("\\r", "\r"), ("\\n", "\n"), ("\\r\\n", "\r\n"), ("\\u0085", "\u0085"), ("\\u2028", "\u2028"),
                      ("\\u2029", "\u2029"))
], ids=["detail-type-int", "detail-type-float", "source-true", "detail-type-false", "detail-type-object",
        "detail-type-list", "type-before-validation", "detail-type-reported-first", "params-string",
        "params-number", "params-float", "params-true", "params-false", "params-list", "params-empty", "detail-type-explicit-null",
        "pattern-before-length", "json-path-non-ascii", "non-ascii-first",
        "cr", "lf", "crlf", "nel", "line-separator", "paragraph-separator"])
def test_scheduler_eventbridge_parameters_raw_json(scheduler_raw, eb_json, code, message):
    """Real AWS (us-east-1, #2466 r4 x1..x7/x9..x13, r5 y3..y10/y12..y14, r6 z6/z8): a member of the wrong JSON
    type is a SerializationException before validation; Source's "." stops at Java line terminators."""
    with pytest.raises(ClientError) as exc:
        _create_raw_eb(scheduler_raw, f"ebp-raw-{_uid()}", eb_json)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert exc.value.response["Error"]["Code"] == code
    assert exc.value.response["Error"]["Message"] == message


@pytest.mark.parametrize("eb_json", [
    "null",
    '{"DetailType": "dt", "Source": "a\\u00e9"}',
    '{"DetailType": "dt", "Source": "a\\u000bb"}',
    '{"DetailType": "dt", "Source": "a%s"}' % ("\\ud83d\\ude00" * 128),
    '{"DetailType": "dt", "Source": "$"}',
], ids=["params-null", "non-ascii-after-first", "vertical-tab", "257-utf16-units", "dollar-alone"])
def test_scheduler_eventbridge_parameters_raw_json_accepted(scheduler, scheduler_raw, eb_json):
    """Real AWS (us-east-1, #2466 r5 y1/y2/y11/y15, r6 z7): these are accepted; Source length counts code points."""
    name = f"ebp-raw-ok-{_uid()}"
    _create_raw_eb(scheduler_raw, name, eb_json)
    scheduler.delete_schedule(Name=name)


@pytest.mark.parametrize("eb_json, code, message", [
    ('{"DetailType": 5, %s}' % _SRC, "SerializationException", "NUMBER_VALUE can not be converted to a String"),
    ("[]", "SerializationException", "Start of list found where not expected"),
    ('"str"', "SerializationException", "Expected null"),
    ("{}", "ValidationException",
     f"2 validation errors detected: Value null {_EB_DETAIL_TYPE}: Member must not be null; "
     f"Value null {_EB_SOURCE}: Member must not be null"),
], ids=["detail-type-int", "params-list", "params-string", "params-empty"])
def test_scheduler_update_eventbridge_parameters_raw_json(scheduler, scheduler_raw, eb_json, code, message):
    """Real AWS (us-east-1, #2466 r6 z1..z4): UpdateSchedule answers the same errors and keeps the schedule."""
    name = f"ebp-upd-{_uid()}"
    _create_raw_eb(scheduler_raw, name, '{"DetailType": "dt", %s}' % _SRC)
    try:
        with pytest.raises(ClientError) as exc:
            _create_raw_eb(scheduler_raw, name, eb_json, op="UpdateSchedule")
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert exc.value.response["Error"]["Code"] == code
        assert exc.value.response["Error"]["Message"] == message
        got = scheduler.get_schedule(Name=name)["Target"]["EventBridgeParameters"]
        assert got == {"DetailType": "dt", "Source": "ministack.verify"}
    finally:
        scheduler.delete_schedule(Name=name)
