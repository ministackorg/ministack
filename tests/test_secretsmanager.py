import json
import os
import time
import uuid as _uuid_mod

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import inprocess_iam_user, routed_request


def _regional_sm(region_name):
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    return boto3.client(
        "secretsmanager",
        endpoint_url=endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region_name,
        config=Config(region_name=region_name, retries={"mode": "standard"}),
    )


def test_secretsmanager_resource_policy(sm):
    sm.create_secret(Name="sm-pol-sec", SecretString="secret-val")
    policy = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": "secretsmanager:GetSecretValue",
                    "Resource": "*",
                }
            ],
        }
    )
    sm.put_resource_policy(SecretId="sm-pol-sec", ResourcePolicy=policy)
    resp = sm.get_resource_policy(SecretId="sm-pol-sec")
    assert resp["Name"] == "sm-pol-sec"
    assert "ResourcePolicy" in resp
    sm.delete_resource_policy(SecretId="sm-pol-sec")

def test_secretsmanager_validate_resource_policy(sm):
    policy = json.dumps({"Version": "2012-10-17", "Statement": []})
    resp = sm.validate_resource_policy(ResourcePolicy=policy)
    assert resp["PolicyValidationPassed"] is True

def test_secretsmanager_rotate_secret(sm):
    """RotateSecret records the rotation; the value changes only when the function rotates it."""
    sm.create_secret(Name="rotate-test-v39", SecretString="original")
    resp = sm.rotate_secret(
        SecretId="rotate-test-v39",
        RotationLambdaARN="arn:aws:lambda:us-east-1:000000000000:function:rotator",
        RotationRules={"AutomaticallyAfterDays": 30},
    )
    assert "VersionId" in resp
    desc = sm.describe_secret(SecretId="rotate-test-v39")
    assert desc["RotationEnabled"] is True
    assert desc["RotationLambdaARN"] == "arn:aws:lambda:us-east-1:000000000000:function:rotator"
    current = sm.get_secret_value(SecretId="rotate-test-v39", VersionStage="AWSCURRENT")
    assert current["SecretString"] == "original"
    sm.delete_secret(SecretId="rotate-test-v39", ForceDeleteWithoutRecovery=True)

# Migrated from test_secrets.py
def test_secretsmanager_create_get(sm):
    sm.create_secret(Name="test-secret-1", SecretString='{"user":"admin"}')
    resp = sm.get_secret_value(SecretId="test-secret-1")
    assert json.loads(resp["SecretString"])["user"] == "admin"


def test_secretsmanager_secrets_are_region_scoped_by_name(sm):
    name = f"sm-region-scope-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")

    east_arn = sm.create_secret(Name=name, SecretString="east")["ARN"]
    west_arn = west.create_secret(Name=name, SecretString="west")["ARN"]

    assert east_arn.startswith("arn:aws:secretsmanager:us-east-1:000000000000:secret:")
    assert west_arn.startswith("arn:aws:secretsmanager:us-west-2:000000000000:secret:")
    assert sm.get_secret_value(SecretId=name)["SecretString"] == "east"
    assert west.get_secret_value(SecretId=name)["SecretString"] == "west"

    east_names = {entry["Name"] for entry in sm.list_secrets()["SecretList"]}
    west_names = {entry["Name"] for entry in west.list_secrets()["SecretList"]}
    assert name in east_names
    assert name in west_names

    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId=west_arn)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_resource_policies_are_region_scoped(sm):
    name = f"sm-region-policy-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="east")
    west.create_secret(Name=name, SecretString="west")

    east_policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Sid": "east"}]})
    west_policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Sid": "west"}]})
    sm.put_resource_policy(SecretId=name, ResourcePolicy=east_policy)
    west.put_resource_policy(SecretId=name, ResourcePolicy=west_policy)

    assert sm.get_resource_policy(SecretId=name)["ResourcePolicy"] == east_policy
    assert west.get_resource_policy(SecretId=name)["ResourcePolicy"] == west_policy


def test_secretsmanager_replicate_secret_to_regions_creates_target_region_secret(sm):
    name = f"sm-region-replica-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")

    east_arn = sm.create_secret(Name=name, SecretString="primary")["ARN"]
    resp = sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2", "KmsKeyId": "alias/west-key"}],
    )
    assert resp["ARN"] == east_arn
    assert resp["ReplicationStatus"] == [{
        "Region": "us-west-2",
        "Status": "InSync",
        "StatusMessage": "Replication succeeded (stub).",
        "KmsKeyId": "alias/west-key",
    }]

    replica_value = west.get_secret_value(SecretId=name)
    assert replica_value["SecretString"] == "primary"
    assert replica_value["ARN"].startswith(
        "arn:aws:secretsmanager:us-west-2:000000000000:secret:"
    )
    assert west.describe_secret(SecretId=name)["KmsKeyId"] == "alias/west-key"
    replica_description = west.describe_secret(SecretId=name)
    assert replica_description["PrimaryRegion"] == "us-east-1"
    replica_entries = {
        entry["Name"]: entry
        for entry in west.list_secrets()["SecretList"]
    }
    assert replica_entries[name]["PrimaryRegion"] == "us-east-1"


def test_secretsmanager_replicate_secret_to_regions_requires_force_for_existing_target(sm):
    name = f"sm-region-replica-conflict-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    west.create_secret(Name=name, SecretString="independent")

    with pytest.raises(ClientError) as exc:
        sm.replicate_secret_to_regions(
            SecretId=name,
            AddReplicaRegions=[{"Region": "us-west-2"}],
        )
    assert exc.value.response["Error"]["Code"] == "ResourceExistsException"
    assert west.get_secret_value(SecretId=name)["SecretString"] == "independent"

    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
        ForceOverwriteReplicaSecret=True,
    )
    assert west.get_secret_value(SecretId=name)["SecretString"] == "primary"


def test_secretsmanager_replicate_secret_to_regions_rejects_source_region(sm):
    name = f"sm-region-replica-source-{_uuid_mod.uuid4().hex[:8]}"
    sm.create_secret(Name=name, SecretString="primary")

    with pytest.raises(ClientError) as exc:
        sm.replicate_secret_to_regions(
            SecretId=name,
            AddReplicaRegions=[{"Region": "us-east-1"}],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert "ReplicationStatus" not in sm.describe_secret(SecretId=name)


def test_secretsmanager_replicate_secret_to_regions_does_not_partially_write(sm):
    name = f"sm-region-replica-partial-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")

    with pytest.raises(ClientError) as exc:
        sm.replicate_secret_to_regions(
            SecretId=name,
            AddReplicaRegions=[
                {"Region": "us-west-2"},
                {"Region": "us-east-1"},
            ],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert "ReplicationStatus" not in sm.describe_secret(SecretId=name)
    with pytest.raises(ClientError) as missing:
        west.get_secret_value(SecretId=name)
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_replicate_secret_to_regions_does_not_copy_primary_kms(sm):
    name = f"sm-region-replica-kms-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary", KmsKeyId="alias/source-key")

    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    assert "KmsKeyId" not in west.describe_secret(SecretId=name)


def test_secretsmanager_replicated_secret_versions_stay_in_sync(sm):
    name = f"sm-region-replica-sync-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    sm.update_secret(SecretId=name, SecretString="updated")
    assert west.get_secret_value(SecretId=name)["SecretString"] == "updated"

    sm.put_secret_value(SecretId=name, SecretString="put-value")
    assert west.get_secret_value(SecretId=name)["SecretString"] == "put-value"

    token = _uuid_mod.uuid4().hex
    sm.put_secret_value(SecretId=name, SecretString="tokened", ClientRequestToken=token)
    replica_stages = west.describe_secret(SecretId=name)["VersionIdsToStages"]
    assert replica_stages[token] == ["AWSCURRENT"]


def _unvalidated_sm(region_name="us-east-1"):
    """A client that lets malformed members reach the server, as the raw-wire captures did."""
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")
    return boto3.client(
        "secretsmanager",
        endpoint_url=endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region_name,
        config=Config(region_name=region_name, parameter_validation=False),
    )


def _code(exc):
    return exc.value.response["Error"]["Code"]


def test_secretsmanager_remove_regions_from_replication(sm):
    # Shapes and errors captured against real AWS (us-east-2 primary, us-west-2 and us-east-1 replicas).
    name = f"sm-region-replica-remove-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}, {"Region": "eu-west-1"}],
    )

    # A valid region that was never a replica is a no-op that returns the remaining statuses.
    resp = sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-1"])
    assert sorted(s["Region"] for s in resp["ReplicationStatus"]) == ["eu-west-1", "us-west-2"]

    resp = sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])
    assert [s["Region"] for s in resp["ReplicationStatus"]] == ["eu-west-1"]
    with pytest.raises(ClientError) as exc:
        west.get_secret_value(SecretId=name)
    assert _code(exc) == "ResourceNotFoundException"

    resp = sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["eu-west-1", "eu-west-1"])
    assert resp["ReplicationStatus"] == []
    assert "ReplicationStatus" not in sm.describe_secret(SecretId=name)
    # Repeating the call is not an error, and the primary can now be deleted.
    assert sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])["ReplicationStatus"] == []
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_remove_regions_from_replication_errors(sm):
    name = f"sm-region-replica-remove-err-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])

    with pytest.raises(ClientError) as exc:
        sm.remove_regions_from_replication(SecretId=f"{name}-nope", RemoveReplicaRegions=["us-west-2"])
    assert _code(exc) == "ResourceNotFoundException"
    # An unknown secret is reported before an invalid region.
    with pytest.raises(ClientError) as exc:
        sm.remove_regions_from_replication(SecretId=f"{name}-nope", RemoveReplicaRegions=["us-east-1"])
    assert _code(exc) == "ResourceNotFoundException"

    # The primary's own region, or a name that is not a region, fails the whole request.
    for bad in ("us-east-1", "xx-nowhere-9", "us-gov-west-1", "us-east-3"):
        with pytest.raises(ClientError) as exc:
            sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2", bad])
        assert _code(exc) == "InvalidParameterException"
        assert exc.value.response["Error"]["Message"] == "Invalid replica region."
        assert west.get_secret_value(SecretId=name)["SecretString"] == "primary"

    # Called in the replica's region.
    with pytest.raises(ClientError) as exc:
        west.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-east-1"])
    assert _code(exc) == "InvalidParameterException"
    assert "replica secret" in exc.value.response["Error"]["Message"]


def test_secretsmanager_replication_actions_validate_the_request(sm):
    raw = _unvalidated_sm()
    pattern = (
        "Member must satisfy constraint: [Member must have length less than or equal to 128, "
        "Member must have length greater than or equal to 1, "
        "Member must satisfy regular expression pattern: ^([a-z]+-)+\\d+$]"
    )

    def message(**kwargs):
        with pytest.raises(ClientError) as exc:
            raw.remove_regions_from_replication(**kwargs)
        assert _code(exc) == "ValidationException"
        return exc.value.response["Error"]["Message"]

    null = "Member must not be null"
    assert message() == (
        "2 validation errors detected: "
        f"Value null at 'removeReplicaRegions' failed to satisfy constraint: {null}; "
        f"Value null at 'secretId' failed to satisfy constraint: {null}"
    )
    assert message(SecretId="s", RemoveReplicaRegions=[]) == (
        "1 validation error detected: Value '[]' at 'removeReplicaRegions' failed to satisfy constraint: "
        "Member must have length greater than or equal to 1"
    )
    assert message(RemoveReplicaRegions=["US-WEST-2", "us-west-2"]) == (
        "2 validation errors detected: Value '[US-WEST-2, us-west-2]' at 'removeReplicaRegions' failed to "
        f"satisfy constraint: {pattern}; Value null at 'secretId' failed to satisfy constraint: {null}"
    )
    assert "us-west-2\n" in message(SecretId="s", RemoveReplicaRegions=["us-west-2\n"])
    assert "[us-west-\uff12]" in message(SecretId="s", RemoveReplicaRegions=["us-west-\uff12"])
    long_region = "a-" * 70 + "1"
    assert f"Value '[{long_region[:63]} ...'" in message(SecretId="s", RemoveReplicaRegions=[long_region])

    # A SecretId that is not a name or ARN wins over the member errors.
    invalid_name = (
        "Invalid name. Must be a valid name containing alphanumeric characters, or any of the following: -/_+=.@!"
    )
    for secret_id in ("", "a b", "bad#name", "a:b", "x" * 513, "arn:aws:secretsmanager:us-east-2:"):
        assert message(SecretId=secret_id, RemoveReplicaRegions=[]) == invalid_name
        with pytest.raises(ClientError) as exc:
            raw.stop_replication_to_replica(SecretId=secret_id)
        assert exc.value.response["Error"]["Message"] == invalid_name
    for secret_id in ("a!b", "x" * 512):
        with pytest.raises(ClientError) as exc:
            raw.stop_replication_to_replica(SecretId=secret_id)
        assert _code(exc) == "ResourceNotFoundException"

    with pytest.raises(ClientError) as exc:
        raw.remove_regions_from_replication(SecretId="x" * 1025, RemoveReplicaRegions=["us-west-2"])
    assert _code(exc) == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "SecretId exceeds size limit."

    with pytest.raises(ClientError) as exc:
        raw.stop_replication_to_replica()
    assert exc.value.response["Error"]["Message"] == (
        f"1 validation error detected: Value null at 'secretId' failed to satisfy constraint: {null}"
    )


def test_secretsmanager_replication_actions_refuse_wrong_wire_types_and_foreign_arns(sm):
    raw = _unvalidated_sm()
    for value, message in (
        (5, "NUMBER_VALUE can not be converted to a String"),
        (1.5, "NUMBER_VALUE can not be converted to a String"),
        (True, "TRUE_VALUE can not be converted to a String"),
        (False, "FALSE_VALUE can not be converted to a String"),
        (["a"], "Start of list found where not expected"),
        ({"a": 1}, "Start of structure or map found where not expected."),
    ):
        # With AUTH=true the IAM resource lookup runs first and fails on a non-string SecretId for every
        # Secrets Manager action (existing behavior), so the scalar case is checked only without it.
        if os.environ.get("AUTH", "false").lower() != "true":
            with pytest.raises(ClientError) as exc:
                raw.stop_replication_to_replica(SecretId=value)
            assert _code(exc) == "SerializationException"
            assert exc.value.response["Error"]["Message"] == message
        # It is reported before any other check, as the first bad member.
        with pytest.raises(ClientError) as exc:
            raw.remove_regions_from_replication(SecretId="bad#", RemoveReplicaRegions=["BAD", value])
        assert exc.value.response["Error"]["Message"] == message

    # The region list is read before SecretId.
    if os.environ.get("AUTH", "false").lower() != "true":
        with pytest.raises(ClientError) as exc:
            raw.remove_regions_from_replication(SecretId=["a"], RemoveReplicaRegions=[5])
        assert exc.value.response["Error"]["Message"] == "NUMBER_VALUE can not be converted to a String"

    # Only a Secrets Manager secret ARN is an ARN; any partition is well-formed and simply not found.
    invalid = "Invalid name."
    for arn in (
        "arn:aws:s3:::x",
        "arn:aws:secretsmanager:us-east-2:000000000000:secret:",
        "arn:aws:secretsmanager:us-east-2:000000000000:other:x",
        "arn:", "arn:aws", "ARN:aws:secretsmanager:us-east-2:000000000000:secret:x",
    ):
        with pytest.raises(ClientError) as exc:
            raw.stop_replication_to_replica(SecretId=arn)
        assert _code(exc) == "ValidationException"
        assert exc.value.response["Error"]["Message"].startswith(invalid)
    for arn in (
        "arn:aws-cn:secretsmanager:cn-north-1:000000000000:secret:x",
        "arn:aws:secretsmanager:eu-west-1:000000000000:secret:x-AbCdEf",
    ):
        with pytest.raises(ClientError) as exc:
            raw.stop_replication_to_replica(SecretId=arn)
        assert _code(exc) == "ResourceNotFoundException"

    # A long list value is cut at 64 characters, a value of exactly 64 is shown whole.
    with pytest.raises(ClientError) as exc:
        raw.remove_regions_from_replication(SecretId="s", RemoveReplicaRegions=["A" * 62])
    assert f"Value '[{'A' * 62}]' at" in exc.value.response["Error"]["Message"]
    with pytest.raises(ClientError) as exc:
        raw.remove_regions_from_replication(SecretId="s", RemoveReplicaRegions=["A" * 63])
    assert f"Value '[{'A' * 63} ...' at" in exc.value.response["Error"]["Message"]


def test_secretsmanager_refuses_a_request_that_is_not_one_json_object():
    # Captured on every action tried (ListSecrets, DescribeSecret, DeleteSecret, ...): the same refusal.
    from ministack.services import secretsmanager as _sm

    async def call(body):
        headers = {"x-amz-target": "secretsmanager.ListSecrets"}
        return await _sm.handle_request("POST", "/", headers, body, {})

    import asyncio

    for body in (b"", b"  ", b"not json", b'"x"', b"null", b"5", b"true", b"{} x", b'{"SecretId":',
                 "\ufeff{}".encode("utf-8"), b"\xff\xfe{}", b'{"a":NaN}', b"{'a':1}", b'{"a":1,}'):
        status, headers, payload = asyncio.run(call(body))
        assert status == 400, body
        assert json.loads(payload) == {"__type": "SerializationException"}, body
        assert headers["Content-Type"] == "application/x-amz-json-1.1"
        assert "x-amzn-errortype" not in headers
    for body in (b"[]", b"[{}]"):
        status, _, payload = asyncio.run(call(body))
        assert status == 400
        assert json.loads(payload) == {
            "__type": "SerializationException", "Message": "Start of list found where not expected",
        }
    assert asyncio.run(call(b"{}"))[0] == 200
    # Surrounding whitespace is fine, and a stray invalid byte inside a string is not a parse error.
    assert asyncio.run(call(b" {}\n"))[0] == 200
    assert asyncio.run(call(b'{"MaxResults":1,"Filters":[{"Key":"name","Values":["\xe9"]}]}'))[0] == 200


def test_secretsmanager_remove_regions_leaves_a_stopped_replica_alone_and_touches_the_primary(sm):
    # Captured: a stopped replica is a secret of its own, so removing its region from the primary keeps it.
    name = f"sm-region-replica-stopped-remove-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])
    primary_changed = sm.describe_secret(SecretId=name)["LastChangedDate"]
    replica_changed = west.describe_secret(SecretId=name)["LastChangedDate"]

    time.sleep(1.1)
    west.stop_replication_to_replica(SecretId=name)
    assert west.describe_secret(SecretId=name)["LastChangedDate"] > replica_changed
    assert sm.describe_secret(SecretId=name)["LastChangedDate"] == primary_changed

    time.sleep(1.1)
    assert sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"]) \
        ["ReplicationStatus"] == []
    assert west.get_secret_value(SecretId=name)["SecretString"] == "primary"
    west.put_secret_value(SecretId=name, SecretString="still-here")
    after_remove = sm.describe_secret(SecretId=name)["LastChangedDate"]
    assert after_remove > primary_changed

    # Even a call that removes nothing moves it.
    time.sleep(1.1)
    sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])
    assert sm.describe_secret(SecretId=name)["LastChangedDate"] > after_remove

    west.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_remove_regions_from_replication_allows_a_deleted_primary_and_partial_arn(sm):
    name = f"sm-region-replica-remove-id-{_uuid_mod.uuid4().hex[:8]}"
    arn = sm.create_secret(Name=name, SecretString="primary")["ARN"]
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])
    partial_arn = arn.rsplit("-", 1)[0]
    assert sm.remove_regions_from_replication(
        SecretId=partial_arn, RemoveReplicaRegions=["us-west-2"],
    )["ReplicationStatus"] == []
    # A secret scheduled for deletion still answers.
    sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)
    assert sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])["ARN"] == arn
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_stop_replication_to_replica(sm):
    name = f"sm-region-replica-stop-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])

    # On the primary, which still replicates.
    with pytest.raises(ClientError) as exc:
        sm.stop_replication_to_replica(SecretId=name)
    assert _code(exc) == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == (
        "Operation not permitted on a primary secret. Call must be made in replica secret's region."
    )

    replica_arn = west.describe_secret(SecretId=name)["ARN"]
    assert west.stop_replication_to_replica(SecretId=name)["ARN"] == replica_arn

    # The replica is a standalone secret: no PrimaryRegion, writable, and no longer synced.
    assert "PrimaryRegion" not in west.describe_secret(SecretId=name)
    west.put_secret_value(SecretId=name, SecretString="west-v2")
    sm.put_secret_value(SecretId=name, SecretString="east-v2")
    assert west.get_secret_value(SecretId=name)["SecretString"] == "west-v2"
    assert "ReplicationStatus" not in sm.describe_secret(SecretId=name)

    with pytest.raises(ClientError) as exc:
        west.stop_replication_to_replica(SecretId=name)
    assert exc.value.response["Error"]["Message"] == "Operation not permitted on a primary/standalone secret."

    west.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_stopped_replica_keeps_its_policy_and_stops_following_the_primary(sm):
    name = f"sm-region-replica-stop-policy-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])

    def policy(action):
        return json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::000000000000:root"},
                "Action": f"secretsmanager:{action}",
                "Resource": "*",
            }],
        })

    sm.put_resource_policy(SecretId=name, ResourcePolicy=policy("GetSecretValue"))
    assert "GetSecretValue" in west.get_resource_policy(SecretId=name)["ResourcePolicy"]

    west.stop_replication_to_replica(SecretId=name)
    assert "GetSecretValue" in west.get_resource_policy(SecretId=name)["ResourcePolicy"]
    sm.put_resource_policy(SecretId=name, ResourcePolicy=policy("DescribeSecret"))
    assert "GetSecretValue" in west.get_resource_policy(SecretId=name)["ResourcePolicy"]

    west.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_replica_rejects_direct_mutation(sm):
    name = f"sm-region-replica-readonly-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    with pytest.raises(ClientError) as exc:
        west.put_secret_value(SecretId=name, SecretString="west-only")
    assert exc.value.response["Error"]["Code"] == "InvalidRequestException"
    assert west.get_secret_value(SecretId=name)["SecretString"] == "primary"


def test_secretsmanager_primary_with_replicas_cannot_be_deleted(sm):
    # Captured against real AWS: every delete form is refused until the replicas are removed.
    name = f"sm-region-replica-delete-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    arn = sm.create_secret(Name=name, SecretString="primary")["ARN"]
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}, {"Region": "eu-west-1"}, {"Region": "ap-south-1"}],
    )
    # Listed alphabetically, whatever the order they were added in.
    expected = (
        f"You can't delete secret {arn} that still has replica regions [ap-south-1, eu-west-1, us-west-2]."
    )
    for kwargs in (
        {}, {"RecoveryWindowInDays": 7}, {"RecoveryWindowInDays": 30},
        {"ForceDeleteWithoutRecovery": True}, {"ForceDeleteWithoutRecovery": False},
    ):
        with pytest.raises(ClientError) as exc:
            sm.delete_secret(SecretId=name, **kwargs)
        assert _code(exc) == "InvalidParameterException"
        assert exc.value.response["Error"]["Message"] == expected
    with pytest.raises(ClientError) as exc:
        sm.delete_secret(SecretId=arn.rsplit("-", 1)[0], ForceDeleteWithoutRecovery=True)
    assert exc.value.response["Error"]["Message"] == expected
    assert west.get_secret_value(SecretId=name)["SecretString"] == "primary"

    # The request's own checks come first.
    with pytest.raises(ClientError) as exc:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True, RecoveryWindowInDays=7)
    assert "in conjunction with RecoveryWindowInDays" in exc.value.response["Error"]["Message"]
    with pytest.raises(ClientError) as exc:
        sm.delete_secret(SecretId=name, RecoveryWindowInDays=1)
    assert "between 7 and 30 days" in exc.value.response["Error"]["Message"]

    sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["eu-west-1", "ap-south-1"])
    with pytest.raises(ClientError) as exc:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    assert exc.value.response["Error"]["Message"].endswith("replica regions [us-west-2].")

    sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])
    sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)
    assert sm.describe_secret(SecretId=name)["DeletedDate"]
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_own_region_status_does_not_block_delete():
    # In process: a status entry naming the secret's own region (never a replica) is not a replica to remove.
    from ministack.services import secretsmanager as _sm

    name = f"sm-region-replica-own-status-{_uuid_mod.uuid4().hex[:8]}"
    _sm._create_secret({"Name": name, "SecretString": "primary"})
    try:
        secret = _sm._secrets.get(name)
        region = secret["ARN"].split(":")[3]
        secret["ReplicationStatus"] = [{"Region": region, "Status": "InSync"}]
        status, _, _ = _sm._delete_secret({"SecretId": name, "ForceDeleteWithoutRecovery": True})
        assert status == 200
        assert _sm._secrets.get(name) is None
    finally:
        _sm._secrets.pop(name, None)


def test_secretsmanager_replica_cannot_be_deleted_and_stopped_replica_can(sm):
    name = f"sm-region-replica-delete-replica-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    arn = sm.create_secret(Name=name, SecretString="primary")["ARN"]
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])
    refused = "Operation not permitted on a replica secret. Call must be made in primary secret's region."

    west_arn = arn.replace("us-east-1", "us-west-2")
    for secret_id, kwargs in (
        (name, {}), (name, {"RecoveryWindowInDays": 7}),
        (name, {"ForceDeleteWithoutRecovery": True}), (west_arn, {"ForceDeleteWithoutRecovery": True}),
    ):
        with pytest.raises(ClientError) as exc:
            west.delete_secret(SecretId=secret_id, **kwargs)
        assert _code(exc) == "InvalidParameterException"
        assert exc.value.response["Error"]["Message"] == refused
    # The request's own checks come first on a replica too.
    with pytest.raises(ClientError) as exc:
        west.delete_secret(SecretId=name, RecoveryWindowInDays=1)
    assert "between 7 and 30 days" in exc.value.response["Error"]["Message"]

    west.stop_replication_to_replica(SecretId=name)
    west.delete_secret(SecretId=name, RecoveryWindowInDays=7)
    assert west.describe_secret(SecretId=name)["DeletedDate"]
    # With no replicas left, the primary deletes on its own.
    sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)
    west.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_removed_replica_leaves_no_resource_policy_behind(sm):
    # A replica's ARN is the primary's with another region, so a policy left behind by the removal would
    # show up on the next replica made in that region.
    name = f"sm-region-replica-policy-delete-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])
    policy = json.dumps({"Version": "2012-10-17", "Statement": []})
    west.put_resource_policy(SecretId=name, ResourcePolicy=policy)
    assert "ResourcePolicy" in west.get_resource_policy(SecretId=name)

    sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])
    sm.replicate_secret_to_regions(SecretId=name, AddReplicaRegions=[{"Region": "us-west-2"}])

    assert "ResourcePolicy" not in west.get_resource_policy(SecretId=name)
    sm.remove_regions_from_replication(SecretId=name, RemoveReplicaRegions=["us-west-2"])
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)


def test_secretsmanager_replica_cannot_be_replicated(sm):
    name = f"sm-region-replica-chain-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    east_2 = _regional_sm("us-east-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    with pytest.raises(ClientError) as exc:
        west.replicate_secret_to_regions(
            SecretId=name,
            AddReplicaRegions=[{"Region": "us-east-2"}],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidRequestException"
    with pytest.raises(ClientError) as missing:
        east_2.get_secret_value(SecretId=name)
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_deleted_secret_cannot_be_replicated(sm):
    name = f"sm-region-replica-deleted-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)

    with pytest.raises(ClientError) as exc:
        sm.replicate_secret_to_regions(
            SecretId=name,
            AddReplicaRegions=[{"Region": "us-west-2"}],
        )
    assert exc.value.response["Error"]["Code"] == "InvalidRequestException"
    with pytest.raises(ClientError) as missing:
        west.get_secret_value(SecretId=name)
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_force_overwrite_removes_target_policy(sm):
    from ministack.services import secretsmanager as _sm

    name = f"sm-region-replica-overwrite-policy-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    old_west_arn = west.create_secret(Name=name, SecretString="independent")["ARN"]
    west.put_resource_policy(
        SecretId=name,
        ResourcePolicy=json.dumps({"Version": "2012-10-17", "Statement": []}),
    )

    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
        ForceOverwriteReplicaSecret=True,
    )

    assert _sm._resource_policies.get_scoped("000000000000", "us-west-2", old_west_arn) is None


def test_secretsmanager_replicate_secret_to_regions_copies_resource_policy(sm):
    name = f"sm-region-replica-policy-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Sid": "source"}]})
    sm.create_secret(Name=name, SecretString="primary")
    sm.put_resource_policy(SecretId=name, ResourcePolicy=policy)

    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    assert west.get_resource_policy(SecretId=name)["ResourcePolicy"] == policy


def test_secretsmanager_replica_resource_policy_stays_in_sync(sm):
    name = f"sm-region-replica-policy-sync-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    first_policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Sid": "first"}]})
    second_policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Sid": "second"}]})
    sm.put_resource_policy(SecretId=name, ResourcePolicy=first_policy)
    assert west.get_resource_policy(SecretId=name)["ResourcePolicy"] == first_policy

    sm.put_resource_policy(SecretId=name, ResourcePolicy=second_policy)
    assert west.get_resource_policy(SecretId=name)["ResourcePolicy"] == second_policy

    sm.delete_resource_policy(SecretId=name)
    assert "ResourcePolicy" not in west.get_resource_policy(SecretId=name)


def test_secretsmanager_replicate_secret_to_regions_preserves_replica_kms(sm):
    name = f"sm-region-replica-kms-repeat-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2", "KmsKeyId": "alias/west-key"}],
    )

    resp = sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )

    assert west.describe_secret(SecretId=name)["KmsKeyId"] == "alias/west-key"
    assert resp["ReplicationStatus"] == [{
        "Region": "us-west-2",
        "Status": "InSync",
        "StatusMessage": "Replication succeeded (stub).",
        "KmsKeyId": "alias/west-key",
    }]


def test_secretsmanager_force_overwrite_transfers_replica_ownership(sm):
    name = f"sm-region-replica-owner-{_uuid_mod.uuid4().hex[:8]}"
    east_2 = _regional_sm("us-east-2")
    west = _regional_sm("us-west-2")
    sm.create_secret(Name=name, SecretString="east-primary")
    east_2.create_secret(Name=name, SecretString="east2-primary")
    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
    )
    east_2.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
        ForceOverwriteReplicaSecret=True,
    )
    assert not sm.describe_secret(SecretId=name).get("ReplicationStatus")

    sm.update_secret(SecretId=name, SecretString="old-primary-update")
    assert west.get_secret_value(SecretId=name)["SecretString"] == "east2-primary"

    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    assert west.get_secret_value(SecretId=name)["SecretString"] == "east2-primary"

    east_2.update_secret(SecretId=name, SecretString="new-primary-update")
    assert west.get_secret_value(SecretId=name)["SecretString"] == "new-primary-update"


def test_secretsmanager_force_overwrite_cleans_up_overwritten_primary_replicas(sm):
    name = f"sm-region-replica-overwrite-primary-{_uuid_mod.uuid4().hex[:8]}"
    west = _regional_sm("us-west-2")
    eu_west_1 = _regional_sm("eu-west-1")
    sm.create_secret(Name=name, SecretString="east-primary")
    west.create_secret(Name=name, SecretString="west-primary")
    west.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "eu-west-1"}],
    )

    sm.replicate_secret_to_regions(
        SecretId=name,
        AddReplicaRegions=[{"Region": "us-west-2"}],
        ForceOverwriteReplicaSecret=True,
    )

    with pytest.raises(ClientError) as missing:
        eu_west_1.get_secret_value(SecretId=name)
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_self_region_replication_status_does_not_mark_primary_replica():
    from ministack.core.responses import get_region, set_request_region
    from ministack.services import secretsmanager as _sm

    original_region = get_region()
    name = f"sm-region-replica-self-status-{_uuid_mod.uuid4().hex[:8]}"
    _sm.reset()
    set_request_region("us-east-1")
    try:
        _sm._create_secret({"Name": name, "SecretString": "primary"})
        secret = _sm._secrets.get(name)
        secret["ReplicationStatus"] = [{
            "Region": "us-east-1",
            "Status": "InSync",
            "StatusMessage": "legacy self-region status",
        }]

        _sm._update_secret({"SecretId": name, "SecretString": "updated"})

        secret = _sm._secrets.get(name)
        assert "_PrimarySecretArn" not in secret
        status, _, body = _sm._describe_secret({"SecretId": name})
        assert status == 200
        assert "PrimaryRegion" not in json.loads(body)
        status, _, body = _sm._get_secret_value({"SecretId": name})
        assert status == 200
        assert json.loads(body)["SecretString"] == "updated"
    finally:
        _sm.reset()
        set_request_region(original_region)


def test_secretsmanager_update_list(sm):
    sm.create_secret(Name="test-secret-2", SecretString="original")
    sm.update_secret(SecretId="test-secret-2", SecretString="updated")
    resp = sm.get_secret_value(SecretId="test-secret-2")
    assert resp["SecretString"] == "updated"
    listed = sm.list_secrets()
    assert any(s["Name"] == "test-secret-2" for s in listed["SecretList"])

def test_secretsmanager_create_get_v2(sm):
    sm.create_secret(Name="sm-cg-v2", SecretString='{"user":"admin","pass":"s3cr3t"}')
    resp = sm.get_secret_value(SecretId="sm-cg-v2")
    parsed = json.loads(resp["SecretString"])
    assert parsed["user"] == "admin"
    assert parsed["pass"] == "s3cr3t"
    assert "VersionId" in resp
    assert "ARN" in resp

    sm.create_secret(Name="sm-cg-bin", SecretBinary=b"\x00\x01\x02")
    resp_bin = sm.get_secret_value(SecretId="sm-cg-bin")
    assert resp_bin["SecretBinary"] == b"\x00\x01\x02"

def test_secretsmanager_update_v2(sm):
    sm.create_secret(Name="sm-upd-v2", SecretString="original")
    sm.update_secret(SecretId="sm-upd-v2", SecretString="updated", Description="new desc")
    resp = sm.get_secret_value(SecretId="sm-upd-v2")
    assert resp["SecretString"] == "updated"
    desc = sm.describe_secret(SecretId="sm-upd-v2")
    assert desc["Description"] == "new desc"

def test_secretsmanager_list_v2(sm):
    sm.create_secret(Name="sm-list-a", SecretString="a")
    sm.create_secret(Name="sm-list-b", SecretString="b")
    listed = sm.list_secrets()
    names = [s["Name"] for s in listed["SecretList"]]
    assert "sm-list-a" in names
    assert "sm-list-b" in names

def test_secretsmanager_delete_v2(sm):
    sm.create_secret(Name="sm-del-v2", SecretString="gone")
    sm.delete_secret(SecretId="sm-del-v2", ForceDeleteWithoutRecovery=True)
    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId="sm-del-v2")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    # Real AWS sends `x-amzn-errortype` on JSON-protocol errors; Java/Go SDK v2 read it.
    assert exc.value.response["ResponseMetadata"]["HTTPHeaders"].get("x-amzn-errortype") == "ResourceNotFoundException"

def test_secretsmanager_delete_with_recovery(sm):
    sm.create_secret(Name="sm-del-rec", SecretString="recoverable")
    sm.delete_secret(SecretId="sm-del-rec", RecoveryWindowInDays=7)
    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId="sm-del-rec")
    assert (
        "marked for deletion" in exc.value.response["Error"]["Message"].lower()
        or exc.value.response["Error"]["Code"] == "InvalidRequestException"
    )
    desc = sm.describe_secret(SecretId="sm-del-rec")
    assert "DeletedDate" in desc

    sm.restore_secret(SecretId="sm-del-rec")
    resp = sm.get_secret_value(SecretId="sm-del-rec")
    assert resp["SecretString"] == "recoverable"

def test_secretsmanager_force_delete_secret_scheduled_for_deletion(sm):
    name = f"sm-force-pending-{_uuid_mod.uuid4().hex[:8]}"
    arn = sm.create_secret(Name=name, SecretString="v")["ARN"]
    sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)

    resp = sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
    assert resp["ARN"] == arn
    assert resp["Name"] == name
    with pytest.raises(ClientError) as exc:
        sm.describe_secret(SecretId=name)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    sm.create_secret(Name=name, SecretString="reused")
    assert sm.get_secret_value(SecretId=name)["SecretString"] == "reused"
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)

def test_secretsmanager_delete_secret_scheduled_for_deletion_without_force(sm):
    name = f"sm-delete-pending-{_uuid_mod.uuid4().hex[:8]}"
    sm.create_secret(Name=name, SecretString="v")
    sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)

    with pytest.raises(ClientError) as exc:
        sm.delete_secret(SecretId=name, RecoveryWindowInDays=7)
    assert exc.value.response["Error"]["Code"] == "InvalidRequestException"
    assert "DeletedDate" in sm.describe_secret(SecretId=name)
    sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)

def test_secretsmanager_put_value_version_stages_v2(sm):
    sm.create_secret(Name="sm-pvs-v2", SecretString="v1")
    sm.put_secret_value(SecretId="sm-pvs-v2", SecretString="v2")

    desc = sm.describe_secret(SecretId="sm-pvs-v2")
    stages = desc["VersionIdsToStages"]
    current_vids = [vid for vid, s in stages.items() if "AWSCURRENT" in s]
    previous_vids = [vid for vid, s in stages.items() if "AWSPREVIOUS" in s]
    assert len(current_vids) == 1
    assert len(previous_vids) == 1
    assert current_vids[0] != previous_vids[0]

    cur = sm.get_secret_value(SecretId="sm-pvs-v2", VersionStage="AWSCURRENT")
    assert cur["SecretString"] == "v2"
    prev = sm.get_secret_value(SecretId="sm-pvs-v2", VersionStage="AWSPREVIOUS")
    assert prev["SecretString"] == "v1"

def test_secretsmanager_describe_v2(sm):
    sm.create_secret(
        Name="sm-dsc-v2",
        SecretString="val",
        Description="detailed desc",
        Tags=[{"Key": "Env", "Value": "dev"}],
    )
    resp = sm.describe_secret(SecretId="sm-dsc-v2")
    assert resp["Name"] == "sm-dsc-v2"
    assert resp["Description"] == "detailed desc"
    assert any(t["Key"] == "Env" for t in resp["Tags"])
    assert "VersionIdsToStages" in resp
    assert "ARN" in resp

def test_secretsmanager_tags_v2(sm):
    sm.create_secret(Name="sm-tag-v2", SecretString="val")
    sm.tag_resource(SecretId="sm-tag-v2", Tags=[{"Key": "team", "Value": "backend"}])
    sm.tag_resource(SecretId="sm-tag-v2", Tags=[{"Key": "env", "Value": "prod"}])

    desc = sm.describe_secret(SecretId="sm-tag-v2")
    assert any(t["Key"] == "team" and t["Value"] == "backend" for t in desc["Tags"])
    assert any(t["Key"] == "env" and t["Value"] == "prod" for t in desc["Tags"])

    sm.untag_resource(SecretId="sm-tag-v2", TagKeys=["team"])
    desc2 = sm.describe_secret(SecretId="sm-tag-v2")
    assert not any(t["Key"] == "team" for t in desc2.get("Tags", []))
    assert any(t["Key"] == "env" for t in desc2.get("Tags", []))

def test_secretsmanager_get_random_password_v2(sm):
    resp = sm.get_random_password(PasswordLength=32)
    assert len(resp["RandomPassword"]) == 32

    resp2 = sm.get_random_password(PasswordLength=20, ExcludeCharacters="aeiou")
    pw = resp2["RandomPassword"]
    assert len(pw) == 20
    for c in "aeiou":
        assert c not in pw


# Migrated from test_sm.py
def test_secretsmanager_put_secret_value_stages(sm):
    """PutSecretValue stages manage AWSCURRENT/AWSPREVIOUS correctly."""
    sm.create_secret(Name="qa-sm-stages", SecretString="v1")
    sm.put_secret_value(SecretId="qa-sm-stages", SecretString="v2")
    sm.put_secret_value(SecretId="qa-sm-stages", SecretString="v3")
    current = sm.get_secret_value(SecretId="qa-sm-stages", VersionStage="AWSCURRENT")
    assert current["SecretString"] == "v3"
    previous = sm.get_secret_value(SecretId="qa-sm-stages", VersionStage="AWSPREVIOUS")
    assert previous["SecretString"] == "v2"

def test_secretsmanager_first_version_with_custom_stage_is_current(sm):
    """The first version gets AWSCURRENT even when PutSecretValue names a custom label only."""
    sm.create_secret(Name="qa-sm-first-custom-stage")
    try:
        first = sm.put_secret_value(
            SecretId="qa-sm-first-custom-stage", SecretString="placeholder", VersionStages=["MANAGED_PLACEHOLDER"],
        )
        assert first["VersionStages"] == ["AWSCURRENT", "MANAGED_PLACEHOLDER"]
        current = sm.get_secret_value(SecretId="qa-sm-first-custom-stage")
        assert current["VersionId"] == first["VersionId"]
        assert current["SecretString"] == "placeholder"

        second = sm.put_secret_value(
            SecretId="qa-sm-first-custom-stage", SecretString="other", VersionStages=["OTHER_LABEL"],
        )
        assert second["VersionStages"] == ["OTHER_LABEL"]
        assert sm.get_secret_value(SecretId="qa-sm-first-custom-stage")["SecretString"] == "placeholder"
    finally:
        sm.delete_secret(SecretId="qa-sm-first-custom-stage", ForceDeleteWithoutRecovery=True)

def test_secretsmanager_put_secret_value_empty_version_stages(sm):
    """VersionStages=[] is refused before the secret is looked up."""
    message = ("1 validation error detected: Value '[]' at 'versionStages' failed to satisfy constraint: "
               "Member must have length greater than or equal to 1")
    sm.create_secret(Name="qa-sm-empty-stages")
    try:
        for secret_id in ("qa-sm-empty-stages", "qa-sm-empty-stages-missing"):
            with pytest.raises(ClientError) as exc:
                _unvalidated_sm().put_secret_value(SecretId=secret_id, SecretString="v", VersionStages=[])
            assert (_code(exc), exc.value.response["Error"]["Message"]) == ("ValidationException", message)
        assert sm.list_secret_version_ids(SecretId="qa-sm-empty-stages")["Versions"] == []
    finally:
        sm.delete_secret(SecretId="qa-sm-empty-stages", ForceDeleteWithoutRecovery=True)

def test_secretsmanager_list_secret_version_ids(sm):
    """ListSecretVersionIds returns all versions."""
    sm.create_secret(Name="qa-sm-versions", SecretString="initial")
    sm.put_secret_value(SecretId="qa-sm-versions", SecretString="second")
    resp = sm.list_secret_version_ids(SecretId="qa-sm-versions")
    assert len(resp["Versions"]) >= 2

def test_secretsmanager_version_without_label_is_kept(sm):
    """A version that loses its last label stays readable by id and can be labelled again; only IncludeDeprecated lists it."""
    first = sm.create_secret(Name="qa-sm-deprecated-version", SecretString="one")["VersionId"]
    try:
        sm.put_secret_value(SecretId="qa-sm-deprecated-version", SecretString="two")
        third = sm.put_secret_value(SecretId="qa-sm-deprecated-version", SecretString="three")["VersionId"]
        listed = sm.list_secret_version_ids(SecretId="qa-sm-deprecated-version")["Versions"]
        assert first not in [v["VersionId"] for v in listed]
        deprecated = sm.list_secret_version_ids(SecretId="qa-sm-deprecated-version", IncludeDeprecated=True)["Versions"]
        assert "VersionStages" not in next(v for v in deprecated if v["VersionId"] == first)
        assert first not in sm.describe_secret(SecretId="qa-sm-deprecated-version")["VersionIdsToStages"]
        old = sm.get_secret_value(SecretId="qa-sm-deprecated-version", VersionId=first)
        assert old["SecretString"] == "one" and "VersionStages" not in old
        sm.update_secret_version_stage(
            SecretId="qa-sm-deprecated-version", VersionStage="AWSCURRENT", MoveToVersionId=first, RemoveFromVersionId=third,
        )
        current = sm.get_secret_value(SecretId="qa-sm-deprecated-version")
        assert (current["VersionId"], current["SecretString"], current["VersionStages"]) == (first, "one", ["AWSCURRENT"])
        stages = sm.describe_secret(SecretId="qa-sm-deprecated-version")["VersionIdsToStages"]
        assert stages == {first: ["AWSCURRENT"], third: ["AWSPREVIOUS"]}
    finally:
        sm.delete_secret(SecretId="qa-sm-deprecated-version", ForceDeleteWithoutRecovery=True)

def test_secretsmanager_put_secret_value_replay_of_deprecated_version_makes_it_current(sm):
    """PutSecretValue that repeats the token and value of a version with no label moves AWSCURRENT back to it."""
    first = sm.create_secret(Name="qa-sm-deprecated-replay", SecretString="one")["VersionId"]
    try:
        sm.put_secret_value(SecretId="qa-sm-deprecated-replay", SecretString="two")
        third = sm.put_secret_value(SecretId="qa-sm-deprecated-replay", SecretString="three")["VersionId"]
        created = sm.get_secret_value(SecretId="qa-sm-deprecated-replay", VersionId=first)["CreatedDate"]
        time.sleep(1.1)
        replay = sm.put_secret_value(SecretId="qa-sm-deprecated-replay", SecretString="one", ClientRequestToken=first)
        assert (replay["VersionId"], replay["VersionStages"]) == (first, ["AWSCURRENT"])
        assert sm.get_secret_value(SecretId="qa-sm-deprecated-replay", VersionId=first)["CreatedDate"] == created
        stages = sm.describe_secret(SecretId="qa-sm-deprecated-replay")["VersionIdsToStages"]
        assert stages == {first: ["AWSCURRENT"], third: ["AWSPREVIOUS"]}
    finally:
        sm.delete_secret(SecretId="qa-sm-deprecated-replay", ForceDeleteWithoutRecovery=True)

def test_secretsmanager_put_secret_value_replay_of_deprecated_version_with_custom_label(sm):
    """PutSecretValue that repeats the token and value of a version with no label puts the requested label on it."""
    first = sm.create_secret(Name="qa-sm-deprecated-replay-label", SecretString="one")["VersionId"]
    try:
        second = sm.put_secret_value(SecretId="qa-sm-deprecated-replay-label", SecretString="two")["VersionId"]
        third = sm.put_secret_value(SecretId="qa-sm-deprecated-replay-label", SecretString="three")["VersionId"]
        replay = sm.put_secret_value(
            SecretId="qa-sm-deprecated-replay-label", SecretString="one", ClientRequestToken=first, VersionStages=["BLUE"],
        )
        assert (replay["VersionId"], replay["VersionStages"]) == (first, ["BLUE"])
        stages = sm.describe_secret(SecretId="qa-sm-deprecated-replay-label")["VersionIdsToStages"]
        assert stages == {first: ["BLUE"], second: ["AWSPREVIOUS"], third: ["AWSCURRENT"]}
    finally:
        sm.delete_secret(SecretId="qa-sm-deprecated-replay-label", ForceDeleteWithoutRecovery=True)

def test_secretsmanager_put_secret_value_replay_adds_requested_labels(sm):
    """PutSecretValue that repeats a version's token and value adds the requested labels and keeps the version's others."""
    name = "qa-sm-replay-labels"
    sm.create_secret(Name=name, SecretString="one")
    try:
        second = sm.put_secret_value(SecretId=name, SecretString="two")["VersionId"]
        third = sm.put_secret_value(SecretId=name, SecretString="three")["VersionId"]

        def replay(vid, value, **kwargs):
            resp = sm.put_secret_value(SecretId=name, SecretString=value, ClientRequestToken=vid, **kwargs)
            stages = sm.describe_secret(SecretId=name)["VersionIdsToStages"]
            return set(resp["VersionStages"]), {v: set(s) for v, s in stages.items()}

        assert replay(third, "three") == (
            {"AWSCURRENT"}, {second: {"AWSPREVIOUS"}, third: {"AWSCURRENT"}})
        assert replay(third, "three", VersionStages=["BLUE"]) == (
            {"AWSCURRENT", "BLUE"}, {second: {"AWSPREVIOUS"}, third: {"AWSCURRENT", "BLUE"}})
        assert replay(second, "two", VersionStages=["BLUE"]) == (
            {"AWSPREVIOUS", "BLUE"}, {second: {"AWSPREVIOUS", "BLUE"}, third: {"AWSCURRENT"}})
        assert replay(second, "two") == (
            {"AWSCURRENT", "BLUE"}, {second: {"AWSCURRENT", "BLUE"}, third: {"AWSPREVIOUS"}})
        assert replay(second, "two", VersionStages=["AWSCURRENT", "GREEN"]) == (
            {"AWSCURRENT", "BLUE", "GREEN"}, {second: {"AWSCURRENT", "BLUE", "GREEN"}, third: {"AWSPREVIOUS"}})
        assert replay(second, "two", VersionStages=["AWSPREVIOUS"]) == (
            {"AWSCURRENT", "AWSPREVIOUS", "BLUE", "GREEN"}, {second: {"AWSCURRENT", "AWSPREVIOUS", "BLUE", "GREEN"}})
    finally:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)

def test_secretsmanager_update_secret_version_stage_moves_current(sm):
    """UpdateSecretVersionStage can move AWSCURRENT and refresh AWSPREVIOUS."""
    first = sm.create_secret(Name="qa-sm-stage-move-current", SecretString="v1")
    first_vid = first["VersionId"]
    second_vid = "22222222-2222-2222-2222-222222222222"
    sm.put_secret_value(
        SecretId="qa-sm-stage-move-current",
        SecretString="v2",
        ClientRequestToken=second_vid,
    )

    sm.update_secret_version_stage(
        SecretId="qa-sm-stage-move-current",
        VersionStage="AWSCURRENT",
        RemoveFromVersionId=second_vid,
        MoveToVersionId=first_vid,
    )

    current = sm.get_secret_value(SecretId="qa-sm-stage-move-current", VersionStage="AWSCURRENT")
    assert current["SecretString"] == "v1"
    previous = sm.get_secret_value(SecretId="qa-sm-stage-move-current", VersionStage="AWSPREVIOUS")
    assert previous["SecretString"] == "v2"

    versions = sm.list_secret_version_ids(SecretId="qa-sm-stage-move-current")["Versions"]
    version_stages = {v["VersionId"]: set(v["VersionStages"]) for v in versions}
    assert version_stages[first_vid] == {"AWSCURRENT"}
    assert version_stages[second_vid] == {"AWSPREVIOUS"}

def test_secretsmanager_update_secret_version_stage_moves_and_removes_custom_label(sm):
    """UpdateSecretVersionStage can move a custom label and then detach it."""
    first = sm.create_secret(Name="qa-sm-stage-custom", SecretString="v1")
    first_vid = first["VersionId"]
    second_vid = "33333333-3333-3333-3333-333333333333"
    sm.put_secret_value(
        SecretId="qa-sm-stage-custom",
        SecretString="v2",
        ClientRequestToken=second_vid,
        VersionStages=["BLUE"],
    )

    before = sm.get_secret_value(SecretId="qa-sm-stage-custom", VersionStage="BLUE")
    assert before["SecretString"] == "v2"

    sm.update_secret_version_stage(
        SecretId="qa-sm-stage-custom",
        VersionStage="BLUE",
        RemoveFromVersionId=second_vid,
        MoveToVersionId=first_vid,
    )

    moved = sm.get_secret_value(SecretId="qa-sm-stage-custom", VersionStage="BLUE")
    assert moved["SecretString"] == "v1"

    sm.update_secret_version_stage(
        SecretId="qa-sm-stage-custom",
        VersionStage="BLUE",
        RemoveFromVersionId=first_vid,
    )

    versions = sm.list_secret_version_ids(SecretId="qa-sm-stage-custom", IncludeDeprecated=True)["Versions"]
    version_stages = {v["VersionId"]: set(v.get("VersionStages", [])) for v in versions}
    assert "BLUE" not in version_stages[first_vid]
    assert "BLUE" not in version_stages[second_vid]

    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId="qa-sm-stage-custom", VersionStage="BLUE")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_secretsmanager_update_secret_version_stage_requires_matching_remove_version(sm):
    """Moving an attached label requires RemoveFromVersionId to match the current owner."""
    first = sm.create_secret(Name="qa-sm-stage-guard", SecretString="v1")
    first_vid = first["VersionId"]
    second_vid = "44444444-4444-4444-4444-444444444444"
    sm.put_secret_value(
        SecretId="qa-sm-stage-guard",
        SecretString="v2",
        ClientRequestToken=second_vid,
    )

    with pytest.raises(ClientError) as exc:
        sm.update_secret_version_stage(
            SecretId="qa-sm-stage-guard",
            VersionStage="AWSCURRENT",
            MoveToVersionId=first_vid,
        )
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"

def test_secretsmanager_delete_and_restore(sm):
    """DeleteSecret schedules deletion; RestoreSecret cancels it."""
    sm.create_secret(Name="qa-sm-restore", SecretString="data")
    sm.delete_secret(SecretId="qa-sm-restore", RecoveryWindowInDays=7)
    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId="qa-sm-restore")
    assert exc.value.response["Error"]["Code"] == "InvalidRequestException"
    sm.restore_secret(SecretId="qa-sm-restore")
    val = sm.get_secret_value(SecretId="qa-sm-restore")
    assert val["SecretString"] == "data"

def test_secretsmanager_get_random_password(sm):
    """GetRandomPassword returns a password of the requested length."""
    resp = sm.get_random_password(PasswordLength=24, ExcludeNumbers=True)
    pwd = resp["RandomPassword"]
    assert len(pwd) == 24
    assert not any(c.isdigit() for c in pwd)

def test_secretsmanager_batch_get_secret_value(sm):
    sm.create_secret(Name="batch-s1", SecretString="val1")
    sm.create_secret(Name="batch-s2", SecretString="val2")
    resp = sm.batch_get_secret_value(SecretIdList=["batch-s1", "batch-s2"])
    assert len(resp["SecretValues"]) == 2
    names = {s["Name"] for s in resp["SecretValues"]}
    assert "batch-s1" in names
    assert "batch-s2" in names
    assert len(resp.get("Errors", [])) == 0

def test_secretsmanager_batch_get_secret_value_with_missing(sm):
    resp = sm.batch_get_secret_value(SecretIdList=["batch-s1", "nonexistent-secret"])
    assert len(resp["SecretValues"]) == 1
    assert len(resp["Errors"]) == 1
    assert resp["Errors"][0]["SecretId"] == "nonexistent-secret"


# ---------------------------------------------------------------------------
# BatchGetSecretValue checks GetSecretValue per secret, ListSecrets for Filters
# ---------------------------------------------------------------------------

_BGSV_USER = "bgsv-user"
_BGSV_KEY = "AKIABGSVTESTUSER0001"
_BGSV_BATCH = {"Effect": "Allow", "Action": "secretsmanager:BatchGetSecretValue", "Resource": "*"}
_BGSV_GET_A = {"Effect": "Allow", "Action": "secretsmanager:GetSecretValue", "Resource": "{A}"}
_BGSV_LIST = {"Effect": "Allow", "Action": "secretsmanager:ListSecrets", "Resource": "*"}
_BGSV_FILTER = {"Filters": [{"Key": "name", "Values": ["bgsv-probe-"]}]}


def _bgsv_denied(action, resource=None):
    on = f" on resource: {resource}" if resource else ""
    return (f"User: arn:aws:iam::000000000000:user/{_BGSV_USER} is not authorized to perform: "
            f"{action}{on} because no identity-based policy allows the {action} action")


@pytest.mark.parametrize("auth_enabled, statements, request_body, values, errors, denied", [
    pytest.param(True, [_BGSV_BATCH, _BGSV_GET_A], {"SecretIdList": ["{a}", "{b}"]}, ["{a}"],
                 [("{b}", "AccessDeniedException")], None, id="names"),
    pytest.param(True, [_BGSV_BATCH, _BGSV_GET_A], {"SecretIdList": ["{A}", "{B}"]}, ["{a}"],
                 [("{B}", "AccessDeniedException")], None, id="arns"),
    pytest.param(True, [_BGSV_BATCH, _BGSV_GET_A], _BGSV_FILTER, None, None,
                 "secretsmanager:ListSecrets", id="filters-without-list"),
    pytest.param(True, [_BGSV_BATCH, _BGSV_GET_A, _BGSV_LIST], _BGSV_FILTER, ["{a}"],
                 [("{B}", "AccessDeniedException")], None, id="filters-with-list"),
    pytest.param(True, [dict(_BGSV_GET_A, Resource=["{A}", "{B}"])], {"SecretIdList": ["{a}"]}, None, None,
                 "secretsmanager:BatchGetSecretValue", id="no-batch-grant"),
    pytest.param(True, [_BGSV_BATCH, dict(_BGSV_GET_A, Resource="*")], {"SecretIdList": ["{a}", "bgsv-missing"]},
                 ["{a}"], [("bgsv-missing", "ResourceNotFoundException")], None, id="missing"),
    pytest.param(False, [], _BGSV_FILTER, ["{a}", "{b}"], [], None, id="no-auth-filters"),
])
def test_secretsmanager_batch_get_secret_value_authorizes_each_secret(
        monkeypatch, auth_enabled, statements, request_body, values, errors, denied):
    import asyncio

    from ministack import app as app_mod
    from ministack.core.responses import request_scope
    from ministack.services import iam as iam_svc
    from ministack.services import secretsmanager as sm_svc

    account = "000000000000"
    monkeypatch.setattr(app_mod, "AUTH", auth_enabled)
    names = {"a": "bgsv-probe-a", "b": "bgsv-probe-b", "c": "bgsv-other"}
    with request_scope(account, "us-east-1"):
        arns = {k.upper(): json.loads(sm_svc._create_secret({"Name": n, "SecretString": n})[2])["ARN"]
                for k, n in names.items()}
        fill = {**names, **arns}

        def render(value):
            text = json.dumps(value)
            for placeholder, real in fill.items():
                text = text.replace(f"{{{placeholder}}}", real)
            return json.loads(text)

        iam_svc._users.set_scoped(account, None, _BGSV_USER, {
            "UserName": _BGSV_USER, "UserId": "AIDABGSVTESTUSER", "AttachedPolicies": [],
            "Arn": f"arn:aws:iam::{account}:user/{_BGSV_USER}",
        })
        iam_svc._user_inline_policies[_BGSV_USER] = {"p": {"Statement": render(statements)}}
        iam_svc._access_keys.set_scoped(account, None, _BGSV_KEY, {
            "AccessKeyId": _BGSV_KEY, "SecretAccessKey": "secret", "Status": "Active", "UserName": _BGSV_USER,
        })
        try:
            status, _, payload = asyncio.run(app_mod._dispatch_service_request(
                "POST", "/", {
                    "host": "secretsmanager.us-east-1.localhost",
                    "authorization": f"AWS4-HMAC-SHA256 Credential={_BGSV_KEY}/20260915/us-east-1/secretsmanager/aws4_request",
                    "content-type": "application/x-amz-json-1.1",
                    "x-amz-target": "secretsmanager.BatchGetSecretValue",
                }, json.dumps(render(request_body)).encode(), {}, "req-1",
            ))
        finally:
            iam_svc._access_keys.pop_scoped(account, None, _BGSV_KEY, None)
            iam_svc._user_inline_policies.pop(_BGSV_USER, None)
            iam_svc._users.pop_scoped(account, None, _BGSV_USER, None)
            for name in names.values():
                sm_svc._secrets.pop(name, None)
    body = json.loads(payload)
    if denied:
        assert body["__type"] == "AccessDeniedException"
        assert body["message"] == _bgsv_denied(denied)
        return
    assert status == 200
    assert [v["Name"] for v in body["SecretValues"]] == render(values)
    expected_errors = [(render(sid), code) for sid, code in errors]
    assert [(e["SecretId"], e["ErrorCode"]) for e in body["Errors"]] == expected_errors
    for (sid, code), error in zip(expected_errors, body["Errors"]):
        if code == "AccessDeniedException":
            assert error["Message"] == _bgsv_denied("secretsmanager:GetSecretValue", sid)

def test_secretsmanager_kms_key_id_on_create_and_describe(sm):
    sm.create_secret(Name="kms-test-secret", SecretString="val", KmsKeyId="alias/my-key")
    resp = sm.describe_secret(SecretId="kms-test-secret")
    assert resp["KmsKeyId"] == "alias/my-key"

def test_secretsmanager_kms_key_id_on_update(sm):
    sm.update_secret(SecretId="kms-test-secret", KmsKeyId="alias/other-key")
    resp = sm.describe_secret(SecretId="kms-test-secret")
    assert resp["KmsKeyId"] == "alias/other-key"


def test_secretsmanager_create_without_value_checks_kms_key_state(sm, kms_client):
    """CreateSecret without a value is refused under a disabled, pending-deletion or pending-import key, like one
    with a value (AWS capture)."""
    key = kms_client.create_key(Description="sm-empty-key-state")["KeyMetadata"]["Arn"]
    name = f"sm-empty-key-state-{_uuid_mod.uuid4().hex[:8]}"

    kms_client.disable_key(KeyId=key)
    with pytest.raises(ClientError) as exc:
        sm.create_secret(Name=name, KmsKeyId=key)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == "The operation failed because the specified KMS key is disabled."

    kms_client.enable_key(KeyId=key)
    kms_client.schedule_key_deletion(KeyId=key, PendingWindowInDays=7)
    with pytest.raises(ClientError) as exc:
        sm.create_secret(Name=name, KmsKeyId=key)
    assert exc.value.response["Error"]["Code"] == "PreconditionNotMetException"
    assert exc.value.response["Error"]["Message"].startswith(
        f"{key} is pending deletion. (Service: AWSKMS; Status Code: 400; Error Code: KMSInvalidStateException; "
    )

    external = kms_client.create_key(Description="sm-empty-key-import", Origin="EXTERNAL")["KeyMetadata"]["Arn"]
    with pytest.raises(ClientError) as exc:
        sm.create_secret(Name=name, KmsKeyId=external)
    assert exc.value.response["Error"]["Code"] == "PreconditionNotMetException"
    assert exc.value.response["Error"]["Message"].startswith(
        f"{external} is pending import. (Service: AWSKMS; Status Code: 400; Error Code: KMSInvalidStateException; "
    )
    kms_client.schedule_key_deletion(KeyId=external, PendingWindowInDays=7)


def test_secretsmanager_get_by_partial_arn(sm):
    """GetSecretValue with a partial ARN (no random suffix) must resolve the secret."""
    import uuid as _uuid
    name = f"partial-arn-test/{_uuid.uuid4().hex[:8]}"
    created = sm.create_secret(Name=name, SecretString="partial-arn-value")
    full_arn = created["ARN"]

    # Full ARN works
    assert sm.get_secret_value(SecretId=full_arn)["SecretString"] == "partial-arn-value"

    # Partial ARN: strip the random suffix (last hyphen + 6 chars)
    partial_arn = full_arn.rsplit("-", 1)[0]
    assert partial_arn != full_arn
    assert sm.get_secret_value(SecretId=partial_arn)["SecretString"] == "partial-arn-value"


@pytest.mark.parametrize("longer_first", [True, False])
def test_secretsmanager_partial_arn_ignores_longer_names(sm, longer_first):
    """A partial ARN names one secret, not every secret whose name starts with it."""
    base = f"sm-partial-prefix-{_uuid_mod.uuid4().hex[:8]}"
    names = [f"{base}-admin", base] if longer_first else [base, f"{base}-admin"]
    arns = {n: sm.create_secret(Name=n, SecretString=f"value-of-{n}")["ARN"] for n in names}

    for name, arn in arns.items():
        assert sm.get_secret_value(SecretId=arn.rsplit("-", 1)[0])["SecretString"] == f"value-of-{name}"

    # Prefixes of existing names that are no secret's partial ARN.
    arn_prefix = arns[base].rsplit(":", 1)[0]
    for missing in (f"{base}-adm", base[:-1]):
        with pytest.raises(ClientError) as exc:
            sm.get_secret_value(SecretId=f"{arn_prefix}:{missing}")
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_arn_lookup_rejects_foreign_scope_without_name_fallback(sm):
    """SecretId ARNs must be parsed before matching same-named local secrets."""
    name = f"sm-arn-scope-{_uuid_mod.uuid4().hex[:8]}"
    arn = sm.create_secret(Name=name, SecretString="scoped-value")["ARN"]
    partial_arn = arn.rsplit("-", 1)[0]

    assert sm.get_secret_value(SecretId=arn)["SecretString"] == "scoped-value"
    assert sm.get_secret_value(SecretId=partial_arn)["SecretString"] == "scoped-value"

    wrong_region_arn = arn.replace(":us-east-1:", ":us-west-2:")
    wrong_account_arn = arn.replace(":000000000000:", ":111111111111:")
    wrong_service_arn = arn.replace(":secretsmanager:", ":sqs:")
    wrong_region_partial = partial_arn.replace(":us-east-1:", ":us-west-2:")

    for bad_arn in (
        wrong_region_arn,
        wrong_account_arn,
        wrong_service_arn,
        wrong_region_partial,
    ):
        with pytest.raises(ClientError) as exc:
            sm.get_secret_value(SecretId=bad_arn)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    west = _regional_sm("us-west-2")
    west_arn = west.create_secret(
        Name=f"{name}-west",
        SecretString="west-scoped-value",
    )["ARN"]
    with pytest.raises(ClientError) as exc:
        sm.get_secret_value(SecretId=west_arn)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_secretsmanager_list_include_planned_deletion(sm):
    """ListSecrets honors IncludePlannedDeletion per the AWS SecretListEntry spec.

    When a secret is soft-deleted (scheduled for deletion with a recovery
    window), it must:
      - be hidden from ListSecrets by default, and
      - be returned by ListSecrets(IncludePlannedDeletion=True) with its
        DeletedDate populated so clients can distinguish it.
    """
    sm.create_secret(Name="sm-list-pd", SecretString="soft")
    sm.delete_secret(SecretId="sm-list-pd", RecoveryWindowInDays=7)

    # Default: soft-deleted secret is hidden.
    names = [s["Name"] for s in sm.list_secrets()["SecretList"]]
    assert "sm-list-pd" not in names

    # IncludePlannedDeletion=True: soft-deleted secret is visible with DeletedDate.
    resp = sm.list_secrets(IncludePlannedDeletion=True)
    entry = next((s for s in resp["SecretList"] if s["Name"] == "sm-list-pd"), None)
    assert entry is not None
    assert "DeletedDate" in entry



# ========== from test_misc_medium_low_fixes.py ==========
# ForceDeleteWithoutRecovery must clean up the orphan _resource_policies[arn]
# entry, not just the _secrets[name] entry. Tests the in-process module
# directly so it can observe both dicts together.

import asyncio as _sm_asyncio
import importlib as _sm_importlib
import json as _sm_json


def _sm_invoke_action(mod, action, params):
    """Run a service module's action handler synchronously, return raw JSON body."""
    headers = {"x-amz-target": f"secretsmanager.{action}"}
    body = _sm_json.dumps(params).encode()
    status, _resp_headers, resp_body = _sm_asyncio.run(
        mod.handle_request("POST", "/", headers, body, {})
    )
    if status >= 300:
        raise AssertionError(f"{action} failed: {status} {resp_body!r}")
    return resp_body.decode() if isinstance(resp_body, bytes) else resp_body


def test_secretsmanager_force_delete_removes_resource_policy():
    sm = _sm_importlib.import_module("ministack.services.secretsmanager")
    sm.reset()

    create_resp = _sm_json.loads(_sm_invoke_action(
        sm, "CreateSecret",
        {"Name": "force-delete-canary", "SecretString": "x"},
    ))
    arn = create_resp["ARN"]
    _sm_invoke_action(sm, "PutResourcePolicy", {
        "SecretId": arn,
        "ResourcePolicy": '{"Version":"2012-10-17","Statement":[]}',
    })
    assert arn in sm._resource_policies, "Test setup failed — policy didn't register"

    _sm_invoke_action(sm, "DeleteSecret", {
        "SecretId": arn,
        "ForceDeleteWithoutRecovery": True,
    })

    assert arn not in sm._resource_policies, (
        "Force-deleting a secret left an orphan entry in _resource_policies "
        "keyed by the now-deleted ARN. The delete path must pop both "
        "_secrets[name] AND _resource_policies[arn]."
    )
    sm.reset()


def _policy_secret(effect, principal):
    """A secret whose resource policy has one statement on GetSecretValue."""
    sm = _sm_importlib.import_module("ministack.services.secretsmanager")
    arn = sm.create_secret_in_process(f"rp-{_uuid_mod.uuid4().hex[:8]}", "v")
    _sm_invoke_action(sm, "PutResourcePolicy", {"SecretId": arn, "ResourcePolicy": json.dumps({
        "Version": "2012-10-17", "Statement": [{"Effect": effect, "Principal": {"AWS": principal},
                                                "Action": "secretsmanager:GetSecretValue", "Resource": "*"}]})})
    return arn


def _get_secret_value(key, arn):
    status, _headers, body = routed_request(
        key, "secretsmanager", "POST", "/", json.dumps({"SecretId": arn}).encode(),
        {"content-type": "application/x-amz-json-1.1", "x-amz-target": "secretsmanager.GetSecretValue"})
    return status, json.loads(body).get("__type")


_ALLOW_SECRETS = {"Statement": [{"Effect": "Allow", "Action": "secretsmanager:*", "Resource": "*"}]}


def test_secret_policy_naming_the_user_allows_without_identity_policy(auth):
    key, user = inprocess_iam_user()
    assert _get_secret_value(key, _policy_secret("Allow", user)) == (200, None)


def test_secret_policy_naming_the_account_needs_an_identity_policy(auth):
    arn = _policy_secret("Allow", "arn:aws:iam::000000000000:root")
    key, _user = inprocess_iam_user()
    assert _get_secret_value(key, arn) == (400, "AccessDeniedException")  # AWS capture 2026-11-18
    key, _user = inprocess_iam_user(_ALLOW_SECRETS)
    assert _get_secret_value(key, arn) == (200, None)


def test_secret_policy_deny_beats_an_identity_allow(auth):
    key, user = inprocess_iam_user(_ALLOW_SECRETS)
    arn = _policy_secret("Deny", user)
    status, _headers, body = routed_request(
        key, "secretsmanager", "POST", "/", json.dumps({"SecretId": arn}).encode(),
        {"content-type": "application/x-amz-json-1.1", "x-amz-target": "secretsmanager.GetSecretValue"})
    assert (status, json.loads(body)) == (400, {"__type": "AccessDeniedException", "message": (
        f"User: {user} is not authorized to perform: secretsmanager:GetSecretValue on resource: {arn} "
        "with an explicit deny in a resource-based policy")})
    status, _headers, body = routed_request(
        key, "secretsmanager", "POST", "/", json.dumps({"SecretIdList": [arn]}).encode(),
        {"content-type": "application/x-amz-json-1.1", "x-amz-target": "secretsmanager.BatchGetSecretValue"})
    assert json.loads(body)["Errors"][0]["Message"].endswith("with an explicit deny in a resource-based policy")


def test_secretsmanager_arn_shaped_secret_name_does_not_bypass_scope_guard():
    sm = _sm_importlib.import_module("ministack.services.secretsmanager")
    sm.reset()
    arn_shaped_names = (
        "arn:aws:secretsmanager:us-west-2:000000000000:secret:foreign-shaped",
        "arn:aws:secretsmanager:us-east-1:000000000000:secret:local-shaped",
    )

    for arn_shaped_name in arn_shaped_names:
        _sm_invoke_action(
            sm,
            "CreateSecret",
            {"Name": arn_shaped_name, "SecretString": "x"},
        )

        headers = {"x-amz-target": "secretsmanager.GetSecretValue"}
        body = _sm_json.dumps({"SecretId": arn_shaped_name}).encode()
        status, _resp_headers, resp_body = _sm_asyncio.run(
            sm.handle_request("POST", "/", headers, body, {})
        )
        parsed = _sm_json.loads(resp_body.decode() if isinstance(resp_body, bytes) else resp_body)

        assert status == 400
        assert parsed["__type"] == "ResourceNotFoundException"
    sm.reset()


@pytest.mark.serial
def test_secret_label_updated_event_to_eventbridge(sm, eb, sqs):
    """Native 'Secret Label Updated' notification: moving AWSCURRENT (create /
    put / update-with-value) publishes an event to the default EventBridge bus;
    a metadata-only update does not. detail = {name, labelUpdated, versionId}."""
    suffix = _uuid_mod.uuid4().hex[:8]
    name = f"evt-secret-{suffix}"
    q = sqs.create_queue(QueueName=f"sm-evt-{suffix}")["QueueUrl"]
    qarn = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    eb.put_rule(
        Name=f"sm-rule-{suffix}",
        EventPattern=json.dumps({"source": ["aws.secretsmanager"],
                                 "detail-type": ["Secret Label Updated"], "detail": {"name": [name]}}),
    )
    eb.put_targets(Rule=f"sm-rule-{suffix}", Targets=[{"Id": "1", "Arn": qarn}])

    sm.create_secret(Name=name, SecretString="v1")
    sm.put_secret_value(SecretId=name, SecretString="v2")  # AWSCURRENT moves
    sm.update_secret(SecretId=name, Description="metadata only")  # must NOT emit

    time.sleep(1)
    msgs = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=10, WaitTimeSeconds=2).get("Messages", [])
    events = [json.loads(m["Body"]) for m in msgs]
    label_events = [e for e in events if e.get("detail-type") == "Secret Label Updated"]
    assert label_events, "no Secret Label Updated event delivered"
    for e in label_events:
        assert e["source"] == "aws.secretsmanager"
        d = e["detail"]
        assert d["name"] == name
        assert d["labelUpdated"] == "AWSCURRENT"
        assert d["versionId"]
    # Metadata-only update must not have emitted an extra event beyond the
    # AWSCURRENT moves (create + put); AWSPENDING/AWSPREVIOUS never emit.
    assert all(e["detail"]["labelUpdated"] == "AWSCURRENT" for e in label_events)


def test_unicode_secretsmanager(sm):
    sm.create_secret(Name="unicode-secret", SecretString="пароль: 密码")
    resp = sm.get_secret_value(SecretId="unicode-secret")
    assert resp["SecretString"] == "пароль: 密码"


def test_secretsmanager_primary_region_follows_replication(sm):
    # As AWS answers: none for a secret without replicas, its own Region once it has some.
    sm.create_secret(Name="sm-primary-region", SecretString="val")
    assert "PrimaryRegion" not in sm.describe_secret(SecretId="sm-primary-region")
    sm.replicate_secret_to_regions(SecretId="sm-primary-region", AddReplicaRegions=[{"Region": "us-west-1"}])
    resp = sm.describe_secret(SecretId="sm-primary-region")
    assert resp["PrimaryRegion"] == resp["ARN"].split(":")[3]
    listed = [s for s in sm.list_secrets()["SecretList"] if s["Name"] == "sm-primary-region"]
    assert listed[0]["PrimaryRegion"] == resp["PrimaryRegion"]


@pytest.mark.auth_contract
def test_secret_of_another_account_by_arn_contract(auth_enabled):
    """GetSecretValue / PutSecretValue by another account's secret ARN need the resource policy, the identity
    policy and a customer managed key whose policy allows the caller (AWS capture, #2691)."""
    if not auth_enabled:
        pytest.skip("needs AUTH=true")
    endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")

    def client(svc, key, secret="test"):
        return boto3.client(svc, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                            aws_secret_access_key=secret)

    owner, other = "111122223333", "444455556666"
    suffix = _uuid_mod.uuid4().hex[:8]
    iam_b, sm_a, kms_a = client("iam", other), client("secretsmanager", owner), client("kms", owner)
    kms_actions = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"]

    def user(name, statements):
        iam_b.create_user(UserName=name)
        iam_b.put_user_policy(UserName=name, PolicyName="p", PolicyDocument=json.dumps(
            {"Version": "2012-10-17", "Statement": statements}))
        key = iam_b.create_access_key(UserName=name)["AccessKey"]
        return client("secretsmanager", key["AccessKeyId"], key["SecretAccessKey"]), f"arn:aws:iam::{other}:user/{name}"

    sm_b, user_arn = user(f"xsm-user-{suffix}", [
        {"Effect": "Allow", "Action": ["secretsmanager:GetSecretValue", "secretsmanager:PutSecretValue"],
         "Resource": "*"}, {"Effect": "Allow", "Action": kms_actions, "Resource": "*"}])
    noid_b, noid_arn = user(f"xsm-noid-{suffix}", [{"Effect": "Allow", "Action": kms_actions, "Resource": "*"}])

    def key(grant):
        statements = [{"Effect": "Allow", "Principal": {"AWS": f"arn:aws:iam::{owner}:root"}, "Action": "kms:*",
                       "Resource": "*"}]
        if grant:
            statements.append({"Effect": "Allow", "Principal": {"AWS": [user_arn, noid_arn]}, "Action": kms_actions,
                               "Resource": "*"})
        return kms_a.create_key(Policy=json.dumps({"Version": "2012-10-17", "Statement": statements}))[
            "KeyMetadata"]["Arn"]

    granted, ungranted = key(True), key(False)

    def secret(name, kms_key, policy=True):
        kw = {"KmsKeyId": kms_key} if kms_key else {}
        arn = sm_a.create_secret(Name=f"xsm-{name}-{suffix}", SecretString="v1", **kw)["ARN"]
        if policy:
            sm_a.put_resource_policy(SecretId=arn, ResourcePolicy=json.dumps({"Version": "2012-10-17", "Statement": [{
                "Effect": "Allow", "Principal": {"AWS": [user_arn, noid_arn]},
                "Action": ["secretsmanager:GetSecretValue", "secretsmanager:PutSecretValue"], "Resource": "*"}]}))
        return arn

    cmk, norp, nokey, managed = (secret("cmk", granted), secret("norp", granted, False), secret("nokey", ungranted),
                                 secret("managed", None))
    assert sm_b.get_secret_value(SecretId=cmk)["SecretString"] == "v1"
    sm_b.put_secret_value(SecretId=cmk, SecretString="v2")
    assert sm_a.get_secret_value(SecretId=cmk)["SecretString"] == "v2"

    def refused(caller, arn, code, message):
        for action, call in (("GetSecretValue", lambda: caller.get_secret_value(SecretId=arn)),
                             ("PutSecretValue", lambda: caller.put_secret_value(SecretId=arn, SecretString="v3"))):
            with pytest.raises(ClientError) as exc:
                call()
            error = exc.value.response
            assert (error["ResponseMetadata"]["HTTPStatusCode"], error["Error"]["Code"], error["Error"]["Message"]) \
                == (400, code, message.replace("{action}", action))

    def denial(caller_arn, arn, reason):
        return (f"User: {caller_arn} is not authorized to perform: secretsmanager:{{action}} on resource: {arn} "
                f"because no {reason}-based policy allows the secretsmanager:{{action}} action")

    refused(sm_b, norp, "AccessDeniedException", denial(user_arn, norp, "resource"))
    refused(sm_b, nokey, "AccessDeniedException", "Access to KMS is not allowed")
    refused(sm_b, managed, "InvalidRequestException",
            "You can't access a secret from a different AWS account if you encrypt the secret with the default KMS "
            "service key.")
    refused(noid_b, cmk, "AccessDeniedException", denial(noid_arn, cmk, "identity"))


_ROTATOR = '''import json, os, urllib.request
def _sm(target, body):
    req = urllib.request.Request(os.environ["AWS_ENDPOINT_URL"], data=json.dumps(body).encode(), method="POST",
        headers={"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager." + target})
    return json.loads(urllib.request.urlopen(req, timeout=10).read() or b"{}")
def handler(event, ctx):
    sid, token, step = event["SecretId"], event["ClientRequestToken"], event["Step"]
    if step == "createSecret":
        _sm("PutSecretValue", {"SecretId": sid, "ClientRequestToken": token, "VersionStages": ["AWSPENDING"],
                               "SecretString": json.dumps(sorted(event))})
    elif step == "finishSecret":
        current = [v for v in _sm("ListSecretVersionIds", {"SecretId": sid})["Versions"]
                   if "AWSCURRENT" in v["VersionStages"]][0]["VersionId"]
        _sm("UpdateSecretVersionStage", {"SecretId": sid, "VersionStage": "AWSCURRENT",
                                         "MoveToVersionId": token, "RemoveFromVersionId": current})
'''


def test_secretsmanager_rotate_secret_runs_the_rotation_function(sm, lam):
    """Recorded on AWS (eu-north-1, 2026-11-18): the four steps run, the new version becomes AWSCURRENT."""
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", _ROTATOR)
    fn = f"rotator-{_uuid_mod.uuid4().hex[:8]}"
    arn = lam.create_function(FunctionName=fn, Runtime="python3.12", Role="arn:aws:iam::000000000000:role/r",
                              Handler="index.handler", Code={"ZipFile": buf.getvalue()}, Timeout=15)["FunctionArn"]
    name = f"rot-{_uuid_mod.uuid4().hex[:8]}"
    old = sm.create_secret(Name=name, SecretString="original")["VersionId"]
    try:
        new = sm.rotate_secret(SecretId=name, RotationLambdaARN=arn,
                               RotationRules={"AutomaticallyAfterDays": 30})["VersionId"]
        for _ in range(60):
            if sm.get_secret_value(SecretId=name)["VersionId"] == new:
                break
            time.sleep(0.5)
        current = sm.get_secret_value(SecretId=name)
        assert current["VersionId"] == new
        assert json.loads(current["SecretString"]) == ["ClientRequestToken", "RotationToken", "SecretId", "Step"]
        stages = {v["VersionId"]: v["VersionStages"] for v in sm.list_secret_version_ids(SecretId=name)["Versions"]}
        assert sorted(stages[new]) == ["AWSCURRENT", "AWSPENDING"] and stages[old] == ["AWSPREVIOUS"]
    finally:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
        lam.delete_function(FunctionName=fn)


def _rotator_function(lam):
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", _ROTATOR)
    fn = f"rotator-{_uuid_mod.uuid4().hex[:8]}"
    arn = lam.create_function(FunctionName=fn, Runtime="python3.12", Role="arn:aws:iam::000000000000:role/r",
                              Handler="index.handler", Code={"ZipFile": buf.getvalue()}, Timeout=15)["FunctionArn"]
    return fn, arn


def _window_end(start, hours=None):
    import datetime as dt

    end = start + dt.timedelta(hours=hours) if hours else start.replace(hour=0) + dt.timedelta(days=1)
    return end - dt.timedelta(seconds=1)


def test_secretsmanager_rotation_schedule_and_cancel(sm, lam):
    """NextRotationDate, the derived AutomaticallyAfterDays, the RotationRules refusals and CancelRotateSecret
    (AWS capture 2026-11-26, eu-north-1)."""
    import datetime as dt

    fn, arn = _rotator_function(lam)
    name = f"rot-sched-{_uuid_mod.uuid4().hex[:8]}"
    sm.create_secret(Name=name, SecretString="initial")
    lax = boto3.client("secretsmanager", endpoint_url=sm.meta.endpoint_url, region_name=sm.meta.region_name,
                       aws_access_key_id="test", aws_secret_access_key="test",
                       config=Config(parameter_validation=False))
    try:
        assert "RotationEnabled" not in sm.describe_secret(SecretId=name)
        with pytest.raises(ClientError) as e:
            sm.rotate_secret(SecretId=name, RotateImmediately=False)
        assert (e.value.response["Error"]["Code"], e.value.response["Error"]["Message"]) == (
            "InvalidRequestException", "No Lambda rotation function ARN is associated with this secret.")

        for rules, code, message in (
                ({"ScheduleExpression": "rate(3 hours)"}, "InvalidParameterException",
                 "Rate in hour should be least 4 and less than 24."),
                ({"ScheduleExpression": "rate(10 days)", "AutomaticallyAfterDays": 10}, "InvalidParameterException",
                 "You cannot specify both rotation frequency and schedule expression together."),
                ({"AutomaticallyAfterDays": 1001}, "ValidationException",
                 "1 validation error detected: Value '1001' at 'rotationRules.automaticallyAfterDays' failed to "
                 "satisfy constraint: Member must have value less than or equal to 1000"),
                ({"AutomaticallyAfterDays": 0}, "ValidationException",
                 "1 validation error detected: Value '0' at 'rotationRules.automaticallyAfterDays' failed to "
                 "satisfy constraint: Member must have value greater than or equal to 1"),
                ({"AutomaticallyAfterDays": 7, "Duration": "25h"}, "InvalidParameterException",
                 "Duration must be at least 1 hour, at most 24 hour."),
                ({"Duration": "3h"}, "InvalidParameterException",
                 "You must provide a schedule expression or rotation frequency when using the duration option."),
                ({"ScheduleExpression": "every day"}, "InvalidParameterException", "Invalid schedule expression."),
                ({"ScheduleExpression": "rate(24 hours)"}, "InvalidParameterException",
                 "Rate in hour should be least 4 and less than 24."),
                ({"ScheduleExpression": "rate(0 days)"}, "InvalidParameterException",
                 "Rate in day should be greater than 0 and less than 1000."),
                ({"ScheduleExpression": "cron(30 8 * * ? *)"}, "InvalidParameterException",
                 "Invalid schedule expression."),
                ({"ScheduleExpression": "cron(0 8 * * ? 2027)"}, "InvalidParameterException",
                 "Invalid schedule expression."),
                ({"AutomaticallyAfterDays": 7, "Duration": "2"}, "ValidationException",
                 "2 validation errors detected: Value '2' at 'rotationRules.duration' failed to satisfy constraint: "
                 "Member must satisfy regular expression pattern: [0-9]+h; Value '2' at 'rotationRules.duration' "
                 "failed to satisfy constraint: Member must have length greater than or equal to 2"),
                ({"AutomaticallyAfterDays": 7, "Duration": "0h"}, "InvalidParameterException",
                 "Duration must be at least 1 hour, at most 24 hour."),
                ({"ScheduleExpression": "rate(4 hours)", "Duration": "5h"}, "InvalidParameterException",
                 "Duration cannot be greater than Rate in hour."),
                ({"ScheduleExpression": "cron(0 20 * * ? *)", "Duration": "6h"}, "InvalidParameterException",
                 "Starting hour and duration must be within a day.")):
            with pytest.raises(ClientError) as e:
                lax.rotate_secret(SecretId=name, RotationLambdaARN=arn, RotationRules=rules, RotateImmediately=False)
            assert (e.value.response["Error"]["Code"], e.value.response["Error"]["Message"]) == (code, message), rules
        assert "RotationEnabled" not in sm.describe_secret(SecretId=name)

        now = dt.datetime.now(dt.timezone.utc)
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        hour = now.replace(minute=0, second=0, microsecond=0)
        for rules, days, end in (
                ({"AutomaticallyAfterDays": 7}, 7, _window_end(midnight + dt.timedelta(days=7))),
                ({"AutomaticallyAfterDays": 7, "Duration": "2h"}, 7, _window_end(midnight + dt.timedelta(days=7), 2)),
                ({"ScheduleExpression": "rate(4 hours)"}, 1, _window_end(hour + dt.timedelta(hours=4), 1)),
                ({"ScheduleExpression": "rate(4 hours)", "Duration": "1h"}, 1,
                 _window_end(hour + dt.timedelta(hours=4), 1)),
                ({"ScheduleExpression": "rate(2 days)"}, 2, _window_end(midnight + dt.timedelta(days=2))),
                ({"ScheduleExpression": "rate(5 hours)", "Duration": "2h"}, 1,
                 _window_end(hour + dt.timedelta(hours=5), 2)),
                ({"ScheduleExpression": "rate(1000 days)"}, 1000, _window_end(midnight + dt.timedelta(days=1000))),
                ({"ScheduleExpression": "cron(0 8 ? * MON *)"}, None, None)):
            version = sm.rotate_secret(SecretId=name, RotationLambdaARN=arn, RotationRules=rules,
                                       RotateImmediately=False)["VersionId"]
            try:
                # Until testSecret finishes, the AWSPENDING version it tests holds the current value.
                assert sm.get_secret_value(SecretId=name, VersionStage="AWSPENDING")["SecretString"] == "initial"
            except ClientError:
                pass
            d = sm.describe_secret(SecretId=name)
            if days is None:
                start = hour + dt.timedelta(hours=1)
                while (start.weekday(), start.hour) != (0, 8):
                    start += dt.timedelta(hours=1)
                days, end = (start.date() - now.date()).days, _window_end(start)
            assert d["RotationEnabled"] is True and d["RotationRules"] == {"AutomaticallyAfterDays": days, **rules}
            assert d["NextRotationDate"] == end, rules
            assert "LastRotatedDate" not in d
        # The test version testSecret ran against is gone once the test ends.
        for _ in range(40):
            if version not in sm.describe_secret(SecretId=name)["VersionIdsToStages"]:
                break
            time.sleep(0.5)
        assert list(sm.describe_secret(SecretId=name)["VersionIdsToStages"].values()) == [["AWSCURRENT"]]

        scheduled = sm.describe_secret(SecretId=name)["NextRotationDate"]
        sm.rotate_secret(SecretId=name, RotationLambdaARN=arn, RotationRules={}, RotateImmediately=False)
        d = sm.describe_secret(SecretId=name)
        assert "RotationRules" not in d and d["NextRotationDate"] == scheduled

        cancelled = sm.cancel_rotate_secret(SecretId=name)
        assert {k for k in cancelled if k != "ResponseMetadata"} == {"ARN", "Name"}
        d = sm.describe_secret(SecretId=name)
        assert d["RotationEnabled"] is False and "NextRotationDate" not in d and d["RotationLambdaARN"] == arn
        sm.cancel_rotate_secret(SecretId=name)
        sm.rotate_secret(SecretId=name, RotateImmediately=False)
        d = sm.describe_secret(SecretId=name)
        assert d["RotationEnabled"] is True and d["NextRotationDate"] == scheduled
        with pytest.raises(ClientError) as e:
            sm.cancel_rotate_secret(SecretId=f"{name}-missing")
        assert e.value.response["Error"]["Code"] == "ResourceNotFoundException"

        new = sm.rotate_secret(SecretId=name, RotationRules={"ScheduleExpression": "rate(4 hours)"})["VersionId"]
        for _ in range(60):
            d = sm.describe_secret(SecretId=name)
            if "LastRotatedDate" in d:
                break
            time.sleep(0.5)
        assert "AWSCURRENT" in d["VersionIdsToStages"][new]
        rotated = d["LastRotatedDate"].replace(minute=0, second=0, microsecond=0)
        assert d["NextRotationDate"] == _window_end(rotated + dt.timedelta(hours=4), 1)
        assert d["RotationRules"] == {"AutomaticallyAfterDays": 1, "ScheduleExpression": "rate(4 hours)"}

        # A value set by hand counts as a rotation; the version it replaces loses AWSPENDING too.
        time.sleep(1.1)
        manual = sm.put_secret_value(SecretId=name, SecretString="manual")["VersionId"]
        after = sm.describe_secret(SecretId=name)
        assert after["LastRotatedDate"] > d["LastRotatedDate"]
        assert after["VersionIdsToStages"] == {manual: ["AWSCURRENT"], new: ["AWSPREVIOUS"]}

        for rules, days, window in (({"ScheduleExpression": "cron(0 4/12 * * ? *)"}, 1, 1),
                                    ({"ScheduleExpression": "cron(0 23 * * ? *)"}, None, None)):
            sm.rotate_secret(SecretId=name, RotationRules=rules, RotateImmediately=False)
            now = dt.datetime.now(dt.timezone.utc)
            start = now.replace(minute=0, second=0, microsecond=0) + dt.timedelta(hours=1)
            while start.hour not in ((4, 16) if window else (23,)):
                start += dt.timedelta(hours=1)
            d = sm.describe_secret(SecretId=name)
            expected = days if days is not None else (start.date() - now.date()).days
            assert d["RotationRules"]["AutomaticallyAfterDays"] == expected, rules
            assert d["NextRotationDate"] == _window_end(start, window), rules
    finally:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
        lam.delete_function(FunctionName=fn)


def test_create_secret_repeated_with_the_same_client_request_token(sm):
    """A repeat with the same token and value returns the first secret; the token is the VersionId (AWS capture, #2841)."""
    name, empty = f"crt-{_uuid_mod.uuid4().hex[:8]}", f"crt-empty-{_uuid_mod.uuid4().hex[:8]}"
    t1, t2, t3 = (str(_uuid_mod.uuid4()) for _ in range(3))
    try:
        first = sm.create_secret(Name=name, SecretString="one", ClientRequestToken=t1)
        assert first["VersionId"] == t1
        again = sm.create_secret(Name=name, SecretString="one", ClientRequestToken=t1, Description="other")
        assert (again["ARN"], again["VersionId"]) == (first["ARN"], t1)
        with pytest.raises(ClientError) as exc:
            sm.create_secret(Name=name, SecretString="two", ClientRequestToken=t1)
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "ResourceExistsException", f"You can't use ClientRequestToken {t1} because that value is already in use "
                                       f"for a version of secret {first['ARN']}.")
        with pytest.raises(ClientError) as exc:
            sm.create_secret(Name=name, SecretString="one", ClientRequestToken=t2)
        assert exc.value.response["Error"]["Message"] == f"The operation failed because the secret {name} already exists."
        assert [v["VersionId"] for v in sm.list_secret_version_ids(SecretId=name)["Versions"]] == [t1]
        made = sm.create_secret(Name=empty, ClientRequestToken=t3)
        assert "VersionId" not in made
        again = sm.create_secret(Name=empty, ClientRequestToken=t3)
        assert (again["ARN"], "VersionId" in again) == (made["ARN"], False)
        assert sm.list_secret_version_ids(SecretId=empty)["Versions"] == []
        with pytest.raises(ClientError) as exc:
            sm.get_secret_value(SecretId=empty)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
        with pytest.raises(ClientError) as exc:
            sm.create_secret(Name=empty, ClientRequestToken=t2)
        assert exc.value.response["Error"]["Code"] == "ResourceExistsException"
        assert sm.create_secret(Name=empty, SecretString="v", ClientRequestToken=t3)["VersionId"] == t3
        assert sm.get_secret_value(SecretId=empty)["SecretString"] == "v"
    finally:
        for secret in (name, empty):
            try:
                sm.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
            except ClientError:
                pass


def test_put_secret_value_repeated_with_the_same_client_request_token(sm):
    """A repeat with the same token and value changes nothing; another value for that version is refused (botocore)."""
    name, token = f"crt-put-{_uuid_mod.uuid4().hex[:8]}", str(_uuid_mod.uuid4())
    sm.create_secret(Name=name, SecretString="one")
    try:
        assert sm.put_secret_value(SecretId=name, SecretString="two", ClientRequestToken=token)["VersionId"] == token
        assert sm.put_secret_value(SecretId=name, SecretString="two", ClientRequestToken=token)["VersionId"] == token
        with pytest.raises(ClientError) as exc:
            sm.put_secret_value(SecretId=name, SecretString="three", ClientRequestToken=token)
        assert exc.value.response["Error"]["Code"] == "ResourceExistsException"
        assert sm.get_secret_value(SecretId=name)["SecretString"] == "two"
        assert len(sm.list_secret_version_ids(SecretId=name)["Versions"]) == 2
    finally:
        sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=True)
