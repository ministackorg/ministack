import asyncio
import json
import os
import time
import uuid
import uuid as _uuid_mod

import boto3
import pytest
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from ministack import app as _app_mod
from ministack.services import cloudwatch_logs as _logs_svc
from ministack.services import iam as _iam_svc

_endpoint = os.environ.get("MINISTACK_ENDPOINT", "http://localhost:4566")


def _regional_client(service: str, region: str):
    return boto3.client(
        service,
        endpoint_url=_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name=region,
        config=Config(
            region_name=region,
            retries={"mode": "standard"},
            max_pool_connections=50,
        ),
    )


def test_logs_put_get(logs):
    logs.create_log_group(logGroupName="/test/ministack")
    logs.create_log_stream(logGroupName="/test/ministack", logStreamName="stream1")
    logs.put_log_events(
        logGroupName="/test/ministack",
        logStreamName="stream1",
        logEvents=[
            {"timestamp": int(time.time() * 1000), "message": "Hello from MiniStack"},
            {"timestamp": int(time.time() * 1000), "message": "Second log line"},
        ],
    )
    resp = logs.get_log_events(logGroupName="/test/ministack", logStreamName="stream1")
    assert len(resp["events"]) == 2

def test_logs_filter(logs):
    resp = logs.filter_log_events(logGroupName="/test/ministack", filterPattern="MiniStack")
    assert len(resp["events"]) >= 1


def test_logs_get_log_events_by_identifier_arn(logs):
    logs.create_log_group(logGroupName="/cwl/ident-arn")
    logs.create_log_stream(logGroupName="/cwl/ident-arn", logStreamName="s1")
    logs.put_log_events(
        logGroupName="/cwl/ident-arn",
        logStreamName="s1",
        logEvents=[{"timestamp": int(time.time() * 1000), "message": "hi"}],
    )
    arn = "arn:aws:logs:us-east-1:000000000000:log-group:/cwl/ident-arn:*"
    resp = logs.get_log_events(logGroupIdentifier=arn, logStreamName="s1")
    assert len(resp["events"]) == 1
    # Bare name accepted as identifier too.
    resp2 = logs.get_log_events(logGroupIdentifier="/cwl/ident-arn", logStreamName="s1")
    assert len(resp2["events"]) == 1


def test_logs_identifier_arn_scope_does_not_fallback_to_local_group(logs):
    group = f"/cwl/ident-arn-scope-{_uuid_mod.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName="s1")
    logs.put_log_events(
        logGroupName=group,
        logStreamName="s1",
        logEvents=[{"timestamp": int(time.time() * 1000), "message": "hi"}],
    )

    arn = f"arn:aws:logs:us-east-1:000000000000:log-group:{group}:*"
    wrong_region = arn.replace(":us-east-1:", ":us-west-2:")
    wrong_account = arn.replace(":000000000000:", ":111111111111:")
    wrong_service = arn.replace(":logs:", ":lambda:")
    wrong_resource = arn.replace(":log-group:", ":delivery:")
    for bad_ref in (wrong_region, wrong_account, wrong_service, wrong_resource):
        with pytest.raises(ClientError) as exc:
            logs.get_log_events(logGroupIdentifier=bad_ref, logStreamName="s1")
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_filter_log_events_by_identifier_arn(logs):
    logs.create_log_group(logGroupName="/cwl/ident-arn-flt")
    logs.create_log_stream(logGroupName="/cwl/ident-arn-flt", logStreamName="s1")
    logs.put_log_events(
        logGroupName="/cwl/ident-arn-flt",
        logStreamName="s1",
        logEvents=[{"timestamp": int(time.time() * 1000), "message": "ERROR boom"}],
    )
    arn = "arn:aws:logs:us-east-1:000000000000:log-group:/cwl/ident-arn-flt"
    resp = logs.filter_log_events(logGroupIdentifier=arn, filterPattern="ERROR")
    assert len(resp["events"]) >= 1

_JSON_PATTERN_EVENTS = [
    '{"a":"x","n":5,"b":true,"z":null,"arr":["p","q"],"o":{"c":"deep","k":1.5}}',
    '{"a":"xy","n":10,"b":false,"arr":[],"o":{"c":"other"}}', '{"a":"y","n":"5","s":"ERROR here"}',
    '{"A":"x","n":-3}', '[1,2,3]', 'plain text a=x', '{"a": "x" , "broken": ', '{"n":5.0,"e":1e3}',
    '{"ip":"10.0.0.1","msg":"hello world"}', '  {"a":"x","lead":"space"}', '{"a":"X"}', '{"a":["x","y"]}',
]


# AWS capture, eu-north-1: the events FilterLogEvents returned (1-based into _JSON_PATTERN_EVENTS).
@pytest.mark.parametrize("pattern,expected", [
    ('{ $.a = "x" }', [1, 10]),
    ('{ $.n > 5 }', [2]),
    ('{ $.missing NOT EXISTS }', [1, 2, 3, 4, 8, 9, 10, 11, 12]),
    ('{ $.a = "x*" }', [1, 2, 10]),
    ('{ $.arr[*] = "q" }', [1]),
    ('{ $.n = 5 }', [1, 3, 8]),
    ('{ $.n >= 5 }', [1, 2, 8]),
    ('{ $.a != "x" }', [2, 3, 11]),
    ('{ $.b IS TRUE }', [1]),
    ('{ $.z IS NULL }', [1]),
    ('{ (($.a = "x") || ($.a = "y")) && $.n = 5 }', [1, 3]),
    ('{ $.s = %ERROR% }', [3]),
])
def test_logs_filter_log_events_json_pattern(logs, pattern, expected):
    group = f"/cwl/json-{_uuid_mod.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName="s")
    now = int(time.time() * 1000)
    logs.put_log_events(logGroupName=group, logStreamName="s",
                        logEvents=[{"timestamp": now + i, "message": m} for i, m in enumerate(_JSON_PATTERN_EVENTS)])
    events = logs.filter_log_events(logGroupName=group, filterPattern=pattern)["events"]
    assert [e["message"] for e in events] == [_JSON_PATTERN_EVENTS[i - 1] for i in expected]


@pytest.mark.parametrize("pattern,message", [
    ("{ $.a = }", "Invalid filter pattern"),
    ("{ }", "Invalid filter pattern"),
    ('{ $.a = "x" ', "If a filter pattern starts with '{' it must end with '}'"),
    ('{ $.n > "5" }', "Invalid character(s) in term '\"5\"'"),
])
def test_logs_filter_log_events_invalid_json_pattern(logs, pattern, message):
    group = f"/cwl/json-bad-{_uuid_mod.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    with pytest.raises(ClientError) as exc:
        logs.filter_log_events(logGroupName=group, filterPattern=pattern)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == message


def test_logs_create_group_v2(logs):
    logs.create_log_group(logGroupName="/cwl/cg-v2")
    resp = logs.describe_log_groups(logGroupNamePrefix="/cwl/cg-v2")
    assert any(g["logGroupName"] == "/cwl/cg-v2" for g in resp["logGroups"])

def test_logs_create_group_duplicate_v2(logs):
    logs.create_log_group(logGroupName="/cwl/dup-v2")
    with pytest.raises(ClientError) as exc:
        logs.create_log_group(logGroupName="/cwl/dup-v2")
    assert exc.value.response["Error"]["Code"] == "ResourceAlreadyExistsException"

def test_logs_delete_group_v2(logs):
    logs.create_log_group(logGroupName="/cwl/del-v2")
    logs.delete_log_group(logGroupName="/cwl/del-v2")
    resp = logs.describe_log_groups(logGroupNamePrefix="/cwl/del-v2")
    assert not any(g["logGroupName"] == "/cwl/del-v2" for g in resp["logGroups"])

def test_logs_describe_groups_v2(logs):
    logs.create_log_group(logGroupName="/cwl/dg-a")
    logs.create_log_group(logGroupName="/cwl/dg-b")
    resp = logs.describe_log_groups(logGroupNamePrefix="/cwl/dg-")
    names = [g["logGroupName"] for g in resp["logGroups"]]
    assert "/cwl/dg-a" in names
    assert "/cwl/dg-b" in names

def test_logs_create_stream_v2(logs):
    logs.create_log_group(logGroupName="/cwl/str-v2")
    logs.create_log_stream(logGroupName="/cwl/str-v2", logStreamName="stream-a")
    logs.create_log_stream(logGroupName="/cwl/str-v2", logStreamName="stream-b")
    resp = logs.describe_log_streams(logGroupName="/cwl/str-v2")
    names = [s["logStreamName"] for s in resp["logStreams"]]
    assert "stream-a" in names
    assert "stream-b" in names

def test_logs_put_get_events_v2(logs):
    logs.create_log_group(logGroupName="/cwl/pge-v2")
    logs.create_log_stream(logGroupName="/cwl/pge-v2", logStreamName="s1")
    now = int(time.time() * 1000)
    logs.put_log_events(
        logGroupName="/cwl/pge-v2",
        logStreamName="s1",
        logEvents=[
            {"timestamp": now, "message": "first line"},
            {"timestamp": now + 1, "message": "second line"},
            {"timestamp": now + 2, "message": "third line"},
        ],
    )
    resp = logs.get_log_events(logGroupName="/cwl/pge-v2", logStreamName="s1")
    assert len(resp["events"]) == 3
    assert resp["events"][0]["message"] == "first line"
    assert resp["events"][2]["message"] == "third line"

def test_logs_filter_events_v2(logs):
    logs.create_log_group(logGroupName="/cwl/flt-v2")
    logs.create_log_stream(logGroupName="/cwl/flt-v2", logStreamName="s1")
    now = int(time.time() * 1000)
    logs.put_log_events(
        logGroupName="/cwl/flt-v2",
        logStreamName="s1",
        logEvents=[
            {"timestamp": now, "message": "ERROR disk full"},
            {"timestamp": now + 1, "message": "INFO all clear"},
            {"timestamp": now + 2, "message": "ERROR timeout"},
        ],
    )
    resp = logs.filter_log_events(logGroupName="/cwl/flt-v2", filterPattern="ERROR")
    assert len(resp["events"]) == 2
    msgs = [e["message"] for e in resp["events"]]
    assert "ERROR disk full" in msgs
    assert "ERROR timeout" in msgs

def test_logs_retention_policy_v2(logs):
    logs.create_log_group(logGroupName="/cwl/ret-v2")
    logs.put_retention_policy(logGroupName="/cwl/ret-v2", retentionInDays=30)
    resp = logs.describe_log_groups(logGroupNamePrefix="/cwl/ret-v2")
    grp = next(g for g in resp["logGroups"] if g["logGroupName"] == "/cwl/ret-v2")
    assert grp["retentionInDays"] == 30

    logs.delete_retention_policy(logGroupName="/cwl/ret-v2")
    resp2 = logs.describe_log_groups(logGroupNamePrefix="/cwl/ret-v2")
    grp2 = next(g for g in resp2["logGroups"] if g["logGroupName"] == "/cwl/ret-v2")
    assert "retentionInDays" not in grp2

def test_logs_tags_v2(logs):
    logs.create_log_group(logGroupName="/cwl/tag-v2", tags={"env": "prod"})
    resp = logs.list_tags_log_group(logGroupName="/cwl/tag-v2")
    assert resp["tags"]["env"] == "prod"

    logs.tag_log_group(logGroupName="/cwl/tag-v2", tags={"team": "infra"})
    resp2 = logs.list_tags_log_group(logGroupName="/cwl/tag-v2")
    assert resp2["tags"]["env"] == "prod"
    assert resp2["tags"]["team"] == "infra"

    logs.untag_log_group(logGroupName="/cwl/tag-v2", tags=["env"])
    resp3 = logs.list_tags_log_group(logGroupName="/cwl/tag-v2")
    assert "env" not in resp3["tags"]
    assert resp3["tags"]["team"] == "infra"

def test_logs_put_requires_group_v2(logs):
    with pytest.raises(ClientError) as exc:
        logs.put_log_events(
            logGroupName="/cwl/nonexistent-xyz",
            logStreamName="s1",
            logEvents=[{"timestamp": int(time.time() * 1000), "message": "fail"}],
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

def test_logs_retention_policy(logs):
    import uuid as _uuid

    group = f"/intg/retention/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    logs.put_retention_policy(logGroupName=group, retentionInDays=7)
    groups = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"]
    assert groups[0].get("retentionInDays") == 7
    logs.delete_retention_policy(logGroupName=group)
    groups2 = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"]
    assert groups2[0].get("retentionInDays") is None

def test_logs_subscription_filter(logs):
    import uuid as _uuid

    group = f"/intg/subfilter/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    logs.put_subscription_filter(
        logGroupName=group,
        filterName="my-filter",
        filterPattern="ERROR",
        destinationArn="arn:aws:lambda:us-east-1:000000000000:function:log-handler",
    )
    resp = logs.describe_subscription_filters(logGroupName=group)
    assert any(f["filterName"] == "my-filter" for f in resp["subscriptionFilters"])
    logs.delete_subscription_filter(logGroupName=group, filterName="my-filter")
    resp2 = logs.describe_subscription_filters(logGroupName=group)
    assert not any(f["filterName"] == "my-filter" for f in resp2["subscriptionFilters"])

def test_logs_metric_filter(logs):
    import uuid as _uuid

    group = f"/intg/metricfilter/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    logs.put_metric_filter(
        logGroupName=group,
        filterName="error-count",
        filterPattern="[ERROR]",
        metricTransformations=[
            {
                "metricName": "ErrorCount",
                "metricNamespace": "MyApp",
                "metricValue": "1",
            }
        ],
    )
    resp = logs.describe_metric_filters(logGroupName=group)
    assert any(f["filterName"] == "error-count" for f in resp["metricFilters"])
    logs.delete_metric_filter(logGroupName=group, filterName="error-count")
    resp2 = logs.describe_metric_filters(logGroupName=group)
    assert not any(f["filterName"] == "error-count" for f in resp2.get("metricFilters", []))


def _put_metric_filters_for_query(logs):
    """Filters a (<ns>A/Errors), b (<ns>B/Errors) and c (<ns>A/Latency) on one new group."""
    uid = _uuid_mod.uuid4().hex[:8]
    group, ns = f"/intg/metricfilter-query/{uid}", f"Query{uid}"
    logs.create_log_group(logGroupName=group)
    for name, suffix, metric in (("a", "A", "Errors"), ("b", "B", "Errors"), ("c", "A", "Latency")):
        logs.put_metric_filter(
            logGroupName=group, filterName=f"mf-{uid}-{name}", filterPattern="ERROR",
            metricTransformations=[{"metricName": metric, "metricNamespace": ns + suffix,
                                    "metricValue": "1"}],
        )
    return group, ns, uid


def test_logs_describe_metric_filters_by_metric(logs):
    group, ns, uid = _put_metric_filters_for_query(logs)

    def names(**params):
        return sorted(f["filterName"].rsplit("-", 1)[-1]
                      for f in logs.describe_metric_filters(**params)["metricFilters"]
                      if f["filterName"].startswith(f"mf-{uid}-"))

    assert names(metricNamespace=ns + "A", metricName="Errors") == ["a"]
    assert names(metricNamespace=ns + "A", metricName="Latency") == ["c"]
    assert names(metricNamespace=ns, metricName="Errors") == []
    assert names(metricNamespace=ns + "A", metricName="errors") == []
    # The name prefix applies only together with logGroupName.
    assert names(logGroupName=group, filterNamePrefix=f"mf-{uid}-a") == ["a"]
    assert names(filterNamePrefix=f"mf-{uid}-a") == ["a", "b", "c"]
    assert names(metricNamespace=ns + "A", metricName="Errors", filterNamePrefix=f"mf-{uid}-c") == ["a"]


@pytest.mark.parametrize("params,message", [
    ({"metricNamespace": "QueryA"},
     "Describe Metric Filters request must contain both MetricName and MetricNamespace"),
    ({"metricName": "Errors"},
     "Describe Metric Filters request must contain both MetricName and MetricNamespace"),
    ({"metricNamespace": "QueryA", "metricName": "Errors", "logGroupName": True},
     "Describe Metric Filters request must contain either logGroupName or metricName and metricNamespace"),
], ids=["namespace-only", "name-only", "with-log-group"])
def test_logs_describe_metric_filters_metric_parameters(logs, params, message):
    group, _, _ = _put_metric_filters_for_query(logs)
    if params.get("logGroupName"):
        params = {**params, "logGroupName": group}
    with pytest.raises(ClientError) as exc:
        logs.describe_metric_filters(**params)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == message


def test_logs_delete_log_group_removes_its_metric_filters(logs):
    group, ns, _ = _put_metric_filters_for_query(logs)
    logs.delete_log_group(logGroupName=group)
    assert logs.describe_metric_filters(metricNamespace=ns + "A", metricName="Errors")["metricFilters"] == []
    logs.create_log_group(logGroupName=group)
    assert logs.describe_metric_filters(logGroupName=group)["metricFilters"] == []


def test_logs_metric_filters_are_region_scoped():
    group = f"/intg/metricfilter-region/{_uuid_mod.uuid4().hex[:8]}"
    east = _regional_client("logs", "us-east-1")
    west = _regional_client("logs", "us-west-2")

    east.create_log_group(logGroupName=group)
    west.create_log_group(logGroupName=group)
    east.put_metric_filter(
        logGroupName=group,
        filterName="error-count",
        filterPattern="ERROR",
        metricTransformations=[{
            "metricName": "EastErrors",
            "metricNamespace": "MyApp",
            "metricValue": "1",
        }],
    )
    west.put_metric_filter(
        logGroupName=group,
        filterName="error-count",
        filterPattern="WARN",
        metricTransformations=[{
            "metricName": "WestWarnings",
            "metricNamespace": "MyApp",
            "metricValue": "1",
        }],
    )

    east_filters = east.describe_metric_filters(logGroupName=group)["metricFilters"]
    west_filters = west.describe_metric_filters(logGroupName=group)["metricFilters"]

    assert [f["filterPattern"] for f in east_filters] == ["ERROR"]
    assert [f["filterPattern"] for f in west_filters] == ["WARN"]
    assert east.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["metricFilterCount"] == 1
    assert west.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["metricFilterCount"] == 1


def test_logs_tag_log_group(logs):
    import uuid as _uuid

    group = f"/intg/tagging/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    logs.tag_log_group(logGroupName=group, tags={"project": "ministack", "env": "test"})
    resp = logs.list_tags_log_group(logGroupName=group)
    assert resp["tags"].get("project") == "ministack"
    logs.untag_log_group(logGroupName=group, tags=["project"])
    resp2 = logs.list_tags_log_group(logGroupName=group)
    assert "project" not in resp2["tags"]

def test_logs_insights_start_query(logs):
    import uuid as _uuid

    group = f"/intg/insights/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    resp = logs.start_query(
        logGroupName=group,
        startTime=int(time.time()) - 3600,
        endTime=int(time.time()),
        queryString="fields @timestamp, @message | limit 10",
    )
    assert "queryId" in resp
    results = logs.get_query_results(queryId=resp["queryId"])
    assert results["status"] in ("Complete", "Running", "Scheduled")


def test_logs_get_log_record_round_trip(logs):
    """PutLogEvents assigns opaque @ptr; Insights returns it; GetLogRecord resolves fields."""
    import uuid as _uuid

    group = f"/intg/get-log-record/{_uuid.uuid4().hex[:8]}"
    stream = "stream-a"
    now_ms = int(time.time() * 1000)
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream,
        logEvents=[
            {"timestamp": now_ms - 1000, "message": "before"},
            {"timestamp": now_ms, "message": '{"log":"anchor-row"}'},
            {"timestamp": now_ms + 1000, "message": "after"},
        ],
    )

    query = logs.start_query(
        logGroupName=group,
        startTime=(now_ms // 1000) - 60,
        endTime=(now_ms // 1000) + 60,
        queryString="fields @timestamp, @message, @logStream, @log | sort @timestamp asc | limit 10",
        limit=10,
    )
    results = logs.get_query_results(queryId=query["queryId"])
    assert results["status"] == "Complete"
    assert len(results["results"]) == 3

    def fields_map(row):
        return {cell["field"]: cell["value"] for cell in row}

    rows = [fields_map(row) for row in results["results"]]
    assert all("@ptr" in row and row["@ptr"] for row in rows)
    assert rows[1]["@message"] == '{"log":"anchor-row"}'
    assert rows[1]["@logStream"] == stream
    assert rows[1]["@log"] == group

    record = logs.get_log_record(logRecordPointer=rows[1]["@ptr"], unmask=False)["logRecord"]
    assert record["@message"] == '{"log":"anchor-row"}'
    assert record["@logStream"] == stream
    assert record["@ptr"] == rows[1]["@ptr"]
    assert "_timestamp_ms" not in record


def test_logs_get_log_group_fields_json_and_system(logs):
    """GetLogGroupFields discovers system @* fields and JSON keys with rough percent."""
    group = f"/intg/get-log-group-fields/{_uuid_mod.uuid4().hex[:8]}"
    stream = "stream-a"
    now_ms = int(time.time() * 1000)
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream,
        logEvents=[
            {
                "timestamp": now_ms - 1000,
                "message": json.dumps({"type": "a", "nested": {"level": 1}}),
            },
            {
                "timestamp": now_ms,
                "message": json.dumps({"type": "b", "duration": 13}),
            },
        ],
    )

    resp = logs.get_log_group_fields(logGroupName=group)
    by_name = {f["name"]: f["percent"] for f in resp["logGroupFields"]}
    assert by_name["@timestamp"] == 100
    assert by_name["@message"] == 100
    assert by_name["@logStream"] == 100
    assert by_name["@ptr"] == 100
    assert by_name["@log"] == 100
    assert by_name["type"] == 100
    assert by_name["nested"] == 50
    assert by_name["nested.level"] == 50
    assert by_name["duration"] == 50
    # Sorted by percent desc, then name.
    names = [f["name"] for f in resp["logGroupFields"]]
    assert names == sorted(names, key=lambda n: (-by_name[n], n))


def test_logs_get_log_group_fields_time_window(logs):
    """Optional time searches ±8 minutes; default window is the last 15 minutes."""
    group = f"/intg/glgf-window/{_uuid_mod.uuid4().hex[:8]}"
    stream = "s1"
    now_s = int(time.time())
    now_ms = now_s * 1000
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream,
        logEvents=[
            {"timestamp": now_ms, "message": json.dumps({"in_window": True})},
            {
                "timestamp": (now_s - 20 * 60) * 1000,
                "message": json.dumps({"old_only": True}),
            },
        ],
    )

    default_resp = logs.get_log_group_fields(logGroupName=group)
    default_names = {f["name"] for f in default_resp["logGroupFields"]}
    assert "in_window" in default_names
    assert "old_only" not in default_names

    centered = logs.get_log_group_fields(logGroupName=group, time=now_s - 20 * 60)
    centered_names = {f["name"] for f in centered["logGroupFields"]}
    assert "old_only" in centered_names
    assert "in_window" not in centered_names


def test_logs_get_log_group_fields_identifier_and_validation(logs):
    group = f"/intg/glgf-ident/{_uuid_mod.uuid4().hex[:8]}"
    stream = "s1"
    now_ms = int(time.time() * 1000)
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream,
        logEvents=[{"timestamp": now_ms, "message": json.dumps({"ok": 1})}],
    )

    arn = f"arn:aws:logs:us-east-1:000000000000:log-group:{group}"
    by_arn = logs.get_log_group_fields(logGroupIdentifier=arn)
    assert any(f["name"] == "ok" for f in by_arn["logGroupFields"])

    with pytest.raises(ClientError) as both:
        logs.get_log_group_fields(logGroupName=group, logGroupIdentifier=arn)
    assert both.value.response["Error"]["Code"] == "InvalidParameterException"

    with pytest.raises(ClientError) as missing:
        logs.get_log_group_fields(logGroupName=f"/missing/{_uuid_mod.uuid4().hex[:8]}")
    assert missing.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_insights_filter_sort_limit(logs):
    """CWLI filter/sort/limit: stream equality, like regex, AND, sort, post-filter limit."""
    import uuid as _uuid

    group = f"/intg/insights-filter/{_uuid.uuid4().hex[:8]}"
    stream_a = "nerv-deployment-aaa"
    stream_b = "mbir-deployment-5d66976c69-p8qr6"
    now_ms = int(time.time() * 1000)
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream_a)
    logs.create_log_stream(logGroupName=group, logStreamName=stream_b)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream_a,
        logEvents=[
            {"timestamp": now_ms - 4000, "message": "nerv has a link too"},
            {"timestamp": now_ms - 3000, "message": "nerv other"},
        ],
    )
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream_b,
        logEvents=[
            {"timestamp": now_ms - 2000, "message": "first link event"},
            {"timestamp": now_ms - 1000, "message": "no match here"},
            {"timestamp": now_ms, "message": "second link event"},
            {"timestamp": now_ms + 1000, "message": "third link event"},
        ],
    )

    def fields_map(row):
        return {cell["field"]: cell["value"] for cell in row}

    # @logStream equality
    q1 = logs.start_query(
        logGroupName=group,
        startTime=(now_ms // 1000) - 60,
        endTime=(now_ms // 1000) + 60,
        queryString=(
            f"fields @timestamp, @message, @logStream "
            f"| filter @logStream = '{stream_b}' "
            f"| sort @timestamp asc | limit 20"
        ),
        limit=1000,
    )
    r1 = logs.get_query_results(queryId=q1["queryId"])
    assert r1["status"] == "Complete"
    rows1 = [fields_map(row) for row in r1["results"]]
    assert len(rows1) == 4
    assert all(row["@logStream"] == stream_b for row in rows1)
    assert r1["statistics"]["recordsScanned"] == 6.0
    assert r1["statistics"]["recordsMatched"] == 4.0

    # @message like /link/
    q2 = logs.start_query(
        logGroupName=group,
        startTime=(now_ms // 1000) - 60,
        endTime=(now_ms // 1000) + 60,
        queryString=(
            "fields @timestamp, @message, @logStream "
            "| filter @message like /link/ "
            "| sort @timestamp asc | limit 20"
        ),
        limit=1000,
    )
    r2 = logs.get_query_results(queryId=q2["queryId"])
    rows2 = [fields_map(row) for row in r2["results"]]
    assert len(rows2) == 4  # nerv link + 3 mbir links
    assert all("link" in row["@message"] for row in rows2)

    # AND filters + sort + query limit vs large API limit
    q3 = logs.start_query(
        logGroupName=group,
        startTime=(now_ms // 1000) - 60,
        endTime=(now_ms // 1000) + 60,
        queryString=(
            f"fields @timestamp, @message, @logStream "
            f"| filter @logStream = '{stream_b}' "
            f"| filter @message like /link/ "
            f"| sort @timestamp asc | limit 2"
        ),
        limit=1000,
    )
    r3 = logs.get_query_results(queryId=q3["queryId"])
    rows3 = [fields_map(row) for row in r3["results"]]
    assert len(rows3) == 2
    assert all(row["@logStream"] == stream_b for row in rows3)
    assert all("link" in row["@message"] for row in rows3)
    assert rows3[0]["@message"] == "first link event"
    assert rows3[1]["@message"] == "second link event"
    assert r3["statistics"]["recordsMatched"] == 3.0
    assert r3["statistics"]["recordsScanned"] == 6.0


def test_logs_insights_tomillis_bounds_and_max_items(logs):
    """toMillis(@timestamp) must bound results; GetQueryResults respects maxItems."""
    import uuid as _uuid

    group = f"/intg/insights-tomillis/{_uuid.uuid4().hex[:8]}"
    stream = "pod-a"
    # Fixed epoch ms so query strings stay readable.
    base_ms = 1_775_000_000_000
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream,
        logEvents=[
            {"timestamp": base_ms + 0, "message": "t0"},
            {"timestamp": base_ms + 1000, "message": "t1"},
            {"timestamp": base_ms + 2000, "message": "t2"},
            {"timestamp": base_ms + 3000, "message": "t3"},
            {"timestamp": base_ms + 4000, "message": "t4"},
        ],
    )

    def fields_map(row):
        return {cell["field"]: cell["value"] for cell in row}

    pivot = base_ms + 2000
    start_s = (base_ms // 1000) - 60
    end_s = (base_ms // 1000) + 60

    # After-direction shape used by CWLT surround expand.
    q_after = logs.start_query(
        logGroupName=group,
        startTime=start_s,
        endTime=end_s,
        queryString=(
            f"fields @timestamp, @message, @logStream "
            f"| filter @logStream = '{stream}' "
            f"| filter toMillis(@timestamp) >= {pivot} "
            f"| sort @timestamp asc | limit 10000"
        ),
        limit=10000,
    )
    page1 = logs.get_query_results(queryId=q_after["queryId"], maxItems=2)
    rows1 = [fields_map(row) for row in page1["results"]]
    assert [row["@message"] for row in rows1] == ["t2", "t3"]
    assert "nextToken" in page1
    page2 = logs.get_query_results(
        queryId=q_after["queryId"], maxItems=2, nextToken=page1["nextToken"]
    )
    rows2 = [fields_map(row) for row in page2["results"]]
    assert [row["@message"] for row in rows2] == ["t4"]
    assert "nextToken" not in page2

    # Before-direction shape: nearest earlier events, not the stream head.
    q_before = logs.start_query(
        logGroupName=group,
        startTime=start_s,
        endTime=end_s,
        queryString=(
            f"fields @timestamp, @message, @logStream "
            f"| filter @logStream = '{stream}' "
            f"| filter toMillis(@timestamp) <= {pivot} "
            f"| sort @timestamp desc | limit 10000"
        ),
        limit=10000,
    )
    before = logs.get_query_results(queryId=q_before["queryId"], maxItems=2)
    before_rows = [fields_map(row) for row in before["results"]]
    assert [row["@message"] for row in before_rows] == ["t2", "t1"]


def test_logs_get_log_record_invalid_pointer(logs):
    with pytest.raises(ClientError) as exc:
        logs.get_log_record(logRecordPointer="does-not-exist", unmask=False)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_logs_describe_includes_log_group_arn_without_star(logs):
    import uuid as _uuid

    group = f"/intg/log-group-arn/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    described = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]
    assert described["arn"].endswith(":*")
    assert described["logGroupArn"] == described["arn"].removesuffix(":*")
    assert ":*" not in described["logGroupArn"].split("log-group:")[-1]


def test_logs_describe_reports_the_log_group_class(logs):
    """DescribeLogGroups reports logGroupClass on every group: the member is
    on the LogGroup shape, CreateLogGroup takes it, and "if you omit this
    parameter, the default of STANDARD is used". A consumer that reads it
    back (Terraform's aws_cloudwatch_log_group) plans a replacement when the
    member is missing. Reported by @edersonbrilhante."""
    import uuid as _uuid

    default_group = f"/intg/lg-class/{_uuid.uuid4().hex[:8]}"
    ia_group = f"/intg/lg-class-ia/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=default_group)
    logs.create_log_group(logGroupName=ia_group, logGroupClass="INFREQUENT_ACCESS")
    try:
        described = logs.describe_log_groups(logGroupNamePrefix=default_group)["logGroups"][0]
        assert described["logGroupClass"] == "STANDARD"
        described = logs.describe_log_groups(logGroupNamePrefix=ia_group)["logGroups"][0]
        assert described["logGroupClass"] == "INFREQUENT_ACCESS"
    finally:
        logs.delete_log_group(logGroupName=default_group)
        logs.delete_log_group(logGroupName=ia_group)


def test_logs_create_log_group_refuses_an_unknown_class(logs):
    """logGroupClass is an enum of three values."""
    import uuid as _uuid

    group = f"/intg/lg-class-bad/{_uuid.uuid4().hex[:8]}"
    with pytest.raises(ClientError) as exc:
        logs.create_log_group(logGroupName=group, logGroupClass="ARCHIVE")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert "logGroupClass" in exc.value.response["Error"]["Message"]


def test_logs_describe_reports_the_kms_key(logs):
    """kmsKeyId is on the LogGroup shape and CreateLogGroup takes it; it is
    reported only when the group has one."""
    import uuid as _uuid

    key_arn = f"arn:aws:kms:us-east-1:000000000000:key/{_uuid.uuid4()}"
    group = f"/intg/lg-kms/{_uuid.uuid4().hex[:8]}"
    plain = f"/intg/lg-nokms/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group, kmsKeyId=key_arn)
    logs.create_log_group(logGroupName=plain)
    try:
        described = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]
        assert described["kmsKeyId"] == key_arn
        described = logs.describe_log_groups(logGroupNamePrefix=plain)["logGroups"][0]
        assert "kmsKeyId" not in described
    finally:
        logs.delete_log_group(logGroupName=group)
        logs.delete_log_group(logGroupName=plain)


def test_logs_start_live_tail_receives_put_events(logs):
    """StartLiveTail stays open and receives matching PutLogEvents until disconnect."""
    import threading
    import uuid as _uuid

    group = f"/intg/live-tail/{_uuid.uuid4().hex[:8]}"
    stream = "app/stream-1"
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    arn = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["logGroupArn"]

    started = threading.Event()
    got_events = threading.Event()
    errors: list[BaseException] = []
    seen: list[str] = []
    stream_holder: dict = {}

    def _tail():
        try:
            response = logs.start_live_tail(
                logGroupIdentifiers=[arn],
                logEventFilterPattern="ERROR",
            )
            event_stream = response["responseStream"]
            stream_holder["stream"] = event_stream
            started.set()
            for event in event_stream:
                if "sessionStart" in event:
                    assert event["sessionStart"]["sessionId"]
                    assert arn in event["sessionStart"]["logGroupIdentifiers"]
                    continue
                if "sessionUpdate" not in event:
                    continue
                for item in event["sessionUpdate"].get("sessionResults") or []:
                    seen.append(item["message"])
                    assert item["logStreamName"] == stream
                    assert item["logGroupIdentifier"] == arn
                if "ERROR boom" in seen and "ERROR again" in seen:
                    got_events.set()
                    break
        except BaseException as exc:  # noqa: BLE001 — surface to main thread
            errors.append(exc)
            started.set()
            got_events.set()

    worker = threading.Thread(target=_tail, daemon=True)
    worker.start()
    assert started.wait(10), f"StartLiveTail did not start: {errors}"
    time.sleep(0.3)  # allow session registration on the server

    now_ms = int(time.time() * 1000)
    logs.put_log_events(
        logGroupName=group,
        logStreamName=stream,
        logEvents=[
            {"timestamp": now_ms - 2000, "message": "INFO ok"},
            {"timestamp": now_ms - 1000, "message": "ERROR boom"},
            {"timestamp": now_ms, "message": "ERROR again"},
        ],
    )
    assert got_events.wait(10), f"timed out waiting for Live Tail events; seen={seen} errors={errors}"
    assert not errors, errors
    assert seen == ["ERROR boom", "ERROR again"]

    event_stream = stream_holder.get("stream")
    if event_stream is not None:
        event_stream.close()
    worker.join(timeout=5)


def test_logs_start_live_tail_rejects_star_arn(logs):
    import uuid as _uuid

    group = f"/intg/live-tail-star/{_uuid.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    starred = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["arn"]
    with pytest.raises(ClientError) as exc:
        logs.start_live_tail(logGroupIdentifiers=[starred])
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_filter_with_wildcard(logs):
    """FilterLogEvents with wildcard pattern matches correctly."""
    logs.create_log_group(logGroupName="/qa/logs/wildcard")
    logs.create_log_stream(logGroupName="/qa/logs/wildcard", logStreamName="stream1")
    logs.put_log_events(
        logGroupName="/qa/logs/wildcard",
        logStreamName="stream1",
        logEvents=[
            {"timestamp": int(time.time() * 1000), "message": "ERROR: disk full"},
            {"timestamp": int(time.time() * 1000), "message": "INFO: all good"},
            {"timestamp": int(time.time() * 1000), "message": "ERROR: timeout"},
        ],
    )
    resp = logs.filter_log_events(logGroupName="/qa/logs/wildcard", filterPattern="ERROR*")
    messages = [e["message"] for e in resp["events"]]
    assert all("ERROR" in m for m in messages)
    assert len(messages) == 2

def test_logs_describe_log_groups_prefix(logs):
    """DescribeLogGroups with logGroupNamePrefix filters correctly."""
    logs.create_log_group(logGroupName="/qa/logs/prefix/alpha")
    logs.create_log_group(logGroupName="/qa/logs/prefix/beta")
    logs.create_log_group(logGroupName="/qa/logs/other/gamma")
    resp = logs.describe_log_groups(logGroupNamePrefix="/qa/logs/prefix")
    names = [g["logGroupName"] for g in resp["logGroups"]]
    assert "/qa/logs/prefix/alpha" in names
    assert "/qa/logs/prefix/beta" in names
    assert "/qa/logs/other/gamma" not in names

def test_logs_retention_policy_invalid_value(logs):
    """PutRetentionPolicy with invalid days raises InvalidParameterException."""
    logs.create_log_group(logGroupName="/qa/logs/retention-invalid")
    with pytest.raises(ClientError) as exc:
        logs.put_retention_policy(logGroupName="/qa/logs/retention-invalid", retentionInDays=999)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"

def test_logs_list_tags_for_resource_arn_without_star(logs):
    name = "/tf/regression/arn-no-star"
    logs.create_log_group(logGroupName=name, tags={"env": "test"})
    # Get the ARN as stored (includes :*)
    groups = logs.describe_log_groups(logGroupNamePrefix=name)["logGroups"]
    stored_arn = groups[0]["arn"]
    assert stored_arn.endswith(":*"), f"Expected stored ARN to end with :*, got {stored_arn}"

    # Terraform sends the ARN without :* — this must not raise ResourceNotFoundException
    arn_no_star = stored_arn[:-2]  # strip ':*'
    resp = logs.list_tags_for_resource(resourceArn=arn_no_star)
    assert resp["tags"]["env"] == "test"
    logs.delete_log_group(logGroupName=name)

def test_logs_get_log_events_pagination_stops(logs):
    """GetLogEvents must return the caller's token when at end of stream to stop SDK pagination."""
    group = "/test/pagination-stop"
    stream = "s1"
    logs.create_log_group(logGroupName=group)
    logs.create_log_stream(logGroupName=group, logStreamName=stream)
    logs.put_log_events(
        logGroupName=group, logStreamName=stream,
        logEvents=[
            {"timestamp": 1000, "message": "msg1"},
            {"timestamp": 2000, "message": "msg2"},
        ],
    )

    # First call — get all events
    resp = logs.get_log_events(logGroupName=group, logStreamName=stream, startFromHead=True)
    assert len(resp["events"]) == 2
    fwd_token = resp["nextForwardToken"]

    # Second call with forward token — no more events, token must match what we sent
    resp2 = logs.get_log_events(logGroupName=group, logStreamName=stream, nextToken=fwd_token)
    assert len(resp2["events"]) == 0
    assert resp2["nextForwardToken"] == fwd_token  # same token = stop paginating


# ---------------------------------------------------------------------------
# Destination operations
# ---------------------------------------------------------------------------

def test_logs_put_destination(logs):
    """PutDestination creates a destination and returns its metadata."""
    uid = _uuid_mod.uuid4().hex[:8]
    dest_name = f"test-dest-{uid}"
    target_arn = f"arn:aws:kinesis:us-east-1:000000000000:stream/dest-stream-{uid}"
    role_arn = f"arn:aws:iam::000000000000:role/dest-role-{uid}"

    resp = logs.put_destination(
        destinationName=dest_name,
        targetArn=target_arn,
        roleArn=role_arn,
    )
    dest = resp["destination"]
    assert dest["destinationName"] == dest_name
    assert dest["targetArn"] == target_arn
    assert dest["roleArn"] == role_arn
    assert "arn" in dest
    assert "creationTime" in dest

    # cleanup
    logs.delete_destination(destinationName=dest_name)


def test_logs_destinations_are_region_isolated():
    """CW Logs destinations are region-specific: DescribeDestinations in another
    region must not list one created here (was account-scoped, so it leaked)."""
    import boto3
    from botocore.config import Config

    def cli(r):
        return boto3.client(
            "logs", endpoint_url=_endpoint,
            aws_access_key_id="test", aws_secret_access_key="test",
            region_name=r, config=Config(region_name=r),
        )

    east, west = cli("us-east-1"), cli("us-west-2")
    uid = _uuid_mod.uuid4().hex[:8]
    name = f"region-iso-dest-{uid}"
    east.put_destination(
        destinationName=name,
        targetArn=f"arn:aws:kinesis:us-east-1:000000000000:stream/s-{uid}",
        roleArn=f"arn:aws:iam::000000000000:role/r-{uid}",
    )
    try:
        east_names = [d["destinationName"] for d in east.describe_destinations()["destinations"]]
        west_names = [d["destinationName"] for d in west.describe_destinations()["destinations"]]
        assert name in east_names
        assert name not in west_names
    finally:
        east.delete_destination(destinationName=name)


def test_logs_delete_destination(logs):
    """DeleteDestination removes a destination; deleting again raises ResourceNotFoundException."""
    uid = _uuid_mod.uuid4().hex[:8]
    dest_name = f"test-dest-del-{uid}"
    logs.put_destination(
        destinationName=dest_name,
        targetArn="arn:aws:kinesis:us-east-1:000000000000:stream/s1",
        roleArn="arn:aws:iam::000000000000:role/r1",
    )

    logs.delete_destination(destinationName=dest_name)

    with pytest.raises(ClientError) as exc:
        logs.delete_destination(destinationName=dest_name)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_describe_destinations(logs):
    """DescribeDestinations lists destinations filtered by prefix."""
    uid = _uuid_mod.uuid4().hex[:8]
    name_a = f"desc-dest-{uid}-alpha"
    name_b = f"desc-dest-{uid}-beta"
    name_c = f"other-dest-{uid}"

    for n in (name_a, name_b, name_c):
        logs.put_destination(
            destinationName=n,
            targetArn="arn:aws:kinesis:us-east-1:000000000000:stream/s1",
            roleArn="arn:aws:iam::000000000000:role/r1",
        )

    resp = logs.describe_destinations(DestinationNamePrefix=f"desc-dest-{uid}")
    names = [d["destinationName"] for d in resp["destinations"]]
    assert name_a in names
    assert name_b in names
    assert name_c not in names

    # cleanup
    for n in (name_a, name_b, name_c):
        logs.delete_destination(destinationName=n)


def test_logs_put_destination_policy(logs):
    """PutDestinationPolicy updates the accessPolicy on an existing destination."""
    uid = _uuid_mod.uuid4().hex[:8]
    dest_name = f"test-dest-pol-{uid}"
    logs.put_destination(
        destinationName=dest_name,
        targetArn="arn:aws:kinesis:us-east-1:000000000000:stream/s1",
        roleArn="arn:aws:iam::000000000000:role/r1",
    )

    policy = json.dumps({"Statement": [{"Effect": "Allow", "Principal": "*", "Action": "logs:PutSubscriptionFilter"}]})
    logs.put_destination_policy(destinationName=dest_name, accessPolicy=policy)

    resp = logs.describe_destinations(DestinationNamePrefix=dest_name)
    dest = next(d for d in resp["destinations"] if d["destinationName"] == dest_name)
    assert dest["accessPolicy"] == policy

    # cleanup
    logs.delete_destination(destinationName=dest_name)


# ---------------------------------------------------------------------------
# Account-level resource policies (PutResourcePolicy / DescribeResourcePolicies
# / DeleteResourcePolicy) - distinct from PutDestinationPolicy above (which
# sets accessPolicy on one classic Destination) and from
# PutDeliveryDestinationPolicy (which authorizes the vended-logs delivery
# service for one DeliveryDestination). This family grants log-group-level
# actions such as PutSubscriptionFilter, CreateExportTask or the
# CloudWatch Logs Resource Policy Crossplane manages for cross-service log
# delivery, to any principal named in the policy document.
# ---------------------------------------------------------------------------

def test_logs_resource_policy_crud(logs):
    """Put/Describe/Delete round-trip for an account-level resource policy."""
    uid = _uuid_mod.uuid4().hex[:8]
    name = f"intg-resource-policy-{uid}"
    document = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "AllowLogsDelivery",
                    "Effect": "Allow",
                    "Principal": {"Service": "delivery.logs.amazonaws.com"},
                    "Action": "logs:PutSubscriptionFilter",
                    "Resource": "*",
                }
            ],
        }
    )

    put_resp = logs.put_resource_policy(policyName=name, policyDocument=document)
    assert put_resp["resourcePolicy"]["policyName"] == name
    assert put_resp["resourcePolicy"]["policyDocument"] == document
    assert put_resp["resourcePolicy"]["revisionId"] == put_resp["revisionId"]

    describe_resp = logs.describe_resource_policies()
    policy = next(p for p in describe_resp["resourcePolicies"] if p["policyName"] == name)
    assert policy["policyDocument"] == document

    logs.delete_resource_policy(policyName=name)
    describe_resp = logs.describe_resource_policies()
    assert not any(p["policyName"] == name for p in describe_resp["resourcePolicies"])


def test_logs_resource_policy_requires_name_and_document(logs):
    with pytest.raises(ClientError) as exc:
        logs.put_resource_policy(policyName="", policyDocument="{}")
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"


def test_logs_delete_resource_policy_requires_existing(logs):
    with pytest.raises(ClientError) as exc:
        logs.delete_resource_policy(policyName="does-not-exist")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_put_resource_policy_rejects_stale_revision(logs):
    """expectedRevisionId lets a caller detect concurrent modification."""
    uid = _uuid_mod.uuid4().hex[:8]
    name = f"intg-resource-policy-rev-{uid}"
    put_resp = logs.put_resource_policy(policyName=name, policyDocument="{}")
    stale_revision = put_resp["revisionId"] + "-stale"

    with pytest.raises(ClientError) as exc:
        logs.put_resource_policy(
            policyName=name, policyDocument="{}", expectedRevisionId=stale_revision,
        )
    assert exc.value.response["Error"]["Code"] == "OperationAbortedException"

    logs.delete_resource_policy(policyName=name)


def test_logs_resource_scoped_policy_lives_on_its_log_group(logs):
    uid = _uuid_mod.uuid4().hex[:8]
    group = f"/intg/resource-policy/{uid}"
    logs.create_log_group(logGroupName=group)
    arn = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["arn"]
    try:
        with pytest.raises(ClientError) as exc:
            logs.put_resource_policy(policyDocument="{}",
                                     resourceArn=arn.replace(uid, "missing"))
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

        first = logs.put_resource_policy(policyDocument="{}", resourceArn=arn)
        assert first["resourcePolicy"]["policyScope"] == "RESOURCE"
        with pytest.raises(ClientError) as exc:  # a second write needs the current revision
            logs.put_resource_policy(policyDocument="{}", resourceArn=arn)
        assert exc.value.response["Error"]["Code"] == "OperationAbortedException"
        second = logs.put_resource_policy(policyDocument="{}", resourceArn=arn,
                                          expectedRevisionId=first["revisionId"])

        assert all(p["policyScope"] == "ACCOUNT"
                   for p in logs.describe_resource_policies()["resourcePolicies"])
        listed = logs.describe_resource_policies(resourceArn=arn)["resourcePolicies"]
        assert [p["revisionId"] for p in listed] == [second["revisionId"]]
        scoped = logs.describe_resource_policies(policyScope="RESOURCE")["resourcePolicies"]
        assert any(p.get("resourceArn") == arn for p in scoped)

        logs.delete_resource_policy(policyName="p", resourceArn=arn,
                                    expectedRevisionId=second["revisionId"])
        assert logs.describe_resource_policies(resourceArn=arn)["resourcePolicies"] == []
    finally:
        logs.delete_log_group(logGroupName=group)


def test_logs_resource_scoped_policy_takes_resource_arn_alone(logs):
    """A log group's policy named by resourceArn alone has no name and a counter revision."""
    uid = _uuid_mod.uuid4().hex[:8]
    group = f"/intg/resource-policy-arn/{uid}"
    logs.create_log_group(logGroupName=group)
    arn = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["logGroupArn"]
    try:
        first = logs.put_resource_policy(policyDocument="{}", resourceArn=arn)
        assert first["revisionId"] == "1"
        assert first["resourcePolicy"]["policyScope"] == "RESOURCE"
        assert "policyName" not in first["resourcePolicy"]
        assert "revisionId" not in first["resourcePolicy"]
        second = logs.put_resource_policy(policyDocument="{}", resourceArn=arn, expectedRevisionId="1")
        assert second["revisionId"] == "2"
        listed = logs.describe_resource_policies(resourceArn=arn, policyScope="RESOURCE")["resourcePolicies"]
        assert [(p.get("policyName"), p["revisionId"]) for p in listed] == [(None, "2")]
        logs.delete_resource_policy(resourceArn=arn, expectedRevisionId="2")
        assert logs.put_resource_policy(policyDocument="{}", resourceArn=arn)["revisionId"] == "1"
    finally:
        logs.delete_log_group(logGroupName=group)


def test_logs_resource_scoped_policy_revision_checks(logs):
    """A log group's policy is written and deleted against its current revision only."""
    uid = _uuid_mod.uuid4().hex[:8]
    group = f"/intg/resource-policy-rev/{uid}"
    logs.create_log_group(logGroupName=group)
    arn = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["logGroupArn"]

    def refused(call, **kwargs):
        with pytest.raises(ClientError) as exc:
            call(resourceArn=arn, **kwargs)
        return exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]

    conflict = ("OperationAbortedException",
                "A conflicting operation is currently in progress against this resource. Please try again.")
    invalid = ("InvalidParameterException", "Invalid ExpectedRevisionId")
    try:
        assert refused(logs.put_resource_policy, policyDocument="{}", expectedRevisionId="1") == conflict
        assert refused(logs.delete_resource_policy) == (
            "ResourceNotFoundException", "No policy found for ResourceArn")
        logs.put_resource_policy(policyDocument="{}", resourceArn=arn)
        assert refused(logs.put_resource_policy, policyDocument="{}") == conflict
        assert refused(logs.put_resource_policy, policyDocument="{}", expectedRevisionId="7") == invalid
        assert refused(logs.delete_resource_policy) == invalid
        assert refused(logs.delete_resource_policy, expectedRevisionId="7") == invalid
    finally:
        logs.delete_log_group(logGroupName=group)


@pytest.mark.parametrize("call, action", [
    ("put_resource_policy", "PutResourcePolicy"),
    ("delete_resource_policy", "DeleteResourcePolicy"),
])
def test_logs_resource_policy_needs_name_or_resource_arn(logs, call, action):
    kwargs = {"policyDocument": "{}"} if call == "put_resource_policy" else {}
    with pytest.raises(ClientError) as exc:
        getattr(logs, call)(**kwargs)
    assert exc.value.response["Error"]["Code"] == "InvalidParameterException"
    assert exc.value.response["Error"]["Message"] == f"{action} request must contain policy name or resource arn."


def test_logs_resource_policy_error_messages(logs):
    with pytest.raises(ClientError) as exc:
        logs.delete_resource_policy(policyName="does-not-exist")
    assert exc.value.response["Error"]["Message"] == "Policy with name [does-not-exist] does not exist."
    with pytest.raises(ClientError) as exc:
        logs.describe_resource_policies(policyScope="OTHER")
    assert exc.value.response["Error"]["Message"] == (
        "1 validation error detected: Value at 'policyScope' failed to satisfy constraint: "
        "Member must satisfy enum value set: [ACCOUNT, RESOURCE]")


@pytest.mark.serial
def test_logs_account_resource_policies_are_limited_to_ten(logs):
    existing = len(logs.describe_resource_policies()["resourcePolicies"])
    uid = _uuid_mod.uuid4().hex[:8]
    created = [f"intg-limit-{uid}-{i}" for i in range(10 - existing)]
    try:
        for name in created:
            logs.put_resource_policy(policyName=name, policyDocument="{}")
        with pytest.raises(ClientError) as exc:
            logs.put_resource_policy(policyName=f"intg-limit-{uid}-over", policyDocument="{}")
        assert exc.value.response["Error"]["Code"] == "LimitExceededException"
    finally:
        for name in created:
            logs.delete_resource_policy(policyName=name)


# ---------------------------------------------------------------------------
# ARN-based tagging operations (TagResource / UntagResource)
# ---------------------------------------------------------------------------

def test_logs_tag_resource(logs):
    """TagResource adds tags to a log group resolved by ARN."""
    uid = _uuid_mod.uuid4().hex[:8]
    group = f"/intg/tag-resource/{uid}"
    logs.create_log_group(logGroupName=group)

    groups = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"]
    arn = groups[0]["arn"].removesuffix(":*")

    logs.tag_resource(resourceArn=arn, tags={"team": "platform", "env": "staging"})

    resp = logs.list_tags_for_resource(resourceArn=arn)
    assert resp["tags"]["team"] == "platform"
    assert resp["tags"]["env"] == "staging"

    # cleanup
    logs.delete_log_group(logGroupName=group)


def test_logs_untag_resource(logs):
    """UntagResource removes tags from a log group resolved by ARN."""
    uid = _uuid_mod.uuid4().hex[:8]
    group = f"/intg/untag-resource/{uid}"
    logs.create_log_group(logGroupName=group, tags={"keep": "yes", "remove": "me"})

    groups = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"]
    arn = groups[0]["arn"].removesuffix(":*")

    logs.untag_resource(resourceArn=arn, tagKeys=["remove"])

    resp = logs.list_tags_for_resource(resourceArn=arn)
    assert resp["tags"]["keep"] == "yes"
    assert "remove" not in resp["tags"]

    # cleanup
    logs.delete_log_group(logGroupName=group)


# ---------------------------------------------------------------------------
# StopQuery
# ---------------------------------------------------------------------------

def test_logs_stop_query(logs):
    """StopQuery cancels a running query and sets its status to Cancelled."""
    uid = _uuid_mod.uuid4().hex[:8]
    group = f"/intg/stop-query/{uid}"
    logs.create_log_group(logGroupName=group)

    start_resp = logs.start_query(
        logGroupName=group,
        startTime=int(time.time()) - 3600,
        endTime=int(time.time()),
        queryString="fields @timestamp | limit 5",
    )
    query_id = start_resp["queryId"]

    stop_resp = logs.stop_query(queryId=query_id)
    assert stop_resp["success"] is True

    results = logs.get_query_results(queryId=query_id)
    assert results["status"] == "Cancelled"

    # cleanup
    logs.delete_log_group(logGroupName=group)


# ---------------------------------------------------------------------------
# Log Delivery API (PutDeliverySource / DeliveryDestination / Create+Describe)
# ---------------------------------------------------------------------------

def test_logs_delivery_source_crud(logs):
    """Put/Get/Describe/Delete round-trip for a delivery source.

    Per AWS's contract ``PutDeliverySource`` is idempotent (upsert)
    and ``DescribeDeliverySources`` must include the record after
    creation.
    """
    uid = _uuid_mod.uuid4().hex[:8]
    src_name = f"intg-src-{uid}"
    resource_arn = f"arn:aws:bedrock:us-east-1:000000000000:model/anthropic.x-{uid}"

    put_resp = logs.put_delivery_source(
        name=src_name,
        resourceArn=resource_arn,
        logType="APPLICATION_LOGS",
    )
    assert put_resp["deliverySource"]["name"] == src_name
    assert put_resp["deliverySource"]["resourceArns"] == [resource_arn]
    assert put_resp["deliverySource"]["logType"] == "APPLICATION_LOGS"
    assert put_resp["deliverySource"]["arn"].endswith(f":delivery-source:{src_name}")

    get_resp = logs.get_delivery_source(name=src_name)
    assert get_resp["deliverySource"]["logType"] == "APPLICATION_LOGS"

    describe_resp = logs.describe_delivery_sources()
    assert any(s["name"] == src_name for s in describe_resp["deliverySources"])

    logs.delete_delivery_source(name=src_name)
    with pytest.raises(ClientError) as exc:
        logs.get_delivery_source(name=src_name)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_delivery_destination_crud(logs):
    """Put/Get/Describe/Delete round-trip for a delivery destination."""
    uid = _uuid_mod.uuid4().hex[:8]
    dest_name = f"intg-dest-{uid}"
    dest_resource_arn = f"arn:aws:logs:us-east-1:000000000000:log-group:/intg/delivery-{uid}:*"

    put_resp = logs.put_delivery_destination(
        name=dest_name,
        deliveryDestinationConfiguration={
            "destinationResourceArn": dest_resource_arn,
        },
    )
    assert put_resp["deliveryDestination"]["name"] == dest_name
    assert (
        put_resp["deliveryDestination"]["deliveryDestinationConfiguration"]["destinationResourceArn"]
        == dest_resource_arn
    )
    assert put_resp["deliveryDestination"]["arn"].endswith(f":delivery-destination:{dest_name}")

    get_resp = logs.get_delivery_destination(name=dest_name)
    assert (
        get_resp["deliveryDestination"]["deliveryDestinationConfiguration"]["destinationResourceArn"]
        == dest_resource_arn
    )

    describe_resp = logs.describe_delivery_destinations()
    assert any(d["name"] == dest_name for d in describe_resp["deliveryDestinations"])

    logs.delete_delivery_destination(name=dest_name)


def test_logs_delivery_destination_policy_crud(logs):
    """Put/Get/Delete round-trip for a delivery destination policy."""
    uid = _uuid_mod.uuid4().hex[:8]
    dest_name = f"intg-dest-{uid}"
    dest_resource_arn = f"arn:aws:logs:us-east-1:000000000000:log-group:/intg/delivery-{uid}:*"

    dest_resp = logs.put_delivery_destination(
        name=dest_name,
        deliveryDestinationConfiguration={
            "destinationResourceArn": dest_resource_arn,
        },
    )
    dest_arn = dest_resp["deliveryDestination"]["arn"]
    policy = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "AllowCWLDelivery",
                    "Effect": "Allow",
                    "Principal": {"Service": "delivery.logs.amazonaws.com"},
                    "Action": "logs:CreateDelivery",
                    "Resource": dest_arn,
                }
            ],
        }
    )

    put_resp = logs.put_delivery_destination_policy(
        deliveryDestinationName=dest_name,
        deliveryDestinationPolicy=policy,
    )
    assert put_resp["policy"]["deliveryDestinationPolicy"] == policy

    get_resp = logs.get_delivery_destination_policy(deliveryDestinationName=dest_name)
    assert get_resp["policy"]["deliveryDestinationPolicy"] == policy

    logs.delete_delivery_destination_policy(deliveryDestinationName=dest_name)
    with pytest.raises(ClientError) as exc:
        logs.get_delivery_destination_policy(deliveryDestinationName=dest_name)
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    logs.delete_delivery_destination(name=dest_name)


def test_logs_delivery_destination_policy_requires_existing_destination(logs):
    """PutDeliveryDestinationPolicy on an unknown destination is ResourceNotFoundException."""
    with pytest.raises(ClientError) as exc:
        logs.put_delivery_destination_policy(
            deliveryDestinationName="does-not-exist",
            deliveryDestinationPolicy="{}",
        )
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_logs_delivery_create_binds_source_and_destination(logs):
    """CreateDelivery wires a source to a destination and returns a delivery id/ARN."""
    uid = _uuid_mod.uuid4().hex[:8]
    src_name = f"intg-src-{uid}"
    dest_name = f"intg-dest-{uid}"

    logs.put_delivery_source(
        name=src_name,
        resourceArn=f"arn:aws:bedrock:us-east-1:000000000000:model/test-{uid}",
        logType="APPLICATION_LOGS",
    )
    dest_resp = logs.put_delivery_destination(
        name=dest_name,
        deliveryDestinationConfiguration={
            "destinationResourceArn": f"arn:aws:logs:us-east-1:000000000000:log-group:/intg/d-{uid}:*",
        },
    )
    dest_arn = dest_resp["deliveryDestination"]["arn"]

    create_resp = logs.create_delivery(
        deliverySourceName=src_name,
        deliveryDestinationArn=dest_arn,
    )
    delivery = create_resp["delivery"]
    assert delivery["deliverySourceName"] == src_name
    assert delivery["deliveryDestinationArn"] == dest_arn
    assert delivery["arn"].startswith("arn:aws:logs:")

    describe_resp = logs.describe_deliveries()
    assert any(d["id"] == delivery["id"] for d in describe_resp["deliveries"])

    logs.delete_delivery(id=delivery["id"])
    logs.delete_delivery_destination(name=dest_name)
    logs.delete_delivery_source(name=src_name)


# ---------------------------------------------------------------------------
# Log Delivery — validation & AWS-derived fields (hardening)
# ---------------------------------------------------------------------------

def test_logs_delivery_source_service_derived_from_resource_arn(logs):
    """PutDeliverySource must set ``service`` from the resource ARN, ignoring
    any value the caller sends. AWS treats this as a server-computed
    field — callers cannot override it."""
    uid = _uuid_mod.uuid4().hex[:8]
    src_name = f"intg-svc-{uid}"
    resp = logs.put_delivery_source(
        name=src_name,
        resourceArn=f"arn:aws:bedrock:us-east-1:000000000000:model/anthropic.claude-{uid}",
        logType="APPLICATION_LOGS",
    )
    assert resp["deliverySource"]["service"] == "bedrock"
    logs.delete_delivery_source(name=src_name)


def test_logs_delivery_source_rejects_malformed_resource_arn(logs):
    """Malformed delivery source ARNs fail before any source is stored."""
    uid = _uuid_mod.uuid4().hex[:8]
    with pytest.raises(ClientError) as exc:
        logs.put_delivery_source(
            name=f"intg-svc-malformed-{uid}",
            resourceArn="not-an-arn",
            logType="APPLICATION_LOGS",
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"


@pytest.mark.parametrize(
    ("resource_arn", "expected_code"),
    [
        ("arn:aws:bedrock:us-west-2:000000000000:knowledge-base/test", "ValidationException"),
        ("arn:aws:bedrock:us-east-1:111111111111:knowledge-base/test", "ValidationException"),
        ("arn:aws:sns:us-east-1:000000000000:test", "ResourceNotFoundException"),
    ],
)
def test_logs_delivery_source_rejects_wrong_scope_resource_arns(logs, resource_arn, expected_code):
    uid = _uuid_mod.uuid4().hex[:8]
    with pytest.raises(ClientError) as exc:
        logs.put_delivery_source(
            name=f"intg-svc-scope-{uid}",
            resourceArn=resource_arn,
            logType="APPLICATION_LOGS",
        )
    assert exc.value.response["Error"]["Code"] == expected_code


def test_logs_delivery_destination_type_derived_from_arn(logs):
    """PutDeliveryDestination must compute ``deliveryDestinationType`` from
    the destinationResourceArn (S3 / CWL / FH)."""
    uid = _uuid_mod.uuid4().hex[:8]
    cases = [
        (f"arn:aws:s3:::bucket-{uid}", "S3"),
        (f"arn:aws:logs:us-east-1:000000000000:log-group:/intg/{uid}:*", "CWL"),
        (f"arn:aws:firehose:us-east-1:000000000000:deliverystream/{uid}", "FH"),
    ]
    for i, (arn, expected_type) in enumerate(cases):
        dest_name = f"intg-type-{uid}-{i}"
        resp = logs.put_delivery_destination(
            name=dest_name,
            deliveryDestinationConfiguration={"destinationResourceArn": arn},
        )
        assert resp["deliveryDestination"]["deliveryDestinationType"] == expected_type
        logs.delete_delivery_destination(name=dest_name)


@pytest.mark.parametrize(
    "destination_resource_arn",
    [
        "arn:aws:logs:us-west-2:000000000000:log-group:/intg/foreign:*",
        "arn:aws:logs:us-east-1:111111111111:log-group:/intg/bogus:*",
        "arn:aws:firehose:us-west-2:000000000000:deliverystream/foreign",
        "arn:aws:firehose:us-east-1:111111111111:deliverystream/bogus",
        "arn:aws:s3:us-east-1:000000000000:bucket-with-region",
    ],
)
def test_logs_delivery_destination_rejects_wrong_scope_target_arns(logs, destination_resource_arn):
    uid = _uuid_mod.uuid4().hex[:8]
    with pytest.raises(ClientError) as exc:
        logs.put_delivery_destination(
            name=f"intg-dest-scope-{uid}",
            deliveryDestinationConfiguration={"destinationResourceArn": destination_resource_arn},
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_logs_delivery_destination_rejects_unknown_output_format(logs):
    """outputFormat outside the AWS-allowed set is rejected."""
    uid = _uuid_mod.uuid4().hex[:8]
    with pytest.raises(ClientError) as exc:
        logs.put_delivery_destination(
            name=f"intg-bad-{uid}",
            outputFormat="yaml",
            deliveryDestinationConfiguration={
                "destinationResourceArn": f"arn:aws:logs:us-east-1:000000000000:log-group:/x/{uid}:*",
            },
        )
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_logs_delivery_destination_rejects_unsupported_target(logs):
    """destinationResourceArn that isn't S3/CWL/FH is rejected upfront."""
    uid = _uuid_mod.uuid4().hex[:8]
    cases = [
        "not-an-arn",
        f"arn:aws:lambda:us-east-1:000000000000:function:anything-{uid}",
    ]
    for i, arn in enumerate(cases):
        with pytest.raises(ClientError) as exc:
            logs.put_delivery_destination(
                name=f"intg-bad-target-{uid}-{i}",
                deliveryDestinationConfiguration={
                    "destinationResourceArn": arn,
                },
            )
        assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_logs_create_delivery_requires_destination_to_exist(logs):
    """CreateDelivery pointed at a non-existent destination must raise
    ResourceNotFoundException (real AWS cannot ship to an unknown sink)."""
    uid = _uuid_mod.uuid4().hex[:8]
    src_name = f"intg-src-{uid}"
    logs.put_delivery_source(
        name=src_name,
        resourceArn=f"arn:aws:bedrock:us-east-1:000000000000:model/claude-{uid}",
        logType="APPLICATION_LOGS",
    )
    try:
        with pytest.raises(ClientError) as exc:
            logs.create_delivery(
                deliverySourceName=src_name,
                deliveryDestinationArn=f"arn:aws:logs:us-east-1:000000000000:delivery-destination:never-created-{uid}",
            )
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    finally:
        logs.delete_delivery_source(name=src_name)


@pytest.mark.parametrize(
    ("delivery_destination_arn", "expected_code"),
    [
        ("arn:aws:logs:us-west-2:000000000000:delivery-destination:foreign", "ValidationException"),
        ("arn:aws:logs:us-east-1:111111111111:delivery-destination:bogus", "AccessDeniedException"),
        ("not-an-arn", "ValidationException"),
        ("arn:aws:sns:us-east-1:000000000000:not-a-delivery-destination", "ValidationException"),
    ],
)
def test_logs_create_delivery_rejects_invalid_destination_arn_before_source(logs, delivery_destination_arn, expected_code):
    uid = _uuid_mod.uuid4().hex[:8]
    with pytest.raises(ClientError) as exc:
        logs.create_delivery(
            deliverySourceName=f"missing-src-{uid}",
            deliveryDestinationArn=delivery_destination_arn,
        )
    assert exc.value.response["Error"]["Code"] == expected_code


def test_logs_create_delivery_rejects_duplicate_pair(logs):
    """AWS allows at most one Delivery per (source, destination) pair;
    a second CreateDelivery against the same pair raises
    ConflictException."""
    uid = _uuid_mod.uuid4().hex[:8]
    src_name = f"intg-dup-src-{uid}"
    dest_name = f"intg-dup-dest-{uid}"

    logs.put_delivery_source(
        name=src_name,
        resourceArn=f"arn:aws:bedrock:us-east-1:000000000000:model/x-{uid}",
        logType="APPLICATION_LOGS",
    )
    dest_resp = logs.put_delivery_destination(
        name=dest_name,
        deliveryDestinationConfiguration={
            "destinationResourceArn": f"arn:aws:logs:us-east-1:000000000000:log-group:/intg/d-{uid}:*",
        },
    )
    dest_arn = dest_resp["deliveryDestination"]["arn"]

    try:
        first = logs.create_delivery(
            deliverySourceName=src_name,
            deliveryDestinationArn=dest_arn,
        )

        with pytest.raises(ClientError) as exc:
            logs.create_delivery(
                deliverySourceName=src_name,
                deliveryDestinationArn=dest_arn,
            )
        assert exc.value.response["Error"]["Code"] == "ConflictException"

        logs.delete_delivery(id=first["delivery"]["id"])
    finally:
        logs.delete_delivery_destination(name=dest_name)
        logs.delete_delivery_source(name=src_name)


# ========== from test_cloudwatch_logs_persistence.py ==========
# CloudWatch Logs persistence symmetry.
import importlib

import pytest

from ministack.core import persistence


def _module():
    return importlib.import_module("ministack.services.cloudwatch_logs")


def test_get_log_record_inprocess_round_trip():
    """Handler-level coverage without a running gateway (CI-friendly)."""
    import json as _json

    from ministack.core.responses import set_request_account_id, set_request_region

    mod = _module()
    mod.reset()
    set_request_account_id("test")
    set_request_region("us-east-1")

    group = "/aws/lambda/get-log-record-unit"
    stream = "stream-a"
    now_ms = 1_700_000_000_000

    assert mod._create_log_group({"logGroupName": group})[0] == 200
    assert mod._create_log_stream({"logGroupName": group, "logStreamName": stream})[0] == 200
    put = mod._put_log_events({
        "logGroupName": group,
        "logStreamName": stream,
        "logEvents": [
            {"timestamp": now_ms - 1000, "message": "before"},
            {"timestamp": now_ms, "message": "anchor"},
            {"timestamp": now_ms + 1000, "message": "after"},
        ],
    })
    assert put[0] == 200

    start = mod._start_query({
        "logGroupName": group,
        "startTime": (now_ms // 1000) - 10,
        "endTime": (now_ms // 1000) + 10,
        "queryString": "fields @timestamp, @message, @logStream, @log | limit 10",
        "limit": 10,
    })
    assert start[0] == 200
    query_id = _json.loads(start[2])["queryId"]

    results = mod._get_query_results({"queryId": query_id})
    assert results[0] == 200
    body = _json.loads(results[2])
    assert body["status"] == "Complete"
    assert len(body["results"]) == 3
    middle = {cell["field"]: cell["value"] for cell in body["results"][1]}
    assert middle["@message"] == "anchor"
    ptr = middle["@ptr"]

    record_resp = mod._get_log_record({"logRecordPointer": ptr, "unmask": False})
    assert record_resp[0] == 200
    record = _json.loads(record_resp[2])["logRecord"]
    assert record["@message"] == "anchor"
    assert record["@logStream"] == stream
    assert record["@log"] == group
    assert "_timestamp_ms" not in record

    bad = mod._get_log_record({"logRecordPointer": "missing"})
    assert bad[0] == 400
    assert _json.loads(bad[2])["__type"] == "InvalidParameterException"
    mod.reset()


def test_get_log_group_fields_inprocess():
    """Handler-level GetLogGroupFields coverage without a running gateway."""
    import json as _json

    from ministack.core.responses import set_request_account_id, set_request_region

    mod = _module()
    mod.reset()
    set_request_account_id("000000000000")
    set_request_region("us-east-1")

    # Indexed array paths match AWS Insights discovery (items.0.id, not items.id).
    assert mod._json_field_names('{"items":[{"id":1}],"tags":["a"]}') == {
        "items",
        "items.0",
        "items.0.id",
        "tags",
        "tags.0",
    }

    group = "/aws/lambda/get-log-group-fields-unit"
    stream = "stream-a"
    # Mid-second ms timestamp: default window must not floor "now" away.
    now_ms = int(time.time() * 1000)
    if now_ms % 1000 == 0:
        now_ms += 1
    now_s = now_ms // 1000

    assert mod._create_log_group({"logGroupName": group})[0] == 200
    assert mod._create_log_stream({"logGroupName": group, "logStreamName": stream})[0] == 200
    put = mod._put_log_events({
        "logGroupName": group,
        "logStreamName": stream,
        "logEvents": [
            {
                "timestamp": now_ms - 1000,
                "message": _json.dumps({
                    "type": "a",
                    "nested": {"level": 1},
                    "items": [{"id": 1}],
                }),
            },
            {
                "timestamp": now_ms,
                "message": _json.dumps({"type": "b", "duration": 13}),
            },
            {
                "timestamp": (now_s - 20 * 60) * 1000,
                "message": _json.dumps({"old_only": True}),
            },
        ],
    })
    assert put[0] == 200

    resp = mod._get_log_group_fields({"logGroupName": group})
    assert resp[0] == 200
    body = _json.loads(resp[2])
    by_name = {f["name"]: f["percent"] for f in body["logGroupFields"]}
    assert by_name["@timestamp"] == 100
    assert by_name["@message"] == 100
    assert by_name["type"] == 100
    assert by_name["nested.level"] == 50
    assert by_name["duration"] == 50
    assert by_name["items.0.id"] == 50
    assert "items.id" not in by_name
    assert "old_only" not in by_name

    centered = mod._get_log_group_fields({"logGroupName": group, "time": now_s - 20 * 60})
    assert centered[0] == 200
    centered_names = {f["name"] for f in _json.loads(centered[2])["logGroupFields"]}
    assert "old_only" in centered_names
    assert "type" not in centered_names

    arn = f"arn:aws:logs:us-east-1:000000000000:log-group:{group}"
    by_arn = mod._get_log_group_fields({"logGroupIdentifier": arn})
    assert by_arn[0] == 200
    assert any(f["name"] == "type" for f in _json.loads(by_arn[2])["logGroupFields"])

    both = mod._get_log_group_fields({"logGroupName": group, "logGroupIdentifier": arn})
    assert both[0] == 400
    assert _json.loads(both[2])["__type"] == "InvalidParameterException"

    missing = mod._get_log_group_fields({"logGroupName": "/missing/group"})
    assert missing[0] == 400
    assert _json.loads(missing[2])["__type"] == "ResourceNotFoundException"
    mod.reset()


@pytest.fixture(autouse=True)
def _enable_persistence(monkeypatch, tmp_path):
    """Force PERSIST_STATE on and point STATE_DIR at a tmp dir for the
    duration of each test so save_state / load_state actually write and
    read JSON instead of short-circuiting."""
    monkeypatch.setattr(persistence, "PERSIST_STATE", True)
    monkeypatch.setattr(persistence, "STATE_DIR", str(tmp_path))


def _round_trip(mod, svc_key="cloudwatch_logs"):
    """Simulate a full warm-boot through the on-disk JSON path."""
    persistence.save_state(svc_key, mod.get_state())
    mod.reset()
    loaded = persistence.load_state(svc_key)
    assert loaded is not None, (
        f"persistence.load_state({svc_key!r}) returned None — state "
        "file was not written by save_state(). Check get_state() "
        "correctness and that PERSIST_STATE is True."
    )
    mod.load_persisted_state(loaded)


# ── _destinations ──────────────────────────────────────────────────────

def test_destinations_survive_warm_boot():
    mod = _module()
    mod.reset()
    mod._destinations["my-dest"] = {
        "destinationName": "my-dest",
        "targetArn": "arn:aws:kinesis:us-east-1:000000000000:stream/log-stream",
        "roleArn": "arn:aws:iam::000000000000:role/CWLtoKinesis",
        "accessPolicy": "",
        "arn": "arn:aws:logs:us-east-1:000000000000:destination:my-dest",
        "creationTime": 1700000000000,
    }

    _round_trip(mod)

    assert "my-dest" in mod._destinations, (
        "CloudWatch Logs destination lost across get_state → restore_state — "
        "_destinations must be in both."
    )
    assert mod._destinations["my-dest"]["targetArn"].endswith(":stream/log-stream")
    mod.reset()


# ── _metric_filters ────────────────────────────────────────────────────

def test_metric_filters_survive_warm_boot():
    mod = _module()
    mod.reset()
    # Create the parent log group first — _put_metric_filter would normally
    # require it; we mirror that pre-condition for realism.
    mod._log_groups["/aws/lambda/foo"] = {
        "arn": "arn:aws:logs:us-east-1:000000000000:log-group:/aws/lambda/foo:*",
        "creationTime": 1700000000000,
        "retentionInDays": None,
        "tags": {},
        "subscriptionFilters": {},
        "streams": {},
    }
    mod._metric_filters[("/aws/lambda/foo", "ErrorCount")] = {
        "filterName": "ErrorCount",
        "logGroupName": "/aws/lambda/foo",
        "filterPattern": "ERROR",
        "metricTransformations": [{
            "metricName": "Errors",
            "metricNamespace": "Lambda",
            "metricValue": "1",
        }],
        "creationTime": 1700000000000,
    }

    _round_trip(mod)

    assert ("/aws/lambda/foo", "ErrorCount") in mod._metric_filters, (
        "Metric filter lost across get_state → restore_state — "
        "_metric_filters must be in both. Tuple keys are round-tripped "
        "by AccountRegionScopedDict's JSON encoder hook."
    )
    mod.reset()


def test_legacy_metric_filters_restore_to_log_group_region():
    from ministack.core.responses import AccountScopedDict, get_region, set_request_region

    mod = _module()
    mod.reset()
    group = f"/aws/lambda/legacy-filter-{_uuid_mod.uuid4().hex[:8]}"
    original_region = get_region()

    legacy_metric_filters = AccountScopedDict()
    legacy_metric_filters[(group, "ErrorCount")] = {
        "filterName": "ErrorCount",
        "logGroupName": group,
        "filterPattern": "ERROR",
        "metricTransformations": [{
            "metricName": "Errors",
            "metricNamespace": "Lambda",
            "metricValue": "1",
        }],
        "creationTime": 1700000000000,
    }

    try:
        set_request_region("us-east-1")
        mod.load_persisted_state({
            "log_groups": {
                group: {
                    "arn": f"arn:aws:logs:us-west-2:000000000000:log-group:{group}:*",
                    "creationTime": 1700000000000,
                    "retentionInDays": None,
                    "tags": {},
                    "subscriptionFilters": {},
                    "streams": {},
                },
            },
            "metric_filters": legacy_metric_filters,
        })

        set_request_region("us-west-2")
        assert (group, "ErrorCount") in mod._metric_filters
        set_request_region("us-east-1")
        assert (group, "ErrorCount") not in mod._metric_filters
    finally:
        set_request_region(original_region)
        mod.reset()


# ── _queries ───────────────────────────────────────────────────────────

def test_queries_survive_warm_boot():
    mod = _module()
    mod.reset()
    mod._queries["q-12345"] = {
        "queryId": "q-12345",
        "logGroupName": "/aws/lambda/foo",
        "startTime": 1700000000,
        "endTime": 1700001000,
        "queryString": "fields @timestamp, @message | limit 20",
        "status": "Complete",
    }

    _round_trip(mod)

    assert "q-12345" in mod._queries, (
        "CloudWatch Logs Insights query lost across get_state → "
        "restore_state — _queries must be in both."
    )
    mod.reset()


def test_queries_are_region_scoped():
    from ministack.core.responses import get_region, set_request_region

    mod = _module()
    mod.reset()
    original_region = get_region()

    try:
        set_request_region("us-east-1")
        assert mod._create_log_group({"logGroupName": "/aws/lambda/query-east"})[0] == 200
        east = mod._start_query({
            "logGroupName": "/aws/lambda/query-east",
            "startTime": 1,
            "endTime": 2,
            "queryString": "fields @message",
        })
        east_id = json.loads(east[2])["queryId"]

        set_request_region("us-west-2")
        assert mod._create_log_group({"logGroupName": "/aws/lambda/query-west"})[0] == 200
        west = mod._start_query({
            "logGroupName": "/aws/lambda/query-west",
            "startTime": 1,
            "endTime": 2,
            "queryString": "fields @message",
        })
        west_id = json.loads(west[2])["queryId"]

        assert west_id in mod._queries
        assert east_id not in mod._queries
        missing = mod._get_query_results({"queryId": east_id})
        assert missing[0] == 400

        set_request_region("us-east-1")
        assert east_id in mod._queries
        assert west_id not in mod._queries
        found = mod._get_query_results({"queryId": east_id})
        assert json.loads(found[2])["status"] == "Complete"
    finally:
        set_request_region(original_region)
        mod.reset()


def test_legacy_queries_restore_to_log_group_region():
    from ministack.core.responses import AccountScopedDict, get_region, set_request_region

    mod = _module()
    mod.reset()
    original_region = get_region()
    group = f"/aws/lambda/legacy-query-{_uuid_mod.uuid4().hex[:8]}"

    legacy_queries = AccountScopedDict()
    legacy_queries["q-legacy"] = {
        "queryId": "q-legacy",
        "logGroupName": group,
        "startTime": 1700000000,
        "endTime": 1700001000,
        "queryString": "fields @message",
        "status": "Complete",
    }

    try:
        set_request_region("us-east-1")
        mod.load_persisted_state({
            "log_groups": {
                group: {
                    "arn": f"arn:aws:logs:us-west-2:000000000000:log-group:{group}:*",
                    "creationTime": 1700000000000,
                    "retentionInDays": None,
                    "tags": {},
                    "subscriptionFilters": {},
                    "streams": {},
                },
            },
            "queries": legacy_queries,
        })

        assert "q-legacy" not in mod._queries
        set_request_region("us-west-2")
        assert "q-legacy" in mod._queries
    finally:
        set_request_region(original_region)
        mod.reset()


# ── subscription-filter ↔ destination consistency ──────────────────────

def test_subscription_filter_destination_resolvable_after_warm_boot():
    """A subscription filter on a log group references a destination ARN.
    The filter lives inside _log_groups (persisted), the destination lives
    in _destinations (was NOT persisted). After warm-boot the filter
    pointed at a vanished destination — split-brain. With _destinations
    persistence, the destination must still resolve."""
    mod = _module()
    mod.reset()

    dest_arn = "arn:aws:logs:us-east-1:000000000000:destination:cross-account"
    mod._destinations["cross-account"] = {
        "destinationName": "cross-account",
        "targetArn": "arn:aws:kinesis:us-east-1:222222222222:stream/audit",
        "roleArn": "arn:aws:iam::000000000000:role/CWLtoKinesis",
        "accessPolicy": "",
        "arn": dest_arn,
        "creationTime": 1700000000000,
    }
    mod._log_groups["/aws/lambda/audited"] = {
        "arn": "arn:aws:logs:us-east-1:000000000000:log-group:/aws/lambda/audited:*",
        "creationTime": 1700000000000,
        "retentionInDays": None,
        "tags": {},
        "subscriptionFilters": {
            "to-cross-account": {
                "filterName": "to-cross-account",
                "logGroupName": "/aws/lambda/audited",
                "filterPattern": "",
                "destinationArn": dest_arn,
                "roleArn": "",
                "distribution": "ByLogStream",
                "creationTime": 1700000000000,
            },
        },
        "streams": {},
    }

    _round_trip(mod)

    # The log-group side already round-tripped on main; what was missing
    # is the destination it references.
    assert "/aws/lambda/audited" in mod._log_groups
    sub_filter = mod._log_groups["/aws/lambda/audited"]["subscriptionFilters"]["to-cross-account"]
    referenced_arn = sub_filter["destinationArn"]

    # Find the destination that ought to back this ARN.
    matching = [d for d in mod._destinations.values() if d.get("arn") == referenced_arn]
    assert matching, (
        "Subscription filter references a destination ARN that no "
        "longer exists in _destinations after warm-boot — split-brain "
        "state. _destinations must be persisted alongside _log_groups."
    )
    mod.reset()


def test_logs_describe_streams_on_nonexistent_group_carries_errortype(logs):
    """Real AWS sends `x-amzn-errortype` on JSON-protocol errors. Java/Go SDK
    v2 read it; without it they raise SdkClientException(unknown error type)."""
    with pytest.raises(ClientError) as exc:
        logs.describe_log_streams(logGroupName="missing-lg")
    assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"
    assert exc.value.response["ResponseMetadata"]["HTTPHeaders"].get("x-amzn-errortype") == "ResourceNotFoundException"


def test_logs_delivery_source_tag_round_trip(logs):
    """ARN-based tag operations resolve the vended-delivery records too — the
    AWS provider reads tags back on every aws_cloudwatch_log_delivery_* after
    create."""
    src_name = "qa-logs-ds-tags"
    put = logs.put_delivery_source(
        name=src_name,
        resourceArn="arn:aws:events:us-east-1:000000000000:event-bus/qa-ds-tags-bus",
        logType="APPLICATION_LOGS",
        tags={"env": "qa"},
    )
    arn = put["deliverySource"]["arn"]

    assert logs.list_tags_for_resource(resourceArn=arn)["tags"] == {"env": "qa"}
    logs.tag_resource(resourceArn=arn, tags={"team": "events"})
    assert logs.list_tags_for_resource(resourceArn=arn)["tags"] == {"env": "qa", "team": "events"}
    logs.untag_resource(resourceArn=arn, tagKeys=["env"])
    assert logs.list_tags_for_resource(resourceArn=arn)["tags"] == {"team": "events"}
    logs.delete_delivery_source(name=src_name)


def test_logs_subscription_filter_delivers_for_non_default_account():
    """Subscription-filter → Lambda delivery under a 12-digit-key tenant.

    Guards the account-scoped path end-to-end: the destination function is
    resolved in the caller's account and invoked via the config-scope wrapper
    (a bare-thread invoke would otherwise run the subscriber's bookkeeping
    under the default account)."""
    import io
    import zipfile

    account = "271828182845"

    def _acct(service):
        return boto3.client(
            service,
            endpoint_url=_endpoint,
            region_name="us-east-1",
            aws_access_key_id=account,
            aws_secret_access_key="test",
            config=Config(retries={"mode": "standard"}),
        )

    logs_c = _acct("logs")
    lam_c = _acct("lambda")
    sqs_c = _acct("sqs")
    suffix = _uuid_mod.uuid4().hex[:8]

    qname = f"subfilter-xacct-signal-{suffix}"
    q_url = sqs_c.create_queue(QueueName=qname)["QueueUrl"]

    fn = f"subfilter-xacct-{suffix}"
    code = (
        "import os, boto3\n"
        f"QNAME = {qname!r}\n"
        "def handler(event, context):\n"
        "    sqs = boto3.client('sqs', endpoint_url=os.environ['AWS_ENDPOINT_URL'])\n"
        "    url = sqs.get_queue_url(QueueName=QNAME)['QueueUrl']\n"
        "    sqs.send_message(QueueUrl=url, MessageBody='delivered')\n"
        "    return {'ok': True}\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    lam_c.create_function(
        FunctionName=fn,
        Runtime="python3.12",
        Role=f"arn:aws:iam::{account}:role/lambda-role",
        Handler="index.handler",
        Timeout=30,
        Code={"ZipFile": buf.getvalue()},
    )
    func_arn = f"arn:aws:lambda:us-east-1:{account}:function:{fn}"

    group = f"/intg/subfilter-xacct/{suffix}"
    logs_c.create_log_group(logGroupName=group)
    logs_c.create_log_stream(logGroupName=group, logStreamName="s1")
    logs_c.put_subscription_filter(
        logGroupName=group,
        filterName="xacct-filter",
        filterPattern="ERROR",
        destinationArn=func_arn,
    )
    logs_c.put_log_events(
        logGroupName=group,
        logStreamName="s1",
        logEvents=[{"timestamp": int(time.time() * 1000), "message": "ERROR boom"}],
    )

    deadline = time.time() + 30
    got = []
    while time.time() < deadline and not got:
        msgs = sqs_c.receive_message(QueueUrl=q_url, MaxNumberOfMessages=1, WaitTimeSeconds=2)
        got = msgs.get("Messages", [])
    assert got, "subscription-filter → Lambda delivery never arrived for a non-default account"


# ── IAM tag conditions ──


@pytest.fixture
def logs_auth(monkeypatch):
    monkeypatch.setattr(_app_mod, "AUTH", True)
    account, region = "123456789012", "us-east-1"
    user, key = "logs-tag-context", "AKIALOGSTAGCONTEXT"
    _iam_svc._users.set_scoped(account, None, user, {"UserName": user, "AttachedPolicies": []})
    _iam_svc._access_keys.set_scoped(account, None, key, {
        "AccessKeyId": key, "SecretAccessKey": "test", "Status": "Active", "UserName": user,
    })
    created = []

    def call(action, *, root=False, request_region=region, with_headers=False, raw_body=None, **payload):
        body = json.dumps(payload).encode() if raw_body is None else raw_body
        sent = []

        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            sent.append(message)

        host = f"_logs_svc.{request_region}.amazonaws.com"
        request = AWSRequest(method="POST", url=f"https://{host}/", data=body, headers={
            "x-amz-target": f"Logs_20140328.{action}", "content-type": "application/x-amz-json-1.1",
        })
        SigV4Auth(Credentials(account if root else key, "test"), "logs", request_region).add_auth(request)
        scope = {
            "type": "http", "method": "POST", "path": "/", "query_string": b"",
            "headers": [(b"host", host.encode())] + [
                (name.lower().encode(), value.encode()) for name, value in request.headers.items()
            ],
        }
        asyncio.run(_app_mod.app(scope, receive, send))
        response = sent[0]["status"], json.loads(sent[1]["body"])
        if with_headers:
            return *response, {name.lower(): value for name, value in sent[0]["headers"]}
        return response

    def create(name, tags=None, request_region=region):
        assert call("CreateLogGroup", root=True, request_region=request_region,
                    logGroupName=name, tags=tags or {})[0] == 200
        created.append((request_region, name))
        return f"arn:aws:logs:{request_region}:{account}:log-group:{name}"

    def policy(*statements):
        _iam_svc._user_inline_policies.set_scoped(account, None, user, {
            "context": {"Version": "2012-10-17", "Statement": list(statements)},
        })

    try:
        yield call, create, policy, account, region
    finally:
        _iam_svc._user_inline_policies.pop_scoped(account, None, user, None)
        _iam_svc._access_keys.pop_scoped(account, None, key, None)
        _iam_svc._users.pop_scoped(account, None, user, None)
        for request_region, name in created:
            _logs_svc._log_groups.pop_scoped(account, request_region, name, None)
        _logs_svc._log_groups.pop_scoped(account, region, "logs-context-create", None)


def assert_denied(response, *, explicit=False):
    status, body = response
    assert status == 400 and body["__type"] == "AccessDeniedException"
    if explicit:
        assert "explicit deny" in body["Message"]


@pytest.mark.parametrize("explicit", [False, True])
def test_authorization_denial_matches_live_logs_error_envelope(logs_auth, explicit):
    call, create, policy, _, _ = logs_auth
    arn = create("logs-context-denial-envelope", {"protect": "true"})
    if explicit:
        policy(
            {"Effect": "Allow", "Action": "logs:UntagResource", "Resource": arn},
            {"Effect": "Deny", "Action": "logs:UntagResource", "Resource": arn},
        )
    else:
        policy()
    status, body, headers = call("UntagResource", resourceArn=arn, tagKeys=["protect"], with_headers=True)
    assert_denied((status, body), explicit=explicit)
    assert f"on resource: {arn}" in body["Message"]
    if not explicit:
        assert "because no identity-based policy allows the logs:UntagResource action" in body["Message"]
    assert headers[b"content-type"] == b"application/x-amz-json-1.1"
    assert b"x-amzn-errortype" not in headers
    assert "message" not in body


@pytest.mark.parametrize("action", ["PutRetentionPolicy", "ListTagsLogGroup", "ListTagsForResource"])
def test_owner_tag_allows_only_matching_existing_group(logs_auth, action):
    call, create, policy, _, _ = logs_auth
    for owner in ("team-a", "team-b", None):
        name = f"logs-context-owner-{owner}"
        arn = create(name, {"owner": owner} if owner else {})
        policy({"Effect": "Allow", "Action": f"logs:{action}", "Resource": arn + "*",
                "Condition": {"StringEquals": {"aws:ResourceTag/owner": "team-a"}}})
        params = {"resourceArn": arn} if action == "ListTagsForResource" else {"logGroupName": name}
        if action == "PutRetentionPolicy":
            params["retentionInDays"] = 7
        response = call(action, **params)
        if owner == "team-a":
            assert response[0] == 200
        else:
            assert_denied(response)


@pytest.mark.parametrize("legacy", [False, True])
def test_protect_tag_deny_prevents_removal_without_blocking_other_tags(logs_auth, legacy):
    call, create, policy, _, _ = logs_auth
    name = "logs-context-protected"
    arn = create(name, {"protect": "true", "harmless": "yes"})
    action = "UntagLogGroup" if legacy else "UntagResource"
    policy(
        {"Effect": "Allow", "Action": f"logs:{action}", "Resource": "*"},
        {"Effect": "Deny", "Action": f"logs:{action}", "Resource": "*",
         "Condition": {"StringEquals": {"aws:ResourceTag/protect": "true"},
                       "ForAnyValue:StringEquals": {"aws:TagKeys": ["protect"]}}},
    )
    target = {"logGroupName": name} if legacy else {"resourceArn": arn}
    field = "tags" if legacy else "tagKeys"
    assert_denied(call(action, **target, **{field: ["harmless", "protect"]}), explicit=True)
    assert call("ListTagsForResource", root=True, resourceArn=arn) == (
        200, {"tags": {"protect": "true", "harmless": "yes"}},
    )
    assert call(action, **target, **{field: ["harmless"]})[0] == 200
    assert call("ListTagsForResource", root=True, resourceArn=arn) == (200, {"tags": {"protect": "true"}})


@pytest.mark.parametrize("action", ["CreateLogGroup", "TagLogGroup", "TagResource"])
def test_request_tags_and_keys_use_the_operation_payload(logs_auth, action):
    call, create, policy, _, _ = logs_auth
    name = "logs-context-create"
    arn = f"arn:aws:logs:us-east-1:123456789012:log-group:{name}"
    if action != "CreateLogGroup":
        create(name, {"owner": "team-a"})
    policy({"Effect": "Allow", "Action": f"logs:{action}", "Resource": arn + "*",
            "Condition": {"StringEquals": {"aws:RequestTag/owner": "team-a"},
                          "ForAllValues:StringEquals": {"aws:TagKeys": ["owner"]}}})
    target = {"resourceArn": arn} if action == "TagResource" else {"logGroupName": name}
    for tags in ({"owner": "team-b"}, {}, {"owner": "team-a", "extra": "bad"}):
        assert_denied(call(action, **target, tags=tags))
    assert call(action, **target, tags={"owner": "team-a"})[0] == 200


def test_modern_tag_actions_enforce_exact_target_arn(logs_auth):
    call, create, policy, _, _ = logs_auth
    allowed = create("logs-context-exact-allow")
    denied = create("logs-context-exact-deny", {"protect": "true"})
    policy({"Effect": "Allow", "Action": ["logs:TagResource", "logs:UntagResource", "logs:ListTagsForResource"],
            "Resource": allowed})
    assert call("TagResource", resourceArn=allowed, tags={"owner": "team-a"})[0] == 200
    assert call("ListTagsForResource", resourceArn=allowed) == (200, {"tags": {"owner": "team-a"}})
    assert call("UntagResource", resourceArn=allowed, tagKeys=["owner"])[0] == 200
    for action, extra in (("TagResource", {"tags": {"owner": "wrong"}}),
                          ("UntagResource", {"tagKeys": ["protect"]}), ("ListTagsForResource", {})):
        assert_denied(call(action, resourceArn=denied, logGroupName="logs-context-exact-allow", **extra))
    assert call("ListTagsForResource", root=True, resourceArn=denied) == (200, {"tags": {"protect": "true"}})


@pytest.mark.parametrize("legacy", [False, True])
def test_incoming_owner_tag_cannot_replace_existing_ownership_context(logs_auth, legacy):
    call, create, policy, _, _ = logs_auth
    name = "logs-context-change-owner"
    arn = create(name, {"owner": "team-b"})
    action = "TagLogGroup" if legacy else "TagResource"
    policy({"Effect": "Allow", "Action": f"logs:{action}", "Resource": "*",
            "Condition": {"StringEquals": {"aws:ResourceTag/owner": "team-a",
                                          "aws:RequestTag/owner": "team-a"}}})
    target = {"logGroupName": name} if legacy else {"resourceArn": arn}
    assert_denied(call(action, **target, tags={"owner": "team-a"}))
    assert call("ListTagsForResource", root=True, resourceArn=arn) == (200, {"tags": {"owner": "team-b"}})


def test_disabled_auth_keeps_logs_tag_calls_permissive(logs_auth, monkeypatch):
    call, create, policy, _, _ = logs_auth
    arn = create("logs-context-auth-disabled", {"protect": "true"})
    policy({"Effect": "Deny", "Action": "logs:*", "Resource": "*"})
    monkeypatch.setattr(_app_mod, "AUTH", False)
    assert call("UntagResource", root=True, resourceArn=arn, tagKeys=["protect"])[0] == 200
    assert call("ListTagsForResource", root=True, resourceArn=arn) == (200, {"tags": {}})


@pytest.mark.parametrize("resource_type,store", [
    ("delivery-source", _logs_svc._delivery_sources),
    ("delivery-destination", _logs_svc._delivery_destinations),
    ("delivery", _logs_svc._deliveries),
])
def test_modern_tag_context_uses_the_supported_delivery_resource(logs_auth, resource_type, store):
    call, _, policy, account, region = logs_auth
    name = "logs-context-delivery"
    arn = f"arn:aws:logs:{region}:{account}:{resource_type}:{name}"
    store.set_scoped(account, region, name, {"arn": arn, "tags": {"owner": "team-a", "protect": "true"}})
    policy(
        {"Effect": "Allow", "Action": ["logs:ListTagsForResource", "logs:UntagResource"], "Resource": arn,
         "Condition": {"StringEquals": {"aws:ResourceTag/owner": "team-a"}}},
        {"Effect": "Deny", "Action": "logs:UntagResource", "Resource": arn,
         "Condition": {"ForAnyValue:StringEquals": {"aws:TagKeys": ["protect"]}}},
    )
    try:
        assert call("ListTagsForResource", resourceArn=arn) == (
            200, {"tags": {"owner": "team-a", "protect": "true"}},
        )
        assert_denied(call("UntagResource", resourceArn=arn, tagKeys=["protect"]), explicit=True)
        assert store.get_scoped(account, region, name)["tags"]["protect"] == "true"
    finally:
        store.pop_scoped(account, region, name, None)


def test_owner_context_is_scoped_to_resource_account_and_region(logs_auth):
    call, create, policy, account, region = logs_auth
    name = "logs-context-scope"
    local = create(name, {"owner": "team-a"})
    remote_region = create(name, {"owner": "team-b"}, request_region="us-west-2")
    _logs_svc._log_groups.set_scoped("111111111111", region, name, {
        "arn": f"arn:aws:logs:{region}:111111111111:log-group:{name}:*", "tags": {"owner": "team-a"},
    })
    policy({"Effect": "Allow", "Action": "logs:ListTagsForResource", "Resource": "*",
            "Condition": {"StringEquals": {"aws:ResourceTag/owner": "team-a"}}})
    try:
        assert call("ListTagsForResource", resourceArn=local)[0] == 200
        assert_denied(call("ListTagsForResource", resourceArn=remote_region, request_region="us-west-2"))
        for invalid in (remote_region, local.replace(account, "111111111111")):
            assert call("ListTagsForResource", resourceArn=invalid) == (
                400, {"__type": "ValidationException", "message": "Invalid resourceArn"},
            )
    finally:
        _logs_svc._log_groups.pop_scoped("111111111111", region, name, None)


@pytest.mark.parametrize("auth", [False, True])
@pytest.mark.parametrize("resource_type,store", [
    ("log-group", _logs_svc._log_groups),
    ("delivery-source", _logs_svc._delivery_sources),
    ("delivery-destination", _logs_svc._delivery_destinations),
    ("delivery", _logs_svc._deliveries),
])
def test_modern_tag_actions_reject_aliases_to_unrelated_arns(
        logs_auth, monkeypatch, auth, resource_type, store):
    call, create, policy, account, region = logs_auth
    name = "logs-context-resolver"
    tags = {"owner": "team-a", "protect": "true"}
    arn = f"arn:aws:logs:{region}:{account}:{resource_type}:{name}"
    if resource_type == "log-group":
        create(name, tags)
    else:
        store.set_scoped(account, region, name, {"arn": arn, "tags": dict(tags)})
    monkeypatch.setattr(_app_mod, "AUTH", auth)
    invalid_arns = [
        arn.replace(account, "111111111111"),
        arn.replace(region, "us-west-2"),
        arn.replace(":logs:", ":s3:"),
        arn.replace("arn:aws:", "arn:aws-cn:"),
        arn + ":**" if resource_type == "log-group" else arn.replace(
            f":{resource_type}:", f":{resource_type}:other:"),
    ]
    if resource_type == "log-group":
        invalid_arns.append(arn + ":*")
    try:
        for invalid in invalid_arns:
            # Permission on the supplied ARN must never authorize a mutation
            # or a read of the same-named local resource.
            policy({"Effect": "Allow", "Action": "logs:*", "Resource": invalid})
            for action, extra in (
                ("TagResource", {"tags": {"protect": "false"}}),
                ("UntagResource", {"tagKeys": ["protect"]}),
                ("ListTagsForResource", {}),
            ):
                assert call(action, root=not auth, resourceArn=invalid, **extra) == (
                    400, {"__type": "ValidationException", "message": "Invalid resourceArn"},
                )
                assert store.get_scoped(account, region, name)["tags"] == tags
    finally:
        if resource_type != "log-group":
            store.pop_scoped(account, region, name, None)


def test_invalid_tag_arn_precedes_policy_denial_but_preserves_credential_errors(logs_auth):
    call, create, policy, account, _ = logs_auth
    arn = create("logs-context-validation", {"protect": "true"})
    policy({"Effect": "Deny", "Action": "logs:*", "Resource": "*"})
    status, body, headers = call("UntagResource", resourceArn=arn + ":*",
                                 tagKeys=["protect"], with_headers=True)
    assert (status, body) == (400, {"__type": "ValidationException", "message": "Invalid resourceArn"})
    assert headers[b"content-type"] == b"application/x-amz-json-1.1"
    assert b"x-amzn-errortype" not in headers
    _iam_svc._access_keys.get_scoped(account, None, "AKIALOGSTAGCONTEXT")["Status"] = "Inactive"
    status, body = call("UntagResource", resourceArn=arn + ":*", tagKeys=["protect"])
    assert status == 400 and body["__type"] == "UnrecognizedClientException"


@pytest.mark.parametrize("auth", [False, True])
def test_tag_arn_validation_preserves_malformed_json_error(logs_auth, monkeypatch, auth):
    call, _, _, _, _ = logs_auth
    monkeypatch.setattr(_app_mod, "AUTH", auth)
    for action in ("TagResource", "UntagResource", "ListTagsForResource"):
        assert call(action, root=True, raw_body=b"{") == (
            400, {"__type": "SerializationException", "message": "Invalid JSON"},
        )


@pytest.fixture
def log_group():
    group = f"/test/filter-pattern/{uuid.uuid4().hex}"
    assert _logs_svc._create_log_group({"logGroupName": group})[0] == 200
    yield group
    assert _logs_svc._delete_log_group({"logGroupName": group})[0] == 200


def put_messages(group, stream, messages):
    assert _logs_svc._create_log_stream({
        "logGroupName": group, "logStreamName": stream,
    })[0] == 200
    response = _logs_svc._put_log_events({
        "logGroupName": group,
        "logStreamName": stream,
        "logEvents": [{"timestamp": timestamp, "message": message}
                      for timestamp, message in messages],
    })
    assert response[0] == 200


def test_filter_applies_limit_after_global_stream_order(log_group):
    now = int(time.time() * 1000)
    # The stream scanned first has newer events than the second stream.
    put_messages(log_group, "newer", [(now + 30, "match newer")])
    put_messages(log_group, "older", [
        (now, "unrelated"), (now + 10, "match first"), (now + 20, "match second"),
    ])
    response = _logs_svc._filter_log_events({
        "logGroupName": log_group, "filterPattern": "match", "limit": 1,
    })
    assert response[0] == 200
    assert [e["message"] for e in json.loads(response[2])["events"]] == ["match first"]


def test_filter_does_not_stop_later_stream_after_partial_global_limit(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "newer", [(now + 30, "match newer")])
    put_messages(log_group, "older", [(now + 10, "match first"), (now + 20, "match second")])
    response = _logs_svc._filter_log_events({
        "logGroupName": log_group, "filterPattern": "match", "limit": 2,
    })
    assert response[0] == 200
    assert [e["message"] for e in json.loads(response[2])["events"]] == [
        "match first", "match second",
    ]


def filter_events(group, **parameters):
    response = _logs_svc._filter_log_events({"logGroupName": group, **parameters})
    assert response[0] == 200
    return json.loads(response[2])["events"]


def count_filter_calls(monkeypatch):
    compile_pattern = _logs_svc._compile_filter_pattern
    checked = []

    def compile_counted(pattern):
        matcher = compile_pattern(pattern)

        def matches(message):
            checked.append(message)
            return matcher(message)

        return matches

    monkeypatch.setattr(_logs_svc, "_compile_filter_pattern", compile_counted)
    return checked


def test_limit_stops_filtering_after_oldest_matches(log_group, monkeypatch):
    now = int(time.time() * 1000)
    put_messages(log_group, "a", [(now + i, f"match {i}") for i in range(2, 202, 2)])
    put_messages(log_group, "b", [(now + i, f"match {i}") for i in range(1, 202, 2)])
    # A later request can carry events older than those already stored.
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": "a",
        "logEvents": [{"timestamp": now, "message": "skip"}],
    })[0] == 200
    checked = count_filter_calls(monkeypatch)
    events = filter_events(log_group, filterPattern="match", limit=2)
    assert [event["message"] for event in events] == ["match 1", "match 2"]
    assert checked == ["skip", "match 1", "match 2"]


def test_time_window_seeks_without_scanning_history(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "history", [(now + i, f"event {i}") for i in range(8192)])
    timestamp_reads = []

    class CountedEvent(dict):
        def __getitem__(self, key):
            if key == "timestamp":
                timestamp_reads.append(None)
            return super().__getitem__(key)

    stream = _logs_svc._log_groups[log_group]["streams"]["history"]
    stream["events"] = [CountedEvent(event) for event in stream["events"]]
    events = filter_events(log_group, startTime=now + 8000, endTime=now + 8001, limit=10)
    assert [event["message"] for event in events] == ["event 8000", "event 8001"]
    # Allow headroom for binary searches and merge setup, but no linear scan.
    assert len(timestamp_reads) < 100


def test_late_batch_keeps_reads_ordered_and_live_delivery_exact(log_group, monkeypatch):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now + 30, "newer")])
    deliveries = []
    monkeypatch.setattr(_logs_svc, "_fanout_to_live_tail_sessions",
                        lambda group, stream, events: deliveries.extend(events))
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": "s",
        "logEvents": [
            {"timestamp": now + 10, "message": "older"},
            {"timestamp": now + 20, "message": "middle"},
        ],
    })[0] == 200
    response = _logs_svc._get_log_events({
        "logGroupName": log_group, "logStreamName": "s", "startFromHead": True,
    })
    assert response[0] == 200
    assert [event["message"] for event in json.loads(response[2])["events"]] == [
        "older", "middle", "newer",
    ]
    assert [event["message"] for event in deliveries] == ["older", "middle"]
    stored = filter_events(log_group)
    assert [event["eventId"] for event in stored[:2]] == [event["eventId"] for event in deliveries]


@pytest.mark.parametrize("stream_order", [["a", "b"], ["b", "a"]])
def test_equal_timestamps_order_by_ingestion_time(log_group, stream_order):
    """AWS sorts by timestamp, then ingestion time, whatever the stream order."""
    now = int(time.time() * 1000)
    for stream, ingested in (("a", now + 2), ("b", now + 1)):
        assert _logs_svc._create_log_stream({"logGroupName": log_group, "logStreamName": stream})[0] == 200
        _logs_svc._append_log_events(_logs_svc._log_groups[log_group]["streams"][stream], [
            {"timestamp": now, "message": f"{stream} event", "ingestionTime": ingested, "eventId": stream}])
    events = filter_events(log_group, logStreamNames=stream_order, limit=2)
    assert [event["message"] for event in events] == ["b event", "a event"]


def test_legacy_persistence_restores_order_before_limited_reads(log_group, monkeypatch, tmp_path):
    from ministack.core import persistence

    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now + i, f"event {i}") for i in range(20)])
    state = _logs_svc.get_state()
    state["log_groups"][log_group]["streams"]["s"]["events"].reverse()
    monkeypatch.setattr(persistence, "PERSIST_STATE", True)
    monkeypatch.setattr(persistence, "STATE_DIR", str(tmp_path))
    persistence.save_state("cloudwatch_logs", state)
    assert _logs_svc._delete_log_group({"logGroupName": log_group})[0] == 200
    _logs_svc.load_persisted_state(persistence.load_state("cloudwatch_logs"))
    checked = count_filter_calls(monkeypatch)
    events = filter_events(log_group, limit=1)
    assert [event["message"] for event in events] == ["event 0"]
    assert checked == ["event 0"]


@pytest.mark.parametrize("producer", ["codebuild", "dynamodb"])
def test_native_writers_keep_order_after_future_dated_api_event(log_group, monkeypatch, producer):
    now = int(time.time() * 1000)
    if producer == "codebuild":
        from ministack.services import codebuild

        stream_name = "native"
        emit = codebuild._log_sink({"logs": {"groupName": log_group, "streamName": stream_name}})
        monkeypatch.setattr(codebuild.time, "time", lambda: now / 1000)
    else:
        from ministack.services import dynamodb

        monkeypatch.setattr(dynamodb, "_IMPORT_LOG_GROUP", log_group)
        monkeypatch.setattr(dynamodb.time, "time", lambda: now / 1000)
        import_id = uuid.uuid4().hex
        stream_name = f"{import_id}/error"

        def emit(message):
            dynamodb._log_import_error(f"arn:aws:dynamodb:us-east-1:000000000000:table/t/import/{import_id}",
                                      "bucket", "key", 0, message)

    emit("initial")
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": stream_name,
        "logEvents": [{"timestamp": now + 3000, "message": "future API event"}],
    })[0] == 200
    emit("later native event")
    events = filter_events(log_group, limit=2)
    assert len(events) == 2
    assert [event["timestamp"] for event in events] == [now, now]
    assert "initial" in events[0]["message"]
    assert "later native event" in events[1]["message"]


def test_reader_remains_consistent_during_late_arrival(log_group, monkeypatch):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now + 10, "ten"), (now + 20, "twenty")])
    inserted = False

    def matcher(message):
        nonlocal inserted
        if not inserted:
            inserted = True
            assert _logs_svc._put_log_events({
                "logGroupName": log_group, "logStreamName": "s",
                "logEvents": [{"timestamp": now, "message": "zero"}],
            })[0] == 200
        return True

    monkeypatch.setattr(_logs_svc, "_compile_filter_pattern", lambda pattern: matcher)
    assert [event["message"] for event in filter_events(log_group, limit=2)] == ["ten", "twenty"]
    assert [event["message"] for event in filter_events(log_group, limit=2)] == ["zero", "ten"]


def test_mixed_batches_and_ranges_match_stable_reference(log_group):
    import random

    randomizer = random.Random(731)
    now = int(time.time() * 1000)
    arrivals = {name: [] for name in ("a", "b", "c")}
    for name in arrivals:
        assert _logs_svc._create_log_stream({"logGroupName": log_group, "logStreamName": name})[0] == 200
    for batch in range(30):
        name = randomizer.choice(list(arrivals))
        records = [{"timestamp": now + randomizer.randrange(12),
                    "message": f"{'keep' if index % 2 else 'drop'} {batch}-{index}"}
                   for index in range(4)]
        arrivals[name].extend(records)
        assert _logs_svc._put_log_events({
            "logGroupName": log_group, "logStreamName": name, "logEvents": records,
        })[0] == 200
    for selection in (["a", "b", "c"], ["c", "a"], ["missing", "b"]):
        streams = _logs_svc._log_groups[log_group]["streams"]
        reference = sorted((dict(event, logStreamName=name)
                            for name in selection if name in streams for event in streams[name]["events"]),
                           key=lambda event: (event["timestamp"], event["ingestionTime"]))
        for lower, upper in ((0, 11), (3, 7), (5, 5), (9, 2)):
            expected = [event for event in reference if now + lower <= event["timestamp"] <= now + upper
                        and "keep" in event["message"]]
            for limit in (1, 7, 10000):
                actual = filter_events(log_group, logStreamNames=selection, filterPattern="keep",
                                       startTime=now + lower, endTime=now + upper, limit=limit)
                assert [(event["timestamp"], event["message"], event["logStreamName"]) for event in actual] == [
                    (event["timestamp"], event["message"], event["logStreamName"])
                    for event in expected[:limit]
                ]


def test_concurrent_late_batches_preserve_every_event(log_group):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from ministack.core.responses import get_account_id, get_region, request_scope

    now = int(time.time() * 1000)
    put_messages(log_group, "shared", [])
    account, region = get_account_id(), get_region()
    barrier = Barrier(4)

    def write(worker):
        with request_scope(account, region):
            barrier.wait(timeout=5)
            for batch in reversed(range(8)):
                timestamp = now + batch * 4 + worker
                assert _logs_svc._put_log_events({
                    "logGroupName": log_group, "logStreamName": "shared",
                    "logEvents": [{"timestamp": timestamp, "message": f"event {timestamp}"}],
                })[0] == 200

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(write, worker) for worker in range(4)]
        for future in futures:
            future.result(timeout=10)
    events = filter_events(log_group, limit=100)
    assert [event["timestamp"] for event in events] == list(range(now, now + 32))
    stream = _logs_svc._log_groups[log_group]["streams"]["shared"]
    assert stream["firstEventTimestamp"] == now
    assert stream["lastEventTimestamp"] == now + 31


def get_page(group, stream, **parameters):
    response = _logs_svc._get_log_events({"logGroupName": group, "logStreamName": stream, **parameters})
    assert response[0] == 200
    body = json.loads(response[2])
    return [event["message"] for event in body["events"]], body


def test_forward_token_survives_late_arrivals(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now + 10, "e10"), (now + 20, "e20"), (now + 30, "e30")])
    messages, body = get_page(log_group, "s", startFromHead=True, limit=2)
    assert messages == ["e10", "e20"]
    # One event lands behind the cursor, one between the cursor and stored history.
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": "s",
        "logEvents": [{"timestamp": now + 15, "message": "e15"},
                      {"timestamp": now + 25, "message": "e25"}],
    })[0] == 200
    messages, _ = get_page(log_group, "s", nextToken=body["nextForwardToken"], limit=2)
    assert messages == ["e25", "e30"]


def test_backward_token_survives_late_arrivals(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now + 10, "e10"), (now + 20, "e20"), (now + 30, "e30")])
    messages, body = get_page(log_group, "s", limit=2)
    assert messages == ["e20", "e30"]
    # e15 is older than everything read so far; e25 is behind the backward cursor.
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": "s",
        "logEvents": [{"timestamp": now + 15, "message": "e15"},
                      {"timestamp": now + 25, "message": "e25"}],
    })[0] == 200
    messages, _ = get_page(log_group, "s", nextToken=body["nextBackwardToken"], limit=2)
    assert messages == ["e10", "e15"]


def test_backward_token_from_tail_excludes_later_events(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now + 10, "e10"), (now + 20, "e20")])
    _, body = get_page(log_group, "s", startFromHead=True)
    messages, body = get_page(log_group, "s", nextToken=body["nextForwardToken"])
    assert messages == []
    # e30 arrives after the reader reached the tail.
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": "s",
        "logEvents": [{"timestamp": now + 30, "message": "e30"}],
    })[0] == 200
    messages, _ = get_page(log_group, "s", nextToken=body["nextBackwardToken"])
    assert messages == ["e10", "e20"]


def test_forward_token_splits_equal_timestamps_exactly_once(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now, "a"), (now, "b"), (now, "c")])
    seen = []
    messages, body = get_page(log_group, "s", startFromHead=True, limit=1)
    seen += messages
    # An equal-time arrival sorts after existing ties, so it is still ahead of the cursor.
    assert _logs_svc._put_log_events({
        "logGroupName": log_group, "logStreamName": "s",
        "logEvents": [{"timestamp": now, "message": "d"}],
    })[0] == 200
    for _ in range(5):
        messages, body = get_page(log_group, "s", nextToken=body["nextForwardToken"], limit=1)
        if not messages:
            break
        seen += messages
    assert seen == ["a", "b", "c", "d"]


def test_get_log_events_end_time_is_exclusive_and_filter_reports_no_searched_streams(log_group):
    now = int(time.time() * 1000)
    put_messages(log_group, "s", [(now, "first"), (now + 1, "second")])
    page = _logs_svc._get_log_events({"logGroupName": log_group, "logStreamName": "s", "startFromHead": True,
                                      "startTime": now, "endTime": now + 1})
    assert [e["message"] for e in json.loads(page[2])["events"]] == ["first"]
    response = json.loads(_logs_svc._filter_log_events({"logGroupName": log_group})[2])
    assert response["searchedLogStreams"] == []



def test_logs_resource_policy_refuses_principal_star(logs):
    """A policy naming Principal '*' is refused whatever the effect, action or scope; AWS '*' is not (AWS capture)."""
    from botocore.exceptions import ClientError

    name = f"star-{_uuid_mod.uuid4().hex[:8]}"
    for principal, effect, action in (("*", "Deny", "logs:PutLogEvents"), ("*", "Allow", "logs:DescribeLogGroups")):
        with pytest.raises(ClientError) as exc:
            logs.put_resource_policy(policyName=name, policyDocument=json.dumps({"Statement": [
                {"Effect": effect, "Principal": principal, "Action": action, "Resource": "*"}]}))
        assert (exc.value.response["Error"]["Code"], exc.value.response["Error"]["Message"]) == (
            "InvalidParameterException",
            "Principal '*' is not permitted for the Actions specified in the resource policy.")
    logs.put_resource_policy(policyName=name, policyDocument=json.dumps({"Statement": [
        {"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": "logs:PutLogEvents", "Resource": "*"}]}))
    logs.delete_resource_policy(policyName=name)
    group = f"/star/{_uuid_mod.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    arn = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["arn"].removesuffix(":*")
    with pytest.raises(ClientError) as exc:
        logs.put_resource_policy(resourceArn=arn, policyDocument=json.dumps({"Statement": [
            {"Effect": "Allow", "Principal": "*", "Action": "logs:PutLogEvents", "Resource": "*"}]}))
    assert exc.value.response["Error"]["Message"] == (
        "Principal '*' is not permitted for the Actions specified in the resource policy.")
    logs.delete_log_group(logGroupName=group)


def test_logs_resource_policy_refuses_name_with_resource_arn(logs):
    from botocore.exceptions import ClientError

    group = f"/both/{_uuid_mod.uuid4().hex[:8]}"
    logs.create_log_group(logGroupName=group)
    arn = logs.describe_log_groups(logGroupNamePrefix=group)["logGroups"][0]["arn"].removesuffix(":*")
    with pytest.raises(ClientError) as exc:
        logs.put_resource_policy(policyName="p", resourceArn=arn, policyDocument=json.dumps({"Statement": [
            {"Effect": "Allow", "Principal": {"Service": "events.amazonaws.com"}, "Action": "logs:PutLogEvents",
             "Resource": "*"}]}))
    assert exc.value.response["Error"]["Message"] == (
        "Both policy name and resource arn cannot be specified at the same time.")
    logs.delete_log_group(logGroupName=group)
